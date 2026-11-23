//! 可选关闭诊断：仅 stderr 输出，日志和资源采样均有上限。
use super::process_meter;
use std::sync::{
    OnceLock,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::time::{Duration, Instant};

struct Logger {
    start: Instant,
    role: String,
    count: AtomicUsize,
}
static LOGGER: OnceLock<Logger> = OnceLock::new();

fn output(arguments: std::fmt::Arguments<'_>) {
    use std::io::Write;
    // 先拼成一条完整记录，避免格式化器多次写出时与网关 stderr 交错。
    let mut line = arguments.to_string();
    line.push('\n');
    std::io::stderr()
        .lock()
        .write_all(line.as_bytes())
        .expect("diagnostic stderr");
}

impl log::Log for Logger {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Warn && metadata.target().starts_with("cmppprotocol")
    }

    fn log(&self, record: &log::Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let index = self.count.fetch_add(1, Ordering::Relaxed);
        if index < 64 {
            let message: String = record.args().to_string().chars().take(2048).collect();
            output(format_args!(
                "CLOSE_DIAG pid={} role={} elapsed_us={} level={} file={} line={} message={:?}",
                std::process::id(),
                self.role,
                self.start.elapsed().as_micros(),
                record.level(),
                record.file().unwrap_or("unknown"),
                record.line().unwrap_or(0),
                message
            ));
        } else if index == 64 {
            output(format_args!(
                "CLOSE_DIAG_LIMIT pid={} max_messages=64",
                std::process::id()
            ));
        }
    }
    fn flush(&self) {}
}

pub struct Guard {
    stop: mpsc::Sender<()>,
    worker: Option<std::thread::JoinHandle<()>>,
}
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub fn start(role: &str) -> Guard {
    let logger = LOGGER.get_or_init(|| Logger {
        start: Instant::now(),
        role: role.to_owned(),
        count: AtomicUsize::new(0),
    });
    log::set_logger(logger).expect("diagnostic logger already installed");
    log::set_max_level(log::LevelFilter::Warn);
    let (stop, receiver) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let mut previous = (
            Instant::now(),
            process_meter::snapshot(),
            process_meter::system_cpu(),
        );
        output(format_args!(
            "LOAD_DIAG_START pid={} role={} max_samples=120 interval_ms=1000 logical_processors={}",
            std::process::id(),
            logger.role,
            std::thread::available_parallelism().map_or(0, usize::from)
        ));
        for _ in 0..120 {
            if receiver.recv_timeout(Duration::from_secs(1)) != Err(mpsc::RecvTimeoutError::Timeout)
            {
                break;
            }
            let now = (
                Instant::now(),
                process_meter::snapshot(),
                process_meter::system_cpu(),
            );
            let total = now.2.1.saturating_sub(previous.2.1);
            let idle = now.2.0.saturating_sub(previous.2.0);
            let busy = if total == 0 {
                f64::NAN
            } else {
                100.0 * total.saturating_sub(idle) as f64 / total as f64
            };
            output(format_args!(
                "LOAD_DIAG pid={} role={} elapsed_us={} interval_secs={:.6} process_cpu_seconds={:.6} system_busy_percent={:.3} working_set_bytes={}",
                std::process::id(),
                logger.role,
                logger.start.elapsed().as_micros(),
                now.0.duration_since(previous.0).as_secs_f64(),
                now.1.cpu_seconds - previous.1.cpu_seconds,
                busy,
                now.1.working_set_bytes
            ));
            previous = now;
        }
    });
    Guard {
        stop,
        worker: Some(worker),
    }
}
