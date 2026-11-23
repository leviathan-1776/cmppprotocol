//! 仅由 build-phase-probe.ps1 放入独立诊断构建；生产库与正式压测不编译本模块。
//! 时间均为客户端同一进程 Instant。记录有上限，满后计数，不扩展内存。
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::Instant;

const STRIDE: u32 = 256;
const LIMIT: usize = 16_384;
static ENABLED: AtomicBool = AtomicBool::new(false);
static WAIT_COUNT: AtomicU64 = AtomicU64::new(0);
static WAIT_NS: AtomicU64 = AtomicU64::new(0);
static WAIT_MAX_NS: AtomicU64 = AtomicU64::new(0);
static RECORDS: LazyLock<Mutex<Records>> = LazyLock::new(|| Mutex::new(Records::default()));

#[derive(Default)]
struct Records {
    origin: Option<Instant>,
    samples: HashMap<(usize, u32), [Option<Instant>; 10]>,
    discarded: u64,
    wait_supported: bool,
}

pub fn start(wait_supported: bool) {
    *RECORDS.lock().unwrap() = Records {
        origin: Some(Instant::now()),
        samples: HashMap::with_capacity(LIMIT),
        discarded: 0,
        wait_supported,
    };
    WAIT_COUNT.store(0, Ordering::Relaxed);
    WAIT_NS.store(0, Ordering::Relaxed);
    WAIT_MAX_NS.store(0, Ordering::Relaxed);
    ENABLED.store(true, Ordering::Relaxed);
    println!("PROBE_CONFIG diagnostic=true sequence_stride={STRIDE} max_records={LIMIT}");
}

pub fn admission(connection: usize, sequence: u32, waiting: Instant, admitted: Instant) {
    if !ENABLED.load(Ordering::Relaxed) || sequence % STRIDE != 0 {
        return;
    }
    let mut records = RECORDS.lock().unwrap();
    if records.samples.len() >= LIMIT {
        records.discarded += 1;
        return;
    }
    assert!(
        records
            .samples
            .insert(
                (connection, sequence),
                [
                    Some(waiting),
                    Some(admitted),
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None
                ]
            )
            .is_none()
    );
}

pub fn publication(sequence: u32) -> Option<(u32, Instant)> {
    (ENABLED.load(Ordering::Relaxed) && sequence % STRIDE == 0).then(|| (sequence, Instant::now()))
}

/// 仅诊断副本使用。维持 PendingSubmit 中原字段的析构顺序，在原许可
/// drop 的前后取时间；记录锁在 drop 之后获取，不计入释放区间。
pub struct WindowPermit {
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    connection: usize,
    sequence: u32,
}

pub fn window_permit(
    permit: tokio::sync::OwnedSemaphorePermit,
    connection: usize,
    sequence: u32,
) -> WindowPermit {
    WindowPermit {
        permit: Some(permit),
        connection,
        sequence,
    }
}

impl Drop for WindowPermit {
    fn drop(&mut self) {
        if !ENABLED.load(Ordering::Relaxed) || self.sequence % STRIDE != 0 {
            return; // 原许可随字段析构，未采样路径不读取时钟或获取记录锁。
        }
        let before = Instant::now();
        drop(self.permit.take());
        let after = Instant::now();
        if let Some(sample) = RECORDS
            .lock()
            .unwrap()
            .samples
            .get_mut(&(self.connection, self.sequence))
        {
            sample[8].get_or_insert(before);
            sample[9].get_or_insert(after);
        }
    }
}

pub struct ReaderWait(Option<Instant>);
pub fn reader_wait() -> ReaderWait {
    ReaderWait(ENABLED.load(Ordering::Relaxed).then(Instant::now))
}
impl Drop for ReaderWait {
    fn drop(&mut self) {
        if let Some(start) = self.0 {
            let elapsed = start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            WAIT_COUNT.fetch_add(1, Ordering::Relaxed);
            WAIT_NS.fetch_add(elapsed, Ordering::Relaxed);
            WAIT_MAX_NS.fetch_max(elapsed, Ordering::Relaxed);
        }
    }
}

pub fn mark(connection: usize, sequence: u32, stage: usize) {
    if !ENABLED.load(Ordering::Relaxed) || sequence % STRIDE != 0 {
        return;
    }
    mark_at(connection, sequence, stage, Instant::now());
}

pub fn mark_at(connection: usize, sequence: u32, stage: usize, at: Instant) {
    if !ENABLED.load(Ordering::Relaxed) || sequence % STRIDE != 0 {
        return;
    }
    if let Some(sample) = RECORDS
        .lock()
        .unwrap()
        .samples
        .get_mut(&(connection, sequence))
    {
        // 诊断只保留每阶段第一次；正式工具已有零重试硬校验。
        sample[stage].get_or_insert(at);
    }
}

pub fn finish() {
    ENABLED.store(false, Ordering::Relaxed);
    let records = std::mem::take(&mut *RECORDS.lock().unwrap());
    let origin = records.origin.unwrap();
    let mut samples: Vec<_> = records.samples.into_iter().collect();
    samples.sort_unstable_by_key(|(key, _)| *key);
    let mut incomplete = 0;
    for ((connection, sequence), stages) in &samples {
        let timestamps: Vec<String> = stages
            .iter()
            .map(|stage| {
                stage.map_or_else(
                    || "missing".into(),
                    |at| at.duration_since(origin).as_nanos().to_string(),
                )
            })
            .collect();
        incomplete += usize::from(stages.iter().any(Option::is_none));
        println!(
            "PROBE_SAMPLE connection={connection} sequence={sequence} wait_start_ns={} admitted_ns={} queued_ns={} writing_ns={} written_ns={} matched_ns={} consumed_ns={} publication_attempt_ns={} permit_drop_start_ns={} permit_drop_end_ns={}",
            timestamps[0],
            timestamps[1],
            timestamps[2],
            timestamps[3],
            timestamps[4],
            timestamps[5],
            timestamps[6],
            timestamps[7],
            timestamps[8],
            timestamps[9]
        );
    }
    println!(
        "PROBE_SUMMARY diagnostic=true samples={} incomplete={incomplete} discarded={}",
        samples.len(),
        records.discarded
    );
    println!(
        "PROBE_WAIT supported={} count={} total_ns={} max_ns={}",
        records.wait_supported,
        WAIT_COUNT.load(Ordering::Relaxed),
        WAIT_NS.load(Ordering::Relaxed),
        WAIT_MAX_NS.load(Ordering::Relaxed)
    );
}
