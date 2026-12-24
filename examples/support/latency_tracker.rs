//! 所有 sequence 都登记，允许终态先于 submit 返回；仅选中的调用保存延迟分布。
use std::collections::HashMap;
use std::time::{Duration, Instant};

struct Call {
    start: Instant,
    remaining: usize,
    last: Instant,
    success: bool,
}

#[derive(Default)]
pub struct Tracker {
    active_registrations: usize,
    pending: HashMap<u32, Option<u64>>,
    early: HashMap<u32, (Instant, bool)>,
    calls: HashMap<u64, Call>,
    pub early_terminals: u64,
    pub sampled_calls: u64,
    pub segment_latency: Vec<Duration>,
    pub call_latency: Vec<Duration>,
    pub submit_return: Vec<Duration>,
}

impl Tracker {
    pub fn begin(&mut self) {
        self.active_registrations += 1;
    }

    pub fn register(
        &mut self,
        call: u64,
        ids: &[u32],
        start: Instant,
        returned: Instant,
        sampled: bool,
    ) {
        assert!(self.active_registrations > 0);
        if sampled && !ids.is_empty() {
            self.sampled_calls += 1;
            self.submit_return.push(returned.duration_since(start));
            assert!(
                self.calls
                    .insert(
                        call,
                        Call {
                            start,
                            remaining: ids.len(),
                            last: start,
                            success: true
                        }
                    )
                    .is_none()
            );
        }
        for &id in ids {
            assert!(
                self.pending.insert(id, sampled.then_some(call)).is_none(),
                "duplicate registration"
            );
            if let Some((at, success)) = self.early.remove(&id) {
                self.terminal(id, at, success);
            }
        }
        self.active_registrations -= 1;
        if self.active_registrations == 0 {
            assert!(self.early.is_empty(), "unknown/duplicate terminal");
        }
    }

    pub fn terminal(&mut self, id: u32, at: Instant, success: bool) {
        match self.pending.remove(&id) {
            Some(Some(call_id)) => {
                let call = self.calls.get_mut(&call_id).unwrap();
                assert!(at >= call.start);
                if success {
                    self.segment_latency.push(at.duration_since(call.start));
                }
                call.remaining -= 1;
                call.last = call.last.max(at);
                call.success &= success;
                if call.remaining == 0 {
                    let call = self.calls.remove(&call_id).unwrap();
                    if call.success {
                        self.call_latency.push(call.last.duration_since(call.start));
                    }
                }
            }
            Some(None) => {}
            None => {
                assert!(
                    self.active_registrations > 0,
                    "terminal without active registration"
                );
                assert!(
                    self.early.insert(id, (at, success)).is_none(),
                    "duplicate early terminal"
                );
                self.early_terminals += 1;
            }
        }
    }

    pub fn assert_drained(&self) {
        assert_eq!(self.active_registrations, 0);
        assert!(
            self.pending.is_empty() && self.early.is_empty() && self.calls.is_empty(),
            "latency correlation not drained"
        );
    }
}
