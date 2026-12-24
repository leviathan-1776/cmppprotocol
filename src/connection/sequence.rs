//! 连接内 sequence id 的预留、退休隔离与租约释放。

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex};

// 退休集合按区间保存；该上限约束 BTreeMap 节点数，而不是连续区间覆盖的 ID 数量。
const MAX_RETIRED_SEQUENCE_RANGES: usize = 65_536;

struct SequenceState {
    next_automatic: Option<u32>,
    automatic_start: u32,
    automatic_used_through: Option<u32>,
    reserved: HashSet<u32>,
    /// 已上线的手动 sequence 以不相交闭区间保存；连续长短信只占一个区间。
    retired: BTreeMap<u32, u32>,
}

pub(super) struct SequenceRegistry {
    state: StdMutex<SequenceState>,
}

impl SequenceRegistry {
    pub(super) fn new(next: u32, capacity: usize) -> Self {
        let next = next.max(1);
        SequenceRegistry {
            state: StdMutex::new(SequenceState {
                next_automatic: Some(next),
                automatic_start: next,
                automatic_used_through: None,
                reserved: HashSet::with_capacity(capacity),
                retired: BTreeMap::new(),
            }),
        }
    }

    pub(super) fn reserve_next(self: &Arc<Self>) -> Option<SequenceLease> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            let sequence_id = state.next_automatic?;
            state.automatic_used_through = Some(sequence_id);
            state.next_automatic = sequence_id.checked_add(1);
            let retired_range = state
                .retired
                .range(..=sequence_id)
                .next_back()
                .map(|(&start, &end)| (start, end));
            if let Some((start, end)) = retired_range.filter(|&(_, end)| sequence_id <= end) {
                state.automatic_used_through = Some(end);
                state.next_automatic = end.checked_add(1);
                state.retired.remove(&start);
                if start < state.automatic_start {
                    // 0/1 不在自动前缀内；manual wrapping batch 可能把它们与
                    // 自动区间合并，跳过时只能清掉 [automatic_start, end]。
                    let manual_prefix_end = state.automatic_start - 1;
                    state.retired.insert(start, manual_prefix_end);
                }
                continue;
            }
            if state.reserved.insert(sequence_id) {
                return Some(SequenceLease {
                    sequence_id,
                    registry: self.clone(),
                    manual: false,
                    release_on_drop: true,
                });
            }
        }
    }

    pub(super) fn reserve_batch(
        self: &Arc<Self>,
        base: u32,
        count: usize,
    ) -> Option<Vec<SequenceLease>> {
        if count > u8::MAX as usize {
            return None;
        }
        let mut ids = Vec::with_capacity(count);
        let mut seen = HashSet::with_capacity(count);
        for index in 0..count {
            let sequence_id = base.wrapping_add(index as u32);
            if !seen.insert(sequence_id) {
                return None;
            }
            ids.push(sequence_id);
        }

        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if ids.iter().any(|id| {
            state
                .automatic_used_through
                .is_some_and(|used_through| *id >= state.automatic_start && *id <= used_through)
                || state.reserved.contains(id)
                || retired_sequence_contains(&state.retired, *id)
        }) {
            return None;
        }
        state.reserved.extend(ids.iter().copied());
        Some(
            ids.into_iter()
                .map(|sequence_id| SequenceLease {
                    sequence_id,
                    registry: self.clone(),
                    manual: true,
                    release_on_drop: true,
                })
                .collect(),
        )
    }

    fn release(&self, sequence_id: u32) {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .reserved
            .remove(&sequence_id);
    }

    fn retire(&self, sequence_id: u32) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.automatic_used_through.is_some_and(|used_through| {
            sequence_id >= state.automatic_start && sequence_id <= used_through
        }) {
            state.reserved.remove(&sequence_id);
            return true;
        }
        if retired_sequence_contains(&state.retired, sequence_id) {
            state.reserved.remove(&sequence_id);
            return true;
        }
        if !insert_retired_sequence(&mut state.retired, sequence_id) {
            return false;
        }
        state.reserved.remove(&sequence_id);
        true
    }
}

fn retired_sequence_contains(retired: &BTreeMap<u32, u32>, sequence_id: u32) -> bool {
    retired
        .range(..=sequence_id)
        .next_back()
        .is_some_and(|(_, &end)| sequence_id <= end)
}

/// 插入一个未存在的 sequence，并尽可能与相邻区间合并。返回 false 表示已经达到
/// 不相交区间上限；此时调用方必须保留 reserved，随后关闭 connection，避免复用窗口。
fn insert_retired_sequence(retired: &mut BTreeMap<u32, u32>, sequence_id: u32) -> bool {
    let previous = retired
        .range(..=sequence_id)
        .next_back()
        .map(|(&start, &end)| (start, end));
    let next = retired
        .range(sequence_id..)
        .next()
        .map(|(&start, &end)| (start, end));
    let joins_previous = previous.is_some_and(|(_, end)| end.checked_add(1) == Some(sequence_id));
    let joins_next = next.is_some_and(|(start, _)| sequence_id.checked_add(1) == Some(start));

    match (joins_previous, joins_next) {
        (true, true) => {
            let (previous_start, _) = previous.expect("joins_previous implies previous");
            let (next_start, next_end) = next.expect("joins_next implies next");
            if let Some(previous_end) = retired.get_mut(&previous_start) {
                *previous_end = next_end;
            }
            retired.remove(&next_start);
        }
        (true, false) => {
            let (previous_start, _) = previous.expect("joins_previous implies previous");
            if let Some(previous_end) = retired.get_mut(&previous_start) {
                *previous_end = sequence_id;
            }
        }
        (false, true) => {
            let (next_start, next_end) = next.expect("joins_next implies next");
            retired.remove(&next_start);
            retired.insert(sequence_id, next_end);
        }
        (false, false) => {
            if retired.len() >= MAX_RETIRED_SEQUENCE_RANGES {
                return false;
            }
            retired.insert(sequence_id, sequence_id);
        }
    }
    true
}

pub(super) struct SequenceLease {
    sequence_id: u32,
    registry: Arc<SequenceRegistry>,
    pub(super) manual: bool,
    release_on_drop: bool,
}

impl SequenceLease {
    pub(super) fn id(&self) -> u32 {
        self.sequence_id
    }

    /// 手动 sequence 上线或最终超时后立即隔离，避免迟到响应误配。
    pub(super) fn retire(&mut self) -> bool {
        self.release_on_drop = false;
        self.registry.retire(self.sequence_id)
    }
}

impl Drop for SequenceLease {
    fn drop(&mut self) {
        if self.release_on_drop {
            self.registry.release(self.sequence_id);
        }
    }
}

#[cfg(test)]
#[path = "sequence_tests.rs"]
mod tests;
