//! 跨连接共享的 UDH reference 池及重组域冷却管理。

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use parking_lot::{Mutex as PkMutex, MutexGuard as PkMutexGuard};

const UDH_REFERENCE_BUCKET_COUNT: usize = 4096;
pub(super) const DEFAULT_UDH_REFERENCE_COOLDOWN: Duration = Duration::from_secs(300);
pub(super) const MAX_UDH_REFERENCE_COOLDOWN: Duration = Duration::from_secs(24 * 60 * 60);

pub(super) static UDH_REFERENCE_POOL: LazyLock<Arc<UdhReferencePool>> =
    LazyLock::new(|| Arc::new(UdhReferencePool::new()));
#[derive(Default)]
struct UdhReferenceBucket {
    active: [u64; 4],
    cooling: [u64; 4],
    cooldowns: BinaryHeap<Reverse<(Instant, u8)>>,
}

pub(super) struct UdhReferencePool {
    /// 每个 bucket 独立加锁：长短信的 acquire 要求“同一 reference 在所有相关
    /// bucket 同时可用”，按 bucket_id 升序同时持锁避免死锁；release 逐 bucket
    /// 加锁即可。不同重组域（源/目的地组合哈希到不同 bucket）不再竞争同一把锁。
    buckets: Vec<PkMutex<UdhReferenceBucket>>,
    hash_builder: RandomState,
}

pub(super) struct UdhReferenceLease {
    pool: Option<Arc<UdhReferencePool>>,
    bucket_ids: Box<[usize]>,
    reference: u8,
    cooldown: Duration,
    exposed: AtomicBool,
}

impl UdhReferencePool {
    fn new() -> Self {
        UdhReferencePool {
            buckets: (0..UDH_REFERENCE_BUCKET_COUNT)
                .map(|_| PkMutex::new(UdhReferenceBucket::default()))
                .collect(),
            hash_builder: RandomState::new(),
        }
    }

    pub(super) fn bucket_ids(&self, src_id: &str, destinations: &[String]) -> Box<[usize]> {
        let source = normalize_udh_address(src_id);
        let mut bucket_ids = Vec::with_capacity(destinations.len().max(1));
        if destinations.is_empty() {
            bucket_ids.push(self.bucket_id(&source, &[0; 21]));
        } else {
            bucket_ids.extend(
                destinations.iter().map(|destination| {
                    self.bucket_id(&source, &normalize_udh_address(destination))
                }),
            );
            bucket_ids.sort_unstable();
            bucket_ids.dedup();
        }
        bucket_ids.into_boxed_slice()
    }

    fn bucket_id(&self, source: &[u8; 21], destination: &[u8; 21]) -> usize {
        let mut hasher = self.hash_builder.build_hasher();
        source.hash(&mut hasher);
        destination.hash(&mut hasher);
        (hasher.finish() as usize) & (UDH_REFERENCE_BUCKET_COUNT - 1)
    }

    pub(super) fn try_acquire(
        self: &Arc<Self>,
        bucket_ids: Box<[usize]>,
        preferred: u8,
        cooldown: Duration,
    ) -> Option<Arc<UdhReferenceLease>> {
        self.try_acquire_at(bucket_ids, preferred, cooldown, Instant::now())
    }

    fn try_acquire_at(
        self: &Arc<Self>,
        bucket_ids: Box<[usize]>,
        preferred: u8,
        cooldown: Duration,
        now: Instant,
    ) -> Option<Arc<UdhReferenceLease>> {
        // 排序去重后按升序同时持锁：多线程并发 acquire 不会因加锁顺序交叉而死锁。
        let mut ids = bucket_ids.into_vec();
        ids.sort_unstable();
        ids.dedup();
        let mut guards: Vec<PkMutexGuard<'_, UdhReferenceBucket>> = ids
            .iter()
            .map(|&bucket_id| self.buckets[bucket_id].lock())
            .collect();
        for guard in guards.iter_mut() {
            purge_udh_cooldowns(guard, now);
        }

        for offset in 0..=u8::MAX {
            let reference = preferred.wrapping_add(offset);
            if guards
                .iter()
                .all(|guard| !udh_reference_is_set(guard, reference))
            {
                for guard in guards.iter_mut() {
                    set_udh_reference(&mut guard.active, reference);
                }
                return Some(Arc::new(UdhReferenceLease {
                    pool: Some(self.clone()),
                    bucket_ids: ids.into_boxed_slice(),
                    reference,
                    cooldown,
                    exposed: AtomicBool::new(false),
                }));
            }
        }
        None
    }

    fn release(&self, lease: &UdhReferenceLease, now: Instant) {
        let exposed = lease.exposed.load(Ordering::Acquire);
        let deadline = exposed.then(|| now.checked_add(lease.cooldown)).flatten();
        // 逐 bucket 加锁：各 bucket 的位图更新相互独立，无需同时持锁。
        for &bucket_id in lease.bucket_ids.iter() {
            let mut bucket = self.buckets[bucket_id].lock();
            clear_udh_reference(&mut bucket.active, lease.reference);
            if exposed {
                set_udh_reference(&mut bucket.cooling, lease.reference);
                if let Some(deadline) = deadline {
                    bucket.cooldowns.push(Reverse((deadline, lease.reference)));
                }
            }
        }
    }
}

impl UdhReferenceLease {
    fn release_at(&mut self, now: Instant) {
        if let Some(pool) = self.pool.take() {
            pool.release(self, now);
        }
    }

    pub(super) fn reference(&self) -> u8 {
        self.reference
    }

    pub(super) fn mark_exposed(&self) {
        self.exposed.store(true, Ordering::Release);
    }
}

impl Drop for UdhReferenceLease {
    fn drop(&mut self) {
        self.release_at(Instant::now());
    }
}

fn normalize_udh_address(value: &str) -> [u8; 21] {
    let mut normalized = [0u8; 21];
    let bytes = value.as_bytes();
    let length = bytes.len().min(normalized.len());
    normalized[..length].copy_from_slice(&bytes[..length]);
    normalized
}

fn udh_reference_position(reference: u8) -> (usize, u64) {
    let index = reference as usize;
    (index / 64, 1u64 << (index % 64))
}

fn udh_reference_is_set(bucket: &UdhReferenceBucket, reference: u8) -> bool {
    let (word, mask) = udh_reference_position(reference);
    (bucket.active[word] | bucket.cooling[word]) & mask != 0
}

fn set_udh_reference(bitmap: &mut [u64; 4], reference: u8) {
    let (word, mask) = udh_reference_position(reference);
    bitmap[word] |= mask;
}

fn clear_udh_reference(bitmap: &mut [u64; 4], reference: u8) {
    let (word, mask) = udh_reference_position(reference);
    bitmap[word] &= !mask;
}

fn purge_udh_cooldowns(bucket: &mut UdhReferenceBucket, now: Instant) {
    while let Some(Reverse((deadline, reference))) = bucket.cooldowns.peek().copied() {
        if deadline > now {
            break;
        }
        bucket.cooldowns.pop();
        clear_udh_reference(&mut bucket.cooling, reference);
    }
}

#[cfg(test)]
#[path = "udh_tests.rs"]
mod tests;
