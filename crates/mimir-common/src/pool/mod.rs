//! Ported from github.com/grafana/mimir/pkg/util/pool (bucketed_pool.go, pool.go,
//! fast_releasing_pool.go, tracking.go), which in turn ports prometheus/thanos pool code.

use std::any::Any;
use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

/// Pool interface matching Go pool.Interface (same shape as sync.Pool).
pub trait Interface: Send + Sync + fmt::Debug {
    fn put(&self, value: Box<dyn Any + Send>);
    fn get(&self) -> Option<Box<dyn Any + Send>>;
}

/// A pool that drops every value.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopPool;

impl Interface for NoopPool {
    fn put(&self, _value: Box<dyn Any + Send>) {}
    fn get(&self) -> Option<Box<dyn Any + Send>> {
        None
    }
}

/// A sync.Pool-like pool backed by a mutex-protected stack.
#[derive(Debug, Default)]
pub struct SyncPool {
    values: Mutex<Vec<Box<dyn Any + Send>>>,
}

impl Interface for SyncPool {
    fn put(&self, value: Box<dyn Any + Send>) {
        self.values
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(value);
    }

    fn get(&self) -> Option<Box<dyn Any + Send>> {
        self.values.lock().unwrap_or_else(|p| p.into_inner()).pop()
    }
}

/// Wraps another pool and tracks outstanding gets and total gets.
#[derive(Debug)]
pub struct TrackedPool {
    pub parent: Arc<dyn Interface>,
    pub balance: AtomicI64,
    pub gets: AtomicI64,
}

impl TrackedPool {
    pub fn new(parent: Arc<dyn Interface>) -> Self {
        Self {
            parent,
            balance: AtomicI64::new(0),
            gets: AtomicI64::new(0),
        }
    }

    pub fn reset(&self) {
        self.balance.store(0, Ordering::SeqCst);
        self.gets.store(0, Ordering::SeqCst);
    }
}

impl Interface for TrackedPool {
    fn put(&self, value: Box<dyn Any + Send>) {
        self.balance.fetch_sub(1, Ordering::SeqCst);
        self.parent.put(value);
    }

    fn get(&self) -> Option<Box<dyn Any + Send>> {
        self.balance.fetch_add(1, Ordering::SeqCst);
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.parent.get()
    }
}

/// Bucketed pool for variable-size slices with power-of-two buckets.
pub struct BucketedPool<T> {
    buckets: Vec<Mutex<Vec<Vec<T>>>>,
    max_size: usize,
    make: Box<dyn Fn(usize) -> Vec<T> + Send + Sync>,
}

impl<T: Send + 'static> BucketedPool<T> {
    pub fn new(max_size: usize, make: impl Fn(usize) -> Vec<T> + Send + Sync + 'static) -> Self {
        assert!(max_size > 1, "invalid maximum pool size");
        assert!(
            is_power_of_two(max_size as i64),
            "bucket maxSize is not a power of two"
        );
        let bucket_count = usize::BITS as usize - max_size.leading_zeros() as usize;
        Self {
            buckets: (0..bucket_count).map(|_| Mutex::new(Vec::new())).collect(),
            max_size,
            make: Box::new(make),
        }
    }

    /// Returns a slice with capacity >= size and a power-of-two capacity.
    pub fn get(&self, size: usize) -> Vec<T> {
        if size == 0 {
            return Vec::new();
        }
        let bucket_index = usize::BITS as usize - (size - 1).leading_zeros() as usize;
        if bucket_index >= self.buckets.len() {
            return (self.make)(1 << bucket_index);
        }
        let mut bucket = self.buckets[bucket_index]
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match bucket.pop() {
            Some(mut v) => {
                v.clear();
                v
            }
            None => (self.make)(1 << bucket_index),
        }
    }

    /// Returns a slice to the matching bucket. Non-power-of-two/foreign slices are ignored.
    pub fn put(&self, mut value: Vec<T>) {
        let size = value.capacity();
        if size == 0 || size > self.max_size {
            return;
        }
        let bucket_index = usize::BITS as usize - (size - 1).leading_zeros() as usize;
        if bucket_index >= self.buckets.len() || size != (1 << bucket_index) {
            return;
        }
        value.clear();
        self.buckets[bucket_index]
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(value);
    }
}

pub fn is_power_of_two(n: i64) -> bool {
    (n & (n - 1)) == 0
}

struct SlabData<T> {
    slab: Vec<T>,
    len: usize,
}

struct SlabOwner<T> {
    data: Mutex<SlabData<T>>,
}

impl<T: Clone + Default> SlabOwner<T> {
    fn new(slab: Vec<T>) -> Self {
        Self {
            data: Mutex::new(SlabData { slab, len: 0 }),
        }
    }

    fn len(&self) -> usize {
        self.data.lock().unwrap_or_else(|p| p.into_inner()).len
    }

    fn capacity(&self) -> usize {
        self.data
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .slab
            .capacity()
    }

    fn total_len(&self) -> usize {
        self.data
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .slab
            .len()
    }

    fn take(&self) -> (Vec<T>, usize) {
        let mut data = self.data.lock().unwrap_or_else(|p| p.into_inner());
        let slab = std::mem::take(&mut data.slab);
        let len = std::mem::replace(&mut data.len, 0);
        (slab, len)
    }

    fn copy_range(&self, start: usize, len: usize) -> Vec<T> {
        let data = self.data.lock().unwrap_or_else(|p| p.into_inner());
        data.slab[start..start + len].to_vec()
    }

    fn advance(&self, size: usize) -> usize {
        let mut data = self.data.lock().unwrap_or_else(|p| p.into_inner());
        let start = data.len;
        data.len += size;
        start
    }
}

/// A slice handed out by SlabPool or FastReleasingSlabPool.
#[derive(Clone, PartialEq, Eq)]
pub struct PooledSlice<T> {
    data: Vec<T>,
}

impl<T> PooledSlice<T> {
    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

impl<T> Deref for PooledSlice<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        &self.data
    }
}

impl<T> DerefMut for PooledSlice<T> {
    fn deref_mut(&mut self) -> &mut [T] {
        &mut self.data
    }
}

impl<T: fmt::Debug> fmt::Debug for PooledSlice<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.data.fmt(f)
    }
}

pub struct SlabPool<T> {
    delegate: Arc<dyn Interface>,
    slab_size: usize,
    slabs: Vec<Arc<SlabOwner<T>>>,
}

impl<T: Send + Clone + Default + 'static> SlabPool<T> {
    pub fn new(delegate: Arc<dyn Interface>, slab_size: usize) -> Self {
        Self {
            delegate,
            slab_size,
            slabs: Vec::new(),
        }
    }

    pub fn slab_count(&self) -> usize {
        self.slabs.len()
    }

    pub fn slab_len_cap(&self, index: usize) -> Option<(usize, usize)> {
        self.slabs.get(index).map(|s| (s.len(), s.capacity()))
    }

    pub fn release(&mut self) {
        for slab in self.slabs.drain(..) {
            let (value, _) = slab.take();
            self.delegate.put(Box::new(value));
        }
    }

    pub fn get(&mut self, size: usize) -> PooledSlice<T> {
        const LOOKBACK: usize = 3;
        if size == 0 {
            return PooledSlice { data: Vec::new() };
        }
        if size > self.slab_size {
            return PooledSlice {
                data: vec![T::default(); size],
            };
        }
        let mut chosen = None;
        for i in (0..self.slabs.len()).rev().take(LOOKBACK) {
            let slab = &self.slabs[i];
            if slab.capacity() - slab.len() >= size {
                chosen = Some(i);
                break;
            }
        }
        let index = match chosen {
            Some(i) => i,
            None => {
                let mut slab = match self.delegate.get() {
                    Some(value) => match value.downcast::<Vec<T>>() {
                        Ok(v) => *v,
                        Err(_) => Vec::new(),
                    },
                    None => Vec::new(),
                };
                if slab.capacity() < self.slab_size {
                    slab = Vec::with_capacity(self.slab_size);
                }
                slab.clear();
                slab.resize(self.slab_size, T::default());
                self.slabs.push(Arc::new(SlabOwner::new(slab)));
                self.slabs.len() - 1
            }
        };
        let slab = &self.slabs[index];
        let start = slab.advance(size);
        PooledSlice {
            data: slab.copy_range(start, size),
        }
    }
}

pub struct SafeSlabPool<T>(Mutex<SlabPool<T>>);

impl<T: Send + Clone + Default + 'static> SafeSlabPool<T> {
    pub fn new(delegate: Arc<dyn Interface>, slab_size: usize) -> Self {
        Self(Mutex::new(SlabPool::new(delegate, slab_size)))
    }

    pub fn release(&self) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).release();
    }

    pub fn get(&self, size: usize) -> PooledSlice<T> {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).get(size)
    }
}

pub struct SafeSlabPoolAllocator {
    pool: Arc<SafeSlabPool<u8>>,
}

impl SafeSlabPoolAllocator {
    pub fn new(pool: Arc<SafeSlabPool<u8>>) -> Self {
        Self { pool }
    }

    pub fn get(&self, size: usize) -> PooledSlice<u8> {
        self.pool.get(size)
    }

    pub fn put(&self, _value: &PooledSlice<u8>) {}
}

struct TrackedSlab<T> {
    slab: Arc<SlabOwner<T>>,
    references: usize,
    next_free_index: usize,
}

/// Slab pool that releases individual slabs when their last slice is released.
pub struct FastReleasingSlabPool<T> {
    delegate: Arc<dyn Interface>,
    slab_size: usize,
    inner: Mutex<FastReleasingInner<T>>,
}

struct FastReleasingInner<T> {
    slabs: Vec<Option<TrackedSlab<T>>>,
}

impl<T: Send + Clone + Default + 'static> FastReleasingSlabPool<T> {
    pub fn new(delegate: Arc<dyn Interface>, slab_size: usize) -> Self {
        Self {
            delegate,
            slab_size,
            inner: Mutex::new(FastReleasingInner { slabs: vec![None] }),
        }
    }

    pub fn release(&self, slab_id: usize) {
        if slab_id == 0 {
            return;
        }
        let value = {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            let slot = inner
                .slabs
                .get_mut(slab_id)
                .unwrap_or_else(|| panic!("invalid slab id: {slab_id}"));
            let ts = slot.take().unwrap_or_else(|| panic!("nil slab"));
            if ts.references == 0 {
                panic!("invalid reference count: 0");
            }
            let mut ts = ts;
            ts.references -= 1;
            if ts.references == 0 {
                Some(ts.slab.take().0)
            } else {
                *slot = Some(ts);
                None
            }
        };
        if let Some(value) = value {
            self.delegate.put(Box::new(value));
        }
    }

    pub fn get(&self, size: usize) -> (PooledSlice<T>, usize) {
        const FREE_SLAB_CHECKS: usize = 3;
        if size == 0 {
            return (PooledSlice { data: Vec::new() }, 0);
        }
        if size > self.slab_size {
            return (
                PooledSlice {
                    data: vec![T::default(); size],
                },
                0,
            );
        }
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let mut slab_id = 0;
        for sid in (0..inner.slabs.len()).rev().take(FREE_SLAB_CHECKS) {
            if let Some(s) = &inner.slabs[sid] {
                if s.slab.capacity() - s.next_free_index >= size {
                    slab_id = sid;
                    break;
                }
            }
        }
        if slab_id == 0 {
            let mut slab = match self.delegate.get() {
                Some(value) => match value.downcast::<Vec<T>>() {
                    Ok(v) => *v,
                    Err(_) => Vec::new(),
                },
                None => Vec::new(),
            };
            if slab.capacity() < self.slab_size {
                slab = Vec::with_capacity(self.slab_size);
            }
            slab.clear();
            slab.resize(self.slab_size, T::default());
            inner.slabs.push(Some(TrackedSlab {
                slab: Arc::new(SlabOwner::new(slab)),
                references: 0,
                next_free_index: 0,
            }));
            slab_id = inner.slabs.len() - 1;
        }
        let ts = inner.slabs[slab_id]
            .as_mut()
            .unwrap_or_else(|| unreachable!("slab just created"));
        let start = ts.next_free_index;
        ts.next_free_index += size;
        ts.references += 1;
        let data = ts.slab.copy_range(start, size);
        (PooledSlice { data }, slab_id)
    }

    pub fn slab_len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .slabs
            .len()
    }

    pub fn slab_is_nil(&self, index: usize) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .slabs
            .get(index)
            .map(Option::is_none)
            .unwrap_or(false)
    }

    pub fn slab_references(&self, index: usize) -> Option<usize> {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .slabs
            .get(index)
            .and_then(|s| s.as_ref().map(|s| s.references))
    }

    pub fn slab_next_free_index(&self, index: usize) -> Option<usize> {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .slabs
            .get(index)
            .and_then(|s| s.as_ref().map(|s| s.next_free_index))
    }

    pub fn slab_info(&self, index: usize) -> Option<(usize, usize, usize)> {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.slabs.get(index).and_then(|s| {
            s.as_ref()
                .map(|s| (s.slab.total_len(), s.next_free_index, s.references))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_func(size: usize) -> Vec<i64> {
        Vec::with_capacity(size)
    }

    fn run_bucket_tests(return_to_pool: bool) {
        let cases = [
            (0, 0),
            (1, 1),
            (3, 4),
            (4, 4),
            (5, 8),
            (6, 8),
            (8, 8),
            (16, 16),
            (20, 32),
        ];
        let pool = BucketedPool::new(16, make_func);
        for (size, expected_cap) in cases {
            let mut ret = pool.get(size);
            assert_eq!(expected_cap, ret.capacity());
            assert_eq!(0, ret.len());
            if return_to_pool {
                if ret.capacity() > 0 {
                    ret.push(123);
                }
                pool.put(ret);
            }
        }
    }

    // Upstream: pkg/util/pool/bucketed_pool_test.go::TestBucketedPool_HappyPath
    #[test]
    fn test_bucketed_pool_happy_path() {
        run_bucket_tests(true);
        run_bucket_tests(false);
    }

    // Upstream: pkg/util/pool/bucketed_pool_test.go::TestBucketedPool_SliceNotAlignedToBuckets
    #[test]
    fn test_bucketed_pool_slice_not_aligned_to_buckets() {
        let pool = BucketedPool::new(1024, make_func);
        pool.put(Vec::with_capacity(5));
        let s = pool.get(6);
        assert_eq!(8, s.capacity());
        assert_eq!(0, s.len());
    }

    // Upstream: pkg/util/pool/bucketed_pool_test.go::TestBucketedPool_PutEmptySlice
    #[test]
    fn test_bucketed_pool_put_empty_slice() {
        let pool = BucketedPool::new(1024, make_func);
        pool.put(Vec::new());
        let s = pool.get(1);
        assert_eq!(1, s.capacity());
        assert_eq!(0, s.len());
    }

    // Upstream: pkg/util/pool/bucketed_pool_test.go::TestBucketedPool_PutNilSlice
    #[test]
    fn test_bucketed_pool_put_nil_slice() {
        let pool = BucketedPool::new(1024, make_func);
        pool.put(Vec::new());
        let s = pool.get(1);
        assert_eq!(1, s.capacity());
        assert_eq!(0, s.len());
    }

    // Upstream: pkg/util/pool/bucketed_pool_test.go::TestBucketedPool_PutSliceLargerThanMaximum
    #[test]
    fn test_bucketed_pool_put_slice_larger_than_maximum() {
        let pool = BucketedPool::new(64, make_func);
        let s1: Vec<i64> = vec![0; 101];
        pool.put(s1.clone());
        let mut s2 = pool.get(101);
        assert_eq!(128, s2.capacity());
        s2.resize(101, 0);
        assert_ne!(&s1[0] as *const _, &s2[0] as *const _);
    }

    // Upstream: pkg/util/pool/bucketed_pool_test.go::TestBucketedPool_GetSizeCloseToMax
    #[test]
    fn test_bucketed_pool_get_size_close_to_max() {
        let pool = BucketedPool::new(131072, make_func);
        let s = pool.get(86401);
        assert_eq!(131072, s.capacity());
        assert_eq!(0, s.len());
    }

    // Upstream: pkg/util/pool/bucketed_pool_test.go::TestIsPowerOfTwo
    #[test]
    fn test_is_power_of_two() {
        for (input, expected) in [
            (-2, false),
            (1, true),
            (2, true),
            (3, false),
            (4, true),
            (5, false),
            (6, false),
            (7, false),
            (8, true),
            (16, true),
            (32, true),
            (1023, false),
            (1024, true),
            ((1 << 12) - 1, false),
            (1 << 12, true),
        ] {
            assert_eq!(expected, is_power_of_two(input), "isPowerOfTwo({input})");
        }
    }

    // Upstream: pkg/util/pool/pool_test.go::TestSlabPool
    #[test]
    fn test_slab_pool() {
        let delegate = Arc::new(TrackedPool::new(Arc::new(SyncPool::default())));
        let mut slab_pool = SlabPool::<u8>::new(delegate.clone(), 10);

        let mut slice_a = slab_pool.get(5);
        assert_eq!(5, slice_a.len());
        slice_a.copy_from_slice(b"12345");
        let mut slice_b = slab_pool.get(5);
        slice_b.copy_from_slice(b"67890");
        assert_eq!(b"12345", &*slice_a);
        assert_eq!(b"67890", &*slice_b);
        assert_eq!(1, slab_pool.slab_count());
        assert_eq!(Some((10, 10)), slab_pool.slab_len_cap(0));
        slab_pool.release();
        assert_eq!(0, delegate.balance.load(Ordering::SeqCst));
        assert!(delegate.gets.load(Ordering::SeqCst) > 0);

        let mut slab_pool = SlabPool::<u8>::new(delegate.clone(), 10);
        let mut slice_a = slab_pool.get(5);
        slice_a.copy_from_slice(b"12345");
        assert_eq!(Some((5, 10)), slab_pool.slab_len_cap(0));
        let mut slice_b = slab_pool.get(6);
        slice_b.copy_from_slice(b"67890-");
        assert_eq!(2, slab_pool.slab_count());
        assert_eq!(Some((5, 10)), slab_pool.slab_len_cap(0));
        assert_eq!(Some((6, 10)), slab_pool.slab_len_cap(1));
        let mut slice_c = slab_pool.get(3);
        slice_c.copy_from_slice(b"abc");
        assert_eq!(Some((9, 10)), slab_pool.slab_len_cap(1));
        let mut slice_d = slab_pool.get(3);
        slice_d.copy_from_slice(b"def");
        assert_eq!(Some((8, 10)), slab_pool.slab_len_cap(0));
        assert_eq!(Some((9, 10)), slab_pool.slab_len_cap(1));
        assert_eq!(b"12345", &*slice_a);
        assert_eq!(b"67890-", &*slice_b);
        assert_eq!(b"abc", &*slice_c);
        assert_eq!(b"def", &*slice_d);
        slab_pool.release();
        assert_eq!(0, delegate.balance.load(Ordering::SeqCst));
    }

    // Upstream: pkg/util/pool/pool_test.go::TestSlabPool_Fuzzy
    #[test]
    fn test_slab_pool_fuzzy() {
        let delegate = Arc::new(TrackedPool::new(Arc::new(SyncPool::default())));
        for _ in 0..100 {
            let mut slab_pool = SlabPool::<u8>::new(delegate.clone(), 100);
            let mut slices = Vec::new();
            let mut expected = Vec::new();
            for n in 0..100usize {
                let size = 1 + (n * 37 + 11) % 109;
                let mut slice = slab_pool.get(size);
                let data: Vec<u8> = (0..size).map(|i| (i as u8).wrapping_mul(31)).collect();
                slice.copy_from_slice(&data);
                slices.push(slice);
                expected.push(data);
            }
            for (slice, data) in slices.iter().zip(&expected) {
                assert_eq!(&data[..], &slice[..]);
            }
            drop(slices);
            slab_pool.release();
            assert_eq!(0, delegate.balance.load(Ordering::SeqCst));
            assert!(delegate.gets.load(Ordering::SeqCst) > 0);
        }
    }

    // Upstream: pkg/util/pool/fast_releasing_pool_test.go::TestFastReleasingSlabPool
    #[test]
    fn test_fast_releasing_slab_pool() {
        let delegate = Arc::new(TrackedPool::new(Arc::new(SyncPool::default())));
        let slab_pool = FastReleasingSlabPool::<u8>::new(delegate.clone(), 10);
        let (mut a, id_a) = slab_pool.get(5);
        assert_eq!(5, a.len());
        assert_eq!(1, id_a);
        a.copy_from_slice(b"12345");
        let (mut b, id_b) = slab_pool.get(5);
        b.copy_from_slice(b"67890");
        assert!(id_b > 0);
        assert_eq!(b"12345", &*a);
        assert_eq!(b"67890", &*b);
        assert_eq!(2, slab_pool.slab_len());
        assert!(slab_pool.slab_is_nil(0));
        assert_eq!(Some(2), slab_pool.slab_references(1));
        assert_eq!(Some(10), slab_pool.slab_next_free_index(1));
        slab_pool.release(id_a);
        assert_eq!(Some(1), slab_pool.slab_references(1));
        slab_pool.release(id_b);
        assert!(slab_pool.slab_is_nil(1));
        let (mut c, id_c) = slab_pool.get(5);
        c.copy_from_slice(b"abcde");
        assert!(id_c > 0);
        assert_eq!(Some(1), slab_pool.slab_references(2));
        assert_eq!(Some(5), slab_pool.slab_next_free_index(2));
        slab_pool.release(id_c);
        assert!(slab_pool.slab_is_nil(2));
        assert_eq!(0, delegate.balance.load(Ordering::SeqCst));
        assert_eq!(2, delegate.gets.load(Ordering::SeqCst));

        let slab_pool = FastReleasingSlabPool::<u8>::new(delegate.clone(), 10);
        let (mut a, _) = slab_pool.get(5);
        a.copy_from_slice(b"12345");
        assert_eq!(Some((10, 5, 1)), slab_pool.slab_info(1));
        let (mut b, _) = slab_pool.get(6);
        b.copy_from_slice(b"67890-");
        assert!(slab_pool.slab_is_nil(0));
        assert_eq!(Some((10, 5, 1)), slab_pool.slab_info(1));
        assert_eq!(Some((10, 6, 1)), slab_pool.slab_info(2));
        let (mut c, _) = slab_pool.get(3);
        c.copy_from_slice(b"abc");
        assert_eq!(Some((10, 9, 2)), slab_pool.slab_info(2));
        let (mut d, _) = slab_pool.get(3);
        d.copy_from_slice(b"def");
        assert_eq!(Some((10, 8, 2)), slab_pool.slab_info(1));
        assert_eq!(Some((10, 9, 2)), slab_pool.slab_info(2));
        assert_eq!(b"12345", &*a);
        assert_eq!(b"67890-", &*b);
        assert_eq!(b"abc", &*c);
        assert_eq!(b"def", &*d);
        slab_pool.release(1);
        slab_pool.release(2);
        slab_pool.release(2);
        slab_pool.release(1);
        assert!(slab_pool.slab_is_nil(1));
        assert!(slab_pool.slab_is_nil(2));
        assert_eq!(0, delegate.balance.load(Ordering::SeqCst));
        assert!(delegate.gets.load(Ordering::SeqCst) > 0);

        slab_pool.release(0);
    }

    // Upstream: pkg/util/pool/fast_releasing_pool_test.go::TestFastReleasingSlabPool_Fuzzy
    #[test]
    fn test_fast_releasing_slab_pool_fuzzy() {
        let delegate = Arc::new(TrackedPool::new(Arc::new(SyncPool::default())));
        for run in 0..100u64 {
            let slab_pool = FastReleasingSlabPool::<u8>::new(delegate.clone(), 100);
            let mut slices = Vec::new();
            for n in 0..100usize {
                let size = 1 + (n * 37 + run as usize * 13) % 109;
                let (mut slice, slab_id) = slab_pool.get(size);
                let data: Vec<u8> = (0..size).map(|i| (i as u8).wrapping_mul(31)).collect();
                slice.copy_from_slice(&data);
                slices.push((slice, slab_id, data));
            }
            for (slice, _, data) in &slices {
                assert_eq!(&data[..], &slice[..]);
            }
            for (_, slab_id, _) in slices {
                slab_pool.release(slab_id);
            }
        }
        assert_eq!(0, delegate.balance.load(Ordering::SeqCst));
    }
}
