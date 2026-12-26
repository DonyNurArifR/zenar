//! Heap accounting for the benchmark suite. Shared by the suite example and the library's test build, through
//! `#[path]` includes, so that there is one implementation. Compiled only with the `bench-heap` feature. Normal
//! builds, tests and latency runs use the system allocator and never see this file.
//!
//! The counters are signed. Memory allocated before the counter was installed and freed afterwards then reduces the
//! running total rather than wrapping it, and every reported value is a difference between two readings, so that
//! offset cancels. The counting can be switched off for the whole process (`set_counting(false)`) to measure the
//! allocator's own overhead; the switch must be set before the measured work starts and not changed during it,
//! because an allocation made while counting is on and freed while it is off would leave the total out of balance.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU64, Ordering};

pub struct Counting;

static COUNTING: AtomicBool = AtomicBool::new(true);
static HEAP: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);

/// Enables or disables the counting for the process. Call before the measured work starts.
pub fn set_counting(on: bool) {
    COUNTING.store(on, Ordering::SeqCst);
}

/// Whether counting is on for this process.
#[allow(dead_code)]
pub fn counting() -> bool {
    COUNTING.load(Ordering::Relaxed)
}

/// Bytes currently allocated, as counted. The absolute value includes allocations made before the counter was
/// active; use differences.
pub fn current() -> isize {
    HEAP.load(Ordering::Relaxed)
}

/// The highest value of `current` since the last `reset_peak`.
pub fn peak() -> isize {
    PEAK.load(Ordering::Relaxed)
}

/// Starts a new peak at the current level.
pub fn reset_peak() {
    PEAK.store(HEAP.load(Ordering::Relaxed), Ordering::Relaxed);
}

/// Allocation calls (allocations and reallocations) counted so far.
pub fn allocations() -> u64 {
    ALLOCS.load(Ordering::Relaxed)
}

/// Bytes requested by counted allocation calls so far.
pub fn allocated_bytes() -> u64 {
    ALLOC_BYTES.load(Ordering::Relaxed)
}

#[inline]
fn add(size: usize) {
    let now = HEAP.fetch_add(size as isize, Ordering::Relaxed) + size as isize;
    PEAK.fetch_max(now, Ordering::Relaxed);
    ALLOCS.fetch_add(1, Ordering::Relaxed);
    ALLOC_BYTES.fetch_add(size as u64, Ordering::Relaxed);
}

#[inline]
fn sub(size: usize) {
    HEAP.fetch_sub(size as isize, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            add(layout.size());
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            add(layout.size());
        }
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if COUNTING.load(Ordering::Relaxed) {
            sub(layout.size());
        }
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            // The new block is counted before the old one is released, so the peak includes both, as it does
            // while both exist in the allocator.
            add(new_size);
            sub(layout.size());
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;
