//! An instant shared between threads without a lock: a sequence lock over its seconds and
//! nanoseconds.
//!
//! Every atomic, the fence and the spin hint come from the parent's `sync` module, never from
//! `std::sync::atomic` directly, so a model checker can compile this file against its own atomics
//! and check all of them.

use super::sync::{AtomicI64, AtomicU32, AtomicU64, Ordering, fence, spin};
use jiff::Timestamp;

/// An instant as [`SeqLockInstant`] stores it: whole seconds before it, rounded down, and the
/// nanoseconds after those seconds.
///
/// The nanoseconds are always below one second, also for an instant before 1970, which
/// `Timestamp` itself describes with seconds and nanoseconds that are both negative. Ordered as
/// the `Timestamp` it came from: by seconds, then by nanoseconds. Comparing these needs no date
/// arithmetic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct RawInstant {
    secs: i64,
    nanos: u32,
}

const NANOS_PER_SEC: i32 = 1_000_000_000;

impl From<Timestamp> for RawInstant {
    fn from(time: Timestamp) -> Self {
        let secs = time.as_second();
        // The sub-second part carries the sign of the seconds. Borrowing a second moves a negative
        // one into `0..NANOS_PER_SEC`, so that the pair orders lexicographically. The seconds of
        // a `Timestamp` are far from `i64::MIN`, so the subtraction cannot overflow.
        let (secs, nanos) = match time.subsec_nanosecond() {
            nanos if nanos < 0 => (secs - 1, nanos + NANOS_PER_SEC),
            nanos => (secs, nanos),
        };
        Self {
            secs,
            nanos: nanos.unsigned_abs(),
        }
    }
}

impl RawInstant {
    // Every `RawInstant` comes from a valid `Timestamp`: the fields are private, built only by
    // `From`, and `SeqLockInstant` stores and reads them as one pair, so they are the seconds
    // and the `0..1_000_000_000` nanoseconds of that instant.
    #[allow(clippy::expect_used)] // Unreachable for the reason above
    pub(super) fn to_timestamp(self) -> Timestamp {
        // `nanos` is below a billion, so it fits an `i32`.
        let nanos = i32::try_from(self.nanos).expect("below one second");
        Timestamp::new(self.secs, nanos).expect("the fields of one Timestamp")
    }
}

/// A `Timestamp` that threads read without a lock and advance monotonically.
///
/// - **Reads** take no lock: a read loads the version, both fields, then the version again, and
///   retries if a write overlapped it. A read never blocks a write. A read that finds a write in
///   progress spins until it ends, which takes a few stores, unless the writing thread is
///   descheduled in between.
/// - **Writes** serialise among themselves: a write takes an odd version by compare-and-swap,
///   stores, then publishes the next even version. A second writer spins until the first is done.
/// - **Monotonic:** a write stores its instant only if that is later than the one held, decided
///   while it holds the version, so the instant never moves backwards whatever order concurrent
///   writers arrive in.
///
/// Every `Timestamp` is representable, from [`Timestamp::MIN`] to [`Timestamp::MAX`].
///
/// Aligned to 128 bytes so instants allocated next to each other and used by different threads
/// do not share a cache line, or a pair of lines that the hardware prefetches together.
#[repr(align(128))]
pub(super) struct SeqLockInstant {
    /// Even while no write is in progress; odd while one is.
    version: AtomicU64,
    /// [`RawInstant::secs`].
    secs: AtomicI64,
    /// [`RawInstant::nanos`].
    nanos: AtomicU32,
}

impl SeqLockInstant {
    pub(super) fn new(time: Timestamp) -> Self {
        let RawInstant { secs, nanos } = time.into();
        Self {
            version: AtomicU64::new(0),
            secs: AtomicI64::new(secs),
            nanos: AtomicU32::new(nanos),
        }
    }

    /// The instant held.
    pub(super) fn load(&self) -> Timestamp {
        self.load_raw().to_timestamp()
    }

    fn load_raw(&self) -> RawInstant {
        loop {
            // Acquire: once this reads a writer's closing version, the fields it published are
            // visible.
            let before = self.version.load(Ordering::Acquire);
            if before.is_multiple_of(2) {
                let secs = self.secs.load(Ordering::Relaxed);
                let nanos = self.nanos.load(Ordering::Relaxed);
                // If either load read a store of a write after `before`, that store follows the
                // write's release fence, so this fence makes the write's odd version visible to the
                // check below, which then fails.
                fence(Ordering::Acquire);
                if self.version.load(Ordering::Relaxed) == before {
                    return RawInstant { secs, nanos };
                }
            }
            spin();
        }
    }

    /// Moves the instant to `time` if `time` is later than the instant held, and returns the
    /// instant held before.
    pub(super) fn advance(&self, time: RawInstant) -> RawInstant {
        // The instant only moves forwards, so a `time` no later than one read is no later than
        // the instant held now: no write needed.
        let current = self.load_raw();
        if time <= current {
            return current;
        }

        let version = self.lock();
        // The previous writer's stores are visible: `lock` acquired the version it published.
        let held = RawInstant {
            secs: self.secs.load(Ordering::Relaxed),
            nanos: self.nanos.load(Ordering::Relaxed),
        };
        if time > held {
            self.secs.store(time.secs, Ordering::Relaxed);
            self.nanos.store(time.nanos, Ordering::Relaxed);
        }
        // Release: a reader or writer that acquires this version sees the stores above.
        self.version
            .store(version.wrapping_add(2), Ordering::Release);
        held
    }

    /// Takes the version from even to odd, excluding other writers, and returns the even version
    /// it took.
    fn lock(&self) -> u64 {
        loop {
            let version = self.version.load(Ordering::Relaxed);
            if version.is_multiple_of(2)
                && self
                    .version
                    .compare_exchange_weak(
                        version,
                        version.wrapping_add(1),
                        Ordering::Acquire,
                        Ordering::Relaxed,
                    )
                    .is_ok()
            {
                // Orders the odd version before the field stores that follow, for `load`'s fence.
                fence(Ordering::Release);
                return version;
            }
            spin();
        }
    }
}
