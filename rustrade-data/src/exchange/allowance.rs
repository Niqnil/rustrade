//! A request allowance shared across clients and programs: at most a set number of requests in
//! any rolling window, counted in a file that every [`RequestAllowance`] naming it shares.
//!
//! Some providers allow a key only so many requests a day (a free Alpha Vantage key allows 25)
//! and refuse the rest. A client's own pace cannot see the requests other clients and programs
//! send with the same key. A [`RequestAllowance`] keeps the times of the requests sent in a file
//! the caller names, so every client and program that opens the same file counts the same
//! requests, across restarts too.
//!
//! # How it counts
//! - **A sliding window.** A request is allowed while fewer than `limit` requests were recorded
//!   in the `window` before it. When the allowance is used up, the next request is allowed once
//!   the oldest of the last `limit` requests is a whole window old
//!   ([`AllowanceError::Exhausted`] carries that time).
//! - **Every request sent counts**, whatever its answer, including a request the provider then
//!   refuses or that fails in transport. It is recorded just before it is sent and never given
//!   back. A request refused here is not sent and not recorded.
//! - **Wall-clock time.** The file is read by other programs and after restarts, so it holds wall-
//!   clock times (UTC). A clock stepped back leaves recorded requests dated in the future; they
//!   still count, until they are a window old by the new clock.
//!
//! # Known limits
//! - **It approximates the provider's count; it does not mirror it.** A provider that does not say
//!   when its day resets may count over another window, and requests sent with the same key
//!   without this file (another machine, a browser) are not seen. A provider's refusal is not fed
//!   back into the file.
//! - **One host.** The file is guarded by an advisory lock on `<path>.lock`, which every
//!   [`RequestAllowance`] takes, so the processes sharing a file must run on one machine, with the
//!   file on a local file system. Network file systems (NFS, SMB) are not supported. A program
//!   that writes the file without taking the lock is not guarded against.
//! - **No bound on the wait for the lock.** The lock is held only while the file is read and
//!   replaced, but a program stopped while holding it (by a debugger, say) makes every other
//!   opener wait until it is resumed or ends, each wait on a blocking thread.
//! - **The window is fixed per file.** The file records its window, and opening it with another
//!   window is an error ([`AllowanceError::WindowMismatch`]): counting it over a shorter window
//!   would drop requests other programs still count. The limit is the opener's own; programs may
//!   share a file with different limits.
//! - **A directory only the sharing programs can write.** Anyone who can write the directory can
//!   change the count or break the lock, so keep the file in a directory of your own, such as a
//!   per-user state directory, never one every user can write (`/tmp`, `/var/tmp`). The temporary
//!   file is created afresh each time and never written through a link someone left in its place.
//!
//! # Example
//! ```no_run
//! use rustrade_data::exchange::allowance::{AllowanceError, RequestAllowance};
//! use std::{num::NonZeroU32, time::Duration};
//!
//! # async fn example() -> Result<(), AllowanceError> {
//! let day = Duration::from_secs(24 * 60 * 60);
//! let limit = NonZeroU32::new(25).unwrap();
//! // A directory only this user can write, such as `$XDG_STATE_HOME/<app>`.
//! let file = "/home/me/.local/state/app/alpha-vantage.allowance";
//! let allowance = RequestAllowance::open(file, limit, day)?;
//! println!("{} requests left", allowance.remaining().await?);
//! match allowance.try_acquire().await {
//!     Ok(()) => { /* send the request */ }
//!     Err(AllowanceError::Exhausted { next_free, .. }) => println!("next request at {next_free}"),
//!     Err(other) => return Err(other),
//! }
//! # Ok(())
//! # }
//! ```

use jiff::{SignedDuration, Timestamp};
use std::{
    ffi::OsString,
    fmt::Write as _,
    fs::{self, File, OpenOptions},
    io::{self, Write as _},
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

/// The first line of every allowance file, naming its format.
const HEADER: &str = "rustrade-request-allowance v1";

/// What precedes the window on the file's second line.
const WINDOW_PREFIX: &str = "window ";

/// How much of a damaged line an error quotes.
const QUOTED_LINE_BYTES: usize = 64;

/// At most `limit` requests in any rolling `window`, counted in a file shared by every
/// `RequestAllowance` that opens it, in this program or another on the same machine.
///
/// See the [module documentation](self) for how it counts and its limits. Clones share the same
/// file, as do separate `RequestAllowance`s opened on the same path.
#[derive(Clone)]
pub struct RequestAllowance {
    inner: Arc<Ledger>,
}

impl RequestAllowance {
    /// An allowance of `limit` requests in any rolling `window`, counted in the file at `path`.
    ///
    /// The file is created on the first request recorded, and `<path>.lock` and `<path>.tmp`
    /// beside it are used too, so the directory must exist and be writable, by the programs sharing
    /// the file only (see ["Known limits"](self#known-limits)). Opening reads the file once, under
    /// its lock, to check it, so it does blocking file I/O on the calling thread: in async code,
    /// open the allowance at startup or through `tokio::task::spawn_blocking`.
    ///
    /// # Errors
    /// - [`AllowanceError::InvalidInput`] if `window` is zero or longer than a
    ///   [`SignedDuration`] holds, or `path` names no file.
    /// - [`AllowanceError::WindowMismatch`] if the file was written with another window.
    /// - [`AllowanceError::Corrupt`] if the file exists but is not an allowance file.
    /// - [`AllowanceError::File`] if the lock or the file cannot be opened, locked or read.
    pub fn open(
        path: impl Into<PathBuf>,
        limit: NonZeroU32,
        window: Duration,
    ) -> Result<Self, AllowanceError> {
        let ledger = Ledger::new(path.into(), limit, window, Arc::new(Timestamp::now))?;
        ledger.status()?;
        Ok(Self {
            inner: Arc::new(ledger),
        })
    }

    /// The same allowance reading the time from `clock`, for tests.
    #[cfg(test)]
    pub(crate) fn with_clock(self, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        let ledger = &self.inner;
        Self {
            inner: Arc::new(Ledger {
                path: ledger.path.clone(),
                lock_path: ledger.lock_path.clone(),
                temp_path: ledger.temp_path.clone(),
                limit: ledger.limit,
                window: ledger.window,
                clock,
            }),
        }
    }

    /// Record one request now, if the allowance has room for it.
    ///
    /// Call it right before sending: the request counts from this moment, whether it is then sent
    /// or not, and is never given back. Requests older than the window are dropped from the file
    /// on the way. The work runs on a blocking thread, so a future dropped once it has started
    /// (by a timeout, say) may still record the request.
    ///
    /// # Errors
    /// - [`AllowanceError::Exhausted`] if `limit` requests were recorded in the past window,
    ///   with the time the next request is allowed. Nothing is recorded.
    /// - [`AllowanceError::WindowMismatch`] or [`AllowanceError::Corrupt`] if the file has
    ///   changed into one this allowance does not read, and [`AllowanceError::File`] if it
    ///   cannot be locked, read or written. Nothing is recorded, and the request should not be
    ///   sent.
    pub async fn try_acquire(&self) -> Result<(), AllowanceError> {
        self.blocking(Ledger::try_acquire).await
    }

    /// How many requests the allowance has room for now.
    ///
    /// Other clients and programs sharing the file may use them before this one does.
    ///
    /// # Errors
    /// As [`try_acquire`](Self::try_acquire), without [`AllowanceError::Exhausted`].
    pub async fn remaining(&self) -> Result<u32, AllowanceError> {
        self.blocking(|ledger| ledger.status().map(|status| status.remaining))
            .await
    }

    /// When the allowance next has room for a request: now, if it has room already.
    ///
    /// # Errors
    /// As [`try_acquire`](Self::try_acquire), without [`AllowanceError::Exhausted`].
    pub async fn next_free(&self) -> Result<Timestamp, AllowanceError> {
        self.blocking(|ledger| ledger.status().map(|status| status.next_free))
            .await
    }

    /// Run `f` on a blocking thread, so the lock is never held across an `.await` and the file I/O
    /// does not stall the runtime.
    async fn blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Ledger) -> Result<T, AllowanceError> + Send + 'static,
    ) -> Result<T, AllowanceError> {
        let ledger = Arc::clone(&self.inner);
        match tokio::task::spawn_blocking(move || f(&ledger)).await {
            Ok(result) => result,
            Err(error) => match error.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(_) => Err(AllowanceError::File {
                    path: self.inner.path.clone(),
                    kind: io::ErrorKind::Interrupted,
                    message: "the runtime shut down before the file was read".to_owned(),
                }),
            },
        }
    }
}

impl std::fmt::Debug for RequestAllowance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestAllowance")
            .field("path", &self.inner.path)
            .field("limit", &self.inner.limit)
            .field("window", &self.inner.window)
            .finish_non_exhaustive()
    }
}

/// A refused request, or an allowance file that could not be used.
///
/// Every variant but [`Exhausted`](Self::Exhausted) means the allowance cannot say whether a
/// request is allowed, and a request should not be sent: the allowance fails closed.
///
/// `#[non_exhaustive]`: variants may be added without a major-version bump.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AllowanceError {
    /// `limit` requests were recorded in the past `window`. The next request is allowed at
    /// `next_free`, unless another client or program sharing the file takes it first.
    #[error(
        "the allowance of {limit} requests in {window:#} is used up; the next request is allowed \
         at {next_free}"
    )]
    Exhausted {
        limit: NonZeroU32,
        window: SignedDuration,
        next_free: Timestamp,
    },

    /// The file was written with a window of `file`, and this allowance counts over `opened`.
    /// Open it with the file's window, or name another file.
    #[error(
        "the allowance file {} counts requests over {file:#}, not {opened:#}",
        path.display()
    )]
    WindowMismatch {
        path: PathBuf,
        file: SignedDuration,
        opened: SignedDuration,
    },

    /// The file exists but is not an allowance file this library wrote, or is damaged.
    #[error("{} is not a request allowance file: {message}", path.display())]
    Corrupt { path: PathBuf, message: String },

    /// The file or its lock could not be opened, locked, read or written: `path` names which.
    #[error("request allowance file {}: {message}", path.display())]
    File {
        path: PathBuf,
        kind: io::ErrorKind,
        message: String,
    },

    /// The arguments were rejected before any file was touched.
    #[error("invalid request allowance: {message}")]
    InvalidInput { message: String },
}

impl AllowanceError {
    fn file(path: &Path, error: &io::Error) -> Self {
        Self::File {
            path: path.to_owned(),
            kind: error.kind(),
            message: error.to_string(),
        }
    }

    fn corrupt(path: &Path, message: impl Into<String>) -> Self {
        Self::Corrupt {
            path: path.to_owned(),
            message: message.into(),
        }
    }
}

/// The allowance's state now: how many requests it has room for, and when it next has room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Status {
    remaining: u32,
    next_free: Timestamp,
}

/// The file behind a [`RequestAllowance`], and the blocking work on it.
struct Ledger {
    path: PathBuf,
    /// Locked around every read and write; never replaced, so every opener locks the same file.
    lock_path: PathBuf,
    /// Written whole and renamed over `path`, so a reader sees the old file or the new one.
    temp_path: PathBuf,
    limit: NonZeroU32,
    window: SignedDuration,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
}

impl Ledger {
    fn new(
        path: PathBuf,
        limit: NonZeroU32,
        window: Duration,
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    ) -> Result<Self, AllowanceError> {
        let invalid = |message: &str| AllowanceError::InvalidInput {
            message: message.to_owned(),
        };
        if window.is_zero() {
            return Err(invalid("the window is zero"));
        }
        let window = SignedDuration::try_from(window)
            .map_err(|_| invalid("the window is longer than a SignedDuration holds"))?;
        if path.file_name().is_none() {
            return Err(invalid("the path names no file"));
        }
        let sibling = |suffix: &str| {
            let mut name = OsString::from(path.as_os_str());
            name.push(suffix);
            PathBuf::from(name)
        };
        Ok(Self {
            lock_path: sibling(".lock"),
            temp_path: sibling(".tmp"),
            path,
            limit,
            window,
            clock,
        })
    }

    /// Record a request now if there is room, under the exclusive lock.
    fn try_acquire(&self) -> Result<(), AllowanceError> {
        let _lock = self.lock(Lock::Exclusive)?;
        let now = (self.clock)();
        let mut sent = self.read(now)?;
        if !self.has_room(&sent) {
            return Err(AllowanceError::Exhausted {
                limit: self.limit,
                window: self.window,
                next_free: self.next_free(&mut sent, now),
            });
        }
        sent.push(now);
        self.write(&sent)
    }

    /// The allowance's state now, under a shared lock.
    fn status(&self) -> Result<Status, AllowanceError> {
        let _lock = self.lock(Lock::Shared)?;
        let now = (self.clock)();
        let mut sent = self.read(now)?;
        let used = u32::try_from(sent.len()).unwrap_or(u32::MAX);
        Ok(Status {
            remaining: self.limit.get().saturating_sub(used),
            next_free: self.next_free(&mut sent, now),
        })
    }

    fn has_room(&self, sent: &[Timestamp]) -> bool {
        sent.len() < self.limit.get() as usize
    }

    /// When the allowance next has room, given the requests `sent` in the window before `now`:
    /// now if it has room, else once the oldest of the last `limit` is a window old.
    fn next_free(&self, sent: &mut [Timestamp], now: Timestamp) -> Timestamp {
        if self.has_room(sent) {
            return now;
        }
        sent.sort_unstable();
        // `has_room` is false, so `sent` holds at least `limit` requests.
        let oldest_counted = sent[sent.len() - self.limit.get() as usize];
        self.end_of_window(oldest_counted)
    }

    /// When a request sent at `sent` stops counting; `Timestamp::MAX` if that is past it.
    fn end_of_window(&self, sent: Timestamp) -> Timestamp {
        sent.checked_add(self.window).unwrap_or(Timestamp::MAX)
    }

    /// Open the lock file, creating it if needed, and lock it. A separate open each time, so two
    /// `RequestAllowance`s in one program exclude each other as two programs do.
    fn lock(&self, lock: Lock) -> Result<File, AllowanceError> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&self.lock_path)
            .map_err(|e| AllowanceError::file(&self.lock_path, &e))?;
        match lock {
            Lock::Exclusive => file.lock(),
            Lock::Shared => file.lock_shared(),
        }
        .map_err(|e| AllowanceError::file(&self.lock_path, &e))?;
        // Dropping the file releases the lock.
        Ok(file)
    }

    /// The requests the file holds that still count at `now`. A missing or empty file holds none.
    fn read(&self, now: Timestamp) -> Result<Vec<Timestamp>, AllowanceError> {
        let text = match fs::read_to_string(&self.path) {
            Ok(text) => text,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                return Err(AllowanceError::corrupt(&self.path, "it is not UTF-8 text"));
            }
            Err(e) => return Err(AllowanceError::file(&self.path, &e)),
        };
        if text.is_empty() {
            return Ok(Vec::new());
        }
        let mut lines = text.lines();
        if lines.next() != Some(HEADER) {
            return Err(AllowanceError::corrupt(
                &self.path,
                format!("its first line is not {HEADER:?}"),
            ));
        }
        let file_window = lines
            .next()
            .and_then(|line| line.strip_prefix(WINDOW_PREFIX))
            .and_then(|window| window.parse::<SignedDuration>().ok())
            .ok_or_else(|| {
                AllowanceError::corrupt(&self.path, "its second line does not give the window")
            })?;
        if file_window != self.window {
            return Err(AllowanceError::WindowMismatch {
                path: self.path.clone(),
                file: file_window,
                opened: self.window,
            });
        }
        let mut sent = Vec::new();
        for (index, line) in lines.enumerate() {
            let at = line.parse::<Timestamp>().map_err(|_| {
                AllowanceError::corrupt(
                    &self.path,
                    format!(
                        "line {} is not a time: {:?}",
                        index + 3,
                        super::http::truncate_str(line, QUOTED_LINE_BYTES)
                    ),
                )
            })?;
            if self.end_of_window(at) > now {
                sent.push(at);
            }
        }
        Ok(sent)
    }

    /// Replace the file with one holding `sent`: written whole to the temporary file, flushed to
    /// disk, and renamed over the file, so no reader sees it half written.
    ///
    /// The temporary file is removed (a link is removed itself, not its target) and created anew
    /// with `create_new`, which never follows a link. So a link left at its path, or put there
    /// between the two steps, fails the write instead of truncating the file it points to.
    fn write(&self, sent: &[Timestamp]) -> Result<(), AllowanceError> {
        let mut text = format!("{HEADER}\n{WINDOW_PREFIX}{}\n", self.window);
        for at in sent {
            // Writing to a `String` cannot fail.
            let _ = writeln!(text, "{at}");
        }
        let temp_error = |e: io::Error| AllowanceError::file(&self.temp_path, &e);
        match fs::remove_file(&self.temp_path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(temp_error(e)),
        }
        let mut temp = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&self.temp_path)
            .map_err(temp_error)?;
        temp.write_all(text.as_bytes()).map_err(temp_error)?;
        temp.sync_all().map_err(temp_error)?;
        drop(temp);
        fs::rename(&self.temp_path, &self.path)
            .map_err(|e| AllowanceError::file(&self.path, &e))?;
        self.sync_directory();
        Ok(())
    }

    /// Flush the directory, so the rename survives a crash. Best effort: the request is already
    /// recorded for every reader once the rename lands, and some file systems refuse to flush a
    /// directory, so a failure is logged at WARN rather than refusing every request. Unix only:
    /// elsewhere a directory cannot be opened as a file.
    #[cfg(unix)]
    fn sync_directory(&self) {
        let directory = directory_of(&self.path);
        if let Err(error) = File::open(directory).and_then(|directory| directory.sync_all()) {
            tracing::warn!(
                directory = %directory.display(),
                %error,
                "request allowance: could not flush the directory after recording a request; \
                 the request may be lost if the machine crashes"
            );
        }
    }

    #[cfg(not(unix))]
    fn sync_directory(&self) {}
}

/// The directory holding `path`: its parent, or `.` for a bare file name.
#[cfg(unix)]
fn directory_of(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

#[derive(Debug, Clone, Copy)]
enum Lock {
    /// For a change: excludes every other holder.
    Exclusive,
    /// For a read: excludes only an exclusive holder.
    Shared,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use parking_lot::Mutex;

    const HOUR: Duration = Duration::from_secs(60 * 60);
    const DAY: Duration = Duration::from_secs(24 * 60 * 60);

    fn t0() -> Timestamp {
        "2026-12-02T00:00:00Z".parse().unwrap()
    }

    /// A clock the test moves by hand.
    struct Clock(Arc<Mutex<Timestamp>>);

    impl Clock {
        fn new() -> Self {
            Self(Arc::new(Mutex::new(t0())))
        }

        fn source(&self) -> Arc<dyn Fn() -> Timestamp + Send + Sync> {
            let now = Arc::clone(&self.0);
            Arc::new(move || *now.lock())
        }

        fn set(&self, at: Timestamp) {
            *self.0.lock() = at;
        }

        fn advance(&self, by: Duration) {
            let mut now = self.0.lock();
            *now = now.checked_add(by).unwrap();
        }
    }

    fn limit(n: u32) -> NonZeroU32 {
        NonZeroU32::new(n).unwrap()
    }

    fn open(path: &Path, n: u32, window: Duration, clock: &Clock) -> RequestAllowance {
        RequestAllowance::open(path, limit(n), window)
            .unwrap()
            .with_clock(clock.source())
    }

    fn ledger_path(dir: &tempfile::TempDir) -> PathBuf {
        dir.path().join("key.allowance")
    }

    fn after(by: Duration) -> Timestamp {
        t0().checked_add(by).unwrap()
    }

    #[tokio::test]
    async fn the_allowance_refuses_past_its_limit_until_the_oldest_request_is_a_window_old() {
        let dir = tempfile::tempdir().unwrap();
        let clock = Clock::new();
        let allowance = open(&ledger_path(&dir), 2, DAY, &clock);

        assert_eq!(allowance.remaining().await.unwrap(), 2);
        assert_eq!(allowance.next_free().await.unwrap(), t0());
        allowance.try_acquire().await.unwrap();
        clock.advance(HOUR);
        allowance.try_acquire().await.unwrap();
        assert_eq!(allowance.remaining().await.unwrap(), 0);
        assert_eq!(allowance.next_free().await.unwrap(), after(DAY));

        clock.advance(HOUR);
        assert_eq!(
            allowance.try_acquire().await,
            Err(AllowanceError::Exhausted {
                limit: limit(2),
                window: SignedDuration::from_hours(24),
                next_free: after(DAY),
            })
        );

        // A request a whole window old no longer counts; one a nanosecond younger still does.
        clock.set(after(DAY - Duration::from_nanos(1)));
        assert!(matches!(
            allowance.try_acquire().await,
            Err(AllowanceError::Exhausted { .. })
        ));
        clock.set(after(DAY));
        assert_eq!(allowance.remaining().await.unwrap(), 1);
        allowance.try_acquire().await.unwrap();
        // Now the requests at +1 h and +24 h count, so the +1 h one frees the next slot.
        assert_eq!(allowance.next_free().await.unwrap(), after(DAY + HOUR));
    }

    #[tokio::test]
    async fn the_next_slot_waits_for_the_oldest_of_the_last_limit_requests() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        let clock = Clock::new();
        // A file holding four requests, read with a limit of two, as a program with a higher limit
        // sharing the file leaves it.
        let wide = open(&path, 4, DAY, &clock);
        for _ in 0..4 {
            wide.try_acquire().await.unwrap();
            clock.advance(HOUR);
        }
        let narrow = open(&path, 2, DAY, &clock);
        assert_eq!(narrow.remaining().await.unwrap(), 0);
        // Three of the four must age out before fewer than two count: the third, sent at +2 h,
        // frees the slot.
        assert_eq!(narrow.next_free().await.unwrap(), after(DAY + 2 * HOUR));
        let Err(AllowanceError::Exhausted { next_free, .. }) = narrow.try_acquire().await else {
            panic!("the narrow allowance has no room")
        };
        assert_eq!(next_free, after(DAY + 2 * HOUR));
    }

    #[tokio::test]
    async fn allowances_opened_on_one_path_share_their_count_and_clones_share_too() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        let clock = Clock::new();
        let first = open(&path, 3, DAY, &clock);
        let second = open(&path, 3, DAY, &clock);
        first.try_acquire().await.unwrap();
        second.try_acquire().await.unwrap();
        first.clone().try_acquire().await.unwrap();
        assert_eq!(second.remaining().await.unwrap(), 0);
        assert!(matches!(
            second.try_acquire().await,
            Err(AllowanceError::Exhausted { .. })
        ));
    }

    #[test]
    fn concurrent_openers_never_record_more_than_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        let granted = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..16)
                .map(|_| {
                    let path = path.clone();
                    scope.spawn(move || {
                        let ledger =
                            Ledger::new(path, limit(5), DAY, Arc::new(Timestamp::now)).unwrap();
                        ledger.try_acquire().is_ok()
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .filter(|granted| *granted)
                .count()
        });
        assert_eq!(granted, 5);
        let text = fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), 2 + 5, "{text}");
    }

    #[tokio::test]
    async fn the_file_holds_only_requests_that_still_count() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        let clock = Clock::new();
        let allowance = open(&path, 5, HOUR, &clock);
        allowance.try_acquire().await.unwrap();
        clock.advance(Duration::from_secs(90 * 60));
        allowance.try_acquire().await.unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            format!(
                "{HEADER}\nwindow PT1H\n{}\n",
                after(Duration::from_secs(90 * 60))
            )
        );
        // The lock file stays beside it, and the temporary file is renamed away.
        assert!(dir.path().join("key.allowance.lock").exists());
        assert!(!dir.path().join("key.allowance.tmp").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_left_at_the_temporary_path_is_replaced_not_followed() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        let victim = dir.path().join("victim");
        fs::write(&victim, "keep me").unwrap();
        let temp = dir.path().join("key.allowance.tmp");
        std::os::unix::fs::symlink(&victim, &temp).unwrap();
        let clock = Clock::new();
        let allowance = open(&path, 2, DAY, &clock);
        allowance.try_acquire().await.unwrap();
        assert_eq!(fs::read_to_string(&victim).unwrap(), "keep me");
        assert!(!fs::symlink_metadata(&path).unwrap().is_symlink());
        assert_eq!(allowance.remaining().await.unwrap(), 1);

        // A file left at the temporary path by a crash is replaced too.
        fs::write(&temp, "stale").unwrap();
        allowance.try_acquire().await.unwrap();
        assert_eq!(allowance.remaining().await.unwrap(), 0);
        assert!(!temp.exists());
    }

    // The error `unlink` gives for a directory differs by platform (`EPERM` on macOS).
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_temporary_path_that_cannot_be_removed_fails_the_write_with_its_cause() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        let temp = dir.path().join("key.allowance.tmp");
        fs::create_dir(&temp).unwrap();
        let clock = Clock::new();
        let allowance = open(&path, 2, DAY, &clock);
        let Err(AllowanceError::File {
            path: named, kind, ..
        }) = allowance.try_acquire().await
        else {
            panic!("the temporary path is a directory")
        };
        assert_eq!((named, kind), (temp, io::ErrorKind::IsADirectory));
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn a_request_dated_in_the_future_still_counts() {
        let dir = tempfile::tempdir().unwrap();
        let clock = Clock::new();
        let allowance = open(&ledger_path(&dir), 1, DAY, &clock);
        clock.set(after(HOUR));
        allowance.try_acquire().await.unwrap();
        // The clock is stepped back two hours.
        clock.set(t0().checked_sub(HOUR).unwrap());
        assert_eq!(allowance.remaining().await.unwrap(), 0);
        assert_eq!(allowance.next_free().await.unwrap(), after(DAY + HOUR));
    }

    #[tokio::test]
    async fn a_window_reaching_past_the_last_timestamp_frees_its_slot_at_the_last_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let clock = Clock::new();
        let ten_thousand_years = Duration::from_secs(10_000 * 366 * 24 * 60 * 60);
        let allowance = open(&ledger_path(&dir), 1, ten_thousand_years, &clock);
        allowance.try_acquire().await.unwrap();
        clock.advance(DAY);
        assert_eq!(allowance.next_free().await.unwrap(), Timestamp::MAX);
    }

    #[test]
    fn opening_refuses_a_zero_or_oversized_window_and_a_path_without_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        for (path, window) in [
            (path.clone(), Duration::ZERO),
            (path.clone(), Duration::MAX),
            (PathBuf::from("/"), DAY),
        ] {
            assert!(
                matches!(
                    RequestAllowance::open(&path, limit(1), window),
                    Err(AllowanceError::InvalidInput { .. })
                ),
                "{path:?} {window:?}"
            );
        }
        // Nothing was created for the refused openers.
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn a_file_with_another_window_is_refused_and_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        let clock = Clock::new();
        open(&path, 1, DAY, &clock).try_acquire().await.unwrap();
        let before = fs::read_to_string(&path).unwrap();
        assert_eq!(
            RequestAllowance::open(&path, limit(1), HOUR).unwrap_err(),
            AllowanceError::WindowMismatch {
                path: path.clone(),
                file: SignedDuration::from_hours(24),
                opened: SignedDuration::from_hours(1),
            }
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), before);
    }

    #[tokio::test]
    async fn a_damaged_file_fails_closed_and_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        let clock = Clock::new();
        let allowance = open(&path, 5, DAY, &clock);
        for damaged in [
            "not an allowance\n".to_owned(),
            format!("{HEADER}\n"),
            format!("{HEADER}\nwindow one day\n"),
            format!("{HEADER}\nwindow PT24H\n2026-12-01T00:00:00Z\nyesterday\n"),
        ] {
            fs::write(&path, &damaged).unwrap();
            for result in [
                allowance.try_acquire().await,
                allowance.remaining().await.map(drop),
                RequestAllowance::open(&path, limit(5), DAY).map(drop),
            ] {
                assert!(
                    matches!(result, Err(AllowanceError::Corrupt { .. })),
                    "{damaged:?}: {result:?}"
                );
            }
            assert_eq!(fs::read_to_string(&path).unwrap(), damaged);
        }
        fs::write(&path, [0xff, 0xfe]).unwrap();
        assert!(matches!(
            allowance.try_acquire().await,
            Err(AllowanceError::Corrupt { .. })
        ));
    }

    #[test]
    fn a_damaged_line_is_named_and_quoted_short() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        fs::write(
            &path,
            format!("{HEADER}\nwindow PT24H\n{}\n", "x".repeat(200)),
        )
        .unwrap();
        let Err(AllowanceError::Corrupt { message, .. }) =
            RequestAllowance::open(&path, limit(1), DAY)
        else {
            panic!("the file is damaged")
        };
        assert!(message.starts_with("line 3 is not a time: "), "{message}");
        assert!(message.len() < 100, "{message}");
    }

    #[tokio::test]
    async fn an_empty_file_holds_no_requests() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        fs::write(&path, "").unwrap();
        let clock = Clock::new();
        let allowance = open(&path, 2, DAY, &clock);
        assert_eq!(allowance.remaining().await.unwrap(), 2);
        allowance.try_acquire().await.unwrap();
        assert_eq!(allowance.remaining().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn a_directory_that_does_not_exist_is_a_file_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing").join("key.allowance");
        let Err(AllowanceError::File {
            path: named, kind, ..
        }) = RequestAllowance::open(&path, limit(1), DAY)
        else {
            panic!("the directory is missing")
        };
        assert_eq!(kind, io::ErrorKind::NotFound);
        assert_eq!(named, dir.path().join("missing").join("key.allowance.lock"));
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_read_is_a_file_error_not_a_damaged_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = ledger_path(&dir);
        // A directory where the file should be: reading it fails, and says so.
        fs::create_dir(&path).unwrap();
        let Err(AllowanceError::File { path: named, .. }) =
            RequestAllowance::open(&path, limit(1), DAY)
        else {
            panic!("the file is a directory")
        };
        assert_eq!(named, path);
    }

    #[cfg(unix)]
    #[test]
    fn the_directory_flushed_is_the_files_parent_or_the_current_one() {
        assert_eq!(
            directory_of(Path::new("/state/app/key.allowance")),
            Path::new("/state/app")
        );
        assert_eq!(
            directory_of(Path::new("app/key.allowance")),
            Path::new("app")
        );
        assert_eq!(directory_of(Path::new("key.allowance")), Path::new("."));
    }

    #[test]
    fn exhausted_says_when_the_next_request_is_allowed() {
        let error = AllowanceError::Exhausted {
            limit: limit(25),
            window: SignedDuration::from_hours(24),
            next_free: t0(),
        };
        assert_eq!(
            error.to_string(),
            "the allowance of 25 requests in 24h is used up; the next request is allowed at \
             2026-12-02T00:00:00Z"
        );
    }

    #[test]
    fn debug_names_the_path_limit_and_window() {
        let dir = tempfile::tempdir().unwrap();
        let allowance = RequestAllowance::open(ledger_path(&dir), limit(25), DAY).unwrap();
        let debug = format!("{allowance:?}");
        assert!(debug.starts_with("RequestAllowance"), "{debug}");
        assert!(
            debug.contains("key.allowance") && debug.contains("25"),
            "{debug}"
        );
    }
}
