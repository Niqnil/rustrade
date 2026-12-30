//! Capturing the warnings code under test logs, for tests that assert a failure is observable.

#![allow(clippy::unwrap_used)] // Test code: a poisoned lock is a failed test

use std::sync::{Arc, Mutex};

/// Log lines written by [`capture_warnings`]'s subscriber.
#[derive(Clone, Default)]
pub(crate) struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl CapturedLog {
    /// Everything captured so far.
    pub(crate) fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

/// Capture `WARN` and above on this thread until the guard drops. A `#[tokio::test]` runs on one
/// thread, so this sees every event of code it awaits inline.
// No Binance test captures warnings, so a Binance-only build has no use of this.
#[cfg_attr(
    not(any(feature = "alpaca", feature = "hyperliquid", feature = "ibkr")),
    allow(dead_code)
)]
pub(crate) fn capture_warnings() -> (CapturedLog, tracing::subscriber::DefaultGuard) {
    capture_logs(tracing::Level::WARN)
}

/// Capture `level` and above on this thread until the guard drops, as [`capture_warnings`] does.
pub(crate) fn capture_logs(
    level: tracing::Level,
) -> (CapturedLog, tracing::subscriber::DefaultGuard) {
    let log = CapturedLog::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(level)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    (log, tracing::subscriber::set_default(subscriber))
}
