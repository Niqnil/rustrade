//! The report a client makes of its own account connection: lost, and restored.
//!
//! Each client decides when its connection is lost and when its recovery is done. This keeps the
//! rest of the [`AccountConnection`] contract for all of them: one `Lost` for an outage, however
//! many attempts or short-lived connections it takes, and one `Restored` after it.

use crate::{AccountConnection, AccountEventKind, UnindexedAccountEvent};
use rustrade_instrument::exchange::ExchangeId;
use tokio::sync::mpsc;

/// Sends an account stream's [`AccountConnection`] reports.
#[derive(Debug)]
pub(crate) struct ConnectionReporter {
    exchange: ExchangeId,
    tx: mpsc::UnboundedSender<UnindexedAccountEvent>,
    /// Whether the last report sent was `Lost`.
    lost: bool,
}

impl ConnectionReporter {
    /// A reporter for a stream of `exchange` that has just opened, and so is connected.
    pub(crate) fn new(
        exchange: ExchangeId,
        tx: mpsc::UnboundedSender<UnindexedAccountEvent>,
    ) -> Self {
        Self {
            exchange,
            tx,
            lost: false,
        }
    }

    /// The connection is down. Sends nothing if that is already reported.
    pub(crate) fn lost(&mut self) {
        if !std::mem::replace(&mut self.lost, true) {
            self.send(AccountConnection::Lost);
        }
    }

    /// The connection is up, and what it missed is recovered or given up on. Sends nothing unless
    /// a loss was reported.
    pub(crate) fn restored(&mut self) {
        if std::mem::replace(&mut self.lost, false) {
            self.send(AccountConnection::Restored);
        }
    }

    /// Best effort: a consumer that has gone needs no report.
    fn send(&self, connection: AccountConnection) {
        let kind = AccountEventKind::Connection(connection);
        let _ = self
            .tx
            .send(UnindexedAccountEvent::new(self.exchange, kind));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_outage_is_one_lost_and_one_restored() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut report = ConnectionReporter::new(ExchangeId::BinanceSpot, tx);

        report.restored();
        for _ in 0..2 {
            report.lost();
            report.lost();
            report.restored();
            report.restored();
        }

        let mut sent = Vec::new();
        while let Ok(event) = rx.try_recv() {
            assert_eq!(event.exchange, ExchangeId::BinanceSpot);
            sent.push(event.kind);
        }
        let outage = [AccountConnection::Lost, AccountConnection::Restored];
        assert_eq!(
            sent,
            [outage, outage]
                .concat()
                .into_iter()
                .map(AccountEventKind::Connection)
                .collect::<Vec<_>>()
        );
    }
}
