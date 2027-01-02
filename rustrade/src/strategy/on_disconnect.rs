use crate::engine::Engine;
use rustrade_instrument::exchange::ExchangeId;
use serde::{Deserialize, Serialize};

/// Which connection to an exchange was lost, as [`OnDisconnectStrategy::on_disconnect`] is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub enum Disconnect {
    /// A market data stream ended, and is being opened again.
    MarketStream,

    /// The account stream ended, and is being opened again. Fills are recovered and an account
    /// snapshot is read once it is open.
    AccountStream,

    /// The client lost its account connection and is restoring it, with the account stream still
    /// open. See [`AccountConnection::Lost`](rustrade_execution::AccountConnection::Lost).
    ///
    /// Often short: a venue that closes each connection once a day causes one a day. If the client
    /// gives up, [`AccountStream`](Self::AccountStream) follows for the same outage.
    AccountConnection,
}

/// Strategy interface that defines what actions an [`Engine`] should perform after an
/// [`ExchangeId`] connection disconnects.
///
/// For example, some strategies may wish to cancel all orders, close all positions, set
/// `TradingState::Disabled`, etc.
///
/// It is called as soon as a loss is reported, however short the outage turns out to be. A strategy
/// that should act only on a longer one waits, and reads the venue's
/// [`ConnectivityState`](crate::engine::state::connectivity::ConnectivityState) then.
pub trait OnDisconnectStrategy<Clock, State, ExecutionTxs, Risk>
where
    Self: Sized,
{
    /// Output of the `OnDisconnectStrategy` that is forwarded to the `AuditStream`.
    ///
    /// For example, this could include any order requests generated.
    type OnDisconnect;

    /// Perform [`Engine`] actions after `exchange` lost the connection `disconnect` names.
    fn on_disconnect(
        engine: &mut Engine<Clock, State, ExecutionTxs, Self, Risk>,
        exchange: ExchangeId,
        disconnect: Disconnect,
    ) -> Self::OnDisconnect;
}
