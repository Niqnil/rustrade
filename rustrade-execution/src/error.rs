//! Error types for [`ExecutionClient`](super::client::ExecutionClient) operations.
//!
//! # Retry Semantics
//!
//! Use [`ClientError::is_transient`] to determine if an operation should be retried. Transient
//! errors (connectivity issues, rate limits) may succeed on retry with appropriate backoff, except
//! a connection closed for good ([`ConnectivityError::Closed`]), which no retry on the same client
//! can mend. Non-transient errors (invalid instrument, insufficient balance) will fail identically
//! on retry — the caller must change the request.
//!
//! The `is_transient()` method is the stable contract for retry decisions. Prefer
//! it over pattern matching on specific variants, as the internal taxonomy may
//! evolve while `is_transient()` semantics remain stable.

use crate::{
    margin::MarginEffect,
    market::VenueTradingState,
    order::{TimeInForce, id::ClientOrderId, venue_options::VenueOrderOptions},
};
use derive_more::{Constructor, Display};
use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use rustrade_instrument::{
    asset::{AssetIndex, name::AssetNameExchange},
    exchange::ExchangeId,
    index::error::IndexError,
    instrument::{InstrumentIndex, name::InstrumentNameExchange},
};
use rustrade_integration::error::SocketError;
use serde::{Deserialize, Serialize};
use std::{fmt, time::Duration};
use thiserror::Error;

/// Type alias for a [`ClientError`] that is keyed on [`AssetNameExchange`] and
/// [`InstrumentNameExchange`] (yet to be indexed).
pub type UnindexedClientError = ClientError<AssetNameExchange, InstrumentNameExchange>;

/// Type alias for a [`ApiError`] that is keyed on [`AssetNameExchange`] and
/// [`InstrumentNameExchange`] (yet to be indexed).
pub type UnindexedApiError = ApiError<AssetNameExchange, InstrumentNameExchange>;

/// Type alias for a [`OrderError`] that is keyed on [`AssetNameExchange`] and
/// [`InstrumentNameExchange`] (yet to be indexed).
pub type UnindexedOrderError = OrderError<AssetNameExchange, InstrumentNameExchange>;

/// Represents all errors produced by an [`ExecutionClient`](super::client::ExecutionClient).
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum ClientError<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    /// Connectivity based error.
    ///
    /// eg/ Timeout.
    #[error("Connectivity: {0}")]
    Connectivity(#[from] ConnectivityError),

    /// API based error.
    ///
    /// eg/ RateLimit.
    #[error("API: {0}")]
    Api(#[from] ApiError<AssetKey, InstrumentKey>),

    /// A background task panicked or was cancelled during an operation.
    ///
    /// This indicates a bug or unexpected runtime condition (e.g., a tokio
    /// `spawn_blocking` task panicked). The operation was not retried and
    /// the caller should treat this as non-recoverable, requiring operator
    /// attention.
    #[error("task failed: {0}")]
    TaskFailed(String),

    /// An opaque error from an upstream library that cannot be further classified.
    ///
    /// This is a catch-all for errors that don't fit into [`Self::Connectivity`] or
    /// [`Self::Api`] categories — typically because the upstream library (e.g., ibapi,
    /// binance-sdk) returns unstructured errors.
    ///
    /// Conservatively treated as non-transient. If you encounter this error
    /// frequently, consider filing an issue to improve error classification.
    #[error("internal error: {0}")]
    Internal(String),

    /// A bounded read of fills could not advance past its start: more fills share the span's
    /// first moment than one call can read, so a read from the same start would stop at the same
    /// place.
    ///
    /// [`ExecutionClient::fetch_trades`](crate::client::ExecutionClient::fetch_trades) returns it
    /// rather than a [`TradesRead`](crate::trade::TradesRead) whose `resume` could only loop. The
    /// fills it read are not returned. Callers should alert operators and reconcile the span
    /// another way.
    #[error("trade read stopped after {fills_read} fills without advancing past its start")]
    Truncated {
        /// How many fills the read returned before it stopped.
        fills_read: usize,
    },

    /// Open orders snapshot was truncated at the API's row limit.
    ///
    /// Unlike [`Self::Truncated`] (which applies to paginated fill reads), this
    /// error indicates a single-request endpoint hit its maximum row count.
    /// Alpaca's `/v2/orders` endpoint caps results at 500; accounts with more
    /// concurrent open orders will have an incomplete snapshot.
    ///
    /// Callers should alert operators — an incomplete order snapshot can cause
    /// duplicate submissions, missed cancellations, or incorrect position sizing.
    #[error("open orders snapshot truncated at {limit} results — data may be incomplete")]
    TruncatedSnapshot {
        /// Maximum number of rows returned by the single-request endpoint.
        limit: usize,
    },
}

impl<AssetKey, InstrumentKey> ClientError<AssetKey, InstrumentKey> {
    /// Returns `true` if this error is likely transient and the operation
    /// may succeed if retried after a suitable backoff.
    ///
    /// The caller is responsible for retry limits and backoff strategy.
    /// This method classifies the error only — it does not implement policy.
    ///
    /// # Transient errors
    /// - [`Connectivity`](Self::Connectivity) errors (timeout, socket, offline), except
    ///   [`ConnectivityError::Closed`]
    /// - [`Api::RateLimit`](ApiError::RateLimit), though not before its `retry_after`
    ///
    /// # Non-transient errors
    /// - [`Connectivity`](Self::Connectivity) with [`ConnectivityError::Closed`]: the connection
    ///   will not come back
    /// - Other [`Api`](Self::Api) errors (invalid instrument, insufficient balance, etc.)
    /// - [`TaskFailed`](Self::TaskFailed) (indicates a bug)
    /// - [`Internal`](Self::Internal) (unknown — conservatively non-transient)
    /// - [`Truncated`](Self::Truncated) / [`TruncatedSnapshot`](Self::TruncatedSnapshot)
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Connectivity(e) => e.is_transient(),
            Self::Api(ApiError::RateLimit { .. }) => true,
            Self::Api(_) => false,
            Self::TaskFailed(_) => false,
            Self::Internal(_) => false,
            Self::Truncated { .. } => false,
            Self::TruncatedSnapshot { .. } => false,
        }
    }

    /// The venue's minimum wait before a retry: `Some` only for an
    /// [`Api::RateLimit`](ApiError::RateLimit) whose venue sent a hint the client could read. See
    /// [`ApiError::retry_after`].
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Api(error) => error.retry_after(),
            _ => None,
        }
    }
}

/// Represents all connectivity-centric errors.
///
/// Connectivity errors are generally intermittent / non-deterministic (eg/ Timeout), and
/// transient — retry with exponential backoff (typically 1-30s) — except
/// [`Closed`](Self::Closed), whose connection will not come back. Read retryability from
/// [`is_transient`](Self::is_transient).
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum ConnectivityError {
    /// Exchange is offline, likely due to scheduled maintenance.
    ///
    /// Transient — retry with backoff. Maintenance windows typically last minutes
    /// to hours; consider longer backoff intervals (30s-5min) to avoid log spam.
    #[error("Exchange offline: {0}")]
    ExchangeOffline(ExchangeId),

    /// Request timed out before a response was received.
    ///
    /// Transient — retry with backoff. May indicate network congestion, server
    /// overload, or an overly aggressive timeout. Consider increasing timeout
    /// on subsequent attempts.
    #[error("request timed out")]
    Timeout,

    /// Network-level socket error (connection refused, reset, DNS failure, etc.).
    ///
    /// Transient — retry with backoff. If persistent, may indicate firewall
    /// issues, incorrect endpoint configuration, or prolonged server outage.
    #[error("{0}")]
    Socket(String),

    /// The client's connection is closed for good, and it will not reconnect: it was shut down,
    /// or gave up reconnecting.
    ///
    /// As [`OrderError::Connectivity`], the request may have been written before the connection
    /// closed, so its outcome is unknown. A client reports it there too when it cannot tell a
    /// request written before the close from one refused after it. As
    /// [`NotPlacedReason::NotSent`], the client knows the request was never written.
    ///
    /// Not transient: retrying on the same client cannot succeed. For an open or a cancel, settle
    /// what the request did by finding the order at the venue once a connection is back, through
    /// a new client if need be: a new client does not know the old one's order ids, so look the
    /// order up by what the venue keeps (its client order id, for one).
    #[error("connection closed: {0}")]
    Closed(String),
}

impl From<SocketError> for ConnectivityError {
    fn from(value: SocketError) -> Self {
        Self::Socket(value.message_with_causes())
    }
}

impl ConnectivityError {
    /// Returns `true` if this connectivity error is transient.
    ///
    /// Every variant but [`Closed`](Self::Closed) is: each is a temporary network or server
    /// condition that may resolve with retry. A closed connection does not come back.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::ExchangeOffline(_) => true,
            Self::Timeout => true,
            Self::Socket(_) => true,
            Self::Closed(_) => false,
        }
    }
}

/// Represents all API errors generated by an exchange.
///
/// These typically indicate a request is invalid for some reason (eg/ BalanceInsufficient).
/// Most variants are **not transient** — the same request will fail identically on retry.
/// The exception is [`RateLimit`](Self::RateLimit), which is transient.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum ApiError<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    /// Provided asset identifier is invalid or not supported.
    ///
    /// For example:
    /// - The [`AssetNameExchange`] was an invalid format.
    ///
    /// Not transient — do not retry. The asset identifier must be corrected.
    ///
    /// Indexed only when the [`ExecutionInstrumentMap`] holds the asset. Otherwise there is no
    /// index to carry, and [`AccountEventIndexer`] reports it as
    /// [`OrderRejected`](Self::OrderRejected) (from an order request) or
    /// [`RequestRejected`](Self::RequestRejected) (from any other request), holding this error's
    /// own message.
    ///
    /// [`ExecutionInstrumentMap`]: crate::map::ExecutionInstrumentMap
    /// [`AccountEventIndexer`]: crate::indexer::AccountEventIndexer
    #[error("asset {0} invalid: {1}")]
    AssetInvalid(AssetKey, String),

    /// Provided instrument identifier is invalid or not supported.
    ///
    /// For example:
    /// - The exchange does not have a market for an instrument.
    /// - The [`InstrumentNameExchange`] was an invalid format.
    ///
    /// Not transient — do not retry. The instrument identifier must be corrected.
    ///
    /// Indexed only when the [`ExecutionInstrumentMap`] holds the instrument; otherwise reported
    /// as [`AssetInvalid`](Self::AssetInvalid) describes.
    ///
    /// [`ExecutionInstrumentMap`]: crate::map::ExecutionInstrumentMap
    #[error("instrument {0} invalid: {1}")]
    InstrumentInvalid(InstrumentKey, String),

    /// Request was rejected due to rate limiting.
    ///
    /// The exchange enforces request quotas and the caller has exceeded them. The client may
    /// already have waited and retried within its own bounded retries before surfacing this.
    ///
    /// `retry_after` is the venue's own minimum wait, measured from when the client read the
    /// refusal: do not retry sooner. `None` means the venue sent no hint, or the client cannot
    /// read it, and is not permission to retry at once. Which clients fill it:
    /// - **Alpaca:** from a 429's `Retry-After`, or else `X-RateLimit-Reset`, once the client's
    ///   own retries are exhausted.
    /// - **Binance:** from a REST 429's or 418's `Retry-After`, or the time a WebSocket API
    ///   refusal's `retryAfter` names, measured against the local clock. Uncapped, since a ban can
    ///   last days, so add it to an `Instant` with `checked_add`. A request the client held back
    ///   unsent, because an earlier refusal's wait had longer left than the client sleeps
    ///   through, reports the time left.
    /// - **Hyperliquid:** never: its SDK keeps no headers, and Hyperliquid documents no hint.
    ///
    /// A venue ban (Binance's HTTP 418) is reported the same way: its hint, when readable, says
    /// how long it lasts.
    ///
    /// Transient — retry after `retry_after` when given, otherwise with backoff.
    ///
    /// The variant is `#[non_exhaustive]`: outside this crate, build one with
    /// [`ApiError::rate_limited`], match it as `RateLimit { .. }`, and read the wait with
    /// [`ApiError::retry_after`].
    #[error("rate limit exceeded{}", RetryAfter(*retry_after))]
    #[non_exhaustive]
    RateLimit { retry_after: Option<Duration> },

    /// The venue refused because a cap on something held at once is full, such as IBKR's market
    /// data lines, which every TWS session and API client on the account shares.
    ///
    /// Unlike [`RateLimit`](Self::RateLimit), waiting does not clear it: releasing something
    /// does, such as cancelling another subscription, whether this client holds it or another
    /// session on the same account does. The message carries the venue's words.
    ///
    /// Not transient: the same request retried with backoff alone meets the same refusal while
    /// the cap stays full.
    #[error("venue capacity exceeded: {0}")]
    CapacityExceeded(String),

    /// Authentication failed (invalid credentials, expired key, bad signature).
    ///
    /// Unlike other API errors which affect a single request, authentication
    /// failures indicate that **all** subsequent requests will fail until
    /// credentials are corrected. Callers should halt trading and alert operators.
    ///
    /// Not transient — do not retry. Fix credentials and restart.
    #[error("authentication failed: {0}")]
    Unauthenticated(String),

    /// Balance of an asset is insufficient to execute the requested operation.
    ///
    /// The asset is `None` when it is not known which asset ran short:
    /// - the venue's rejection does not name it (e.g. Binance's "Account has insufficient
    ///   balance for requested action", or any Hyperliquid margin or spot-balance refusal), and
    ///   a client does not guess it from the order;
    /// - the venue named an asset that the [`ExecutionInstrumentMap`] does not hold, so it has no
    ///   index. [`AccountEventIndexer::api_error`] logs the name it dropped.
    ///
    /// The `String` carries the venue's message.
    ///
    /// Not transient — do not retry the same request. Reduce order size or
    /// deposit additional funds.
    ///
    /// [`ExecutionInstrumentMap`]: crate::map::ExecutionInstrumentMap
    /// [`AccountEventIndexer::api_error`]: crate::indexer::AccountEventIndexer::api_error
    #[error(
        "balance insufficient{asset}: {1}",
        asset = .0.as_ref().map(|asset| format!(" for asset {asset}")).unwrap_or_default()
    )]
    BalanceInsufficient(Option<AssetKey>, String),

    /// Order was rejected by the exchange for a business rule violation.
    ///
    /// Common causes include: price outside allowed range, quantity below
    /// minimum, post-only order would cross, reduce-only with no position.
    ///
    /// Not transient — do not retry the same request. Adjust order parameters.
    #[error("order rejected: {0}")]
    OrderRejected(String),

    /// Cancel request failed because the order was already cancelled, as the venue's answer
    /// itself says.
    ///
    /// This is a state conflict, not an error per se — the desired end state
    /// (order cancelled) has already been achieved. A venue answer that says only that the order
    /// is not live, without saying whether it was cancelled or filled, is
    /// [`OrderNotLive`](Self::OrderNotLive) instead.
    ///
    /// Not transient — do not retry. The order is already in the cancelled state.
    #[error("order already cancelled")]
    OrderAlreadyCancelled,

    /// Cancel request failed because the order was already fully filled.
    ///
    /// This is a state conflict — the order completed before the cancel arrived.
    /// The caller should reconcile their local state with the fill.
    ///
    /// Not transient — do not retry. The order no longer exists to cancel.
    #[error("order already fully filled")]
    OrderAlreadyFullyFilled,

    /// Cancel request failed because the order had already expired.
    ///
    /// This is a state conflict — the order's own deadline retired it before the cancel arrived,
    /// so the desired end state (order no longer working) has already been achieved. Distinct from
    /// [`OrderAlreadyCancelled`](Self::OrderAlreadyCancelled) because nobody asked for it: a
    /// time-in-force such as [`GoodTillDate`](crate::order::TimeInForce::GoodTillDate) retired it
    /// unprompted, and a caller reconciling its local state needs to know which of the two happened.
    ///
    /// Not transient — do not retry. The order no longer exists to cancel.
    #[error("order already expired")]
    OrderAlreadyExpired,

    /// Cancel request failed because the venue no longer holds the order live, and its answer
    /// does not say why: the order may have been cancelled, filled or expired, or never placed.
    ///
    /// Binance answers `-2011` "Unknown order sent." and `-2013` "Order does not exist." this way,
    /// Hyperliquid "Order was never placed, already canceled, or filled.", and Alpaca a 422 naming
    /// a status that is not an end (`order is already in "replaced" state`). Unlike
    /// [`OrderAlreadyCancelled`](Self::OrderAlreadyCancelled) and
    /// [`OrderAlreadyFullyFilled`](Self::OrderAlreadyFullyFilled), it does not say how the order
    /// ended, so it may have filled: look the order up
    /// ([`OrderStatusClient`](crate::client::OrderStatusClient), or
    /// [`settle_cancel`](crate::client::unknown_outcome::settle_cancel)) before treating it as
    /// cancelled. The `String` carries the venue's message.
    ///
    /// A venue may answer another request on an existing order the same way (Binance does, for an
    /// amend or the cancel leg of a cancel-replace, and IBKR's 104 refuses an amend of an order
    /// that has filled or been cancelled). There it means the request was not applied
    /// because the order is not live, and how it ended is equally unknown.
    ///
    /// Not transient — do not retry the cancel.
    #[error("order not live at the venue: {0}")]
    OrderNotLive(String),

    /// Open request refused because its [`ClientOrderId`] is already in use at the venue.
    ///
    /// The refusal concerns this request alone: the order already under the id is **unaffected**,
    /// and is not reported ended by it. What "in use" means is the venue's rule. On the
    /// [`SimulatedVenue`] and the IBKR client it is an order still working under the id, and an id
    /// is free again once its order has ended. Binance documents an id as unique among open
    /// orders. The `String` carries the venue's message, or the client's own where it refused the
    /// request before sending it.
    ///
    /// Reported by the [`SimulatedVenue`], by the IBKR client, which refuses the request before it
    /// reaches TWS, since TWS never sees a client order id, and by the Binance spot and margin
    /// clients, from Binance's `"Duplicate order sent."`. Other clients report a venue's duplicate
    /// rejection as [`OrderRejected`](Self::OrderRejected) until its message has been confirmed.
    ///
    /// Not transient — the same request fails identically while the order under the id works.
    /// Use another id, or wait for that order to end.
    ///
    /// [`ClientOrderId`]: crate::order::id::ClientOrderId
    /// [`SimulatedVenue`]: crate::exchange::mock::SimulatedVenue
    #[error("client order id in use: {0}")]
    DuplicateClientOrderId(String),

    /// The exchange refused the request itself, rather than an order it carried.
    ///
    /// The request was malformed or asked for something the venue does not serve — a missing,
    /// malformed or out-of-range parameter, such as a query time window longer than the venue
    /// allows. Distinct from [`OrderRejected`](Self::OrderRejected), which is an order failing a
    /// business rule; this variant arises from queries and other non-order requests. The message
    /// carries the venue's own error code where it provides one (e.g. `-1127 ...` on Binance).
    ///
    /// Not transient — the same request fails identically on retry. Change the request.
    #[error("request rejected: {0}")]
    RequestRejected(String),

    /// Order refused because the venue would not lend what it needed: a short sale, or a margin
    /// order that borrows to cover itself.
    ///
    /// Distinct from [`OrderRejected`](Self::OrderRejected) so a caller can tell a refused borrow
    /// apart from a malformed order, and from [`BalanceInsufficient`](Self::BalanceInsufficient),
    /// which is the account's own funds running short. A borrow can be refused for a long too: on
    /// Binance margin, an order that borrows to buy is refused when the venue has too little of
    /// the asset to lend or the borrow would exceed the account's limit. [`BorrowReject`] says
    /// why.
    ///
    /// Reported by the Binance margin client, by Binance's code, by the Alpaca client, by the
    /// text of a 403 or 422, and by the
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue), for a short its
    /// [`ShortabilityProvider`](crate::shortability::ShortabilityProvider) does not allow, a CFD's
    /// or a spot sell's that borrows on a margin account, and for a spot margin borrow past an
    /// asset's cap
    /// ([`SpotMarginConfig::with_max_borrow`](crate::margin::SpotMarginConfig::with_max_borrow)).
    /// Other clients report such refusals as [`OrderRejected`](Self::OrderRejected) until their
    /// venue's wording is confirmed.
    ///
    /// Not transient — the same request fails identically until the venue's lending changes.
    #[error("borrow rejected: {0}")]
    BorrowRejected(BorrowReject),

    /// Order refused on arrival by a venue rule that [`OpenRefusal`] names: the venue's cutoff on
    /// an option's expiry day, a post-only order the market would have filled at once, or an
    /// immediate order that found nothing to trade.
    ///
    /// Distinct from [`OrderRejected`](Self::OrderRejected) so a caller can act on the rule: only
    /// [`OpenRefusal::ExpiryDayCutoff`] means that part of the order would open or increase a
    /// position and that an order that only closes it may still be accepted. It is distinct from
    /// [`BalanceInsufficient`](Self::BalanceInsufficient) too: the account could pay for the order.
    ///
    /// Reported by the [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) for every
    /// [`OpenRefusal`], under its [`ExpiryDayCutoff`](crate::expiry::ExpiryDayCutoff),
    /// [`PostOnlyCrossing`](crate::fill::PostOnlyCrossing) and
    /// [`ImmediateRemainder`](crate::fill::ImmediateRemainder); by the Binance spot and margin
    /// clients for [`OpenRefusal::WouldTakeLiquidity`] (its wording confirmed on spot; margin
    /// reads the same classifier); and by the Hyperliquid client for
    /// [`OpenRefusal::WouldTakeLiquidity`], [`OpenRefusal::ImmediateUnfilled`] and
    /// [`OpenRefusal::InsufficientLiquidity`]. Other clients report such refusals as
    /// [`OrderRejected`](Self::OrderRejected) until their venue's wording is confirmed, so a
    /// caller trading live must handle that refusal there too.
    ///
    /// Not transient while the rule holds, which depends on the refusal:
    /// [`OpenRefusal::ExpiryDayCutoff`] holds until the venue's rule changes, so the same order
    /// fails identically; the others follow the book, so the same order may be taken once the
    /// market moves, and a post-only order can be re-priced and sent again.
    #[error("open refused: {0}")]
    OpenRefused(OpenRefusal),

    /// Order or amend refused because the instrument is not trading now: halted, paused, or
    /// quoting only. The message names the instrument and the venue.
    ///
    /// Distinct from [`OrderRejected`](Self::OrderRejected) so a caller can tell that the same
    /// order may be taken once the instrument trades again, and from
    /// [`InstrumentInvalid`](Self::InstrumentInvalid): the instrument exists and still trades.
    /// A cancel is never refused this way.
    ///
    /// Reported by the [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) under
    /// [`HaltPolicy::Reject`](crate::fill::HaltPolicy::Reject), and under
    /// [`HaltPolicy::Hold`](crate::fill::HaltPolicy::Hold) for an immediate-or-cancel or
    /// fill-or-kill order. Other clients report a venue's refusal of an order on a halted
    /// instrument as [`OrderRejected`](Self::OrderRejected) until their venue's wording is
    /// confirmed, so a caller trading live must handle that refusal there too.
    ///
    /// Not transient while the state holds: the same request fails identically until the venue
    /// reports the instrument trading again.
    #[error("instrument not trading ({0}): {1}")]
    NotTrading(VenueTradingState, String),

    /// Order or amend refused because its limit price is beyond the instrument's price band, such
    /// as a Limit Up-Limit Down band: a buy above the band's upper limit, or a sell below its
    /// lower one. The [`BoundsViolation`] names the band's limit and the order's price.
    ///
    /// Distinct from [`OrderRejected`](Self::OrderRejected) so a caller can tell that the same
    /// order may be taken once the band moves, and from
    /// [`OrderError::OutOfBounds`], the instrument's
    /// standing limits: a band moves with the market.
    ///
    /// Reported by the [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) under
    /// [`BandPolicy::Reject`](crate::fill::BandPolicy::Reject). Other clients report a venue's
    /// refusal of an order outside its band as [`OrderRejected`](Self::OrderRejected) until their
    /// venue's wording is confirmed, so a caller trading live must handle that refusal there too.
    ///
    /// Not transient while the band holds: the same request fails identically until the band
    /// moves.
    #[error("outside the price band: {0}")]
    OutsidePriceBand(BoundsViolation),

    /// An instruction about how a held option is exercised was refused: see
    /// [`OptionExerciseClient`](crate::client::OptionExerciseClient). [`ExerciseRefusal`] says
    /// why.
    ///
    /// Distinct from [`OrderRejected`](Self::OrderRejected) and
    /// [`RequestRejected`](Self::RequestRejected) because an exercise instruction is neither an
    /// order nor a query, and its refusals have reasons a caller acts on differently: no position
    /// to instruct, a quantity the venue cannot take, or a deadline passed.
    ///
    /// Not transient — the same instruction fails identically until the position, or the
    /// instruction, changes.
    #[error("exercise instruction refused: {0}")]
    ExerciseRefused(ExerciseRefusal),
}

impl<AssetKey, InstrumentKey> ApiError<AssetKey, InstrumentKey> {
    /// A [`RateLimit`](Self::RateLimit) refusal, with the venue's minimum wait when it sent one.
    pub fn rate_limited(retry_after: Option<Duration>) -> Self {
        Self::RateLimit { retry_after }
    }

    /// The venue's minimum wait before a retry: `Some` only for a
    /// [`RateLimit`](Self::RateLimit) whose venue sent a hint the client could read.
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimit { retry_after } => *retry_after,
            _ => None,
        }
    }
}

/// Which venue rule refused an order request on arrival, as carried by
/// [`ApiError::OpenRefused`].
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error,
)]
pub enum OpenRefusal {
    /// The order is on an option at or after the venue's cutoff on its expiry day, from which the
    /// venue takes only orders that close a position in it: see
    /// [`ExpiryDayCutoff`](crate::expiry::ExpiryDayCutoff).
    #[error(
        "the option's expiry-day cutoff at {cutoff} has passed, and only an order that closes a \
         position is taken"
    )]
    ExpiryDayCutoff {
        /// The instant from which the venue refuses the option's opening orders.
        cutoff: Timestamp,
    },

    /// A post-only order the market would have filled at once: it asked never to take liquidity,
    /// and the venue refuses it rather than place it. Re-price it and send it again.
    ///
    /// Reported by the simulated venue under
    /// [`PostOnlyCrossing::Refused`](crate::fill::PostOnlyCrossing::Refused), and by the Binance
    /// spot and margin and Hyperliquid clients.
    ///
    /// Holds only while the market stays where it was.
    #[error("a post-only order would have taken liquidity at once")]
    WouldTakeLiquidity,

    /// An immediate-or-cancel or fill-or-kill limit order with nothing to match at its limit: it
    /// asked to trade now or not at all, and the venue refuses it rather than end it unfilled.
    ///
    /// Reported by the simulated venue under
    /// [`ImmediateRemainder::RefusedWhenUnfilled`](crate::fill::ImmediateRemainder::RefusedWhenUnfilled),
    /// and by the Hyperliquid client.
    ///
    /// Holds only while the market stays where it was: the same order may trade once the book
    /// reaches its limit.
    #[error("an immediate order found nothing to match at its limit")]
    ImmediateUnfilled,

    /// An order with no limit price of its own, such as a market order, that found no size to
    /// trade against.
    ///
    /// Reported by the simulated venue under
    /// [`ImmediateRemainder::RefusedWhenUnfilled`](crate::fill::ImmediateRemainder::RefusedWhenUnfilled),
    /// and by the Hyperliquid client.
    ///
    /// Holds only while the book has no size: the same order may trade once it has some.
    #[error("an order with no limit price found no liquidity to trade against")]
    InsufficientLiquidity,
}

/// Why a venue refused an exercise instruction, as carried by [`ApiError::ExerciseRefused`].
///
/// Each implementation of [`OptionExerciseClient`](crate::client::OptionExerciseClient) says which
/// of these its venue reports.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum ExerciseRefusal {
    /// The account holds no position in the option.
    #[error("the account holds no position in the option")]
    NoPosition,
    /// The account is short the option: only its holder, the long, instructs how it is exercised.
    #[error("the account is short the option, and only a long position can be instructed")]
    ShortPosition,
    /// The instruction names a quantity of contracts, and the venue instructs only a whole
    /// position. Send
    /// [`ExerciseQuantity::WholePosition`](crate::exercise::ExerciseQuantity::WholePosition), or
    /// sell what is not to be instructed first.
    #[error("the venue takes an instruction for the whole position only, not a quantity")]
    QuantityUnsupported,
    /// The option has expired.
    #[error("the option expired at {expiry}")]
    Expired {
        /// The option's expiry.
        expiry: Timestamp,
    },
    /// The venue takes the instruction only on the option's expiry day, and this is not it: the
    /// day has yet to come, or it has passed.
    #[error("the venue takes the instruction only on the option's expiry day, {expiry_day}")]
    NotExpiryDay {
        /// The option's expiry day, as the venue dates it.
        expiry_day: Date,
    },
    /// The venue's deadline for the instruction has passed.
    #[error("the venue's deadline for the instruction, {deadline}, has passed")]
    PastDeadline {
        /// The instant from which the venue refuses the instruction.
        deadline: Timestamp,
    },
    /// The venue refused the instruction for a reason none of the other variants names: its own
    /// message, with its error code where it gave one.
    ///
    /// The text is the venue's, for a person to read, and may change without notice. A reason
    /// that callers need to act on gets its own variant once a venue is seen to report it.
    #[error("the venue refused the instruction: {0}")]
    Other(String),
}

/// Formats a [`RateLimit`](ApiError::RateLimit)'s hint for its message: nothing when there is
/// none.
struct RetryAfter(Option<Duration>);

impl fmt::Display for RetryAfter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(retry_after) => write!(f, "; retry after {retry_after:?}"),
            None => Ok(()),
        }
    }
}

/// Why a venue refused to lend for an order, as carried by [`ApiError::BorrowRejected`].
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct BorrowReject {
    /// The kind of refusal.
    pub reason: BorrowRejectReason,
    /// The venue's own code for the refusal, where it gave one (e.g. `-3045` on Binance,
    /// `40310000` on Alpaca).
    ///
    /// For diagnostics only, not a stable contract: match on [`reason`](Self::reason) instead. A
    /// venue may reuse a code for several refusals, as Alpaca's generic `40310000` is.
    pub venue_code: Option<String>,
    /// The venue's message. It may itself carry the code, as Binance's does.
    pub message: String,
    /// How much more the venue could still have lent, in the units the order was sized in, where
    /// known: for a short sale, the most a smaller order could have sold short; for a spot margin
    /// sell, the most it could have borrowed, on top of whatever free base the account holds and no
    /// resting sell will take. For an amend, it is what is left beyond what the order already takes
    /// as it rests. Set by the simulated venue; no live client reports it yet.
    pub available: Option<Decimal>,
}

impl BorrowReject {
    /// A refusal for `reason`, with the venue's code where it gave one, and its message.
    pub fn new(reason: BorrowRejectReason, venue_code: Option<String>, message: String) -> Self {
        Self {
            reason,
            venue_code,
            message,
            available: None,
        }
    }

    /// With how much the venue could still have lent.
    #[must_use]
    pub fn with_available(mut self, available: Decimal) -> Self {
        self.available = Some(available);
        self
    }
}

impl fmt::Display for BorrowReject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            reason,
            venue_code,
            message,
            available,
        } = self;
        write!(f, "{reason}")?;
        if let Some(code) = venue_code {
            write!(f, " (code {code})")?;
        }
        write!(f, ": {message}")?;
        if let Some(available) = available {
            write!(f, " ({available} available)")?;
        }
        Ok(())
    }
}

/// The kind of borrow refusal carried by a [`BorrowReject`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub enum BorrowRejectReason {
    /// The instrument cannot be sold short at all, whoever asks (e.g. Alpaca's "asset X cannot be
    /// sold short").
    NotShortable,
    /// Borrowing is barred for this account, or for this asset on this account (e.g. Binance
    /// `-3008`, `-3012` and `-3014`, Alpaca's "account is not allowed to short").
    BorrowDisabled,
    /// The venue has too little of the asset to lend right now (e.g. Binance `-3045`). It may
    /// lend again later.
    InventoryUnavailable,
    /// The borrow would exceed what the account may borrow (e.g. Binance `-3006`).
    BorrowLimitExceeded,
    /// A short-sale restriction is in effect, such as the SEC's Rule 201 circuit breaker after a
    /// 10% fall, and the order would sell short at or below the best bid. A short sale priced
    /// above the bid may still be accepted.
    ShortSaleRestricted,
    /// A borrow refusal of a kind not listed here. The [`BorrowReject`] message says which.
    Other,
}

impl fmt::Display for BorrowRejectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotShortable => "not shortable",
            Self::BorrowDisabled => "borrow disabled",
            Self::InventoryUnavailable => "inventory unavailable",
            Self::BorrowLimitExceeded => "borrow limit exceeded",
            Self::ShortSaleRestricted => "short sale restricted",
            Self::Other => "other",
        })
    }
}

/// Represents all errors that can be generated when cancelling or opening orders.
///
/// This is a subset of [`ClientError`] for order-specific operations. Use
/// [`is_transient()`](Self::is_transient) to determine retry eligibility.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum OrderError<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    /// Connectivity-based error (timeout, socket failure, exchange offline), or a venue failure
    /// that leaves the order's status unknown.
    ///
    /// Transient — retry with backoff — unless the connection is
    /// [`Closed`](ConnectivityError::Closed): read [`is_transient`](Self::is_transient). See
    /// [`ConnectivityError`] for details. The order may or may not have reached the matching
    /// engine, so before resubmitting an open request, reconcile its state (open orders, fills); a
    /// blind retry can place it twice.
    ///
    /// For an open request, this means **the outcome is unknown**, not that the open failed: see
    /// [`is_outcome_unknown`](Self::is_outcome_unknown). A client that knows the request never
    /// left returns [`NotPlaced`](Self::NotPlaced) instead.
    #[error("connectivity: {0}")]
    Connectivity(#[from] ConnectivityError),

    /// The order was not placed, and this is known rather than guessed: see [`NotPlacedReason`].
    ///
    /// Unlike [`Connectivity`](Self::Connectivity), it ends the order. Resubmitting the open
    /// request cannot place the order twice.
    #[error("not placed: {0}")]
    NotPlaced(NotPlacedReason),

    /// API-based error (rate limit, invalid instrument, order rejected, etc.).
    ///
    /// Retry semantics depend on the specific [`ApiError`] variant. Only
    /// [`ApiError::RateLimit`] is transient; other variants are not.
    #[error("order rejected: {0}")]
    Rejected(#[from] ApiError<AssetKey, InstrumentKey>),

    /// The order type is not supported by this connector, or the venue refused it as a type it
    /// does not take for this account or instrument.
    ///
    /// Non-transient — place a different order type. A connector usually returns this without
    /// sending the request (e.g., trailing stop orders on a connector that only supports
    /// market/limit); when the venue's own refusal says so, it can also come back after the round
    /// trip.
    #[error("unsupported order type: {0}")]
    UnsupportedOrderType(String),

    /// A quantity or price in the request has more precision than the venue accepts, so the
    /// client refused it without sending it, or a
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) given the instrument's
    /// [`OrderRules`](crate::rules::OrderRules) refused it as the venue would.
    ///
    /// Non-transient — change the request. A client that refuses this way never rounds a value
    /// itself, because rounding would place a different order than the one requested; it
    /// documents how to read the venue's precision so the caller can round first.
    #[error("invalid precision: {0}")]
    InvalidPrecision(PrecisionViolation),

    /// A value in the request is outside the range the venue accepts for the instrument, so the
    /// client refused it without sending it, or a
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) given the instrument's
    /// [`OrderRules`](crate::rules::OrderRules) refused it as the venue would.
    ///
    /// Non-transient — change the request. Unlike [`InvalidPrecision`](Self::InvalidPrecision),
    /// which says a value is badly formed, this says a well-formed value is too small or too
    /// large: below a minimum price, quantity, notional or trailing offset, or above a maximum.
    /// The error carries the limit that was broken, so the caller can resize the order. A client
    /// checks only the rules it has loaded (see [`OrderRules`](crate::rules::OrderRules)); a
    /// request that passes can still be rejected by the venue.
    #[error("out of bounds: {0}")]
    OutOfBounds(BoundsViolation),

    /// The request names a [`MarginEffect`] this client cannot honour, so it refused the order
    /// without sending it.
    ///
    /// Non-transient — drop the effect (`RequestOpen::margin_effect` of `None` takes the client's
    /// default) or send the order to a client that honours it. A client refuses rather than
    /// ignores an effect it cannot honour, because placing the order without it would borrow, or
    /// not repay, against the caller's intent. Which effects a client honours is on its type: a
    /// spot or cash account takes only [`NoSideEffect`](MarginEffect::NoSideEffect), a venue
    /// with account-level margin takes none.
    #[error("unsupported margin effect: {0:?}")]
    UnsupportedMarginEffect(MarginEffect),

    /// The request carries [`VenueOrderOptions`] this client or venue does not take, so the order
    /// was refused without being sent: options for another venue or ones this client does not
    /// read, an IB algo on a combo, or a simulated venue not set to fill such orders.
    ///
    /// Non-transient — drop the options, or send the order to the venue they name. A client
    /// refuses rather than ignores them, because placing the order without them would work it
    /// differently from what its sender asked.
    #[error("unsupported venue options: {0}")]
    UnsupportedVenueOptions(VenueOrderOptions),

    /// The order's [`TimeInForce`] is one this client or venue does not take for it, so the order
    /// was refused without being sent.
    ///
    /// Non-transient — place the order with a time in force that is taken. `reason` says which
    /// ones are, or what honouring this one would need. A client refuses rather than sending a
    /// nearer time in force in its place, which would leave the order working longer, or shorter,
    /// than its sender asked. Built with
    /// [`OrderError::unsupported_time_in_force`].
    #[error("unsupported time in force {time_in_force}: {reason}")]
    #[non_exhaustive]
    UnsupportedTimeInForce {
        time_in_force: TimeInForce,
        reason: String,
    },

    /// An amend refused without being sent, or by the venue for a reason given in
    /// [`AmendRefusal`]: the order is unchanged.
    ///
    /// Non-transient — change the amend, or cancel the order and place a new one — except
    /// [`AmendRefusal::NotYetAccepted`], which the same amend may get past once the venue has
    /// accepted the order.
    #[error("amend refused: {0}")]
    AmendRefused(AmendRefusal),

    /// The venue refused the amend, for a reason given in [`AmendRefusal`], and the order ended
    /// with it: it is no longer working.
    ///
    /// A venue that carries out an amend by cancelling the order and then placing it again with
    /// the new terms answers this way when the new order is refused, since the cancel stands.
    /// Hyperliquid does: see [`AmendSupport`](crate::order::amend::AmendSupport) as its client
    /// declares it. So does a venue that refuses an amend by cancelling the order: IBKR, for a
    /// modify its price check rejects. The order's fills before it ended still arrive as trades
    /// on the account stream, which reports the end too.
    ///
    /// Non-transient as an answer: there is no order left to amend. Place a new one.
    #[error("amend refused, and the order ended: {0}")]
    AmendEndedOrder(AmendRefusal),

    /// A cancel concluded not made, for a reason given in [`CancelRefusal`]: the order is still
    /// working.
    ///
    /// Non-transient as an answer: the order is live, so a new cancel may be sent.
    #[error("cancel refused: {0}")]
    CancelRefused(CancelRefusal),
}

/// One field an amend can change: see [`AmendPatch`](crate::order::amend::AmendPatch).
#[derive(
    Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Display,
)]
pub enum AmendField {
    #[display("price")]
    Price,
    #[display("quantity")]
    Quantity,
    #[display("trigger price")]
    TriggerPrice,
}

/// Why an amend was refused.
///
/// Carried by [`OrderError::AmendRefused`], which leaves the order unchanged, and by the engine's
/// refusal of an amend it does not send; and by [`OrderError::AmendEndedOrder`], for an amend
/// whose refusal ended the order.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum AmendRefusal {
    /// The client cannot amend this field: see
    /// [`AmendSupport`](crate::order::amend::AmendSupport).
    #[error("the {field} cannot be amended")]
    Unsupported { field: AmendField },

    /// The client can only lower this field, and the amend raises it.
    #[error("the {field} can only be lowered")]
    Increase { field: AmendField },

    /// The client amends one field at a time, and the amend changes more.
    #[error("only one field can be amended at a time")]
    MultipleFields,

    /// The amend changes nothing.
    #[error("the amend changes nothing")]
    NoChange,

    /// The order has no such field: a price on an order without a limit price, or a trigger on
    /// a kind without an amendable trigger.
    #[error("the order has no {field} to amend")]
    NotOnKind { field: AmendField },

    /// The new total quantity is not above the quantity already filled.
    #[error("the quantity must be above the {filled} already filled")]
    QuantityNotAboveFilled { filled: Decimal },

    /// The client sends the whole order again to amend it, and the order's reduce-only flag is
    /// not known: see [`AmendTarget::reduce_only`](crate::order::amend::AmendTarget::reduce_only).
    #[error("the order's reduce-only flag is not known, and the amend would have to send it")]
    ReduceOnlyUnknown,

    /// The client sends the whole order again to amend it, and the order's time in force is not
    /// known: see [`AmendTarget::known_time_in_force`](crate::order::amend::AmendTarget::known_time_in_force).
    #[error("the order's time in force is not known, and the amend would have to send it")]
    TimeInForceUnknown,

    /// The order is not tracked as working: unknown, or ended.
    #[error("the order is not tracked")]
    Untracked,

    /// The order is not resting with nothing in flight: its open, its cancel or another amend
    /// has not been answered yet. One request at a time per order.
    #[error("the order has a request in flight")]
    RequestInFlight,

    /// The amend's answer was lost, and the venue went on listing the order as it was before the
    /// amend: the engine's `ExecutionManager` concluded it was not made.
    #[error("the venue still lists the order as it was")]
    NotApplied,

    /// The venue has not yet accepted the order for execution, and does not amend it until it
    /// has: Alpaca's `pending_new` (routed, not yet accepted) and `accepted` (received, not yet
    /// routed, as an equity order queued for the open is), and the simulated venue's order held
    /// for a later bar or a fresh market, or queued for the open. The order is unchanged and still
    /// working, and the same amend may be made once the venue accepts it, so
    /// [`OrderError::is_transient`] is `true`: whether and when to send it again is the caller's.
    ///
    /// The wait is the venue's, not a fixed time: moments while an order is routed, until the
    /// session opens for one queued for the open, and until the next bar or market observation
    /// in the simulated venue. Bound any retry, and expect a market order, once accepted, to
    /// fill rather than be amended.
    #[error("the venue has not yet accepted the order")]
    NotYetAccepted,

    /// The order is post-only, and its new price would cross the market: amended, it would
    /// take liquidity rather than rest.
    #[error("the order is post-only, and its new price would take liquidity")]
    WouldTakeLiquidity,

    /// The venue refused the amend for the order's kind, time in force or instrument, for a
    /// reason the client cannot declare in advance. The message is the venue's or the client's.
    #[error("{0}")]
    Venue(String),
}

/// Why a cancel is known not to have been made, leaving the order working.
///
/// Carried by [`OrderError::CancelRefused`].
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum CancelRefusal {
    /// The cancel's answer was lost, or did not say whether the order was still live, and the
    /// venue went on listing the order as live: a lookup concluded the cancel was not made. See
    /// [`settle_cancel`](crate::client::unknown_outcome::settle_cancel).
    #[error("the venue still lists the order as live")]
    NotApplied,
}

/// How an order is known not to have been placed.
///
/// Carried by [`OrderError::NotPlaced`].
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum NotPlacedReason {
    /// The open request never left the client, because the connection failed before the send:
    /// refused, unresolved, or a closed channel to a simulated venue.
    ///
    /// A client returns this only where the failure provably came before the send. A failure it
    /// cannot place is [`OrderError::Connectivity`].
    #[error("not sent: {0}")]
    NotSent(ConnectivityError),

    /// The open's outcome was unknown, and the venue, asked about the order by its client order
    /// id several times since, does not know it.
    ///
    /// The engine's `ExecutionManager` reports this, after the lookups its policy sets out.
    #[error("unknown to the venue")]
    UnknownToVenue,

    /// The open was held back behind the cancels of its
    /// [`CancelThenOpen`](crate::order::request::CancelThenOpen) group, and was never sent because
    /// one of them failed.
    ///
    /// `cancel` is the client order id of the first cancel the group waited on whose answer was an
    /// error, a timeout included: one of the group's own, or one it waited for in place of a held
    /// open it cancelled, which may have been answered before the group was sent (see
    /// [`CancelThenOpen`](crate::order::request::CancelThenOpen)). That
    /// cancel's own answer says why it failed, and comes first. Only a group whose
    /// [`OnCancelFailure`](crate::order::request::OnCancelFailure) is
    /// [`DropOpens`](crate::order::request::OnCancelFailure::DropOpens) drops its opens.
    #[error("not sent: the preceding cancel of {cancel} failed")]
    CancelFailed {
        /// The client order id of the first cancel the group waited on that failed.
        cancel: ClientOrderId,
    },
}

/// A value in an order request with more precision than the venue accepts, or that is not
/// positive.
///
/// Carried by [`OrderError::InvalidPrecision`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct PrecisionViolation {
    /// Which value of the request broke the rule.
    pub field: OrderField,
    /// The value as requested.
    pub value: Decimal,
    /// The rule it broke.
    pub limit: PrecisionLimit,
}

impl PrecisionViolation {
    /// The request's `field`, of `value`, breaks `limit`.
    pub fn new(field: OrderField, value: Decimal, limit: PrecisionLimit) -> Self {
        Self {
            field,
            value,
            limit,
        }
    }
}

impl fmt::Display for PrecisionViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            field,
            value,
            limit,
        } = self;
        write!(f, "{field} {value} ")?;
        match limit {
            PrecisionLimit::DecimalPlaces { max } => {
                write!(f, "has more than {max} decimal places")
            }
            PrecisionLimit::SignificantFigures { max } => {
                write!(
                    f,
                    "is not an integer and has more than {max} significant figures"
                )
            }
            PrecisionLimit::NotRepresentable => {
                write!(f, "cannot be sent exactly in the venue's number format")
            }
            PrecisionLimit::NotPositive => write!(f, "is not positive"),
            PrecisionLimit::NotOnGrid { step } => {
                write!(f, "is not a multiple of {step}")
            }
        }
    }
}

/// A value in an order request that is below a venue minimum or above a venue maximum.
///
/// Carried by [`OrderError::OutOfBounds`], and by [`ApiError::OutsidePriceBand`] for a price
/// beyond the instrument's price band.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct BoundsViolation {
    /// Which value of the request broke the bound.
    pub field: OrderField,
    /// Whether `value` is below the minimum or above the maximum.
    pub bound: Bound,
    /// The limit `value` broke.
    pub limit: Decimal,
    /// The value as requested. For [`OrderField::Notional`] it is the price times the quantity:
    /// for a market order, which has no price, the reference price it was measured at (see
    /// [`OrderRules::check_market_notional`](crate::rules::OrderRules::check_market_notional)).
    pub value: Decimal,
}

impl BoundsViolation {
    /// The request's `field`, of `value`, is beyond the `bound` at `limit`.
    pub fn new(field: OrderField, bound: Bound, limit: Decimal, value: Decimal) -> Self {
        Self {
            field,
            bound,
            limit,
            value,
        }
    }
}

impl fmt::Display for BoundsViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            field,
            bound,
            limit,
            value,
        } = self;
        let (relation, name) = match bound {
            Bound::Min => ("below", "minimum"),
            Bound::Max => ("above", "maximum"),
        };
        write!(f, "{field} {value} is {relation} the {name} {limit}")
    }
}

/// Which end of a range a [`BoundsViolation`] broke.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub enum Bound {
    /// The value is below the minimum.
    Min,
    /// The value is above the maximum.
    Max,
}

/// A value of an order request, as named by a [`PrecisionViolation`] or [`BoundsViolation`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub enum OrderField {
    /// The order's quantity.
    Quantity,
    /// The order's limit price.
    Price,
    /// The price that triggers a stop or take-profit order.
    TriggerPrice,
    /// A trailing order's offset.
    TrailingOffset,
    /// The order's price times its quantity, in the quote asset. Never a request field of its
    /// own: only a [`BoundsViolation`] names it.
    Notional,
}

impl fmt::Display for OrderField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Quantity => "quantity",
            Self::Price => "price",
            Self::TriggerPrice => "trigger price",
            Self::TrailingOffset => "trailing offset",
            Self::Notional => "notional",
        })
    }
}

/// A venue's precision rule, as broken by a [`PrecisionViolation`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub enum PrecisionLimit {
    /// The value may have at most `max` decimal places.
    DecimalPlaces {
        /// The most decimal places allowed.
        max: u32,
    },
    /// The value may have at most `max` significant figures, unless it is an integer.
    SignificantFigures {
        /// The most significant figures allowed.
        max: u32,
    },
    /// The value cannot be sent exactly: the venue's client library converts it to a number
    /// format that would change it.
    NotRepresentable,
    /// The value is zero or negative. A quantity, price or trailing offset must be positive.
    NotPositive,
    /// The value is not a whole multiple of `step`: a price must sit on the instrument's tick
    /// grid and a quantity on its lot grid, counted from zero.
    NotOnGrid {
        /// The grid's step: the tick size for a price, the lot step for a quantity.
        step: Decimal,
    },
}

impl<AssetKey, InstrumentKey> OrderError<AssetKey, InstrumentKey> {
    /// Returns `true` if this error is likely transient and the operation
    /// may succeed if retried after a suitable backoff.
    ///
    /// # Transient errors
    /// - [`Connectivity`](Self::Connectivity) errors (timeout, socket, offline), except
    ///   [`ConnectivityError::Closed`]
    /// - [`Rejected(ApiError::RateLimit)`](ApiError::RateLimit), though not before its
    ///   `retry_after`
    ///
    /// # Non-transient errors
    /// - [`Connectivity`](Self::Connectivity) with [`ConnectivityError::Closed`]: the connection
    ///   will not come back
    /// - Other [`Rejected`](Self::Rejected) errors (invalid instrument, insufficient balance,
    ///   refused borrow, etc.)
    /// - [`UnsupportedOrderType`](Self::UnsupportedOrderType),
    ///   [`InvalidPrecision`](Self::InvalidPrecision),
    ///   [`OutOfBounds`](Self::OutOfBounds),
    ///   [`UnsupportedMarginEffect`](Self::UnsupportedMarginEffect),
    ///   [`UnsupportedVenueOptions`](Self::UnsupportedVenueOptions),
    ///   [`AmendRefused`](Self::AmendRefused) (but see below) and
    ///   [`CancelRefused`](Self::CancelRefused)
    ///
    /// [`AmendRefused(AmendRefusal::NotYetAccepted)`](AmendRefusal::NotYetAccepted) is transient:
    /// the venue amends the order once it has accepted it, which may take until the session
    /// opens, so a backoff alone may not be enough to get past it.
    ///
    /// [`NotPlaced`](Self::NotPlaced) is transient when the request was not sent for a connection
    /// failure, since a later send may get through. It is not when the venue does not know the
    /// order, or when the open was dropped because a cancel it waited on failed.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Connectivity(e) | Self::NotPlaced(NotPlacedReason::NotSent(e)) => {
                e.is_transient()
            }
            Self::NotPlaced(
                NotPlacedReason::UnknownToVenue | NotPlacedReason::CancelFailed { .. },
            ) => false,
            Self::Rejected(ApiError::RateLimit { .. })
            | Self::AmendRefused(AmendRefusal::NotYetAccepted) => true,
            Self::Rejected(_) => false,
            Self::UnsupportedOrderType(_)
            | Self::InvalidPrecision(_)
            | Self::OutOfBounds(_)
            | Self::UnsupportedMarginEffect(_)
            | Self::UnsupportedVenueOptions(_)
            | Self::UnsupportedTimeInForce { .. }
            | Self::AmendRefused(_)
            | Self::AmendEndedOrder(_)
            | Self::CancelRefused(_) => false,
        }
    }

    /// [`UnsupportedTimeInForce`](Self::UnsupportedTimeInForce): `time_in_force` is not taken, for
    /// the `reason` given.
    pub fn unsupported_time_in_force(
        time_in_force: TimeInForce,
        reason: impl Into<String>,
    ) -> Self {
        Self::UnsupportedTimeInForce {
            time_in_force,
            reason: reason.into(),
        }
    }

    /// Returns `true` if, as the answer to an open request, this error leaves the order's outcome
    /// unknown: the order may be live at the venue.
    ///
    /// Only [`Connectivity`](Self::Connectivity) does. Every other error says the order was not
    /// placed.
    pub fn is_outcome_unknown(&self) -> bool {
        matches!(self, Self::Connectivity(_))
    }

    /// Returns `true` if, as the answer to a cancel request, this error leaves unknown whether
    /// the order is still working, so only a lookup of the order settles it.
    ///
    /// [`Connectivity`](Self::Connectivity) does: the venue may have cancelled the order. So does
    /// [`ApiError::OrderNotLive`]: the order is not live, but may have filled rather than been
    /// cancelled. A refusal, and an answer that proves how the order ended
    /// ([`proves_order_ended`](Self::proves_order_ended)), do not.
    pub fn is_cancel_outcome_unknown(&self) -> bool {
        matches!(
            self,
            Self::Connectivity(_) | Self::Rejected(ApiError::OrderNotLive(_))
        )
    }

    /// Returns `true` if, as the answer to a cancel request, this error proves the order has
    /// ended, and says how: [`ApiError::OrderAlreadyCancelled`],
    /// [`ApiError::OrderAlreadyFullyFilled`] or [`ApiError::OrderAlreadyExpired`].
    ///
    /// Such an answer carries no fills: the order's fills still arrive as trades on the account
    /// stream.
    pub fn proves_order_ended(&self) -> bool {
        matches!(
            self,
            Self::Rejected(
                ApiError::OrderAlreadyCancelled
                    | ApiError::OrderAlreadyFullyFilled
                    | ApiError::OrderAlreadyExpired
            )
        )
    }
}

/// Why an account event stream ended.
///
/// Delivered in-band as the payload of
/// [`AccountEventKind::StreamTerminated`](crate::AccountEventKind::StreamTerminated) so that
/// stream death is a programmatic signal on the account feed rather than a log-only event. A
/// consumer can react (re-sync via REST, re-establish the stream, halt trading) according to its
/// own policy — the library reports *why* the stream ended without prescribing the response.
///
/// # Only in-band-deliverable terminations are represented
///
/// Every variant here is a termination the library can actually deliver to a consumer that is
/// still listening. A consumer-initiated drop is deliberately **not** a variant: by the time a
/// stream task observes the drop, the receiving half of the channel is already gone, so a
/// `StreamTerminated` send would be a guaranteed no-op. `StreamTerminated` therefore always means
/// "the stream died while you were still listening".
///
/// `#[non_exhaustive]` so venues may distinguish further termination causes in future without a
/// breaking change (e.g. a venue able to signal a graceful shutdown over a still-open channel).
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum StreamTerminationReason {
    /// A venue with built-in reconnection exhausted its retry budget and gave up.
    ///
    /// Emitted by venues that reconnect internally (e.g. Binance spot/margin, Alpaca) once the
    /// final attempt fails. Each client documents its budget. `last_error` is the most recent
    /// underlying failure; `attempts` is the number of reconnects tried before surrendering. The
    /// stream will not recover on its own — the consumer must re-establish it.
    #[error("reconnect budget exhausted after {attempts} attempts: {last_error}")]
    ReconnectBudgetExhausted {
        /// Number of reconnect attempts made before giving up.
        attempts: u32,
        /// The most recent underlying error that triggered surrender.
        last_error: String,
    },

    /// The stream ended on an unrecoverable error with no automatic recovery.
    ///
    /// Emitted by venues without library-managed reconnection — e.g. IBKR (the underlying
    /// subscription errored and the client does not retry), Hyperliquid (the SDK closed the
    /// subscription's channel; its own reconnection never gives up), or the mock exchange (its
    /// broadcast stream lagged past the buffer). The consumer is responsible for any
    /// re-establishment.
    #[error("unrecoverable stream error: {0}")]
    Error(String),

    /// The venue is refusing this client for exceeding its rate limits, for longer than the
    /// stream waits through in place.
    ///
    /// Emitted by venues that reconnect internally (Binance spot/margin) when a reconnect faces a
    /// rate-limit cooldown, or a ban, with more than a few seconds left. The stream ends at once
    /// rather than spend its reconnect budget against a venue that refuses every attempt, and
    /// reconnects that would lengthen a ban. `retry_after` is how long the cooldown had left: the
    /// earliest the consumer should re-establish the stream. Opening it sooner fails with
    /// [`ApiError::RateLimit`], unsent.
    ///
    /// Nothing that happens on the account until the stream is re-established reaches the
    /// consumer through this stream, as after any other termination: re-sync from the new
    /// stream's snapshot, and read fills of the gap with a trades query. An
    /// `ExecutionManager` re-opens the stream itself, no sooner than `retry_after`, and reports
    /// each refused attempt as a `ReinitFailed` carrying the time left.
    #[error("rate-limited by the venue; retry after {retry_after:?}")]
    RateLimited {
        /// How long the venue's cooldown had left when the stream ended.
        retry_after: Duration,
    },
}

/// Type alias for an [`AccountStreamInitError`] that is keyed on [`AssetNameExchange`] and
/// [`InstrumentNameExchange`] (yet to be indexed).
pub type UnindexedAccountStreamInitError =
    AccountStreamInitError<AssetNameExchange, InstrumentNameExchange>;

/// Why an attempt to initialise an account stream, its snapshot and its updates, failed.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum AccountStreamInitError<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    /// The [`ExecutionClient`](crate::client::ExecutionClient) failed to fetch the account
    /// snapshot or to open the account stream. See [`ClientError::is_transient`].
    #[error("{0}")]
    Client(#[from] ClientError<AssetKey, InstrumentKey>),

    /// The account snapshot named an exchange, asset or instrument that is not indexed. This does
    /// not resolve on retry while the venue keeps reporting it.
    #[error("IndexError: {0}")]
    Index(#[from] IndexError),
}

impl<AssetKey, InstrumentKey> AccountStreamInitError<AssetKey, InstrumentKey> {
    /// The venue's minimum wait before the next attempt: `Some` only for a client's
    /// [`Api::RateLimit`](ApiError::RateLimit) whose venue sent a hint the client could read. See
    /// [`ClientError::retry_after`].
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Client(error) => error.retry_after(),
            Self::Index(_) => None,
        }
    }
}

/// A failed attempt to re-initialise an account stream after it ended.
///
/// Delivered in-band as the payload of
/// [`AccountEventKind::ReinitFailed`](crate::AccountEventKind::ReinitFailed), once per failed
/// attempt. Attempts continue with backoff; giving up is the consumer's decision.
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Hash, Deserialize, Serialize, Constructor)]
pub struct AccountReinitFailure<AssetKey = AssetIndex, InstrumentKey = InstrumentIndex> {
    /// Consecutive failed attempts since the stream last initialised, starting at 1.
    pub attempt: u32,
    /// Why this attempt failed.
    pub error: AccountStreamInitError<AssetKey, InstrumentKey>,
}

/// Represents errors related to exchange, asset and instrument identifier key lookups.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Error)]
pub enum KeyError {
    /// Indicates an [`ExchangeId`] was encountered that was not indexed, so does not have a
    /// corresponding `ExchangeIndex`.
    #[error("ExchangeId: {0}")]
    ExchangeId(String),

    /// Indicates an [`AssetNameExchange`] was encountered that was not indexed, so does not have a
    /// corresponding [`AssetIndex`].
    #[error("AssetKey: {0}")]
    AssetKey(String),

    /// Indicates an [`InstrumentNameExchange`] was encountered that was no indexed, so does
    /// not have a corresponding [`InstrumentIndex`].
    #[error("InstrumentKey: {0}")]
    InstrumentKey(String),
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn a_socket_error_keeps_its_cause_through_the_conversion() {
        let cause = serde_json::from_str::<u64>("x").unwrap_err();
        let expected = format!("Serialising JSON error: {cause}");

        assert_eq!(
            ConnectivityError::from(SocketError::Serialise(cause)),
            ConnectivityError::Socket(expected)
        );
    }

    #[test]
    fn a_rate_limit_carries_and_shows_the_venues_wait() {
        let hinted: UnindexedApiError = ApiError::rate_limited(Some(Duration::from_secs(7)));
        assert_eq!(hinted.retry_after(), Some(Duration::from_secs(7)));
        assert_eq!(hinted.to_string(), "rate limit exceeded; retry after 7s");
        assert!(UnindexedClientError::Api(hinted.clone()).is_transient());
        assert!(UnindexedOrderError::Rejected(hinted).is_transient());

        let unhinted: UnindexedApiError = ApiError::rate_limited(None);
        assert_eq!(unhinted.retry_after(), None);
        assert_eq!(unhinted.to_string(), "rate limit exceeded");

        let other: UnindexedApiError = ApiError::Unauthenticated("bad key".to_string());
        assert_eq!(other.retry_after(), None);
    }

    #[test]
    fn a_client_or_init_error_reads_the_wait_of_its_rate_limit() {
        let wait = Some(Duration::from_secs(7));
        let hinted = UnindexedClientError::Api(ApiError::rate_limited(wait));
        assert_eq!(hinted.retry_after(), wait);
        assert_eq!(
            UnindexedAccountStreamInitError::Client(hinted).retry_after(),
            wait
        );

        let unhinted = UnindexedClientError::Api(ApiError::rate_limited(None));
        assert_eq!(unhinted.retry_after(), None);
        let socket = UnindexedClientError::Connectivity(ConnectivityError::Timeout);
        assert_eq!(socket.retry_after(), None);
        assert_eq!(
            UnindexedAccountStreamInitError::Client(socket).retry_after(),
            None
        );
    }

    #[test]
    fn a_rate_limited_termination_shows_and_round_trips_its_wait() {
        let reason = StreamTerminationReason::RateLimited {
            retry_after: Duration::from_secs(120),
        };
        assert_eq!(
            reason.to_string(),
            "rate-limited by the venue; retry after 120s"
        );
        let json = serde_json::to_string(&reason).unwrap();
        assert_eq!(
            serde_json::from_str::<StreamTerminationReason>(&json).unwrap(),
            reason
        );
    }

    #[test]
    fn a_rate_limit_round_trips_through_serde() {
        for retry_after in [None, Some(Duration::from_millis(7_250))] {
            let error: UnindexedApiError = ApiError::rate_limited(retry_after);
            let json = serde_json::to_string(&error).unwrap();
            assert_eq!(
                serde_json::from_str::<UnindexedApiError>(&json).unwrap(),
                error,
                "{json}"
            );
        }
    }

    #[test]
    fn test_connectivity_error_is_transient() {
        assert!(ConnectivityError::Timeout.is_transient());
        assert!(ConnectivityError::Socket("connection refused".into()).is_transient());
        assert!(ConnectivityError::ExchangeOffline(ExchangeId::BinanceSpot).is_transient());
    }

    /// A closed connection does not come back, so an order error on one is not retried, though
    /// its outcome is as unknown as on any other connectivity failure.
    #[test]
    fn a_closed_connection_leaves_the_outcome_unknown_and_is_not_transient() {
        let closed = ConnectivityError::Closed("shut down".into());
        assert!(!closed.is_transient());

        let error: OrderError = OrderError::Connectivity(closed.clone());
        assert!(!error.is_transient());
        assert!(error.is_outcome_unknown());
        assert!(error.is_cancel_outcome_unknown());

        let not_sent: OrderError = OrderError::NotPlaced(NotPlacedReason::NotSent(closed.clone()));
        assert!(!not_sent.is_transient());
        let client: ClientError = ClientError::Connectivity(closed);
        assert!(!client.is_transient());
    }

    #[test]
    fn test_client_error_is_transient_connectivity() {
        let err: ClientError = ClientError::Connectivity(ConnectivityError::Timeout);
        assert!(err.is_transient());

        let err: ClientError = ClientError::Connectivity(ConnectivityError::Socket("err".into()));
        assert!(err.is_transient());
    }

    #[test]
    fn test_client_error_is_transient_rate_limit() {
        let err: ClientError = ClientError::Api(ApiError::rate_limited(None));
        assert!(err.is_transient());
    }

    #[test]
    fn test_client_error_not_transient_api_errors() {
        let err: ClientError =
            ClientError::Api(ApiError::AssetInvalid(AssetIndex(0), "bad".into()));
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: ClientError = ClientError::Api(ApiError::BalanceInsufficient(
            Some(AssetIndex(0)),
            "low".into(),
        ));
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: ClientError = ClientError::Api(ApiError::InstrumentInvalid(
            InstrumentIndex(0),
            "bad".into(),
        ));
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: ClientError = ClientError::Api(ApiError::OrderRejected("rejected".into()));
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: ClientError = ClientError::Api(ApiError::OrderAlreadyCancelled);
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: ClientError = ClientError::Api(ApiError::OrderAlreadyFullyFilled);
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: ClientError =
            ClientError::Api(ApiError::Unauthenticated("invalid signature".into()));
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: ClientError =
            ClientError::Api(ApiError::RequestRejected("-1127 More than 24 hours".into()));
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: ClientError = ClientError::Api(ApiError::BorrowRejected(BorrowReject::new(
            BorrowRejectReason::InventoryUnavailable,
            Some("-3045".into()),
            "-3045 The system doesn't have enough asset now.".into(),
        )));
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);
    }

    #[test]
    fn borrow_rejected_shows_its_reason_and_code() {
        let coded: UnindexedApiError = ApiError::BorrowRejected(BorrowReject::new(
            BorrowRejectReason::BorrowDisabled,
            Some("40310000".into()),
            "account is not allowed to short".into(),
        ));
        assert_eq!(
            coded.to_string(),
            "borrow rejected: borrow disabled (code 40310000): account is not allowed to short"
        );

        let uncoded: UnindexedApiError = ApiError::BorrowRejected(BorrowReject::new(
            BorrowRejectReason::Other,
            None,
            "no borrow".into(),
        ));
        assert_eq!(uncoded.to_string(), "borrow rejected: other: no borrow");

        let short: UnindexedApiError = ApiError::BorrowRejected(BorrowReject::new(
            BorrowRejectReason::ShortSaleRestricted,
            None,
            "priced at the bid".into(),
        ));
        assert_eq!(
            short.to_string(),
            "borrow rejected: short sale restricted: priced at the bid"
        );
    }

    #[test]
    fn borrow_rejected_shows_what_is_available_only_when_known() {
        let reject = BorrowReject::new(
            BorrowRejectReason::InventoryUnavailable,
            None,
            "too little to lend".into(),
        );
        assert_eq!(reject.available, None);

        let reject = reject.with_available(dec!(2.5));
        assert_eq!(reject.available, Some(dec!(2.5)));
        assert_eq!(
            reject.to_string(),
            "inventory unavailable: too little to lend (2.5 available)"
        );
    }

    #[test]
    fn balance_insufficient_names_its_asset_only_when_known() {
        let named: UnindexedApiError =
            ApiError::BalanceInsufficient(Some(AssetNameExchange::new("BTC")), "low".to_string());
        assert_eq!(named.to_string(), "balance insufficient for asset BTC: low");

        let unnamed: UnindexedApiError = ApiError::BalanceInsufficient(None, "low".to_string());
        assert_eq!(unnamed.to_string(), "balance insufficient: low");
    }

    #[test]
    fn test_client_error_not_transient_task_failed() {
        let err: ClientError = ClientError::TaskFailed("task panicked".into());
        assert!(!err.is_transient());
    }

    #[test]
    fn test_client_error_not_transient_internal() {
        let err: ClientError = ClientError::Internal("unknown error".into());
        assert!(!err.is_transient());
    }

    #[test]
    fn test_client_error_not_transient_truncated() {
        let err: ClientError = ClientError::Truncated { fills_read: 5_000 };
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: ClientError = ClientError::TruncatedSnapshot { limit: 500 };
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);
    }

    #[test]
    fn test_client_error_is_transient_exchange_offline() {
        let err: ClientError =
            ClientError::Connectivity(ConnectivityError::ExchangeOffline(ExchangeId::BinanceSpot));
        assert!(err.is_transient(), "expected transient for {:?}", err);
    }

    #[test]
    fn test_order_error_is_transient_connectivity() {
        let err: UnindexedOrderError = OrderError::Connectivity(ConnectivityError::Timeout);
        assert!(err.is_transient(), "expected transient for {:?}", err);

        let err: UnindexedOrderError =
            OrderError::Connectivity(ConnectivityError::Socket("connection reset".into()));
        assert!(err.is_transient(), "expected transient for {:?}", err);

        let err: UnindexedOrderError =
            OrderError::Connectivity(ConnectivityError::ExchangeOffline(ExchangeId::BinanceSpot));
        assert!(err.is_transient(), "expected transient for {:?}", err);
    }

    #[test]
    fn test_order_error_not_placed() {
        let not_sent: UnindexedOrderError = OrderError::NotPlaced(NotPlacedReason::NotSent(
            ConnectivityError::Socket("connection refused".into()),
        ));
        assert!(not_sent.is_transient(), "a later send may get through");
        assert!(!not_sent.is_outcome_unknown());

        let unknown: UnindexedOrderError = OrderError::NotPlaced(NotPlacedReason::UnknownToVenue);
        assert!(!unknown.is_transient());
        assert!(!unknown.is_outcome_unknown());

        let dropped: UnindexedOrderError = OrderError::NotPlaced(NotPlacedReason::CancelFailed {
            cancel: ClientOrderId::new("stop"),
        });
        assert!(
            !dropped.is_transient(),
            "resending cannot help: the cancel it waited on failed"
        );
        assert!(!dropped.is_outcome_unknown(), "it was never sent");
    }

    /// Only a connectivity error leaves an open's outcome unknown, and only as an open's answer
    /// does `OrderState` read it so.
    #[test]
    fn test_order_error_is_outcome_unknown() {
        use crate::order::state::{OrderState, UnindexedOrderState};

        let timeout: UnindexedOrderError = OrderError::Connectivity(ConnectivityError::Timeout);
        assert!(timeout.is_outcome_unknown());
        let rejected: UnindexedOrderError =
            OrderError::Rejected(ApiError::OrderRejected("no".into()));
        assert!(!rejected.is_outcome_unknown());

        let state: UnindexedOrderState = OrderState::inactive(timeout);
        assert!(state.is_outcome_unknown());
        assert!(state.is_failed());
        let state: UnindexedOrderState = OrderState::inactive(rejected);
        assert!(!state.is_outcome_unknown());
    }

    /// As a cancel's answer, a lost answer and "not live" leave the order's state unknown; an
    /// answer naming how the order ended proves it ended; a refusal does neither.
    #[test]
    fn a_cancel_answer_is_unknown_proves_an_end_or_neither() {
        let rejected = |error: UnindexedApiError| UnindexedOrderError::Rejected(error);
        let cases: [(UnindexedOrderError, bool, bool); 7] = [
            (
                OrderError::Connectivity(ConnectivityError::Timeout),
                true,
                false,
            ),
            (rejected(ApiError::OrderNotLive("gone".into())), true, false),
            (rejected(ApiError::OrderAlreadyCancelled), false, true),
            (rejected(ApiError::OrderAlreadyFullyFilled), false, true),
            (rejected(ApiError::OrderAlreadyExpired), false, true),
            (rejected(ApiError::OrderRejected("no".into())), false, false),
            (
                OrderError::CancelRefused(CancelRefusal::NotApplied),
                false,
                false,
            ),
        ];
        for (error, unknown, ended) in cases {
            assert_eq!(error.is_cancel_outcome_unknown(), unknown, "{error:?}");
            assert_eq!(error.proves_order_ended(), ended, "{error:?}");
        }
    }

    #[test]
    fn test_order_error_is_transient_rate_limit() {
        let err: UnindexedOrderError = OrderError::Rejected(ApiError::rate_limited(None));
        assert!(err.is_transient(), "expected transient for {:?}", err);
    }

    /// An amend of an order the venue has not yet accepted may be made once it has; every other
    /// amend refusal stands.
    #[test]
    fn test_order_error_amend_refused_transient_only_while_not_yet_accepted() {
        let err: UnindexedOrderError = OrderError::AmendRefused(AmendRefusal::NotYetAccepted);
        assert!(err.is_transient(), "expected transient for {err:?}");
        for refusal in [AmendRefusal::NoChange, AmendRefusal::RequestInFlight] {
            let err: UnindexedOrderError = OrderError::AmendRefused(refusal);
            assert!(!err.is_transient(), "expected non-transient for {err:?}");
        }
        let ended: UnindexedOrderError = OrderError::AmendEndedOrder(AmendRefusal::NotYetAccepted);
        assert!(!ended.is_transient(), "the order ended: {ended:?}");
    }

    #[test]
    fn test_order_error_not_transient_api_errors() {
        let err: UnindexedOrderError =
            OrderError::Rejected(ApiError::OrderRejected("price out of range".into()));
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: UnindexedOrderError = OrderError::Rejected(ApiError::OrderAlreadyCancelled);
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: UnindexedOrderError =
            OrderError::Rejected(ApiError::BorrowRejected(BorrowReject::new(
                BorrowRejectReason::NotShortable,
                None,
                "asset XYZ cannot be sold short".into(),
            )));
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);

        let err: UnindexedOrderError = OrderError::Rejected(ApiError::BalanceInsufficient(
            Some(AssetNameExchange::from("BTC")),
            "insufficient".into(),
        ));
        assert!(!err.is_transient(), "expected non-transient for {:?}", err);
    }
}
