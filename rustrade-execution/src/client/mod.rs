//! Execution client implementations for various exchanges.
//!
//! # Connector Comparison
//!
//! | Connector | Reconnect | Dedup | Fill Recovery | Ended-order Recovery | Heartbeat | Cancel answers once |
//! |-----------|-----------|-------|---------------|----------------------|-----------|---------------------|
//! | [`binance`] | Auto (1s→30s backoff, 10 tries) | 10k LRU | REST after reconnect | REST after reconnect | 30s | cancelled |
//! | [`alpaca`] | Auto (1s→30s backoff, 10 tries) | 2k LRU | REST after reconnect | REST after reconnect | 35s | accepted |
//! | [`ibkr`] | ibapi-managed | 10k LRU, fills only | Executions request after reconnect | None | N/A | submitted |
//! | [`hyperliquid`] | SDK-managed (every 1s, no limit) | 10k LRU, fills only | Venue snapshot on resubscribe | REST after reconnect | SDK-managed | cancelled |
//!
//! "Reconnect" is how the account stream comes back after its connection drops, and when it gives
//! up: Binance and Alpaca end the stream once 10 reconnects in a row have failed (see
//! [`binance`](binance#account-stream-reconnection) and
//! [`AlpacaClient`](alpaca::AlpacaClient)'s `account_stream`).
//!
//! Only the Binance clients report a dropped connection, and its return, as
//! [`AccountEventKind::Connection`](crate::AccountEventKind::Connection) (see
//! [`binance`](binance#account-stream-reconnection)). With the others an outage they recover from
//! themselves is not shown, and the `rustrade` engine reads the account as healthy through it.
//!
//! "Ended-order Recovery" is whether a reconnect reports how an order the client held as live
//! ended while the stream was down, and only those clients implement [`OrderStatusClient`]. The
//! last column is when [`ExecutionClient::cancel_order`] answers `Ok`. Only for "cancelled" has the
//! order ended by then; see that method.
//!
//! # Resilience Philosophy
//!
//! **WebSocket-based connectors** (Binance, Alpaca) implement auto-reconnection with
//! fill recovery and deduplication. After reconnect, they query REST APIs for missed
//! fills and deduplicate against the LRU cache to prevent duplicate processing.
//!
//! **IBKR** uses TCP to local TWS/Gateway. `ibapi` reconnects that socket itself; the
//! account stream stays open across it and recovers the missed fills from TWS's executions,
//! deduplicating against the LRU cache. Replacing a client that is gone for good requires IB
//! Gateway availability and client ID coordination — decisions that belong in the caller's
//! wrapper. See [`ibkr`] module docs for caller responsibilities.
//!
//! **Hyperliquid** delegates reconnection to the official SDK's `with_reconnect()` mechanism, but
//! deduplicates fills itself: the SDK resubscribes on reconnect and the venue opens a `userFills`
//! subscription with a snapshot, so every reconnect redelivers fills already seen. That snapshot
//! is the only fill recovery: it holds recent fills, how many Hyperliquid does not say, so callers
//! needing older ones call [`ExecutionClient::fetch_trades`], whose results are not deduplicated
//! against the stream. Once the snapshot has been sent on, a reconnect checks how the orders the
//! client holds as live ended, like Binance's and Alpaca's.
//!
//! # Known Limitations
//!
//! Only Binance (Spot and Margin), Alpaca and Hyperliquid (perpetuals and spot) recover the **order
//! lifecycle events** (cancelled, expired, rejected, a fill that completes an order) they missed
//! while disconnected, and only for the orders the client holds as live; IBKR recovers fills only
//! (#370). [`OrderStatusClient`] is the lookup that recovery is built on: given the orders a caller
//! still holds as live, it says how each that has ended did end. Binance Spot, Binance Margin,
//! Alpaca, both Hyperliquid clients and the mock client implement it.
//!
//! The engine closes part of that gap from the account snapshot each reconnect produces: an order a
//! complete list no longer shows is retired (see [`ExecutionClient::account_snapshot`]). That covers
//! the connectors whose snapshot declares its orders complete — Binance Spot and Margin,
//! Hyperliquid, Alpaca, and the mock venue — but not IBKR (#371), and it cannot tell how an order
//! ended. A caller that needs more reconciles against
//! [`ExecutionClient::fetch_open_orders`] after a reconnect.

use crate::{
    UnindexedAccountEvent, UnindexedAccountSnapshot,
    balance::AssetBalance,
    borrow_capacity::BorrowCapacity,
    error::{AmendField, AmendRefusal, OrderError, UnindexedClientError},
    exercise::{ExerciseAck, ExerciseInstruction},
    order::{
        Order, OrderEvent, UnindexedInactiveOrder, UnindexedOrderKey,
        amend::AmendSupport,
        bracket::{BracketOrderRequest, BracketOrderResult},
        request::{
            CancelReplaceAnswer, OnCancelFailure, OrderRequestAmend, OrderRequestCancel,
            OrderRequestOpen, UnindexedOrderResponseAmend, UnindexedOrderResponseCancel,
        },
        state::{Open, UnindexedOrderState},
    },
    shortability::Shortability,
    trade::TradesRead,
};
use futures::{Stream, stream::BoxStream};
use jiff::Timestamp;
use rustrade_instrument::{
    Side,
    asset::name::AssetNameExchange,
    exchange::ExchangeId,
    instrument::{kind::InstrumentKindDiscriminant, name::InstrumentNameExchange},
};
use std::future::Future;

// Account-event deduplication over rustrade's own event type. Alpaca deduplicates too, but against
// a raw `SmolStr` fill key rather than this cache. Always compiled: `AccountEventDeduper` is public.
pub mod dedup;

// What a client knows of its live orders, and the reconnect check of how those orders ended while
// its account stream was down. Gated on the clients that use it.
#[cfg(any(
    feature = "alpaca",
    feature = "binance",
    feature = "hyperliquid",
    feature = "ibkr"
))]
pub(crate) mod order_recovery;

// An estimate of a venue's clock from the times it stamps on its events. Always compiled: the
// execution manager's fill recovery uses it whatever the client.
pub mod venue_clock;

// Settling a request whose outcome is unknown by looking its order up. Always compiled: the
// execution manager settles opens, amends and cancels with it whatever the client, and a caller
// that sends cancels itself settles them with `settle_cancel`.
pub mod unknown_outcome;

// The account streams' reconnect budget. Gated on the clients that use it.
#[cfg(any(feature = "alpaca", feature = "binance"))]
pub(crate) mod reconnect_budget;

// The reports of an account connection lost and restored. Gated on the clients that use it.
#[cfg(feature = "binance")]
pub(crate) mod connection_report;

// An open order from a venue's order listing, with the terms the listing states. Gated on the
// clients that use it.
#[cfg(any(feature = "alpaca", feature = "binance"))]
pub(crate) mod listed_order;

// A config timeout read (and for IBKR also written) as whole milliseconds. Gated on the clients
// that use it.
#[cfg(any(feature = "alpaca", feature = "binance", feature = "ibkr"))]
pub(crate) mod duration_millis;

// Excerpts of venue text for log lines. Gated on the clients that use it.
#[cfg(any(feature = "alpaca", feature = "binance"))]
pub(crate) mod log_excerpt;

// A REST stub on the test's own runtime, for the reconnect tests on a paused clock.
#[cfg(all(test, any(feature = "alpaca", feature = "binance")))]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
pub(crate) mod test_http;

// A loopback address that refuses connections, for the transport-failure tests.
#[cfg(all(
    test,
    any(feature = "alpaca", feature = "hyperliquid", feature = "ibkr")
))]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
pub(crate) mod test_refusing;

// Alpaca ExecutionClient implementation (options, equities, crypto — single unified API)
#[cfg(feature = "alpaca")]
pub mod alpaca;

// Binance ExecutionClient implementations: Spot (live) and Cross Margin (identity/config scaffolding)
#[cfg(feature = "binance")]
pub mod binance;

// Hyperliquid perpetual futures and spot ExecutionClient implementations
#[cfg(feature = "hyperliquid")]
pub mod hyperliquid;

// Interactive Brokers ExecutionClient implementation (equities, futures, options, forex)
#[cfg(feature = "ibkr")]
pub mod ibkr;

pub mod mock;

/// An instrument an [`ExecutionClient`] is about to be built to trade, as
/// [`ExecutionClient::validate_config`] sees it.
///
/// `#[non_exhaustive]`, so further detail can be added without breaking an implementation that
/// reads these fields; construct one with [`Self::new`].
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[non_exhaustive]
pub struct ClientInstrument<'a> {
    /// The name the venue knows the instrument by, which is what a client's requests carry.
    pub name_exchange: &'a InstrumentNameExchange,
    /// The instrument's kind.
    pub kind: InstrumentKindDiscriminant,
}

impl<'a> ClientInstrument<'a> {
    /// The view of an instrument named `name_exchange`, of kind `kind`.
    pub fn new(
        name_exchange: &'a InstrumentNameExchange,
        kind: InstrumentKindDiscriminant,
    ) -> Self {
        Self {
            name_exchange,
            kind,
        }
    }
}

// `+ Send` bounds on async method return types required for multi-threaded
// Tokio runtime. This is a breaking change vs upstream — any `!Send` executor
// implementation would fail to compile.
/// A venue's account and order API, as the engine's `ExecutionManager` drives it.
///
/// # Instrument names
///
/// Each client matches a requested [`InstrumentNameExchange`] by one rule, given below, and never
/// rewrites it: it does not turn one spelling into another, such as `BTCUSD` into `BTC/USD`. A
/// requested instrument the client cannot match must be refused with
/// [`ApiError::InstrumentInvalid`](crate::error::ApiError::InstrumentInvalid) by
/// [`account_snapshot`](Self::account_snapshot), [`fetch_open_orders`](Self::fetch_open_orders)
/// and [`fetch_trades`](Self::fetch_trades), never left out or reported flat or empty, since
/// nothing was read about it. The one exception is in Alpaca's row.
///
/// A name repeated in `instruments` must be read once: the three reads answer as for that name
/// given once, with one `account_snapshot` entry for it and each of its orders and trades once.
/// This is about a name repeated exactly. Names that differ only in case are matched by each
/// client's rule in the table below: Alpaca reads them as one symbol.
///
/// | Client | A name matches | What a read finds is reported under | A name it cannot match |
/// |---|---|---|---|
/// | Alpaca | Alpaca's symbol, ignoring case; a crypto pair as `BASE/QUOTE` | Alpaca's symbol; an `account_snapshot` entry takes the requested name | Refused, except a contract past its expiry in `fetch_trades`, which is read without a lookup |
/// | Binance spot, cross margin | Binance's symbol exactly, as Binance enforces | The requested name | Binance's error: `InstrumentInvalid` for an unlisted, miscased or empty symbol |
/// | Binance isolated margin | A name in `isolated_symbols`, exactly | The requested name | Refused |
/// | Hyperliquid perpetuals, spot | Hyperliquid's spelling exactly | Hyperliquid's spelling | Refused |
/// | IBKR | A name in the client's contract registry, exactly | The registered name | Refused |
/// | Simulated (`MockExecution`) | A name the venue trades or holds an order on, exactly | The name traded | Refused |
///
/// Each client's own documentation gives the detail.
///
/// # Wrapping a client
///
/// To add behaviour around a venue client without reimplementing it, wrap it in a generic
/// decorator that implements `ExecutionClient` itself. Typical uses are choosing which fills on a
/// shared account reach the engine, logging, and metrics.
///
/// - **Take the inner client's identity.** Set `const EXCHANGE: ExchangeId = C::EXCHANGE` and
///   `SUPPORTED_KINDS = C::SUPPORTED_KINDS`. The `ExecutionManager` refuses a venue client whose
///   `EXCHANGE` differs from its instrument map's exchange (only the `Mock` and `Simulated` ids
///   are exempt), so one generic wrapper then serves every venue client.
/// - **Forward every method, the provided ones included.** That is
///   [`open_orders`](Self::open_orders), [`cancel_orders`](Self::cancel_orders),
///   [`validate_config`](Self::validate_config) and
///   [`process_account_events`](Self::process_account_events): left to the trait's defaults, they
///   would bypass any batching, config check or processing the inner client has. Implement the
///   extension traits the inner client implements as well, with impls bounded on it, forwarding
///   their provided methods too:
///   - [`OrderStatusClient`], which the `ExecutionManager` requires of every client it runs;
///   - [`BracketOrderClient`]
///   - [`ShortabilityClient`]
///   - [`BorrowCapacityClient`]
/// - **Withhold a fill from [`account_stream`](Self::account_stream) and
///   [`fetch_trades`](Self::fetch_trades) alike, by the same rule.** One fill can reach the engine
///   either way: live on the stream, or in a read made after a disconnect. A fill withheld from
///   only one of them still reaches the engine once.
///   - **Choose a key both paths carry.** [`Trade::client_order_id`] marks the orders a consumer
///     placed, but not every venue reports it on `fetch_trades` (its rustdoc lists which do).
///     Binance's is one that does not. A rule keyed on it has to decide what to do with a fill it
///     cannot classify. Keeping it, as the example below does, delivers too much rather than too
///     little: on such a venue every fill a `fetch_trades` read returns is kept, and only the
///     stream is filtered. To withhold those fills as well, match them another way, such as by
///     [`Trade::order_id`] against the orders the wrapper placed.
///   - **Keep fills the venue forced** ([`TradeOrigin::is_forced`]). They moved the position,
///     whoever placed the order.
///   - **Leave `resume` alone.** Filtering a [`TradesRead`] keeps its `resume` as it was: it marks
///     where the venue's read stopped, not which fills the wrapper kept.
/// - **Keep state over the fills in [`process_account_events`](Self::process_account_events).**
///   A wrapper that tracks what the engine holds, attributes fills, or acts on each one needs to
///   see each fill once. `account_stream` and `fetch_trades` overlap on purpose, around a
///   reconnect, so a fill can pass through both; `process_account_events` sees it once, after the
///   engine's `ExecutionManager` drops the copy, with the recovered fills and the snapshot in
///   order. The method takes `&self` and returns a `'static` stream, so hold that state in an
///   `Arc` and move a clone into the stream. A rule that only withholds fills can stay on the two
///   paths above.
/// - **One inner client per engine.** A wrapper that owns one client counts as that one client.
///   Two clients on one account whose account streams both reach one engine deliver every fill
///   twice.
/// - **Withhold here, not later.** The engine applies a fill that matches none of its orders too.
///   In `OmsMode::Netting` it moves the netting position like any other fill, and the engine
///   cannot tell it from a fill of its own. In `OmsMode::Hedging` an ordinary fill
///   ([`TradeOrigin::Order`] or [`TradeOrigin::External`]) opens a position of its own, and a
///   settlement fill is handled as [`InstrumentState::update_from_trade`] describes.
///
/// ```
/// use jiff::Timestamp;
/// use futures::{Stream, StreamExt, stream::BoxStream};
/// use rustrade_execution::{
///     AccountEventKind, UnindexedAccountEvent, UnindexedAccountSnapshot,
///     balance::AssetBalance,
///     client::{ClientInstrument, ExecutionClient, OrderStatusClient, VenueOrderStatus},
///     error::UnindexedClientError,
///     order::{
///         Order, UnindexedInactiveOrder, UnindexedOrderKey,
///         amend::AmendSupport,
///         request::{
///             CancelReplaceAnswer, OnCancelFailure, OrderRequestAmend, OrderRequestCancel,
///             OrderRequestOpen, UnindexedOrderResponseAmend, UnindexedOrderResponseCancel,
///         },
///         state::{Open, UnindexedOrderState},
///     },
///     trade::{Trade, TradesRead},
/// };
/// use rustrade_instrument::{
///     asset::name::AssetNameExchange,
///     exchange::ExchangeId,
///     instrument::{kind::InstrumentKindDiscriminant, name::InstrumentNameExchange},
/// };
///
/// /// Delivers the fills of orders whose client order id starts with `prefix`, fills whose
/// /// client order id the venue did not report, and every fill the venue forced.
/// ///
/// /// Keeping a fill without a client order id is a choice: on a venue whose `fetch_trades`
/// /// reports none, this filters the account stream only.
/// #[derive(Debug, Clone)]
/// pub struct OwnFills<C> {
///     inner: C,
///     prefix: String,
/// }
///
/// #[derive(Debug, Clone)]
/// pub struct OwnFillsConfig<Config> {
///     pub inner: Config,
///     pub prefix: String,
/// }
///
/// fn keeps<AssetKey, InstrumentKey>(prefix: &str, trade: &Trade<AssetKey, InstrumentKey>) -> bool {
///     trade.origin.is_forced()
///         || trade
///             .client_order_id
///             .as_ref()
///             .is_none_or(|cid| cid.0.starts_with(prefix))
/// }
///
/// // `Sync` makes the wrapper's method futures `Send`, as the trait requires. `'static` lets the
/// // filtered account stream be boxed.
/// impl<C> ExecutionClient for OwnFills<C>
/// where
///     C: ExecutionClient + Sync,
///     C::AccountStream: 'static,
/// {
///     const EXCHANGE: ExchangeId = C::EXCHANGE;
///     const SUPPORTED_KINDS: &'static [InstrumentKindDiscriminant] = C::SUPPORTED_KINDS;
///     type Config = OwnFillsConfig<C::Config>;
///     type AccountStream = BoxStream<'static, UnindexedAccountEvent>;
///
///     fn validate_config(
///         config: &Self::Config,
///         instruments: &[ClientInstrument<'_>],
///     ) -> Result<(), String> {
///         C::validate_config(&config.inner, instruments)
///     }
///
///     fn new(config: Self::Config) -> Self {
///         Self {
///             inner: C::new(config.inner),
///             prefix: config.prefix,
///         }
///     }
///
///     async fn account_stream(
///         &self,
///         assets: &[AssetNameExchange],
///         instruments: &[InstrumentNameExchange],
///     ) -> Result<Self::AccountStream, UnindexedClientError> {
///         let prefix = self.prefix.clone();
///         let stream = self.inner.account_stream(assets, instruments).await?;
///         Ok(stream
///             .filter(move |event| {
///                 let keep = match &event.kind {
///                     AccountEventKind::Trade(trade) => keeps(&prefix, trade),
///                     _ => true,
///                 };
///                 std::future::ready(keep)
///             })
///             .boxed())
///     }
///
///     async fn fetch_trades(
///         &self,
///         start: Timestamp,
///         end: Timestamp,
///         instruments: &[InstrumentNameExchange],
///     ) -> Result<TradesRead<AssetNameExchange, InstrumentNameExchange>, UnindexedClientError> {
///         let mut read = self.inner.fetch_trades(start, end, instruments).await?;
///         read.trades.retain(|trade| keeps(&self.prefix, trade));
///         Ok(read)
///     }
///
///     // Everything else is forwarded unchanged.
///
///     fn process_account_events(
///         &self,
///         events: BoxStream<'static, UnindexedAccountEvent>,
///     ) -> BoxStream<'static, UnindexedAccountEvent> {
///         self.inner.process_account_events(events)
///     }
///
///     async fn account_snapshot(
///         &self,
///         assets: &[AssetNameExchange],
///         instruments: &[InstrumentNameExchange],
///     ) -> Result<UnindexedAccountSnapshot, UnindexedClientError> {
///         self.inner.account_snapshot(assets, instruments).await
///     }
///
///     async fn cancel_order(
///         &self,
///         request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
///     ) -> UnindexedOrderResponseCancel {
///         self.inner.cancel_order(request).await
///     }
///
///     fn cancel_orders<'a>(
///         &self,
///         requests: impl IntoIterator<Item = OrderRequestCancel<ExchangeId, &'a InstrumentNameExchange>>,
///     ) -> impl Stream<Item = UnindexedOrderResponseCancel> + Send {
///         self.inner.cancel_orders(requests)
///     }
///
///     async fn open_order(
///         &self,
///         request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
///     ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
///         self.inner.open_order(request).await
///     }
///
///     fn open_orders<'a>(
///         &self,
///         requests: impl IntoIterator<Item = OrderRequestOpen<ExchangeId, &'a InstrumentNameExchange>>,
///     ) -> impl Stream<Item = Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState>> + Send
///     {
///         self.inner.open_orders(requests)
///     }
///
///     // Forwarded so that the inner client's one-request cancel-replace is kept: left out, the
///     // wrapper's groups would go the slower, sequential way.
///     fn cancel_replace(
///         &self,
///         cancel: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
///         open: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
///         on_cancel_failure: OnCancelFailure,
///     ) -> Option<impl Future<Output = CancelReplaceAnswer> + Send> {
///         self.inner.cancel_replace(cancel, open, on_cancel_failure)
///     }
///
///     // Forwarded together, so the wrapper amends what the inner client amends. Left out, every
///     // amend is refused; forwarding only `amend_support` would declare amends that the default
///     // `amend_order` then refuses.
///     fn amend_support(&self) -> AmendSupport {
///         self.inner.amend_support()
///     }
///
///     fn amend_order(
///         &self,
///         request: OrderRequestAmend<ExchangeId, &InstrumentNameExchange>,
///     ) -> impl Future<Output = UnindexedOrderResponseAmend> + Send {
///         self.inner.amend_order(request)
///     }
///
///     async fn fetch_balances(
///         &self,
///         assets: &[AssetNameExchange],
///     ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
///         self.inner.fetch_balances(assets).await
///     }
///
///     async fn fetch_open_orders(
///         &self,
///         instruments: &[InstrumentNameExchange],
///     ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
///         self.inner.fetch_open_orders(instruments).await
///     }
/// }
///
/// impl<C> OrderStatusClient for OwnFills<C>
/// where
///     C: OrderStatusClient + Sync,
///     C::AccountStream: 'static,
/// {
///     async fn fetch_ended_orders(
///         &self,
///         orders: &[UnindexedOrderKey],
///     ) -> Result<Vec<UnindexedInactiveOrder>, UnindexedClientError> {
///         self.inner.fetch_ended_orders(orders).await
///     }
///
///     async fn fetch_order_status(
///         &self,
///         key: &UnindexedOrderKey,
///     ) -> Result<VenueOrderStatus, UnindexedClientError> {
///         self.inner.fetch_order_status(key).await
///     }
/// }
/// ```
///
/// [`Trade::client_order_id`]: crate::trade::Trade::client_order_id
/// [`Trade::order_id`]: crate::trade::Trade::order_id
/// [`TradeOrigin::is_forced`]: crate::trade::TradeOrigin::is_forced
/// [`TradeOrigin::Order`]: crate::trade::TradeOrigin::Order
/// [`TradeOrigin::External`]: crate::trade::TradeOrigin::External
/// [`TradesRead`]: crate::trade::TradesRead
/// [`InstrumentState::update_from_trade`]: https://docs.rs/rustrade/latest/rustrade/engine/state/instrument/struct.InstrumentState.html#method.update_from_trade
pub trait ExecutionClient
where
    Self: Clone,
{
    const EXCHANGE: ExchangeId;

    /// The [`InstrumentKindDiscriminant`]s this client can trade.
    ///
    /// A client works off [`InstrumentNameExchange`] strings and never inspects an instrument's
    /// kind, so nothing downstream can infer this from the implementation — routing a `Future`
    /// through a spot-only venue produces a rejected or, worse, misinterpreted order rather than a
    /// type error. Declaring the set here lets [`ExecutionBuilder`] reject an unsupported
    /// instrument set at build time, before any order is sent.
    ///
    /// Declare what the *venue and this implementation together* can actually route, not what the
    /// exchange's product catalogue advertises. A kind the exchange offers but this client builds
    /// no request for does not belong in the set.
    ///
    /// There is deliberately no default. A new client must state its capabilities rather than
    /// inherit a permissive set that would silently admit every kind.
    ///
    /// It is a `const` and not a `fn supported_kinds(&self)` because [`ExecutionBuilder`] validates
    /// the instrument set *before* [`Self::new`] is ever called — there is no instance to ask at the
    /// point the answer is needed, and deferring validation until after construction would mean
    /// standing up a client for a venue the engine is about to reject. A capability set that varies
    /// with `Self::Config` therefore cannot be expressed here; it would need a separate
    /// pre-construction hook on the config.
    ///
    /// [`ExecutionBuilder`]: https://docs.rs/rustrade/latest/rustrade/execution/builder/struct.ExecutionBuilder.html
    const SUPPORTED_KINDS: &'static [InstrumentKindDiscriminant];

    type Config: Clone;

    /// Checks `config` against the instruments this client is about to be built to trade, before
    /// [`Self::new`] is called. `Err` names what is wrong.
    ///
    /// [`SUPPORTED_KINDS`](Self::SUPPORTED_KINDS) rejects a kind the client cannot route at all.
    /// This catches what only the config knows: a per-instrument entry that is invalid, or that
    /// disagrees with the instrument it is keyed to, such as a contract registered as a stock for
    /// an instrument modelled as an option. Each such entry would otherwise be skipped or acted on
    /// silently once the client runs.
    ///
    /// The default accepts every config. Override it when `Self::Config` carries per-instrument
    /// detail.
    ///
    /// [`ExecutionBuilder`] calls it, after checking `SUPPORTED_KINDS`, with the instruments
    /// registered on this client's exchange. A client constructed by calling `new` directly is not
    /// checked; call this first to get the same check.
    ///
    /// [`ExecutionBuilder`]: https://docs.rs/rustrade/latest/rustrade/execution/builder/struct.ExecutionBuilder.html
    fn validate_config(
        config: &Self::Config,
        instruments: &[ClientInstrument<'_>],
    ) -> Result<(), String> {
        let _ = (config, instruments);
        Ok(())
    }

    // `+ Send` required so generic code (e.g. ExecutionManager) can pass
    // the stream to tokio::spawn, which requires Send.
    type AccountStream: Stream<Item = UnindexedAccountEvent> + Send;

    fn new(config: Self::Config) -> Self;

    /// Reads the account's balances, and its open orders and positions for `instruments`, from the
    /// venue.
    ///
    /// Besides startup, the engine's `ExecutionManager` calls this again on every account-stream
    /// reconnect, and emits the result ahead of the new stream's updates. It is how the engine
    /// catches up on what changed while the stream was down.
    ///
    /// # Assets
    ///
    /// `assets` are the ones the caller registered. Return balances for those only, matched as
    /// [`fetch_balances`](Self::fetch_balances) matches them: an empty slice means every asset
    /// held, and names are compared ignoring ASCII case. Ask the venue for those alone when it
    /// lets you, which saves bandwidth, and otherwise filter what it returns. The
    /// `ExecutionManager` drops a balance for another asset and logs the asset names at `error!`
    /// once per snapshot, as a client that broke this contract.
    ///
    /// Balances are stamped as [`fetch_balances`](Self::fetch_balances) describes.
    ///
    /// # Instruments
    ///
    /// `instruments` are the ones the caller registered. Return entries for those only, with
    /// names matched as the venue matches them (the caller passes the names it registered). Ask
    /// the venue for those alone when it lets you, and otherwise filter what it returns. The
    /// `ExecutionManager` drops an entry for another instrument and logs the instrument names at
    /// `error!` once per snapshot, as a client that broke this contract.
    ///
    /// - **Every requested instrument the client read gets an entry**, orders or not: an entry is
    ///   what lets the engine retire an order it no longer lists (see `# Order completeness`).
    ///   The position follows [`InstrumentAccountSnapshot::position`](crate::InstrumentAccountSnapshot::position).
    /// - **A requested instrument the client cannot match** to the venue's names fails the call
    ///   with [`ApiError::InstrumentInvalid`](crate::error::ApiError::InstrumentInvalid), as
    ///   [`# Instrument names`](Self#instrument-names) says.
    /// - **A requested instrument the client matched but could not read** is left out, or listed
    ///   with `orders_complete: false` and [`PositionReport::Unreported`](crate::position::PositionReport::Unreported),
    ///   or fails the call, as each client documents. It is never listed with an empty, complete
    ///   order list, which would claim the venue holds no order on it.
    /// - **An empty slice is the "return all" sentinel**, as for
    ///   [`fetch_open_orders`](Self::fetch_open_orders): an entry for every instrument with
    ///   something to report. Binance spot and cross margin need instruments, so an empty slice
    ///   reads none there.
    ///
    /// # Order completeness
    ///
    /// Each [`InstrumentAccountSnapshot`](crate::InstrumentAccountSnapshot) states through
    /// `orders_complete` whether its `orders` list is every order open at the venue for that
    /// instrument. Set it only when it is true: the engine retires a tracked order that a complete
    /// list omits, so a list that can miss an open order (a capped page, an order dropped on
    /// conversion, an order reported under an id other than the one it was placed with) must say
    /// `false`. `false` is always safe; it only forgoes that reconciliation.
    fn account_snapshot(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> impl Future<Output = Result<UnindexedAccountSnapshot, UnindexedClientError>> + Send;

    /// Returns a live stream of account events (fills, order updates, balance changes).
    ///
    /// # Startup race window
    ///
    /// There is an unavoidable gap between the WebSocket subscribe response and the
    /// first event being delivered: fills arriving in this window (typically milliseconds,
    /// no sub-millisecond guarantee) are silently dropped. `account_snapshot` reconciles
    /// open-order state, but TRADE fills in this window are not recoverable from the stream
    /// alone. Callers that require fill completeness at startup **must** call
    /// [`ExecutionClient::fetch_trades`] with at least a 1-second lookback after this method returns.
    ///
    /// # Backpressure
    ///
    /// Implementations use unbounded internal channels. If the consumer cannot keep up,
    /// events queue in memory rather than being dropped — per library philosophy, OOM
    /// crashes are preferable to silent data loss. Consumers requiring backpressure
    /// should implement it at their boundary (e.g., bounded channel with overflow policy).
    fn account_stream(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> impl Future<Output = Result<Self::AccountStream, UnindexedClientError>> + Send;

    /// Processes the account events of one open of the account stream, after the engine's
    /// `ExecutionManager` has dropped the fills it delivered before, and before it indexes them for
    /// the engine. The default passes them on unchanged.
    ///
    /// The manager calls it each time it opens the account stream, the first time and on every
    /// re-initialisation, with that open's events in the order it delivers them: the fills it read
    /// for the span the stream was down, an [`AccountEventKind::FillRecoveryGaveUp`] for any span
    /// it could not read, the [`AccountEventKind::Snapshot`], and then the stream's updates,
    /// [`AccountEventKind::StreamTerminated`] included. Its own reports of the reconnect
    /// (`Reconnecting`, [`AccountEventKind::ReinitFailed`]) do not pass through it.
    ///
    /// A fill reaches it once, whichever path brought it. [`account_stream`](Self::account_stream)
    /// does not have that property: the manager opens the stream before it reads the span the
    /// stream was down, so a fill made during the read arrives both ways, and a venue can replay
    /// fills when a stream opens. Processing that keeps state over the fills the engine receives
    /// belongs here (see [Wrapping a client](Self#wrapping-a-client)).
    ///
    /// # Contract
    /// - **Keep the order** of the events passed on: process them with `then`, `flat_map` or
    ///   `buffered`, not `buffer_unordered`.
    /// - **End only when `events` ends.** When the returned stream ends, the manager opens the
    ///   account stream again. Each fill `events` yielded is recorded as seen by then, so one this
    ///   stage took and did not pass on is not read again: it is lost.
    /// - **Retry a step that fails here, with backoff**, such as a REST call to attribute a fill.
    ///   To give up on a fill, report it as an [`AccountEventKind::FillRecoveryGaveUp`] whose scope
    ///   is its instrument, whose span is its time, and whose reason is
    ///   [`FillRecoveryFailure::Processing`]. A fill dropped without a report is lost.
    /// - **Pass on the events it does not process**, the snapshot included. Without the snapshot,
    ///   the engine reads the account as reconnecting for as long as this stream lasts. The same
    ///   holds for an [`AccountEventKind::Connection`] that reports a lost connection restored.
    /// - The manager sets no time limit: a slow step delays every event behind it.
    ///
    /// # What the manager does around it
    /// - Every fill the returned stream yields is recorded as seen, and none is dropped. A fill
    ///   this stage adds is recorded as it leaves the stage, so a copy the venue sends after that
    ///   is dropped before it reaches the stage; one it adds that was delivered before is
    ///   delivered again. A copy the stage has already taken from `events` is not caught: a stage
    ///   that adds fills while it reads ahead, as `buffered` does, drops the venue's copy itself.
    /// - Where the next read of a missed span starts is measured on `events`, so a fill this stage
    ///   drops or holds does not widen it, and the stage's own delay does not skew it.
    /// - The returned events are indexed. A snapshot this stage changes so that it no longer
    ///   indexes is dropped and logged as an error, as is any other event the indexer rejects.
    /// - Events this stage holds when the manager stops are not delivered.
    ///
    /// [`FillRecoveryFailure::Processing`]: crate::fill_recovery::FillRecoveryFailure::Processing
    /// [`AccountEventKind::FillRecoveryGaveUp`]: crate::AccountEventKind::FillRecoveryGaveUp
    /// [`AccountEventKind::Connection`]: crate::AccountEventKind::Connection
    /// [`AccountEventKind::Snapshot`]: crate::AccountEventKind::Snapshot
    /// [`AccountEventKind::StreamTerminated`]: crate::AccountEventKind::StreamTerminated
    /// [`AccountEventKind::ReinitFailed`]: crate::AccountEventKind::ReinitFailed
    fn process_account_events(
        &self,
        events: BoxStream<'static, UnindexedAccountEvent>,
    ) -> BoxStream<'static, UnindexedAccountEvent> {
        events
    }

    /// Cancel an order at the venue.
    ///
    /// # Return value
    ///
    /// Every request gets exactly one answer, which the engine's `ExecutionManager` forwards as the
    /// order's response. An implementation must not swallow a request: a failure to send it, or to
    /// read the venue's answer, is an `Err`.
    ///
    /// - `Ok(Cancelled)`: the venue took the cancel. Whether the order has *ended* by then depends
    ///   on the venue; see below.
    /// - `Err`: the venue refused the cancel, or it could not be sent or answered. The order may
    ///   still be open, or may have ended some other way, such as by filling. The account stream
    ///   reports which.
    ///
    /// # A taken cancel is not always an ended order
    ///
    /// Some venues answer a cancel before carrying it out. Until they do, the order is live and can
    /// still fill. From those venues `Ok(Cancelled)` means only that the cancel was accepted, and
    /// the account stream reports how the order actually ended, including any fill in between. The
    /// engine stops tracking an order on `Ok(Cancelled)` from any venue.
    ///
    /// Binance, Hyperliquid and the mock venue answer once the order is cancelled. Alpaca answers
    /// once it has accepted the cancel, and IBKR once the cancel is submitted. The
    /// [connector comparison](crate::client#connector-comparison) lists the same for each
    /// connector; the mock venue is not one, so it has no row there.
    ///
    /// # `filled_quantity` and `time_exchange`
    ///
    /// `Cancelled::filled_quantity` is the quantity the venue reported filled where the answer
    /// carries one, which Binance's and the mock venue's do. Alpaca, IBKR and Hyperliquid answer
    /// without it and report zero, which does not mean nothing filled. The fill total comes from
    /// the account stream, or from [`Self::fetch_trades`]. Likewise `time_exchange` is the venue's
    /// time where the answer carries one, and the local time the answer arrived otherwise.
    fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> impl Future<Output = UnindexedOrderResponseCancel> + Send;

    // `+ Send` on default method return types for multi-threaded Tokio runtime
    fn cancel_orders<'a>(
        &self,
        requests: impl IntoIterator<Item = OrderRequestCancel<ExchangeId, &'a InstrumentNameExchange>>,
    ) -> impl Stream<Item = UnindexedOrderResponseCancel> + Send {
        futures::stream::FuturesUnordered::from_iter(
            requests
                .into_iter()
                .map(|request| self.cancel_order(request)),
        )
    }

    /// Place an order on the exchange.
    ///
    /// # Return value
    ///
    /// Every request gets exactly one answer, which the engine's `ExecutionManager` forwards as the
    /// order's response. An implementation must not swallow a request: a failure to send it, or to
    /// read the venue's answer, is `OpenFailed`.
    ///
    /// Returns `OrderState` directly rather than `Result<Open, OrderError>`:
    /// - `OrderState::Active(Open)` - order is resting on the order book
    /// - `OrderState::Inactive(FullyFilled)` - order was immediately filled (includes `avg_price` when available)
    /// - `OrderState::Inactive(Expired)` - order ended in the response itself without filling
    ///   completely, carrying what filled: an IOC or FOK order that found too little liquidity,
    ///   or one expired by self-trade prevention
    /// - `OrderState::Inactive(Cancelled)` - order the venue reports cancelled in the response
    ///   itself, carrying what filled
    /// - `OrderState::Inactive(OpenFailed)` - order placement failed (API error, connectivity, a
    ///   rejection the venue reports in the response, etc.)
    ///
    /// An implementation returns `Expired` or `Cancelled` only when its venue reports the order's
    /// status in the placement response (currently Binance Spot and Margin). The others return
    /// `Open` for such an order, and their account stream reports how it ended.
    ///
    /// This design allows immediate fills to carry metadata (e.g., `avg_price`) that
    /// would be lost if we had to infer terminal state from `Open::filled_quantity`.
    fn open_order(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    ) -> impl Future<Output = Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState>> + Send;

    // `+ Send` on default method return types for multi-threaded Tokio runtime
    fn open_orders<'a>(
        &self,
        requests: impl IntoIterator<Item = OrderRequestOpen<ExchangeId, &'a InstrumentNameExchange>>,
    ) -> impl Stream<Item = Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState>> + Send
    {
        futures::stream::FuturesUnordered::from_iter(
            requests.into_iter().map(|request| self.open_order(request)),
        )
    }

    /// Send a cancel and the open that waits on it as one venue request, where the venue has one
    /// that does exactly what a [`CancelThenOpen`] group of that cancel and that open asks.
    ///
    /// The engine's `ExecutionManager` offers each group of one cancel and one open here first.
    /// When this returns `None` it sequences the group itself: it sends the cancel, and sends or
    /// drops the open once the cancel is answered. A native request saves the open's round trip,
    /// which is how long the group leaves nothing resting.
    ///
    /// The default returns `None` for every pair. Binance Spot overrides it.
    ///
    /// # Implementation obligations
    /// - **Decline without sending.** Return `None`, having sent nothing, for a pair the venue's
    ///   request cannot carry exactly as asked, including under `on_cancel_failure`. The
    ///   sequential path then serves it.
    /// - **Keep the group's order.** The venue must finish the cancel before it places the open.
    ///   Under [`OnCancelFailure::DropOpens`] it must not place the open when the cancel fails.
    ///   Under [`OnCancelFailure::SendOpens`] it must attempt the open whatever the cancel's
    ///   answer, unless the venue refuses the whole request (below).
    /// - **Answer what the venue did with each leg,** in the form a leg sent alone is answered:
    ///   [`CancelReplaceAnswer::cancel`] as [`cancel_order`](Self::cancel_order) answers, and
    ///   [`CancelReplaceAnswer::open`] as [`open_order`](Self::open_order) answers. `open` is
    ///   `None` only when the cancel failed under `DropOpens` and the venue did not attempt the
    ///   open.
    /// - **A request refused whole changed nothing.** A venue may check the request before it
    ///   acts on either leg, and refuse it whole: for a filter, a limit, or a malformed or
    ///   unauthorised request. The order to cancel then still rests, so the cancel is answered as
    ///   failed with that refusal, and the open as not attempted under `DropOpens` or as refused
    ///   with the same reason under `SendOpens`. Sent apart, the cancel might have gone through
    ///   and only the open been refused, leaving nothing resting, where the refused request
    ///   leaves the order to cancel in place.
    /// - **Unknown stays unknown.** When the venue's answer is lost, the cancel is an error, and
    ///   the open is `Some`, with an outcome that is unknown (see
    ///   [`OrderState::is_outcome_unknown`](crate::order::state::OrderState::is_outcome_unknown)).
    ///   Then the manager looks the order up, as it does for an open sent alone.
    /// - **Answer once.** The future must resolve. The manager bounds it with its
    ///   `request_timeout`, and a timeout counts as the cancel failing and the open's outcome
    ///   being unknown.
    ///
    /// # Wrapping clients
    /// A client that wraps another and does not forward this method keeps the default, so its
    /// groups go the sequential way. That is still correct, just slower.
    ///
    /// [`CancelThenOpen`]: crate::order::request::CancelThenOpen
    /// [`OnCancelFailure::DropOpens`]: crate::order::request::OnCancelFailure::DropOpens
    /// [`OnCancelFailure::SendOpens`]: crate::order::request::OnCancelFailure::SendOpens
    fn cancel_replace(
        &self,
        cancel: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
        open: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
        on_cancel_failure: OnCancelFailure,
    ) -> Option<impl Future<Output = CancelReplaceAnswer> + Send> {
        let _ = (cancel, open, on_cancel_failure);
        None::<std::future::Ready<CancelReplaceAnswer>>
    }

    /// What this client can amend in place: see [`AmendSupport`].
    ///
    /// The engine's `ExecutionManager` checks each amend against it with
    /// [`AmendSupport::permits`], and refuses one it does not permit without calling
    /// [`amend_order`](Self::amend_order).
    ///
    /// The default is [`AmendSupport::NONE`]: nothing can be amended.
    ///
    /// # Wrapping clients
    /// A client that wraps another must forward both this and [`amend_order`](Self::amend_order),
    /// or neither. Forwarding only this one declares amends that the default `amend_order` then
    /// refuses; forwarding only `amend_order` leaves it never called.
    fn amend_support(&self) -> AmendSupport {
        AmendSupport::NONE
    }

    /// Amend a working order in place: change its price, total quantity or trigger price.
    ///
    /// Called only with an amend that [`amend_support`](Self::amend_support) permits.
    ///
    /// # Implementation obligations
    /// - **Never a substitute.** Send the amend as the venue's amend, or refuse it. Never serve it
    ///   by cancelling the order and placing another: the caller chose an amend, and can send a
    ///   [`CancelThenOpen`] itself.
    /// - **Answer once, with what the venue did.** `Ok(Amended)` carries the order as the venue
    ///   reports it after the amend, with [`Amended::previous_id`] set when the venue now
    ///   addresses it by a different identifier. Where the venue's answer does not repeat a value
    ///   the amend set, use the amend's value.
    /// - **Refused means unchanged.** [`OrderError::AmendRefused`], or a venue rejection
    ///   ([`OrderError::Rejected`]), says the order is as it was. Refuse with
    ///   [`AmendRefusal::Venue`] what the venue cannot amend but `amend_support` cannot declare,
    ///   such as an instrument or an order kind, without sending it. Answer the venue's refusal
    ///   of an order it has not yet accepted for execution (routed, or queued for the open) with
    ///   [`AmendRefusal::NotYetAccepted`], which the caller may send again; do not send it again
    ///   yourself.
    /// - **Unless the refusal ended the order.** Where the venue's refusal of an amend also ended
    ///   the order, as on a venue that cancels the order before placing it again with the new
    ///   terms, or one that refuses an amend by cancelling the order, answer
    ///   [`OrderError::AmendEndedOrder`]: the manager then takes the order as ended.
    ///   Answer it only when the venue's answer says the order ended; when it may have, answer
    ///   as unknown.
    /// - **Unknown stays unknown.** When the venue's answer is lost, answer
    ///   [`OrderError::Connectivity`]. The manager then looks the order up and adopts what the
    ///   venue reports.
    /// - **The future must resolve.** The manager bounds it with its `request_timeout`, and a
    ///   timeout counts as an unknown outcome.
    ///
    /// The default refuses every amend with [`AmendRefusal::Unsupported`] for the first field it
    /// changes, without sending anything.
    ///
    /// [`CancelThenOpen`]: crate::order::request::CancelThenOpen
    /// [`Amended::previous_id`]: crate::order::amend::Amended::previous_id
    /// [`AmendRefusal::Unsupported`]: crate::error::AmendRefusal::Unsupported
    /// [`AmendRefusal::Venue`]: crate::error::AmendRefusal::Venue
    /// [`OrderError::AmendRefused`]: crate::error::OrderError::AmendRefused
    /// [`OrderError::AmendEndedOrder`]: crate::error::OrderError::AmendEndedOrder
    /// [`OrderError::Rejected`]: crate::error::OrderError::Rejected
    /// [`OrderError::Connectivity`]: crate::error::OrderError::Connectivity
    fn amend_order(
        &self,
        request: OrderRequestAmend<ExchangeId, &InstrumentNameExchange>,
    ) -> impl Future<Output = UnindexedOrderResponseAmend> + Send {
        let field = request
            .state
            .patch
            .fields()
            .next()
            .unwrap_or(AmendField::Price);
        std::future::ready(OrderEvent {
            key: request.key.into_owned_instrument(),
            state: Err(OrderError::AmendRefused(AmendRefusal::Unsupported {
                field,
            })),
        })
    }

    /// Fetch current balances for the specified assets.
    ///
    /// An empty `assets` slice is the "return all" sentinel: implementations must return
    /// balances for every asset held. When non-empty, only the listed assets are returned. An
    /// asset is matched as [`SameAsset`](rustrade_instrument::asset::SameAsset) compares names,
    /// ignoring ASCII case, so `btc` returns the balance a venue names `BTC`. Each balance is
    /// named as the venue spells it.
    ///
    /// # Balance time
    ///
    /// Each balance's `time_exchange` must be no later than the state it describes, because the
    /// engine orders balance and debt state by it: a balance stamped later than its state would
    /// block the stream's balance and debt events from between the two (see
    /// [`AssetBalance::time_exchange`]). Stamp a balance with this host's time taken before the
    /// request that returned it was sent, less how far the venue's REST view can trail its
    /// account stream where the stream carries balances, never with a time taken after the
    /// response. A time the venue states for the account's state can be used instead.
    ///
    /// A host clock ahead of the venue's carries into a stamp taken from this host's time. An
    /// implementation that keeps an estimate of the venue's clock that is never ahead of it takes
    /// the earlier of the two times instead, and says so in its docs. Otherwise keeping the two
    /// clocks within bounds is the caller's obligation.
    fn fetch_balances(
        &self,
        assets: &[AssetNameExchange],
    ) -> impl Future<Output = Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError>> + Send;

    /// Fetch currently open orders, optionally filtered by instrument.
    ///
    /// An empty `instruments` slice is the "return all" sentinel: implementations must
    /// return open orders across all instruments. When non-empty, only orders for the
    /// listed instruments are returned, and one the client cannot match is refused with
    /// [`ApiError::InstrumentInvalid`](crate::error::ApiError::InstrumentInvalid), as
    /// [`# Instrument names`](Self#instrument-names) says.
    fn fetch_open_orders(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> impl Future<
        Output = Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError>,
    > + Send;

    /// Read the trades (fills) from `start` to `end`, both inclusive, optionally filtered by
    /// instrument.
    ///
    /// An empty `instruments` slice is the "return all" sentinel: implementations must
    /// return trades across all instruments. When non-empty, only trades for the listed
    /// instruments are returned, and one the client cannot match is refused with
    /// [`ApiError::InstrumentInvalid`](crate::error::ApiError::InstrumentInvalid), as
    /// [`# Instrument names`](Self#instrument-names) says.
    ///
    /// # Bounded, resumable reads
    ///
    /// One call is bounded by the venue's limits, so it may stop before `end`.
    /// [`TradesRead::resume`] says whether it did:
    /// - `None`: every fill in the span the venue still holds was read.
    /// - `Some(t)`: call again with `start = t` and the same `end` to read on. That read can
    ///   return again fills the previous one returned, so match them by instrument and
    ///   [`TradeId`](crate::trade::TradeId).
    ///
    /// The caller owns the loop, and with it how many calls, and how long, it spends on a span.
    /// A `start` after `end` is an empty span, read as no trades and `resume: None`.
    ///
    /// `end` can lie past this host's present. A read placed on the venue's clock, as the
    /// execution manager's missed-fill recovery is, ends past it to cover a venue clock ahead of
    /// this host's. Implementations read to `end` or the venue's present, whichever is earlier,
    /// and must not cut `end` to this host's clock.
    ///
    /// # Venue limits
    ///
    /// `resume: None` covers what the venue still holds, which can be less than the span:
    /// - IBKR lists the last 7 days' executions at most.
    /// - Hyperliquid keeps only each wallet's 10,000 most recent fills.
    ///
    /// Binance needs instruments: an empty slice reads nothing. Each client documents its limits.
    ///
    /// # Errors
    ///
    /// [`Truncated`](crate::error::ClientError::Truncated) when a read cannot advance, because
    /// more fills share the span's first moment than one call can read past.
    ///
    /// The fee asset (`AssetNameExchange`) may be quote, base, or third-party (e.g., BNB).
    /// Use `fees.fees_quote` for quote-equivalent value when available.
    fn fetch_trades(
        &self,
        start: Timestamp,
        end: Timestamp,
        instruments: &[InstrumentNameExchange],
    ) -> impl Future<
        Output = Result<
            TradesRead<AssetNameExchange, InstrumentNameExchange>,
            UnindexedClientError,
        >,
    > + Send;
}

/// Extension trait for exchanges that support native bracket orders.
///
/// A bracket order consists of three linked orders:
/// 1. **Entry**: Limit order to enter the position
/// 2. **Take Profit**: Limit order to exit at profit target
/// 3. **Stop Loss**: Stop (or stop-limit) order to exit at loss limit
///
/// When either exit leg fills, the exchange automatically cancels the other.
///
/// # Type-Level Capability
///
/// This is a supertrait of [`ExecutionClient`], enabling compile-time capability checks:
/// - `impl ExecutionClient` — basic order operations
/// - `impl ExecutionClient + BracketOrderClient` — includes bracket orders
///
/// This follows Rust idioms like `Read + Seek` or `Iterator + ExactSizeIterator`.
///
/// # Why Supertrait Over Alternatives
///
/// **vs. associated types on `ExecutionClient`**: Callers can't construct
/// `Self::BracketRequest` without knowing the concrete type — adds trait surface
/// without enabling generic use.
///
/// **vs. default impl returning `Unsupported`**: Puts a "dead method" on every
/// client (MockExecution, BinanceSpot, HyperliquidClient). Compile-time capability
/// via trait bounds is better than runtime errors.
///
/// # Result Types
///
/// [`BracketOrderResult`] uses `Option<Order>` for child legs to document API divergence:
///
/// | Exchange | `take_profit` | `stop_loss` | Reason |
/// |----------|---------------|-------------|--------|
/// | IBKR     | `Some(...)` | `Some(...)` | Returns all three orders immediately |
/// | Alpaca   | `None` | `None` | Child legs created server-side |
///
/// # Example
///
/// ```ignore
/// use rustrade_execution::client::{ExecutionClient, BracketOrderClient};
/// use rustrade_execution::order::bracket::{BracketOrderRequest, RequestOpenBracket};
///
/// async fn place_bracket<C: ExecutionClient + BracketOrderClient>(
///     client: &C,
///     request: BracketOrderRequest<ExchangeId, &InstrumentNameExchange>,
/// ) -> BracketOrderResult {
///     client.open_bracket_order(request).await
/// }
/// ```
pub trait BracketOrderClient: ExecutionClient {
    /// Place a bracket order (entry + take-profit + stop-loss).
    ///
    /// # Request
    ///
    /// The [`BracketOrderRequest`] contains:
    /// - `key`: Order key (exchange, instrument, strategy, client order ID)
    /// - `state`: [`RequestOpenBracket`](crate::order::bracket::RequestOpenBracket) with
    ///   side, quantity, prices, and optional stop-loss limit price
    ///
    /// # Constraints
    ///
    /// - `time_in_force` must be `Day` or `GoodUntilCancelled` on most exchanges
    /// - Entry order type is always `Limit`
    /// - Price ordering must be valid for the side (see [`RequestOpenBracket`](crate::order::bracket::RequestOpenBracket))
    ///
    /// # Exchange-Specific Field Handling
    ///
    /// `RequestOpenBracket::stop_loss_limit_price` is **not honored uniformly**:
    /// - **Alpaca**: When `Some`, the stop-loss leg becomes a stop-limit order at that price.
    /// - **IBKR**: Silently ignored — the stop-loss leg is always a stop (market) order.
    ///
    /// Generic callers `T: BracketOrderClient` must treat this field as advisory.
    ///
    /// # Return Value
    ///
    /// Returns [`BracketOrderResult`] with:
    /// - `parent`: Always present (entry order)
    /// - `take_profit`: `Some` if exchange returns legs immediately (IBKR), `None` otherwise (Alpaca)
    /// - `stop_loss`: `Some` if exchange returns legs immediately (IBKR), `None` otherwise (Alpaca)
    ///
    /// Either all orders are `Active(Open)` or all are `Inactive` (placement failed), with one
    /// exception: a leg of a failed placement whose fate at the venue is unknown (no status
    /// arrived, or it was accepted and its rollback cancel could not be sent) is returned
    /// `Active(Open)`, so the account stream can resolve it. Only IBKR returns such legs today;
    /// see its `open_bracket_order`.
    fn open_bracket_order(
        &self,
        request: BracketOrderRequest<ExchangeId, &InstrumentNameExchange>,
    ) -> impl Future<Output = BracketOrderResult> + Send;
}

/// Extension trait for clients that can say how an order ended at the venue.
///
/// A client that loses its account stream recovers the fills it missed when it reconnects, but not
/// an order that was cancelled, expired or rejected in the meantime: the event that said so went
/// out while nothing was listening. The engine then keeps such an order as live until a complete
/// account snapshot no longer lists it, and even then cannot tell how it ended. This trait is the
/// lookup that answers that: given the orders a caller still holds as live, it returns how each one
/// that has ended did end.
///
/// # By order, not by time
///
/// The obvious alternative, asking the venue for every order closed since the disconnect, does not
/// work. Binance's `allOrders` and Alpaca's `GET /v2/orders?status=closed` both filter their time
/// window on when an order was **created**, so a window opening at the disconnect cannot see an
/// order placed before it and cancelled during it — which is the order that matters, because the
/// caller is tracking it. Looking each order up by its client order id finds it whenever it was
/// placed.
///
/// # Type-Level Capability
///
/// A supertrait of [`ExecutionClient`], for the reason [`BracketOrderClient`] is one: a client that
/// cannot look orders up does not implement it, rather than carrying a method that fails at run
/// time. A caller that needs the lookup bounds on `ExecutionClient + OrderStatusClient`.
pub trait OrderStatusClient: ExecutionClient {
    /// How each of `orders` ended, for those that have.
    ///
    /// # Contract
    ///
    /// - One entry per order that has ended, in no particular order:
    ///   [`FullyFilled`](crate::order::state::InactiveOrderState::FullyFilled),
    ///   [`Cancelled`](crate::order::state::InactiveOrderState::Cancelled) carrying what filled
    ///   before it, [`Expired`](crate::order::state::InactiveOrderState::Expired), or
    ///   [`OpenFailed`](crate::order::state::InactiveOrderState::OpenFailed) for an order the venue
    ///   accepted for processing and later rejected (Binance `REJECTED`, Alpaca `rejected`). An
    ///   order rejected in the response to its open request was answered there and is not expected
    ///   here.
    /// - An order still live is **omitted**, and so is one the venue does not know. Neither is an
    ///   error. A caller compares the result with what it asked for.
    /// - An empty `orders` returns an empty list. Unlike
    ///   [`ExecutionClient::fetch_open_orders`]'s empty slice, it does not mean "all".
    /// - An order is found by its [`cid`](crate::order::OrderKey::cid), and each returned order
    ///   carries the key it was asked for, so a `strategy` the venue does not record survives.
    /// - A key whose `instrument` is not the one the order traded is treated as unknown. The
    ///   `exchange` is not checked: a client answers for its own venue.
    /// - A `cid` asked about more than once is reported at most once, under the first key that
    ///   finds it.
    ///
    /// # Errors
    ///
    /// `Err` if the venue could not answer for every order. A partial list is never returned,
    /// because an order missing from it would read as still live.
    fn fetch_ended_orders(
        &self,
        orders: &[UnindexedOrderKey],
    ) -> impl Future<Output = Result<Vec<UnindexedInactiveOrder>, UnindexedClientError>> + Send;

    /// What the venue knows of the order under `key`: live, ended, or nothing.
    ///
    /// This is how an open request whose outcome is unknown is settled (see
    /// [`OrderError::is_outcome_unknown`](crate::error::OrderError::is_outcome_unknown)).
    ///
    /// # Contract
    ///
    /// - [`VenueOrderStatus::Unknown`] means the venue lists the order neither as live nor as
    ///   ended, under the key's `instrument`. A venue may take a moment to list an order it has
    ///   just accepted, so one `Unknown` does not prove the order was never placed. A caller asks
    ///   again before it concludes that.
    /// - The order is found by its [`cid`](crate::order::OrderKey::cid), and a found order
    ///   carries `key`.
    ///
    /// The provided method asks [`fetch_ended_orders`](Self::fetch_ended_orders) about `key`
    /// first, then lists the open orders of its instrument with
    /// [`ExecutionClient::fetch_open_orders`]. In that order, an order that is placed between
    /// the two reads is listed as live, so it is not missed. An order that ends between them is
    /// found by neither, and is reported `Unknown` once; the next lookup finds it ended. A client
    /// whose venue answers in one request may override it.
    ///
    /// # Errors
    ///
    /// `Err` if either read fails. A failed read is never reported as `Unknown`.
    fn fetch_order_status(
        &self,
        key: &UnindexedOrderKey,
    ) -> impl Future<Output = Result<VenueOrderStatus, UnindexedClientError>> + Send
    where
        Self: Sync,
    {
        async move {
            let ended = self.fetch_ended_orders(std::slice::from_ref(key)).await?;
            if let Some(status) = ended_status(key, ended) {
                return Ok(status);
            }

            let open = self
                .fetch_open_orders(std::slice::from_ref(&key.instrument))
                .await?;
            Ok(open
                .into_iter()
                .find(|order| order.key.cid == key.cid && order.key.instrument == key.instrument)
                .map_or(VenueOrderStatus::Unknown, |order| {
                    VenueOrderStatus::Live(Box::new(Order {
                        key: key.clone(),
                        ..order
                    }))
                }))
        }
    }
}

/// The order under `key`'s client order id among `ended`, what
/// [`OrderStatusClient::fetch_ended_orders`] returned for it, as ended and carrying `key`; `None`
/// when it is not among them. The first read of the provided
/// [`fetch_order_status`](OrderStatusClient::fetch_order_status), for a client that overrides
/// the rest.
pub(crate) fn ended_status(
    key: &UnindexedOrderKey,
    ended: Vec<UnindexedInactiveOrder>,
) -> Option<VenueOrderStatus> {
    ended
        .into_iter()
        .find(|order| order.key.cid == key.cid)
        .map(|order| {
            VenueOrderStatus::Ended(Box::new(Order {
                key: key.clone(),
                ..order
            }))
        })
}

/// What a venue knows of one order, as
/// [`OrderStatusClient::fetch_order_status`] reads it.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum VenueOrderStatus {
    /// The order is live at the venue, in this state and on the terms the venue lists for it now. A
    /// term the venue does not list is a stand-in, as the client's docs say. The engine's execution
    /// manager adopts the terms of an order an amend has replaced under another venue order id.
    /// Boxed, as `Unknown` carries nothing.
    Live(Box<Order<ExchangeId, InstrumentNameExchange, Open>>),
    /// The order has ended, as this says.
    Ended(Box<UnindexedInactiveOrder>),
    /// The venue lists the order neither as live nor as ended.
    Unknown,
}

/// Extension trait for clients that can say what the venue would lend for a short sale.
///
/// Answers, before an order is sent, the question a short sale otherwise learns only from its
/// rejection: whether the instrument may be sold short, whether it is easy to borrow, how much the
/// venue has to lend and at what fee. Each venue reports a different subset, so each field of the
/// [`Shortability`] it returns is optional; the implementations say which fields they fill.
///
/// # Type-Level Capability
///
/// A supertrait of [`ExecutionClient`], for the reason [`BracketOrderClient`] is one: a client
/// whose venue has nothing to lend, or that does not report it, does not implement it. A simulated
/// venue reads the same [`Shortability`] from a
/// [`ShortabilityProvider`](crate::shortability::ShortabilityProvider) instead.
pub trait ShortabilityClient: ExecutionClient {
    /// What the venue says about lending `instrument` for a short sale.
    ///
    /// # Contract
    ///
    /// - **Advisory.** `Ok` describes the venue's lending as it reported it, not a promise to lend:
    ///   a short sale must still handle
    ///   [`ApiError::BorrowRejected`](crate::error::ApiError::BorrowRejected).
    /// - **Not this account's capacity.** [`Shortability::available`] is what the venue has to
    ///   lend, not what is left of it for this account; that is
    ///   [`BorrowCapacityClient::fetch_borrow_capacity`], where a venue reports it.
    /// - **May be expensive.** An implementation may make several requests, some of them heavy
    ///   against the venue's rate limit, or hold a scarce resource such as a market data line;
    ///   each says what it costs. Fetch it when deciding on a short, not on every tick.
    /// - **May be slow.** Where the venue streams its answer rather than replying to a request,
    ///   the call waits for it, up to a timeout the implementation documents: seconds, not
    ///   milliseconds.
    /// - **May outlive its future.** An implementation that reads on a blocking thread finishes
    ///   that read, and releases what it holds, even when the returned future is dropped first;
    ///   each says so.
    ///
    /// # Errors
    ///
    /// - [`ApiError::InstrumentInvalid`](crate::error::ApiError::InstrumentInvalid) for an
    ///   instrument the venue does not know, or one of a kind that is not sold short by borrowing
    ///   it, such as an option.
    /// - An error, rather than a [`Shortability`] with nothing known, when the venue does not
    ///   answer, including when the account is not entitled to the answer, such as one without the
    ///   market data subscription a venue sends it through.
    fn fetch_shortability(
        &self,
        instrument: &InstrumentNameExchange,
    ) -> impl Future<Output = Result<Shortability, UnindexedClientError>> + Send;
}

/// Extension trait for clients that can say how much more this account can borrow.
///
/// Where [`ShortabilityClient`] says what the venue has to lend, this says how much of it this
/// account could take now, given its collateral, its limit and what it has already borrowed. The
/// two are separate types because they are different facts; see [`BorrowCapacity`].
///
/// # Type-Level Capability
///
/// A supertrait of [`ExecutionClient`], for the reason [`BracketOrderClient`] is one. Only a venue
/// that lends against an account's collateral and reports what is left of it implements it. The
/// mock client implements it whether or not its simulated venue lends, and answers
/// [`ApiError::InstrumentInvalid`](crate::error::ApiError::InstrumentInvalid) when it does not.
pub trait BorrowCapacityClient: ExecutionClient {
    /// How much this account can borrow now for an order on `instrument` on `side`.
    ///
    /// A sell borrows the instrument's base asset, which is a short; a buy borrows its quote asset,
    /// which is a leveraged long. The result names that asset, and its amounts are in its units.
    ///
    /// # Contract
    ///
    /// **Advisory**, as [`BorrowCapacity`] says: the amounts are not reserved, so an order sized to
    /// them must still handle [`ApiError::BorrowRejected`](crate::error::ApiError::BorrowRejected).
    ///
    /// # Errors
    ///
    /// [`ApiError::InstrumentInvalid`](crate::error::ApiError::InstrumentInvalid) for an instrument
    /// the client cannot borrow against, such as a pair the venue does not trade on margin.
    fn fetch_borrow_capacity(
        &self,
        instrument: &InstrumentNameExchange,
        side: Side,
    ) -> impl Future<Output = Result<BorrowCapacity, UnindexedClientError>> + Send;
}

/// Extension trait for clients that can instruct the venue how a held option is exercised.
///
/// At expiry, an option in the money is exercised automatically unless its holder instructs the
/// broker otherwise. This sends that instruction: so far only
/// [`Lapse`](ExerciseInstruction::Lapse), which lets a long option expire unexercised. Whether to
/// send one, and for which positions, is the caller's decision.
///
/// # Type-Level Capability
///
/// A supertrait of [`ExecutionClient`], for the reason [`BracketOrderClient`] is one: only a client
/// whose venue takes such instructions implements it. The mock client implements it, and its
/// simulated venue honours the instruction at expiry; see
/// [`SimulatedVenue::instruct_exercise`](crate::exchange::mock::SimulatedVenue::instruct_exercise).
pub trait OptionExerciseClient: ExecutionClient {
    /// Sends `instruction` for the long position held in the option `instrument`.
    ///
    /// # Contract
    ///
    /// - **Accepted is not applied.** `Ok` means the venue took the instruction. It takes effect
    ///   when the option expires, as the venue applies it; the account stream reports the
    ///   position's settlement then, as the venue reports any expiry.
    /// - **No undo.** Venues document no way to withdraw an instruction once accepted, so this
    ///   trait offers none.
    /// - **Not retried.** A request whose outcome is unknown, such as one that timed out, is
    ///   reported as a [`ClientError::Connectivity`](crate::error::ClientError::Connectivity) error
    ///   and not sent again. A lapse instruction sent twice has the effect of one, so the caller
    ///   may send it again; what the venue answers a repeat with is each implementation's to say.
    /// - **May outlive its future.** A request dropped before its answer may still have reached
    ///   the venue and been accepted.
    /// - **What a later change to the position does** to an instruction is the venue's rule; each
    ///   implementation says what it knows of it.
    ///
    /// # Errors
    ///
    /// - [`ApiError::ExerciseRefused`](crate::error::ApiError::ExerciseRefused) when the venue
    ///   refuses the instruction, with an
    ///   [`ExerciseRefusal`](crate::error::ExerciseRefusal) saying why; each implementation says
    ///   which reasons its venue reports.
    /// - [`ApiError::InstrumentInvalid`](crate::error::ApiError::InstrumentInvalid) for an
    ///   instrument the venue does not know, or one that is not an option.
    fn instruct_exercise(
        &self,
        instrument: &InstrumentNameExchange,
        instruction: ExerciseInstruction,
    ) -> impl Future<Output = Result<ExerciseAck, UnindexedClientError>> + Send;
}

/// The capability table, pinned.
///
/// [`ExecutionClient::SUPPORTED_KINDS`] is a `const`: widening one, or adding a kind a client builds
/// no request for, compiles and passes clippy. The only thing it changes is which instruments
/// [`ExecutionBuilder`](https://docs.rs/rustrade/latest/rustrade/execution/builder/struct.ExecutionBuilder.html)
/// admits — so the failure mode is not a broken build but an instrument reaching a venue that cannot
/// encode it, as a silently wrong order. These assertions exist so that changing a client's declared
/// capabilities is a deliberate edit to a test that says what the venue can route, rather than a
/// one-word diff nothing observes.
///
/// The real-client cases are each gated on their own feature, matching the module gates above; the
/// mock case is ungated, like its module. So with `default = []`, a bare
/// `cargo test -p rustrade-execution` compiles only the mock assertion — pinning a real client's
/// capabilities requires `--features <name>` or `--all-features`.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::mock::MockExecution;
    use futures::StreamExt;

    /// The provided stage passes each event on unchanged, in order.
    #[test]
    fn the_provided_account_event_stage_passes_events_on_unchanged() {
        use crate::{AccountEventKind, error::StreamTerminationReason};
        use rustrade_instrument::exchange::ExchangeId;
        use std::time::Duration;

        let (_event_tx, event_rx) = tokio::sync::broadcast::channel(1);
        let (request_tx, _request_rx) = tokio::sync::mpsc::unbounded_channel();
        let client = MockExecution::new(
            ExchangeId::Mock,
            Timestamp::now,
            request_tx,
            event_rx,
            AmendSupport::NONE,
        );
        let terminated = |secs| UnindexedAccountEvent {
            exchange: ExchangeId::Mock,
            kind: AccountEventKind::StreamTerminated(StreamTerminationReason::RateLimited {
                retry_after: Duration::from_secs(secs),
            }),
        };
        let events = vec![terminated(1), terminated(2)];

        let processed = futures::executor::block_on(
            client
                .process_account_events(futures::stream::iter(events.clone()).boxed())
                .collect::<Vec<_>>(),
        );

        assert_eq!(processed, events);
    }

    #[test]
    fn mock_supports_only_the_kinds_it_can_model() {
        // No funding schedule or futures margin in `MockExchange`, so `Perpetual` and `Future` have
        // no faithful projection onto it. Kept in step with the projection in
        // `generate_mock_exchange_instruments`, which panics on a kind it cannot project.
        assert_eq!(
            <MockExecution<fn() -> Timestamp> as ExecutionClient>::SUPPORTED_KINDS,
            &[
                InstrumentKindDiscriminant::Spot,
                InstrumentKindDiscriminant::Cfd,
                InstrumentKindDiscriminant::Option,
            ]
        );
    }

    #[cfg(feature = "binance")]
    #[test]
    fn binance_spot_and_margin_are_spot_only() {
        use crate::client::binance::{BinanceMargin, BinanceSpot};

        assert_eq!(
            BinanceSpot::SUPPORTED_KINDS,
            &[InstrumentKindDiscriminant::Spot]
        );
        // Cross margin trades the same spot instruments on borrowed funds -- the leverage is in the
        // account, not the instrument kind.
        assert_eq!(
            BinanceMargin::SUPPORTED_KINDS,
            &[InstrumentKindDiscriminant::Spot]
        );
    }

    #[cfg(feature = "hyperliquid")]
    #[test]
    fn hyperliquid_splits_perpetual_and_spot_across_two_clients() {
        use crate::client::hyperliquid::{HyperliquidClient, spot::HyperliquidSpotClient};

        assert_eq!(
            HyperliquidClient::SUPPORTED_KINDS,
            &[InstrumentKindDiscriminant::Perpetual]
        );
        assert_eq!(
            HyperliquidSpotClient::SUPPORTED_KINDS,
            &[InstrumentKindDiscriminant::Spot]
        );
    }

    #[cfg(feature = "alpaca")]
    #[test]
    fn alpaca_trades_equities_and_options() {
        use crate::client::alpaca::AlpacaClient;

        assert_eq!(
            AlpacaClient::SUPPORTED_KINDS,
            &[
                InstrumentKindDiscriminant::Spot,
                InstrumentKindDiscriminant::Option
            ]
        );
    }

    #[cfg(feature = "ibkr")]
    #[test]
    fn ibkr_omits_cfd_because_it_builds_no_contract_for_one() {
        use crate::client::ibkr::IbkrClient;

        // `ContractConfig::to_contract` builds `STK`, `FUT`, `OPT` and `CASH` and nothing else, so a
        // CFD routed here would be encoded as some other security type -- exactly the silent
        // wrong-symbol order this const exists to reject. Adding `Cfd` to the list requires adding
        // the arm first.
        assert_eq!(
            IbkrClient::SUPPORTED_KINDS,
            &[
                InstrumentKindDiscriminant::Spot,
                InstrumentKindDiscriminant::Future,
                InstrumentKindDiscriminant::Option
            ]
        );
    }

    /// Answers `fetch_ended_orders` and `fetch_open_orders` with fixed lists, whatever is asked.
    /// Shared with the lookup tests in `unknown_outcome`.
    #[derive(Debug, Clone, Default)]
    pub(super) struct ListingClient {
        pub(super) ended: Vec<UnindexedInactiveOrder>,
        pub(super) open: Vec<Order<ExchangeId, InstrumentNameExchange, Open>>,
    }

    impl ExecutionClient for ListingClient {
        const EXCHANGE: ExchangeId = ExchangeId::Simulated;
        const SUPPORTED_KINDS: &'static [InstrumentKindDiscriminant] = &[];
        type Config = ();
        type AccountStream = futures::stream::Empty<UnindexedAccountEvent>;

        fn new(_: Self::Config) -> Self {
            Self::default()
        }

        async fn account_snapshot(
            &self,
            _: &[AssetNameExchange],
            _: &[InstrumentNameExchange],
        ) -> Result<UnindexedAccountSnapshot, UnindexedClientError> {
            unreachable!("not a lookup")
        }

        async fn account_stream(
            &self,
            _: &[AssetNameExchange],
            _: &[InstrumentNameExchange],
        ) -> Result<Self::AccountStream, UnindexedClientError> {
            unreachable!("not a lookup")
        }

        async fn cancel_order(
            &self,
            _: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
        ) -> UnindexedOrderResponseCancel {
            unreachable!("not a lookup")
        }

        async fn open_order(
            &self,
            _: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
        ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
            unreachable!("not a lookup")
        }

        async fn fetch_balances(
            &self,
            _: &[AssetNameExchange],
        ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
            unreachable!("not a lookup")
        }

        async fn fetch_open_orders(
            &self,
            _: &[InstrumentNameExchange],
        ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError>
        {
            Ok(self.open.clone())
        }

        async fn fetch_trades(
            &self,
            _: Timestamp,
            _: Timestamp,
            _: &[InstrumentNameExchange],
        ) -> Result<TradesRead<AssetNameExchange, InstrumentNameExchange>, UnindexedClientError>
        {
            unreachable!("not a lookup")
        }
    }

    impl OrderStatusClient for ListingClient {
        async fn fetch_ended_orders(
            &self,
            _: &[UnindexedOrderKey],
        ) -> Result<Vec<UnindexedInactiveOrder>, UnindexedClientError> {
            Ok(self.ended.clone())
        }
    }

    /// An order under `cid` on `instrument`, as a venue lists it: with no strategy.
    pub(super) fn listed<State>(
        instrument: &str,
        cid: &str,
        quantity: rust_decimal::Decimal,
        state: State,
    ) -> Order<ExchangeId, InstrumentNameExchange, State> {
        Order {
            key: crate::order::OrderKey {
                exchange: ExchangeId::Simulated,
                instrument: InstrumentNameExchange::new(instrument),
                strategy: crate::order::id::StrategyId::unknown(),
                cid: crate::order::id::ClientOrderId::new(cid),
            },
            side: Side::Buy,
            price: None,
            quantity,
            kind: crate::order::OrderKind::Market,
            time_in_force: crate::order::TimeInForce::ImmediateOrCancel,
            state,
        }
    }

    pub(super) fn open_state() -> Open {
        Open::new(
            crate::order::id::VenueOrderId::Assigned(crate::order::id::OrderId::new("v")),
            Timestamp::MIN,
            rust_decimal::Decimal::ZERO,
        )
    }

    pub(super) fn cancelled_state() -> crate::order::state::UnindexedInactiveOrderState {
        crate::order::state::InactiveOrderState::Cancelled(crate::order::state::Cancelled::new(
            crate::order::id::OrderId::new("v"),
            Timestamp::MIN,
            None,
        ))
    }

    /// The provided lookup picks the order under the asked client order id and instrument out of
    /// what each read lists, ended first, and reports it under the asked key.
    #[tokio::test]
    async fn fetch_order_status_finds_the_order_asked_about_under_its_key() {
        use rust_decimal::Decimal;

        let key = UnindexedOrderKey {
            exchange: ExchangeId::Simulated,
            instrument: InstrumentNameExchange::new("btc_usdt"),
            strategy: crate::order::id::StrategyId::new("asked"),
            cid: crate::order::id::ClientOrderId::new("target"),
        };
        // Decoys come first: another order on the instrument, and the id on another instrument.
        let open = vec![
            listed("btc_usdt", "other", Decimal::ONE, open_state()),
            listed("eth_usdt", "target", Decimal::TWO, open_state()),
            listed("btc_usdt", "target", Decimal::TEN, open_state()),
        ];

        let live = ListingClient {
            ended: Vec::new(),
            open: open.clone(),
        };
        match live.fetch_order_status(&key).await {
            Ok(VenueOrderStatus::Live(order)) => {
                assert_eq!(order.key, key, "reported under the asked key");
                assert_eq!(order.quantity, Decimal::TEN, "the asked order: {order:?}");
            }
            other => panic!("expected live, got {other:?}"),
        }

        let ended = ListingClient {
            ended: vec![
                listed("btc_usdt", "other", Decimal::ONE, cancelled_state()),
                listed("btc_usdt", "target", Decimal::TEN, cancelled_state()),
            ],
            open,
        };
        match ended.fetch_order_status(&key).await {
            Ok(VenueOrderStatus::Ended(order)) => {
                assert_eq!(order.key, key, "reported under the asked key");
                assert_eq!(order.quantity, Decimal::TEN, "the asked order: {order:?}");
            }
            other => panic!("expected ended, got {other:?}"),
        }

        let unknown = ListingClient {
            ended: vec![listed("btc_usdt", "other", Decimal::ONE, cancelled_state())],
            open: vec![
                listed("btc_usdt", "other", Decimal::ONE, open_state()),
                listed("eth_usdt", "target", Decimal::TWO, open_state()),
            ],
        };
        assert_eq!(
            unknown.fetch_order_status(&key).await,
            Ok(VenueOrderStatus::Unknown)
        );
    }
}
