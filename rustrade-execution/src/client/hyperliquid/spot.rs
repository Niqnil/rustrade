//! Hyperliquid spot trading ExecutionClient implementation.
//!
//! Uses the same `hyperliquid_rust_sdk` clients as the perpetuals client, but with
//! spot-specific endpoints and data handling.
//!
//! # Differences from Perpetuals
//!
//! - **Coin naming**: Spot pairs are named `@{index}` (`"@107"` is HYPE/USDC), except
//!   `"PURR/USDC"`; perps by their asset (`"BTC"`). See [Spot coins](#spot-coins).
//! - **Asset indices**: Spot uses 10000+ (vs 0-9999 for perps)
//! - **Balances**: Uses `user_token_balances()` instead of `user_state()` margin summary
//! - **No positions**: a spot order opens no position. Under portfolio margin it can still
//!   borrow, implicitly, when the account falls short; there is no order flag for it, so this
//!   client refuses every `RequestOpen::margin_effect`
//!   ([`OrderError::UnsupportedMarginEffect`])
//! - **$10 minimum**: Spot orders require minimum $10 notional value
//!
//! # Unified Account Model
//!
//! Hyperliquid uses a unified account model:
//! - Spot balances count as perpetual collateral
//! - Separate wallets within the unified account (explicit transfer required)
//! - Perpetual liquidation cannot sweep spot holdings
//!
//! # WebSocket Events
//!
//! `UserFills` and `OrderUpdates` subscriptions deliver **both** spot and perp events,
//! intermingled in the same stream. Events are filtered by the shape of the coin name, with
//! [`CoinKind::of`]: this client keeps only spot coins (`"@107"`, `"PURR/USDC"`).
//!
//! If a user has both perp and spot clients for the same wallet, events will be
//! duplicated. Consumers should use one client type per account, or deduplicate externally.
//!
//! # Spot coins
//!
//! Hyperliquid names every spot pair but PURR/USDC by its index (`"@107"`), which does not name
//! its assets. The client reads Hyperliquid's `spotMeta` when it is created, and fails to be
//! created if it cannot, and resolves each coin through it to the instrument `BASE-QUOTE-SPOT`,
//! named from the pair's tokens (`"@107"` is `HYPE-USDC-SPOT`, `"@207"` is `HYPE-USDT0-SPOT`).
//!
//! A spot coin missing from `spotMeta`, such as a pair listed after the client was created, makes
//! it read `spotMeta` again, at most once every ten seconds, each read abandoned after five. A
//! coin still missing after that is:
//! - an error from [`ExecutionClient::account_snapshot`], [`ExecutionClient::fetch_open_orders`]
//!   and [`ExecutionClient::fetch_trades`], whose lists would otherwise be short with nothing to
//!   say so. This holds whichever instruments were asked for: the coin's instrument is unknown,
//!   so it cannot be told apart from them;
//! - left out of the account stream, logged once per stream and coin, with `error!` for fills
//!   and `warn!` for order updates. [`ExecutionClient::fetch_trades`] recovers a fill left out
//!   once the pair resolves.
//!
//! Since every report names a pair from its tokens as Hyperliquid spells them, an order's
//! instrument must spell them the same way: `kPEPE-USDC-SPOT`, not `KPEPE-USDC-SPOT`.
//! [`ExecutionClient::open_order`] refuses an order under another spelling unsent, with
//! [`ApiError::InstrumentInvalid`] naming the one to use. An order is then reported under the name
//! it was placed under, and the reads that take `instruments`, which match names exactly, find it.
//!
//! Those reads, [`ExecutionClient::account_snapshot`], [`ExecutionClient::fetch_open_orders`] and
//! [`ExecutionClient::fetch_trades`], refuse an instrument the same way before reading anything,
//! as the perpetuals client does: under another spelling, or naming no listed pair, it would
//! match nothing, and a snapshot would list it with no open orders, complete, without having
//! looked. A pair the client holds no record of makes it read `spotMeta` again as above; when
//! that read fails, the call fails with its error, since the pair may have been listed since.
//!
//! [`ExecutionClient::cancel_order`] does not check the spelling: it sends the coin as the
//! instrument spells it, so a cancel under another spelling fails in the SDK.
//!
//! Orders are placed through the SDK's `ExchangeClient`, which reads `spotMeta` once, when it is
//! created, and is never refreshed. So a pair listed after the client was created can be reported
//! but not traded until the client is created again.
//!
//! # Conditional Orders (Stop, TakeProfit)
//!
//! See [`super`] module documentation for conditional order support details.
//! The same constraints apply to spot:
//! - Supported: `Stop`, `StopLimit`, `TakeProfit`, `TakeProfitLimit`
//! - Unsupported: `TrailingStop`, `TrailingStopLimit`, `TrailingStopFixedLimit`, `Market`
//!
//! # Time in force
//!
//! As for perpetuals ([`HyperliquidSpotClient::TIME_IN_FORCE`]): see the [`super`] module
//! documentation's [Time in force](super#time-in-force) for what each order kind takes. Any other
//! is refused unsent with [`OrderError::UnsupportedTimeInForce`].
//!
//! # Client order ids
//!
//! As for perpetuals, every order must be placed under a client id in
//! [`ClientOrderId::uuid()`](crate::order::id::ClientOrderId::uuid) form. See the
//! [`super`] module documentation for why.

use super::amend::{HYPERLIQUID_AMEND, ModifyVenue, amend_by_modify};
use super::carried::{CarriedFills, carry_into_open};
use super::common::{
    CLOID_REQUIRED, CancelOnDropStream, HYPERLIQUID_TIME_IN_FORCE, InstrumentFilter, OpenOrder,
    OpenOrderListing, UserFill, cancel_outcome, cancel_refusal, cid_to_cloid, classify_order,
    cloid_to_cid, instrument_to_spot_coin, millis_to_timestamp, open_order_to_order, open_orders,
    parse_decimal, parse_side, placement_state, span_millis, spot_balances, spot_base_quote,
    spot_pair_to_instrument, user_fills_by_time,
};
use super::config::HyperliquidConfig;
use super::error::{map_order_error, map_sdk_error};
use super::order_recovery::{
    FoundOrder, ReconnectWatch, fetch_order_record, find_orders, listed_cids, lookup_of,
    remember_open, remember_snapshot, send_fills, send_observed, spawn_order_checks,
    status_from_found, unreadable_record,
};
use super::precision::{OrderPrecision, WireOrderError, wire_order};
use super::spot_coins::{SpotCoins, spot_pair};
use crate::client::dedup::new_dedup_cache;
use crate::client::order_recovery::{
    KnownLiveOrders, OrderLookup, SharedKnownLiveOrders, fetch_ended_by_key,
};
use crate::{
    AccountEvent, AccountEventKind, AccountSnapshot, UnindexedAccountEvent,
    UnindexedAccountSnapshot,
    balance::{AssetBalance, is_requested},
    client::{ExecutionClient, OrderStatusClient, VenueOrderStatus},
    emit_stream_terminated,
    error::{
        ApiError, ConnectivityError, NotPlacedReason, OrderError, StreamTerminationReason,
        UnindexedApiError, UnindexedClientError, UnindexedOrderError,
    },
    order::{
        Order, OrderEvent, OrderKey, OrderKind, TimeInForceKind, UnindexedInactiveOrder,
        UnindexedOrderKey,
        amend::AmendSupport,
        id::{ClientOrderId, OrderId, StrategyId, VenueOrderId},
        request::{
            OrderRequestAmend, OrderRequestCancel, OrderRequestOpen, UnindexedOrderResponseAmend,
            UnindexedOrderResponseCancel,
        },
        state::{Open, OrderState, UnindexedOrderState},
    },
    trade::{AssetFees, TimeSource, Trade, TradeId, TradeOrigin, TradesRead},
};
use ethers::signers::Signer;
use fnv::FnvHashSet;
use futures::{StreamExt, stream::BoxStream};
use hyperliquid_rust_sdk::{ExchangeClient, InfoClient, Message, Subscription};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side,
    asset::name::AssetNameExchange,
    exchange::ExchangeId,
    hyperliquid::{CoinKind, SpotPair, SpotPairs},
    instrument::{kind::InstrumentKindDiscriminant, name::InstrumentNameExchange},
};
use smol_str::format_smolstr;
use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// Hyperliquid spot trading execution client.
///
/// Wraps the official `hyperliquid_rust_sdk` to implement the `ExecutionClient` trait
/// for spot trading on Hyperliquid DEX.
#[derive(Debug, Clone)]
pub struct HyperliquidSpotClient {
    config: HyperliquidConfig,
    info_client: Arc<InfoClient>,
    exchange_client: Arc<ExchangeClient>,
    spot_coins: SpotCoins,
    /// The orders seen live and not yet seen end, which a reconnect asks about. Shared by every
    /// clone and every account stream, since an order placed through one ends on any of them.
    known_live: SharedKnownLiveOrders,
    /// What each order a modify replaced had filled, carried into the order replacing it. Shared
    /// by every clone, every account stream, which learns it, and every lookup, which adds it.
    carried: CarriedFills,
}

impl HyperliquidSpotClient {
    /// The time in force this client takes: `GoodUntilCancelled` on every order kind it takes,
    /// `post_only` only on a limit order (sent as `Alo`), and `ImmediateOrCancel` only on a limit,
    /// stop or take-profit order. It refuses any other with
    /// [`OrderError::UnsupportedTimeInForce`] before sending the order. See [Time in
    /// force](crate::client::hyperliquid#time-in-force).
    ///
    /// A simulated venue standing in for Hyperliquid can take this set as its rule for `Spot`
    /// instruments, through [`TimeInForceRules`](crate::client::mock::TimeInForceRules). That rule
    /// is per instrument kind, so the simulated venue still takes `post_only` on a trigger order,
    /// and `ImmediateOrCancel` on a stop-limit or take-profit-limit order, which this client
    /// refuses.
    pub const TIME_IN_FORCE: &'static [TimeInForceKind] = HYPERLIQUID_TIME_IN_FORCE;

    /// Create a new spot client asynchronously.
    ///
    /// Use this when calling from an async context (e.g., tokio tests).
    /// For sync contexts, use `ExecutionClient::new()`.
    ///
    /// # Errors
    ///
    /// [`ConnectivityError::Socket`] when the SDK clients cannot be created, or Hyperliquid's
    /// `spotMeta` cannot be read (see [Spot coins](self#spot-coins)).
    pub async fn connect(config: HyperliquidConfig) -> Result<Self, ConnectivityError> {
        let base_url = config.base_url();

        let info_client = InfoClient::new(None, Some(base_url))
            .await
            .map_err(|e| ConnectivityError::Socket(format!("InfoClient: {e}")))?;

        let wallet = config.wallet.clone();
        let exchange_client = ExchangeClient::new(None, wallet, Some(base_url), None, None)
            .await
            .map_err(|e| ConnectivityError::Socket(format!("ExchangeClient: {e}")))?;

        let info_client = Arc::new(info_client);
        let spot_coins = SpotCoins::fetch(Arc::clone(&info_client))
            .await
            .map_err(|e| ConnectivityError::Socket(format!("spotMeta: {e}")))?;

        info!(
            network = ?config.network,
            wallet = %config.wallet_address_hex(),
            "Created HyperliquidSpotClient"
        );

        Ok(Self {
            config,
            info_client,
            exchange_client: Arc::new(exchange_client),
            spot_coins,
            known_live: KnownLiveOrders::shared(ExchangeId::HyperliquidSpot),
            carried: CarriedFills::default(),
        })
    }

    /// Returns the wallet address as a hex string (for logging/debugging).
    pub fn wallet_address(&self) -> String {
        self.config.wallet_address_hex()
    }

    /// The precision rules for orders on the spot pair `instrument` (`BASE-QUOTE-SPOT`), from
    /// its base token's `szDecimals`.
    ///
    /// [`open_order`](ExecutionClient::open_order) refuses an order that breaks them with
    /// [`OrderError::InvalidPrecision`] and sends nothing. Round with these rules first. See
    /// [`OrderPrecision`].
    ///
    /// `None` when `instrument` is not of that form, or Hyperliquid lists no such pair. A pair
    /// missing from the pairs this client holds is looked for in `spotMeta` again first, at most
    /// once every 10 seconds, so a pair listed since the client connected is found. `None` also
    /// when that read fails, though the pair may be listed.
    ///
    /// `None` too when `instrument` spells the pair's tokens differently from Hyperliquid, even
    /// only in ASCII case (`KPEPE-USDC-SPOT` for `kPEPE/USDC`). Every order report names the
    /// pair as Hyperliquid spells it, so [`open_order`](ExecutionClient::open_order) refuses an
    /// order under any other spelling, naming the one to use.
    pub async fn order_precision(
        &self,
        instrument: &InstrumentNameExchange,
    ) -> Option<OrderPrecision> {
        let (base, quote) = spot_base_quote(instrument)?;
        let pair = self.traded_pair(base, quote).await.ok()?;
        Some(OrderPrecision::spot(pair.base_sz_decimals()))
    }

    /// The pair of `base` quoted in `quote`, spelled exactly as Hyperliquid spells its tokens,
    /// looked for as [`order_precision`](Self::order_precision) describes.
    async fn traded_pair(&self, base: &str, quote: &str) -> Result<SpotPair, UntradedPair> {
        let pair = self
            .spot_coins
            .find(base, quote)
            .await
            .map_err(UntradedPair::Unchecked)?
            .ok_or(UntradedPair::Unlisted)?;
        if pair.base() == base && pair.quote() == quote {
            Ok(pair)
        } else {
            Err(UntradedPair::Misspelled(pair))
        }
    }

    /// Fail on the first of `instruments` that names no spot pair this client trades, spelled as
    /// Hyperliquid spells it. A read filtered to it would otherwise report it empty without having
    /// looked; under another spelling of a listed pair, it would miss the pair's orders, which are
    /// reported under Hyperliquid's.
    ///
    /// Costs no request while the pairs held list every instrument; see
    /// [`order_precision`](Self::order_precision) for when `spotMeta` is read again.
    async fn check_instruments(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<(), UnindexedClientError> {
        for instrument in instruments {
            let Some((base, quote)) = spot_base_quote(instrument) else {
                return Err(UnindexedClientError::Api(ApiError::InstrumentInvalid(
                    instrument.clone(),
                    format!(
                        "{instrument} is not a Hyperliquid spot pair: expected BASE-QUOTE-SPOT, \
                         such as HYPE-USDC-SPOT"
                    ),
                )));
            };
            if let Err(untraded) = self.traded_pair(base, quote).await {
                return Err(untraded.into_client_error(instrument, base, quote));
            }
        }
        Ok(())
    }

    /// Returns the wallet address as ethers H160.
    fn wallet_h160(&self) -> ethers::types::H160 {
        self.config.wallet.address()
    }
}

/// Why a spot instrument names no pair the client places orders on.
#[derive(Debug)]
enum UntradedPair {
    /// Hyperliquid lists no such pair, even after `spotMeta` is read again.
    Unlisted,
    /// Hyperliquid lists the pair, but spells its tokens differently, if only in ASCII case.
    /// Every report names the pair as Hyperliquid spells it, so an order placed under this
    /// spelling would be reported under another name, and left out of reads filtered by this one.
    Misspelled(SpotPair),
    /// The pairs held lack it, and `spotMeta` could not be read again to look for it: that
    /// read's error. Whether Hyperliquid lists the pair is unknown.
    Unchecked(UnindexedClientError),
}

impl UntradedPair {
    /// The refusal of `instrument`, naming `base` quoted in `quote`, when its pair is unlisted or
    /// misspelled; otherwise the error that left its listing unknown.
    fn refusal(
        self,
        instrument: &InstrumentNameExchange,
        base: &str,
        quote: &str,
    ) -> Result<UnindexedApiError, UnindexedClientError> {
        let reason = match self {
            Self::Unchecked(error) => return Err(error),
            Self::Unlisted => format!("Hyperliquid's spotMeta lists no spot pair {base}/{quote}"),
            Self::Misspelled(pair) => format!(
                "Hyperliquid spells this spot pair {}/{}, and reports its orders under {}; name \
                 the instrument that way",
                pair.base(),
                pair.quote(),
                spot_pair_to_instrument(&pair)
            ),
        };
        Ok(ApiError::InstrumentInvalid(instrument.clone(), reason))
    }

    /// The error for a read naming `instrument`: its [`refusal`](Self::refusal), or the error
    /// that left its listing unknown.
    fn into_client_error(
        self,
        instrument: &InstrumentNameExchange,
        base: &str,
        quote: &str,
    ) -> UnindexedClientError {
        self.refusal(instrument, base, quote)
            .map_or_else(|error| error, UnindexedClientError::Api)
    }

    /// The error for an open request on `instrument`, which was not sent: its
    /// [`refusal`](Self::refusal), or, when the pair's listing is unknown, an error from the
    /// failed read of `spotMeta`. A connectivity failure leaves the request
    /// [`NotPlacedReason::NotSent`]. An API error, such as a rate limit, rejects it with that
    /// error, so a rate limit stays transient. Any other error, such as a `spotMeta` response
    /// that does not parse, refuses the instrument, saying why.
    fn into_order_error(
        self,
        instrument: &InstrumentNameExchange,
        base: &str,
        quote: &str,
    ) -> UnindexedOrderError {
        match self.refusal(instrument, base, quote) {
            Ok(refusal) => OrderError::Rejected(refusal),
            Err(UnindexedClientError::Connectivity(error)) => {
                OrderError::NotPlaced(NotPlacedReason::NotSent(error))
            }
            Err(UnindexedClientError::Api(error)) => OrderError::Rejected(error),
            Err(error) => OrderError::Rejected(ApiError::InstrumentInvalid(
                instrument.clone(),
                format!(
                    "Hyperliquid's spotMeta could not be read again to look for the spot pair \
                     {base}/{quote}: {error}"
                ),
            )),
        }
    }
}

impl ExecutionClient for HyperliquidSpotClient {
    const EXCHANGE: ExchangeId = ExchangeId::HyperliquidSpot;

    // Spot only — the perpetual counterpart is `HyperliquidClient`.
    const SUPPORTED_KINDS: &'static [InstrumentKindDiscriminant] =
        &[InstrumentKindDiscriminant::Spot];

    type Config = HyperliquidConfig;
    type AccountStream = BoxStream<'static, UnindexedAccountEvent>;

    /// Creates a new Hyperliquid spot client synchronously.
    ///
    /// # Panics
    ///
    /// - If no Tokio runtime is available on the current thread
    /// - If called from within an async context (e.g., inside `async fn`, `spawn`, or `block_on`)
    /// - If SDK initialization fails (network error, invalid credentials), or Hyperliquid's
    ///   `spotMeta` cannot be read
    ///
    /// # Recommended Usage
    ///
    /// Use [`HyperliquidSpotClient::connect`] instead — it's async-safe and returns `Result`.
    /// This method exists only for trait compliance; prefer `connect()` in all new code.
    fn new(config: Self::Config) -> Self {
        let base_url = config.base_url();

        let handle = tokio::runtime::Handle::current();

        let info_client = handle.block_on(async {
            InfoClient::new(None, Some(base_url))
                .await
                .unwrap_or_else(|e| panic!("Failed to create Hyperliquid InfoClient: {e}"))
        });

        let wallet = config.wallet.clone();
        let exchange_client = handle.block_on(async {
            ExchangeClient::new(None, wallet, Some(base_url), None, None)
                .await
                .unwrap_or_else(|e| panic!("Failed to create Hyperliquid ExchangeClient: {e}"))
        });

        let info_client = Arc::new(info_client);
        let spot_coins = handle.block_on(async {
            SpotCoins::fetch(Arc::clone(&info_client))
                .await
                .unwrap_or_else(|e| panic!("Failed to read Hyperliquid spotMeta: {e}"))
        });

        info!(
            network = ?config.network,
            wallet = %config.wallet_address_hex(),
            "Created HyperliquidSpotClient"
        );

        Self {
            config,
            info_client,
            exchange_client: Arc::new(exchange_client),
            spot_coins,
            known_live: KnownLiveOrders::shared(ExchangeId::HyperliquidSpot),
            carried: CarriedFills::default(),
        }
    }

    /// Lists every requested instrument, with its open orders; spot has no positions.
    ///
    /// # Errors
    ///
    /// [`ApiError::InstrumentInvalid`] for an instrument in `instruments` that names no spot pair
    /// this client trades: not `BASE-QUOTE-SPOT`, not listed in `spotMeta`, or spelled otherwise
    /// than Hyperliquid spells it (see [Spot coins](self#spot-coins)). When the pairs held lack
    /// it and `spotMeta` cannot be read again, that read's error, such as
    /// [`ConnectivityError::Timeout`]: whether the pair is listed is then unknown.
    async fn account_snapshot(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> Result<UnindexedAccountSnapshot, UnindexedClientError> {
        self.check_instruments(instruments).await?;
        let address = self.wallet_h160();

        // The balances' time: the read describes the account no earlier than this.
        let sent = Timestamp::now();
        // Fetch spot token balances and open orders concurrently
        let (token_balances, open_orders) = tokio::try_join!(
            async {
                self.info_client
                    .user_token_balances(address)
                    .await
                    .map_err(map_sdk_error)
            },
            open_orders(&self.info_client, address)
        )?;

        // Hyperliquid has no per-asset read, so the requested assets are kept here.
        let balances = spot_balances(&token_balances.balances, sent)
            .filter(|balance| is_requested(assets, &balance.asset))
            .collect();

        let coins = open_orders.iter().map(|order| order.coin.as_str());
        let pairs = self.spot_coins.covering(coins.clone()).await;
        for coin in coins {
            spot_pair(&pairs, coin)?;
        }

        // Spot has no positions, so the open orders are the whole of each instrument's entry.
        let instrument_snapshots = OpenOrderListing::new(
            &open_orders,
            ExchangeId::HyperliquidSpot,
            instruments,
            &self.carried,
            |coin| pairs.get(coin).map(spot_pair_to_instrument),
        )
        .into_snapshots()
        .collect();

        let snapshot = AccountSnapshot {
            exchange: ExchangeId::HyperliquidSpot,
            balances,
            instruments: instrument_snapshots,
        };
        remember_snapshot(&self.known_live, &snapshot);
        Ok(snapshot)
    }

    /// Returns a live stream of account events (fills, order updates) for spot orders.
    ///
    /// # Instrument filtering
    ///
    /// The `instruments` parameter is **ignored** — Hyperliquid's WebSocket API does not
    /// support per-instrument subscriptions for user events. All fills and order updates
    /// are delivered, but we filter client-side to only emit spot events (see
    /// [Spot coins](self#spot-coins)).
    ///
    /// # Task lifecycle
    ///
    /// Spawns three background tasks (fills, orders, and the reconnect's order check) that are
    /// automatically cancelled when the returned stream is dropped.
    ///
    /// # Orders that ended while disconnected
    ///
    /// After each reconnect the stream reports how each order the client holds as live ended,
    /// where it did, exactly as [`HyperliquidClient`](super::HyperliquidClient)'s does; see its
    /// `account_stream`. The listing leaves out an order on a spot coin missing from `spotMeta`,
    /// which cannot be on an instrument the client holds an order on, but a lookup that finds an
    /// order on one, even after `spotMeta` is read again (see [Spot coins](self#spot-coins)),
    /// fails, and is retried.
    async fn account_stream(
        &self,
        _assets: &[AssetNameExchange],
        _instruments: &[InstrumentNameExchange],
    ) -> Result<Self::AccountStream, UnindexedClientError> {
        let user = self.wallet_h160();
        let base_url = self.config.base_url();

        let mut ws_client = InfoClient::with_reconnect(None, Some(base_url))
            .await
            .map_err(|e| ConnectivityError::Socket(e.to_string()))?;

        let (fills_tx, mut fills_rx) = mpsc::unbounded_channel::<Message>();
        let (orders_tx, mut orders_rx) = mpsc::unbounded_channel::<Message>();

        ws_client
            .subscribe(Subscription::UserFills { user }, fills_tx)
            .await
            .map_err(|e| ConnectivityError::Socket(format!("UserFills subscribe: {e}")))?;

        ws_client
            .subscribe(Subscription::OrderUpdates { user }, orders_tx)
            .await
            .map_err(|e| ConnectivityError::Socket(format!("OrderUpdates subscribe: {e}")))?;

        info!(%user, "Subscribed to Hyperliquid spot account stream");

        let (event_tx, event_rx) = mpsc::unbounded_channel::<UnindexedAccountEvent>();
        let cancel_token = CancellationToken::new();

        // Both tasks share `event_tx` and both observe `recv() -> None` when the SDK gives up on the
        // socket, so guard the terminal emit with a shared flag — only the first non-cancellation
        // terminal sends `StreamTerminated`, avoiding a double-emit.
        let terminated = Arc::new(AtomicBool::new(false));

        // Scoped to this stream rather than to the client: a fresh `account_stream` opens a fresh
        // subscription, whose snapshot the new consumer has not seen. It must outlive a reconnect,
        // which it does -- the SDK reconnects underneath this task, not around it.
        let fills_dedup = new_dedup_cache();

        // How the orders held as live ended while the socket was down: checked after each
        // reconnect, once the fills snapshot that opens the resubscription has been sent on. Its
        // own token also stops it promptly when the stream terminates.
        let reconnected = Arc::new(Notify::new());
        let checks_cancel = cancel_token.child_token();
        let (list_client, list_coins) = (self.info_client.clone(), self.spot_coins.clone());
        let (lookup_client, lookup_coins) = (self.info_client.clone(), self.spot_coins.clone());
        spawn_order_checks(
            ExchangeId::HyperliquidSpot,
            self.known_live.clone(),
            reconnected.clone(),
            checks_cancel.clone(),
            event_tx.clone(),
            move |instruments| {
                spot_listed_cids(list_client.clone(), list_coins.clone(), user, instruments)
            },
            {
                let carried = self.carried.clone();
                move |key| {
                    spot_order_lookup(
                        lookup_client.clone(),
                        lookup_coins.clone(),
                        carried.clone(),
                        user,
                        key,
                    )
                }
            },
        );

        // Spawn task to process fills (filtered to spot only)
        let fills_event_tx = event_tx.clone();
        let fills_cancel = cancel_token.clone();
        let fills_terminated = terminated.clone();
        let fills_coins = self.spot_coins.clone();
        let fills_checks_cancel = checks_cancel.clone();
        tokio::spawn(async move {
            // Spot coins already logged as missing from spotMeta, so each is logged once.
            let mut missing_coins = HashSet::new();
            let mut reconnects = ReconnectWatch::new(reconnected);
            loop {
                tokio::select! {
                    biased;
                    () = fills_cancel.cancelled() => {
                        debug!("Spot fills task cancelled");
                        return;
                    }
                    msg = fills_rx.recv() => {
                        let Some(msg) = msg else {
                            debug!("Spot fills receiver closed");
                            fills_checks_cancel.cancel();
                            // SDK gave up on the stream (channel closed). Emit a single terminal
                            // StreamTerminated across both tasks (guarded by the shared flag).
                            if fills_terminated
                                .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                                .is_ok()
                            {
                                emit_stream_terminated(
                                    &fills_event_tx,
                                    ExchangeId::HyperliquidSpot,
                                    StreamTerminationReason::Error(
                                        "hyperliquid spot account stream closed".to_string(),
                                    ),
                                );
                            }
                            return;
                        };
                        match msg {
                            Message::UserFills(fills) => {
                                let pairs = fills_coins
                                    .covering(fills.data.fills.iter().map(|fill| fill.coin.as_str()))
                                    .await;
                                let convert = |fill: &hyperliquid_rust_sdk::TradeInfo| {
                                    // Filter: only spot coins
                                    if CoinKind::of(&fill.coin) != CoinKind::Spot {
                                        return None;
                                    }
                                    let Some(pair) = pairs.get(&fill.coin) else {
                                        if missing_coins.insert(fill.coin.clone()) {
                                            error!(
                                                coin = %fill.coin,
                                                tid = fill.tid,
                                                "Hyperliquid spot fills on a coin not in \
                                                 spotMeta are left out (fetch_trades recovers \
                                                 them); logged once per stream"
                                            );
                                        }
                                        return None;
                                    };
                                    fill_to_account_event(fill, pair)
                                };
                                if !send_fills(
                                    &fills.data,
                                    convert,
                                    &fills_dedup,
                                    &fills_event_tx,
                                    &mut reconnects,
                                ) {
                                    debug!("Spot fills event channel closed");
                                    return;
                                }
                            }
                            Message::NoData => {
                                warn!("Spot UserFills WebSocket disconnected");
                                reconnects.dropped();
                            }
                            Message::HyperliquidError(e) => {
                                // Transient, non-terminal: the loop continues. Log only — no
                                // in-band event (consumers took no action on the old StreamError).
                                error!(%e, "Spot UserFills WebSocket error");
                            }
                            _ => {}
                        }
                    }
                }
            }
        });

        // Spawn task to process order updates (filtered to spot only)
        // NOTE: ws_client is moved here to keep the WebSocket alive. When this task
        // exits (via cancellation or channel close), the WebSocket connection closes,
        // which causes fills_rx to also close.
        let orders_event_tx = event_tx;
        let orders_cancel = cancel_token.clone();
        let orders_terminated = terminated;
        let orders_coins = self.spot_coins.clone();
        let orders_known = self.known_live.clone();
        let orders_carried = self.carried.clone();
        tokio::spawn(async move {
            let _ws_client = ws_client;
            // Spot coins already logged as missing from spotMeta, so each is logged once.
            let mut missing_coins = HashSet::new();

            loop {
                tokio::select! {
                    biased;
                    () = orders_cancel.cancelled() => {
                        debug!("Spot orders task cancelled");
                        return;
                    }
                    msg = orders_rx.recv() => {
                        let Some(msg) = msg else {
                            debug!("Spot orders receiver closed");
                            checks_cancel.cancel();
                            // SDK gave up on the stream (channel closed). Emit a single terminal
                            // StreamTerminated across both tasks (guarded by the shared flag).
                            if orders_terminated
                                .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                                .is_ok()
                            {
                                emit_stream_terminated(
                                    &orders_event_tx,
                                    ExchangeId::HyperliquidSpot,
                                    StreamTerminationReason::Error(
                                        "hyperliquid spot account stream closed".to_string(),
                                    ),
                                );
                            }
                            return;
                        };
                        match msg {
                            Message::OrderUpdates(updates) => {
                                let pairs = orders_coins
                                    .covering(updates.data.iter().map(|update| update.order.coin.as_str()))
                                    .await;
                                let sent = super::common::order_updates_to_account_events(
                                    &updates.data,
                                    ExchangeId::HyperliquidSpot,
                                    &orders_carried,
                                    |update| {
                                        // Filter: only spot coins
                                        let coin = update.order.coin.as_str();
                                        if CoinKind::of(coin) != CoinKind::Spot {
                                            return None;
                                        }
                                        let Some(pair) = pairs.get(coin) else {
                                            if missing_coins.insert(coin.to_owned()) {
                                                warn!(
                                                    %coin,
                                                    oid = update.order.oid,
                                                    "Hyperliquid spot order updates on a coin not in \
                                                     spotMeta are left out; logged once per stream"
                                                );
                                            }
                                            return None;
                                        };
                                        Some(spot_pair_to_instrument(pair))
                                    },
                                    |event| send_observed(&orders_known, &orders_event_tx, event),
                                );
                                if !sent {
                                    debug!("Spot orders event channel closed");
                                    return;
                                }
                            }
                            Message::NoData => {
                                warn!("Spot OrderUpdates WebSocket disconnected");
                            }
                            Message::HyperliquidError(e) => {
                                // Transient, non-terminal: the loop continues. Log only — no
                                // in-band event (consumers took no action on the old StreamError).
                                error!(%e, "Spot OrderUpdates WebSocket error");
                            }
                            _ => {}
                        }
                    }
                }
            }
        });

        let stream = tokio_stream::wrappers::UnboundedReceiverStream::new(event_rx);
        let guarded_stream = CancelOnDropStream::new(stream, cancel_token);
        Ok(guarded_stream.boxed())
    }

    /// As [`HyperliquidClient::amend_support`](super::HyperliquidClient): price, total quantity
    /// and trigger price, any of them and together; the order gets a new venue order id and loses
    /// its place in the queue.
    fn amend_support(&self) -> AmendSupport {
        HYPERLIQUID_AMEND
    }

    /// Amends a working spot order through Hyperliquid's `modify`, as
    /// [`HyperliquidClient::amend_order`](super::HyperliquidClient) does a perpetual one: only a
    /// post-only limit order, or a trigger order that has not triggered, with the same answers.
    async fn amend_order(
        &self,
        request: OrderRequestAmend<ExchangeId, &InstrumentNameExchange>,
    ) -> UnindexedOrderResponseAmend {
        let key = request.key.clone().into_owned_instrument();
        let refused = |key, error| OrderEvent {
            key,
            state: Err(error),
        };
        let Some((base, quote)) = spot_base_quote(request.key.instrument) else {
            let error = OrderError::Rejected(crate::error::ApiError::OrderRejected(format!(
                "Invalid instrument format: {}",
                request.key.instrument
            )));
            return refused(key, error);
        };
        let pair = match self.traded_pair(base, quote).await {
            Ok(pair) => pair,
            Err(untraded) => {
                let error = untraded.into_order_error(request.key.instrument, base, quote);
                return refused(key, error);
            }
        };
        // The SDK addresses a spot pair by `BASE/QUOTE` spelled exactly as `spotMeta` spells its
        // tokens, as `open_order` sends it.
        let coin = format!("{}/{}", pair.base(), pair.quote());
        let venue = ModifyVenue {
            exchange: &self.exchange_client,
            info: &self.info_client,
            address: self.wallet_h160(),
            carried: &self.carried,
            known_live: &self.known_live,
        };
        let precision = OrderPrecision::spot(pair.base_sz_decimals());
        let state = amend_by_modify(&venue, &key, &request.state, coin, &precision).await;
        OrderEvent { key, state }
    }

    async fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> UnindexedOrderResponseCancel {
        use crate::order::{
            request::OrderResponseCancel,
            state::{Cancelled, EndReason},
        };
        use hyperliquid_rust_sdk::{ClientCancelRequest, ClientCancelRequestCloid};
        use uuid::Uuid;

        // An order is placed, and reported, only under its pair's exact spelling (see
        // `open_order`), so the instrument of any order this client placed or reported spells
        // the coin as the SDK keys it. A name in another spelling fails in the SDK.
        let coin = match instrument_to_spot_coin(request.key.instrument) {
            Some(c) => c,
            None => {
                warn!(
                    instrument = %request.key.instrument,
                    "Invalid spot instrument format (expected BASE-QUOTE-SPOT)"
                );
                return OrderResponseCancel {
                    key: OrderKey {
                        exchange: ExchangeId::HyperliquidSpot,
                        instrument: request.key.instrument.clone(),
                        strategy: request.key.strategy.clone(),
                        cid: request.key.cid.clone(),
                    },
                    state: Err(UnindexedOrderError::Rejected(
                        crate::error::ApiError::OrderRejected(format!(
                            "Invalid instrument format: {}",
                            request.key.instrument
                        )),
                    )),
                };
            }
        };

        enum CancelMethod {
            ByOid(u64),
            ByCloid(Uuid),
        }

        // How the venue addresses the order decides which endpoint cancels it. This reads the
        // identifier's kind rather than inferring it from the string's shape: an oid and a cloid
        // are different identifiers that happen to both be text, and telling them apart by parsing
        // means a cloid which parses as a number gets cancelled as somebody else's oid.
        let cancel_method = match &request.state.id {
            Some(VenueOrderId::Assigned(id)) => {
                id.0.parse::<u64>()
                    .map(CancelMethod::ByOid)
                    .map_err(|_| "venue order id is not a numeric Hyperliquid oid")
            }
            // The venue accepted the order without assigning an oid, so the only handle on it is
            // the cloid it was placed with -- which placement derives from the client id the same
            // way, and refuses the order if it cannot.
            Some(VenueOrderId::ClientAssigned) => cid_to_cloid(&request.key.cid)
                .map(CancelMethod::ByCloid)
                .ok_or("order is addressable only by its client id, which is not a canonical UUID"),
            None => Err("order is still in flight; the venue has acknowledged nothing to cancel"),
        };

        let cancel_method = match cancel_method {
            Ok(method) => method,
            Err(reason) => {
                warn!(%reason, cid = %request.key.cid, "Cannot determine how to cancel order");
                return OrderResponseCancel {
                    key: OrderKey {
                        exchange: ExchangeId::HyperliquidSpot,
                        instrument: request.key.instrument.clone(),
                        strategy: request.key.strategy.clone(),
                        cid: request.key.cid.clone(),
                    },
                    state: Err(UnindexedOrderError::Rejected(
                        crate::error::ApiError::OrderRejected(reason.to_string()),
                    )),
                };
            }
        };

        // Terminal states keep a plain `OrderId`: nothing compares them for identity, so an order
        // the venue never named records the client id it was addressed by instead.
        let cancelled_id = match &request.state.id {
            Some(venue_id) => venue_id.or_client_id(&request.key.cid),
            None => OrderId(request.key.cid.0.clone()),
        };

        let response = match cancel_method {
            CancelMethod::ByOid(oid) => {
                debug!(oid, "Cancelling spot order by OID");
                let cancel_request = ClientCancelRequest { asset: coin, oid };
                self.exchange_client.cancel(cancel_request, None).await
            }
            CancelMethod::ByCloid(cloid) => {
                debug!(%cloid, "Cancelling spot order by cloid (no oid assigned)");
                let cancel_request = ClientCancelRequestCloid { asset: coin, cloid };
                self.exchange_client
                    .cancel_by_cloid(cancel_request, None)
                    .await
            }
        };

        let response = match response {
            Ok(r) => r,
            Err(e) => {
                warn!(%e, "Spot cancel order failed");
                return OrderResponseCancel {
                    key: OrderKey {
                        exchange: ExchangeId::HyperliquidSpot,
                        instrument: request.key.instrument.clone(),
                        strategy: request.key.strategy.clone(),
                        cid: request.key.cid.clone(),
                    },
                    state: Err(map_order_error(e, request.key.instrument)),
                };
            }
        };

        match cancel_outcome(response) {
            Ok(()) => {
                debug!("Spot cancel order accepted");
                // Hyperliquid answers a cancel once the order has left the book.
                self.known_live.lock().ended(&request.key.cid);
                OrderResponseCancel {
                    key: OrderKey {
                        exchange: ExchangeId::HyperliquidSpot,
                        instrument: request.key.instrument.clone(),
                        strategy: request.key.strategy.clone(),
                        cid: request.key.cid.clone(),
                    },
                    state: Ok(Cancelled::new(
                        cancelled_id.clone(),
                        // SDK cancel response omits server timestamp; use local clock.
                        Timestamp::now(),
                        // Nor does it carry the filled quantity.
                        None,
                    )
                    .with_reason(Some(EndReason::Requested))),
                }
            }
            // Not reported ended: if the order did end, the account stream or a lookup says how.
            Err(reason) => {
                warn!(%reason, cid = %request.key.cid, "Spot cancel rejected by exchange");
                OrderResponseCancel {
                    key: OrderKey {
                        exchange: ExchangeId::HyperliquidSpot,
                        instrument: request.key.instrument.clone(),
                        strategy: request.key.strategy.clone(),
                        cid: request.key.cid.clone(),
                    },
                    state: Err(UnindexedOrderError::Rejected(cancel_refusal(reason))),
                }
            }
        }
    }

    async fn open_order(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
        use hyperliquid_rust_sdk::ClientOrderRequest;

        let make_inactive =
            |error: UnindexedOrderError| -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
                Order {
                    key: OrderKey {
                        exchange: ExchangeId::HyperliquidSpot,
                        instrument: request.key.instrument.clone(),
                        strategy: request.key.strategy.clone(),
                        cid: request.key.cid.clone(),
                    },
                    side: request.state.side,
                    price: request.state.price,
                    quantity: request.state.quantity,
                    kind: request.state.kind,
                    time_in_force: request.state.time_in_force,
                    state: OrderState::inactive(error),
                }
            };
        let make_rejected = |msg: String| {
            make_inactive(OrderError::Rejected(crate::error::ApiError::OrderRejected(
                msg,
            )))
        };

        // Hyperliquid has no order flag for borrowing, and under portfolio margin an order borrows
        // implicitly when it falls short, so the client cannot promise either way: no effect,
        // not even `NoSideEffect`, is honoured.
        if let Some(effect) = request.state.margin_effect {
            return make_inactive(OrderError::UnsupportedMarginEffect(effect));
        }
        // This client reads no venue options, so it refuses any, for any venue, rather than
        // place the order without them.
        if let Some(options) = request.state.venue_options.as_ref() {
            return make_inactive(OrderError::UnsupportedVenueOptions(options.clone()));
        }

        let Some((base, quote)) = spot_base_quote(request.key.instrument) else {
            warn!(
                instrument = %request.key.instrument,
                "Invalid spot instrument format (expected BASE-QUOTE-SPOT)"
            );
            return make_rejected(format!(
                "Invalid instrument format: {}",
                request.key.instrument
            ));
        };
        let is_buy = request.state.side == Side::Buy;

        // What Hyperliquid takes, kind and time in force, is decided in one place for both
        // clients; see the module docs.
        let wire_kind = match classify_order(request.state.kind, request.state.time_in_force) {
            Ok(wire_kind) => wire_kind,
            Err(refused) => {
                return make_inactive(refused.into_order_error(request.state.time_in_force));
            }
        };

        // The venue reports every order under its cloid, so an order placed without one could
        // not be matched to the id the caller tracks it by. See the module docs.
        let Some(cloid) = cid_to_cloid(&request.key.cid) else {
            return make_rejected(CLOID_REQUIRED.to_string());
        };

        let pair = match self.traded_pair(base, quote).await {
            Ok(pair) => pair,
            Err(untraded) => {
                let error = untraded.into_order_error(request.key.instrument, base, quote);
                warn!(instrument = %request.key.instrument, %error, "Spot order refused unsent");
                return make_inactive(error);
            }
        };
        let precision = OrderPrecision::spot(pair.base_sz_decimals());
        // The SDK addresses a spot pair by `BASE/QUOTE` spelled exactly as `spotMeta` spells its
        // tokens, which the pair's own names are.
        let coin = format!("{}/{}", pair.base(), pair.quote());
        let wire = match wire_order(
            &precision,
            wire_kind,
            request.state.price,
            request.state.quantity,
        ) {
            Ok(wire) => wire,
            Err(WireOrderError::Precision(violation)) => {
                return make_inactive(OrderError::InvalidPrecision(violation));
            }
            Err(WireOrderError::MissingPrice) => {
                return make_rejected(
                    "Hyperliquid requires limit price for Limit/StopLimit/TakeProfitLimit orders"
                        .to_string(),
                );
            }
        };

        // Hyperliquid spot requires minimum $10 notional value
        // For market triggers, use trigger_price for notional calculation
        let notional_price = match request.state.kind {
            OrderKind::Stop { trigger_price } | OrderKind::TakeProfit { trigger_price } => {
                trigger_price
            }
            _ => request.state.price.unwrap_or(Decimal::ZERO),
        };
        let notional = notional_price * request.state.quantity;
        if notional < Decimal::TEN {
            warn!(
                instrument = %request.key.instrument,
                %notional,
                "Spot order below $10 minimum notional value"
            );
            return make_rejected(format!("Spot order notional ${notional} below $10 minimum"));
        }

        let order_request = ClientOrderRequest {
            asset: coin,
            is_buy,
            reduce_only: request.state.reduce_only.is_reduce_only(),
            limit_px: wire.limit_px,
            sz: wire.sz,
            cloid: Some(cloid),
            order_type: wire.order_type,
        };

        let response = match self.exchange_client.order(order_request, None).await {
            Ok(r) => r,
            Err(e) => {
                warn!(%e, "Spot open order failed");
                return Order {
                    key: OrderKey {
                        exchange: ExchangeId::HyperliquidSpot,
                        instrument: request.key.instrument.clone(),
                        strategy: request.key.strategy.clone(),
                        cid: request.key.cid.clone(),
                    },
                    side: request.state.side,
                    price: request.state.price,
                    quantity: request.state.quantity,
                    kind: request.state.kind,
                    time_in_force: request.state.time_in_force,
                    state: OrderState::inactive(map_order_error(e, request.key.instrument)),
                };
            }
        };

        let state = placement_state(
            response,
            wire_kind,
            request.state.quantity,
            &request.key.cid,
            ExchangeId::HyperliquidSpot,
        );

        let order = Order {
            key: OrderKey {
                exchange: ExchangeId::HyperliquidSpot,
                instrument: request.key.instrument.clone(),
                strategy: request.key.strategy.clone(),
                cid: request.key.cid.clone(),
            },
            side: request.state.side,
            price: request.state.price,
            quantity: request.state.quantity,
            kind: request.state.kind,
            time_in_force: request.state.time_in_force,
            state,
        };
        self.known_live
            .lock()
            .placed(&order.key, order.quantity, order.kind, &order.state);
        order
    }

    async fn fetch_balances(
        &self,
        assets: &[AssetNameExchange],
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
        let address = self.wallet_h160();

        // The balances' time: the read describes the account no earlier than this.
        let sent = Timestamp::now();
        let token_balances = self
            .info_client
            .user_token_balances(address)
            .await
            .map_err(map_sdk_error)?;

        Ok(spot_balances(&token_balances.balances, sent)
            .filter(|balance| is_requested(assets, &balance.asset))
            .collect())
    }

    /// # Errors
    ///
    /// [`ApiError::InstrumentInvalid`] for an instrument in `instruments` that names no spot pair
    /// this client trades: not `BASE-QUOTE-SPOT`, not listed in `spotMeta`, or spelled otherwise
    /// than Hyperliquid spells it (see [Spot coins](self#spot-coins)). When the pairs held lack
    /// it and `spotMeta` cannot be read again, that read's error, such as
    /// [`ConnectivityError::Timeout`]: whether the pair is listed is then unknown.
    async fn fetch_open_orders(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
        self.check_instruments(instruments).await?;
        let address = self.wallet_h160();

        let open_orders = open_orders(&self.info_client, address).await?;
        let pairs = self
            .spot_coins
            .covering(open_orders.iter().map(|order| order.coin.as_str()))
            .await;

        let orders = spot_open_orders(&open_orders, &pairs, instruments, &self.carried)?;
        remember_open(&self.known_live, &orders);
        Ok(orders)
    }

    /// Reads the span with `userFillsByTime`, to its end within the call, so the read is always
    /// complete (`resume: None`). Hyperliquid keeps only each wallet's 10,000 most recent fills,
    /// so a span reaching further back is read only as far as those go, and
    /// [`held_since`](TradesRead::held_since) says where that is.
    ///
    /// # Errors
    ///
    /// [`ApiError::InstrumentInvalid`] for an instrument in `instruments` that names no spot pair
    /// this client trades: not `BASE-QUOTE-SPOT`, not listed in `spotMeta`, or spelled otherwise
    /// than Hyperliquid spells it (see [Spot coins](self#spot-coins)). When the pairs held lack
    /// it and `spotMeta` cannot be read again, that read's error, such as
    /// [`ConnectivityError::Timeout`]: whether the pair is listed is then unknown.
    async fn fetch_trades(
        &self,
        start: Timestamp,
        end: Timestamp,
        instruments: &[InstrumentNameExchange],
    ) -> Result<TradesRead<AssetNameExchange, InstrumentNameExchange>, UnindexedClientError> {
        self.check_instruments(instruments).await?;
        let Some((start_ms, end_ms)) = span_millis(start, end) else {
            return Ok(TradesRead::complete(Vec::new()));
        };
        let address = self.wallet_h160();

        let fills = user_fills_by_time(&self.info_client, address, start_ms, end_ms).await?;
        let held_since = super::common::held_since(&fills, start_ms);
        let pairs = self
            .spot_coins
            .covering(fills.iter().map(|fill| fill.coin.as_str()))
            .await;

        spot_trades(&fills, &pairs, start, end, instruments)
            .map(|trades| TradesRead::complete(trades).with_held_since(held_since))
    }
}

/// Looks each order up with `orderStatus` (weight 2), as
/// [`HyperliquidClient`](super::HyperliquidClient) does; see its implementation for how each
/// status is reported. An order on a spot coin missing from `spotMeta` even after it is read again
/// (see [Spot coins](self#spot-coins)) fails the call, since it cannot be told apart from an order
/// on the key's instrument.
///
/// The account stream runs the same lookup itself after a reconnect; see
/// [`account_stream`](ExecutionClient::account_stream).
impl OrderStatusClient for HyperliquidSpotClient {
    async fn fetch_ended_orders(
        &self,
        orders: &[UnindexedOrderKey],
    ) -> Result<Vec<UnindexedInactiveOrder>, UnindexedClientError> {
        let cids = orders.iter().map(|key| &key.cid);
        let found = &find_orders(&self.info_client, self.wallet_h160(), cids).await?;
        fetch_ended_by_key(orders, |key| async move {
            let found = found.get(&key.cid);
            let status = spot_status_of(&self.spot_coins, &self.carried, found, key).await?;
            Ok(lookup_of(status))
        })
        .await
    }

    /// One `orderStatus` (weight 2), which reports a live order as well as an ended one, read
    /// as [`fetch_ended_orders`](OrderStatusClient::fetch_ended_orders) reads it: one found
    /// `canceled` by cloid costs a listing of the open orders (weight 20) more and, when not
    /// listed, a second `orderStatus`.
    ///
    /// # Errors
    ///
    /// When the lookup fails, the order is on a spot coin missing from `spotMeta`, or
    /// Hyperliquid's record or open orders row of the order does not convert.
    async fn fetch_order_status(
        &self,
        key: &UnindexedOrderKey,
    ) -> Result<VenueOrderStatus, UnindexedClientError> {
        let found = find_orders(&self.info_client, self.wallet_h160(), [&key.cid]).await?;
        let found = found.get(&key.cid);
        spot_status_of(&self.spot_coins, &self.carried, found, key.clone())
            .await?
            .ok_or_else(|| unreadable_record(&key.cid))
    }
}

/// What the order `found` under `key`'s client order id says of it, on the spot pair its coin
/// names: see `status_from_found`.
///
/// # Errors
///
/// When the order is on a spot coin missing from `spotMeta`.
async fn spot_status_of(
    spot_coins: &SpotCoins,
    carried: &CarriedFills,
    found: Option<&FoundOrder>,
    key: UnindexedOrderKey,
) -> Result<Option<VenueOrderStatus>, UnindexedClientError> {
    let Some(found) = found else {
        return Ok(Some(VenueOrderStatus::Unknown));
    };
    let pairs = spot_coins.covering([found.coin()]).await;
    let instrument = spot_pair(&pairs, found.coin())?.map(spot_pair_to_instrument);
    Ok(status_from_found(key, found, instrument, carried))
}

/// Look the order under `key` up with one `orderStatus`, on the spot pair its coin names, for a
/// reconnect's check: only for an order the open orders have just been listed without, since the
/// record of one that rests may be of the order it replaced (see `find_orders`).
///
/// # Errors
///
/// When the lookup fails, or the order is on a spot coin missing from `spotMeta`.
async fn spot_order_lookup(
    info_client: Arc<InfoClient>,
    spot_coins: SpotCoins,
    carried: CarriedFills,
    address: ethers::types::H160,
    key: UnindexedOrderKey,
) -> Result<OrderLookup, UnindexedClientError> {
    let record = fetch_order_record(&info_client, address, &key.cid).await?;
    let found = record.map(FoundOrder::recorded);
    let status = spot_status_of(&spot_coins, &carried, found.as_ref(), key).await?;
    Ok(lookup_of(status))
}

/// The client order ids `frontendOpenOrders` (weight 20) lists on the spot `instruments`, for a
/// reconnect's check of the orders held as live. An order on a spot coin missing from `spotMeta` is
/// left out (see `listed_cids`).
///
/// # Errors
///
/// When the listing fails.
async fn spot_listed_cids(
    info_client: Arc<InfoClient>,
    spot_coins: SpotCoins,
    address: ethers::types::H160,
    instruments: Vec<InstrumentNameExchange>,
) -> Result<FnvHashSet<ClientOrderId>, UnindexedClientError> {
    let rows = open_orders(&info_client, address).await?;
    let pairs = spot_coins
        .covering(rows.iter().map(|row| row.coin.as_str()))
        .await;
    Ok(listed_cids(&rows, &instruments, |coin| {
        pairs.get(coin).map(spot_pair_to_instrument)
    }))
}

/// Convert the open-order rows on spot pairs, keeping those on `instruments` (every one when
/// empty). Rows on other markets are left out.
///
/// # Errors
///
/// When a row is on a spot coin missing from `pairs` (see [`spot_pair`]).
fn spot_open_orders(
    rows: &[OpenOrder],
    pairs: &SpotPairs,
    instruments: &[InstrumentNameExchange],
    carried: &CarriedFills,
) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
    let instrument_filter = InstrumentFilter::new(instruments);

    let mut orders = Vec::new();
    for order in rows {
        let Some(pair) = spot_pair(pairs, &order.coin)? else {
            continue;
        };
        let instrument = spot_pair_to_instrument(pair);
        if !instrument_filter.matches(&instrument) {
            continue;
        }
        orders.extend(
            open_order_to_order(order, ExchangeId::HyperliquidSpot, instrument).map(|mut open| {
                carry_into_open(&mut open, carried.get(order.oid));
                open
            }),
        );
    }
    Ok(orders)
}

/// Convert the fills on spot pairs within `start..=end`, keeping those on `instruments` (every one
/// when empty). Fills on other markets, and fills that do not parse, are left out.
///
/// # Errors
///
/// When a fill is on a spot coin missing from `pairs` (see [`spot_pair`]).
fn spot_trades(
    fills: &[UserFill],
    pairs: &SpotPairs,
    start: Timestamp,
    end: Timestamp,
    instruments: &[InstrumentNameExchange],
) -> Result<Vec<Trade<AssetNameExchange, InstrumentNameExchange>>, UnindexedClientError> {
    let instrument_filter = InstrumentFilter::new(instruments);

    let mut result = Vec::new();
    for fill in fills {
        let Some(pair) = spot_pair(pairs, &fill.coin)? else {
            continue;
        };
        let (base_asset, quote_asset) = (pair.base(), pair.quote());
        let instrument = spot_pair_to_instrument(pair);

        if !instrument_filter.matches(&instrument) {
            continue;
        }

        let Some(side) = parse_side(&fill.side) else {
            continue;
        };
        let Some(price) = parse_decimal(&fill.px, "px") else {
            continue;
        };
        let Some(quantity) = parse_decimal(&fill.sz, "sz") else {
            continue;
        };
        let fee = parse_decimal(&fill.fee, "fee").unwrap_or(Decimal::ZERO);

        let Some(time_exchange) = millis_to_timestamp(fill.time) else {
            warn!(time = fill.time, "Invalid fill timestamp, skipping");
            continue;
        };
        if !(start..=end).contains(&time_exchange) {
            continue;
        }

        // Prefer what the venue says the fee was charged in. The side-based rule below is
        // only a guess — spot buys usually pay in base and sells in quote, but a fee can be
        // charged in a third asset — and it is reachable only if `feeToken` is absent, which
        // has not been observed.
        let fee_asset = fill
            .fee_token
            .as_deref()
            .unwrap_or(if matches!(side, Side::Buy) {
                base_asset
            } else {
                quote_asset
            });

        result.push(Trade {
            id: TradeId(format_smolstr!("{}", fill.tid)),
            order_id: OrderId(format_smolstr!("{}", fill.oid)),
            instrument,
            strategy: StrategyId::unknown(),
            time_exchange,
            side,
            price,
            quantity,
            // `TradeInfo` carries no cumulative filled quantity; Hyperliquid reports order
            // state as its own `OrderUpdate` message.
            order_filled_quantity: None,
            fees: AssetFees {
                asset: AssetNameExchange::from(fee_asset),
                fees: fee,
                // Only set quote-equivalent when the fee is actually denominated in
                // the quote asset. The downstream indexer recomputes for base-asset fees.
                //
                // Case-insensitive, matching the stream path: `fee_asset` is now the venue's
                // own `feeToken` rather than a substring of `coin`, so it is no longer equal
                // to `quote_asset` byte-for-byte by construction.
                fees_quote: if fee_asset.eq_ignore_ascii_case(quote_asset) {
                    Some(fee)
                } else {
                    None
                },
            },
            // As on the stream, whose copy of a fill usually arrives first; see `TradeOrigin`.
            origin: TradeOrigin::Order,
            position_side: None,
            client_order_id: fill.cloid.as_deref().and_then(cloid_to_cid),
            time_source: TimeSource::Venue,
        });
    }

    Ok(result)
}

/// Convert SDK TradeInfo (fill) on `pair` to AccountEvent::Trade for spot.
fn fill_to_account_event(
    fill: &hyperliquid_rust_sdk::TradeInfo,
    pair: &SpotPair,
) -> Option<UnindexedAccountEvent> {
    let side = parse_side(&fill.side)?;
    let price = parse_decimal(&fill.px, "fill.px")?;
    let quantity = parse_decimal(&fill.sz, "fill.sz")?;
    let fee = parse_decimal(&fill.fee, "fill.fee").unwrap_or(Decimal::ZERO);
    let time_exchange = millis_to_timestamp(fill.time)?;

    let quote_asset = pair.quote();
    let instrument = spot_pair_to_instrument(pair);
    let order_id = OrderId(format_smolstr!("{}", fill.oid));

    // SDK's `TradeInfo` exposes `fee_token` directly, which is the asset the fee is
    // denominated in (typically base asset for buys, quote asset for sells).
    let fee_asset = fill.fee_token.as_str();

    let trade = Trade {
        id: TradeId(format_smolstr!("{}", fill.tid)),
        order_id,
        instrument,
        strategy: StrategyId::unknown(),
        time_exchange,
        side,
        price,
        quantity,
        // `TradeInfo` carries no cumulative filled quantity, so the order's state must be learned
        // from an `OrderUpdate` -- which Hyperliquid sends as its own message.
        order_filled_quantity: None,
        fees: AssetFees {
            asset: AssetNameExchange::from(fee_asset),
            fees: fee,
            // Only set quote-equivalent when the fee is actually denominated in
            // the quote asset. The downstream indexer recomputes for base-asset fees.
            fees_quote: if fee_asset.eq_ignore_ascii_case(quote_asset) {
                Some(fee)
            } else {
                None
            },
        },
        // The SDK's `TradeInfo` drops the fill's liquidation marker, so every fill is reported
        // as `Order`; see `TradeOrigin`.
        origin: TradeOrigin::Order,
        position_side: None,
        client_order_id: fill.cloid.as_deref().and_then(cloid_to_cid),
        time_source: TimeSource::Venue,
    };

    Some(AccountEvent::new(
        ExchangeId::HyperliquidSpot,
        AccountEventKind::Trade(trade),
    ))
}

/// Convert SDK OrderUpdate on `pair` to AccountEvent::OrderSnapshot for spot. For tests: the
/// stream converts whole messages.
#[cfg(test)]
fn order_update_to_account_event(
    update: &hyperliquid_rust_sdk::OrderUpdate,
    pair: &SpotPair,
) -> Option<UnindexedAccountEvent> {
    super::common::order_update_to_account_event(
        update,
        ExchangeId::HyperliquidSpot,
        spot_pair_to_instrument(pair),
    )
}

#[cfg(test)]
// Test code: panics on bad input are acceptable
#[allow(clippy::unwrap_used)]
mod tests {
    use super::super::spot_coins::test_spot_pairs;
    use crate::client::dedup::{dedup_key_from_event, is_duplicate};
    use jiff::SignedDuration;

    mod order_recovery {
        use super::super::super::common::info_tests::info_client_against;
        use super::super::super::order_recovery::tests::{
            CID, CLOID, amended_order_server, lookups_sent, record_json, row,
        };
        use super::super::super::spot_coins::TEST_SPOT_META;
        use super::*;
        use crate::order::state::InactiveOrderState;
        use wiremock::matchers::{body_string_contains, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        /// A server answering `spotMeta` with [`TEST_SPOT_META`] and every other info request
        /// with `body`, and the spot coins read from it.
        async fn serve(body: serde_json::Value) -> (MockServer, Arc<InfoClient>, SpotCoins) {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/info"))
                .and(body_string_contains("spotMeta"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_raw(TEST_SPOT_META, "application/json"),
                )
                .with_priority(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/info"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .with_priority(2)
                .mount(&server)
                .await;
            let client = Arc::new(info_client_against(server.uri()).await);
            let coins = SpotCoins::fetch(client.clone()).await.unwrap();
            (server, client, coins)
        }

        fn key() -> UnindexedOrderKey {
            OrderKey {
                exchange: ExchangeId::HyperliquidSpot,
                instrument: InstrumentNameExchange::new("HYPE-USDC-SPOT"),
                strategy: StrategyId::new("strategy"),
                cid: ClientOrderId::new(CID),
            }
        }

        fn order_status(coin: &str) -> serde_json::Value {
            serde_json::json!({
                "status": "order",
                "order": record_json(coin, "canceled", "0.01", Some(CLOID)),
            })
        }

        #[tokio::test]
        async fn a_spot_lookup_names_the_pair_from_spot_meta() {
            let (_server, client, coins) = serve(order_status("@107")).await;

            let lookup = spot_order_lookup(
                client,
                coins,
                CarriedFills::default(),
                ethers::types::H160::zero(),
                key(),
            )
            .await
            .unwrap();

            let OrderLookup::Ended(order) = lookup else {
                panic!("expected an ended order, got {lookup:?}");
            };
            assert_eq!(order.key, key());
            assert!(matches!(order.state, InactiveOrderState::Cancelled(_)));
        }

        /// One `orderStatus` answers a lookup without listing the open orders, unless it finds the
        /// order `canceled`; a record that does not convert is an error, never `Unknown`.
        #[tokio::test]
        async fn a_spot_order_status_is_one_order_status_request() {
            use super::super::super::common::info_tests::{exchange_client_against, test_wallet};
            use super::super::super::config::Network;

            for (status, live) in [("open", true), ("aStatusAddedLater", false)] {
                let (server, info_client, spot_coins) = serve(serde_json::json!({
                    "status": "order",
                    "order": record_json("@107", status, "0.01", Some(CLOID)),
                }))
                .await;
                let client = HyperliquidSpotClient {
                    config: HyperliquidConfig::new(test_wallet(), Network::Testnet),
                    spot_coins,
                    info_client,
                    exchange_client: Arc::new(
                        exchange_client_against(server.uri(), std::collections::HashMap::new())
                            .await,
                    ),
                    known_live: KnownLiveOrders::shared(ExchangeId::HyperliquidSpot),
                    carried: CarriedFills::default(),
                };

                let found = client.fetch_order_status(&key()).await;

                if live {
                    assert!(
                        matches!(&found, Ok(VenueOrderStatus::Live(order)) if order.key == key()),
                        "{found:?}"
                    );
                } else {
                    assert!(
                        matches!(found, Err(UnindexedClientError::Internal(_))),
                        "{found:?}"
                    );
                }
                let lookups = server
                    .received_requests()
                    .await
                    .unwrap()
                    .into_iter()
                    .filter(|request| !String::from_utf8_lossy(&request.body).contains("spotMeta"))
                    .count();
                assert_eq!(lookups, 1, "{status}");
            }
        }

        /// A spot client against `server`, whose records `carried` adds to.
        async fn spot_client(
            server: &MockServer,
            info_client: Arc<InfoClient>,
            spot_coins: SpotCoins,
            carried: CarriedFills,
        ) -> HyperliquidSpotClient {
            use super::super::super::common::info_tests::{exchange_client_against, test_wallet};
            use super::super::super::config::Network;
            HyperliquidSpotClient {
                config: HyperliquidConfig::new(test_wallet(), Network::Testnet),
                spot_coins,
                info_client,
                exchange_client: Arc::new(
                    exchange_client_against(server.uri(), std::collections::HashMap::new()).await,
                ),
                known_live: KnownLiveOrders::shared(ExchangeId::HyperliquidSpot),
                carried,
            }
        }

        /// The spot client declares Hyperliquid's amend support, which the engine reads to decide
        /// whether an amend is sent at all.
        #[tokio::test]
        async fn the_spot_client_declares_hyperliquid_amend_support() {
            let (server, info_client, spot_coins) = serve(serde_json::json!({})).await;
            let client =
                spot_client(&server, info_client, spot_coins, CarriedFills::default()).await;
            assert_eq!(client.amend_support(), HYPERLIQUID_AMEND);
        }

        /// A balance read returns only the tokens asked for, in any spelling, under
        /// Hyperliquid's own.
        #[tokio::test]
        async fn spot_balances_are_filtered_by_asset_ignoring_case() {
            let (server, info_client, spot_coins) = serve(serde_json::json!({"balances": [
                {"coin": "USDC", "token": 0, "total": "10.0", "hold": "0.0", "entryNtl": "0.0"},
                {"coin": "HYPE", "token": 150, "total": "2.0", "hold": "0.5", "entryNtl": "0.0"}
            ]}))
            .await;
            let client =
                spot_client(&server, info_client, spot_coins, CarriedFills::default()).await;

            let balances = client
                .fetch_balances(&[AssetNameExchange::new("hype")])
                .await
                .unwrap();
            let [hype] = balances.as_slice() else {
                panic!("expected one balance, got {balances:?}");
            };
            assert_eq!(hype.asset.name().as_str(), "HYPE");
            assert_eq!(hype.balance.free, dec!(1.5));

            assert_eq!(client.fetch_balances(&[]).await.unwrap().len(), 2);
        }

        /// Ended orders are read with `orderStatus`, with what a replacement carries added.
        #[tokio::test]
        async fn spot_ended_orders_are_looked_up_with_their_carried_fill() {
            let (server, info_client, spot_coins) = serve(order_status("@107")).await;
            Mock::given(body_string_contains("frontendOpenOrders"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
                .with_priority(1)
                .mount(&server)
                .await;
            let carried = CarriedFills::default();
            carried.carry(42, dec!(0.5));
            let client = spot_client(&server, info_client, spot_coins, carried).await;

            let ended = client.fetch_ended_orders(&[key()]).await.unwrap();

            let [order] = ended.as_slice() else {
                panic!("expected one ended order, got {ended:?}");
            };
            assert_eq!(order.key, key());
            assert_eq!(order.quantity, dec!(0.51));
        }

        /// An amended order is live under its new oid while it rests, though its record by cloid
        /// is the replaced order's, cancelled: found so by a status lookup, and left out of the
        /// ended orders.
        #[tokio::test]
        async fn a_spot_amended_order_is_looked_up_live_under_its_new_oid() {
            for ended_orders in [false, true] {
                let server = amended_order_server(
                    "@107",
                    serde_json::json!([row("@107", 43, Some(CLOID))]),
                    serde_json::json!({"status": "unknownOid"}),
                )
                .await;
                Mock::given(body_string_contains("spotMeta"))
                    .respond_with(
                        ResponseTemplate::new(200).set_body_raw(TEST_SPOT_META, "application/json"),
                    )
                    .mount(&server)
                    .await;
                let info_client = Arc::new(info_client_against(server.uri()).await);
                let coins = SpotCoins::fetch(info_client.clone()).await.unwrap();
                let client =
                    spot_client(&server, info_client, coins, CarriedFills::default()).await;

                if ended_orders {
                    assert_eq!(client.fetch_ended_orders(&[key()]).await.unwrap(), []);
                } else {
                    let status = client.fetch_order_status(&key()).await;
                    let Ok(VenueOrderStatus::Live(order)) = status else {
                        panic!("expected a live order, got {status:?}");
                    };
                    assert_eq!(order.key, key());
                    assert_eq!(order.state.id, VenueOrderId::Assigned(OrderId::new("43")));
                    assert_eq!(order.state.filled_quantity, dec!(0.006));
                }
                assert_eq!(
                    lookups_sent(&server).await,
                    ["orderStatus", "frontendOpenOrders"]
                );
            }
        }

        /// Open orders are listed with `frontendOpenOrders`, with what a replacement carries
        /// added.
        #[tokio::test]
        async fn spot_open_orders_are_listed_with_their_carried_fill() {
            let (server, info_client, spot_coins) = serve(serde_json::json!([
                {"coin": "@107", "side": "B", "limitPx": "25.5", "sz": "2", "oid": 2,
                 "timestamp": 1714100000000u64}
            ]))
            .await;
            let carried = CarriedFills::default();
            carried.carry(2, dec!(0.5));
            let client = spot_client(&server, info_client, spot_coins, carried).await;

            let orders = client.fetch_open_orders(&[]).await.unwrap();

            let [order] = orders.as_slice() else {
                panic!("expected one open order, got {orders:?}");
            };
            assert_eq!(order.key.instrument.as_ref(), "HYPE-USDC-SPOT");
            assert_eq!(order.quantity, dec!(2.5));
            assert_eq!(order.state.filled_quantity, dec!(0.5));
        }

        #[tokio::test]
        async fn a_spot_lookup_of_a_perp_order_is_unknown() {
            let (_server, client, coins) = serve(order_status("BTC")).await;

            let lookup = spot_order_lookup(
                client,
                coins,
                CarriedFills::default(),
                ethers::types::H160::zero(),
                key(),
            )
            .await
            .unwrap();

            assert!(matches!(lookup, OrderLookup::Unknown));
        }

        #[tokio::test]
        async fn a_spot_lookup_fails_on_a_coin_missing_from_spot_meta() {
            let (_server, client, coins) = serve(order_status("@999")).await;

            let lookup = spot_order_lookup(
                client,
                coins,
                CarriedFills::default(),
                ethers::types::H160::zero(),
                key(),
            )
            .await;

            assert!(lookup.is_err());
        }

        #[tokio::test]
        async fn a_spot_listing_names_only_the_orders_on_the_pairs_asked_about() {
            let rows = serde_json::json!([
                row("@107", 1, Some(CLOID)),
                row("@207", 2, None),
                row("BTC", 3, None),
            ]);
            let (_server, client, coins) = serve(rows).await;

            let listed = spot_listed_cids(
                client,
                coins,
                ethers::types::H160::zero(),
                vec![InstrumentNameExchange::new("HYPE-USDC-SPOT")],
            )
            .await
            .unwrap();

            assert_eq!(
                listed.into_iter().collect::<Vec<_>>(),
                [ClientOrderId::new(CID)]
            );
        }

        #[tokio::test]
        async fn a_spot_listing_leaves_out_a_coin_missing_from_spot_meta() {
            let rows = serde_json::json!([row("@999", 1, None), row("@107", 2, Some(CLOID))]);
            let (_server, client, coins) = serve(rows).await;

            let listed = spot_listed_cids(
                client,
                coins,
                ethers::types::H160::zero(),
                vec![InstrumentNameExchange::new("HYPE-USDC-SPOT")],
            )
            .await
            .unwrap();

            assert_eq!(
                listed.into_iter().collect::<Vec<_>>(),
                [ClientOrderId::new(CID)]
            );
        }
    }

    mod open_order {
        use super::super::super::common::info_tests::{
            exchange_client_against, info_client_against, test_wallet,
        };
        use super::super::super::config::Network;
        use super::super::super::spot_coins::TEST_SPOT_META;
        use super::*;
        use crate::error::{ApiError, OrderField, PrecisionLimit, PrecisionViolation};
        use crate::order::{
            OrderEvent, TimeInForce, request::RequestOpen, state::InactiveOrderState,
        };
        use std::collections::HashMap;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        /// A spot client on [`TEST_SPOT_META`]'s pairs whose exchange endpoint rests every order.
        async fn resting_client() -> (MockServer, HyperliquidSpotClient) {
            client_responding(serde_json::json!({
                "status": "ok",
                "response": {"type": "order", "data": {"statuses": [{"resting": {"oid": 77}}]}},
            }))
            .await
        }

        /// A spot client on [`TEST_SPOT_META`]'s pairs whose exchange endpoint answers every
        /// request with `body`.
        async fn client_responding(body: serde_json::Value) -> (MockServer, HyperliquidSpotClient) {
            client_with(ResponseTemplate::new(200).set_body_json(body)).await
        }

        /// [`client_responding`], with the exchange endpoint giving `response`.
        async fn client_with(response: ResponseTemplate) -> (MockServer, HyperliquidSpotClient) {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/info"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_raw(TEST_SPOT_META, "application/json"),
                )
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/exchange"))
                .respond_with(response)
                .mount(&server)
                .await;
            let info_client = Arc::new(info_client_against(server.uri()).await);
            let client = HyperliquidSpotClient {
                config: HyperliquidConfig::new(test_wallet(), Network::Testnet),
                spot_coins: SpotCoins::fetch(info_client.clone()).await.unwrap(),
                info_client,
                exchange_client: Arc::new(
                    exchange_client_against(
                        server.uri(),
                        HashMap::from([("HYPE/USDC".to_owned(), 10_107)]),
                    )
                    .await,
                ),
                known_live: KnownLiveOrders::shared(ExchangeId::HyperliquidSpot),
                carried: CarriedFills::default(),
            };
            (server, client)
        }

        /// Balances are stamped no later than the request that read them was sent, never when
        /// the answer arrives, by both reads.
        #[tokio::test]
        async fn balances_are_stamped_before_their_reads_were_sent() {
            use wiremock::matchers::body_partial_json;
            const ANSWER_DELAY: std::time::Duration = std::time::Duration::from_millis(200);
            let (server, client) = resting_client().await;
            for (request, answer) in [
                (
                    serde_json::json!({"type": "spotClearinghouseState"}),
                    serde_json::json!({"balances": [
                        {"coin": "USDC", "token": 0, "total": "10", "hold": "0", "entryNtl": "0"}
                    ]}),
                ),
                (
                    serde_json::json!({"type": "frontendOpenOrders"}),
                    serde_json::json!([]),
                ),
            ] {
                Mock::given(method("POST"))
                    .and(path("/info"))
                    .and(body_partial_json(request))
                    .respond_with(
                        ResponseTemplate::new(200)
                            .set_body_json(answer)
                            .set_delay(ANSWER_DELAY),
                    )
                    .with_priority(1)
                    .mount(&server)
                    .await;
            }

            let before = Timestamp::now();
            let fetched = client.fetch_balances(&[]).await.unwrap();
            let between = Timestamp::now();
            let snapshot = client.account_snapshot(&[], &[]).await.unwrap();
            let after = Timestamp::now();

            assert_eq!((fetched.len(), snapshot.balances.len()), (1, 1));
            // Each read's balances against the span its requests were sent in.
            for (balances, from, to) in [
                (&fetched, before, between),
                (&snapshot.balances, between, after),
            ] {
                for balance in balances {
                    assert!(
                        from <= balance.time_exchange && balance.time_exchange + ANSWER_DELAY <= to,
                        "{balance:?} not within {from} ..= {to} - {ANSWER_DELAY:?}"
                    );
                }
            }
        }

        /// An account snapshot reports the balances of the assets asked for, matched ignoring
        /// ASCII case, and every balance for an empty list, as `fetch_balances` does.
        #[tokio::test]
        async fn account_snapshot_balances_are_filtered_by_asset_ignoring_case() {
            use wiremock::matchers::body_partial_json;
            let (server, client) = resting_client().await;
            for (request, answer) in [
                (
                    serde_json::json!({"type": "spotClearinghouseState"}),
                    serde_json::json!({"balances": [
                        {"coin": "USDC", "token": 0, "total": "10", "hold": "0", "entryNtl": "0"},
                        {"coin": "HYPE", "token": 150, "total": "2", "hold": "0", "entryNtl": "0"}
                    ]}),
                ),
                (
                    serde_json::json!({"type": "frontendOpenOrders"}),
                    serde_json::json!([]),
                ),
            ] {
                Mock::given(method("POST"))
                    .and(path("/info"))
                    .and(body_partial_json(request))
                    .respond_with(ResponseTemplate::new(200).set_body_json(answer))
                    .with_priority(1)
                    .mount(&server)
                    .await;
            }

            for (requested, expected) in [
                (vec!["usdc"], vec!["USDC"]),
                (vec!["eth"], vec![]),
                (vec![], vec!["USDC", "HYPE"]),
            ] {
                let requested: Vec<AssetNameExchange> =
                    requested.into_iter().map(AssetNameExchange::new).collect();
                let snapshot = client.account_snapshot(&requested, &[]).await.unwrap();
                let names: Vec<&str> = snapshot
                    .balances
                    .iter()
                    .map(|balance| balance.asset.name().as_str())
                    .collect();
                assert_eq!(names, expected, "{requested:?}");
            }
        }

        /// A spot order refused for want of balance is a balance shortfall, as on other venues;
        /// any other refusal stays a rejection. Hyperliquid names no asset. The refusal is read
        /// both as an order's status and as the error of the whole response.
        #[tokio::test]
        async fn a_spot_order_refused_for_balance_is_balance_insufficient() {
            const BALANCE: &str = "Order has insufficient spot balance to trade";
            const MINIMUM: &str = "Order must have minimum value of 10 USDC.";
            for (body, expected) in [
                (
                    serde_json::json!({
                        "status": "ok",
                        "response": {"type": "order", "data": {"statuses": [{"error": BALANCE}]}},
                    }),
                    ApiError::BalanceInsufficient(None, BALANCE.to_owned()),
                ),
                (
                    serde_json::json!({"status": "err", "response": BALANCE}),
                    ApiError::BalanceInsufficient(None, BALANCE.to_owned()),
                ),
                (
                    serde_json::json!({
                        "status": "ok",
                        "response": {"type": "order", "data": {"statuses": [{"error": MINIMUM}]}},
                    }),
                    ApiError::OrderRejected(MINIMUM.to_owned()),
                ),
            ] {
                let (_server, client) = client_responding(body.clone()).await;
                let order = place_hype(&client, dec!(10), dec!(1)).await;
                let OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                    reported,
                ))) = &order.state
                else {
                    panic!("{body}: expected a rejection, got {:?}", order.state);
                };
                assert_eq!(reported, &expected, "{body}");
            }
        }

        /// An `ok` answer that does not say what became of the order leaves its outcome unknown,
        /// so the engine looks it up rather than ending it.
        #[tokio::test]
        async fn a_spot_order_answered_without_its_status_has_an_unknown_outcome() {
            for body in [
                serde_json::json!({"status": "ok", "response": {"type": "order"}}),
                serde_json::json!({
                    "status": "ok",
                    "response": {"type": "order", "data": {"statuses": ["success"]}},
                }),
            ] {
                let (_server, client) = client_responding(body.clone()).await;
                let order = place_hype(&client, dec!(10), dec!(1)).await;
                assert!(
                    matches!(
                        order.state,
                        OrderState::Inactive(InactiveOrderState::OpenFailed(
                            OrderError::Connectivity(_)
                        ))
                    ),
                    "{body}: {:?}",
                    order.state
                );
            }
        }

        /// A 5xx may have reached the venue, so its outcome is unknown; a 4xx turned the
        /// request away, so it is refused.
        #[tokio::test]
        async fn a_spot_order_failing_after_the_send_is_unknown_unless_turned_away() {
            let (_server, client) = client_with(ResponseTemplate::new(502)).await;
            let order = place_hype(&client, dec!(10), dec!(1)).await;
            assert!(order.state.is_outcome_unknown(), "{:?}", order.state);

            let (_server, client) =
                client_with(ResponseTemplate::new(422).set_body_string("bad request")).await;
            let order = place_hype(&client, dec!(10), dec!(1)).await;
            assert!(
                matches!(
                    order.state,
                    OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                        ApiError::OrderRejected(_)
                    )))
                ),
                "{:?}",
                order.state
            );
        }

        /// Hyperliquid answers a placement that filled in part `filled`, with the part that
        /// filled. A `Gtc` order rests the rest, so it is open with that part filled; an `Ioc`
        /// order cancelled the rest. Only an order of the size that filled is fully filled.
        #[tokio::test]
        async fn a_spot_placement_filled_in_part_is_open_or_cancelled_by_its_time_in_force() {
            let (_server, client) = client_responding(serde_json::json!({
                "status": "ok",
                "response": {"type": "order", "data": {"statuses": [
                    {"filled": {"totalSz": "0.8", "avgPx": "10.0", "oid": 88}}
                ]}},
            }))
            .await;
            let gtc = TimeInForce::GoodUntilCancelled { post_only: false };
            let place = |tif, quantity| {
                place_with(
                    &client,
                    "HYPE-USDC-SPOT",
                    OrderKind::Limit,
                    tif,
                    dec!(10),
                    quantity,
                )
            };

            let rested = place(gtc, dec!(2)).await;
            assert!(
                matches!(
                    &rested.state,
                    OrderState::Active(crate::order::state::ActiveOrderState::Open(open))
                        if open.filled_quantity == dec!(0.8)
                ),
                "{:?}",
                rested.state
            );

            let cancelled = place(TimeInForce::ImmediateOrCancel, dec!(2)).await;
            assert!(
                matches!(
                    &cancelled.state,
                    OrderState::Inactive(InactiveOrderState::Cancelled(cancelled))
                        if cancelled.filled_quantity == Some(dec!(0.8))
                ),
                "{:?}",
                cancelled.state
            );

            // An order of 0.8 at 10 is under the $10 minimum and refused unsent, so the whole
            // fill is of an order of 1.
            let (_server, client) = client_responding(serde_json::json!({
                "status": "ok",
                "response": {"type": "order", "data": {"statuses": [
                    {"filled": {"totalSz": "1", "avgPx": "10.0", "oid": 88}}
                ]}},
            }))
            .await;
            let filled = place_with(
                &client,
                "HYPE-USDC-SPOT",
                OrderKind::Limit,
                gtc,
                dec!(10),
                dec!(1),
            )
            .await;
            assert!(
                matches!(
                    filled.state,
                    OrderState::Inactive(InactiveOrderState::FullyFilled(_))
                ),
                "{:?}",
                filled.state
            );
        }

        async fn place_hype(
            client: &HyperliquidSpotClient,
            price: Decimal,
            quantity: Decimal,
        ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
            place(client, "HYPE-USDC-SPOT", price, quantity).await
        }

        async fn place(
            client: &HyperliquidSpotClient,
            instrument: &str,
            price: Decimal,
            quantity: Decimal,
        ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
            let gtc = TimeInForce::GoodUntilCancelled { post_only: false };
            place_with(client, instrument, OrderKind::Limit, gtc, price, quantity).await
        }

        async fn place_with(
            client: &HyperliquidSpotClient,
            instrument: &str,
            kind: OrderKind,
            time_in_force: TimeInForce,
            price: Decimal,
            quantity: Decimal,
        ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
            let instrument = InstrumentNameExchange::new(instrument);
            client
                .open_order(OrderEvent {
                    key: OrderKey {
                        exchange: ExchangeId::HyperliquidSpot,
                        instrument: &instrument,
                        strategy: StrategyId::new("strategy"),
                        cid: ClientOrderId::uuid(),
                    },
                    state: RequestOpen::new(Side::Buy, Some(price), quantity, kind, time_in_force),
                })
                .await
        }

        /// The orders the server was sent, as the SDK wrote them.
        async fn sent_orders(server: &MockServer) -> Vec<serde_json::Value> {
            server
                .received_requests()
                .await
                .unwrap_or_default()
                .into_iter()
                .filter(|request| request.url.path() == "/exchange")
                .map(|request| {
                    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                    body["action"]["orders"][0].clone()
                })
                .collect()
        }

        #[tokio::test]
        async fn every_margin_effect_is_refused_without_sending() {
            use crate::margin::MarginEffect;

            let (server, client) = resting_client().await;
            let instrument = InstrumentNameExchange::new("HYPE-USDC-SPOT");

            for effect in [
                MarginEffect::NoSideEffect,
                MarginEffect::Borrow,
                MarginEffect::Repay,
            ] {
                let order = client
                    .open_order(OrderEvent {
                        key: OrderKey {
                            exchange: ExchangeId::HyperliquidSpot,
                            instrument: &instrument,
                            strategy: StrategyId::new("strategy"),
                            cid: ClientOrderId::uuid(),
                        },
                        state: RequestOpen::new(
                            Side::Buy,
                            Some(dec!(10)),
                            dec!(2),
                            OrderKind::Limit,
                            TimeInForce::GoodUntilCancelled { post_only: false },
                        )
                        .with_margin_effect(effect),
                    })
                    .await;

                assert!(
                    matches!(
                        order.state,
                        OrderState::Inactive(InactiveOrderState::OpenFailed(
                            OrderError::UnsupportedMarginEffect(refused)
                        )) if refused == effect
                    ),
                    "{order:?}"
                );
            }
            assert!(sent_orders(&server).await.is_empty());
        }

        #[tokio::test]
        async fn another_venues_options_are_refused_without_sending() {
            use crate::order::venue_options::ibkr_adaptive;

            let (server, client) = resting_client().await;
            let instrument = InstrumentNameExchange::new("HYPE-USDC-SPOT");
            let order = client
                .open_order(OrderEvent {
                    key: OrderKey {
                        exchange: ExchangeId::HyperliquidSpot,
                        instrument: &instrument,
                        strategy: StrategyId::new("strategy"),
                        cid: ClientOrderId::uuid(),
                    },
                    state: RequestOpen::new(
                        Side::Buy,
                        Some(dec!(10)),
                        dec!(2),
                        OrderKind::Limit,
                        TimeInForce::GoodUntilCancelled { post_only: false },
                    )
                    .with_venue_options(ibkr_adaptive()),
                })
                .await;

            assert!(
                matches!(
                    &order.state,
                    OrderState::Inactive(InactiveOrderState::OpenFailed(
                        OrderError::UnsupportedVenueOptions(refused)
                    )) if *refused == ibkr_adaptive()
                ),
                "{order:?}"
            );
            assert!(sent_orders(&server).await.is_empty());
        }

        #[tokio::test]
        async fn a_spot_pairs_precision_is_its_base_tokens() {
            let (_server, client) = resting_client().await;

            assert_eq!(
                client
                    .order_precision(&InstrumentNameExchange::new("HYPE-USDC-SPOT"))
                    .await,
                Some(OrderPrecision::spot(2))
            );
            assert_eq!(
                client
                    .order_precision(&InstrumentNameExchange::new("PURR-USDC-SPOT"))
                    .await,
                Some(OrderPrecision::spot(0))
            );
            assert_eq!(
                client
                    .order_precision(&InstrumentNameExchange::new("BTC-USDC-PERP"))
                    .await,
                None
            );
        }

        #[tokio::test]
        async fn a_spot_order_spelling_the_pair_differently_is_refused_unsent() {
            let (server, client) = resting_client().await;

            // Hyperliquid spells the pair HYPE/USDC, and reports its orders under HYPE-USDC-SPOT.
            for instrument in ["hype-usdc-SPOT", "Hype-USDC-SPOT"] {
                let order = place(&client, instrument, dec!(25), dec!(1)).await;
                assert_eq!(
                    order.state,
                    OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                        ApiError::InstrumentInvalid(
                            InstrumentNameExchange::new(instrument),
                            "Hyperliquid spells this spot pair HYPE/USDC, and reports its orders \
                             under HYPE-USDC-SPOT; name the instrument that way"
                                .to_owned(),
                        )
                    )))
                );
                assert_eq!(
                    client
                        .order_precision(&InstrumentNameExchange::new(instrument))
                        .await,
                    None
                );
            }
            assert_eq!(sent_orders(&server).await, Vec::<serde_json::Value>::new());
        }

        #[tokio::test]
        async fn a_spot_order_on_an_unlisted_pair_is_refused_unsent() {
            let (server, client) = resting_client().await;

            let order = place(&client, "HYPE-PURR-SPOT", dec!(25), dec!(1)).await;
            assert_eq!(
                order.state,
                OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                    ApiError::InstrumentInvalid(
                        InstrumentNameExchange::new("HYPE-PURR-SPOT"),
                        "Hyperliquid's spotMeta lists no spot pair HYPE/PURR".to_owned(),
                    )
                )))
            );
            assert_eq!(sent_orders(&server).await, Vec::<serde_json::Value>::new());
        }

        /// [`resting_client`], whose reads of `spotMeta` after the one at creation get `later`.
        async fn client_reading_spot_meta_again(
            later: ResponseTemplate,
        ) -> (MockServer, HyperliquidSpotClient) {
            use wiremock::matchers::body_string_contains;
            let (server, client) = resting_client().await;
            Mock::given(method("POST"))
                .and(path("/info"))
                .and(body_string_contains("spotMeta"))
                .respond_with(later)
                .with_priority(1)
                .mount(&server)
                .await;
            (server, client)
        }

        /// Answer the account reads with an account holding nothing.
        async fn serve_empty_account(server: &MockServer) {
            use wiremock::matchers::body_partial_json;
            for (kind, answer) in [
                (
                    "spotClearinghouseState",
                    serde_json::json!({"balances": []}),
                ),
                ("frontendOpenOrders", serde_json::json!([])),
                ("userFillsByTime", serde_json::json!([])),
            ] {
                Mock::given(method("POST"))
                    .and(path("/info"))
                    .and(body_partial_json(serde_json::json!({"type": kind})))
                    .respond_with(ResponseTemplate::new(200).set_body_json(answer))
                    .with_priority(1)
                    .mount(server)
                    .await;
            }
        }

        /// The requests that read the account, rather than `spotMeta`.
        async fn account_reads(server: &MockServer) -> usize {
            server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .filter(|request| {
                    request.url.path() == "/info"
                        && !String::from_utf8_lossy(&request.body).contains("spotMeta")
                })
                .count()
        }

        /// Each read that takes `instruments`, by name, with what it returned.
        async fn each_read(
            client: &HyperliquidSpotClient,
            instruments: &[&str],
        ) -> [(&'static str, Result<(), UnindexedClientError>); 3] {
            let instruments: Vec<_> = instruments
                .iter()
                .map(|name| InstrumentNameExchange::new(*name))
                .collect();
            let end = Timestamp::now();
            let start = end - SignedDuration::from_hours(1);
            [
                (
                    "account_snapshot",
                    client.account_snapshot(&[], &instruments).await.map(drop),
                ),
                (
                    "fetch_open_orders",
                    client.fetch_open_orders(&instruments).await.map(drop),
                ),
                (
                    "fetch_trades",
                    client
                        .fetch_trades(start, end, &instruments)
                        .await
                        .map(drop),
                ),
            ]
        }

        /// A name that is not a spot pair's, names no listed pair, or spells a listed pair's
        /// tokens otherwise than Hyperliquid fails each read before it reads the account, even
        /// after a name that passes: a snapshot would otherwise list it with no open orders,
        /// complete, without having looked.
        #[tokio::test]
        async fn reads_refuse_an_instrument_naming_no_spot_pair_before_reading() {
            let (server, client) = resting_client().await;
            serve_empty_account(&server).await;

            for (instrument, reason) in [
                (
                    "HYPE-PURR-SPOT",
                    "Hyperliquid's spotMeta lists no spot pair HYPE/PURR",
                ),
                (
                    "hype-usdc-SPOT",
                    "Hyperliquid spells this spot pair HYPE/USDC, and reports its orders under \
                     HYPE-USDC-SPOT; name the instrument that way",
                ),
                (
                    "HYPE-USDC",
                    "HYPE-USDC is not a Hyperliquid spot pair: expected BASE-QUOTE-SPOT, such as \
                     HYPE-USDC-SPOT",
                ),
            ] {
                for (read, result) in each_read(&client, &["HYPE-USDC-SPOT", instrument]).await {
                    assert_eq!(
                        result,
                        Err(UnindexedClientError::Api(ApiError::InstrumentInvalid(
                            InstrumentNameExchange::new(instrument),
                            reason.to_owned(),
                        ))),
                        "{read} {instrument}"
                    );
                }
            }
            // Checked even over an empty span (ending before it starts), which reads nothing.
            let start = Timestamp::now();
            let end = start - SignedDuration::from_hours(1);
            let instrument = InstrumentNameExchange::new("HYPE-PURR-SPOT");
            assert!(
                matches!(
                    client.fetch_trades(start, end, std::slice::from_ref(&instrument)).await,
                    Err(UnindexedClientError::Api(ApiError::InstrumentInvalid(name, _)))
                        if name == instrument
                ),
                "an empty span skipped the check"
            );
            assert_eq!(account_reads(&server).await, 0);
        }

        #[tokio::test]
        async fn reads_take_listed_pairs_and_a_snapshot_lists_each_complete() {
            let (server, client) = resting_client().await;
            serve_empty_account(&server).await;
            let instruments = ["HYPE-USDC-SPOT", "PURR-USDC-SPOT"];

            for (read, result) in each_read(&client, &instruments).await {
                assert_eq!(result, Ok(()), "{read}");
            }
            let requested = instruments.map(InstrumentNameExchange::new);
            let snapshot = client.account_snapshot(&[], &requested).await.unwrap();
            let mut listed: Vec<_> = snapshot
                .instruments
                .iter()
                .map(|entry| {
                    (
                        entry.instrument.as_ref(),
                        entry.orders.len(),
                        entry.orders_complete,
                    )
                })
                .collect();
            listed.sort();
            assert_eq!(
                listed,
                [("HYPE-USDC-SPOT", 0, true), ("PURR-USDC-SPOT", 0, true)]
            );
        }

        #[tokio::test]
        async fn reads_take_a_pair_listed_since_the_client_was_created() {
            let (server, client) =
                client_reading_spot_meta_again(ResponseTemplate::new(200).set_body_raw(
                    super::super::super::spot_coins::spot_meta_with_new_pair(),
                    "application/json",
                ))
                .await;
            serve_empty_account(&server).await;

            for (read, result) in each_read(&client, &["HYPE-PURR-SPOT"]).await {
                assert_eq!(result, Ok(()), "{read}");
            }
        }

        /// A pair the client holds no record of may have been listed since it read `spotMeta`,
        /// so when `spotMeta` cannot be read again, whether the pair is listed is unknown: each
        /// read fails with the connectivity error, and an order is not sent, rather than either
        /// refusing the name. A pair held still passes.
        #[tokio::test]
        async fn a_pair_unchecked_for_want_of_spot_meta_fails_with_the_reads_error() {
            let (server, client) = client_reading_spot_meta_again(ResponseTemplate::new(503)).await;
            serve_empty_account(&server).await;

            for (read, result) in each_read(&client, &["HYPE-PURR-SPOT"]).await {
                assert!(
                    matches!(&result, Err(UnindexedClientError::Connectivity(_))),
                    "{read}: {result:?}"
                );
            }
            let order = place(&client, "HYPE-PURR-SPOT", dec!(25), dec!(1)).await;
            assert!(
                matches!(
                    &order.state,
                    OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::NotPlaced(
                        NotPlacedReason::NotSent(_)
                    )))
                ),
                "{:?}",
                order.state
            );
            for (read, result) in each_read(&client, &["HYPE-USDC-SPOT"]).await {
                assert_eq!(result, Ok(()), "{read}");
            }
            assert_eq!(sent_orders(&server).await, Vec::<serde_json::Value>::new());
        }

        /// A `spotMeta` that no longer parses is no connectivity fault: the reads fail with it,
        /// and an order on a pair it was needed for is refused, saying why.
        #[tokio::test]
        async fn a_pair_unchecked_for_a_spot_meta_that_does_not_parse_is_refused_with_it() {
            let (server, client) = client_reading_spot_meta_again(
                ResponseTemplate::new(200).set_body_raw("not json", "application/json"),
            )
            .await;
            serve_empty_account(&server).await;

            for (read, result) in each_read(&client, &["HYPE-PURR-SPOT"]).await {
                assert!(
                    matches!(&result, Err(UnindexedClientError::Internal(msg)) if msg.contains("spotMeta")),
                    "{read}: {result:?}"
                );
            }
            let order = place(&client, "HYPE-PURR-SPOT", dec!(25), dec!(1)).await;
            assert!(
                matches!(
                    &order.state,
                    OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                        ApiError::InstrumentInvalid(instrument, reason)
                    ))) if instrument.as_ref() == "HYPE-PURR-SPOT" && reason.starts_with(
                        "Hyperliquid's spotMeta could not be read again to look for the spot \
                         pair HYPE/PURR: "
                    )
                ),
                "{:?}",
                order.state
            );
            assert_eq!(sent_orders(&server).await, Vec::<serde_json::Value>::new());
        }

        /// A rate limit on the read of `spotMeta` is that read's own error, and stays transient:
        /// the reads fail with it, and an order on a pair it was needed for is rejected with it,
        /// unsent, rather than the name refused.
        #[tokio::test]
        async fn a_pair_unchecked_for_a_rate_limited_spot_meta_fails_with_the_rate_limit() {
            let (server, client) = client_reading_spot_meta_again(ResponseTemplate::new(429)).await;
            serve_empty_account(&server).await;
            let rate_limited = ApiError::rate_limited(None);

            for (read, result) in each_read(&client, &["HYPE-PURR-SPOT"]).await {
                assert_eq!(
                    result,
                    Err(UnindexedClientError::Api(rate_limited.clone())),
                    "{read}"
                );
            }
            let order = place(&client, "HYPE-PURR-SPOT", dec!(25), dec!(1)).await;
            assert_eq!(
                order.state,
                OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                    rate_limited
                )))
            );
            assert_eq!(sent_orders(&server).await, Vec::<serde_json::Value>::new());
        }

        #[tokio::test]
        async fn a_spot_order_breaking_the_precision_rules_is_refused_unsent() {
            let (server, client) = resting_client().await;

            // HYPE's szDecimals is 2, so a size has at most 2 decimal places and a price 6.
            for (price, quantity, violation) in [
                (
                    dec!(25),
                    dec!(1.234),
                    PrecisionViolation {
                        field: OrderField::Quantity,
                        value: dec!(1.234),
                        limit: PrecisionLimit::DecimalPlaces { max: 2 },
                    },
                ),
                (
                    dec!(25.1234567),
                    dec!(1),
                    PrecisionViolation {
                        field: OrderField::Price,
                        value: dec!(25.1234567),
                        limit: PrecisionLimit::DecimalPlaces { max: 6 },
                    },
                ),
            ] {
                let order = place_hype(&client, price, quantity).await;
                assert_eq!(
                    order.state,
                    OrderState::Inactive(InactiveOrderState::OpenFailed(
                        OrderError::InvalidPrecision(violation)
                    ))
                );
            }
            assert_eq!(sent_orders(&server).await, Vec::<serde_json::Value>::new());
        }

        /// A spot order whose time in force Hyperliquid cannot honour for its kind is refused
        /// unsent; one it honours goes out in its spelling, or with none on a trigger order.
        #[tokio::test]
        async fn a_spot_order_goes_out_only_with_a_time_in_force_hyperliquid_honours() {
            let (server, client) = resting_client().await;
            let trigger_price = dec!(24);

            for (kind, tif) in [
                (OrderKind::Limit, TimeInForce::FillOrKill),
                (
                    OrderKind::Stop { trigger_price },
                    TimeInForce::GoodUntilCancelled { post_only: true },
                ),
                (
                    OrderKind::StopLimit { trigger_price },
                    TimeInForce::ImmediateOrCancel,
                ),
            ] {
                let order =
                    place_with(&client, "HYPE-USDC-SPOT", kind, tif, dec!(25), dec!(1)).await;
                assert!(
                    matches!(
                        order.state,
                        OrderState::Inactive(InactiveOrderState::OpenFailed(
                            OrderError::UnsupportedTimeInForce { time_in_force, .. }
                        )) if time_in_force == tif
                    ),
                    "{kind} {tif:?}: {:?}",
                    order.state
                );
            }
            assert_eq!(sent_orders(&server).await, Vec::<serde_json::Value>::new());

            for (kind, tif) in [
                (
                    OrderKind::Limit,
                    TimeInForce::GoodUntilCancelled { post_only: true },
                ),
                (
                    OrderKind::Stop { trigger_price },
                    TimeInForce::ImmediateOrCancel,
                ),
            ] {
                let order =
                    place_with(&client, "HYPE-USDC-SPOT", kind, tif, dec!(25), dec!(1)).await;
                assert!(
                    matches!(order.state, OrderState::Active(_)),
                    "{kind} {tif:?}: {:?}",
                    order.state
                );
            }
            let sent: Vec<_> = sent_orders(&server)
                .await
                .into_iter()
                .map(|order| order["t"].clone())
                .collect();
            assert_eq!(
                sent,
                [
                    serde_json::json!({"limit": {"tif": "Alo"}}),
                    serde_json::json!({
                        "trigger": {"isMarket": true, "triggerPx": "24", "tpsl": "sl"}
                    }),
                ]
            );
        }

        #[tokio::test]
        async fn a_valid_spot_order_is_sent_unchanged() {
            let (server, client) = resting_client().await;

            let order = place_hype(&client, dec!(25.123), dec!(1.25)).await;
            assert!(
                matches!(order.state, OrderState::Active(_)),
                "{:?}",
                order.state
            );

            let sent = sent_orders(&server).await;
            assert_eq!(sent.len(), 1);
            assert_eq!(
                (&sent[0]["p"], &sent[0]["s"]),
                (&serde_json::json!("25.123"), &serde_json::json!("1.25"))
            );
        }

        /// A spot amend goes out as a modify of the order's oid, and the answer moves the order
        /// the client tracks to its new oid; a refused new order ends it.
        #[tokio::test]
        async fn a_spot_amend_is_sent_as_a_modify_and_its_answer_recorded() {
            let hype = InstrumentNameExchange::new("HYPE-USDC-SPOT");
            let amend = || {
                crate::client::hyperliquid::amend::tests::amend_request(
                    ExchangeId::HyperliquidSpot,
                    &hype,
                    dec!(20),
                    dec!(1),
                )
            };
            let modify_answer = |status: serde_json::Value| {
                serde_json::json!({
                    "status": "ok",
                    "response": {"type": "order", "data": {"statuses": [status]}},
                })
            };

            let (server, client) =
                client_responding(modify_answer(serde_json::json!({"resting": {"oid": 8002}})))
                    .await;
            let answer = client.amend_order(amend()).await;
            let amended = answer.state.unwrap();
            assert_eq!(
                amended.open.id,
                VenueOrderId::Assigned(OrderId::new("8002"))
            );
            assert_eq!(
                amended.previous_id,
                Some(VenueOrderId::Assigned(OrderId::new("8001")))
            );
            assert_eq!(
                client.known_live.lock().order_id_of(&answer.key.cid),
                Some(OrderId::new("8002"))
            );
            let sent: Vec<serde_json::Value> = server
                .received_requests()
                .await
                .unwrap_or_default()
                .into_iter()
                .filter(|request| request.url.path() == "/exchange")
                .map(|request| serde_json::from_slice(&request.body).unwrap())
                .collect();
            let [sent] = sent.try_into().unwrap();
            assert_eq!(sent["action"]["modifies"][0]["oid"], 8001, "{sent}");
            assert_eq!(
                sent["action"]["modifies"][0]["order"]["a"], 10_107,
                "{sent}"
            );

            let (_server, client) = client_responding(modify_answer(serde_json::json!({
                "error": "Error placing new order during modify: Order must have minimum value \
                          of 10 USDC."
            })))
            .await;
            let answer = client.amend_order(amend()).await;
            assert_eq!(
                answer.state,
                Err(OrderError::AmendEndedOrder(
                    crate::error::AmendRefusal::Venue(
                        "Order must have minimum value of 10 USDC.".to_owned()
                    )
                ))
            );
            assert!(!client.known_live.lock().contains(&answer.key.cid));
        }
    }

    mod cancel {
        use super::super::super::common::info_tests::{
            CANCEL_NOT_APPLIED, cancel_answer, exchange_client_against, info_client_against,
            test_wallet,
        };
        use super::super::super::config::Network;
        use super::super::super::spot_coins::TEST_SPOT_META;
        use super::*;
        use crate::error::ApiError;
        use crate::order::{OrderEvent, request::RequestCancel};
        use std::collections::HashMap;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        /// Cancel a live `HYPE-USDC-SPOT` order through a client whose exchange endpoint answers
        /// `answer`. Returns the response, and whether the order is still held live afterwards.
        async fn cancel_answered(
            answer: serde_json::Value,
        ) -> (UnindexedOrderResponseCancel, bool) {
            cancel_responded(ResponseTemplate::new(200).set_body_json(answer)).await
        }

        /// [`cancel_answered`], with the exchange endpoint giving `response`.
        async fn cancel_responded(
            response: ResponseTemplate,
        ) -> (UnindexedOrderResponseCancel, bool) {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/info"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_raw(TEST_SPOT_META, "application/json"),
                )
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/exchange"))
                .respond_with(response)
                .mount(&server)
                .await;
            let info_client = Arc::new(info_client_against(server.uri()).await);
            let client = HyperliquidSpotClient {
                config: HyperliquidConfig::new(test_wallet(), Network::Testnet),
                spot_coins: SpotCoins::fetch(info_client.clone()).await.unwrap(),
                info_client,
                exchange_client: Arc::new(
                    exchange_client_against(
                        server.uri(),
                        HashMap::from([("HYPE/USDC".to_owned(), 10_107)]),
                    )
                    .await,
                ),
                known_live: KnownLiveOrders::shared(ExchangeId::HyperliquidSpot),
                carried: CarriedFills::default(),
            };
            let instrument = InstrumentNameExchange::new("HYPE-USDC-SPOT");
            let key = OrderKey {
                exchange: ExchangeId::HyperliquidSpot,
                instrument: instrument.clone(),
                strategy: StrategyId::new("strategy"),
                cid: ClientOrderId::uuid(),
            };
            let id = VenueOrderId::Assigned(OrderId::new("7"));
            let open = Open {
                id: id.clone(),
                time_exchange: Timestamp::now(),
                filled_quantity: Decimal::ZERO,
            };
            client
                .known_live
                .lock()
                .live(&key, dec!(1), OrderKind::Limit, &open);

            let response = client
                .cancel_order(OrderEvent {
                    key: OrderKey {
                        exchange: key.exchange,
                        instrument: &instrument,
                        strategy: key.strategy.clone(),
                        cid: key.cid.clone(),
                    },
                    state: RequestCancel { id: Some(id) },
                })
                .await;
            let live = client.known_live.lock().contains(&key.cid);
            (response, live)
        }

        #[tokio::test]
        async fn a_spot_cancel_failing_after_the_send_has_an_unknown_outcome() {
            let (response, live) = cancel_responded(ResponseTemplate::new(503)).await;
            assert!(
                matches!(response.state, Err(UnindexedOrderError::Connectivity(_))),
                "{:?}",
                response.state
            );
            assert!(live, "the order is still held live");

            let (response, live) =
                cancel_responded(ResponseTemplate::new(422).set_body_string("bad request")).await;
            assert!(
                matches!(
                    response.state,
                    Err(UnindexedOrderError::Rejected(ApiError::OrderRejected(_)))
                ),
                "{:?}",
                response.state
            );
            assert!(live, "the order is still held live");
        }

        #[tokio::test]
        async fn a_success_status_cancels_the_spot_order() {
            let (response, live) =
                cancel_answered(cancel_answer(serde_json::json!(["success"]))).await;
            assert!(
                matches!(
                    &response.state,
                    Ok(cancelled) if cancelled.reason == Some(crate::order::state::EndReason::Requested)
                ),
                "{:?}",
                response.state
            );
            assert!(!live, "a cancelled order is no longer held live");
        }

        /// An order that filled before the cancel arrived is answered this way, so it must not be
        /// reported cancelled, nor refused: it is not live, which only a lookup settles. It stays
        /// held live until the account stream or a lookup ends it.
        #[tokio::test]
        async fn an_error_status_saying_the_order_is_not_live_is_not_a_spot_cancel_and_the_order_stays_live()
         {
            let (response, live) = cancel_answered(cancel_answer(serde_json::json!([
                {"error": CANCEL_NOT_APPLIED}
            ])))
            .await;
            let Err(UnindexedOrderError::Rejected(ApiError::OrderNotLive(reason))) =
                &response.state
            else {
                panic!(
                    "expected a cancel of an order not live, got {:?}",
                    response.state
                );
            };
            assert_eq!(reason, CANCEL_NOT_APPLIED);
            assert!(live, "the order is still held live");
        }

        #[tokio::test]
        async fn an_answer_without_a_status_is_a_rejected_spot_cancel() {
            let (response, live) = cancel_answered(serde_json::json!({
                "status": "ok",
                "response": {"type": "cancel"},
            }))
            .await;
            assert!(
                matches!(
                    response.state,
                    Err(UnindexedOrderError::Rejected(ApiError::OrderRejected(_)))
                ),
                "{:?}",
                response.state
            );
            assert!(live, "the order is still held live");
        }
    }

    use super::*;
    use rust_decimal_macros::dec;
    use rustrade_integration::collection::snapshot::Snapshot;

    /// The pair `coin` names in [`test_spot_pairs`].
    fn pair(coin: &str) -> SpotPair {
        test_spot_pairs().get(coin).unwrap().clone()
    }

    #[test]
    fn test_fill_to_account_event_spot() {
        let fill_json = r#"{
            "coin": "PURR/USDC",
            "side": "B",
            "px": "0.05",
            "sz": "1000",
            "time": 1714100000000,
            "hash": "0xspot123",
            "startPosition": "0",
            "dir": "Open Long",
            "closedPnl": "0",
            "oid": 12345,
            "cloid": null,
            "crossed": false,
            "fee": "0.025",
            "feeToken": "USDC",
            "tid": 99999
        }"#;

        let fill: hyperliquid_rust_sdk::TradeInfo = serde_json::from_str(fill_json).unwrap();
        let event = fill_to_account_event(&fill, &pair("PURR/USDC")).unwrap();

        assert_eq!(event.exchange, ExchangeId::HyperliquidSpot);
        match event.kind {
            AccountEventKind::Trade(trade) => {
                assert_eq!(trade.instrument.as_ref(), "PURR-USDC-SPOT");
                assert_eq!(
                    trade.id.0, "99999",
                    "the id is the fill's tid, not its hash"
                );
                assert_eq!(trade.side, Side::Buy);
                assert_eq!(trade.price, dec!(0.05));
                assert_eq!(trade.quantity, dec!(1000));
                assert_eq!(trade.fees.fees, dec!(0.025));
                assert_eq!(trade.fees.asset.as_ref(), "USDC");
            }
            _ => panic!("Expected Trade event"),
        }
    }

    /// Build a spot `TradeInfo` sharing one transaction hash with its siblings.
    fn spot_sweep_fill(tid: u64, px: &str) -> hyperliquid_rust_sdk::TradeInfo {
        let json = format!(
            r#"{{
                "coin": "PURR/USDC", "side": "B", "px": "{px}", "sz": "1000",
                "time": 1714100000000, "hash": "0xonesweep", "startPosition": "0",
                "dir": "Open Long", "closedPnl": "0", "oid": 4242, "cloid": null,
                "crossed": true, "fee": "0.025", "feeToken": "USDC", "tid": {tid}
            }}"#
        );
        serde_json::from_str(&json).unwrap()
    }

    #[test]
    fn a_spot_trade_id_identifies_the_fill_not_the_transaction() {
        let first =
            fill_to_account_event(&spot_sweep_fill(111, "0.05"), &pair("PURR/USDC")).unwrap();
        let second =
            fill_to_account_event(&spot_sweep_fill(222, "0.051"), &pair("PURR/USDC")).unwrap();

        let (AccountEventKind::Trade(first), AccountEventKind::Trade(second)) =
            (first.kind, second.kind)
        else {
            panic!("Expected Trade events");
        };

        assert_eq!(first.order_id, second.order_id, "one order produced both");
        assert_ne!(first.id, second.id, "but they are distinct fills");
    }

    #[test]
    fn a_replayed_spot_fill_is_delivered_once() {
        let cache = new_dedup_cache();
        let event =
            fill_to_account_event(&spot_sweep_fill(111, "0.05"), &pair("PURR/USDC")).unwrap();
        let replay =
            fill_to_account_event(&spot_sweep_fill(111, "0.05"), &pair("PURR/USDC")).unwrap();

        assert!(!is_duplicate(&cache, dedup_key_from_event(&event).unwrap()));
        assert!(is_duplicate(&cache, dedup_key_from_event(&replay).unwrap()));
        // And the sibling fill of the same sweep still gets through.
        let sibling =
            fill_to_account_event(&spot_sweep_fill(222, "0.051"), &pair("PURR/USDC")).unwrap();
        assert!(!is_duplicate(
            &cache,
            dedup_key_from_event(&sibling).unwrap()
        ));
    }

    #[test]
    fn test_order_update_to_account_event_spot() {
        let update_json = r#"{
            "order": {
                "coin": "@107",
                "side": "A",
                "limitPx": "25.5",
                "sz": "10",
                "oid": 12346,
                "timestamp": 1714100000000,
                "origSz": "10",
                "cloid": null
            },
            "status": "open",
            "statusTimestamp": 1714100000000
        }"#;

        let update: hyperliquid_rust_sdk::OrderUpdate = serde_json::from_str(update_json).unwrap();
        let event = order_update_to_account_event(&update, &pair("@107")).unwrap();

        assert_eq!(event.exchange, ExchangeId::HyperliquidSpot);
        match event.kind {
            AccountEventKind::OrderSnapshot(Snapshot(order)) => {
                assert_eq!(order.order.key.instrument.as_ref(), "HYPE-USDC-SPOT");
                assert_eq!(order.order.side, Side::Sell);
                assert_eq!(order.order.price, Some(dec!(25.5)));
                assert_eq!(order.order.quantity, dec!(10));
                assert!(matches!(
                    order.order.state,
                    crate::order::state::OrderState::Active(_)
                ));
            }
            _ => panic!("Expected OrderSnapshot event"),
        }
    }
    /// A stream fill on `coin`, bought, with its fee in `fee_token`.
    fn stream_fill(coin: &str, fee_token: &str) -> hyperliquid_rust_sdk::TradeInfo {
        let json = format!(
            r#"{{
                "coin": "{coin}", "side": "B", "px": "25.5", "sz": "2",
                "time": 1714100000000, "hash": "0xindexed", "startPosition": "0",
                "dir": "Buy", "closedPnl": "0", "oid": 4343, "cloid": null,
                "crossed": true, "fee": "0.01", "feeToken": "{fee_token}", "tid": 333
            }}"#
        );
        serde_json::from_str(&json).unwrap()
    }

    #[test]
    fn a_fill_on_an_indexed_coin_is_named_from_its_tokens() {
        let event = fill_to_account_event(&stream_fill("@107", "HYPE"), &pair("@107")).unwrap();
        let AccountEventKind::Trade(trade) = event.kind else {
            panic!("Expected Trade event");
        };
        assert_eq!(trade.instrument.as_ref(), "HYPE-USDC-SPOT");
        assert_eq!(trade.fees.asset.as_ref(), "HYPE");
        assert_eq!(
            trade.fees.fees_quote, None,
            "a fee in the base asset is not in quote"
        );
    }

    #[test]
    fn a_fill_quoted_in_another_token_takes_its_quote_from_the_pair() {
        let event = fill_to_account_event(&stream_fill("@207", "USDT0"), &pair("@207")).unwrap();
        let AccountEventKind::Trade(trade) = event.kind else {
            panic!("Expected Trade event");
        };
        assert_eq!(trade.instrument.as_ref(), "HYPE-USDT0-SPOT");
        assert_eq!(
            trade.fees.fees_quote,
            Some(dec!(0.01)),
            "USDT0 is this pair's quote, not USDC"
        );
    }

    /// Open-order rows on a perpetual, an indexed spot coin, PURR/USDC and an outcome coin, in
    /// the open-order listing's shape. Values are synthetic.
    fn open_order_rows(spot_coin: &str) -> Vec<OpenOrder> {
        serde_json::from_value(serde_json::json!([
            {"coin": "BTC", "side": "B", "limitPx": "50000", "sz": "0.1", "oid": 1,
             "timestamp": 1714100000000u64},
            {"coin": spot_coin, "side": "B", "limitPx": "25.5", "sz": "2", "oid": 2,
             "timestamp": 1714100000000u64},
            {"coin": "PURR/USDC", "side": "A", "limitPx": "0.05", "sz": "100", "oid": 3,
             "timestamp": 1714100000000u64},
            {"coin": "#12", "side": "B", "limitPx": "0.5", "sz": "10", "oid": 4,
             "timestamp": 1714100000000u64}
        ]))
        .unwrap()
    }

    #[test]
    fn open_orders_on_indexed_coins_are_listed_and_other_markets_left_out() {
        let orders = spot_open_orders(
            &open_order_rows("@107"),
            &test_spot_pairs(),
            &[],
            &CarriedFills::default(),
        )
        .unwrap();

        let instruments: Vec<_> = orders.iter().map(|o| o.key.instrument.as_ref()).collect();
        assert_eq!(instruments, ["HYPE-USDC-SPOT", "PURR-USDC-SPOT"]);

        let hype_only = [InstrumentNameExchange::from("HYPE-USDC-SPOT")];
        let orders = spot_open_orders(
            &open_order_rows("@107"),
            &test_spot_pairs(),
            &hype_only,
            &CarriedFills::default(),
        )
        .unwrap();
        assert_eq!(orders.len(), 1);
    }

    #[test]
    fn a_listed_order_that_replaced_another_carries_its_fill() {
        let carried = CarriedFills::default();
        carried.carry(2, dec!(0.5));
        let orders =
            spot_open_orders(&open_order_rows("@107"), &test_spot_pairs(), &[], &carried).unwrap();

        let hype = orders
            .iter()
            .find(|o| o.key.instrument.as_ref() == "HYPE-USDC-SPOT")
            .unwrap();
        assert_eq!(hype.quantity, dec!(2.5));
        assert_eq!(hype.state.filled_quantity, dec!(0.5));
        let purr = orders
            .iter()
            .find(|o| o.key.instrument.as_ref() == "PURR-USDC-SPOT")
            .unwrap();
        assert_eq!(purr.quantity, dec!(100));
    }

    #[test]
    fn an_open_order_on_a_spot_coin_missing_from_spot_meta_fails_the_list() {
        let result = spot_open_orders(
            &open_order_rows("@999"),
            &test_spot_pairs(),
            &[],
            &CarriedFills::default(),
        );
        assert!(
            matches!(&result, Err(UnindexedClientError::Internal(msg)) if msg.contains("@999")),
            "a list missing an order must not read as complete: {result:?}"
        );
    }

    /// `userFillsByTime` rows on a perpetual, an indexed spot coin and PURR/USDC, at
    /// [`fill_time`].
    fn user_fills(spot_coin: &str) -> Vec<UserFill> {
        serde_json::from_value(serde_json::json!([
            {"coin": "BTC", "side": "B", "px": "50000", "sz": "0.1", "time": 1714100000000u64,
             "oid": 1, "fee": "0.5", "feeToken": "USDC", "tid": 11},
            {"coin": spot_coin, "side": "B", "px": "25.5", "sz": "2", "time": 1714100000000u64,
             "oid": 2, "fee": "0.01", "feeToken": "HYPE", "tid": 12},
            {"coin": "PURR/USDC", "side": "A", "px": "0.05", "sz": "100",
             "time": 1714100000000u64, "oid": 3, "fee": "0.002", "tid": 13}
        ]))
        .unwrap()
    }

    fn fill_time() -> Timestamp {
        millis_to_timestamp(1714100000000).unwrap()
    }

    #[test]
    fn trades_on_indexed_coins_are_read_with_assets_from_spot_meta() {
        let trades = spot_trades(
            &user_fills("@107"),
            &test_spot_pairs(),
            fill_time(),
            fill_time(),
            &[],
        )
        .unwrap();

        let read: Vec<_> = trades
            .iter()
            .map(|t| (t.instrument.as_ref(), t.fees.asset.as_ref()))
            .collect();
        assert_eq!(
            read,
            [("HYPE-USDC-SPOT", "HYPE"), ("PURR-USDC-SPOT", "USDC")],
            "the perpetual is left out; PURR/USDC's missing feeToken falls back to the quote, \
             since it sold"
        );
    }

    #[test]
    fn a_trade_on_a_spot_coin_missing_from_spot_meta_fails_the_read() {
        let result = spot_trades(
            &user_fills("@999"),
            &test_spot_pairs(),
            fill_time(),
            fill_time(),
            &[],
        );
        assert!(
            matches!(&result, Err(UnindexedClientError::Internal(msg)) if msg.contains("@999")),
            "a read missing a fill must not read as complete: {result:?}"
        );
    }
}
