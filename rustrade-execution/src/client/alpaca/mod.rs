// Alpaca ExecutionClient implementation
//
// Uses raw reqwest for REST and rustrade-integration tungstenite for WebSocket.
// No official Alpaca Rust SDK — built directly on reqwest + rustrade-integration
// to avoid supply chain risk in a trading system that handles real money.
//
// Architecture:
// - REST (reqwest): account_snapshot, fetch_balances, fetch_open_orders,
//   fetch_trades, open_order, cancel_order, amend_order (PATCH /v2/orders/{id}, in amend.rs),
//   fetch_shortability (GET /v2/assets/{symbol}),
//   fetch_options_late_close_underlyings (GET /v2/assets?attributes=options_late_close),
//   instruct_exercise (POST /v2/positions/{symbol}/do-not-exercise, in exercise.rs);
//   the filtered reads first check each requested name is listed (GET /v2/assets/{symbol} or
//   GET /v2/options/contracts/{symbol}, once per listed name per client)
// - WebSocket (tungstenite): account_stream via Alpaca's trade_updates stream
//   at wss://[paper-]api.alpaca.markets/stream
//
// Auth: header-based (APCA-API-KEY-ID + APCA-API-SECRET-KEY), no HMAC signing.
// A reqwest::Client is built with these as default headers so every request
// carries them automatically.
//
// Resilience features:
// - Rate limit handling: reads X-Ratelimit-Remaining / X-Ratelimit-Reset headers;
//   pauses every request until the reset once a response reports none remaining, and
//   backs off on 429 with up to MAX_RATE_LIMIT_ATTEMPTS total attempts
// - Reconnection: account_stream reconnects on WS close/error with exponential
//   backoff (1 s → 30 s, max 10 attempts)
// - Heartbeat monitoring: reconnects if no WS message for HEARTBEAT_TIMEOUT_SECS
// - Fill recovery: after reconnect, fetches missed fills via GET /v2/account/activities
//   since the last message, placed on Alpaca's clock as the times it stamped on the stream's
//   events show it (see fill_recovery_start); sent through the dedup cache to filter duplicates. A read that fails,
//   times out or truncates is reported as AccountEventKind::FillRecoveryGaveUp
// - Dedup cache: LRU keyed on each fill's execution id (with "{order_id}:{cumulative_filled_qty}"
//   for a fill without one) prevents duplicate fills arising from the overlap between WS events
//   before disconnect and the fill-recovery REST window
// - Ended-order recovery: after the fills, each order held as live that one listing of the open
//   orders no longer shows is looked up by client order id (GET /v2/orders:by_client_order_id),
//   and how it ended is reported; a failed check is retried on a backoff while connected. An
//   order replaced is followed to its replacement: listed in its place (linked by `replaces`), or
//   read along `replaced_by` (GET /v2/orders/{id}, at most 8 reads)
//
// Known limitations:
// - Order lifecycle events missed while disconnected are recovered only for orders the client
//   holds as live (placed through it, listed by it, or seen on its stream); an order placed
//   elsewhere and ended during the outage is not reported.
// - A fill frame whose order status is neither partially_filled nor filled emits the
//   execution but no order snapshot, so a fill arriving after its order's terminal frame
//   cannot resurrect a retired order as a resting one. That order's filled quantity is
//   settled instead by the terminal frame's own filled_qty, or by fetch_open_orders.
// - A trade_bust or trade_correct sent while disconnected is not recovered: fill recovery reads
//   FILL activities only.
// - Fills of a replacement recovered before the check links it count towards the position, not
//   the order (see `account_stream`'s "Orders that ended while disconnected").

use crate::{
    AccountEventKind, AccountSnapshot, FillRecoveryFailure, FillRecoveryGap, FillRecoveryScope,
    InstrumentAccountSnapshot, UnindexedAccountEvent, UnindexedAccountSnapshot,
    balance::{AssetBalance, Balance, is_requested},
    cash_flow::{CashFlow, CashFlowId, CashFlowKind, CashFlowsRead},
    client::{
        BracketOrderClient, ExecutionClient, OrderStatusClient, ShortabilityClient,
        order_recovery::{
            KnownLiveOrders, Listed, NoPendingFills, OpenListing, OrderLookup,
            SharedKnownLiveOrders, UncheckedOrders, fetch_ended_by_key, recover_ended_orders,
        },
        reconnect_budget::{BackoffLimits, ReconnectBudget},
        venue_clock::{HostMoment, VenueClock},
    },
    client::{listed_order::ListedOrder, log_excerpt::frame_excerpt},
    emit_stream_terminated,
    error::{
        ApiError, BorrowReject, BorrowRejectReason, ConnectivityError, OrderError,
        StreamTerminationReason, UnindexedApiError, UnindexedClientError, UnindexedOrderError,
    },
    order::{
        Order, OrderEvent, OrderKey, OrderKind, TimeInForce, TimeInForceKind, TrailingOffsetType,
        UnindexedInactiveOrder, UnindexedOrderKey,
        amend::{AmendAllowed, AmendPriority, AmendSupport},
        bracket::{
            BracketOrderRequest as UnifiedBracketOrderRequest,
            BracketOrderResult as UnifiedBracketOrderResult,
        },
        id::{ClientOrderId, OrderId, StrategyId, VenueOrderId},
        report::{OrderReport, Replaces, ReportedTerms, UnindexedOrderReport},
        request::{
            OrderRequestAmend, OrderRequestCancel, OrderRequestOpen, ReduceOnly,
            UnindexedOrderResponseAmend, UnindexedOrderResponseCancel,
        },
        state::{
            ActiveOrderState, Cancelled, EndReason, Expired, Filled, InactiveOrderState, Open,
            OrderState, UnindexedOrderState,
        },
    },
    parse_env_bool,
    position::{Position, PositionReport},
    shortability::Shortability,
    trade::{AssetFees, TimeSource, Trade, TradeAmendmentKind, TradeId, TradeOrigin, TradesRead},
};
use fnv::{FnvHashMap, FnvHashSet};
use futures::{SinkExt as _, StreamExt as _, TryStreamExt as _, stream::BoxStream};
use indexmap::IndexMap;
use itertools::Itertools as _;
use jiff::{
    SignedDuration, Timestamp,
    civil::{Date, Time},
    tz::Offset,
};
use lru::LruCache;
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side,
    asset::name::AssetNameExchange,
    exchange::ExchangeId,
    instrument::{
        kind::{
            InstrumentKindDiscriminant,
            option::{OptionKind, occ::OccSymbol},
        },
        name::InstrumentNameExchange,
    },
};
use rustrade_integration::protocol::{
    network::{NetworkOption, NetworkOptions, UnsupportedNetworkOption},
    websocket::{WebSocket, WsMessage},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use smol_str::{SmolStr, format_smolstr};
use std::{borrow::Cow, num::NonZeroUsize, pin::Pin, str::FromStr, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tracing::{debug, error, info, trace, warn};

mod amend;
mod cancel;
mod exercise;
mod origin;
mod replace;

use amend::{AMEND_PROOF_WAIT, AmendFacts, Amends};
use cancel::CancelsRequested;
use origin::{OriginTracker, PlacedOrders, Route, Update};
use replace::{ReplaceEvent, ReplaceFacts, ReplaceTracker};

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// If no WS activity for this long, force reconnect.
const HEARTBEAT_TIMEOUT_SECS: u64 = 35;
/// Timeout for fill recovery REST queries after reconnect.
const FILL_RECOVERY_TIMEOUT_SECS: u64 = 30;
/// Extra lookback from the disconnect to cover the delay between a fill and its delivery, and
/// Tokio scheduling jitter. The dedup cache absorbs resulting duplicates.
const SIGNAL_RECOVERY_LOOKBACK_MS: i64 = 1_500;
/// How much further back fill recovery starts before the stream has seen a time Alpaca stamped,
/// when Alpaca's clock is unknown: the difference between this host's clock and Alpaca's that is
/// allowed for then. Alpaca's requests are not signed with a timestamp, so nothing else bounds it.
const UNSAMPLED_CLOCK_SKEW: SignedDuration = SignedDuration::from_secs(30);
/// Alpaca's activity page size limit.
const ALPACA_MAX_ACTIVITIES: usize = 100;
/// Cooldown when rate-limited without a readable wait, and the longest wait read from Alpaca's
/// headers: the length of its rate-limit window.
const DEFAULT_RATE_LIMIT_DELAY_SECS: u64 = 60;
/// Total REST attempts (1 initial + retries) before giving up on rate-limit errors.
/// The loop runs `0..MAX_RATE_LIMIT_ATTEMPTS`, retrying while `attempt + 1 < MAX`.
const MAX_RATE_LIMIT_ATTEMPTS: u32 = 4;
/// Dedup LRU cache size, in keys. Each fill records two (see [`is_duplicate_fill`]), so this holds
/// the last 2,000 fills. Each key is a ~40–70 byte string (a UUID, or a UUID and a decimal):
/// 4_000 keys ≈ 250 KB — ample for options trading fill rates.
const DEDUP_CACHE_SIZE: usize = 4_000;

/// The account currency, named as Alpaca spells it. Every USD balance and fee is reported under
/// it.
const USD: &str = "USD";
/// Timeout for the initial WS auth+subscribe handshake.
const WS_HANDSHAKE_TIMEOUT_SECS: u64 = 15;
/// Timeout for a graceful WS close. Prevents indefinite blocking when the
/// server does not respond to the close frame before reconnect/shutdown.
const WS_CLOSE_TIMEOUT_SECS: u64 = 5;

// ---------------------------------------------------------------------------
// GracefulShutdownStream
// ---------------------------------------------------------------------------

/// Wrapper stream that signals the `connection_manager` task to shut down gracefully
/// when dropped, allowing it to send an orderly WebSocket close frame.
///
/// # Shutdown sequence
/// Dropping this stream drops `inner` (the channel receiver), which makes `tx.closed()`
/// resolve on the `connection_manager`'s next `select!` poll. The `tx.closed()` arm
/// sends a WebSocket close frame (with `WS_CLOSE_TIMEOUT_SECS` timeout) and then
/// returns, dropping the task cleanly.
///
/// `JoinHandle::drop` detaches the task — it is NOT aborted. The task exits within
/// the current `select!` iteration (if the receiver is already dropped when polled)
/// or after the current heartbeat window / backoff sleep at most.
struct GracefulShutdownStream<S> {
    inner: S,
    /// Keeps the `JoinHandle` alive until this stream is dropped. Dropping
    /// the `JoinHandle` detaches (not cancels) the task, allowing it to keep
    /// running until `tx.closed()` resolves. Without this field the handle
    /// would be detached immediately at `connection_manager` spawn time,
    /// preventing any future `.await` or abort if the design changes.
    _handle: tokio::task::JoinHandle<()>,
}

impl<S> GracefulShutdownStream<S> {
    fn new(inner: S, handle: tokio::task::JoinHandle<()>) -> Self {
        Self {
            inner,
            _handle: handle,
        }
    }
}

impl<S: futures::Stream + Unpin> futures::Stream for GracefulShutdownStream<S> {
    type Item = S::Item;
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<S> Drop for GracefulShutdownStream<S> {
    fn drop(&mut self) {
        // Do not abort. Dropping `self.inner` (the channel receiver) makes `tx.closed()`
        // resolve, which causes `connection_manager` to send a graceful WS close frame
        // and return. Dropping the JoinHandle here detaches (not cancels) the task.
    }
}

// ---------------------------------------------------------------------------
// Rate limit tracker
// ---------------------------------------------------------------------------

/// Thread-safe rate-limit state shared across all clones of AlpacaClient.
struct RateLimitTracker {
    blocked_until: parking_lot::Mutex<Option<tokio::time::Instant>>,
}

impl RateLimitTracker {
    fn new() -> Self {
        Self {
            blocked_until: parking_lot::Mutex::new(None),
        }
    }

    /// Sleep until the current cooldown expires. Returns immediately if not blocked.
    async fn wait_if_blocked(&self) {
        loop {
            // Capture the current time once per iteration — reused for both the
            // expired-deadline check inside the lock and the sleep calculation below.
            // Eliminates one vDSO call per REST request on the common non-blocked path.
            let now = tokio::time::Instant::now();
            // Read and conditionally clear the deadline in a single lock acquisition.
            // The guard is dropped before the `.await` below — holding a sync Mutex
            // across an await would deadlock. A TOCTOU window still exists between the
            // guard drop and `sleep_until`: a concurrent `on_rate_limited` call could
            // extend the deadline after we read it. The loop re-reads on wake and
            // corrects any extended deadline, so the race is recovered from on the next
            // iteration rather than being fully prevented.
            let deadline = {
                let mut guard = self.blocked_until.lock();
                let d = *guard;
                if matches!(d, Some(t) if t <= now) {
                    // Clear expired deadline so on_rate_limited correctly
                    // distinguishes "new rate-limit event" from "extended cooldown".
                    *guard = None;
                }
                d
            };
            match deadline {
                None => return,
                Some(until) => {
                    if until <= now {
                        // Deadline was expired and cleared above; no sleep needed.
                        return;
                    }
                    // as_millis() returns u128; truncation impossible (u64::MAX ms ≈ 584M years)
                    #[allow(clippy::cast_possible_truncation)]
                    let delay_ms = (until - now).as_millis() as u64;
                    debug!(delay_ms, "Alpaca REST rate-limited, waiting before request");
                    tokio::time::sleep_until(until).await;
                }
            }
        }
    }

    /// Record a rate-limit event, extending any existing cooldown if longer.
    fn on_rate_limited(&self, retry_after: Option<Duration>) {
        let delay = retry_after.unwrap_or(Duration::from_secs(DEFAULT_RATE_LIMIT_DELAY_SECS));
        let was_blocked = self.extend(delay);
        if was_blocked {
            debug!(
                delay_secs = delay.as_secs(),
                "Alpaca rate-limit cooldown extended"
            );
        } else {
            warn!(
                delay_secs = delay.as_secs(),
                "Alpaca entering rate-limit degradation mode"
            );
        }
    }

    /// Record a response reporting no requests left in the current window: pause every request
    /// until the window resets, `reset` from now, so the next one is not refused with a 429.
    fn on_bucket_exhausted(&self, reset: Duration) {
        let was_blocked = self.extend(reset);
        // info! not warn!: nothing was refused. A 429 logs at warn.
        if !was_blocked {
            info!(
                delay_ms = u64::try_from(reset.as_millis()).unwrap_or(u64::MAX),
                "Alpaca rate-limit window exhausted (X-Ratelimit-Remaining: 0), pausing requests until it resets"
            );
        }
    }

    /// Push the cooldown out to `delay` from now unless it already ends later, and return whether
    /// one was active.
    fn extend(&self, delay: Duration) -> bool {
        let now = tokio::time::Instant::now();
        let new_deadline = now + delay;
        let mut guard = self.blocked_until.lock();
        let was_blocked = guard.is_some_and(|until| until > now);
        *guard = Some(guard.map_or(new_deadline, |existing| existing.max(new_deadline)));
        was_blocked
    }
}

// ---------------------------------------------------------------------------
// Dedup cache
// ---------------------------------------------------------------------------

/// LRU cache of the fills the account stream has delivered, so that a fill both the WebSocket
/// and fill recovery deliver, in the overlap around a reconnect, is sent once. See
/// [`is_duplicate_fill`] for how a fill is recognised.
type SharedDedupCache = Arc<parking_lot::Mutex<LruCache<FillKey, ()>>>;

/// One key under which [`SharedDedupCache`] records a fill.
///
/// [`SmolStr`] keys avoid heap allocation for ids ≤22 bytes. UUID-length keys (36 chars) always
/// heap-allocate.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum FillKey {
    /// The fill's execution id: the WS frame's `execution_id`, or the UUID after `::` in its FILL
    /// activity's id ([`activity_execution_id_part`]).
    Execution(SmolStr),
    /// The fill's [`fill_dedup_key`], recorded for every fill.
    Cumulative(SmolStr),
    /// The fill's [`fill_dedup_key`], recorded only for a fill without a usable execution id.
    CumulativeWithoutId(SmolStr),
}

fn new_dedup_cache() -> SharedDedupCache {
    // allow(clippy::unwrap_used) — NonZeroUsize::new on a non-zero constant
    // cannot fail at runtime.
    #[allow(clippy::unwrap_used)]
    Arc::new(parking_lot::Mutex::new(LruCache::new(
        NonZeroUsize::new(DEDUP_CACHE_SIZE).unwrap(),
    )))
}

/// Returns `true` if this fill was already delivered (duplicate). Records it if not.
///
/// `execution_id` is the fill's execution id, `None` when it has no usable one; `cumulative` is
/// its [`fill_dedup_key`].
///
/// A fill is identified by its execution id, which both paths carry and which Alpaca's activity
/// docs name as the dedup key. The cumulative key alone would not do: a bust lowers an order's
/// cumulative, after which a new fill can take it back to a cumulative an earlier fill reached,
/// and that fill would be taken for the earlier one and dropped.
///
/// A fill without an execution id is recognised by its cumulative key instead. So that it still
/// matches the same fill delivered *with* an id by the other path, every fill records its
/// cumulative key, and a fill with an id is also checked against the cumulative keys of fills
/// recorded without one.
///
/// So after a bust, a new fill can still be taken for an earlier one at the same cumulative when
/// either lacks an execution id: a fill without one matches any earlier fill's cumulative key,
/// and a fill with one matches an earlier id-less fill's. An id-less WS fill is logged at `warn!`
/// by [`convert_trade_update_at`].
fn is_duplicate_fill(
    cache: &SharedDedupCache,
    execution_id: Option<&str>,
    cumulative: SmolStr,
) -> bool {
    // Built before locking, so the lock is not held across the allocation.
    let execution = execution_id.map(|id| FillKey::Execution(SmolStr::new(id)));
    let mut guard = cache.lock();
    // peek avoids promoting to MRU on the duplicate (discard) path
    match execution {
        Some(execution) => {
            if guard.peek(&execution).is_some()
                || guard
                    .peek(&FillKey::CumulativeWithoutId(cumulative.clone()))
                    .is_some()
            {
                return true;
            }
            guard.put(execution, ());
            guard.put(FillKey::Cumulative(cumulative), ());
        }
        None => {
            if guard
                .peek(&FillKey::Cumulative(cumulative.clone()))
                .is_some()
            {
                return true;
            }
            guard.put(FillKey::Cumulative(cumulative.clone()), ());
            guard.put(FillKey::CumulativeWithoutId(cumulative), ());
        }
    }
    false
}

/// Record an execution delivered other than as a fill, so that fill recovery does not deliver it
/// again as one.
fn record_execution(cache: &SharedDedupCache, execution_id: &str) {
    let execution = FillKey::Execution(SmolStr::new(execution_id));
    cache.lock().put(execution, ());
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Configuration for the Alpaca execution client.
// Serialize intentionally omitted — would expose secret_key in plaintext.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlpacaConfig {
    // Private fields prevent accidental credential exposure via struct access.
    api_key: String,
    secret_key: String,

    /// Use paper trading endpoints instead of production.
    #[serde(default = "default_paper")]
    pub paper: bool,
    /// How long one attempt at a REST request may take, from connecting to the last byte of its
    /// answer, before it fails with [`ConnectivityError::Timeout`]. [`DEFAULT_REQUEST_TIMEOUT`]
    /// by default.
    ///
    /// It bounds every REST request: orders, cancels, order lookups, listings and each page of
    /// account activities. A request Alpaca refuses for its rate limit (429) is sent again after
    /// the wait, and the retry has the whole timeout again. A request refused more than once can
    /// therefore take longer than this in all, and the waits are not counted.
    ///
    /// An order or cancel that times out may have reached Alpaca and been acted on, so it fails
    /// as [`OrderError::Connectivity`], whose outcome is unknown until the order is looked up. A
    /// caller that bounds a request itself, as an execution manager bounds orders and cancels with
    /// its own request timeout, gets the shorter of the two. Zero ends every request at once, so
    /// each one fails with a timeout. Deserialised from whole milliseconds, under
    /// `request_timeout_ms`.
    #[serde(
        rename = "request_timeout_ms",
        default = "default_request_timeout",
        deserialize_with = "crate::client::duration_millis::deserialize"
    )]
    pub request_timeout: Duration,
    /// How the client's connections are made ([`with_network`](Self::with_network)). Not
    /// deserialised: a deserialised config sets no network option.
    #[serde(skip)]
    network: NetworkOptions,
    /// Test-only: override the REST base URL (e.g., to point at a wiremock server).
    #[cfg(test)]
    #[serde(skip)]
    base_url_override: Option<String>,
    /// Test-only: override the WebSocket URL (e.g., to point at a local server).
    #[cfg(test)]
    #[serde(skip)]
    ws_url_override: Option<String>,
}

/// Serde default for [`AlpacaConfig::paper`]: an absent `paper` field deserializes to the **safe**
/// paper environment (`true`).
///
/// `#[serde(default = "…")]` requires a named function (it cannot take a literal), so this exists
/// purely to supply that default to the derive.
fn default_paper() -> bool {
    true
}

/// How long an Alpaca REST request may take by default: see [`AlpacaConfig::request_timeout`].
///
/// Generous next to Alpaca's usual answer, since an order whose answer arrives later than this is
/// left with an unknown outcome.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// `#[serde(default = "…")]` takes a function, not a constant.
fn default_request_timeout() -> Duration {
    DEFAULT_REQUEST_TIMEOUT
}

/// How long a REST request may take to connect, within [`AlpacaConfig::request_timeout`], so a
/// host that never accepts the connection fails before the whole request's time runs out. A
/// connect timeout in [`AlpacaConfig::with_network`] replaces it.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The network options the Alpaca client applies: all of them, since its REST requests go through
/// [`NetworkOptions::apply_to_reqwest`] and its account stream through
/// [`connect_with`](rustrade_integration::protocol::websocket::connect_with).
const NETWORK_OPTIONS: [NetworkOption; 3] = [
    NetworkOption::LocalAddress,
    NetworkOption::Tls,
    NetworkOption::ConnectTimeout,
];

// Custom Debug to avoid leaking credentials in logs.
impl std::fmt::Debug for AlpacaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlpacaConfig")
            .field("api_key", &"***")
            .field("secret_key", &"***")
            .field("paper", &self.paper)
            .field("request_timeout", &self.request_timeout)
            .field("network", &self.network)
            .finish()
    }
}

impl AlpacaConfig {
    /// Create a new Alpaca config using the **safe** paper-trading endpoints (alias for
    /// [`paper`](Self::paper)).
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self::paper(api_key, secret_key)
    }

    /// Create a config targeting Alpaca's **paper-trading** endpoints (simulated funds).
    pub fn paper(api_key: String, secret_key: String) -> Self {
        Self {
            api_key,
            secret_key,
            paper: true,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            network: NetworkOptions::default(),
            #[cfg(test)]
            base_url_override: None,
            #[cfg(test)]
            ws_url_override: None,
        }
    }

    /// Create a config targeting Alpaca's **production** endpoints.
    ///
    /// ⚠️ Production trades execute against the live account with **real funds**. Prefer
    /// [`paper`](Self::paper) unless you explicitly intend live execution.
    pub fn production(api_key: String, secret_key: String) -> Self {
        Self {
            api_key,
            secret_key,
            paper: false,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            network: NetworkOptions::default(),
            #[cfg(test)]
            base_url_override: None,
            #[cfg(test)]
            ws_url_override: None,
        }
    }

    /// Build a config from environment variables.
    ///
    /// Reads:
    /// - `ALPACA_API_KEY` (required) — API key id.
    /// - `ALPACA_SECRET_KEY` (required) — API secret.
    /// - `ALPACA_PAPER` (optional) — `"true"`/`"false"` (case-insensitive). **Absent ⇒ the safe
    ///   paper environment.** Set `ALPACA_PAPER=false` to target production (real funds).
    ///
    /// # Errors
    ///
    /// Returns [`AlpacaConfigError`] (never panics):
    /// - a required credential var is unset ([`MissingApiKey`](AlpacaConfigError::MissingApiKey) /
    ///   [`MissingSecretKey`](AlpacaConfigError::MissingSecretKey)) or holds non-UTF-8
    ///   ([`InvalidApiKey`](AlpacaConfigError::InvalidApiKey) /
    ///   [`InvalidSecretKey`](AlpacaConfigError::InvalidSecretKey));
    /// - `ALPACA_PAPER` is neither `true` nor `false`, or holds non-UTF-8
    ///   ([`InvalidPaper`](AlpacaConfigError::InvalidPaper)).
    pub fn from_env() -> Result<Self, AlpacaConfigError> {
        let api_key = match std::env::var("ALPACA_API_KEY") {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => return Err(AlpacaConfigError::MissingApiKey),
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(AlpacaConfigError::InvalidApiKey);
            }
        };
        let secret_key = match std::env::var("ALPACA_SECRET_KEY") {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => return Err(AlpacaConfigError::MissingSecretKey),
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(AlpacaConfigError::InvalidSecretKey);
            }
        };

        let paper = match std::env::var("ALPACA_PAPER") {
            Ok(value) => parse_env_bool(&value).ok_or(AlpacaConfigError::InvalidPaper(value))?,
            Err(std::env::VarError::NotPresent) => true,
            // The toggle value is not secret, so echo it (lossily) like the parse-failure arm above —
            // an actionable "got X" beats a hardcoded sentinel.
            Err(std::env::VarError::NotUnicode(value)) => {
                return Err(AlpacaConfigError::InvalidPaper(
                    value.to_string_lossy().into_owned(),
                ));
            }
        };

        if paper {
            Ok(Self::paper(api_key, secret_key))
        } else {
            Ok(Self::production(api_key, secret_key))
        }
    }

    /// This config with REST requests bounded by `request_timeout`: see
    /// [`request_timeout`](Self::request_timeout).
    #[must_use]
    pub fn with_request_timeout(self, request_timeout: Duration) -> Self {
        Self {
            request_timeout,
            ..self
        }
    }

    /// This config with the network options of the client's connections set: its REST requests
    /// and the WebSocket that carries the account stream (`trade_updates`), a reconnect's
    /// included.
    ///
    /// - **Local address**: every connection is made from it, for a host whose connections to
    ///   Alpaca must leave from one of its addresses; see [`NetworkOptions::with_local_address`]
    ///   for the address family rule. REST follows the environment's proxy variables, so with one
    ///   set Alpaca sees the proxy's address, not the local one (see [`NetworkOptions`] §
    ///   Proxies); the WebSocket connects directly.
    /// - **TLS**: the configuration in place of the default, which verifies against the operating
    ///   system's trust store, offering only `http/1.1` over ALPN (the client speaks only
    ///   HTTP/1.1 either way).
    /// - **Connect timeout**: on REST, it bounds connecting (TCP and TLS) in place of the client's
    ///   own 5 s, within [`request_timeout`](Self::request_timeout), which still bounds the whole
    ///   request, so the shorter of the two applies. On the WebSocket, it bounds the whole
    ///   connection (TCP, TLS and the HTTP upgrade) in place of
    ///   [`DEFAULT_CONNECT_TIMEOUT`](rustrade_integration::protocol::websocket::DEFAULT_CONNECT_TIMEOUT);
    ///   the authentication and subscription that follow keep their own bound.
    ///
    /// The options are not deserialised: a deserialised config sets none, so call this after
    /// deserialising.
    ///
    /// # Errors
    /// [`UnsupportedNetworkOption`] naming the first option set that this client cannot apply.
    /// It applies every option there is today, so this fails only for one added later that it
    /// does not take.
    pub fn with_network(
        mut self,
        network: NetworkOptions,
    ) -> Result<Self, UnsupportedNetworkOption> {
        network.ensure_supported(&NETWORK_OPTIONS, "Alpaca")?;
        self.network = network;
        Ok(self)
    }

    /// The network options of the client's connections ([`with_network`](Self::with_network)).
    pub fn network(&self) -> &NetworkOptions {
        &self.network
    }

    /// Test-only: create config with a custom base URL for wiremock testing.
    #[cfg(test)]
    pub fn with_base_url(api_key: String, secret_key: String, base_url: String) -> Self {
        Self {
            api_key,
            secret_key,
            paper: true,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            network: NetworkOptions::default(),
            base_url_override: Some(base_url),
            ws_url_override: None,
        }
    }

    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    /// Base URL for REST API calls.
    ///
    /// In test builds, checks `base_url_override` first to allow wiremock testing.
    pub fn rest_base_url(&self) -> &str {
        #[cfg(test)]
        if let Some(ref url) = self.base_url_override {
            return url.as_str();
        }
        if self.paper {
            "https://paper-api.alpaca.markets"
        } else {
            "https://api.alpaca.markets"
        }
    }

    /// WebSocket URL for trade_updates stream.
    pub fn ws_url(&self) -> &'static str {
        if self.paper {
            "wss://paper-api.alpaca.markets/stream"
        } else {
            "wss://api.alpaca.markets/stream"
        }
    }

    /// The URL the account stream connects to: [`ws_url`](Self::ws_url), or in test builds
    /// `ws_url_override` when set.
    fn stream_url(&self) -> &str {
        #[cfg(test)]
        if let Some(ref url) = self.ws_url_override {
            return url.as_str();
        }
        self.ws_url()
    }
}

#[derive(Debug, PartialEq, thiserror::Error)]
pub enum AlpacaConfigError {
    #[error("ALPACA_API_KEY environment variable not set")]
    MissingApiKey,

    // No payload: the raw value is secret-key material, so it must never be echoed into an error
    // message or log. The variant name already identifies which credential var is non-UTF-8.
    #[error("ALPACA_API_KEY environment variable is not valid UTF-8")]
    InvalidApiKey,

    #[error("ALPACA_SECRET_KEY environment variable not set")]
    MissingSecretKey,

    #[error("ALPACA_SECRET_KEY environment variable is not valid UTF-8")]
    InvalidSecretKey,

    #[error("ALPACA_PAPER must be true or false, got {0}")]
    InvalidPaper(String),
}

// ---------------------------------------------------------------------------
// REST response serde types
// ---------------------------------------------------------------------------

/// The fields of GET /v2/account the USD balance is built from.
///
/// Amounts are decoded as decimals, so a malformed one fails the request instead of reading as
/// zero.
#[derive(Debug, Deserialize)]
struct AlpacaAccount {
    /// Settled and unsettled cash. Negative when the account has borrowed on margin; a short
    /// sale's proceeds are credited to it.
    #[serde(with = "rust_decimal::serde::str")]
    cash: Decimal,
    /// Buying power for securities that cannot be bought on margin. On a margin account it is
    /// equity less the initial margin requirement, so it counts the loan value of held
    /// marginable stock and can exceed cash; a short sale's proceeds do not raise it.
    #[serde(with = "rust_decimal::serde::str")]
    non_marginable_buying_power: Decimal,
}

/// A single position returned by GET /v2/positions.
///
/// Amounts are decoded as decimals, so a malformed one fails the request instead of reading as
/// zero or as a flat position.
#[derive(Debug, Deserialize)]
struct AlpacaPosition {
    /// Exchange symbol (e.g., "BTCUSD" for crypto, "AAPL" for equity, an OCC symbol for an
    /// option).
    symbol: String,
    /// Asset class: "us_equity", "crypto", "us_option".
    asset_class: String,
    /// Direction of the position. The size is taken from `qty`'s magnitude and the sign from
    /// this, so a short reads as short whichever sign `qty` carries. Missing reads as
    /// [`AlpacaPositionSide::Unknown`].
    #[serde(default)]
    side: AlpacaPositionSide,
    /// Quantity held: shares, contracts, or base currency for crypto.
    #[serde(with = "rust_decimal::serde::str")]
    qty: Decimal,
    /// Quantity available to trade (not locked in open orders).
    #[serde(with = "rust_decimal::serde::str")]
    qty_available: Decimal,
    /// Average entry price per unit.
    #[serde(default, with = "rust_decimal::serde::str_option")]
    avg_entry_price: Option<Decimal>,
    /// Unrealised profit or loss of the whole position, in USD.
    #[serde(default, with = "rust_decimal::serde::str_option")]
    unrealized_pl: Option<Decimal>,
}

/// Direction of an [`AlpacaPosition`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum AlpacaPositionSide {
    Long,
    Short,
    /// A missing side or a value Alpaca does not document. Decoded rather than rejected so that
    /// one position cannot fail the whole response, which also carries the crypto balances; a
    /// position that needs a direction fails in [`convert_positions`] instead.
    #[default]
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Deserialize)]
struct AlpacaOrderResponse {
    id: String,
    client_order_id: Option<String>,
    symbol: String,
    qty: Option<String>,
    filled_qty: String,
    /// The average price of the order's fills, when any filled.
    #[serde(default)]
    filled_avg_price: Option<String>,
    /// The order's status: `new`, `filled`, `canceled`, and so on. Read by the lookup of how an
    /// order ended and from the response to placing one. Optional so that a response without it
    /// still decodes.
    #[serde(default)]
    status: Option<String>,
    side: String,
    #[serde(rename = "type")]
    order_type: String,
    time_in_force: String,
    limit_price: Option<String>,
    stop_price: Option<String>,
    trail_percent: Option<String>,
    trail_price: Option<String>,
    created_at: String,
    /// When the order last changed state. Nullable in Alpaca's schema, so callers fall back to
    /// `created_at` via [`order_state_time`].
    updated_at: Option<String>,
    /// The order id of the order this one replaces, if it replaces one.
    #[serde(default)]
    replaces: Option<String>,
    /// The order id of the order that replaced this one, once Alpaca has replaced it.
    #[serde(default)]
    replaced_by: Option<String>,
    /// `broker` for an order Alpaca placed itself. Not in Alpaca's documentation, so read as an
    /// open string (see [`origin::origin_of`]).
    #[serde(default)]
    origin: Option<String>,
    /// Why Alpaca placed the order itself, such as `options_expiration`. Not in Alpaca's
    /// documentation; only logged.
    #[serde(default)]
    broker_reason: Option<String>,
    /// The legs of a bracket, OCO or OTO order, each an order of its own. Absent for a simple
    /// order.
    #[serde(default)]
    legs: Option<Vec<AlpacaOrderLeg>>,
}

/// A leg of an Alpaca order, read only for its order id.
#[derive(Debug, Deserialize)]
struct AlpacaOrderLeg {
    id: String,
}

#[derive(Debug, Deserialize)]
struct AlpacaActivity {
    id: String,
    order_id: String,
    symbol: String,
    side: String,
    price: String,
    qty: String,
    transaction_time: String,
    /// The order's cumulative filled quantity as of this execution, as Alpaca reported it --
    /// the same figure the WebSocket path reads from `order.filled_qty`.
    ///
    /// Alpaca's schema lists this on trade activities without qualifying by fill type -- unlike
    /// `leaves_qty`, which it documents as partial-fill-specific. It is parsed as optional
    /// regardless, so an omission degrades to the fallback below rather than discarding the
    /// whole activity.
    cum_qty: Option<String>,
}

/// A non-trade account activity, as Alpaca's activities endpoint serves it: a cash movement such as
/// interest or a fee, read by [`AlpacaClient::fetch_cash_flows`], or an option exercise,
/// assignment or expiry, read by [`AlpacaClient::fetch_option_events`]. A cash flow uses the
/// amount, currency and symbol; an option event uses the quantity, price, symbol and date. Every
/// field but the id and type is optional in Alpaca's schema, so a record missing one still decodes
/// and the conversion decides what it can do without it.
#[derive(Debug, Deserialize)]
struct AlpacaNonTradeActivity {
    id: String,
    activity_type: String,
    #[serde(default)]
    activity_sub_type: Option<String>,
    /// When Alpaca created the activity, which its `after` and `until` filter on. For a fee, this
    /// is typically the day after the trade it was charged on.
    #[serde(default)]
    created_at: Option<String>,
    /// The day the activity occurred or settled, as `YYYY-MM-DD`. A cash flow's time uses
    /// `created_at`, which `after` and `until` filter on. An option event falls back to it when
    /// `created_at` is missing, and pairs the legs of an exercise or assignment by it.
    #[serde(default)]
    date: Option<String>,
    /// Signed: negative when the account paid.
    #[serde(default)]
    net_amount: Option<String>,
    /// Signed: negative when the account sold. Contracts on an option event, or shares on the
    /// share leg (`OPTRD`) of an exercise or assignment.
    #[serde(default)]
    qty: Option<String>,
    /// On the share leg (`OPTRD`) of an exercise or assignment, the strike the shares traded at.
    #[serde(default)]
    price: Option<String>,
    #[serde(default)]
    currency: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
    /// `executed`, `correct` or `canceled`.
    #[serde(default)]
    status: Option<String>,
}

/// The body of an Alpaca error response: `{"code": 40310000, "message": "..."}`.
///
/// `code` is absent from some responses, notably the bare `{"message": "forbidden."}` that a
/// wrong key, secret or host gets.
#[derive(Debug, Deserialize)]
struct AlpacaApiError {
    code: Option<i64>,
    message: String,
}

impl AlpacaApiError {
    /// Decode an error body, keeping the raw text as the message when it is not Alpaca's JSON.
    fn from_body(bytes: &[u8]) -> Self {
        serde_json::from_slice(bytes).unwrap_or_else(|_| Self {
            code: None,
            message: String::from_utf8_lossy(bytes).into_owned(),
        })
    }

    /// Whether this body, on a 404, is Alpaca saying it knows nothing under the id or symbol
    /// asked for: code [`NOT_FOUND`], and not worded [`UNKNOWN_ENDPOINT`], which says the URL is
    /// wrong. See [Not found](AlpacaClient#not-found).
    fn is_not_found(&self) -> bool {
        self.code == Some(NOT_FOUND)
            && !self.message.to_ascii_lowercase().contains(UNKNOWN_ENDPOINT)
    }
}

/// Alpaca's code for something it did not find: an order, asset, option contract or position
/// under the id or symbol asked for. Its API sends it too for a path it serves nothing under,
/// worded [`UNKNOWN_ENDPOINT`].
const NOT_FOUND: i64 = 40_410_000;

/// How Alpaca words a 404 [`NOT_FOUND`] for a path it serves nothing under, lower-cased:
/// "endpoint not found", as its paper API answered `GET /v2/nope` in November 2026.
const UNKNOWN_ENDPOINT: &str = "endpoint not found";

/// The refusal of a 404 that is not Alpaca's answer for an id it knows nothing under (see
/// [`AlpacaApiError::is_not_found`]): [`ApiError::RequestRejected`] naming the answer, cut to 200
/// characters, as the body of a 404 from something other than Alpaca may be a whole page.
fn not_found_refusal(answer: &AlpacaApiError) -> UnindexedApiError {
    let answer = with_alpaca_code(answer.code, answer.message.trim());
    let answer = if answer.is_empty() {
        "no body".to_owned()
    } else {
        answer.chars().take(200).collect()
    };
    ApiError::RequestRejected(format!(
        "Alpaca answered 404 Not Found ({answer}), which is not its answer for an unknown id or \
         symbol, so check the base URL"
    ))
}

// ---------------------------------------------------------------------------
// AlpacaPositionIntent
// ---------------------------------------------------------------------------

/// Explicit position intent for Alpaca order placement.
///
/// Required for options orders; valid (but optional) for equities.
/// Omit entirely for crypto orders (causes 422 Unprocessable Entity).
///
/// Use `AlpacaClient::open_order_with_intent` to supply a specific intent
/// instead of the heuristic mapping used by the `ExecutionClient` trait impl.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlpacaPositionIntent {
    BuyToOpen,
    BuyToClose,
    SellToOpen,
    SellToClose,
}

// ---------------------------------------------------------------------------
// Bracket order types
// ---------------------------------------------------------------------------

/// Take-profit parameters for Alpaca bracket orders.
///
/// The take-profit leg is always a limit order at the specified price.
#[derive(Debug, Serialize)]
struct TakeProfitParams {
    limit_price: String,
}

/// Stop-loss parameters for Alpaca bracket orders.
///
/// When `limit_price` is `None`, the stop-loss is a stop (market) order.
/// When `limit_price` is `Some`, the stop-loss becomes a stop-limit order.
#[derive(Debug, Serialize)]
struct StopLossParams {
    stop_price: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_price: Option<String>,
}

/// Request to place a bracket order (entry + take-profit + stop-loss).
///
/// A bracket order consists of three linked orders submitted in a single request:
/// 1. **Entry**: Limit order to enter the position
/// 2. **Take Profit**: Limit order to exit at profit target
/// 3. **Stop Loss**: Stop or stop-limit order to exit at loss limit
///
/// When either the take-profit or stop-loss fills, Alpaca automatically cancels
/// the other leg.
///
/// # Constraints
///
/// - `time_in_force` must be `Day` or `GoodUntilCancelled` (no extended hours)
/// - Entry order type is always `Limit`
/// - Take-profit is always a `Limit` order
/// - Stop-loss is a `Stop` order (or `StopLimit` if `stop_loss_limit_price` is set)
///
/// # Example
///
/// ```ignore
/// let request = AlpacaBracketOrderRequest::new(
///     "AAPL".into(),
///     StrategyId::new("momentum"),
///     ClientOrderId::new("bracket-001"),
///     Side::Buy,
///     dec!(10),
///     dec!(150.00),  // entry
///     dec!(160.00),  // take profit
///     dec!(145.00),  // stop loss
///     TimeInForce::GoodUntilCancelled { post_only: false },
/// );
/// // For stop-limit SL: .with_stop_loss_limit_price(dec!(144.00))
/// let result = client.open_bracket_order(request).await;
/// ```
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct AlpacaBracketOrderRequest {
    /// Instrument to trade.
    pub instrument: InstrumentNameExchange,
    /// Strategy identifier for order correlation.
    pub strategy: StrategyId,
    /// Client order ID for the parent (entry) order.
    pub cid: ClientOrderId,
    /// Buy or Sell for the entry order (exits use opposite side).
    pub side: Side,
    /// Number of shares/contracts.
    pub quantity: Decimal,
    /// Entry limit price.
    pub entry_price: Decimal,
    /// Take-profit limit price.
    pub take_profit_price: Decimal,
    /// Stop-loss trigger price.
    pub stop_loss_price: Decimal,
    /// Optional stop-loss limit price. When set, makes the stop-loss a stop-limit order.
    pub stop_loss_limit_price: Option<Decimal>,
    /// Time-in-force for all legs. Must be `Day` or `GoodUntilCancelled`.
    pub time_in_force: TimeInForce,
}

impl AlpacaBracketOrderRequest {
    /// Create a new bracket order request.
    ///
    /// For a stop-limit stop-loss leg, chain `.with_stop_loss_limit_price()`.
    #[allow(clippy::too_many_arguments)] // Bracket orders inherently need many params
    pub fn new(
        instrument: InstrumentNameExchange,
        strategy: StrategyId,
        cid: ClientOrderId,
        side: Side,
        quantity: Decimal,
        entry_price: Decimal,
        take_profit_price: Decimal,
        stop_loss_price: Decimal,
        time_in_force: TimeInForce,
    ) -> Self {
        Self {
            instrument,
            strategy,
            cid,
            side,
            quantity,
            entry_price,
            take_profit_price,
            stop_loss_price,
            stop_loss_limit_price: None,
            time_in_force,
        }
    }

    /// Set the stop-loss limit price, converting the SL leg to a stop-limit order.
    #[must_use]
    pub fn with_stop_loss_limit_price(mut self, price: Decimal) -> Self {
        self.stop_loss_limit_price = Some(price);
        self
    }
}

/// Result of placing an Alpaca bracket order.
///
/// Contains the parent order with its state. The take-profit and stop-loss legs
/// are managed by Alpaca and their status can be queried via `fetch_open_orders`.
///
/// # Note
///
/// Unlike IBKR which returns three separate orders, Alpaca's bracket API returns
/// a single parent order. The child legs (TP/SL) are implicitly created and linked
/// by Alpaca. Use `fetch_open_orders` to retrieve all legs after placement.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct AlpacaBracketOrderResult {
    /// Parent (entry) order with its current state.
    pub parent: Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState>,
}

// ---------------------------------------------------------------------------
// REST order request body
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
struct AlpacaOrderRequest<'a> {
    symbol: &'a str,
    qty: String,
    side: &'static str,
    #[serde(rename = "type")]
    order_type: &'static str,
    time_in_force: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    trail_percent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    trail_price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_order_id: Option<&'a str>,
    // position_intent: heuristic mapping (buy→buy_to_open, sell→sell_to_close).
    // Correct for directional long-only strategies. Omit for exchanges/asset
    // classes that don't require it (stocks/crypto ignore this field).
    #[serde(skip_serializing_if = "Option::is_none")]
    position_intent: Option<AlpacaPositionIntent>,
    // Bracket order fields (order_class, take_profit, stop_loss).
    // Set order_class to "bracket" and populate TP/SL for bracket orders.
    #[serde(skip_serializing_if = "Option::is_none")]
    order_class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    take_profit: Option<TakeProfitParams>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_loss: Option<StopLossParams>,
}

// ---------------------------------------------------------------------------
// WebSocket message types
// ---------------------------------------------------------------------------

/// Outer container for all Alpaca stream messages.
///
/// `data` is kept as a [`serde_json::value::RawValue`] to avoid allocating a full DOM tree
/// for heartbeats and auth/listening acks that never reach `AlpacaTradeUpdate` parsing.
#[derive(Debug, Deserialize)]
struct AlpacaStreamMessage<'a> {
    // Short well-known values ("trade_updates", "listening", "authorization")
    // all fit inline in SmolStr — avoids one heap alloc per WS message.
    stream: SmolStr,
    #[serde(borrow)]
    data: &'a serde_json::value::RawValue,
}

/// Parsed payload of a `trade_updates` event.
///
/// Numeric and timestamp fields borrow directly from the `RawValue` input buffer
/// (`#[serde(borrow)]`), propagating the zero-copy design of `AlpacaStreamMessage`.
/// This eliminates 4–6 heap allocations per fill event. The borrow is valid because
/// Alpaca's numeric and timestamp strings, and its execution ids (UUIDs), contain no JSON escape
/// sequences.
#[derive(Debug, Deserialize)]
struct AlpacaTradeUpdate<'a> {
    // Short event tag ("fill", "partial_fill", "new", ...) — fits inline.
    event: SmolStr,
    #[serde(borrow)]
    order: AlpacaOrderWs<'a>,
    /// Fill price for this specific execution (None for non-fill events).
    #[serde(borrow)]
    price: Option<&'a str>,
    /// Quantity for this specific execution (None for non-fill events).
    #[serde(borrow)]
    qty: Option<&'a str>,
    #[serde(borrow)]
    timestamp: Option<&'a str>,
    /// Alpaca's id for this event. On a fill it is the execution's id, the same as the UUID after
    /// `::` in that fill's FILL activity id (see [`activity_execution_id`]), so it is the fill's
    /// [`TradeId`] on every path. On a `trade_correct` it is taken as the corrected execution's id.
    #[serde(borrow)]
    execution_id: Option<&'a str>,
    /// On `trade_bust` and `trade_correct` only: the `execution_id` of the fill busted or
    /// corrected, per Alpaca's Broker API schema (`TradeUpdateEventV2`). The Trading API's docs do
    /// not list either event, so this is unverified against a real frame.
    #[serde(borrow)]
    previous_execution_id: Option<&'a str>,
}

/// Order state embedded in a `trade_updates` WebSocket event.
#[derive(Debug, Deserialize)]
struct AlpacaOrderWs<'a> {
    // UUIDs (36 chars) heap-allocate in SmolStr, but using SmolStr directly avoids
    // an intermediate String allocation when serde deserialises the field.
    id: SmolStr,
    client_order_id: Option<SmolStr>,
    // Ticker symbols ("AAPL", "BTC/USD") fit inline in SmolStr (≤23 bytes),
    // eliminating the heap allocation entirely for most symbols.
    symbol: SmolStr,
    #[serde(borrow)]
    qty: Option<&'a str>,
    // Alpaca guarantees `filled_qty` for fill/partial_fill and most lifecycle
    // events, but some event types (e.g. `rejected`) may omit the field.
    // Using Option avoids a deserialization failure that would silently drop
    // the event. A snapshot of a live order reads its absence as nothing filled
    // yet; a cancel reads it as unknown; the dedup key, and a fill's fallback trade id, read it
    // as "0".
    #[serde(borrow)]
    filled_qty: Option<&'a str>,
    // Short enums ("buy"/"sell", "market"/"limit"/..., "day"/"gtc"/..., status)
    // — all fit inline in SmolStr.
    side: SmolStr,
    #[serde(rename = "type")]
    order_type: SmolStr,
    time_in_force: SmolStr,
    #[serde(borrow)]
    limit_price: Option<&'a str>,
    #[serde(borrow)]
    stop_price: Option<&'a str>,
    #[serde(borrow)]
    trail_percent: Option<&'a str>,
    #[serde(borrow)]
    trail_price: Option<&'a str>,
    status: SmolStr,
    /// When the order last changed, as of this event. Read only for an event without a readable
    /// `timestamp`, as the nearest time the venue stamped.
    #[serde(borrow, default)]
    updated_at: Option<&'a str>,
    /// The order id of the order this one replaces, on every event of a replacement.
    #[serde(default)]
    replaces: Option<SmolStr>,
    /// The order id of the order replacing this one, from its `pending_replace` on.
    #[serde(default)]
    replaced_by: Option<SmolStr>,
}

// ---------------------------------------------------------------------------
// AlpacaClient
// ---------------------------------------------------------------------------

/// Alpaca execution client supporting options, equities, and crypto via the
/// single unified Alpaca trading API.
///
/// All three asset classes share the same REST and WebSocket endpoints. The
/// key behavioral differences handled transparently:
/// - Options: `position_intent` field is required (detected by OCC symbol format)
/// - Crypto: `position_intent` is omitted (not a valid field for crypto orders);
///   fractional quantities are supported natively via `Decimal::to_string()`
/// - Equities: `position_intent` is valid but optional for long-only strategies
///
/// # Rate limits
/// Once a response reports no requests left in the current window (`X-Ratelimit-Remaining: 0`),
/// every request, orders included, waits until the window resets (`X-Ratelimit-Reset`, at most a
/// minute away), so it is not refused. A 429 waits the same way, for the wait Alpaca gives or a
/// minute without one, and is retried. Once the retries are exhausted the request fails with
/// [`ApiError::RateLimit`], carrying that wait, and later requests still wait for it.
///
/// # Redirects
/// The client does not follow HTTP redirects. Its key and secret travel in custom headers, which
/// a followed redirect would hand to whatever host it names, and a 301 or 302 would turn an order
/// `POST` into a `GET`. A 3xx answer fails the request with [`ApiError::RequestRejected`], naming
/// the status and the target URL without its query; an order so answered was not placed. Alpaca's
/// API is not expected to redirect, so a 3xx most likely means a wrong base URL (for example
/// `http://` rather than `https://`) or something between the client and Alpaca.
///
/// # Not found
/// A lookup reads Alpaca's not-found answer, a 404 with code `40410000`, as Alpaca knowing nothing
/// under the id or symbol asked for: an unknown order, asset or option contract. Any other 404
/// fails the request with [`ApiError::RequestRejected`], naming the answer: one without that code,
/// and one worded "endpoint not found", which Alpaca sends for a path it serves nothing under.
/// Either most likely means a wrong base URL or something between the client and Alpaca, so it is
/// not read as an order or listing that does not exist.
///
/// A cancel follows the same rule: Alpaca's not-found answer fails it with
/// [`ApiError::OrderRejected`] saying the order was not found, and any other 404 with
/// [`ApiError::RequestRejected`] as above.
///
/// # Instrument lookups
/// Names match Alpaca's symbols ignoring case, and what a read finds is reported under Alpaca's
/// symbol. Before [`account_snapshot`](ExecutionClient::account_snapshot),
/// [`fetch_open_orders`](ExecutionClient::fetch_open_orders) or
/// [`fetch_trades`](ExecutionClient::fetch_trades) reads anything, it checks that Alpaca lists
/// each requested instrument, and fails with [`ApiError::InstrumentInvalid`] on the first it does
/// not, rather than reporting it flat and orderless without having looked.
///
/// - **Lookups.** A name not yet known is looked up upper-cased, as Alpaca's lookups match case:
///   an OCC symbol with `GET /v2/options/contracts/{symbol}`, any other with
///   `GET /v2/assets/{symbol}`, up to 8 at a time. Each costs one request against the account's
///   rate limit, which orders share (200 a minute by default). A first read naming more names
///   than the window has left uses it up: the rest of its lookups, and every order, then wait for
///   the window to reset (see "Rate limits"). A caller with a large universe can spread its first
///   reads, or read with fewer instruments at a time.
/// - **Not listed.** Alpaca's [not-found answer](AlpacaClient#not-found), or a listing under
///   another symbol: `GET /v2/assets/BTCUSD` finds
///   `BTC/USD`, but orders and trades on that pair are reported as `BTC/USD`, so `BTCUSD` is
///   refused, and the error names the symbol to use. A failed lookup fails the read.
/// - **Listed.** An asset or contract counts as listed whatever its status, so an inactive asset
///   or an expired contract can still be read. A listed name is remembered for the client's
///   life, by every clone, and not looked up again; one not listed is looked up again on each
///   read naming it.
/// - **Expired contracts in [`fetch_trades`](ExecutionClient::fetch_trades).** Alpaca does not
///   keep every expired contract: in November 2026 it still found one that expired in January
///   2024, but not one that expired in January 2023. So `fetch_trades` does not look up an OCC
///   symbol whose expiry, read from the symbol, is before today (UTC): it reads that contract's
///   trades, matched ignoring case, as for any other name. A misspelt past contract therefore
///   reads as having no trades rather than being refused. A contract expiring today or later is
///   looked up, and [`account_snapshot`](ExecutionClient::account_snapshot) and
///   [`fetch_open_orders`](ExecutionClient::fetch_open_orders) look up every name, so they refuse
///   a contract Alpaca no longer keeps.
///
/// # Fees, interest and borrow fees
/// Every [`Trade`] this client reports carries zero fees. Equities and options trade without
/// commission. Alpaca's fill events carry no fee for crypto either: it is taken from the asset
/// the trade credits, so it shows only in that asset's balance.
///
/// Alpaca posts its other charges, such as margin interest and fees, to the account's cash as
/// account activities. A USD balance's `total` is that cash, so it includes a charge once Alpaca
/// has posted it. [`ExecutionClient::account_stream`] delivers none of them, nor any balance:
/// Alpaca streams neither. [`AlpacaClient::fetch_cash_flows`] reads them on request. PnL computed
/// from fills excludes them.
///
/// Cloning is cheap: all inner state is behind `Arc`.
#[derive(Clone)]
pub struct AlpacaClient {
    config: Arc<AlpacaConfig>,
    /// reqwest client with APCA-API-KEY-ID and APCA-API-SECRET-KEY pre-set as
    /// default headers — every request carries auth automatically.
    http: reqwest::Client,
    rate_limiter: Arc<RateLimitTracker>,
    /// Pre-allocated `/v2/orders` endpoint URL to avoid allocation per request.
    orders_url: String,
    /// The orders seen live and not yet seen end, which a reconnect asks about. Shared by every
    /// clone and every account stream, since an order placed through one ends on any of them.
    known_live: SharedKnownLiveOrders,
    /// The orders this client placed or saw listed open, whose fills the account stream reports
    /// without reading their origin. Shared by every clone and every account stream.
    placed: PlacedOrders,
    /// The orders this client has asked Alpaca to cancel, whose `canceled` the account stream and
    /// the lookups of an ended order report as [`EndReason::Requested`]. Shared by every clone and
    /// every account stream.
    cancels: CancelsRequested,
    /// The amends this client has sent, and what the account stream has shown of them. Shared by
    /// every clone and every account stream.
    amends: Amends,
    /// The symbols a lookup found Alpaca lists, upper-cased, so a filtered read asks about each
    /// name once per client. Shared by every clone. Only listings are kept: a name Alpaca did not
    /// list is asked about again, in case it has been listed since.
    listed: Arc<parking_lot::Mutex<fnv::FnvHashSet<SmolStr>>>,
}

impl std::fmt::Debug for AlpacaClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlpacaClient")
            .field("paper", &self.config.paper)
            .finish_non_exhaustive()
    }
}

impl AlpacaClient {
    /// The time in force Alpaca takes for a US options order: `day` and `gtc`, without post-only.
    /// This client refuses any other with [`OrderError::UnsupportedTimeInForce`] before sending
    /// the order.
    ///
    /// The same set configures a simulated venue to refuse what Alpaca refuses, through
    /// [`TimeInForceRules`](crate::client::mock::TimeInForceRules).
    pub const OPTION_TIME_IN_FORCE: &'static [TimeInForceKind] = &[
        TimeInForceKind::GoodUntilEndOfDay,
        TimeInForceKind::GoodUntilCancelled,
    ];

    /// The time in force Alpaca takes for a crypto order: `gtc`, without post-only, and `ioc`.
    /// This client refuses any other with [`OrderError::UnsupportedTimeInForce`] before sending
    /// the order.
    ///
    /// A simulated venue standing in for Alpaca crypto alone can take this set as its rule for
    /// `Spot` instruments, through
    /// [`TimeInForceRules`](crate::client::mock::TimeInForceRules). One that also trades equities
    /// cannot, because both are `Spot` there.
    pub const CRYPTO_TIME_IN_FORCE: &'static [TimeInForceKind] = &[
        TimeInForceKind::GoodUntilCancelled,
        TimeInForceKind::ImmediateOrCancel,
    ];

    /// Build a `reqwest::Client` with Alpaca auth headers pre-set, which does not follow
    /// redirects.
    ///
    /// # Panics
    ///
    /// Panics if the API key or secret contains characters that are invalid
    /// in an HTTP header value (non-ASCII or control characters).
    #[allow(clippy::expect_used)] // Documented panic: invalid credentials detected at startup
    fn build_http(config: &AlpacaConfig) -> reqwest::Client {
        use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
        let mut headers = HeaderMap::new();
        // HTTP header names are case-insensitive; use lowercase per HTTP/2 convention.
        headers.insert(
            HeaderName::from_static("apca-api-key-id"),
            HeaderValue::from_str(&config.api_key)
                .expect("Alpaca API key contains invalid header characters"),
        );
        headers.insert(
            HeaderName::from_static("apca-api-secret-key"),
            HeaderValue::from_str(&config.secret_key)
                .expect("Alpaca secret key contains invalid header characters"),
        );
        let builder = reqwest::Client::builder()
            .default_headers(headers)
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(config.request_timeout)
            // reqwest's default follows up to 10 redirects, and on one to another host strips
            // only the standard credential headers (`Authorization`, `Cookie`, ...): the key and
            // secret above are custom headers, so they would go to whatever host Alpaca's answer
            // named. A 301 or 302 would also turn an order `POST` into a `GET`. A 3xx is
            // therefore returned unfollowed, and `send_rate_limited` refuses it.
            .redirect(reqwest::redirect::Policy::none());
        // After the defaults above, so a connect timeout in the options replaces `CONNECT_TIMEOUT`.
        config
            .network
            .apply_to_reqwest(builder)
            .build()
            .expect("failed to build reqwest client for Alpaca")
    }

    fn base_url(&self) -> &str {
        self.config.rest_base_url()
    }

    /// Hold each of `orders` as live, for a reconnect to ask about if the stream misses its end.
    fn remember_live<'a>(
        &self,
        orders: impl IntoIterator<Item = &'a Order<ExchangeId, InstrumentNameExchange, Open>>,
    ) {
        let mut known = self.known_live.lock();
        for order in orders {
            known.live(&order.key, order.quantity, order.kind, &order.state);
        }
    }

    /// Remember the orders of `listed`, a listing of open orders, that Alpaca did not place
    /// itself, so the account stream does not read the origin of their fills. One it placed
    /// itself is read at its first fill, as the listing's answer is not kept.
    fn remember_listed(&self, listed: &[AlpacaOrderResponse]) {
        self.placed.insert(
            listed
                .iter()
                .filter(|order| origin::origin_of(order.origin.as_deref()) == TradeOrigin::Order)
                .map(|order| order.id.as_str()),
        );
    }

    /// Fail with [`ApiError::InstrumentInvalid`] on the first of `instruments` Alpaca does not
    /// list under that name, ignoring case. A read filtered to it would otherwise report it flat
    /// and orderless without having looked, and a crypto pair named without its `/` would miss
    /// the pair's orders and trades, which Alpaca reports under `BASE/QUOTE`.
    ///
    /// Each name not yet known is looked up once, upper-cased, as Alpaca's lookups match case:
    /// an OCC symbol with `GET /v2/options/contracts/{symbol}`, any other with
    /// `GET /v2/assets/{symbol}`, up to [`LISTING_LOOKUPS_IN_FLIGHT`] at a time. Alpaca's
    /// not-found answer is not listed. So is a listing under another symbol, as
    /// `GET /v2/assets/BTCUSD` finds `BTC/USD`. A listed asset or contract counts whatever its
    /// status, an expired contract included, as orders and trades on it can still be read. A
    /// lookup that fails fails the read.
    ///
    /// With `expired_before` set, an OCC symbol whose expiry is before that date is not looked up,
    /// nor remembered as listed: Alpaca drops long-expired contracts, and a read that must not
    /// refuse them passes the day it is read (see the struct docs, "Instrument lookups").
    async fn check_listed(
        &self,
        instruments: &[InstrumentNameExchange],
        expired_before: Option<Date>,
    ) -> Result<(), UnindexedClientError> {
        let unknown: Vec<(InstrumentNameExchange, SmolStr)> = {
            let listed = self.listed.lock();
            let mut asked = fnv::FnvHashSet::default();
            instruments
                .iter()
                .filter_map(|instrument| {
                    let symbol = SmolStr::from(upper_symbol(instrument.name().as_str()));
                    // Listed first: it is the cheaper check, and a listed symbol needs no parse.
                    let to_look_up = !listed.contains(&symbol)
                        && !expired_before.is_some_and(|day| expires_before(&symbol, day));
                    (to_look_up && asked.insert(symbol.clone()))
                        .then(|| (instrument.clone(), symbol))
                })
                .collect()
        };
        let lookups = unknown
            .into_iter()
            .map(|(instrument, symbol)| self.look_up_listing(instrument, symbol));
        futures::stream::iter(lookups)
            // In order, so the error is the first refused instrument's whatever the timing.
            .buffered(LISTING_LOOKUPS_IN_FLIGHT)
            .try_collect()
            .await
    }

    /// Whether Alpaca lists `symbol`, the upper-cased name of `instrument`, remembering it when it
    /// does; see [`check_listed`](Self::check_listed).
    async fn look_up_listing(
        &self,
        instrument: InstrumentNameExchange,
        symbol: SmolStr,
    ) -> Result<(), UnindexedClientError> {
        // A URL path drops a `.` or `..` segment and keeps an empty one, so the lookup would read
        // another endpoint, such as the list of every asset. Alpaca lists nothing under these.
        if matches!(symbol.as_str(), "" | "." | "..") {
            return Err(instrument_invalid(
                &instrument,
                "Alpaca lists nothing under an empty name, `.` or `..`",
            ));
        }
        let url = if is_occ_symbol(&symbol) {
            rest_url(self.base_url(), &["v2", "options", "contracts", &symbol])
        } else {
            rest_url(self.base_url(), &["v2", "assets", &symbol])
        }?;
        let found: Option<AlpacaListing> =
            rest_lookup_with_retry(&self.rate_limiter, || self.http.get(url.clone())).await?;
        match found {
            None => Err(instrument_invalid(
                &instrument,
                "Alpaca lists no asset or option contract under this symbol",
            )),
            Some(listing) if listing.symbol.eq_ignore_ascii_case(&symbol) => {
                self.listed.lock().insert(symbol);
                Ok(())
            }
            Some(listing) => Err(instrument_invalid(
                &instrument,
                &format!("Alpaca lists this as {}: name it so", listing.symbol),
            )),
        }
    }
}

/// How many listing lookups [`AlpacaClient::check_listed`] runs at once.
const LISTING_LOOKUPS_IN_FLIGHT: usize = 8;

/// The field of `GET /v2/assets/{symbol}` and `GET /v2/options/contracts/{symbol}` that
/// [`AlpacaClient::check_listed`] reads: the symbol Alpaca lists the asset or contract under.
#[derive(Debug, Deserialize)]
struct AlpacaListing {
    symbol: SmolStr,
}

// ---------------------------------------------------------------------------
// REST helper: rate-limited request with retry
// ---------------------------------------------------------------------------

/// How long Alpaca asks a rate-limited client to wait, from a 429's headers.
///
/// `Retry-After`, a delay in seconds, when present: taken as given, zero included, and not read in
/// its HTTP-date form. Otherwise `X-RateLimit-Reset`, which Alpaca documents: a Unix timestamp in
/// seconds, read as the time from now until then, at least 1 s so a reset already past never
/// busy-loops. `None` when neither header is readable; callers fall back to
/// [`DEFAULT_RATE_LIMIT_DELAY_SECS`].
///
/// Either is capped at [`DEFAULT_RATE_LIMIT_DELAY_SECS`], the length of Alpaca's window: a longer
/// wait is a bad header or clock skew, and must not hold orders back for longer, nor overflow the
/// cooldown's deadline.
///
/// The data crate's Alpaca REST client reads a 429 by the same rule.
fn parse_rate_limit_delay(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<u64>().ok())
    };

    let seconds = match header("retry-after") {
        Some(seconds) => seconds,
        None => {
            let reset = header("x-ratelimit-reset")?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            reset.saturating_sub(now).max(1)
        }
    };
    Some(Duration::from_secs(
        seconds.min(DEFAULT_RATE_LIMIT_DELAY_SECS),
    ))
}

/// Pause every request until the window resets when a response reports none remaining in it.
///
/// The pause is at most [`DEFAULT_RATE_LIMIT_DELAY_SECS`], the length of Alpaca's window, as
/// [`parse_rate_limit_delay`] caps it. Call on
/// any response except a 429, which sets its own cooldown. Without an
/// `X-Ratelimit-Reset` there is nothing to pause until, so the next request goes ahead and a 429,
/// if it comes, backs off.
fn observe_rate_limit_remaining(
    rate_limiter: &RateLimitTracker,
    headers: &reqwest::header::HeaderMap,
) {
    let exhausted = headers
        .get("x-ratelimit-remaining")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u32>().ok())
        == Some(0);
    if !exhausted {
        return;
    }
    match parse_rate_limit_delay(headers) {
        Some(reset) => rate_limiter.on_bucket_exhausted(reset),
        None => debug!(
            "Alpaca REST rate-limit window exhausted (X-Ratelimit-Remaining: 0) without X-Ratelimit-Reset"
        ),
    }
}

/// Why [`send_rate_limited`] has no response for its caller to read.
#[derive(Debug)]
enum SendFailure {
    /// The request failed in transport, or ran past [`AlpacaConfig::request_timeout`]. The
    /// caller names it with [`transport_error`].
    Transport(reqwest::Error),
    /// The request was refused before its answer could be read: a 429 on every attempt
    /// ([`ApiError::RateLimit`], with the last one's wait where its headers gave one), or a
    /// redirect, which is not followed ([`ApiError::RequestRejected`]; see [`redirect_refusal`]).
    Refused(UnindexedApiError),
}

/// Sends a request, waiting out a rate-limit pause first and retrying a 429, and returns the first
/// response that is not a 429 or a redirect, its body unread.
///
/// A redirect (3xx) is refused, not followed, with [`ApiError::RequestRejected`] from
/// [`redirect_refusal`]: the client is built with redirects off, see
/// [`AlpacaClient::build_http`].
///
/// The `build_request` closure is called on every attempt so the caller doesn't
/// need a clone of `RequestBuilder` (which may not be cloneable with streaming bodies).
/// For GET/POST/DELETE with fixed bodies, the closure is a cheap re-construction.
///
/// On HTTP 429, reads the cooldown with [`parse_rate_limit_delay`] and retries up to
/// `MAX_RATE_LIMIT_ATTEMPTS - 1` times. Every 429, the last included, pauses later requests for
/// that cooldown, so a caller handed [`ApiError::RateLimit`] does not meet the same refusal on its
/// next call. Any other response reporting
/// `X-Ratelimit-Remaining: 0` pauses later requests until that reset; see
/// [`observe_rate_limit_remaining`].
///
/// `what` names the request in the log, such as "Alpaca REST request".
async fn send_rate_limited(
    rate_limiter: &RateLimitTracker,
    mut build_request: impl FnMut() -> reqwest::RequestBuilder,
    what: &'static str,
) -> Result<reqwest::Response, SendFailure> {
    for attempt in 0..MAX_RATE_LIMIT_ATTEMPTS {
        rate_limiter.wait_if_blocked().await;
        let response = build_request()
            .send()
            .await
            .map_err(SendFailure::Transport)?;

        if response.status() != reqwest::StatusCode::TOO_MANY_REQUESTS {
            observe_rate_limit_remaining(rate_limiter, response.headers());
            if response.status().is_redirection() {
                return Err(SendFailure::Refused(redirect_refusal(&response)));
            }
            return Ok(response);
        }

        let reset_delay = parse_rate_limit_delay(response.headers());
        // Every refusal pauses the client, the last included, so the next request waits too.
        rate_limiter.on_rate_limited(reset_delay);

        if attempt + 1 < MAX_RATE_LIMIT_ATTEMPTS {
            warn!(
                what,
                attempt = attempt + 1,
                max_attempts = MAX_RATE_LIMIT_ATTEMPTS,
                "Alpaca rate-limited the request (429), retrying"
            );
            continue;
        }

        warn!(
            what,
            max_attempts = MAX_RATE_LIMIT_ATTEMPTS,
            "Alpaca rate-limit retries exhausted"
        );
        return Err(SendFailure::Refused(ApiError::rate_limited(reset_delay)));
    }
    unreachable!("Alpaca rate-limit retry loop exited without returning")
}

/// The refusal of a redirect `response`: [`ApiError::RequestRejected`] naming its status and the
/// URL its `Location` header points to, if it has one that resolves.
///
/// The target is shown without its query, fragment or user info, which can carry a token. A
/// redirect answers in place of the request, so the request was not carried out: an order so
/// answered was not placed, and a retry meets the same redirect.
fn redirect_refusal(response: &reqwest::Response) -> UnindexedApiError {
    let target = response
        .headers()
        .get(reqwest::header::LOCATION)
        .and_then(|location| location.to_str().ok())
        .and_then(|location| response.url().join(location).ok())
        .map(|mut target| {
            target.set_query(None);
            target.set_fragment(None);
            // Both fail only for a URL that cannot hold user info, which then has none.
            let _ = target.set_username("");
            let _ = target.set_password(None);
            target
        });
    let status = response.status();
    ApiError::RequestRejected(match target {
        Some(target) => format!(
            "Alpaca answered {status}, redirecting to {target}; redirects are not followed, so check \
             the base URL"
        ),
        None => format!(
            "Alpaca answered {status} without a usable Location; redirects are not followed, so \
             check the base URL"
        ),
    })
}

/// Execute a REST request with rate-limit awareness and retry, and decode its body: see
/// [`send_rate_limited`] for how it waits and retries.
///
/// # Errors
///
/// - [`UnindexedClientError::Connectivity`]: the request or its body read failed, or a 5xx.
/// - [`UnindexedClientError::Api`]: a 4xx, classified by [`parse_api_error`], 429 retries
///   exhausted ([`ApiError::RateLimit`], with Alpaca's wait when its headers give one), a
///   redirect ([`ApiError::RequestRejected`], see [`redirect_refusal`]), or a 404 that is not
///   Alpaca's not-found answer ([`ApiError::RequestRejected`], see [`not_found_refusal`]).
/// - [`UnindexedClientError::Internal`]: a 2xx body that does not decode into `T`, or a 204 on a
///   call that expects a body. Retrying returns the same answer.
async fn rest_with_retry<T>(
    rate_limiter: &RateLimitTracker,
    build_request: impl FnMut() -> reqwest::RequestBuilder,
) -> Result<T, UnindexedClientError>
where
    T: for<'de> Deserialize<'de>,
{
    match rest_request(rate_limiter, build_request).await? {
        Fetched::Found(value) => Ok(value),
        Fetched::NotFound(message) => Err(UnindexedClientError::Api(parse_api_error(
            reqwest::StatusCode::NOT_FOUND,
            None,
            &message,
        ))),
    }
}

/// [`rest_with_retry`] for a lookup by id: Alpaca's not-found answer is `Ok(None)`, Alpaca knowing
/// nothing under the id asked for, rather than an error. Any other 404 still fails, as
/// [`rest_with_retry`] says.
async fn rest_lookup_with_retry<T>(
    rate_limiter: &RateLimitTracker,
    build_request: impl FnMut() -> reqwest::RequestBuilder,
) -> Result<Option<T>, UnindexedClientError>
where
    T: for<'de> Deserialize<'de>,
{
    match rest_request(rate_limiter, build_request).await? {
        Fetched::Found(value) => Ok(Some(value)),
        Fetched::NotFound(_) => Ok(None),
    }
}

/// What [`rest_request`] got back from a request that did not fail.
#[derive(Debug)]
enum Fetched<T> {
    /// A 2xx body, decoded.
    Found(T),
    /// Alpaca's not-found answer (see [`AlpacaApiError::is_not_found`]), with its message.
    NotFound(String),
}

/// [`rest_with_retry`] and [`rest_lookup_with_retry`], which differ only in how they read Alpaca's
/// not-found answer.
async fn rest_request<T>(
    rate_limiter: &RateLimitTracker,
    build_request: impl FnMut() -> reqwest::RequestBuilder,
) -> Result<Fetched<T>, UnindexedClientError>
where
    T: for<'de> Deserialize<'de>,
{
    let response = send_rate_limited(rate_limiter, build_request, "Alpaca REST request")
        .await
        .map_err(|failure| match failure {
            SendFailure::Transport(error) => UnindexedClientError::Connectivity(transport_error(
                "Alpaca REST request failed",
                &error,
            )),
            SendFailure::Refused(error) => UnindexedClientError::Api(error),
        })?;
    let status = response.status();

    // 204 No Content is only valid for DELETE endpoints; use rest_delete_with_retry
    // for those. Reaching here for a 204 indicates API misuse — return a clear error
    // rather than a misleading "EOF while parsing" JSON failure. A retry cannot fix it.
    if status == reqwest::StatusCode::NO_CONTENT {
        return Err(UnindexedClientError::Internal(
            "Alpaca REST returned 204 No Content — use rest_delete_with_retry for DELETE endpoints"
                .to_string(),
        ));
    }

    let bytes = response.bytes().await.map_err(|e| {
        UnindexedClientError::Connectivity(transport_error("Alpaca REST read body failed", &e))
    })?;

    // A 2xx body that does not fit the model is not transient: retrying returns the same
    // body. An order path must still treat it as status unknown; see `order_post_error`.
    if status.is_success() {
        return serde_json::from_slice::<T>(&bytes)
            .map(Fetched::Found)
            .map_err(|e| {
                UnindexedClientError::Internal(format!(
                    "Alpaca REST JSON parse error ({status}): {e} | body: {}",
                    String::from_utf8_lossy(&bytes)
                        .chars()
                        .take(200)
                        .collect::<String>()
                ))
            });
    }

    // Parse API error body for a better error message.
    let api_err = AlpacaApiError::from_body(&bytes);

    // Only Alpaca's own not-found answer says it knows nothing under the id. A 404 without its
    // code, or with its answer for an unknown path, more likely means a wrong base URL, and read
    // as not found it would report an order unknown, or a replacement cancelled, without error.
    if status == reqwest::StatusCode::NOT_FOUND {
        return if api_err.is_not_found() {
            Ok(Fetched::NotFound(api_err.message))
        } else {
            Err(UnindexedClientError::Api(not_found_refusal(&api_err)))
        };
    }

    // 4xx = API-level rejection (wrong parameters, auth failure, insufficient funds).
    // 5xx / other = server-side failure treated as connectivity error.
    // Callers that pattern-match on UnindexedClientError (e.g. open_order_inner) rely
    // on Api(ApiError) to classify business rejections vs connectivity failures.
    //
    // Uses parse_api_error for consistent classification: 422 "insufficient funds"
    // maps to BalanceInsufficient (not generic OrderRejected), enabling callers to
    // trigger balance refresh on insufficient-funds rejections.
    if status.is_client_error() {
        return Err(UnindexedClientError::Api(parse_api_error(
            status,
            api_err.code,
            &api_err.message,
        )));
    }
    Err(connectivity_err(format!(
        "Alpaca REST error {status}: {}",
        api_err.message
    )))
}

/// Execute a DELETE request, returning an order error on rejection.
///
/// Handles 204 No Content (success) and other 4xx (API rejection, see [`parse_cancel_error`]). A
/// 5xx is [`OrderError::Connectivity`], not a rejection: Alpaca may have carried the cancel out
/// before it failed, so the outcome is unknown. A [`OrderError::Rejected`] answer therefore says
/// the cancel was not carried out. A 404 is read as the order not found only when it is Alpaca's
/// not-found answer (see [`AlpacaApiError::is_not_found`]); any other is refused as
/// [`not_found_refusal`] says. It waits and retries, and refuses a redirect, as
/// [`send_rate_limited`] says.
async fn rest_delete_with_retry(
    rate_limiter: &RateLimitTracker,
    build_request: impl FnMut() -> reqwest::RequestBuilder,
) -> Result<(), UnindexedOrderError> {
    let response = send_rate_limited(rate_limiter, build_request, "Alpaca cancel request")
        .await
        .map_err(|failure| match failure {
            SendFailure::Transport(error) => UnindexedOrderError::Connectivity(transport_error(
                "Alpaca cancel request failed",
                &error,
            )),
            SendFailure::Refused(error) => UnindexedOrderError::Rejected(error),
        })?;
    let status = response.status();

    // 204 No Content: cancel succeeded.
    if status.is_success() {
        return Ok(());
    }

    let bytes = response
        .bytes()
        .await
        .inspect_err(
            |e| warn!(%e, %status, "Alpaca cancel_order: failed to read error response body"),
        )
        .unwrap_or_default();
    let api_err = AlpacaApiError::from_body(&bytes);

    // As in `rest_request`: only Alpaca's own not-found answer says it knows no such order. Any
    // other 404 more likely means a wrong base URL, and must not read as an order already gone.
    if status == reqwest::StatusCode::NOT_FOUND && !api_err.is_not_found() {
        return Err(UnindexedOrderError::Rejected(not_found_refusal(&api_err)));
    }

    if status.is_server_error() {
        return Err(UnindexedOrderError::Connectivity(
            ConnectivityError::Socket(format!("Alpaca cancel error {status}: {}", api_err.message)),
        ));
    }

    Err(parse_cancel_error(status, api_err.code, &api_err.message))
}

// ---------------------------------------------------------------------------
// ExecutionClient implementation
// ---------------------------------------------------------------------------

/// What [`AlpacaClient`] amends: price, total quantity and trigger price, any of them and
/// together, by a replace that gives the order a new venue order id and sends it to the back of
/// the queue at its price.
const ALPACA_AMEND: AmendSupport = AmendSupport {
    price: AmendAllowed::Any,
    quantity: AmendAllowed::Any,
    trigger_price: AmendAllowed::Any,
    multi_field: true,
    keeps_id: false,
    priority: AmendPriority::Lost,
};

impl ExecutionClient for AlpacaClient {
    const EXCHANGE: ExchangeId = ExchangeId::AlpacaBroker;

    // Equities and crypto are both `Spot` here — Alpaca settles each as an outright holding, and
    // the client separates them only by symbol shape. `Option` is genuinely routed: the
    // `position_intent` Alpaca requires on options orders is derived from that same shape test,
    // which is `is_options_or_equity_symbol` — a not-a-crypto-pair check (`!symbol.contains('/')`),
    // not OCC format validation. Equities take the branch too, harmlessly: `position_intent` is
    // accepted on an equity order.
    const SUPPORTED_KINDS: &'static [InstrumentKindDiscriminant] = &[
        InstrumentKindDiscriminant::Spot,
        InstrumentKindDiscriminant::Option,
    ];
    type Config = AlpacaConfig;
    type AccountStream = BoxStream<'static, UnindexedAccountEvent>;

    /// # Panics
    ///
    /// Panics if the API key or secret key contains characters invalid in an
    /// HTTP header value.
    fn new(config: Self::Config) -> Self {
        let http = Self::build_http(&config);
        let orders_url = format!("{}/v2/orders", config.rest_base_url());
        Self {
            config: Arc::new(config),
            http,
            rate_limiter: Arc::new(RateLimitTracker::new()),
            orders_url,
            known_live: KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
            placed: PlacedOrders::default(),
            cancels: CancelsRequested::default(),
            amends: Amends::default(),
            listed: Arc::default(),
        }
    }

    /// # Balances and positions
    ///
    /// - **USD**: `total` is the account's `cash`, and `free` the lesser of cash and its
    ///   `non_marginable_buying_power`: cash that can be spent without borrowing. Alpaca's
    ///   buying power figures include the loan value of held stock, so none of them alone is
    ///   free cash. A short sale's proceeds are credited to cash but do not raise buying power,
    ///   so `free` stays below `total` while a short is open. Cash is negative while the account
    ///   borrows on margin, and then `free` is negative too. Account equity is not reported: it
    ///   is cash plus the value of the positions below, so it can be derived.
    /// - **Equities and options**: each holding becomes the
    ///   [`InstrumentAccountSnapshot::position`] of its instrument, [`PositionReport::Open`] with a
    ///   signed [`Position`] (negative for a short), the average entry price and the unrealised
    ///   PnL in USD. An equity or option without a holding is [`PositionReport::Flat`], since
    ///   Alpaca lists every open position. An option's
    ///   entry price is the premium per share of the underlying, as quoted and as orders are
    ///   priced, not per contract. Margin, liquidation price and leverage are `None`, and
    ///   `time_exchange` is the time of the call, since Alpaca does not timestamp positions.
    /// - **Crypto**: each holding is an asset balance of the asset it holds (e.g. `BTC` for the
    ///   position Alpaca lists as `BTCUSD`), in base units. Alpaca crypto is spot-only and cannot
    ///   be sold short, so there is no position to report: its instruments are
    ///   [`PositionReport::Unreported`].
    ///
    /// # Instruments
    ///
    /// A requested name matches Alpaca's symbol ignoring case: the ticker for an equity, the OCC
    /// symbol for an option, and `BASE/QUOTE` for a crypto pair (e.g. `BTC/USD`, the form its
    /// orders use). With `instruments` empty, every instrument that has an open order or a
    /// position gets a snapshot; otherwise each requested one does, under the name requested.
    ///
    /// # Errors
    ///
    /// [`ApiError::InstrumentInvalid`] for a requested instrument Alpaca does not list under that
    /// name, such as an unknown ticker or contract, or a crypto pair named without its `/`
    /// (`BTCUSD`): it was not read, so nothing can be said about it. See
    /// [Instrument lookups](AlpacaClient#instrument-lookups).
    ///
    /// [`ClientError::Internal`](crate::error::ClientError::Internal) when a response does not
    /// decode, or when any non-zero equity or option position, requested or not, has a missing or
    /// unrecognised `side`: its direction cannot be known, and leaving it out would read as flat.
    /// Other request failures are `Connectivity` or `Api`, as for every Alpaca REST call.
    ///
    /// # Rate limit note
    ///
    /// `/v2/positions` is fetched on every call, since it holds both the crypto balances and the
    /// equity and option positions. When USD is requested too (the common startup case),
    /// `/v2/account` is fetched in parallel with it for ~100-300ms latency savings. Under rate
    /// pressure, both requests may hit 429 simultaneously and retry independently. Operators
    /// approaching Alpaca rate limits can request only non-USD assets to skip `/v2/account`.
    async fn account_snapshot(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> Result<UnindexedAccountSnapshot, UnindexedClientError> {
        self.check_listed(instruments, None).await?;
        let base = self.base_url();
        let http = self.http.clone();
        let rl = &self.rate_limiter;

        let wants_usd = assets.is_empty() || assets.iter().any(is_usd);
        let wants_non_usd = assets.is_empty() || assets.iter().any(|a| !is_usd(a));

        // URLs are extracted before the closures to avoid re-allocating on each retry attempt.
        let account_url = format!("{base}/v2/account");
        let positions_url = format!("{base}/v2/positions");
        // The balances' time: the reads describe the account no earlier than this.
        let sent = Timestamp::now();
        let (account, positions): (Option<AlpacaAccount>, Vec<AlpacaPosition>) = tokio::try_join!(
            async {
                if wants_usd {
                    rest_with_retry(rl, || http.get(&account_url))
                        .await
                        .map(Some)
                } else {
                    Ok(None)
                }
            },
            rest_with_retry(rl, || http.get(&positions_url)),
        )?;

        let mut balances = account
            .map(|account| convert_account_to_balances(&account, assets, sent))
            .unwrap_or_default();
        if wants_non_usd {
            balances.extend(convert_positions_to_balances(&positions, assets, sent));
        }

        // Converted before the open orders are fetched, so a position that cannot be converted
        // fails the call without a wasted request.
        let converted_positions = convert_positions(&positions, Timestamp::now())?;
        let open_orders = fetch_raw_open_orders(&http, rl, base, instruments).await?;
        self.remember_listed(&open_orders);

        // Group open orders and positions by instrument symbol.
        let instrument_snapshots =
            build_instrument_snapshots(open_orders, converted_positions, instruments);
        {
            let mut known = self.known_live.lock();
            for order in instrument_snapshots
                .iter()
                .flat_map(|snapshot| &snapshot.orders)
                .map(|report| &report.order)
            {
                if let OrderState::Active(ActiveOrderState::Open(open)) = &order.state {
                    known.live(&order.key, order.quantity, order.kind, open);
                }
            }
        }

        Ok(AccountSnapshot::new(
            ExchangeId::AlpacaBroker,
            balances,
            instrument_snapshots,
        ))
    }

    /// Returns a live stream of account events (fills, order updates).
    ///
    /// # Reconnection
    ///
    /// The stream reconnects by itself when the server closes the connection, the connection
    /// fails, or it carries nothing for a 35 s heartbeat window. Each reconnect recovers the fills
    /// and order endings the stream missed (see below).
    ///
    /// - **Attempts.** A dropped connection, and each reconnect that fails after it, spends one
    ///   attempt: a wait, then a reconnect. A reconnect fails when its connect, authentication or
    ///   `trade_updates` subscribe fails. The waits double from 1 s up to 30 s: 1, 2, 4, 8, 16,
    ///   then 30 s.
    /// - **Reset.** A connection still receiving after 35 s up clears the attempts spent before
    ///   it, so only failures in a row count. A connection the server accepts and closes sooner
    ///   counts as a failed reconnect.
    /// - **Giving up.** Once 10 reconnects in a row have failed, after about three minutes of
    ///   waiting in all, the stream ends with [`AccountEventKind::StreamTerminated`] carrying
    ///   [`ReconnectBudgetExhausted`](crate::error::StreamTerminationReason::ReconnectBudgetExhausted)
    ///   and the last failure. Credentials rejected on every reconnect end it this way too.
    /// - **Opening is not retried.** A failed `account_stream` call returns its error. Whether and
    ///   when to try again is the caller's decision, as it is after the stream ends.
    ///
    /// # Startup race window
    ///
    /// Fills arriving between `account_snapshot` and this method being called by the
    /// caller are not recovered automatically — the WebSocket connection does not exist
    /// yet during that window. Fills that arrive after the connection is established but
    /// before the first poll are buffered in the tungstenite internal buffer and delivered
    /// normally. Callers requiring fill completeness at startup **must** call
    /// [`ExecutionClient::fetch_trades`] with a ~1 s lookback after calling this method.
    ///
    /// This gap also applies on every **reconnect**: during the auth+subscribe handshake
    /// (`connect_and_subscribe`), any `trade_updates` messages that arrive are consumed
    /// by the handshake loop and not forwarded. Fill events in this window are recovered
    /// via the REST activities endpoint, from the last message before the disconnect. How an
    /// order held as live ended in this window is recovered too (see below); a lifecycle event of
    /// any other order, such as `new` for one placed elsewhere, is not.
    ///
    /// The read is placed on Alpaca's clock, as the times Alpaca stamped on the stream's
    /// `trade_updates` events show it, counted on from their arrival on a monotonic clock, so a
    /// host clock ahead of Alpaca's does not start it after fills Alpaca stamped during the
    /// outage. Before the stream's first such event, Alpaca's clock is unknown, and the read
    /// starts 30 s further back to allow for a difference between the clocks.
    ///
    /// # Fill recovery ordering
    ///
    /// After a reconnect, missed fills are recovered from the REST activities endpoint
    /// using `direction=asc` to match the chronological order in which the WS stream
    /// advanced `filled_qty`. A fill both paths deliver is sent once: it is recognised by its
    /// execution id, which the WS frame and the FILL activity both carry.
    ///
    /// A fill lacking that id on either path is recognised instead by `"{order_id}:{cum_qty}"`,
    /// taken from the activity's own `cum_qty`, so it matches the WS path's `filled_qty` by
    /// construction. Only where Alpaca omits `cum_qty` too does that key fall back to
    /// accumulating per-execution qty within the batch. That fallback counts from zero per order,
    /// so it is correct only for an order whose fills lie wholly inside the recovery window, and
    /// it is sensitive to activities arriving out of chronological order (e.g. at pagination
    /// boundaries).
    ///
    /// A recovered fill also carries the order's cumulative filled quantity, so it advances the
    /// order's `filled_quantity` without waiting for a `fetch_open_orders` reconciliation.
    ///
    /// Every fill's [`TradeId`] is Alpaca's execution id, whether the stream, recovery, or
    /// [`ExecutionClient::fetch_trades`] delivers it, so a fill read again by `fetch_trades`
    /// matches the one the stream delivered. A stream fill whose `execution_id` is missing, null
    /// or empty is logged and identified by `"{order_id}:{filled_qty}"` instead.
    ///
    /// The read is made once, with no retry. When it fails, times out, or stops at 5,000 fills,
    /// the stream sends one [`AccountEventKind::FillRecoveryGaveUp`] covering the stream's
    /// `instruments`, or every instrument when that list is empty. A truncated read delivers the
    /// fills it read first, and the event's span starts just before the last of them.
    ///
    /// # Busted and corrected fills
    ///
    /// A `trade_bust` or `trade_correct` is sent as [`AccountEventKind::TradeAmended`], naming
    /// the fill amended by its [`TradeId`]; the fill itself was delivered as first reported and
    /// is not withdrawn. The Trading API documents neither event, so their frames are read per
    /// Alpaca's Broker API schema, and each is also logged whole at `warn!`. One sent while the
    /// stream was disconnected is not recovered.
    ///
    /// # Lifecycle event deduplication
    ///
    /// Order lifecycle events (`new`, `canceled`, `expired`) are **not** deduplicated
    /// across reconnects — only fill events carry a dedup key. After a reconnect, Alpaca
    /// re-delivers lifecycle events for orders that were active at disconnect time.
    /// Specifically, Alpaca re-delivers a `new` event for **every order open at disconnect
    /// time**, not only orders that changed during the gap.
    /// Callers must make [`AccountEventKind::OrderSnapshot`] and
    /// [`AccountEventKind::OrderCancelled`] processing idempotent, or call
    /// [`ExecutionClient::fetch_open_orders`] after each reconnect to reconcile state.
    ///
    /// # Orders that ended while disconnected
    ///
    /// A reconnect also reports how each order the client holds as live ended, where it did, as an
    /// [`AccountEventKind::OrderSnapshot`] of its inactive state: filled (with the average fill
    /// price), cancelled or replaced (as cancelled, with what filled before), expired, or rejected.
    /// Like fill recovery, it covers only the instruments the stream was opened with, or every
    /// instrument when that list is empty. Alpaca's closed-order list filters on when an order was
    /// submitted, so such an order is found by asking about it, not by time.
    ///
    /// An order replaced while the stream was disconnected is followed to the order now standing
    /// for it, which is reported as an [`AccountEventKind::OrderSnapshot`] under its own client
    /// order id, linked to the order held ([`OrderReport::replaces`]: its order id and client
    /// order id), live or ended:
    ///
    /// - **Listed.** A replacement the listing shows names only the order it replaced directly.
    ///   When that is an order held, the replacement is reported linked to it, and the order held
    ///   is not looked up. A replacement further down a chain of replaces is reached by the
    ///   lookup instead.
    /// - **Looked up.** An order held that the lookup finds `replaced` is followed along each
    ///   `replaced_by` with `GET /v2/orders/{id}`, across any number of replaces up to 8, and the
    ///   last order is linked straight to the order held, not to the order before it. A
    ///   replacement Alpaca does not know ([not found](AlpacaClient#not-found)), an order
    ///   `replaced` that names no replacement, or a chain of more than 8 replaces leaves the order
    ///   held reported ended as cancelled, logged at `warn`. A replacement this version cannot
    ///   read leaves the order held, to be asked about again.
    ///
    /// Fills of a replacement that fill recovery reads before the check links it name an order
    /// the reader does not yet know, so they count towards its position and not towards the
    /// order until the link arrives.
    ///
    /// - **Which orders.** The client holds an order as live from the response to placing it,
    ///   from a listing of open orders ([`account_snapshot`](ExecutionClient::account_snapshot),
    ///   [`fetch_open_orders`](ExecutionClient::fetch_open_orders)), and from its live reports on
    ///   any of its account streams, until it sees the order end; a cancel Alpaca has only
    ///   accepted does not end it. A bracket's take-profit and stop-loss legs carry client order
    ///   ids Alpaca assigns, so they are held only once a listing or the stream reports them. It
    ///   holds up to 4,096 orders and forgets the oldest past that, logged at `warn`. An order
    ///   placed outside this client and never listed or reported to it is not covered.
    /// - **Cost.** One `GET /v2/orders?status=open` request listing every instrument with an
    ///   order held, then one `GET /v2/orders:by_client_order_id` for each held order the listing
    ///   no longer shows, 8 at a time, and one `GET /v2/orders/{id}` for each replace followed.
    ///   The reads along one chain of replaces are made one after another, and count towards the
    ///   check's 30 s (see "Failures"). These share the account's rate limit with orders, so
    ///   after an outage in which many held orders ended, the check can hold orders back until the
    ///   window resets (see [Rate limits](AlpacaClient#rate-limits)).
    /// - **Fills first.** The check starts once fill recovery has finished or given up, so an
    ///   order's recovered fills arrive before how it ended. It runs alongside the stream, which
    ///   is read from the start. A fill that brings an order to its full quantity ends it, and
    ///   that order is not reported again.
    /// - **Keys.** Each snapshot carries [`StrategyId::unknown`], since Alpaca records no
    ///   strategy. The engine matches it to the order it tracks by client order id.
    /// - **Failures.** Each order's lookup is settled as it ends. An instrument whose listing or
    ///   lookup fails, or whose check is still running after 30 s, is retried while connected 1,
    ///   2, 4, 8 and 16 minutes later, asking only about the orders still held, then given up,
    ///   logged at `error`; its orders are asked about again at the next reconnect. A listing that
    ///   fails charges every instrument in it. Alpaca lists at most 500 open orders and has no
    ///   pagination for them, so a listing of 500 may be truncated and fails: an account with 500
    ///   or more open orders on the held instruments is not covered. An order Alpaca does not know
    ///   ([not found](AlpacaClient#not-found)) stops being held, logged at `warn`; one still
    ///   live, `done_for_day`, or in a state this version cannot read stays held.
    ///
    /// The same lookup, without following replaces, is public as
    /// [`OrderStatusClient::fetch_ended_orders`].
    ///
    /// # Orders Alpaca replaces
    ///
    /// Alpaca carries out a replace (`PATCH /v2/orders/{id}`), whoever asked for it, as a new order
    /// under a new order id and a new client order id, and names the order it replaces on every
    /// read of it. Observed for a crypto order, its stream sends `pending_replace` on the order
    /// replaced, then the replacement's first event (`accepted`), then `replaced` on the order
    /// replaced. Observed for an equity order, in regular hours, it sends only the `replaced`, and
    /// nothing for the replacement until its next change; the stream then reads the replacement
    /// with `GET /v2/orders/{id}` and reports what it reads as the replacement's first event. The
    /// stream reports the replace as one order going on under new ids:
    ///
    /// - **The replacement.** Each [`AccountEventKind::OrderSnapshot`] of it that reports it live
    ///   is linked to the order replaced ([`OrderReport::replaces`]): by its order id, and by its
    ///   client order id when the stream saw the `pending_replace` or the `replaced` first. So is
    ///   each open order [`account_snapshot`](ExecutionClient::account_snapshot) lists, by order
    ///   id. [`fetch_open_orders`](ExecutionClient::fetch_open_orders) returns orders without a
    ///   link. A replacement the stream reads over REST is reported only while it is live; one
    ///   that has ended already is reported by its own stream events.
    /// - **The order replaced** ends as an [`AccountEventKind::OrderSnapshot`] of a cancelled
    ///   order, with what it filled, not as an [`AccountEventKind::OrderCancelled`]. It is sent
    ///   after the replacement's first event, from the stream or the read: one arriving first is
    ///   held for that event, for at most 5 s, then sent with a warning (a read that fails, finds
    ///   no order or is slower than that). Reads share the client's REST rate limit, so throttling
    ///   can make one slower than the hold; a read that returns after the hold ran out still
    ///   reports the replacement, after the end. A read gives up after 15 s. One held when the stream disconnects is reported
    ///   by the reconnect's check (see "Orders that ended while disconnected").
    /// - **Fills.** A replacement's quantity and filled quantity are reported as Alpaca states
    ///   them, as totals that count what the order replaced filled. That Alpaca counts those fills
    ///   in the replacement was not observed for a partly filled order. A replacement first
    ///   reported with less filled than its `pending_replace` stated is logged at `warn`.
    /// - **A replacement Alpaca rejects**, as it does when the order replaced fills first, ends as
    ///   a cancelled snapshot, not as a rejection: the order was working, and its fills arrive on
    ///   the order replaced. Every `rejected` event naming an order it replaces is read this way,
    ///   whatever Alpaca's reason. A rejection that left the order replaced working was not
    ///   observed; one would be reported as the order ending while it still rests.
    ///
    /// **A replace this client's own amend made** ([`amend_order`](ExecutionClient::amend_order))
    /// is reported differently, as the order goes on under its own client order id: the replacement
    /// is reported under the order's client order id, linked to the order replaced by its order
    /// id alone, and **the end of the order replaced is not reported**, as it would end the
    /// order. A replacement of the amend that Alpaca rejects is reported to no one. Each report of
    /// the replacement, a fill's trade included, names the order by its own client order id.
    ///
    /// A replacement replaced again before its read returns, which takes two replaces within one
    /// REST round trip, may not be reported: a read that finds it ended reports nothing, and its
    /// successor is then linked to an order the stream never reported.
    ///
    /// A replace whose events arrive while the stream is disconnected is covered by the reconnect's
    /// check (see "Orders that ended while disconnected"). A replace around a reconnect can be
    /// reported by both: the check is not held back, so it may follow a replace whose end the
    /// stream is holding, and the stream then reports the replacement again, and the order
    /// replaced ending after it.
    ///
    /// # Cancelled and expired orders
    ///
    /// A `canceled` or `expired` event ends its order as the order's own `status` in the event
    /// says, as a REST read of it reports it, not as the event is named:
    ///
    /// - **`expired`**, such as a day order at the close: an [`AccountEventKind::OrderSnapshot`]
    ///   of the order as [`Expired`], with what it filled and no reason, since Alpaca gives none.
    ///   Like the snapshot of an order replaced, it states none of the order's terms
    ///   ([`OrderReport::state_only`]). One whose side or type cannot be read is sent as an
    ///   [`AccountEventKind::OrderCancelled`] instead, with a warning, so its end is not lost.
    /// - **`canceled`**: an [`AccountEventKind::OrderCancelled`]. That includes an
    ///   immediate-or-cancel crypto order that filled nothing, which Alpaca sent on paper as an
    ///   `expired` event while the order said `canceled`. Its reason is
    ///   [`EndReason::Requested`] when this client asked Alpaca to cancel the order (see
    ///   [`cancel_order`](ExecutionClient::cancel_order)), and none otherwise, as Alpaca names no
    ///   cause: a cancel from another session or its web app reads none. Any other status is
    ///   reported as an [`AccountEventKind::OrderCancelled`] too, with a warning, and no reason.
    ///
    /// # Rejected orders
    ///
    /// Alpaca `rejected` events are delivered as `AccountEventKind::OrderCancelled` with
    /// `state: Err(OrderRejected(...))`, except for a replacement (see "Orders Alpaca replaces").
    /// Match on `response.state.is_err()` to distinguish rejections from true cancels — do not
    /// call `.unwrap()` on `OrderCancelled.state`.
    ///
    /// # Orders Alpaca places itself
    ///
    /// A fill of an order Alpaca placed itself, such as its sale of an in-the-money option on the
    /// option's expiry day, is reported with [`TradeOrigin::Liquidation`]; every other fill with
    /// [`TradeOrigin::Order`]. Alpaca marks such an order `origin: "broker"`, with a
    /// `broker_reason`, on its REST order endpoints only, not on this stream, and documents neither
    /// field, so this rests on observed behaviour and may change without notice: any other
    /// `origin`, or none, reads as an ordinary order.
    ///
    /// The stream therefore reads, with one `GET /v2/orders/{id}`, the order of a fill this client
    /// did not place, before it reports the fill. The client counts as its own the orders it
    /// placed (bracket legs included), known by order id and by the client order id it sent,
    /// which it records before sending; their replacements; and the orders a read of the open
    /// orders listed as not Alpaca's own ([`account_snapshot`](ExecutionClient::account_snapshot),
    /// [`fetch_open_orders`](ExecutionClient::fetch_open_orders)), up to 8,192 most recently used
    /// of each. The fills of those are reported at once, with no request. The read is made once
    /// per order and its answer remembered, so the cost falls on the first fill of each order
    /// another client, or Alpaca, placed:
    ///
    /// - That fill, and every later event of its order, waits for the read, up to five seconds,
    ///   so the order's events keep their order on this stream. Other orders' events do not wait,
    ///   and the reconnect's check of the orders that ended while disconnected, which runs beside
    ///   the stream, can report the order ended before a fill of it that waits.
    /// - A read that fails, finds no order, or has not answered within five seconds lets the fill
    ///   go as [`TradeOrigin::Order`], with a warning, and the fill is not corrected later: on a
    ///   fill of an order this client did not place, `Order` can mean the origin was not read. A
    ///   later answer still serves the order's later fills. After a read that failed, the order's
    ///   next fill reads it again, and waits again.
    /// - A disconnect sends the fills waiting at once, as [`TradeOrigin::Order`], with a warning,
    ///   though a read in flight might have answered: the stream has already recorded those fills
    ///   as delivered, so the reconnect's fill recovery would not send them again.
    ///
    /// Fill recovery after a reconnect, and [`fetch_trades`](ExecutionClient::fetch_trades), join
    /// their fills to one listing of the account's orders instead: see `fetch_trades`, "Origins".
    /// Recovery lists only for fills whose origin the stream does not know already, and a
    /// recovery whose listing fails, stops short, or takes more than a third of the time
    /// recovery has left when the listing starts reports those fills as [`TradeOrigin::Order`],
    /// with a warning.
    ///
    /// # Orders done for the day
    ///
    /// A `done_for_day` event is delivered as an [`AccountEventKind::OrderSnapshot`] of the order
    /// as open, with what it has filled: Alpaca stops working the order until the next trading
    /// day but has not ended it.
    ///
    /// # Stream drop behaviour
    ///
    /// Dropping the returned `BoxStream` initiates a graceful shutdown of the
    /// background `connection_manager` task: the channel close causes the task
    /// to send a WebSocket close frame and exit within the current heartbeat
    /// window (≤60 s). Any `AccountEvent` items already queued but not yet
    /// polled are discarded. Callers who drop and re-subscribe must call
    /// [`ExecutionClient::fetch_trades`] with a short lookback to recover the gap.
    async fn account_stream(
        &self,
        _assets: &[AssetNameExchange], // ignored — Alpaca's trade_updates stream delivers all asset classes on one channel
        // instruments is used to filter fill recovery (REST) after a reconnect only.
        // Live WS events are NOT filtered by instrument: Alpaca's trade_updates stream
        // delivers all account events on one channel with no per-symbol subscription.
        instruments: &[InstrumentNameExchange],
    ) -> Result<Self::AccountStream, UnindexedClientError> {
        // Verify the initial connection before returning the stream; distinguishes
        // "can't connect at all" from "connected but later disconnected".
        let initial_ws = connect_and_subscribe(&self.config).await?;

        // Unbounded channel — memory grows if the consumer is slow, but fills
        // are never silently dropped. Silent fill loss corrupts position state;
        // OOM is loudly observable. The WS delivery path uses non-blocking send()
        // which only fails if the receiver is dropped.
        let (tx, rx) = mpsc::unbounded_channel::<UnindexedAccountEvent>();
        let dedup = new_dedup_cache();
        let config = self.config.clone();
        let http = self.http.clone();
        let rate_limiter = self.rate_limiter.clone();
        let known = self.known_live.clone();
        let placed = self.placed.clone();
        let cancels = self.cancels.clone();
        let amends = self.amends.clone();
        let instruments = instruments.to_vec();

        let cm_handle = tokio::spawn(connection_manager(
            tx,
            dedup,
            config,
            http,
            rate_limiter,
            known,
            placed,
            cancels,
            amends,
            instruments,
            Some(initial_ws),
        ));

        let rx_stream = tokio_stream::wrappers::UnboundedReceiverStream::new(rx);
        let guarded = GracefulShutdownStream::new(rx_stream, cm_handle);
        Ok(futures::StreamExt::boxed(guarded))
    }

    /// Cancel an order.
    ///
    /// # Async cancel semantics
    ///
    /// Returns `Ok(Cancelled)` once Alpaca has **accepted** the cancel, not once the order is
    /// cancelled: `DELETE /v2/orders/{id}` answers 204 when the cancel request is accepted and the
    /// order will be cancelled. Until it is, the order can be `pending_cancel`, still live, and can
    /// still fill. The account stream reports how it ended, and any fill.
    ///
    /// The 204 has no body, so `filled_quantity` is zero whatever the order filled, and
    /// `time_exchange` is the local time the answer arrived.
    ///
    /// The client keeps holding the order as live until the stream reports how it ended, so if the
    /// stream is down when it does, a reconnect still finds out (see
    /// [`account_stream`](ExecutionClient::account_stream)).
    ///
    /// Needs the venue order id. A request without one is refused, since Alpaca cancels by that
    /// id only; resolve it through [`ExecutionClient::fetch_open_orders`].
    ///
    /// # An amend in flight, and an order replaced
    ///
    /// A cancel of an order whose [amend](ExecutionClient::amend_order) is in flight waits for the
    /// amend to settle, as long as the amend's request, its wait for proof and its reads can take,
    /// then cancels whichever order is live: the replacement, if the replace happened. A cancel
    /// answered with Alpaca's refusal that the order is already `replaced`, such as one for the
    /// order a replace left, reads the order's `replaced_by` along the chain, up to 8 orders, and
    /// cancels the replacement once if it is live. The answer is under the client order id asked
    /// for, with the order id of the order cancelled.
    ///
    /// Alpaca refuses to cancel either order of a replace it has not finished, with a 422 saying
    /// the order is "pending replacement", which was seen to take over twelve seconds on crypto
    /// paper. When the replace is an amend of this client's (the order amended, or the
    /// replacement its answer named), the cancel waits, for as long as it waits for an amend, for
    /// the account stream's `replaced` and sends the cancel once more to the order then live. When
    /// it is not, or the replace has not finished by then, the answer is
    /// [`ApiError::OrderRejected`] saying the order is unchanged and still working: a refusal, so
    /// the order stays open and can be cancelled again, never [`ApiError::OrderNotLive`], which
    /// reads as the order having left the book.
    ///
    /// Each of the two waits lasts at most as long as an amend can (see
    /// [`amend_order`](ExecutionClient::amend_order) § "How long it takes"). A caller that bounds the
    /// cancel more tightly gets a timeout, whose outcome is unknown, and looks the order up.
    ///
    /// # An order no longer live
    ///
    /// Alpaca refuses a cancel of an order that is no longer live with a 422 naming its status
    /// (`order is already in "filled" state`). `filled` is reported as
    /// [`ApiError::OrderAlreadyFullyFilled`], `canceled` as [`ApiError::OrderAlreadyCancelled`],
    /// `expired` as [`ApiError::OrderAlreadyExpired`]; any other status (`replaced`,
    /// `pending_cancel`), or any other 422 (Alpaca documents a cancel's 422 as the order no longer
    /// cancelable), as [`ApiError::OrderNotLive`], so look the order up before treating it as
    /// cancelled. A repeat cancel of an order already cancelled is answered with success, as the
    /// first was.
    ///
    /// # An outcome unknown
    ///
    /// A request that fails in transport, times out, or is answered with a 5xx is
    /// [`OrderError::Connectivity`]: Alpaca may have taken the cancel, so reconcile (the stream, or
    /// [`ExecutionClient::fetch_open_orders`]) before sending it again. Only a refusal is
    /// [`OrderError::Rejected`], and the cancel was not carried out.
    ///
    /// # Cancels asked for
    ///
    /// The client records the order as cancel-requested before it sends the request, so a
    /// `canceled` on the account stream that arrives ahead of the request's answer is read too. The
    /// record stands unless the request is refused while no earlier request for the order stood or
    /// is in flight, and covers every clone of the client and every account stream. A request whose
    /// future the caller drops (on its own timeout, say) stands too, even if it had not yet been
    /// sent. A `canceled` for a recorded order, from the stream or a lookup
    /// ([`OrderStatusClient::fetch_ended_orders`], a reconnect's check), is reported with
    /// [`EndReason::Requested`]. Any other `canceled` has no reason, as Alpaca names none: one
    /// asked for from another session or Alpaca's web app, one Alpaca or an exchange made itself
    /// (time in force, a bracket's other legs), and one asked for by this client whose record was
    /// forgotten after more than 8,192 later cancel requests.
    ///
    /// [`EndReason::Requested`] here says this client asked Alpaca to cancel the order, not that
    /// its request is what cancelled it: Alpaca does not say which did. So a `canceled` Alpaca or
    /// an exchange made itself reads [`EndReason::Requested`] too when this client's cancel of the
    /// order was in flight, had an unknown outcome, or was answered with success after the order
    /// had already ended, as a repeat cancel is.
    async fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> UnindexedOrderResponseCancel {
        self.cancel_within(request, self.amend_settle_wait()).await
    }

    /// Price, total quantity and trigger price, any of them and together. An amend is a replace:
    /// the order gets a new venue order id and goes to the back of the queue at its price.
    fn amend_support(&self) -> AmendSupport {
        ALPACA_AMEND
    }

    /// Amends a working order through Alpaca's replace, `PATCH /v2/orders/{id}`.
    ///
    /// # A replace is a new order
    ///
    /// Alpaca carries a replace out by ending the order, `replaced`, and placing a new one under a
    /// new order id, at the back of the queue at its price: the answer names the new id, with the
    /// old one in [`Amended::previous_id`](crate::order::amend::Amended::previous_id). The client
    /// sends the replacement a client order id of its own, `<the order's>~<a token>`, since Alpaca
    /// refuses one an earlier order used. **Every report this client makes maps it back**, the
    /// account stream's, the listings', `fetch_open_orders` and the lookups', so the order keeps
    /// its client order id for its life, only its venue order id changing. The client order id of
    /// a replacement is read back only on an order that replaces another, and only when it ends
    /// in `~` and base-36 digits: a replacement made by another session keeps the id Alpaca gave
    /// it, unless the session chose one of that shape. The `~` and token add 9 characters today,
    /// so an order whose own id is over 119 is refused unsent (Alpaca's limit is 128).
    ///
    /// Only what the amend changes is sent, as `limit_price`, `qty` and `stop_price`, never the
    /// time in force, which the replacement keeps.
    ///
    /// # Answered on proof
    ///
    /// Alpaca answers the request 200 with the replacement, and documents that this "does NOT
    /// guarantee the existing open order has been replaced": an order that fills before the
    /// replacement reaches the exchange leaves the replacement rejected. So the client answers on
    /// proof, not on the 200:
    ///
    /// - **From the account stream**, for up to 10 seconds: `replaced` on the old order is a made
    ///   amend. It is the end of the replace, and the answer waits for it because Alpaca refuses to
    ///   cancel either order of a replace it has not finished (seen to take over twelve seconds on
    ///   crypto): the replacement's first event, which comes before it, settles nothing, though it
    ///   is reported as usual, linked to the order replaced. `order_replace_rejected`, a `rejected`
    ///   replacement, or the old order filling first is a refusal, [`OrderError::Rejected`], and
    ///   the order is unchanged, its fills reported as usual. The refused replacement is reported
    ///   to no one.
    /// - **Failing that**, with no stream running or no word of it, one read of the order,
    ///   `GET /v2/orders/{id}`: `replaced` leads to a read of its replacement, `replaced_by`, which
    ///   working or filled is a made amend, and rejected a refusal; an order still working and not
    ///   `pending_replace` was not replaced, a refusal; `filled` is a refusal too, naming the
    ///   fill. Anything else, `pending_replace` or a read that failed, is not known:
    ///   [`OrderError::Connectivity`], and the manager looks the order up. That lookup finds the
    ///   replacement under the order's client order id.
    /// - **The request** answered 422 is [`OrderError::Rejected`] with Alpaca's message, the order
    ///   unchanged: "order parameters are not changed", "order already replaced", "order is not
    ///   open", and a client order id used before. "cannot replace order in pending_new status"
    ///   and "... in accepted status" (an equity queued for the open) are
    ///   [`AmendRefusal::NotYetAccepted`](crate::error::AmendRefusal::NotYetAccepted): Alpaca
    ///   replaces the order once it has accepted it (on paper, a crypto order placed and amended
    ///   at once was refused so). A request whose answer was lost, timed out, a 5xx or one that
    ///   could not be read is [`OrderError::Connectivity`]. **The request is never sent again.**
    ///
    /// A made amend answers the order as the replacement states it: its venue order id, quantity,
    /// price and kind, and what it has filled, taken as at least what the order replaced had
    /// filled (see Limits). A fill of the replacement is reported by the stream as usual, under the
    /// order's client order id.
    ///
    /// # Refused unsent
    ///
    /// With [`AmendRefusal::Venue`](crate::error::AmendRefusal::Venue): a trailing stop, whose trail
    /// is all Alpaca lets an amend change; a change of quantity of an equity order whose old or new
    /// quantity is fractional, as Alpaca does not change the quantity of a fractional equity order
    /// (a crypto order's quantity changes freely); an order without a venue order id; an order
    /// whose replacement's client order id would pass 128 characters. A second amend of an order
    /// whose first is in flight is [`AmendRefusal::RequestInFlight`](crate::error::AmendRefusal::RequestInFlight).
    ///
    /// # Cancel while an amend is in flight
    ///
    /// [`cancel_order`](Self::cancel_order) of an order whose amend is in flight waits for the
    /// amend to settle, then cancels whichever order is live: the replacement, if the replace
    /// happened. Alpaca refuses a cancel of an order while it is `pending_replace`.
    ///
    /// # Limits
    ///
    /// - Alpaca documents an order as not replaceable while `accepted`, `pending_new`,
    ///   `pending_cancel` or `pending_replace`, and an equity's fractional or notional order as
    ///   not changeable in quantity. It answers such an amend with a 422: for `accepted` and
    ///   `pending_new`,
    ///   [`AmendRefusal::NotYetAccepted`](crate::error::AmendRefusal::NotYetAccepted), and
    ///   otherwise [`OrderError::Rejected`].
    /// - An option order is not confirmed replaceable on Alpaca; it is allowed here and Alpaca
    ///   decides, as it does on its other limits.
    /// - A client order id the order's session never sent, or one ending in `~` and base-36
    ///   digits on an order replaced elsewhere, is read as the replacement of another order: see
    ///   above.
    /// - **Not measured on a partly filled order:** that Alpaca counts the fills of the order
    ///   replaced in its replacement, so that `qty` is the new total, as this client sends it, and
    ///   the replacement's filled quantity starts from the old order's. The answer and the stream
    ///   take it so.
    /// - **Not produced on paper:** `order_replace_rejected`, and a replacement rejected because
    ///   the order filled first. They are handled as Alpaca documents them. Should the replacement
    ///   be reported (its `accepted`) before the replace is refused, the order is then tracked
    ///   under the replacement's order id while Alpaca keeps working it under its own.
    /// - An amend refused after Alpaca took its request, or whose request's outcome is unknown (a
    ///   timeout, a lost answer), keeps the order remembered as amended, as a replace may yet
    ///   finish. Should another session replace the order later, that replace is not reported as
    ///   the order's end, though its replacement is, and a cancel Alpaca refuses meanwhile as
    ///   "pending replacement" waits its full bound for an amend of this client's to finish before
    ///   it is answered as refused.
    ///
    /// # How long it takes
    ///
    /// An amend usually settles within a few seconds, but may take as long as its request
    /// ([`AlpacaConfig::request_timeout`]), the 10 seconds it waits for proof and two order reads of
    /// up to 15 seconds each: 50 seconds with the default request timeout. A request Alpaca
    /// refuses for its rate limit waits and is sent again, which can add to that. A caller that bounds the
    /// request more tightly, as an execution manager does with its own request timeout, is answered
    /// with a timeout instead, whose outcome is unknown. Nothing is lost: the order stays
    /// remembered as amended, and the manager's lookup finds the replacement under the order's
    /// client order id. But the amend is then settled by that lookup rather than answered here, so
    /// a request timeout above the usual length of a replace (seen to exceed 12 seconds on crypto
    /// paper) avoids the extra round trips.
    ///
    /// # Simulated venue
    ///
    /// A backtest stands in for this with a simulated venue whose
    /// [`AmendConfig`](crate::client::mock::AmendConfig) sets `reassign_id` and
    /// [`priority`](crate::client::mock::AmendConfig::priority) to
    /// [`AmendPriority::Lost`]: an amend then gives the order a new venue order id, names the old
    /// one in the answer's [`previous_id`](crate::order::amend::Amended::previous_id), and sends it
    /// to the back of the queue at its price, while the order keeps its client order id, as here.
    /// The simulated venue answers at once, where this client waits for proof, and refuses no
    /// amend after accepting it, as Alpaca does when the order fills first.
    ///
    /// [`OrderError::Rejected`]: crate::error::OrderError::Rejected
    /// [`OrderError::Connectivity`]: crate::error::OrderError::Connectivity
    async fn amend_order(
        &self,
        request: OrderRequestAmend<ExchangeId, &InstrumentNameExchange>,
    ) -> UnindexedOrderResponseAmend {
        let key = request.key.clone().into_owned_instrument();
        let state = self.amend(&key, &request.state, AMEND_PROOF_WAIT).await;
        OrderEvent { key, state }
    }

    /// # Position intent derivation
    ///
    /// Alpaca options/equities require explicit `position_intent`. This impl derives
    /// intent from `RequestOpen::reduce_only` and `side`:
    ///
    /// | reduce_only     | side | intent       | use case                          |
    /// |-----------------|------|--------------|-----------------------------------|
    /// | `No`            | Buy  | BuyToOpen    | open long / add to long position  |
    /// | `No`            | Sell | SellToOpen   | open short / write option         |
    /// | any other value | Buy  | BuyToClose   | close short position              |
    /// | any other value | Sell | SellToClose  | close long position               |
    ///
    /// For explicit control, use [`AlpacaClient::open_order_with_intent`].
    ///
    /// # Time in force
    ///
    /// An options order (an OCC symbol) takes only
    /// [`GoodUntilEndOfDay`](TimeInForce::GoodUntilEndOfDay) and
    /// [`GoodUntilCancelled`](TimeInForce::GoodUntilCancelled) without post-only: see
    /// [`AlpacaClient::OPTION_TIME_IN_FORCE`]. A crypto order (a `BASE/QUOTE` symbol) takes only
    /// [`GoodUntilCancelled`](TimeInForce::GoodUntilCancelled) without post-only and
    /// [`ImmediateOrCancel`](TimeInForce::ImmediateOrCancel): see
    /// [`AlpacaClient::CRYPTO_TIME_IN_FORCE`]. An equity order takes those two,
    /// [`GoodUntilEndOfDay`](TimeInForce::GoodUntilEndOfDay),
    /// [`FillOrKill`](TimeInForce::FillOrKill), [`AtOpen`](TimeInForce::AtOpen) and
    /// [`AtClose`](TimeInForce::AtClose). No order takes post-only, which Alpaca does not offer,
    /// or [`GoodTillDate`](TimeInForce::GoodTillDate), which this client does not yet send. Any
    /// other is refused with [`OrderError::UnsupportedTimeInForce`] without a request.
    ///
    /// Crypto is told apart by the `/` in its symbol. An order for a crypto symbol spelt without
    /// one, such as `BTCUSD`, is taken for an equity, so its time in force is not checked as
    /// crypto. Pass a crypto symbol as `BASE/QUOTE`.
    ///
    /// # Market order price
    ///
    /// The returned `Order.price` echoes the request price. For market orders this is
    /// typically `Decimal::ZERO` (a placeholder). The **actual fill price** arrives via
    /// the WebSocket `trade_updates` stream as a `Trade` event. Do not rely on
    /// `Order.price` from this REST ack for market order fill prices.
    async fn open_order(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
        let side = request.state.side;
        let reduce_only = request.state.reduce_only;
        self.open_order_inner(request, map_position_intent(side, reduce_only))
            .await
    }

    /// Fetches balances sequentially (unlike `account_snapshot` which parallelizes).
    ///
    /// Sequential fetch is intentional for live operation: under rate pressure, parallel
    /// requests may both hit 429 simultaneously and retry independently, doubling the
    /// backoff delay. The startup latency savings from `account_snapshot`'s parallel
    /// fetch are worth the tradeoff there; for periodic balance refreshes during live
    /// trading, sequential is safer.
    async fn fetch_balances(
        &self,
        assets: &[AssetNameExchange],
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
        let base = self.base_url();
        let http = self.http.clone();
        let mut result = Vec::new();

        // Only fetch the account (USD balance) when USD is among the requested assets.
        // Crypto-only requests skip this call to conserve rate-limit budget.
        let wants_usd = assets.is_empty() || assets.iter().any(is_usd);
        if wants_usd {
            // Pre-allocate URL to avoid re-allocation on each retry attempt.
            let account_url = format!("{base}/v2/account");
            let sent = Timestamp::now();
            let account: AlpacaAccount =
                rest_with_retry(&self.rate_limiter, || http.get(&account_url)).await?;
            result.extend(convert_account_to_balances(&account, assets, sent));
        }

        // Fetch positions for non-USD asset balances (e.g., BTC, ETH from crypto holdings).
        let wants_non_usd = assets.is_empty() || assets.iter().any(|a| !is_usd(a));
        if wants_non_usd {
            // Pre-allocate URL to avoid re-allocation on each retry attempt.
            let positions_url = format!("{base}/v2/positions");
            let sent = Timestamp::now();
            let positions: Vec<AlpacaPosition> =
                rest_with_retry(&self.rate_limiter, || http.get(&positions_url)).await?;
            result.extend(convert_positions_to_balances(&positions, assets, sent));
        }

        Ok(result)
    }

    /// # Instruments
    ///
    /// A requested name matches Alpaca's symbol ignoring case. Each order is keyed by Alpaca's
    /// symbol, as the account stream reports it, whatever case it was requested in.
    ///
    /// # Errors
    ///
    /// [`ApiError::InstrumentInvalid`] for a requested instrument Alpaca does not list under that
    /// name, as for [`account_snapshot`](ExecutionClient::account_snapshot).
    async fn fetch_open_orders(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
        self.check_listed(instruments, None).await?;
        let base = self.base_url();
        let http = self.http.clone();

        let open_orders =
            fetch_raw_open_orders(&http, &self.rate_limiter, base, instruments).await?;
        self.remember_listed(&open_orders);

        let requested = RequestedSymbols::new(instruments);
        let result: Vec<_> = open_orders
            .iter()
            .filter(|o| requested.admits(&o.symbol))
            .filter_map(|o| convert_open_order(o).map(|listed| listed.order))
            .collect();
        self.remember_live(&result);
        Ok(result)
    }

    /// # Instruments
    ///
    /// A requested name matches Alpaca's symbol ignoring case. Each trade is reported under
    /// Alpaca's symbol, as the account stream reports the same fill, whatever case it was
    /// requested in.
    ///
    /// # Origins
    ///
    /// A fill of an order Alpaca placed itself is reported with [`TradeOrigin::Liquidation`], as
    /// the account stream reports it (see [`account_stream`](ExecutionClient::account_stream),
    /// "Orders Alpaca places itself"); every other fill with [`TradeOrigin::Order`]. A fill of an
    /// order this client placed, or saw listed open, needs no request. When the read has other
    /// fills, it lists the account's orders submitted from an hour before the first of them to
    /// the last (`GET /v2/orders?status=all`), and reads each order's `origin` there. The listing
    /// filters on submission time, and an order Alpaca places itself fills at once, so an order
    /// submitted more than an hour before its fill is not listed and counts as ordinary.
    ///
    /// # Cost
    ///
    /// One call sends up to 50 requests for activities, reading at most 5,000 FILL activities, and
    /// returns `resume` when it stops there. The limit counts every activity on the account, before
    /// the instrument filter, so a call for one instrument can spend all 50 requests and return no
    /// trades with `resume: Some`. Listing the orders then costs one request per 500 orders, up to
    /// 50. A listing that stops there returns the fills before the orders it reached, and
    /// `resume` from there.
    ///
    /// # Times
    ///
    /// An activity whose `transaction_time` does not parse is still returned, since Alpaca placed
    /// it in the span. Its `time_exchange` is then the local clock at the read, which can lie
    /// outside the span, and a warning names it.
    ///
    /// # Errors
    ///
    /// A failed request, for the activities or for the orders listing: the read does not report
    /// fills whose origin it could not read. [`UnindexedClientError::Truncated`] when the
    /// activities read, or the orders listing, stops without advancing past the span's start.
    ///
    /// [`ApiError::InstrumentInvalid`] for a requested instrument Alpaca does not list under that
    /// name, as for [`account_snapshot`](ExecutionClient::account_snapshot), even over an empty
    /// span. An OCC contract whose expiry, read from its symbol, is before today (UTC) is not
    /// looked up, as Alpaca drops long-expired contracts: its trades are read, and a misspelt one
    /// reads as having none (see [`AlpacaClient`], "Instrument lookups").
    async fn fetch_trades(
        &self,
        start: Timestamp,
        end: Timestamp,
        instruments: &[InstrumentNameExchange],
    ) -> Result<TradesRead<AssetNameExchange, InstrumentNameExchange>, UnindexedClientError> {
        self.check_listed(instruments, Some(utc_date(Timestamp::now())))
            .await?;
        // An empty span, or one ending before the epoch, holds nothing Alpaca has.
        if start > end || end < Timestamp::UNIX_EPOCH {
            return Ok(TradesRead::complete(Vec::new()));
        }
        let page = paginate_activities::<AlpacaActivity>(
            &self.http,
            &self.rate_limiter,
            self.base_url(),
            FILL_ACTIVITIES,
            start,
            Some(end),
        )
        .await?;

        let Ok(resume) = span_resume(page.resume, start, end) else {
            error!(
                %start,
                fills_read = page.activities.len(),
                "Alpaca fetch_trades: a full read did not advance past the span's first millisecond"
            );
            return Err(UnindexedClientError::Truncated {
                fills_read: page.activities.len(),
            });
        };

        // Empty instruments slice means "all instruments" — same convention as
        // fetch_open_orders.
        let requested = RequestedSymbols::new(instruments);
        let fills: Vec<&AlpacaActivity> = page
            .activities
            .iter()
            .filter(|a| requested.admits(&a.symbol))
            // Alpaca's bounds are not exact (see `paginate_activities`), so the span is applied
            // here. An activity whose time does not parse is kept: Alpaca placed it in the span.
            .filter(|a| {
                parse_timestamp(&a.transaction_time)
                    .is_none_or(|time| (start..=end).contains(&time))
            })
            .collect();
        // The fills of orders this client placed need no origin; the others' orders are listed
        // over those fills' span. A fill whose time does not parse joins from the span's bounds.
        let unjoined: Vec<Option<Timestamp>> = fills
            .iter()
            .filter(|a| !self.placed.contains(&a.order_id))
            .map(|a| parse_timestamp(&a.transaction_time))
            .collect();
        let broker = match (
            unjoined.iter().map(|time| time.unwrap_or(start)).min(),
            unjoined.iter().map(|time| time.unwrap_or(end)).max(),
        ) {
            (Some(first), Some(last)) => {
                fetch_broker_order_ids(
                    &self.http,
                    &self.rate_limiter,
                    self.base_url(),
                    first,
                    Some(last),
                )
                .await?
            }
            _ => BrokerOrders::default(),
        };
        // A listing that stopped short joins the fills before where it stopped, and leaves the
        // rest to a read from there, as the activities read does at its own limit.
        let (fills, resume) = match broker.read_before {
            None => (fills, resume),
            Some(read_before) => {
                let resume = resume.map_or(read_before, |resume| resume.min(read_before));
                let Ok(resume) = span_resume(Some(resume), start, end) else {
                    error!(
                        %start,
                        %read_before,
                        "Alpaca fetch_trades: the orders listing stopped before the span's first fill"
                    );
                    return Err(UnindexedClientError::Truncated {
                        fills_read: page.activities.len(),
                    });
                };
                let kept = fills
                    .into_iter()
                    .filter(|a| {
                        parse_timestamp(&a.transaction_time).is_none_or(|time| time < read_before)
                    })
                    .collect();
                (kept, resume)
            }
        };
        let trades = fills
            .into_iter()
            .filter_map(|a| {
                convert_activity_to_trade(a).map(|trade| with_broker_origin(trade, &broker.ids))
            })
            .collect();

        Ok(TradesRead::new(trades, resume))
    }
}

// ---------------------------------------------------------------------------
// AlpacaClient public extension methods (not on ExecutionClient trait)
// ---------------------------------------------------------------------------

impl AlpacaClient {
    /// [`cancel_order`](ExecutionClient::cancel_order), waiting up to `wait` for an amend of the
    /// order in flight to settle, and for a replace Alpaca has not finished to finish.
    async fn cancel_within(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
        wait: Duration,
    ) -> UnindexedOrderResponseCancel {
        let key = crate::order::OrderKey {
            exchange: request.key.exchange,
            instrument: request.key.instrument.clone(),
            strategy: request.key.strategy.clone(),
            cid: request.key.cid.clone(),
        };

        // Require the exchange order ID — Alpaca's DELETE endpoint uses the UUID.
        // If only clientOrderId is available, the caller should first resolve it
        // via fetch_open_orders.
        let order_id: SmolStr = match request.state.id.as_ref().and_then(VenueOrderId::assigned) {
            Some(id) => id.0.clone(),
            None => {
                warn!(
                    instrument = %key.instrument,
                    "Alpaca cancel_order: no exchange order ID available (clientOrderId-only cancel not supported)"
                );
                return crate::order::request::OrderResponseCancel {
                    key,
                    state: Err(UnindexedOrderError::Rejected(ApiError::OrderRejected(
                        "exchange order ID required for cancel (fetch_open_orders to resolve)"
                            .into(),
                    ))),
                };
            }
        };

        // An amend of the order in flight is waited for, then the order it left is cancelled.
        let order_id = self.after_amend(order_id, wait).await;
        let mut result = self.delete_order(&order_id).await;
        let mut cancelled_id = order_id;
        if let Err(UnindexedOrderError::Rejected(ApiError::OrderNotLive(message))) = &result {
            if is_pending_replacement(message) {
                // Alpaca refuses to cancel either order of a replace it has not finished.
                let message = message.clone();
                (result, cancelled_id) = self
                    .cancel_after_pending_replace(cancelled_id, &message, wait)
                    .await;
            } else if is_replaced_state(message) {
                // Refused as replaced: the order was replaced, by an amend of ours whose answer
                // this did not wait for, or by another session. Its replacement is what is live,
                // cancelled once.
                match self.live_replacement(&cancelled_id).await {
                    Ok(Some(replacement))
                        if replacement
                            .status
                            .as_deref()
                            .is_some_and(order_status_is_live) =>
                    {
                        debug!(
                            order_id = %cancelled_id,
                            replacement_id = %replacement.id,
                            "Alpaca cancel_order: the order was replaced - cancelling its replacement"
                        );
                        let replacement_id = SmolStr::new(&replacement.id);
                        result = self.delete_order(&replacement_id).await;
                        cancelled_id = replacement_id;
                    }
                    Ok(_) => {}
                    Err(error) => warn!(
                        order_id = %cancelled_id,
                        %error,
                        "Alpaca cancel_order: the order was replaced, and its replacement could not be read"
                    ),
                }
            }
        }
        match result {
            // REST DELETE returns no response body, so the filled quantity is unknown here; the
            // account stream's `canceled` update reports it.
            Ok(()) => crate::order::request::OrderResponseCancel {
                key,
                state: Ok(
                    Cancelled::new(OrderId(cancelled_id), Timestamp::now(), None)
                        .with_reason(Some(EndReason::Requested)),
                ),
            },
            Err(e) => crate::order::request::OrderResponseCancel { key, state: Err(e) },
        }
    }

    /// Ask Alpaca to cancel the order `order_id` with `DELETE /v2/orders/{id}`, recording the
    /// cancel as asked for first (see [`CancelsRequested`]).
    async fn delete_order(&self, order_id: &SmolStr) -> Result<(), UnindexedOrderError> {
        let url = format!("{}/v2/orders/{order_id}", self.base_url());
        let http = self.http.clone();
        // Recorded before the request is sent: the stream's `canceled` can arrive before the
        // request's answer, and is reported as asked for only if the order is already recorded.
        let requested = self.cancels.request(order_id.clone());
        let result = rest_delete_with_retry(&self.rate_limiter, || http.delete(&url)).await;
        // An answer that refused the request shows this cancel did not happen: it was a 4xx, a
        // redirect, or a 429 on every attempt, none of which Alpaca carried out. Any other error
        // leaves the outcome unknown, a transport failure, a timeout or a 5xx, and the cancel may
        // have landed, so the record stands. Without the refusal it stands in any case, which
        // also keeps it if this future is dropped.
        if matches!(result, Err(UnindexedOrderError::Rejected(_))) {
            requested.refused();
        }
        result
    }

    /// Read the cash Alpaca moved into or out of the account other than by a trade, from `start`
    /// to `end`: interest, fees, and pass-through charges and rebates.
    ///
    /// Alpaca streams none of these: `trade_updates` carries order events only. Nothing is pushed:
    /// the caller decides when to read, and must drop the flows it has already applied, by
    /// [`id`](CashFlow::id), before applying a read's. Alpaca posts each to the account's cash,
    /// so the account's USD balance already includes a flow read here.
    ///
    /// # What each activity becomes
    ///
    /// | Activity | [`CashFlowKind`] |
    /// |---|---|
    /// | `INT` of sub-type `MGN`, or with no sub-type and a negative amount | [`MarginInterest`](CashFlowKind::MarginInterest), with no rate or principal: Alpaca reports neither |
    /// | `PTR`, a pass-through rebate | [`Rebate`](CashFlowKind::Rebate) |
    /// | Any other: `FEE`, `PTC`, credit interest | [`Other`](CashFlowKind::Other), naming the type and, when Alpaca gives one, the sub-type, as `FEE.TAF` |
    ///
    /// Alpaca documents no activity type for a stock borrow fee. Should it post one as one of
    /// these, it arrives as [`Other`](CashFlowKind::Other) with its own name.
    ///
    /// - [`amount`](CashFlow::amount) is Alpaca's `net_amount`, negative when the account paid.
    /// - [`asset`](CashFlow::asset) is its `currency`, or `USD` when it names none.
    /// - [`instrument`](CashFlow::instrument) is its `symbol`, when it names one.
    /// - [`time_exchange`](CashFlow::time_exchange) is when Alpaca created the activity
    ///   (`created_at`), which its `after` and `until` filter on. A fee is typically created the
    ///   day after the trade it was charged on.
    /// - [`id`](CashFlow::id) is Alpaca's activity id.
    ///
    /// # Status
    /// - An activity Alpaca marks `canceled` is left out, and logged at INFO. A flow read before
    ///   it was canceled is not reversed: the caller reconciles against the account's cash.
    /// - One marked `correct` is returned like any other. Alpaca does not document whether a
    ///   correction stands beside the activity it corrects or replaces it, so a caller applying
    ///   both by id may count the cash twice. Reconcile against the account's cash.
    ///
    /// An activity without an amount or a creation time that parses is left out, and logged at
    /// WARN.
    ///
    /// # Cost and resuming
    /// One call sends up to 50 requests, reading at most 5,000 activities, and returns `resume`
    /// when it stops there: the millisecond of the last activity's creation time. That resume is
    /// exact only if Alpaca serves these activities in order of creation, as it serves fills in
    /// order of time; its documentation orders them by "activity datetime" without saying which
    /// time, and this ordering has not been observed for them. Read spans short enough to fit one
    /// call, as the volume of these activities usually allows, and `resume` stays `None`.
    ///
    /// # Errors
    /// Fails if a request fails, or, with [`UnindexedClientError::Internal`], if more activities
    /// share the span's first millisecond than one call reads, so a read from `resume` could not
    /// advance.
    pub async fn fetch_cash_flows(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<CashFlowsRead<AssetNameExchange, InstrumentNameExchange>, UnindexedClientError>
    {
        // An empty span, or one ending before the epoch, holds nothing Alpaca has.
        if start > end || end < Timestamp::UNIX_EPOCH {
            return Ok(CashFlowsRead::complete(Vec::new()));
        }
        let page = paginate_activities::<AlpacaNonTradeActivity>(
            &self.http,
            &self.rate_limiter,
            self.base_url(),
            CASH_FLOW_ACTIVITIES,
            start,
            Some(end),
        )
        .await?;
        let Ok(resume) = span_resume(page.resume, start, end) else {
            error!(
                %start,
                activities_read = page.activities.len(),
                "Alpaca fetch_cash_flows: a full read did not advance past the span's first \
                 millisecond"
            );
            return Err(UnindexedClientError::Internal(format!(
                "Alpaca cash-flow read of {} activities did not advance past {start}",
                page.activities.len()
            )));
        };

        let flows = page
            .activities
            .iter()
            .filter_map(convert_cash_flow)
            // Alpaca's bounds are not exact (see `paginate_activities`), so the span is applied
            // here.
            .filter(|flow| (start..=end).contains(&flow.time_exchange))
            .collect();
        Ok(CashFlowsRead::new(flows, resume))
    }

    /// Read the trades Alpaca made when an option contract was exercised, assigned or expired,
    /// from `start` to `end`.
    ///
    /// Alpaca reports these as account activities, not fills: `trade_updates` carries none of
    /// them, and [`fetch_trades`](crate::client::ExecutionClient::fetch_trades) reads fills only.
    /// Nothing is pushed: the caller decides when to read, and must drop the trades it has
    /// already applied, by [`id`](Trade::id), before applying a read's. To let these trades move
    /// the engine's positions without the engine also settling the contract at expiry, set the
    /// exchange's expiry handling to `Venue` (see `ExpiryHandling` in the `rustrade` crate).
    ///
    /// # What each activity becomes
    ///
    /// Each becomes one [`Trade`], whose [`origin`](Trade::origin) says why it happened:
    ///
    /// | Activity | Instrument | [`TradeOrigin`] | Price |
    /// |---|---|---|---|
    /// | `OPEXP`, expiry | the contract | [`Expiry`](TradeOrigin::Expiry) | 0 |
    /// | `OPEXC`, exercise | the contract | [`Exercise`](TradeOrigin::Exercise) | 0 |
    /// | `OPASN`, assignment | the contract | [`Assignment`](TradeOrigin::Assignment) | 0 |
    /// | `OPTRD`, the shares an exercise or assignment trades | the underlying | that of its exercise or assignment, else [`External`](TradeOrigin::External) | the strike |
    ///
    /// - [`side`](Trade::side) and [`quantity`](Trade::quantity) come from Alpaca's signed `qty`:
    ///   negative is a sell. An exercised long or an expiring long is sold; an assigned short is
    ///   bought. Quantities are in contracts on the contract, and in shares on `OPTRD`.
    /// - The contract leaves at a price of 0. What it was worth at exercise or assignment is in the
    ///   shares traded at the strike.
    /// - [`time_exchange`](Trade::time_exchange) is when Alpaca created the activity
    ///   (`created_at`), or the start of its `date`, in UTC, when it gives no creation time. Such
    ///   a dated activity is in the span when its `date` is one of the span's UTC days, so a read
    ///   up to now still returns one posted today, and successive reads within one day each
    ///   return it again.
    /// - [`id`](Trade::id) and [`order_id`](Trade::order_id) are Alpaca's activity id, since no
    ///   order produced the trade. [`strategy`](Trade::strategy) is unknown, and fees are zero.
    ///
    /// # Pairing the share leg
    ///
    /// `OPTRD` names the underlying, not the contract, so its origin is found by pairing it with
    /// an `OPEXC` or `OPASN` of the same `date` whose contract's root symbol is the `OPTRD`'s
    /// symbol, whose strike is its price, and whose kind implies its side: exercising a call or
    /// being assigned on a put buys the shares, and the other two sell them. Each is paired at
    /// most once, in the order Alpaca returns them, preferring one of 100 shares a contract, the
    /// standard size, so that two exercises at one strike pair with their own shares. An `OPTRD`
    /// with no such partner is returned as [`External`](TradeOrigin::External), and logged at
    /// WARN. The read covers the whole UTC days of `start` and `end`, so that both legs are read
    /// together, and returns only the trades in `start..=end`.
    ///
    /// # Status
    /// An activity Alpaca marks `canceled` is left out, and logged at INFO. An activity without a
    /// symbol, a non-zero quantity or a time, an `OPTRD` without a price, or one of another type
    /// is left out, and logged at WARN.
    ///
    /// # Cost and resuming
    /// As [`fetch_cash_flows`](Self::fetch_cash_flows): one call sends up to 50 requests, reading
    /// at most 5,000 activities, and returns `resume` when it stops there. A read from `resume`
    /// reads its whole UTC day again, so drop by id what was already applied. So more than 5,000
    /// option activities in one UTC day cannot be read through; see Errors.
    ///
    /// A read that stops at the cap can split an exercise or assignment from its share leg, and
    /// return the `OPTRD` as [`External`](TradeOrigin::External) while the next read, from
    /// `resume`, returns it again with its pair's origin. A caller dropping trades by id keeps
    /// the first. When a read returns `resume`, hold back its `External` `OPTRD`s until the next
    /// read.
    ///
    /// # Errors
    /// Fails if a request fails, or, with [`UnindexedClientError::Internal`], if a read from
    /// `resume` could not advance: one UTC day holds more option activities than one call reads.
    /// That includes a day whose activities before `start` alone fill the call.
    pub async fn fetch_option_events(
        &self,
        start: Timestamp,
        end: Timestamp,
    ) -> Result<TradesRead<AssetNameExchange, InstrumentNameExchange>, UnindexedClientError> {
        // An empty span, or one ending before the epoch, holds nothing Alpaca has.
        if start > end || end < Timestamp::UNIX_EPOCH {
            return Ok(TradesRead::complete(Vec::new()));
        }
        // Whole UTC days, so the legs of one exercise or assignment are read together.
        // A day at either end of what a `Timestamp` holds is read from, or to, that end.
        let read_start = Offset::UTC
            .to_timestamp(utc_date(start).to_datetime(Time::midnight()))
            .unwrap_or(Timestamp::MIN);
        let read_end = Offset::UTC
            .to_timestamp(utc_date(end).to_datetime(LAST_MILLISECOND))
            .unwrap_or(Timestamp::MAX);
        let page = paginate_activities::<AlpacaNonTradeActivity>(
            &self.http,
            &self.rate_limiter,
            self.base_url(),
            OPTION_EVENT_ACTIVITIES,
            read_start,
            Some(read_end),
        )
        .await?;
        let Ok(resume) = span_resume(page.resume, start, end) else {
            error!(
                %start,
                activities_read = page.activities.len(),
                "Alpaca fetch_option_events: a full read did not advance past the span's start"
            );
            return Err(UnindexedClientError::Internal(format!(
                "Alpaca option-event read of {} activities did not advance past {start}",
                page.activities.len()
            )));
        };

        Ok(TradesRead::new(
            convert_option_events(&page.activities, start, end),
            resume,
        ))
    }

    /// Place an order with an explicit `position_intent` override.
    ///
    /// Use this instead of `ExecutionClient::open_order` when you need to specify
    /// exact position intent (e.g. `SellToOpen` for writing a short option, or
    /// `BuyToClose` for closing a short position by buying).
    ///
    /// `intent` is only sent for non-crypto symbols. For crypto symbols (those
    /// containing `/`) the field is always omitted regardless of `intent`.
    ///
    /// # Caller obligations
    /// The caller is responsible for passing the semantically correct intent.
    /// No validation is performed against the order side or existing position.
    pub async fn open_order_with_intent(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
        intent: AlpacaPositionIntent,
    ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
        self.open_order_inner(request, intent).await
    }

    /// Place a bracket order (entry + take-profit + stop-loss) in a single request.
    ///
    /// A bracket order consists of three linked orders:
    /// 1. **Entry**: Limit order to enter the position
    /// 2. **Take Profit**: Limit order to exit at profit target
    /// 3. **Stop Loss**: Stop (or stop-limit) order to exit at loss limit
    ///
    /// When the entry order fills, Alpaca activates both exit legs. When either
    /// exit leg fills, Alpaca automatically cancels the other.
    ///
    /// # Constraints
    ///
    /// - `time_in_force` must be `Day` or `GoodUntilCancelled` (Alpaca rejects others)
    /// - No extended hours trading with bracket orders
    /// - Entry is always a limit order
    ///
    /// # Example
    ///
    /// ```ignore
    /// let request = AlpacaBracketOrderRequest::new(
    ///     "AAPL".into(),
    ///     StrategyId::new("momentum"),
    ///     ClientOrderId::new("bracket-001"),
    ///     Side::Buy,
    ///     dec!(10),
    ///     dec!(150.00),  // entry
    ///     dec!(160.00),  // take profit
    ///     dec!(145.00),  // stop loss
    ///     TimeInForce::GoodUntilCancelled { post_only: false },
    /// );
    /// let result = client.open_bracket_order(request).await;
    /// ```
    pub async fn open_bracket_order(
        &self,
        request: AlpacaBracketOrderRequest,
    ) -> AlpacaBracketOrderResult {
        let order_key = crate::order::OrderKey::new(
            ExchangeId::AlpacaBroker,
            request.instrument.clone(),
            request.strategy.clone(),
            request.cid.clone(),
        );

        // Validate time_in_force: bracket orders only support day or gtc
        let tif_str = match request.time_in_force {
            TimeInForce::GoodUntilEndOfDay => "day",
            TimeInForce::GoodUntilCancelled { post_only } => {
                if post_only {
                    return AlpacaBracketOrderResult {
                        parent: Order {
                            key: order_key,
                            side: request.side,
                            price: Some(request.entry_price),
                            quantity: request.quantity,
                            kind: OrderKind::Limit,
                            time_in_force: request.time_in_force,
                            state: OrderState::inactive(OrderError::unsupported_time_in_force(
                                request.time_in_force,
                                "Alpaca does not support post_only for bracket orders",
                            )),
                        },
                    };
                }
                "gtc"
            }
            other => {
                return AlpacaBracketOrderResult {
                    parent: Order {
                        key: order_key,
                        side: request.side,
                        price: Some(request.entry_price),
                        quantity: request.quantity,
                        kind: OrderKind::Limit,
                        time_in_force: request.time_in_force,
                        state: OrderState::inactive(OrderError::unsupported_time_in_force(
                            other,
                            "Alpaca bracket orders only support day or gtc",
                        )),
                    },
                };
            }
        };

        // Validate price ordering. Alpaca rejects mis-ordered brackets with a
        // generic 422; surface a structured local error before round-trip.
        let price_ordering_ok = match request.side {
            Side::Buy => {
                request.stop_loss_price < request.entry_price
                    && request.entry_price < request.take_profit_price
            }
            Side::Sell => {
                request.take_profit_price < request.entry_price
                    && request.entry_price < request.stop_loss_price
            }
        };
        if !price_ordering_ok {
            return AlpacaBracketOrderResult {
                parent: Order {
                    key: order_key,
                    side: request.side,
                    price: Some(request.entry_price),
                    quantity: request.quantity,
                    kind: OrderKind::Limit,
                    time_in_force: request.time_in_force,
                    state: OrderState::inactive(OrderError::Rejected(ApiError::OrderRejected(
                        format!(
                            "Invalid bracket price ordering for {:?} side: entry={}, take_profit={}, stop_loss={}",
                            request.side,
                            request.entry_price,
                            request.take_profit_price,
                            request.stop_loss_price,
                        ),
                    ))),
                },
            };
        }

        // Validate stop-loss limit price if provided. For a Buy bracket, the SL
        // is a sell stop(-limit); the limit must be at or below the trigger so
        // the order can fill if price gaps down. Reverse for Sell brackets.
        if let Some(sl_limit) = request.stop_loss_limit_price {
            let sl_limit_ok = match request.side {
                Side::Buy => sl_limit <= request.stop_loss_price,
                Side::Sell => sl_limit >= request.stop_loss_price,
            };
            if !sl_limit_ok {
                return AlpacaBracketOrderResult {
                    parent: Order {
                        key: order_key,
                        side: request.side,
                        price: Some(request.entry_price),
                        quantity: request.quantity,
                        kind: OrderKind::Limit,
                        time_in_force: request.time_in_force,
                        state: OrderState::inactive(OrderError::Rejected(ApiError::OrderRejected(
                            format!(
                                "Invalid stop-loss limit price for {:?} bracket: \
                                 stop_loss_price={}, stop_loss_limit_price={}",
                                request.side, request.stop_loss_price, sl_limit,
                            ),
                        ))),
                    },
                };
            }
        }

        // Build the bracket order request
        let body = AlpacaOrderRequest {
            symbol: request.instrument.name().as_str(),
            qty: request.quantity.to_string(),
            side: map_side(request.side),
            order_type: "limit",
            time_in_force: tif_str,
            limit_price: Some(request.entry_price.to_string()),
            stop_price: None,
            trail_percent: None,
            trail_price: None,
            client_order_id: Some(request.cid.0.as_str()),
            position_intent: if is_options_or_equity_symbol(request.instrument.name().as_str()) {
                Some(map_position_intent(request.side, ReduceOnly::No))
            } else {
                None
            },
            order_class: Some("bracket"),
            take_profit: Some(TakeProfitParams {
                limit_price: request.take_profit_price.to_string(),
            }),
            stop_loss: Some(StopLossParams {
                stop_price: request.stop_loss_price.to_string(),
                limit_price: request.stop_loss_limit_price.map(|p| p.to_string()),
            }),
        };

        let http = self.http.clone();
        let rl = &self.rate_limiter;

        // Before sending: the entry can fill, and its fill reach the account stream, before the
        // answer gives its order id.
        self.placed.insert_cid(request.cid.0.as_str());
        let result: Result<AlpacaOrderResponse, UnindexedClientError> =
            rest_with_retry(rl, || http.post(&self.orders_url).json(&body)).await;

        match result {
            Ok(resp) => {
                let state = placed_order_state(&resp, &order_key.instrument, request.quantity);
                self.known_live.lock().placed(
                    &order_key,
                    request.quantity,
                    OrderKind::Limit,
                    &state,
                );
                self.placed.insert(placed_order_ids(&resp));

                AlpacaBracketOrderResult {
                    parent: Order {
                        key: order_key,
                        side: request.side,
                        price: Some(request.entry_price),
                        quantity: request.quantity,
                        kind: OrderKind::Limit,
                        time_in_force: request.time_in_force,
                        state,
                    },
                }
            }
            Err(e) => {
                let order_err = order_post_error(e);
                AlpacaBracketOrderResult {
                    parent: Order {
                        key: order_key,
                        side: request.side,
                        price: Some(request.entry_price),
                        quantity: request.quantity,
                        kind: OrderKind::Limit,
                        time_in_force: request.time_in_force,
                        state: OrderState::inactive(order_err),
                    },
                }
            }
        }
    }

    async fn open_order_inner(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
        intent: AlpacaPositionIntent,
    ) -> Order<ExchangeId, InstrumentNameExchange, UnindexedOrderState> {
        let instrument = request.key.instrument.clone();
        let side = request.state.side;
        let price = request.state.price;
        let quantity = request.state.quantity;
        let kind = request.state.kind;
        let time_in_force = request.state.time_in_force;
        let cid = request.key.cid.clone();

        let order_key = crate::order::OrderKey::new(
            ExchangeId::AlpacaBroker,
            instrument.clone(),
            request.key.strategy.clone(),
            cid.clone(),
        );

        // Margin is account-level at Alpaca: no order flag borrows or repays, so no effect is
        // honoured.
        if let Some(effect) = request.state.margin_effect {
            return Order {
                key: order_key,
                side,
                price,
                quantity,
                kind,
                time_in_force,
                state: OrderState::inactive(OrderError::UnsupportedMarginEffect(effect)),
            };
        }
        // This client reads no venue options, so it refuses any, for any venue, rather than
        // place the order without them.
        if let Some(options) = request.state.venue_options.as_ref() {
            return Order {
                key: order_key,
                side,
                price,
                quantity,
                kind,
                time_in_force,
                state: OrderState::inactive(OrderError::UnsupportedVenueOptions(options.clone())),
            };
        }

        // Refuse a time in force Alpaca would reject for this order before building the request.
        let asset_class = OrderAssetClass::of(instrument.name().as_str());
        let tif_str = match map_time_in_force(time_in_force, asset_class) {
            Ok(s) => s,
            Err(reason) => {
                return Order {
                    key: order_key,
                    side,
                    price,
                    quantity,
                    kind,
                    time_in_force,
                    state: OrderState::inactive(OrderError::unsupported_time_in_force(
                        time_in_force,
                        reason,
                    )),
                };
            }
        };

        // Validate order kind — reject unsupported types early.
        let order_type_str = match map_order_kind(kind) {
            Some(s) => s,
            None => {
                return Order {
                    key: order_key,
                    side,
                    price,
                    quantity,
                    kind,
                    time_in_force,
                    state: OrderState::inactive(OrderError::UnsupportedOrderType(format!(
                        "Alpaca connector does not yet support OrderKind::{kind:?}"
                    ))),
                };
            }
        };

        // Validate trailing stop offset type — Alpaca only supports percent and absolute.
        if let OrderKind::TrailingStop {
            offset_type: TrailingOffsetType::BasisPoints,
            ..
        } = kind
        {
            return Order {
                key: order_key,
                side,
                price,
                quantity,
                kind,
                time_in_force,
                state: OrderState::inactive(OrderError::UnsupportedOrderType(
                    "Alpaca does not support TrailingOffsetType::BasisPoints; \
                     use Percentage or Absolute"
                        .to_string(),
                )),
            };
        }

        // StopLimit requires Order.price (the limit price applied once trigger fires).
        // Guard locally to avoid a wire round-trip producing a generic 422.
        if matches!(kind, OrderKind::StopLimit { .. }) && price.is_none() {
            return Order {
                key: order_key,
                side,
                price,
                quantity,
                kind,
                time_in_force,
                state: OrderState::inactive(OrderError::Rejected(ApiError::OrderRejected(
                    "StopLimit order requires Order.price (the limit price) to be set".to_string(),
                ))),
            };
        }

        // Extract stop/trailing parameters based on order kind.
        let (stop_price, trail_percent, trail_price) = match kind {
            OrderKind::Stop { trigger_price } | OrderKind::StopLimit { trigger_price } => {
                (Some(trigger_price.to_string()), None, None)
            }
            OrderKind::TrailingStop {
                offset,
                offset_type,
                ..
            } => match offset_type {
                TrailingOffsetType::Percentage => (None, Some(offset.to_string()), None),
                TrailingOffsetType::Absolute => (None, None, Some(offset.to_string())),
                TrailingOffsetType::BasisPoints => unreachable!("validated above"),
            },
            // TakeProfit/TakeProfitLimit rejected by map_order_kind → unreachable here
            OrderKind::Market
            | OrderKind::Limit
            | OrderKind::TakeProfit { .. }
            | OrderKind::TakeProfitLimit { .. }
            | OrderKind::TrailingStopLimit { .. }
            | OrderKind::TrailingStopFixedLimit { .. }
            | OrderKind::ConditionalUnresolved { .. } => (None, None, None),
        };

        let body = AlpacaOrderRequest {
            symbol: instrument.name().as_str(),
            qty: quantity.to_string(),
            side: map_side(side),
            order_type: order_type_str,
            time_in_force: tif_str,
            limit_price: match kind {
                OrderKind::Limit | OrderKind::StopLimit { .. } => price.map(|p| p.to_string()),
                _ => None,
            },
            stop_price,
            trail_percent,
            trail_price,
            client_order_id: Some(cid.0.as_str()),
            // position_intent is required for options orders and valid (but optional)
            // for equities. It is NOT a valid field for crypto orders and must be
            // omitted, or Alpaca will return 422 Unprocessable Entity.
            // We detect options by OCC symbol format; equities also get the field
            // as it aids intent tracking on margin accounts.
            position_intent: if is_options_or_equity_symbol(instrument.name().as_str()) {
                Some(intent)
            } else {
                None
            },
            // Non-bracket order: no bracket fields
            order_class: None,
            take_profit: None,
            stop_loss: None,
        };

        let http = self.http.clone();
        let rl = &self.rate_limiter;

        // Before sending: the order can fill, and its fill reach the account stream, before the
        // answer gives its order id.
        self.placed.insert_cid(cid.0.as_str());
        let result: Result<AlpacaOrderResponse, UnindexedClientError> =
            rest_with_retry(rl, || http.post(&self.orders_url).json(&body)).await;

        match result {
            Ok(resp) => {
                let state = placed_order_state(&resp, &order_key.instrument, quantity);
                self.known_live
                    .lock()
                    .placed(&order_key, quantity, kind, &state);
                self.placed.insert(placed_order_ids(&resp));

                Order {
                    key: order_key,
                    side,
                    price,
                    quantity,
                    kind,
                    time_in_force,
                    state,
                }
            }
            Err(e) => {
                let order_err = order_post_error(e);
                Order {
                    key: order_key,
                    side,
                    price,
                    quantity,
                    kind,
                    time_in_force,
                    state: OrderState::inactive(order_err),
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// REST helpers
// ---------------------------------------------------------------------------

/// Maximum number of open orders returned by a single `/v2/orders` request.
///
/// Alpaca's API caps at 500; accounts exceeding this have an incomplete snapshot.
const MAX_OPEN_ORDERS: usize = 500;

/// How long before the first fill to join the orders listing of [`fetch_broker_order_ids`]
/// starts. The listing filters on when an order was submitted, and an order Alpaca places itself
/// fills at once, so the lead only covers a fill whose order was submitted just before it.
const BROKER_ORDER_LEAD: SignedDuration = SignedDuration::from_hours(1);

/// The most pages of [`ORDER_PAGE_SIZE`] orders [`fetch_broker_order_ids`] reads.
const MAX_ORDER_PAGES: usize = 50;

/// The most orders one page of Alpaca's orders listing holds.
const ORDER_PAGE_SIZE: usize = 500;

/// An order as [`fetch_broker_order_ids`] reads it from Alpaca's orders listing: only what the
/// listing is read for, so an order whose other fields are absent or of another shape (a
/// multi-leg order's, say) does not fail the page.
#[derive(Debug, Deserialize)]
struct AlpacaListedOrder {
    id: String,
    /// See [`AlpacaOrderResponse::origin`].
    #[serde(default)]
    origin: Option<String>,
    /// See [`AlpacaOrderResponse::broker_reason`].
    #[serde(default)]
    broker_reason: Option<String>,
    /// When Alpaca took the order, which the listing's `after` and `until` filter on. Nullable
    /// in Alpaca's schema.
    #[serde(default)]
    submitted_at: Option<String>,
    /// The fallback for a null `submitted_at`.
    #[serde(default)]
    created_at: Option<String>,
}

/// What one [`fetch_broker_order_ids`] call read.
#[derive(Debug, Default)]
struct BrokerOrders {
    /// The order ids of the orders Alpaca placed itself, among those read.
    ids: FnvHashSet<String>,
    /// Set when the listing stopped short of its end: every order submitted before this time was
    /// read, and some from it on may not have been. A fill before it is joined in full.
    read_before: Option<Timestamp>,
}

/// The orders Alpaca placed itself (`origin: "broker"`, see [`origin::origin_of`]) among those
/// submitted from [`BROKER_ORDER_LEAD`] before `first` to `last`, the first and last fills to
/// join, or to now with no `last`: what [`ExecutionClient::fetch_trades`] and the account
/// stream's fill recovery join their fills to, so they report as the stream does which fills
/// Alpaca's own orders made.
///
/// One `GET /v2/orders?status=all&direction=asc&limit=500` with `after` and `until`, paged by
/// submission time. A page that is full is followed by one from the millisecond before its last
/// order's, so orders sharing that millisecond are read again rather than skipped. Reads at most
/// [`MAX_ORDER_PAGES`] pages; one that stops there, or cannot advance, logs a warning and says
/// how far it read ([`BrokerOrders::read_before`]).
///
/// # Errors
///
/// A failed request, as [`rest_with_retry`] reports it.
async fn fetch_broker_order_ids(
    http: &reqwest::Client,
    rate_limiter: &RateLimitTracker,
    base: &str,
    first: Timestamp,
    last: Option<Timestamp>,
) -> Result<BrokerOrders, UnindexedClientError> {
    let url = format!("{base}/v2/orders");
    let mut after = first
        .checked_sub(BROKER_ORDER_LEAD)
        .unwrap_or(Timestamp::UNIX_EPOCH)
        .max(Timestamp::UNIX_EPOCH);
    // Alpaca's `until` is exclusive and read to the millisecond: the one after `last` keeps it. A
    // `last` not yet reached sends none, as the activities read does, so a far-future one cannot
    // overflow.
    let until = last.filter(|last| *last < Timestamp::now()).map(|last| {
        rfc3339_millis(
            last.checked_add(SignedDuration::from_millis(1))
                .unwrap_or(last),
        )
    });
    let page_size = ORDER_PAGE_SIZE.to_string();
    let mut broker = BrokerOrders::default();
    for _ in 0..MAX_ORDER_PAGES {
        let after_param = rfc3339_millis(after);
        let page: Vec<AlpacaListedOrder> = rest_with_retry(rate_limiter, || {
            let request = http.get(&url).query(&[
                ("status", "all"),
                ("direction", "asc"),
                ("limit", page_size.as_str()),
                ("after", after_param.as_str()),
            ]);
            match &until {
                Some(until) => request.query(&[("until", until.as_str())]),
                None => request,
            }
        })
        .await?;
        for order in &page {
            let origin = origin::origin_of(order.origin.as_deref());
            // Logged once per listing, though pages overlap by a millisecond.
            if origin == TradeOrigin::Liquidation && broker.ids.insert(order.id.clone()) {
                origin::log_broker_order(&order.id, origin, order.broker_reason.as_deref());
            }
        }
        if page.len() < ORDER_PAGE_SIZE {
            return Ok(broker);
        }
        // The millisecond of the last order read: every order before it is read.
        let Some(last_read) = page
            .last()
            .and_then(|order| {
                order
                    .submitted_at
                    .as_deref()
                    .or(order.created_at.as_deref())
            })
            .and_then(parse_timestamp)
            .map(floor_millis)
        else {
            warn!(
                after = %after,
                "Alpaca orders listing: a full page's last order has no submission time - orders past it count as ordinary, not as Alpaca's own"
            );
            broker.read_before = Some(after);
            return Ok(broker);
        };
        let next = last_read.checked_sub(SignedDuration::from_millis(1)).ok();
        match next {
            // Compared to the millisecond, as `after` is sent.
            Some(next) if next > floor_millis(after) => after = next,
            _ => {
                warn!(
                    after = %after,
                    "Alpaca orders listing: a full page did not advance - orders past it count as ordinary, not as Alpaca's own"
                );
                broker.read_before = Some(last_read);
                return Ok(broker);
            }
        }
    }
    warn!(
        max_pages = MAX_ORDER_PAGES,
        after = %after,
        "Alpaca orders listing: page limit reached - orders past it count as ordinary, not as Alpaca's own"
    );
    // `after` is the millisecond before the last order read: every order before that one's
    // millisecond is read.
    broker.read_before = after.checked_add(SignedDuration::from_millis(1)).ok();
    Ok(broker)
}

/// The order ids of an order this client placed: its own, and its legs' for a bracket.
fn placed_order_ids(order: &AlpacaOrderResponse) -> impl Iterator<Item = &str> {
    std::iter::once(order.id.as_str()).chain(order.legs.iter().flatten().map(|leg| leg.id.as_str()))
}

/// Fetch all open orders from Alpaca, optionally filtered by symbol.
///
/// # Errors
///
/// Returns [`UnindexedClientError::TruncatedSnapshot`] when exactly 500 results
/// are returned, indicating the API limit was likely hit and data may be incomplete.
/// This is an Alpaca API limitation with no pagination support for open orders.
async fn fetch_raw_open_orders(
    http: &reqwest::Client,
    rate_limiter: &RateLimitTracker,
    base: &str,
    instruments: &[InstrumentNameExchange],
) -> Result<Vec<AlpacaOrderResponse>, UnindexedClientError> {
    let orders: Vec<AlpacaOrderResponse> = if instruments.is_empty() {
        rest_with_retry(rate_limiter, || {
            http.get(format!("{base}/v2/orders"))
                .query(&[("status", "open"), ("limit", "500")])
        })
        .await?
    } else {
        // Alpaca's symbols are upper case; a name the caller spelled otherwise is sent as Alpaca
        // spells it, and once.
        let symbols = instruments
            .iter()
            .map(|i| upper_symbol(i.name().as_str()))
            .unique()
            .join(",");
        rest_with_retry(rate_limiter, || {
            http.get(format!("{base}/v2/orders")).query(&[
                ("status", "open"),
                ("limit", "500"),
                ("symbols", &symbols),
            ])
        })
        .await?
    };
    if orders.len() == MAX_OPEN_ORDERS {
        warn!(
            limit = MAX_OPEN_ORDERS,
            "Alpaca fetch_raw_open_orders: received exactly {MAX_OPEN_ORDERS} results — \
             response is likely truncated"
        );
        return Err(UnindexedClientError::TruncatedSnapshot {
            limit: MAX_OPEN_ORDERS,
        });
    }
    Ok(orders)
}

// ---------------------------------------------------------------------------
// Activity pagination
// ---------------------------------------------------------------------------

/// Maximum number of pages fetched by one [`paginate_activities`] call.
///
/// 50 pages × 100 items = 5 000 fills. It bounds how long one read, such as a reconnect's
/// recovery, can take; a read that reaches it says where to read on from.
const MAX_ACTIVITY_PAGES: usize = 50;

/// An account activity that [`paginate_activities`] pages through.
trait PagedActivity: DeserializeOwned {
    /// The activity's id, which is also the token for the page after it.
    fn id(&self) -> &str;
    /// The time Alpaca orders activities by and applies `after` and `until` to, or `None` when it
    /// does not parse.
    fn time(&self) -> Option<Timestamp>;
}

impl PagedActivity for AlpacaActivity {
    fn id(&self) -> &str {
        &self.id
    }

    fn time(&self) -> Option<Timestamp> {
        parse_timestamp(&self.transaction_time)
    }
}

impl PagedActivity for AlpacaNonTradeActivity {
    fn id(&self) -> &str {
        &self.id
    }

    fn time(&self) -> Option<Timestamp> {
        self.created_at.as_deref().and_then(parse_timestamp)
    }
}

/// The `activity_types` a read of fills asks for.
const FILL_ACTIVITIES: &str = "FILL";

/// The `activity_types` [`AlpacaClient::fetch_cash_flows`] asks for.
const CASH_FLOW_ACTIVITIES: &str = "INT,FEE,PTC,PTR";

/// The `activity_types` [`AlpacaClient::fetch_option_events`] asks for.
const OPTION_EVENT_ACTIVITIES: &str = "OPASN,OPEXC,OPEXP,OPTRD";

/// The last millisecond of a day, where [`AlpacaClient::fetch_option_events`] ends its read.
const LAST_MILLISECOND: Time = jiff::civil::time(23, 59, 59, 999_000_000);

/// The UTC date `time` falls on.
fn utc_date(time: Timestamp) -> Date {
    Offset::UTC.to_datetime(time).date()
}

/// `time` as RFC 3339 in UTC, to the millisecond (`2026-10-05T14:30:00.123Z`), the form Alpaca's
/// `after` and `until` take. Truncates below the millisecond.
fn rfc3339_millis(time: Timestamp) -> String {
    time.strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

/// Where a bounded read of `start..=end` that stopped at `resume` should read on from: `None` when
/// it read the whole span, or `Err(())` when a read from `resume` would stop where this one did.
///
/// Alpaca's `until` is not exact, and is not sent for an `end` not yet reached, so a read can run
/// past `end`. Activities are ascending by millisecond, so a resume past `end` means every
/// activity in the span was read.
fn span_resume(
    resume: Option<Timestamp>,
    start: Timestamp,
    end: Timestamp,
) -> Result<Option<Timestamp>, ()> {
    let resume = resume.filter(|resume| *resume <= end);
    if resume.is_some_and(|resume| resume <= floor_millis(start)) {
        return Err(());
    }
    Ok(resume)
}

/// What one [`paginate_activities`] call read.
struct ActivityPage<A> {
    /// Every activity read, in Alpaca's ascending order.
    activities: Vec<A>,
    /// Set when the read stopped at [`MAX_ACTIVITY_PAGES`]: every activity before this time was
    /// read, and some from it on may not have been.
    resume: Option<Timestamp>,
}

/// `time` rounded down to the millisecond.
fn floor_millis(time: Timestamp) -> Timestamp {
    const NANOS_PER_MILLI: i128 = 1_000_000;
    let floored = time.as_nanosecond().div_euclid(NANOS_PER_MILLI) * NANOS_PER_MILLI;
    Timestamp::from_nanosecond(floored).unwrap_or(time)
}

/// Fetch the activities of the `activity_types` named in `types` (comma-separated) from `start`,
/// and up to `end` if given, using token-based pagination.
///
/// Alpaca returns up to `ALPACA_MAX_ACTIVITIES` per page. If a full page is
/// returned, the next request uses the last item's `id` as the `page_token`.
/// Pagination terminates when a page has fewer items than `page_size`, or after
/// [`MAX_ACTIVITY_PAGES`] pages (whichever comes first).
///
/// # Bounds
///
/// Alpaca's `after` and `until` are not exact. Observed on paper (2026-10-05):
/// - `after` matches an activity whose time, rounded down to the millisecond, is at or after it.
///   So a microsecond `after` drops the rest of its own millisecond. It is sent rounded down to
///   the millisecond, which reads the whole of `start`'s.
/// - `until` matched no single rule: exact to the microsecond for one fill, yet including a fill
///   15 µs past it for two that shared a millisecond. It is sent as the millisecond after
///   `end`'s, or not at all for an `end` not yet reached, and callers apply `end` to what is
///   read.
///
/// So the activities read can begin before `start` and end after `end`, within their
/// milliseconds.
///
/// # Resuming
///
/// Within one millisecond Alpaca orders activities by id, not by time, so a read cut inside a
/// millisecond may not have reached an earlier fill in it. [`ActivityPage::resume`] is therefore
/// the millisecond of the last activity read, and a read from it reads that millisecond again.
// Compile-time string form of ALPACA_MAX_ACTIVITIES (avoids runtime to_string() allocation).
const PAGE_SIZE_STR: &str = "100"; // must match ALPACA_MAX_ACTIVITIES
const _: () = assert!(
    ALPACA_MAX_ACTIVITIES == 100,
    "PAGE_SIZE_STR must be updated to match ALPACA_MAX_ACTIVITIES",
);

async fn paginate_activities<A: PagedActivity>(
    http: &reqwest::Client,
    rate_limiter: &RateLimitTracker,
    base: &str,
    types: &str,
    start: Timestamp,
    end: Option<Timestamp>,
) -> Result<ActivityPage<A>, UnindexedClientError> {
    // Clamped to the epoch so a far-past `start` still formats as RFC 3339; Alpaca holds nothing
    // older. An `end` not yet reached sends no `until`, so a far-future one cannot overflow.
    let after = rfc3339_millis(floor_millis(start.max(Timestamp::UNIX_EPOCH)));
    let until = end
        .filter(|end| *end < Timestamp::now())
        .map(|end| rfc3339_millis(floor_millis(end) + SignedDuration::from_millis(1)));
    let mut all = Vec::with_capacity(ALPACA_MAX_ACTIVITIES);
    let mut page_token: Option<String> = None;
    let mut pages = 0usize;
    let mut truncated = false;

    loop {
        if pages >= MAX_ACTIVITY_PAGES {
            truncated = true;
            break;
        }
        pages += 1;
        // Borrow page_token as &str so the closure can capture by reference without cloning.
        let page_token_ref = page_token.as_deref();
        let activities: Vec<A> = rest_with_retry(rate_limiter, || {
            let mut req = http.get(format!("{base}/v2/account/activities")).query(&[
                ("activity_types", types),
                ("after", after.as_str()),
                ("page_size", PAGE_SIZE_STR),
                ("direction", "asc"),
            ]);
            if let Some(until) = until.as_deref() {
                req = req.query(&[("until", until)]);
            }
            if let Some(token) = page_token_ref {
                req = req.query(&[("page_token", token)]);
            }
            req
        })
        .await?;

        let page_len = activities.len();
        // Capture the page token from the current page BEFORE extending `all`, so that
        // any future filtering between here and all.extend cannot shift the last element
        // and cause the same page to be re-fetched indefinitely.
        //
        // Alpaca activity IDs are ULID-format (monotonically increasing) and are accepted
        // as exclusive page_token cursors by GET /v2/account/activities: the next page
        // begins with the item AFTER the token, so the boundary item is not re-delivered.
        // The pagination contract relies on this property — verify against Alpaca API docs
        // if behaviour changes.
        let page_token_candidate = activities.last().map(|a| a.id().to_owned());
        all.extend(activities);

        if page_len < ALPACA_MAX_ACTIVITIES {
            break;
        }
        match page_token_candidate {
            Some(token) if !token.is_empty() => {
                debug!("Alpaca paginate_activities: fetching next page ({page_len} results)");
                page_token = Some(token);
            }
            // Empty token or no last item — pagination complete.
            // Guard against empty string to prevent infinite loop if Alpaca ever
            // returns a full page with last.id = "" (would restart from beginning).
            _ => break,
        }
    }

    // Activities are ascending by millisecond, so the last one whose time parses bounds what is
    // left. None parsing leaves everything from `start`.
    let resume = truncated.then(|| {
        floor_millis(
            all.iter()
                .rev()
                .find_map(PagedActivity::time)
                .unwrap_or(start),
        )
    });
    Ok(ActivityPage {
        activities: all,
        resume,
    })
}

// ---------------------------------------------------------------------------
// WebSocket connection manager
// ---------------------------------------------------------------------------

/// Long-running task managing the WebSocket lifecycle for account_stream.
///
/// Loop: connect → auth → subscribe → fill recovery → ended-order check → stream events → on
/// disconnect → backoff → reconnect. The `tx` channel persists across reconnections so the
/// consumer sees a seamless event stream.
///
/// Terminates when the consumer drops the stream or max reconnect attempts are
/// exhausted.
#[allow(clippy::cognitive_complexity)] // the inner select! loop owns `ws` and mutates `budget` —
// extracting to a function requires threading 4 non-Clone values (ws, tx, dedup, budget)
// through the call, which adds more complexity than it removes
async fn connection_manager(
    tx: mpsc::UnboundedSender<UnindexedAccountEvent>,
    dedup: SharedDedupCache,
    config: Arc<AlpacaConfig>,
    http: reqwest::Client,
    rate_limiter: Arc<RateLimitTracker>,
    known: SharedKnownLiveOrders,
    placed: PlacedOrders,
    cancels: CancelsRequested,
    amends: Amends,
    instruments: Vec<InstrumentNameExchange>,
    initial_ws: Option<WebSocket>,
) {
    let mut budget = ReconnectBudget::new("Alpaca", BackoffLimits::ACCOUNT_STREAM);
    // The last message before the stream dropped, which fill recovery reads on from.
    let mut disconnected: Option<HostMoment> = None;
    // Alpaca's clock, from the times it stamped on the events the stream received.
    let mut clock = VenueClock::new();
    // Instruments whose known-live orders a reconnect has yet to check: checked after the fills,
    // and retried on a timer while connected, once due.
    let mut unchecked = UncheckedOrders::default();
    // The replaces the stream has seen, and the ends of orders replaced it holds for their
    // replacements.
    let mut replaces = ReplaceTracker::default();
    // The origins read of orders this client did not place, and the fills held for those reads.
    let mut origins = OriginTracker::new(placed);
    let mut current_ws = initial_ws;

    'outer: loop {
        // --- Connect (skip on first iteration if initial_ws was provided) ---
        let mut ws = match current_ws.take() {
            Some(ws) => ws,
            None => match connect_and_subscribe(&config).await {
                Ok(ws) => ws,
                Err(e) => {
                    error!(%e, "Alpaca WS connect/subscribe failed");
                    if !budget.wait().await {
                        error!("Alpaca max reconnect attempts exhausted");
                        // Signal terminal stream death in-band before tx drops.
                        emit_stream_terminated(
                            &tx,
                            ExchangeId::AlpacaBroker,
                            StreamTerminationReason::ReconnectBudgetExhausted {
                                attempts: budget.attempts(),
                                last_error: e.to_string(),
                            },
                        );
                        break;
                    }
                    continue;
                }
            },
        };
        info!("Alpaca account_stream connected and subscribed");
        // the budget is NOT reset here: a server that accepts each handshake and closes the
        // connection at once would then be retried at the first backoff wait forever, never
        // exhausting the budget. The stream loop resets it on a frame received once the connection
        // has lasted a heartbeat window.

        // --- Fill recovery after reconnect ---
        // Runs before the event loop so live events arriving during recovery are
        // captured by the already-connected WS session. The dedup cache prevents
        // duplicates between recovered REST fills and live WS events.
        if let Some(last) = disconnected.take() {
            // The live stream is already subscribed, so every fill Alpaca stamps after `end`
            // arrives live.
            let end = clock.span_end(last, HostMoment::now());
            recover_fills_or_report(
                &http,
                &rate_limiter,
                &instruments,
                config.rest_base_url(),
                fill_recovery_start(&clock, last),
                end,
                Duration::from_secs(FILL_RECOVERY_TIMEOUT_SECS),
                &tx,
                &dedup,
                &known,
                &origins,
            )
            .await;
            // Only the instruments this stream recovers fills for, every one when none is named.
            let held = {
                let known = known.lock();
                if instruments.is_empty() {
                    known.instruments()
                } else {
                    known.instruments_among(&instruments)
                }
            };
            unchecked.open(held);
        }

        // --- Stream events ---
        // Each iteration of the inner loop polls ws.next(), a heartbeat timer,
        // and tx.closed() simultaneously via select!. The heartbeat deadline is
        // reset on every received message (rolling window).
        //
        // The timer is pinned once and reset in-place via Sleep::reset(), avoiding
        // a new Sleep allocation and Tokio timer-wheel registration per loop iteration.
        // Track the moment of the last received message. Used to anchor
        // fill recovery after a heartbeat timeout: the time at reconnect
        // would be ~HEARTBEAT_TIMEOUT_SECS after the last real message, causing
        // the recovery window to miss fills in that silent period.

        let mut last_message = HostMoment::now();
        let heartbeat = tokio::time::sleep(Duration::from_secs(HEARTBEAT_TIMEOUT_SECS));
        tokio::pin!(heartbeat);
        // Due when the end of an order replaced, held for its replacement, is to be sent anyway.
        // Reset to the earliest held after each message; its arm is off while none is held.
        let replace_hold = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(replace_hold);
        // REST reads of replacements the tracker asked for, run beside the stream so it keeps
        // reading. Those in flight when the stream drops are dropped with the ends held for them.
        let mut replacement_reads = futures::stream::FuturesUnordered::new();
        // Due when the fills held for the read of their order's origin are to be sent anyway.
        // Reset to the earliest held after each message; its arm is off while none is held.
        let origin_hold = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(origin_hold);
        // REST reads of the orders of fills held for their origin, run beside the stream as the
        // replacement reads are. Those in flight when the stream drops are dropped, and the fills
        // held for them are sent without their origin.
        let mut origin_reads = futures::stream::FuturesUnordered::new();
        // A connection still receiving a heartbeat window after the stream loop starts is proven
        // stable: the failures before it are cleared, so only consecutive ones exhaust the budget.
        let stable_from = tokio::time::Instant::now() + Duration::from_secs(HEARTBEAT_TIMEOUT_SECS);

        // How the orders held as live ended: checked alongside the stream, so it is read, and a
        // disconnect seen, from the start. Fill recovery has finished or given up above, so the
        // fills come first. Dropping this when the stream loop ends loses nothing, since each
        // lookup and each check is settled in one step as soon as it ends.
        let order_checks = run_order_checks(
            &http,
            &rate_limiter,
            &config,
            &known,
            &cancels,
            &mut unchecked,
            &tx,
        );
        tokio::pin!(order_checks);

        // Resets the rolling heartbeat deadline, records the receive moment, and clears
        // the backoff once the connection is proven stable.
        // The block writes several of the loop's locals in place: a closure would hold `&mut`
        // borrows of them across the `select!`, and a function would need each passed at every
        // message-bearing arm, so a macro repeats it instead.
        // NOTE: must be defined AFTER the variables it captures for macro hygiene.
        macro_rules! reset_heartbeat {
            () => {
                let now = tokio::time::Instant::now();
                heartbeat
                    .as_mut()
                    .reset(now + Duration::from_secs(HEARTBEAT_TIMEOUT_SECS));
                last_message = HostMoment::new(Timestamp::now(), now);
                if now >= stable_from {
                    budget.reset();
                }
            };
        }
        // Points the replace hold timer at the earliest end held, if any.
        macro_rules! reset_replace_hold {
            () => {
                if let Some(deadline) = replaces.next_deadline() {
                    replace_hold.as_mut().reset(deadline);
                }
            };
        }
        // Starts the REST reads of replacements the tracker asked for since the last call.
        macro_rules! start_replacement_reads {
            () => {
                for id in replaces.take_reads() {
                    replacement_reads.push(read_order(
                        http.clone(),
                        rate_limiter.clone(),
                        config.clone(),
                        id,
                    ));
                }
            };
        }
        // Points the origin hold timer at the earliest fill held, if any.
        macro_rules! reset_origin_hold {
            () => {
                if let Some(deadline) = origins.next_deadline() {
                    origin_hold.as_mut().reset(deadline);
                }
            };
        }
        // Starts the REST reads of orders the origin tracker asked for since the last call.
        macro_rules! start_origin_reads {
            () => {
                for id in origins.take_reads() {
                    origin_reads.push(read_order(
                        http.clone(),
                        rate_limiter.clone(),
                        config.clone(),
                        id,
                    ));
                }
            };
        }
        // Sends `updates` the origin tracker released, through the replace tracker.
        macro_rules! forward_updates {
            ($updates:expr) => {
                let now = tokio::time::Instant::now();
                for update in $updates {
                    forward_update(update, &mut replaces, &tx, &dedup, &known, now);
                }
                start_replacement_reads!();
                reset_replace_hold!();
            };
        }
        // Distinguishes why the inner stream loop exited so the terminal emit below can report a
        // meaningful `last_error`. The consumer-drop arm uses `break 'outer` and never yields one.
        enum DisconnectReason {
            ServerClose,
            Error(String),
            StreamEnded,
            HeartbeatTimeout,
        }
        let reason = loop {
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(WsMessage::Ping(_))) => {
                            // tokio-tungstenite automatically queues a Pong when poll_next
                            // returns a Ping; sending a second Pong would be a duplicate.
                            reset_heartbeat!();
                        }
                        Some(Ok(WsMessage::Text(text))) => {
                            process_ws_text(
                                text.as_str(),
                                &tx,
                                &dedup,
                                &known,
                                &cancels,
                                &amends,
                                &mut clock,
                                &mut replaces,
                                &mut origins,
                            );
                            start_replacement_reads!();
                            reset_replace_hold!();
                            start_origin_reads!();
                            reset_origin_hold!();
                            reset_heartbeat!();
                        }
                        Some(Ok(WsMessage::Binary(bytes))) => {
                            // Alpaca paper trading sends binary-framed JSON.
                            match std::str::from_utf8(&bytes) {
                                Ok(text) => {
                                    process_ws_text(
                                        text,
                                        &tx,
                                        &dedup,
                                        &known,
                                        &cancels,
                                        &amends,
                                        &mut clock,
                                        &mut replaces,
                                        &mut origins,
                                    );
                                    start_replacement_reads!();
                                    reset_replace_hold!();
                                    start_origin_reads!();
                                    reset_origin_hold!();
                                    // Only reset heartbeat for valid UTF-8 frames that may carry
                                    // real events. A corrupt binary frame (e.g. from a proxy)
                                    // must not keep the watchdog from firing.
                                    reset_heartbeat!();
                                }
                                Err(e) => warn!(%e, "Alpaca WS binary frame: not valid UTF-8"),
                            }
                        }
                        Some(Ok(WsMessage::Close(frame))) => {
                            warn!(frame = ?frame, "Alpaca WS closed by server");
                            break DisconnectReason::ServerClose;
                        }
                        Some(Ok(_)) => {} // Pong, Frame — ignore
                        Some(Err(e)) => {
                            warn!(%e, "Alpaca WS error, reconnecting");
                            break DisconnectReason::Error(e.to_string());
                        }
                        None => {
                            warn!("Alpaca WS stream ended, reconnecting");
                            break DisconnectReason::StreamEnded;
                        }
                    }
                }
                () = &mut order_checks => {}
                Some((id, read)) = replacement_reads.next(), if !replacement_reads.is_empty() => {
                    let now = tokio::time::Instant::now();
                    for event in replacement_read_events(&id, read, &mut replaces, now) {
                        send_ws_event(event, &tx, &dedup, &known);
                    }
                    reset_replace_hold!();
                }
                () = &mut replace_hold, if replaces.next_deadline().is_some() => {
                    for event in replaces.expire(tokio::time::Instant::now()) {
                        send_ws_event(event, &tx, &dedup, &known);
                    }
                    reset_replace_hold!();
                }
                Some((id, read)) = origin_reads.next(), if !origin_reads.is_empty() => {
                    forward_updates!(origins.process_read(&id, origin_read(read)));
                    reset_origin_hold!();
                }
                () = &mut origin_hold, if origins.next_deadline().is_some() => {
                    forward_updates!(origins.expire(tokio::time::Instant::now()));
                    reset_origin_hold!();
                }
                _ = &mut heartbeat => {
                    warn!(
                        timeout_secs = HEARTBEAT_TIMEOUT_SECS,
                        "Alpaca heartbeat timeout, reconnecting"
                    );
                    // Heartbeat timeout is a failure — do NOT reset backoff here.
                    break DisconnectReason::HeartbeatTimeout;
                }
                _ = tx.closed() => {
                    debug!("Alpaca account_stream consumer dropped, terminating");
                    let _ = tokio::time::timeout(
                        Duration::from_secs(WS_CLOSE_TIMEOUT_SECS),
                        ws.close(None),
                    ).await;
                    // Consumer dropped the receiver — no StreamTerminated emit (channel already
                    // closed, so it would be a no-op; see emit_stream_terminated docs).
                    break 'outer;
                }
            }
        };

        // --- Record the disconnect for fill recovery ---
        // Anchor to the last message, not now. For heartbeat-triggered
        // disconnects, now would be ~HEARTBEAT_TIMEOUT_SECS after the last
        // real message, causing the recovery window to miss fills in that gap.
        disconnected = Some(last_message);
        // The fills held for their origin are recorded as delivered, so recovery would not deliver
        // them again: they are sent now, without it, before the replace hold drops what it holds.
        let now = tokio::time::Instant::now();
        for update in origins.flush() {
            forward_update(update, &mut replaces, &tx, &dedup, &known, now);
        }
        // An order replaced whose end is held was not seen to end, so it is still held as live,
        // and the reconnect's check of the orders that ended while disconnected reports it.
        let dropped = replaces.drop_held();
        if dropped > 0 {
            info!(
                dropped,
                "Alpaca WS: disconnected holding replaced orders' ends for their replacements - the reconnect's order check reports them"
            );
        }

        // --- Close stale WS ---
        let _ =
            tokio::time::timeout(Duration::from_secs(WS_CLOSE_TIMEOUT_SECS), ws.close(None)).await;

        if tx.is_closed() {
            // Consumer dropped the receiver — no StreamTerminated emit (channel already closed,
            // so it would be a no-op; see emit_stream_terminated docs).
            break;
        }
        if !budget.wait().await {
            error!("Alpaca max reconnect attempts exhausted, stream terminating");
            // Surrender after repeated reconnects: report the failure that triggered this round
            // (consumer-drop already broke out via `break 'outer`).
            let last_error = match reason {
                DisconnectReason::HeartbeatTimeout => {
                    format!("heartbeat timeout ({HEARTBEAT_TIMEOUT_SECS}s)")
                }
                DisconnectReason::ServerClose => "WebSocket closed by server".to_string(),
                DisconnectReason::Error(e) => e,
                DisconnectReason::StreamEnded => "WebSocket stream ended".to_string(),
            };
            emit_stream_terminated(
                &tx,
                ExchangeId::AlpacaBroker,
                StreamTerminationReason::ReconnectBudgetExhausted {
                    attempts: budget.attempts(),
                    last_error,
                },
            );
            break;
        }
    }
}

/// Error during WebSocket handshake (auth + subscribe).
///
/// Separates transport errors (network issues, connection drops) from auth errors
/// (invalid credentials) so callers can apply appropriate retry logic.
#[derive(Debug)]
enum HandshakeError {
    /// Network-level failure (WS send failed, connection dropped).
    /// Transient — retry with backoff.
    Transport(String),
    /// Authentication rejected by Alpaca (invalid/expired credentials).
    /// Not transient — do not retry without credential changes.
    Auth(String),
}

/// Connect to the Alpaca WebSocket, authenticate, and subscribe to trade_updates.
///
/// On auth or subscribe failure the connection is closed cleanly.
async fn connect_and_subscribe(config: &AlpacaConfig) -> Result<WebSocket, UnindexedClientError> {
    let url = config.stream_url();
    debug!(%url, "Alpaca: connecting to WebSocket");

    let mut ws = rustrade_integration::protocol::websocket::connect_with(url, &config.network)
        .await
        .map_err(|e| {
            UnindexedClientError::Connectivity(ConnectivityError::Socket(format!(
                "WS connect: {}",
                e.message_with_causes()
            )))
        })?;

    // auth + subscribe with overall timeout
    let result = tokio::time::timeout(
        Duration::from_secs(WS_HANDSHAKE_TIMEOUT_SECS),
        ws_handshake(&mut ws, config),
    )
    .await;

    match result {
        Ok(Ok(())) => Ok(ws),
        Ok(Err(HandshakeError::Transport(e))) => {
            let _ = ws.close(None).await;
            Err(UnindexedClientError::Connectivity(
                ConnectivityError::Socket(e),
            ))
        }
        Ok(Err(HandshakeError::Auth(e))) => {
            let _ = ws.close(None).await;
            Err(UnindexedClientError::Api(ApiError::Unauthenticated(e)))
        }
        Err(_) => {
            let _ = ws.close(None).await;
            Err(UnindexedClientError::Connectivity(
                ConnectivityError::Timeout,
            ))
        }
    }
}

/// Perform the Alpaca WS auth + subscribe sequence on a connected WebSocket.
///
/// Protocol:
/// 1. Send `{"action":"auth","key":...,"secret":...}`
/// 2. Await `{"stream":"authorization","data":{"status":"authorized",...}}`
/// 3. Send `{"action":"listen","data":{"streams":["trade_updates"]}}`
/// 4. Await `{"stream":"listening","data":{"streams":["trade_updates"]}}`
async fn ws_handshake(ws: &mut WebSocket, config: &AlpacaConfig) -> Result<(), HandshakeError> {
    // Step 1: send auth
    let auth = serde_json::json!({
        "action": "auth",
        "key": config.api_key(),
        // direct field access within module — secret_key has no pub getter to
        // prevent external credential exposure
        "secret": config.secret_key,
    })
    .to_string();
    ws.send(WsMessage::Text(auth.into()))
        .await
        .map_err(|e| HandshakeError::Transport(format!("WS auth send: {e}")))?;

    // Step 2: wait for authorization message
    loop {
        match ws.next().await {
            Some(Ok(WsMessage::Text(text))) => {
                if let Some(result) = check_auth_response(text.as_str()) {
                    result?;
                    break;
                }
            }
            Some(Ok(WsMessage::Binary(bytes))) => {
                if let Ok(text) = std::str::from_utf8(&bytes)
                    && let Some(result) = check_auth_response(text)
                {
                    result?;
                    break;
                }
            }
            Some(Err(e)) => {
                return Err(HandshakeError::Transport(format!(
                    "WS error during auth: {e}"
                )));
            }
            None => {
                return Err(HandshakeError::Transport(
                    "WS closed before auth response".into(),
                ));
            }
            _ => {} // ping/pong during auth — ignore
        }
    }

    // Step 3: subscribe to trade_updates
    let sub = serde_json::json!({
        "action": "listen",
        "data": { "streams": ["trade_updates"] }
    })
    .to_string();
    ws.send(WsMessage::Text(sub.into()))
        .await
        .map_err(|e| HandshakeError::Transport(format!("WS subscribe send: {e}")))?;

    // Step 4: wait for listening acknowledgment (optional but confirms subscription)
    loop {
        match ws.next().await {
            Some(Ok(WsMessage::Text(text))) => {
                if check_listen_ack(text.as_str()) {
                    break;
                }
                // Other messages in this window are NOT buffered and are permanently
                // dropped. On a reconnect, REST recovers the fills and how each order held
                // as live ended; any other lifecycle event is lost, as documented in
                // account_stream's doc comment.
                // Log at warn! for trade_updates (fill/lifecycle events) to ensure
                // production operators see dropped events; trace! for other streams.
                if let Ok(msg) = serde_json::from_str::<AlpacaStreamMessage<'_>>(text.as_str()) {
                    if msg.stream == "trade_updates" {
                        warn!(stream = %msg.stream, "WS trade_updates event dropped during listen-ack handshake — on a reconnect, fills and how orders held as live ended are recovered via REST; other lifecycle events are lost");
                    } else {
                        trace!(stream = %msg.stream, "WS message dropped during listen-ack handshake");
                    }
                } else {
                    trace!(
                        bytes = text.len(),
                        "WS non-stream message dropped during listen-ack handshake"
                    );
                }
            }
            Some(Ok(WsMessage::Binary(bytes))) => {
                if let Ok(text) = std::str::from_utf8(&bytes)
                    && check_listen_ack(text)
                {
                    break;
                }
                trace!(
                    bytes = bytes.len(),
                    "WS binary message dropped during listen-ack handshake"
                );
            }
            Some(Err(e)) => {
                return Err(HandshakeError::Transport(format!(
                    "WS error during subscribe: {e}"
                )));
            }
            None => {
                return Err(HandshakeError::Transport(
                    "WS closed before subscribe ack".into(),
                ));
            }
            _ => {}
        }
    }

    info!("Alpaca WS authenticated and subscribed to trade_updates");
    Ok(())
}

/// Parse a WS message to check for authorization response.
/// Returns `None` if the message is not an authorization response.
/// Returns `Some(Ok(()))` on success, `Some(Err(HandshakeError::Auth(...)))` on auth failure.
///
/// Uses `AlpacaStreamMessage` for consistency with the rest of the WS parsing pipeline.
fn check_auth_response(text: &str) -> Option<Result<(), HandshakeError>> {
    let msg = serde_json::from_str::<AlpacaStreamMessage<'_>>(text).ok()?;
    if msg.stream != "authorization" {
        return None;
    }
    // `Cow`, not `&str`: a status holding an escape is unescaped into a scratch buffer and cannot
    // be borrowed, so a `&str` field would fail the parse and leave the handshake waiting out its
    // timeout.
    #[derive(Deserialize)]
    struct AuthData<'a> {
        #[serde(borrow)]
        status: Cow<'a, str>,
    }
    let data = match serde_json::from_str::<AuthData<'_>>(msg.data.get()) {
        Ok(data) => data,
        Err(error) => {
            // Not a credential refusal, so not `HandshakeError::Auth`: the handshake keeps
            // waiting, and this says why it may time out.
            debug!(
                %error,
                raw = ?frame_excerpt(msg.data.get()),
                "Alpaca WS authorization answer not readable"
            );
            return None;
        }
    };
    if data.status == "authorized" {
        Some(Ok(()))
    } else {
        Some(Err(HandshakeError::Auth(format!(
            "Alpaca WS auth failed: status={}",
            data.status
        ))))
    }
}

/// Returns `true` if the WS message is a listening acknowledgment for trade_updates.
///
/// Uses `AlpacaStreamMessage` for consistency with the rest of the WS parsing pipeline.
fn check_listen_ack(text: &str) -> bool {
    let Ok(msg) = serde_json::from_str::<AlpacaStreamMessage<'_>>(text) else {
        return false;
    };
    if msg.stream != "listening" {
        return false;
    }
    // Owned: a stream name holding an escape cannot be borrowed, and serde borrows no string
    // inside a `Vec`. This runs once per connect.
    #[derive(Deserialize)]
    struct ListenData {
        streams: Vec<String>,
    }
    let data = match serde_json::from_str::<ListenData>(msg.data.get()) {
        Ok(data) => data,
        Err(error) => {
            debug!(
                %error,
                raw = ?frame_excerpt(msg.data.get()),
                "Alpaca WS listening answer not readable"
            );
            return false;
        }
    };
    data.streams.iter().any(|stream| stream == "trade_updates")
}

// ---------------------------------------------------------------------------
// Process incoming WS messages
// ---------------------------------------------------------------------------

/// Parse a raw WS text message and forward relevant account events to `tx`.
///
/// Each event is applied to `known` before it is sent, under the lock, so an order this reports
/// ending and a reconnect's check of it reach the consumer in the order they were decided, and the
/// check reports only an order not already reported.
///
/// A `canceled` event of an order in `cancels` is reported with [`EndReason::Requested`]: a cancel
/// this client asked for (see [`convert_trade_update_at`]).
///
/// What an event shows of an amend this client has in flight, `amends`, is read before the event
/// is converted (see [`Amends::observe`]). A replacement of such an amend that Alpaca rejects is
/// reported to no one: it never was an order, and its client order id is the order's own.
///
/// The time Alpaca stamped on a `trade_updates` event, of any kind, samples `clock` (see
/// [`trade_update_time`]), duplicates included: each was stamped by Alpaca's clock before it
/// arrived. A time this host filled in does not.
///
/// The events of a replace pass through `replaces`, which links a replacement's reports to the
/// order it replaces by its client order id too, and holds the end of the order replaced until the
/// replacement's first event has been sent (see [`ReplaceTracker`]). An end it holds is sent later,
/// by the stream's timer, or not at all if the stream disconnects first.
///
/// Before that, a fill of an order this client did not place waits in `origins` for the order's
/// origin to be read, with the order's later events behind it (see [`OriginTracker`]). They are
/// sent later, through `replaces`, by the stream's read or its timer, or when it disconnects.
fn process_ws_text(
    text: &str,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
    dedup: &SharedDedupCache,
    known: &SharedKnownLiveOrders,
    cancels: &CancelsRequested,
    amends: &Amends,
    clock: &mut VenueClock,
    replaces: &mut ReplaceTracker,
    origins: &mut OriginTracker,
) {
    let msg: AlpacaStreamMessage<'_> = match serde_json::from_str(text) {
        Ok(m) => m,
        Err(e) => {
            trace!(
                %e,
                raw = ?frame_excerpt(text),
                "Alpaca WS: skipped non-JSON message"
            );
            return;
        }
    };

    match msg.stream.as_str() {
        "trade_updates" => {
            let update: AlpacaTradeUpdate<'_> = match serde_json::from_str(msg.data.get()) {
                Ok(u) => u,
                Err(e) => {
                    // Use warn (not trace): the outer frame was valid trade_updates JSON,
                    // so failure here signals an unexpected payload format. Could indicate
                    // an Alpaca API change or a missing required field dropping a real
                    // event (e.g. a rejected order). Visible at production log levels.
                    warn!(
                        %e,
                        raw = ?frame_excerpt(msg.data.get()),
                        "Alpaca WS trade_updates: failed to deserialize event — event dropped"
                    );
                    return;
                }
            };

            // Read once: it samples the clock here, and stamps the events built below. Read before
            // the duplicate gate, so a frame without Alpaca's time warns even when it is then
            // dropped as a duplicate or an event type this client ignores.
            let time = trade_update_time(&update);
            if time.1 == TimeSource::Venue {
                clock.observe(time.0, tokio::time::Instant::now());
            }

            // Before the event is converted, held or dropped, the duplicate gate below included: an
            // amend waits for its proof, which must not wait behind a read of an order's origin,
            // and a final fill fill recovery already recorded is still proof the old order filled
            // first. Repeating a proof changes nothing: the first one stands.
            amends.observe(&amend_facts(&update, time.0));

            // PERF: Check dedup BEFORE constructing the full event for fill events.
            // This avoids heap allocations (Trade, InstrumentNameExchange, TradeId) on
            // duplicate fills, which occur on every reconnect during recovery overlap.
            if is_fill_event(&update)
                && is_duplicate_fill(dedup, ws_execution_id(&update), early_dedup_key(&update))
            {
                trace!("Alpaca WS: skipping duplicate fill event (early check)");
                return;
            }

            // The replacement of this client's amend, rejected, is no order: its client order id
            // is the order's own, so reporting it ended would end the order. Only a replacement of
            // an order this client amended, under a client order id it derived, is dropped.
            if update.event == "rejected"
                && update
                    .order
                    .replaces
                    .as_deref()
                    .is_some_and(|old| amends.is_ours(old))
                && update
                    .order
                    .client_order_id
                    .as_deref()
                    .is_some_and(amend::is_derived_cid)
            {
                debug!(
                    order_id = %update.order.id,
                    replaces = ?update.order.replaces,
                    "Alpaca WS: a replacement sent for an amend was rejected - not reported, the order is unchanged"
                );
                return;
            }

            // Neither amendment is in the Trading API's docs, and no real frame has been seen, so
            // log it whole: the first one shows what Alpaca sends.
            if is_trade_amendment(&update) {
                warn!(
                    event = %update.event,
                    raw = %msg.data.get(),
                    "Alpaca WS: a fill reported earlier was amended — reporting it as TradeAmended"
                );
            }

            // Read before the update is converted, and only for an event of a replace, so every
            // other event skips the tracker without allocating.
            let facts = replace_facts(&update, amends);
            if let Some(facts) = &facts {
                origins.learn_replace(facts);
            }
            // A correction carries the fill it corrects to, so it waits for the origin as a fill.
            let fill = is_fill_event(&update) || update.event.as_str() == "trade_correct";
            match origins.route(
                &update.order.id,
                update.order.client_order_id.as_deref(),
                fill,
            ) {
                Route::Hold => {
                    let id = update.order.id.clone();
                    let events = convert_trade_update_at(update, time, cancels)
                        .into_iter()
                        .flatten()
                        .collect();
                    origins.hold(id, Update { facts, events }, tokio::time::Instant::now());
                }
                Route::Pass(origin) => {
                    let converted = convert_trade_update_at(update, time, cancels)
                        .into_iter()
                        .flatten()
                        .map(|mut event| {
                            origin::set_origin(&mut event, origin);
                            event
                        });
                    match facts {
                        None => converted.for_each(|event| send_ws_event(event, tx, dedup, known)),
                        Some(facts) => replaces
                            .process(facts, converted.collect(), tokio::time::Instant::now())
                            .into_iter()
                            .for_each(|event| send_ws_event(event, tx, dedup, known)),
                    }
                }
            }
        }
        "authorization" | "listening" => {
            // Ack messages can appear during initial stream if the handshake was
            // not fully awaited. These are benign.
            trace!(stream = %msg.stream, "Alpaca WS: auth/listen ack received during stream");
        }
        other => {
            trace!(%other, "Alpaca WS: ignoring unknown stream type");
        }
    }
}

/// Send `event`, converted from the account stream, to `tx`, applying it to `known` first, under
/// the lock (see [`process_ws_text`]).
fn send_ws_event(
    event: UnindexedAccountEvent,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
    dedup: &SharedDedupCache,
    known: &SharedKnownLiveOrders,
) {
    // A resolved correction delivers its execution as the replacement trade. Should Alpaca also
    // list it as a FILL activity, recovery must not deliver it again. An unresolved one delivered
    // no trade, so recovery may.
    if let AccountEventKind::TradeAmended(amendment) = &event.kind
        && let TradeAmendmentKind::Corrected { replacement } = &amendment.kind
    {
        record_execution(dedup, &replacement.id.0);
    }
    let known = KnownLiveOrders::observes(&event.kind).then(|| {
        let mut known = known.lock();
        known.observe(&event);
        known
    });
    // Consumer dropped errors are benign; connection_manager will detect tx.closed() on the next
    // select! poll and exit cleanly.
    let _ = tx.send(event);
    drop(known);
}

/// Send `update`, which `origins` held and has released, through `replaces`, as
/// [`process_ws_text`] sends an update it does not hold.
fn forward_update(
    update: Update,
    replaces: &mut ReplaceTracker,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
    dedup: &SharedDedupCache,
    known: &SharedKnownLiveOrders,
    now: tokio::time::Instant,
) {
    match update.facts {
        None => update
            .events
            .into_iter()
            .for_each(|event| send_ws_event(event, tx, dedup, known)),
        Some(facts) => replaces
            .process(facts, update.events, now)
            .into_iter()
            .for_each(|event| send_ws_event(event, tx, dedup, known)),
    }
}

/// What `update` says that bears on an amend, for [`Amends::observe`]; `time` is its time.
fn amend_facts<'a>(update: &'a AlpacaTradeUpdate<'a>, time: Timestamp) -> AmendFacts<'a> {
    let order = &update.order;
    AmendFacts {
        event: update.event.as_str(),
        id: order.id.as_str(),
        status: order.status.as_str(),
        replaces: order.replaces.as_deref(),
        replaced_by: order.replaced_by.as_deref(),
        filled: order.filled_qty,
        time,
    }
}

/// What `update` says about a replace, for [`ReplaceTracker`]: `None` unless it is a
/// `pending_replace` or a `replaced`, or its order replaces another.
///
/// A `replaced` of an order this client sent an amend of ([`Amends::is_ours`]) is
/// [`ReplaceEvent::ReplacedByAmend`]: the order goes on as its replacement under its own client
/// order id, so its end is not reported.
fn replace_facts(update: &AlpacaTradeUpdate<'_>, amends: &Amends) -> Option<ReplaceFacts> {
    let order = &update.order;
    let event = match update.event.as_str() {
        "pending_replace" => ReplaceEvent::PendingReplace,
        "replaced" if amends.is_ours(&order.id) => ReplaceEvent::ReplacedByAmend,
        "replaced" => ReplaceEvent::Replaced,
        _ if order.replaces.is_some() => ReplaceEvent::Other,
        _ => return None,
    };
    Some(ReplaceFacts {
        event,
        id: order.id.clone(),
        cid: alpaca_stream_cid(order),
        replaces: order.replaces.clone(),
        replaced_by: order.replaced_by.clone(),
        filled: order
            .filled_qty
            .and_then(|filled| Decimal::from_str(filled).ok()),
    })
}

/// How long the account stream's read of an order may take, retries and rate-limit waits
/// included, before it fails as timed out: three times the hold of what waits for it, so a read
/// slower than the hold still serves, late, while a stalled one does not stay in flight until the
/// stream reconnects. The replace hold and the origin hold are the same length.
const ORDER_READ_TIMEOUT: Duration = Duration::from_secs(replace::REPLACED_HOLD.as_secs() * 3);

/// Read the order `id` with `GET /v2/orders/{id}`, for [`ReplaceTracker::take_reads`] and
/// [`OriginTracker::take_reads`], returning `id` with the order read, or `None` for Alpaca's
/// not-found answer. Fails with [`ConnectivityError::Timeout`] after [`ORDER_READ_TIMEOUT`].
async fn read_order(
    http: reqwest::Client,
    rate_limiter: Arc<RateLimitTracker>,
    config: Arc<AlpacaConfig>,
    id: SmolStr,
) -> (
    SmolStr,
    Result<Option<AlpacaOrderResponse>, UnindexedClientError>,
) {
    let url = format!("{}/v2/orders/{id}", config.rest_base_url());
    let read = tokio::time::timeout(
        ORDER_READ_TIMEOUT,
        rest_lookup_with_retry(&rate_limiter, || http.get(&url)),
    )
    .await
    .unwrap_or(Err(UnindexedClientError::Connectivity(
        ConnectivityError::Timeout,
    )));
    (id, read)
}

/// The origin `read`, a REST read of an order, gives its fills, for
/// [`OriginTracker::process_read`], logging it when Alpaca placed the order itself.
fn origin_read(
    read: Result<Option<AlpacaOrderResponse>, UnindexedClientError>,
) -> Result<Option<TradeOrigin>, String> {
    match read {
        Ok(Some(order)) => {
            let origin = origin::origin_of(order.origin.as_deref());
            origin::log_broker_order(&order.id, origin, order.broker_reason.as_deref());
            Ok(Some(origin))
        }
        Ok(None) => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

/// The events to report now for `read`, the REST read of the replacement `id`, as
/// [`ReplaceTracker::process_read`] gives them, at `now`.
///
/// Only a live replacement is reported. One that has ended already sends its own stream events
/// (its fill, or its cancel), which name the order it replaces, so they release the end held. A
/// read that failed, or found no order, is logged at `warn`; the end held for it is then reported
/// without it once its hold runs out, or was already, if the read outlasted the hold.
fn replacement_read_events(
    id: &SmolStr,
    read: Result<Option<AlpacaOrderResponse>, UnindexedClientError>,
    replaces: &mut ReplaceTracker,
    now: tokio::time::Instant,
) -> Vec<UnindexedAccountEvent> {
    let order = match read {
        Ok(Some(order)) => order,
        Ok(None) => {
            warn!(
                replacement_id = %id,
                "Alpaca WS: Alpaca does not know the order replacing a replaced order - the replaced order's end is reported without it once its hold runs out, or was already"
            );
            return Vec::new();
        }
        Err(error) => {
            warn!(
                replacement_id = %id,
                %error,
                "Alpaca WS: could not read the order replacing a replaced order - the replaced order's end is reported without it once its hold runs out, or was already"
            );
            return Vec::new();
        }
    };
    if !order.status.as_deref().is_some_and(order_status_is_live) {
        debug!(
            replacement_id = %id,
            status = ?order.status,
            "Alpaca WS: the order replacing a replaced order is not live - its own stream events report it"
        );
        return Vec::new();
    }
    let Some(listed) = convert_open_order(&order) else {
        return Vec::new();
    };
    let facts = ReplaceFacts {
        event: ReplaceEvent::Other,
        id: SmolStr::new(&order.id),
        cid: listed.order.key.cid.clone(),
        replaces: order.replaces.as_deref().map(SmolStr::new),
        replaced_by: None,
        filled: Decimal::from_str(&order.filled_qty).ok(),
    };
    let event = UnindexedAccountEvent::new(
        ExchangeId::AlpacaBroker,
        AccountEventKind::OrderSnapshot(rustrade_integration::collection::snapshot::Snapshot(
            listed.into_report(),
        )),
    );
    replaces.process_read(facts, vec![event], now)
}

/// The cumulative dedup key for a fill that took order `order_id` to `cumulative` filled: what
/// [`is_duplicate_fill`] recognises a fill by when it has no execution id.
///
/// The account stream and fill recovery both build it, from the cumulative each reports for the
/// order (the WS frame's `order.filled_qty`, the FILL activity's `cum_qty`), so one fill
/// delivered by both is recognised. `normalize` strips trailing zeros, so `"1.00"` and `"1"` give
/// one key. A WS fill whose `filled_qty` does not parse is keyed at zero.
///
/// The `format_smolstr!` call heap-allocates for UUID-length order ids (36 chars exceeds
/// SmolStr's inline limit), which is unavoidable given the key length.
fn fill_dedup_key(order_id: &str, cumulative: Decimal) -> SmolStr {
    format_smolstr!("{}:{}", order_id, cumulative.normalize())
}

/// Returns `true` if this event busts or corrects a fill reported earlier.
fn is_trade_amendment(update: &AlpacaTradeUpdate<'_>) -> bool {
    matches!(update.event.as_str(), "trade_bust" | "trade_correct")
}

/// Returns `true` if this event type produces a fill (Trade) event.
///
/// Used for early dedup check before allocating the full event.
#[inline]
fn is_fill_event(update: &AlpacaTradeUpdate<'_>) -> bool {
    matches!(update.event.as_str(), "fill" | "partial_fill")
}

/// A WS event's `execution_id`, or `None` when it is missing, null or empty.
fn ws_execution_id<'a>(update: &AlpacaTradeUpdate<'a>) -> Option<&'a str> {
    update.execution_id.filter(|id| !id.is_empty())
}

/// The [`fill_dedup_key`] of a WS fill, from its raw fields, before the full event is built.
///
/// An unparseable `filled_qty` reads as zero, as `convert_trade_update_at` reports it.
fn early_dedup_key(update: &AlpacaTradeUpdate<'_>) -> SmolStr {
    let filled_qty = update.order.filled_qty.unwrap_or("0");
    let qty = Decimal::from_str(filled_qty).unwrap_or(Decimal::ZERO);
    fill_dedup_key(&update.order.id, qty)
}

/// The execution id in a FILL activity's `id`, `"{time}::{execution id}"`: the same id the WS
/// fill carries as `execution_id`. The time prefix is US Eastern local time, so it is never read.
/// An id without `::`, or with nothing after it, is taken whole, so it stays unique.
fn activity_execution_id(activity_id: &str) -> &str {
    activity_execution_id_part(activity_id).unwrap_or(activity_id)
}

/// The execution id after `::` in a FILL activity's `id`, or `None` when there is none: an id
/// taken whole by [`activity_execution_id`] is not one the WS fill carries, so dedup does not
/// key on it.
fn activity_execution_id_part(activity_id: &str) -> Option<&str> {
    activity_id
        .split_once("::")
        .map(|(_, execution_id)| execution_id)
        .filter(|execution_id| !execution_id.is_empty())
}

// ---------------------------------------------------------------------------
// Fill recovery
// ---------------------------------------------------------------------------

/// Fills a recovery read did not deliver: those from `start` until the recovery began.
#[derive(Debug, PartialEq)]
struct UnreadFills {
    start: Timestamp,
    reason: FillRecoveryFailure,
}

/// Where the read of the fills missed after `last`, the last message the stream received, starts:
/// Alpaca's or this host's time then, whichever is earlier ([`VenueClock::span_start`]), less
/// [`SIGNAL_RECOVERY_LOOKBACK_MS`]. Before the stream has seen a time Alpaca stamped, from this
/// host's time less [`UNSAMPLED_CLOCK_SKEW`] too.
///
/// So a host clock ahead of Alpaca's does not start the read after fills Alpaca stamped during the
/// outage, once the stream has seen an event.
fn fill_recovery_start(clock: &VenueClock, last: HostMoment) -> Timestamp {
    let earlier =
        |time: Timestamp, by: SignedDuration| time.checked_sub(by).unwrap_or(Timestamp::MIN);
    let at = clock
        .span_start(last)
        .unwrap_or_else(|| earlier(last.time, UNSAMPLED_CLOCK_SKEW));
    earlier(at, SignedDuration::from_millis(SIGNAL_RECOVERY_LOOKBACK_MS))
}

/// Recover the fills missed from `start` to `end` ([`recover_fills`]) within `timeout`, and send an
/// [`AccountEventKind::FillRecoveryGaveUp`] for those the read did not deliver, after the fills
/// it did.
///
/// The read runs from `start` to now. `end` is where the live stream takes over, by Alpaca's
/// clock as estimated (see [`VenueClock::span_end`]): it only ends a gap reported.
async fn recover_fills_or_report(
    http: &reqwest::Client,
    rate_limiter: &RateLimitTracker,
    instruments: &[InstrumentNameExchange],
    base: &str,
    start: Timestamp,
    end: Timestamp,
    timeout: Duration,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
    dedup: &SharedDedupCache,
    known: &SharedKnownLiveOrders,
    origins: &OriginTracker,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    let outcome = match tokio::time::timeout_at(
        deadline,
        recover_fills(
            http,
            rate_limiter,
            instruments,
            base,
            start,
            tx,
            dedup,
            known,
            origins,
            deadline,
        ),
    )
    .await
    {
        Ok(outcome) => outcome,
        // One account-wide activities query serves every instrument, so a timeout can have missed
        // fills in any of them: name the requested set. Nothing was forwarded, since recovery
        // sends its fills only after the read has finished.
        Err(_) => {
            warn!(
                timeout_secs = timeout.as_secs(),
                instruments = ?instruments
                    .iter()
                    .map(|instrument| instrument.name().as_str())
                    .collect::<Vec<_>>(),
                "Alpaca fill recovery timed out — fills since the disconnect may be missing for \
                 any of the instruments (every instrument when the list is empty)"
            );
            Err(UnreadFills {
                start,
                reason: FillRecoveryFailure::TimedOut {
                    timeout_secs: timeout.as_secs(),
                },
            })
        }
    };
    if let Err(unread) = outcome
        && tx
            .send(fill_recovery_gave_up(instruments, unread, end))
            .is_err()
    {
        debug!("Alpaca fill recovery: consumer dropped before the give-up was sent");
    }
}

/// The [`AccountEventKind::FillRecoveryGaveUp`] for `unread`, a recovery whose span ended at
/// `end`, on a stream opened with `instruments`, every instrument when empty. Alpaca does not
/// retry the read, so it was read once.
///
/// A truncated read can return fills stamped after `end`, by Alpaca's clock, which may run ahead
/// of its estimate. The span then ends at its start rather than before it: the event is still
/// sent, since a report with nothing left to read costs the consumer one read, while a report
/// withheld on a clock comparison would be a silent loss.
fn fill_recovery_gave_up(
    instruments: &[InstrumentNameExchange],
    unread: UnreadFills,
    end: Timestamp,
) -> UnindexedAccountEvent {
    let UnreadFills { start, reason } = unread;
    // One account-wide read serves every instrument, so one event covers them all.
    let scope = if instruments.is_empty() {
        FillRecoveryScope::AllInstruments
    } else {
        FillRecoveryScope::Instruments(instruments.to_vec())
    };
    UnindexedAccountEvent::new(
        ExchangeId::AlpacaBroker,
        AccountEventKind::FillRecoveryGaveUp(FillRecoveryGap::new(
            scope,
            start,
            end.max(start),
            1,
            reason,
        )),
    )
}

/// Fetch fills missed during a WS disconnect, since `after`, and forward through the dedup cache.
///
/// A fill that brings an order to its full quantity ends it in `known`, so a reconnect's check
/// does not report it again.
///
/// Returns the fills it did not deliver: all of them when the read fails, and those from the
/// millisecond of the last one read when the read stops at [`MAX_ACTIVITY_PAGES`]. The fills it read are sent
/// first. A consumer that drops the stream part-way gets `Ok`, as there is no one to report to.
///
/// `deadline` is the bound the caller puts on the whole recovery. It does not stop the read
/// itself; it sizes the orders listing's own bound, a third of the time left when the listing
/// starts, so the listing never takes the fills past it. That holds because nothing after the
/// listing awaits: the fills are sent without waiting.
async fn recover_fills(
    http: &reqwest::Client,
    rate_limiter: &RateLimitTracker,
    instruments: &[InstrumentNameExchange],
    base: &str,
    after: Timestamp,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
    dedup: &SharedDedupCache,
    known: &SharedKnownLiveOrders,
    origins: &OriginTracker,
    deadline: tokio::time::Instant,
) -> Result<(), UnreadFills> {
    // Empty `instruments` means "recover for all subscribed symbols" (same convention as
    // `fetch_trades` / `fetch_open_orders`). Skip the set allocation when not filtering.
    info!(%after, instruments = instruments.len(), "Alpaca recovering fills after reconnect");
    // Matched ignoring case, as Alpaca's symbols are upper case.
    let requested = RequestedSymbols::new(instruments);

    let page = match paginate_activities::<AlpacaActivity>(
        http,
        rate_limiter,
        base,
        FILL_ACTIVITIES,
        after,
        None,
    )
    .await
    {
        Ok(p) => p,
        Err(e) => {
            error!(%e, "Alpaca fill recovery: REST request failed");
            return Err(UnreadFills {
                start: after,
                reason: FillRecoveryFailure::Request(e.to_string()),
            });
        }
    };

    let activities = page.activities;

    // The read is account-wide, so one that stopped at the page cap has every fill before its
    // resume point, whatever the instrument: the millisecond of its last fill, which a read from
    // there reads again. The dedup cache absorbs the fills read twice.
    let unread = page.resume.map(|start| {
        error!(
            max_pages = MAX_ACTIVITY_PAGES,
            fills_read = activities.len(),
            %start,
            "Alpaca fill recovery: max page limit reached, truncating — fills from this time on \
             are not delivered; read them with fetch_trades"
        );
        UnreadFills {
            start,
            reason: FillRecoveryFailure::Truncated {
                fills_read: activities.len(),
            },
        }
    });

    // The orders Alpaca placed itself, so recovered fills report their origin as the live stream
    // does. A fill of an order the stream already knows the origin of needs none; the others'
    // orders are listed over those fills' span. Fills are not held back for it: a listing that
    // fails, or is slow, leaves them ordinary, with a warning, as a stream read that fails does.
    let unjoined: Vec<Option<Timestamp>> = activities
        .iter()
        .filter(|a| requested.admits(&a.symbol) && origins.known_origin(&a.order_id).is_none())
        .map(|a| parse_timestamp(&a.transaction_time))
        .collect();
    // A fill whose time does not parse is stamped "now", so it lies anywhere up to now: it
    // bounds the listing's start at `after`, and leaves its end open.
    let open_ended = unjoined.iter().any(Option::is_none);
    let broker = match (
        unjoined.iter().map(|time| time.unwrap_or(after)).min(),
        unjoined.iter().flatten().max().filter(|_| !open_ended),
    ) {
        (Some(first), last) => {
            // A third of the time left before `deadline`, recovery's own bound, so a slow listing
            // costs the fills their origins, not the fills, however long the activities took.
            let listing_timeout =
                deadline.saturating_duration_since(tokio::time::Instant::now()) / 3;
            let listing = tokio::time::timeout(
                listing_timeout,
                fetch_broker_order_ids(http, rate_limiter, base, first, last.copied()),
            )
            .await
            .map_err(|_| format!("no answer within {listing_timeout:?}"))
            .and_then(|listing| listing.map_err(|error| error.to_string()));
            match listing {
                Ok(listing) => listing.ids,
                Err(error) => {
                    warn!(
                        %error,
                        "Alpaca fill recovery: could not list the orders Alpaca placed itself - recovered fills are reported as ordinary orders"
                    );
                    FnvHashSet::default()
                }
            }
        }
        (None, _) => FnvHashSet::default(),
    };

    let mut recovered = 0u32;
    let mut duplicates = 0u32;

    // Fallback only. A fill is recognised by its execution id, and by its cumulative key
    // "{order_id}:{cumulative_filled_qty}" where either path lacks the id (see
    // `is_duplicate_fill`). The cumulative is taken from the activity's own `cum_qty` -- the same
    // figure the WS path reads from `order.filled_qty` -- so the two agree by construction rather
    // than by reconstruction.
    //
    // This counter is what the cumulative key falls back to when `cum_qty` is absent. That behaviour is correct only for an order whose fills lie
    // entirely inside the recovery window: it counts from zero per order within the batch, so an
    // order that had already partly filled before the window yields keys offset by the amount it
    // filled earlier, and those keys match nothing the WS path ever emitted. Preferring `cum_qty`
    // is what removes that failure mode.
    //
    // Activities are fetched with direction=asc, so accumulation here follows execution order.
    // Borrow `activities` so &str keys into order_id strings remain valid for the entire loop:
    // consuming iteration would drop each activity at the end of its iteration, invalidating keys
    // that later fills on the same order still need to look up.
    let mut cumulative_qty: FnvHashMap<&str, Decimal> = FnvHashMap::default();

    for activity in &activities {
        if !requested.admits(&activity.symbol) {
            // Safe to skip without advancing cumulative_qty: each Alpaca order is bound
            // to exactly one symbol, so no fill for a different symbol can ever share
            // the same order_id as a fill we're tracking.
            continue;
        }

        // Advance cumulative_qty for every activity, regardless of whether parsing
        // succeeds. The WS path uses Alpaca's cumulative filled_qty, which counts ALL
        // fills — including those with malformed fields. Skipping the counter for a bad
        // fill causes subsequent fills to produce dedup keys that diverge from the WS
        // path (off by the bad fill's qty), so the next good fill appears as a duplicate
        // on one path and a new fill on the other, resulting in either a missed or a
        // double-delivered fill for that execution.
        //
        // activity.qty is always populated for FILL activities (Alpaca guarantees it).
        // unwrap_or(ZERO) guards against unexpected API changes; a zero qty skips
        // incrementing the cumulative counter for that activity. Note: a non-empty
        // but non-parseable qty string (e.g. an API regression sending "abc") also
        // produces exec_qty=ZERO — the counter stalls, causing subsequent fills on
        // the same order to produce dedup keys that diverge from the WS path.
        let exec_qty = Decimal::from_str(&activity.qty).unwrap_or(Decimal::ZERO);
        let cum = cumulative_qty
            .entry(activity.order_id.as_str())
            .or_default();
        *cum += exec_qty;
        let cumulative = *cum;

        let trade = match convert_activity_to_trade(activity) {
            Some(t) => match origins.known_origin(&activity.order_id) {
                Some(origin) => t.with_origin(origin),
                None => with_broker_origin(t, &broker),
            },
            None => {
                warn!(id = %activity.id, symbol = %activity.symbol, "Alpaca: skipping activity with unparseable fields");
                continue; // Counter already advanced; dedup key sequence stays aligned with WS.
            }
        };

        // The cumulative key, which matches the WS path's for the same fill.
        // `order_filled_quantity` holds the venue's own cumulative, parsed by
        // `convert_activity_to_trade`; `cumulative` is the intra-batch fallback described above.
        //
        // The counter is advanced for every activity, including those that carry `cum_qty` and so
        // never consult it. That is deliberate: it keeps the fallback usable for a later activity
        // on the same order that omits the field. A batch mixing both therefore interleaves two
        // key schemes, and the fallback keys in it remain offset by whatever the order filled
        // before the window -- the field's presence rescues an activity, not an order.
        let key = fill_dedup_key(
            &activity.order_id,
            trade.order_filled_quantity.unwrap_or(cumulative),
        );
        if is_duplicate_fill(dedup, activity_execution_id_part(&activity.id), key) {
            duplicates += 1;
            continue;
        }

        let event =
            UnindexedAccountEvent::new(ExchangeId::AlpacaBroker, AccountEventKind::Trade(trade));
        let mut held = known.lock();
        held.observe(&event);
        let sent = tx.send(event);
        drop(held);
        if sent.is_err() {
            debug!("Alpaca fill recovery: consumer dropped during recovery");
            return Ok(());
        }
        recovered += 1;
    }

    info!(recovered, duplicates, "Alpaca fill recovery complete");
    unread.map_or(Ok(()), Err)
}

// ---------------------------------------------------------------------------
// Ended-order recovery
// ---------------------------------------------------------------------------

/// Look the order under `key` up with `GET /v2/orders:by_client_order_id`, for
/// [`OrderStatusClient::fetch_ended_orders`]: how the order under that key ended, if it has. An
/// order replaced is read as cancelled, not followed to its replacement, unless the replacement is
/// reported under the same client order id, as an amend of this client leaves it: then it is
/// followed (see [`follow_replaces`]), and the order has ended only as its replacement has.
///
/// Alpaca's not-found answer is [`OrderLookup::Unknown`], and so is an order on another symbol
/// than the key's (ignoring case, as Alpaca's symbols are upper case).
async fn fetch_order_lookup(
    http: reqwest::Client,
    rate_limiter: Arc<RateLimitTracker>,
    config: Arc<AlpacaConfig>,
    cancels: CancelsRequested,
    key: UnindexedOrderKey,
) -> Result<OrderLookup, UnindexedClientError> {
    let Some(order) = fetch_order_by_cid(&http, &rate_limiter, &config, &key).await? else {
        return Ok(OrderLookup::Unknown);
    };
    // An order found replaced is read as cancelled, unless its replacement is reported under the
    // same client order id: the replacement's client order id maps back to the key's, as the
    // replacement of this client's own amend does, so the order goes on and what the asker wants
    // is how its replacement stands. Live, it has not ended; ended, it ended as its own status
    // says. This reads the replacement, and depends on nothing this client remembers, so it holds
    // across a restart. Another session's replace, under another client order id, is not followed.
    if order.status.as_deref() == Some("replaced")
        && let Some(OrderLookup::Replaced(report)) =
            follow_replaces(&http, &rate_limiter, &config, &cancels, &key, &order).await?
        && report.order.key.cid == key.cid
    {
        return Ok(match report.order.state {
            OrderState::Inactive(state) => OrderLookup::Ended(Box::new(Order {
                key: report.order.key,
                side: report.order.side,
                price: report.order.price,
                quantity: report.order.quantity,
                kind: report.order.kind,
                time_in_force: report.order.time_in_force,
                state,
            })),
            OrderState::Active(_) => OrderLookup::NotEnded,
        });
    }
    Ok(lookup_from_order(&order, &key, &cancels))
}

/// [`fetch_order_lookup`] for a reconnect's check, which follows an order Alpaca replaced: an order
/// found `replaced` is followed along `replaced_by` (see [`follow_replaces`]) and answered as
/// [`OrderLookup::Replaced`] by the order now standing for it.
async fn fetch_order_lookup_following_replaces(
    http: reqwest::Client,
    rate_limiter: Arc<RateLimitTracker>,
    config: Arc<AlpacaConfig>,
    cancels: CancelsRequested,
    key: UnindexedOrderKey,
) -> Result<OrderLookup, UnindexedClientError> {
    let Some(order) = fetch_order_by_cid(&http, &rate_limiter, &config, &key).await? else {
        return Ok(OrderLookup::Unknown);
    };
    if let Some(found) =
        follow_replaces(&http, &rate_limiter, &config, &cancels, &key, &order).await?
    {
        return Ok(found);
    }
    Ok(lookup_from_order(&order, &key, &cancels))
}

/// The order Alpaca holds under `key`'s client order id, read with
/// `GET /v2/orders:by_client_order_id`. `None` for Alpaca's not-found answer, and, logged at
/// `debug`, for an order on another symbol than the key's (ignoring case, as Alpaca's symbols
/// are upper case).
async fn fetch_order_by_cid(
    http: &reqwest::Client,
    rate_limiter: &RateLimitTracker,
    config: &AlpacaConfig,
    key: &UnindexedOrderKey,
) -> Result<Option<AlpacaOrderResponse>, UnindexedClientError> {
    let url = format!("{}/v2/orders:by_client_order_id", config.rest_base_url());
    let cid = key.cid.0.as_str();
    let found: Option<AlpacaOrderResponse> = rest_lookup_with_retry(rate_limiter, || {
        http.get(&url).query(&[("client_order_id", cid)])
    })
    .await?;
    let Some(order) = found else {
        debug!(instrument = %key.instrument, cid = %key.cid, "Alpaca does not know this order");
        return Ok(None);
    };
    if !order
        .symbol
        .eq_ignore_ascii_case(key.instrument.name().as_str())
    {
        debug!(
            instrument = %key.instrument,
            cid = %key.cid,
            symbol = %order.symbol,
            "Alpaca knows this client order id on another symbol"
        );
        return Ok(None);
    }
    Ok(Some(order))
}

/// How the order `order`, found under `key`, ended, if it has.
fn lookup_from_order(
    order: &AlpacaOrderResponse,
    key: &UnindexedOrderKey,
    cancels: &CancelsRequested,
) -> OrderLookup {
    convert_ended_order(order, key, cancels).map_or(OrderLookup::NotEnded, |order| {
        OrderLookup::Ended(Box::new(order))
    })
}

/// The most replaces [`follow_replaces`] follows from the order asked about. Each costs one read,
/// and a chain longer than this, replaced again and again within one disconnect, is more likely a
/// loop in what Alpaca reports than a real one.
const REPLACE_HOPS: usize = 8;

/// Where a chain of replaces ends, read by [`walk_replaces`].
#[derive(Debug)]
enum ChainEnd {
    /// The first order read that is not `replaced`: live, or ended some other way, after `hops`
    /// replaces were followed to it (0 when it is the first order read).
    Order {
        order: Box<AlpacaOrderResponse>,
        hops: usize,
    },
    /// Alpaca does not know this order on the chain (its not-found answer).
    Unknown(SmolStr),
    /// This order on the chain is `replaced` but names no replacement.
    Unnamed(SmolStr),
    /// The chain runs past [`REPLACE_HOPS`] reads.
    TooLong,
}

/// Read the order `first`, then along each `replaced_by` while the order read is `replaced`, with
/// `read` (a `GET /v2/orders/{id}` that is `None` for Alpaca's not-found answer), for at most
/// [`REPLACE_HOPS`] reads. A read that fails fails the walk.
async fn walk_replaces<F, Fut>(
    first: SmolStr,
    mut read: F,
) -> Result<ChainEnd, UnindexedClientError>
where
    F: FnMut(SmolStr) -> Fut,
    Fut: Future<Output = Result<Option<AlpacaOrderResponse>, UnindexedClientError>>,
{
    let mut next = first;
    for hops in 0..REPLACE_HOPS {
        let Some(order) = read(next.clone()).await? else {
            return Ok(ChainEnd::Unknown(next));
        };
        match (order.status.as_deref(), order.replaced_by.as_deref()) {
            (Some("replaced"), Some(replaced_by)) => next = SmolStr::new(replaced_by),
            (Some("replaced"), None) => return Ok(ChainEnd::Unnamed(SmolStr::new(&order.id))),
            _ => {
                return Ok(ChainEnd::Order {
                    order: Box::new(order),
                    hops,
                });
            }
        }
    }
    Ok(ChainEnd::TooLong)
}

/// Follow `asked`, the order found under `key`, to the order now standing for it, if Alpaca
/// replaced it: along each `replaced_by`, with `GET /v2/orders/{id}`, until an order that is not
/// `replaced`, for at most [`REPLACE_HOPS`] reads.
///
/// That order, live or ended, is [`OrderLookup::Replaced`]: reported under its own client order
/// id, with `key`'s instrument and strategy, and linked straight to the order asked about by its
/// order id and `key`'s client order id, however many replaces lay between them. An order
/// replaced again carries only its immediate predecessor, which the holder of `key` may never have
/// seen.
///
/// `None` when `asked` is not `replaced`, and, logged at `warn`, when an order on the chain is
/// `replaced` but names no replacement, Alpaca does not know an order on the chain (its not-found
/// answer), or the chain is longer than the bound: the order asked about is then read as
/// cancelled, as before.
/// Also `None`, with the conversion's `warn`, for a final order this version cannot read, which
/// then stays held and is asked about again. A read that fails fails the lookup.
async fn follow_replaces(
    http: &reqwest::Client,
    rate_limiter: &RateLimitTracker,
    config: &AlpacaConfig,
    cancels: &CancelsRequested,
    key: &UnindexedOrderKey,
    asked: &AlpacaOrderResponse,
) -> Result<Option<OrderLookup>, UnindexedClientError> {
    if asked.status.as_deref() != Some("replaced") {
        return Ok(None);
    }
    let Some(first) = asked.replaced_by.as_deref() else {
        warn_replacement_unnamed(key, asked, &asked.id);
        return Ok(None);
    };
    let read = |id: SmolStr| {
        let url = format!("{}/v2/orders/{id}", config.rest_base_url());
        async move { rest_lookup_with_retry(rate_limiter, || http.get(&url)).await }
    };
    match walk_replaces(SmolStr::new(first), read).await? {
        ChainEnd::Order { order, .. } => Ok(Some(replacement_lookup(&order, key, asked, cancels))),
        ChainEnd::Unknown(replacement_id) => {
            warn!(
                instrument = %key.instrument,
                cid = %key.cid,
                order_id = %asked.id,
                %replacement_id,
                "Alpaca does not know an order replacing an order held as live - reporting the \
                 order held as cancelled, without its replacement"
            );
            Ok(None)
        }
        ChainEnd::Unnamed(replaced) => {
            warn_replacement_unnamed(key, asked, &replaced);
            Ok(None)
        }
        ChainEnd::TooLong => {
            warn!(
                instrument = %key.instrument,
                cid = %key.cid,
                order_id = %asked.id,
                hops = REPLACE_HOPS,
                "Alpaca reports more replaces of an order held as live than are followed - \
                 reporting the order held as cancelled, without its replacement"
            );
            Ok(None)
        }
    }
}

/// Warn that `replaced`, an order on the chain from `asked`, the order held under `key`, is
/// `replaced` but names no replacement, so the chain cannot be followed.
fn warn_replacement_unnamed(key: &UnindexedOrderKey, asked: &AlpacaOrderResponse, replaced: &str) {
    warn!(
        instrument = %key.instrument,
        cid = %key.cid,
        order_id = %asked.id,
        replaced_id = %replaced,
        "Alpaca reports an order replaced without naming its replacement - reporting the order \
         held as cancelled, without its replacement"
    );
}

/// [`OrderLookup::Replaced`] by `order`, the order now standing for `asked`, which was found under
/// `key` (see [`follow_replaces`]); [`OrderLookup::NotEnded`] for an order this version cannot
/// read, which its conversion has warned of.
fn replacement_lookup(
    order: &AlpacaOrderResponse,
    key: &UnindexedOrderKey,
    asked: &AlpacaOrderResponse,
    cancels: &CancelsRequested,
) -> OrderLookup {
    let renamed = UnindexedOrderKey {
        cid: alpaca_cid(
            order.client_order_id.as_deref(),
            &order.id,
            order.replaces.is_some(),
        ),
        ..key.clone()
    };
    let report = if order.status.as_deref().is_some_and(order_status_is_live) {
        convert_open_order(order).map(|mut listed| {
            listed.order.key = renamed;
            listed.into_report()
        })
    } else {
        convert_ended_order(order, &renamed, cancels)
            .map(|ended| OrderReport::state_only(ended.map_state(OrderState::Inactive)))
    };
    let Some(report) = report else {
        return OrderLookup::NotEnded;
    };
    let replaces = Replaces::new(OrderId(SmolStr::new(&asked.id)));
    // A replacement of this client's own amend is reported under the order's own client order id:
    // the link then names none, as the client order id is unchanged.
    let replaces = if report.order.key.cid == key.cid {
        replaces
    } else {
        replaces.with_cid(key.cid.clone())
    };
    OrderLookup::Replaced(Box::new(report.with_replaces(replaces)))
}

/// The open orders one `GET /v2/orders?status=open` lists on `instruments`, for a reconnect's
/// check of the orders held as live: as reports, each linked to the order it replaces, so the check
/// follows a replacement listed in place of an order held. An order this version cannot represent
/// is listed by its ids alone. A listing of 500 may be truncated, so it fails.
async fn listed_open_orders(
    http: reqwest::Client,
    rate_limiter: Arc<RateLimitTracker>,
    config: Arc<AlpacaConfig>,
    instruments: Vec<InstrumentNameExchange>,
) -> Result<Listed, UnindexedClientError> {
    let orders =
        fetch_raw_open_orders(&http, &rate_limiter, config.rest_base_url(), &instruments).await?;
    let mut listed = Listed::default();
    for order in &orders {
        match convert_representable_open_order(order) {
            Some(open) => listed.extend([open.into_report()]),
            None => listed.list_ids(
                InstrumentNameExchange::new(&order.symbol),
                alpaca_cid(
                    order.client_order_id.as_deref(),
                    &order.id,
                    order.replaces.is_some(),
                ),
                OrderId(SmolStr::new(&order.id)),
            ),
        }
    }
    Ok(listed)
}

/// [`recover_ended_orders`] on Alpaca: one listing of every instrument due by
/// [`listed_open_orders`], and lookups by [`fetch_order_lookup_following_replaces`]. Fill recovery
/// has finished or been given up before it runs, so no fills are pending.
async fn recover_alpaca_ended_orders(
    http: &reqwest::Client,
    rate_limiter: &Arc<RateLimitTracker>,
    config: &Arc<AlpacaConfig>,
    known: &SharedKnownLiveOrders,
    cancels: &CancelsRequested,
    unchecked: &mut UncheckedOrders,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
) {
    recover_ended_orders(
        ExchangeId::AlpacaBroker,
        known,
        unchecked,
        &NoPendingFills,
        tx,
        OpenListing::Batched,
        |instruments| {
            listed_open_orders(
                http.clone(),
                rate_limiter.clone(),
                config.clone(),
                instruments,
            )
        },
        // Alpaca refuses a client order id any earlier order used, ended or not, so the order
        // found under the key's client order id is the order held: its venue order id is not
        // needed to tell them apart.
        |key, _| {
            fetch_order_lookup_following_replaces(
                http.clone(),
                rate_limiter.clone(),
                config.clone(),
                cancels.clone(),
                key,
            )
        },
    )
    .await;
}

/// Run every order check as it falls due, the first at once and a failed one after its backoff,
/// for as long as it is polled. It never completes, and once the consumer has gone it only waits.
///
/// Fill recovery has finished or been given up before this starts, so no fills are pending.
async fn run_order_checks(
    http: &reqwest::Client,
    rate_limiter: &Arc<RateLimitTracker>,
    config: &Arc<AlpacaConfig>,
    known: &SharedKnownLiveOrders,
    cancels: &CancelsRequested,
    unchecked: &mut UncheckedOrders,
    tx: &mpsc::UnboundedSender<UnindexedAccountEvent>,
) {
    loop {
        // A check stops at a gone consumer before settling, so its instruments stay due.
        if tx.is_closed() {
            return std::future::pending().await;
        }
        match unchecked.next_due(&NoPendingFills) {
            Some(due) => tokio::time::sleep_until(due).await,
            None => return std::future::pending().await,
        }
        recover_alpaca_ended_orders(http, rate_limiter, config, known, cancels, unchecked, tx)
            .await;
    }
}

/// How an order that has ended did end, from its REST order under `key`, the key it was asked for
/// (see [`ended_order_state`]). A `canceled` order in `cancels` is cancelled with
/// [`EndReason::Requested`]: a cancel this client asked for.
///
/// Returns `None` for an order still live (see [`order_status_is_live`]), including
/// `done_for_day`, and, with a warning, for an order whose status is missing or unknown or that
/// cannot be converted. A caller reads `None` as "not ended", so such an order is asked about again
/// later rather than retired on a guess.
fn convert_ended_order(
    o: &AlpacaOrderResponse,
    key: &UnindexedOrderKey,
    cancels: &CancelsRequested,
) -> Option<UnindexedInactiveOrder> {
    let instrument = &key.instrument;
    let Some(status) = o.status.as_deref() else {
        warn!(%instrument, cid = %key.cid, order_id = %o.id, "Alpaca order missing status");
        return None;
    };
    if order_status_is_live(status) {
        return None;
    }
    let Some(ListedOrder { order, .. }) = convert_representable_open_order(o) else {
        warn!(%instrument, cid = %key.cid, order_id = %o.id, status, "Alpaca order cannot be represented, treating it as not ended");
        return None;
    };
    // Read again rather than from the open order, which reads an unknown fill as zero; that
    // conversion has already warned of it.
    let filled_qty = Decimal::from_str(&o.filled_qty).ok();
    let Some(state) = ended_order_state(
        status,
        OrderId(SmolStr::new(&o.id)),
        order.state.time_exchange,
        order.quantity,
        filled_qty,
        o.filled_avg_price.as_deref(),
        // Read for a `canceled` order only: no other status is a cancel's end.
        status == "canceled" && cancels.contains(&o.id),
    ) else {
        warn!(%instrument, cid = %key.cid, order_id = %o.id, status, "Alpaca order has a status this version does not know, treating it as not ended");
        return None;
    };
    let mut order = order.map_state(|_| state);
    order.key = key.clone();
    Some(order)
}

/// Whether an Alpaca order in `status` is still live, so may yet fill or be cancelled.
///
/// `done_for_day` is live: Alpaca works the order again the next trading day. The rest are
/// Alpaca's working and pending statuses. Every other status has ended the order (see
/// [`ended_order_state`]) or is unknown to this version.
fn order_status_is_live(status: &str) -> bool {
    matches!(
        status,
        "new"
            | "partially_filled"
            | "done_for_day"
            | "pending_cancel"
            | "pending_replace"
            | "accepted"
            | "pending_new"
            | "accepted_for_bidding"
            | "stopped"
            | "suspended"
            | "calculated"
            | "held"
    )
}

/// How an order ended, from its Alpaca `status`, or `None` for a status that does not end it.
///
/// `filled` becomes [`InactiveOrderState::FullyFilled`] with the reported fill, or the whole
/// `quantity` when that is unknown, and `filled_avg_price`; `canceled` becomes
/// [`InactiveOrderState::Cancelled`], and so does `replaced`, as an order state names no
/// replacement (a reconnect's check follows it to its replacement first, with
/// [`follow_replaces`]); `expired` becomes [`InactiveOrderState::Expired`], each with
/// what filled before, `None` when that is unknown; and `rejected` becomes
/// [`InactiveOrderState::OpenFailed`]. Shared by the lookup of an order that ended
/// ([`convert_ended_order`]) and the response to placing one ([`placed_order_state`]).
///
/// `cancel_requested` says this client asked Alpaca to cancel the order: a `canceled` order is then
/// cancelled with [`EndReason::Requested`], and without a reason otherwise. It is not read for any
/// other status. A placement's response cannot follow a cancel request, so it passes `false`.
fn ended_order_state<AssetKey, InstrumentKey>(
    status: &str,
    order_id: OrderId,
    time_exchange: Timestamp,
    quantity: Decimal,
    filled_qty: Option<Decimal>,
    filled_avg_price: Option<&str>,
    cancel_requested: bool,
) -> Option<InactiveOrderState<AssetKey, InstrumentKey>> {
    Some(match status {
        // A filled order filled its whole quantity, whether or not `filled_qty` said so.
        "filled" => InactiveOrderState::FullyFilled(Filled::new(
            order_id,
            time_exchange,
            filled_qty.unwrap_or(quantity),
            alpaca_avg_price(filled_avg_price),
        )),
        // Alpaca names no cause: it reports `canceled` both for a cancel the account asked for
        // and for one it or an exchange made itself, so only a cancel this client asked for is
        // known (`cancel_requested`). `replaced` is reported both for the account's own replace
        // and for an update Alpaca made itself on a market event, and has no reason.
        "canceled" => InactiveOrderState::Cancelled(
            Cancelled::new(order_id, time_exchange, filled_qty)
                .with_reason(cancel_requested.then_some(EndReason::Requested)),
        ),
        "replaced" => {
            InactiveOrderState::Cancelled(Cancelled::new(order_id, time_exchange, filled_qty))
        }
        "expired" => InactiveOrderState::Expired(Expired::new(order_id, time_exchange, filled_qty)),
        "rejected" => {
            InactiveOrderState::OpenFailed(OrderError::Rejected(ApiError::OrderRejected(format!(
                "Alpaca rejected order {order_id} after accepting it"
            ))))
        }
        _ => return None,
    })
}

/// The state that `resp`, Alpaca's response to placing an order of `quantity`, reports.
///
/// An order that ended in the response itself is reported as it ended (see
/// [`ended_order_state`]): an IOC or FOK order that found no liquidity, or partly filled and had
/// the rest cancelled, is `Cancelled` or `Expired` with what filled, not `Open`, and one Alpaca
/// rejected after accepting it is `OpenFailed`. A live status (see [`order_status_is_live`]) reads
/// from what filled: `FullyFilled`, with `filled_avg_price`, once it covers `quantity`, otherwise
/// `Open`. So does a status that is missing or that this version does not know, with a warning,
/// since the account stream reports the order's next state either way.
fn placed_order_state(
    resp: &AlpacaOrderResponse,
    instrument: &InstrumentNameExchange,
    quantity: Decimal,
) -> UnindexedOrderState {
    let order_id = OrderId(SmolStr::new(&resp.id));
    let (time_exchange, _) = order_state_time(resp);
    let filled_qty = alpaca_filled_qty(&resp.id, Some(&resp.filled_qty));
    let filled_avg_price = resp.filled_avg_price.as_deref();
    match resp.status.as_deref() {
        Some(status) => {
            if let Some(ended) = ended_order_state(
                status,
                order_id.clone(),
                time_exchange,
                quantity,
                filled_qty,
                filled_avg_price,
                false,
            ) {
                return OrderState::Inactive(ended);
            }
            if !order_status_is_live(status) {
                warn!(%instrument, %order_id, status, "Alpaca placed an order with a status this version does not know, reading it from what filled");
            }
        }
        None => {
            warn!(%instrument, %order_id, "Alpaca placed an order without a status, reading it from what filled");
        }
    }
    match filled_qty {
        Some(filled_qty) if filled_qty >= quantity => OrderState::fully_filled(Filled::new(
            order_id,
            time_exchange,
            filled_qty,
            alpaca_avg_price(filled_avg_price),
        )),
        // A live order's fill only grows, so an unknown one reads as nothing filled until the
        // account stream reports more.
        _ => OrderState::active(Open::new(
            VenueOrderId::Assigned(order_id),
            time_exchange,
            filled_qty.unwrap_or(Decimal::ZERO),
        )),
    }
}

/// The average price of an Alpaca order's fills, from its `filled_avg_price`: `None` when no
/// price is reported or it does not parse.
fn alpaca_avg_price(filled_avg_price: Option<&str>) -> Option<Decimal> {
    filled_avg_price.and_then(|price| Decimal::from_str(price).ok())
}

// ---------------------------------------------------------------------------
// Type conversion helpers
// ---------------------------------------------------------------------------

/// Whether a caller's `asset` names the account currency. A name a caller passes is matched
/// ignoring case, as the execution map matches the names this client reports.
fn is_usd(asset: &AssetNameExchange) -> bool {
    asset.name().as_str().eq_ignore_ascii_case(USD)
}

/// Convert an Alpaca account response to rustrade balance entries.
///
/// Returns a single USD balance with:
/// - `total` = `cash`, which is negative while the account borrows on margin
/// - `free` = the lesser of `cash` and `non_marginable_buying_power`: cash that can be spent
///   without borrowing, within what Alpaca allows
///
/// `free` is capped at cash because `non_marginable_buying_power` counts the loan value of held
/// marginable stock, so it exceeds cash whenever such stock is held. The cap keeps
/// `free <= total`, so with negative cash `free` is negative too.
///
/// Account equity is not the total: equity and option holdings are reported as positions, and
/// counting them again here would double them.
///
/// The balance is named [`USD`], however the caller spelled it. If `assets` is non-empty, it is
/// returned only when USD is among them, matched ignoring case. An empty `assets` slice returns it
/// unconditionally. It is stamped `time`.
fn convert_account_to_balances(
    account: &AlpacaAccount,
    assets: &[AssetNameExchange],
    time: Timestamp,
) -> Vec<AssetBalance<AssetNameExchange>> {
    let usd = AssetNameExchange::new(USD);
    if !is_requested(assets, &usd) {
        return Vec::new();
    }

    vec![AssetBalance::new(
        usd,
        Balance::new(
            account.cash,
            account.cash.min(account.non_marginable_buying_power),
        ),
        time,
    )]
}

/// Convert Alpaca positions to crypto asset balance entries.
///
/// Only positions with `asset_class == "crypto"` are included; [`convert_positions`] reports the
/// rest. Each is named by the asset it holds, read from its symbol by
/// [`crypto_position_asset`] as Alpaca spells it (e.g., `"BTCUSD"` → `"BTC"`).
///
/// - `total` = quantity of the holding in base currency units (e.g. 0.5 BTC)
/// - `free`  = qty_available (base currency units not locked in open orders)
///
/// If `assets` is non-empty, only positions whose base asset name matches an
/// entry in the slice (case-insensitive) are returned. Each is stamped `time`.
fn convert_positions_to_balances(
    positions: &[AlpacaPosition],
    assets: &[AssetNameExchange],
    time: Timestamp,
) -> Vec<AssetBalance<AssetNameExchange>> {
    positions
        .iter()
        .filter(|p| is_crypto_position(p))
        .filter_map(|p| {
            let asset_name = AssetNameExchange::new(crypto_position_asset(&p.symbol));
            if !is_requested(assets, &asset_name) {
                return None;
            }

            // total and free are in base currency units (e.g., BTC), not USD,
            // consistent with AssetBalance semantics for currency/crypto assets.
            Some(AssetBalance::new(
                asset_name,
                Balance::new(p.qty, p.qty_available),
                time,
            ))
        })
        .collect()
}

/// The asset a crypto position holds, read from its symbol.
///
/// Alpaca documents that its positions list names a crypto holding by its asset followed by `USD`
/// (`BTCUSD` holds BTC), while orders and fills name the pair (`BTC/USD`). Both forms are read,
/// the `USD` suffix ignoring case. A symbol in neither form, or with an empty asset, is returned
/// whole, with a warning, so its balance is still reported, under a name that fails to index
/// rather than not at all.
fn crypto_position_asset(symbol: &str) -> &str {
    let base = match symbol.split_once('/') {
        Some((base, _)) => Some(base),
        None => {
            let base_len = symbol.len().saturating_sub(USD.len());
            symbol
                .get(base_len..)
                .filter(|suffix| suffix.eq_ignore_ascii_case(USD))
                .and_then(|_| symbol.get(..base_len))
        }
    };
    match base {
        Some(base) if !base.is_empty() => base,
        _ => {
            warn!(
                %symbol,
                "Alpaca crypto position symbol is neither ASSETUSD nor BASE/QUOTE; using it whole"
            );
            symbol
        }
    }
}

/// Whether an Alpaca position is a crypto holding, which is reported as an asset balance rather
/// than a [`Position`].
fn is_crypto_position(position: &AlpacaPosition) -> bool {
    position.asset_class.eq_ignore_ascii_case("crypto")
}

/// Convert Alpaca's non-crypto positions (equities and options) to [`Position`]s, each with its
/// symbol, in Alpaca's order.
///
/// Crypto is left to [`convert_positions_to_balances`]: Alpaca crypto is spot-only and cannot be
/// sold short, so a holding is simply a balance of the base asset, as on every spot venue. Every
/// other asset class is a position, so a class Alpaca adds later is reported rather than dropped.
///
/// Each [`Position`] carries:
/// - `quantity`: the magnitude of `qty`, negative when `side` is `short`;
/// - `entry_price`: `avg_entry_price`, per share for an equity and per share of the underlying
///   for an option (the premium as quoted, not multiplied by the contract size);
/// - `unrealized_pnl`: `unrealized_pl`, in USD for the whole position;
/// - `time_exchange`: `now`, since Alpaca does not timestamp positions.
///
/// A position with zero quantity is left out.
///
/// # Errors
///
/// [`ClientError::Internal`](crate::error::ClientError::Internal) when a position's `side` is
/// missing or neither `long` nor `short`: reporting it either way could invert it, and leaving it
/// out would read as flat.
fn convert_positions(
    positions: &[AlpacaPosition],
    now: Timestamp,
) -> Result<Vec<(&str, Position)>, UnindexedClientError> {
    positions
        .iter()
        .filter(|p| !is_crypto_position(p) && !p.qty.is_zero())
        .map(|p| {
            let size = p.qty.abs();
            let quantity = match p.side {
                AlpacaPositionSide::Long => size,
                AlpacaPositionSide::Short => -size,
                AlpacaPositionSide::Unknown => {
                    return Err(UnindexedClientError::Internal(format!(
                        "Alpaca position {} has a missing or unrecognised side",
                        p.symbol
                    )));
                }
            };
            let position = Position::new(
                quantity,
                p.avg_entry_price,
                p.unrealized_pl,
                None,
                None,
                None,
                None,
                now,
            );
            Ok((p.symbol.as_str(), position))
        })
        .collect()
}

/// `symbol` as Alpaca spells its symbols: in ASCII upper case. Borrowed when it already is.
fn upper_symbol(symbol: &str) -> Cow<'_, str> {
    if symbol.bytes().any(|b| b.is_ascii_lowercase()) {
        Cow::Owned(symbol.to_ascii_uppercase())
    } else {
        Cow::Borrowed(symbol)
    }
}

/// The symbols a filtered read asked for, as Alpaca spells them, so the read matches Alpaca's
/// symbols ignoring case. What it finds keeps Alpaca's symbol, as the account stream reports it,
/// so a fill read here and the same fill from the stream are one fill to a deduplicator.
struct RequestedSymbols<'a> {
    symbols: fnv::FnvHashSet<Cow<'a, str>>,
}

impl<'a> RequestedSymbols<'a> {
    fn new(instruments: &'a [InstrumentNameExchange]) -> Self {
        Self {
            symbols: instruments
                .iter()
                .map(|instrument| upper_symbol(instrument.name().as_str()))
                .collect(),
        }
    }

    /// Whether the read takes what Alpaca lists under `symbol`: every symbol when nothing was
    /// requested, otherwise a requested one, ignoring case.
    fn admits(&self, symbol: &str) -> bool {
        self.symbols.is_empty() || self.symbols.contains(upper_symbol(symbol).as_ref())
    }
}

/// Group open orders and positions into per-instrument snapshots for account_snapshot.
///
/// When `instruments` is non-empty, a snapshot is returned for every requested instrument
/// (possibly with no orders and no position). When empty, only instruments with an open order or
/// a position are returned.
///
/// `positions` come from [`convert_positions`], which holds every non-zero equity and option
/// position, so an equity or option without one is [`PositionReport::Flat`]. A crypto pair (a
/// symbol with a `/`) is [`PositionReport::Unreported`]: its holding is a balance.
///
/// A name requested more than once gets one snapshot, where first requested. Requested names
/// match Alpaca's symbols ignoring case. When two requested names differ only in case, the first
/// gets the symbol's orders and position; the second is [`PositionReport::Unreported`] with its
/// orders not complete, since nothing is known about it.
///
/// Each snapshot declares its orders complete unless [`convert_open_order`] left one of its
/// orders out. That holds because `orders` is every open order, unpaged: a response at Alpaca's
/// cap fails the whole snapshot in [`fetch_raw_open_orders`] rather than arriving here short. And
/// every order is listed under the client order id the order stream reports it under
/// ([`alpaca_cid`]): the one it was placed with, or the one Alpaca assigns to a bracket's
/// take-profit and stop-loss legs.
fn build_instrument_snapshots(
    orders: Vec<AlpacaOrderResponse>,
    positions: Vec<(&str, Position)>,
    instruments: &[InstrumentNameExchange],
) -> Vec<InstrumentAccountSnapshot<ExchangeId, AssetNameExchange, InstrumentNameExchange>> {
    /// One instrument's converted orders, whether none was left out, and its position.
    struct Listing {
        orders: Vec<UnindexedOrderReport>,
        complete: bool,
        position: Option<Position>,
    }

    impl Listing {
        fn empty() -> Self {
            Self {
                orders: Vec::new(),
                complete: true,
                position: None,
            }
        }
    }

    // Build ordered map from symbol → snapshot to preserve deterministic ordering.
    let mut by_symbol: IndexMap<SmolStr, Listing> = IndexMap::new();

    // Keyed by the upper-case symbol, so a requested name in another case still finds its
    // listing. Alpaca's own symbols are upper case, so an unfiltered read lists them unchanged.
    for order in orders {
        let listing = by_symbol
            .entry(order.symbol.to_ascii_uppercase().into())
            .or_insert_with(Listing::empty);
        match convert_open_order(&order) {
            Some(listed) => listing.orders.push(listed.into_report()),
            None => listing.complete = false,
        }
    }

    for (symbol, position) in positions {
        by_symbol
            .entry(symbol.to_ascii_uppercase().into())
            .or_insert_with(Listing::empty)
            .position = Some(position);
    }

    let snapshot = |instrument: InstrumentNameExchange, listing: Listing| {
        // `positions` holds every non-zero equity and option position, so one missing here is
        // flat. Crypto is reported as balances, never as a position.
        let position = if is_options_or_equity_symbol(instrument.name().as_str()) {
            listing
                .position
                .map_or(PositionReport::Flat, PositionReport::from_position)
        } else {
            PositionReport::Unreported
        };
        InstrumentAccountSnapshot::new(instrument, listing.orders, listing.complete, position, None)
    };

    // If instruments is empty, return all; otherwise filter to requested set.
    if instruments.is_empty() {
        by_symbol
            .into_iter()
            .map(|(sym, listing)| snapshot(InstrumentNameExchange::new(sym), listing))
            .collect()
    } else {
        // Upper-case symbols already given to an earlier requested name.
        let mut claimed = std::collections::HashSet::new();
        instruments
            .iter()
            .unique()
            .map(|inst| {
                let symbol = inst.name().as_str().to_ascii_uppercase();
                // A second name for the same symbol, differing only in case: its listing went to
                // the first, so nothing is known about it rather than it being flat and orderless.
                if !claimed.insert(symbol.clone()) {
                    return InstrumentAccountSnapshot::new(
                        inst.clone(),
                        Vec::new(),
                        false,
                        PositionReport::Unreported,
                        None,
                    );
                }
                // swap_remove is O(1); output order is determined by the `instruments`
                // slice, not by the internal IndexMap order of `by_symbol`.
                let listing = by_symbol
                    .swap_remove(symbol.as_str())
                    .unwrap_or_else(Listing::empty);
                snapshot(inst.clone(), listing)
            })
            .collect()
    }
}

/// Convert an Alpaca REST open order into rustrade's Open state order.
///
/// `None`, with a `warn!`, for an order it cannot represent: a notional order (placed by dollar
/// value, so its `qty` is null), which this client never places but the Alpaca dashboard can, or
/// one whose side, quantity or kind does not parse. A list missing that order is not every open
/// order, so [`build_instrument_snapshots`] must not declare it complete.
///
/// It warns on every call, so an order like that which stays open is logged again each time the
/// open orders are fetched.
fn convert_open_order(o: &AlpacaOrderResponse) -> Option<ListedOrder> {
    let converted = convert_representable_open_order(o);
    if converted.is_none() {
        warn!(
            order_id = %o.id,
            symbol = %o.symbol,
            qty = ?o.qty,
            side = %o.side,
            order_type = %o.order_type,
            "Alpaca open order cannot be represented - leaving it out"
        );
    }
    converted
}

/// The client order id an Alpaca order is reported under, on the REST and stream paths alike
/// ([`alpaca_stream_cid`] on the stream): its `client_order_id`, or its venue id when it has none,
/// and for an order that replaces another (`replaces`) the id of the order it was amended from
/// when this client derived its own from it (see [`amend::logical_cid`]).
///
/// Both paths must agree, or a complete snapshot would miss an order the stream is tracking under
/// another id.
fn alpaca_cid(client_order_id: Option<&str>, order_id: &str, replaces: bool) -> ClientOrderId {
    ClientOrderId::new(amend::logical_cid(
        client_order_id.unwrap_or(order_id),
        replaces,
    ))
}

/// [`alpaca_cid`] for an order the account stream reported, which holds its ids as `SmolStr`s
/// already: an id kept whole shares that storage rather than copying it.
fn alpaca_stream_cid(order: &AlpacaOrderWs<'_>) -> ClientOrderId {
    let wire = order.client_order_id.as_ref().unwrap_or(&order.id);
    let logical = amend::logical_cid(wire, order.replaces.is_some());
    // A `SmolStr` clone shares a long id rather than copying it.
    ClientOrderId(if logical.len() == wire.len() {
        wire.clone()
    } else {
        SmolStr::new(logical)
    })
}

/// [`convert_open_order`] without the `warn!`.
///
/// The order states every term it reads (see [`ReportedTerms::from_venue_read`]) unless its time
/// is this host's. `created_at` is a time for them as good as `updated_at`: Alpaca never changes
/// an order's terms in place, as a replace is a new order with its own id.
fn convert_representable_open_order(o: &AlpacaOrderResponse) -> Option<ListedOrder> {
    let order_id = OrderId(SmolStr::new(&o.id));
    let cid = alpaca_cid(o.client_order_id.as_deref(), &o.id, o.replaces.is_some());

    let instrument = InstrumentNameExchange::new(&o.symbol);
    let side = parse_side(&o.side)?;
    let quantity = Decimal::from_str(o.qty.as_deref().unwrap_or("0")).ok()?;
    // Notional orders (placed by dollar value, qty=null) have no representable quantity.
    // Leave them out rather than recording a zero-quantity order that would corrupt
    // reconciliation.
    if quantity.is_zero() {
        return None;
    }
    let filled_qty = alpaca_filled_qty(&o.id, Some(&o.filled_qty)).unwrap_or(Decimal::ZERO);
    let kind = parse_order_kind(
        &o.order_type,
        o.stop_price.as_deref(),
        o.trail_percent.as_deref(),
        o.trail_price.as_deref(),
    )?;
    let price = limit_price(&kind, o.limit_price.as_deref());
    let time_in_force = parse_time_in_force(&o.time_in_force);
    let (time_exchange, time_source) = order_state_time(o);
    let reported = ReportedTerms::from_venue_read(time_source, &kind, price, quantity);

    let order = Order {
        key: OrderKey::new(
            ExchangeId::AlpacaBroker,
            instrument,
            // Alpaca doesn't carry strategy IDs in any response field.
            StrategyId::unknown(),
            cid,
        ),
        side,
        price,
        quantity,
        kind,
        time_in_force,
        state: Open::new(VenueOrderId::Assigned(order_id), time_exchange, filled_qty),
    };
    // Alpaca names the order a replacement replaces on every read of it.
    let replaces = o
        .replaces
        .as_deref()
        .map(|replaced| Replaces::new(OrderId(SmolStr::new(replaced))));
    Some(ListedOrder {
        order,
        reported,
        replaces,
    })
}

/// `trade` as [`TradeOrigin::Liquidation`] when its order is among `broker`, the orders Alpaca
/// placed itself.
fn with_broker_origin(
    trade: Trade<AssetNameExchange, InstrumentNameExchange>,
    broker: &FnvHashSet<String>,
) -> Trade<AssetNameExchange, InstrumentNameExchange> {
    if broker.contains(trade.order_id.0.as_str()) {
        trade.with_origin(TradeOrigin::Liquidation)
    } else {
        trade
    }
}

/// Convert an Alpaca FILL activity into a rustrade Trade.
fn convert_activity_to_trade(
    a: &AlpacaActivity,
) -> Option<Trade<AssetNameExchange, InstrumentNameExchange>> {
    let trade_id = TradeId::new(activity_execution_id(&a.id));
    let order_id = OrderId(SmolStr::new(&a.order_id));
    let instrument = InstrumentNameExchange::new(&a.symbol);
    let side = parse_side(&a.side)?;
    let price = Decimal::from_str(&a.price).ok()?;
    let quantity = Decimal::from_str(&a.qty).ok()?;
    // `None` when Alpaca omitted the field or sent something unparseable, which is the honest
    // report: the venue did not tell us where the order stands, rather than "nothing is filled".
    let order_filled_quantity = a.cum_qty.as_deref().and_then(|s| Decimal::from_str(s).ok());
    // The activity carries no other time, so without `transaction_time` the fill is kept, stamped
    // with this host's clock and marked so.
    let (time_exchange, time_source) = match parse_timestamp(&a.transaction_time) {
        Some(time) => (time, TimeSource::Venue),
        None => {
            warn!(id = %a.id, "Alpaca activity: unparseable transaction_time, using now");
            (Timestamp::now(), TimeSource::Host)
        }
    };

    // Alpaca equities and options are commission-free. Crypto trades incur
    // maker/taker fees (currently 0.15–0.25%) charged in the credited asset,
    // but fee info is not available in trade responses — use Activities API
    // for end-of-day fee reconciliation.
    Some(
        Trade::new(
            trade_id,
            order_id,
            instrument,
            StrategyId::unknown(),
            time_exchange,
            side,
            price,
            quantity,
            order_filled_quantity,
            AssetFees::new(
                AssetNameExchange::from(USD),
                Decimal::ZERO,
                Some(Decimal::ZERO),
            ),
        )
        .with_time_source(time_source),
    )
}

/// Build an `OrderSnapshot` event from the order payload embedded in a `trade_updates` frame.
///
/// Shared by the acknowledgement arm and the fill arms of [`convert_trade_update_at`], so that a
/// fill reports the order's new cumulative `filled_quantity` the same way an acknowledgement
/// reports its initial one.
///
/// Returns `None` for a notional order (placed by dollar value, `qty` is null). Emitting a
/// snapshot with `quantity == 0` would read as an order with nothing left to fill and retire it,
/// so such orders are left untracked -- consistent with `convert_open_order` on the REST path.
///
/// The payload is the order as it stands at the event, so the snapshot states every term it
/// reads (see [`ReportedTerms::from_venue_read`]) unless the event's time is this host's.
///
/// The snapshot of an order that replaces another, whose payload names it (`replaces`), is linked
/// to it by its order id ([`OrderReport::replaces`]). Alpaca names it on every event of the
/// replacement, so every snapshot of it is linked, as the report's producer obligations allow.
fn ws_order_snapshot(
    order: &AlpacaOrderWs<'_>,
    instrument: InstrumentNameExchange,
    cid: ClientOrderId,
    order_id: OrderId,
    (time_exchange, time_source): (Timestamp, TimeSource),
) -> Option<UnindexedAccountEvent> {
    let side = parse_side(&order.side)?;
    let quantity = Decimal::from_str(order.qty.unwrap_or("0")).unwrap_or(Decimal::ZERO);
    if quantity.is_zero() {
        trace!(order_id = %order.id, "Alpaca WS: skipping notional order snapshot (qty=None)");
        return None;
    }
    // A live order's fill only grows, so a frame that omits it (some lifecycle events may) reads
    // as nothing filled yet, without a warning; one that garbles it is still reported.
    let filled_qty = order
        .filled_qty
        .and_then(|_| alpaca_filled_qty(&order.id, order.filled_qty))
        .unwrap_or(Decimal::ZERO);
    let kind = parse_order_kind(
        &order.order_type,
        order.stop_price,
        order.trail_percent,
        order.trail_price,
    )?;
    let price = limit_price(&kind, order.limit_price);
    let time_in_force = parse_time_in_force(&order.time_in_force);
    let reported = ReportedTerms::from_venue_read(time_source, &kind, price, quantity);

    let order_snapshot = crate::order::Order {
        key: OrderKey::new(
            ExchangeId::AlpacaBroker,
            instrument,
            StrategyId::unknown(),
            cid,
        ),
        side,
        price,
        quantity,
        kind,
        time_in_force,
        state: OrderState::active(Open::new(
            VenueOrderId::Assigned(order_id),
            time_exchange,
            filled_qty,
        )),
    };
    let report = OrderReport::new(order_snapshot, reported);
    let report = match &order.replaces {
        Some(replaced) => report.with_replaces(Replaces::new(OrderId(replaced.clone()))),
        None => report,
    };
    Some(UnindexedAccountEvent::new(
        ExchangeId::AlpacaBroker,
        AccountEventKind::OrderSnapshot(rustrade_integration::collection::snapshot::Snapshot(
            report,
        )),
    ))
}

/// How [`ws_ended_snapshot`] ends the order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WsEnding {
    /// An order replaced, or a replacement Alpaca rejected.
    Cancelled,
    /// An `expired` status.
    Expired,
}

/// The snapshot of `order`, from a `trade_updates` payload, ended as `ending` says with what filled
/// (`None` when unknown), under `cid` and `order_id`. For an order replaced, for a replacement
/// Alpaca rejected, and for an order whose status is `expired` (see [`convert_trade_update_at`]).
///
/// The snapshot states none of its terms ([`OrderReport::state_only`]), as recovery reports an
/// order that ended, and is linked to nothing: a reader follows a replace from a live report of the
/// replacement. `None` for a payload whose side or kind does not parse, which the caller reports
/// as a cancel instead, so the end is not lost.
fn ws_ended_snapshot(
    order: &AlpacaOrderWs<'_>,
    instrument: InstrumentNameExchange,
    cid: ClientOrderId,
    order_id: OrderId,
    time_exchange: Timestamp,
    ending: WsEnding,
) -> Option<UnindexedAccountEvent> {
    let side = parse_side(&order.side)?;
    let kind = parse_order_kind(
        &order.order_type,
        order.stop_price,
        order.trail_percent,
        order.trail_price,
    )?;
    let price = limit_price(&kind, order.limit_price);
    // Zero for a notional order: the snapshot states no terms, so it is not read.
    let quantity = order
        .qty
        .and_then(|qty| Decimal::from_str(qty).ok())
        .unwrap_or(Decimal::ZERO);
    let filled = alpaca_filled_qty(&order.id, order.filled_qty);
    let ended = crate::order::Order {
        key: OrderKey::new(
            ExchangeId::AlpacaBroker,
            instrument,
            StrategyId::unknown(),
            cid,
        ),
        side,
        price,
        quantity,
        kind,
        time_in_force: parse_time_in_force(&order.time_in_force),
        state: match ending {
            WsEnding::Cancelled => {
                OrderState::inactive(Cancelled::new(order_id, time_exchange, filled))
            }
            WsEnding::Expired => {
                OrderState::inactive(Expired::new(order_id, time_exchange, filled))
            }
        },
    };
    Some(UnindexedAccountEvent::new(
        ExchangeId::AlpacaBroker,
        AccountEventKind::OrderSnapshot(rustrade_integration::collection::snapshot::Snapshot(
            OrderReport::state_only(ended),
        )),
    ))
}

/// The cancel of `order`, from a `trade_updates` payload, with what filled (`None` when unknown),
/// under `cid` and `order_id`, and `reason`: for a `canceled` or `expired` event whose order's
/// status is not `expired`, and for an ended order [`ws_ended_snapshot`] cannot build.
fn ws_cancelled_event(
    order: &AlpacaOrderWs<'_>,
    instrument: InstrumentNameExchange,
    cid: ClientOrderId,
    order_id: OrderId,
    time_exchange: Timestamp,
    reason: Option<EndReason>,
) -> UnindexedAccountEvent {
    let filled_qty = alpaca_filled_qty(&order.id, order.filled_qty);
    let response = crate::order::request::OrderResponseCancel {
        key: OrderKey::new(
            ExchangeId::AlpacaBroker,
            instrument,
            StrategyId::unknown(),
            cid,
        ),
        state: Ok(Cancelled::new(order_id, time_exchange, filled_qty).with_reason(reason)),
    };
    UnindexedAccountEvent::new(
        ExchangeId::AlpacaBroker,
        AccountEventKind::OrderCancelled(response),
    )
}

/// Whether a fill frame's order payload describes an order that is still live at the exchange,
/// and may therefore be written into engine state as an `Open` snapshot.
///
/// A fill frame carries the order's status alongside the execution. Only `partially_filled` and
/// `filled` say the order reached this execution while working; every other status means some
/// other frame owns the order's current state. Writing an `Open` snapshot from one of those would
/// resurrect an order the engine has already retired, leaving a resting order that does not exist
/// at the exchange -- a fill that arrives after its order's terminal frame is exactly the ordering
/// this guards against.
fn ws_fill_order_is_live(status: &str) -> bool {
    matches!(status, "partially_filled" | "filled")
}

/// The [`AccountEventKind::TradeAmended`] for a `trade_bust` or `trade_correct` frame.
///
/// Neither event is in the Trading API's docs. The fields read are those of the Broker API's
/// `TradeUpdateEventV2`: `previous_execution_id` names the fill amended, `execution_id` is taken
/// as the corrected execution's id, `qty` is the busted or corrected quantity (negative on some
/// busts), and `price` the corrected price, which that schema does not promise on a correction. A
/// correction lacking anything a replacement trade needs is reported as
/// [`TradeAmendmentKind::CorrectedUnresolved`] with what it did carry, never dropped.
///
/// No order snapshot is emitted: a bust's lower cumulative would be refused, as
/// [`TradeAmendment`](crate::trade::TradeAmendment) documents.
fn trade_amendment_event(
    update: &AlpacaTradeUpdate<'_>,
    instrument: InstrumentNameExchange,
    order_id: OrderId,
    (time_exchange, time_source): (Timestamp, TimeSource),
) -> UnindexedAccountEvent {
    let order = &update.order;
    let original = update
        .previous_execution_id
        .filter(|id| !id.is_empty())
        .map(TradeId::new);
    let quantity = update.qty.and_then(|s| Decimal::from_str(s).ok());

    let kind = if update.event == "trade_bust" {
        TradeAmendmentKind::Busted {
            quantity: quantity.map(|quantity| quantity.abs()),
        }
    } else {
        let id = ws_execution_id(update).map(TradeId::new);
        let price = update.price.and_then(|s| Decimal::from_str(s).ok());
        match (id, price, quantity, parse_side(&order.side)) {
            (Some(id), Some(price), Some(quantity), Some(side)) if quantity > Decimal::ZERO => {
                TradeAmendmentKind::Corrected {
                    replacement: with_reported_cid(
                        Trade::new(
                            id,
                            order_id.clone(),
                            instrument.clone(),
                            StrategyId::unknown(),
                            time_exchange,
                            side,
                            price,
                            quantity,
                            // What `order.filled_qty` means on a correction is undocumented, so the
                            // replacement does not claim a cumulative.
                            None,
                            // As on a fill: no fee info in WebSocket updates.
                            AssetFees::new(
                                AssetNameExchange::from(USD),
                                Decimal::ZERO,
                                Some(Decimal::ZERO),
                            ),
                        )
                        .with_time_source(time_source),
                        order,
                    ),
                }
            }
            (id, price, quantity, _) => TradeAmendmentKind::CorrectedUnresolved {
                id,
                price,
                quantity,
            },
        }
    };

    UnindexedAccountEvent::new(
        ExchangeId::AlpacaBroker,
        AccountEventKind::TradeAmended(crate::trade::TradeAmendment::new(
            instrument,
            order_id,
            time_exchange,
            original,
            kind,
        )),
    )
}

/// When a `trade_updates` event happened, and whose clock says so: its `timestamp`, else its
/// order's `updated_at`, else this host's clock, as [`TimeSource::Host`].
///
/// Alpaca stamps every event, so either falling back is logged with a `warn!`, once per frame,
/// whether or not the frame then delivers an event. `updated_at` is
/// when the order last changed as of the event, which for a fill is the fill. Either is a time on
/// Alpaca's clock no later than when it sent the event, as [`VenueClock::observe`] needs.
fn trade_update_time(update: &AlpacaTradeUpdate<'_>) -> (Timestamp, TimeSource) {
    if let Some(time) = update.timestamp.and_then(parse_timestamp) {
        return (time, TimeSource::Venue);
    }
    let order = &update.order;
    if let Some(time) = order.updated_at.and_then(parse_timestamp) {
        warn!(order_id = %order.id, event = %update.event, timestamp = ?update.timestamp, "Alpaca WS: event missing/unparseable timestamp, using its order's updated_at");
        return (time, TimeSource::Venue);
    }
    warn!(order_id = %order.id, event = %update.event, timestamp = ?update.timestamp, updated_at = ?order.updated_at, "Alpaca WS: event missing/unparseable timestamp and order updated_at, using now");
    (Timestamp::now(), TimeSource::Host)
}

/// [`convert_trade_update_at`], reading the event's time itself, for a client that has asked for no
/// cancel.
#[cfg(test)]
fn convert_trade_update(update: AlpacaTradeUpdate<'_>) -> [Option<UnindexedAccountEvent>; 2] {
    convert_trade_update_with(update, &CancelsRequested::default())
}

/// [`convert_trade_update_at`], reading the event's time itself.
#[cfg(test)]
fn convert_trade_update_with(
    update: AlpacaTradeUpdate<'_>,
    cancels: &CancelsRequested,
) -> [Option<UnindexedAccountEvent>; 2] {
    let time = trade_update_time(&update);
    convert_trade_update_at(update, time, cancels)
}

/// Convert a WebSocket trade_update event into rustrade AccountEvents.
///
/// Returns up to two events, in the order they must be applied. A fill frame genuinely carries
/// two facts -- the execution print and the order's new cumulative filled quantity -- so it maps
/// to both a `Trade` and an `OrderSnapshot`.
///
/// The `Trade` is always first. A fully-filled snapshot retires its order, and routing a fill
/// against an order that has already been retired is a strictly harder problem than routing it
/// against a live one; emitting the execution first keeps the easy ordering.
///
/// The events are stamped with the event's time and its source, read by [`trade_update_time`].
///
/// An order whose status is `canceled` is cancelled with [`EndReason::Requested`] if its order id
/// is in `cancels`, a cancel this client asked for, and without a reason otherwise: Alpaca names
/// none. An `expired` or `replaced` order never has one here.
fn convert_trade_update_at(
    update: AlpacaTradeUpdate<'_>,
    (time_exchange, time_source): (Timestamp, TimeSource),
    cancels: &CancelsRequested,
) -> [Option<UnindexedAccountEvent>; 2] {
    // Early exit for unrecognised event types before incurring allocations for
    // instrument/order_id/cid — those are wasted for unknown events.
    let event_str = update.event.as_str();
    if !matches!(
        event_str,
        "fill"
            | "partial_fill"
            | "new"
            | "accepted"
            | "pending_new"
            | "canceled"
            | "expired"
            | "replaced"
            | "done_for_day"
            | "rejected"
            | "trade_bust"
            | "trade_correct"
    ) {
        trace!(event = %event_str, "Alpaca WS: ignoring trade_updates event type");
        return [None, None];
    }

    let order = &update.order;
    let instrument = InstrumentNameExchange::new(&*order.symbol);
    let order_id = OrderId(order.id.clone());
    let cid = alpaca_stream_cid(order);

    match event_str {
        "fill" | "partial_fill" => {
            // Use event-level price/qty for the per-execution trade.
            let (Some(price), Some(quantity), Some(side)) = (
                update.price.and_then(|s| Decimal::from_str(s).ok()),
                update.qty.and_then(|s| Decimal::from_str(s).ok()),
                parse_side(&order.side),
            ) else {
                return [None, None];
            };

            // If filled_qty is unparseable (API regression), cum_qty falls back to zero: the
            // trade reports a cumulative of 0, and a fill without an execution id is deduplicated
            // on "order_id:0", so a second such fill on the same order would be silently dropped.
            // Warn loudly so API regressions are surfaced immediately.
            let cum_qty = Decimal::from_str(order.filled_qty.unwrap_or("0"))
                .inspect_err(|e| {
                    warn!(
                        order_id = %order.id,
                        filled_qty = ?order.filled_qty,
                        %e,
                        "Alpaca WS: failed to parse filled_qty — the fill reports a cumulative \
                         of 0, and without an execution id a second such fill on the same order \
                         would be deduplicated away"
                    );
                })
                .unwrap_or(Decimal::ZERO);
            // The execution id, which the FILL activity for this fill carries too, so the fill has
            // one TradeId however it is delivered. Without it, fall back to the dedup key, which
            // is unique per fill but matches nothing a REST read returns.
            let trade_id = match ws_execution_id(&update) {
                Some(execution_id) => TradeId::new(execution_id),
                None => {
                    warn!(
                        order_id = %order.id,
                        "Alpaca WS: fill without a usable execution_id — its TradeId is \
                         \"{{order_id}}:{{filled_qty}}\", which fetch_trades will not match"
                    );
                    TradeId(fill_dedup_key(&order.id, cum_qty))
                }
            };

            // Alpaca equities and options are commission-free. Crypto trades incur
            // maker/taker fees (currently 0.15–0.25%) in the credited asset, but
            // fee info is not available in WebSocket updates.
            let trade = Trade::new(
                trade_id,
                order_id.clone(),
                instrument.clone(),
                StrategyId::unknown(),
                time_exchange,
                side,
                price,
                quantity,
                // The venue's own cumulative for this order, as of this execution.
                Some(cum_qty),
                AssetFees::new(
                    AssetNameExchange::from(USD),
                    Decimal::ZERO,
                    Some(Decimal::ZERO),
                ),
            )
            .with_time_source(time_source);
            let trade = with_reported_cid(trade, order);
            let trade_event = UnindexedAccountEvent::new(
                ExchangeId::AlpacaBroker,
                AccountEventKind::Trade(trade),
            );

            // The execution alone does not move the order: `filled_quantity` is only ever carried
            // into engine state by an order snapshot, so without this second event a partially
            // filled order reads as having nothing filled until REST reconciliation refreshes it.
            let snapshot_event = if ws_fill_order_is_live(&order.status) {
                ws_order_snapshot(
                    order,
                    instrument,
                    cid,
                    order_id,
                    (time_exchange, time_source),
                )
            } else {
                trace!(
                    order_id = %order.id,
                    status = %order.status,
                    "Alpaca WS: fill for an order the exchange no longer reports as working — \
                     emitting the execution without an order snapshot"
                );
                None
            };

            [Some(trade_event), snapshot_event]
        }

        "new" | "accepted" | "pending_new" | "done_for_day" => {
            // Order acknowledged by Alpaca, or done for the day: Alpaca stops working a
            // `done_for_day` order until the next trading day but has not ended it, so it is
            // reported open with what it has filled, never retired.

            [
                ws_order_snapshot(
                    order,
                    instrument,
                    cid,
                    order_id,
                    (time_exchange, time_source),
                ),
                None,
            ]
        }

        "canceled" | "expired" => {
            // Ended as the order's status says, as a REST read of it reports it, not as the event
            // is named: on paper, Alpaca sent `expired` for a crypto immediate-or-cancel order
            // that filled nothing while the order itself said `canceled`.
            if order.status != "expired" && order.status != "canceled" {
                warn!(
                    order_id = %order.id,
                    event = %event_str,
                    status = %order.status,
                    "Alpaca WS: an ended order's status is neither expired nor canceled, so its \
                     end is reported as OrderCancelled"
                );
            }
            if order.status == "expired" {
                if let Some(expired) = ws_ended_snapshot(
                    order,
                    instrument.clone(),
                    cid.clone(),
                    order_id.clone(),
                    time_exchange,
                    WsEnding::Expired,
                ) {
                    return [Some(expired), None];
                }
                warn!(
                    order_id = %order.id,
                    side = %order.side,
                    order_type = %order.order_type,
                    "Alpaca WS: an expired order's side or type did not parse, so its end is \
                     reported as OrderCancelled"
                );
            }
            // Read for a `canceled` status only, as a lookup is: an order whose status is neither
            // that nor `expired` has no known cause, and an `expired` one that did not parse is
            // still an expiry.
            let reason = (order.status == "canceled" && cancels.contains(&order.id))
                .then_some(EndReason::Requested);
            [
                Some(ws_cancelled_event(
                    order,
                    instrument,
                    cid,
                    order_id,
                    time_exchange,
                    reason,
                )),
                None,
            ]
        }

        "replaced" => {
            // The order replaced ends, and goes on as its replacement, a new order Alpaca reports
            // under its own ids, linked to this one. An ended snapshot rather than a cancel: a
            // reader that has followed the replace ignores the end of the order it left (see
            // `OrderReport::replaces`), and one that has not sees the order end. The stream holds
            // it back until the replacement's first event has been reported (see `replace`).
            let ended = ws_ended_snapshot(
                order,
                instrument.clone(),
                cid.clone(),
                order_id.clone(),
                time_exchange,
                WsEnding::Cancelled,
            );
            [
                ended.or_else(|| {
                    Some(ws_cancelled_event(
                        order,
                        instrument,
                        cid,
                        order_id,
                        time_exchange,
                        None,
                    ))
                }),
                None,
            ]
        }

        "trade_bust" | "trade_correct" => [
            Some(trade_amendment_event(
                &update,
                instrument,
                order_id,
                (time_exchange, time_source),
            )),
            None,
        ],

        "rejected" => {
            // A replacement Alpaca rejected, as it does when the order replaced filled first, ends
            // a working order rather than failing to open one: reported as ended like the order it
            // replaced, so a reader following the replace stops tracking it, and an order that was
            // working is not counted as a rejected open. Taken so whatever the rejection's reason
            // (see `account_stream`'s "Orders Alpaca replaces").
            if order.replaces.is_some()
                && let Some(ended) = ws_ended_snapshot(
                    order,
                    instrument.clone(),
                    cid.clone(),
                    order_id.clone(),
                    time_exchange,
                    WsEnding::Cancelled,
                )
            {
                return [Some(ended), None];
            }
            let response = crate::order::request::OrderResponseCancel {
                key: OrderKey::new(
                    ExchangeId::AlpacaBroker,
                    instrument,
                    StrategyId::unknown(),
                    cid,
                ),
                state: Err(UnindexedOrderError::Rejected(ApiError::OrderRejected(
                    format!("order rejected: status={}", order.status),
                ))),
            };
            [
                Some(UnindexedAccountEvent::new(
                    ExchangeId::AlpacaBroker,
                    AccountEventKind::OrderCancelled(response),
                )),
                None,
            ]
        }

        // All recognised event types are handled above; the early-return guard at the
        // top of this function ensures we never reach here for unknown event types.
        _ => unreachable!("convert_trade_update: unrecognised event passed early-return guard"),
    }
}

// ---------------------------------------------------------------------------
// Field parsers
// ---------------------------------------------------------------------------

fn parse_side(s: &str) -> Option<Side> {
    match s {
        "buy" | "Buy" | "BUY" => Some(Side::Buy),
        "sell" | "Sell" | "SELL" => Some(Side::Sell),
        other => {
            trace!(%other, "Alpaca: unknown order side");
            None
        }
    }
}

/// An order's limit price, read from Alpaca's `limit_price` only for a `kind` that carries one
/// ([`OrderKind::has_limit_price`]), so that a report never holds a price for a kind its stated
/// flags say has none. A price that does not parse reads as `None`.
fn limit_price(kind: &OrderKind, raw: Option<&str>) -> Option<Decimal> {
    raw.filter(|_| kind.has_limit_price())
        .and_then(|s| Decimal::from_str(s).ok())
}

fn parse_order_kind(
    order_type: &str,
    stop_price: Option<&str>,
    trail_percent: Option<&str>,
    trail_price: Option<&str>,
) -> Option<OrderKind> {
    match order_type {
        "market" | "Market" => Some(OrderKind::Market),
        "limit" | "Limit" => Some(OrderKind::Limit),
        "stop" | "Stop" => {
            let trigger_price = stop_price.and_then(|s| Decimal::from_str(s).ok())?;
            Some(OrderKind::Stop { trigger_price })
        }
        "stop_limit" | "Stop_limit" => {
            let trigger_price = stop_price.and_then(|s| Decimal::from_str(s).ok())?;
            Some(OrderKind::StopLimit { trigger_price })
        }
        "trailing_stop" | "Trailing_stop" => {
            // Alpaca returns either trail_percent or trail_price, not both.
            if let Some(pct) = trail_percent.and_then(|s| Decimal::from_str(s).ok()) {
                Some(OrderKind::TrailingStop {
                    offset: pct,
                    offset_type: TrailingOffsetType::Percentage,
                    activation_price: None,
                })
            } else if let Some(price) = trail_price.and_then(|s| Decimal::from_str(s).ok()) {
                Some(OrderKind::TrailingStop {
                    offset: price,
                    offset_type: TrailingOffsetType::Absolute,
                    activation_price: None,
                })
            } else {
                trace!("Alpaca: trailing_stop missing trail_percent and trail_price");
                None
            }
        }
        other => {
            trace!(%other, "Alpaca: unsupported order type, skipping");
            None
        }
    }
}

/// The [`TimeInForce`] Alpaca's `time_in_force` reads as: every value [`map_time_in_force`] sends,
/// and [`TimeInForce::Unreported`] for any other, with a warning, rather than a guess.
fn parse_time_in_force(s: &str) -> TimeInForce {
    match s {
        "gtc" | "GTC" => TimeInForce::GoodUntilCancelled { post_only: false },
        "day" | "DAY" => TimeInForce::GoodUntilEndOfDay,
        "fok" | "FOK" => TimeInForce::FillOrKill,
        "ioc" | "IOC" => TimeInForce::ImmediateOrCancel,
        "opg" | "OPG" => TimeInForce::AtOpen,
        "cls" | "CLS" => TimeInForce::AtClose,
        other => {
            warn!(%other, "Alpaca: unknown time_in_force, reporting it as Unreported");
            TimeInForce::Unreported
        }
    }
}

/// When the exchange last reported this order's state.
///
/// [`Open::time_exchange`] orders an order's states, and the engine discards a snapshot older
/// than the state it already tracks. `created_at` does not order them: it is the same value for
/// every snapshot of one order, so a snapshot stamped with it is indistinguishable from the
/// acknowledgement and is discarded the moment anything has advanced the tracked order past it.
/// `updated_at` moves with each state change, which is what that comparison needs.
///
/// Falls back to `created_at` when the venue omits `updated_at`, and to this host's clock, as
/// [`TimeSource::Host`], when neither parses.
fn order_state_time(order: &AlpacaOrderResponse) -> (Timestamp, TimeSource) {
    match order
        .updated_at
        .as_deref()
        .and_then(parse_timestamp)
        .or_else(|| parse_timestamp(&order.created_at))
    {
        Some(time) => (time, TimeSource::Venue),
        None => (Timestamp::now(), TimeSource::Host),
    }
}

/// The quantity Alpaca order `order_id` has filled, from its `filled_qty`: `None`, with a
/// warning, when it is missing or does not parse, so that an unknown fill is not read as zero.
fn alpaca_filled_qty(order_id: &str, filled_qty: Option<&str>) -> Option<Decimal> {
    let Some(raw) = filled_qty else {
        warn!(%order_id, "Alpaca did not report how much the order filled");
        return None;
    };
    match Decimal::from_str(raw) {
        Ok(filled_qty) => Some(filled_qty),
        Err(_) => {
            warn!(%order_id, filled_qty = raw, "Alpaca reported an unparseable filled_qty, treating it as unknown");
            None
        }
    }
}

/// A non-trade activity as a [`CashFlow`], or `None` if Alpaca canceled it or it lacks an amount
/// or a time. See [`AlpacaClient::fetch_cash_flows`].
fn convert_cash_flow(
    activity: &AlpacaNonTradeActivity,
) -> Option<CashFlow<AssetNameExchange, InstrumentNameExchange>> {
    let id = activity.id.as_str();
    if activity.status.as_deref() == Some("canceled") {
        info!(id, activity_type = %activity.activity_type, "Alpaca activity canceled — left out");
        return None;
    }
    let Some(amount) = activity
        .net_amount
        .as_deref()
        .and_then(|amount| Decimal::from_str(amount).ok())
    else {
        warn!(id, net_amount = ?activity.net_amount, "Alpaca activity missing/unparseable net_amount — left out");
        return None;
    };
    let Some(time_exchange) = activity.time() else {
        warn!(
            id,
            created_at = ?activity.created_at,
            date = ?activity.date,
            "Alpaca activity missing/unparseable time — left out"
        );
        return None;
    };
    let sub_type = activity
        .activity_sub_type
        .as_deref()
        .filter(|sub_type| !sub_type.is_empty());
    let kind = match (activity.activity_type.as_str(), sub_type) {
        ("INT", Some("MGN")) => CashFlowKind::MarginInterest {
            rate: None,
            principal: None,
            timing: None,
        },
        // Credit interest is received; margin interest is paid.
        ("INT", None) if amount.is_sign_negative() => CashFlowKind::MarginInterest {
            rate: None,
            principal: None,
            timing: None,
        },
        ("PTR", _) => CashFlowKind::Rebate,
        (activity_type, Some(sub_type)) => {
            CashFlowKind::Other(format!("{activity_type}.{sub_type}"))
        }
        (activity_type, None) => CashFlowKind::Other(activity_type.to_owned()),
    };
    Some(CashFlow::new(
        kind,
        AssetNameExchange::new(
            activity
                .currency
                .as_deref()
                .filter(|currency| !currency.is_empty())
                .unwrap_or("USD"),
        ),
        amount,
        activity
            .symbol
            .as_deref()
            .filter(|symbol| !symbol.is_empty())
            .map(InstrumentNameExchange::new),
        time_exchange,
        Some(CashFlowId::new(id)),
    ))
}

/// One option activity, read for [`convert_option_events`].
struct OptionLeg<'a> {
    id: &'a str,
    symbol: &'a str,
    /// Signed: negative is a sell.
    quantity: Decimal,
    /// The strike, on the share leg only.
    price: Option<Decimal>,
    date: Option<Date>,
    time: Timestamp,
    /// Whether `time` is Alpaca's `created_at`, not the start of `date`.
    created: bool,
    /// `None` for the share leg (`OPTRD`), whose origin is its pair's.
    origin: Option<TradeOrigin>,
    /// On an exercise or assignment, its contract, read from its OCC symbol.
    contract: Option<OccSymbol>,
}

impl OptionLeg<'_> {
    /// Whether the leg is in `start..=end`: by its creation time, or, when Alpaca gave none, by
    /// its `date`, so that a read up to now still returns a leg dated today.
    fn is_within(&self, start: Timestamp, end: Timestamp) -> bool {
        if self.created {
            (start..=end).contains(&self.time)
        } else {
            (utc_date(start)..=utc_date(end)).contains(&utc_date(self.time))
        }
    }
}

/// An option activity as an [`OptionLeg`], or `None`, logged, if it is canceled, of another type,
/// or lacks what its trade needs. See [`AlpacaClient::fetch_option_events`].
fn option_leg(activity: &AlpacaNonTradeActivity) -> Option<OptionLeg<'_>> {
    let id = activity.id.as_str();
    let activity_type = activity.activity_type.as_str();
    if activity.status.as_deref() == Some("canceled") {
        info!(
            id,
            activity_type, "Alpaca option activity canceled — left out"
        );
        return None;
    }
    let origin = match activity_type {
        "OPEXP" => Some(TradeOrigin::Expiry),
        "OPEXC" => Some(TradeOrigin::Exercise),
        "OPASN" => Some(TradeOrigin::Assignment),
        "OPTRD" => None,
        _ => {
            warn!(
                id,
                activity_type, "Alpaca activity is not an option event — left out"
            );
            return None;
        }
    };
    let date = activity
        .date
        .as_deref()
        .and_then(|date| Date::strptime("%Y-%m-%d", date).ok());
    let created_at = activity.created_at.as_deref().and_then(parse_timestamp);
    let time = created_at.or_else(|| {
        let midnight = date?.to_datetime(Time::midnight());
        Offset::UTC.to_timestamp(midnight).ok()
    });
    let symbol = activity
        .symbol
        .as_deref()
        .filter(|symbol| !symbol.is_empty());
    let quantity = activity
        .qty
        .as_deref()
        .and_then(|qty| Decimal::from_str(qty).ok())
        .filter(|qty| !qty.is_zero());
    let price = activity
        .price
        .as_deref()
        .and_then(|price| Decimal::from_str(price).ok());
    let (Some(symbol), Some(quantity), Some(time)) = (symbol, quantity, time) else {
        warn!(
            id,
            activity_type,
            symbol = ?activity.symbol,
            qty = ?activity.qty,
            created_at = ?activity.created_at,
            date = ?activity.date,
            "Alpaca option activity missing/unparseable symbol, quantity or time — left out"
        );
        return None;
    };
    if origin.is_none() && price.is_none() {
        warn!(id, price = ?activity.price, "Alpaca OPTRD missing/unparseable price — left out");
        return None;
    }
    let contract = matches!(
        origin,
        Some(TradeOrigin::Exercise | TradeOrigin::Assignment)
    )
    .then(|| OccSymbol::parse(symbol).ok())
    .flatten();
    Some(OptionLeg {
        id,
        symbol,
        quantity,
        price,
        date,
        time,
        created: created_at.is_some(),
        origin,
        contract,
    })
}

/// Whether `symbol` is an OCC option symbol, in either spelling (see [`OccSymbol::parse`]).
fn is_occ_symbol(symbol: &str) -> bool {
    OccSymbol::parse(symbol).is_ok()
}

/// Whether `symbol` is an OCC symbol whose contract expired before `day`.
fn expires_before(symbol: &str, day: Date) -> bool {
    OccSymbol::parse(symbol).is_ok_and(|contract| contract.expiration() < day)
}

/// Whether `contract`, an exercise or assignment, is the one `shares`, an `OPTRD`, is the share
/// leg of. See [`AlpacaClient::fetch_option_events`].
fn is_share_leg_of(shares: &OptionLeg<'_>, contract: &OptionLeg<'_>) -> bool {
    let Some(occ) = &contract.contract else {
        return false;
    };
    let is_call = occ.kind() == OptionKind::Call;
    // Exercising a call, or being assigned on a put, buys the shares.
    let buys = match contract.origin {
        Some(TradeOrigin::Exercise) => is_call,
        Some(TradeOrigin::Assignment) => !is_call,
        _ => return false,
    };
    shares.date.is_some()
        && shares.date == contract.date
        && shares.symbol == occ.root()
        && shares.price == Some(occ.strike())
        && shares.quantity.is_sign_positive() == buys
}

/// The option activities in `start..=end` as [`Trade`]s, each share leg given the origin of the
/// exercise or assignment it pairs with, which may lie outside the span. See
/// [`AlpacaClient::fetch_option_events`].
fn convert_option_events(
    activities: &[AlpacaNonTradeActivity],
    start: Timestamp,
    end: Timestamp,
) -> Vec<Trade<AssetNameExchange, InstrumentNameExchange>> {
    let legs: Vec<_> = activities.iter().filter_map(option_leg).collect();
    let mut paired = vec![false; legs.len()];
    legs.iter()
        .filter_map(|leg| {
            // Every share leg is paired, in or out of the span, so that one outside it does not
            // take the partner of one inside.
            let origin = leg.origin.unwrap_or_else(|| {
                let pairs = |index: &usize| !paired[*index] && is_share_leg_of(leg, &legs[*index]);
                // The standard contract delivers 100 shares. A match of that size goes first, so
                // that two exercises at one strike each pair with their own shares; an adjusted
                // contract, delivering another amount, still pairs with the first match.
                let delivers_its_shares = |index: &usize| {
                    legs[*index].quantity.abs() * Decimal::ONE_HUNDRED == leg.quantity.abs()
                };
                let partner = (0..legs.len())
                    .filter(pairs)
                    .find(delivers_its_shares)
                    .or_else(|| (0..legs.len()).find(pairs));
                match partner {
                    Some(index) => {
                        paired[index] = true;
                        legs[index].origin.unwrap_or(TradeOrigin::External)
                    }
                    None => {
                        warn!(
                            id = leg.id,
                            symbol = leg.symbol,
                            date = ?leg.date,
                            "Alpaca OPTRD pairs with no exercise or assignment read — reported as \
                             External"
                        );
                        TradeOrigin::External
                    }
                }
            });
            if !leg.is_within(start, end) {
                return None;
            }
            let side = if leg.quantity.is_sign_negative() {
                Side::Sell
            } else {
                Side::Buy
            };
            let trade = Trade::new(
                TradeId::new(leg.id),
                OrderId::new(leg.id),
                InstrumentNameExchange::new(leg.symbol),
                StrategyId::unknown(),
                leg.time,
                side,
                leg.price.unwrap_or(Decimal::ZERO),
                leg.quantity.abs(),
                None,
                AssetFees::new(
                    AssetNameExchange::from(USD),
                    Decimal::ZERO,
                    Some(Decimal::ZERO),
                ),
            )
            .with_origin(origin);
            Some(trade)
        })
        .collect()
}

/// `trade` with the client order id its WebSocket order update reported for `order`, if any: as
/// the order's own reports carry it (see [`alpaca_cid`]).
fn with_reported_cid<AssetKey, InstrumentKey>(
    trade: Trade<AssetKey, InstrumentKey>,
    order: &AlpacaOrderWs<'_>,
) -> Trade<AssetKey, InstrumentKey> {
    match order.client_order_id.as_ref() {
        Some(wire) if !wire.is_empty() => trade.with_client_order_id(alpaca_stream_cid(order)),
        _ => trade,
    }
}

fn parse_timestamp(s: &str) -> Option<Timestamp> {
    s.parse().ok()
}

fn map_side(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

fn map_order_kind(kind: OrderKind) -> Option<&'static str> {
    match kind {
        OrderKind::Market => Some("market"),
        OrderKind::Limit => Some("limit"),
        OrderKind::Stop { .. } => Some("stop"),
        OrderKind::StopLimit { .. } => Some("stop_limit"),
        OrderKind::TrailingStop {
            activation_price: None,
            ..
        } => Some("trailing_stop"),
        // Alpaca has no take-profit, trailing stop-limit or fixed-limit trailing order, and no
        // activation price on a trailing stop. An unresolved kind is never placed.
        OrderKind::TakeProfit { .. }
        | OrderKind::TakeProfitLimit { .. }
        | OrderKind::TrailingStop {
            activation_price: Some(_),
            ..
        }
        | OrderKind::TrailingStopLimit { .. }
        | OrderKind::TrailingStopFixedLimit { .. }
        | OrderKind::ConditionalUnresolved { .. } => None,
    }
}

/// What an order symbol names, as far as the time in force Alpaca takes for it depends on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OrderAssetClass {
    Equity,
    Option,
    Crypto,
}

impl OrderAssetClass {
    /// An OCC symbol is an option, a `BASE/QUOTE` pair is crypto, and any other is an equity.
    fn of(symbol: &str) -> Self {
        if is_occ_symbol(&upper_symbol(symbol)) {
            Self::Option
        } else if is_options_or_equity_symbol(symbol) {
            Self::Equity
        } else {
            Self::Crypto
        }
    }
}

/// Map rustrade's `TimeInForce` to Alpaca's string representation, for an order on an instrument
/// of `asset_class`.
///
/// # Errors
///
/// Returns why Alpaca would not take `tif`:
/// - for an options order, anything outside [`AlpacaClient::OPTION_TIME_IN_FORCE`];
/// - for a crypto order, anything outside [`AlpacaClient::CRYPTO_TIME_IN_FORCE`];
/// - `post_only: true` on any order. Alpaca does not support post-only orders: silently placing a
///   taker-eligible GTC order would be the opposite of caller intent, risking unexpected taker
///   fees;
/// - [`TimeInForce::GoodTillDate`], which needs an `expired_at` this client does not yet send;
/// - [`TimeInForce::Unreported`], which is only read back, never sent.
fn map_time_in_force(
    tif: TimeInForce,
    asset_class: OrderAssetClass,
) -> Result<&'static str, &'static str> {
    match asset_class {
        OrderAssetClass::Option if !AlpacaClient::OPTION_TIME_IN_FORCE.contains(&tif.kind()) => {
            return Err(
                "Alpaca takes an options order only as day (GoodUntilEndOfDay) or gtc \
                 (GoodUntilCancelled without post_only)",
            );
        }
        OrderAssetClass::Crypto if !AlpacaClient::CRYPTO_TIME_IN_FORCE.contains(&tif.kind()) => {
            return Err(
                "Alpaca takes a crypto order only as gtc (GoodUntilCancelled without post_only) \
                 or ioc (ImmediateOrCancel)",
            );
        }
        OrderAssetClass::Equity | OrderAssetClass::Option | OrderAssetClass::Crypto => {}
    }
    match tif {
        TimeInForce::GoodUntilCancelled { post_only } => {
            if post_only {
                return Err("Alpaca does not support post_only orders");
            }
            Ok("gtc")
        }
        TimeInForce::GoodUntilEndOfDay => Ok("day"),
        TimeInForce::FillOrKill => Ok("fok"),
        TimeInForce::ImmediateOrCancel => Ok("ioc"),
        TimeInForce::AtOpen => Ok("opg"),
        TimeInForce::AtClose => Ok("cls"),
        TimeInForce::GoodTillDate { .. } => {
            Err("Alpaca GoodTillDate is not yet wired through this client")
        }
        TimeInForce::Unreported => Err("Unreported is only read back from a venue, never sent"),
    }
}

/// Returns `true` if the symbol is an equity or options symbol (i.e., NOT crypto).
///
/// Crypto symbols on Alpaca always contain a forward slash (e.g., `"BTC/USD"`).
/// Equities and OCC option symbols never contain a slash. We use this to decide
/// whether to include `position_intent` in the order request: the field is valid
/// for equities and required for options, but causes a 422 on crypto orders.
///
/// NOTE: relies on Alpaca's documented symbol format (as of 2025 API). If Alpaca
/// introduces a new asset class whose symbols contain `/`, `position_intent` would
/// be silently omitted for those orders, causing 422 errors.
fn is_options_or_equity_symbol(symbol: &str) -> bool {
    !symbol.contains('/')
}

/// Derives Alpaca's `position_intent` from the generic [`ReduceOnly`] and `side`.
///
/// | reduce_only     | side | intent       | use case                          |
/// |-----------------|------|--------------|-----------------------------------|
/// | `No`            | Buy  | BuyToOpen    | open long / add to long position  |
/// | `No`            | Sell | SellToOpen   | open short / write option         |
/// | any other value | Buy  | BuyToClose   | close short position              |
/// | any other value | Sell | SellToClose  | close long position               |
fn map_position_intent(side: Side, reduce_only: ReduceOnly) -> AlpacaPositionIntent {
    match (reduce_only.is_reduce_only(), side) {
        (false, Side::Buy) => AlpacaPositionIntent::BuyToOpen,
        (false, Side::Sell) => AlpacaPositionIntent::SellToOpen,
        (true, Side::Buy) => AlpacaPositionIntent::BuyToClose,
        (true, Side::Sell) => AlpacaPositionIntent::SellToClose,
    }
}

/// Reads the status out of a 422 saying an order is no longer live, which Alpaca answers to a
/// request on it as `order is already in "<status>" state` (code 42210000). `lower` is `message`
/// in lowercase. `None` when the message names no status that way.
///
/// A status that proves how the order ended maps to that end: `filled` to
/// [`OrderAlreadyFullyFilled`](ApiError::OrderAlreadyFullyFilled), `canceled` to
/// [`OrderAlreadyCancelled`](ApiError::OrderAlreadyCancelled), `expired` to
/// [`OrderAlreadyExpired`](ApiError::OrderAlreadyExpired). Any other status, such as `replaced` or
/// `pending_cancel`, does not say the order ended or how:
/// [`OrderNotLive`](ApiError::OrderNotLive), with the code and message, so the caller looks the
/// order up. The status is the quoted word right after `already in`, whatever else is quoted.
///
/// Alpaca answers a cancel of an order already cancelled with success, not this 422.
fn already_in_status(code: Option<i64>, message: &str, lower: &str) -> Option<UnindexedApiError> {
    let (_, rest) = lower.split_once("already in \"")?;
    let (status, _) = rest.split_once('"')?;
    Some(match status {
        "filled" => ApiError::OrderAlreadyFullyFilled,
        "canceled" => ApiError::OrderAlreadyCancelled,
        "expired" => ApiError::OrderAlreadyExpired,
        _ => ApiError::OrderNotLive(with_alpaca_code(code, message)),
    })
}

/// Classifies an HTTP error status + body into a typed [`ApiError`].
///
/// Used by `rest_with_retry` (for general REST calls) and, through [`parse_cancel_error`], by
/// `rest_delete_with_retry` (for cancels), so every REST path classifies errors alike, except
/// the cancel's 422 that [`parse_cancel_error`] describes and the cancel's 5xx, which
/// `rest_delete_with_retry` reports as a connectivity failure before it gets here.
///
/// `code` is the body's Alpaca error code, where it has one. It is prefixed to the message of a
/// refusal, so a caller can see it, except on a 404, whose message says the order was not found.
///
/// The mapping knows nothing of the request, so a query (account, positions, activities) refused
/// on a business rule gets an order's variant too, as any other 4xx on a query already does. A
/// 422 naming the status of an order no longer live maps as [`already_in_status`] says, on any
/// request; any other 422 is a refusal on a business rule, even if it says "already".
fn parse_api_error(
    status: reqwest::StatusCode,
    code: Option<i64>,
    message: &str,
) -> crate::error::UnindexedApiError {
    // Fast path: 429 doesn't need message parsing. The retry loops read a 429's headers before
    // this is reached; this mapping has none to read.
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return ApiError::rate_limited(None);
    }

    // Compute lowercase once for all match guards that inspect the message body.
    let lower = message.to_ascii_lowercase();
    match status.as_u16() {
        // The order's status before "insufficient": a 422 body naming both says how the order
        // ended, which is more specific than BalanceInsufficient.
        422 => already_in_status(code, message, &lower)
            .unwrap_or_else(|| parse_business_refusal(code, message, &lower)),
        401 => ApiError::Unauthenticated(format!("unauthorized: {message}")),
        // A 403 means one of two things, told apart by the code. Without one, it is Alpaca's
        // `{"message": "forbidden."}` to a wrong key, secret or host. With one, the account is
        // fine and Alpaca refused the request on a business rule: `40310000` is generic
        // ("insufficient buying power", "insufficient qty available for order", "account is
        // not allowed to short", "account is restricted to liquidation only", ...), and
        // `40310100` is pattern-day-trader protection.
        403 => match code {
            None => ApiError::Unauthenticated(format!("forbidden: {message}")),
            Some(_) => parse_business_refusal(code, message, &lower),
        },
        404 => ApiError::OrderRejected(format!("order not found: {message}")),
        _ => ApiError::OrderRejected(with_alpaca_code(code, message)),
    }
}

/// Classifies a refusal on a business rule (a 422, or a 403 with a code) by its text, since
/// Alpaca's codes are generic. `lower` is `message` in lowercase. The first match below wins, so
/// a refused short is reported as such even if its text also says "insufficient".
///
/// - "account is not allowed to short" → [`ApiError::BorrowRejected`] with
///   [`BorrowRejectReason::BorrowDisabled`].
/// - "cannot be sold short" → [`BorrowRejectReason::NotShortable`], except Alpaca's "fractional
///   orders cannot be sold short": the asset may be shortable in whole shares, so that is the
///   order's shape, an [`ApiError::OrderRejected`].
/// - "insufficient" → [`ApiError::BalanceInsufficient`]. The body says what ran short
///   ("insufficient buying power", or "insufficient qty available" on a sell) but names no
///   asset, so none is guessed.
/// - anything else → [`ApiError::OrderRejected`].
fn parse_business_refusal(code: Option<i64>, message: &str, lower: &str) -> UnindexedApiError {
    let borrow = if lower.contains("not allowed to short") {
        Some(BorrowRejectReason::BorrowDisabled)
    } else if lower.contains("cannot be sold short") && !lower.contains("fractional") {
        Some(BorrowRejectReason::NotShortable)
    } else {
        None
    };
    if let Some(reason) = borrow {
        ApiError::BorrowRejected(BorrowReject::new(
            reason,
            code.map(|code| code.to_string()),
            message.to_owned(),
        ))
    } else if lower.contains("insufficient") {
        ApiError::BalanceInsufficient(None, with_alpaca_code(code, message))
    } else {
        ApiError::OrderRejected(with_alpaca_code(code, message))
    }
}

/// `message` prefixed with Alpaca's code where it has one, so a caller can see it.
fn with_alpaca_code(code: Option<i64>, message: &str) -> String {
    match code {
        Some(code) => format!("{code} {message}"),
        None => message.to_owned(),
    }
}

/// Whether `message`, of an [`ApiError::OrderNotLive`] from a cancel, is Alpaca refusing to cancel
/// an order whose replace it has not finished: `original order pending replacement` for the
/// replacement, `order pending replacement` for the order replaced (code 42210000). Alpaca
/// accepts the cancel once the replace has finished.
fn is_pending_replacement(message: &str) -> bool {
    message.to_ascii_lowercase().contains("pending replacement")
}

/// Whether `message`, of an [`ApiError::OrderNotLive`] from a cancel, is Alpaca saying the order is
/// already in the `replaced` state (`order is already in "replaced" state`): the order was
/// replaced, and its replacement is what is live.
fn is_replaced_state(message: &str) -> bool {
    message
        .to_ascii_lowercase()
        .contains("already in \"replaced\"")
}

/// Classifies a cancel's error answer as [`parse_api_error`] does, except a 422. Alpaca documents
/// a cancel's 422 as the order no longer cancelable, so it is never a refusal, which would read as
/// the order still live: a status named as [`already_in_status`] reads it maps there, and any
/// other 422 is [`OrderNotLive`](ApiError::OrderNotLive), which has the caller look the order up.
fn parse_cancel_error(
    status: reqwest::StatusCode,
    code: Option<i64>,
    message: &str,
) -> UnindexedOrderError {
    UnindexedOrderError::Rejected(if status == reqwest::StatusCode::UNPROCESSABLE_ENTITY {
        already_in_status(code, message, &message.to_ascii_lowercase())
            .unwrap_or_else(|| ApiError::OrderNotLive(with_alpaca_code(code, message)))
    } else {
        parse_api_error(status, code, message)
    })
}

/// The connectivity error for a REST request that failed in transport: [`ConnectivityError::Timeout`]
/// when it ran past [`AlpacaConfig::request_timeout`], logged with `context` since the error
/// carries none, and otherwise [`ConnectivityError::Socket`] naming `context` and the cause.
fn transport_error(context: &'static str, error: &reqwest::Error) -> ConnectivityError {
    if error.is_timeout() {
        warn!(%error, context, "Alpaca REST request timed out");
        ConnectivityError::Timeout
    } else {
        ConnectivityError::Socket(format!("{context}: {error}"))
    }
}

fn connectivity_err(msg: impl Into<String>) -> UnindexedClientError {
    UnindexedClientError::Connectivity(ConnectivityError::Socket(msg.into()))
}

/// Map a failed order `POST` through [`rest_with_retry`] to the order's error.
///
/// [`UnindexedClientError::Internal`] there means Alpaca answered 2xx, so it accepted the order,
/// but the response could not be read. The order may be live, so it is reported as
/// [`OrderError::Connectivity`], the status-unknown error, never as a rejection. A caller must
/// reconcile it (open orders, fills) before resubmitting, or it may place the order twice.
fn order_post_error(error: UnindexedClientError) -> UnindexedOrderError {
    match error {
        UnindexedClientError::Connectivity(ce) => OrderError::Connectivity(ce),
        UnindexedClientError::Api(ae) => OrderError::Rejected(ae),
        UnindexedClientError::Internal(msg) => OrderError::Connectivity(ConnectivityError::Socket(
            format!("Alpaca order status unknown, its 2xx response could not be read: {msg}"),
        )),
        // `rest_with_retry` returns none of these today. Matched explicitly so a new
        // `ClientError` variant is a compile error here, and reported as status unknown rather
        // than panicking an order path if that ever changes.
        other @ (UnindexedClientError::TaskFailed(_)
        | UnindexedClientError::Truncated { .. }
        | UnindexedClientError::TruncatedSnapshot { .. }) => OrderError::Connectivity(
            ConnectivityError::Socket(format!("Alpaca order status unknown: {other}")),
        ),
    }
}

// ---------------------------------------------------------------------------
// OrderStatusClient implementation
// ---------------------------------------------------------------------------

impl OrderStatusClient for AlpacaClient {
    /// Looks each order up with `GET /v2/orders:by_client_order_id`, up to 8 at a time.
    ///
    /// `filled` is reported as fully filled with `filled_avg_price`, `canceled` and `replaced` as
    /// cancelled (`canceled` with [`EndReason::Requested`] if this client asked Alpaca to cancel
    /// the order, see [`cancel_order`](ExecutionClient::cancel_order), and `replaced` without a
    /// reason), `expired` as expired and `rejected` as open failed. An order replaced is not
    /// followed to its replacement, which has ids of its own, as each order returned carries the
    /// key it was asked for: an [`account_snapshot`](ExecutionClient::account_snapshot) lists the
    /// replacement linked to it while it is open, and the reconnect's check of
    /// [`account_stream`](ExecutionClient::account_stream) follows it.
    ///
    /// The exception is an order replaced by an amend of this client
    /// ([`amend_order`](ExecutionClient::amend_order)): the order goes on as its replacement under
    /// the same client order id, so the lookup of a replaced order reads its replacement
    /// (`replaced_by`, and along a chain of replaces, up to 8 reads) and follows it when the
    /// replacement's client order id maps back to the one asked about. It depends on nothing the
    /// client remembers, so it holds after a restart. The order has ended only as its replacement
    /// has, and one still live is not reported ended. A replacement under any other client order id,
    /// another session's replace, is not followed, but is read. `done_for_day` is not ended: Alpaca
    /// works the order again the next trading day.
    ///
    /// Alpaca's [not-found answer](AlpacaClient#not-found), or an order on another symbol than the
    /// key's (ignoring case), is unknown.
    async fn fetch_ended_orders(
        &self,
        orders: &[UnindexedOrderKey],
    ) -> Result<Vec<UnindexedInactiveOrder>, UnindexedClientError> {
        fetch_ended_by_key(orders, |key| {
            fetch_order_lookup(
                self.http.clone(),
                self.rate_limiter.clone(),
                self.config.clone(),
                self.cancels.clone(),
                key,
            )
        })
        .await
    }
}

// ---------------------------------------------------------------------------
// ShortabilityClient implementation
// ---------------------------------------------------------------------------

impl ShortabilityClient for AlpacaClient {
    /// Reads the asset with `GET /v2/assets/{symbol}`, one request. The name is sent upper-cased:
    /// Alpaca's lookup matches case, and this client matches names ignoring case.
    ///
    /// - `shortable` is the asset's `shortable`.
    /// - `easy_to_borrow` is its `borrow_status`, which Alpaca reports for US equities only, or
    ///   failing that its `easy_to_borrow` flag; neither present leaves it unknown.
    /// - `fee_rate` is zero for an easy-to-borrow stock, as Alpaca charges no borrow fee on one.
    ///   That is Alpaca's charge, not the market's cost of borrowing. Alpaca publishes no rate for
    ///   a hard-to-borrow stock, so its fee is unknown.
    /// - `available` is unknown. Alpaca's locate quotes report what it can lend of a hard-to-borrow
    ///   stock, but they are not on paper accounts and are not read here.
    /// - `delisting_at` is unknown: Alpaca's asset carries no delisting date.
    ///
    /// Alpaca updates its borrow flags from a daily list, so they may be up to a day old.
    ///
    /// # Errors
    ///
    /// [`ApiError::InstrumentInvalid`] for a symbol Alpaca knows no asset under, and for an
    /// option, as writing one borrows nothing.
    async fn fetch_shortability(
        &self,
        instrument: &InstrumentNameExchange,
    ) -> Result<Shortability, UnindexedClientError> {
        let symbol = upper_symbol(instrument.name().as_str());
        let url = rest_url(self.base_url(), &["v2", "assets", &symbol])?;
        let found: Option<AlpacaAsset> =
            rest_lookup_with_retry(&self.rate_limiter, || self.http.get(url.clone())).await?;
        let Some(asset) = found else {
            return Err(instrument_invalid(
                instrument,
                "Alpaca knows no asset under this symbol",
            ));
        };
        shortability_from_asset(instrument, &asset)
    }
}

/// `base_url` followed by `segments`, each one path segment, so a crypto pair's `/` in a symbol
/// is escaped rather than read as a path separator.
fn rest_url(base_url: &str, segments: &[&str]) -> Result<reqwest::Url, UnindexedClientError> {
    let mut url = reqwest::Url::parse(base_url).map_err(|error| {
        UnindexedClientError::Internal(format!("Alpaca base URL {base_url:?}: {error}"))
    })?;
    url.path_segments_mut()
        .map_err(|()| {
            UnindexedClientError::Internal(format!("Alpaca base URL {base_url:?} has no path"))
        })?
        .pop_if_empty()
        .extend(segments);
    Ok(url)
}

fn instrument_invalid(instrument: &InstrumentNameExchange, reason: &str) -> UnindexedClientError {
    UnindexedClientError::Api(ApiError::InstrumentInvalid(
        instrument.clone(),
        reason.to_owned(),
    ))
}

/// What [`AlpacaClient::fetch_shortability`] reports of `asset`.
fn shortability_from_asset(
    instrument: &InstrumentNameExchange,
    asset: &AlpacaAsset,
) -> Result<Shortability, UnindexedClientError> {
    if asset.class == AlpacaAssetClass::UsOption {
        return Err(instrument_invalid(
            instrument,
            "shortability does not apply to an option: writing one borrows nothing",
        ));
    }
    let easy_to_borrow = match asset.borrow_status {
        Some(AlpacaBorrowStatus::EasyToBorrow) => Some(true),
        Some(AlpacaBorrowStatus::HardToBorrow) => Some(false),
        Some(AlpacaBorrowStatus::Other) | None => asset.easy_to_borrow,
    };
    let mut shortability = Shortability::new();
    if let Some(shortable) = asset.shortable {
        shortability = shortability.with_shortable(shortable);
    }
    if let Some(easy_to_borrow) = easy_to_borrow {
        shortability = shortability.with_easy_to_borrow(easy_to_borrow);
        if easy_to_borrow {
            shortability = shortability.with_fee_rate(Decimal::ZERO);
        }
    }
    Ok(shortability)
}

/// The fields of `GET /v2/assets/{symbol}` a [`Shortability`] is built from. Each is optional, so
/// one Alpaca leaves out reads as unknown rather than failing the request.
#[derive(Debug, Deserialize)]
struct AlpacaAsset {
    #[serde(default)]
    class: AlpacaAssetClass,
    #[serde(default)]
    shortable: Option<bool>,
    /// US equities only.
    #[serde(default)]
    borrow_status: Option<AlpacaBorrowStatus>,
    /// In Alpaca's examples but not its schema, so read only when `borrow_status` is absent.
    #[serde(default)]
    easy_to_borrow: Option<bool>,
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum AlpacaAssetClass {
    UsOption,
    #[default]
    #[serde(other)]
    Other,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum AlpacaBorrowStatus {
    EasyToBorrow,
    HardToBorrow,
    #[serde(other)]
    Other,
}

// ---------------------------------------------------------------------------
// Underlyings whose options close late
// ---------------------------------------------------------------------------

/// The asset attribute Alpaca gives an underlying whose options close at 16:15 ET.
const OPTIONS_LATE_CLOSE: &str = "options_late_close";

impl AlpacaClient {
    /// Read the underlyings whose options close at 16:15 ET instead of 16:00 ET: the symbols of
    /// the US equities Alpaca marks with the `options_late_close` asset attribute, sorted, with one
    /// `GET /v2/assets` request.
    ///
    /// These options close at 13:15 ET instead of 13:00 ET on an early-close day. Alpaca times its
    /// expiry-day cutoff for opening orders and its liquidation of at-risk positions from the
    /// options' close, so a simulated venue standing in for Alpaca gives these underlyings'
    /// options a close of their own, by kind and underlying in its `session_overrides`:
    ///
    /// ```no_run
    /// use jiff::civil::time;
    /// use rustrade_execution::client::{
    ///     ExecutionClient as _,
    ///     alpaca::{AlpacaClient, AlpacaConfig},
    ///     mock::{SessionCalendarConfig, SessionConfig, SessionOverrides},
    /// };
    /// use rustrade_instrument::{
    ///     Underlying,
    ///     asset::name::AssetNameExchange,
    ///     calendar::DailySession,
    ///     instrument::kind::InstrumentKindDiscriminant,
    ///     zone,
    /// };
    ///
    /// # async fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// let client = AlpacaClient::new(AlpacaConfig::from_env()?);
    /// // Give it the market's holidays and early closes with `DailySession::with_dates`.
    /// let late_close = SessionConfig::new(SessionCalendarConfig::Daily(DailySession::new(
    ///     time(9, 30, 0, 0),
    ///     time(16, 15, 0, 0),
    ///     zone::new_york().clone(),
    /// )?));
    /// // The underlyings your option instruments use, spelled as they spell them.
    /// let traded = [AssetNameExchange::new("SPY"), AssetNameExchange::new("AAPL")];
    ///
    /// let overrides = client
    ///     .fetch_options_late_close_underlyings()
    ///     .await?
    ///     .into_iter()
    ///     .filter(|symbol| traded.contains(symbol))
    ///     .fold(SessionOverrides::new(), |overrides, symbol| {
    ///         overrides.with_underlying(
    ///             InstrumentKindDiscriminant::Option,
    ///             // The quote name your option instruments' underlyings use.
    ///             Underlying::new(symbol, AssetNameExchange::new("USD")),
    ///             late_close.clone(),
    ///         )
    ///     });
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Key only the underlyings your instruments use: Alpaca lists dozens, and the venue warns of
    /// each entry no instrument matches. A key matches an underlying's base and quote names
    /// exactly, so build it with the names your instruments use.
    ///
    /// Assets of every status are read, inactive ones included, since a backtest may need an
    /// underlying that is no longer listed. An asset Alpaca returns without the attribute is left
    /// out, and their count logged at WARN; the call still returns the assets that list it. An
    /// empty response returns an empty list, and the caller decides what to do with it: Alpaca
    /// listing no such underlying is possible, though unlikely (in November 2026 it listed SPY,
    /// QQQ and IWM among them).
    ///
    /// # Known limitations
    /// - The list is as of the request. Alpaca gives no date on which an underlying gained or lost
    ///   the attribute, so a backtest across such a change (Cboe moved VOO's options to a 16:15
    ///   close in February 2026) needs those dates from elsewhere.
    /// - Alpaca does not document whether a paper account and a live one list the same
    ///   underlyings.
    ///
    /// # Errors
    /// Fails if the request fails, or with [`UnindexedClientError::Internal`] if the response is
    /// not a list of assets each with a symbol, or lists assets of which none carries the
    /// attribute. A request filtered on the attribute cannot rightly return only assets without
    /// it, so the response has changed shape, and an empty list would be a wrong answer.
    pub async fn fetch_options_late_close_underlyings(
        &self,
    ) -> Result<Vec<AssetNameExchange>, UnindexedClientError> {
        let url = format!("{}/v2/assets", self.base_url());
        let assets: Vec<AlpacaListedAsset> = rest_with_retry(&self.rate_limiter, || {
            self.http.get(&url).query(&[
                ("asset_class", "us_equity"),
                ("attributes", OPTIONS_LATE_CLOSE),
            ])
        })
        .await?;
        late_close_underlyings(assets)
    }
}

/// The sorted symbols of the `assets` that list [`OPTIONS_LATE_CLOSE`], each once. Any others are
/// left out and their count logged at WARN, as Alpaca returned them for a request filtered on it.
///
/// # Errors
/// [`UnindexedClientError::Internal`] if `assets` is not empty but none lists the attribute.
fn late_close_underlyings(
    assets: Vec<AlpacaListedAsset>,
) -> Result<Vec<AssetNameExchange>, UnindexedClientError> {
    let (late, other): (Vec<_>, Vec<_>) = assets.into_iter().partition(|asset| {
        asset
            .attributes
            .iter()
            .flatten()
            .any(|attribute| attribute == OPTIONS_LATE_CLOSE)
    });
    if late.is_empty() && !other.is_empty() {
        return Err(UnindexedClientError::Internal(format!(
            "Alpaca listed {} assets for a request filtered on {OPTIONS_LATE_CLOSE}, none of them \
             with it (first: {})",
            other.len(),
            other[0].symbol
        )));
    }
    if !other.is_empty() {
        warn!(
            left_out = other.len(),
            first = %other[0].symbol,
            "Alpaca listed assets without {OPTIONS_LATE_CLOSE} for a request filtered on it; they \
             are left out"
        );
    }
    Ok(late
        .into_iter()
        .map(|asset| AssetNameExchange::new(asset.symbol))
        .sorted()
        .dedup()
        .collect())
}

/// The fields of a `GET /v2/assets` entry that
/// [`AlpacaClient::fetch_options_late_close_underlyings`] reads.
#[derive(Debug, Deserialize)]
struct AlpacaListedAsset {
    symbol: SmolStr,
    /// Read as plain strings, since Alpaca returns values its documentation does not list.
    #[serde(default)]
    attributes: Option<Vec<String>>,
}

// ---------------------------------------------------------------------------
// BracketOrderClient implementation
// ---------------------------------------------------------------------------

impl BracketOrderClient for AlpacaClient {
    async fn open_bracket_order(
        &self,
        request: UnifiedBracketOrderRequest<ExchangeId, &InstrumentNameExchange>,
    ) -> UnifiedBracketOrderResult {
        let alpaca_request = AlpacaBracketOrderRequest {
            instrument: request.key.instrument.clone(),
            strategy: request.key.strategy.clone(),
            cid: request.key.cid.clone(),
            side: request.state.side,
            quantity: request.state.quantity,
            entry_price: request.state.entry_price,
            take_profit_price: request.state.take_profit_price,
            stop_loss_price: request.state.stop_loss_price,
            stop_loss_limit_price: request.state.stop_loss_limit_price,
            time_in_force: request.state.time_in_force,
        };

        let result = self.open_bracket_order(alpaca_request).await;

        UnifiedBracketOrderResult::parent_only(result.parent)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    use crate::test_log::capture_warnings;

    /// A time before the epoch is rounded down to its millisecond, not toward the epoch.
    #[test]
    fn a_time_is_rounded_down_to_its_millisecond_on_either_side_of_the_epoch() {
        let at = |text: &str| text.parse::<Timestamp>().unwrap();

        assert_eq!(
            floor_millis(at("2026-10-05T14:30:00.1239999Z")),
            at("2026-10-05T14:30:00.123Z")
        );
        assert_eq!(
            floor_millis(at("1969-12-31T23:59:59.9995Z")),
            at("1969-12-31T23:59:59.999Z")
        );
        assert_eq!(
            rfc3339_millis(at("2026-10-05T14:30:00.1239999Z")),
            "2026-10-05T14:30:00.123Z"
        );
        assert_eq!(
            rfc3339_millis(at("2026-10-05T14:30:00Z")),
            "2026-10-05T14:30:00.000Z",
            "always three digits"
        );
    }

    /// [`AlpacaConfig::with_network`] and the two connections it reaches: the REST client and the
    /// account stream's WebSocket.
    ///
    /// The REST client follows the proxy environment variables (`HTTP_PROXY`, `HTTPS_PROXY`,
    /// `ALL_PROXY`), so on a host that sets one without listing `127.0.0.1` and `localhost` in
    /// `NO_PROXY`, the REST tests reach the proxy, not their listener, and fail.
    mod network_options {
        use super::*;
        use std::net::{IpAddr, Ipv4Addr};
        use tokio::{io::AsyncReadExt, net::TcpListener};

        fn loopback_2() -> IpAddr {
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))
        }

        fn tls_offering(alpn: &[&[u8]]) -> Arc<rustls::ClientConfig> {
            let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
            config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
            Arc::new(config)
        }

        /// A caller's TLS configuration that a ClientHello shows: it sends no server name
        /// (SNI), which the defaults always send, and offers `h2` as well as `http/1.1`.
        fn marked_tls() -> Arc<rustls::ClientConfig> {
            let mut config = Arc::unwrap_or_clone(tls_offering(&[b"h2", b"http/1.1"]));
            config.enable_sni = false;
            Arc::new(config)
        }

        /// The first bytes a client sends to a listener on 127.0.0.1, its TLS ClientHello: the
        /// URL's port, and those bytes once read.
        async fn hello_recorder() -> (u16, tokio::task::JoinHandle<Vec<u8>>) {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let recorder = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut hello = vec![0_u8; 4096];
                let read = stream.read(&mut hello).await.unwrap();
                hello.truncate(read);
                hello
            });
            (port, recorder)
        }

        /// `hello` is a handshake by [`marked_tls`]: no server name, and the ALPN extension (type
        /// 0x0010) holding exactly one name, `http/1.1`, with no `h2`.
        async fn assert_marked_handshake(recorder: tokio::task::JoinHandle<Vec<u8>>) {
            let hello = tokio::time::timeout(Duration::from_secs(5), recorder)
                .await
                .expect("nothing connected")
                .unwrap();
            assert!(
                !hello.windows(9).any(|window| window == b"localhost"),
                "the default TLS made the handshake: it sent the server name"
            );
            let mut alpn = vec![0x00, 0x10, 0x00, 0x0b, 0x00, 0x09, 0x08];
            alpn.extend_from_slice(b"http/1.1");
            assert!(
                hello.windows(alpn.len()).any(|window| window == alpn),
                "the ALPN extension is not exactly [http/1.1]: {hello:02x?}"
            );
        }

        fn config_with(options: NetworkOptions) -> AlpacaConfig {
            AlpacaConfig::paper("key".into(), "secret".into())
                .with_network(options)
                .unwrap()
        }

        /// A listener on 127.0.0.1 that accepts one connection and says nothing on it: the URL's
        /// port, and the task that ends with the peer address and the accepted stream. The stream
        /// stays open, so the client's handshake never completes, until the handle is dropped.
        async fn silent_listener() -> (
            u16,
            tokio::task::JoinHandle<(std::net::SocketAddr, tokio::net::TcpStream)>,
        ) {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let held = tokio::spawn(async move {
                let (stream, peer) = listener.accept().await.unwrap();
                (peer, stream)
            });
            (port, held)
        }

        #[test]
        fn the_client_takes_every_option_and_keeps_the_rest_of_the_config() {
            let options = NetworkOptions::default()
                .with_local_address(loopback_2())
                .with_tls(tls_offering(&[]))
                .with_connect_timeout(Duration::from_secs(3));

            let config = AlpacaConfig::production("key".into(), "secret".into())
                .with_request_timeout(Duration::from_millis(700))
                .with_network(options)
                .unwrap();

            assert_eq!(config.network().local_address(), Some(loopback_2()));
            assert!(config.network().tls().is_some());
            assert_eq!(
                config.network().connect_timeout(),
                Some(Duration::from_secs(3))
            );
            assert!(!config.paper);
            assert_eq!(config.request_timeout, Duration::from_millis(700));
            assert!(
                format!("{config:?}").contains("local_address: Some(127.0.0.2)"),
                "{config:?}"
            );
        }

        #[test]
        fn a_config_sets_no_option_by_default_and_never_deserialises_one() {
            assert_eq!(
                AlpacaConfig::new("key".into(), "secret".into())
                    .network()
                    .set_options()
                    .count(),
                0
            );
            let parsed: AlpacaConfig =
                serde_json::from_str(r#"{"api_key": "key", "secret_key": "secret"}"#).unwrap();
            assert_eq!(parsed.network().set_options().count(), 0);

            let Err(error) = serde_json::from_str::<AlpacaConfig>(
                r#"{"api_key": "key", "secret_key": "secret", "network": {}}"#,
            ) else {
                panic!("a config with `network` must not deserialise");
            };
            assert!(
                error.to_string().contains("unknown field `network`"),
                "{error}"
            );
        }

        /// Linux routes all of 127.0.0.0/8 to the loopback, so a client can bind 127.0.0.2.
        #[cfg(target_os = "linux")]
        #[tokio::test]
        async fn rest_requests_connect_from_the_local_address() {
            let (port, peer) = silent_listener().await;
            let mut config =
                config_with(NetworkOptions::default().with_local_address(loopback_2()));
            config.request_timeout = Duration::from_millis(500);
            let http = AlpacaClient::build_http(&config);

            // The listener never answers: only the connection matters.
            let _ = http.get(format!("http://127.0.0.1:{port}/")).send().await;

            let (peer, _stream) = tokio::time::timeout(Duration::from_secs(5), peer)
                .await
                .expect("nothing connected")
                .unwrap();
            assert_eq!(peer.ip(), loopback_2());
        }

        #[tokio::test]
        async fn rest_requests_make_the_callers_tls_handshake_offering_only_http_1_1() {
            let (port, recorder) = hello_recorder().await;
            let config = config_with(NetworkOptions::default().with_tls(marked_tls()));
            let http = AlpacaClient::build_http(&config);

            let result = http.get(format!("https://localhost:{port}/")).send().await;

            assert!(result.is_err(), "{result:?}");
            assert_marked_handshake(recorder).await;
        }

        /// The option replaces the client's own 5 s connect bound, here on a connection whose
        /// TLS handshake never completes. The host is an IPv4 address, not `localhost`, so the
        /// TCP connect is accepted at once and the bound runs out in the handshake.
        #[tokio::test]
        async fn the_connect_timeout_bounds_a_rest_connection() {
            let (port, _held) = silent_listener().await;
            let mut config = config_with(
                NetworkOptions::default().with_connect_timeout(Duration::from_millis(200)),
            );
            config.request_timeout = Duration::from_secs(30);
            let http = AlpacaClient::build_http(&config);
            let started = std::time::Instant::now();

            let error = http
                .get(format!("https://127.0.0.1:{port}/"))
                .send()
                .await
                .unwrap_err();

            assert!(error.is_connect() && error.is_timeout(), "{error:?}");
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "took {:?}",
                started.elapsed()
            );
        }

        /// As for `rest_requests_connect_from_the_local_address`.
        #[cfg(target_os = "linux")]
        #[tokio::test]
        async fn the_account_stream_connects_from_the_local_address() {
            let (port, peer) = silent_listener().await;
            let mut config = config_with(
                NetworkOptions::default()
                    .with_local_address(loopback_2())
                    .with_connect_timeout(Duration::from_millis(500)),
            );
            config.ws_url_override = Some(format!("ws://127.0.0.1:{port}"));

            // The listener never upgrades the connection: only where it came from matters.
            let result = connect_and_subscribe(&config).await;

            assert!(result.is_err());
            let (peer, _stream) = tokio::time::timeout(Duration::from_secs(5), peer)
                .await
                .expect("nothing connected")
                .unwrap();
            assert_eq!(peer.ip(), loopback_2());
        }

        /// The option replaces the WebSocket's default 10 s bound, here on a connection that is
        /// never upgraded.
        #[tokio::test]
        async fn the_connect_timeout_bounds_the_account_streams_connection() {
            let (port, _held) = silent_listener().await;
            let mut config = config_with(
                NetworkOptions::default().with_connect_timeout(Duration::from_millis(200)),
            );
            config.ws_url_override = Some(format!("ws://127.0.0.1:{port}"));
            let started = std::time::Instant::now();

            let result = connect_and_subscribe(&config).await;

            let Err(UnindexedClientError::Connectivity(ConnectivityError::Socket(message))) =
                result
            else {
                panic!("expected a socket error: {:?}", result.err());
            };
            assert!(message.contains("WS connect"), "{message}");
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "took {:?}",
                started.elapsed()
            );
        }

        #[tokio::test]
        async fn a_refused_account_stream_connection_says_so() {
            // Bound and never listening, so that the port refuses and no other test can take it.
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
            let address = socket.local_addr().unwrap();
            let refusal = std::net::TcpStream::connect(address).unwrap_err();
            let mut config = config_with(NetworkOptions::default());
            config.ws_url_override = Some(format!("ws://{address}"));

            let result = connect_and_subscribe(&config).await;

            let Err(UnindexedClientError::Connectivity(ConnectivityError::Socket(message))) =
                result
            else {
                panic!("expected a socket error: {:?}", result.err());
            };
            assert!(message.starts_with("WS connect: "), "{message}");
            assert!(message.contains(&refusal.to_string()), "{message}");
        }

        /// The caller's TLS reaches the account stream's `wss://` connection, offering only
        /// `http/1.1`.
        #[tokio::test]
        async fn the_account_stream_makes_the_callers_tls_handshake() {
            let (port, recorder) = hello_recorder().await;
            let mut config = config_with(
                NetworkOptions::default()
                    .with_tls(marked_tls())
                    .with_connect_timeout(Duration::from_secs(5)),
            );
            config.ws_url_override = Some(format!("wss://localhost:{port}"));

            let result = connect_and_subscribe(&config).await;

            assert!(result.is_err());
            assert_marked_handshake(recorder).await;
        }
    }

    #[test]
    fn test_alpaca_config_new_uses_paper_trading_by_default() {
        let cfg = AlpacaConfig::new("my_key".into(), "my_secret".into());
        assert!(cfg.paper);
    }

    #[test]
    fn test_alpaca_config_debug_redacts_credentials() {
        let cfg = AlpacaConfig::new("my_key".into(), "my_secret".into());
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("my_key"), "api_key should be redacted");
        assert!(
            !debug.contains("my_secret"),
            "secret_key should be redacted"
        );
        assert!(debug.contains("paper: true"));
    }

    #[test]
    fn test_alpaca_config_deserialize_omitted_paper_defaults_to_paper() {
        let cfg: AlpacaConfig = serde_json::from_str(
            r#"{
        "api_key": "my_key",
        "secret_key": "my_secret"
    }"#,
        )
        .unwrap();

        assert!(cfg.paper);
        assert_eq!(cfg.rest_base_url(), "https://paper-api.alpaca.markets");
    }

    #[test]
    fn test_alpaca_config_deserialize_paper_true() {
        let cfg: AlpacaConfig = serde_json::from_str(
            r#"{
        "api_key": "my_key",
        "secret_key": "my_secret",
        "paper": true
    }"#,
        )
        .unwrap();

        assert!(cfg.paper);
        assert_eq!(cfg.rest_base_url(), "https://paper-api.alpaca.markets");
    }

    #[test]
    fn test_alpaca_config_deserialize_paper_false() {
        let cfg: AlpacaConfig = serde_json::from_str(
            r#"{
        "api_key": "my_key",
        "secret_key": "my_secret",
        "paper": false
    }"#,
        )
        .unwrap();

        assert!(!cfg.paper);
        assert_eq!(cfg.rest_base_url(), "https://api.alpaca.markets");
    }

    /// Every constructor bounds REST requests by the default, a config file sets the bound in
    /// whole milliseconds, and `with_request_timeout` replaces it.
    #[test]
    fn test_alpaca_config_request_timeout() {
        for cfg in [
            AlpacaConfig::new("k".into(), "s".into()),
            AlpacaConfig::production("k".into(), "s".into()),
            serde_json::from_str(r#"{"api_key": "k", "secret_key": "s"}"#).unwrap(),
        ] {
            assert_eq!(cfg.request_timeout, DEFAULT_REQUEST_TIMEOUT);
        }
        assert_eq!(DEFAULT_REQUEST_TIMEOUT, Duration::from_secs(10));

        let cfg: AlpacaConfig = serde_json::from_str(
            r#"{"api_key": "k", "secret_key": "s", "request_timeout_ms": 2500}"#,
        )
        .unwrap();
        assert_eq!(cfg.request_timeout, Duration::from_millis(2500));
        assert!(format!("{cfg:?}").contains("request_timeout: 2.5s"));

        let cfg = AlpacaConfig::paper("k".into(), "s".into())
            .with_request_timeout(Duration::from_millis(300));
        assert_eq!(cfg.request_timeout, Duration::from_millis(300));
        assert!(cfg.paper, "the builder keeps the rest of the config");
    }

    #[test]
    fn test_alpaca_config_deserialize_rejects_test_url_overrides() {
        for key in ["base_url_override", "ws_url_override"] {
            let json = format!(
                r#"{{"api_key": "my_key", "secret_key": "my_secret", "{key}": "http://127.0.0.1:1"}}"#
            );
            let Err(err) = serde_json::from_str::<AlpacaConfig>(&json) else {
                panic!("a config with `{key}` must not deserialize");
            };
            assert!(
                err.to_string().contains(&format!("unknown field `{key}`")),
                "unexpected error for `{key}`: {err}"
            );
        }
    }

    #[test]
    fn test_alpaca_config_urls() {
        let paper = AlpacaConfig::paper("k".into(), "s".into());
        assert!(paper.rest_base_url().contains("paper-api"));
        assert!(paper.ws_url().contains("paper-api"));

        let live = AlpacaConfig::production("k".into(), "s".into());
        assert!(!live.rest_base_url().contains("paper-api"));
        assert!(!live.ws_url().contains("paper-api"));
    }

    #[test]
    #[serial_test::serial]
    fn test_alpaca_config_from_env_defaults_to_paper_trading() {
        temp_env::with_vars(
            [
                ("ALPACA_API_KEY", Some("my_key")),
                ("ALPACA_SECRET_KEY", Some("my_secret")),
                ("ALPACA_PAPER", None),
            ],
            || {
                let cfg = AlpacaConfig::from_env().unwrap();
                assert!(cfg.paper);
                assert_eq!(cfg.rest_base_url(), "https://paper-api.alpaca.markets");
            },
        );
    }

    #[test]
    #[serial_test::serial]
    fn test_alpaca_config_from_env_accepts_explicit_production() {
        temp_env::with_vars(
            [
                ("ALPACA_API_KEY", Some("my_key")),
                ("ALPACA_SECRET_KEY", Some("my_secret")),
                ("ALPACA_PAPER", Some("false")),
            ],
            || {
                let cfg = AlpacaConfig::from_env().unwrap();
                assert!(!cfg.paper);
                assert_eq!(cfg.rest_base_url(), "https://api.alpaca.markets");
            },
        );
    }

    #[test]
    #[serial_test::serial]
    fn test_alpaca_config_from_env_rejects_invalid_paper() {
        temp_env::with_vars(
            [
                ("ALPACA_API_KEY", Some("my_key")),
                ("ALPACA_SECRET_KEY", Some("my_secret")),
                ("ALPACA_PAPER", Some("maybe")),
            ],
            || {
                let err = AlpacaConfig::from_env().unwrap_err();
                assert!(matches!(err, AlpacaConfigError::InvalidPaper(value) if value == "maybe"));
            },
        );
    }

    #[test]
    #[serial_test::serial]
    fn test_alpaca_config_from_env_requires_credentials() {
        temp_env::with_vars(
            [
                ("ALPACA_API_KEY", None),
                ("ALPACA_SECRET_KEY", Some("my_secret")),
                ("ALPACA_PAPER", None),
            ],
            || {
                let err = AlpacaConfig::from_env().unwrap_err();
                assert!(matches!(err, AlpacaConfigError::MissingApiKey));
            },
        );
    }

    #[test]
    fn test_parse_side() {
        assert_eq!(parse_side("buy"), Some(Side::Buy));
        assert_eq!(parse_side("sell"), Some(Side::Sell));
        assert_eq!(parse_side("Buy"), Some(Side::Buy));
        assert_eq!(parse_side("BUY"), Some(Side::Buy));
        assert_eq!(parse_side("unknown"), None);
    }

    #[test]
    fn test_parse_order_kind() {
        // Market and Limit don't need extra params
        assert_eq!(
            parse_order_kind("market", None, None, None),
            Some(OrderKind::Market)
        );
        assert_eq!(
            parse_order_kind("limit", None, None, None),
            Some(OrderKind::Limit)
        );

        // Stop requires stop_price
        assert_eq!(
            parse_order_kind("stop", Some("150.00"), None, None),
            Some(OrderKind::Stop {
                trigger_price: Decimal::from_str("150.00").unwrap()
            })
        );
        assert_eq!(parse_order_kind("stop", None, None, None), None);

        // StopLimit requires stop_price
        assert_eq!(
            parse_order_kind("stop_limit", Some("145.00"), None, None),
            Some(OrderKind::StopLimit {
                trigger_price: Decimal::from_str("145.00").unwrap()
            })
        );

        // TrailingStop with percentage
        assert_eq!(
            parse_order_kind("trailing_stop", None, Some("5.0"), None),
            Some(OrderKind::TrailingStop {
                offset: Decimal::from_str("5.0").unwrap(),
                offset_type: TrailingOffsetType::Percentage,
                activation_price: None,
            })
        );

        // TrailingStop with absolute price
        assert_eq!(
            parse_order_kind("trailing_stop", None, None, Some("2.50")),
            Some(OrderKind::TrailingStop {
                offset: Decimal::from_str("2.50").unwrap(),
                offset_type: TrailingOffsetType::Absolute,
                activation_price: None,
            })
        );

        // TrailingStop without either offset returns None
        assert_eq!(parse_order_kind("trailing_stop", None, None, None), None);

        // Unknown type returns None
        assert_eq!(parse_order_kind("unknown", None, None, None), None);
    }

    #[test]
    fn test_map_order_kind() {
        assert_eq!(map_order_kind(OrderKind::Market), Some("market"));
        assert_eq!(map_order_kind(OrderKind::Limit), Some("limit"));
        assert_eq!(
            map_order_kind(OrderKind::Stop {
                trigger_price: Decimal::from_str("150.00").unwrap()
            }),
            Some("stop")
        );
        assert_eq!(
            map_order_kind(OrderKind::StopLimit {
                trigger_price: Decimal::from_str("145.00").unwrap()
            }),
            Some("stop_limit")
        );
        assert_eq!(
            map_order_kind(OrderKind::TrailingStop {
                offset: Decimal::from_str("5.0").unwrap(),
                offset_type: TrailingOffsetType::Percentage,
                activation_price: None,
            }),
            Some("trailing_stop")
        );
        assert_eq!(
            map_order_kind(OrderKind::TrailingStop {
                offset: Decimal::from_str("2.50").unwrap(),
                offset_type: TrailingOffsetType::Absolute,
                activation_price: None,
            }),
            Some("trailing_stop")
        );
        // Alpaca has no activation price, and no fixed-limit trailing stop
        assert_eq!(
            map_order_kind(OrderKind::TrailingStop {
                offset: Decimal::from_str("5.0").unwrap(),
                offset_type: TrailingOffsetType::Percentage,
                activation_price: Some(Decimal::from(100)),
            }),
            None
        );
        assert_eq!(
            map_order_kind(OrderKind::TrailingStopFixedLimit {
                offset: Decimal::from_str("5.0").unwrap(),
                offset_type: TrailingOffsetType::Percentage,
                activation_price: None,
            }),
            None
        );
        // TrailingStopLimit is not supported by Alpaca
        assert_eq!(
            map_order_kind(OrderKind::TrailingStopLimit {
                offset: Decimal::from_str("5.0").unwrap(),
                offset_type: TrailingOffsetType::Percentage,
                stop_price: Decimal::from_str("95.0").unwrap(),
                limit_offset: Decimal::from_str("1.0").unwrap(),
            }),
            None
        );
        // An unresolved kind is only read back from a venue, never placed.
        assert_eq!(
            map_order_kind(OrderKind::ConditionalUnresolved {
                family: crate::order::ConditionalFamily::Stop,
                trigger_price: None,
            }),
            None
        );
        // TakeProfit/TakeProfitLimit are not supported by Alpaca
        assert_eq!(
            map_order_kind(OrderKind::TakeProfit {
                trigger_price: Decimal::from_str("160.00").unwrap()
            }),
            None
        );
        assert_eq!(
            map_order_kind(OrderKind::TakeProfitLimit {
                trigger_price: Decimal::from_str("160.00").unwrap()
            }),
            None
        );
    }

    #[test]
    fn test_map_time_in_force_roundtrip() {
        assert_eq!(
            map_time_in_force(
                TimeInForce::GoodUntilCancelled { post_only: false },
                OrderAssetClass::Equity
            ),
            Ok("gtc")
        );
        assert_eq!(
            map_time_in_force(TimeInForce::GoodUntilEndOfDay, OrderAssetClass::Equity),
            Ok("day")
        );
        assert_eq!(
            map_time_in_force(TimeInForce::FillOrKill, OrderAssetClass::Equity),
            Ok("fok")
        );
        assert_eq!(
            map_time_in_force(TimeInForce::ImmediateOrCancel, OrderAssetClass::Equity),
            Ok("ioc")
        );
        assert_eq!(
            map_time_in_force(TimeInForce::AtOpen, OrderAssetClass::Equity),
            Ok("opg")
        );
        assert_eq!(
            map_time_in_force(TimeInForce::AtClose, OrderAssetClass::Equity),
            Ok("cls")
        );
    }

    #[test]
    fn test_map_time_in_force_rejects_post_only() {
        let result = map_time_in_force(
            TimeInForce::GoodUntilCancelled { post_only: true },
            OrderAssetClass::Equity,
        );
        assert!(result.is_err(), "post_only must be rejected");
        assert!(result.unwrap_err().contains("post_only"));
    }

    #[test]
    fn an_options_order_maps_only_day_and_gtc() {
        assert_eq!(
            map_time_in_force(TimeInForce::GoodUntilEndOfDay, OrderAssetClass::Option),
            Ok("day")
        );
        assert_eq!(
            map_time_in_force(
                TimeInForce::GoodUntilCancelled { post_only: false },
                OrderAssetClass::Option
            ),
            Ok("gtc")
        );
        for refused in [
            TimeInForce::ImmediateOrCancel,
            TimeInForce::FillOrKill,
            TimeInForce::AtOpen,
            TimeInForce::AtClose,
            TimeInForce::GoodUntilCancelled { post_only: true },
            TimeInForce::GoodTillDate {
                expiry: Timestamp::MIN,
            },
        ] {
            let reason = map_time_in_force(refused, OrderAssetClass::Option).unwrap_err();
            assert!(reason.contains("options order"), "{refused}: {reason}");
        }
    }

    #[test]
    fn a_crypto_order_maps_only_gtc_and_ioc() {
        assert_eq!(
            map_time_in_force(
                TimeInForce::GoodUntilCancelled { post_only: false },
                OrderAssetClass::Crypto
            ),
            Ok("gtc")
        );
        assert_eq!(
            map_time_in_force(TimeInForce::ImmediateOrCancel, OrderAssetClass::Crypto),
            Ok("ioc")
        );
        for refused in [
            TimeInForce::GoodUntilEndOfDay,
            TimeInForce::FillOrKill,
            TimeInForce::AtOpen,
            TimeInForce::AtClose,
            TimeInForce::GoodUntilCancelled { post_only: true },
            TimeInForce::GoodTillDate {
                expiry: Timestamp::MIN,
            },
        ] {
            let reason = map_time_in_force(refused, OrderAssetClass::Crypto).unwrap_err();
            assert!(reason.contains("crypto order"), "{refused}: {reason}");
        }
    }

    #[test]
    fn an_order_symbol_names_its_asset_class() {
        assert_eq!(
            OrderAssetClass::of("AAPL250620C00200000"),
            OrderAssetClass::Option
        );
        // The order's symbol as the caller spelled it: Alpaca takes it in any case.
        assert_eq!(
            OrderAssetClass::of("aapl250620c00200000"),
            OrderAssetClass::Option
        );
        assert_eq!(OrderAssetClass::of("BTC/USD"), OrderAssetClass::Crypto);
        assert_eq!(OrderAssetClass::of("AAPL"), OrderAssetClass::Equity);
    }

    // =========================================================================
    // Bracket Order Serialization Tests
    // =========================================================================

    #[test]
    fn test_bracket_order_serializes_with_stop_loss_stop_order() {
        // Bracket order with stop-loss as a simple stop order (no limit_price)
        let body = AlpacaOrderRequest {
            symbol: "AAPL",
            qty: "10".to_string(),
            side: "buy",
            order_type: "limit",
            time_in_force: "gtc",
            limit_price: Some("150.00".to_string()),
            stop_price: None,
            trail_percent: None,
            trail_price: None,
            client_order_id: Some("bracket-001"),
            position_intent: Some(AlpacaPositionIntent::BuyToOpen),
            order_class: Some("bracket"),
            take_profit: Some(TakeProfitParams {
                limit_price: "160.00".to_string(),
            }),
            stop_loss: Some(StopLossParams {
                stop_price: "145.00".to_string(),
                limit_price: None,
            }),
        };

        let json = serde_json::to_value(&body).unwrap();

        assert_eq!(json["symbol"], "AAPL");
        assert_eq!(json["qty"], "10");
        assert_eq!(json["side"], "buy");
        assert_eq!(json["type"], "limit");
        assert_eq!(json["time_in_force"], "gtc");
        assert_eq!(json["limit_price"], "150.00");
        assert_eq!(json["order_class"], "bracket");

        // Take profit should have limit_price
        assert_eq!(json["take_profit"]["limit_price"], "160.00");

        // Stop loss should have stop_price but NO limit_price
        assert_eq!(json["stop_loss"]["stop_price"], "145.00");
        assert!(
            json["stop_loss"].get("limit_price").is_none(),
            "stop_loss.limit_price should be omitted when None"
        );
    }

    #[test]
    fn test_bracket_order_serializes_with_stop_loss_stop_limit_order() {
        // Bracket order with stop-loss as a stop-limit order (has limit_price)
        let body = AlpacaOrderRequest {
            symbol: "SPY",
            qty: "5".to_string(),
            side: "sell",
            order_type: "limit",
            time_in_force: "day",
            limit_price: Some("450.00".to_string()),
            stop_price: None,
            trail_percent: None,
            trail_price: None,
            client_order_id: Some("bracket-002"),
            position_intent: Some(AlpacaPositionIntent::SellToClose),
            order_class: Some("bracket"),
            take_profit: Some(TakeProfitParams {
                limit_price: "440.00".to_string(),
            }),
            stop_loss: Some(StopLossParams {
                stop_price: "455.00".to_string(),
                limit_price: Some("456.00".to_string()),
            }),
        };

        let json = serde_json::to_value(&body).unwrap();

        assert_eq!(json["symbol"], "SPY");
        assert_eq!(json["side"], "sell");
        assert_eq!(json["time_in_force"], "day");
        assert_eq!(json["order_class"], "bracket");

        // Take profit
        assert_eq!(json["take_profit"]["limit_price"], "440.00");

        // Stop loss with limit_price (stop-limit order)
        assert_eq!(json["stop_loss"]["stop_price"], "455.00");
        assert_eq!(
            json["stop_loss"]["limit_price"], "456.00",
            "stop_loss.limit_price should be present for stop-limit orders"
        );
    }

    // =========================================================================
    // Bracket Order Validation Tests
    // =========================================================================

    #[tokio::test]
    async fn test_open_bracket_order_rejects_invalid_tif() {
        use rust_decimal_macros::dec;
        use rustrade_instrument::instrument::name::InstrumentNameExchange;

        // Create a minimal client with dummy credentials (no network call will be made)
        let config = AlpacaConfig::new("dummy_key".into(), "dummy_secret".into());
        let client = AlpacaClient::new(config);

        let request = AlpacaBracketOrderRequest::new(
            InstrumentNameExchange::new("SPY"),
            crate::order::id::StrategyId::new("test"),
            crate::order::id::ClientOrderId::new("test-tif"),
            Side::Buy,
            dec!(1),
            dec!(100.00),
            dec!(120.00),
            dec!(90.00),
            TimeInForce::ImmediateOrCancel, // Invalid for brackets
        );

        let result = client.open_bracket_order(request).await;

        assert!(
            result.parent.state.is_failed(),
            "Bracket order with IOC TIF should be rejected locally"
        );
    }

    #[tokio::test]
    async fn test_open_bracket_order_rejects_invalid_price_ordering() {
        use rust_decimal_macros::dec;
        use rustrade_instrument::instrument::name::InstrumentNameExchange;

        let config = AlpacaConfig::new("dummy_key".into(), "dummy_secret".into());
        let client = AlpacaClient::new(config);

        // Buy bracket with SL > entry (invalid)
        let request = AlpacaBracketOrderRequest::new(
            InstrumentNameExchange::new("SPY"),
            crate::order::id::StrategyId::new("test"),
            crate::order::id::ClientOrderId::new("test-price"),
            Side::Buy,
            dec!(1),
            dec!(100.00),
            dec!(120.00),
            dec!(105.00), // Invalid: SL > entry for buy
            TimeInForce::GoodUntilCancelled { post_only: false },
        );

        let result = client.open_bracket_order(request).await;

        assert!(
            result.parent.state.is_failed(),
            "Bracket order with invalid price ordering should be rejected locally"
        );
    }

    #[tokio::test]
    async fn test_open_bracket_order_rejects_invalid_sl_limit_price() {
        use rust_decimal_macros::dec;
        use rustrade_instrument::instrument::name::InstrumentNameExchange;

        let config = AlpacaConfig::new("dummy_key".into(), "dummy_secret".into());
        let client = AlpacaClient::new(config);

        // Buy bracket with SL limit > SL trigger (invalid for sell stop-limit)
        let request = AlpacaBracketOrderRequest::new(
            InstrumentNameExchange::new("SPY"),
            crate::order::id::StrategyId::new("test"),
            crate::order::id::ClientOrderId::new("test-sl-limit"),
            Side::Buy,
            dec!(1),
            dec!(100.00),
            dec!(120.00),
            dec!(90.00),
            TimeInForce::GoodUntilCancelled { post_only: false },
        )
        .with_stop_loss_limit_price(dec!(95.00)); // Invalid: limit > trigger for sell SL

        let result = client.open_bracket_order(request).await;

        assert!(
            result.parent.state.is_failed(),
            "Bracket order with invalid SL limit price should be rejected locally"
        );
    }

    #[test]
    fn test_non_bracket_order_omits_bracket_fields() {
        // Regular limit order should not have bracket fields
        let body = AlpacaOrderRequest {
            symbol: "AAPL",
            qty: "1".to_string(),
            side: "buy",
            order_type: "limit",
            time_in_force: "gtc",
            limit_price: Some("150.00".to_string()),
            stop_price: None,
            trail_percent: None,
            trail_price: None,
            client_order_id: Some("regular-001"),
            position_intent: Some(AlpacaPositionIntent::BuyToOpen),
            order_class: None,
            take_profit: None,
            stop_loss: None,
        };

        let json = serde_json::to_value(&body).unwrap();

        assert_eq!(json["symbol"], "AAPL");
        assert!(
            json.get("order_class").is_none(),
            "order_class should be omitted for non-bracket orders"
        );
        assert!(
            json.get("take_profit").is_none(),
            "take_profit should be omitted for non-bracket orders"
        );
        assert!(
            json.get("stop_loss").is_none(),
            "stop_loss should be omitted for non-bracket orders"
        );
    }

    #[test]
    fn test_parse_timestamp_valid() {
        let ts = parse_timestamp("2025-04-18T14:30:00Z");
        assert!(ts.is_some());
        let ts2 = parse_timestamp("2025-04-18T14:30:00.123456Z");
        assert!(ts2.is_some());
        assert_eq!(parse_timestamp("not-a-timestamp"), None);
    }

    #[test]
    fn test_check_auth_response_authorized() {
        let msg =
            r#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#;
        assert!(matches!(check_auth_response(msg), Some(Ok(()))));
    }

    #[test]
    fn test_check_auth_response_unauthorized() {
        let msg = r#"{"stream":"authorization","data":{"status":"unauthorized"}}"#;
        assert!(matches!(
            check_auth_response(msg),
            Some(Err(HandshakeError::Auth(_)))
        ));
    }

    #[test]
    fn test_check_auth_response_non_auth_message() {
        let msg = r#"{"stream":"trade_updates","data":{}}"#;
        assert!(check_auth_response(msg).is_none());
    }

    #[test]
    fn an_escaped_authorization_status_is_read() {
        let authorized = r#"{"stream":"authorization","data":{"status":"authori\u007aed"}}"#;
        assert!(matches!(check_auth_response(authorized), Some(Ok(()))));

        let refused = r#"{"stream":"authorization","data":{"status":"un\u0061uthorized"}}"#;
        match check_auth_response(refused) {
            Some(Err(HandshakeError::Auth(message))) => {
                assert_eq!(message, "Alpaca WS auth failed: status=unauthorized");
            }
            _ => panic!("expected an auth refusal"),
        }
    }

    #[test]
    fn an_unreadable_authorization_answer_keeps_waiting_rather_than_refusing_the_credentials() {
        // Not `HandshakeError::Auth`, which is never retried: the answer was not a refusal.
        let unreadable = r#"{"stream":"authorization","data":{"status":5}}"#;
        assert!(check_auth_response(unreadable).is_none());
        let missing = r#"{"stream":"authorization","data":{}}"#;
        assert!(check_auth_response(missing).is_none());
    }

    #[test]
    fn an_escaped_listening_stream_name_is_read() {
        let ack = r#"{"stream":"listening","data":{"streams":["trade_upd\u0061tes"]}}"#;
        assert!(check_listen_ack(ack));
    }

    #[test]
    fn test_check_listen_ack() {
        let ack = r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#;
        assert!(check_listen_ack(ack));

        let other = r#"{"stream":"authorization","data":{}}"#;
        assert!(!check_listen_ack(other));
    }

    #[test]
    fn test_dedup_cache() {
        let cache = new_dedup_cache();
        let key = || SmolStr::new("order-1:1");
        assert!(
            !is_duplicate_fill(&cache, Some("exec-1"), key()),
            "first time should not be duplicate"
        );
        assert!(
            is_duplicate_fill(&cache, Some("exec-1"), key()),
            "second time should be duplicate"
        );
    }

    /// A fill is told apart by its execution id, so after a bust lowers an order's cumulative, a
    /// new fill that takes it back to a cumulative an earlier fill reached is not dropped.
    #[test]
    fn dedup_tells_fills_apart_by_execution_id_not_cumulative() {
        let cache = new_dedup_cache();
        assert!(!is_duplicate_fill(
            &cache,
            Some("exec-a"),
            SmolStr::new("ord-1:5")
        ));
        // A bust took the order back to 3, and a new fill takes it to 5 again.
        assert!(
            !is_duplicate_fill(&cache, Some("exec-b"), SmolStr::new("ord-1:5")),
            "a different execution at a cumulative seen before is a new fill"
        );
    }

    /// A fill one path delivers without an execution id still matches the same fill the other
    /// path delivers with one, whichever comes first.
    #[test]
    fn dedup_matches_a_fill_with_an_execution_id_to_the_same_fill_without_one() {
        let cache = new_dedup_cache();

        assert!(!is_duplicate_fill(&cache, None, SmolStr::new("ord-1:2")));
        assert!(
            is_duplicate_fill(&cache, Some("exec-a"), SmolStr::new("ord-1:2")),
            "without an id first, then with one"
        );

        assert!(!is_duplicate_fill(
            &cache,
            Some("exec-b"),
            SmolStr::new("ord-1:4")
        ));
        assert!(
            is_duplicate_fill(&cache, None, SmolStr::new("ord-1:4")),
            "with an id first, then without one"
        );
    }

    /// `account_stream`'s rustdoc states the heartbeat window as a number. Change it only together
    /// with those docs. The reconnect budget's own numbers are pinned in `client::reconnect_budget`.
    #[test]
    fn the_heartbeat_window_is_as_documented() {
        assert_eq!(HEARTBEAT_TIMEOUT_SECS, 35);
    }

    #[test]
    fn test_convert_account_to_balances_empty_assets() {
        // equity and buying_power are larger than cash on a margin account holding positions;
        // neither may leak into the balance.
        let account: AlpacaAccount = serde_json::from_value(serde_json::json!({
            "cash": "9000.50",
            "equity": "12000.00",
            "buying_power": "36000.00",
            "regt_buying_power": "18000.00",
            "options_buying_power": "8000.00",
            "non_marginable_buying_power": "8500.25",
        }))
        .unwrap();
        let balances = convert_account_to_balances(&account, &[], Timestamp::now());
        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].asset, AssetNameExchange::new("USD"));
        assert_eq!(balances[0].balance.total, dec!(9000.50), "total is cash");
        assert_eq!(
            balances[0].balance.free,
            dec!(8500.25),
            "free is non-marginable buying power when below cash"
        );
        assert_eq!(balances[0].balance.margin, None);
    }

    /// Long marginable stock: non-marginable buying power is equity less initial margin, which
    /// exceeds cash, so `free` is capped at cash.
    #[test]
    fn test_convert_account_to_balances_free_capped_at_cash_with_long_stock() {
        let account: AlpacaAccount = serde_json::from_value(serde_json::json!({
            "cash": "50000",
            "equity": "100000",
            "initial_margin": "25000",
            "non_marginable_buying_power": "75000",
        }))
        .unwrap();
        let balances = convert_account_to_balances(&account, &[], Timestamp::now());
        assert_eq!(balances[0].balance.total, dec!(50000));
        assert_eq!(balances[0].balance.free, dec!(50000));
    }

    /// A short sale credits its proceeds to cash but lowers non-marginable buying power, so
    /// `free` is the buying power, below `total`.
    #[test]
    fn test_convert_account_to_balances_open_short_keeps_free_below_cash() {
        let account: AlpacaAccount = serde_json::from_value(serde_json::json!({
            "cash": "10200",
            "equity": "10000",
            "initial_margin": "100",
            "non_marginable_buying_power": "9900",
        }))
        .unwrap();
        let balances = convert_account_to_balances(&account, &[], Timestamp::now());
        assert_eq!(balances[0].balance.total, dec!(10200));
        assert_eq!(balances[0].balance.free, dec!(9900));
    }

    #[test]
    fn test_convert_account_to_balances_negative_cash_on_margin() {
        let account: AlpacaAccount = serde_json::from_value(serde_json::json!({
            "cash": "-2500.75",
            "equity": "7500.00",
            "buying_power": "5000.00",
            "non_marginable_buying_power": "1250.00",
        }))
        .unwrap();
        let balances = convert_account_to_balances(&account, &[], Timestamp::now());
        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].balance.total, dec!(-2500.75));
        assert_eq!(
            balances[0].balance.free,
            dec!(-2500.75),
            "no free cash while borrowing; free <= total still holds"
        );
    }

    #[test]
    fn test_alpaca_account_malformed_cash_fails_to_decode() {
        let result = serde_json::from_value::<AlpacaAccount>(serde_json::json!({
            "cash": "not-a-number",
            "non_marginable_buying_power": "0",
        }));
        assert!(result.is_err(), "a malformed cash must not read as zero");
    }

    #[test]
    fn test_convert_account_to_balances_usd_filter() {
        let account = AlpacaAccount {
            cash: dec!(12000.00),
            non_marginable_buying_power: dec!(10000.00),
        };
        let usd = vec![AssetNameExchange::new("USD")];
        let balances = convert_account_to_balances(&account, &usd, Timestamp::now());
        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].asset, AssetNameExchange::new("USD"));

        let non_usd = vec![AssetNameExchange::new("BTC")];
        let balances = convert_account_to_balances(&account, &non_usd, Timestamp::now());
        assert!(balances.is_empty());
    }

    /// A caller's filter is matched ignoring case, but the balance keeps Alpaca's spelling, the
    /// one every USD fee is reported under too.
    #[test]
    fn a_usd_balance_is_named_usd_however_the_filter_spells_it() {
        let account = AlpacaAccount {
            cash: dec!(12000.00),
            non_marginable_buying_power: dec!(10000.00),
        };
        let balances = convert_account_to_balances(
            &account,
            &[AssetNameExchange::new("usd")],
            Timestamp::now(),
        );
        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].asset, AssetNameExchange::new("USD"));
    }

    #[test]
    fn test_is_options_or_equity_symbol() {
        // Crypto symbols contain '/'
        assert!(!is_options_or_equity_symbol("BTC/USD"));
        assert!(!is_options_or_equity_symbol("ETH/USD"));
        assert!(!is_options_or_equity_symbol("SOL/USD"));

        // Equity symbols — no slash
        assert!(is_options_or_equity_symbol("AAPL"));
        assert!(is_options_or_equity_symbol("SPY"));
        assert!(is_options_or_equity_symbol("MSFT"));

        // OCC option symbols — no slash
        assert!(is_options_or_equity_symbol("SPY250418C00450000"));
        assert!(is_options_or_equity_symbol("AAPL250418P00145000"));
    }

    /// A cancel refused with a 422 naming the status an order already ended in maps to that end,
    /// as Alpaca answers a cancel of a filled order (`order is already in "filled" state`, checked
    /// on paper). A status that does not say how it ended, or none, is `OrderNotLive`, to be
    /// looked up, as is any other 422, which Alpaca documents as the order no longer cancelable.
    /// The status is the word quoted right after `already in`, in any case.
    #[test]
    fn a_422_naming_how_the_order_ended_maps_to_that_end() {
        let not_live = |message: &str| ApiError::OrderNotLive(format!("42210000 {message}"));
        for (message, expected) in [
            (
                r#"order is already in "filled" state"#,
                ApiError::OrderAlreadyFullyFilled,
            ),
            (
                r#"order is already in "canceled" state"#,
                ApiError::OrderAlreadyCancelled,
            ),
            (
                r#"order is already in "expired" state"#,
                ApiError::OrderAlreadyExpired,
            ),
            (
                r#"Order is already in "FILLED" state"#,
                ApiError::OrderAlreadyFullyFilled,
            ),
            (
                r#"order "filled" is already in "replaced" state"#,
                not_live(r#"order "filled" is already in "replaced" state"#),
            ),
            (
                r#"order is already in "cancelled" state"#,
                not_live(r#"order is already in "cancelled" state"#),
            ),
            (
                r#"order is already in "replaced" state"#,
                not_live(r#"order is already in "replaced" state"#),
            ),
            (
                r#"order is already in "pending_cancel" state"#,
                not_live(r#"order is already in "pending_cancel" state"#),
            ),
            (
                "order is already cancelled",
                not_live("order is already cancelled"),
            ),
            (
                r#"symbol "filled" is already in use"#,
                not_live(r#"symbol "filled" is already in use"#),
            ),
            (
                "the order status is not cancelable",
                not_live("the order status is not cancelable"),
            ),
            (
                "insufficient buying power",
                not_live("insufficient buying power"),
            ),
        ] {
            assert_eq!(
                parse_cancel_error(
                    reqwest::StatusCode::UNPROCESSABLE_ENTITY,
                    Some(42210000),
                    message
                ),
                UnindexedOrderError::Rejected(expected),
                "{message}"
            );
        }
        assert_eq!(
            parse_cancel_error(
                reqwest::StatusCode::UNPROCESSABLE_ENTITY,
                None,
                "order is already cancelled"
            ),
            UnindexedOrderError::Rejected(ApiError::OrderNotLive(
                "order is already cancelled".to_owned()
            ))
        );
        // Any other status maps as on every other request: a wrong key is not an order gone.
        assert_eq!(
            parse_cancel_error(reqwest::StatusCode::FORBIDDEN, None, "forbidden."),
            UnindexedOrderError::Rejected(ApiError::Unauthenticated(
                "forbidden: forbidden.".to_owned()
            ))
        );
    }

    #[test]
    fn test_parse_cancel_error_already_wins_over_insufficient_on_422() {
        // A 422 naming the order's status says how it ended, which wins over "insufficient" in
        // the same text.
        assert!(matches!(
            parse_cancel_error(
                reqwest::StatusCode::UNPROCESSABLE_ENTITY,
                None,
                r#"order is already in "canceled" state: insufficient margin"#
            ),
            UnindexedOrderError::Rejected(ApiError::OrderAlreadyCancelled)
        ));
    }

    /// Off the cancel path, a 422 naming an order's status maps as on it, but one that only says
    /// "already" is a refusal on a business rule, not an order no longer live.
    #[test]
    fn a_422_saying_already_without_a_status_is_a_refusal_off_the_cancel_path() {
        let unprocessable = reqwest::StatusCode::UNPROCESSABLE_ENTITY;
        assert_eq!(
            parse_api_error(
                unprocessable,
                Some(42210000),
                r#"order is already in "filled" state"#
            ),
            ApiError::OrderAlreadyFullyFilled
        );
        assert_eq!(
            parse_api_error(unprocessable, Some(42210000), "position is already closed"),
            ApiError::OrderRejected("42210000 position is already closed".to_owned())
        );
        assert!(matches!(
            parse_api_error(
                unprocessable,
                Some(40310000),
                "already short: insufficient qty"
            ),
            ApiError::BalanceInsufficient(None, _)
        ));
    }

    fn make_order_ws<'a>(
        id: &str,
        symbol: &str,
        side: &str,
        filled_qty: &'a str,
    ) -> AlpacaOrderWs<'a> {
        AlpacaOrderWs {
            id: SmolStr::new(id),
            client_order_id: None,
            symbol: SmolStr::new(symbol),
            qty: Some("2"),
            filled_qty: Some(filled_qty),
            side: SmolStr::new(side),
            order_type: SmolStr::new("limit"),
            time_in_force: SmolStr::new("day"),
            limit_price: Some("100.00"),
            stop_price: None,
            trail_percent: None,
            trail_price: None,
            status: SmolStr::new("partially_filled"),
            updated_at: None,
            replaces: None,
            replaced_by: None,
        }
    }

    /// The stream reports an order under the client order id the REST path reads for it, and an
    /// id kept whole shares the stream's storage rather than being copied.
    #[test]
    fn a_stream_order_is_reported_under_the_rest_cid_sharing_an_id_kept_whole() {
        // 36 bytes, so a `SmolStr` of it is on the heap and a copy would allocate.
        let placed = "4f1d2c3b-4a5e-4f60-8a7b-9c0d1e2f3a4b";
        let derived = amend::derive_cid(placed, 7);
        let order_id = "61e69015-8549-4bfd-b9c3-01e75843f47d";
        for (cid, replaces) in [
            (None, false),
            (None, true),
            (Some(placed), false),
            (Some(placed), true),
            (Some(derived.as_str()), false),
            (Some(derived.as_str()), true),
            (Some(""), false),
            (Some(""), true),
        ] {
            let order = AlpacaOrderWs {
                id: SmolStr::new(order_id),
                client_order_id: cid.map(SmolStr::new),
                replaces: replaces.then(|| SmolStr::new("0b4e2c1d-9a8f-4e7d-8c6b-5a4f3e2d1c0b")),
                ..make_order_ws(order_id, "BTC/USD", "buy", "0")
            };
            let stream = alpaca_stream_cid(&order);
            assert_eq!(
                stream,
                alpaca_cid(cid, order_id, replaces),
                "{cid:?}, replaces {replaces}"
            );
            let wire = order.client_order_id.as_ref().unwrap_or(&order.id);
            // An id of 23 bytes or fewer is held inline, so a clone of it is a copy.
            if wire.is_heap_allocated() && stream.0.len() == wire.len() {
                assert_eq!(
                    stream.0.as_ptr(),
                    wire.as_ptr(),
                    "{cid:?}, replaces {replaces}: an id kept whole is shared"
                );
            }
        }
    }

    /// The one event produced by a frame that maps to a single `AccountEvent`.
    ///
    /// Asserts the second slot is empty, so a test written for a single-event frame fails
    /// loudly if that frame ever starts producing two.
    fn sole_event(events: [Option<UnindexedAccountEvent>; 2]) -> Option<UnindexedAccountEvent> {
        let [first, second] = events;
        assert!(
            second.is_none(),
            "expected a single event, got a second: {second:?}"
        );
        first
    }

    /// The `(Trade, OrderSnapshot)` pair a fill frame must produce, in that order.
    fn fill_events(
        events: [Option<UnindexedAccountEvent>; 2],
    ) -> (
        Trade<AssetNameExchange, InstrumentNameExchange>,
        crate::order::Order<
            ExchangeId,
            InstrumentNameExchange,
            OrderState<AssetNameExchange, InstrumentNameExchange>,
        >,
    ) {
        let [first, second] = events;
        let first = first.expect("a fill frame must produce an execution");
        let second = second.expect("a fill frame must produce an order snapshot");
        let AccountEventKind::Trade(trade) = first.kind else {
            panic!("first event must be the Trade, got {:?}", first.kind);
        };
        let AccountEventKind::OrderSnapshot(rustrade_integration::collection::snapshot::Snapshot(
            report,
        )) = second.kind
        else {
            panic!(
                "second event must be the OrderSnapshot, got {:?}",
                second.kind
            );
        };
        (trade, report.order)
    }

    /// A fill carries the client order id its order was placed with, so a consumer can attribute
    /// it before any response names the order.
    #[test]
    fn test_convert_trade_update_fill_carries_the_client_order_id() {
        let mut order = make_order_ws("ord-1", "SPY", "buy", "1");
        order.client_order_id = Some(SmolStr::new("outside-1"));
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("fill"),
            execution_id: Some("exec-1"),
            previous_execution_id: None,
            order,
            price: Some("150.00"),
            qty: Some("1"),
            timestamp: Some("2025-04-18T14:30:00Z"),
        };
        let (trade, _order) = fill_events(convert_trade_update(update));
        assert_eq!(trade.client_order_id, Some(ClientOrderId::new("outside-1")));
    }

    /// An order Alpaca reports with an empty client order id has none to attribute a fill to, so
    /// its fill carries none rather than an empty one.
    #[test]
    fn test_convert_trade_update_fill_of_an_empty_client_order_id_carries_none() {
        for event in ["fill", "partial_fill"] {
            let mut order = make_order_ws("ord-1", "SPY", "buy", "1");
            order.client_order_id = Some(SmolStr::new(""));
            let update = AlpacaTradeUpdate {
                event: SmolStr::new(event),
                execution_id: Some("exec-1"),
                previous_execution_id: None,
                order,
                price: Some("150.00"),
                qty: Some("1"),
                timestamp: Some("2025-04-18T14:30:00Z"),
            };
            let (trade, _order) = fill_events(convert_trade_update(update));
            assert_eq!(trade.client_order_id, None, "{event}");
        }
    }

    /// A fill is at its frame's `timestamp`, else at its order's `updated_at`, both the venue's;
    /// with neither it is at this host's time, and says so. An order snapshot takes the same time.
    #[test]
    fn a_fills_time_is_its_timestamp_then_its_orders_update_time_then_this_hosts() {
        let fill = |timestamp, updated_at| {
            let mut order = make_order_ws("ord-1", "SPY", "buy", "1");
            order.updated_at = updated_at;
            let update = AlpacaTradeUpdate {
                event: SmolStr::new("fill"),
                execution_id: Some("exec-1"),
                previous_execution_id: None,
                order,
                price: Some("150.00"),
                qty: Some("1"),
                timestamp,
            };
            let (trade, order) = fill_events(convert_trade_update(update));
            let OrderState::Active(crate::order::state::ActiveOrderState::Open(open)) = order.state
            else {
                panic!("expected an Open snapshot, got {:?}", order.state);
            };
            assert_eq!(open.time_exchange, trade.time_exchange);
            (trade.time_exchange, trade.time_source)
        };
        let at = |time| parse_timestamp(time).unwrap();

        assert_eq!(
            fill(Some("2025-04-18T14:30:00Z"), Some("2025-04-18T14:30:01Z")),
            (at("2025-04-18T14:30:00Z"), TimeSource::Venue)
        );
        for timestamp in [None, Some("not a time")] {
            assert_eq!(
                fill(timestamp, Some("2025-04-18T14:30:01Z")),
                (at("2025-04-18T14:30:01Z"), TimeSource::Venue),
                "{timestamp:?}"
            );
        }
        let before = Timestamp::now();
        let (time, source) = fill(None, None);
        assert_eq!(source, TimeSource::Host);
        assert!((before..=Timestamp::now()).contains(&time));
    }

    #[test]
    fn test_convert_trade_update_fill_produces_trade_with_execution_id() {
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("fill"),
            execution_id: Some("exec-1"),
            previous_execution_id: None,
            order: make_order_ws("ord-1", "SPY", "buy", "1"),
            price: Some("150.00"),
            qty: Some("1"),
            timestamp: Some("2025-04-18T14:30:00Z"),
        };
        let (trade, order) = fill_events(convert_trade_update(update));
        // The venue's execution id, which the fill's FILL activity carries too.
        assert_eq!(trade.id.0.as_str(), "exec-1");
        assert_eq!(
            trade.client_order_id, None,
            "the update names no client order id"
        );
        assert_eq!(trade.price, Decimal::from_str("150.00").unwrap());
        assert_eq!(trade.quantity, Decimal::from_str("1").unwrap());

        // The execution print alone leaves the order reading as untouched. The snapshot carries
        // the cumulative filled quantity, which is the only way it reaches engine state.
        let OrderState::Active(crate::order::state::ActiveOrderState::Open(open)) = order.state
        else {
            panic!("expected an Open snapshot, got {:?}", order.state);
        };
        assert_eq!(open.filled_quantity, Decimal::from_str("1").unwrap());
        assert_eq!(open.id.assigned().map(|id| id.0.as_str()), Some("ord-1"));
    }

    #[test]
    fn test_convert_trade_update_partial_fill() {
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("partial_fill"),
            execution_id: None,
            previous_execution_id: None,
            order: make_order_ws("ord-2", "AAPL", "sell", "0.5"),
            price: Some("200.00"),
            qty: Some("0.5"),
            timestamp: None,
        };
        let (trade, order) = fill_events(convert_trade_update(update));
        assert_eq!(trade.quantity, Decimal::from_str("0.5").unwrap());

        // make_order_ws reports qty=2, so 0.5 cumulative leaves 1.5 working: the order stays
        // Open, and a consumer reading quantity_remaining now sees 1.5 rather than 2.
        let OrderState::Active(crate::order::state::ActiveOrderState::Open(open)) = order.state
        else {
            panic!("expected an Open snapshot, got {:?}", order.state);
        };
        assert_eq!(open.filled_quantity, Decimal::from_str("0.5").unwrap());
        assert_eq!(
            open.quantity_remaining(order.quantity),
            Decimal::from_str("1.5").unwrap()
        );
    }

    /// A `fill` that completes the order reports nothing left to fill, which is how the engine
    /// learns the order is done. Without the snapshot the order would sit in engine state as a
    /// resting order with `filled_quantity` 0 until REST reconciliation refreshed it.
    #[test]
    fn a_full_fill_snapshot_reports_nothing_left_to_fill() {
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("fill"),
            execution_id: None,
            previous_execution_id: None,
            // make_order_ws reports qty=2; a cumulative filled of 2 completes it.
            order: AlpacaOrderWs {
                status: SmolStr::new("filled"),
                updated_at: None,
                ..make_order_ws("ord-full", "SPY", "buy", "2")
            },
            price: Some("150.00"),
            qty: Some("1"),
            timestamp: Some("2025-04-18T14:30:00Z"),
        };
        let (_trade, order) = fill_events(convert_trade_update(update));
        let OrderState::Active(crate::order::state::ActiveOrderState::Open(open)) = order.state
        else {
            panic!("expected an Open snapshot, got {:?}", order.state);
        };
        assert_eq!(open.filled_quantity, Decimal::from_str("2").unwrap());
        assert!(
            open.quantity_remaining(order.quantity).is_zero(),
            "a completed order must report nothing left to fill so the engine retires it"
        );
    }

    /// A fill whose order the exchange no longer reports as working must not be written back into
    /// engine state as an `Open` order. The execution still counts -- it moved the position --
    /// but resurrecting the order would leave a resting order that does not exist at the venue.
    #[test]
    fn a_fill_for_an_order_no_longer_working_emits_the_execution_without_a_snapshot() {
        for status in [
            "canceled",
            "expired",
            "rejected",
            "done_for_day",
            "pending_cancel",
        ] {
            let update = AlpacaTradeUpdate {
                event: SmolStr::new("partial_fill"),
                execution_id: None,
                previous_execution_id: None,
                order: AlpacaOrderWs {
                    status: SmolStr::new(status),
                    updated_at: None,
                    ..make_order_ws("ord-late", "SPY", "buy", "1")
                },
                price: Some("150.00"),
                qty: Some("1"),
                timestamp: None,
            };
            let [trade, snapshot] = convert_trade_update(update);
            assert!(
                matches!(trade.map(|e| e.kind), Some(AccountEventKind::Trade(_))),
                "the execution must still be reported for status {status}"
            );
            assert!(
                snapshot.is_none(),
                "status {status} must not produce an order snapshot"
            );
        }
    }

    /// A notional order (placed by dollar value) carries no `qty`, so there is no quantity to
    /// report a remaining amount against. The execution is still reported; the order is not.
    #[test]
    fn a_notional_order_fill_emits_the_execution_without_a_snapshot() {
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("partial_fill"),
            execution_id: None,
            previous_execution_id: None,
            order: AlpacaOrderWs {
                qty: None,
                ..make_order_ws("ord-notional-ws", "SPY", "buy", "1")
            },
            price: Some("150.00"),
            qty: Some("1"),
            timestamp: None,
        };
        let [trade, snapshot] = convert_trade_update(update);
        assert!(matches!(
            trade.map(|e| e.kind),
            Some(AccountEventKind::Trade(_))
        ));
        assert!(
            snapshot.is_none(),
            "a notional order has no quantity to snapshot against"
        );
    }

    #[test]
    fn test_convert_trade_update_new_order_produces_snapshot() {
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("new"),
            execution_id: None,
            previous_execution_id: None,
            order: AlpacaOrderWs {
                id: SmolStr::new("ord-new"),
                client_order_id: Some(SmolStr::new("cid-1")),
                symbol: SmolStr::new("AAPL"),
                qty: Some("10"),
                filled_qty: Some("0"),
                side: SmolStr::new("buy"),
                order_type: SmolStr::new("limit"),
                time_in_force: SmolStr::new("day"),
                limit_price: Some("150.00"),
                stop_price: None,
                trail_percent: None,
                trail_price: None,
                status: SmolStr::new("new"),
                updated_at: None,
                replaces: None,
                replaced_by: None,
            },
            price: None,
            qty: None,
            timestamp: Some("2025-04-18T14:30:00Z"),
        };
        let event =
            sole_event(convert_trade_update(update)).expect("new event should produce an event");
        assert!(matches!(event.kind, AccountEventKind::OrderSnapshot(_)));
    }

    #[test]
    fn test_convert_trade_update_canceled_produces_cancel() {
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("canceled"),
            execution_id: None,
            previous_execution_id: None,
            order: make_order_ws("ord-3", "AAPL", "sell", "0"),
            price: None,
            qty: None,
            timestamp: Some("2025-04-18T14:30:00Z"),
        };
        let event =
            sole_event(convert_trade_update(update)).expect("canceled should produce an event");
        let AccountEventKind::OrderCancelled(response) = event.kind else {
            panic!("expected OrderCancelled, got {:?}", event.kind);
        };
        assert!(response.state.is_ok());
    }

    /// A `canceled` update carries what filled, and an unknown fill stays unknown, not zero. It
    /// names no reason when this client asked for no cancel, as Alpaca names none.
    #[test]
    fn a_canceled_update_carries_its_fill_or_none() {
        let cancelled = |filled_qty: Option<&'static str>| {
            let mut order = make_order_ws("ord-3", "AAPL", "sell", "0");
            order.filled_qty = filled_qty;
            let update = AlpacaTradeUpdate {
                event: SmolStr::new("canceled"),
                execution_id: None,
                previous_execution_id: None,
                order,
                price: None,
                qty: None,
                timestamp: Some("2025-04-18T14:30:00Z"),
            };
            let event =
                sole_event(convert_trade_update(update)).expect("canceled should produce an event");
            let AccountEventKind::OrderCancelled(response) = event.kind else {
                panic!("expected OrderCancelled, got {:?}", event.kind);
            };
            let Ok(cancelled) = response.state else {
                panic!("expected Ok, got {:?}", response.state);
            };
            // Alpaca names no cause for a cancel, and this client asked for none.
            assert_eq!(cancelled.reason, None);
            cancelled.filled_quantity
        };

        assert_eq!(cancelled(Some("1")), Some(Decimal::ONE));
        assert_eq!(cancelled(Some("0")), Some(Decimal::ZERO));
        assert_eq!(cancelled(None), None);
        assert_eq!(cancelled(Some("not a number")), None);
    }

    /// The end the stream reports for `event` on the order `id`, whose status is `status`, as
    /// converted by a client that has asked to cancel the orders in `cancels`: what kind of report
    /// it is, and its reason.
    fn end_reported(
        event: &str,
        status: &str,
        id: &str,
        cancels: &CancelsRequested,
    ) -> (&'static str, Option<EndReason>) {
        let mut order = make_order_ws(id, "AAPL", "buy", "1");
        order.status = SmolStr::new(status);
        let update = AlpacaTradeUpdate {
            event: SmolStr::new(event),
            execution_id: None,
            previous_execution_id: None,
            order,
            price: None,
            qty: None,
            timestamp: Some("2025-04-18T14:30:00Z"),
        };
        let event = sole_event(convert_trade_update_with(update, cancels))
            .expect("an end produces an event");
        match event.kind {
            AccountEventKind::OrderCancelled(response) => match response.state {
                Ok(cancelled) => ("cancel", cancelled.reason),
                Err(error) => panic!("expected a cancel, got {error:?}"),
            },
            AccountEventKind::OrderSnapshot(
                rustrade_integration::collection::snapshot::Snapshot(report),
            ) => match report.order.state {
                OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                    ("cancelled snapshot", cancelled.reason)
                }
                OrderState::Inactive(InactiveOrderState::Expired(expired)) => {
                    ("expired snapshot", expired.reason)
                }
                state => panic!("expected an ended order, got {state:?}"),
            },
            kind => panic!("expected an end, got {kind:?}"),
        }
    }

    /// A `canceled` order is cancelled with `Requested` when this client asked Alpaca to cancel
    /// it, and without a reason when it did not: another session's or Alpaca's own cancel.
    #[test]
    fn a_canceled_update_is_requested_only_for_an_order_this_client_asked_to_cancel() {
        let cancels = CancelsRequested::default();
        drop(cancels.request("asked".into()));
        assert_eq!(
            end_reported("canceled", "canceled", "asked", &cancels),
            ("cancel", Some(EndReason::Requested))
        );
        assert_eq!(
            end_reported("canceled", "canceled", "not-asked", &cancels),
            ("cancel", None)
        );
        // Recorded before the request is answered, and still while it is in flight.
        let in_flight = cancels.request("in-flight".into());
        assert_eq!(
            end_reported("canceled", "canceled", "in-flight", &cancels),
            ("cancel", Some(EndReason::Requested))
        );
        drop(in_flight);
        // A refused request did not cancel the order.
        cancels.request("refused".into()).refused();
        assert_eq!(
            end_reported("canceled", "canceled", "refused", &cancels),
            ("cancel", None)
        );
        // Reading the end does not forget the record: a lookup may read the order after.
        assert_eq!(
            end_reported("canceled", "canceled", "asked", &cancels),
            ("cancel", Some(EndReason::Requested))
        );
    }

    /// An expiry and a replace never read `Requested` on the stream, even for an order this client
    /// asked to cancel: an order that expired was not cancelled, and Alpaca reports `replaced` for
    /// its own updates too. An end whose status is neither names no cause either.
    #[test]
    fn an_expired_or_replaced_update_has_no_reason_even_for_an_order_asked_to_cancel() {
        let cancels = CancelsRequested::default();
        drop(cancels.request("asked".into()));
        assert_eq!(
            end_reported("expired", "expired", "asked", &cancels),
            ("expired snapshot", None)
        );
        // A `canceled` event naming an order whose status is `expired` is an expiry.
        assert_eq!(
            end_reported("canceled", "expired", "asked", &cancels),
            ("expired snapshot", None)
        );
        assert_eq!(
            end_reported("replaced", "replaced", "asked", &cancels),
            ("cancelled snapshot", None)
        );
        assert_eq!(
            end_reported("canceled", "pending_cancel", "asked", &cancels),
            ("cancel", None)
        );
        assert_eq!(
            end_reported("expired", "pending_cancel", "asked", &cancels),
            ("cancel", None)
        );
    }

    /// An end reported as a cancel because its payload does not parse keeps its status's reading:
    /// a replace has no reason.
    #[test]
    fn a_replaced_update_that_does_not_parse_has_no_reason_even_for_an_order_asked_to_cancel() {
        let cancels = CancelsRequested::default();
        drop(cancels.request("asked".into()));
        let mut order = make_order_ws("asked", "AAPL", "sideways", "0");
        order.status = SmolStr::new("replaced");
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("replaced"),
            execution_id: None,
            previous_execution_id: None,
            order,
            price: None,
            qty: None,
            timestamp: Some("2025-04-18T14:30:00Z"),
        };
        let event = sole_event(convert_trade_update_with(update, &cancels))
            .expect("an end produces an event");
        let AccountEventKind::OrderCancelled(response) = event.kind else {
            panic!("expected OrderCancelled, got {:?}", event.kind);
        };
        assert_eq!(response.state.map(|cancelled| cancelled.reason), Ok(None));
    }

    /// The account stream reports a `canceled` frame of an order this client asked to cancel as
    /// `Requested`, through the same set the client's `cancel_order` records into.
    #[test]
    fn the_stream_reads_a_canceled_frame_against_the_clients_cancel_requests() {
        let frame = |id: &str| {
            format!(
                r#"{{"stream":"trade_updates","data":{{"event":"canceled","order":{{"id":"{id}","client_order_id":"c-{id}","symbol":"SPY","qty":"2","filled_qty":"0","side":"buy","type":"limit","limit_price":"100","time_in_force":"day","status":"canceled"}},"timestamp":"2025-04-18T14:31:00Z"}}}}"#
            )
        };
        let cancels = CancelsRequested::default();
        drop(cancels.request("asked".into()));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let dedup = new_dedup_cache();
        let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
        let mut clock = VenueClock::new();
        let mut replaces = ReplaceTracker::default();
        for id in ["asked", "not-asked"] {
            process_ws_text(
                &frame(id),
                &tx,
                &dedup,
                &known,
                &cancels,
                &Amends::default(),
                &mut clock,
                &mut replaces,
                &mut origins_placing(&frame(id)),
            );
        }
        let reasons: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok())
            .map(|event| {
                let AccountEventKind::OrderCancelled(response) = event.kind else {
                    panic!("expected OrderCancelled, got {:?}", event.kind);
                };
                response.state.map(|cancelled| cancelled.reason)
            })
            .collect();
        assert_eq!(reasons, [Ok(Some(EndReason::Requested)), Ok(None)]);
    }

    /// An update for an order whose status is `expired` (and a `canceled` event naming one) ends it
    /// as an `Expired` snapshot with what filled, stating no terms, as a REST read of it reports
    /// it; the fill stays unknown when it does not parse.
    #[test]
    fn an_expired_order_ends_as_an_expired_snapshot() {
        let ended = |event: &str, filled_qty: &'static str| {
            let mut order = make_order_ws("ord-x", "AAPL", "buy", filled_qty);
            order.client_order_id = Some(SmolStr::new("cid-x"));
            order.status = SmolStr::new("expired");
            let update = AlpacaTradeUpdate {
                event: SmolStr::new(event),
                execution_id: None,
                previous_execution_id: None,
                order,
                price: None,
                qty: None,
                timestamp: Some("2025-04-18T20:00:00Z"),
            };
            let event =
                sole_event(convert_trade_update(update)).expect("an expiry produces an event");
            let AccountEventKind::OrderSnapshot(
                rustrade_integration::collection::snapshot::Snapshot(report),
            ) = event.kind
            else {
                panic!("expected an OrderSnapshot, got {:?}", event.kind);
            };
            assert_eq!(report, OrderReport::state_only(report.order.clone()));
            assert_eq!(report.order.key.cid, ClientOrderId::new("cid-x"));
            report.order.state
        };
        let Some(time) = parse_timestamp("2025-04-18T20:00:00Z") else {
            panic!("the timestamp parses");
        };
        let expired =
            |filled| OrderState::expired(Expired::new(OrderId::new("ord-x"), time, filled));

        assert_eq!(ended("expired", "1"), expired(Some(Decimal::ONE)));
        assert_eq!(ended("expired", "0"), expired(Some(Decimal::ZERO)));
        assert_eq!(ended("canceled", "1"), expired(Some(Decimal::ONE)));
        assert_eq!(ended("expired", "not a number"), expired(None));
    }

    /// On paper, Alpaca sent `expired` for a crypto immediate-or-cancel order that filled nothing
    /// while the order said `canceled` (2026-12-10), and a REST read reports it cancelled: so does
    /// the stream.
    #[test]
    fn an_expired_event_for_a_canceled_order_ends_it_cancelled() {
        let mut order = make_order_ws("ord-ioc", "BTC/USD", "buy", "0");
        order.status = SmolStr::new("canceled");
        order.time_in_force = SmolStr::new("ioc");
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("expired"),
            execution_id: None,
            previous_execution_id: None,
            order,
            price: None,
            qty: None,
            timestamp: Some("2025-04-18T14:30:00Z"),
        };
        let (log, guard) = capture_warnings();
        let event = sole_event(convert_trade_update(update)).expect("an end produces an event");
        drop(guard);
        assert!(
            !log.text().contains("neither expired nor canceled"),
            "a canceled status is expected, so not logged: {}",
            log.text()
        );
        let AccountEventKind::OrderCancelled(response) = event.kind else {
            panic!("expected OrderCancelled, got {:?}", event.kind);
        };
        assert!(matches!(
            response.state,
            Ok(Cancelled {
                filled_quantity: Some(filled),
                ..
            }) if filled == Decimal::ZERO
        ));
    }

    /// An expired order whose side or type does not parse still ends, as a cancel with what it
    /// filled, so its end is not lost.
    #[test]
    fn an_unreadable_expired_order_still_ends_as_a_cancel() {
        for (side, order_type) in [("sideways", "limit"), ("buy", "iceberg")] {
            let mut order = make_order_ws("ord-x", "AAPL", side, "1");
            order.order_type = SmolStr::new(order_type);
            order.status = SmolStr::new("expired");
            let update = AlpacaTradeUpdate {
                event: SmolStr::new("expired"),
                execution_id: None,
                previous_execution_id: None,
                order,
                price: None,
                qty: None,
                timestamp: Some("2025-04-18T20:00:00Z"),
            };
            let event = sole_event(convert_trade_update(update)).expect("an end produces an event");
            let AccountEventKind::OrderCancelled(response) = event.kind else {
                panic!(
                    "{side}/{order_type}: expected OrderCancelled, got {:?}",
                    event.kind
                );
            };
            assert_eq!(
                response.key.cid,
                ClientOrderId::new("ord-x"),
                "{side}/{order_type}"
            );
            assert!(
                matches!(
                    response.state,
                    Ok(Cancelled {
                        filled_quantity: Some(filled),
                        ..
                    }) if filled == Decimal::ONE
                ),
                "{side}/{order_type}: {:?}",
                response.state
            );
        }
    }

    /// A `canceled` or `expired` event whose order's status is neither still ends the order, as
    /// a cancel.
    #[test]
    fn an_ended_order_with_another_status_ends_as_a_cancel() {
        for event_name in ["canceled", "expired"] {
            let mut order = make_order_ws("ord-y", "AAPL", "buy", "0");
            order.status = SmolStr::new("pending_cancel");
            let update = AlpacaTradeUpdate {
                event: SmolStr::new(event_name),
                execution_id: None,
                previous_execution_id: None,
                order,
                price: None,
                qty: None,
                timestamp: Some("2025-04-18T20:00:00Z"),
            };
            let (log, guard) = capture_warnings();
            let event = sole_event(convert_trade_update(update)).expect("an end produces an event");
            drop(guard);
            assert!(
                log.text().contains("neither expired nor canceled"),
                "{event_name}: the unexpected status is logged: {}",
                log.text()
            );
            let AccountEventKind::OrderCancelled(response) = event.kind else {
                panic!(
                    "{event_name}: expected OrderCancelled, got {:?}",
                    event.kind
                );
            };
            assert_eq!(
                response.key.cid,
                ClientOrderId::new("ord-y"),
                "{event_name}"
            );
            assert!(
                matches!(
                    response.state,
                    Ok(Cancelled {
                        filled_quantity: Some(filled),
                        ..
                    }) if filled == Decimal::ZERO
                ),
                "{event_name}: {:?}",
                response.state
            );
        }
    }

    /// The state a lookup of the order `id`, found in `status`, reports, read against `cancels`.
    fn looked_up_end(
        id: &str,
        status: &str,
        cancels: &CancelsRequested,
    ) -> Option<InactiveOrderState<AssetNameExchange, InstrumentNameExchange>> {
        let key = OrderKey::new(
            ExchangeId::AlpacaBroker,
            InstrumentNameExchange::new("AAPL"),
            StrategyId::new("strategy"),
            ClientOrderId::new("c"),
        );
        let mut order = make_order_response(id, "AAPL");
        order.status = Some(status.to_string());
        convert_ended_order(&order, &key, cancels).map(|order| order.state)
    }

    /// A lookup of a `canceled` order reads `Requested` for an order this client asked Alpaca to
    /// cancel, and no reason for any other. The order's other ends are read as before, whatever
    /// the set holds: a `replaced` order, an expiry and a fill are not a cancel this client asked
    /// for.
    #[test]
    fn a_looked_up_canceled_order_is_requested_only_if_this_client_asked_to_cancel_it() {
        let cancels = CancelsRequested::default();
        drop(cancels.request("asked".into()));
        let reason = |id: &str, status: &str| match looked_up_end(id, status, &cancels) {
            Some(InactiveOrderState::Cancelled(cancelled)) => Some(("cancelled", cancelled.reason)),
            Some(InactiveOrderState::Expired(expired)) => Some(("expired", expired.reason)),
            Some(InactiveOrderState::FullyFilled(_)) => Some(("filled", None)),
            other => panic!("{status}: {other:?}"),
        };

        assert_eq!(
            reason("asked", "canceled"),
            Some(("cancelled", Some(EndReason::Requested)))
        );
        assert_eq!(reason("another", "canceled"), Some(("cancelled", None)));
        assert_eq!(reason("asked", "replaced"), Some(("cancelled", None)));
        assert_eq!(reason("asked", "expired"), Some(("expired", None)));
        assert_eq!(reason("asked", "filled"), Some(("filled", None)));
        // An order still live has not ended, asked to cancel or not.
        assert!(looked_up_end("asked", "pending_cancel", &cancels).is_none());
    }

    /// An order's placement response cannot follow a cancel request of it, so an order that ended
    /// in it reads without a reason.
    #[test]
    fn a_placement_response_that_ends_the_order_as_canceled_has_no_reason() {
        let mut resp = make_order_response("placed", "AAPL");
        resp.status = Some("canceled".to_string());
        let state = placed_order_state(&resp, &InstrumentNameExchange::new("AAPL"), Decimal::ONE);
        let OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) = state else {
            panic!("expected a cancel, got {state:?}");
        };
        assert_eq!(cancelled.reason, None);
    }

    /// An ended order whose `filled_qty` does not parse reports its fill unknown, not zero; a
    /// filled one filled its whole quantity regardless.
    #[test]
    fn an_ended_order_with_an_unparseable_fill_reports_it_unknown() {
        let key = OrderKey::new(
            ExchangeId::AlpacaBroker,
            InstrumentNameExchange::new("AAPL"),
            StrategyId::new("strategy"),
            ClientOrderId::new("c"),
        );
        let ended = |status: &str| {
            let mut order = make_order_response("o1", "AAPL");
            order.status = Some(status.to_string());
            order.filled_qty = "not a number".to_string();
            convert_ended_order(&order, &key, &CancelsRequested::default()).map(|order| order.state)
        };

        assert!(matches!(
            ended("canceled"),
            Some(InactiveOrderState::Cancelled(Cancelled {
                filled_quantity: None,
                ..
            }))
        ));
        assert!(matches!(
            ended("expired"),
            Some(InactiveOrderState::Expired(Expired {
                filled_quantity: None,
                ..
            }))
        ));
        assert!(matches!(
            ended("filled"),
            Some(InactiveOrderState::FullyFilled(Filled { filled_quantity, .. }))
                if filled_quantity == Decimal::ONE
        ));
    }

    #[test]
    fn test_convert_trade_update_rejected_produces_error() {
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("rejected"),
            execution_id: None,
            previous_execution_id: None,
            order: make_order_ws("ord-4", "SPY", "buy", "0"),
            price: None,
            qty: None,
            timestamp: None,
        };
        let event =
            sole_event(convert_trade_update(update)).expect("rejected should produce an event");
        let AccountEventKind::OrderCancelled(response) = event.kind else {
            panic!("expected OrderCancelled, got {:?}", event.kind);
        };
        assert!(response.state.is_err());
    }

    #[test]
    fn test_convert_open_order_notional_qty_none_is_skipped() {
        // qty=None means this is a notional order (placed by dollar value).
        // Recording it with quantity=0 would corrupt reconciliation, so it must be skipped.
        let order = AlpacaOrderResponse {
            id: "ord-notional".to_string(),
            client_order_id: None,
            symbol: "SPY".to_string(),
            qty: None,
            filled_qty: "0".to_string(),
            filled_avg_price: None,
            status: None,
            side: "buy".to_string(),
            order_type: "market".to_string(),
            time_in_force: "day".to_string(),
            limit_price: None,
            stop_price: None,
            trail_percent: None,
            trail_price: None,
            created_at: "2025-04-18T14:30:00Z".to_string(),
            updated_at: None,
            replaces: None,
            replaced_by: None,
            origin: None,
            broker_reason: None,
            legs: None,
        };
        assert!(convert_open_order(&order).is_none());
    }

    /// A FILL activity is at its `transaction_time`, the venue's; without one it is kept, at this
    /// host's time, and says so.
    #[test]
    fn an_activity_without_a_transaction_time_is_at_this_hosts_time() {
        let activity = |transaction_time: &str| AlpacaActivity {
            id: "act-1".to_string(),
            order_id: "ord-1".to_string(),
            symbol: "SPY".to_string(),
            side: "buy".to_string(),
            price: "150.00".to_string(),
            qty: "1".to_string(),
            transaction_time: transaction_time.to_string(),
            cum_qty: Some("1".to_string()),
        };

        let trade = convert_activity_to_trade(&activity("2025-04-18T14:30:00Z")).unwrap();
        assert_eq!(
            (trade.time_exchange, trade.time_source),
            (
                parse_timestamp("2025-04-18T14:30:00Z").unwrap(),
                TimeSource::Venue
            )
        );
        let before = Timestamp::now();
        let trade = convert_activity_to_trade(&activity("not a time")).unwrap();
        assert_eq!(trade.time_source, TimeSource::Host);
        assert!((before..=Timestamp::now()).contains(&trade.time_exchange));
    }

    #[test]
    fn test_convert_activity_to_trade_bad_price_returns_none() {
        // When price is unparseable, convert_activity_to_trade must return None.
        // recover_fills advances cumulative_qty BEFORE this check so that the dedup
        // key sequence stays aligned with the WS path even when a fill is skipped.
        let activity = AlpacaActivity {
            id: "act-1".to_string(),
            order_id: "ord-1".to_string(),
            symbol: "SPY250418C00450000".to_string(),
            side: "buy".to_string(),
            price: "not-a-number".to_string(),
            qty: "1".to_string(),
            transaction_time: "2025-04-18T14:30:00Z".to_string(),
            cum_qty: Some("1".to_string()),
        };
        assert!(convert_activity_to_trade(&activity).is_none());
    }

    #[test]
    fn test_convert_positions_to_balances_crypto() {
        let positions = vec![
            // The positions list's form: the asset followed by USD.
            AlpacaPosition {
                qty_available: dec!(0.4),
                ..alpaca_position("BTCUSD", "crypto", AlpacaPositionSide::Long, dec!(0.5))
            },
            // The pair form orders use, read too.
            alpaca_position("ETH/USD", "crypto", AlpacaPositionSide::Long, dec!(2.0)),
            // Equity positions should be filtered out
            alpaca_position("AAPL", "us_equity", AlpacaPositionSide::Long, dec!(10)),
        ];

        // All crypto assets
        let balances = convert_positions_to_balances(&positions, &[], Timestamp::now());
        assert_eq!(balances.len(), 2, "only crypto positions returned");
        assert_eq!(balances[0].asset.name().as_str(), "BTC");
        assert_eq!(balances[1].asset.name().as_str(), "ETH");
        // total = qty (0.5 BTC), free = qty_available (0.4 BTC)
        assert_eq!(balances[0].balance.total, dec!(0.5));
        assert_eq!(balances[0].balance.free, dec!(0.4));

        // Filter to BTC only: matches the `BTCUSD` position
        let btc_only = vec![AssetNameExchange::new("btc")];
        let balances = convert_positions_to_balances(&positions, &btc_only, Timestamp::now());
        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].asset.name().as_str(), "BTC");
    }

    /// A requested name and Alpaca's symbol match whichever of them is in another case. With
    /// nothing requested, every symbol is taken.
    #[test]
    fn requested_symbols_match_ignoring_either_sides_case() {
        let requested = [InstrumentNameExchange::new("spy")];
        let symbols = RequestedSymbols::new(&requested);
        assert!(symbols.admits("Spy"));
        assert!(symbols.admits("SPY"));
        assert!(!symbols.admits("QQQ"));
        assert!(RequestedSymbols::new(&[]).admits("spy"));
    }

    #[test]
    fn test_crypto_position_asset() {
        assert_eq!(crypto_position_asset("BTCUSD"), "BTC");
        assert_eq!(
            crypto_position_asset("btcusd"),
            "btc",
            "suffix matched ignoring case"
        );
        assert_eq!(
            crypto_position_asset("USDTUSD"),
            "USDT",
            "only one USD is stripped"
        );
        assert_eq!(crypto_position_asset("BTC/USD"), "BTC");
        assert_eq!(crypto_position_asset("BTC/USDT"), "BTC");
        assert_eq!(crypto_position_asset("€USD"), "€");
        // Neither form, or an empty asset: used whole rather than dropped.
        assert_eq!(crypto_position_asset("USD"), "USD");
        assert_eq!(crypto_position_asset("/USD"), "/USD");
        assert_eq!(crypto_position_asset("BTCUSDT"), "BTCUSDT");
        assert_eq!(
            crypto_position_asset("BTC€é"),
            "BTC€é",
            "no char boundary at the suffix"
        );
        assert_eq!(crypto_position_asset(""), "");
    }

    /// A position as `/v2/positions` reports it, with `qty_available` equal to `qty`.
    fn alpaca_position(
        symbol: &str,
        asset_class: &str,
        side: AlpacaPositionSide,
        qty: Decimal,
    ) -> AlpacaPosition {
        AlpacaPosition {
            symbol: symbol.into(),
            asset_class: asset_class.into(),
            side,
            qty,
            qty_available: qty,
            avg_entry_price: Some(dec!(100)),
            unrealized_pl: Some(dec!(0)),
        }
    }

    #[test]
    fn test_convert_positions_sign_comes_from_side_not_qty() {
        let now = Timestamp::now();
        let positions = vec![
            alpaca_position("AAPL", "us_equity", AlpacaPositionSide::Long, dec!(10)),
            alpaca_position("TSLA", "us_equity", AlpacaPositionSide::Short, dec!(-3)),
            // Short with an unsigned qty still reads as short.
            alpaca_position("MSFT", "us_equity", AlpacaPositionSide::Short, dec!(4)),
        ];

        let converted = convert_positions(&positions, now).unwrap();
        let quantities: Vec<_> = converted.iter().map(|(s, p)| (*s, p.quantity)).collect();
        assert_eq!(
            quantities,
            vec![("AAPL", dec!(10)), ("TSLA", dec!(-3)), ("MSFT", dec!(-4))]
        );
        assert!(converted.iter().all(|(_, p)| p.time_exchange == now));
    }

    #[test]
    fn test_convert_positions_leaves_out_crypto_and_flat() {
        let positions = vec![
            alpaca_position("BTC/USD", "crypto", AlpacaPositionSide::Long, dec!(0.5)),
            alpaca_position("AAPL", "us_equity", AlpacaPositionSide::Long, dec!(0)),
            alpaca_position("SPY", "us_equity", AlpacaPositionSide::Long, dec!(1)),
        ];

        let converted = convert_positions(&positions, Timestamp::now()).unwrap();
        let symbols: Vec<_> = converted.iter().map(|(s, _)| *s).collect();
        assert_eq!(symbols, vec!["SPY"]);
    }

    #[test]
    fn test_alpaca_position_decodes_equity_option_and_fractional() {
        let positions: Vec<AlpacaPosition> = serde_json::from_value(serde_json::json!([
            {
                "asset_id": "00000000-0000-0000-0000-000000000001",
                "symbol": "XYZ",
                "exchange": "NASDAQ",
                "asset_class": "us_equity",
                "qty": "-7",
                "qty_available": "-7",
                "side": "short",
                "avg_entry_price": "50.25",
                "market_value": "-351.75",
                "unrealized_pl": "0",
            },
            {
                "symbol": "XYZ271217C00055000",
                "asset_class": "us_option",
                "qty": "2",
                "qty_available": "2",
                "side": "long",
                "avg_entry_price": "1.35",
                "unrealized_pl": "-20",
            },
            {
                "symbol": "ABC",
                "asset_class": "us_equity",
                "qty": "0.125",
                "qty_available": "0.125",
                "side": "long",
                "avg_entry_price": "80",
                "unrealized_pl": null,
            },
        ]))
        .unwrap();

        let converted = convert_positions(&positions, Timestamp::now()).unwrap();
        let [
            (short_sym, short),
            (option_sym, option),
            (fraction_sym, fraction),
        ] = converted.as_slice()
        else {
            panic!("expected three positions, got {converted:?}");
        };

        assert_eq!(*short_sym, "XYZ");
        assert_eq!(short.quantity, dec!(-7));
        assert_eq!(short.entry_price, Some(dec!(50.25)));
        assert!(short.is_short());

        assert_eq!(*option_sym, "XYZ271217C00055000");
        assert_eq!(option.quantity, dec!(2));
        assert_eq!(option.entry_price, Some(dec!(1.35)), "per-share premium");
        assert_eq!(option.unrealized_pnl, Some(dec!(-20)));

        assert_eq!(*fraction_sym, "ABC");
        assert_eq!(fraction.quantity, dec!(0.125));
        assert_eq!(fraction.unrealized_pnl, None);

        for (_, p) in &converted {
            assert_eq!(p.margin_used, None);
            assert_eq!(p.liquidation_price, None);
            assert_eq!(p.leverage, None);
        }
    }

    /// An unknown or missing side decodes, so the crypto balances in the same response survive,
    /// but a position that needs a direction fails rather than guessing one or reading as flat.
    #[test]
    fn test_alpaca_position_unknown_side_fails_only_where_a_direction_is_needed() {
        let positions: Vec<AlpacaPosition> = serde_json::from_value(serde_json::json!([
            {
                "symbol": "BTC/USD",
                "asset_class": "crypto",
                "qty": "0.5",
                "qty_available": "0.5",
            },
            {
                "symbol": "XYZ",
                "asset_class": "us_equity",
                "qty": "1",
                "qty_available": "1",
                "side": "sideways",
            },
        ]))
        .unwrap();
        assert_eq!(positions[0].side, AlpacaPositionSide::Unknown);
        assert_eq!(positions[1].side, AlpacaPositionSide::Unknown);

        let balances = convert_positions_to_balances(&positions, &[], Timestamp::now());
        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].balance.total, dec!(0.5));

        let result = convert_positions(&positions, Timestamp::now());
        assert!(
            matches!(&result, Err(UnindexedClientError::Internal(msg)) if msg.contains("XYZ")),
            "an unknown side must not guess a direction: {result:?}"
        );
    }

    /// `updated_at` orders an order's states; `created_at` is constant across all of them.
    #[test]
    fn order_state_time_prefers_updated_at() {
        let mut resp = make_order_response("ord-1", "SPY");
        resp.created_at = "2025-04-18T14:30:00Z".to_string();
        resp.updated_at = Some("2025-04-18T15:45:00Z".to_string());
        assert_eq!(
            order_state_time(&resp),
            (
                parse_timestamp("2025-04-18T15:45:00Z").unwrap(),
                TimeSource::Venue
            ),
            "updated_at must win over created_at"
        );

        // Alpaca's schema makes updated_at nullable, so creation time is the fallback.
        resp.updated_at = None;
        assert_eq!(
            order_state_time(&resp),
            (
                parse_timestamp("2025-04-18T14:30:00Z").unwrap(),
                TimeSource::Venue
            ),
            "absent updated_at falls back to created_at"
        );

        // An unparseable updated_at must not silently become `now`, which would order this state
        // ahead of every later one.
        resp.updated_at = Some("not-a-timestamp".to_string());
        assert_eq!(
            order_state_time(&resp),
            (
                parse_timestamp("2025-04-18T14:30:00Z").unwrap(),
                TimeSource::Venue
            ),
            "unparseable updated_at falls back to created_at"
        );

        // With neither, the state is stamped with this host's clock, and says so.
        resp.created_at = "not-a-timestamp".to_string();
        let before = Timestamp::now();
        let (time, source) = order_state_time(&resp);
        assert_eq!(source, TimeSource::Host);
        assert!(time >= before);
    }

    /// A listed order states every term it reads unless its time is this host's: `created_at`
    /// serves as well as `updated_at`, since Alpaca never changes an order's terms in place. A
    /// kind without a limit states that it has none; an unreadable limit price is not stated.
    #[test]
    fn a_listed_order_states_its_terms_unless_its_time_is_the_hosts() {
        let reported = |resp: AlpacaOrderResponse| {
            let snapshots = build_instrument_snapshots(vec![resp], Vec::new(), &[]);
            let [snapshot] = snapshots.as_slice() else {
                panic!("expected one snapshot, got {snapshots:?}")
            };
            let [order] = snapshot.orders.as_slice() else {
                panic!("expected one order, got {:?}", snapshot.orders)
            };
            order.reported
        };
        let mut resp = make_order_response("ord-1", "SPY");
        resp.updated_at = Some("2025-04-18T15:45:00Z".to_string());
        assert_eq!(reported(resp), ReportedTerms::ALL);

        let resp = make_order_response("ord-1", "SPY");
        assert_eq!(reported(resp), ReportedTerms::ALL, "on created_at");

        let mut resp = make_order_response("ord-1", "SPY");
        resp.created_at = "not-a-timestamp".to_string();
        assert_eq!(reported(resp), ReportedTerms::NONE, "on this host's clock");

        let mut resp = make_order_response("ord-1", "SPY");
        resp.order_type = "market".to_string();
        resp.limit_price = None;
        assert_eq!(reported(resp), ReportedTerms::ALL, "a market order");

        let mut resp = make_order_response("ord-1", "SPY");
        resp.order_type = "market".to_string();
        let snapshots = build_instrument_snapshots(vec![resp], Vec::new(), &[]);
        let order = &snapshots[0].orders[0];
        assert_eq!(
            order.order.price, None,
            "a market order holds no limit price"
        );
        assert_eq!(order.reported, ReportedTerms::ALL);

        let mut resp = make_order_response("ord-1", "SPY");
        resp.limit_price = Some("garbled".to_string());
        assert_eq!(reported(resp), ReportedTerms::ALL.with_price(false));

        let mut resp = make_order_response("ord-1", "SPY");
        resp.time_in_force = "gtd".to_string();
        assert_eq!(
            reported(resp),
            ReportedTerms::ALL.with_time_in_force(false),
            "an unknown time in force is not stated"
        );
    }

    /// A stream order snapshot states every term its payload carries when the event's time is
    /// Alpaca's, its order's `updated_at` included, and none on this host's clock. An unreadable
    /// limit price is not stated, and a market order holds none.
    #[test]
    fn a_stream_snapshot_states_its_terms_unless_its_time_is_the_hosts() {
        let snapshot = |timestamp: Option<&'static str>,
                        updated_at: Option<&'static str>,
                        edit: fn(&mut AlpacaOrderWs<'static>)| {
            let mut order = make_order_ws("ord-1", "AAPL", "buy", "0");
            order.status = SmolStr::new("new");
            order.updated_at = updated_at;
            edit(&mut order);
            let update = AlpacaTradeUpdate {
                event: SmolStr::new("new"),
                execution_id: None,
                previous_execution_id: None,
                order,
                price: None,
                qty: None,
                timestamp,
            };
            let event = sole_event(convert_trade_update(update)).expect("a snapshot");
            let AccountEventKind::OrderSnapshot(snapshot) = event.kind else {
                panic!("expected OrderSnapshot, got {:?}", event.kind)
            };
            snapshot.0
        };
        let reported = |timestamp, updated_at| snapshot(timestamp, updated_at, |_| {}).reported;
        assert_eq!(
            reported(Some("2025-04-18T14:30:00Z"), None),
            ReportedTerms::ALL
        );
        assert_eq!(
            reported(None, Some("2025-04-18T14:30:00Z")),
            ReportedTerms::ALL,
            "on the order's updated_at"
        );
        assert_eq!(reported(None, None), ReportedTerms::NONE);

        let garbled = snapshot(Some("2025-04-18T14:30:00Z"), None, |order| {
            order.limit_price = Some("garbled");
        });
        assert_eq!(garbled.reported, ReportedTerms::ALL.with_price(false));

        let market = snapshot(Some("2025-04-18T14:30:00Z"), None, |order| {
            order.order_type = SmolStr::new("market");
        });
        assert_eq!(
            market.order.price, None,
            "a market order holds no limit price"
        );
        assert_eq!(market.reported, ReportedTerms::ALL);
    }

    /// A placement response without a status reads from what filled, as one with a live status
    /// does.
    #[test]
    fn a_placement_response_without_a_status_reads_from_what_filled() {
        let instrument = InstrumentNameExchange::new("SPY");
        let mut resp = make_order_response("ord-1", "SPY");
        resp.filled_qty = "0.4".to_string();
        let OrderState::Active(ActiveOrderState::Open(open)) =
            placed_order_state(&resp, &instrument, Decimal::ONE)
        else {
            panic!("expected Open");
        };
        assert_eq!(open.filled_quantity, Decimal::new(4, 1));

        resp.filled_qty = "1".to_string();
        resp.filled_avg_price = Some("100.5".to_string());
        let state = placed_order_state(&resp, &instrument, Decimal::ONE);
        let OrderState::Inactive(InactiveOrderState::FullyFilled(filled)) = state else {
            panic!("expected FullyFilled, got {state:?}");
        };
        assert_eq!(filled.filled_quantity, Decimal::ONE);
        assert_eq!(filled.avg_price, Some(Decimal::new(1005, 1)));
    }

    fn make_order_response(id: &str, symbol: &str) -> AlpacaOrderResponse {
        AlpacaOrderResponse {
            id: id.to_string(),
            client_order_id: None,
            symbol: symbol.to_string(),
            qty: Some("1".to_string()),
            filled_qty: "0".to_string(),
            filled_avg_price: None,
            status: None,
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            time_in_force: "day".to_string(),
            limit_price: Some("100.00".to_string()),
            stop_price: None,
            trail_percent: None,
            trail_price: None,
            created_at: "2025-04-18T14:30:00Z".to_string(),
            updated_at: None,
            replaces: None,
            replaced_by: None,
            origin: None,
            broker_reason: None,
            legs: None,
        }
    }

    #[test]
    fn test_build_instrument_snapshots_empty_instruments_returns_only_with_orders() {
        let orders = vec![
            make_order_response("o1", "AAPL"),
            make_order_response("o2", "SPY"),
        ];
        let snapshots = build_instrument_snapshots(orders, Vec::new(), &[]);
        assert_eq!(snapshots.len(), 2);
        let symbols: Vec<&str> = snapshots
            .iter()
            .map(|s| s.instrument.name().as_str())
            .collect();
        assert!(symbols.contains(&"AAPL"));
        assert!(symbols.contains(&"SPY"));
    }

    #[test]
    fn test_build_instrument_snapshots_requested_instrument_no_orders_gets_empty_snapshot() {
        // When instruments list is provided, every requested instrument must appear
        // even if it has no open orders — callers depend on this for reconciliation.
        let orders = vec![make_order_response("o1", "AAPL")];
        let instruments = vec![
            InstrumentNameExchange::new("AAPL"),
            InstrumentNameExchange::new("SPY"),
        ];
        let snapshots = build_instrument_snapshots(orders, Vec::new(), &instruments);
        assert_eq!(snapshots.len(), 2);
        let spy = snapshots
            .iter()
            .find(|s| s.instrument.name().as_str() == "SPY")
            .expect("SPY snapshot must be present even with no orders");
        assert!(spy.orders.is_empty());
    }

    /// A notional order: placed by dollar value, so Alpaca reports no `qty`.
    fn make_notional_order_response(id: &str, symbol: &str) -> AlpacaOrderResponse {
        AlpacaOrderResponse {
            qty: None,
            ..make_order_response(id, symbol)
        }
    }

    fn snapshot_for<'a>(
        snapshots: &'a [InstrumentAccountSnapshot<
            ExchangeId,
            AssetNameExchange,
            InstrumentNameExchange,
        >],
        symbol: &str,
    ) -> &'a InstrumentAccountSnapshot<ExchangeId, AssetNameExchange, InstrumentNameExchange> {
        snapshots
            .iter()
            .find(|snapshot| snapshot.instrument.name().as_str() == symbol)
            .unwrap_or_else(|| panic!("no snapshot for {symbol}"))
    }

    /// Every open order converted, so each list is every order open on the venue, including a
    /// requested instrument with none: that entry is what lets the engine see an order that ended
    /// while the stream was down is gone.
    #[test]
    fn test_build_instrument_snapshots_declares_complete_lists_complete() {
        let instruments = [
            InstrumentNameExchange::new("AAPL"),
            InstrumentNameExchange::new("SPY"),
        ];
        for requested in [&instruments[..], &[]] {
            let orders = vec![make_order_response("o1", "AAPL")];
            let snapshots = build_instrument_snapshots(orders, Vec::new(), requested);
            assert!(!snapshots.is_empty());
            assert!(snapshots.iter().all(|snapshot| snapshot.orders_complete));
        }
    }

    /// A notional order cannot be represented, so its instrument's list is not every open order
    /// and must not say so: the engine would retire that order as absent. Other instruments are
    /// unaffected.
    #[test]
    fn test_build_instrument_snapshots_notional_order_leaves_only_its_instrument_incomplete() {
        let orders = vec![
            make_order_response("o1", "AAPL"),
            make_order_response("o2", "SPY"),
            make_notional_order_response("o3", "SPY"),
        ];
        let instruments = [
            InstrumentNameExchange::new("AAPL"),
            InstrumentNameExchange::new("SPY"),
        ];
        let snapshots = build_instrument_snapshots(orders, Vec::new(), &instruments);

        assert!(snapshot_for(&snapshots, "AAPL").orders_complete);
        let spy = snapshot_for(&snapshots, "SPY");
        assert!(!spy.orders_complete);
        assert_eq!(spy.orders.len(), 1);
    }

    /// Unfiltered, an instrument whose only open order cannot be represented still gets an entry,
    /// one that says its list is not complete.
    #[test]
    fn test_build_instrument_snapshots_unfiltered_lists_an_instrument_with_only_a_notional_order() {
        let orders = vec![make_notional_order_response("o1", "SPY")];
        let snapshots = build_instrument_snapshots(orders, Vec::new(), &[]);

        let spy = snapshot_for(&snapshots, "SPY");
        assert!(!spy.orders_complete);
        assert!(spy.orders.is_empty());
    }

    #[test]
    fn test_build_instrument_snapshots_non_requested_instrument_excluded() {
        // An instrument with open orders that is NOT in the requested list must
        // not appear in the output when the instruments list is non-empty.
        let orders = vec![
            make_order_response("o1", "AAPL"),
            make_order_response("o2", "MSFT"), // not requested
        ];
        let instruments = vec![InstrumentNameExchange::new("AAPL")];
        let snapshots = build_instrument_snapshots(orders, Vec::new(), &instruments);
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].instrument.name().as_str(), "AAPL");
    }

    fn position(quantity: Decimal) -> Position {
        Position::new(
            quantity,
            Some(dec!(100)),
            None,
            None,
            None,
            None,
            None,
            Timestamp::now(),
        )
    }

    #[test]
    fn test_build_instrument_snapshots_unfiltered_lists_positions_without_orders() {
        let orders = vec![
            make_order_response("o1", "AAPL"),
            make_order_response("o2", "MSFT"),
            make_order_response("o3", "BTC/USD"),
        ];
        let positions = vec![("AAPL", position(dec!(5))), ("TSLA", position(dec!(-2)))];

        let snapshots = build_instrument_snapshots(orders, positions, &[]);
        let listed: Vec<_> = snapshots
            .iter()
            .map(|s| {
                (
                    s.instrument.name().as_str(),
                    s.orders.len(),
                    s.position.quantity(),
                )
            })
            .collect();
        // An equity with an order but no position is flat; crypto is never a position.
        assert_eq!(
            listed,
            vec![
                ("AAPL", 1, Some(dec!(5))),
                ("MSFT", 1, Some(Decimal::ZERO)),
                ("BTC/USD", 1, None),
                ("TSLA", 0, Some(dec!(-2)))
            ]
        );
        assert!(snapshots.iter().all(|s| s.orders_complete));
    }

    #[test]
    fn test_build_instrument_snapshots_filtered_attaches_only_requested_positions() {
        let positions = vec![("AAPL", position(dec!(5))), ("TSLA", position(dec!(-2)))];
        let instruments = vec![
            InstrumentNameExchange::new("tsla"),
            InstrumentNameExchange::new("MSFT"),
            InstrumentNameExchange::new("BTC/USD"),
            InstrumentNameExchange::new("TSLA"),
        ];

        let snapshots = build_instrument_snapshots(Vec::new(), positions, &instruments);
        let listed: Vec<_> = snapshots
            .iter()
            .map(|s| (s.instrument.name().as_str(), s.position.quantity()))
            .collect();
        // A requested equity with no position is reported flat, and one requested in another case
        // still finds its position; crypto is never a position. A second name for a symbol
        // already claimed is unknown, not flat.
        assert_eq!(
            listed,
            vec![
                ("tsla", Some(dec!(-2))),
                ("MSFT", Some(Decimal::ZERO)),
                ("BTC/USD", None),
                ("TSLA", None)
            ]
        );
        assert!(!snapshots[3].orders_complete);
    }

    #[test]
    fn build_instrument_snapshots_lists_a_repeated_name_once() {
        let orders = vec![make_order_response("o1", "AAPL")];
        let positions = vec![("AAPL", position(dec!(5)))];
        let instruments = vec![
            InstrumentNameExchange::new("AAPL"),
            InstrumentNameExchange::new("MSFT"),
            InstrumentNameExchange::new("AAPL"),
        ];

        let snapshots = build_instrument_snapshots(orders, positions, &instruments);
        let listed: Vec<_> = snapshots
            .iter()
            .map(|s| {
                (
                    s.instrument.name().as_str(),
                    s.orders.len(),
                    s.position.quantity(),
                )
            })
            .collect();
        // One entry for the name asked twice, where first asked, with its orders and position,
        // rather than a second entry claiming nothing is known about it.
        assert_eq!(
            listed,
            vec![("AAPL", 1, Some(dec!(5))), ("MSFT", 0, Some(Decimal::ZERO))]
        );
        assert!(snapshots.iter().all(|s| s.orders_complete));
    }

    fn epoch(secs: i64) -> Timestamp {
        Timestamp::new(1_800_000_000 + secs, 0).unwrap()
    }

    /// Fill recovery is placed on Alpaca's clock once the stream has seen a time it stamped, so a
    /// host clock ahead of Alpaca's beyond the lookback still reads the fills Alpaca stamped
    /// during the outage.
    #[test]
    fn fill_recovery_from_a_host_clock_ahead_starts_at_alpacas_time() {
        let base = tokio::time::Instant::now();
        let mut clock = VenueClock::new();
        clock.observe(epoch(0), base);
        // The last message arrived as Alpaca's clock read 0 s; the host reads 60 s ahead.
        let last = HostMoment::new(epoch(60), base);

        assert_eq!(
            fill_recovery_start(&clock, last),
            epoch(0) - SignedDuration::from_millis(SIGNAL_RECOVERY_LOOKBACK_MS)
        );
    }

    /// Before the stream has seen a time Alpaca stamped, the read starts further back by the skew
    /// allowed for.
    #[test]
    fn fill_recovery_with_no_sample_allows_for_the_unsampled_skew() {
        let last = HostMoment::new(epoch(60), tokio::time::Instant::now());

        assert_eq!(
            fill_recovery_start(&VenueClock::new(), last),
            epoch(30) - SignedDuration::from_millis(SIGNAL_RECOVERY_LOOKBACK_MS)
        );
        assert_eq!(UNSAMPLED_CLOCK_SKEW, SignedDuration::from_secs(30));
    }

    /// Any `trade_updates` event samples the stream's clock with the time Alpaca stamped on it:
    /// its `timestamp`, else its order's `updated_at`. An order's event counts as a fill's does.
    #[test]
    fn a_trade_update_samples_the_streams_clock() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
        let frame = |stamps: &str| {
            format!(
                r#"{{"stream":"trade_updates","data":{{"event":"new",{stamps}"order":{{"id":"id-a","client_order_id":"a","symbol":"SPY","qty":"2","filled_qty":"0","side":"buy","type":"limit","time_in_force":"gtc","limit_price":"100","status":"new"{order_stamp}}}}}}}"#,
                order_stamp = if stamps.is_empty() {
                    r#","updated_at":"2027-01-15T08:00:05Z""#
                } else {
                    ""
                },
            )
        };
        let stamped = |frame: &str| {
            let mut clock = VenueClock::new();
            let before = tokio::time::Instant::now();
            process_ws_text(
                frame,
                &tx,
                &new_dedup_cache(),
                &known,
                &CancelsRequested::default(),
                &Amends::default(),
                &mut clock,
                &mut ReplaceTracker::default(),
                &mut origins_placing(frame),
            );
            clock.earliest_at(before)
        };
        let utc = |s: &str| s.parse::<Timestamp>().unwrap();

        let by_timestamp = stamped(&frame(r#""timestamp":"2027-01-15T08:00:00Z","#)).unwrap();
        assert!(
            by_timestamp <= utc("2027-01-15T08:00:00Z"),
            "{by_timestamp}"
        );
        assert!(by_timestamp > utc("2027-01-15T07:59:59Z"), "{by_timestamp}");
        let by_updated_at = stamped(&frame("")).unwrap();
        assert!(
            by_updated_at <= utc("2027-01-15T08:00:05Z"),
            "{by_updated_at}"
        );
        assert!(
            by_updated_at > utc("2027-01-15T08:00:04Z"),
            "{by_updated_at}"
        );
    }

    /// Verifies that the dedup key synthesised by `recover_fills` (REST path) matches
    /// the key produced by `convert_trade_update` (WS path) for the same partial fills.
    ///
    /// This is the critical invariant for cross-source dedup after a reconnect:
    /// both paths must produce `"{order_id}:{cumulative_filled_qty}"` for the same fill.
    #[test]
    fn test_recover_fills_dedup_key_matches_ws_path() {
        let order_id = "ord-1";

        // WS path: Alpaca sends cumulative filled_qty with each event.
        // Two partial fills of 1 lot each → filled_qty "1" then "2".
        let ws_keys: Vec<SmolStr> = ["1", "2"]
            .iter()
            .map(|filled_qty| {
                early_dedup_key(&AlpacaTradeUpdate {
                    event: SmolStr::new("partial_fill"),
                    execution_id: None,
                    previous_execution_id: None,
                    order: make_order_ws(order_id, "SPY", "buy", filled_qty),
                    price: Some("150.00"),
                    qty: Some("1"),
                    timestamp: None,
                })
            })
            .collect();

        // REST path: recover_fills accumulates cumulative qty from per-execution activities.
        // Two activities with exec qty "1" each → cumulative 1 then 2.
        let mut cumulative = Decimal::ZERO;
        let rest_keys: Vec<SmolStr> = ["1", "1"]
            .iter()
            .map(|exec_qty| {
                cumulative += Decimal::from_str(exec_qty).unwrap();
                fill_dedup_key(order_id, cumulative)
            })
            .collect();

        assert_eq!(
            ws_keys, rest_keys,
            "REST recovery dedup keys must match WS path keys for cross-source dedup to work"
        );
        assert_eq!(ws_keys[0].as_str(), "ord-1:1");
        assert_eq!(ws_keys[1].as_str(), "ord-1:2");
    }

    /// Verifies that `early_dedup_key` produces the same key as the full event path.
    ///
    /// A fill without an `execution_id` falls back to its dedup key for its `TradeId`, the key the
    /// early dedup check reads from the raw WS fields before the event is built.
    #[test]
    fn a_ws_fill_without_an_execution_id_is_identified_by_its_dedup_key() {
        let update = AlpacaTradeUpdate {
            event: SmolStr::new("fill"),
            execution_id: None,
            previous_execution_id: None,
            order: make_order_ws("ord-abc", "SPY", "buy", "5"),
            price: Some("150.00"),
            qty: Some("5"),
            timestamp: None,
        };

        // Early path: extract key before full event construction
        let early_key = early_dedup_key(&update);

        // A fill frame also carries the order snapshot; the execution is always the first slot.
        let [event, _snapshot] = convert_trade_update(update);
        let Some(UnindexedAccountEvent {
            kind: AccountEventKind::Trade(trade),
            ..
        }) = event
        else {
            panic!("fill should produce an execution");
        };

        assert_eq!(
            trade.id.0.as_str(),
            early_key.as_str(),
            "without an execution_id the TradeId is the dedup key"
        );
        assert_eq!(early_key.as_str(), "ord-abc:5");
    }

    /// Verifies that `early_dedup_key` correctly normalizes decimal strings.
    ///
    /// Alpaca may send "1.00" or "1" for the same fill. Both must produce the same
    /// dedup key to avoid false negatives in duplicate detection.
    #[test]
    fn early_dedup_key_normalizes_decimal_strings() {
        // Test with trailing zeros: "1.00" should normalize to "1"
        let update1 = AlpacaTradeUpdate {
            event: SmolStr::new("fill"),
            execution_id: None,
            previous_execution_id: None,
            order: AlpacaOrderWs {
                id: SmolStr::new("ord-x"),
                client_order_id: Some(SmolStr::new("cid")),
                symbol: SmolStr::new("AAPL"),
                qty: Some("10"),
                filled_qty: Some("1.00"),
                side: SmolStr::new("buy"),
                order_type: SmolStr::new("market"),
                time_in_force: SmolStr::new("day"),
                limit_price: None,
                stop_price: None,
                trail_percent: None,
                trail_price: None,
                status: SmolStr::new("filled"),
                updated_at: None,
                replaces: None,
                replaced_by: None,
            },
            price: Some("100.00"),
            qty: Some("10"),
            timestamp: None,
        };
        assert_eq!(early_dedup_key(&update1).as_str(), "ord-x:1");

        // Test already normalized: "1" stays "1"
        let update2 = AlpacaTradeUpdate {
            event: SmolStr::new("fill"),
            execution_id: None,
            previous_execution_id: None,
            order: AlpacaOrderWs {
                id: SmolStr::new("ord-x"),
                client_order_id: Some(SmolStr::new("cid")),
                symbol: SmolStr::new("AAPL"),
                qty: Some("10"),
                filled_qty: Some("1"),
                side: SmolStr::new("buy"),
                order_type: SmolStr::new("market"),
                time_in_force: SmolStr::new("day"),
                limit_price: None,
                stop_price: None,
                trail_percent: None,
                trail_price: None,
                status: SmolStr::new("filled"),
                updated_at: None,
                replaces: None,
                replaced_by: None,
            },
            price: Some("100.00"),
            qty: Some("10"),
            timestamp: None,
        };
        assert_eq!(early_dedup_key(&update2).as_str(), "ord-x:1");

        // Test single trailing zero: "1.0" normalizes to "1"
        let update3 = AlpacaTradeUpdate {
            event: SmolStr::new("fill"),
            execution_id: None,
            previous_execution_id: None,
            order: AlpacaOrderWs {
                id: SmolStr::new("ord-x"),
                client_order_id: Some(SmolStr::new("cid")),
                symbol: SmolStr::new("AAPL"),
                qty: Some("10"),
                filled_qty: Some("1.0"),
                side: SmolStr::new("buy"),
                order_type: SmolStr::new("market"),
                time_in_force: SmolStr::new("day"),
                limit_price: None,
                stop_price: None,
                trail_percent: None,
                trail_price: None,
                status: SmolStr::new("filled"),
                updated_at: None,
                replaces: None,
                replaced_by: None,
            },
            price: Some("100.00"),
            qty: Some("10"),
            timestamp: None,
        };
        assert_eq!(early_dedup_key(&update3).as_str(), "ord-x:1");
    }

    /// An unparseable message is logged as an excerpt cut on a character, and skipped without a
    /// panic: both the non-JSON frame (`trace!`) and the `trade_updates` payload that fails to
    /// deserialize (`warn!`). Each is longer than the excerpt, with a two-byte character across
    /// byte 200, where a byte cut would panic. The subscriber enables both levels, because tracing
    /// does not evaluate a disabled event's fields.
    #[test]
    fn process_ws_text_logs_an_unparseable_message_cut_inside_a_character() {
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(std::io::sink)
            .finish();

        let not_json = format!("{}{}", "x".repeat(199), "é".repeat(10));
        let data_prefix = r#"{"pad":""#;
        let pad = "a".repeat(199 - data_prefix.len());
        let accents = "é".repeat(10);
        let bad_payload =
            format!(r#"{{"stream":"trade_updates","data":{data_prefix}{pad}{accents}"}}}}"#);

        let (tx, mut rx) = mpsc::unbounded_channel();
        let dedup = new_dedup_cache();
        let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
        tracing::subscriber::with_default(subscriber, || {
            for frame in [&not_json, &bad_payload] {
                process_ws_text(
                    frame,
                    &tx,
                    &dedup,
                    &known,
                    &CancelsRequested::default(),
                    &Amends::default(),
                    &mut VenueClock::new(),
                    &mut ReplaceTracker::default(),
                    &mut origins_placing(frame),
                );
            }
        });
        assert!(rx.try_recv().is_err(), "neither message reports an event");
    }

    /// Regression guard for HIGH-2: a `rejected` event without `filled_qty` in the JSON
    /// previously caused the entire AlpacaTradeUpdate to fail deserialization, silently
    /// dropping the event. After the fix, `filled_qty` is Option and defaults to None
    /// (unwrapped to "0" at use-sites), so the event reaches the `rejected` branch.
    #[test]
    fn process_ws_text_rejected_event_without_filled_qty_is_not_dropped() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let dedup = new_dedup_cache();

        // Minimal rejected-event JSON — no `filled_qty` field in the order object.
        let json = r#"{"stream":"trade_updates","data":{"event":"rejected","order":{"id":"test-rej-id","client_order_id":"test-cid","symbol":"AAPL","qty":"10","side":"buy","type":"limit","time_in_force":"day","limit_price":"100.00","status":"rejected"}}}"#;

        let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
        process_ws_text(
            json,
            &tx,
            &dedup,
            &known,
            &CancelsRequested::default(),
            &Amends::default(),
            &mut VenueClock::new(),
            &mut ReplaceTracker::default(),
            &mut origins_placing(json),
        );

        // The event must NOT be silently dropped — an OrderCancelled must be emitted.
        let event = rx.try_recv()
            .expect("rejected event without filled_qty must produce an AccountEvent, not be silently dropped");
        assert!(
            matches!(event.kind, AccountEventKind::OrderCancelled(_)),
            "rejected event must map to OrderCancelled, got: {:?}",
            event.kind
        );
    }

    /// A `trade_updates` fill frame as Alpaca sends it: its `execution_id` is the trade's id. One
    /// that is null, empty or absent falls back to the dedup key.
    #[test]
    fn process_ws_text_identifies_a_fill_by_its_execution_id() {
        let frame = |execution_id: &str| {
            format!(
                r#"{{"stream":"trade_updates","data":{{"event":"fill",{execution_id}"order":{{"id":"ord-1","client_order_id":"cid-1","symbol":"SPY","qty":"2","filled_qty":"2","side":"buy","type":"market","time_in_force":"day","status":"filled"}},"price":"100.00","qty":"2","timestamp":"2025-04-18T14:30:00Z"}}}}"#
            )
        };
        let cases = [
            (
                r#""execution_id":"524b1902-817e-446c-825b-a9fcfebbc17e","#,
                "524b1902-817e-446c-825b-a9fcfebbc17e",
            ),
            (r#""execution_id":null,"#, "ord-1:2"),
            (r#""execution_id":"","#, "ord-1:2"),
            ("", "ord-1:2"),
        ];
        for (field, expected) in cases {
            let (tx, mut rx) = mpsc::unbounded_channel();
            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            process_ws_text(
                &frame(field),
                &tx,
                &new_dedup_cache(),
                &known,
                &CancelsRequested::default(),
                &Amends::default(),
                &mut VenueClock::new(),
                &mut ReplaceTracker::default(),
                &mut origins_placing(&frame(field)),
            );
            let Ok(UnindexedAccountEvent {
                kind: AccountEventKind::Trade(trade),
                ..
            }) = rx.try_recv()
            else {
                panic!("the fill frame {field:?} produces a Trade");
            };
            assert_eq!(trade.id.0.as_str(), expected, "frame {field:?}");
        }
    }

    /// A `trade_bust` or `trade_correct` frame for `ord-1` (a buy of SPY), with `fields` spliced
    /// in. Its shape follows the Broker API's `TradeUpdateEventV2`; no real frame has been seen.
    fn amendment_frame(event: &str, fields: &str) -> String {
        format!(
            r#"{{"stream":"trade_updates","data":{{"event":"{event}",{fields}"order":{{"id":"ord-1","client_order_id":"cid-1","symbol":"SPY","qty":"2","filled_qty":"0","side":"buy","type":"market","time_in_force":"day","status":"filled"}},"timestamp":"2025-04-18T14:31:00Z"}}}}"#
        )
    }

    /// An origin tracker that takes the order of `frame`, a `trade_updates` frame, as one this
    /// client placed, so its fills are sent at once rather than wait for a read of the order.
    fn origins_placing(frame: &str) -> OriginTracker {
        let placed = PlacedOrders::default();
        let value: serde_json::Value = serde_json::from_str(frame).unwrap_or_default();
        if let Some(id) = value["data"]["order"]["id"].as_str() {
            placed.insert([id]);
        }
        OriginTracker::new(placed)
    }

    /// The events the stream sends for `frames`, in order.
    fn stream_events(frames: &[String]) -> Vec<UnindexedAccountEvent> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let dedup = new_dedup_cache();
        let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
        for frame in frames {
            process_ws_text(
                frame,
                &tx,
                &dedup,
                &known,
                &CancelsRequested::default(),
                &Amends::default(),
                &mut VenueClock::new(),
                &mut ReplaceTracker::default(),
                &mut origins_placing(frame),
            );
        }
        std::iter::from_fn(|| rx.try_recv().ok()).collect()
    }

    /// The one event the stream sends for an amendment frame, as a `TradeAmendment`.
    fn amendment_of(
        frame: String,
    ) -> crate::trade::TradeAmendment<AssetNameExchange, InstrumentNameExchange> {
        let events = stream_events(&[frame]);
        let [
            UnindexedAccountEvent {
                kind: AccountEventKind::TradeAmended(amendment),
                ..
            },
        ] = <[_; 1]>::try_from(events).unwrap_or_else(|events| {
            panic!("one TradeAmended, got {events:?}");
        })
        else {
            panic!("expected TradeAmended");
        };
        amendment
    }

    /// A bust names the fill it cancels, and its quantity, which Alpaca may send as a negative
    /// reversal, is read as a magnitude.
    #[test]
    fn process_ws_text_reports_a_trade_bust() {
        let amendment = amendment_of(amendment_frame(
            "trade_bust",
            r#""execution_id":"exec-x","previous_execution_id":"exec-a","qty":"-2","#,
        ));
        assert_eq!(amendment.original, Some(TradeId::new("exec-a")));
        assert_eq!(amendment.order_id, OrderId::new("ord-1"));
        assert_eq!(amendment.instrument, InstrumentNameExchange::new("SPY"));
        assert_eq!(
            Some(amendment.time_exchange),
            parse_timestamp("2025-04-18T14:31:00Z")
        );
        assert_eq!(
            amendment.kind,
            TradeAmendmentKind::Busted {
                quantity: Some(Decimal::TWO)
            }
        );
    }

    /// A bust is reported even when it names neither the fill nor a quantity.
    #[test]
    fn process_ws_text_reports_a_bust_that_names_no_fill() {
        let amendment = amendment_of(amendment_frame("trade_bust", ""));
        assert_eq!(amendment.original, None);
        assert_eq!(
            amendment.kind,
            TradeAmendmentKind::Busted { quantity: None }
        );
    }

    /// A correction carrying a price and a quantity replaces the fill with a trade under its own
    /// execution id, which claims no cumulative.
    #[test]
    fn process_ws_text_reports_a_trade_correct_with_its_replacement() {
        let amendment = amendment_of(amendment_frame(
            "trade_correct",
            r#""execution_id":"exec-c","previous_execution_id":"exec-a","price":"101.50","qty":"2","#,
        ));
        assert_eq!(amendment.original, Some(TradeId::new("exec-a")));
        let TradeAmendmentKind::Corrected { replacement } = amendment.kind else {
            panic!("a full replacement: {:?}", amendment.kind);
        };
        assert_eq!(replacement.id, TradeId::new("exec-c"));
        assert_eq!(replacement.order_id, OrderId::new("ord-1"));
        assert_eq!(replacement.side, Side::Buy);
        assert_eq!(replacement.price, Decimal::new(10150, 2));
        assert_eq!(replacement.quantity, Decimal::TWO);
        assert_eq!(replacement.order_filled_quantity, None);
        assert_eq!(replacement.time_exchange, amendment.time_exchange);
    }

    /// A correction lacking anything a replacement trade needs is still reported, with what it
    /// carried.
    #[test]
    fn process_ws_text_reports_a_correction_it_cannot_resolve() {
        let price = Some(Decimal::new(10150, 2));
        let cases = [
            (
                r#""execution_id":"exec-c","qty":"2","#,
                (Some("exec-c"), None, Some(Decimal::TWO)),
            ),
            (
                r#""price":"101.50","qty":"2","#,
                (None, price, Some(Decimal::TWO)),
            ),
            (
                r#""execution_id":"exec-c","price":"101.50","qty":"0","#,
                (Some("exec-c"), price, Some(Decimal::ZERO)),
            ),
            (
                r#""execution_id":"exec-c","price":"101.50","#,
                (Some("exec-c"), price, None),
            ),
        ];
        for (fields, (id, price, quantity)) in cases {
            let amendment = amendment_of(amendment_frame("trade_correct", fields));
            assert_eq!(
                amendment.kind,
                TradeAmendmentKind::CorrectedUnresolved {
                    id: id.map(TradeId::new),
                    price,
                    quantity,
                },
                "{fields}"
            );
        }
    }

    /// After a bust takes an order back, a new fill that returns it to a cumulative an earlier
    /// fill reached is delivered, not taken for that fill.
    #[test]
    fn a_fill_after_a_bust_is_delivered_at_a_cumulative_seen_before() {
        let fill = |execution_id: &str| {
            format!(
                r#"{{"stream":"trade_updates","data":{{"event":"partial_fill","execution_id":"{execution_id}","order":{{"id":"ord-1","client_order_id":"cid-1","symbol":"SPY","qty":"4","filled_qty":"2","side":"buy","type":"market","time_in_force":"day","status":"partially_filled"}},"price":"100.00","qty":"2","timestamp":"2025-04-18T14:30:00Z"}}}}"#
            )
        };
        let events = stream_events(&[
            fill("exec-a"),
            amendment_frame(
                "trade_bust",
                r#""execution_id":"exec-x","previous_execution_id":"exec-a","qty":"-2","#,
            ),
            fill("exec-b"),
        ]);

        let kinds: Vec<_> = events
            .iter()
            .filter_map(|event| match &event.kind {
                AccountEventKind::Trade(trade) => Some(format!("trade {}", trade.id)),
                AccountEventKind::TradeAmended(amendment) => {
                    Some(format!("amended {:?}", amendment.original))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            kinds,
            vec![
                "trade exec-a",
                "amended Some(TradeId(\"exec-a\"))",
                "trade exec-b"
            ]
        );
    }

    /// Pins the string representation of `Decimal::ZERO.normalize()`, which is used
    /// as the dedup key fallback when `filled_qty` is unparseable: `"{order_id}:0"`.
    #[test]
    fn decimal_zero_normalize_is_zero_str() {
        assert_eq!(Decimal::ZERO.normalize().to_string(), "0");
    }

    /// Verifies that trailing zeros are stripped by `normalize()`, ensuring dedup keys
    /// match regardless of whether Alpaca returns `"1.00"` or `"1"` for the same qty.
    /// This is the critical invariant for REST/WS dedup key equivalence.
    #[test]
    fn decimal_normalize_strips_trailing_zeros() {
        // Alpaca may return "1.00" in REST but WS cumulative may be "1" — must match.
        let from_rest = Decimal::from_str("1.00").unwrap().normalize();
        let from_ws = Decimal::from_str("1").unwrap().normalize();
        assert_eq!(from_rest.to_string(), from_ws.to_string());
        assert_eq!(from_rest.to_string(), "1");

        // More edge cases: various trailing zero representations.
        assert_eq!(
            Decimal::from_str("100.000")
                .unwrap()
                .normalize()
                .to_string(),
            "100"
        );
        assert_eq!(
            Decimal::from_str("0.10").unwrap().normalize().to_string(),
            "0.1"
        );
        assert_eq!(
            Decimal::from_str("0.100").unwrap().normalize().to_string(),
            "0.1"
        );
    }

    // M-2: map_position_intent derives intent from (reduce_only, side).
    #[test]
    fn map_position_intent_open_buy_maps_to_buy_to_open() {
        assert_eq!(
            map_position_intent(Side::Buy, ReduceOnly::No),
            AlpacaPositionIntent::BuyToOpen
        );
    }

    #[test]
    fn map_position_intent_open_sell_maps_to_sell_to_open() {
        assert_eq!(
            map_position_intent(Side::Sell, ReduceOnly::No),
            AlpacaPositionIntent::SellToOpen
        );
    }

    #[test]
    fn map_position_intent_reduce_buy_maps_to_buy_to_close() {
        assert_eq!(
            map_position_intent(Side::Buy, ReduceOnly::Position),
            AlpacaPositionIntent::BuyToClose
        );
    }

    #[test]
    fn map_position_intent_reduce_sell_maps_to_sell_to_close() {
        assert_eq!(
            map_position_intent(Side::Sell, ReduceOnly::Position),
            AlpacaPositionIntent::SellToClose
        );
    }

    #[test]
    fn map_position_intent_maps_a_free_base_close_as_any_other_close() {
        assert_eq!(
            map_position_intent(Side::Sell, ReduceOnly::PositionAndFreeBase),
            AlpacaPositionIntent::SellToClose
        );
        assert_eq!(
            map_position_intent(Side::Buy, ReduceOnly::PositionAndFreeBase),
            AlpacaPositionIntent::BuyToClose
        );
    }

    // M-1: parse_api_error — pin all status-code branches not covered by existing tests.
    #[test]
    fn parse_api_error_401_maps_to_unauthenticated() {
        // 401 Unauthorized: invalid/expired API credentials.
        assert!(matches!(
            parse_api_error(reqwest::StatusCode::UNAUTHORIZED, None, "bad credentials"),
            ApiError::Unauthenticated(_)
        ));
    }

    #[test]
    fn parse_api_error_403_without_code_maps_to_unauthenticated() {
        // Alpaca's answer to a wrong key, secret or host: a bare `{"message": "forbidden."}`.
        assert!(matches!(
            parse_api_error(reqwest::StatusCode::FORBIDDEN, None, "forbidden."),
            ApiError::Unauthenticated(_)
        ));
    }

    #[test]
    fn parse_api_error_403_with_code_and_insufficient_maps_to_balance_insufficient() {
        for message in [
            "insufficient buying power",
            "insufficient day trading buying power",
            "insufficient qty available for order (requested: 10, available: 0)",
        ] {
            let err = parse_api_error(reqwest::StatusCode::FORBIDDEN, Some(40310000), message);
            let ApiError::BalanceInsufficient(None, text) = err else {
                panic!("expected BalanceInsufficient for {message:?}, got {err:?}");
            };
            assert_eq!(text, format!("40310000 {message}"));
        }
    }

    #[test]
    fn parse_api_error_reads_a_refused_short_by_its_text() {
        for (status, code, message, reason) in [
            (
                reqwest::StatusCode::FORBIDDEN,
                Some(40310000),
                "account is not allowed to short",
                BorrowRejectReason::BorrowDisabled,
            ),
            // Which status Alpaca gives a non-shortable asset is unconfirmed, so both are read.
            (
                reqwest::StatusCode::FORBIDDEN,
                Some(40310000),
                "asset XYZ cannot be sold short",
                BorrowRejectReason::NotShortable,
            ),
            (
                reqwest::StatusCode::UNPROCESSABLE_ENTITY,
                Some(42210000),
                "asset XYZ cannot be sold short",
                BorrowRejectReason::NotShortable,
            ),
            (
                reqwest::StatusCode::UNPROCESSABLE_ENTITY,
                None,
                "account is not allowed to short",
                BorrowRejectReason::BorrowDisabled,
            ),
        ] {
            assert_eq!(
                parse_api_error(status, code, message),
                ApiError::BorrowRejected(BorrowReject::new(
                    reason,
                    code.map(|code| code.to_string()),
                    message.to_owned(),
                )),
                "{status} {message:?}"
            );
        }

        // The asset may be shortable in whole shares: the order's shape was refused, not a
        // borrow.
        for (status, code) in [
            (reqwest::StatusCode::UNPROCESSABLE_ENTITY, 42210000),
            (reqwest::StatusCode::FORBIDDEN, 40310000),
        ] {
            assert_eq!(
                parse_api_error(status, Some(code), "fractional orders cannot be sold short"),
                ApiError::OrderRejected(format!("{code} fractional orders cannot be sold short")),
                "{status}"
            );
        }

        // A refused short wins over "insufficient" in the same text.
        assert!(matches!(
            parse_api_error(
                reqwest::StatusCode::FORBIDDEN,
                Some(40310000),
                "insufficient qty: account is not allowed to short",
            ),
            ApiError::BorrowRejected(_)
        ));

        // Without a code a 403 is a wrong key, whatever its text.
        assert!(matches!(
            parse_api_error(
                reqwest::StatusCode::FORBIDDEN,
                None,
                "account is not allowed to short"
            ),
            ApiError::Unauthenticated(_)
        ));
    }

    #[test]
    fn parse_api_error_403_with_code_maps_to_order_rejected() {
        for (code, message) in [
            (40310000, "account is restricted to liquidation only"),
            (
                40310100,
                "trade denied due to pattern day trading protection",
            ),
        ] {
            let err = parse_api_error(reqwest::StatusCode::FORBIDDEN, Some(code), message);
            let ApiError::OrderRejected(text) = err else {
                panic!("expected OrderRejected for {message:?}, got {err:?}");
            };
            assert_eq!(text, format!("{code} {message}"));
        }
    }

    #[test]
    fn alpaca_api_error_reads_code_and_falls_back_to_raw_text() {
        let coded = AlpacaApiError::from_body(
            br#"{"code": 40310000, "message": "insufficient buying power"}"#,
        );
        assert_eq!(coded.code, Some(40310000));
        assert_eq!(coded.message, "insufficient buying power");

        let bare = AlpacaApiError::from_body(br#"{"message": "forbidden."}"#);
        assert_eq!(bare.code, None);
        assert_eq!(bare.message, "forbidden.");

        let raw = AlpacaApiError::from_body(b"upstream connect error");
        assert_eq!(raw.code, None);
        assert_eq!(raw.message, "upstream connect error");
    }

    #[test]
    fn parse_api_error_404_maps_to_order_rejected_with_not_found_prefix() {
        // Alpaca's not-found answer: the only 404 a cancel passes on here (any other is refused
        // first, by `not_found_refusal`).
        let err = parse_api_error(
            reqwest::StatusCode::NOT_FOUND,
            Some(NOT_FOUND),
            "order not found",
        );
        let ApiError::OrderRejected(msg) = err else {
            panic!("expected OrderRejected, got {err:?}");
        };
        assert!(
            msg.contains("order not found"),
            "message should contain 'order not found': {msg}"
        );
    }

    #[test]
    fn parse_api_error_422_insufficient_only_maps_to_balance_insufficient() {
        // No "already" in body → must not match OrderAlreadyCancelled; must be BalanceInsufficient.
        assert!(matches!(
            parse_api_error(
                reqwest::StatusCode::UNPROCESSABLE_ENTITY,
                None,
                "insufficient funds for this order"
            ),
            ApiError::BalanceInsufficient(None, _)
        ));
    }

    #[test]
    fn parse_api_error_429_maps_to_rate_limit() {
        assert!(matches!(
            parse_api_error(reqwest::StatusCode::TOO_MANY_REQUESTS, None, "rate limited"),
            ApiError::RateLimit {
                retry_after: None,
                ..
            }
        ));
    }

    #[test]
    fn a_rate_limit_delay_is_capped_at_alpacas_window() {
        let window = Some(Duration::from_secs(DEFAULT_RATE_LIMIT_DELAY_SECS));
        for (name, value) in [("retry-after", u64::MAX), ("x-ratelimit-reset", u64::MAX)] {
            let mut headers = reqwest::header::HeaderMap::new();
            headers.insert(name, value.to_string().parse().unwrap());
            assert_eq!(parse_rate_limit_delay(&headers), window, "{name}");
            // Nor does it overflow the cooldown's deadline.
            RateLimitTracker::new().on_rate_limited(parse_rate_limit_delay(&headers));
        }

        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("retry-after", "0".parse().unwrap());
        assert_eq!(
            parse_rate_limit_delay(&headers),
            Some(Duration::ZERO),
            "taken as given"
        );
    }

    /// Every time in force the client sends reads back as itself, and one it does not know reads
    /// as Unreported rather than as a guess.
    #[test]
    fn parse_time_in_force_reads_back_what_is_sent_and_nothing_else() {
        for tif in [
            TimeInForce::GoodUntilCancelled { post_only: false },
            TimeInForce::GoodUntilEndOfDay,
            TimeInForce::FillOrKill,
            TimeInForce::ImmediateOrCancel,
            TimeInForce::AtOpen,
            TimeInForce::AtClose,
        ] {
            let sent = map_time_in_force(tif, OrderAssetClass::Equity).unwrap();
            assert_eq!(parse_time_in_force(sent), tif, "{sent}");
        }
        assert_eq!(parse_time_in_force("gtd"), TimeInForce::Unreported);
        // Only ever read back, so never sent, whatever the asset class.
        for asset_class in [
            OrderAssetClass::Equity,
            OrderAssetClass::Option,
            OrderAssetClass::Crypto,
        ] {
            assert!(map_time_in_force(TimeInForce::Unreported, asset_class).is_err());
        }
    }

    // L-4: build_instrument_snapshots — output order must match the instruments slice,
    // not the internal IndexMap insertion order of the orders vec.
    #[test]
    fn build_instrument_snapshots_output_order_matches_instruments_slice() {
        // Orders arrive in symbol order: SPY, AAPL, MSFT.
        let orders = vec![
            make_order_response("o1", "SPY"),
            make_order_response("o2", "AAPL"),
            make_order_response("o3", "MSFT"),
        ];
        // Request a different order: MSFT first, then AAPL.
        let instruments = vec![
            InstrumentNameExchange::new("MSFT"),
            InstrumentNameExchange::new("AAPL"),
        ];
        let snapshots = build_instrument_snapshots(orders, Vec::new(), &instruments);
        assert_eq!(snapshots.len(), 2);
        assert_eq!(
            snapshots[0].instrument.name().as_str(),
            "MSFT",
            "first snapshot must be MSFT (first in instruments slice)"
        );
        assert_eq!(
            snapshots[1].instrument.name().as_str(),
            "AAPL",
            "second snapshot must be AAPL (second in instruments slice)"
        );
    }

    // ---------------------------------------------------------------------------
    // HTTP-mocked tests — paginate_activities (H-1) and fetch_raw_open_orders (H-3)
    // ---------------------------------------------------------------------------
    //
    // These tests use wiremock to stand up a local HTTP server, verifying the full
    // pagination loop and truncation logic without touching the real Alpaca API.
    mod http_tests {
        use super::super::*;
        use super::capture_warnings;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

        /// Serves pre-configured JSON pages in registration order.
        ///
        /// Each call to `respond` advances an atomic counter and returns the next
        /// page body. Panics if called more times than pages were configured —
        /// surfaces unexpected extra requests as an explicit test failure rather
        /// than silently returning a stale response.
        struct Sequential {
            call: std::sync::atomic::AtomicU32,
            pages: Vec<serde_json::Value>,
        }

        impl Sequential {
            fn new(pages: Vec<serde_json::Value>) -> Self {
                Self {
                    call: std::sync::atomic::AtomicU32::new(0),
                    pages,
                }
            }
        }

        impl Respond for Sequential {
            fn respond(&self, _: &Request) -> ResponseTemplate {
                let i = self.call.fetch_add(1, std::sync::atomic::Ordering::Relaxed) as usize;
                let body = self.pages.get(i).unwrap_or_else(|| {
                    panic!(
                        "Sequential: request #{i} has no configured response \
                         (only {} page(s) supplied)",
                        self.pages.len()
                    )
                });
                ResponseTemplate::new(200).set_body_json(body)
            }
        }

        /// Build a JSON array of N minimal AlpacaActivity objects with unique IDs.
        fn make_activities_json(count: usize, id_prefix: &str) -> serde_json::Value {
            serde_json::Value::Array(
                (0..count)
                    .map(|i| {
                        serde_json::json!({
                            "id": format!("{id_prefix}-{i:05}"),
                            "order_id": "ord-1",
                            "symbol": "SPY",
                            "side": "buy",
                            "price": "100.00",
                            "qty": "1",
                            "transaction_time": "2025-04-18T14:30:00Z"
                        })
                    })
                    .collect(),
            )
        }

        /// Build a JSON array of N minimal AlpacaOrderResponse objects with unique IDs.
        fn make_orders_json(count: usize) -> serde_json::Value {
            serde_json::Value::Array(
                (0..count)
                    .map(|i| {
                        serde_json::json!({
                            "id": format!("order-{i:05}"),
                            "client_order_id": null,
                            "symbol": "SPY",
                            "qty": "1",
                            "filled_qty": "0",
                            "side": "buy",
                            "type": "limit",
                            "time_in_force": "day",
                            "limit_price": "100.00",
                            "created_at": "2025-04-18T14:30:00Z"
                        })
                    })
                    .collect(),
            )
        }

        // --- H-1: paginate_activities ---

        /// Single page with fewer items than the page limit — loop terminates immediately,
        /// no further request issued.
        #[tokio::test]
        async fn paginate_activities_single_page_below_max_returns_all_not_truncated() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(make_activities_json(5, "act")),
                )
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let result = paginate_activities::<AlpacaActivity>(
                &http,
                &rl,
                &server.uri(),
                FILL_ACTIVITIES,
                recovery_after(),
                None,
            )
            .await
            .unwrap();

            assert_eq!(result.activities.len(), 5);
            assert_eq!(result.resume, None);
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        }

        /// First page has exactly ALPACA_MAX_ACTIVITIES items, which triggers a second
        /// request. The second page is empty, so the loop terminates without truncation.
        #[tokio::test]
        async fn paginate_activities_exactly_page_size_items_fetches_second_page() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(Sequential::new(vec![
                    make_activities_json(ALPACA_MAX_ACTIVITIES, "act"),
                    serde_json::json!([]), // empty second page → loop stops
                ]))
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let result = paginate_activities::<AlpacaActivity>(
                &http,
                &rl,
                &server.uri(),
                FILL_ACTIVITIES,
                recovery_after(),
                None,
            )
            .await
            .unwrap();

            assert_eq!(result.activities.len(), ALPACA_MAX_ACTIVITIES);
            assert_eq!(result.resume, None);
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                2,
                "exactly 2 requests: first full page + second empty page"
            );
        }

        /// Two-page case: 100 items on page 1, 37 on page 2 — all accumulated,
        /// loop terminates on the partial second page without truncation.
        #[tokio::test]
        async fn paginate_activities_two_pages_returns_combined_activities_not_truncated() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(Sequential::new(vec![
                    make_activities_json(ALPACA_MAX_ACTIVITIES, "p1"),
                    make_activities_json(37, "p2"),
                ]))
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let result = paginate_activities::<AlpacaActivity>(
                &http,
                &rl,
                &server.uri(),
                FILL_ACTIVITIES,
                recovery_after(),
                None,
            )
            .await
            .unwrap();

            assert_eq!(result.activities.len(), ALPACA_MAX_ACTIVITIES + 37);
            assert_eq!(result.resume, None);
            assert_eq!(server.received_requests().await.unwrap().len(), 2);
        }

        /// When every page is full the loop runs until MAX_ACTIVITY_PAGES pages have been
        /// fetched, then sets truncated=true and stops. Exactly MAX_ACTIVITY_PAGES HTTP
        /// requests are issued (the truncation guard fires before the (N+1)th call).
        #[tokio::test]
        async fn paginate_activities_at_max_pages_sets_truncated_true() {
            let server = MockServer::start().await;

            // Always return a full page — the loop must enforce the cap itself.
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(make_activities_json(ALPACA_MAX_ACTIVITIES, "act")),
                )
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let result = paginate_activities::<AlpacaActivity>(
                &http,
                &rl,
                &server.uri(),
                FILL_ACTIVITIES,
                recovery_after(),
                None,
            )
            .await
            .unwrap();

            assert!(
                result.resume.is_some(),
                "must say where to read on after MAX_ACTIVITY_PAGES pages"
            );
            assert_eq!(
                result.activities.len(),
                MAX_ACTIVITY_PAGES * ALPACA_MAX_ACTIVITIES,
                "must accumulate exactly MAX_ACTIVITY_PAGES * page_size activities"
            );
            // The truncation check fires at the top of the loop when pages == MAX_ACTIVITY_PAGES,
            // before the (MAX_ACTIVITY_PAGES+1)th request would be issued.
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                MAX_ACTIVITY_PAGES,
                "loop must issue exactly MAX_ACTIVITY_PAGES requests then stop"
            );
        }

        // --- H-3: fetch_raw_open_orders truncation boundary ---

        /// 499 orders (one below MAX_OPEN_ORDERS) is not truncated — returns Ok.
        #[tokio::test]
        async fn fetch_raw_open_orders_499_results_returns_ok() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(make_orders_json(MAX_OPEN_ORDERS - 1)),
                )
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let result = fetch_raw_open_orders(&http, &rl, &server.uri(), &[]).await;

            assert!(
                result.is_ok(),
                "499 orders must not trigger truncation: {result:?}"
            );
            assert_eq!(result.unwrap().len(), MAX_OPEN_ORDERS - 1);
        }

        /// Exactly MAX_OPEN_ORDERS results triggers TruncatedSnapshot because Alpaca's
        /// API cap means the response is likely incomplete. An off-by-one here would
        /// either silently corrupt OMS state or incorrectly reject a valid account.
        #[tokio::test]
        async fn fetch_raw_open_orders_500_results_returns_truncated_snapshot_error() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(make_orders_json(MAX_OPEN_ORDERS)),
                )
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let result = fetch_raw_open_orders(&http, &rl, &server.uri(), &[]).await;

            assert!(
                matches!(
                    result,
                    Err(UnindexedClientError::TruncatedSnapshot { limit }) if limit == MAX_OPEN_ORDERS
                ),
                "500 orders must return TruncatedSnapshot, got: {result:?}"
            );
        }

        // --- account_snapshot: cash balance, equity/option positions, crypto balances ---

        /// Mounts `/v2/account`, `/v2/positions` and an empty `/v2/orders` on `server`.
        /// Synthetic values only; no provider data.
        async fn mount_account_and_positions(server: &MockServer) {
            mount_account_and_positions_answering_after(server, Duration::ZERO).await;
        }

        /// [`mount_account_and_positions`], answering the account and positions reads `delay`
        /// after each arrives.
        async fn mount_account_and_positions_answering_after(server: &MockServer, delay: Duration) {
            Mock::given(method("GET"))
                .and(path("/v2/account"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({
                            "status": "ACTIVE",
                            "currency": "USD",
                            "cash": "-1500.50",
                            "equity": "4000.00",
                            "buying_power": "5000.00",
                            "options_buying_power": "2000.00",
                            "non_marginable_buying_power": "1000.00",
                        }))
                        .set_delay(delay),
                )
                .mount(server)
                .await;
            Mock::given(method("GET"))
                .and(path("/v2/positions"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!([
                            {
                                "symbol": "XYZ",
                                "asset_class": "us_equity",
                                "side": "short",
                                "qty": "-10",
                                "qty_available": "-10",
                                "avg_entry_price": "20.00",
                                "unrealized_pl": "15.50",
                            },
                            {
                                "symbol": "XYZ271217C00025000",
                                "asset_class": "us_option",
                                "side": "long",
                                "qty": "3",
                                "qty_available": "3",
                                "avg_entry_price": "0.85",
                                "unrealized_pl": "-45",
                            },
                            {
                                "symbol": "ABC",
                                "asset_class": "us_equity",
                                "side": "long",
                                "qty": "2.5",
                                "qty_available": "2.5",
                                "avg_entry_price": "40.00",
                                "unrealized_pl": "1.25",
                            },
                            {
                                "symbol": "BTCUSD",
                                "asset_class": "crypto",
                                "side": "long",
                                "qty": "0.75",
                                "qty_available": "0.5",
                                "avg_entry_price": "50000",
                                "unrealized_pl": "0",
                            },
                        ]))
                        .set_delay(delay),
                )
                .mount(server)
                .await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
                .mount(server)
                .await;
        }

        fn client_for(server: &MockServer) -> AlpacaClient {
            AlpacaClient::new(AlpacaConfig::with_base_url(
                "test-key".into(),
                "test-secret".into(),
                server.uri(),
            ))
        }

        /// Serve Alpaca's listing of each of `symbols`, as Alpaca spells them: an OCC symbol on
        /// the options-contracts lookup, any other on the asset lookup.
        async fn mount_listings(server: &MockServer, symbols: &[&str]) {
            for symbol in symbols {
                let url = if is_occ_symbol(symbol) {
                    rest_url(&server.uri(), &["v2", "options", "contracts", symbol])
                } else {
                    rest_url(&server.uri(), &["v2", "assets", symbol])
                };
                let Ok(url) = url else {
                    panic!("the mock server's URI parses");
                };
                Mock::given(method("GET"))
                    .and(path(url.path()))
                    .respond_with(
                        ResponseTemplate::new(200)
                            .set_body_json(serde_json::json!({ "symbol": symbol })),
                    )
                    .mount(server)
                    .await;
            }
            mount_unlisted(server).await;
        }

        /// Serve Alpaca's not-found answer on the asset and options-contracts lookups for every
        /// name no other mock serves.
        async fn mount_unlisted(server: &MockServer) {
            use wiremock::matchers::path_regex;
            Mock::given(method("GET"))
                .and(path_regex("^/v2/(assets|options/contracts)/"))
                .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                    "code": 40410000,
                    "message": "asset not found"
                })))
                .with_priority(u8::MAX)
                .mount(server)
                .await;
        }

        #[tokio::test]
        async fn account_snapshot_reports_cash_positions_and_crypto_balances() {
            use crate::client::ExecutionClient;
            use rust_decimal_macros::dec;

            let server = MockServer::start().await;
            mount_account_and_positions(&server).await;

            let snapshot = client_for(&server)
                .account_snapshot(&[], &[])
                .await
                .unwrap();

            // USD: cash (negative on margin), and free capped at it, not equity or buying power.
            let balances: Vec<_> = snapshot
                .balances
                .iter()
                .map(|b| (b.asset.name().as_str(), b.balance.total, b.balance.free))
                .collect();
            assert_eq!(
                balances,
                vec![
                    ("USD", dec!(-1500.50), dec!(-1500.50)),
                    ("BTC", dec!(0.75), dec!(0.5)),
                ],
                "crypto stays a balance; equities and options do not appear as balances"
            );

            let positions: Vec<_> = snapshot
                .instruments
                .iter()
                .map(|i| {
                    let p = i.position.open().unwrap();
                    (
                        i.instrument.name().as_str(),
                        p.quantity,
                        p.entry_price,
                        p.unrealized_pnl,
                    )
                })
                .collect();
            assert_eq!(
                positions,
                vec![
                    ("XYZ", dec!(-10), Some(dec!(20.00)), Some(dec!(15.50))),
                    (
                        "XYZ271217C00025000",
                        dec!(3),
                        Some(dec!(0.85)),
                        Some(dec!(-45))
                    ),
                    ("ABC", dec!(2.5), Some(dec!(40.00)), Some(dec!(1.25))),
                ],
                "short equity, option and fractional positions; no crypto position"
            );
        }

        /// Balances are stamped no later than the requests that read them were sent, never when
        /// the answers arrive: the engine orders balance state by that time, so a later one would
        /// shut out events from between the two.
        #[tokio::test]
        async fn balances_are_stamped_before_their_reads_were_sent() {
            use crate::client::ExecutionClient;

            const ANSWER_DELAY: Duration = Duration::from_millis(200);
            let server = MockServer::start().await;
            mount_account_and_positions_answering_after(&server, ANSWER_DELAY).await;
            let client = client_for(&server);

            let before = Timestamp::now();
            let fetched = client.fetch_balances(&[]).await.unwrap();
            let between = Timestamp::now();
            let snapshot = client.account_snapshot(&[], &[]).await.unwrap();
            let after = Timestamp::now();

            assert_eq!((fetched.len(), snapshot.balances.len()), (2, 2));
            // `fetch_balances` reads the account, then the positions: the account's balance was
            // sent for before both answers.
            assert_eq!(fetched[0].asset.name().as_str(), USD);
            assert!(fetched[0].time_exchange + 2 * ANSWER_DELAY <= between);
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

        /// A USD-only request still fetches positions, since they back the instrument
        /// snapshots, and reports no crypto balance.
        #[tokio::test]
        async fn account_snapshot_usd_only_still_reports_positions() {
            use crate::client::ExecutionClient;
            use rust_decimal_macros::dec;

            let server = MockServer::start().await;
            mount_account_and_positions(&server).await;
            mount_listings(&server, &["XYZ"]).await;

            let usd = [AssetNameExchange::new("USD")];
            let instruments = [InstrumentNameExchange::new("XYZ")];
            let snapshot = client_for(&server)
                .account_snapshot(&usd, &instruments)
                .await
                .unwrap();

            assert_eq!(snapshot.balances.len(), 1);
            assert_eq!(snapshot.balances[0].asset, AssetNameExchange::new("USD"));
            assert_eq!(snapshot.balances[0].balance.total, dec!(-1500.50));

            assert_eq!(snapshot.instruments.len(), 1);
            assert_eq!(snapshot.instruments[0].position.quantity(), Some(dec!(-10)));
        }

        /// A non-USD request skips `/v2/account` entirely.
        #[tokio::test]
        async fn account_snapshot_non_usd_only_skips_account_request() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            mount_account_and_positions(&server).await;

            let btc = [AssetNameExchange::new("btc")];
            let snapshot = client_for(&server)
                .account_snapshot(&btc, &[])
                .await
                .unwrap();

            assert_eq!(snapshot.balances.len(), 1);
            assert_eq!(snapshot.balances[0].asset, AssetNameExchange::new("BTC"));
            let requests = server.received_requests().await.unwrap();
            assert!(
                requests.iter().all(|r| r.url.path() != "/v2/account"),
                "no USD requested, so /v2/account must not be fetched"
            );
        }

        // --- L-2: open_order passes reduce_only through to position_intent ---

        /// Margin is account-level at Alpaca, so a request naming a margin effect is refused
        /// unsent, `NoSideEffect` included: nothing here can promise it.
        #[tokio::test]
        async fn open_order_refuses_every_margin_effect_without_sending() {
            use crate::client::ExecutionClient;
            use crate::error::OrderError;
            use crate::margin::MarginEffect;
            use crate::order::request::{OrderRequestOpen, RequestOpen};
            use crate::order::state::InactiveOrderState;
            use crate::order::{
                OrderKey, OrderKind, TimeInForce,
                id::{ClientOrderId, StrategyId},
            };
            use rust_decimal::Decimal;
            use rustrade_instrument::Side;
            use rustrade_instrument::exchange::ExchangeId;
            use rustrade_instrument::instrument::name::InstrumentNameExchange;

            let server = MockServer::start().await;
            let client = client_for(&server);
            let instrument = InstrumentNameExchange::new("AAPL");

            for effect in [
                MarginEffect::NoSideEffect,
                MarginEffect::Borrow,
                MarginEffect::Repay,
            ] {
                let order = client
                    .open_order(OrderRequestOpen {
                        key: OrderKey {
                            exchange: ExchangeId::AlpacaBroker,
                            instrument: &instrument,
                            strategy: StrategyId::new("test-strategy"),
                            cid: ClientOrderId::new("test-cid"),
                        },
                        state: RequestOpen::new(
                            Side::Buy,
                            None,
                            Decimal::new(10, 0),
                            OrderKind::Market,
                            TimeInForce::ImmediateOrCancel,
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
            assert!(
                server.received_requests().await.unwrap().is_empty(),
                "a refused order is never sent"
            );
        }

        /// Another venue's options are refused unsent: placing the order without them would work
        /// it differently from what was asked.
        #[tokio::test]
        async fn open_order_refuses_another_venues_options_without_sending() {
            use crate::client::ExecutionClient;
            use crate::error::OrderError;
            use crate::order::request::{OrderRequestOpen, RequestOpen};
            use crate::order::state::InactiveOrderState;
            use crate::order::venue_options::ibkr_adaptive;
            use crate::order::{
                OrderKey, OrderKind, TimeInForce,
                id::{ClientOrderId, StrategyId},
            };
            use rust_decimal::Decimal;
            use rustrade_instrument::Side;
            use rustrade_instrument::exchange::ExchangeId;
            use rustrade_instrument::instrument::name::InstrumentNameExchange;

            let server = MockServer::start().await;
            let client = client_for(&server);
            let instrument = InstrumentNameExchange::new("AAPL");

            let order = client
                .open_order(OrderRequestOpen {
                    key: OrderKey {
                        exchange: ExchangeId::AlpacaBroker,
                        instrument: &instrument,
                        strategy: StrategyId::new("test-strategy"),
                        cid: ClientOrderId::new("test-cid"),
                    },
                    state: RequestOpen::new(
                        Side::Buy,
                        Some(Decimal::new(100, 0)),
                        Decimal::new(10, 0),
                        OrderKind::Limit,
                        TimeInForce::GoodUntilEndOfDay,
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
            assert!(
                server.received_requests().await.unwrap().is_empty(),
                "a refused order is never sent"
            );
        }

        /// Verifies that `open_order` correctly derives `position_intent` from
        /// `reduce_only` and `side`. This test exercises the full path:
        /// `open_order` → `map_position_intent` → `open_order_inner` → HTTP request.
        ///
        /// Uses wiremock to capture the request body and verify position_intent.
        #[tokio::test]
        async fn open_order_reduce_only_sell_sends_sell_to_close_intent() {
            use crate::client::ExecutionClient;
            use crate::order::request::{OrderRequestOpen, RequestOpen};
            use crate::order::{
                OrderKey, OrderKind, TimeInForce,
                id::{ClientOrderId, StrategyId},
            };
            use rust_decimal::Decimal;
            use rustrade_instrument::Side;
            use rustrade_instrument::exchange::ExchangeId;
            use rustrade_instrument::instrument::name::InstrumentNameExchange;
            use wiremock::matchers::{method, path};

            let server = MockServer::start().await;

            // Mock POST /v2/orders to return a valid order response.
            // Use a custom responder to capture and verify the request body.
            let captured_body = std::sync::Arc::new(parking_lot::Mutex::new(None));
            let captured_clone = captured_body.clone();

            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(move |req: &Request| {
                    // Capture the request body for later assertion
                    let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                    *captured_clone.lock() = Some(body);

                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "id": "test-order-id",
                        "client_order_id": "test-cid",
                        "symbol": "AAPL",
                        "qty": "10",
                        "filled_qty": "0",
                        "side": "sell",
                        "type": "market",
                        "time_in_force": "ioc",
                        "limit_price": null,
                        "created_at": "2025-04-18T14:30:00Z"
                    }))
                })
                .mount(&server)
                .await;

            // Create client with base_url_override pointing to mock server
            let config =
                AlpacaConfig::with_base_url("test-key".into(), "test-secret".into(), server.uri());
            let client = AlpacaClient::new(config);

            // Create a Sell order with reduce_only Position (should map to SellToClose)
            let request = OrderRequestOpen {
                key: OrderKey {
                    exchange: ExchangeId::AlpacaBroker,
                    instrument: InstrumentNameExchange::new("AAPL"),
                    strategy: StrategyId::new("test-strategy"),
                    cid: ClientOrderId::new("test-cid"),
                },
                state: RequestOpen::new(
                    Side::Sell,
                    None,
                    Decimal::new(10, 0),
                    OrderKind::Market,
                    TimeInForce::ImmediateOrCancel,
                )
                .with_reduce_only(ReduceOnly::Position), // This should map to SellToClose
            };

            // Call open_order (borrows instrument)
            let order = client
                .open_order(OrderRequestOpen {
                    key: OrderKey {
                        exchange: request.key.exchange,
                        instrument: &request.key.instrument,
                        strategy: request.key.strategy.clone(),
                        cid: request.key.cid.clone(),
                    },
                    state: request.state.clone(),
                })
                .await;

            // Verify the order was accepted
            assert!(
                order.state.is_accepted(),
                "order should be accepted: {:?}",
                order.state
            );

            // Verify the request body contained position_intent=sell_to_close
            let body = captured_body
                .lock()
                .take()
                .expect("request body should be captured");
            assert_eq!(
                body.get("position_intent").and_then(|v| v.as_str()),
                Some("sell_to_close"),
                "reduce_only Position + Side::Sell should produce position_intent=sell_to_close, got: {body}"
            );
        }

        /// An options IOC and a crypto day order, each a time in force Alpaca does not take for
        /// its asset class, are refused without a request; an equity IOC is still sent.
        #[tokio::test]
        async fn a_time_in_force_its_asset_class_does_not_take_is_refused_unsent() {
            use crate::client::ExecutionClient;
            use crate::order::request::{OrderRequestOpen, RequestOpen};
            use crate::order::{
                OrderKey, OrderKind, TimeInForce,
                id::{ClientOrderId, StrategyId},
            };
            use rust_decimal::Decimal;
            use rustrade_instrument::Side;
            use rustrade_instrument::exchange::ExchangeId;
            use rustrade_instrument::instrument::name::InstrumentNameExchange;
            use wiremock::matchers::{method, path};

            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "id": "test-order-id",
                    "client_order_id": "equity",
                    "symbol": "AAPL",
                    "qty": "1",
                    "filled_qty": "0",
                    "side": "buy",
                    "type": "market",
                    "time_in_force": "ioc",
                    "limit_price": null,
                    "created_at": "2025-04-18T14:30:00Z"
                })))
                .mount(&server)
                .await;
            let client = AlpacaClient::new(AlpacaConfig::with_base_url(
                "test-key".into(),
                "test-secret".into(),
                server.uri(),
            ));
            fn open<'a>(
                symbol: &'a InstrumentNameExchange,
                cid: &str,
                time_in_force: TimeInForce,
            ) -> OrderRequestOpen<ExchangeId, &'a InstrumentNameExchange> {
                OrderRequestOpen {
                    key: OrderKey {
                        exchange: ExchangeId::AlpacaBroker,
                        instrument: symbol,
                        strategy: StrategyId::new("test-strategy"),
                        cid: ClientOrderId::new(cid),
                    },
                    state: RequestOpen::new(
                        Side::Buy,
                        None,
                        Decimal::ONE,
                        OrderKind::Market,
                        time_in_force,
                    ),
                }
            }

            let option = InstrumentNameExchange::new("AAPL250620C00200000");
            let refused = client
                .open_order(open(&option, "option", TimeInForce::ImmediateOrCancel))
                .await;
            assert!(
                matches!(
                    &refused.state,
                    OrderState::Inactive(crate::order::state::InactiveOrderState::OpenFailed(
                        OrderError::UnsupportedTimeInForce {
                            time_in_force: TimeInForce::ImmediateOrCancel,
                            ..
                        }
                    ))
                ),
                "{:?}",
                refused.state
            );
            assert!(server.received_requests().await.unwrap().is_empty());

            let crypto = InstrumentNameExchange::new("BTC/USD");
            let refused = client
                .open_order(open(&crypto, "crypto", TimeInForce::GoodUntilEndOfDay))
                .await;
            assert!(
                matches!(
                    &refused.state,
                    OrderState::Inactive(crate::order::state::InactiveOrderState::OpenFailed(
                        OrderError::UnsupportedTimeInForce {
                            time_in_force: TimeInForce::GoodUntilEndOfDay,
                            ..
                        }
                    ))
                ),
                "{:?}",
                refused.state
            );
            assert!(server.received_requests().await.unwrap().is_empty());

            let equity = InstrumentNameExchange::new("AAPL");
            let sent = client
                .open_order(open(&equity, "equity", TimeInForce::ImmediateOrCancel))
                .await;
            assert!(sent.state.is_accepted(), "{:?}", sent.state);
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        }

        /// Verifies that reduce_only No + Buy produces BuyToOpen intent.
        #[tokio::test]
        async fn open_order_not_reduce_only_buy_sends_buy_to_open_intent() {
            use crate::client::ExecutionClient;
            use crate::order::request::{OrderRequestOpen, RequestOpen};
            use crate::order::{
                OrderKey, OrderKind, TimeInForce,
                id::{ClientOrderId, StrategyId},
            };
            use rust_decimal::Decimal;
            use rustrade_instrument::Side;
            use rustrade_instrument::exchange::ExchangeId;
            use rustrade_instrument::instrument::name::InstrumentNameExchange;

            let server = MockServer::start().await;

            let captured_body = std::sync::Arc::new(parking_lot::Mutex::new(None));
            let captured_clone = captured_body.clone();

            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(move |req: &Request| {
                    let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                    *captured_clone.lock() = Some(body);

                    ResponseTemplate::new(200).set_body_json(serde_json::json!({
                        "id": "test-order-id",
                        "client_order_id": "test-cid",
                        "symbol": "AAPL",
                        "qty": "10",
                        "filled_qty": "0",
                        "side": "buy",
                        "type": "market",
                        "time_in_force": "ioc",
                        "limit_price": null,
                        "created_at": "2025-04-18T14:30:00Z"
                    }))
                })
                .mount(&server)
                .await;

            let config =
                AlpacaConfig::with_base_url("test-key".into(), "test-secret".into(), server.uri());
            let client = AlpacaClient::new(config);

            let instrument = InstrumentNameExchange::new("AAPL");
            let request = OrderRequestOpen {
                key: OrderKey {
                    exchange: ExchangeId::AlpacaBroker,
                    instrument: &instrument,
                    strategy: StrategyId::new("test-strategy"),
                    cid: ClientOrderId::new("test-cid"),
                },
                // Not reduce_only: this should map to BuyToOpen
                state: RequestOpen::new(
                    Side::Buy,
                    None,
                    Decimal::new(10, 0),
                    OrderKind::Market,
                    TimeInForce::ImmediateOrCancel,
                ),
            };

            let order = client.open_order(request).await;

            assert!(
                order.state.is_accepted(),
                "order should be accepted: {:?}",
                order.state
            );

            let body = captured_body
                .lock()
                .take()
                .expect("request body should be captured");
            assert_eq!(
                body.get("position_intent").and_then(|v| v.as_str()),
                Some("buy_to_open"),
                "reduce_only No + Side::Buy should produce position_intent=buy_to_open, got: {body}"
            );
        }

        /// A 2xx body that does not decode is not transient, so a query reports it as `Internal`
        /// rather than as connectivity a caller would retry.
        #[tokio::test]
        async fn rest_with_retry_reports_an_undecodable_2xx_body_as_internal() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account"))
                .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let url = format!("{}/v2/account", server.uri());
            let result: Result<serde_json::Value, _> =
                rest_with_retry(&rl, || http.get(&url)).await;
            assert!(
                matches!(result, Err(UnindexedClientError::Internal(_))),
                "{result:?}"
            );
        }

        /// How the REST helpers read a 404: only Alpaca's own not-found answer means it knows
        /// nothing under the id; any other 404 is refused, naming what came back.
        mod not_found {
            use super::*;

            /// Serve `answer` to `GET /v2/orders/abc` and read it with `read`.
            async fn read_with<T>(
                answer: ResponseTemplate,
                read: impl AsyncFnOnce(
                    &RateLimitTracker,
                    &reqwest::Client,
                    &str,
                ) -> Result<T, UnindexedClientError>,
            ) -> Result<T, UnindexedClientError> {
                let server = MockServer::start().await;
                Mock::given(method("GET"))
                    .and(path("/v2/orders/abc"))
                    .respond_with(answer)
                    .expect(1)
                    .mount(&server)
                    .await;
                let url = format!("{}/v2/orders/abc", server.uri());
                read(&RateLimitTracker::new(), &reqwest::Client::new(), &url).await
            }

            /// What `rest_lookup_with_retry` makes of `answer`.
            async fn look_up(
                answer: ResponseTemplate,
            ) -> Result<Option<serde_json::Value>, UnindexedClientError> {
                read_with(answer, async |rl, http, url| {
                    rest_lookup_with_retry(rl, || http.get(url)).await
                })
                .await
            }

            /// A 404 whose JSON body carries `code`, if any, and `message`.
            fn answer(code: Option<i64>, message: &str) -> ResponseTemplate {
                let mut body = serde_json::json!({ "message": message });
                if let Some(code) = code {
                    body["code"] = code.into();
                }
                ResponseTemplate::new(404).set_body_json(body)
            }

            /// The message of a [`ApiError::RequestRejected`], panicking on anything else.
            fn rejected<T: std::fmt::Debug>(result: Result<T, UnindexedClientError>) -> String {
                match result {
                    Err(UnindexedClientError::Api(ApiError::RequestRejected(message))) => message,
                    other => panic!("expected RequestRejected, got {other:?}"),
                }
            }

            #[tokio::test]
            async fn alpacas_not_found_answer_is_none() {
                for message in ["order not found for abc", "asset not found for NOPE"] {
                    let result = look_up(answer(Some(40410000), message)).await;
                    assert!(matches!(result, Ok(None)), "{message}: {result:?}");
                }
            }

            /// A 404 without Alpaca's code, as a proxy or a wrong path answers, is not Alpaca
            /// knowing nothing under the id.
            #[tokio::test]
            async fn a_404_without_alpacas_code_is_refused() {
                for (response, shown) in [
                    (
                        ResponseTemplate::new(404).set_body_string("Not Found"),
                        "(Not Found)",
                    ),
                    (answer(None, "asset not found"), "(asset not found)"),
                    (
                        answer(Some(40410001), "order not found"),
                        "(40410001 order not found)",
                    ),
                ] {
                    let message = rejected(look_up(response).await);
                    assert!(
                        message.contains(shown) && message.contains("check the base URL"),
                        "{message}"
                    );
                }
            }

            #[tokio::test]
            async fn a_404_with_no_body_says_so() {
                for body in ["", " \n"] {
                    let message =
                        rejected(look_up(ResponseTemplate::new(404).set_body_string(body)).await);
                    assert!(message.contains("(no body)"), "{body:?}: {message}");
                }
            }

            /// Alpaca answers a path it serves nothing under with its not-found code, worded
            /// "endpoint not found": the URL is wrong, not the id unknown.
            #[tokio::test]
            async fn alpacas_unknown_endpoint_answer_is_refused() {
                for message in ["endpoint not found", "Endpoint Not Found"] {
                    let refusal = rejected(look_up(answer(Some(40410000), message)).await);
                    assert!(
                        refusal.contains(&format!("(40410000 {message})")),
                        "{refusal}"
                    );
                }
            }

            /// A page served in place of Alpaca's answer is cut, so the error stays readable.
            #[tokio::test]
            async fn a_long_404_body_is_cut_to_200_characters() {
                let page = "x".repeat(1_000);
                let message =
                    rejected(look_up(ResponseTemplate::new(404).set_body_string(page)).await);
                assert!(
                    message.contains(&format!("({})", "x".repeat(200))),
                    "{message}"
                );
            }

            /// `rest_with_retry` still reads Alpaca's not-found answer as an order not found, and
            /// refuses any other 404 as a lookup does.
            #[tokio::test]
            async fn rest_with_retry_tells_the_two_404s_apart() {
                async fn fetch(answer: ResponseTemplate) -> Result<(), UnindexedClientError> {
                    read_with(answer, async |rl, http, url| {
                        rest_with_retry::<serde_json::Value>(rl, || http.get(url))
                            .await
                            .map(drop)
                    })
                    .await
                }

                let result = fetch(answer(Some(40410000), "order not found for abc")).await;
                assert!(
                    matches!(
                        &result,
                        Err(UnindexedClientError::Api(ApiError::OrderRejected(message)))
                            if message.contains("order not found for abc")
                    ),
                    "{result:?}"
                );
                let message =
                    rejected(fetch(ResponseTemplate::new(404).set_body_string("Not Found")).await);
                assert!(message.contains("check the base URL"), "{message}");
            }

            /// A cancel reads only Alpaca's not-found answer as the order not found, and refuses
            /// any other 404, so a wrong base URL never reads as an order already gone.
            #[tokio::test]
            async fn a_cancel_tells_the_two_404s_apart() {
                async fn cancel(answer: ResponseTemplate) -> UnindexedOrderError {
                    let server = MockServer::start().await;
                    Mock::given(method("DELETE"))
                        .and(path("/v2/orders/abc"))
                        .respond_with(answer)
                        .expect(1)
                        .mount(&server)
                        .await;
                    let http = reqwest::Client::new();
                    let url = format!("{}/v2/orders/abc", server.uri());
                    rest_delete_with_retry(&RateLimitTracker::new(), || http.delete(&url))
                        .await
                        .unwrap_err()
                }

                let error = cancel(answer(Some(40410000), "order not found")).await;
                assert!(
                    matches!(
                        &error,
                        OrderError::Rejected(ApiError::OrderRejected(message))
                            if message.contains("order not found")
                    ),
                    "{error:?}"
                );

                for (response, shown) in [
                    (
                        ResponseTemplate::new(404).set_body_string("Not Found"),
                        "(Not Found)",
                    ),
                    (answer(None, "order not found"), "(order not found)"),
                    (
                        answer(Some(40410000), "endpoint not found"),
                        "(40410000 endpoint not found)",
                    ),
                ] {
                    let error = cancel(response).await;
                    assert!(
                        matches!(
                            &error,
                            OrderError::Rejected(ApiError::RequestRejected(message))
                                if message.contains(shown)
                                    && message.contains("check the base URL")
                        ),
                        "{shown}: {error:?}"
                    );
                }
            }

            /// A cancel of a filled order, answered with the body Alpaca sends (checked on
            /// paper), is reported filled, not cancelled.
            #[tokio::test]
            async fn a_cancel_of_a_filled_order_is_reported_filled() {
                let server = MockServer::start().await;
                Mock::given(method("DELETE"))
                    .and(path("/v2/orders/abc"))
                    .respond_with(ResponseTemplate::new(422).set_body_raw(
                        r#"{"code":42210000,"message":"order is already in \"filled\" state"}"#,
                        "application/json",
                    ))
                    .expect(1)
                    .mount(&server)
                    .await;
                let http = reqwest::Client::new();
                let url = format!("{}/v2/orders/abc", server.uri());
                let error = rest_delete_with_retry(&RateLimitTracker::new(), || http.delete(&url))
                    .await
                    .unwrap_err();
                assert_eq!(
                    error,
                    OrderError::Rejected(ApiError::OrderAlreadyFullyFilled)
                );
            }
        }

        /// Whether `rl` still holds requests back after 50 ms.
        async fn holds_back(rl: &RateLimitTracker) -> bool {
            tokio::time::timeout(Duration::from_millis(50), rl.wait_if_blocked())
                .await
                .is_err()
        }

        /// The rate-limit headers of a response: `remaining`, and a reset 30 s ahead if `reset`.
        fn with_rate_limit(
            template: ResponseTemplate,
            remaining: u32,
            reset: bool,
        ) -> ResponseTemplate {
            let template = template.insert_header("x-ratelimit-remaining", remaining.to_string());
            if !reset {
                return template;
            }
            let now_secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            template.insert_header("x-ratelimit-reset", (now_secs + 30).to_string())
        }

        /// A response reporting no requests left holds every later request back until the reset;
        /// one with requests left, or with no reset to wait for, does not.
        #[tokio::test]
        async fn rest_with_retry_pauses_once_no_requests_remain() {
            for (remaining, reset, pauses) in [(0, true, true), (1, true, false), (0, false, false)]
            {
                let server = MockServer::start().await;
                Mock::given(method("GET"))
                    .and(path("/v2/account"))
                    .respond_with(with_rate_limit(
                        ResponseTemplate::new(200).set_body_json(serde_json::json!({})),
                        remaining,
                        reset,
                    ))
                    .mount(&server)
                    .await;

                let http = reqwest::Client::new();
                let rl = RateLimitTracker::new();
                let url = format!("{}/v2/account", server.uri());
                let _: serde_json::Value = rest_with_retry(&rl, || http.get(&url)).await.unwrap();
                assert_eq!(
                    holds_back(&rl).await,
                    pauses,
                    "remaining {remaining}, reset {reset}"
                );
            }
        }

        /// A reset further out than Alpaca's one-minute window holds requests back for a minute
        /// at most.
        #[tokio::test]
        async fn a_pause_lasts_a_minute_at_most() {
            tokio::time::pause();
            let now_secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let mut headers = reqwest::header::HeaderMap::new();
            headers.insert("x-ratelimit-remaining", "0".parse().unwrap());
            headers.insert(
                "x-ratelimit-reset",
                (now_secs + 3_600).to_string().parse().unwrap(),
            );
            let rl = RateLimitTracker::new();

            observe_rate_limit_remaining(&rl, &headers);
            assert!(holds_back(&rl).await);
            tokio::time::advance(Duration::from_secs(DEFAULT_RATE_LIMIT_DELAY_SECS)).await;
            assert!(!holds_back(&rl).await);
        }

        /// A cancel's response reporting no requests left holds later requests back too.
        #[tokio::test]
        async fn rest_delete_with_retry_pauses_once_no_requests_remain() {
            let server = MockServer::start().await;
            Mock::given(method("DELETE"))
                .and(path("/v2/orders/abc"))
                .respond_with(with_rate_limit(ResponseTemplate::new(204), 0, true))
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let url = format!("{}/v2/orders/abc", server.uri());
            rest_delete_with_retry(&rl, || http.delete(&url))
                .await
                .unwrap();
            assert!(holds_back(&rl).await);
        }

        /// An order Alpaca accepted (2xx) but whose response does not decode may be live, so it
        /// fails as status unknown (`Connectivity`), never as a rejection, and does not panic.
        #[tokio::test]
        async fn open_order_with_an_undecodable_2xx_response_is_status_unknown() {
            use crate::client::ExecutionClient;
            use crate::error::OrderError;
            use crate::order::request::{OrderRequestOpen, RequestOpen};
            use crate::order::state::{InactiveOrderState, OrderState};
            use crate::order::{
                OrderKey, OrderKind, TimeInForce,
                id::{ClientOrderId, StrategyId},
            };
            use rustrade_instrument::Side;
            use rustrade_instrument::exchange::ExchangeId;
            use rustrade_instrument::instrument::name::InstrumentNameExchange;

            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": 1 })),
                )
                .mount(&server)
                .await;

            let instrument = InstrumentNameExchange::new("AAPL");
            let order = client_for(&server)
                .open_order(OrderRequestOpen {
                    key: OrderKey {
                        exchange: ExchangeId::AlpacaBroker,
                        instrument: &instrument,
                        strategy: StrategyId::new("test-strategy"),
                        cid: ClientOrderId::new("test-cid"),
                    },
                    state: RequestOpen::new(
                        Side::Buy,
                        None,
                        Decimal::new(10, 0),
                        OrderKind::Market,
                        TimeInForce::ImmediateOrCancel,
                    ),
                })
                .await;

            assert!(
                matches!(
                    order.state,
                    OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Connectivity(
                        _
                    )))
                ),
                "{:?}",
                order.state
            );
        }

        /// A client whose REST requests time out after `timeout`, against `server`.
        fn client_timing_out_after(server: &MockServer, timeout: Duration) -> AlpacaClient {
            AlpacaClient::new(
                AlpacaConfig::with_base_url("test-key".into(), "test-secret".into(), server.uri())
                    .with_request_timeout(timeout),
            )
        }

        /// An answer slower than the request timeout, by far, so a test never waits for it.
        fn too_slow(response: ResponseTemplate) -> ResponseTemplate {
            response.set_delay(Duration::from_secs(30))
        }

        /// A read that Alpaca does not answer within the request timeout fails as a timeout,
        /// rather than waiting for an answer that may never come.
        #[tokio::test]
        async fn a_read_alpaca_does_not_answer_in_time_fails_as_a_timeout() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(too_slow(
                    ResponseTemplate::new(200).set_body_json(serde_json::json!([])),
                ))
                .mount(&server)
                .await;

            let result = client_timing_out_after(&server, Duration::from_millis(200))
                .fetch_open_orders(&[])
                .await;

            assert!(
                matches!(
                    result,
                    Err(UnindexedClientError::Connectivity(
                        ConnectivityError::Timeout
                    ))
                ),
                "{result:?}"
            );
        }

        /// An order whose answer does not arrive within the request timeout fails as a timeout,
        /// the connectivity error whose outcome is unknown: the order was sent and may be live.
        #[tokio::test]
        async fn an_order_alpaca_does_not_answer_in_time_fails_with_its_outcome_unknown() {
            use crate::client::ExecutionClient;
            use crate::order::request::{OrderRequestOpen, RequestOpen};
            use crate::order::state::{InactiveOrderState, OrderState};
            use crate::order::{OrderKind, TimeInForce};
            use rustrade_instrument::Side;

            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(too_slow(ResponseTemplate::new(200)))
                .mount(&server)
                .await;

            let instrument = InstrumentNameExchange::new("AAPL");
            let order = client_timing_out_after(&server, Duration::from_millis(200))
                .open_order(OrderRequestOpen {
                    key: OrderKey::new(
                        ExchangeId::AlpacaBroker,
                        &instrument,
                        StrategyId::new("test-strategy"),
                        ClientOrderId::new("test-cid"),
                    ),
                    state: RequestOpen::new(
                        Side::Buy,
                        None,
                        Decimal::new(10, 0),
                        OrderKind::Market,
                        TimeInForce::ImmediateOrCancel,
                    ),
                })
                .await;

            let OrderState::Inactive(InactiveOrderState::OpenFailed(error)) = &order.state else {
                panic!("expected OpenFailed, got {:?}", order.state);
            };
            assert_eq!(
                *error,
                OrderError::Connectivity(ConnectivityError::Timeout),
                "{error:?}"
            );
            assert!(error.is_outcome_unknown());
        }

        /// A cancel whose answer does not arrive within the request timeout fails as a timeout.
        #[tokio::test]
        async fn a_cancel_alpaca_does_not_answer_in_time_fails_as_a_timeout() {
            use crate::client::ExecutionClient;
            use crate::order::request::{OrderRequestCancel, RequestCancel};

            let server = MockServer::start().await;
            Mock::given(method("DELETE"))
                .and(path("/v2/orders/abc"))
                .respond_with(too_slow(ResponseTemplate::new(204)))
                .mount(&server)
                .await;

            let instrument = InstrumentNameExchange::new("AAPL");
            let cancel = client_timing_out_after(&server, Duration::from_millis(200))
                .cancel_order(OrderRequestCancel {
                    key: OrderKey::new(
                        ExchangeId::AlpacaBroker,
                        &instrument,
                        StrategyId::new("test-strategy"),
                        ClientOrderId::new("test-cid"),
                    ),
                    state: RequestCancel {
                        id: Some(VenueOrderId::Assigned(OrderId::new("abc"))),
                    },
                })
                .await;

            assert_eq!(
                cancel.state,
                Err(OrderError::Connectivity(ConnectivityError::Timeout)),
                "{cancel:?}"
            );
        }

        /// The request to cancel the order `id`, of AAPL.
        fn cancel_of<'a>(
            instrument: &'a InstrumentNameExchange,
            id: &str,
        ) -> crate::order::request::OrderRequestCancel<ExchangeId, &'a InstrumentNameExchange>
        {
            crate::order::request::OrderRequestCancel {
                key: OrderKey::new(
                    ExchangeId::AlpacaBroker,
                    instrument,
                    StrategyId::new("test-strategy"),
                    ClientOrderId::new("test-cid"),
                ),
                state: crate::order::request::RequestCancel {
                    id: Some(VenueOrderId::Assigned(OrderId::new(id))),
                },
            }
        }

        /// Answer the one cancel of the order `id` with `answer`.
        async fn mount_cancel(server: &MockServer, id: &str, answer: impl Respond + 'static) {
            Mock::given(method("DELETE"))
                .and(path(format!("/v2/orders/{id}")))
                .respond_with(answer)
                .expect(1)
                .mount(server)
                .await;
        }

        /// A cancel is recorded before it is sent, so a `canceled` on the stream that overtakes
        /// the DELETE's answer is read as asked for, and the record stands once Alpaca has
        /// accepted it.
        #[tokio::test]
        async fn a_cancel_is_recorded_before_it_is_sent_and_stands_once_accepted() {
            use crate::client::ExecutionClient;
            use std::sync::atomic::{AtomicBool, Ordering};

            let server = MockServer::start().await;
            let client = client_for(&server);
            // Read when Alpaca receives the DELETE, before it answers.
            let recorded_when_sent = Arc::new(AtomicBool::new(false));
            let (cancels, seen) = (client.cancels.clone(), recorded_when_sent.clone());
            mount_cancel(&server, "id-1", move |_: &Request| {
                seen.store(cancels.contains("id-1"), Ordering::SeqCst);
                ResponseTemplate::new(204)
            })
            .await;
            assert!(!client.cancels.contains("id-1"));

            let instrument = InstrumentNameExchange::new("AAPL");
            let cancel = client.cancel_order(cancel_of(&instrument, "id-1")).await;

            assert!(cancel.state.is_ok(), "{cancel:?}");
            assert!(recorded_when_sent.load(Ordering::SeqCst), "recorded first");
            assert!(client.cancels.contains("id-1"), "recorded once accepted");
        }

        /// The record is held while the DELETE is in flight, so the stream's `canceled` reads
        /// `Requested` even when it arrives before the DELETE's answer.
        #[tokio::test]
        async fn a_canceled_event_that_overtakes_the_cancels_answer_reads_requested() {
            use crate::client::ExecutionClient;
            use crate::client::alpaca::tests::end_reported;

            let server = MockServer::start().await;
            let client = client_for(&server);
            mount_cancel(
                &server,
                "id-1",
                ResponseTemplate::new(204).set_delay(Duration::from_millis(500)),
            )
            .await;

            let instrument = InstrumentNameExchange::new("AAPL");
            let sending = {
                let client = client.clone();
                tokio::spawn(
                    async move { client.cancel_order(cancel_of(&instrument, "id-1")).await },
                )
            };
            let started = tokio::time::Instant::now();
            while !client.cancels.contains("id-1") {
                assert!(
                    started.elapsed() < Duration::from_secs(5),
                    "the cancel is recorded"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(!sending.is_finished(), "recorded before the answer arrived");
            assert_eq!(
                end_reported("canceled", "canceled", "id-1", &client.cancels),
                ("cancel", Some(EndReason::Requested))
            );

            let cancel = sending.await.unwrap();
            assert!(cancel.state.is_ok(), "{cancel:?}");
        }

        /// A cancel Alpaca refuses was not carried out, so it is not recorded, and a `canceled`
        /// that follows (by another session, or Alpaca) reads no reason. A record an earlier
        /// request left stands.
        #[tokio::test]
        async fn a_cancel_alpaca_refuses_is_not_recorded() {
            use crate::client::ExecutionClient;

            let body = |code: i64, message: &str| {
                ResponseTemplate::new(if code == 40410000 { 404 } else { 422 })
                    .set_body_json(serde_json::json!({"code": code, "message": message}))
            };
            let refusals = [
                (
                    "filled",
                    body(42210000, r#"order is already in "filled" state"#),
                ),
                ("not cancelable", body(42210000, "order not cancelable")),
                ("unknown order", body(40410000, "order not found for id-1")),
            ];
            let instrument = InstrumentNameExchange::new("AAPL");
            for (case, refusal) in refusals {
                for earlier in [false, true] {
                    let server = MockServer::start().await;
                    let client = client_for(&server);
                    mount_cancel(&server, "id-1", refusal.clone()).await;
                    if earlier {
                        drop(client.cancels.request("id-1".into()));
                    }

                    let cancel = client.cancel_order(cancel_of(&instrument, "id-1")).await;

                    assert!(
                        matches!(cancel.state, Err(OrderError::Rejected(_))),
                        "{case}: {cancel:?}"
                    );
                    assert_eq!(
                        client.cancels.contains("id-1"),
                        earlier,
                        "{case}, an earlier request: {earlier}"
                    );
                }
            }
        }

        /// A cancel whose outcome is unknown stays recorded, as Alpaca may have carried it out: a
        /// server error, and a request that timed out.
        #[tokio::test]
        async fn a_cancel_with_an_unknown_outcome_stays_recorded() {
            use crate::client::ExecutionClient;

            let instrument = InstrumentNameExchange::new("AAPL");

            let server = MockServer::start().await;
            let client = client_for(&server);
            mount_cancel(
                &server,
                "id-1",
                ResponseTemplate::new(500).set_body_json(serde_json::json!({"message": "oops"})),
            )
            .await;
            let cancel = client.cancel_order(cancel_of(&instrument, "id-1")).await;
            assert!(
                matches!(cancel.state, Err(OrderError::Connectivity(_))),
                "a server error is not a refusal: {cancel:?}"
            );
            assert!(client.cancels.contains("id-1"), "after a 5xx");

            let server = MockServer::start().await;
            let client = client_timing_out_after(&server, Duration::from_millis(200));
            mount_cancel(&server, "id-1", too_slow(ResponseTemplate::new(204))).await;
            let cancel = client.cancel_order(cancel_of(&instrument, "id-1")).await;
            assert_eq!(
                cancel.state,
                Err(OrderError::Connectivity(ConnectivityError::Timeout))
            );
            assert!(client.cancels.contains("id-1"), "after a timeout");
        }

        /// A cancel whose future the caller drops before its answer, as the order manager does on
        /// its own timeout, stays recorded, as Alpaca may have taken it.
        #[tokio::test]
        async fn a_cancel_whose_future_is_dropped_before_its_answer_stays_recorded() {
            use crate::client::ExecutionClient;

            let instrument = InstrumentNameExchange::new("AAPL");
            let server = MockServer::start().await;
            let client = client_for(&server);
            mount_cancel(&server, "id-1", too_slow(ResponseTemplate::new(204))).await;

            let dropped = tokio::time::timeout(
                Duration::from_millis(200),
                client.cancel_order(cancel_of(&instrument, "id-1")),
            )
            .await;
            assert!(
                dropped.is_err(),
                "the answer comes after the caller gave up"
            );
            assert!(client.cancels.contains("id-1"));
        }

        /// A mock server that would accept anything, and so records whether a redirect to it was
        /// followed.
        async fn redirect_target() -> MockServer {
            let target = MockServer::start().await;
            Mock::given(wiremock::matchers::any())
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
                .mount(&target)
                .await;
            target
        }

        /// The message of an [`ApiError::RequestRejected`], or a panic naming what came instead.
        fn rejected_request<A: std::fmt::Debug, I: std::fmt::Debug>(
            error: &ApiError<A, I>,
        ) -> &str {
            match error {
                ApiError::RequestRejected(message) => message,
                other => panic!("expected RequestRejected, got {other:?}"),
            }
        }

        /// An order answered with a redirect to another host is refused unplaced, and the client
        /// does not follow it, so its key and secret never reach that host. A 307 keeps the
        /// method, so a followed one would re-send the order there.
        #[tokio::test]
        async fn an_order_answered_with_a_redirect_is_rejected_and_not_followed() {
            use crate::client::ExecutionClient;
            use crate::order::request::{OrderRequestOpen, RequestOpen};
            use crate::order::state::{InactiveOrderState, OrderState};
            use crate::order::{OrderKind, TimeInForce};
            use rustrade_instrument::Side;

            let server = MockServer::start().await;
            let target = redirect_target().await;
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(307).insert_header(
                    "location",
                    format!("{}/v2/orders?token=hush#part", target.uri()),
                ))
                .mount(&server)
                .await;

            let instrument = InstrumentNameExchange::new("AAPL");
            let order = client_for(&server)
                .open_order(OrderRequestOpen {
                    key: OrderKey::new(
                        ExchangeId::AlpacaBroker,
                        &instrument,
                        StrategyId::new("test-strategy"),
                        ClientOrderId::new("test-cid"),
                    ),
                    state: RequestOpen::new(
                        Side::Buy,
                        None,
                        Decimal::new(10, 0),
                        OrderKind::Market,
                        TimeInForce::ImmediateOrCancel,
                    ),
                })
                .await;

            let OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(error))) =
                &order.state
            else {
                panic!("expected OpenFailed(Rejected), got {:?}", order.state);
            };
            let message = rejected_request(error);
            assert!(
                message.contains("307")
                    && message.contains(&format!("{}/v2/orders;", target.uri())),
                "{message}"
            );
            assert!(
                !message.contains("hush") && !message.contains("part"),
                "{message}"
            );
            assert!(
                target.received_requests().await.unwrap().is_empty(),
                "the redirect was followed"
            );
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        }

        /// A cancel answered with a redirect is refused, and not followed.
        #[tokio::test]
        async fn a_cancel_answered_with_a_redirect_is_rejected_and_not_followed() {
            use crate::client::ExecutionClient;
            use crate::order::request::{OrderRequestCancel, RequestCancel};

            let server = MockServer::start().await;
            let target = redirect_target().await;
            Mock::given(method("DELETE"))
                .and(path("/v2/orders/abc"))
                .respond_with(
                    ResponseTemplate::new(301)
                        .insert_header("location", format!("{}/v2/orders/abc", target.uri())),
                )
                .mount(&server)
                .await;

            let instrument = InstrumentNameExchange::new("AAPL");
            let cancel = client_for(&server)
                .cancel_order(OrderRequestCancel {
                    key: OrderKey::new(
                        ExchangeId::AlpacaBroker,
                        &instrument,
                        StrategyId::new("test-strategy"),
                        ClientOrderId::new("test-cid"),
                    ),
                    state: RequestCancel {
                        id: Some(VenueOrderId::Assigned(OrderId::new("abc"))),
                    },
                })
                .await;

            let Err(OrderError::Rejected(error)) = &cancel.state else {
                panic!("expected Rejected, got {:?}", cancel.state);
            };
            assert!(rejected_request(error).contains("301"), "{error:?}");
            assert!(target.received_requests().await.unwrap().is_empty());
        }

        /// Every 3xx is refused, a relative `Location` is resolved against the request's URL, and
        /// the target is named without its query, fragment or user info.
        #[tokio::test]
        async fn a_redirects_target_is_named_without_its_query_fragment_or_user_info() {
            let server = MockServer::start().await;
            let cases = [
                (
                    300,
                    Some("/v2/elsewhere?k=v#f".to_owned()),
                    format!("{}/v2/elsewhere;", server.uri()),
                ),
                (
                    302,
                    Some("https://user:pw@other.example/x?k=v".to_owned()),
                    "https://other.example/x;".to_owned(),
                ),
                (303, None, "without a usable Location".to_owned()),
                (
                    308,
                    Some("http://[bad".to_owned()),
                    "without a usable Location".to_owned(),
                ),
                (
                    399,
                    Some("/v2/far".to_owned()),
                    format!("{}/v2/far;", server.uri()),
                ),
            ];
            let http = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap();
            let rl = RateLimitTracker::new();
            for (status, location, expected) in cases {
                server.reset().await;
                let response = ResponseTemplate::new(status);
                let response = match &location {
                    Some(location) => response.insert_header("location", location.as_str()),
                    None => response,
                };
                Mock::given(method("GET"))
                    .and(path("/v2/account"))
                    .respond_with(response)
                    .mount(&server)
                    .await;

                let url = format!("{}/v2/account", server.uri());
                let error = rest_with_retry::<serde_json::Value>(&rl, || http.get(&url))
                    .await
                    .unwrap_err();

                let UnindexedClientError::Api(error) = &error else {
                    panic!("{status}: expected Api, got {error:?}");
                };
                let message = rejected_request(error);
                assert!(
                    message.contains(&status.to_string()) && message.contains(&expected),
                    "{status}: {message}"
                );
                for secret in ["k=v", "user", "pw", "#f"] {
                    assert!(!message.contains(secret), "{status}: {message}");
                }
                assert_eq!(
                    server.received_requests().await.unwrap().len(),
                    1,
                    "{status}"
                );
            }
        }

        /// A request that fails in transport for another reason than the timeout, here a refused
        /// connection, stays a socket error naming its cause, within the timeout.
        #[tokio::test]
        async fn a_request_refused_in_transport_is_a_socket_error_not_a_timeout() {
            use crate::client::ExecutionClient;

            let (_refusing, addr) = crate::client::test_refusing::refusing_addr();
            let client = AlpacaClient::new(
                AlpacaConfig::with_base_url(
                    "test-key".into(),
                    "test-secret".into(),
                    format!("http://{addr}"),
                )
                .with_request_timeout(Duration::from_secs(5)),
            );

            let result = client.fetch_open_orders(&[]).await;

            let Err(UnindexedClientError::Connectivity(ConnectivityError::Socket(message))) =
                &result
            else {
                panic!("expected a socket error, got {result:?}");
            };
            assert!(
                message.starts_with("Alpaca REST request failed: "),
                "{message}"
            );
        }

        /// A 403 refusal, or a 422 refused short, reaches the order's state as the refusal it is,
        /// with Alpaca's code, and a 403 without a code (a wrong key) as an authentication failure.
        #[tokio::test]
        async fn open_order_reports_a_403_by_its_code() {
            use crate::client::ExecutionClient;
            use crate::error::OrderError;
            use crate::order::request::{OrderRequestOpen, RequestOpen};
            use crate::order::state::{InactiveOrderState, OrderState};
            use crate::order::{
                OrderKey, OrderKind, TimeInForce,
                id::{ClientOrderId, StrategyId},
            };
            use rustrade_instrument::Side;
            use rustrade_instrument::exchange::ExchangeId;
            use rustrade_instrument::instrument::name::InstrumentNameExchange;

            async fn open_against(
                status: u16,
                body: serde_json::Value,
            ) -> OrderState<AssetNameExchange, InstrumentNameExchange> {
                let server = MockServer::start().await;
                Mock::given(method("POST"))
                    .and(path("/v2/orders"))
                    .respond_with(ResponseTemplate::new(status).set_body_json(body))
                    .mount(&server)
                    .await;
                let instrument = InstrumentNameExchange::new("AAPL");
                client_for(&server)
                    .open_order(OrderRequestOpen {
                        key: OrderKey {
                            exchange: ExchangeId::AlpacaBroker,
                            instrument: &instrument,
                            strategy: StrategyId::new("test-strategy"),
                            cid: ClientOrderId::new("test-cid"),
                        },
                        state: RequestOpen::new(
                            Side::Sell,
                            None,
                            Decimal::new(10, 0),
                            OrderKind::Market,
                            TimeInForce::ImmediateOrCancel,
                        ),
                    })
                    .await
                    .state
            }

            let rejected =
                |state: &OrderState<AssetNameExchange, InstrumentNameExchange>| match state {
                    OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
                        e,
                    ))) => e.clone(),
                    other => panic!("expected a rejection, got {other:?}"),
                };

            let state = open_against(
                403,
                serde_json::json!({
                    "code": 40310000,
                    "message": "insufficient buying power"
                }),
            )
            .await;
            assert_eq!(
                rejected(&state),
                ApiError::BalanceInsufficient(None, "40310000 insufficient buying power".into())
            );

            let state = open_against(
                403,
                serde_json::json!({
                    "code": 40310000,
                    "message": "account is not allowed to short"
                }),
            )
            .await;
            assert_eq!(
                rejected(&state),
                ApiError::BorrowRejected(BorrowReject::new(
                    BorrowRejectReason::BorrowDisabled,
                    Some("40310000".into()),
                    "account is not allowed to short".into(),
                ))
            );

            // Which status Alpaca gives a non-shortable asset is unconfirmed; a 422 is read too.
            let state = open_against(
                422,
                serde_json::json!({
                    "code": 42210000,
                    "message": "asset XYZ cannot be sold short"
                }),
            )
            .await;
            assert_eq!(
                rejected(&state),
                ApiError::BorrowRejected(BorrowReject::new(
                    BorrowRejectReason::NotShortable,
                    Some("42210000".into()),
                    "asset XYZ cannot be sold short".into(),
                ))
            );

            let state = open_against(403, serde_json::json!({ "message": "forbidden." })).await;
            assert!(
                matches!(rejected(&state), ApiError::Unauthenticated(_)),
                "{state:?}"
            );
        }

        /// The bracket path maps an accepted (2xx) but unreadable response the same way: the
        /// parent fails as status unknown (`Connectivity`), never as a rejection.
        #[tokio::test]
        async fn open_bracket_order_with_an_undecodable_2xx_response_is_status_unknown() {
            use crate::error::OrderError;
            use crate::order::state::{InactiveOrderState, OrderState};
            use rustrade_instrument::instrument::name::InstrumentNameExchange;

            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": 1 })),
                )
                .mount(&server)
                .await;

            let result = client_for(&server)
                .open_bracket_order(AlpacaBracketOrderRequest::new(
                    InstrumentNameExchange::new("SPY"),
                    crate::order::id::StrategyId::new("test"),
                    crate::order::id::ClientOrderId::new("test-bracket"),
                    Side::Buy,
                    Decimal::ONE,
                    Decimal::new(100, 0),
                    Decimal::new(120, 0),
                    Decimal::new(90, 0),
                    TimeInForce::GoodUntilCancelled { post_only: false },
                ))
                .await;

            assert!(
                matches!(
                    result.parent.state,
                    OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Connectivity(
                        _
                    )))
                ),
                "{:?}",
                result.parent.state
            );
        }

        // -----------------------------------------------------------------------
        // recover_fills — what a recovered fill reports, and how it is keyed
        // -----------------------------------------------------------------------
        //
        // These drive `recover_fills` itself rather than re-deriving its arithmetic in the test.
        // A key that is correct in isolation is worth nothing if the function does not produce it.

        /// The disconnect anchor the recovery tests read from.
        fn recovery_after() -> Timestamp {
            "2025-01-01T00:00:00Z".parse().expect("valid time")
        }

        /// The deadline the recovery tests that call `recover_fills` give it: 30 s from now, so
        /// its orders listing has 10 s.
        fn recovery_deadline() -> tokio::time::Instant {
            tokio::time::Instant::now() + Duration::from_secs(30)
        }

        /// One FILL activity as Alpaca serves it. `cum_qty` is omitted entirely when `None`, which
        /// is how the pre-existing fallback path is reached.
        fn activity_json(
            id: &str,
            order_id: &str,
            qty: &str,
            cum_qty: Option<&str>,
        ) -> serde_json::Value {
            let mut v = serde_json::json!({
                "id": id,
                "order_id": order_id,
                "symbol": "SPY",
                "side": "buy",
                "price": "100.00",
                "qty": qty,
                "transaction_time": "2025-04-18T14:30:00Z"
            });
            if let Some(c) = cum_qty {
                v["cum_qty"] = serde_json::Value::String(c.to_string());
            }
            v
        }

        /// The manager clears its reconnect failures only once a connection outlives a heartbeat
        /// window. A connection the server accepts and closes at once is a failure like any
        /// other, so the waits between such reconnects grow, and a server doing so to every
        /// connection exhausts the budget.
        #[tokio::test(start_paused = true)]
        async fn the_reconnect_budget_resets_only_once_a_connection_proves_stable() {
            use futures::{SinkExt as _, StreamExt as _};
            use tokio_tungstenite::tungstenite::Message;

            // The third connection receives pings past the heartbeat window; the fourth stays open.
            const STABLE: Duration = Duration::from_secs(HEARTBEAT_TIMEOUT_SECS + 3);
            const DROPPED: Duration = Duration::from_millis(100);
            let lifetime = |n: usize| match n {
                0 | 1 => Some(DROPPED),
                2 => Some(STABLE),
                _ => None,
            };

            // A WS server that authorises and acknowledges the listen, pings every second so the
            // heartbeat holds, and closes the `n`th connection `lifetime(n)` after its listen.
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_url = format!("ws://{}", listener.local_addr().unwrap());
            let listens = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let seen = Arc::clone(&listens);
            tokio::spawn(async move {
                let mut connections = 0..;
                while let Ok((stream, _)) = listener.accept().await {
                    // Without it, a frame can wait in the kernel for the client's delayed ACK,
                    // which is real time the paused clock does not wait for.
                    stream.set_nodelay(true).unwrap();
                    let seen = Arc::clone(&seen);
                    let lifetime = connections.next().and_then(lifetime);
                    tokio::spawn(async move {
                        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                            return;
                        };
                        for answer in [
                            r#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#,
                            r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#,
                        ] {
                            let Some(Ok(_)) = ws.next().await else {
                                return;
                            };
                            if ws.send(Message::text(answer)).await.is_err() {
                                return;
                            }
                        }
                        seen.lock().push(tokio::time::Instant::now());
                        let closes = async {
                            match lifetime {
                                Some(after) => tokio::time::sleep(after).await,
                                None => std::future::pending().await,
                            }
                        };
                        tokio::pin!(closes);
                        let mut pings = tokio::time::interval(Duration::from_secs(1));
                        loop {
                            tokio::select! {
                                () = &mut closes => {
                                    let _ = ws.close(None).await;
                                    return;
                                }
                                _ = pings.tick() => {
                                    if ws.send(Message::Ping(Default::default())).await.is_err() {
                                        return;
                                    }
                                }
                                message = ws.next() => {
                                    if !matches!(message, Some(Ok(_))) {
                                        return;
                                    }
                                }
                            }
                        }
                    });
                }
            });
            // REST answers nothing, so each reconnect's recovery fails at once. It is served on
            // this runtime, so the paused clock measures the waits exactly.
            let rest_url = crate::client::test_http::serve(|_, _| (404, String::new())).await;
            let mut config = AlpacaConfig::with_base_url("key".into(), "secret".into(), rest_url);
            config.ws_url_override = Some(ws_url);
            let (tx, _rx) = mpsc::unbounded_channel();
            tokio::spawn(connection_manager(
                tx,
                new_dedup_cache(),
                Arc::new(config),
                reqwest::Client::new(),
                Arc::new(RateLimitTracker::new()),
                KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
                PlacedOrders::default(),
                CancelsRequested::default(),
                Amends::default(),
                Vec::new(),
                None,
            ));

            let deadline = tokio::time::Instant::now() + STABLE + Duration::from_secs(15);
            while listens.lock().len() < 4 {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "{} connections",
                    listens.lock().len()
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            // On the paused clock each wait is exact. Not reset by the second connection's
            // handshake: its close waits the second backoff. Reset by the third connection's
            // stability timer: its close waits the first backoff again, not the third.
            let initial = BackoffLimits::ACCOUNT_STREAM.initial;
            let waits: Vec<_> = listens.lock().windows(2).map(|w| w[1] - w[0]).collect();
            assert_eq!(
                waits,
                [DROPPED + initial, DROPPED + 2 * initial, STABLE + initial],
                "the waits between listens"
            );
        }

        /// A reconnect whose connects all fail waits out every backoff and only then ends the
        /// stream, reporting the whole budget as spent.
        #[tokio::test(start_paused = true)]
        async fn failed_connects_end_the_stream_once_the_budget_is_spent() {
            // Every connect is refused.
            let (_refusing, addr) = crate::client::test_refusing::refusing_addr();
            let ws_url = format!("ws://{addr}");
            let mut config = AlpacaConfig::paper("key".into(), "secret".into());
            config.ws_url_override = Some(ws_url);
            let (tx, mut rx) = mpsc::unbounded_channel();
            let started = tokio::time::Instant::now();

            connection_manager(
                tx,
                new_dedup_cache(),
                Arc::new(config),
                reqwest::Client::new(),
                Arc::new(RateLimitTracker::new()),
                KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
                PlacedOrders::default(),
                CancelsRequested::default(),
                Amends::default(),
                Vec::new(),
                None,
            )
            .await;

            let Ok(event) = rx.try_recv() else {
                panic!("the stream ended without reporting why");
            };
            let AccountEventKind::StreamTerminated(
                StreamTerminationReason::ReconnectBudgetExhausted {
                    attempts,
                    last_error,
                },
            ) = event.kind
            else {
                panic!("unexpected event: {event:?}");
            };
            assert_eq!(attempts, BackoffLimits::ACCOUNT_STREAM.max_attempts);
            assert!(
                !last_error.is_empty(),
                "the last connect failure is reported"
            );
            // 1 + 2 + 4 + 8 + 16 s, then 30 s for each of the five attempts left.
            assert!(
                started.elapsed() >= Duration::from_secs(181),
                "{:?}",
                started.elapsed()
            );
            assert!(rx.try_recv().is_err(), "nothing follows the termination");
        }

        /// A reconnect reads the missed fills from Alpaca's time at the last message, as the
        /// stream's events showed it: with this host's clock two minutes ahead of Alpaca's, the
        /// read starts at Alpaca's time, not this host's, so the fills Alpaca stamped during the
        /// outage are read.
        #[tokio::test]
        async fn a_reconnect_reads_missed_fills_from_alpacas_time_when_the_host_is_ahead() {
            use futures::{SinkExt as _, StreamExt as _};
            use tokio_tungstenite::tungstenite::Message;

            // Alpaca's clock reads two minutes behind this host's.
            let stamped = Timestamp::now() - SignedDuration::from_secs(120);
            let update = format!(
                r#"{{"stream":"trade_updates","data":{{"event":"new","timestamp":"{}","order":{{"id":"id-a","client_order_id":"a","symbol":"SPY","qty":"2","filled_qty":"0","side":"buy","type":"limit","time_in_force":"gtc","limit_price":"100","status":"new"}}}}}}"#,
                rfc3339_millis(stamped)
            );

            // A WS server that authorises and acknowledges the listen, sends the first
            // connection the update and closes it, and keeps the second open.
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_url = format!("ws://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                let mut connections = 0..;
                while let Ok((stream, _)) = listener.accept().await {
                    let first = connections.next() == Some(0);
                    let update = update.clone();
                    tokio::spawn(async move {
                        let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                            return;
                        };
                        for answer in [
                            r#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#,
                            r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#,
                        ] {
                            let Some(Ok(_)) = ws.next().await else {
                                return;
                            };
                            if ws.send(Message::text(answer)).await.is_err() {
                                return;
                            }
                        }
                        if first {
                            let _ = ws.send(Message::text(update)).await;
                            let _ = ws.close(None).await;
                        }
                        while let Some(Ok(_)) = ws.next().await {}
                    });
                }
            });
            let rest = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
                .mount(&rest)
                .await;
            let mut config = AlpacaConfig::with_base_url("key".into(), "secret".into(), rest.uri());
            config.ws_url_override = Some(ws_url);
            let (tx, _rx) = mpsc::unbounded_channel();
            let task = tokio::spawn(connection_manager(
                tx,
                new_dedup_cache(),
                Arc::new(config),
                reqwest::Client::new(),
                Arc::new(RateLimitTracker::new()),
                KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
                PlacedOrders::default(),
                CancelsRequested::default(),
                Amends::default(),
                Vec::new(),
                None,
            ));

            // Activities are read only on a reconnect, so the first read is the reconnect's.
            let after = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let requests = rest.received_requests().await.unwrap_or_default();
                    if let Some(after) = requests
                        .iter()
                        .filter(|request| request.url.path() == "/v2/account/activities")
                        .find_map(|request| {
                            request
                                .url
                                .query_pairs()
                                .find(|(key, _)| key == "after")
                                .map(|(_, after)| after.into_owned())
                        })
                    {
                        break after;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the reconnect reads the missed fills");
            let after = after.parse::<Timestamp>().unwrap();

            // Alpaca's time at the last message, less the lookback, and not this host's.
            let lookback = SignedDuration::from_millis(SIGNAL_RECOVERY_LOOKBACK_MS);
            assert!(
                after <= stamped + SignedDuration::from_secs(1) - lookback,
                "{after}"
            );
            assert!(
                after >= stamped - SignedDuration::from_secs(1) - lookback,
                "{after}"
            );

            task.abort();
        }

        /// Serve `activities` from a mock and run `recover_fills` against it, returning every
        /// event it forwarded.
        async fn drive_recover_fills_with(
            activities: Vec<serde_json::Value>,
            dedup: SharedDedupCache,
            known: &SharedKnownLiveOrders,
        ) -> Vec<UnindexedAccountEvent> {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(serde_json::Value::Array(activities)),
                )
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let (tx, mut rx) = mpsc::unbounded_channel();
            let outcome = recover_fills(
                &http,
                &rl,
                &[],
                &server.uri(),
                recovery_after(),
                &tx,
                &dedup,
                known,
                &OriginTracker::new(PlacedOrders::default()),
                recovery_deadline(),
            )
            .await;
            assert_eq!(outcome, Ok(()), "a full read leaves nothing unrecovered");
            drop(tx);

            let mut out = Vec::new();
            while let Ok(event) = rx.try_recv() {
                out.push(event);
            }
            out
        }

        async fn drive_recover_fills(
            activities: Vec<serde_json::Value>,
        ) -> Vec<UnindexedAccountEvent> {
            drive_recover_fills_with(
                activities,
                new_dedup_cache(),
                &KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
            )
            .await
        }

        /// Run `recover_fills` for every instrument against `server`, returning what it left
        /// unread and every event it forwarded.
        async fn recover_fills_from(
            server: &MockServer,
        ) -> (Result<(), UnreadFills>, Vec<UnindexedAccountEvent>) {
            recover_fills_with(server, &OriginTracker::new(PlacedOrders::default())).await
        }

        /// [`recover_fills_from`], knowing the origins `origins` knows.
        async fn recover_fills_with(
            server: &MockServer,
            origins: &OriginTracker,
        ) -> (Result<(), UnreadFills>, Vec<UnindexedAccountEvent>) {
            let (tx, mut rx) = mpsc::unbounded_channel();
            let outcome = recover_fills(
                &reqwest::Client::new(),
                &RateLimitTracker::new(),
                &[],
                &server.uri(),
                recovery_after(),
                &tx,
                &new_dedup_cache(),
                &KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
                origins,
                recovery_deadline(),
            )
            .await;
            drop(tx);
            (outcome, std::iter::from_fn(|| rx.try_recv().ok()).collect())
        }

        /// A recovery read that fails delivers nothing and leaves every fill since the disconnect
        /// unread, with the request's error.
        #[tokio::test]
        async fn a_failed_recovery_read_leaves_every_fill_since_the_disconnect_unread() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(ResponseTemplate::new(500).set_body_string("unavailable"))
                .mount(&server)
                .await;

            let (outcome, events) = recover_fills_from(&server).await;

            let Err(UnreadFills {
                start,
                reason: FillRecoveryFailure::Request(_),
            }) = outcome
            else {
                panic!("expected the request's failure, got {outcome:?}");
            };
            assert_eq!(start, recovery_after(), "from the disconnect");
            assert!(events.is_empty(), "nothing forwarded: {events:?}");
        }

        /// A recovery read that stops at the page cap delivers the fills it read, then leaves
        /// those from the millisecond of the last one on unread: Alpaca orders a millisecond's
        /// fills by id, so the cut may have passed over an earlier one in it. A last time that
        /// does not parse falls back to the latest that does, and none parsing to the disconnect.
        #[tokio::test]
        async fn a_truncated_recovery_read_delivers_what_it_read_and_leaves_the_rest_unread() {
            let time = |s: &str| s.parse::<Timestamp>().expect("valid time");
            // The page's other activities are at 14:30:00.
            let cases = [
                (
                    Some("2025-04-18T14:30:01.234567Z"),
                    time("2025-04-18T14:30:01.234Z"),
                ),
                (Some("not a time"), time("2025-04-18T14:30:00Z")),
                (None, recovery_after()),
            ];
            for (last_time, expected_start) in cases {
                let mut page = make_activities_json(ALPACA_MAX_ACTIVITIES, "act");
                let Some(activities) = page.as_array_mut() else {
                    panic!("an array of activities");
                };
                match last_time {
                    Some(last_time) => {
                        if let Some(last) = activities.last_mut() {
                            last["transaction_time"] =
                                serde_json::Value::String(last_time.to_string());
                        }
                    }
                    None => {
                        for activity in activities.iter_mut() {
                            activity["transaction_time"] =
                                serde_json::Value::String("not a time".to_string());
                        }
                    }
                }
                let server = MockServer::start().await;
                Mock::given(method("GET"))
                    .and(path("/v2/account/activities"))
                    .respond_with(ResponseTemplate::new(200).set_body_json(page))
                    .mount(&server)
                    .await;

                let (outcome, events) = recover_fills_from(&server).await;

                let fills_read = MAX_ACTIVITY_PAGES * ALPACA_MAX_ACTIVITIES;
                assert_eq!(
                    outcome,
                    Err(UnreadFills {
                        start: expected_start,
                        reason: FillRecoveryFailure::Truncated { fills_read },
                    }),
                    "last time {last_time:?}"
                );
                assert_eq!(events.len(), fills_read, "every fill read is forwarded");
            }
        }

        /// One account-wide read serves every instrument the stream covers, so one give-up names
        /// them all: the stream's list, or every instrument when it has none. It was read once.
        #[test]
        fn a_fill_recovery_give_up_covers_every_instrument_the_stream_does() {
            let start = recovery_after();
            let end = start + SignedDuration::from_mins(5);
            let spy = InstrumentNameExchange::new("SPY");
            let qqq = InstrumentNameExchange::new("QQQ");
            let cases = [
                (vec![], FillRecoveryScope::AllInstruments),
                (
                    vec![spy.clone(), qqq.clone()],
                    FillRecoveryScope::Instruments(vec![spy, qqq]),
                ),
            ];
            for (instruments, scope) in cases {
                let reason = FillRecoveryFailure::TimedOut { timeout_secs: 30 };
                let unread = UnreadFills {
                    start,
                    reason: reason.clone(),
                };
                assert_eq!(
                    fill_recovery_gave_up(&instruments, unread, end),
                    UnindexedAccountEvent::new(
                        ExchangeId::AlpacaBroker,
                        AccountEventKind::FillRecoveryGaveUp(FillRecoveryGap::new(
                            scope, start, end, 1, reason,
                        )),
                    )
                );
            }
        }

        /// A truncated read can return fills stamped after the moment recovery began, by a venue
        /// clock ahead of this host's. The give-up is still sent, its span ending at its start
        /// rather than before it.
        #[test]
        fn a_read_that_reached_past_the_recovery_start_still_reports() {
            let end = recovery_after();
            let start = end + SignedDuration::from_secs(1);
            let unread = UnreadFills {
                start,
                reason: FillRecoveryFailure::Truncated { fills_read: 5_000 },
            };
            let event = fill_recovery_gave_up(&[], unread, end);
            let AccountEventKind::FillRecoveryGaveUp(gave_up) = event.kind else {
                panic!("expected FillRecoveryGaveUp, got {event:?}");
            };
            assert_eq!((gave_up.start, gave_up.end), (start, start));
        }

        /// Run `recover_fills_or_report` for `instruments` against `server` within `timeout`,
        /// returning every event it sent.
        async fn recover_fills_or_report_from(
            server: &MockServer,
            instruments: &[InstrumentNameExchange],
            timeout: Duration,
        ) -> Vec<UnindexedAccountEvent> {
            let (tx, mut rx) = mpsc::unbounded_channel();
            recover_fills_or_report(
                &reqwest::Client::new(),
                &RateLimitTracker::new(),
                instruments,
                &server.uri(),
                recovery_after(),
                Timestamp::now(),
                timeout,
                &tx,
                &new_dedup_cache(),
                &KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
                &OriginTracker::new(PlacedOrders::default()),
            )
            .await;
            drop(tx);
            std::iter::from_fn(|| rx.try_recv().ok()).collect()
        }

        /// A recovery that times out forwards nothing and reports every fill since the disconnect,
        /// for the stream's instruments.
        #[tokio::test]
        async fn a_timed_out_recovery_reports_every_fill_since_the_disconnect() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!([]))
                        .set_delay(Duration::from_secs(3_600)),
                )
                .mount(&server)
                .await;
            let spy = InstrumentNameExchange::new("SPY");

            let events = recover_fills_or_report_from(
                &server,
                std::slice::from_ref(&spy),
                Duration::from_millis(50),
            )
            .await;

            let [event] = events.as_slice() else {
                panic!("only the give-up is sent: {events:?}");
            };
            let AccountEventKind::FillRecoveryGaveUp(gave_up) = &event.kind else {
                panic!("expected FillRecoveryGaveUp, got {event:?}");
            };
            assert_eq!(gave_up.scope, FillRecoveryScope::Instruments(vec![spy]));
            assert_eq!(gave_up.start, recovery_after(), "from the disconnect");
            assert!(gave_up.end >= gave_up.start);
            assert_eq!(gave_up.attempts, 1);
            assert!(
                matches!(gave_up.reason, FillRecoveryFailure::TimedOut { .. }),
                "{:?}",
                gave_up.reason
            );
        }

        /// A truncated recovery sends every fill it read before the give-up, so a consumer sees the
        /// report after what was delivered.
        #[tokio::test]
        async fn a_truncated_recovery_reports_after_the_fills_it_read() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(make_activities_json(ALPACA_MAX_ACTIVITIES, "act")),
                )
                .mount(&server)
                .await;

            let events = recover_fills_or_report_from(&server, &[], Duration::from_secs(30)).await;

            let Some((last, fills)) = events.split_last() else {
                panic!("events are sent");
            };
            assert_eq!(fills.len(), MAX_ACTIVITY_PAGES * ALPACA_MAX_ACTIVITIES);
            assert!(
                fills
                    .iter()
                    .all(|event| matches!(event.kind, AccountEventKind::Trade(_))),
                "every fill comes first"
            );
            let AccountEventKind::FillRecoveryGaveUp(gave_up) = &last.kind else {
                panic!("the give-up comes last, got {last:?}");
            };
            assert_eq!(gave_up.scope, FillRecoveryScope::AllInstruments);
            assert!(matches!(
                gave_up.reason,
                FillRecoveryFailure::Truncated { .. }
            ));
        }

        /// A FILL activity's execution id is the part of its `id` after `::`; an id without one is
        /// taken whole.
        #[test]
        fn an_activity_id_names_its_execution_after_the_separator() {
            assert_eq!(
                activity_execution_id("20261005041849348::524b1902-817e-446c-825b-a9fcfebbc17e"),
                "524b1902-817e-446c-825b-a9fcfebbc17e"
            );
            assert_eq!(activity_execution_id("act-1"), "act-1");
            assert_eq!(
                activity_execution_id("20261005041849348::"),
                "20261005041849348::"
            );
        }

        /// One fill carries one `TradeId` however it is delivered: over the account stream, by
        /// reconnect recovery, and by `fetch_trades`. So a consumer reconciling with `fetch_trades`
        /// matches what the stream already delivered.
        #[tokio::test]
        async fn a_fill_has_one_trade_id_on_the_stream_in_recovery_and_from_fetch_trades() {
            use crate::client::ExecutionClient;

            let execution_id = "524b1902-817e-446c-825b-a9fcfebbc17e";
            let activity = activity_json(
                &format!("20250418103000000::{execution_id}"),
                "ord-1",
                "2",
                Some("2"),
            );

            let [streamed, _snapshot] = convert_trade_update(AlpacaTradeUpdate {
                event: SmolStr::new("fill"),
                execution_id: Some(execution_id),
                previous_execution_id: None,
                order: super::make_order_ws("ord-1", "SPY", "buy", "2"),
                price: Some("100.00"),
                qty: Some("2"),
                timestamp: Some("2025-04-18T14:30:00Z"),
            });
            let Some(streamed) = streamed else {
                panic!("a fill converts to a Trade");
            };

            let recovered = drive_recover_fills(vec![activity.clone()]).await;
            let [recovered] = recovered.as_slice() else {
                panic!("one fill recovered: {recovered:?}");
            };

            let server = serve_activities(vec![activity]).await;
            let Ok(fetched) = client_for(&server)
                .fetch_trades(recovery_after(), Timestamp::now(), &[])
                .await
            else {
                panic!("fetch_trades reads the activity");
            };
            let [fetched] = fetched.trades.as_slice() else {
                panic!("one fill fetched: {fetched:?}");
            };

            assert_eq!(trade_of(&streamed).id.0.as_str(), execution_id);
            assert_eq!(trade_of(recovered).id.0.as_str(), execution_id);
            assert_eq!(fetched.id.0.as_str(), execution_id);
        }

        // -----------------------------------------------------------------------
        // fetch_trades — bounded reads of a span, resumed by the caller
        // -----------------------------------------------------------------------

        fn time(s: &str) -> Timestamp {
            s.parse().expect("valid time")
        }

        /// Alpaca's activities endpoint over `activities`, which are sorted by id, as observed on
        /// paper: `after` matches an activity whose time, rounded down to the millisecond, is at
        /// or after it, `until` one whose rounded time is before it, and `page_token` resumes
        /// after the activity it names.
        struct ActivitiesVenue {
            activities: Vec<serde_json::Value>,
        }

        impl Respond for ActivitiesVenue {
            fn respond(&self, request: &Request) -> ResponseTemplate {
                let query: std::collections::HashMap<String, String> =
                    request.url.query_pairs().into_owned().collect();
                let bound = |name: &str| query.get(name).map(|s| time(s));
                let (after, until) = (bound("after"), bound("until"));
                let size: usize = query
                    .get("page_size")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(ALPACA_MAX_ACTIVITIES);
                let in_bounds = self.activities.iter().filter(|activity| {
                    let at =
                        floor_millis(time(activity["transaction_time"].as_str().expect("a time")));
                    after.is_none_or(|after| at >= after) && until.is_none_or(|until| at < until)
                });
                let page: Vec<_> = match query.get("page_token") {
                    Some(token) => in_bounds
                        .skip_while(|activity| activity["id"] != token.as_str())
                        .skip(1)
                        .take(size)
                        .cloned()
                        .collect(),
                    None => in_bounds.take(size).cloned().collect(),
                };
                ResponseTemplate::new(200).set_body_json(page)
            }
        }

        /// A FILL activity on `symbol` with id `id` at `transaction_time`.
        fn fill_at(id: &str, symbol: &str, transaction_time: Timestamp) -> serde_json::Value {
            serde_json::json!({
                "id": id,
                "order_id": format!("ord-{id}"),
                "symbol": symbol,
                "side": "buy",
                "price": "100.00",
                "qty": "1",
                "cum_qty": "1",
                "transaction_time": transaction_time.strftime("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
            })
        }

        async fn serve_activities(activities: Vec<serde_json::Value>) -> MockServer {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(ActivitiesVenue { activities })
                .mount(&server)
                .await;
            // The orders listing the fills join for their origins: none of Alpaca's own here.
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
                .mount(&server)
                .await;
            server
        }

        /// A non-trade activity of `activity_type` and `sub_type`, for `net_amount`, created at
        /// `created_at`.
        fn non_trade(
            id: &str,
            activity_type: &str,
            sub_type: Option<&str>,
            net_amount: &str,
            created_at: &str,
        ) -> serde_json::Value {
            let mut activity = serde_json::json!({
                "id": id, "activity_type": activity_type, "net_amount": net_amount,
                "created_at": created_at, "date": &created_at[..10], "currency": "USD",
                "status": "executed",
            });
            if let Some(sub_type) = sub_type {
                activity["activity_sub_type"] = serde_json::json!(sub_type);
            }
            activity
        }

        /// The query of every request `server` received.
        /// Each request's query, but for the lookups of whether an instrument is listed.
        async fn query_pairs(server: &MockServer) -> Vec<Vec<(String, String)>> {
            let Some(requests) = server.received_requests().await else {
                panic!("requests are recorded");
            };
            requests
                .iter()
                .filter(|request| {
                    let path = request.url.path();
                    !path.starts_with("/v2/assets/") && !path.starts_with("/v2/options/contracts/")
                })
                .map(|request| request.url.query_pairs().into_owned().collect())
                .collect()
        }

        #[tokio::test]
        async fn fetch_cash_flows_maps_each_activity_type_and_leaves_out_what_it_cannot_use() {
            let at = "2025-04-18T05:00:00Z";
            let mut fee = non_trade("fee", "FEE", Some("TAF"), "-0.02", at);
            fee["symbol"] = serde_json::json!("SPY");
            let mut canceled = non_trade("canceled", "FEE", Some("REG"), "-0.01", at);
            canceled["status"] = serde_json::json!("canceled");
            let mut no_amount = non_trade("no-amount", "FEE", None, "0", at);
            no_amount.as_object_mut().unwrap().remove("net_amount");
            let mut no_created_at = non_trade("no-time", "PTC", None, "-0.50", at);
            no_created_at.as_object_mut().unwrap().remove("created_at");
            let mut bad_time = non_trade("bad-time", "PTC", None, "-0.50", at);
            bad_time["created_at"] = serde_json::json!("not-a-time");
            let mut corrected = non_trade("correct", "PTC", None, "-0.40", at);
            corrected["status"] = serde_json::json!("correct");
            let mut euro = non_trade("euro", "PTR", None, "0.30", at);
            euro["currency"] = serde_json::json!("EUR");
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                    non_trade("mgn", "INT", Some("MGN"), "-12.50", at),
                    non_trade("int-paid", "INT", None, "-3.00", at),
                    non_trade("int-credit", "INT", Some("CDT"), "1.00", at),
                    fee,
                    canceled,
                    no_amount,
                    no_created_at,
                    bad_time,
                    corrected,
                    euro,
                    non_trade("late", "FEE", None, "-0.01", "2025-04-20T05:00:00Z"),
                ])))
                .mount(&server)
                .await;
            let client = client_for(&server);

            let read = client
                .fetch_cash_flows(time("2025-04-18T00:00:00Z"), time("2025-04-19T00:00:00Z"))
                .await
                .unwrap();

            assert_eq!(read.resume, None);
            let kinds: Vec<_> = read
                .flows
                .iter()
                .map(|flow| (flow.id.clone().unwrap().0.to_string(), flow.kind.clone()))
                .collect();
            let interest = CashFlowKind::MarginInterest {
                rate: None,
                principal: None,
                timing: None,
            };
            assert_eq!(
                kinds,
                [
                    ("mgn", interest.clone()),
                    ("int-paid", interest),
                    ("int-credit", CashFlowKind::Other("INT.CDT".into())),
                    ("fee", CashFlowKind::Other("FEE.TAF".into())),
                    ("correct", CashFlowKind::Other("PTC".into())),
                    ("euro", CashFlowKind::Rebate),
                ]
                .map(|(id, kind)| (id.to_owned(), kind))
            );
            let by_id = |id: &str| {
                read.flows
                    .iter()
                    .find(|flow| flow.id == Some(CashFlowId::new(id)))
                    .unwrap()
            };
            assert_eq!(by_id("mgn").amount, Decimal::new(-1250, 2));
            assert_eq!(by_id("mgn").asset, AssetNameExchange::new("USD"));
            assert_eq!(by_id("mgn").instrument, None);
            assert_eq!(by_id("mgn").time_exchange, time(at));
            assert_eq!(
                by_id("fee").instrument,
                Some(InstrumentNameExchange::new("SPY"))
            );
            assert_eq!(
                by_id("correct").amount,
                Decimal::new(-40, 2),
                "a correction is returned as it is"
            );
            assert_eq!(by_id("euro").asset, AssetNameExchange::new("EUR"));

            let queries = query_pairs(&server).await;
            let [query] = queries.as_slice() else {
                panic!("one request: {queries:?}");
            };
            assert!(
                query.contains(&("activity_types".into(), "INT,FEE,PTC,PTR".into())),
                "{query:?}"
            );
        }

        #[tokio::test]
        async fn fetch_trades_asks_for_fills_by_the_documented_parameter() {
            use crate::client::ExecutionClient;

            let server = serve_activities(Vec::new()).await;
            let client = client_for(&server);

            let read = client
                .fetch_trades(
                    time("2025-04-18T00:00:00Z"),
                    time("2025-04-19T00:00:00Z"),
                    &[],
                )
                .await
                .unwrap();

            assert!(read.trades.is_empty());
            let queries = query_pairs(&server).await;
            let [query] = queries.as_slice() else {
                panic!("one request: {queries:?}");
            };
            assert!(
                query.contains(&("activity_types".into(), "FILL".into())),
                "{query:?}"
            );
            assert!(
                !query.iter().any(|(name, _)| name == "activity_type"),
                "{query:?}"
            );
        }

        #[tokio::test]
        async fn fetch_cash_flows_reads_nothing_for_an_empty_span() {
            let server = MockServer::start().await;
            let client = client_for(&server);

            let read = client
                .fetch_cash_flows(time("2025-04-19T00:00:00Z"), time("2025-04-18T00:00:00Z"))
                .await
                .unwrap();

            assert!(read.flows.is_empty() && read.resume.is_none());
            assert!(query_pairs(&server).await.is_empty());
        }

        /// A span holding more activities than one call reads returns those it read and says
        /// where to read on from: the millisecond of the last one's creation.
        #[tokio::test]
        async fn fetch_cash_flows_that_stops_at_its_bound_says_where_to_read_on() {
            let base = time("2025-04-18T05:00:00Z");
            let activities: Vec<_> = (0..6_000_i64)
                .map(|n| {
                    let created = (base + SignedDuration::from_secs(n))
                        .strftime("%Y-%m-%dT%H:%M:%S%.6fZ")
                        .to_string();
                    non_trade(&format!("{n:017}::fee"), "FEE", None, "-0.01", &created)
                })
                .collect();
            // Every page answers in order after the token, as Alpaca pages by id.
            struct Paged(Vec<serde_json::Value>);
            impl Respond for Paged {
                fn respond(&self, request: &Request) -> ResponseTemplate {
                    let token = request
                        .url
                        .query_pairs()
                        .find(|(name, _)| name == "page_token")
                        .map(|(_, value)| value.into_owned());
                    let page: Vec<_> = self
                        .0
                        .iter()
                        .skip_while(|activity| {
                            token
                                .as_deref()
                                .is_some_and(|token| activity["id"] != token)
                        })
                        .skip(usize::from(token.is_some()))
                        .take(ALPACA_MAX_ACTIVITIES)
                        .cloned()
                        .collect();
                    ResponseTemplate::new(200).set_body_json(page)
                }
            }
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(Paged(activities))
                .mount(&server)
                .await;
            let client = client_for(&server);

            let read = client
                .fetch_cash_flows(base, base + SignedDuration::from_hours(24))
                .await
                .unwrap();

            assert_eq!(read.flows.len(), 5_000);
            assert_eq!(read.resume, Some(base + SignedDuration::from_secs(4_999)));
        }

        /// A read whose every page holds activities of the span's first millisecond cannot
        /// advance, so it fails rather than return a `resume` that would loop.
        #[tokio::test]
        async fn fetch_cash_flows_that_cannot_advance_fails() {
            let at = "2025-04-18T05:00:00Z";
            let full: Vec<_> = (0..ALPACA_MAX_ACTIVITIES)
                .map(|n| non_trade(&format!("fee-{n}"), "FEE", None, "-0.01", at))
                .collect();
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(ResponseTemplate::new(200).set_body_json(full))
                .mount(&server)
                .await;
            let client = client_for(&server);

            let result = client
                .fetch_cash_flows(time(at), time("2025-04-19T00:00:00Z"))
                .await;

            assert!(
                matches!(result, Err(UnindexedClientError::Internal(_))),
                "{result:?}"
            );
        }

        /// An option activity of `activity_type` on `symbol`, for the signed `qty`, dated `date`,
        /// with no creation time.
        fn option_activity(
            id: &str,
            activity_type: &str,
            symbol: &str,
            qty: &str,
            date: &str,
        ) -> serde_json::Value {
            serde_json::json!({
                "id": id, "activity_type": activity_type, "symbol": symbol, "qty": qty,
                "date": date, "net_amount": "0", "status": "executed",
            })
        }

        /// The share leg (`OPTRD`) of an exercise or assignment, at `price`.
        fn share_leg(
            id: &str,
            symbol: &str,
            qty: &str,
            price: &str,
            date: &str,
        ) -> serde_json::Value {
            let mut activity = option_activity(id, "OPTRD", symbol, qty, date);
            activity["price"] = serde_json::json!(price);
            activity
        }

        async fn serve_json(activities: serde_json::Value) -> MockServer {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(ResponseTemplate::new(200).set_body_json(activities))
                .mount(&server)
                .await;
            server
        }

        #[test]
        fn an_occ_symbol_is_recognised_in_either_spelling() {
            for occ in [
                "QS240301C00006500",
                "AAPL240119P00150000",
                "QS    240301C00006500",
            ] {
                assert!(is_occ_symbol(occ), "{occ}");
            }
            for not_occ in [
                "QS",
                "SPY",
                "BTC/USD",
                "240301C00006500",
                "QS240301X00006500",
                // OCC-shaped, but no contract: a zero strike, a root of seven characters.
                "QS240301C00000000",
                "ABCDEFG240301C00006500",
            ] {
                assert!(!is_occ_symbol(not_occ), "{not_occ}");
            }
        }

        #[test]
        fn a_contract_expires_before_a_day_only_if_its_expiry_is_earlier() {
            let day = |d| {
                let Ok(day) = Date::new(2021, 1, d) else {
                    panic!("2021-01-{d} exists");
                };
                day
            };
            assert!(expires_before("AAPL210115C00150000", day(16)));
            // Expiring that day is not before it: such a contract is still looked up.
            assert!(!expires_before("AAPL210115C00150000", day(15)));
            assert!(!expires_before("AAPL210115C00150000", day(14)));
            assert!(!expires_before("SPY", day(16)));
        }

        #[tokio::test]
        async fn fetch_option_events_maps_each_activity_and_pairs_the_share_legs() {
            let day = "2024-03-01";
            let mut expiry = option_activity("exp", "OPEXP", "QS240301C00010500", "-1", day);
            expiry["created_at"] = serde_json::json!("2024-03-01T21:30:00Z");
            let mut canceled = option_activity("canceled", "OPEXP", "QS240301P00000500", "-1", day);
            canceled["status"] = serde_json::json!("canceled");
            let server = serve_json(serde_json::json!([
                expiry,
                option_activity("exc", "OPEXC", "QS240301C00006500", "-1", day),
                share_leg("exc-shares", "QS", "100", "6.5", day),
                option_activity("asn", "OPASN", "QS240301P00009000", "1", day),
                share_leg("asn-shares", "QS", "100", "9", day),
                share_leg("orphan", "QS", "-100", "7", day),
                canceled,
                option_activity("no-price", "OPTRD", "QS", "100", day),
                option_activity("no-qty", "OPEXP", "QS240301C00011000", "0", day),
                option_activity("later", "OPEXP", "QS240308C00010500", "-1", "2024-03-02"),
            ]))
            .await;
            let client = client_for(&server);

            let read = client
                .fetch_option_events(time("2024-03-01T00:00:00Z"), time("2024-03-01T23:00:00Z"))
                .await
                .unwrap();

            assert_eq!(read.resume, None);
            let summary: Vec<_> = read
                .trades
                .iter()
                .map(|trade| {
                    (
                        trade.id.0.to_string(),
                        trade.instrument.name().to_string(),
                        trade.origin,
                        trade.side,
                        trade.price,
                        trade.quantity,
                    )
                })
                .collect();
            let row = |id: &str, symbol: &str, origin, side, price: Decimal, quantity: i64| {
                (
                    id.to_owned(),
                    symbol.to_owned(),
                    origin,
                    side,
                    price,
                    Decimal::from(quantity),
                )
            };
            assert_eq!(
                summary,
                [
                    row(
                        "exp",
                        "QS240301C00010500",
                        TradeOrigin::Expiry,
                        Side::Sell,
                        Decimal::ZERO,
                        1
                    ),
                    row(
                        "exc",
                        "QS240301C00006500",
                        TradeOrigin::Exercise,
                        Side::Sell,
                        Decimal::ZERO,
                        1
                    ),
                    row(
                        "exc-shares",
                        "QS",
                        TradeOrigin::Exercise,
                        Side::Buy,
                        Decimal::new(65, 1),
                        100
                    ),
                    row(
                        "asn",
                        "QS240301P00009000",
                        TradeOrigin::Assignment,
                        Side::Buy,
                        Decimal::ZERO,
                        1
                    ),
                    row(
                        "asn-shares",
                        "QS",
                        TradeOrigin::Assignment,
                        Side::Buy,
                        Decimal::from(9),
                        100
                    ),
                    row(
                        "orphan",
                        "QS",
                        TradeOrigin::External,
                        Side::Sell,
                        Decimal::from(7),
                        100
                    ),
                ]
            );
            let exp = &read.trades[0];
            assert_eq!(
                exp.time_exchange,
                time("2024-03-01T21:30:00Z"),
                "created_at"
            );
            assert_eq!(exp.order_id, OrderId::new("exp"));
            assert_eq!(exp.fees.fees, Decimal::ZERO);
            assert_eq!(
                read.trades[1].time_exchange,
                time("2024-03-01T00:00:00Z"),
                "no created_at: the start of its date"
            );

            let queries = query_pairs(&server).await;
            let [query] = queries.as_slice() else {
                panic!("one request: {queries:?}");
            };
            assert!(
                query.contains(&("activity_types".into(), "OPASN,OPEXC,OPEXP,OPTRD".into())),
                "{query:?}"
            );
        }

        /// A share leg pairs with the exercise or assignment whose kind implies its side, not with
        /// another at the same strike, and each pairs once.
        #[tokio::test]
        async fn fetch_option_events_pairs_a_share_leg_by_its_side() {
            let day = "2024-03-01";
            let server = serve_json(serde_json::json!([
                option_activity("exc-call", "OPEXC", "QS240301C00006500", "-1", day),
                option_activity("asn-call", "OPASN", "QS240301C00006500", "1", day),
                share_leg("sold", "QS", "-100", "6.5", day),
                share_leg("bought", "QS", "100", "6.5", day),
                share_leg("bought-again", "QS", "100", "6.5", day),
                share_leg("other-day", "QS", "100", "6.5", "2024-02-29"),
            ]))
            .await;
            let client = client_for(&server);

            let read = client
                .fetch_option_events(time("2024-02-29T00:00:00Z"), time("2024-03-01T23:00:00Z"))
                .await
                .unwrap();

            let origin = |id: &str| {
                read.trades
                    .iter()
                    .find(|trade| trade.id == TradeId::new(id))
                    .map(|trade| trade.origin)
            };
            assert_eq!(origin("sold"), Some(TradeOrigin::Assignment));
            assert_eq!(origin("bought"), Some(TradeOrigin::Exercise));
            assert_eq!(origin("bought-again"), Some(TradeOrigin::External));
            assert_eq!(origin("other-day"), Some(TradeOrigin::External));
        }

        /// A share leg pairs with the exercise or assignment whose contracts deliver its shares,
        /// 100 a contract, though another that would buy them comes first. One of another size
        /// still pairs, with the first match left.
        #[tokio::test]
        async fn fetch_option_events_pairs_a_share_leg_by_its_size() {
            let day = "2024-03-01";
            let server = serve_json(serde_json::json!([
                // Being assigned on a put and exercising a call both buy at the strike.
                option_activity("asn-two", "OPASN", "QS240301P00006500", "2", day),
                option_activity("exc-one", "OPEXC", "QS240301C00006500", "-1", day),
                option_activity("exc-adjusted", "OPEXC", "QS240301C00006500", "-1", day),
                share_leg("hundred", "QS", "100", "6.5", day),
                share_leg("two-hundred", "QS", "200", "6.5", day),
                share_leg("hundred-fifty", "QS", "150", "6.5", day),
            ]))
            .await;
            let client = client_for(&server);

            let read = client
                .fetch_option_events(time("2024-03-01T00:00:00Z"), time("2024-03-01T23:00:00Z"))
                .await
                .unwrap();

            let origin = |id: &str| {
                read.trades
                    .iter()
                    .find(|trade| trade.id == TradeId::new(id))
                    .map(|trade| trade.origin)
            };
            assert_eq!(origin("hundred"), Some(TradeOrigin::Exercise));
            assert_eq!(origin("two-hundred"), Some(TradeOrigin::Assignment));
            assert_eq!(origin("hundred-fifty"), Some(TradeOrigin::Exercise));
        }

        /// The read covers the whole UTC days of the span, so both legs of an event are read
        /// together, and returns only what is in the span: by creation time, or, without one, by
        /// date.
        #[tokio::test]
        async fn fetch_option_events_reads_whole_days_and_returns_the_span() {
            let mut early =
                option_activity("early", "OPEXP", "QS240301C00010500", "-1", "2024-03-01");
            early["created_at"] = serde_json::json!("2024-03-01T10:00:00Z");
            let mut inside =
                option_activity("inside", "OPEXP", "QS240301C00011500", "-1", "2024-03-01");
            inside["created_at"] = serde_json::json!("2024-03-01T16:00:00Z");
            let server = serve_json(serde_json::json!([
                option_activity(
                    "dated-before",
                    "OPEXP",
                    "QS240229C00010500",
                    "-1",
                    "2024-02-29"
                ),
                early,
                option_activity("dated", "OPEXP", "QS240301C00012500", "-1", "2024-03-01"),
                inside,
            ]))
            .await;
            let client = client_for(&server);

            let read = client
                .fetch_option_events(time("2024-03-01T15:00:00Z"), time("2024-03-01T17:00:00Z"))
                .await
                .unwrap();

            let ids: Vec<_> = read
                .trades
                .iter()
                .map(|trade| trade.id.0.to_string())
                .collect();
            assert_eq!(ids, ["dated", "inside"]);
            let queries = query_pairs(&server).await;
            let [query] = queries.as_slice() else {
                panic!("one request: {queries:?}");
            };
            assert!(
                query.contains(&("after".into(), "2024-03-01T00:00:00.000Z".into())),
                "{query:?}"
            );
            assert!(
                query.contains(&("until".into(), "2024-03-02T00:00:00.000Z".into())),
                "{query:?}"
            );
        }

        #[tokio::test]
        async fn fetch_option_events_reads_nothing_for_an_empty_span() {
            let server = MockServer::start().await;
            let client = client_for(&server);

            let read = client
                .fetch_option_events(time("2024-03-02T00:00:00Z"), time("2024-03-01T00:00:00Z"))
                .await
                .unwrap();

            assert!(read.trades.is_empty() && read.resume.is_none());
            assert!(query_pairs(&server).await.is_empty());
        }

        /// Read `start..=end` to its end, from each call's `resume`, returning the trade ids
        /// read and how many calls it took.
        async fn read_span(
            client: &AlpacaClient,
            start: Timestamp,
            end: Timestamp,
            instruments: &[InstrumentNameExchange],
        ) -> (std::collections::HashSet<String>, usize) {
            use crate::client::ExecutionClient;

            let mut ids = std::collections::HashSet::new();
            let mut from = start;
            for calls in 1..=10 {
                let read = match client.fetch_trades(from, end, instruments).await {
                    Ok(read) => read,
                    Err(error) => panic!("call {calls} failed: {error:?}"),
                };
                ids.extend(read.trades.iter().map(|trade| trade.id.0.to_string()));
                match read.resume {
                    Some(resume) => from = resume,
                    None => return (ids, calls),
                }
            }
            panic!("the reads did not reach the span's end");
        }

        /// A span holding more fills than one call reads is read completely across calls, each
        /// resumed from the last. Three fills share each millisecond, ordered by id against
        /// their times, so a call's cut falls inside one: its last fill read is later than an
        /// unread one in the same millisecond, which a resume from the last fill's exact time
        /// would lose.
        #[tokio::test]
        async fn fetch_trades_reads_a_busy_span_completely_across_calls() {
            let base = time("2025-04-18T14:30:00Z");
            let mut activities = Vec::new();
            for ms in 0..4_000_i64 {
                let symbol = if ms % 2 == 0 { "SPY" } else { "QQQ" };
                for (k, micros) in [("a", 900), ("b", 500), ("c", 100)] {
                    let at = base
                        + SignedDuration::from_millis(ms)
                        + SignedDuration::from_micros(micros);
                    activities.push(fill_at(&format!("{ms:017}::{ms}-{k}"), symbol, at));
                }
            }
            let server = serve_activities(activities).await;
            mount_listings(&server, &["SPY"]).await;
            let client = client_for(&server);
            let end = time("2025-04-18T15:00:00Z");

            let (ids, calls) = read_span(&client, recovery_after(), end, &[]).await;
            assert_eq!(ids.len(), 12_000, "every fill is read once or more");
            assert_eq!(calls, 3, "5,000 activities per call");

            let spy = [InstrumentNameExchange::new("SPY")];
            let (ids, _) = read_span(&client, recovery_after(), end, &spy).await;
            assert_eq!(ids.len(), 6_000, "every SPY fill, and only those");

            let Some(requests) = server.received_requests().await else {
                panic!("requests are recorded");
            };
            assert!(
                requests
                    .iter()
                    .filter(|request| request.url.path() == "/v2/account/activities")
                    .all(|request| request.url.query_pairs().any(
                        |(name, value)| name == "until" && value == "2025-04-18T15:00:00.001Z"
                    )),
                "every read of the activities is bounded by the span's end"
            );
        }

        /// A call can spend its whole bound on other instruments' fills: it returns none, and
        /// says where to read on from.
        #[tokio::test]
        async fn fetch_trades_says_where_to_read_on_after_a_call_without_matches() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(make_activities_json(ALPACA_MAX_ACTIVITIES, "act")),
                )
                .mount(&server)
                .await;
            mount_listings(&server, &["QQQ"]).await;

            let qqq = [InstrumentNameExchange::new("QQQ")];
            let Ok(read) = client_for(&server)
                .fetch_trades(recovery_after(), Timestamp::now(), &qqq)
                .await
            else {
                panic!("the read succeeds");
            };
            assert!(read.trades.is_empty(), "every fill read is SPY's");
            assert_eq!(read.resume, Some(time("2025-04-18T14:30:00Z")));
        }

        /// A requested name matches Alpaca's symbol ignoring case, and each trade is reported once,
        /// under Alpaca's symbol as the stream reports it, even when two requested names differ
        /// only in case.
        #[tokio::test]
        async fn fetch_trades_matches_names_ignoring_case_and_keeps_alpacas_symbol() {
            use crate::client::ExecutionClient;

            let at = time("2025-04-18T14:30:00Z");
            let server = serve_activities(vec![
                fill_at("a", "SPY", at),
                fill_at("b", "QQQ", at),
                fill_at("c", "SPY", at),
            ])
            .await;
            mount_listings(&server, &["SPY", "QQQ"]).await;
            let client = client_for(&server);
            let names = |instruments: &[InstrumentNameExchange]| {
                let client = &client;
                let instruments = instruments.to_vec();
                async move {
                    let Ok(read) = client
                        .fetch_trades(recovery_after(), Timestamp::now(), &instruments)
                        .await
                    else {
                        panic!("the read succeeds");
                    };
                    read.trades
                        .iter()
                        .map(|trade| (trade.id.0.to_string(), trade.instrument.name().to_string()))
                        .collect::<Vec<_>>()
                }
            };

            let pair = |id: &str, name: &str| (id.to_owned(), name.to_owned());
            assert_eq!(
                names(&[
                    InstrumentNameExchange::new("spy"),
                    InstrumentNameExchange::new("SPY"),
                ])
                .await,
                [pair("a", "SPY"), pair("c", "SPY")],
            );
            assert_eq!(
                names(&[InstrumentNameExchange::new("Qqq")]).await,
                [pair("b", "QQQ")]
            );
            assert_eq!(
                names(&[]).await,
                [pair("a", "SPY"), pair("b", "QQQ"), pair("c", "SPY")]
            );
        }

        /// The names sent in `symbols=` are Alpaca's spelling, each once, and the orders listed
        /// keep Alpaca's symbol, as the stream reports them. An order on a symbol not asked for
        /// is left out.
        #[tokio::test]
        async fn fetch_open_orders_asks_for_alpacas_symbols_and_keeps_them() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                    order_json("a", "SPY", "new", "0"),
                    order_json("b", "BTC/USD", "new", "0"),
                    order_json("c", "QQQ", "new", "0"),
                ])))
                .mount(&server)
                .await;
            mount_listings(&server, &["SPY", "BTC/USD"]).await;

            let requested = [
                InstrumentNameExchange::new("spy"),
                InstrumentNameExchange::new("btc/usd"),
                InstrumentNameExchange::new("Spy"),
            ];
            let client = client_for(&server);
            let Ok(orders) = client.fetch_open_orders(&requested).await else {
                panic!("the read succeeds");
            };
            let mut held: Vec<_> = client
                .known_live
                .lock()
                .instruments()
                .iter()
                .map(|instrument| instrument.name().to_string())
                .collect();
            held.sort();
            assert_eq!(
                held,
                ["BTC/USD", "SPY"],
                "the orders are held under Alpaca's symbols, as the stream reports them"
            );

            let listed: Vec<_> = orders
                .iter()
                .map(|order| {
                    (
                        order.key.cid.0.as_str(),
                        order.key.instrument.name().as_str(),
                    )
                })
                .collect();
            assert_eq!(listed, [("a", "SPY"), ("b", "BTC/USD")]);
            let queries = query_pairs(&server).await;
            let [query] = queries.as_slice() else {
                panic!("one request: {queries:?}");
            };
            assert!(
                query.contains(&("symbols".into(), "SPY,BTC/USD".into())),
                "{query:?}"
            );
        }

        /// An order as Alpaca's orders listing serves it, submitted at `submitted_at`, with
        /// `origin` if any.
        fn listed_order(
            id: &str,
            submitted_at: Timestamp,
            origin: Option<&str>,
        ) -> serde_json::Value {
            let at = submitted_at.strftime("%Y-%m-%dT%H:%M:%S%.6fZ").to_string();
            serde_json::json!({
                "id": id, "client_order_id": format!("c-{id}"), "symbol": "SPY", "qty": "1",
                "filled_qty": "1", "status": "filled", "side": "sell", "type": "market",
                "time_in_force": "day", "limit_price": null, "stop_price": null,
                "trail_percent": null, "trail_price": null, "created_at": at, "updated_at": at,
                "submitted_at": at, "origin": origin,
                "broker_reason": origin.map(|_| "options_expiration"),
            })
        }

        /// Serves Alpaca's orders listing over `orders`, ascending by submission: those submitted
        /// after `after` and before `until`, both exclusive, at most `limit`.
        struct OrdersVenue {
            orders: Vec<serde_json::Value>,
        }

        impl Respond for OrdersVenue {
            fn respond(&self, request: &Request) -> ResponseTemplate {
                let query: std::collections::HashMap<String, String> =
                    request.url.query_pairs().into_owned().collect();
                let bound = |name: &str| query.get(name).map(|s| time(s));
                let (after, until) = (bound("after"), bound("until"));
                let limit: usize = query
                    .get("limit")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(50);
                let page: Vec<_> = self
                    .orders
                    .iter()
                    .filter(|order| {
                        let at = time(order["submitted_at"].as_str().unwrap());
                        after.is_none_or(|after| at > after) && until.is_none_or(|until| at < until)
                    })
                    .take(limit)
                    .cloned()
                    .collect();
                ResponseTemplate::new(200).set_body_json(page)
            }
        }

        /// Serve `orders` as the orders listing, ahead of the empty one `serve_activities` mounts.
        async fn mount_orders(server: &MockServer, orders: Vec<serde_json::Value>) {
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(OrdersVenue { orders })
                .with_priority(1)
                .mount(server)
                .await;
        }

        /// The query of each orders listing `server` received, in order.
        async fn listing_queries(
            server: &MockServer,
        ) -> Vec<std::collections::HashMap<String, String>> {
            let Some(requests) = server.received_requests().await else {
                panic!("requests are recorded");
            };
            requests
                .iter()
                .filter(|request| request.url.path() == "/v2/orders")
                .map(|request| request.url.query_pairs().into_owned().collect())
                .collect()
        }

        /// `fetch_trades` reports a fill of an order Alpaca placed itself as a liquidation, from
        /// one orders listing over the span, from an hour before it.
        #[tokio::test]
        async fn fetch_trades_reports_the_fills_of_alpacas_own_orders_as_liquidations() {
            use crate::client::ExecutionClient;
            use crate::trade::TradeOrigin;

            let at = time("2025-04-18T14:30:00Z");
            let server =
                serve_activities(vec![fill_at("a", "SPY", at), fill_at("b", "SPY", at)]).await;
            mount_orders(
                &server,
                vec![
                    listed_order("ord-a", at, Some("broker")),
                    listed_order("ord-b", at, Some("client")),
                ],
            )
            .await;

            let Ok(read) = client_for(&server)
                .fetch_trades(
                    time("2025-04-18T14:00:00Z"),
                    time("2025-04-18T15:00:00Z"),
                    &[],
                )
                .await
            else {
                panic!("the read succeeds");
            };
            let origins: Vec<_> = read
                .trades
                .iter()
                .map(|trade| (trade.id.0.to_string(), trade.origin))
                .collect();
            assert_eq!(
                origins,
                [
                    ("a".to_owned(), TradeOrigin::Liquidation),
                    ("b".to_owned(), TradeOrigin::Order)
                ]
            );

            let queries = listing_queries(&server).await;
            let [query] = queries.as_slice() else {
                panic!("one listing: {queries:?}");
            };
            let param = |name: &str| query.get(name).map(String::as_str);
            assert_eq!(param("status"), Some("all"));
            assert_eq!(param("direction"), Some("asc"));
            assert_eq!(param("limit"), Some("500"));
            // From an hour before the first fill to its last, which is the first here.
            assert_eq!(param("after"), Some("2025-04-18T13:30:00.000Z"));
            assert_eq!(param("until"), Some("2025-04-18T14:30:00.001Z"));
        }

        /// A span with no fill to report lists no orders.
        #[tokio::test]
        async fn fetch_trades_lists_no_orders_for_a_span_without_fills() {
            use crate::client::ExecutionClient;

            let server = serve_activities(Vec::new()).await;
            let Ok(read) = client_for(&server)
                .fetch_trades(
                    time("2025-04-18T14:00:00Z"),
                    time("2025-04-18T15:00:00Z"),
                    &[],
                )
                .await
            else {
                panic!("the read succeeds");
            };
            assert!(read.trades.is_empty());
            assert_eq!(request_paths(&server).await, ["/v2/account/activities"]);
        }

        /// A failed orders listing fails the read, rather than report fills without their origin.
        #[tokio::test]
        async fn fetch_trades_fails_when_the_orders_listing_fails() {
            use crate::client::ExecutionClient;

            let at = time("2025-04-18T14:30:00Z");
            let server = serve_activities(vec![fill_at("a", "SPY", at)]).await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(
                    ResponseTemplate::new(403).set_body_json(
                        serde_json::json!({"code": 40310000, "message": "forbidden"}),
                    ),
                )
                .with_priority(1)
                .mount(&server)
                .await;

            let read = client_for(&server)
                .fetch_trades(
                    time("2025-04-18T14:00:00Z"),
                    time("2025-04-18T15:00:00Z"),
                    &[],
                )
                .await;
            assert!(read.is_err(), "{read:?}");
        }

        /// A full page of orders is followed by one from the millisecond before its last order's,
        /// so an order of Alpaca's past the first page is found.
        #[tokio::test]
        async fn the_orders_listing_pages_on_from_the_millisecond_before_the_last_order() {
            use crate::client::ExecutionClient;
            use crate::trade::TradeOrigin;

            let first = time("2025-04-18T14:00:00Z");
            let orders: Vec<_> = (0..600)
                .map(|n| {
                    let origin = (n == 550).then_some("broker");
                    listed_order(
                        &format!("ord-{n}"),
                        first + SignedDuration::from_millis(n),
                        origin,
                    )
                })
                .collect();
            let filled = first + SignedDuration::from_millis(550);
            let server = serve_activities(vec![fill_at("550", "SPY", filled)]).await;
            mount_orders(&server, orders).await;

            let Ok(read) = client_for(&server)
                .fetch_trades(first, time("2025-04-18T15:00:00Z"), &[])
                .await
            else {
                panic!("the read succeeds");
            };
            let [trade] = read.trades.as_slice() else {
                panic!("one trade: {:?}", read.trades);
            };
            assert_eq!(trade.origin, TradeOrigin::Liquidation);

            let afters: Vec<_> = listing_queries(&server)
                .await
                .into_iter()
                .map(|query| query["after"].clone())
                .collect();
            assert_eq!(
                afters,
                ["2025-04-18T13:00:00.550Z", "2025-04-18T14:00:00.498Z"],
                "the second page from the millisecond before the 500th order's"
            );
        }

        /// A full page whose orders all share the millisecond after the listing's `after` cannot
        /// advance: the listing stops there, after one request, rather than read the same page
        /// again until the page limit. It read no order the span's fill could belong to, so the
        /// read fails as truncated rather than report the fill without its origin.
        #[tokio::test]
        async fn the_orders_listing_stops_at_a_full_page_that_cannot_advance() {
            use crate::client::ExecutionClient;

            let start = time("2025-04-18T14:00:00Z");
            let filled = start + SignedDuration::from_mins(1);
            let at = filled - BROKER_ORDER_LEAD + SignedDuration::from_millis(1);
            let orders: Vec<_> = (0..ORDER_PAGE_SIZE)
                .map(|n| listed_order(&format!("ord-{n}"), at, None))
                .collect();
            let server = serve_activities(vec![fill_at("10", "SPY", filled)]).await;
            mount_orders(&server, orders).await;

            let read = client_for(&server)
                .fetch_trades(start, time("2025-04-18T15:00:00Z"), &[])
                .await;
            assert!(
                matches!(read, Err(UnindexedClientError::Truncated { fills_read: 1 })),
                "{read:?}"
            );
            assert_eq!(listing_queries(&server).await.len(), 1, "one request");
        }

        /// A listing that stops short returns the fills before the orders it reached, with their
        /// origins, and `resume` from there, so a read from it joins the rest.
        #[tokio::test]
        async fn fetch_trades_resumes_where_the_orders_listing_stopped() {
            use crate::client::ExecutionClient;
            use crate::trade::TradeOrigin;

            let start = time("2025-04-18T14:00:00Z");
            let first = start + SignedDuration::from_mins(1);
            let stuck = first + SignedDuration::from_mins(10);
            let later = first + SignedDuration::from_mins(20);
            // Alpaca's order for the first fill, then a full page sharing one millisecond.
            let orders: Vec<_> = std::iter::once(listed_order("ord-a", first, Some("broker")))
                .chain((0..ORDER_PAGE_SIZE).map(|n| listed_order(&format!("ord-{n}"), stuck, None)))
                .collect();
            // A fill in the millisecond the listing stopped at is left for the resume too: that
            // millisecond's orders were not all read.
            let server = serve_activities(vec![
                fill_at("a", "SPY", first),
                fill_at("s", "SPY", stuck),
                fill_at("b", "SPY", later),
            ])
            .await;
            mount_orders(&server, orders).await;

            let Ok(read) = client_for(&server)
                .fetch_trades(start, time("2025-04-18T15:00:00Z"), &[])
                .await
            else {
                panic!("the read succeeds");
            };
            let origins: Vec<_> = read
                .trades
                .iter()
                .map(|trade| (trade.id.0.to_string(), trade.origin))
                .collect();
            assert_eq!(origins, [("a".to_owned(), TradeOrigin::Liquidation)]);
            assert_eq!(read.resume, Some(stuck));
            assert_eq!(listing_queries(&server).await.len(), 2);
        }

        /// Fill recovery reports a fill of an order Alpaca placed itself as a liquidation, as the
        /// live stream does, listing the orders from an hour before the first fill to the last.
        #[tokio::test]
        async fn recovery_reports_the_fills_of_alpacas_own_orders_as_liquidations() {
            use crate::trade::TradeOrigin;

            let at = time("2025-04-18T14:30:00Z");
            let server =
                serve_activities(vec![fill_at("a", "SPY", at), fill_at("b", "SPY", at)]).await;
            mount_orders(&server, vec![listed_order("ord-a", at, Some("broker"))]).await;

            let (outcome, events) = recover_fills_from(&server).await;
            assert!(outcome.is_ok(), "{outcome:?}");
            let origins: Vec<_> = events
                .iter()
                .filter_map(|event| match &event.kind {
                    AccountEventKind::Trade(trade) => Some((trade.id.0.to_string(), trade.origin)),
                    _ => None,
                })
                .collect();
            assert_eq!(
                origins,
                [
                    ("a".to_owned(), TradeOrigin::Liquidation),
                    ("b".to_owned(), TradeOrigin::Order)
                ]
            );
            let queries = listing_queries(&server).await;
            let [query] = queries.as_slice() else {
                panic!("one listing: {queries:?}");
            };
            assert_eq!(
                query.get("after").map(String::as_str),
                Some("2025-04-18T13:30:00.000Z")
            );
            assert_eq!(
                query.get("until").map(String::as_str),
                Some("2025-04-18T14:30:00.001Z")
            );
        }

        /// A failed orders listing does not hold recovered fills back: they are delivered as
        /// ordinary orders.
        #[tokio::test]
        async fn recovery_delivers_its_fills_as_orders_when_the_orders_listing_fails() {
            use crate::trade::TradeOrigin;

            let at = time("2025-04-18T14:30:00Z");
            let server = serve_activities(vec![fill_at("a", "SPY", at)]).await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(
                    ResponseTemplate::new(403).set_body_json(
                        serde_json::json!({"code": 40310000, "message": "forbidden"}),
                    ),
                )
                .with_priority(1)
                .mount(&server)
                .await;

            let (outcome, events) = recover_fills_from(&server).await;
            assert!(outcome.is_ok(), "{outcome:?}");
            let origins: Vec<_> = events
                .iter()
                .filter_map(|event| match &event.kind {
                    AccountEventKind::Trade(trade) => Some(trade.origin),
                    _ => None,
                })
                .collect();
            assert_eq!(origins, [TradeOrigin::Order]);
        }

        /// Answers an order POST, first noting whether the client order id `cid` was already
        /// remembered as placed when the request arrived.
        struct ChecksPlacedCid {
            placed: PlacedOrders,
            cid: &'static str,
            seen: Arc<std::sync::atomic::AtomicBool>,
            body: serde_json::Value,
        }

        impl wiremock::Respond for ChecksPlacedCid {
            fn respond(&self, _: &wiremock::Request) -> ResponseTemplate {
                self.seen.store(
                    self.placed.contains_order("not-yet-known", Some(self.cid)),
                    std::sync::atomic::Ordering::SeqCst,
                );
                ResponseTemplate::new(200).set_body_json(self.body.clone())
            }
        }

        /// The client order id is remembered before the order is sent, for a plain order and a
        /// bracket alike: a fill the stream reads before the POST's answer is still this client's.
        #[tokio::test]
        async fn the_client_order_id_is_remembered_before_the_order_is_sent() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            let client = client_for(&server);
            let order = |id: &str, cid: &str, legs: serde_json::Value| {
                serde_json::json!({
                    "id": id, "client_order_id": cid, "symbol": "SPY", "qty": "1",
                    "filled_qty": "0", "status": "new", "side": "buy", "type": "limit",
                    "time_in_force": "day", "limit_price": "100", "stop_price": null,
                    "trail_percent": null, "trail_price": null,
                    "created_at": "2025-04-18T14:30:00Z", "legs": legs,
                })
            };
            let bracket_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let plain_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .and(wiremock::matchers::body_partial_json(
                    serde_json::json!({"order_class": "bracket"}),
                ))
                .respond_with(ChecksPlacedCid {
                    placed: client.placed.clone(),
                    cid: "c-bracket",
                    seen: Arc::clone(&bracket_seen),
                    body: order(
                        "bracket-1",
                        "c-bracket",
                        serde_json::json!([{"id": "leg-1"}, {"id": "leg-2"}]),
                    ),
                })
                .with_priority(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(ChecksPlacedCid {
                    placed: client.placed.clone(),
                    cid: "c-placed",
                    seen: Arc::clone(&plain_seen),
                    body: order("placed-1", "c-placed", serde_json::Value::Null),
                })
                .mount(&server)
                .await;
            let instrument = InstrumentNameExchange::new("SPY");

            let placed = client
                .open_order(OrderRequestOpen {
                    key: OrderKey {
                        exchange: ExchangeId::AlpacaBroker,
                        instrument: &instrument,
                        strategy: StrategyId::new("s"),
                        cid: ClientOrderId::new("c-placed"),
                    },
                    state: crate::order::request::RequestOpen::new(
                        Side::Buy,
                        Some(Decimal::ONE_HUNDRED),
                        Decimal::ONE,
                        OrderKind::Limit,
                        TimeInForce::GoodUntilEndOfDay,
                    ),
                })
                .await;
            assert!(placed.state.is_accepted(), "{:?}", placed.state);
            let bracket = client
                .open_bracket_order(AlpacaBracketOrderRequest::new(
                    instrument.clone(),
                    StrategyId::new("s"),
                    ClientOrderId::new("c-bracket"),
                    Side::Buy,
                    Decimal::ONE,
                    Decimal::ONE_HUNDRED,
                    Decimal::new(120, 0),
                    Decimal::new(90, 0),
                    TimeInForce::GoodUntilEndOfDay,
                ))
                .await;
            assert!(
                bracket.parent.state.is_accepted(),
                "{:?}",
                bracket.parent.state
            );

            assert!(
                plain_seen.load(std::sync::atomic::Ordering::SeqCst),
                "plain order's cid"
            );
            assert!(
                bracket_seen.load(std::sync::atomic::Ordering::SeqCst),
                "bracket's cid"
            );
        }

        /// An order this client placed, a bracket's legs, the client order ids sent with them, and
        /// an order a read of the open orders listed are remembered as placed, so the stream does
        /// not read their origin. A listed order Alpaca placed itself is not.
        #[tokio::test]
        async fn the_orders_placed_and_listed_open_are_remembered() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            let order = |id: &str, cid: &str, legs: serde_json::Value| {
                serde_json::json!({
                    "id": id, "client_order_id": cid, "symbol": "SPY", "qty": "1",
                    "filled_qty": "0", "status": "new", "side": "buy", "type": "limit",
                    "time_in_force": "day", "limit_price": "100", "stop_price": null,
                    "trail_percent": null, "trail_price": null,
                    "created_at": "2025-04-18T14:30:00Z", "legs": legs,
                })
            };
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .and(wiremock::matchers::body_partial_json(
                    serde_json::json!({"order_class": "bracket"}),
                ))
                .respond_with(ResponseTemplate::new(200).set_body_json(order(
                    "bracket-1",
                    "c-bracket",
                    serde_json::json!([{"id": "leg-1"}, {"id": "leg-2"}]),
                )))
                .with_priority(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(200).set_body_json(order(
                    "placed-1",
                    "c-placed",
                    serde_json::Value::Null,
                )))
                .mount(&server)
                .await;
            let mut alpacas = order("listed-broker", "c-broker", serde_json::Value::Null);
            alpacas["origin"] = "broker".into();
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(200).set_body_json(vec![
                    order("listed-1", "c-listed", serde_json::Value::Null),
                    alpacas,
                ]))
                .mount(&server)
                .await;
            let client = client_for(&server);
            let instrument = InstrumentNameExchange::new("SPY");

            let placed = client
                .open_order(OrderRequestOpen {
                    key: OrderKey {
                        exchange: ExchangeId::AlpacaBroker,
                        instrument: &instrument,
                        strategy: StrategyId::new("s"),
                        cid: ClientOrderId::new("c-placed"),
                    },
                    state: crate::order::request::RequestOpen::new(
                        Side::Buy,
                        Some(Decimal::ONE_HUNDRED),
                        Decimal::ONE,
                        OrderKind::Limit,
                        TimeInForce::GoodUntilEndOfDay,
                    ),
                })
                .await;
            assert!(placed.state.is_accepted(), "{:?}", placed.state);
            let bracket = client
                .open_bracket_order(AlpacaBracketOrderRequest::new(
                    instrument.clone(),
                    StrategyId::new("s"),
                    ClientOrderId::new("c-bracket"),
                    Side::Buy,
                    Decimal::ONE,
                    Decimal::ONE_HUNDRED,
                    Decimal::new(120, 0),
                    Decimal::new(90, 0),
                    TimeInForce::GoodUntilEndOfDay,
                ))
                .await;
            assert!(
                bracket.parent.state.is_accepted(),
                "{:?}",
                bracket.parent.state
            );
            let listed = client.fetch_open_orders(&[]).await;
            assert!(listed.is_ok(), "{listed:?}");

            for id in ["placed-1", "bracket-1", "leg-1", "leg-2", "listed-1"] {
                assert!(client.placed.contains(id), "{id} is remembered");
            }
            assert!(!client.placed.contains("another"));
            assert!(
                !client.placed.contains("listed-broker"),
                "an order Alpaca placed is read at its fill"
            );
            for cid in ["c-placed", "c-bracket"] {
                assert!(
                    client.placed.contains_order("unseen-id", Some(cid)),
                    "{cid} is remembered"
                );
            }
        }

        /// Fill recovery lists no orders when it knows the origin of every fill's order already:
        /// one this client placed, or one the stream read.
        #[tokio::test]
        async fn recovery_lists_no_orders_for_fills_whose_origin_it_knows() {
            use crate::trade::TradeOrigin;

            let at = time("2025-04-18T14:30:00Z");
            let server =
                serve_activities(vec![fill_at("a", "SPY", at), fill_at("b", "SPY", at)]).await;
            let placed = PlacedOrders::default();
            placed.insert(["ord-a"]);
            let mut origins = OriginTracker::new(placed);
            origins.process_read(&SmolStr::new("ord-b"), Ok(Some(TradeOrigin::Liquidation)));

            let (outcome, events) = recover_fills_with(&server, &origins).await;
            assert!(outcome.is_ok(), "{outcome:?}");
            let trades: Vec<_> = events
                .iter()
                .filter_map(|event| match &event.kind {
                    AccountEventKind::Trade(trade) => Some((trade.id.0.to_string(), trade.origin)),
                    _ => None,
                })
                .collect();
            assert_eq!(
                trades,
                [
                    ("a".to_owned(), TradeOrigin::Order),
                    ("b".to_owned(), TradeOrigin::Liquidation)
                ]
            );
            assert_eq!(request_paths(&server).await, ["/v2/account/activities"]);
        }

        /// A listing that does not answer within its own bound costs recovery the origins, not the
        /// fills: they are delivered, as ordinary orders, well inside recovery's bound.
        #[tokio::test]
        async fn a_slow_orders_listing_does_not_cost_recovery_its_fills() {
            use crate::trade::TradeOrigin;

            let at = time("2025-04-18T14:30:00Z");
            let server = serve_activities(vec![fill_at("a", "SPY", at)]).await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!([]))
                        .set_delay(Duration::from_secs(3_600)),
                )
                .with_priority(1)
                .mount(&server)
                .await;

            // A third of it for the listing.
            let events =
                recover_fills_or_report_from(&server, &[], Duration::from_millis(300)).await;
            let kinds: Vec<_> = events
                .iter()
                .map(|event| match &event.kind {
                    AccountEventKind::Trade(trade) => format!("trade {}", trade.origin),
                    other => format!("{other:?}"),
                })
                .collect();
            assert_eq!(kinds, [format!("trade {}", TradeOrigin::Order)]);
        }

        /// The listing's bound is a third of the time recovery has left, not of its whole bound:
        /// after a slow activities read, a slow listing still leaves the fills time to be sent.
        #[tokio::test]
        async fn a_slow_listing_after_a_slow_activities_read_does_not_cost_recovery_its_fills() {
            use crate::trade::TradeOrigin;

            let at = time("2025-04-18T14:30:00Z");
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!([fill_at("a", "SPY", at)]))
                        .set_delay(Duration::from_millis(1_200)),
                )
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!([]))
                        .set_delay(Duration::from_secs(3_600)),
                )
                .mount(&server)
                .await;

            // 300 ms are left after the activities: the listing gets 100 ms of them. A third of
            // the whole bound, 500 ms, would run past it and lose the fill.
            let events =
                recover_fills_or_report_from(&server, &[], Duration::from_millis(1_500)).await;
            let kinds: Vec<_> = events
                .iter()
                .map(|event| match &event.kind {
                    AccountEventKind::Trade(trade) => format!("trade {}", trade.origin),
                    other => format!("{other:?}"),
                })
                .collect();
            assert_eq!(kinds, [format!("trade {}", TradeOrigin::Order)]);
        }

        /// A recovered fill whose time does not parse may lie anywhere up to now, so the orders
        /// listing it joins runs to now: it sends no `until`, though another fill's time parses.
        #[tokio::test]
        async fn recovery_lists_orders_to_now_for_a_fill_whose_time_does_not_parse() {
            let at = time("2025-04-18T14:30:00Z");
            let mut unparsable = fill_at("b", "SPY", at);
            unparsable["transaction_time"] = "not a time".into();
            // Served as is: `ActivitiesVenue` pages by each activity's time.
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!([fill_at("a", "SPY", at), unparsable])),
                )
                .mount(&server)
                .await;
            mount_orders(&server, vec![]).await;

            let (outcome, _) = recover_fills_from(&server).await;

            assert_eq!(outcome, Ok(()));
            let queries = listing_queries(&server).await;
            let [query] = queries.as_slice() else {
                panic!("one listing: {queries:?}");
            };
            assert_eq!(query.get("until"), None);
            // And it starts an hour before the read's own start, where that fill may lie.
            assert_eq!(
                query.get("after").map(String::as_str),
                Some("2024-12-31T23:00:00.000Z")
            );
        }

        /// The orders listing reads only an order's id, origin and times, so an order missing the
        /// fields a placed order's answer carries still joins its fill.
        #[tokio::test]
        async fn a_listed_order_with_only_its_id_and_origin_joins_its_fill() {
            use crate::trade::TradeOrigin;

            let at = time("2025-04-18T14:30:00Z");
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(ActivitiesVenue {
                    activities: vec![fill_at("a", "SPY", at)],
                })
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                    {"id": "ord-a", "origin": "broker"}
                ])))
                .mount(&server)
                .await;

            let (outcome, events) = recover_fills_from(&server).await;

            assert_eq!(outcome, Ok(()));
            let origins: Vec<_> = events
                .iter()
                .filter_map(|event| match &event.kind {
                    AccountEventKind::Trade(trade) => Some(trade.origin),
                    _ => None,
                })
                .collect();
            assert_eq!(origins, [TradeOrigin::Liquidation]);
        }

        /// The path of every request `server` received, in order.
        async fn request_paths(server: &MockServer) -> Vec<String> {
            let Some(requests) = server.received_requests().await else {
                panic!("requests are recorded");
            };
            requests
                .iter()
                .map(|request| request.url.path().to_owned())
                .collect()
        }

        /// [`request_paths`], sorted. A read's listing lookups run concurrently, so the server
        /// receives them in no set order: compare which were made, not when.
        async fn sorted_request_paths(server: &MockServer) -> Vec<String> {
            let mut paths = request_paths(server).await;
            paths.sort_unstable();
            paths
        }

        /// The instrument and reason of an [`ApiError::InstrumentInvalid`], or what came instead.
        fn refused<T: std::fmt::Debug>(
            result: Result<T, UnindexedClientError>,
        ) -> (String, String) {
            match result {
                Err(UnindexedClientError::Api(ApiError::InstrumentInvalid(instrument, reason))) => {
                    (instrument.name().to_string(), reason)
                }
                other => panic!("expected InstrumentInvalid, got {other:?}"),
            }
        }

        /// Each of the three filtered reads refuses an instrument Alpaca does not list, naming it
        /// as requested, before reading anything.
        #[tokio::test]
        async fn filtered_reads_refuse_an_unlisted_instrument_before_reading() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            mount_listings(&server, &["SPY"]).await;
            let requested = [
                InstrumentNameExchange::new("SPY"),
                InstrumentNameExchange::new("nope"),
            ];
            let client = client_for(&server);
            let usd = [AssetNameExchange::new("USD")];

            let refusals = [
                refused(client.account_snapshot(&usd, &requested).await),
                refused(client.fetch_open_orders(&requested).await),
                refused(
                    client
                        .fetch_trades(recovery_after(), Timestamp::now(), &requested)
                        .await,
                ),
                // Even a span holding nothing is refused, as nothing was said about the name.
                refused(
                    client
                        .fetch_trades(Timestamp::now(), recovery_after(), &requested)
                        .await,
                ),
            ];

            for (instrument, reason) in refusals {
                assert_eq!(instrument, "nope");
                assert!(reason.contains("lists no asset"), "{reason}");
            }
            assert_eq!(
                sorted_request_paths(&server).await,
                [
                    "/v2/assets/NOPE",
                    "/v2/assets/NOPE",
                    "/v2/assets/NOPE",
                    "/v2/assets/NOPE",
                    "/v2/assets/SPY",
                ],
                "SPY is looked up once; NOPE, upper-cased, on every read; nothing else is read"
            );
        }

        /// An OCC symbol Alpaca does not list is refused on the options-contracts lookup's 404,
        /// without asking the asset lookup, where options are not listed.
        #[tokio::test]
        async fn an_unlisted_option_contract_is_refused() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            mount_unlisted(&server).await;
            let (instrument, reason) = refused(
                client_for(&server)
                    .fetch_open_orders(&[InstrumentNameExchange::new("zzz250620c00100000")])
                    .await,
            );

            assert_eq!(instrument, "zzz250620c00100000");
            assert!(reason.contains("lists no asset"), "{reason}");
            assert_eq!(
                request_paths(&server).await,
                ["/v2/options/contracts/ZZZ250620C00100000"]
            );
        }

        /// `fetch_trades` reads a contract whose expiry, from its symbol, is past without looking
        /// it up, as Alpaca drops long-expired contracts, and matches its fills ignoring case.
        #[tokio::test]
        async fn fetch_trades_reads_a_past_contract_without_looking_it_up() {
            use crate::client::ExecutionClient;

            let at = time("2025-04-18T14:30:00Z");
            let server = serve_activities(vec![
                fill_at("a", "AAPL210115C00150000", at),
                fill_at("b", "SPY", at),
            ])
            .await;

            let Ok(read) = client_for(&server)
                .fetch_trades(
                    recovery_after(),
                    Timestamp::now(),
                    &[InstrumentNameExchange::new("aapl210115c00150000")],
                )
                .await
            else {
                panic!("the read succeeds");
            };

            let trades: Vec<_> = read
                .trades
                .iter()
                .map(|trade| (trade.id.0.to_string(), trade.instrument.name().to_string()))
                .collect();
            assert_eq!(trades, [("a".to_owned(), "AAPL210115C00150000".to_owned())]);
            // No lookup: the activities, then the orders listing the fill joins for its origin.
            assert_eq!(
                request_paths(&server).await,
                ["/v2/account/activities", "/v2/orders"]
            );
        }

        /// `fetch_trades` still looks up a contract that has not expired, and refuses it when
        /// Alpaca does not list it.
        #[tokio::test]
        async fn fetch_trades_refuses_an_unlisted_contract_not_yet_expired() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            mount_unlisted(&server).await;
            let (instrument, reason) = refused(
                client_for(&server)
                    .fetch_trades(
                        recovery_after(),
                        Timestamp::now(),
                        &[InstrumentNameExchange::new("zzz991231c00100000")],
                    )
                    .await,
            );

            assert_eq!(instrument, "zzz991231c00100000");
            assert!(reason.contains("lists no asset"), "{reason}");
            assert_eq!(
                request_paths(&server).await,
                ["/v2/options/contracts/ZZZ991231C00100000"]
            );
        }

        /// `account_snapshot` and `fetch_open_orders` look up a past contract and refuse it when
        /// Alpaca no longer lists it, even after `fetch_trades` read it unlooked-up: that read
        /// does not remember it as listed.
        #[tokio::test]
        async fn snapshot_and_open_orders_refuse_a_past_contract_alpaca_dropped() {
            use crate::client::ExecutionClient;

            let server = serve_activities(Vec::new()).await;
            mount_unlisted(&server).await;
            let client = client_for(&server);
            let requested = [InstrumentNameExchange::new("AAPL210115C00150000")];
            assert!(
                client
                    .fetch_trades(recovery_after(), Timestamp::now(), &requested)
                    .await
                    .is_ok()
            );

            let refusals = [
                refused(
                    client
                        .account_snapshot(&[AssetNameExchange::new("USD")], &requested)
                        .await,
                ),
                refused(client.fetch_open_orders(&requested).await),
            ];

            for (instrument, reason) in refusals {
                assert_eq!(instrument, "AAPL210115C00150000");
                assert!(reason.contains("lists no asset"), "{reason}");
            }
            assert_eq!(
                request_paths(&server).await,
                [
                    "/v2/account/activities",
                    "/v2/options/contracts/AAPL210115C00150000",
                    "/v2/options/contracts/AAPL210115C00150000",
                ]
            );
        }

        /// An empty name, `.` or `..` is refused without a request: a URL path keeps an empty
        /// segment and drops a dot segment, so the lookup would read another endpoint.
        #[tokio::test]
        async fn a_name_no_path_segment_can_carry_is_refused_unasked() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            let client = client_for(&server);
            for name in ["", ".", ".."] {
                let (instrument, reason) = refused(
                    client
                        .fetch_open_orders(&[InstrumentNameExchange::new(name)])
                        .await,
                );
                assert_eq!(instrument, name);
                assert!(reason.contains("lists nothing"), "{reason}");
            }
            assert!(request_paths(&server).await.is_empty());
        }

        /// A crypto pair named without its `/` is refused, though Alpaca's lookup finds the pair,
        /// since orders and trades on it are reported under `BASE/QUOTE`. The reason names it.
        #[tokio::test]
        async fn a_crypto_pair_named_without_its_slash_is_refused() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/assets/BTCUSD"))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({ "symbol": "BTC/USD", "class": "crypto", "status": "active" }),
                ))
                .mount(&server)
                .await;

            let (instrument, reason) = refused(
                client_for(&server)
                    .fetch_open_orders(&[InstrumentNameExchange::new("btcusd")])
                    .await,
            );

            assert_eq!(instrument, "btcusd");
            assert!(reason.contains("BTC/USD"), "{reason}");
        }

        /// An OCC symbol is looked up on the options-contracts endpoint, any other name on the
        /// asset endpoint, each upper-cased and with a pair's `/` escaped. An expired contract is
        /// still listed. A listed name is looked up once per client, by every clone, and names
        /// differing only in case share one lookup.
        #[tokio::test]
        async fn listed_names_are_looked_up_upper_cased_once_per_client() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            mount_listings(&server, &["AAPL", "BTC/USD"]).await;
            Mock::given(method("GET"))
                .and(path("/v2/options/contracts/AAPL250620C00100000"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "symbol": "AAPL250620C00100000",
                    "status": "inactive",
                    "tradable": false,
                })))
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
                .mount(&server)
                .await;

            let requested = [
                InstrumentNameExchange::new("aapl"),
                InstrumentNameExchange::new("aapl250620c00100000"),
                InstrumentNameExchange::new("btc/usd"),
                InstrumentNameExchange::new("AAPL"),
            ];
            let client = client_for(&server);
            let clone = client.clone();
            assert!(client.fetch_open_orders(&requested).await.is_ok());
            assert!(clone.fetch_open_orders(&requested).await.is_ok());

            let lookups: Vec<_> = sorted_request_paths(&server)
                .await
                .into_iter()
                .filter(|path| path != "/v2/orders")
                .collect();
            assert_eq!(
                lookups,
                [
                    "/v2/assets/AAPL",
                    "/v2/assets/BTC%2FUSD",
                    "/v2/options/contracts/AAPL250620C00100000",
                ]
            );
        }

        /// With several instruments refused, the error names the first requested, however long
        /// each lookup takes.
        #[tokio::test]
        async fn the_first_refused_instrument_is_named() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/assets/FIRST"))
                .respond_with(
                    ResponseTemplate::new(404)
                        .set_delay(Duration::from_millis(200))
                        .set_body_json(
                            serde_json::json!({ "code": 40410000, "message": "asset not found" }),
                        ),
                )
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/v2/assets/SECOND"))
                .respond_with(ResponseTemplate::new(404).set_body_json(
                    serde_json::json!({ "code": 40410000, "message": "asset not found" }),
                ))
                .mount(&server)
                .await;

            let (instrument, _) = refused(
                client_for(&server)
                    .fetch_open_orders(&[
                        InstrumentNameExchange::new("FIRST"),
                        InstrumentNameExchange::new("SECOND"),
                    ])
                    .await,
            );

            assert_eq!(instrument, "FIRST");
        }

        /// A lookup that fails fails the read with its error, not as a refusal, and is asked again
        /// by the next read, since nothing was learnt.
        #[tokio::test]
        async fn a_failed_lookup_fails_the_read() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/assets/SPY"))
                .respond_with(ResponseTemplate::new(500))
                .mount(&server)
                .await;
            let client = client_for(&server);
            let spy = [InstrumentNameExchange::new("SPY")];

            for _ in 0..2 {
                let result = client.fetch_open_orders(&spy).await;
                assert!(
                    matches!(result, Err(UnindexedClientError::Connectivity(_))),
                    "{result:?}"
                );
            }
            assert_eq!(
                request_paths(&server).await,
                ["/v2/assets/SPY", "/v2/assets/SPY"]
            );
        }

        /// Fill recovery for a name in another case than Alpaca's recovers that symbol's fills,
        /// under Alpaca's symbol as the stream reports them, and leaves out other symbols'.
        #[tokio::test]
        async fn fill_recovery_matches_names_ignoring_case() {
            let at = time("2025-04-18T14:30:00Z");
            let server =
                serve_activities(vec![fill_at("a", "SPY", at), fill_at("b", "QQQ", at)]).await;
            let (tx, mut rx) = mpsc::unbounded_channel();
            let outcome = recover_fills(
                &reqwest::Client::new(),
                &RateLimitTracker::new(),
                &[InstrumentNameExchange::new("spy")],
                &server.uri(),
                recovery_after(),
                &tx,
                &new_dedup_cache(),
                &KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
                &OriginTracker::new(PlacedOrders::default()),
                recovery_deadline(),
            )
            .await;
            drop(tx);

            assert_eq!(outcome, Ok(()));
            let trades: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok())
                .filter_map(|event| match event.kind {
                    AccountEventKind::Trade(trade) => {
                        Some((trade.id.0.to_string(), trade.instrument.name().to_string()))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(trades, [("a".to_owned(), "SPY".to_owned())]);
        }

        /// A full read that does not get past the span's first millisecond cannot advance, so it
        /// is an error rather than a resume that would loop.
        #[tokio::test]
        async fn fetch_trades_that_cannot_advance_is_truncated() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(make_activities_json(ALPACA_MAX_ACTIVITIES, "act")),
                )
                .mount(&server)
                .await;

            let result = client_for(&server)
                .fetch_trades(time("2025-04-18T14:30:00.000500Z"), Timestamp::now(), &[])
                .await;
            assert!(
                matches!(
                    result,
                    Err(UnindexedClientError::Truncated { fills_read: 5_000 })
                ),
                "got {result:?}"
            );
        }

        /// The span is applied exactly, although Alpaca's bounds reach the whole of the
        /// milliseconds holding `start` and `end`.
        #[tokio::test]
        async fn fetch_trades_returns_only_the_span() {
            let (start, end) = (
                time("2025-04-18T14:30:00.123456Z"),
                time("2025-04-18T14:30:05.678901Z"),
            );
            let micro = SignedDuration::from_micros(1);
            let server = serve_activities(vec![
                fill_at("1::before", "SPY", start - micro),
                fill_at("2::start", "SPY", start),
                fill_at("3::end", "SPY", end),
                fill_at("4::after", "SPY", end + micro),
            ])
            .await;

            let (ids, calls) = read_span(&client_for(&server), start, end, &[]).await;
            assert_eq!(calls, 1);
            let mut ids: Vec<_> = ids.into_iter().collect();
            ids.sort();
            assert_eq!(ids, ["end", "start"]);
        }

        /// Alpaca's `until` is not exact, so a capped read can return activities past `end`. Every
        /// activity before them was read, so the span is complete.
        #[tokio::test]
        async fn fetch_trades_that_read_past_the_end_is_complete() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            // Full pages at 14:30:00, whatever `until` asks for.
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(make_activities_json(ALPACA_MAX_ACTIVITIES, "act")),
                )
                .mount(&server)
                .await;

            let Ok(read) = client_for(&server)
                .fetch_trades(recovery_after(), time("2025-04-18T14:29:00Z"), &[])
                .await
            else {
                panic!("the read succeeds");
            };
            assert_eq!(read, TradesRead::complete(Vec::new()));
        }

        /// The extreme times are valid bounds: a start before the epoch asks from the epoch, an
        /// end not yet reached sends no `until` rather than overflowing, and a span ending before
        /// the epoch reads nothing.
        #[tokio::test]
        async fn fetch_trades_accepts_the_extreme_times() {
            use crate::client::ExecutionClient;

            let server = serve_activities(vec![fill_at(
                "1::fill",
                "SPY",
                time("2025-04-18T14:30:00Z"),
            )])
            .await;
            let Ok(read) = client_for(&server)
                .fetch_trades(Timestamp::MIN, Timestamp::MAX, &[])
                .await
            else {
                panic!("the read succeeds");
            };
            assert_eq!(read.trades.len(), 1);
            assert_eq!(read.resume, None);

            let Some(requests) = server.received_requests().await else {
                panic!("requests are recorded");
            };
            // The activities, then the orders listing their fills join for their origins.
            let [request, listing] = requests.as_slice() else {
                panic!("two requests: {requests:?}");
            };
            assert_eq!(listing.url.path(), "/v2/orders");
            let listing: std::collections::HashMap<_, _> =
                listing.url.query_pairs().into_owned().collect();
            // From an hour before the fill to the fill, whatever the span.
            assert_eq!(
                listing.get("after").map(String::as_str),
                Some("2025-04-18T13:30:00.000Z")
            );
            assert_eq!(
                listing.get("until").map(String::as_str),
                Some("2025-04-18T14:30:00.001Z")
            );
            let query: std::collections::HashMap<_, _> =
                request.url.query_pairs().into_owned().collect();
            assert_eq!(
                query.get("after").map(String::as_str),
                Some("1970-01-01T00:00:00.000Z")
            );
            assert!(!query.contains_key("until"), "{query:?}");

            // A span ending before the epoch holds nothing, and is not requested.
            let before_epoch = Timestamp::UNIX_EPOCH - SignedDuration::from_hours(24);
            let Ok(read) = client_for(&server)
                .fetch_trades(Timestamp::MIN, before_epoch, &[])
                .await
            else {
                panic!("the read succeeds");
            };
            assert_eq!(read, TradesRead::complete(Vec::new()));
            // Only the first read's two requests.
            assert_eq!(server.received_requests().await.map(|r| r.len()), Some(2));
        }

        /// A span whose start is after its end is empty: nothing is requested.
        #[tokio::test]
        async fn fetch_trades_reads_nothing_for_an_empty_span() {
            use crate::client::ExecutionClient;

            let server = MockServer::start().await;
            let start = recovery_after();
            let Ok(read) = client_for(&server)
                .fetch_trades(start, start - SignedDuration::from_secs(1), &[])
                .await
            else {
                panic!("an empty span reads");
            };
            assert_eq!(read, TradesRead::complete(Vec::new()));
            assert_eq!(server.received_requests().await.map(|r| r.len()), Some(0));
        }

        /// Alpaca's `after` compares at millisecond precision, so a recovery from mid-millisecond
        /// asks from that millisecond's start, or it would miss a fill later in it.
        #[tokio::test]
        async fn recovery_reads_from_the_start_of_the_disconnects_millisecond() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account/activities"))
                .and(wiremock::matchers::query_param(
                    "after",
                    "2025-01-01T00:00:00.123Z",
                ))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
                .expect(1)
                .mount(&server)
                .await;

            let (tx, _rx) = mpsc::unbounded_channel();
            let outcome = recover_fills(
                &reqwest::Client::new(),
                &RateLimitTracker::new(),
                &[],
                &server.uri(),
                time("2025-01-01T00:00:00.123456Z"),
                &tx,
                &new_dedup_cache(),
                &KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
                &OriginTracker::new(PlacedOrders::default()),
                recovery_deadline(),
            )
            .await;
            assert_eq!(outcome, Ok(()));
            server.verify().await;
        }

        /// The cumulative dedup keys `dedup` holds, oldest first.
        fn dedup_keys(dedup: &SharedDedupCache) -> Vec<String> {
            let mut keys: Vec<_> = dedup
                .lock()
                .iter()
                .filter_map(|(key, _)| match key {
                    FillKey::Cumulative(key) => Some(key.to_string()),
                    FillKey::Execution(_) | FillKey::CumulativeWithoutId(_) => None,
                })
                .collect();
            // The LRU iterates most recent first.
            keys.reverse();
            keys
        }

        fn trade_of(
            event: &UnindexedAccountEvent,
        ) -> &Trade<AssetNameExchange, InstrumentNameExchange> {
            match &event.kind {
                AccountEventKind::Trade(t) => t,
                other => panic!("expected a Trade event, got {other:?}"),
            }
        }

        /// A recovered fill reports where it left the order, so it advances `filled_quantity`
        /// without waiting for a `fetch_open_orders` reconciliation that the caller may never make.
        #[tokio::test]
        async fn a_recovered_fill_reports_the_cumulative_alpaca_sent() {
            let events = drive_recover_fills(vec![
                activity_json("act-1", "ord-1", "2", Some("2")),
                activity_json("act-2", "ord-1", "3", Some("5")),
            ])
            .await;

            let reported: Vec<_> = events
                .iter()
                .map(|e| trade_of(e).order_filled_quantity)
                .collect();
            assert_eq!(
                reported,
                vec![
                    Some(Decimal::from_str("2").unwrap()),
                    Some(Decimal::from_str("5").unwrap())
                ]
            );
        }

        /// The dedup key comes from the venue's own cumulative, not from counting executions
        /// within the recovery batch.
        ///
        /// An order that had already partly filled *before* the recovery window is the case that
        /// separates the two, and it is the case the previous implementation got wrong: counting
        /// from zero inside the batch yields a key the WebSocket path never emitted for that fill.
        #[tokio::test]
        async fn the_dedup_key_uses_the_venue_cumulative_not_an_intra_batch_count() {
            // Three lots filled before the window; the recovered 2-lot fill takes the order to 5.
            let dedup = new_dedup_cache();
            drive_recover_fills_with(
                vec![activity_json("act-1", "ord-1", "2", Some("5"))],
                dedup.clone(),
                &KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
            )
            .await;

            assert_eq!(
                dedup_keys(&dedup),
                vec!["ord-1:5"],
                "counting executions within the batch would key this as ord-1:2"
            );
        }

        /// Delivers a WS fill of 2 lots on `ord-1`, leaving it at 5, with `execution_id`, then
        /// recovers one activity `activity_id` of the same size and cumulative through the same
        /// dedup cache.
        async fn recover_after_ws_fill(
            execution_id: Option<&str>,
            activity_id: &str,
        ) -> Vec<UnindexedAccountEvent> {
            let dedup = new_dedup_cache();
            let update = AlpacaTradeUpdate {
                event: SmolStr::new("partial_fill"),
                execution_id,
                previous_execution_id: None,
                order: super::make_order_ws("ord-1", "SPY", "buy", "5"),
                price: Some("100.00"),
                qty: Some("2"),
                timestamp: None,
            };
            assert!(
                !is_duplicate_fill(&dedup, ws_execution_id(&update), early_dedup_key(&update)),
                "precondition: first sighting"
            );

            drive_recover_fills_with(
                vec![activity_json(activity_id, "ord-1", "2", Some("5"))],
                dedup,
                &KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
            )
            .await
        }

        /// The property the cache exists for: one fill delivered by both paths is one fill. It is
        /// recognised by its execution id, or by its cumulative where either path lacks the id.
        #[tokio::test]
        async fn a_fill_already_delivered_over_websocket_is_not_recovered_twice() {
            for (ws_execution_id, activity_id) in [
                (Some("exec-a"), "20250418103000000::exec-a"),
                (None, "20250418103000000::exec-a"),
                (Some("exec-a"), "act-1"),
            ] {
                let events = recover_after_ws_fill(ws_execution_id, activity_id).await;
                assert!(
                    events.is_empty(),
                    "a fill already delivered over WebSocket ({ws_execution_id:?}) must not be \
                     re-delivered by recovery ({activity_id}), got {events:?}"
                );
            }
        }

        /// Streams a `trade_correct` with `fields` (its execution id `exec-c`), then recovers the
        /// FILL activity of `exec-c` through the same dedup cache.
        async fn recover_after_correction(fields: &str) -> Vec<UnindexedAccountEvent> {
            let (tx, _rx) = mpsc::unbounded_channel();
            let dedup = new_dedup_cache();
            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            process_ws_text(
                &super::amendment_frame("trade_correct", fields),
                &tx,
                &dedup,
                &known,
                &CancelsRequested::default(),
                &Amends::default(),
                &mut VenueClock::new(),
                &mut ReplaceTracker::default(),
                &mut crate::client::alpaca::tests::origins_placing(&super::amendment_frame(
                    "trade_correct",
                    fields,
                )),
            );

            drive_recover_fills_with(
                vec![activity_json(
                    "20250418103100000::exec-c",
                    "ord-1",
                    "2",
                    Some("2"),
                )],
                dedup,
                &known,
            )
            .await
        }

        /// A correction's execution was delivered as the replacement trade, so recovery does not
        /// deliver it again should Alpaca list it as a FILL activity.
        #[tokio::test]
        async fn a_corrected_execution_is_not_recovered_again() {
            let events = recover_after_correction(
                r#""execution_id":"exec-c","previous_execution_id":"exec-a","price":"101.50","qty":"2","#,
            )
            .await;
            assert!(
                events.is_empty(),
                "the corrected execution was delivered as the replacement, got {events:?}"
            );
        }

        /// An unresolved correction delivered no trade, so recovery still delivers its execution.
        #[tokio::test]
        async fn an_unresolved_correction_does_not_keep_its_execution_from_recovery() {
            let events = recover_after_correction(
                r#""execution_id":"exec-c","previous_execution_id":"exec-a","qty":"2","#,
            )
            .await;
            let ids: Vec<_> = events.iter().map(|e| trade_of(e).id.0.as_str()).collect();
            assert_eq!(ids, vec!["exec-c"]);
        }

        /// A different execution that takes the order to a cumulative already seen, as after a
        /// bust, is a new fill and is recovered.
        #[tokio::test]
        async fn a_different_execution_at_a_cumulative_already_seen_is_recovered() {
            let events = recover_after_ws_fill(Some("exec-a"), "20250418103000000::exec-b").await;
            let ids: Vec<_> = events.iter().map(|e| trade_of(e).id.0.as_str()).collect();
            assert_eq!(ids, vec!["exec-b"]);
        }

        /// With `cum_qty` absent the key falls back to counting within the batch -- exactly what
        /// shipped before -- and the fill reports no cumulative rather than a fabricated one.
        #[tokio::test]
        async fn without_a_reported_cumulative_the_previous_behaviour_is_preserved() {
            let dedup = new_dedup_cache();
            let events = drive_recover_fills_with(
                vec![
                    activity_json("act-1", "ord-1", "2", None),
                    activity_json("act-2", "ord-1", "3", None),
                ],
                dedup.clone(),
                &KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
            )
            .await;

            assert_eq!(
                dedup_keys(&dedup),
                vec!["ord-1:2", "ord-1:5"],
                "intra-batch accumulation"
            );
            let ids: Vec<_> = events.iter().map(|e| trade_of(e).id.0.as_str()).collect();
            assert_eq!(ids, vec!["act-1", "act-2"], "each keeps its activity's id");

            assert!(
                events
                    .iter()
                    .all(|e| trade_of(e).order_filled_quantity.is_none()),
                "a venue that reported no cumulative must not have one invented for it"
            );
        }

        // --- How orders ended: fetch_ended_orders, the reconnect check, and what is held ---

        /// An order as `GET /v2/orders` and `GET /v2/orders:by_client_order_id` serve it, of
        /// quantity 2.
        fn order_json(cid: &str, symbol: &str, status: &str, filled: &str) -> serde_json::Value {
            serde_json::json!({
                "id": format!("id-{cid}"),
                "client_order_id": cid,
                "symbol": symbol,
                "qty": "2",
                "filled_qty": filled,
                "filled_avg_price": if filled == "0" { None } else { Some("101.5") },
                "status": status,
                "side": "buy",
                "type": "limit",
                "time_in_force": "gtc",
                "limit_price": "100",
                "created_at": "2026-10-01T14:30:00Z",
                "updated_at": "2026-10-01T15:00:00Z"
            })
        }

        /// Serve `order` as the lookup of client order id `cid`, expecting `calls` lookups.
        async fn mount_lookup(server: &MockServer, cid: &str, order: ResponseTemplate, calls: u64) {
            use wiremock::matchers::query_param;
            Mock::given(method("GET"))
                .and(path("/v2/orders:by_client_order_id"))
                .and(query_param("client_order_id", cid))
                .respond_with(order)
                .expect(calls)
                .mount(server)
                .await;
        }

        fn ok(body: serde_json::Value) -> ResponseTemplate {
            ResponseTemplate::new(200).set_body_json(body)
        }

        /// Alpaca's not-found answer for an order looked up by `id`.
        fn order_not_found(id: &str) -> ResponseTemplate {
            ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "code": 40410000,
                "message": format!("order not found for {id}")
            }))
        }

        fn alpaca_key(instrument: &str, cid: &str) -> UnindexedOrderKey {
            OrderKey::new(
                ExchangeId::AlpacaBroker,
                InstrumentNameExchange::new(instrument),
                StrategyId::new("strategy"),
                ClientOrderId::new(cid),
            )
        }

        fn hold(known: &SharedKnownLiveOrders, key: &UnindexedOrderKey) {
            let open = Open::new(
                VenueOrderId::Assigned(OrderId::new(format!("id-{}", key.cid))),
                Timestamp::now(),
                Decimal::ZERO,
            );
            known
                .lock()
                .live(key, Decimal::TWO, OrderKind::Limit, &open);
        }

        #[tokio::test]
        async fn fetch_ended_orders_reads_each_end_alpaca_reports() {
            use rust_decimal_macros::dec;

            let server = MockServer::start().await;
            for (cid, status, filled) in [
                ("filled", "filled", "2"),
                ("canceled", "canceled", "1"),
                ("replaced", "replaced", "0"),
                ("expired", "expired", "1"),
                ("rejected", "rejected", "0"),
                ("done", "done_for_day", "1"),
                ("live", "new", "0"),
                ("unknown-status", "frozen", "0"),
            ] {
                mount_lookup(&server, cid, ok(order_json(cid, "SPY", status, filled)), 1).await;
            }
            mount_lookup(
                &server,
                "elsewhere",
                ok(order_json("elsewhere", "QQQ", "canceled", "0")),
                1,
            )
            .await;
            mount_lookup(&server, "gone", order_not_found("gone"), 1).await;

            let keys: Vec<_> = [
                "filled",
                "canceled",
                "replaced",
                "expired",
                "rejected",
                "done",
                "live",
                "unknown-status",
                "elsewhere",
                "gone",
            ]
            .into_iter()
            .map(|cid| alpaca_key("spy", cid))
            .collect();
            let ended = client_for(&server).fetch_ended_orders(&keys).await.unwrap();

            let mut found: Vec<_> = ended
                .iter()
                .map(|order| (order.key.cid.0.as_str(), &order.state))
                .collect();
            found.sort_by_key(|(cid, _)| *cid);
            let [
                (canceled, InactiveOrderState::Cancelled(cancelled)),
                (expired, InactiveOrderState::Expired(expiry)),
                (filled, InactiveOrderState::FullyFilled(fill)),
                (rejected, InactiveOrderState::OpenFailed(failed)),
                (replaced, InactiveOrderState::Cancelled(replacement)),
            ] = found.as_slice()
            else {
                panic!("filled, canceled, replaced, expired and rejected: {found:?}");
            };
            assert_eq!(
                [*canceled, *expired, *filled, *rejected, *replaced],
                ["canceled", "expired", "filled", "rejected", "replaced"]
            );
            assert_eq!(
                (fill.filled_quantity, fill.avg_price),
                (dec!(2), Some(dec!(101.5)))
            );
            assert_eq!(
                cancelled.filled_quantity,
                Some(dec!(1)),
                "what filled before"
            );
            assert_eq!(expiry.filled_quantity, Some(dec!(1)));
            assert_eq!(replacement.filled_quantity, Some(Decimal::ZERO));
            // This client asked for no cancel, and Alpaca names no cause for either: both also
            // report its own actions.
            assert_eq!((&cancelled.reason, &replacement.reason), (&None, &None));
            assert_eq!(
                cancelled.time_exchange,
                parse_timestamp("2026-10-01T15:00:00Z").unwrap(),
                "stamped when the order last changed"
            );
            assert!(matches!(
                failed,
                OrderError::Rejected(ApiError::OrderRejected(message))
                    if message.contains("id-rejected")
            ));
            assert!(
                ended
                    .iter()
                    .all(|order| order.key.strategy == StrategyId::new("strategy")
                        && order.key.instrument == InstrumentNameExchange::new("spy")),
                "each carries the key it was asked for"
            );
        }

        /// A lookup reads a `canceled` order as `Requested` when this client asked Alpaca to cancel
        /// it, through the client's own `cancel_order`, and without a reason when it did not.
        #[tokio::test]
        async fn fetch_ended_orders_reads_a_cancel_this_client_asked_for_as_requested() {
            let server = MockServer::start().await;
            for (cid, status) in [
                ("asked", "canceled"),
                ("another", "canceled"),
                ("asked-replaced", "replaced"),
            ] {
                mount_lookup(&server, cid, ok(order_json(cid, "SPY", status, "0")), 1).await;
            }
            let client = client_for(&server);
            for cid in ["asked", "asked-replaced"] {
                drop(client.cancels.request(format!("id-{cid}").into()));
            }

            let keys: Vec<_> = ["asked", "another", "asked-replaced"]
                .into_iter()
                .map(|cid| alpaca_key("SPY", cid))
                .collect();
            let ended = client.fetch_ended_orders(&keys).await.unwrap();

            let mut reasons: Vec<_> = ended
                .iter()
                .map(|order| {
                    let InactiveOrderState::Cancelled(cancelled) = &order.state else {
                        panic!("a cancel: {order:?}");
                    };
                    (order.key.cid.0.as_str(), cancelled.reason.clone())
                })
                .collect();
            reasons.sort_by_key(|(cid, _)| *cid);
            assert_eq!(
                reasons,
                [
                    ("another", None),
                    ("asked", Some(EndReason::Requested)),
                    ("asked-replaced", None),
                ]
            );
        }

        /// The reconnect's check reads an order held as live that ended `canceled` the same way,
        /// and so does an order it follows a replace to.
        #[tokio::test]
        async fn the_reconnect_check_reads_a_cancel_this_client_asked_for_as_requested() {
            let reason_of = |report: &UnindexedOrderReport| match &report.order.state {
                OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                    cancelled.reason.clone()
                }
                state => panic!("a cancel: {state:?}"),
            };
            let held = alpaca_key("SPY", "a");

            // An order held as live that ended `canceled`.
            for (asked, expected) in [(true, Some(EndReason::Requested)), (false, None)] {
                let server = MockServer::start().await;
                mount_spy_listing(&server, serde_json::json!([])).await;
                mount_lookup(&server, "a", ok(order_json("a", "SPY", "canceled", "0")), 1).await;
                let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
                hold(&known, &held);
                let cancels = CancelsRequested::default();
                if asked {
                    drop(cancels.request("id-a".into()));
                }
                let reported = check_once_with(&server, &known, &cancels).await;
                let [report] = reported.as_slice() else {
                    panic!("one report: {reported:?}");
                };
                assert_eq!(reason_of(report), expected, "asked: {asked}");
            }

            // An order replaced, whose replacement this client asked to cancel.
            let server = MockServer::start().await;
            mount_spy_listing(&server, serde_json::json!([])).await;
            mount_lookup(
                &server,
                "a",
                ok(chained_order_json("a", "replaced", None, Some("b"))),
                1,
            )
            .await;
            mount_read(
                &server,
                "b",
                ok(chained_order_json("b", "canceled", Some("a"), None)),
                1,
            )
            .await;
            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            hold(&known, &held);
            let cancels = CancelsRequested::default();
            drop(cancels.request("id-b".into()));
            let reported = check_once_with(&server, &known, &cancels).await;
            let [report] = reported.as_slice() else {
                panic!("one report: {reported:?}");
            };
            assert_eq!(reason_of(report), Some(EndReason::Requested));
        }

        #[tokio::test]
        async fn fetch_ended_orders_fails_when_a_lookup_fails() {
            let server = MockServer::start().await;
            mount_lookup(&server, "a", ok(order_json("a", "SPY", "canceled", "0")), 1).await;
            mount_lookup(&server, "b", ResponseTemplate::new(500), 1).await;

            let result = client_for(&server)
                .fetch_ended_orders(&[alpaca_key("SPY", "a"), alpaca_key("SPY", "b")])
                .await;

            assert!(
                matches!(result, Err(UnindexedClientError::Connectivity(_))),
                "{result:?}"
            );
        }

        /// A 404 that is not Alpaca's not-found answer, as from a wrong base URL, fails the lookup
        /// rather than reporting the order unknown.
        #[tokio::test]
        async fn fetch_ended_orders_fails_on_a_404_that_is_not_alpacas_not_found() {
            let server = MockServer::start().await;
            mount_lookup(
                &server,
                "a",
                ResponseTemplate::new(404).set_body_string("Not Found"),
                1,
            )
            .await;

            let result = client_for(&server)
                .fetch_ended_orders(&[alpaca_key("SPY", "a")])
                .await;

            assert!(
                matches!(
                    result,
                    Err(UnindexedClientError::Api(ApiError::RequestRejected(_)))
                ),
                "{result:?}"
            );
        }

        /// One listing covers every instrument due; only the held orders it no longer shows are
        /// looked up, and only those that ended are reported and stop being held.
        #[tokio::test]
        async fn a_reconnect_check_lists_once_and_reports_the_orders_that_ended() {
            use wiremock::matchers::query_param;

            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .and(query_param("status", "open"))
                .and(query_param("symbols", "QQQ,SPY"))
                .respond_with(ok(serde_json::json!([order_json(
                    "spy-listed",
                    "SPY",
                    "new",
                    "0"
                )])))
                .expect(1)
                .mount(&server)
                .await;
            mount_lookup(&server, "spy-listed", ResponseTemplate::new(500), 0).await;
            mount_lookup(
                &server,
                "spy-cancelled",
                ok(order_json("spy-cancelled", "SPY", "canceled", "1")),
                1,
            )
            .await;
            mount_lookup(
                &server,
                "spy-done",
                ok(order_json("spy-done", "SPY", "done_for_day", "1")),
                1,
            )
            .await;
            mount_lookup(
                &server,
                "qqq-filled",
                ok(order_json("qqq-filled", "QQQ", "filled", "2")),
                1,
            )
            .await;

            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            let [listed, cancelled, done, filled] = [
                ("SPY", "spy-listed"),
                ("SPY", "spy-cancelled"),
                ("SPY", "spy-done"),
                ("QQQ", "qqq-filled"),
            ]
            .map(|(instrument, cid)| alpaca_key(instrument, cid));
            for key in [&listed, &cancelled, &done, &filled] {
                hold(&known, key);
            }
            let mut unchecked = UncheckedOrders::default();
            unchecked.open(known.lock().instruments());
            let config = Arc::new(AlpacaConfig::with_base_url(
                "test-key".into(),
                "test-secret".into(),
                server.uri(),
            ));
            let (tx, mut rx) = mpsc::unbounded_channel();

            recover_alpaca_ended_orders(
                &reqwest::Client::new(),
                &Arc::new(RateLimitTracker::new()),
                &config,
                &known,
                &CancelsRequested::default(),
                &mut unchecked,
                &tx,
            )
            .await;

            let mut reported: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok())
                .map(|event| {
                    let AccountEventKind::OrderSnapshot(
                        rustrade_integration::collection::snapshot::Snapshot(order),
                    ) = event.kind
                    else {
                        panic!("an order snapshot: {event:?}");
                    };
                    assert!(
                        matches!(order.order.state, OrderState::Inactive(_)),
                        "{order:?}"
                    );
                    order.order.key.cid
                })
                .collect();
            reported.sort();
            assert_eq!(reported, [filled.cid.clone(), cancelled.cid.clone()]);
            let known = known.lock();
            assert!(known.contains(&listed.cid) && known.contains(&done.cid));
            assert!(!known.contains(&cancelled.cid) && !known.contains(&filled.cid));
            assert!(unchecked.is_empty(), "both instruments checked");
        }

        /// A listing that fails charges every instrument in it, which then waits for a retry.
        #[tokio::test]
        async fn a_failed_listing_is_retried_for_every_instrument_in_it() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(503))
                .expect(1)
                .mount(&server)
                .await;

            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            hold(&known, &alpaca_key("SPY", "a"));
            hold(&known, &alpaca_key("QQQ", "b"));
            let mut unchecked = UncheckedOrders::default();
            unchecked.open(known.lock().instruments());
            let config = Arc::new(AlpacaConfig::with_base_url(
                "test-key".into(),
                "test-secret".into(),
                server.uri(),
            ));
            let (tx, mut rx) = mpsc::unbounded_channel();

            recover_alpaca_ended_orders(
                &reqwest::Client::new(),
                &Arc::new(RateLimitTracker::new()),
                &config,
                &known,
                &CancelsRequested::default(),
                &mut unchecked,
                &tx,
            )
            .await;

            assert!(rx.try_recv().is_err(), "nothing reported");
            let now = tokio::time::Instant::now();
            assert!(
                unchecked.ready(&NoPendingFills, now).is_empty(),
                "both wait"
            );
            for instrument in ["QQQ", "SPY"] {
                assert_eq!(
                    unchecked.failed(
                        &InstrumentNameExchange::new(instrument),
                        now,
                        Duration::ZERO
                    ),
                    Some(crate::client::order_recovery::GapFailure::Retry(
                        Duration::from_secs(crate::client::order_recovery::GAP_RETRY_BASE_SECS * 2)
                    )),
                    "{instrument} has failed once already"
                );
            }
            assert_eq!(known.lock().instruments().len(), 2, "both still held");
        }

        // --- A reconnect's check follows an order Alpaca replaced while disconnected ---

        /// `order_json` of `cid` with `status`, linked to the orders it replaces and that
        /// replaced it, by order id.
        fn chained_order_json(
            cid: &str,
            status: &str,
            replaces: Option<&str>,
            replaced_by: Option<&str>,
        ) -> serde_json::Value {
            let mut order = order_json(cid, "SPY", status, "0");
            order["replaces"] = serde_json::json!(replaces.map(|cid| format!("id-{cid}")));
            order["replaced_by"] = serde_json::json!(replaced_by.map(|cid| format!("id-{cid}")));
            order
        }

        /// Serve `order` as `GET /v2/orders/id-{cid}`, expecting `calls` reads.
        async fn mount_read(server: &MockServer, cid: &str, order: ResponseTemplate, calls: u64) {
            Mock::given(method("GET"))
                .and(path(format!("/v2/orders/id-{cid}")))
                .respond_with(order)
                .expect(calls)
                .mount(server)
                .await;
        }

        /// Serve `orders` as the listing of open orders on SPY.
        async fn mount_spy_listing(server: &MockServer, orders: serde_json::Value) {
            use wiremock::matchers::query_param;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .and(query_param("status", "open"))
                .and(query_param("symbols", "SPY"))
                .respond_with(ok(orders))
                .expect(1)
                .mount(server)
                .await;
        }

        /// Run one reconnect check of the orders `known` holds, returning the reports it sent.
        async fn check_once(
            server: &MockServer,
            known: &SharedKnownLiveOrders,
        ) -> Vec<UnindexedOrderReport> {
            check_once_with(server, known, &CancelsRequested::default()).await
        }

        /// [`check_once`] by a client that has asked to cancel the orders in `cancels`.
        async fn check_once_with(
            server: &MockServer,
            known: &SharedKnownLiveOrders,
            cancels: &CancelsRequested,
        ) -> Vec<UnindexedOrderReport> {
            let mut unchecked = UncheckedOrders::default();
            unchecked.open(known.lock().instruments());
            let config = Arc::new(AlpacaConfig::with_base_url(
                "test-key".into(),
                "test-secret".into(),
                server.uri(),
            ));
            let (tx, mut rx) = mpsc::unbounded_channel();
            recover_alpaca_ended_orders(
                &reqwest::Client::new(),
                &Arc::new(RateLimitTracker::new()),
                &config,
                known,
                cancels,
                &mut unchecked,
                &tx,
            )
            .await;
            assert!(unchecked.is_empty(), "the check finished");
            std::iter::from_fn(|| rx.try_recv().ok())
                .map(|event| {
                    let AccountEventKind::OrderSnapshot(
                        rustrade_integration::collection::snapshot::Snapshot(report),
                    ) = event.kind
                    else {
                        panic!("an order snapshot: {event:?}");
                    };
                    report
                })
                .collect()
        }

        /// An order replaced twice is followed along `replaced_by` to the order now live, which is
        /// reported under its own client order id, on the key's instrument, and linked straight to
        /// the order held, not to the order between them.
        #[tokio::test]
        async fn a_reconnect_check_follows_a_chain_of_replaces_to_the_live_order() {
            let server = MockServer::start().await;
            mount_spy_listing(&server, serde_json::json!([])).await;
            mount_lookup(
                &server,
                "a",
                ok(chained_order_json("a", "replaced", None, Some("b"))),
                1,
            )
            .await;
            mount_read(
                &server,
                "b",
                ok(chained_order_json("b", "replaced", Some("a"), Some("c"))),
                1,
            )
            .await;
            mount_read(
                &server,
                "c",
                ok(chained_order_json("c", "new", Some("b"), None)),
                1,
            )
            .await;

            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            let held = alpaca_key("SPY", "a");
            hold(&known, &held);

            let reported = check_once(&server, &known).await;

            let [report] = reported.as_slice() else {
                panic!("one report: {reported:?}");
            };
            assert_eq!(
                (
                    &report.order.key.instrument,
                    report.order.key.cid.0.as_str()
                ),
                (&held.instrument, "c")
            );
            assert!(
                matches!(&report.order.state, OrderState::Active(ActiveOrderState::Open(open))
                    if open.id.assigned() == Some(&OrderId::new("id-c"))),
                "{report:?}"
            );
            assert_eq!(
                report.replaces,
                Some(Replaces::new(OrderId::new("id-a")).with_cid(ClientOrderId::new("a")))
            );
            let known = known.lock();
            assert!(!known.contains(&held.cid), "the order held moved");
            assert!(
                known.contains(&ClientOrderId::new("c")),
                "to the replacement"
            );
        }

        /// A replacement that has ended is reported ended, linked to the order held, which then
        /// is held under no id.
        #[tokio::test]
        async fn a_reconnect_check_follows_a_replace_to_an_order_that_ended() {
            let server = MockServer::start().await;
            mount_spy_listing(&server, serde_json::json!([])).await;
            mount_lookup(
                &server,
                "a",
                ok(chained_order_json("a", "replaced", None, Some("b"))),
                1,
            )
            .await;
            mount_read(
                &server,
                "b",
                ok(chained_order_json("b", "filled", Some("a"), None)),
                1,
            )
            .await;

            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            let held = alpaca_key("SPY", "a");
            hold(&known, &held);

            let reported = check_once(&server, &known).await;

            let [report] = reported.as_slice() else {
                panic!("one report: {reported:?}");
            };
            assert_eq!(report.order.key.cid, ClientOrderId::new("b"));
            assert!(
                matches!(
                    &report.order.state,
                    OrderState::Inactive(InactiveOrderState::FullyFilled(filled))
                        if filled.id == OrderId::new("id-b")
                ),
                "{report:?}"
            );
            assert_eq!(
                report.replaces,
                Some(Replaces::new(OrderId::new("id-a")).with_cid(ClientOrderId::new("a")))
            );
            let known = known.lock();
            assert!(!known.contains(&held.cid) && !known.contains(&ClientOrderId::new("b")));
        }

        /// A replacement Alpaca does not know leaves the order held reported as cancelled, as
        /// before the check followed replaces.
        #[tokio::test]
        async fn a_replacement_alpaca_does_not_know_leaves_the_order_held_cancelled() {
            let server = MockServer::start().await;
            mount_spy_listing(&server, serde_json::json!([])).await;
            mount_lookup(
                &server,
                "a",
                ok(chained_order_json("a", "replaced", None, Some("b"))),
                1,
            )
            .await;
            mount_read(&server, "b", order_not_found("id-b"), 1).await;

            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            let held = alpaca_key("SPY", "a");
            hold(&known, &held);

            let reported = check_once(&server, &known).await;

            let [report] = reported.as_slice() else {
                panic!("one report: {reported:?}");
            };
            assert_eq!(
                (&report.order.key.instrument, &report.order.key.cid),
                (&held.instrument, &held.cid)
            );
            assert!(
                matches!(
                    &report.order.state,
                    OrderState::Inactive(InactiveOrderState::Cancelled(_))
                ),
                "{report:?}"
            );
            assert_eq!(report.replaces, None);
            assert!(!known.lock().contains(&held.cid));
        }

        /// An order `replaced` that names no replacement, the order held or one further down its
        /// chain, leaves the order held reported as cancelled, not the order where the chain
        /// breaks, with a warning naming the order where it breaks. The report in the case at the
        /// order held predates following replaces; the case further down tells the two apart.
        #[tokio::test]
        async fn a_chain_that_names_no_replacement_leaves_the_order_held_cancelled() {
            for broken_at_held in [true, false] {
                let server = MockServer::start().await;
                mount_spy_listing(&server, serde_json::json!([])).await;
                let held_order = if broken_at_held {
                    chained_order_json("a", "replaced", None, None)
                } else {
                    chained_order_json("a", "replaced", None, Some("b"))
                };
                mount_lookup(&server, "a", ok(held_order), 1).await;
                mount_read(
                    &server,
                    "b",
                    ok(chained_order_json("b", "replaced", Some("a"), None)),
                    u64::from(!broken_at_held),
                )
                .await;

                let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
                let held = alpaca_key("SPY", "a");
                hold(&known, &held);

                let (log, guard) = capture_warnings();
                let reported = check_once(&server, &known).await;
                drop(guard);

                let warnings = log.text();
                let broken = if broken_at_held { "id-a" } else { "id-b" };
                assert!(
                    warnings.contains("replaced without naming its replacement")
                        && warnings.contains(&format!("replaced_id={broken}")),
                    "broken at held: {broken_at_held}: {warnings}"
                );

                let [report] = reported.as_slice() else {
                    panic!("one report (broken at held: {broken_at_held}): {reported:?}");
                };
                assert_eq!(
                    (&report.order.key.cid, report.replaces.as_ref()),
                    (&held.cid, None),
                    "broken at held: {broken_at_held}"
                );
                assert!(
                    matches!(
                        &report.order.state,
                        OrderState::Inactive(InactiveOrderState::Cancelled(_))
                    ),
                    "{report:?}"
                );
            }
        }

        /// The last order of a chain listed open names only the order before it, which is not
        /// held, so the order held is looked up and followed to it, and it is reported once,
        /// linked straight to the order held.
        #[tokio::test]
        async fn a_chain_whose_last_order_is_listed_is_followed_by_the_lookup() {
            let server = MockServer::start().await;
            mount_spy_listing(
                &server,
                serde_json::json!([chained_order_json("c", "new", Some("b"), None)]),
            )
            .await;
            mount_lookup(
                &server,
                "a",
                ok(chained_order_json("a", "replaced", None, Some("b"))),
                1,
            )
            .await;
            mount_read(
                &server,
                "b",
                ok(chained_order_json("b", "replaced", Some("a"), Some("c"))),
                1,
            )
            .await;
            mount_read(
                &server,
                "c",
                ok(chained_order_json("c", "new", Some("b"), None)),
                1,
            )
            .await;

            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            let held = alpaca_key("SPY", "a");
            hold(&known, &held);

            let reported = check_once(&server, &known).await;

            let [report] = reported.as_slice() else {
                panic!("one report: {reported:?}");
            };
            assert_eq!(report.order.key.cid, ClientOrderId::new("c"));
            assert_eq!(
                report.replaces,
                Some(Replaces::new(OrderId::new("id-a")).with_cid(ClientOrderId::new("a")))
            );
            let known = known.lock();
            assert!(!known.contains(&held.cid) && known.contains(&ClientOrderId::new("c")));
        }

        /// A chain longer than the bound is read no further, and the order held is reported as
        /// cancelled.
        #[tokio::test]
        async fn a_chain_of_replaces_past_the_bound_leaves_the_order_held_cancelled() {
            let server = MockServer::start().await;
            mount_spy_listing(&server, serde_json::json!([])).await;
            let cids: Vec<String> = (0..=REPLACE_HOPS + 1).map(|n| format!("r{n}")).collect();
            mount_lookup(
                &server,
                &cids[0],
                ok(chained_order_json(
                    &cids[0],
                    "replaced",
                    None,
                    Some(&cids[1]),
                )),
                1,
            )
            .await;
            for (n, cid) in cids.iter().enumerate().skip(1) {
                let read = u64::from(n <= REPLACE_HOPS);
                let order = match cids.get(n + 1) {
                    Some(next) => {
                        chained_order_json(cid, "replaced", Some(&cids[n - 1]), Some(next))
                    }
                    None => chained_order_json(cid, "new", Some(&cids[n - 1]), None),
                };
                mount_read(&server, cid, ok(order), read).await;
            }

            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            let held = alpaca_key("SPY", &cids[0]);
            hold(&known, &held);

            let reported = check_once(&server, &known).await;

            let [report] = reported.as_slice() else {
                panic!("one report: {reported:?}");
            };
            assert_eq!(
                (&report.order.key.instrument, &report.order.key.cid),
                (&held.instrument, &held.cid)
            );
            assert!(
                matches!(
                    &report.order.state,
                    OrderState::Inactive(InactiveOrderState::Cancelled(_))
                ),
                "{report:?}"
            );
        }

        /// A listing that shows the replacement of an order held links it by the order id it
        /// replaces, and the order held is not looked up.
        #[tokio::test]
        async fn a_listed_replacement_is_linked_to_the_order_held_without_a_lookup() {
            let server = MockServer::start().await;
            mount_spy_listing(
                &server,
                serde_json::json!([chained_order_json("b", "new", Some("a"), None)]),
            )
            .await;
            mount_lookup(&server, "a", ResponseTemplate::new(500), 0).await;

            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            let held = alpaca_key("SPY", "a");
            hold(&known, &held);

            let reported = check_once(&server, &known).await;

            let [report] = reported.as_slice() else {
                panic!("one report: {reported:?}");
            };
            assert_eq!(report.order.key.cid, ClientOrderId::new("b"));
            assert_eq!(
                report.replaces,
                Some(Replaces::new(OrderId::new("id-a")).with_cid(ClientOrderId::new("a")))
            );
            let known = known.lock();
            assert!(!known.contains(&held.cid) && known.contains(&ClientOrderId::new("b")));
        }

        /// An open order the listing cannot represent still shows the order held under its
        /// client order id, which is not looked up and stays held.
        #[tokio::test]
        async fn an_order_listed_in_a_form_not_read_still_shows_the_order_held() {
            let server = MockServer::start().await;
            let mut notional = order_json("a", "SPY", "new", "0");
            notional["qty"] = serde_json::Value::Null;
            mount_spy_listing(&server, serde_json::json!([notional])).await;
            mount_lookup(&server, "a", ResponseTemplate::new(500), 0).await;

            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            let held = alpaca_key("SPY", "a");
            hold(&known, &held);

            let reported = check_once(&server, &known).await;

            assert!(reported.is_empty(), "{reported:?}");
            assert!(known.lock().contains(&held.cid));
        }

        /// `fetch_ended_orders` reads an order replaced as cancelled under the key asked about,
        /// and does not follow it to a replacement under another client order id, which another
        /// session made: it reads the replacement, once, to see so.
        #[tokio::test]
        async fn fetch_ended_orders_does_not_follow_another_sessions_replace() {
            let server = MockServer::start().await;
            mount_lookup(
                &server,
                "a",
                ok(chained_order_json("a", "replaced", None, Some("b"))),
                1,
            )
            .await;
            mount_read(
                &server,
                "b",
                ok(chained_order_json("b", "new", Some("a"), None)),
                1,
            )
            .await;

            let ended = client_for(&server)
                .fetch_ended_orders(&[alpaca_key("SPY", "a")])
                .await
                .unwrap();

            let [order] = ended.as_slice() else {
                panic!("one order: {ended:?}");
            };
            assert_eq!(order.key.cid, ClientOrderId::new("a"));
            assert!(matches!(order.state, InactiveOrderState::Cancelled(_)));
        }

        #[tokio::test]
        async fn placing_listing_and_cancelling_keep_the_held_orders_in_step() {
            use crate::order::request::{OrderRequestCancel, RequestCancel, RequestOpen};

            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(ok(order_json("resting", "SPY", "new", "0")))
                .up_to_n_times(1)
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/v2/orders"))
                .respond_with(ok(order_json("filled", "SPY", "filled", "2")))
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(ok(serde_json::json!([order_json(
                    "listed", "QQQ", "new", "0"
                )])))
                .mount(&server)
                .await;
            Mock::given(method("DELETE"))
                .and(path("/v2/orders/id-resting"))
                .respond_with(ResponseTemplate::new(204))
                .mount(&server)
                .await;
            let client = client_for(&server);
            let spy = InstrumentNameExchange::new("SPY");

            for cid in ["resting", "filled"] {
                let request = OrderRequestOpen {
                    key: OrderKey::new(
                        ExchangeId::AlpacaBroker,
                        &spy,
                        StrategyId::new("strategy"),
                        ClientOrderId::new(cid),
                    ),
                    state: RequestOpen::new(
                        Side::Buy,
                        Some(Decimal::ONE_HUNDRED),
                        Decimal::TWO,
                        OrderKind::Limit,
                        TimeInForce::GoodUntilCancelled { post_only: false },
                    ),
                };
                client.open_order(request).await;
            }
            client.fetch_open_orders(&[]).await.unwrap();
            {
                let known = client.known_live.lock();
                assert!(known.contains(&ClientOrderId::new("resting")));
                assert!(
                    !known.contains(&ClientOrderId::new("filled")),
                    "filled in its placement response"
                );
                assert!(known.contains(&ClientOrderId::new("listed")));
            }

            let cancel = client
                .cancel_order(OrderRequestCancel {
                    key: OrderKey::new(
                        ExchangeId::AlpacaBroker,
                        &spy,
                        StrategyId::new("strategy"),
                        ClientOrderId::new("resting"),
                    ),
                    state: RequestCancel {
                        id: Some(VenueOrderId::Assigned(OrderId::new("id-resting"))),
                    },
                })
                .await;
            let Ok(cancelled) = &cancel.state else {
                panic!("expected Ok, got {cancel:?}");
            };
            assert_eq!(
                cancelled.filled_quantity, None,
                "the DELETE response has no body, so what filled is unknown"
            );
            assert_eq!(cancelled.reason, Some(EndReason::Requested));
            assert!(
                client
                    .known_live
                    .lock()
                    .contains(&ClientOrderId::new("resting")),
                "a cancel Alpaca has only accepted has not ended the order"
            );
        }

        /// An order that ended in its placement response is reported as it ended, on both
        /// placement paths, and is not held as live: an IOC that found no liquidity or partly
        /// filled and expired the rest, one cancelled or replaced, one rejected after Alpaca
        /// accepted it, and one filled. A live status is reported open, with what filled (zero
        /// when that is unknown), and held, as is one this version does not know; one whose fill
        /// covers the quantity is reported filled.
        #[tokio::test]
        async fn an_order_that_ended_in_its_placement_response_is_reported_as_it_ended() {
            use crate::order::request::RequestOpen;

            let Some(time) = parse_timestamp("2026-10-01T15:00:00Z") else {
                panic!("order_json's updated_at parses");
            };
            let id = |cid: &str| OrderId::new(format!("id-{cid}"));
            let open = |cid: &str, filled| {
                OrderState::active(Open::new(VenueOrderId::Assigned(id(cid)), time, filled))
            };
            let cases: [(&str, &str, &str, UnindexedOrderState, bool); 13] = [
                (
                    "ioc-unfilled",
                    "expired",
                    "0",
                    OrderState::expired(Expired::new(
                        id("ioc-unfilled"),
                        time,
                        Some(Decimal::ZERO),
                    )),
                    false,
                ),
                (
                    "ioc-partial",
                    "expired",
                    "1",
                    OrderState::expired(Expired::new(id("ioc-partial"), time, Some(Decimal::ONE))),
                    false,
                ),
                (
                    "fill-unknown",
                    "expired",
                    "not-a-number",
                    OrderState::expired(Expired::new(id("fill-unknown"), time, None)),
                    false,
                ),
                (
                    "cancelled",
                    "canceled",
                    "1",
                    OrderState::inactive(Cancelled::new(id("cancelled"), time, Some(Decimal::ONE))),
                    false,
                ),
                (
                    "rejected",
                    "rejected",
                    "0",
                    OrderState::inactive(OrderError::Rejected(ApiError::OrderRejected(
                        "Alpaca rejected order id-rejected after accepting it".to_string(),
                    ))),
                    false,
                ),
                (
                    "filled",
                    "filled",
                    "2",
                    OrderState::fully_filled(Filled::new(
                        id("filled"),
                        time,
                        Decimal::TWO,
                        Some(Decimal::new(1015, 1)),
                    )),
                    false,
                ),
                (
                    "replaced",
                    "replaced",
                    "0",
                    OrderState::inactive(Cancelled::new(id("replaced"), time, Some(Decimal::ZERO))),
                    false,
                ),
                (
                    "live-covered",
                    "partially_filled",
                    "2",
                    OrderState::fully_filled(Filled::new(
                        id("live-covered"),
                        time,
                        Decimal::TWO,
                        Some(Decimal::new(1015, 1)),
                    )),
                    false,
                ),
                ("new", "new", "0", open("new", Decimal::ZERO), true),
                (
                    "live-fill-unknown",
                    "new",
                    "not-a-number",
                    open("live-fill-unknown", Decimal::ZERO),
                    true,
                ),
                (
                    "partial",
                    "partially_filled",
                    "1",
                    open("partial", Decimal::ONE),
                    true,
                ),
                (
                    "for-the-day",
                    "done_for_day",
                    "1",
                    open("for-the-day", Decimal::ONE),
                    true,
                ),
                (
                    "unknown",
                    "a_status_not_yet_documented",
                    "0",
                    open("unknown", Decimal::ZERO),
                    true,
                ),
            ];

            for (cid, status, filled, expected, held) in cases {
                for bracket in [false, true] {
                    let server = MockServer::start().await;
                    Mock::given(method("POST"))
                        .and(path("/v2/orders"))
                        .respond_with(ok(order_json(cid, "SPY", status, filled)))
                        .expect(1)
                        .mount(&server)
                        .await;
                    let client = client_for(&server);
                    let spy = InstrumentNameExchange::new("SPY");
                    let time_in_force = TimeInForce::GoodUntilCancelled { post_only: false };

                    let state = if bracket {
                        client
                            .open_bracket_order(AlpacaBracketOrderRequest::new(
                                spy,
                                StrategyId::new("strategy"),
                                ClientOrderId::new(cid),
                                Side::Buy,
                                Decimal::TWO,
                                Decimal::ONE_HUNDRED,
                                Decimal::new(120, 0),
                                Decimal::new(90, 0),
                                time_in_force,
                            ))
                            .await
                            .parent
                            .state
                    } else {
                        let request = OrderRequestOpen {
                            key: OrderKey::new(
                                ExchangeId::AlpacaBroker,
                                &spy,
                                StrategyId::new("strategy"),
                                ClientOrderId::new(cid),
                            ),
                            state: RequestOpen::new(
                                Side::Buy,
                                Some(Decimal::ONE_HUNDRED),
                                Decimal::TWO,
                                OrderKind::Limit,
                                time_in_force,
                            ),
                        };
                        client.open_order(request).await.state
                    };

                    assert_eq!(state, expected, "{status} {filled}, bracket: {bracket}");
                    assert_eq!(
                        client.known_live.lock().contains(&ClientOrderId::new(cid)),
                        held,
                        "{status} {filled}, bracket: {bracket}"
                    );
                }
            }
        }

        /// The stream holds an acknowledged order, keeps holding one done for the day (reported
        /// open, not retired), and drops one cancelled.
        #[test]
        fn the_stream_keeps_the_held_orders_in_step() {
            let (tx, mut rx) = mpsc::unbounded_channel();
            let dedup = new_dedup_cache();
            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            let frame = |event: &str, filled: &str| {
                format!(
                    r#"{{"stream":"trade_updates","data":{{"event":"{event}","order":{{"id":"id-a","client_order_id":"a","symbol":"SPY","qty":"2","filled_qty":"{filled}","side":"buy","type":"limit","time_in_force":"gtc","limit_price":"100","status":"{event}"}}}}}}"#
                )
            };
            let cid = ClientOrderId::new("a");

            process_ws_text(
                &frame("new", "0"),
                &tx,
                &dedup,
                &known,
                &CancelsRequested::default(),
                &Amends::default(),
                &mut VenueClock::new(),
                &mut ReplaceTracker::default(),
                &mut crate::client::alpaca::tests::origins_placing(&frame("new", "0")),
            );
            assert!(known.lock().contains(&cid), "acknowledged");

            process_ws_text(
                &frame("done_for_day", "1"),
                &tx,
                &dedup,
                &known,
                &CancelsRequested::default(),
                &Amends::default(),
                &mut VenueClock::new(),
                &mut ReplaceTracker::default(),
                &mut crate::client::alpaca::tests::origins_placing(&frame("done_for_day", "1")),
            );
            assert!(known.lock().contains(&cid), "done for the day is not ended");

            process_ws_text(
                &frame("canceled", "1"),
                &tx,
                &dedup,
                &known,
                &CancelsRequested::default(),
                &Amends::default(),
                &mut VenueClock::new(),
                &mut ReplaceTracker::default(),
                &mut crate::client::alpaca::tests::origins_placing(&frame("canceled", "1")),
            );
            assert!(!known.lock().contains(&cid), "cancelled");

            let events: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
            let [_, done, cancelled] = events.as_slice() else {
                panic!("three events: {events:?}");
            };
            let AccountEventKind::OrderSnapshot(
                rustrade_integration::collection::snapshot::Snapshot(order),
            ) = &done.kind
            else {
                panic!("done_for_day reports an order snapshot: {done:?}");
            };
            let OrderState::Active(ActiveOrderState::Open(open)) = &order.order.state else {
                panic!("open: {order:?}");
            };
            assert_eq!(open.filled_quantity, Decimal::ONE, "with what it filled");
            assert!(matches!(
                cancelled.kind,
                AccountEventKind::OrderCancelled(_)
            ));
        }

        /// A recovered fill that brings an order to its full quantity ends it, so a reconnect's
        /// check does not ask about it.
        #[tokio::test]
        async fn a_recovered_fill_that_completes_an_order_stops_it_being_held() {
            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            let key = alpaca_key("SPY", "a");
            known.lock().live(
                &key,
                Decimal::TWO,
                OrderKind::Limit,
                &Open::new(
                    VenueOrderId::Assigned(OrderId::new("ord-1")),
                    Timestamp::now(),
                    Decimal::ZERO,
                ),
            );

            drive_recover_fills_with(
                vec![activity_json("act-1", "ord-1", "1", Some("1"))],
                new_dedup_cache(),
                &known,
            )
            .await;
            assert!(known.lock().contains(&key.cid), "half filled");

            drive_recover_fills_with(
                vec![activity_json("act-2", "ord-1", "1", Some("2"))],
                new_dedup_cache(),
                &known,
            )
            .await;
            assert!(!known.lock().contains(&key.cid), "filled");
        }

        /// The first check runs as soon as the loop is polled, and a failed one waits for its
        /// backoff rather than running again at once.
        #[tokio::test]
        async fn the_check_loop_runs_at_once_then_waits_out_a_failure() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/orders"))
                .respond_with(ResponseTemplate::new(503))
                .expect(1)
                .mount(&server)
                .await;
            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            hold(&known, &alpaca_key("SPY", "a"));
            let mut unchecked = UncheckedOrders::default();
            unchecked.open(known.lock().instruments());
            let config = Arc::new(AlpacaConfig::with_base_url(
                "test-key".into(),
                "test-secret".into(),
                server.uri(),
            ));
            let (tx, _rx) = mpsc::unbounded_channel();

            let ran = tokio::time::timeout(
                Duration::from_secs(1),
                run_order_checks(
                    &reqwest::Client::new(),
                    &Arc::new(RateLimitTracker::new()),
                    &config,
                    &known,
                    &CancelsRequested::default(),
                    &mut unchecked,
                    &tx,
                ),
            )
            .await;

            assert!(ran.is_err(), "the loop never completes");
            assert!(
                unchecked.contains(&InstrumentNameExchange::new("SPY")),
                "SPY waits for its retry"
            );
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                1,
                "the failed check is not run again at once"
            );
        }

        /// Once the consumer has gone, the loop asks nothing.
        #[tokio::test]
        async fn the_check_loop_waits_once_the_consumer_has_gone() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(503))
                .expect(0)
                .mount(&server)
                .await;
            let known = KnownLiveOrders::shared(ExchangeId::AlpacaBroker);
            hold(&known, &alpaca_key("SPY", "a"));
            let mut unchecked = UncheckedOrders::default();
            unchecked.open(known.lock().instruments());
            let config = Arc::new(AlpacaConfig::with_base_url(
                "test-key".into(),
                "test-secret".into(),
                server.uri(),
            ));
            let (tx, rx) = mpsc::unbounded_channel();
            drop(rx);

            let ran = tokio::time::timeout(
                Duration::from_millis(200),
                run_order_checks(
                    &reqwest::Client::new(),
                    &Arc::new(RateLimitTracker::new()),
                    &config,
                    &known,
                    &CancelsRequested::default(),
                    &mut unchecked,
                    &tx,
                ),
            )
            .await;

            assert!(ran.is_err(), "the loop never completes");
            assert!(
                server.received_requests().await.unwrap().is_empty(),
                "nothing asked once the consumer has gone"
            );
        }

        async fn shortability_with_asset(
            symbol: &str,
            asset: serde_json::Value,
        ) -> (Result<Shortability, UnindexedClientError>, Vec<String>) {
            use crate::client::ShortabilityClient;

            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(200).set_body_json(asset))
                .mount(&server)
                .await;
            let result = client_for(&server)
                .fetch_shortability(&InstrumentNameExchange::new(symbol))
                .await;
            let paths = server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .map(|request| request.url.path().to_owned())
                .collect();
            (result, paths)
        }

        #[tokio::test]
        async fn an_easy_to_borrow_stock_is_shortable_at_no_fee() {
            let (result, paths) = shortability_with_asset(
                "AAPL",
                serde_json::json!({
                    "class": "us_equity",
                    "symbol": "AAPL",
                    "shortable": true,
                    "easy_to_borrow": true,
                    "borrow_status": "easy_to_borrow",
                }),
            )
            .await;

            assert_eq!(
                result.unwrap(),
                Shortability::new()
                    .with_shortable(true)
                    .with_easy_to_borrow(true)
                    .with_fee_rate(Decimal::ZERO)
            );
            assert_eq!(paths, vec!["/v2/assets/AAPL"]);
        }

        #[tokio::test]
        async fn a_hard_to_borrow_stock_has_no_known_fee() {
            let (result, _) = shortability_with_asset(
                "GME",
                serde_json::json!({
                    "class": "us_equity",
                    "shortable": true,
                    "easy_to_borrow": true,
                    "borrow_status": "hard_to_borrow",
                }),
            )
            .await;

            assert_eq!(
                result.unwrap(),
                Shortability::new()
                    .with_shortable(true)
                    .with_easy_to_borrow(false),
                "borrow_status wins over the easy_to_borrow flag, and a hard-to-borrow fee is unknown"
            );
        }

        #[tokio::test]
        async fn without_a_borrow_status_the_easy_to_borrow_flag_is_read() {
            let (result, _) = shortability_with_asset(
                "AAPL",
                serde_json::json!({ "class": "us_equity", "shortable": false, "easy_to_borrow": false }),
            )
            .await;

            assert_eq!(
                result.unwrap(),
                Shortability::new()
                    .with_shortable(false)
                    .with_easy_to_borrow(false)
            );
        }

        #[tokio::test]
        async fn an_asset_without_borrow_fields_is_unknown_but_for_shortable() {
            let (result, paths) = shortability_with_asset(
                "BTC/USD",
                serde_json::json!({ "class": "crypto", "symbol": "BTC/USD", "shortable": false }),
            )
            .await;

            assert_eq!(result.unwrap(), Shortability::new().with_shortable(false));
            assert_eq!(
                paths,
                vec!["/v2/assets/BTC%2FUSD"],
                "a crypto pair's slash is escaped, not read as a path separator"
            );
        }

        #[tokio::test]
        async fn an_option_has_no_shortability() {
            let (result, _) = shortability_with_asset(
                "AAPL250117C00150000",
                serde_json::json!({ "class": "us_option", "shortable": true }),
            )
            .await;

            assert!(
                matches!(
                    result,
                    Err(UnindexedClientError::Api(ApiError::InstrumentInvalid(ref instrument, ref reason)))
                        if instrument.name().as_str() == "AAPL250117C00150000"
                            && reason.contains("option")
                ),
                "{result:?}"
            );
        }

        #[tokio::test]
        async fn a_name_in_another_case_is_read_as_alpacas_symbol() {
            let (result, paths) = shortability_with_asset(
                "aapl",
                serde_json::json!({ "class": "us_equity", "symbol": "AAPL", "shortable": true }),
            )
            .await;

            assert_eq!(result.unwrap(), Shortability::new().with_shortable(true));
            assert_eq!(
                paths,
                vec!["/v2/assets/AAPL"],
                "Alpaca's lookup matches case"
            );
        }

        #[tokio::test]
        async fn an_unknown_symbol_is_an_invalid_instrument() {
            use crate::client::ShortabilityClient;

            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/assets/NOPE"))
                .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                    "code": 40410000,
                    "message": "asset not found for NOPE"
                })))
                .mount(&server)
                .await;

            let result = client_for(&server)
                .fetch_shortability(&InstrumentNameExchange::new("NOPE"))
                .await;

            assert!(
                matches!(
                    result,
                    Err(UnindexedClientError::Api(ApiError::InstrumentInvalid(ref instrument, _)))
                        if instrument.name().as_str() == "NOPE"
                ),
                "{result:?}"
            );
        }

        #[tokio::test]
        async fn late_close_underlyings_are_read_with_the_attribute_filter() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/assets"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
                    {
                        "symbol": "SPY",
                        "class": "us_equity",
                        "status": "active",
                        "attributes": ["has_options", "options_late_close", "an_unlisted_one"],
                    },
                    {
                        "symbol": "IWM",
                        "class": "us_equity",
                        "status": "inactive",
                        "attributes": ["options_late_close"],
                    },
                ])))
                .mount(&server)
                .await;

            let symbols = client_for(&server)
                .fetch_options_late_close_underlyings()
                .await
                .unwrap();

            assert_eq!(
                symbols,
                [AssetNameExchange::new("IWM"), AssetNameExchange::new("SPY")],
                "sorted, an inactive asset kept, and an undocumented attribute read without failing"
            );
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1);
            let query = requests[0]
                .url
                .query_pairs()
                .map(|(key, value)| (key.into_owned(), value.into_owned()))
                .collect::<Vec<_>>();
            assert_eq!(
                query,
                [
                    ("asset_class".to_owned(), "us_equity".to_owned()),
                    ("attributes".to_owned(), "options_late_close".to_owned()),
                ],
                "no status filter, so inactive assets are listed too"
            );
        }

        #[tokio::test]
        async fn a_late_close_response_that_is_not_a_list_of_assets_is_internal() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/assets"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(
                        serde_json::json!([{ "attributes": ["options_late_close"] }]),
                    ),
                )
                .mount(&server)
                .await;

            let result = client_for(&server)
                .fetch_options_late_close_underlyings()
                .await;

            assert!(
                matches!(result, Err(UnindexedClientError::Internal(_))),
                "an asset without a symbol fails the read: {result:?}"
            );
        }

        fn listed(symbol: &str, attributes: Option<&[&str]>) -> AlpacaListedAsset {
            AlpacaListedAsset {
                symbol: SmolStr::new(symbol),
                attributes: attributes
                    .map(|attributes| attributes.iter().map(|&a| a.to_owned()).collect()),
            }
        }

        #[test]
        fn assets_without_the_late_close_attribute_are_left_out_with_a_warning() {
            let (symbols, events) = rustrade_instrument::test_utils::logs::capture(|| {
                late_close_underlyings(vec![
                    listed("QQQ", Some(&["options_late_close"])),
                    listed("AAPL", Some(&["has_options"])),
                    listed("MSFT", Some(&[])),
                    listed("GME", None),
                    listed("QQQ", Some(&["options_late_close"])),
                    listed("DIA", Some(&["options_late_close"])),
                ])
            });

            assert_eq!(
                symbols.unwrap(),
                [AssetNameExchange::new("DIA"), AssetNameExchange::new("QQQ")],
                "sorted, each once"
            );
            let warnings = events
                .iter()
                .filter(|event| event.level == tracing::Level::WARN)
                .collect::<Vec<_>>();
            assert_eq!(warnings.len(), 1, "{events:?}");
            assert!(
                warnings[0]
                    .fields
                    .iter()
                    .any(|(name, value)| *name == "left_out" && value == "3"),
                "{events:?}"
            );
        }

        #[test]
        fn a_list_of_late_close_assets_alone_logs_no_warning() {
            let (symbols, events) = rustrade_instrument::test_utils::logs::capture(|| {
                late_close_underlyings(vec![listed("SPY", Some(&["options_late_close"]))])
            });

            assert_eq!(symbols.unwrap(), [AssetNameExchange::new("SPY")]);
            assert!(
                events
                    .iter()
                    .all(|event| event.level != tracing::Level::WARN),
                "{events:?}"
            );
        }

        #[test]
        fn a_list_of_assets_none_with_the_late_close_attribute_is_internal() {
            let result = late_close_underlyings(vec![
                listed("SPY", None),
                listed("QQQ", Some(&["has_options"])),
            ]);

            assert!(
                matches!(result, Err(UnindexedClientError::Internal(ref message)) if message.contains("SPY")),
                "{result:?}"
            );
        }

        #[test]
        fn an_empty_list_has_no_late_close_underlyings() {
            assert_eq!(late_close_underlyings(Vec::new()).unwrap(), []);
        }

        /// Answers every request with a 429. Every answer but the last says `Retry-After: 0`, so
        /// the client's retries do not wait; the last carries `last`'s header, if any.
        struct RateLimited {
            call: std::sync::atomic::AtomicU32,
            last: Option<(&'static str, String)>,
        }

        impl RateLimited {
            fn mount(last: Option<(&'static str, String)>) -> Self {
                Self {
                    call: std::sync::atomic::AtomicU32::new(0),
                    last,
                }
            }
        }

        impl Respond for RateLimited {
            fn respond(&self, _: &Request) -> ResponseTemplate {
                let call = self.call.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                let response = ResponseTemplate::new(429)
                    .set_body_json(serde_json::json!({"message": "too many requests"}));
                if call < MAX_RATE_LIMIT_ATTEMPTS {
                    return response.insert_header("retry-after", "0");
                }
                match &self.last {
                    Some((name, value)) => response.insert_header(*name, value.as_str()),
                    None => response,
                }
            }
        }

        fn unix_now() -> u64 {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
        }

        #[tokio::test]
        async fn exhausted_429_retries_report_alpacas_wait() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account"))
                .respond_with(RateLimited::mount(Some(("retry-after", "7".to_string()))))
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let url = format!("{}/v2/account", server.uri());
            let error = rest_with_retry::<serde_json::Value>(&rl, || http.get(&url))
                .await
                .unwrap_err();

            let UnindexedClientError::Api(error) = error else {
                panic!("expected Api, got {error:?}");
            };
            assert_eq!(error.retry_after(), Some(Duration::from_secs(7)));
            let blocked_until = rl
                .blocked_until
                .lock()
                .expect("the last refusal pauses the client");
            assert!(
                blocked_until >= tokio::time::Instant::now() + Duration::from_secs(6),
                "the client's next request waits for Alpaca's wait"
            );
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                MAX_RATE_LIMIT_ATTEMPTS as usize
            );
        }

        #[tokio::test]
        async fn exhausted_429_retries_read_the_reset_time_without_retry_after() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account"))
                .respond_with(RateLimited::mount(Some((
                    "x-ratelimit-reset",
                    (unix_now() + 30).to_string(),
                ))))
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let url = format!("{}/v2/account", server.uri());
            let error = rest_with_retry::<serde_json::Value>(&rl, || http.get(&url))
                .await
                .unwrap_err();

            let UnindexedClientError::Api(ApiError::RateLimit {
                retry_after: Some(wait),
                ..
            }) = error
            else {
                panic!("expected a RateLimit with a wait, got {error:?}");
            };
            assert!(
                (Duration::from_secs(29)..=Duration::from_secs(30)).contains(&wait),
                "{wait:?}"
            );
        }

        #[tokio::test]
        async fn exhausted_429_retries_without_a_hint_report_none() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/v2/account"))
                .respond_with(RateLimited::mount(None))
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let url = format!("{}/v2/account", server.uri());
            let error = rest_with_retry::<serde_json::Value>(&rl, || http.get(&url))
                .await
                .unwrap_err();

            assert!(
                matches!(
                    error,
                    UnindexedClientError::Api(ApiError::RateLimit {
                        retry_after: None,
                        ..
                    })
                ),
                "{error:?}"
            );
        }

        #[tokio::test]
        async fn an_exhausted_cancel_reports_alpacas_wait() {
            let server = MockServer::start().await;
            Mock::given(method("DELETE"))
                .and(path("/v2/orders/abc"))
                .respond_with(RateLimited::mount(Some(("retry-after", "5".to_string()))))
                .mount(&server)
                .await;

            let http = reqwest::Client::new();
            let rl = RateLimitTracker::new();
            let url = format!("{}/v2/orders/abc", server.uri());
            let error = rest_delete_with_retry(&rl, || http.delete(&url))
                .await
                .unwrap_err();

            let UnindexedOrderError::Rejected(error) = error else {
                panic!("expected Rejected, got {error:?}");
            };
            assert_eq!(error.retry_after(), Some(Duration::from_secs(5)));
            assert!(
                rl.blocked_until.lock().is_some(),
                "the last refusal pauses the client"
            );
        }
    }

    /// What the stream reports for an order Alpaca replaces, from frames shaped as the paper
    /// account sent them: `pending_replace` on the old order, the replacement's `accepted`, then
    /// `replaced` on the old order.
    /// Alpaca's answer to a read of an order it does not know.
    const ORDER_NOT_FOUND: &str = r#"{"code":40410000,"message":"order not found"}"#;

    /// A WS server that authorises and acknowledges the listen, sends `frames`, then only pings,
    /// every second, so the heartbeat holds. Returns its URL, and when it sent the frames.
    async fn serve_frames(
        frames: Vec<String>,
    ) -> (String, tokio::sync::oneshot::Receiver<tokio::time::Instant>) {
        serve_frames_then(frames, false).await
    }

    /// [`serve_frames`], closing the connection after the frames when `close` is set. It accepts
    /// one connection only, so a reconnect finds no server.
    async fn serve_frames_then(
        frames: Vec<String>,
        close: bool,
    ) -> (String, tokio::sync::oneshot::Receiver<tokio::time::Instant>) {
        use futures::{SinkExt as _, StreamExt as _};
        use tokio_tungstenite::tungstenite::Message;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_url = format!("ws://{}", listener.local_addr().unwrap());
        let (sent_tx, sent_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            // Without it, a frame can wait in the kernel for the client's delayed ACK, which is
            // real time the paused clock does not wait for.
            stream.set_nodelay(true).unwrap();
            let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                return;
            };
            for answer in [
                r#"{"stream":"authorization","data":{"status":"authorized","action":"authenticate"}}"#,
                r#"{"stream":"listening","data":{"streams":["trade_updates"]}}"#,
            ] {
                let Some(Ok(_)) = ws.next().await else {
                    return;
                };
                if ws.send(Message::text(answer)).await.is_err() {
                    return;
                }
            }
            for frame in frames {
                if ws.send(Message::text(frame)).await.is_err() {
                    return;
                }
            }
            let _ = sent_tx.send(tokio::time::Instant::now());
            if close {
                let _ = ws.close(None).await;
                return;
            }
            let mut pings = tokio::time::interval(Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = pings.tick() => {
                        if ws.send(Message::Ping(Default::default())).await.is_err() {
                            return;
                        }
                    }
                    message = ws.next() => {
                        if !matches!(message, Some(Ok(_))) {
                            return;
                        }
                    }
                }
            }
        });
        (ws_url, sent_rx)
    }

    /// The stream task on `ws_url`, reading orders from `rest_url` and taking `placed` as the
    /// orders this client placed, and its events.
    fn spawn_stream(
        ws_url: String,
        rest_url: String,
        placed: PlacedOrders,
    ) -> mpsc::UnboundedReceiver<UnindexedAccountEvent> {
        let mut config = AlpacaConfig::with_base_url("key".into(), "secret".into(), rest_url);
        config.ws_url_override = Some(ws_url);
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(connection_manager(
            tx,
            new_dedup_cache(),
            Arc::new(config),
            reqwest::Client::new(),
            Arc::new(RateLimitTracker::new()),
            KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
            placed,
            CancelsRequested::default(),
            Amends::default(),
            Vec::new(),
            None,
        ));
        rx
    }

    /// The account stream reports the fills of an order Alpaca placed itself as liquidations,
    /// reading the order's origin over REST, since the stream does not carry it.
    mod broker_origin {
        use super::*;
        use std::sync::atomic::{AtomicUsize, Ordering};

        /// The sale of an in-the-money 0DTE put, filled on the order `id`.
        fn sell_out_fill(id: &str) -> String {
            format!(
                r#"{{"stream":"trade_updates","data":{{"event":"fill","execution_id":"exec-{id}","order":{{"id":"{id}","client_order_id":"cid-{id}","symbol":"SPY261204P00700000","qty":"1","filled_qty":"1","side":"sell","type":"market","time_in_force":"day","status":"filled"}},"price":"12.00","qty":"1","timestamp":"2026-12-04T20:45:00Z"}}}}"#
            )
        }

        /// The `GET /v2/orders/{id}` answer for an order with `origin`.
        fn order_read(id: &str, origin: &str) -> String {
            format!(
                r#"{{"id":"{id}","client_order_id":"cid-{id}","symbol":"SPY261204P00700000","qty":"1","filled_qty":"1","status":"filled","side":"sell","type":"market","time_in_force":"day","limit_price":null,"stop_price":null,"trail_percent":null,"trail_price":null,"created_at":"2026-12-04T20:45:00Z","updated_at":"2026-12-04T20:45:00Z","origin":"{origin}","broker_reason":"options_expiration","source":null}}"#
            )
        }

        /// The origin of each trade in `events`, and the kinds of the others, in order.
        fn kinds(events: &[UnindexedAccountEvent]) -> Vec<String> {
            events
                .iter()
                .map(|event| match &event.kind {
                    AccountEventKind::Trade(trade) => format!("trade {}", trade.origin),
                    AccountEventKind::OrderSnapshot(_) => "snapshot".to_owned(),
                    other => format!("{other:?}"),
                })
                .collect()
        }

        /// The first `n` events of `rx`, within ten seconds of the paused clock.
        async fn take(
            rx: &mut mpsc::UnboundedReceiver<UnindexedAccountEvent>,
            n: usize,
        ) -> Vec<UnindexedAccountEvent> {
            let mut events = Vec::new();
            while events.len() < n {
                let event = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .expect("the stream sends the events")
                    .expect("the stream is open");
                events.push(event);
            }
            events
        }

        #[tokio::test(start_paused = true)]
        async fn a_fill_of_an_order_alpaca_placed_is_a_liquidation() {
            static READS: AtomicUsize = AtomicUsize::new(0);
            let (ws_url, _sent) = serve_frames(vec![sell_out_fill("broker-1")]).await;
            let rest_url = crate::client::test_http::serve(|method, path| {
                READS.fetch_add(1, Ordering::SeqCst);
                if method == "GET" && path == "/v2/orders/broker-1" {
                    (200, order_read("broker-1", "broker"))
                } else {
                    (404, ORDER_NOT_FOUND.to_string())
                }
            })
            .await;
            let mut rx = spawn_stream(ws_url, rest_url, PlacedOrders::default());

            let events = take(&mut rx, 2).await;
            assert_eq!(kinds(&events), ["trade liquidation", "snapshot"]);
            assert_eq!(READS.load(Ordering::SeqCst), 1, "one read of the order");
        }

        #[tokio::test(start_paused = true)]
        async fn a_fill_of_an_order_another_client_placed_is_read_and_stays_an_order() {
            let (ws_url, _sent) = serve_frames(vec![sell_out_fill("theirs")]).await;
            let rest_url = crate::client::test_http::serve(|method, path| {
                if method == "GET" && path == "/v2/orders/theirs" {
                    (200, order_read("theirs", "client"))
                } else {
                    (404, ORDER_NOT_FOUND.to_string())
                }
            })
            .await;
            let mut rx = spawn_stream(ws_url, rest_url, PlacedOrders::default());

            let events = take(&mut rx, 2).await;
            assert_eq!(kinds(&events), ["trade order", "snapshot"]);
        }

        #[tokio::test(start_paused = true)]
        async fn a_fill_of_an_order_this_client_placed_is_sent_without_a_read() {
            static READS: AtomicUsize = AtomicUsize::new(0);
            let (ws_url, _sent) = serve_frames(vec![sell_out_fill("ours")]).await;
            let rest_url = crate::client::test_http::serve(|_, _| {
                READS.fetch_add(1, Ordering::SeqCst);
                (200, order_read("ours", "broker"))
            })
            .await;
            let placed = PlacedOrders::default();
            placed.insert(["ours"]);
            let mut rx = spawn_stream(ws_url, rest_url, placed);

            let events = take(&mut rx, 2).await;
            assert_eq!(kinds(&events), ["trade order", "snapshot"]);
            assert_eq!(READS.load(Ordering::SeqCst), 0, "no read");
        }

        /// A read that finds no order lets the fill go as an ordinary order, at once, not after
        /// the hold.
        #[tokio::test(start_paused = true)]
        async fn a_fill_whose_order_cannot_be_read_is_sent_as_an_order() {
            let (ws_url, sent) = serve_frames(vec![sell_out_fill("gone")]).await;
            let rest_url =
                crate::client::test_http::serve(|_, _| (404, ORDER_NOT_FOUND.to_string())).await;
            let mut rx = spawn_stream(ws_url, rest_url, PlacedOrders::default());

            let sent = sent.await.expect("the server sent the fill");
            let events = take(&mut rx, 2).await;
            assert_eq!(kinds(&events), ["trade order", "snapshot"]);
            assert!(
                tokio::time::Instant::now() - sent < super::origin::ORIGIN_HOLD,
                "sent on the read's answer, not the hold's end"
            );
        }

        /// A read that never answers lets the fill go as an ordinary order once the hold runs out.
        #[tokio::test(start_paused = true)]
        async fn a_fill_whose_read_stalls_is_sent_as_an_order_when_the_hold_runs_out() {
            use super::origin::ORIGIN_HOLD;

            let (ws_url, sent) = serve_frames(vec![sell_out_fill("slow")]).await;
            // Accepts the connection and never answers.
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let rest_url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok((stream, _)) = listener.accept().await {
                    held.push(stream);
                }
            });
            let mut rx = spawn_stream(ws_url, rest_url, PlacedOrders::default());

            let sent = sent.await.expect("the server sent the fill");
            let events = take(&mut rx, 2).await;
            assert_eq!(kinds(&events), ["trade order", "snapshot"]);
            let waited = tokio::time::Instant::now() - sent;
            assert!(
                waited >= ORIGIN_HOLD && waited < ORIGIN_HOLD + Duration::from_millis(1_500),
                "sent {waited:?} after the fill"
            );
        }

        /// A disconnect while a fill waits for its order's read sends the fill at once, as an
        /// ordinary order, rather than drop it: the stream has already recorded it as delivered,
        /// so the reconnect's fill recovery would not deliver it again.
        #[tokio::test(start_paused = true)]
        async fn a_disconnect_sends_a_held_fill_as_an_order() {
            use super::origin::ORIGIN_HOLD;

            let (ws_url, sent) = serve_frames_then(vec![sell_out_fill("held")], true).await;
            // Accepts the connection and never answers.
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let rest_url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok((stream, _)) = listener.accept().await {
                    held.push(stream);
                }
            });
            let mut rx = spawn_stream(ws_url, rest_url, PlacedOrders::default());

            let sent = sent.await.expect("the server sent the fill");
            let events = take(&mut rx, 2).await;
            assert_eq!(kinds(&events), ["trade order", "snapshot"]);
            assert!(
                tokio::time::Instant::now() - sent < ORIGIN_HOLD,
                "sent at the disconnect, not the hold's end"
            );
        }

        /// A correction carries the fill it corrects to, so a correction of a fill of Alpaca's
        /// own order waits for the read and its replacement trade is a liquidation, while another
        /// event of an order this client did not place is sent at once, without a read.
        #[tokio::test(start_paused = true)]
        async fn a_correction_waits_for_the_origin_as_a_fill_and_other_events_do_not() {
            static READS: AtomicUsize = AtomicUsize::new(0);
            let order = |id: &str, status: &str| {
                format!(
                    r#""order":{{"id":"{id}","client_order_id":"cid-{id}","symbol":"SPY261204P00700000","qty":"1","filled_qty":"1","side":"sell","type":"market","time_in_force":"day","status":"{status}"}},"timestamp":"2026-12-04T20:46:00Z""#
                )
            };
            let correction = format!(
                r#"{{"stream":"trade_updates","data":{{"event":"trade_correct","execution_id":"exec-c","previous_execution_id":"exec-a","price":"11.50","qty":"1",{}}}}}"#,
                order("broker-1", "filled")
            );
            let other = format!(
                r#"{{"stream":"trade_updates","data":{{"event":"new",{}}}}}"#,
                order("theirs", "new")
            );
            let (ws_url, _sent) = serve_frames(vec![other, correction]).await;
            let rest_url = crate::client::test_http::serve(|method, path| {
                READS.fetch_add(1, Ordering::SeqCst);
                if method == "GET" && path == "/v2/orders/broker-1" {
                    (200, order_read("broker-1", "broker"))
                } else {
                    (404, ORDER_NOT_FOUND.to_string())
                }
            })
            .await;
            let mut rx = spawn_stream(ws_url, rest_url, PlacedOrders::default());

            let events = take(&mut rx, 2).await;
            let AccountEventKind::OrderSnapshot(snapshot) = &events[0].kind else {
                panic!("the other order's snapshot first: {:?}", events[0]);
            };
            assert_eq!(snapshot.0.order.key.cid.0.as_str(), "cid-theirs");
            let AccountEventKind::TradeAmended(amendment) = &events[1].kind else {
                panic!("the correction: {:?}", events[1]);
            };
            let TradeAmendmentKind::Corrected { replacement } = &amendment.kind else {
                panic!("a full replacement: {:?}", amendment.kind);
            };
            assert_eq!(replacement.origin, TradeOrigin::Liquidation);
            assert_eq!(
                READS.load(Ordering::SeqCst),
                1,
                "one read, of the corrected order only"
            );
        }
    }

    mod replaces {
        use super::*;

        const OLD: &str = "id-old";
        const NEW: &str = "id-new";

        fn frame(
            event: &str,
            id: &str,
            cid: &str,
            status: &str,
            filled: &str,
            links: &str,
        ) -> String {
            format!(
                r#"{{"stream":"trade_updates","data":{{"event":"{event}","timestamp":"2026-11-17T01:46:40.7Z","order":{{"id":"{id}","client_order_id":"{cid}","symbol":"BTC/USD","qty":"0.02","filled_qty":"{filled}","side":"buy","type":"limit","time_in_force":"gtc","limit_price":"1000","status":"{status}"{links}}}}}}}"#
            )
        }

        fn old_new() -> String {
            frame("new", OLD, "c-old", "new", "0", "")
        }

        fn pending_replace() -> String {
            frame(
                "pending_replace",
                OLD,
                "c-old",
                "pending_replace",
                "0",
                r#","replaced_by":"id-new""#,
            )
        }

        fn accepted() -> String {
            frame(
                "accepted",
                NEW,
                "c-new",
                "accepted",
                "0",
                r#","replaces":"id-old""#,
            )
        }

        fn replaced() -> String {
            frame(
                "replaced",
                OLD,
                "c-old",
                "replaced",
                "0",
                r#","replaced_by":"id-new""#,
            )
        }

        /// One account stream's state, fed frames one at a time.
        struct Stream {
            tx: mpsc::UnboundedSender<UnindexedAccountEvent>,
            rx: mpsc::UnboundedReceiver<UnindexedAccountEvent>,
            dedup: SharedDedupCache,
            known: SharedKnownLiveOrders,
            clock: VenueClock,
            replaces: ReplaceTracker,
        }

        impl Stream {
            fn new() -> Self {
                let (tx, rx) = mpsc::unbounded_channel();
                Self {
                    tx,
                    rx,
                    dedup: new_dedup_cache(),
                    known: KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
                    clock: VenueClock::new(),
                    replaces: ReplaceTracker::default(),
                }
            }

            /// The events sent for `frame`.
            fn feed(&mut self, frame: &str) -> Vec<UnindexedAccountEvent> {
                process_ws_text(
                    frame,
                    &self.tx,
                    &self.dedup,
                    &self.known,
                    &CancelsRequested::default(),
                    &Amends::default(),
                    &mut self.clock,
                    &mut self.replaces,
                    &mut origins_placing(frame),
                );
                std::iter::from_fn(|| self.rx.try_recv().ok()).collect()
            }

            fn holds_live(&self, cid: &str) -> bool {
                self.known.lock().contains(&ClientOrderId::new(cid))
            }
        }

        fn report(event: &UnindexedAccountEvent) -> &UnindexedOrderReport {
            let AccountEventKind::OrderSnapshot(snapshot) = &event.kind else {
                panic!("an order snapshot: {event:?}");
            };
            &snapshot.0
        }

        /// The cid, order id and fill of an ended `Cancelled` snapshot, unlinked.
        fn ended(event: &UnindexedAccountEvent) -> (String, String, Option<Decimal>) {
            let report = report(event);
            assert_eq!(report.replaces, None, "an ended snapshot is not linked");
            assert_eq!(report.reported, ReportedTerms::NONE);
            let OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) =
                &report.order.state
            else {
                panic!("cancelled: {report:?}");
            };
            (
                report.order.key.cid.0.to_string(),
                cancelled.id.0.to_string(),
                cancelled.filled_quantity,
            )
        }

        fn linked_to_old(event: &UnindexedAccountEvent) -> Option<Replaces> {
            let report = report(event);
            assert!(matches!(
                report.order.state,
                OrderState::Active(ActiveOrderState::Open(_))
            ));
            report.replaces.clone()
        }

        /// In the order seen: nothing for `pending_replace`; the replacement linked to the old
        /// order by its id and client order id; the old order's end at once, as an ended snapshot,
        /// which stops the client holding it as live.
        #[test]
        fn a_replace_reports_the_replacement_linked_then_the_old_order_ended() {
            let mut stream = Stream::new();
            assert_eq!(stream.feed(&old_new()).len(), 1);

            assert!(stream.feed(&pending_replace()).is_empty());
            let new = stream.feed(&accepted());
            assert_eq!(new.len(), 1);
            assert_eq!(
                linked_to_old(&new[0]),
                Some(Replaces::new(OrderId::new(OLD)).with_cid(ClientOrderId::new("c-old")))
            );
            let old = stream.feed(&replaced());
            assert_eq!(old.len(), 1);
            assert_eq!(
                ended(&old[0]),
                ("c-old".to_string(), OLD.to_string(), Some(Decimal::ZERO))
            );

            assert!(stream.holds_live("c-new"));
            assert!(!stream.holds_live("c-old"));
        }

        /// An old order's end arriving before its replacement is sent right after it.
        #[test]
        fn an_end_arriving_first_follows_its_replacement() {
            let mut stream = Stream::new();
            stream.feed(&old_new());
            stream.feed(&pending_replace());

            assert!(stream.feed(&replaced()).is_empty());
            assert!(
                stream.holds_live("c-old"),
                "an end held is not yet observed"
            );
            let events = stream.feed(&accepted());

            assert_eq!(events.len(), 2);
            assert!(linked_to_old(&events[0]).is_some());
            assert_eq!(ended(&events[1]).0, "c-old");
            assert!(!stream.holds_live("c-old"));
        }

        /// Every live report of a replacement is linked, a fill's included; one whose
        /// `pending_replace` was not seen is linked by the old order's id alone.
        #[test]
        fn every_live_report_of_a_replacement_is_linked() {
            let mut stream = Stream::new();
            // A fill frame carries the execution beside the order.
            let fill = frame(
                "partial_fill",
                NEW,
                "c-new",
                "partially_filled",
                "0.01",
                r#","replaces":"id-old""#,
            )
            .replace(
                r#""order":"#,
                r#""price":"1000","qty":"0.01","execution_id":"exec-1","order":"#,
            );

            let events = stream.feed(&fill);

            assert_eq!(events.len(), 2, "{events:?}");
            assert!(matches!(events[0].kind, AccountEventKind::Trade(_)));
            assert_eq!(
                linked_to_old(&events[1]),
                Some(Replaces::new(OrderId::new(OLD)))
            );
        }

        /// A replacement Alpaca rejected, as when the old order filled first, ends as cancelled,
        /// not as a failed open, and releases the old order's end held for it.
        #[test]
        fn a_rejected_replacement_ends_cancelled_and_releases_the_old_end() {
            let mut stream = Stream::new();
            stream.feed(&pending_replace());
            stream.feed(&replaced());

            let events = stream.feed(&frame(
                "rejected",
                NEW,
                "c-new",
                "rejected",
                "0",
                r#","replaces":"id-old""#,
            ));

            assert_eq!(events.len(), 2, "{events:?}");
            assert_eq!(
                ended(&events[0]),
                ("c-new".to_string(), NEW.to_string(), Some(Decimal::ZERO))
            );
            assert_eq!(ended(&events[1]).0, "c-old");
        }

        /// A chain: each replacement is linked to the one before it, and a replaced order that
        /// replaced another ends unlinked.
        #[test]
        fn a_chain_of_replaces_links_each_to_the_one_before() {
            let mut stream = Stream::new();
            stream.feed(&pending_replace());
            stream.feed(&accepted());
            stream.feed(&replaced());

            assert!(
                stream
                    .feed(&frame(
                        "pending_replace",
                        NEW,
                        "c-new",
                        "pending_replace",
                        "0",
                        r#","replaces":"id-old","replaced_by":"id-third""#,
                    ))
                    .is_empty()
            );
            let third = stream.feed(&frame(
                "accepted",
                "id-third",
                "c-third",
                "accepted",
                "0",
                r#","replaces":"id-new""#,
            ));
            assert_eq!(
                linked_to_old(&third[0]),
                Some(Replaces::new(OrderId::new(NEW)).with_cid(ClientOrderId::new("c-new")))
            );
            let second_end = stream.feed(&frame(
                "replaced",
                NEW,
                "c-new",
                "replaced",
                "0",
                r#","replaces":"id-old","replaced_by":"id-third""#,
            ));
            assert_eq!(second_end.len(), 1);
            assert_eq!(ended(&second_end[0]).0, "c-new");
        }

        /// A `replaced` payload that cannot be read as an order still ends it, as a cancel.
        #[test]
        fn an_unreadable_replaced_order_still_ends_as_a_cancel() {
            let mut stream = Stream::new();
            let events = stream.feed(
                &frame("replaced", OLD, "c-old", "replaced", "0", "")
                    .replace(r#""side":"buy""#, r#""side":"sideways""#),
            );

            assert_eq!(events.len(), 1);
            let AccountEventKind::OrderCancelled(response) = &events[0].kind else {
                panic!("a cancel: {events:?}");
            };
            assert_eq!(response.key.cid, ClientOrderId::new("c-old"));
            assert!(response.state.is_ok());
        }

        /// A listing links a replacement to the order it replaces, and nothing else.
        #[test]
        fn a_listed_replacement_is_linked_to_the_order_it_replaces() {
            let mut replacement = make_order_response(NEW, "AAPL");
            replacement.replaces = Some(OLD.to_string());
            let orders = vec![replacement, make_order_response("id-plain", "AAPL")];

            let snapshots = build_instrument_snapshots(orders, Vec::new(), &[]);

            let links: Vec<_> = snapshots
                .iter()
                .flat_map(|snapshot| &snapshot.orders)
                .map(|report| (report.order.key.cid.0.to_string(), report.replaces.clone()))
                .collect();
            assert_eq!(
                links,
                vec![
                    (NEW.to_string(), Some(Replaces::new(OrderId::new(OLD)))),
                    ("id-plain".to_string(), None),
                ]
            );
        }

        /// A read of a replacement gives up, timed out, three holds after it started, when the
        /// server never answers.
        #[tokio::test(start_paused = true)]
        async fn a_read_of_a_replacement_times_out_after_three_holds() {
            use super::replace::REPLACED_HOLD;

            // Accepts each connection and holds it open without answering.
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let rest_url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok((stream, _)) = listener.accept().await {
                    held.push(stream);
                }
            });
            let config = AlpacaConfig::with_base_url("key".into(), "secret".into(), rest_url);

            let started = tokio::time::Instant::now();
            let (id, read) = read_order(
                reqwest::Client::new(),
                Arc::new(RateLimitTracker::new()),
                Arc::new(config),
                SmolStr::new(NEW),
            )
            .await;
            assert_eq!(id, NEW);
            assert!(
                matches!(
                    read,
                    Err(UnindexedClientError::Connectivity(
                        ConnectivityError::Timeout
                    ))
                ),
                "{read:?}"
            );
            assert_eq!(tokio::time::Instant::now() - started, 3 * REPLACED_HOLD);
        }

        /// A read of a replacement that fails, finds no order, or finds it ended reports nothing,
        /// and leaves the end held to its hold.
        #[test]
        fn a_read_that_fails_or_finds_no_live_replacement_reports_nothing() {
            let mut ended_replacement = make_order_response(NEW, "BTC/USD");
            ended_replacement.status = Some("filled".to_string());
            ended_replacement.replaces = Some(OLD.to_string());
            let reads = [
                Err(UnindexedClientError::Connectivity(
                    ConnectivityError::Timeout,
                )),
                Ok(None),
                Ok(Some(ended_replacement)),
            ];
            for read in reads {
                let mut stream = Stream::new();
                assert!(stream.feed(&replaced()).is_empty(), "the end is held");
                let now = tokio::time::Instant::now();

                let events =
                    replacement_read_events(&SmolStr::new(NEW), read, &mut stream.replaces, now);
                assert!(events.is_empty(), "{events:?}");
                assert!(stream.replaces.next_deadline().is_some(), "still held");
            }
        }

        /// A live read that names no order it replaces is linked to the order whose `replaced`
        /// asked for it, and releases that order's end.
        #[test]
        fn a_read_naming_no_replaced_order_is_linked_to_the_one_that_asked() {
            let mut stream = Stream::new();
            stream.feed(&replaced());
            let mut replacement = make_order_response(NEW, "BTC/USD");
            replacement.client_order_id = Some("c-new".to_string());
            replacement.status = Some("new".to_string());

            let events = replacement_read_events(
                &SmolStr::new(NEW),
                Ok(Some(replacement)),
                &mut stream.replaces,
                tokio::time::Instant::now(),
            );
            assert_eq!(events.len(), 2);
            assert_eq!(
                linked_to_old(&events[0]),
                Some(Replaces::new(OrderId::new(OLD)).with_cid(ClientOrderId::new("c-old")))
            );
            assert_eq!(
                ended(&events[1]),
                ("c-old".to_string(), OLD.to_string(), Some(Decimal::ZERO))
            );
        }

        /// A WS server that authorises and acknowledges the listen, sends a `replaced` whose
        /// replacement it never reports, then only pings, every second, so the heartbeat holds.
        /// Returns its URL, and when it sent the `replaced`.
        async fn serve_a_replaced_alone()
        -> (String, tokio::sync::oneshot::Receiver<tokio::time::Instant>) {
            super::serve_frames(vec![replaced()]).await
        }

        /// The stream task on `ws_url`, reading orders from `rest_url`, and its events.
        fn spawn_stream(
            ws_url: String,
            rest_url: String,
        ) -> mpsc::UnboundedReceiver<UnindexedAccountEvent> {
            super::spawn_stream(ws_url, rest_url, PlacedOrders::default())
        }

        /// The stream task sends an end held for a replacement whose event never comes once the
        /// hold runs out, on its own timer, and not before. Here the read of the replacement
        /// finds no order.
        #[tokio::test(start_paused = true)]
        async fn the_stream_sends_a_held_end_when_its_hold_runs_out() {
            use super::replace::REPLACED_HOLD;

            let (ws_url, sent_rx) = serve_a_replaced_alone().await;
            let rest_url =
                crate::client::test_http::serve(|_, _| (404, ORDER_NOT_FOUND.to_string())).await;
            let mut rx = spawn_stream(ws_url, rest_url);

            let sent = sent_rx.await.expect("the server sent the `replaced`");
            let event = tokio::time::timeout(2 * REPLACED_HOLD, rx.recv())
                .await
                .expect("the held end is sent")
                .expect("the stream is open");
            // The upper bound allows for the paused clock advancing to the server's next ping
            // before the client reads the frame, which starts the hold later.
            let waited = tokio::time::Instant::now() - sent;
            assert!(
                waited >= REPLACED_HOLD && waited < REPLACED_HOLD + Duration::from_millis(1_500),
                "sent {waited:?} after the `replaced`"
            );
            assert_eq!(
                ended(&event),
                ("c-old".to_string(), OLD.to_string(), Some(Decimal::ZERO))
            );
        }

        /// A `replaced` alone, as Alpaca sends an equity's replace: the stream task reads the
        /// replacement, reports it linked to the old order by its id and client order id, then
        /// the old order's end, without waiting out the hold.
        #[tokio::test(start_paused = true)]
        async fn a_replaced_alone_is_followed_by_its_replacement_read_over_rest() {
            use super::replace::REPLACED_HOLD;

            let (ws_url, sent_rx) = serve_a_replaced_alone().await;
            let rest_url = crate::client::test_http::serve(|method, path| {
                if method == "GET" && path == "/v2/orders/id-new" {
                    let order = r#"{"id":"id-new","client_order_id":"c-new","symbol":"BTC/USD","qty":"2","filled_qty":"0","status":"new","side":"buy","type":"limit","time_in_force":"gtc","limit_price":"1001","stop_price":null,"trail_percent":null,"trail_price":null,"created_at":"2026-11-17T01:43:00Z","updated_at":"2026-11-17T01:43:00Z","replaces":"id-old"}"#;
                    (200, order.to_string())
                } else {
                    (404, ORDER_NOT_FOUND.to_string())
                }
            })
            .await;
            let mut rx = spawn_stream(ws_url, rest_url);

            let sent = sent_rx.await.expect("the server sent the `replaced`");
            let mut events = Vec::new();
            for _ in 0..2 {
                events.push(
                    tokio::time::timeout(REPLACED_HOLD, rx.recv())
                        .await
                        .expect("sent before the hold runs out")
                        .expect("the stream is open"),
                );
            }
            assert!(tokio::time::Instant::now() - sent < REPLACED_HOLD);
            assert_eq!(
                report(&events[0]).order.key.cid,
                ClientOrderId::new("c-new")
            );
            assert_eq!(
                linked_to_old(&events[0]),
                Some(Replaces::new(OrderId::new(OLD)).with_cid(ClientOrderId::new("c-old")))
            );
            assert_eq!(
                ended(&events[1]),
                ("c-old".to_string(), OLD.to_string(), Some(Decimal::ZERO))
            );
        }
    }

    /// What the account stream and the REST reads report of an order this client amended: the
    /// replacement under the order's own client order id, and no end of the order replaced.
    mod amends {
        use super::*;

        const OLD: &str = "id-old";
        const NEW: &str = "id-new";
        /// The order's own client order id, and the one derived for its replacement.
        const LOGICAL: &str = "order-1";
        const DERIVED: &str = "order-1~msh6abr4";

        fn frame(event: &str, id: &str, cid: &str, status: &str, links: &str) -> String {
            format!(
                r#"{{"stream":"trade_updates","data":{{"event":"{event}","timestamp":"2026-12-13T01:46:40.7Z","order":{{"id":"{id}","client_order_id":"{cid}","symbol":"BTC/USD","qty":"0.02","filled_qty":"0","side":"buy","type":"limit","time_in_force":"gtc","limit_price":"1000","status":"{status}"{links}}}}}}}"#
            )
        }

        fn fill(id: &str, cid: &str, links: &str) -> String {
            format!(
                r#"{{"stream":"trade_updates","data":{{"event":"partial_fill","timestamp":"2026-12-13T01:46:41Z","price":"1000","qty":"0.01","execution_id":"exec-1","order":{{"id":"{id}","client_order_id":"{cid}","symbol":"BTC/USD","qty":"0.02","filled_qty":"0.01","side":"buy","type":"limit","time_in_force":"gtc","limit_price":"1000","status":"partially_filled"{links}}}}}}}"#
            )
        }

        fn old_new() -> String {
            frame("new", OLD, LOGICAL, "new", "")
        }

        fn pending_replace() -> String {
            frame(
                "pending_replace",
                OLD,
                LOGICAL,
                "pending_replace",
                r#","replaced_by":"id-new""#,
            )
        }

        fn accepted() -> String {
            frame(
                "accepted",
                NEW,
                DERIVED,
                "accepted",
                r#","replaces":"id-old""#,
            )
        }

        fn replaced() -> String {
            frame(
                "replaced",
                OLD,
                LOGICAL,
                "replaced",
                r#","replaced_by":"id-new""#,
            )
        }

        /// One account stream's state, with the client's registry of amends.
        struct Stream {
            tx: mpsc::UnboundedSender<UnindexedAccountEvent>,
            rx: mpsc::UnboundedReceiver<UnindexedAccountEvent>,
            dedup: SharedDedupCache,
            known: SharedKnownLiveOrders,
            clock: VenueClock,
            replaces: ReplaceTracker,
            amends: Amends,
        }

        impl Stream {
            fn new() -> Self {
                let (tx, rx) = mpsc::unbounded_channel();
                Self {
                    tx,
                    rx,
                    dedup: new_dedup_cache(),
                    known: KnownLiveOrders::shared(ExchangeId::AlpacaBroker),
                    clock: VenueClock::new(),
                    replaces: ReplaceTracker::default(),
                    amends: Amends::default(),
                }
            }

            fn feed(&mut self, frame: &str) -> Vec<UnindexedAccountEvent> {
                process_ws_text(
                    frame,
                    &self.tx,
                    &self.dedup,
                    &self.known,
                    &CancelsRequested::default(),
                    &self.amends,
                    &mut self.clock,
                    &mut self.replaces,
                    &mut origins_placing(frame),
                );
                std::iter::from_fn(|| self.rx.try_recv().ok()).collect()
            }
        }

        fn report(event: &UnindexedAccountEvent) -> &UnindexedOrderReport {
            let AccountEventKind::OrderSnapshot(snapshot) = &event.kind else {
                panic!("an order snapshot: {event:?}");
            };
            &snapshot.0
        }

        fn venue_id(report: &UnindexedOrderReport) -> &VenueOrderId {
            let OrderState::Active(ActiveOrderState::Open(open)) = &report.order.state else {
                panic!("a live order: {report:?}");
            };
            &open.id
        }

        /// The crypto replace, as Alpaca sends it: the replacement is reported under the order's
        /// own client order id, linked by the old venue order id alone, and the old order's end is
        /// not reported at all, whether the order was amended by this client or not, as it would
        /// end the order.
        #[test]
        fn a_replacement_of_an_amend_is_reported_under_the_orders_own_client_order_id() {
            let mut stream = Stream::new();
            drop(stream.amends.register(OLD.into()).unwrap());
            assert_eq!(stream.feed(&old_new()).len(), 1);

            assert!(stream.feed(&pending_replace()).is_empty());
            let accepted = stream.feed(&accepted());
            let [event] = accepted.as_slice() else {
                panic!("the replacement: {accepted:?}");
            };
            let replacement = report(event);
            assert_eq!(replacement.order.key.cid, ClientOrderId::new(LOGICAL));
            assert_eq!(
                venue_id(replacement),
                &VenueOrderId::Assigned(OrderId::new(NEW))
            );
            assert_eq!(
                replacement.replaces,
                Some(Replaces::new(OrderId::new(OLD))),
                "the client order id is unchanged, so the link names none"
            );

            assert!(
                stream.feed(&replaced()).is_empty(),
                "the end of the order replaced would end the order"
            );
            assert!(
                stream.replaces.take_reads().is_empty(),
                "the replacement was reported, so nothing is read"
            );
            assert!(stream.known.lock().contains(&ClientOrderId::new(LOGICAL)));
        }

        /// A `replaced` of an order this client amended, with the replacement not yet seen, as an
        /// equity's replace goes: nothing is held or reported, and the replacement is read so it
        /// is reported, linked, without the end.
        #[test]
        fn a_replaced_alone_of_an_amend_asks_for_the_replacement_and_reports_no_end() {
            let mut stream = Stream::new();
            drop(stream.amends.register(OLD.into()).unwrap());
            assert_eq!(stream.feed(&old_new()).len(), 1);

            assert!(stream.feed(&replaced()).is_empty());
            assert!(stream.feed(&replaced()).is_empty(), "a replay");
            assert_eq!(
                stream.replaces.take_reads(),
                vec![SmolStr::new(NEW)],
                "read once"
            );
            assert_eq!(
                stream.replaces.next_deadline(),
                None,
                "nothing is held, so no hold runs out and reports the end"
            );
            assert!(
                stream
                    .replaces
                    .expire(tokio::time::Instant::now() + Duration::from_secs(3_600))
                    .is_empty()
            );

            // The read of the replacement is reported, linked to the order replaced.
            let order: AlpacaOrderResponse = serde_json::from_value(serde_json::json!({
                "id": NEW, "client_order_id": DERIVED, "symbol": "BTC/USD", "qty": "0.02",
                "filled_qty": "0", "status": "new", "side": "buy", "type": "limit",
                "time_in_force": "gtc", "limit_price": "1001",
                "created_at": "2026-12-13T01:46:40Z", "replaces": OLD
            }))
            .unwrap();
            let events = replacement_read_events(
                &SmolStr::new(NEW),
                Ok(Some(order)),
                &mut stream.replaces,
                tokio::time::Instant::now(),
            );
            let [event] = events.as_slice() else {
                panic!("the replacement alone: {events:?}");
            };
            assert_eq!(report(event).order.key.cid, ClientOrderId::new(LOGICAL));
            assert_eq!(
                report(event).replaces,
                Some(Replaces::new(OrderId::new(OLD)))
            );

            // A read that names no order it replaces is linked to the one whose `replaced` asked
            // for it.
            let mut stream = Stream::new();
            drop(stream.amends.register(OLD.into()).unwrap());
            stream.feed(&replaced());
            let unlinked: AlpacaOrderResponse = serde_json::from_value(serde_json::json!({
                "id": NEW, "client_order_id": DERIVED, "symbol": "BTC/USD", "qty": "0.02",
                "filled_qty": "0", "status": "new", "side": "buy", "type": "limit",
                "time_in_force": "gtc", "limit_price": "1001",
                "created_at": "2026-12-13T01:46:40Z"
            }))
            .unwrap();
            let events = replacement_read_events(
                &SmolStr::new(NEW),
                Ok(Some(unlinked)),
                &mut stream.replaces,
                tokio::time::Instant::now(),
            );
            assert_eq!(
                report(&events[0]).replaces,
                Some(Replaces::new(OrderId::new(OLD)))
            );
        }

        /// A `replaced` of an order this client did not amend is still reported as an end, with the
        /// replacement linked by both ids: the suppression is for this client's own amends.
        #[test]
        fn a_replaced_of_an_order_not_amended_here_is_still_reported_ended() {
            let mut stream = Stream::new();
            assert_eq!(stream.feed(&old_new()).len(), 1);
            let replacement = frame(
                "accepted",
                NEW,
                "elsewhere-cid",
                "accepted",
                r#","replaces":"id-old""#,
            );
            assert!(stream.feed(&pending_replace()).is_empty());
            assert_eq!(stream.feed(&replacement).len(), 1);

            let ended = stream.feed(&replaced());
            assert_eq!(ended.len(), 1, "{ended:?}");
        }

        /// A replacement of this client's amend that Alpaca rejects is reported to no one, and
        /// does not end the order, whether or not the amend is still in flight; one with another
        /// client order id, or of an order this client did not amend, is still reported as ending,
        /// as before.
        #[test]
        fn a_rejected_replacement_of_an_amend_is_not_reported() {
            let rejected =
                |cid: &str| frame("rejected", NEW, cid, "rejected", r#","replaces":"id-old""#);
            let mut stream = Stream::new();
            assert_eq!(stream.feed(&old_new()).len(), 1);
            let not_amended = stream.feed(&rejected(DERIVED));
            assert_eq!(
                not_amended.len(),
                1,
                "no amend of the order: {not_amended:?}"
            );

            // Answered: the order stays remembered as amended.
            drop(stream.amends.register(OLD.into()).unwrap());
            assert!(stream.feed(&rejected(DERIVED)).is_empty());

            let elsewhere = stream.feed(&rejected("elsewhere-cid"));
            assert_eq!(elsewhere.len(), 1, "{elsewhere:?}");
            assert_eq!(
                report(&elsewhere[0]).order.key.cid,
                ClientOrderId::new("elsewhere-cid")
            );
        }

        /// The stream's events are what an amend waits for, read before the event is converted.
        #[tokio::test]
        async fn the_streams_events_prove_an_amend_in_flight() {
            let mut stream = Stream::new();
            let mut guard = stream.amends.register(OLD.into()).unwrap();
            stream.feed(&accepted());
            assert!(
                guard.proof(Duration::from_millis(30)).await.is_none(),
                "the replacement's first event is not the end of the replace"
            );
            stream.feed(&replaced());
            assert!(
                guard.proof(Duration::from_millis(50)).await.is_some(),
                "replaced"
            );

            let mut stream = Stream::new();
            let mut guard = stream.amends.register(OLD.into()).unwrap();
            stream.feed(&frame("order_replace_rejected", OLD, LOGICAL, "new", ""));
            assert!(guard.proof(Duration::from_millis(50)).await.is_some());

            let mut stream = Stream::new();
            let mut guard = stream.amends.register(OLD.into()).unwrap();
            stream.feed(&frame("new", "unrelated", "x", "new", ""));
            assert!(guard.proof(Duration::from_millis(30)).await.is_none());
        }

        /// A final fill of the order amended shows it filled first, refusing the amend, also when
        /// the stream drops it as a duplicate, as it does a fill that fill recovery already
        /// recorded.
        #[tokio::test]
        async fn a_final_fill_dropped_as_a_duplicate_still_refuses_an_amend() {
            let final_fill = format!(
                r#"{{"stream":"trade_updates","data":{{"event":"fill","timestamp":"2026-12-13T01:46:41Z","price":"1000","qty":"0.02","execution_id":"exec-final","order":{{"id":"{OLD}","client_order_id":"{LOGICAL}","symbol":"BTC/USD","qty":"0.02","filled_qty":"0.02","side":"buy","type":"limit","time_in_force":"gtc","limit_price":"1000","status":"filled"}}}}}}"#
            );
            let mut stream = Stream::new();
            assert!(
                !stream.feed(&final_fill).is_empty(),
                "reported the first time"
            );
            let mut guard = stream.amends.register(OLD.into()).unwrap();
            assert!(
                stream.feed(&final_fill).is_empty(),
                "dropped as a duplicate the second time"
            );
            assert_eq!(
                guard.proof(Duration::from_millis(50)).await,
                Some(amend::Proof::Refused(amend::Refusal::OldFilled))
            );
        }

        /// A fill of the replacement is reported under the order's own client order id, the trade
        /// and the order's snapshot both.
        #[test]
        fn a_fill_of_a_replacement_carries_the_orders_own_client_order_id() {
            let mut stream = Stream::new();
            let events = stream.feed(&fill(NEW, DERIVED, r#","replaces":"id-old""#));
            let [trade, snapshot] = events.as_slice() else {
                panic!("a trade and a snapshot: {events:?}");
            };
            let AccountEventKind::Trade(trade) = &trade.kind else {
                panic!("a trade: {trade:?}");
            };
            assert_eq!(
                trade.client_order_id,
                Some(ClientOrderId::new(LOGICAL)),
                "the trade names the order by its own id"
            );
            assert_eq!(report(snapshot).order.key.cid, ClientOrderId::new(LOGICAL));
            assert_eq!(
                report(snapshot).replaces,
                Some(Replaces::new(OrderId::new(OLD)))
            );
        }

        /// Only a replacement is read back: an order that replaces none keeps a client order id of
        /// the same shape, on the stream and on a REST read.
        #[test]
        fn only_an_order_that_replaces_another_is_read_back() {
            let mut stream = Stream::new();
            let events = stream.feed(&frame("new", NEW, DERIVED, "new", ""));
            assert_eq!(
                report(&events[0]).order.key.cid,
                ClientOrderId::new(DERIVED)
            );

            let read = |replaces: Option<&str>| {
                let order: AlpacaOrderResponse = serde_json::from_value(serde_json::json!({
                    "id": NEW, "client_order_id": DERIVED, "symbol": "BTC/USD", "qty": "0.02",
                    "filled_qty": "0", "status": "new", "side": "buy", "type": "limit",
                    "time_in_force": "gtc", "limit_price": "1001",
                    "created_at": "2026-12-13T01:46:40Z", "replaces": replaces
                }))
                .unwrap();
                convert_open_order(&order).unwrap()
            };
            let replacement = read(Some(OLD));
            assert_eq!(replacement.order.key.cid, ClientOrderId::new(LOGICAL));
            assert_eq!(replacement.replaces, Some(Replaces::new(OrderId::new(OLD))));
            assert_eq!(
                read(None).order.key.cid,
                ClientOrderId::new(DERIVED),
                "a listed order that replaces none"
            );
        }
    }
}
