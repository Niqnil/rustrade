//! Shared utilities for Hyperliquid execution clients (perps and spot).
//!
//! Contains parsing helpers and stream wrappers used by both
//! `HyperliquidClient` (perps) and `HyperliquidSpotClient`.
//!
//! Error mapping is in the `error` module.

use crate::client::hyperliquid::carried::{CarriedFills, carry_into_report};
use crate::client::hyperliquid::error::{map_sdk_error, order_outcome_unknown, order_rejection};
use crate::error::{ApiError, OrderError, UnindexedClientError, UnindexedOrderError};
use crate::order::{
    Order, OrderKey, OrderKind, TimeInForce, TimeInForceKind,
    id::{ClientOrderId, OrderId, StrategyId, VenueOrderId},
    state::{
        Cancelled, EndReason, Filled, InactiveOrderState, Open, OrderState, UnindexedOrderState,
    },
};
use crate::{
    InstrumentAccountSnapshot, UnindexedAccountEvent,
    balance::{AssetBalance, Balance},
    order::report::{OrderReport, Replaces, ReportedTerms, UnindexedOrderReport},
    position::PositionReport,
};
use fnv::FnvHashSet;
use futures::Stream;
use hyperliquid_rust_sdk::{ExchangeDataStatus, ExchangeResponseStatus};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side,
    asset::name::AssetNameExchange,
    exchange::ExchangeId,
    hyperliquid::{CoinKind, SpotPair},
    instrument::name::InstrumentNameExchange,
};
use serde::de::DeserializeOwned;
use smol_str::format_smolstr;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::pin::Pin;
use std::str::FromStr;
use std::task::{Context, Poll};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};
use uuid::Uuid;

/// Stream wrapper that cancels background tasks when dropped.
///
/// Ensures spawned WebSocket processing tasks are cleaned up when the consumer
/// drops the account stream, preventing task leaks.
#[derive(Debug)]
pub struct CancelOnDropStream<S> {
    inner: S,
    cancel_token: CancellationToken,
}

impl<S> CancelOnDropStream<S> {
    /// Create a new cancel-on-drop stream wrapper.
    pub(crate) fn new(inner: S, cancel_token: CancellationToken) -> Self {
        Self {
            inner,
            cancel_token,
        }
    }
}

impl<S: Stream + Unpin> Stream for CancelOnDropStream<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

impl<S> Drop for CancelOnDropStream<S> {
    fn drop(&mut self) {
        self.cancel_token.cancel();
    }
}

/// Parse a decimal string from SDK response, logging warnings on failure.
/// One fill from the `userFills` info endpoint, as the venue actually returns it.
///
/// # Why this exists rather than `hyperliquid_rust_sdk::UserFillsResponse`
///
/// The SDK's type does not model `tid`, the only per-fill identifier the endpoint offers, and it
/// does not model `feeToken`. Neither omission is visible at runtime: the SDK does not set
/// `deny_unknown_fields`, so both are parsed away silently. Without `tid` the only id left is
/// `hash`, which identifies the *transaction* — one aggressive order sweeping several resting
/// orders produces several fills under a single hash, and they are then indistinguishable.
///
/// Only the fields this client reads are declared. Unknown fields are ignored, so `hash`,
/// `closedPnl`, `dir`, `startPosition`, `crossed` and `builderFee` cost nothing by being absent
/// here.
///
/// Drop this in favour of the SDK type if it ever models `tid`.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserFill {
    pub coin: String,
    pub side: String,
    pub px: String,
    pub sz: String,
    pub time: u64,
    pub oid: u64,
    pub fee: String,

    /// Identifies this fill. `hash` identifies the transaction that contained it, and one
    /// transaction can contain many fills.
    ///
    /// Declared required rather than `Option<u64>` deliberately. If the venue ever stops sending
    /// it, this client should fail loudly at the parse — falling back to `hash` would silently
    /// restore a duplicate-id defect that is invisible until fills go missing during
    /// reconciliation.
    ///
    /// Hyperliquid documents this as unique per fill, but qualified by coin rather than global,
    /// which is why the dedup cache keys on the instrument alongside it.
    pub tid: u64,

    /// Asset the fee is denominated in.
    ///
    /// Optional because, unlike every other field here, nothing proves the endpoint sends it: the
    /// SDK's own type omits it, so it has never been observed through this dependency. The caller
    /// falls back to inferring the asset from the side when it is absent.
    pub fee_token: Option<String>,
    /// The cloid of the order filled, in the venue's form ([`cloid_to_cid`]). Absent for an order
    /// placed without one.
    pub cloid: Option<String>,
}

/// The span `start..=end` in epoch milliseconds, as `userFillsByTime` takes it, or `None` when it
/// is empty or ends before the epoch. Fill times are whole milliseconds, read from the
/// millisecond holding `start`; the caller applies the exact span to the fills it reads.
pub(super) fn span_millis(start: Timestamp, end: Timestamp) -> Option<(u64, u64)> {
    if start > end {
        return None;
    }
    let end_ms = u64::try_from(floor_millis(end)).ok()?;
    let start_ms = u64::try_from(floor_millis(start)).unwrap_or(0);
    Some((start_ms, end_ms))
}

/// The millisecond holding `instant`: `as_millisecond` truncates toward zero, so step back one for
/// a negative sub-millisecond part.
fn floor_millis(instant: Timestamp) -> i64 {
    instant.as_millisecond() - i64::from(instant.subsec_nanosecond() % 1_000_000 < 0)
}

/// The most fills one `userFillsByTime` response holds.
const USER_FILLS_PER_RESPONSE: usize = 2_000;

/// How many of a wallet's most recent fills Hyperliquid keeps.
const FILLS_RETAINED: usize = 10_000;

/// When the 10,000-fill limit cuts into a span that `fills` (everything `userFillsByTime` returned
/// for it, before any filter by instrument) was read from `start_ms`: the time of the oldest fill
/// held, when a full 10,000 came back and it is after `start_ms`. Fewer than 10,000 means nothing
/// has been dropped, however old the span.
pub(super) fn held_since(fills: &[UserFill], start_ms: u64) -> Option<Timestamp> {
    if fills.len() < FILLS_RETAINED {
        return None;
    }
    let oldest = fills.iter().map(|fill| fill.time).min()?;
    (oldest > start_ms).then(|| Timestamp::from_millisecond(i64::try_from(oldest).ok()?).ok())?
}

/// Read every fill `address` made from `start_ms` to `end_ms`, both inclusive, in epoch
/// milliseconds, parsed into [`UserFill`] rather than the SDK's lossy type.
///
/// `userFillsByTime` returns at most 2,000 fills per response, oldest
/// first, with both bounds inclusive (observed on mainnet, 2026-10-05). A full response is
/// followed by a read from its last fill's time, which returns again the fills at that
/// millisecond already read; those are dropped by coin and `tid`. Hyperliquid keeps only each
/// wallet's 10,000 most recent fills, so the whole read is a handful of requests, and it cannot
/// reach a fill older than those.
///
/// `userFills`, which takes no span, is not used: it returns only the 2,000 most recent fills, so
/// a span holding more would come back short without saying so.
///
/// # Errors
///
/// Returns a transport error if a POST fails, or a parse error if a response does not match
/// [`UserFill`] — which includes the case where `tid` has stopped being sent.
/// [`Truncated`](UnindexedClientError::Truncated) when a full response holds only fills at the
/// millisecond it was read from, so the read cannot advance.
pub async fn user_fills_by_time(
    info_client: &hyperliquid_rust_sdk::InfoClient,
    address: ethers::types::H160,
    start_ms: u64,
    end_ms: u64,
) -> Result<Vec<UserFill>, UnindexedClientError> {
    let mut fills: Vec<UserFill> = Vec::new();
    let mut from = start_ms;
    loop {
        // `{:?}` on H160 renders the full checksummed form; see `user_info`.
        let body = format!(
            r#"{{"type":"userFillsByTime","user":"{address:?}","startTime":{from},"endTime":{end_ms}}}"#
        );
        let page: Vec<UserFill> = info(info_client, "userFillsByTime", body).await?;
        let full = page.len() >= USER_FILLS_PER_RESPONSE;
        let Some(last_time) = page.last().map(|fill| fill.time) else {
            break;
        };
        // The fills at `from` that the previous response already returned: a few at most, since
        // they share one millisecond.
        let seen: Vec<(String, u64)> = fills
            .iter()
            .rev()
            .take_while(|fill| fill.time == from)
            .map(|fill| (fill.coin.clone(), fill.tid))
            .collect();
        fills.extend(page.into_iter().filter(|fill| {
            fill.time != from
                || !seen
                    .iter()
                    .any(|(coin, tid)| *tid == fill.tid && *coin == fill.coin)
        }));
        if !full {
            break;
        }
        if last_time <= from {
            return Err(UnindexedClientError::Truncated {
                fills_read: fills.len(),
            });
        }
        from = last_time;
    }
    Ok(fills)
}

/// One order from the `frontendOpenOrders` info endpoint, as the venue actually returns it.
///
/// # Why this exists rather than an SDK type
///
/// The SDK's `OpenOrdersResponse` (for `openOrders`) does not model `cloid`, the client order id
/// the order was placed with, nor `origSz`, nor the order's type, time in force or trigger. Its
/// `BasicOrderInfo`, the shape of a `frontendOpenOrders` row, requires a `tif` the venue sends as
/// `null` on a trigger order that has not triggered, so a listing holding one would not parse.
/// Without `cloid` an order can only be reported under its venue `oid`, which is not the id the
/// engine tracks it by.
///
/// `#[non_exhaustive]`: it is parsed from the venue, never built, and grows with what the venue
/// sends.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct OpenOrder {
    pub coin: String,
    pub side: String,
    pub limit_px: String,
    /// Quantity still to fill.
    pub sz: String,
    pub oid: u64,
    pub timestamp: u64,

    /// Quantity the order was placed for.
    ///
    /// Optional because the endpoint's documentation does not list it. Without it the order's
    /// filled quantity is unknown, and it is reported as its remaining quantity with nothing
    /// filled.
    #[serde(default)]
    pub orig_sz: Option<String>,

    /// The client order id the order was placed with, as `0x` and 32 hex digits (see
    /// [`cloid_to_cid`]). Absent for an order placed without one.
    #[serde(default)]
    pub cloid: Option<String>,

    /// The order's type, time in force and trigger price.
    #[serde(flatten)]
    pub terms: OrderTerms,
}

/// What an order record from `frontendOpenOrders` or `orderStatus` says of an order's terms beyond
/// what the `orderUpdates` stream sends: its type, time in force and trigger price.
///
/// Each field is optional: the stream carries none of them, and Hyperliquid sends `tif` as `null`
/// on a trigger order that has not triggered. The [`hyperliquid`](super) module docs, under
/// "Conditional Orders", say how the clients read them.
///
/// `#[non_exhaustive]`, as [`OpenOrder`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct OrderTerms {
    /// `"Limit"`, `"Stop Market"`, `"Stop Limit"`, `"Take Profit Market"` or
    /// `"Take Profit Limit"`, as seen on testnet. A triggered order keeps its type.
    #[serde(default)]
    pub order_type: Option<String>,

    /// `"N/A"` on an order with no trigger, `"Price above <trigger>"` or `"Price below <trigger>"`
    /// on a trigger order waiting for it, and `"Triggered"` in `frontendOpenOrders` once it has
    /// triggered.
    #[serde(default)]
    pub trigger_condition: Option<String>,

    /// `"Gtc"`, `"Alo"` (post-only) or `"Ioc"`. `null` on a trigger order until it triggers;
    /// `frontendOpenOrders` then lists the order it placed with that order's time in force,
    /// while `orderStatus` keeps the placement record's `null`.
    #[serde(default)]
    pub tif: Option<String>,

    /// The trigger price; `"0.0"` on an order with no trigger, and in `frontendOpenOrders` on a
    /// trigger order that has triggered.
    #[serde(default)]
    pub trigger_px: Option<String>,
}

/// An order's kind, price and time in force, as [`OrderTerms::read`] reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReadTerms {
    pub(super) kind: OrderKind,
    /// Whether `kind` is the order's kind as the venue named it, rather than the `Limit` read for
    /// a record that names none, names one [`OrderKind`] has no variant for, or has triggered.
    pub(super) kind_reported: bool,
    /// The limit price, `None` on a kind with none.
    pub(super) price: Option<Decimal>,
    /// Whether `price` is the order's limit price as the venue holds it: the record says what the
    /// order is, by a type [`OrderKind`] names or by having triggered into a limit order. Without
    /// that, `limitPx` may be a market trigger's worst fill price rather than a limit price.
    pub(super) price_reported: bool,
    pub(super) time_in_force: TimeInForce,
}

impl ReadTerms {
    /// The terms a record with these read terms states, given whether it carried the order's
    /// total quantity: kind and price as [`kind_reported`](Self::kind_reported) and
    /// [`price_reported`](Self::price_reported) say, and a time in force unless
    /// [`TimeInForce::Unreported`] ([`OrderReport::new`] clears that one).
    fn reported(&self, quantity_reported: bool) -> ReportedTerms {
        ReportedTerms::ALL
            .with_quantity(quantity_reported)
            .with_kind(self.kind_reported)
            .with_price(self.price_reported)
    }
}

impl OrderTerms {
    /// No terms reported, as with an `orderUpdates` record.
    pub(super) const UNREPORTED: Self = Self {
        order_type: None,
        trigger_condition: None,
        tif: None,
        trigger_px: None,
    };

    /// The kind, price and time in force of the order with these terms and the `limitPx`
    /// `limit_px`. `None`, with a `warn!`, for a trigger order without a positive trigger price.
    ///
    /// - **Kind.** `orderType` names it: `Limit`, `Stop` (`"Stop Market"`), `StopLimit`,
    ///   `TakeProfit` (`"Take Profit Market"`) or `TakeProfitLimit`, the trigger kinds with
    ///   `triggerPx`. With no `orderType`, the order is read as `Limit`, as is one whose type
    ///   names no [`OrderKind`] (with a `warn!`): [`OrderKind`] has no variant for a kind not
    ///   reported, so [`ReadTerms::kind_reported`] says that `Limit` is a stand-in.
    /// - **A triggered order** is read as the `Limit` order it placed, which `frontendOpenOrders`
    ///   lists under the same id with that order's time in force (`Gtc`, as seen on testnet) but
    ///   with the trigger price gone (`"0.0"`). The trigger kind cannot be reported, so
    ///   [`ReadTerms::kind_reported`] is `false`. A triggered order is recognised by
    ///   `triggerCondition` being exactly `"Triggered"`, as seen on testnet. Should the venue word
    ///   it otherwise, the row is a trigger order without a positive trigger price, which does not
    ///   convert, and the `warn!` names the `triggerCondition` it carried.
    /// - **Price.** `limitPx`, except on a stop or take-profit market order waiting for its
    ///   trigger: its `limitPx` is the worst price the market order it places may fill at, chosen
    ///   by whoever placed it, not a limit price, so the order reports none. With no `orderType`,
    ///   or one [`OrderKind`] does not name, `limitPx` could be either, so
    ///   [`ReadTerms::price_reported`] is `false`.
    /// - **Time in force.** `Gtc`, `Alo` and `Ioc` are read as `GoodUntilCancelled`,
    ///   `GoodUntilCancelled` post-only and `ImmediateOrCancel`. Anything else, `null` on a trigger
    ///   order included, is [`TimeInForce::Unreported`] rather than a guess.
    pub(super) fn read(&self, limit_px: Decimal) -> Option<ReadTerms> {
        let order_type = self.order_type.as_deref();
        let trigger = || {
            let raw = self.trigger_px.as_deref();
            let price = raw
                .and_then(|raw| parse_decimal(raw, "triggerPx"))
                .filter(|price| *price > Decimal::ZERO);
            if price.is_none() {
                warn!(?order_type, trigger_px = ?raw, trigger_condition = ?self.trigger_condition, "Hyperliquid trigger order has no positive triggerPx");
            }
            price
        };
        let triggered = self.trigger_condition.as_deref() == Some("Triggered");
        // `kind_reported` is false where `Limit` stands in for a kind the record does not give:
        // no `orderType`, one `OrderKind` has no variant for, or a triggered order whose trigger
        // kind the listing no longer shows. `price_reported` is false where the record does not
        // say whether `limitPx` is a limit price: no `orderType`, or one `OrderKind` does not name.
        let (kind, price, kind_reported, price_reported) = match order_type {
            Some("Limit") => (OrderKind::Limit, Some(limit_px), true, true),
            None => (OrderKind::Limit, Some(limit_px), false, false),
            Some(_) if triggered => (OrderKind::Limit, Some(limit_px), false, true),
            Some("Stop Market") => (
                OrderKind::Stop {
                    trigger_price: trigger()?,
                },
                None,
                true,
                true,
            ),
            Some("Stop Limit") => (
                OrderKind::StopLimit {
                    trigger_price: trigger()?,
                },
                Some(limit_px),
                true,
                true,
            ),
            Some("Take Profit Market") => (
                OrderKind::TakeProfit {
                    trigger_price: trigger()?,
                },
                None,
                true,
                true,
            ),
            Some("Take Profit Limit") => (
                OrderKind::TakeProfitLimit {
                    trigger_price: trigger()?,
                },
                Some(limit_px),
                true,
                true,
            ),
            Some(other) => {
                warn!(
                    order_type = other,
                    "Hyperliquid order type names no OrderKind - reading the order as Limit"
                );
                (OrderKind::Limit, Some(limit_px), false, false)
            }
        };
        let time_in_force = match self.tif.as_deref() {
            Some("Gtc") => TimeInForce::GoodUntilCancelled { post_only: false },
            Some("Alo") => TimeInForce::GoodUntilCancelled { post_only: true },
            Some("Ioc") => TimeInForce::ImmediateOrCancel,
            None => TimeInForce::Unreported,
            Some(other) => {
                warn!(
                    tif = other,
                    "Hyperliquid time in force names no TimeInForce - reporting it as Unreported"
                );
                TimeInForce::Unreported
            }
        };
        Some(ReadTerms {
            kind,
            kind_reported,
            price,
            price_reported,
            time_in_force,
        })
    }
}

/// Fetch every open order for `address` with `frontendOpenOrders`, parsed into [`OpenOrder`].
///
/// # Errors
///
/// Returns a transport error if the POST fails, or a parse error if the response does not match
/// [`OpenOrder`].
pub async fn open_orders(
    info_client: &hyperliquid_rust_sdk::InfoClient,
    address: ethers::types::H160,
) -> Result<Vec<OpenOrder>, UnindexedClientError> {
    user_info(info_client, OPEN_ORDERS_INFO, address, None).await
}

/// The info request that lists an account's open orders, with each order's type, time in force
/// and trigger (weight 20, as `openOrders`, which carries none of them).
pub(super) const OPEN_ORDERS_INFO: &str = "frontendOpenOrders";

/// POST the info request `{"type": kind, "user": address}`, with `"dex": dex` when `dex` names a
/// builder-deployed (HIP-3) perpetual DEX, and parse the response as `T`.
///
/// Issued through the SDK's own [`HttpClient`](hyperliquid_rust_sdk::InfoClient::http_client), so
/// base URL, TLS configuration and error type are exactly those of every other info request this
/// client makes — only the response type differs.
pub(super) async fn user_info<T: DeserializeOwned>(
    info_client: &hyperliquid_rust_sdk::InfoClient,
    kind: &str,
    address: ethers::types::H160,
    dex: Option<&str>,
) -> Result<T, UnindexedClientError> {
    // `{:?}` on H160 renders the checksummed 0x-prefixed form the endpoint expects. `Display`
    // abbreviates the middle of the address ("0x1234…5678"), so it must not be used here.
    let mut body = serde_json::json!({"type": kind, "user": format!("{address:?}")});
    if let Some(dex) = dex {
        body["dex"] = dex.into();
    }
    info(info_client, kind, body.to_string()).await
}

/// POST the info request `body`, of type `kind`, and parse the response as `T`.
pub(super) async fn info<T: DeserializeOwned>(
    info_client: &hyperliquid_rust_sdk::InfoClient,
    kind: &str,
    body: String,
) -> Result<T, UnindexedClientError> {
    let raw = info_client
        .http_client
        .post("/info", body)
        .await
        .map_err(map_sdk_error)?;

    // `Internal` rather than a connectivity error: a response that does not parse is a schema
    // change or a venue-side regression, not a transient fault, and retrying will not fix it.
    serde_json::from_str(&raw).map_err(|e| {
        UnindexedClientError::Internal(format!("Hyperliquid {kind} response did not parse: {e}"))
    })
}

/// Each spot token balance in `balances` (`spotClearinghouseState`), free of what is on hold.
pub(super) fn spot_balances<'a>(
    balances: impl IntoIterator<Item = &'a hyperliquid_rust_sdk::UserTokenBalance>,
    now: Timestamp,
) -> impl Iterator<Item = AssetBalance<AssetNameExchange>> {
    balances.into_iter().map(move |balance| {
        let total = parse_decimal(&balance.total, "total").unwrap_or(Decimal::ZERO);
        let hold = parse_decimal(&balance.hold, "hold").unwrap_or(Decimal::ZERO);
        let free = (total - hold).max(Decimal::ZERO);
        AssetBalance::new(
            AssetNameExchange::from(balance.coin.as_str()),
            Balance::new(total, free),
            now,
        )
    })
}

/// Convert one [`OpenOrder`] into an `Open` order on `instrument`, keyed as [`record_cid`] says.
///
/// `None`, with a `warn!`, when a field does not parse. The caller then cannot say the order is
/// not open, so it must not declare its list complete.
pub(super) fn open_order_to_order(
    row: &OpenOrder,
    exchange: ExchangeId,
    instrument: InstrumentNameExchange,
) -> Option<Order<ExchangeId, InstrumentNameExchange, Open>> {
    open_order_with_terms(row, exchange, instrument).map(|(order, _)| order)
}

/// [`open_order_to_order`], as a report that states the terms the row carries: its kind as
/// [`OrderTerms::read`] says, its price and time in force, and its quantity when the row has
/// `origSz` (without it the quantity is the remaining one, a stand-in).
///
/// The row's `timestamp`, which the report is stamped with, is the order's placement, and a
/// modify places a new order with a new timestamp, so it is the time of the terms it lists.
pub(super) fn open_order_to_report(
    row: &OpenOrder,
    exchange: ExchangeId,
    instrument: InstrumentNameExchange,
) -> Option<UnindexedOrderReport> {
    open_order_with_terms(row, exchange, instrument)
        .map(|(order, reported)| OrderReport::new(order.map_state(OrderState::active), reported))
}

fn open_order_with_terms(
    row: &OpenOrder,
    exchange: ExchangeId,
    instrument: InstrumentNameExchange,
) -> Option<(
    Order<ExchangeId, InstrumentNameExchange, Open>,
    ReportedTerms,
)> {
    let parsed = (|| {
        let cid = record_cid(row.cloid.as_deref(), row.oid)?;
        let side = parse_side(&row.side)?;
        let terms = row.terms.read(parse_decimal(&row.limit_px, "limitPx")?)?;
        let remaining = parse_decimal(&row.sz, "sz")?;
        let quantity = match &row.orig_sz {
            Some(orig_sz) => parse_decimal(orig_sz, "origSz")?,
            None => remaining,
        };
        let time_exchange = millis_to_timestamp(row.timestamp)?;
        Some((cid, side, terms, quantity, remaining, time_exchange))
    })();

    let Some((cid, side, terms, quantity, remaining, time_exchange)) = parsed else {
        warn!(
            %exchange,
            %instrument,
            oid = row.oid,
            order = ?row,
            "Hyperliquid open order did not convert - leaving it out, so this instrument's order \
             list is not complete"
        );
        return None;
    };

    let order = Order {
        key: OrderKey {
            exchange,
            instrument,
            strategy: StrategyId::unknown(),
            cid,
        },
        side,
        price: terms.price,
        quantity,
        kind: terms.kind,
        time_in_force: terms.time_in_force,
        state: Open {
            id: VenueOrderId::Assigned(OrderId(format_smolstr!("{}", row.oid))),
            time_exchange,
            filled_quantity: (quantity - remaining).max(Decimal::ZERO),
        },
    };
    Some((order, terms.reported(row.orig_sz.is_some())))
}

/// Which instruments a read keeps: those in the slice it was given, or every one when the slice is
/// empty, the "return all" sentinel of [`ExecutionClient`](crate::client::ExecutionClient)'s reads.
pub(super) struct InstrumentFilter<'a>(Option<FnvHashSet<&'a InstrumentNameExchange>>);

impl<'a> InstrumentFilter<'a> {
    pub(super) fn new(instruments: &'a [InstrumentNameExchange]) -> Self {
        Self((!instruments.is_empty()).then(|| instruments.iter().collect()))
    }

    /// Whether the read keeps `instrument`.
    pub(super) fn matches(&self, instrument: &InstrumentNameExchange) -> bool {
        self.0.as_ref().is_none_or(|set| set.contains(instrument))
    }
}

type UnindexedInstrumentAccountSnapshot =
    InstrumentAccountSnapshot<ExchangeId, AssetNameExchange, InstrumentNameExchange>;

/// The open orders of an account snapshot, one entry per instrument.
pub(super) struct OpenOrderListing(
    HashMap<InstrumentNameExchange, UnindexedInstrumentAccountSnapshot>,
);

impl OpenOrderListing {
    /// List `rows` by instrument, keeping only the rows `to_instrument` maps to an instrument in
    /// `requested` (every instrument when `requested` is empty), with what each carried from an
    /// order a modify replaced ([`CarriedFills`]) added to its quantity and fill.
    ///
    /// Each entry declares its orders complete unless one of its rows failed to convert. That
    /// holds because the endpoint returns every open order, unpaged, and because [`record_cid`]
    /// reports each order placed through this client under the id it was placed with.
    ///
    /// Every requested instrument gets an entry, open orders or not. An entry is what lets the
    /// engine judge an order that is no longer listed to be gone, and the instrument whose last
    /// order was cancelled while the account stream was down is exactly the one with nothing
    /// left to list. With `requested` empty there is nothing to enumerate, so only instruments
    /// with open orders get one.
    pub(super) fn new(
        rows: &[OpenOrder],
        exchange: ExchangeId,
        requested: &[InstrumentNameExchange],
        carried: &CarriedFills,
        to_instrument: impl Fn(&str) -> Option<InstrumentNameExchange>,
    ) -> Self {
        fn entry<'a>(
            listing: &'a mut HashMap<InstrumentNameExchange, UnindexedInstrumentAccountSnapshot>,
            instrument: &InstrumentNameExchange,
        ) -> &'a mut UnindexedInstrumentAccountSnapshot {
            listing
                .entry(instrument.clone())
                .or_insert_with(|| InstrumentAccountSnapshot {
                    instrument: instrument.clone(),
                    orders: Vec::new(),
                    orders_complete: true,
                    position: PositionReport::Unreported,
                    isolated: None,
                })
        }

        let filter = InstrumentFilter::new(requested);
        let mut listing = HashMap::with_capacity(requested.len());

        for instrument in requested {
            entry(&mut listing, instrument);
        }

        for row in rows {
            let Some(instrument) = to_instrument(&row.coin) else {
                continue;
            };
            if !filter.matches(&instrument) {
                continue;
            }
            let report =
                open_order_to_report(row, exchange, instrument.clone()).map(|mut report| {
                    carry_into_report(&mut report, carried.get(row.oid));
                    report
                });
            let snapshot = entry(&mut listing, &instrument);
            match report {
                Some(report) => snapshot.orders.push(report),
                None => snapshot.orders_complete = false,
            }
        }

        Self(listing)
    }

    /// Take the entry for `instrument`, if it has one.
    pub(super) fn remove(
        &mut self,
        instrument: &InstrumentNameExchange,
    ) -> Option<UnindexedInstrumentAccountSnapshot> {
        self.0.remove(instrument)
    }

    /// Every remaining entry.
    pub(super) fn into_snapshots(self) -> impl Iterator<Item = UnindexedInstrumentAccountSnapshot> {
        self.0.into_values()
    }
}

/// What a Hyperliquid order status says about the order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OrderStatus {
    Open,
    Filled,
    Cancelled,
    Rejected,
}

impl OrderStatus {
    /// Classify an `orderUpdates` / `orderStatus` status string.
    ///
    /// Beyond `open`, `filled`, `canceled` and `rejected`, Hyperliquid names the reason for each
    /// other way an order ends: `marginCanceled`, `selfTradeCanceled`, `reduceOnlyCanceled`,
    /// `tickRejected`, `badAloPxRejected` and a dozen more. They are classified by their suffix
    /// so that a reason added later still ends the order, rather than leaving it tracked as open
    /// for good. `scheduledCancel` is the one ending that breaks the pattern.
    ///
    /// `triggered` is a trigger order whose condition was met. It is still working, and ends
    /// with a later status of its own.
    fn classify(status: &str) -> Option<Self> {
        match status {
            "open" | "triggered" => Some(Self::Open),
            "filled" => Some(Self::Filled),
            "canceled" | "scheduledCancel" => Some(Self::Cancelled),
            "rejected" => Some(Self::Rejected),
            status if status.ends_with("Canceled") => Some(Self::Cancelled),
            status if status.ends_with("Rejected") => Some(Self::Rejected),
            _ => None,
        }
    }

    /// Why an order the status classifies as [`Cancelled`](Self::Cancelled) was cancelled.
    ///
    /// `canceled` is a cancel the account asked for, by Hyperliquid's own description. Each named
    /// cause has its [`EndReason`]; one ending in `Canceled` that is not among them, which
    /// Hyperliquid may add, is [`EndReason::Other`] carrying the status as sent.
    fn cancel_reason(status: &str) -> EndReason {
        match status {
            "canceled" => EndReason::Requested,
            "scheduledCancel" => EndReason::DeadMansSwitch,
            "marginCanceled" => EndReason::InsufficientFunds,
            "selfTradeCanceled" => EndReason::SelfTradePrevention,
            "reduceOnlyCanceled" => EndReason::ReduceOnlyWouldIncrease,
            "siblingFilledCanceled" => EndReason::LinkedOrderTriggered,
            "delistedCanceled" => EndReason::Delisted,
            "liquidatedCanceled" => EndReason::Liquidation,
            "openInterestCapCanceled" => EndReason::OpenInterestCap,
            "vaultWithdrawalCanceled" => EndReason::VaultWithdrawal,
            other => EndReason::Other(other.to_owned()),
        }
    }
}

/// Convert one `orderUpdates` message's records into order snapshot events, handing each to
/// `emit` in the message's order. Stops, returning `false`, at the first event `emit` refuses.
///
/// `instrument` names the instrument a record is reported on, or `None` to leave the record out.
///
/// # Modifies
///
/// A modify keeps an order's cloid but gives it a new `oid`, and restarts its size and fill. The
/// stream sends it as two records in one message, with the same coin, cloid and
/// `statusTimestamp` (the modify's time) and no field naming the other `oid`: `open` on the new
/// `oid` and `canceled` on the old. Such a pair is read as one order replaced: the `open` is
/// reported linked to the old `oid` ([`Replaces`]), with the old order's fill added to its size
/// and fill so that both are totals, and the old `canceled` is left out.
///
/// The records are paired only when nothing else in the message shares their coin, cloid and
/// `statusTimestamp`, they are of one side, and both convert with the old one's fill known.
/// Otherwise each is reported as it stands, the `canceled` ending the order, as are records of
/// one modify that arrive in separate messages.
///
/// A modify whose new order Hyperliquid refused sends the same pair with a status ending in
/// `Rejected` (`badAloPxRejected`, for a post-only price the market crosses) on the new `oid`
/// in place of `open`: Hyperliquid cancelled the order and refused its replacement, so the order
/// ended. The `canceled` is reported with [`EndReason::AmendRefused`], and the refused new order,
/// which never worked, is left out.
pub(super) fn order_updates_to_account_events(
    updates: &[hyperliquid_rust_sdk::OrderUpdate],
    exchange: ExchangeId,
    carried: &CarriedFills,
    mut instrument: impl FnMut(&hyperliquid_rust_sdk::OrderUpdate) -> Option<InstrumentNameExchange>,
    mut emit: impl FnMut(UnindexedAccountEvent) -> bool,
) -> bool {
    // The stream's records carry no type, trigger or time in force, so a report states only the
    // quantity and price.
    let mut convert = |update: &hyperliquid_rust_sdk::OrderUpdate| {
        order_update_to_order(
            update,
            &OrderTerms::UNREPORTED,
            exchange,
            instrument(update)?,
        )
    };
    // Most messages hold one record, which pairs with nothing.
    if let [update] = updates {
        return convert(update).is_none_or(|mut report| {
            carry_into_report(&mut report, carried.get(update.order.oid));
            emit(order_snapshot_event(exchange, report))
        });
    }
    let mut reports: Vec<_> = updates.iter().map(&mut convert).collect();
    let (pairs, refused): (Vec<_>, Vec<_>) =
        modify_pairs(updates).partition(|(_, _, outcome)| *outcome == ModifyOutcome::Replaced);
    // A refused replacement never worked: the order it was to replace ends, for the refusal.
    for (new, old, _) in refused {
        reports[new] = None;
        if let Some(Some(UnindexedOrderReport {
            order:
                Order {
                    state: OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)),
                    ..
                },
            ..
        })) = reports.get_mut(old)
        {
            cancelled.reason = Some(EndReason::AmendRefused);
        }
    }
    // A replacement's carry is set from the order it replaced, below, even when an earlier read
    // of this modify, such as another stream's, already recorded it.
    for (index, (report, update)) in reports.iter_mut().zip(updates).enumerate() {
        if let Some(report) = report
            && !pairs.iter().any(|(new, _, _)| *new == index)
        {
            carry_into_report(report, carried.get(update.order.oid));
        }
    }
    for (new, old, _) in pairs {
        let Some(update) = updates.get(new) else {
            continue;
        };
        if !link_replacement(&mut reports, new, old, update.order.oid, carried)
            && let Some(Some(report)) = reports.get_mut(new)
        {
            // Not linked: read as it stands, with whatever its `oid` already carries.
            carry_into_report(report, carried.get(update.order.oid));
        }
    }
    reports
        .into_iter()
        .flatten()
        .all(|report| emit(order_snapshot_event(exchange, report)))
}

/// The key a modify's two records share.
fn modify_key(update: &hyperliquid_rust_sdk::OrderUpdate) -> Option<(&str, &str, u64)> {
    Some((
        &update.order.coin,
        update.order.cloid.as_deref()?,
        update.status_timestamp,
    ))
}

/// What became of a modify's new order, read from the status of its record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModifyOutcome {
    /// `open`: it replaced the old order.
    Replaced,
    /// A status ending in `Rejected`: Hyperliquid refused it, having cancelled the old order.
    Refused,
}

/// The positions in `updates` of each modify's records, as `(new, old, outcome)`: a `canceled`
/// record and an `open` or `*Rejected` one of one side and different `oid`s that alone share a
/// [`modify_key`].
///
/// A message holds few records, so this compares them pairwise rather than allocate an index.
fn modify_pairs(
    updates: &[hyperliquid_rust_sdk::OrderUpdate],
) -> impl Iterator<Item = (usize, usize, ModifyOutcome)> + '_ {
    updates.iter().enumerate().filter_map(|(old, cancelled)| {
        // Only the statuses a modify was seen to send: another cancel, such as a self-trade
        // cancel, is the venue ending the order.
        if cancelled.status != "canceled" {
            return None;
        }
        let key = modify_key(cancelled)?;
        let mut sharing = updates
            .iter()
            .enumerate()
            .filter(|(index, update)| *index != old && modify_key(update) == Some(key));
        let (new, opened) = sharing.next()?;
        let outcome = match opened.status.as_str() {
            "open" => ModifyOutcome::Replaced,
            status if status.ends_with("Rejected") => ModifyOutcome::Refused,
            _ => return None,
        };
        (sharing.next().is_none()
            && opened.order.oid != cancelled.order.oid
            && opened.order.side == cancelled.order.side)
            .then_some((new, old, outcome))
    })
}

/// Report `reports[new]`, of `new_oid`, as the order that replaced `reports[old]`, and leave
/// `reports[old]` out, when both converted and the old one's fill is known. That fill, a total
/// with what the old order carried, is carried into the new one and recorded in `carried`.
/// Whether it linked them.
fn link_replacement(
    reports: &mut [Option<UnindexedOrderReport>],
    new: usize,
    old: usize,
    new_oid: u64,
    carried: &CarriedFills,
) -> bool {
    let Some(Some(old_report)) = reports.get(old) else {
        return false;
    };
    let OrderState::Inactive(InactiveOrderState::Cancelled(Cancelled {
        id: old_id,
        filled_quantity: Some(filled),
        ..
    })) = &old_report.order.state
    else {
        return false;
    };
    let (old_id, filled) = (old_id.clone(), *filled);
    let Some(report) = reports.get_mut(new).and_then(Option::take) else {
        return false;
    };
    let mut report = report.with_replaces(Replaces::new(old_id));
    carry_into_report(&mut report, filled);
    carried.carry(new_oid, filled);
    reports[new] = Some(report);
    reports[old] = None;
    true
}

/// The event of one record, alone in a message, on `instrument`.
#[cfg(test)]
pub(super) fn order_update_to_account_event(
    update: &hyperliquid_rust_sdk::OrderUpdate,
    exchange: ExchangeId,
    instrument: InstrumentNameExchange,
) -> Option<UnindexedAccountEvent> {
    let mut event = None;
    order_updates_to_account_events(
        std::slice::from_ref(update),
        exchange,
        &CarriedFills::default(),
        |_| Some(instrument.clone()),
        |sent| event.replace(sent).is_none(),
    );
    event
}

/// An order snapshot event of `report`.
fn order_snapshot_event(
    exchange: ExchangeId,
    report: UnindexedOrderReport,
) -> UnindexedAccountEvent {
    crate::AccountEvent::new(
        exchange,
        crate::AccountEventKind::OrderSnapshot(
            rustrade_integration::collection::snapshot::Snapshot(report),
        ),
    )
}

/// Convert an order record, as `orderUpdates` sends it and `orderStatus` answers with it, into the
/// order it describes on `instrument`, keyed as [`record_cid`] says, with the kind, price and time
/// in force `terms` give ([`OrderTerms::read`]).
///
/// The report states the quantity (`origSz`, the total), the price, and the kind and time in
/// force where `terms` give them. It is stamped with the record's `statusTimestamp`.
///
/// A record's `sz` is what was left to fill when its status was set, so `origSz - sz` filled:
/// - **`filled`** is also how Hyperliquid marks an order that filled only in part and had the
///   rest cancelled, such as an `Ioc` limit that met less than its size. Its `sz` is then the
///   cancelled remainder, and it is read as [`Cancelled`] with `origSz - sz` filled. Only a
///   `filled` record with `sz` zero is [`Filled`].
/// - **`open`** is sent when the order is placed, before it matches, and no record follows a
///   fill. So an order that matched part of its size on arrival reads as `Open` with nothing
///   filled, and a later `open` record never shows a fill. The fill itself arrives on
///   `userFills`, and `frontendOpenOrders` lists the remaining size. An `Open` snapshot with a
///   smaller fill than the one held never supersedes it
///   ([`Open::is_superseded_by`](crate::order::state::Open::is_superseded_by)).
///
/// `None`, with a `warn!` naming the cause where the parse helpers do not, when a field does not
/// parse or the status is not one [`OrderStatus::classify`] recognises. A `filled` or cancelled
/// record whose `sz` does not parse still ends the order, as [`Cancelled`] with its fill unknown:
/// a `filled` one cannot tell a whole fill from a partial one.
pub(super) fn order_update_to_order(
    update: &hyperliquid_rust_sdk::OrderUpdate,
    terms: &OrderTerms,
    exchange: ExchangeId,
    instrument: InstrumentNameExchange,
) -> Option<UnindexedOrderReport> {
    let order = &update.order;
    let Some(status) = OrderStatus::classify(&update.status) else {
        warn!(%exchange, status = %update.status, oid = order.oid, "Unknown Hyperliquid order status - ignoring the update");
        return None;
    };
    let cid = record_cid(order.cloid.as_deref(), order.oid)?;
    let side = parse_side(&order.side)?;
    let terms = terms.read(parse_decimal(&order.limit_px, "order.limitPx")?)?;
    let orig_sz = parse_decimal(&order.orig_sz, "order.origSz")?;
    let Some(time_exchange) = millis_to_timestamp(update.status_timestamp) else {
        warn!(%exchange, oid = order.oid, status_timestamp = update.status_timestamp, "Invalid Hyperliquid order update timestamp - ignoring the update");
        return None;
    };
    let order_id = OrderId(format_smolstr!("{}", order.oid));
    let filled_quantity = || {
        parse_decimal(&order.sz, "order.sz")
            .map(|remaining| (orig_sz - remaining).max(Decimal::ZERO))
    };

    let state = match status {
        OrderStatus::Open => OrderState::active(Open {
            id: VenueOrderId::Assigned(order_id),
            time_exchange,
            filled_quantity: filled_quantity()?,
        }),
        OrderStatus::Filled => match filled_quantity() {
            Some(filled) if filled >= orig_sz => OrderState::fully_filled(Filled::new(
                order_id,
                time_exchange,
                orig_sz,
                None, // The update does not carry the average price.
            )),
            // Filled in part, the rest cancelled; or, with an unparseable remaining size, ended
            // with its fill unknown, since a whole fill and a partial one read the same.
            filled => OrderState::inactive(Cancelled::new(order_id, time_exchange, filled)),
        },
        // An unparseable remaining size leaves the fill unknown, not the cancel.
        OrderStatus::Cancelled => OrderState::inactive(
            Cancelled::new(order_id, time_exchange, filled_quantity())
                .with_reason(Some(OrderStatus::cancel_reason(&update.status))),
        ),
        OrderStatus::Rejected => {
            OrderState::inactive(OrderError::Rejected(order_rejection(update.status.clone())))
        }
    };

    let order = Order {
        key: OrderKey {
            exchange,
            instrument,
            strategy: StrategyId::unknown(),
            cid,
        },
        side,
        price: terms.price,
        quantity: orig_sz,
        kind: terms.kind,
        time_in_force: terms.time_in_force,
        state,
    };
    Some(OrderReport::new(order, terms.reported(true)))
}

pub fn parse_decimal(value: &str, field: &str) -> Option<Decimal> {
    Decimal::from_str(value)
        .map_err(|e| warn!(%field, %value, %e, "Failed to parse decimal"))
        .ok()
}

/// Parse SDK side string to rustrade Side.
///
/// Hyperliquid API returns "B" for buy/long and "A" for sell/short (ask-side).
/// Extra variants included for defensive parsing of potential future API changes.
pub fn parse_side(side: &str) -> Option<Side> {
    match side {
        "B" | "b" | "BUY" | "Buy" | "buy" => Some(Side::Buy),
        "A" | "a" | "S" | "s" | "SELL" | "Sell" | "sell" => Some(Side::Sell),
        _ => {
            warn!(%side, "Unknown side string");
            None
        }
    }
}

/// Convert milliseconds timestamp to `Timestamp`.
///
/// Returns `None` for milliseconds outside the range of a [`Timestamp`] (years -9999 to 9999).
pub fn millis_to_timestamp(millis: u64) -> Option<Timestamp> {
    Timestamp::from_millisecond(i64::try_from(millis).ok()?).ok()
}

/// The time in force the Hyperliquid clients take. `post_only` only on a limit order, which goes
/// out as `Alo`, and `ImmediateOrCancel` only on a limit order or a trigger order that places a
/// market order (`Stop`, `TakeProfit`). See [`classify_order`].
pub(super) const HYPERLIQUID_TIME_IN_FORCE: &[TimeInForceKind] = &[
    TimeInForceKind::GoodUntilCancelled,
    TimeInForceKind::PostOnly,
    TimeInForceKind::ImmediateOrCancel,
];

/// Why a limit order is refused with a time in force outside [`HYPERLIQUID_TIME_IN_FORCE`].
const TIME_IN_FORCE_NOT_TAKEN: &str = "Hyperliquid takes only GoodUntilCancelled, post_only (Alo) \
     or ImmediateOrCancel: it has no fill-or-kill, day, dated or auction orders";

/// Why a stop or take-profit order that places a market order is refused with any time in force
/// but `GoodUntilCancelled` or `ImmediateOrCancel`.
const MARKET_TRIGGER_TIME_IN_FORCE: &str = "Hyperliquid takes only GoodUntilCancelled or \
     ImmediateOrCancel on a stop or take-profit order: it carries no time in force, and once \
     triggered places a market order, which fills what it can and takes liquidity";

/// Why a stop-limit or take-profit-limit order is refused with any time in force but
/// `GoodUntilCancelled`.
const LIMIT_TRIGGER_TIME_IN_FORCE: &str = "Hyperliquid takes only GoodUntilCancelled on a \
     stop-limit or take-profit-limit order: it carries no time in force, and the limit order it \
     places once triggered rests until cancelled";

/// Why a market order is refused.
const MARKET_NOT_TAKEN: &str =
    "Hyperliquid does not support market orders; use Limit with IOC time-in-force";

/// Why a trailing order is refused.
const TRAILING_NOT_TAKEN: &str = "Hyperliquid does not support trailing stop orders";

/// Why an unresolved order kind is refused.
const UNRESOLVED_NOT_PLACED: &str =
    "an unresolved order kind is only read back from a venue, never placed";

/// How an order of a kind and time in force Hyperliquid takes goes out, before its values are
/// checked against the market's precision ([`wire_order`](super::precision::wire_order)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WireKind {
    /// A limit order, with Hyperliquid's time in force: `Gtc`, `Alo` or `Ioc`.
    Limit { tif: &'static str },
    /// A trigger order, which carries no time in force. `is_market` when it places a market order
    /// once triggered, a limit order at the order's price otherwise. `tpsl` is `sl` for a stop and
    /// `tp` for a take profit.
    Trigger {
        trigger_price: Decimal,
        is_market: bool,
        tpsl: &'static str,
    },
}

impl WireKind {
    /// Whether the part of an order going out this way that does not fill at once rests on the
    /// book: on a `Gtc` or `Alo` limit order, and a limit order a trigger places. An `Ioc` limit
    /// order, and a market order a trigger places, cancel it.
    pub(super) fn rests(self) -> bool {
        match self {
            Self::Limit { tif } => tif != "Ioc",
            Self::Trigger { is_market, .. } => !is_market,
        }
    }
}

/// Why [`classify_order`] cannot send an order to Hyperliquid, each with the reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Unclassified {
    /// Hyperliquid does not take the order kind.
    OrderKind(&'static str),
    /// Hyperliquid does not take the order's time in force for its kind.
    TimeInForce(&'static str),
}

impl Unclassified {
    /// The error an order with `time_in_force` is refused with, unsent.
    pub(super) fn into_order_error(self, time_in_force: TimeInForce) -> UnindexedOrderError {
        match self {
            Self::OrderKind(reason) => OrderError::UnsupportedOrderType(reason.to_owned()),
            Self::TimeInForce(reason) => {
                OrderError::unsupported_time_in_force(time_in_force, reason)
            }
        }
    }
}

/// How an order of `kind` with `tif` goes out to Hyperliquid, or why it cannot.
///
/// A kind Hyperliquid never takes (market, trailing, unresolved) is refused as a kind whatever its
/// time in force, so the refusal names what has to change. Of the kinds it takes:
/// - A limit order sends its time in force: `GoodUntilCancelled` as `Gtc`, `post_only` as `Alo`,
///   `ImmediateOrCancel` as `Ioc`.
/// - A trigger order carries none, so one taken with `GoodUntilCancelled` or `ImmediateOrCancel`
///   goes out the same. Once triggered, a stop or take-profit order places a market order, which
///   fills what it can: `GoodUntilCancelled` and `ImmediateOrCancel` are taken. A stop-limit or
///   take-profit-limit order places a limit order that rests until cancelled, as seen on testnet:
///   `GoodUntilCancelled` alone is taken.
///
/// A time in force outside [`HYPERLIQUID_TIME_IN_FORCE`] is refused on every kind, with a reason
/// naming what the order's kind takes.
pub(super) fn classify_order(kind: OrderKind, tif: TimeInForce) -> Result<WireKind, Unclassified> {
    let trigger = |trigger_price, is_market, tpsl| {
        let taken = match tif {
            TimeInForce::GoodUntilCancelled { post_only: false } => true,
            TimeInForce::ImmediateOrCancel => is_market,
            TimeInForce::GoodUntilCancelled { post_only: true }
            | TimeInForce::FillOrKill
            | TimeInForce::GoodUntilEndOfDay
            | TimeInForce::GoodTillDate { .. }
            | TimeInForce::AtOpen
            | TimeInForce::AtClose
            | TimeInForce::Unreported => false,
        };
        if taken {
            Ok(WireKind::Trigger {
                trigger_price,
                is_market,
                tpsl,
            })
        } else if is_market {
            Err(Unclassified::TimeInForce(MARKET_TRIGGER_TIME_IN_FORCE))
        } else {
            Err(Unclassified::TimeInForce(LIMIT_TRIGGER_TIME_IN_FORCE))
        }
    };

    match kind {
        OrderKind::Limit => {
            let tif = match tif {
                TimeInForce::GoodUntilCancelled { post_only: false } => "Gtc",
                TimeInForce::GoodUntilCancelled { post_only: true } => "Alo",
                TimeInForce::ImmediateOrCancel => "Ioc",
                TimeInForce::FillOrKill
                | TimeInForce::GoodUntilEndOfDay
                | TimeInForce::GoodTillDate { .. }
                | TimeInForce::AtOpen
                | TimeInForce::AtClose
                | TimeInForce::Unreported => {
                    return Err(Unclassified::TimeInForce(TIME_IN_FORCE_NOT_TAKEN));
                }
            };
            Ok(WireKind::Limit { tif })
        }
        OrderKind::Stop { trigger_price } => trigger(trigger_price, true, "sl"),
        OrderKind::StopLimit { trigger_price } => trigger(trigger_price, false, "sl"),
        OrderKind::TakeProfit { trigger_price } => trigger(trigger_price, true, "tp"),
        OrderKind::TakeProfitLimit { trigger_price } => trigger(trigger_price, false, "tp"),
        OrderKind::Market => Err(Unclassified::OrderKind(MARKET_NOT_TAKEN)),
        OrderKind::TrailingStop { .. }
        | OrderKind::TrailingStopLimit { .. }
        | OrderKind::TrailingStopFixedLimit { .. } => {
            Err(Unclassified::OrderKind(TRAILING_NOT_TAKEN))
        }
        OrderKind::ConditionalUnresolved { .. } => {
            Err(Unclassified::OrderKind(UNRESOLVED_NOT_PLACED))
        }
    }
}

/// Why an order is refused when its client id cannot be a cloid ([`cid_to_cloid`]).
pub(super) const CLOID_REQUIRED: &str = "Hyperliquid requires the client order id to be a UUID in \
     canonical form, as ClientOrderId::uuid() makes: the venue reports each order under that id, \
     and an order under any other id could not be matched to its own updates";

/// The cloid to place an order under `cid` with, or `None` if `cid` cannot be one.
///
/// Hyperliquid stores a cloid as 16 bytes and reports it back as `0x` and 32 lowercase hex
/// digits, which [`cloid_to_cid`] turns back into a client id. Only a `cid` that is the canonical
/// text of a UUID — lowercase and hyphenated, as [`ClientOrderId::uuid`] makes — comes back
/// unchanged. Any other spelling of a UUID would come back as a different id, under which the
/// order's own updates could not find it, so it is refused along with every id that is not a UUID.
pub fn cid_to_cloid(cid: &ClientOrderId) -> Option<Uuid> {
    let uuid = Uuid::try_parse(cid.0.as_str()).ok()?;
    let mut canonical = Uuid::encode_buffer();
    (uuid.hyphenated().encode_lower(&mut canonical) == cid.0.as_str()).then_some(uuid)
}

/// The client id an order placed with `cloid` was placed under: the inverse of [`cid_to_cloid`].
///
/// `cloid` is the venue's form, `0x` and 32 hex digits. `None` for anything else.
pub fn cloid_to_cid(cloid: &str) -> Option<ClientOrderId> {
    let hex = cloid.strip_prefix("0x")?;
    if hex.len() != 32 {
        return None;
    }
    // The 32-digit length check rules out the other spellings `try_parse` accepts.
    let uuid = Uuid::try_parse(hex).ok()?;
    Some(ClientOrderId::new(format_smolstr!("{}", uuid.hyphenated())))
}

/// The state of an order placed on Hyperliquid, read from the venue's answer to the placement.
/// `kind` is how the order went out ([`classify_order`]), `quantity` its size, `cid` the id it
/// was placed under, and `exchange` the client, named in logs. An order goes out alone, so only
/// the first status is read.
///
/// - **`resting`**: open under its oid, with nothing filled.
/// - **`filled`**: Hyperliquid answers `filled` with `totalSz`, the quantity that filled at once,
///   also when only part of the order did, as seen on testnet. Only a `totalSz` of the order's
///   whole quantity is a full fill. Otherwise what became of the rest depends on how the order
///   went out ([`WireKind::rests`]): where it rests, the order is open under its oid with
///   `totalSz` filled; where it is cancelled, the order is cancelled with `totalSz` filled. The
///   average price of a part fill is not reported; the fills on the account stream carry it.
///   A `totalSz` that does not parse leaves the outcome unknown.
/// - **`error`**, or an `err` answer: refused, with the venue's reason.
/// - **`waitingForFill`** or **`waitingForTrigger`**: open under its cloid alone. The venue
///   answered without an oid; a standalone trigger order is answered `resting` with one, so
///   these statuses belong to grouped orders.
/// - **`success`**, or no status: Hyperliquid took the request without saying what became of
///   the order, which may be live. The outcome is unknown, not a refusal.
///
/// Hyperliquid's answer carries no timestamp, so the local clock stamps the state.
pub(super) fn placement_state(
    response: ExchangeResponseStatus,
    kind: WireKind,
    quantity: Decimal,
    cid: &ClientOrderId,
    exchange: ExchangeId,
) -> UnindexedOrderState {
    let response = match response {
        ExchangeResponseStatus::Ok(response) => response,
        ExchangeResponseStatus::Err(msg) => {
            warn!(%exchange, %cid, %msg, "Hyperliquid order rejected");
            return OrderState::inactive(OrderError::Rejected(order_rejection(msg)));
        }
    };
    match response
        .data
        .and_then(|data| data.statuses.into_iter().next())
    {
        Some(ExchangeDataStatus::Resting(resting)) => {
            debug!(%exchange, %cid, oid = resting.oid, "Hyperliquid order resting");
            OrderState::active(Open {
                id: VenueOrderId::Assigned(OrderId(format_smolstr!("{}", resting.oid))),
                time_exchange: Timestamp::now(),
                filled_quantity: Decimal::ZERO,
            })
        }
        Some(ExchangeDataStatus::Filled(filled)) => {
            let Some(total_sz) = parse_decimal(&filled.total_sz, "totalSz") else {
                warn!(%exchange, %cid, oid = filled.oid, "Hyperliquid order answered filled without a readable totalSz; outcome unknown");
                return OrderState::inactive(order_outcome_unknown(
                    "answered the order filled without a readable totalSz",
                ));
            };
            let id = OrderId(format_smolstr!("{}", filled.oid));
            if total_sz >= quantity {
                debug!(%exchange, %cid, oid = filled.oid, avg_px = %filled.avg_px, "Hyperliquid order filled");
                OrderState::fully_filled(Filled::new(
                    id,
                    Timestamp::now(),
                    total_sz,
                    parse_decimal(&filled.avg_px, "avgPx"),
                ))
            } else if kind.rests() {
                debug!(%exchange, %cid, oid = filled.oid, %total_sz, %quantity, "Hyperliquid order filled in part, the rest resting");
                OrderState::active(Open {
                    id: VenueOrderId::Assigned(id),
                    time_exchange: Timestamp::now(),
                    filled_quantity: total_sz,
                })
            } else {
                debug!(%exchange, %cid, oid = filled.oid, %total_sz, %quantity, "Hyperliquid order filled in part, the rest cancelled");
                OrderState::inactive(Cancelled::new(id, Timestamp::now(), Some(total_sz)))
            }
        }
        Some(ExchangeDataStatus::Error(msg)) => {
            warn!(%exchange, %cid, %msg, "Hyperliquid order rejected by the venue");
            OrderState::inactive(OrderError::Rejected(order_rejection(msg)))
        }
        Some(ExchangeDataStatus::WaitingForFill | ExchangeDataStatus::WaitingForTrigger) => {
            debug!(%exchange, %cid, "Hyperliquid order waiting under its cloid");
            OrderState::active(Open {
                id: VenueOrderId::ClientAssigned,
                time_exchange: Timestamp::now(),
                filled_quantity: Decimal::ZERO,
            })
        }
        Some(ExchangeDataStatus::Success) | None => {
            warn!(%exchange, %cid, "Hyperliquid order answered without its status; outcome unknown");
            OrderState::inactive(order_outcome_unknown(
                "answered the order without its status",
            ))
        }
    }
}

/// Whether Hyperliquid applied a cancel of one order, read from its answer: `Err` with the reason
/// when it did not.
///
/// Hyperliquid answers a cancel it could not apply with a top-level `ok`, and puts the error in
/// the order's own status ("Order was never placed, already canceled, or filled.", for one), so
/// the top level alone does not say. Only a `success` status is a cancel. An answer carrying no
/// status, or another kind of status, is not taken as one either: the order may still be working.
/// A cancel names one order, so only the first status is read.
///
/// The reason is classified by [`cancel_refusal`].
pub(super) fn cancel_outcome(response: ExchangeResponseStatus) -> Result<(), String> {
    let response = match response {
        ExchangeResponseStatus::Ok(response) => response,
        ExchangeResponseStatus::Err(reason) => return Err(reason),
    };
    match response
        .data
        .and_then(|data| data.statuses.into_iter().next())
    {
        Some(ExchangeDataStatus::Success) => Ok(()),
        Some(ExchangeDataStatus::Error(reason)) => Err(reason),
        Some(status) => Err(format!("cancel answered with status {status:?}")),
        None => Err("cancel answered without a status for the order".to_owned()),
    }
}

/// The error for a cancel Hyperliquid did not apply, from the reason [`cancel_outcome`] gives.
///
/// Hyperliquid's "Order was never placed, already canceled, or filled." says the order is not live
/// without saying which of the three, so naming it already cancelled or already filled would be a
/// guess: it is [`ApiError::OrderNotLive`], and a caller learns how the order ended from the
/// account stream or a lookup. Only that exact message is, alone as the documentation gives it or
/// followed by the asset's index as Hyperliquid sends it (" asset=4", seen on testnet): any other
/// reason is a refusal of the cancel, [`ApiError::OrderRejected`].
pub(super) fn cancel_refusal(
    reason: String,
) -> ApiError<AssetNameExchange, InstrumentNameExchange> {
    const NOT_LIVE: &str = "Order was never placed, already canceled, or filled.";
    if is_venue_message(&reason, NOT_LIVE) {
        ApiError::OrderNotLive(reason)
    } else {
        ApiError::OrderRejected(reason)
    }
}

/// Whether `reason` is Hyperliquid's `message`: exactly, or followed by the index of the asset
/// it concerns, as Hyperliquid appends it to some refusals (" asset=4").
pub(super) fn is_venue_message(reason: &str, message: &str) -> bool {
    reason.strip_prefix(message).is_some_and(|rest| {
        rest.is_empty()
            || rest
                .strip_prefix(" asset=")
                .is_some_and(|index| !index.is_empty() && index.bytes().all(|b| b.is_ascii_digit()))
    })
}

/// The client id to report a venue order record under, given the record's `cloid` and `oid`.
///
/// Every order this client places carries a cloid ([`cid_to_cloid`]), so a record with one is
/// reported under the id the order was placed with. A record without one was placed some other
/// way, such as the web app, and has no client id at all. It is reported under its venue `oid`,
/// the only identifier it has, which is stable across reads so the order is tracked once.
///
/// `None`, with a `warn!`, for a cloid that is not in the venue's form. The record's order is
/// then unidentified, and must be left out rather than reported under a guess.
pub(super) fn record_cid(cloid: Option<&str>, oid: u64) -> Option<ClientOrderId> {
    match cloid {
        None => Some(ClientOrderId::new(format_smolstr!("{oid}"))),
        Some(cloid) => {
            let cid = cloid_to_cid(cloid);
            if cid.is_none() {
                warn!(%cloid, oid, "Hyperliquid order carries a cloid that is not 0x and 32 hex digits");
            }
            cid
        }
    }
}

/// Whether `coin` names a market of a kind [`CoinKind::of`] does not recognise.
fn is_unknown_coin(coin: &str) -> bool {
    !matches!(CoinKind::of(coin), CoinKind::Perp | CoinKind::Spot)
}

/// Log with one `warn!` the distinct coins among `coins` of a kind [`CoinKind::of`] does not
/// recognise, which neither client reports. For a read that lists many rows at once.
pub(super) fn warn_unknown_coins<'a>(coins: impl IntoIterator<Item = &'a str>) {
    let unknown: BTreeSet<&str> = coins
        .into_iter()
        .filter(|coin| is_unknown_coin(coin))
        .collect();
    if !unknown.is_empty() {
        warn!(
            ?unknown,
            "Hyperliquid coins name markets of an unrecognised kind; leaving them out"
        );
    }
}

/// The coins of a kind [`CoinKind::of`] does not recognise that an account stream has logged, so
/// it logs each once rather than on every event.
#[derive(Debug, Default)]
pub(super) struct UnknownCoins(HashSet<String>);

impl UnknownCoins {
    /// Log `coin` with `warn!` if it is of an unrecognised kind and not logged before.
    pub(super) fn warn_once(&mut self, coin: &str) {
        if is_unknown_coin(coin) && !self.0.contains(coin) {
            warn!(
                %coin,
                "Hyperliquid coin names a market of an unrecognised kind; leaving it out \
                 (logged once per stream)"
            );
            self.0.insert(coin.to_owned());
        }
    }
}

/// Build the spot instrument name for `pair`, from its tokens: `BASE-QUOTE-SPOT` (e.g.
/// `HYPE-USDC-SPOT` for the pair Hyperliquid names `@107`).
pub fn spot_pair_to_instrument(pair: &SpotPair) -> InstrumentNameExchange {
    InstrumentNameExchange::from(format_smolstr!("{}-{}-SPOT", pair.base(), pair.quote()))
}

/// Extract coin pair from spot instrument (e.g., "PURR-USDC-SPOT" -> "PURR/USDC").
///
/// Returns `Option<String>` — `None` if the instrument doesn't match expected
/// `BASE-QUOTE-SPOT` format. Callers should fail fast on `None` rather than
/// send a malformed asset to the exchange.
///
/// The SDK's `ExchangeClient` addresses every spot pair by this `BASE/QUOTE` form as well as by
/// the coin Hyperliquid names it (`@107`), but only spelled exactly as `spotMeta` spells the
/// pair's tokens. The name is not checked against `spotMeta`, so `KPEPE-USDC-SPOT` gives
/// `KPEPE/USDC`, which the SDK does not know for the pair `kPEPE/USDC`.
pub fn instrument_to_spot_coin(instrument: &InstrumentNameExchange) -> Option<String> {
    let (base, quote) = spot_base_quote(instrument)?;
    Some(format!("{base}/{quote}"))
}

/// The base and quote tokens of a spot instrument named `BASE-QUOTE-SPOT`, `None` for a name of
/// another form.
pub(super) fn spot_base_quote(instrument: &InstrumentNameExchange) -> Option<(&str, &str)> {
    instrument.as_ref().strip_suffix("-SPOT")?.split_once('-')
}

#[cfg(test)]
// Test code: panics on bad input are acceptable
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::error::OpenRefusal;
    use rust_decimal_macros::dec;

    fn fills_at(times: impl IntoIterator<Item = u64>) -> Vec<UserFill> {
        times
            .into_iter()
            .map(|time| {
                serde_json::from_value(serde_json::json!({
                    "coin": "BTC", "side": "B", "px": "1", "sz": "1", "time": time,
                    "oid": 1, "fee": "0", "tid": time
                }))
                .unwrap()
            })
            .collect()
    }

    #[test]
    fn held_since_is_the_oldest_fill_only_when_the_retention_limit_is_reached() {
        let full = fills_at((0..FILLS_RETAINED as u64).map(|i| 5_000 + i));
        assert_eq!(
            held_since(&full, 1_000),
            Some(Timestamp::from_millisecond(5_000).unwrap())
        );

        let short = fills_at((0..FILLS_RETAINED as u64 - 1).map(|i| 5_000 + i));
        assert_eq!(held_since(&short, 1_000), None);
    }

    #[test]
    fn held_since_is_none_when_the_oldest_fill_is_not_after_the_span_start() {
        let full = fills_at((0..FILLS_RETAINED as u64).map(|i| 5_000 + i));

        assert_eq!(held_since(&full, 5_000), None);
        assert_eq!(held_since(&full, 9_000), None);
    }

    #[test]
    fn an_instrument_filter_keeps_what_it_was_given_or_everything_when_given_nothing() {
        let (btc, eth) = (
            InstrumentNameExchange::new("BTC"),
            InstrumentNameExchange::new("ETH"),
        );

        let all = InstrumentFilter::new(&[]);
        assert!(all.matches(&btc) && all.matches(&eth));

        let given = [btc.clone()];
        let one = InstrumentFilter::new(&given);
        assert!(one.matches(&btc));
        assert!(!one.matches(&eth));
    }

    #[test]
    fn test_parse_decimal_valid() {
        assert_eq!(parse_decimal("123.456", "test"), Some(dec!(123.456)));
        assert_eq!(parse_decimal("0", "test"), Some(dec!(0)));
        assert_eq!(parse_decimal("-50.5", "test"), Some(dec!(-50.5)));
    }

    #[test]
    fn test_parse_decimal_invalid() {
        assert_eq!(parse_decimal("", "test"), None);
        assert_eq!(parse_decimal("abc", "test"), None);
        assert_eq!(parse_decimal("12.34.56", "test"), None);
    }

    #[test]
    fn test_parse_side() {
        assert_eq!(parse_side("B"), Some(Side::Buy));
        assert_eq!(parse_side("BUY"), Some(Side::Buy));
        assert_eq!(parse_side("buy"), Some(Side::Buy));
        assert_eq!(parse_side("A"), Some(Side::Sell));
        assert_eq!(parse_side("S"), Some(Side::Sell));
        assert_eq!(parse_side("SELL"), Some(Side::Sell));
        assert_eq!(parse_side("sell"), Some(Side::Sell));
        assert_eq!(parse_side("X"), None);
        assert_eq!(parse_side(""), None);
    }

    #[test]
    fn test_spot_pair_to_instrument() {
        let pairs = super::super::spot_coins::test_spot_pairs();
        let instrument = |coin| spot_pair_to_instrument(pairs.get(coin).unwrap());

        assert_eq!(instrument("PURR/USDC").as_ref(), "PURR-USDC-SPOT");
        assert_eq!(instrument("@107").as_ref(), "HYPE-USDC-SPOT");
        assert_eq!(instrument("@207").as_ref(), "HYPE-USDT0-SPOT");
    }

    #[test]
    fn unknown_coins_are_recorded_once_and_known_ones_never() {
        let mut unknown = UnknownCoins::default();
        for coin in ["#12", "#12", "BTC", "@107", "PURR/USDC", "+3"] {
            unknown.warn_once(coin);
        }
        assert_eq!(
            unknown.0,
            HashSet::from(["#12".to_owned(), "+3".to_owned()])
        );
    }

    /// [`info_tests::cancel_answer`] as the SDK reads it.
    fn cancel_answer(statuses: serde_json::Value) -> ExchangeResponseStatus {
        serde_json::from_value(info_tests::cancel_answer(statuses)).unwrap()
    }

    #[test]
    fn only_a_success_status_is_a_cancel() {
        assert_eq!(
            cancel_outcome(cancel_answer(serde_json::json!(["success"]))),
            Ok(())
        );
    }

    /// The exchange endpoint documentation's own example of a cancel that was not applied.
    #[test]
    fn an_error_status_under_a_top_level_ok_is_not_a_cancel() {
        let answer = cancel_answer(serde_json::json!([
            {"error": info_tests::CANCEL_NOT_APPLIED}
        ]));
        assert_eq!(
            cancel_outcome(answer),
            Err(info_tests::CANCEL_NOT_APPLIED.to_owned())
        );
    }

    #[test]
    fn an_answer_without_a_success_status_is_not_a_cancel() {
        let no_data: ExchangeResponseStatus = serde_json::from_value(serde_json::json!({
            "status": "ok",
            "response": {"type": "cancel"},
        }))
        .unwrap();
        let answers = [
            no_data,
            cancel_answer(serde_json::json!([])),
            cancel_answer(serde_json::json!([{"resting": {"oid": 1}}])),
        ];
        for answer in answers {
            let outcome = cancel_outcome(answer.clone());
            assert!(outcome.is_err(), "{answer:?} read as {outcome:?}");
        }
    }

    #[test]
    fn a_top_level_error_is_not_a_cancel() {
        let answer: ExchangeResponseStatus = serde_json::from_value(serde_json::json!({
            "status": "err",
            "response": "User or API Wallet does not exist.",
        }))
        .unwrap();
        assert_eq!(
            cancel_outcome(answer),
            Err("User or API Wallet does not exist.".to_owned())
        );
    }

    // ---- placement answers -------------------------------------------------------------------

    /// Hyperliquid's answer to a placement of one order, carrying `status`.
    fn placement_answer(status: serde_json::Value) -> ExchangeResponseStatus {
        serde_json::from_value(serde_json::json!({
            "status": "ok",
            "response": {"type": "order", "data": {"statuses": [status]}},
        }))
        .unwrap()
    }

    /// A `filled` status, as Hyperliquid answers a placement that filled `total_sz` at once.
    fn filled(total_sz: &str) -> serde_json::Value {
        serde_json::json!({"filled": {"totalSz": total_sz, "avgPx": "1605.5", "oid": 88}})
    }

    const GTC: WireKind = WireKind::Limit { tif: "Gtc" };
    const IOC: WireKind = WireKind::Limit { tif: "Ioc" };

    /// The state of an order of 0.0127 that went out as `kind`, answered `status`.
    fn placed(status: serde_json::Value, kind: WireKind) -> UnindexedOrderState {
        placement_state(
            placement_answer(status),
            kind,
            dec!(0.0127),
            &ClientOrderId::new("cid"),
            ExchangeId::HyperliquidPerp,
        )
    }

    #[test]
    fn a_placement_filled_whole_is_fully_filled() {
        for kind in [GTC, IOC] {
            match placed(filled("0.0127"), kind) {
                OrderState::Inactive(crate::order::state::InactiveOrderState::FullyFilled(
                    filled,
                )) => {
                    assert_eq!(filled.id, OrderId::new("88"), "{kind:?}");
                    assert_eq!(filled.filled_quantity, dec!(0.0127), "{kind:?}");
                    assert_eq!(filled.avg_price, Some(dec!(1605.5)), "{kind:?}");
                }
                other => panic!("{kind:?}: expected a full fill, got {other:?}"),
            }
        }
    }

    /// Hyperliquid answers `filled` with the part that filled, as seen on testnet: a `Gtc` order
    /// rests the rest, so it is open with that part filled.
    #[test]
    fn a_placement_filled_in_part_that_rests_the_rest_is_open() {
        match placed(filled("0.0063"), GTC) {
            OrderState::Active(crate::order::state::ActiveOrderState::Open(open)) => {
                assert_eq!(open.id, VenueOrderId::Assigned(OrderId::new("88")));
                assert_eq!(open.filled_quantity, dec!(0.0063));
            }
            other => panic!("expected an open order, got {other:?}"),
        }
    }

    /// An `Ioc` order cancels what did not fill at once, so it ended cancelled with the part that
    /// filled.
    #[test]
    fn a_placement_filled_in_part_that_cancels_the_rest_is_cancelled_with_its_fill() {
        match placed(filled("0.0063"), IOC) {
            OrderState::Inactive(crate::order::state::InactiveOrderState::Cancelled(cancelled)) => {
                assert_eq!(cancelled.id, OrderId::new("88"));
                assert_eq!(cancelled.filled_quantity, Some(dec!(0.0063)));
            }
            other => panic!("expected a cancelled order, got {other:?}"),
        }
    }

    /// Hyperliquid answers a refusal of the order's terms as the error of its status, or of the
    /// whole answer, with a suffix on the text as seen on testnet.
    #[test]
    fn a_placement_refused_against_the_market_is_an_open_refusal() {
        for (text, kind, expected) in [
            (
                "Post only order would have immediately matched, bbo was 47747@47756. asset=3",
                WireKind::Limit { tif: "Alo" },
                OpenRefusal::WouldTakeLiquidity,
            ),
            (
                "Order could not immediately match against any resting orders. asset=3",
                IOC,
                OpenRefusal::ImmediateUnfilled,
            ),
        ] {
            let per_order = placed(serde_json::json!({ "error": text }), kind);
            let whole: ExchangeResponseStatus =
                serde_json::from_value(serde_json::json!({"status": "err", "response": text}))
                    .unwrap();
            let whole = placement_state(
                whole,
                kind,
                dec!(0.0127),
                &ClientOrderId::new("cid"),
                ExchangeId::HyperliquidPerp,
            );
            for state in [per_order, whole] {
                match state {
                    OrderState::Inactive(crate::order::state::InactiveOrderState::OpenFailed(
                        OrderError::Rejected(ApiError::OpenRefused(refusal)),
                    )) => assert_eq!(refusal, expected, "{text}"),
                    other => panic!("{text}: expected an open refusal, got {other:?}"),
                }
            }
        }
    }

    #[test]
    fn a_placement_filled_without_a_readable_size_has_an_unknown_outcome() {
        for total_sz in ["", "abc"] {
            let state = placed(filled(total_sz), GTC);
            assert!(state.is_outcome_unknown(), "{total_sz:?}: {state:?}");
        }
    }

    #[test]
    fn only_a_limit_order_that_is_not_ioc_or_a_trigger_placing_one_rests_its_rest() {
        let trigger = |is_market| WireKind::Trigger {
            trigger_price: dec!(2077.5),
            is_market,
            tpsl: "sl",
        };
        for (kind, rests) in [
            (GTC, true),
            (WireKind::Limit { tif: "Alo" }, true),
            (IOC, false),
            (trigger(false), true),
            (trigger(true), false),
        ] {
            assert_eq!(kind.rests(), rests, "{kind:?}");
        }
    }

    #[test]
    fn test_instrument_to_spot_coin() {
        let coin = instrument_to_spot_coin(&InstrumentNameExchange::from("PURR-USDC-SPOT"));
        assert_eq!(coin, Some("PURR/USDC".to_string()));

        let coin = instrument_to_spot_coin(&InstrumentNameExchange::from("HYPE-USDC-SPOT"));
        assert_eq!(coin, Some("HYPE/USDC".to_string()));

        // Malformed instruments return None
        assert_eq!(
            instrument_to_spot_coin(&InstrumentNameExchange::from("BTC-USDC-PERP")),
            None
        );
        assert_eq!(
            instrument_to_spot_coin(&InstrumentNameExchange::from("INVALID")),
            None
        );
    }

    /// Each kind takes the time in force Hyperliquid can honour for it, and refuses the rest
    /// with the reason; a kind Hyperliquid never takes is refused as a kind, whatever its time in
    /// force.
    #[test]
    fn an_order_goes_out_only_with_a_time_in_force_hyperliquid_honours_for_its_kind() {
        use crate::order::{ConditionalFamily, TrailingOffsetType};

        let price = dec!(100);
        let gtc = TimeInForce::GoodUntilCancelled { post_only: false };
        let post_only = TimeInForce::GoodUntilCancelled { post_only: true };
        let ioc = TimeInForce::ImmediateOrCancel;
        let not_taken = [
            TimeInForce::FillOrKill,
            TimeInForce::GoodUntilEndOfDay,
            TimeInForce::GoodTillDate {
                expiry: Timestamp::new(1_800_000_000, 0).unwrap(),
            },
            TimeInForce::AtOpen,
            TimeInForce::AtClose,
            TimeInForce::Unreported,
        ];
        let every_tif = [gtc, post_only, ioc].into_iter().chain(not_taken);

        // A limit order sends its time in force.
        for (tif, wire) in [(gtc, "Gtc"), (post_only, "Alo"), (ioc, "Ioc")] {
            assert_eq!(
                classify_order(OrderKind::Limit, tif),
                Ok(WireKind::Limit { tif: wire }),
                "{tif:?}"
            );
        }

        // A trigger order carries none: one placing a market order takes GTC and IOC, one placing
        // a limit order GTC alone.
        let triggers = [
            (
                OrderKind::Stop {
                    trigger_price: price,
                },
                true,
                "sl",
            ),
            (
                OrderKind::TakeProfit {
                    trigger_price: price,
                },
                true,
                "tp",
            ),
            (
                OrderKind::StopLimit {
                    trigger_price: price,
                },
                false,
                "sl",
            ),
            (
                OrderKind::TakeProfitLimit {
                    trigger_price: price,
                },
                false,
                "tp",
            ),
        ];
        for (kind, is_market, tpsl) in triggers {
            let sent = Ok(WireKind::Trigger {
                trigger_price: price,
                is_market,
                tpsl,
            });
            let refused = Err(Unclassified::TimeInForce(if is_market {
                MARKET_TRIGGER_TIME_IN_FORCE
            } else {
                LIMIT_TRIGGER_TIME_IN_FORCE
            }));
            assert_eq!(classify_order(kind, gtc), sent, "{kind:?}");
            assert_eq!(
                classify_order(kind, ioc),
                if is_market { sent } else { refused },
                "{kind:?}"
            );
            assert_eq!(classify_order(kind, post_only), refused, "{kind:?}");
        }

        // A time in force outside the set is refused on every kind Hyperliquid takes, with the
        // reason naming what the kind takes.
        let kinds_taken = triggers.map(|(kind, is_market, _)| {
            let reason = if is_market {
                MARKET_TRIGGER_TIME_IN_FORCE
            } else {
                LIMIT_TRIGGER_TIME_IN_FORCE
            };
            (kind, reason)
        });
        for (kind, reason) in kinds_taken
            .into_iter()
            .chain([(OrderKind::Limit, TIME_IN_FORCE_NOT_TAKEN)])
        {
            for tif in not_taken {
                assert!(!HYPERLIQUID_TIME_IN_FORCE.contains(&tif.kind()), "{tif:?}");
                assert_eq!(
                    classify_order(kind, tif),
                    Err(Unclassified::TimeInForce(reason)),
                    "{kind:?} {tif:?}"
                );
            }
        }

        let trailing = |offset_type| OrderKind::TrailingStop {
            offset: dec!(1),
            offset_type,
            activation_price: None,
        };
        let refused_kinds = [
            (OrderKind::Market, MARKET_NOT_TAKEN),
            (trailing(TrailingOffsetType::Percentage), TRAILING_NOT_TAKEN),
            (
                OrderKind::TrailingStopLimit {
                    offset: dec!(1),
                    offset_type: TrailingOffsetType::Absolute,
                    stop_price: price,
                    limit_offset: dec!(1),
                },
                TRAILING_NOT_TAKEN,
            ),
            (
                OrderKind::TrailingStopFixedLimit {
                    offset: dec!(1),
                    offset_type: TrailingOffsetType::Percentage,
                    activation_price: None,
                },
                TRAILING_NOT_TAKEN,
            ),
            (
                OrderKind::ConditionalUnresolved {
                    family: ConditionalFamily::StopLimit,
                    trigger_price: Some(price),
                },
                UNRESOLVED_NOT_PLACED,
            ),
        ];
        for (kind, reason) in refused_kinds {
            for tif in every_tif.clone() {
                assert_eq!(
                    classify_order(kind, tif),
                    Err(Unclassified::OrderKind(reason)),
                    "{kind:?} {tif:?}"
                );
            }
        }

        assert_eq!(
            HYPERLIQUID_TIME_IN_FORCE,
            &[gtc.kind(), post_only.kind(), ioc.kind()]
        );
    }

    /// A refused time in force becomes `UnsupportedTimeInForce` naming it, and a refused kind
    /// `UnsupportedOrderType`, each with the reason.
    #[test]
    fn a_refusal_becomes_the_error_for_what_was_refused() {
        let tif = TimeInForce::FillOrKill;
        assert_eq!(
            Unclassified::TimeInForce(TIME_IN_FORCE_NOT_TAKEN).into_order_error(tif),
            OrderError::unsupported_time_in_force(tif, TIME_IN_FORCE_NOT_TAKEN)
        );
        assert_eq!(
            Unclassified::OrderKind(MARKET_NOT_TAKEN).into_order_error(tif),
            OrderError::UnsupportedOrderType(MARKET_NOT_TAKEN.to_owned())
        );
    }

    #[test]
    fn test_millis_to_timestamp() {
        let dt = millis_to_timestamp(1714100000000).unwrap();
        assert_eq!(dt.as_millisecond(), 1714100000000);

        // Zero timestamp (Unix epoch) is valid
        assert!(millis_to_timestamp(0).is_some());
    }
}

#[cfg(test)]
// Test code: panics on bad input are acceptable
#[allow(clippy::unwrap_used)]
pub(super) mod info_tests {
    use super::*;
    use crate::error::{ApiError, OpenRefusal};
    use crate::order::state::ActiveOrderState;
    use rust_decimal_macros::dec;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// One fill exactly as the `userFills` documentation shows it, including the two fields the
    /// SDK's own response type drops.
    const DOCUMENTED_FILL: &str = r#"{
        "closedPnl": "0.0",
        "coin": "AVAX",
        "crossed": false,
        "dir": "Open Long",
        "hash": "0xa166e3fa63c25663024b03f2e0da011a00307e4017465df020210d3d432e7cb8",
        "oid": 90542681,
        "px": "18.435",
        "side": "B",
        "startPosition": "26.86",
        "sz": "93.53",
        "time": 1681222254710,
        "fee": "0.01",
        "feeToken": "USDC",
        "builderFee": "0.01",
        "tid": 118906512037719
    }"#;

    /// Build an `InfoClient` pointed at `uri`. `InfoClient::new` opens no connection -- it only
    /// fills in the struct -- so this costs nothing and touches no network.
    pub(in crate::client::hyperliquid) async fn info_client_against(
        uri: String,
    ) -> hyperliquid_rust_sdk::InfoClient {
        let mut client = hyperliquid_rust_sdk::InfoClient::new(
            None,
            Some(hyperliquid_rust_sdk::BaseUrl::Localhost),
        )
        .await
        .unwrap();
        client.http_client.base_url = uri;
        client
    }

    /// The wallet clients built in tests sign with. No real server sees what it signs.
    pub(in crate::client::hyperliquid) fn test_wallet() -> ethers::signers::LocalWallet {
        "ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
            .parse()
            .unwrap()
    }

    /// Build an `ExchangeClient` pointed at `uri` that knows the assets in `coin_to_asset`.
    /// `ExchangeClient::new` would read them over the network instead.
    pub(in crate::client::hyperliquid) async fn exchange_client_against(
        uri: String,
        coin_to_asset: HashMap<String, u32>,
    ) -> hyperliquid_rust_sdk::ExchangeClient {
        hyperliquid_rust_sdk::ExchangeClient {
            http_client: info_client_against(uri).await.http_client,
            wallet: test_wallet(),
            meta: hyperliquid_rust_sdk::Meta {
                universe: Vec::new(),
            },
            vault_address: None,
            coin_to_asset,
        }
    }

    /// Hyperliquid's answer to a cancel, as its exchange endpoint sends it, carrying `statuses`.
    pub(in crate::client::hyperliquid) fn cancel_answer(
        statuses: serde_json::Value,
    ) -> serde_json::Value {
        serde_json::json!({
            "status": "ok",
            "response": {"type": "cancel", "data": {"statuses": statuses}},
        })
    }

    /// Only Hyperliquid's exact three-way message says the order is not live, alone or with the
    /// asset's index as testnet sends it; any other reason, one that merely resembles it
    /// included, is a refusal of the cancel.
    #[test]
    fn only_the_exact_not_live_message_is_a_cancel_of_an_order_not_live() {
        for reason in [CANCEL_NOT_APPLIED, CANCEL_NOT_APPLIED_ON_TESTNET] {
            assert_eq!(
                cancel_refusal(reason.to_owned()),
                ApiError::OrderNotLive(reason.to_owned())
            );
        }
        for reason in [
            "Order was never placed, already canceled, or filled",
            "order was never placed, already canceled, or filled.",
            "Order was never placed, already canceled, or filled. asset=",
            "Order was never placed, already canceled, or filled. asset=4x",
            "Order was never placed, already canceled, or filled. Rate limited",
            "Rate limited",
            "",
        ] {
            assert_eq!(
                cancel_refusal(reason.to_owned()),
                ApiError::OrderRejected(reason.to_owned()),
                "{reason:?}"
            );
        }
    }

    /// The documentation's example of a cancel Hyperliquid did not apply, under a top-level `ok`.
    pub(in crate::client::hyperliquid) const CANCEL_NOT_APPLIED: &str =
        "Order was never placed, already canceled, or filled.";

    /// The same, as testnet sends it for the asset with index 4.
    const CANCEL_NOT_APPLIED_ON_TESTNET: &str =
        "Order was never placed, already canceled, or filled. asset=4";

    async fn serve(body: String) -> (MockServer, hyperliquid_rust_sdk::InfoClient) {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "application/json"))
            .mount(&server)
            .await;
        let client = info_client_against(server.uri()).await;
        (server, client)
    }

    #[tokio::test]
    async fn a_fill_carries_the_tid_and_fee_token_the_sdk_type_drops() {
        let (_server, client) = serve(format!("[{DOCUMENTED_FILL}]")).await;

        let fills = user_fills_by_time(&client, ethers::types::H160::zero(), 0, u64::MAX)
            .await
            .unwrap();

        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].tid, 118_906_512_037_719);
        assert_eq!(fills[0].fee_token.as_deref(), Some("USDC"));
        assert_eq!(fills[0].oid, 90_542_681);
        assert_eq!(fills[0].coin, "AVAX");
    }

    #[tokio::test]
    async fn one_transaction_can_carry_several_fills_and_they_are_told_apart_by_tid() {
        // A single aggressive order sweeping three resting orders: one `hash`, one `oid`, three
        // fills. This is the shape the old `TradeId(hash)` collapsed into one trade.
        let sweep = r#"[
            {"closedPnl":"0.0","coin":"AVAX","crossed":true,"dir":"Open Long",
             "hash":"0xsweep","oid":1,"px":"18.40","side":"B","startPosition":"0",
             "sz":"10","time":1681222254710,"fee":"0.01","feeToken":"USDC","tid":111},
            {"closedPnl":"0.0","coin":"AVAX","crossed":true,"dir":"Open Long",
             "hash":"0xsweep","oid":1,"px":"18.45","side":"B","startPosition":"10",
             "sz":"10","time":1681222254710,"fee":"0.01","feeToken":"USDC","tid":222},
            {"closedPnl":"0.0","coin":"AVAX","crossed":true,"dir":"Open Long",
             "hash":"0xsweep","oid":1,"px":"18.50","side":"B","startPosition":"20",
             "sz":"10","time":1681222254710,"fee":"0.01","feeToken":"USDC","tid":333}
        ]"#;
        let (_server, client) = serve(sweep.to_string()).await;

        let fills = user_fills_by_time(&client, ethers::types::H160::zero(), 0, u64::MAX)
            .await
            .unwrap();

        let tids: Vec<u64> = fills.iter().map(|f| f.tid).collect();
        assert_eq!(tids, vec![111, 222, 333]);
    }

    #[tokio::test]
    async fn a_missing_fee_token_falls_back_rather_than_failing() {
        // `feeToken` is the one field here that nothing proves the endpoint sends, so its absence
        // must not cost the caller the whole response.
        let without = DOCUMENTED_FILL.replace(r#""feeToken": "USDC","#, "");
        let (_server, client) = serve(format!("[{without}]")).await;

        let fills = user_fills_by_time(&client, ethers::types::H160::zero(), 0, u64::MAX)
            .await
            .unwrap();

        assert_eq!(fills.len(), 1);
        assert!(fills[0].fee_token.is_none());
    }

    #[tokio::test]
    async fn a_missing_tid_fails_loudly_instead_of_falling_back_to_the_hash() {
        // Silently reverting to `hash` would reinstate the duplicate-id defect, and it would only
        // become visible as fills going missing during reconciliation.
        let without = DOCUMENTED_FILL.replace(r#""tid": 118906512037719"#, r#""unused": 0"#);
        let (_server, client) = serve(format!("[{without}]")).await;

        let error = user_fills_by_time(&client, ethers::types::H160::zero(), 0, u64::MAX)
            .await
            .unwrap_err();

        assert!(
            matches!(&error, UnindexedClientError::Internal(msg) if msg.contains("userFills")),
            "expected a parse failure naming the endpoint, got {error:?}"
        );
    }

    #[tokio::test]
    async fn the_request_names_the_address_in_full() {
        // `Display` for H160 abbreviates the middle of an address, which the venue would not
        // recognise. Only the `Debug` rendering is the full 0x-prefixed form.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .and(wiremock::matchers::body_string_contains(
                "0x000000000000000000000000000000000000dead",
            ))
            .and(wiremock::matchers::body_string_contains("userFills"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("[]", "application/json"))
            .mount(&server)
            .await;
        let client = info_client_against(server.uri()).await;

        let address = "0x000000000000000000000000000000000000dEaD"
            .parse::<ethers::types::H160>()
            .unwrap();

        // The mock only answers a body carrying the full address, so reaching `Ok` is the
        // assertion.
        assert!(
            user_fills_by_time(&client, address, 0, u64::MAX)
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// `userFillsByTime` over `fills`, which are sorted by time, as observed on mainnet: both
    /// bounds inclusive, oldest first, at most [`USER_FILLS_PER_RESPONSE`] per response.
    struct FillsByTime {
        fills: Vec<serde_json::Value>,
    }

    impl wiremock::Respond for FillsByTime {
        fn respond(&self, request: &wiremock::Request) -> ResponseTemplate {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["type"], "userFillsByTime");
            let bound = |name: &str| body[name].as_u64().unwrap();
            let (start, end) = (bound("startTime"), bound("endTime"));
            let page: Vec<_> = self
                .fills
                .iter()
                .filter(|fill| (start..=end).contains(&fill["time"].as_u64().unwrap()))
                .take(USER_FILLS_PER_RESPONSE)
                .cloned()
                .collect();
            ResponseTemplate::new(200).set_body_json(page)
        }
    }

    /// `DOCUMENTED_FILL` with `tid` at `time`.
    fn fill(tid: u64, time: u64) -> serde_json::Value {
        let mut fill: serde_json::Value = serde_json::from_str(DOCUMENTED_FILL).unwrap();
        fill["tid"] = tid.into();
        fill["time"] = time.into();
        fill
    }

    async fn serve_fills_by_time(
        fills: Vec<serde_json::Value>,
    ) -> (MockServer, hyperliquid_rust_sdk::InfoClient) {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/info"))
            .respond_with(FillsByTime { fills })
            .mount(&server)
            .await;
        let client = info_client_against(server.uri()).await;
        (server, client)
    }

    /// A span holding more fills than one response is read completely, each fill once. Three
    /// fills share each millisecond, so a response ends inside one, and the next, read from that
    /// millisecond, returns again the fills of it already read.
    #[tokio::test]
    async fn a_span_with_more_fills_than_one_response_is_read_whole() {
        let fills = (0..4_500).map(|tid| fill(tid, 1_000 + tid / 3)).collect();
        let (server, client) = serve_fills_by_time(fills).await;

        let read = user_fills_by_time(&client, ethers::types::H160::zero(), 0, u64::MAX)
            .await
            .unwrap();
        let tids: Vec<u64> = read.iter().map(|fill| fill.tid).collect();
        assert_eq!(tids, (0..4_500).collect::<Vec<_>>());
        assert_eq!(server.received_requests().await.map(|r| r.len()), Some(3));

        // Both bounds are inclusive.
        let read = user_fills_by_time(&client, ethers::types::H160::zero(), 1_010, 1_019)
            .await
            .unwrap();
        assert_eq!(read.len(), 30);
    }

    /// A full response of fills all at the millisecond it was read from cannot be read past.
    #[tokio::test]
    async fn a_read_that_cannot_advance_is_truncated() {
        let fills = (0..USER_FILLS_PER_RESPONSE as u64)
            .map(|tid| fill(tid, 5))
            .collect();
        let (_server, client) = serve_fills_by_time(fills).await;

        let error = user_fills_by_time(&client, ethers::types::H160::zero(), 0, u64::MAX)
            .await
            .unwrap_err();
        assert!(
            matches!(error, UnindexedClientError::Truncated { fills_read: 2_000 }),
            "got {error:?}"
        );
    }

    #[test]
    fn a_span_is_read_in_whole_milliseconds_and_an_empty_one_not_at_all() {
        let at = |s: &str| s.parse::<Timestamp>().unwrap();
        assert_eq!(
            span_millis(
                at("1970-01-01T00:00:01.000900Z"),
                at("1970-01-01T00:00:02.000900Z")
            ),
            Some((1_000, 2_000))
        );
        assert_eq!(
            span_millis(at("1969-12-31T23:59:59Z"), at("1970-01-01T00:00:01Z")),
            Some((0, 1_000))
        );
        assert_eq!(
            span_millis(at("1970-01-01T00:00:02Z"), at("1970-01-01T00:00:01Z")),
            None
        );
        assert_eq!(
            span_millis(at("1969-01-01T00:00:00Z"), at("1969-12-31T23:59:59Z")),
            None
        );
        // An end inside the millisecond before the epoch is before the epoch.
        assert_eq!(
            span_millis(at("1969-12-31T23:59:59Z"), at("1969-12-31T23:59:59.9995Z")),
            None
        );
    }

    // ---- client order ids -------------------------------------------------------------------

    const CID: &str = "85b60bff-64d5-49ec-95af-6268d7d1df63";
    /// `CID` as the venue reports it back: `0x` and the 32 lowercase hex digits.
    const CLOID: &str = "0x85b60bff64d549ec95af6268d7d1df63";

    /// A REST fill decodes its order's cloid, and one placed without a cloid decodes as `None`.
    #[test]
    fn a_user_fill_reads_its_cloid() {
        let fill = |cloid: &str| {
            serde_json::from_str::<UserFill>(&format!(
                r#"{{"coin": "BTC", "side": "B", "px": "1", "sz": "1", "time": 1, "oid": 7,
                    "fee": "0", "tid": 9{cloid}}}"#
            ))
            .unwrap()
        };

        let with = fill(&format!(r#", "cloid": "{CLOID}""#));
        assert_eq!(with.cloid.as_deref(), Some(CLOID));
        assert!(cloid_to_cid(CLOID).is_some());
        assert_eq!(fill("").cloid, None);
        assert_eq!(fill(r#", "cloid": null"#).cloid, None);
    }

    #[test]
    fn only_the_canonical_uuid_form_can_be_a_cloid() {
        let cloid = cid_to_cloid(&ClientOrderId::new(CID)).unwrap();
        assert_eq!(cloid.to_string(), CID);

        // Every other spelling of the same UUID would come back as `CID`, not as itself.
        for other in [
            "85B60BFF-64D5-49EC-95AF-6268D7D1DF63",
            "85b60bff64d549ec95af6268d7d1df63",
            "{85b60bff-64d5-49ec-95af-6268d7d1df63}",
            "urn:uuid:85b60bff-64d5-49ec-95af-6268d7d1df63",
            "example-1714100000000",
            "",
        ] {
            assert_eq!(cid_to_cloid(&ClientOrderId::new(other)), None, "{other}");
        }
    }

    #[test]
    fn a_generated_uuid_client_id_is_always_a_cloid() {
        for _ in 0..32 {
            let cid = ClientOrderId::uuid();
            assert!(cid_to_cloid(&cid).is_some(), "{cid}");
        }
    }

    #[test]
    fn the_reported_cloid_is_the_client_id_the_order_was_placed_under() {
        assert_eq!(cloid_to_cid(CLOID), Some(ClientOrderId::new(CID)));

        // The round trip through the form the SDK sends, for a fresh id.
        let cid = ClientOrderId::uuid();
        let sent = format!("0x{}", cid_to_cloid(&cid).unwrap().simple());
        assert_eq!(cloid_to_cid(&sent), Some(cid));
    }

    #[test]
    fn a_cloid_not_in_the_venue_form_names_no_client_id() {
        for malformed in [
            CID,
            "85b60bff64d549ec95af6268d7d1df63",
            "0x85b60bff64d549ec95af6268d7d1df",
            "0x85b60bff64d549ec95af6268d7d1df6300",
            "0x85b60bff-64d5-49ec-95af-6268d7d1df63",
            "0xzzb60bff64d549ec95af6268d7d1df63",
            "0x",
        ] {
            assert_eq!(cloid_to_cid(malformed), None, "{malformed}");
        }
    }

    #[test]
    fn a_record_without_a_cloid_is_reported_under_its_oid() {
        assert_eq!(record_cid(None, 42), Some(ClientOrderId::new("42")));
        assert_eq!(record_cid(Some(CLOID), 42), Some(ClientOrderId::new(CID)));
        assert_eq!(record_cid(Some("0x1234"), 42), None);
    }

    // ---- order statuses -----------------------------------------------------------------------

    #[test]
    fn every_documented_order_status_is_classified() {
        use OrderStatus::*;
        for (status, expected) in [
            ("open", Open),
            ("triggered", Open),
            ("filled", Filled),
            ("canceled", Cancelled),
            ("marginCanceled", Cancelled),
            ("vaultWithdrawalCanceled", Cancelled),
            ("openInterestCapCanceled", Cancelled),
            ("selfTradeCanceled", Cancelled),
            ("reduceOnlyCanceled", Cancelled),
            ("siblingFilledCanceled", Cancelled),
            ("delistedCanceled", Cancelled),
            ("liquidatedCanceled", Cancelled),
            ("scheduledCancel", Cancelled),
            ("rejected", Rejected),
            ("tickRejected", Rejected),
            ("minTradeNtlRejected", Rejected),
            ("perpMarginRejected", Rejected),
            ("reduceOnlyRejected", Rejected),
            ("badAloPxRejected", Rejected),
            ("iocCancelRejected", Rejected),
            ("badTriggerPxRejected", Rejected),
            ("marketOrderNoLiquidityRejected", Rejected),
            ("positionIncreaseAtOpenInterestCapRejected", Rejected),
            ("positionFlipAtOpenInterestCapRejected", Rejected),
            ("tooAggressiveAtOpenInterestCapRejected", Rejected),
            ("openInterestIncreaseRejected", Rejected),
            ("insufficientSpotBalanceRejected", Rejected),
            ("oracleRejected", Rejected),
            ("perpMaxPositionRejected", Rejected),
        ] {
            assert_eq!(OrderStatus::classify(status), Some(expected), "{status}");
        }
        assert_eq!(OrderStatus::classify("unknown_status"), None);
    }

    /// Each documented cancel status says why, as the order's reason; a cancel status Hyperliquid
    /// adds later still ends the order, keeping the status as sent.
    #[test]
    fn a_cancelled_record_carries_the_reason_its_status_names() {
        for (status, reason) in [
            ("canceled", EndReason::Requested),
            ("scheduledCancel", EndReason::DeadMansSwitch),
            ("marginCanceled", EndReason::InsufficientFunds),
            ("selfTradeCanceled", EndReason::SelfTradePrevention),
            ("reduceOnlyCanceled", EndReason::ReduceOnlyWouldIncrease),
            ("siblingFilledCanceled", EndReason::LinkedOrderTriggered),
            ("delistedCanceled", EndReason::Delisted),
            ("liquidatedCanceled", EndReason::Liquidation),
            ("openInterestCapCanceled", EndReason::OpenInterestCap),
            ("vaultWithdrawalCanceled", EndReason::VaultWithdrawal),
            (
                "somethingNewCanceled",
                EndReason::Other("somethingNewCanceled".into()),
            ),
        ] {
            let update = order_update(status, &format!(r#""{CLOID}""#), "0.005");
            match convert_one(&update).unwrap().order.state {
                OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                    assert_eq!(cancelled.reason, Some(reason), "{status}");
                    assert_eq!(cancelled.filled_quantity, Some(dec!(0.0025)), "{status}");
                }
                other => panic!("{status}: expected Cancelled, got {other:?}"),
            }
        }
    }

    fn order_update(status: &str, cloid: &str, sz: &str) -> hyperliquid_rust_sdk::OrderUpdate {
        serde_json::from_str(&format!(
            r#"{{"order": {{"coin": "ETH", "side": "B", "limitPx": "1605.0", "sz": "{sz}",
                 "oid": 7001, "timestamp": 1714100000000, "origSz": "0.0075", "cloid": {cloid}}},
               "status": "{status}", "statusTimestamp": 1714100001000}}"#
        ))
        .unwrap()
    }

    fn report_of(event: UnindexedAccountEvent) -> UnindexedOrderReport {
        match event.kind {
            crate::AccountEventKind::OrderSnapshot(snapshot) => snapshot.0,
            other => panic!("expected an order snapshot, got {other:?}"),
        }
    }

    fn eth() -> InstrumentNameExchange {
        InstrumentNameExchange::from("ETH-USDC-PERP")
    }

    /// A record of the order `CLOID` names, as a modify's two records are sent.
    fn leg(
        status: &str,
        oid: u64,
        orig_sz: &str,
        sz: &str,
        at: u64,
    ) -> hyperliquid_rust_sdk::OrderUpdate {
        serde_json::from_str(&format!(
            r#"{{"order": {{"coin": "ETH", "side": "B", "limitPx": "1605.0", "sz": "{sz}",
                 "oid": {oid}, "timestamp": {at}, "origSz": "{orig_sz}", "cloid": "{CLOID}"}},
               "status": "{status}", "statusTimestamp": 1714100001000}}"#
        ))
        .unwrap()
    }

    /// The reports `updates` convert to, as one message, every record on ETH.
    fn convert_message(updates: &[hyperliquid_rust_sdk::OrderUpdate]) -> Vec<UnindexedOrderReport> {
        let mut reports = Vec::new();
        assert!(order_updates_to_account_events(
            updates,
            ExchangeId::HyperliquidPerp,
            &CarriedFills::default(),
            |_| Some(eth()),
            |event| {
                reports.push(report_of(event));
                true
            },
        ));
        reports
    }

    /// The report of the one record `update` is, alone in a message.
    fn convert_one(update: &hyperliquid_rust_sdk::OrderUpdate) -> Option<UnindexedOrderReport> {
        let mut reports = convert_message(std::slice::from_ref(update));
        assert!(reports.len() <= 1);
        reports.pop()
    }

    fn oid_of(report: &UnindexedOrderReport) -> String {
        match &report.order.state {
            OrderState::Active(ActiveOrderState::Open(open)) => {
                open.id.assigned().unwrap().0.to_string()
            }
            OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                cancelled.id.0.to_string()
            }
            other => panic!("unexpected state {other:?}"),
        }
    }

    #[test]
    fn a_modifys_records_link_the_new_order_to_the_old_and_drop_the_old_cancel() {
        // Seen on testnet: `open` on the new oid, then `canceled` on the old, one instant.
        let reports = convert_message(&[
            leg("open", 8002, "0.0191", "0.0191", 1714100001000),
            leg("canceled", 8001, "0.0127", "0.0064", 1714100000000),
        ]);

        let [report] = reports.as_slice() else {
            panic!("expected only the replacement, got {reports:?}");
        };
        assert_eq!(report.replaces, Some(Replaces::new(OrderId::new("8001"))));
        assert_eq!(report.order.key.cid, ClientOrderId::new(CID));
        // The 0.0063 filled before the modify is added back: the venue restarts both figures.
        assert_eq!(report.order.quantity, dec!(0.0254));
        match &report.order.state {
            OrderState::Active(ActiveOrderState::Open(open)) => {
                assert_eq!(open.id, VenueOrderId::Assigned(OrderId::new("8002")));
                assert_eq!(open.filled_quantity, dec!(0.0063));
            }
            other => panic!("expected Open, got {other:?}"),
        }
    }

    #[test]
    fn the_pairing_does_not_depend_on_the_records_order() {
        let reports = convert_message(&[
            leg("canceled", 8001, "0.0127", "0.0127", 1714100000000),
            leg("open", 8002, "0.0191", "0.0191", 1714100001000),
        ]);

        let [report] = reports.as_slice() else {
            panic!("expected only the replacement, got {reports:?}");
        };
        assert_eq!(report.replaces, Some(Replaces::new(OrderId::new("8001"))));
        // Nothing had filled, so the size is the new one.
        assert_eq!(report.order.quantity, dec!(0.0191));
    }

    /// Seen on testnet: a modify whose new order was refused as post-only sends the new oid
    /// `badAloPxRejected` and the old `canceled`, one instant. The order ended for the refused
    /// amend; the refused order, which never worked, is not reported.
    #[test]
    fn a_refused_modifys_records_end_the_order_for_the_refusal() {
        for refused in ["badAloPxRejected", "minTradeNtlRejected"] {
            for records in [
                [
                    leg(refused, 8002, "0.0191", "0.0191", 1714100001000),
                    leg("canceled", 8001, "0.0127", "0.0064", 1714100000000),
                ],
                [
                    leg("canceled", 8001, "0.0127", "0.0064", 1714100000000),
                    leg(refused, 8002, "0.0191", "0.0191", 1714100001000),
                ],
            ] {
                let reports = convert_message(&records);
                let [report] = reports.as_slice() else {
                    panic!("{refused}: expected only the old order's end, got {reports:?}");
                };
                assert_eq!(report.replaces, None);
                match &report.order.state {
                    OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                        assert_eq!(cancelled.id, OrderId::new("8001"), "{refused}");
                        assert_eq!(cancelled.filled_quantity, Some(dec!(0.0063)), "{refused}");
                        assert_eq!(cancelled.reason, Some(EndReason::AmendRefused), "{refused}");
                    }
                    other => panic!("{refused}: expected Cancelled, got {other:?}"),
                }
            }
        }
    }

    /// A rejected record beside a cancel of another instant does not pair: each is read as it
    /// stands, the cancel ending the order as asked for.
    #[test]
    fn a_rejected_record_that_does_not_pair_is_read_as_it_stands() {
        let mut other_instant = leg("canceled", 8001, "0.0127", "0.0127", 1714100000000);
        other_instant.status_timestamp += 1;
        let reports = convert_message(&[
            leg("badAloPxRejected", 8002, "0.0191", "0.0191", 1714100001000),
            other_instant,
        ]);
        let [rejected, cancelled] = reports.as_slice() else {
            panic!("expected both records, got {reports:?}");
        };
        assert!(
            matches!(
                rejected.order.state,
                OrderState::Inactive(InactiveOrderState::OpenFailed(_))
            ),
            "{rejected:?}"
        );
        match &cancelled.order.state {
            OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                assert_eq!(cancelled.reason, Some(EndReason::Requested));
            }
            other => panic!("expected Cancelled, got {other:?}"),
        }
    }

    #[test]
    fn a_cancel_or_open_alone_is_read_as_it_stands() {
        for update in [
            leg("canceled", 8001, "0.0127", "0.0127", 1714100000000),
            leg("open", 8002, "0.0191", "0.0191", 1714100001000),
        ] {
            let report = convert_one(&update).unwrap();
            assert_eq!(report.replaces, None);
            assert_eq!(report.order.quantity.to_string(), update.order.orig_sz);
            assert_eq!(oid_of(&report), update.order.oid.to_string());
        }
    }

    /// Records that do not pair are all reported, unlinked, in the message's order.
    fn assert_unpaired(updates: &[hyperliquid_rust_sdk::OrderUpdate]) {
        let reports = convert_message(updates);
        assert_eq!(
            reports.iter().map(oid_of).collect::<Vec<_>>(),
            updates
                .iter()
                .map(|update| update.order.oid.to_string())
                .collect::<Vec<_>>()
        );
        assert!(reports.iter().all(|report| report.replaces.is_none()));
    }

    #[test]
    fn records_that_could_be_two_modifies_are_not_paired() {
        // Two opens against one cancel: nothing says which replaced it.
        assert_unpaired(&[
            leg("open", 8002, "0.0191", "0.0191", 1714100001000),
            leg("open", 8003, "0.0191", "0.0191", 1714100001000),
            leg("canceled", 8001, "0.0127", "0.0127", 1714100000000),
        ]);
    }

    #[test]
    fn records_of_another_instant_or_without_a_cloid_are_not_paired() {
        let mut later = leg("open", 8002, "0.0191", "0.0191", 1714100001000);
        later.status_timestamp += 1;
        let cancel = leg("canceled", 8001, "0.0127", "0.0127", 1714100000000);
        assert_unpaired(&[later, cancel.clone()]);

        let mut no_cloid = [leg("open", 8002, "0.0191", "0.0191", 1714100001000), cancel];
        for update in &mut no_cloid {
            update.order.cloid = None;
        }
        assert_unpaired(&no_cloid);
    }

    #[test]
    fn records_of_one_oid_or_of_opposite_sides_are_not_paired() {
        assert_unpaired(&[
            leg("open", 8001, "0.0191", "0.0191", 1714100001000),
            leg("canceled", 8001, "0.0127", "0.0127", 1714100000000),
        ]);
        let mut sell = leg("open", 8002, "0.0191", "0.0191", 1714100001000);
        sell.order.side = "A".to_owned();
        assert_unpaired(&[
            sell,
            leg("canceled", 8001, "0.0127", "0.0127", 1714100000000),
        ]);
    }

    #[test]
    fn only_the_statuses_a_modify_sends_are_paired() {
        // A venue cancel, such as a self-trade cancel, ends the order even beside an `open`.
        assert_unpaired(&[
            leg("open", 8002, "0.0191", "0.0191", 1714100001000),
            leg("selfTradeCanceled", 8001, "0.0127", "0.0127", 1714100000000),
        ]);
        assert_unpaired(&[
            leg("triggered", 8002, "0.0191", "0.0191", 1714100001000),
            leg("canceled", 8001, "0.0127", "0.0127", 1714100000000),
        ]);
    }

    #[test]
    fn an_old_cancel_is_kept_when_its_replacement_does_not_convert() {
        let mut bad = leg("open", 8002, "0.0191", "0.0191", 1714100001000);
        bad.order.limit_px = "not a price".to_owned();
        let reports = convert_message(&[
            bad,
            leg("canceled", 8001, "0.0127", "0.0064", 1714100000000),
        ]);

        let [report] = reports.as_slice() else {
            panic!("expected only the cancel, got {reports:?}");
        };
        assert_eq!(oid_of(report), "8001");
        assert_eq!(report.replaces, None);
    }

    #[test]
    fn records_with_an_unknown_old_fill_or_no_instrument_are_not_paired() {
        // The old fill cannot be added back when it is unknown.
        assert_unpaired(&[
            leg("open", 8002, "0.0191", "0.0191", 1714100001000),
            leg("canceled", 8001, "0.0127", "?", 1714100000000),
        ]);

        // A record left out by its instrument leaves the other as it stands.
        let updates = [
            leg("open", 8002, "0.0191", "0.0191", 1714100001000),
            leg("canceled", 8001, "0.0127", "0.0064", 1714100000000),
        ];
        let mut oids = Vec::new();
        assert!(order_updates_to_account_events(
            &updates,
            ExchangeId::HyperliquidPerp,
            &CarriedFills::default(),
            |update| (update.order.oid == 8001).then(eth),
            |event| {
                oids.push(oid_of(&report_of(event)));
                true
            },
        ));
        assert_eq!(oids, ["8001"]);
    }

    /// The reports of `updates`, as one message, every record on ETH, with `carried` shared.
    fn convert_with(
        updates: &[hyperliquid_rust_sdk::OrderUpdate],
        carried: &CarriedFills,
    ) -> Vec<UnindexedOrderReport> {
        let mut reports = Vec::new();
        assert!(order_updates_to_account_events(
            updates,
            ExchangeId::HyperliquidPerp,
            carried,
            |_| Some(eth()),
            |event| {
                reports.push(report_of(event));
                true
            },
        ));
        reports
    }

    fn filled_of(report: &UnindexedOrderReport) -> Option<Decimal> {
        match &report.order.state {
            OrderState::Active(ActiveOrderState::Open(open)) => Some(open.filled_quantity),
            OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                cancelled.filled_quantity
            }
            OrderState::Inactive(InactiveOrderState::FullyFilled(filled)) => {
                Some(filled.filled_quantity)
            }
            other => panic!("unexpected state {other:?}"),
        }
    }

    #[test]
    fn later_records_of_a_replacement_carry_what_filled_before_the_modify() {
        let carried = CarriedFills::default();
        convert_with(
            &[
                leg("open", 8002, "0.0191", "0.0191", 1714100001000),
                leg("canceled", 8001, "0.0127", "0.0064", 1714100000000),
            ],
            &carried,
        );

        // The venue's later record counts only the new order: 0.0191, all filled.
        let mut done = leg("filled", 8002, "0.0191", "0", 1714100001000);
        done.status_timestamp += 5_000;
        let [report] = convert_with(std::slice::from_ref(&done), &carried)
            .try_into()
            .unwrap();
        assert_eq!(report.order.quantity, dec!(0.0254));
        assert_eq!(filled_of(&report), Some(dec!(0.0254)));
        assert!(matches!(
            report.order.state,
            OrderState::Inactive(InactiveOrderState::FullyFilled(_))
        ));

        // A record of the old order is its own total already.
        let late_old = leg("canceled", 8001, "0.0127", "0.0064", 1714100000000);
        let [report] = convert_with(std::slice::from_ref(&late_old), &carried)
            .try_into()
            .unwrap();
        assert_eq!(report.order.quantity, dec!(0.0127));
        assert_eq!(filled_of(&report), Some(dec!(0.0063)));
    }

    #[test]
    fn a_second_modify_carries_the_fills_of_both_earlier_orders() {
        let carried = CarriedFills::default();
        // A: 0.0127, 0.0063 filled, modified into B.
        convert_with(
            &[
                leg("open", 8002, "0.0191", "0.0191", 1714100001000),
                leg("canceled", 8001, "0.0127", "0.0064", 1714100000000),
            ],
            &carried,
        );
        // B: 0.0191, 0.0091 filled, modified into C.
        let mut second = [
            leg("open", 8003, "0.0150", "0.0150", 1714100009000),
            leg("canceled", 8002, "0.0191", "0.0100", 1714100001000),
        ];
        for update in &mut second {
            update.status_timestamp = 1714100009000;
        }
        let [report] = convert_with(&second, &carried).try_into().unwrap();

        assert_eq!(report.replaces, Some(Replaces::new(OrderId::new("8002"))));
        assert_eq!(filled_of(&report), Some(dec!(0.0154)));
        assert_eq!(report.order.quantity, dec!(0.0304));
    }

    #[test]
    fn a_modify_read_twice_is_carried_once() {
        // Two account streams of one client read the same message.
        let carried = CarriedFills::default();
        let message = [
            leg("open", 8002, "0.0191", "0.0191", 1714100001000),
            leg("canceled", 8001, "0.0127", "0.0064", 1714100000000),
        ];
        let first = convert_with(&message, &carried);
        let second = convert_with(&message, &carried);

        assert_eq!(first, second);
        assert_eq!(second[0].order.quantity, dec!(0.0254));
    }

    #[test]
    fn a_pair_left_unlinked_keeps_what_its_records_carry() {
        let carried = CarriedFills::default();
        carried.carry(8002, dec!(0.5));
        // The old fill is unknown, so the records are not linked and each stands as it is.
        let reports = convert_with(
            &[
                leg("open", 8002, "0.0191", "0.0191", 1714100001000),
                leg("canceled", 8001, "0.0127", "?", 1714100000000),
            ],
            &carried,
        );

        let [new, old] = reports.as_slice() else {
            panic!("expected both records, got {reports:?}");
        };
        assert_eq!(new.replaces, None);
        assert_eq!(new.order.quantity, dec!(0.5191));
        assert_eq!(old.order.quantity, dec!(0.0127));
    }

    #[test]
    fn a_pair_whose_old_record_does_not_convert_keeps_what_the_new_one_carries() {
        let carried = CarriedFills::default();
        carried.carry(8002, dec!(0.5));
        let updates = [
            leg("open", 8002, "0.0191", "0.0191", 1714100001000),
            leg("canceled", 8001, "0.0127", "0.0064", 1714100000000),
        ];
        let mut reports = Vec::new();
        assert!(order_updates_to_account_events(
            &updates,
            ExchangeId::HyperliquidPerp,
            &carried,
            |update| (update.order.oid == 8002).then(eth),
            |event| {
                reports.push(report_of(event));
                true
            },
        ));

        let [new] = reports.as_slice() else {
            panic!("expected the new record only, got {reports:?}");
        };
        assert_eq!(new.replaces, None);
        assert_eq!(new.order.quantity, dec!(0.5191));
    }

    #[test]
    fn a_listing_adds_what_a_replacement_carries() {
        let carried = CarriedFills::default();
        let rows = rows();
        let row = &rows[0];
        let plain = open_order_to_report(row, ExchangeId::HyperliquidPerp, eth()).unwrap();
        carried.carry(row.oid, dec!(0.5));

        let mut listing = OpenOrderListing::new(
            std::slice::from_ref(row),
            ExchangeId::HyperliquidPerp,
            &[eth()],
            &carried,
            |_| Some(eth()),
        );

        let [report] = listing.remove(&eth()).unwrap().orders.try_into().unwrap();
        assert_eq!(report.order.quantity, plain.order.quantity + dec!(0.5));
        assert_eq!(
            filled_of(&report),
            filled_of(&plain).map(|filled| filled + dec!(0.5))
        );
    }

    #[test]
    fn emitting_stops_at_the_first_event_refused() {
        let updates = [
            leg("open", 8002, "0.0191", "0.0191", 1714100001000),
            leg("open", 8003, "0.0191", "0.0191", 1714100002000),
        ];
        let mut sent = 0;
        assert!(!order_updates_to_account_events(
            &updates,
            ExchangeId::HyperliquidPerp,
            &CarriedFills::default(),
            |_| Some(eth()),
            |_| {
                sent += 1;
                false
            },
        ));
        assert_eq!(sent, 1);
        assert!(!order_updates_to_account_events(
            &updates[..1],
            ExchangeId::HyperliquidPerp,
            &CarriedFills::default(),
            |_| Some(eth()),
            |_| false,
        ));
    }

    #[test]
    fn an_order_update_names_the_order_by_the_id_it_was_placed_under() {
        let update = order_update("open", &format!(r#""{CLOID}""#), "0.005");
        let order = convert_one(&update).unwrap().order;

        assert_eq!(order.key.cid, ClientOrderId::new(CID));
        assert_eq!(order.quantity, dec!(0.0075));
        // The update carries no time in force, so it reports none rather than a guess.
        assert_eq!(order.time_in_force, TimeInForce::Unreported);
        // Nor a type, so neither its `Limit` nor its `limitPx`, which could as well be a market
        // trigger's worst fill price, is stated: only its quantity is.
        let report = convert_one(&update).unwrap();
        assert_eq!(report.reported, ReportedTerms::NONE.with_quantity(true));
        match order.state {
            OrderState::Active(crate::order::state::ActiveOrderState::Open(open)) => {
                assert_eq!(open.id, VenueOrderId::Assigned(OrderId::new("7001")));
                assert_eq!(open.filled_quantity, dec!(0.0025));
            }
            other => panic!("expected Open, got {other:?}"),
        }
    }

    #[test]
    fn an_order_update_without_a_cloid_is_named_by_its_oid() {
        let update = order_update("open", "null", "0.0075");
        let order = convert_one(&update).unwrap().order;
        assert_eq!(order.key.cid, ClientOrderId::new("7001"));
    }

    #[test]
    fn an_order_update_with_a_malformed_cloid_is_dropped() {
        let update = order_update("open", r#""0x1234""#, "0.0075");
        assert!(convert_one(&update).is_none());
    }

    #[test]
    fn a_cancellation_for_any_reason_ends_the_order() {
        let update = order_update("selfTradeCanceled", &format!(r#""{CLOID}""#), "0.005");
        let order = convert_one(&update).unwrap().order;
        match order.state {
            OrderState::Inactive(crate::order::state::InactiveOrderState::Cancelled(cancelled)) => {
                assert_eq!(cancelled.filled_quantity, Some(dec!(0.0025)));
            }
            other => panic!("expected Cancelled, got {other:?}"),
        }
    }

    /// A cancellation whose remaining size does not parse still ends the order, with its fill
    /// unknown rather than the update dropped.
    #[test]
    fn a_cancellation_with_an_unparseable_size_ends_the_order_with_its_fill_unknown() {
        let update = order_update("canceled", &format!(r#""{CLOID}""#), "not a number");
        let order = convert_one(&update).unwrap().order;
        match order.state {
            OrderState::Inactive(crate::order::state::InactiveOrderState::Cancelled(cancelled)) => {
                assert_eq!(cancelled.filled_quantity, None);
            }
            other => panic!("expected Cancelled, got {other:?}"),
        }
    }

    /// Hyperliquid marks an order `filled` when part of it filled and the rest was cancelled, as
    /// an `Ioc` that meets less than its size: `sz` is then the cancelled remainder. Seen on
    /// testnet: `origSz` 0.00033, `sz` 0.00022, of which 0.00011 filled.
    #[test]
    fn a_filled_record_with_a_remainder_is_cancelled_with_what_filled() {
        let update = order_update("filled", &format!(r#""{CLOID}""#), "0.005");
        let order = convert_one(&update).unwrap().order;
        assert_eq!(order.quantity, dec!(0.0075));
        match order.state {
            OrderState::Inactive(crate::order::state::InactiveOrderState::Cancelled(cancelled)) => {
                assert_eq!(cancelled.id, OrderId::new("7001"));
                assert_eq!(cancelled.filled_quantity, Some(dec!(0.0025)));
                // Hyperliquid's `filled` names no cause for the remainder.
                assert_eq!(cancelled.reason, None);
            }
            other => panic!("expected Cancelled, got {other:?}"),
        }
    }

    /// A whole fill's `filled` record has nothing left.
    #[test]
    fn a_filled_record_with_nothing_left_is_fully_filled() {
        for sz in ["0", "0.0"] {
            let update = order_update("filled", &format!(r#""{CLOID}""#), sz);
            let order = convert_one(&update).unwrap().order;
            match order.state {
                OrderState::Inactive(crate::order::state::InactiveOrderState::FullyFilled(
                    filled,
                )) => {
                    assert_eq!(filled.id, OrderId::new("7001"), "{sz}");
                    assert_eq!(filled.filled_quantity, dec!(0.0075), "{sz}");
                }
                other => panic!("{sz}: expected FullyFilled, got {other:?}"),
            }
        }
    }

    /// A `filled` record whose remainder does not parse cannot tell a whole fill from a partial
    /// one, so it ends the order with its fill unknown rather than guessed.
    #[test]
    fn a_filled_record_with_an_unparseable_size_ends_the_order_with_its_fill_unknown() {
        let update = order_update("filled", &format!(r#""{CLOID}""#), "not a number");
        let order = convert_one(&update).unwrap().order;
        match order.state {
            OrderState::Inactive(crate::order::state::InactiveOrderState::Cancelled(cancelled)) => {
                assert_eq!(cancelled.filled_quantity, None);
            }
            other => panic!("expected Cancelled, got {other:?}"),
        }
    }

    #[test]
    fn a_status_saying_funds_ran_short_ends_the_order_as_balance_insufficient() {
        for status in ["perpMarginRejected", "insufficientSpotBalanceRejected"] {
            let update = order_update(status, &format!(r#""{CLOID}""#), "0.0075");
            let order = convert_one(&update).unwrap().order;
            match order.state {
                OrderState::Inactive(crate::order::state::InactiveOrderState::OpenFailed(
                    OrderError::Rejected(ApiError::BalanceInsufficient(None, reason)),
                )) => assert_eq!(reason, status),
                other => panic!("{status}: expected BalanceInsufficient, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_rejection_ends_the_order_and_names_the_reason() {
        let update = order_update("tickRejected", &format!(r#""{CLOID}""#), "0.0075");
        let order = convert_one(&update).unwrap().order;
        match order.state {
            OrderState::Inactive(crate::order::state::InactiveOrderState::OpenFailed(
                OrderError::Rejected(ApiError::OrderRejected(reason)),
            )) => assert_eq!(reason, "tickRejected"),
            other => panic!("expected a rejection, got {other:?}"),
        }
    }

    /// A status naming a refusal of the order's terms against the market ends the order as the
    /// typed refusal a caller acts on, not as a plain rejection.
    #[test]
    fn a_status_refusing_the_terms_against_the_market_is_an_open_refusal() {
        for (status, refusal) in [
            ("badAloPxRejected", OpenRefusal::WouldTakeLiquidity),
            ("iocCancelRejected", OpenRefusal::ImmediateUnfilled),
            (
                "marketOrderNoLiquidityRejected",
                OpenRefusal::InsufficientLiquidity,
            ),
        ] {
            let update = order_update(status, &format!(r#""{CLOID}""#), "0.0075");
            let order = convert_one(&update).unwrap().order;
            match order.state {
                OrderState::Inactive(crate::order::state::InactiveOrderState::OpenFailed(
                    OrderError::Rejected(ApiError::OpenRefused(reason)),
                )) => assert_eq!(reason, refusal, "{status}"),
                other => panic!("{status}: expected an open refusal, got {other:?}"),
            }
        }
    }

    // ---- open orders --------------------------------------------------------------------------

    /// Rows without the order's terms, as `openOrders` returns them: `origSz` and `cloid`
    /// included, although the endpoint's documentation lists neither. Values are synthetic.
    const OPEN_ORDERS: &str = r#"[
        {"coin":"ETH","side":"B","limitPx":"1605.0","sz":"0.005","oid":7001,
         "timestamp":1714100000000,"origSz":"0.0075","cloid":"0x85b60bff64d549ec95af6268d7d1df63"},
        {"coin":"ETH","side":"A","limitPx":"1700.0","sz":"0.01","oid":7002,
         "timestamp":1714100000000,"origSz":"0.01"},
        {"coin":"BTC","side":"A","limitPx":"50000.0","sz":"0.001","oid":7003,
         "timestamp":1714100000000}
    ]"#;

    #[tokio::test]
    async fn open_orders_carry_the_cloid_and_original_size_the_sdk_type_drops() {
        let (_server, client) = serve(OPEN_ORDERS.to_string()).await;

        let rows = open_orders(&client, ethers::types::H160::zero())
            .await
            .unwrap();

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].cloid.as_deref(), Some(CLOID));
        assert_eq!(rows[0].orig_sz.as_deref(), Some("0.0075"));
        assert_eq!(rows[1].cloid, None);
        assert_eq!(rows[2].orig_sz, None);
        assert_eq!(rows[0].terms, OrderTerms::UNREPORTED);
    }

    /// `frontendOpenOrders` rows of the shape seen on testnet, with synthetic values: a post-only
    /// limit; a stop limit not yet triggered, which carries no time in force; and a stop limit
    /// that has triggered, listed without its trigger price and with the time in force of the
    /// limit order it placed.
    const FRONTEND_OPEN_ORDERS: &str = r#"[
        {"children":[],"cloid":"0x85b60bff64d549ec95af6268d7d1df63","coin":"ETH",
         "isPositionTpsl":false,"isTrigger":false,"limitPx":"1586.5","oid":7001,
         "orderType":"Limit","origSz":"0.0075","reduceOnly":false,"side":"B","sz":"0.0075",
         "tif":"Alo","timestamp":1714100000000,"triggerCondition":"N/A","triggerPx":"0.0"},
        {"children":[],"cloid":null,"coin":"ETH","isPositionTpsl":false,"isTrigger":true,
         "limitPx":"2115.3","oid":7002,"orderType":"Stop Limit","origSz":"0.0075",
         "reduceOnly":false,"side":"B","sz":"0.0075","tif":null,"timestamp":1714100000000,
         "triggerCondition":"Price above 2077.5","triggerPx":"2077.5"},
        {"children":[],"cloid":null,"coin":"ETH","isPositionTpsl":false,"isTrigger":false,
         "limitPx":"1350.2","oid":7003,"orderType":"Stop Limit","origSz":"0.0075",
         "reduceOnly":false,"side":"B","sz":"0.0075","tif":"Gtc","timestamp":1714100000000,
         "triggerCondition":"Triggered","triggerPx":"0.0"}
    ]"#;

    #[tokio::test]
    async fn open_orders_are_listed_with_their_terms_by_frontend_open_orders() {
        let (server, client) = serve(FRONTEND_OPEN_ORDERS.to_string()).await;

        let rows = open_orders(&client, ethers::types::H160::zero())
            .await
            .unwrap();

        let requests = server.received_requests().await.unwrap();
        let body = String::from_utf8(requests[0].body.clone()).unwrap();
        assert!(body.contains(r#""type":"frontendOpenOrders""#), "{body}");

        let post_only = open_order_to_order(&rows[0], ExchangeId::HyperliquidPerp, eth()).unwrap();
        assert_eq!(post_only.kind, OrderKind::Limit);
        assert_eq!(post_only.price, Some(dec!(1586.5)));
        assert_eq!(
            post_only.time_in_force,
            TimeInForce::GoodUntilCancelled { post_only: true }
        );

        let stop = open_order_to_order(&rows[1], ExchangeId::HyperliquidPerp, eth()).unwrap();
        assert_eq!(
            stop.kind,
            OrderKind::StopLimit {
                trigger_price: dec!(2077.5)
            }
        );
        assert_eq!(stop.price, Some(dec!(2115.3)));
        assert_eq!(stop.time_in_force, TimeInForce::Unreported);
        assert_eq!(stop.key.cid, ClientOrderId::new("7002"));

        let triggered = open_order_to_order(&rows[2], ExchangeId::HyperliquidPerp, eth()).unwrap();
        assert_eq!(triggered.kind, OrderKind::Limit);
        assert_eq!(triggered.price, Some(dec!(1350.2)));
        assert_eq!(
            triggered.time_in_force,
            TimeInForce::GoodUntilCancelled { post_only: false }
        );
    }

    /// An `orderStatus` record, which carries the order's terms, states them: here all but the
    /// time in force a trigger order waiting for its trigger is sent without.
    #[test]
    fn an_order_record_with_its_terms_states_them() {
        let update = order_update("open", "null", "0.0075");
        let report = order_update_to_order(
            &update,
            &terms(Some("Stop Limit"), None, "2077.5"),
            ExchangeId::HyperliquidPerp,
            eth(),
        )
        .unwrap();

        assert_eq!(
            report.order.kind,
            OrderKind::StopLimit {
                trigger_price: dec!(2077.5)
            }
        );
        assert_eq!(
            report.reported,
            ReportedTerms::ALL.with_time_in_force(false)
        );
    }

    /// A listing row states every term it carries, and none it stands in for: the time in force
    /// of a trigger order waiting for its trigger, and the kind of a triggered one.
    #[test]
    fn a_listed_order_states_the_terms_its_row_carries() {
        let rows: Vec<OpenOrder> = serde_json::from_str(FRONTEND_OPEN_ORDERS).unwrap();
        let reported = |row: &OpenOrder| {
            let report = open_order_to_report(row, ExchangeId::HyperliquidPerp, eth()).unwrap();
            assert!(matches!(
                report.order.state,
                OrderState::Active(crate::order::state::ActiveOrderState::Open(_))
            ));
            report.reported
        };

        assert_eq!(reported(&rows[0]), ReportedTerms::ALL);
        assert_eq!(
            reported(&rows[1]),
            ReportedTerms::ALL.with_time_in_force(false)
        );
        // Triggered into a limit order: its trigger kind is gone, its limit price is stated.
        assert_eq!(reported(&rows[2]), ReportedTerms::ALL.with_kind(false));

        // A row without `origSz` lists its remaining quantity in its place.
        let mut no_orig_sz = rows[0].clone();
        no_orig_sz.orig_sz = None;
        assert_eq!(
            reported(&no_orig_sz),
            ReportedTerms::ALL.with_quantity(false)
        );
    }

    fn terms(order_type: Option<&str>, tif: Option<&str>, trigger_px: &str) -> OrderTerms {
        OrderTerms {
            order_type: order_type.map(str::to_owned),
            trigger_condition: None,
            tif: tif.map(str::to_owned),
            trigger_px: Some(trigger_px.to_owned()),
        }
    }

    /// Once triggered, an order is listed with its type but without its trigger price, as the
    /// limit order it placed: read as that order.
    #[test]
    fn a_triggered_order_is_read_as_the_limit_order_it_placed() {
        for order_type in [
            "Stop Market",
            "Stop Limit",
            "Take Profit Market",
            "Take Profit Limit",
        ] {
            let triggered = OrderTerms {
                trigger_condition: Some("Triggered".to_owned()),
                ..terms(Some(order_type), Some("Gtc"), "0.0")
            };
            let read = triggered.read(dec!(1605)).unwrap();
            assert_eq!(read.kind, OrderKind::Limit, "{order_type}");
            assert!(!read.kind_reported, "{order_type}");
            // It is a limit order now, so its `limitPx` is a limit price.
            assert!(read.price_reported, "{order_type}");
            assert_eq!(read.price, Some(dec!(1605)), "{order_type}");
            assert_eq!(
                read.time_in_force,
                TimeInForce::GoodUntilCancelled { post_only: false },
                "{order_type}"
            );
        }

        // Waiting for its trigger, it is a trigger order.
        let waiting = OrderTerms {
            trigger_condition: Some("Price above 2077.5".to_owned()),
            ..terms(Some("Stop Limit"), None, "2077.5")
        };
        assert_eq!(
            waiting.read(dec!(1605)).unwrap().kind,
            OrderKind::StopLimit {
                trigger_price: dec!(2077.5)
            }
        );
    }

    #[test]
    fn each_order_type_is_read_as_its_kind_with_its_trigger() {
        let trigger_price = dec!(2077.5);
        for (order_type, kind, has_limit_price) in [
            ("Limit", OrderKind::Limit, true),
            ("Stop Market", OrderKind::Stop { trigger_price }, false),
            ("Stop Limit", OrderKind::StopLimit { trigger_price }, true),
            (
                "Take Profit Market",
                OrderKind::TakeProfit { trigger_price },
                false,
            ),
            (
                "Take Profit Limit",
                OrderKind::TakeProfitLimit { trigger_price },
                true,
            ),
        ] {
            let read = terms(Some(order_type), None, "2077.5")
                .read(dec!(2172))
                .unwrap();
            assert_eq!(read.kind, kind, "{order_type}");
            assert!(read.kind_reported, "{order_type}");
            assert!(read.price_reported, "{order_type}");
            // A market trigger's limitPx is its slippage bound, not a limit price.
            assert_eq!(
                read.price,
                has_limit_price.then_some(dec!(2172)),
                "{order_type}"
            );
        }
    }

    #[test]
    fn an_order_without_a_known_type_is_read_as_a_limit_order() {
        for order_type in [None, Some("Scale")] {
            let read = terms(order_type, None, "0.0").read(dec!(1605)).unwrap();
            assert_eq!(read.kind, OrderKind::Limit, "{order_type:?}");
            assert!(!read.kind_reported, "{order_type:?}");
            assert!(!read.price_reported, "{order_type:?}");
            assert_eq!(read.price, Some(dec!(1605)), "{order_type:?}");
        }
    }

    #[test]
    fn a_trigger_order_without_a_positive_trigger_price_does_not_convert() {
        for trigger_px in ["0.0", "-1", "abc"] {
            assert_eq!(
                terms(Some("Stop Limit"), None, trigger_px).read(dec!(1605)),
                None,
                "{trigger_px}"
            );
        }
        let missing = OrderTerms {
            order_type: Some("Take Profit Market".to_owned()),
            ..OrderTerms::UNREPORTED
        };
        assert_eq!(missing.read(dec!(1605)), None);
    }

    #[test]
    fn each_time_in_force_is_read_and_any_other_is_unreported() {
        for (tif, expected) in [
            (
                Some("Gtc"),
                TimeInForce::GoodUntilCancelled { post_only: false },
            ),
            (
                Some("Alo"),
                TimeInForce::GoodUntilCancelled { post_only: true },
            ),
            (Some("Ioc"), TimeInForce::ImmediateOrCancel),
            // A trigger order not yet triggered.
            (None, TimeInForce::Unreported),
            (Some("FrontendMarket"), TimeInForce::Unreported),
        ] {
            let read = terms(Some("Limit"), tif, "0.0").read(dec!(1605)).unwrap();
            assert_eq!(read.time_in_force, expected, "{tif:?}");
        }
    }

    fn rows() -> Vec<OpenOrder> {
        serde_json::from_str(OPEN_ORDERS).unwrap()
    }

    fn perp(coin: &str) -> Option<InstrumentNameExchange> {
        Some(InstrumentNameExchange::from(format!("{coin}-USDC-PERP")))
    }

    #[test]
    fn an_open_order_is_listed_under_its_client_id_with_its_fill_so_far() {
        let order = open_order_to_order(&rows()[0], ExchangeId::HyperliquidPerp, eth()).unwrap();

        assert_eq!(order.key.cid, ClientOrderId::new(CID));
        assert_eq!(order.quantity, dec!(0.0075));
        assert_eq!(order.state.filled_quantity, dec!(0.0025));
        assert_eq!(order.state.id, VenueOrderId::Assigned(OrderId::new("7001")));
        // A row without the order's terms reports no time in force rather than a guess.
        assert_eq!(order.time_in_force, TimeInForce::Unreported);
    }

    #[test]
    fn an_open_order_without_its_original_size_is_its_remainder_with_nothing_filled() {
        let row = &rows()[2];
        let btc = InstrumentNameExchange::from("BTC-USDC-PERP");
        let order = open_order_to_order(row, ExchangeId::HyperliquidPerp, btc).unwrap();

        assert_eq!(order.key.cid, ClientOrderId::new("7003"));
        assert_eq!(order.quantity, dec!(0.001));
        assert_eq!(order.state.filled_quantity, Decimal::ZERO);
    }

    #[test]
    fn every_requested_instrument_is_listed_complete_even_with_nothing_open() {
        let sol = InstrumentNameExchange::from("SOL-USDC-PERP");
        let mut listing = OpenOrderListing::new(
            &rows(),
            ExchangeId::HyperliquidPerp,
            &[eth(), sol.clone()],
            &CarriedFills::default(),
            perp,
        );

        let eth_entry = listing.remove(&eth()).unwrap();
        assert!(eth_entry.orders_complete);
        assert_eq!(eth_entry.orders.len(), 2);
        // `openOrders` rows carry no type or time in force, so only the quantity is stated.
        assert_eq!(
            eth_entry.orders[0].reported,
            ReportedTerms::NONE.with_quantity(true)
        );

        // Nothing open: the entry is what lets an order that ended offline be seen to be gone.
        let sol_entry = listing.remove(&sol).unwrap();
        assert!(sol_entry.orders_complete);
        assert!(sol_entry.orders.is_empty());

        // BTC was not requested.
        assert_eq!(listing.into_snapshots().count(), 0);
    }

    #[test]
    fn a_repeated_requested_instrument_is_listed_once() {
        let listing = OpenOrderListing::new(
            &rows(),
            ExchangeId::HyperliquidPerp,
            &[eth(), eth()],
            &CarriedFills::default(),
            perp,
        );
        let entries: Vec<_> = listing
            .into_snapshots()
            .map(|entry| (entry.instrument, entry.orders.len()))
            .collect();
        assert_eq!(entries, [(eth(), 2)]);
    }

    #[test]
    fn an_unfiltered_listing_covers_every_instrument_with_open_orders() {
        let listing = OpenOrderListing::new(
            &rows(),
            ExchangeId::HyperliquidPerp,
            &[],
            &CarriedFills::default(),
            perp,
        );
        let mut instruments = listing
            .into_snapshots()
            .map(|entry| entry.instrument.to_string())
            .collect::<Vec<_>>();
        instruments.sort();
        assert_eq!(instruments, ["BTC-USDC-PERP", "ETH-USDC-PERP"]);
    }

    #[test]
    fn an_order_that_does_not_convert_leaves_only_its_instrument_incomplete() {
        let mut rows = rows();
        rows[1].side = "?".to_string();
        let btc = InstrumentNameExchange::from("BTC-USDC-PERP");
        let mut listing = OpenOrderListing::new(
            &rows,
            ExchangeId::HyperliquidPerp,
            &[eth(), btc.clone()],
            &CarriedFills::default(),
            perp,
        );

        let eth_entry = listing.remove(&eth()).unwrap();
        assert!(!eth_entry.orders_complete);
        assert_eq!(eth_entry.orders.len(), 1);
        assert!(listing.remove(&btc).unwrap().orders_complete);
    }

    #[test]
    fn an_order_with_a_malformed_cloid_leaves_its_instrument_incomplete() {
        let mut rows = rows();
        rows[0].cloid = Some("0x1234".to_string());
        let mut listing = OpenOrderListing::new(
            &rows,
            ExchangeId::HyperliquidPerp,
            &[eth()],
            &CarriedFills::default(),
            perp,
        );

        let eth_entry = listing.remove(&eth()).unwrap();
        assert!(!eth_entry.orders_complete);
        assert_eq!(eth_entry.orders.len(), 1);
    }

    #[test]
    fn coins_the_client_does_not_trade_are_left_out() {
        let pairs = super::super::spot_coins::test_spot_pairs();
        let listing = OpenOrderListing::new(
            &rows(),
            ExchangeId::HyperliquidSpot,
            &[],
            &CarriedFills::default(),
            |coin| pairs.get(coin).map(spot_pair_to_instrument),
        );
        assert_eq!(listing.into_snapshots().count(), 0);
    }
}
