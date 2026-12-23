//! Binance's per-symbol order rules: read from `exchangeInfo`, held per symbol and refreshed.
//!
//! Both clients check an order against the symbol's [`OrderRules`] before sending it (see
//! [`PreSendRules`]), and the spot client checks an amend: its symbol must allow amends
//! (`amendAllowed`, [`OrderRules::amend`]), and the order as amended must pass the same rules.
//!
//! The rules come from the **spot** `exchangeInfo`, which is public. Binance margin has no rules
//! endpoint of its own, and a margin order obeys its pair's spot filters.
//!
//! # Loading
//!
//! Rules load lazily, one symbol at a time, on the first order for the symbol: a client needs no
//! symbol list up front. [`RulesCache`] decides when:
//! - **Up to an hour old:** used as they are.
//! - **An hour to 24 hours old:** used as they are too, while one refresh runs off the order's
//!   path. An order never waits for it, and the refresh waits out the weight pool's pause near the
//!   limit, which keeps that weight for orders. An order can therefore be checked against rules
//!   the venue has since changed, until the refresh lands. A failed refresh is tried again no
//!   sooner than 30 seconds later.
//! - **None held, or older than 24 hours:** the order waits for a load, up to
//!   [`RULES_LOAD_WAIT`]. The load does not wait out that pause, since an order waits for it.
//!   Orders that arrive meanwhile share it, and other symbols' orders do not wait for it. Each
//!   such load costs 20 of the weight the pause keeps for orders, so first orders on many symbols
//!   in one minute can use it up; the clients' `load_rules` reads them all ahead in one request.
//!
//! A symbol with no rules, because the venue lists none, the load failed or it took too long, is
//! sent unchecked with a warning, and the venue decides. After a failed or overlong load, orders on
//! the symbol are sent unchecked for 30 seconds without waiting for another, so an outage costs one
//! request per window, not one per order. An overlong load carries on, and its rules are used once
//! it answers.
//!
//! # What is read
//!
//! `PRICE_FILTER`, `LOT_SIZE`, `MARKET_LOT_SIZE`, `NOTIONAL` (or the older `MIN_NOTIONAL`),
//! `TRAILING_DELTA`, `MAX_NUM_ORDER_AMENDS` and `PERCENT_PRICE_BY_SIDE` (or the older
//! `PERCENT_PRICE`), and the symbol's `amendAllowed`. Each part is optional and a zero means off,
//! as the venue means it.
//! - `NOTIONAL`'s `applyMinToMarket` and `applyMaxToMarket` (`MIN_NOTIONAL`'s `applyToMarket`)
//!   say which of its limits also hold for a market order: those fill
//!   [`OrderRules::market_notional`], which the check does not apply. Binance measures a market
//!   order's notional at the symbol's reference price (`GET /api/v3/referencePrice`) when it has
//!   one, else at the average price over the filter's `avgPriceMins` (`GET /api/v3/avgPrice`).
//! - `TRAILING_DELTA`'s above range holds for a trailing `STOP_LOSS` or `STOP_LOSS_LIMIT` buy,
//!   its below range for a sell: [`OrderRules::trailing_offset_above`] and
//!   [`OrderRules::trailing_offset_below`].
//! - `amendAllowed: false` makes [`OrderRules::amend`] [`AmendRule::Refused`]; otherwise
//!   `MAX_NUM_ORDER_AMENDS` makes it [`AmendRule::AtMost`] that many. The spot client refuses an
//!   amend on a symbol that takes none without sending it, and leaves the limit to Binance, which
//!   counts each order's amends itself. A simulated venue given these rules enforces both. Binance
//!   margin has no amend, so for a margin client the rule only describes the spot listing.
//!
//! - `PERCENT_PRICE_BY_SIDE`'s bid multipliers bound a buy's prices and its ask multipliers a
//!   sell's, around the symbol's reference price: the entry band of
//!   [`OrderRules::reference_band`]. Its reference is the trade mean over the filter's
//!   `avgPriceMins`, standing in for Binance's average price; the spot client's
//!   `load_rules_with_reference_bands` replaces it with the symbol's own reference calculation,
//!   and adds the execution range ([`fetch_reference_bands`]). Neither client checks the band
//!   before sending an order, having no reference price; a simulated venue given these rules
//!   enforces it.
//!
//! The filters that depend on account state (`MAX_NUM_ORDERS`, `MAX_POSITION`, ...) are not read,
//! so the venue still enforces them.

use super::shared::{
    RateLimitTracker, RequestKind, classify_rest_query_error, rest_call_with_retry,
};
use crate::{
    error::{AmendRefusal, OrderError, UnindexedClientError},
    order::{OrderKind, request::ReduceOnly},
    rules::{
        AmendRule, InstrumentSpecError, Multipliers, OrderRules, PreSendRules, ReferenceBand,
        ReferenceSource, SideMultipliers, ValueRule,
    },
};
use binance_sdk::{
    errors::ConnectorError,
    spot::rest_api::{
        ExchangeInfoParams, ExchangeInfoResponseSymbolsInner, ExecutionRulesParams,
        ExecutionRulesResponseSymbolRulesInnerRulesInner, MyFiltersResponseSymbolFiltersInner,
        ReferencePriceCalculationParams, RestApi,
    },
};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side,
    instrument::{
        name::InstrumentNameExchange,
        spec::{InstrumentSpec, OrderQuantityUnits},
    },
};
use smol_str::SmolStr;
use std::{
    collections::HashMap, future::Future, num::NonZeroU32, str::FromStr, sync::Arc, time::Duration,
};
use tokio::time::Instant;
use tracing::warn;

/// How old a symbol's rules are before they are loaded again.
const RULES_TTL: Duration = Duration::from_secs(60 * 60);

/// How old a symbol's rules may be before a failed reload stops them being used.
const RULES_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// How long an order waits for its symbol's rules when none are usable, before it is sent
/// unchecked. Counted by [`OrderRequestBudget::rules_load`](super::OrderRequestBudget::rules_load).
pub(crate) const RULES_LOAD_WAIT: Duration = Duration::from_secs(5);

/// How long to leave a symbol alone after a failed load, so that every order during an outage does
/// not send a request of its own.
const RELOAD_BACKOFF: Duration = Duration::from_secs(30);

/// What is held for one symbol.
#[derive(Debug, Default)]
struct Entry {
    /// The last successful load, until it is older than the max age.
    loaded: Option<Loaded>,
    /// Set after a failed load: no new attempt before it.
    retry_at: Option<Instant>,
    /// Held across a load that orders wait for, so that the symbol has one at a time.
    load: Arc<tokio::sync::Mutex<()>>,
    /// Held across a refresh, so that the symbol has one at a time. Apart from `load`, since a
    /// refresh waits out the pause near the weight limit and an order's load must not wait for it.
    refresh: Arc<tokio::sync::Mutex<()>>,
}

/// A symbol's rules as loaded.
#[derive(Debug, Clone, Copy)]
struct Loaded {
    /// `None` when the venue lists no rules for the symbol.
    rules: Option<OrderRules>,
    at: Instant,
}

/// What an order does about its symbol's rules. The rules are `None` to send it unchecked.
enum Held {
    /// Use these, and load nothing.
    Use(Option<OrderRules>),
    /// Use these, and refresh them under the refresh gate.
    Stale(Option<OrderRules>, Arc<tokio::sync::Mutex<()>>),
    /// Wait for a load under the load gate.
    Missing(Arc<tokio::sync::Mutex<()>>),
}

/// The rules of the symbols a client has traded, and the policy for loading them.
#[derive(Debug)]
pub(crate) struct RulesCache {
    mode: PreSendRules,
    entries: Mutex<HashMap<SmolStr, Entry>>,
}

impl RulesCache {
    pub(crate) fn new(mode: PreSendRules) -> Self {
        Self {
            mode,
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// The rules to check an order for `symbol` against, or `None` to send it unchecked. See the
    /// module docs for when they are loaded, and when the order waits for that.
    ///
    /// `load` builds the request, of the kind it is given, which is sent only when one is needed. It
    /// answers with the symbol's rules (`None` if the venue lists none) or why it failed. It runs
    /// on a task of its own, so it outlives an order that stops waiting for it.
    pub(crate) async fn rules<F, Fut>(self: &Arc<Self>, symbol: &str, load: F) -> Option<OrderRules>
    where
        F: FnOnce(RequestKind) -> Fut,
        Fut: Future<Output = Result<Option<OrderRules>, String>> + Send + 'static,
    {
        if self.mode == PreSendRules::Off {
            return None;
        }
        match self.held(symbol) {
            Held::Use(rules) => rules,
            Held::Stale(rules, gate) => {
                // A gate already held is a refresh under way. One that ended since `held` looked
                // has left nothing to refresh.
                if let Ok(refreshing) = gate.try_lock_owned()
                    && matches!(self.held(symbol), Held::Stale(..))
                {
                    let cache = Arc::clone(self);
                    let symbol = SmolStr::new(symbol);
                    let load = load(RequestKind::Query);
                    tokio::spawn(async move {
                        let _refreshing = refreshing;
                        // On a task of its own, so that a panic is recorded as a failure.
                        let answer = tokio::spawn(load)
                            .await
                            .unwrap_or_else(|error| Err(load_stopped(&error)));
                        cache.answered(&symbol, answer);
                    });
                }
                rules
            }
            Held::Missing(gate) => {
                let loading = {
                    let cache = Arc::clone(self);
                    let symbol = SmolStr::new(symbol);
                    let load = load(RequestKind::Essential);
                    tokio::spawn(async move {
                        let _loading = gate.lock_owned().await;
                        // Another order may have loaded them while this one waited for the gate.
                        match cache.held(&symbol) {
                            Held::Use(rules) | Held::Stale(rules, _) => rules,
                            Held::Missing(_) => cache.answered(&symbol, load.await),
                        }
                    })
                };
                match tokio::time::timeout(RULES_LOAD_WAIT, loading).await {
                    Ok(Ok(rules)) => rules,
                    Ok(Err(error)) => self.failed(symbol, &load_stopped(&error)),
                    // An order that gives up on a load after another has adds no failure of its own.
                    Err(_) => match self.held(symbol) {
                        Held::Use(rules) | Held::Stale(rules, _) => rules,
                        Held::Missing(_) => {
                            self.failed(symbol, &format!("no answer within {RULES_LOAD_WAIT:?}"))
                        }
                    },
                }
            }
        }
    }

    /// Hold the rules of `listed` as just loaded, for symbols loaded together.
    pub(crate) fn store(&self, listed: &HashMap<SmolStr, OrderRules>) {
        for (symbol, rules) in listed {
            self.loaded(symbol, Some(*rules));
        }
    }

    /// What an order on `symbol` does now.
    fn held(&self, symbol: &str) -> Held {
        let mut entries = self.entries.lock();
        let Some(entry) = entries.get(symbol) else {
            let entry = entries.entry(SmolStr::new(symbol)).or_default();
            return Held::Missing(Arc::clone(&entry.load));
        };
        let now = Instant::now();
        let backing_off = entry.retry_at.is_some_and(|retry_at| now < retry_at);
        match entry.loaded {
            Some(loaded) if loaded.age(now) < RULES_MAX_AGE => {
                if loaded.age(now) < RULES_TTL || backing_off {
                    Held::Use(loaded.rules)
                } else {
                    Held::Stale(loaded.rules, Arc::clone(&entry.refresh))
                }
            }
            _ if backing_off => Held::Use(None),
            _ => Held::Missing(Arc::clone(&entry.load)),
        }
    }

    /// Record a load's answer for `symbol`. Returns the rules to use.
    fn answered(
        &self,
        symbol: &str,
        answer: Result<Option<OrderRules>, String>,
    ) -> Option<OrderRules> {
        match answer {
            Ok(rules) => {
                if rules.is_none() {
                    warn!(%symbol, "Binance lists no order rules for the symbol: orders are sent unchecked");
                }
                self.loaded(symbol, rules);
                rules
            }
            Err(error) => self.failed(symbol, &error),
        }
    }

    /// Hold `rules` as just loaded for `symbol`.
    fn loaded(&self, symbol: &str, rules: Option<OrderRules>) {
        let mut entries = self.entries.lock();
        let entry = entries.entry(SmolStr::new(symbol)).or_default();
        entry.loaded = Some(Loaded {
            rules,
            at: Instant::now(),
        });
        entry.retry_at = None;
    }

    /// After a failed load: the held rules while they are within the max age, else none. Either
    /// way the symbol is left alone for [`RELOAD_BACKOFF`], so a first load that fails, or rules
    /// gone over-age, do not send a request for every order.
    fn failed(&self, symbol: &str, error: &str) -> Option<OrderRules> {
        let rules = {
            let mut entries = self.entries.lock();
            let now = Instant::now();
            let entry = entries.entry(SmolStr::new(symbol)).or_default();
            entry.loaded = entry
                .loaded
                .filter(|loaded| loaded.age(now) < RULES_MAX_AGE);
            entry.retry_at = Some(now + RELOAD_BACKOFF);
            entry.loaded.and_then(|loaded| loaded.rules)
        };
        if rules.is_some() {
            warn!(%symbol, %error, "Binance order rules failed to reload: keeping the old ones");
        } else {
            warn!(%symbol, %error, "Binance order rules unavailable: orders are sent unchecked");
        }
        rules
    }
}

/// Why a load that did not run to its end failed.
fn load_stopped(error: &tokio::task::JoinError) -> String {
    format!("the load stopped: {error}")
}

impl Loaded {
    fn age(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.at)
    }
}

/// A client's rules: what it holds, and the spot REST connection it loads more with.
pub(crate) struct RulesLoader {
    cache: Arc<RulesCache>,
    rest: Arc<RestApi>,
    rate_limiter: Arc<RateLimitTracker>,
}

impl RulesLoader {
    /// Rules loaded over `rest`, whose requests count against `rate_limiter`.
    pub(crate) fn new(
        mode: PreSendRules,
        rest: Arc<RestApi>,
        rate_limiter: Arc<RateLimitTracker>,
    ) -> Self {
        Self {
            cache: Arc::new(RulesCache::new(mode)),
            rest,
            rate_limiter,
        }
    }

    /// Check an order on `symbol` against its rules, loading them if need be.
    ///
    /// Passes when the rules are off or unavailable: see the module docs.
    pub(crate) async fn check<AssetKey, InstrumentKey>(
        &self,
        symbol: &str,
        side: Side,
        kind: OrderKind,
        price: Option<Decimal>,
        quantity: Decimal,
    ) -> Result<(), OrderError<AssetKey, InstrumentKey>> {
        match self.symbol_rules(symbol).await {
            // Binance spot and margin orders carry no reduce-only flag: their notional filters
            // hold every order.
            Some(rules) => rules.check(side, kind, price, quantity, ReduceOnly::No),
            None => Ok(()),
        }
    }

    /// Check a keep-priority amend on `symbol`, loading its rules if need be: refused with
    /// [`AmendRefusal::Venue`] when the symbol takes no amend, else the order as amended (its
    /// `side`, `kind` and `price`, and its new total `quantity`) is checked as
    /// [`check`](Self::check) checks an order, since Binance holds an amend's new quantity to
    /// the same lot and notional filters.
    ///
    /// Passes when the rules are off or unavailable, as `check` does.
    pub(crate) async fn check_amend<AssetKey, InstrumentKey>(
        &self,
        symbol: &str,
        side: Side,
        kind: OrderKind,
        price: Option<Decimal>,
        quantity: Decimal,
    ) -> Result<(), OrderError<AssetKey, InstrumentKey>> {
        match self.symbol_rules(symbol).await {
            Some(rules) if rules.amend == AmendRule::Refused => Err(OrderError::AmendRefused(
                AmendRefusal::Venue(format!("Binance does not allow amends on {symbol}")),
            )),
            // Binance spot and margin orders carry no reduce-only flag: their notional filters
            // hold every order.
            Some(rules) => rules.check(side, kind, price, quantity, ReduceOnly::No),
            None => Ok(()),
        }
    }

    /// The rules to check a request on `symbol` against, loading them if need be, or `None` to
    /// send it unchecked.
    async fn symbol_rules(&self, symbol: &str) -> Option<OrderRules> {
        self.cache
            .rules(symbol, |kind| {
                let rest = Arc::clone(&self.rest);
                let rate_limiter = Arc::clone(&self.rate_limiter);
                let wanted = [symbol.to_owned()];
                async move {
                    let mut loaded = fetch_symbols(&rest, &rate_limiter, kind, &wanted)
                        .await
                        .map_err(|error| error.to_string())?;
                    Ok(loaded.remove(wanted[0].as_str()))
                }
            })
            .await
    }

    /// Load the rules of `instruments` now and hold them, as `load_rules` on the clients.
    pub(crate) async fn load(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<HashMap<InstrumentNameExchange, OrderRules>, UnindexedClientError> {
        Ok(self
            .load_listed(instruments)
            .await?
            .into_iter()
            .map(|(symbol, rules)| (InstrumentNameExchange::new(symbol), rules))
            .collect())
    }

    /// Load the rules of `instruments` now, hold them, and return each as an [`InstrumentSpec`]
    /// counted in [`OrderQuantityUnits::Base`], as `load_specs` on the clients.
    pub(crate) async fn load_specs<AssetKey>(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> LoadedSpecs<AssetKey> {
        Ok(self
            .load_listed(instruments)
            .await?
            .into_iter()
            .map(|(symbol, rules)| {
                (
                    InstrumentNameExchange::new(symbol),
                    rules.instrument_spec(OrderQuantityUnits::Base),
                )
            })
            .collect())
    }

    /// Load the rules of `instruments` now and hold them, as [`load`](Self::load) does, with
    /// each one's [`ReferenceBand`] completed by [`fetch_reference_bands`], as
    /// `load_rules_with_reference_bands` on the spot client.
    pub(crate) async fn load_with_reference_bands(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<HashMap<InstrumentNameExchange, OrderRules>, UnindexedClientError> {
        let mut loaded = self.load_listed(instruments).await?;
        fetch_reference_bands(&self.rest, &self.rate_limiter, &mut loaded)
            .await
            .map_err(|error| classify_rest_query_error(&error, None))?;
        // `load_listed` held the rules already; checking an order before sending it reads no
        // band, so the completed bands need not be held.
        Ok(loaded
            .into_iter()
            .map(|(symbol, rules)| (InstrumentNameExchange::new(symbol), rules))
            .collect())
    }

    /// Read `instruments` from `exchangeInfo` and hold their rules. Asks for nothing when
    /// `instruments` is empty.
    async fn load_listed(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<HashMap<SmolStr, OrderRules>, UnindexedClientError> {
        if instruments.is_empty() {
            return Ok(HashMap::new());
        }
        let symbols: Vec<String> = instruments
            .iter()
            .map(|instrument| instrument.name().to_string())
            .collect();
        let loaded = fetch_symbols(&self.rest, &self.rate_limiter, RequestKind::Query, &symbols)
            .await
            .map_err(|error| classify_rest_query_error(&error, None))?;
        self.cache.store(&loaded);
        Ok(loaded)
    }
}

/// Completes the [`ReferenceBand`] of each symbol in `rules`, whose entry band `exchangeInfo`
/// gave: its execution range from `GET /api/v3/executionRules` (one request, weight 2 a symbol up
/// to 40) and where its reference comes from, from `GET /api/v3/referencePrice/calculation` (one
/// request a symbol, weight 2 each), with the rate-limit retry the clients' other requests have.
///
/// - `ARITHMETIC_MEAN` makes the reference the plain mean of the trade prices over
///   `bucketCount × bucketWidthMs`, as [`ReferenceSource::TradeMean`].
/// - `EXTERNAL` makes it only what the venue reports ([`ReferenceSource::Reported`]): a price set
///   outside the matching engine, such as an index, which no trade replay can work out.
/// - No calculation (`-2043`) leaves the average-price reference `exchangeInfo` gave, and no
///   execution range, which Binance does not enforce without a reference price.
///
/// A `PRICE_RANGE` multiplier that is missing, unparseable or not positive leaves that end open,
/// as Binance leaves it unenforced.
pub(crate) async fn fetch_reference_bands(
    rest: &Arc<RestApi>,
    rate_limiter: &RateLimitTracker,
    rules: &mut HashMap<SmolStr, OrderRules>,
) -> anyhow::Result<()> {
    if rules.is_empty() {
        return Ok(());
    }
    let symbols: Vec<String> = rules.keys().map(|symbol| symbol.to_string()).collect();
    let response = rest_call_with_retry(rest, rate_limiter, RequestKind::Query, |rest| {
        let symbols = symbols.clone();
        Box::pin(async move {
            let params = ExecutionRulesParams::builder().symbols(symbols).build()?;
            rest.execution_rules(params).await
        })
    })
    .await?;
    let listed = response.data().await?;
    for listed_symbol in listed.symbol_rules.unwrap_or_default() {
        let Some(order_rules) = listed_symbol
            .symbol
            .as_deref()
            .and_then(|symbol| rules.get_mut(symbol))
        else {
            continue;
        };
        for rule in listed_symbol.rules.iter().flatten() {
            if rule.rule_type.as_deref() == Some("PRICE_RANGE") {
                order_rules.reference_band.execution = parse_price_range(rule);
            }
        }
    }

    for (symbol, order_rules) in rules.iter_mut() {
        let calculation = rest_call_with_retry(rest, rate_limiter, RequestKind::Query, |rest| {
            let symbol = symbol.to_string();
            Box::pin(async move {
                let params = ReferencePriceCalculationParams::builder(symbol).build()?;
                rest.reference_price_calculation(params).await
            })
        })
        .await;
        let band = &mut order_rules.reference_band;
        match calculation {
            Ok(response) => {
                let calculation = response.data().await?;
                band.reference = match calculation.calculation_type.as_deref() {
                    Some("ARITHMETIC_MEAN") => trade_mean_over_buckets(
                        calculation.bucket_count,
                        calculation.bucket_width_ms,
                    )
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Binance's reference price calculation for {symbol} names no \
                             positive bucket count and width: {calculation:?}"
                        )
                    })?,
                    Some("EXTERNAL") => ReferenceSource::Reported,
                    other => anyhow::bail!(
                        "Binance's reference price calculation for {symbol} is of an unknown \
                         type {other:?}"
                    ),
                };
            }
            Err(error) if venue_code(&error) == Some(NO_REFERENCE_PRICE) => {
                band.execution = SideMultipliers::default();
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Binance's error code for a symbol whose reference price is not calculated.
const NO_REFERENCE_PRICE: i64 = -2043;

/// The Binance error code `error` carries, if it is a venue error with one.
fn venue_code(error: &anyhow::Error) -> Option<i64> {
    match error.downcast_ref::<ConnectorError>()? {
        ConnectorError::BadRequestError { code, .. }
        | ConnectorError::NotFoundError { code, .. }
        | ConnectorError::ConflictError { code, .. }
        | ConnectorError::ConnectorClientError { code, .. } => *code,
        _ => None,
    }
}

/// A `PRICE_RANGE` execution rule as an execution range: the bid multipliers bound a buy, the ask
/// multipliers a sell.
fn parse_price_range(rule: &ExecutionRulesResponseSymbolRulesInnerRulesInner) -> SideMultipliers {
    let multiplier = |value: &Option<String>| {
        value
            .as_deref()
            .and_then(|text| Decimal::from_str(text).ok())
            .filter(|multiplier| *multiplier > Decimal::ZERO)
    };
    SideMultipliers::new(
        Multipliers::new(
            multiplier(&rule.bid_limit_mult_down),
            multiplier(&rule.bid_limit_mult_up),
        ),
        Multipliers::new(
            multiplier(&rule.ask_limit_mult_down),
            multiplier(&rule.ask_limit_mult_up),
        ),
    )
}

/// The trade mean over `bucket_count` buckets of `bucket_width_ms` each, or `None` unless both
/// are positive.
fn trade_mean_over_buckets(
    bucket_count: Option<i64>,
    bucket_width_ms: Option<i64>,
) -> Option<ReferenceSource> {
    let count = u64::try_from(bucket_count?)
        .ok()
        .filter(|count| *count > 0)?;
    let width = u64::try_from(bucket_width_ms?)
        .ok()
        .filter(|width| *width > 0)?;
    Some(ReferenceSource::TradeMean {
        window: Duration::from_millis(count.checked_mul(width)?),
    })
}

/// What `load_specs` on the clients returns: each instrument's spec, or why its rules make none.
pub(crate) type LoadedSpecs<AssetKey> = Result<
    HashMap<InstrumentNameExchange, Result<InstrumentSpec<AssetKey>, InstrumentSpecError>>,
    UnindexedClientError,
>;

/// Read `symbols` from the spot `exchangeInfo` as a request of `kind`, with the rate-limit retry
/// the clients' other requests have. A symbol Binance lists no rules for is absent from the result.
///
/// Binance refuses the whole request when one symbol is not listed.
pub(crate) async fn fetch_symbols(
    rest: &Arc<RestApi>,
    rate_limiter: &RateLimitTracker,
    kind: RequestKind,
    symbols: &[String],
) -> anyhow::Result<HashMap<SmolStr, OrderRules>> {
    let response = rest_call_with_retry(rest, rate_limiter, kind, |rest| {
        let symbols = symbols.to_vec();
        Box::pin(async move {
            let params = ExchangeInfoParams::builder().symbols(symbols).build()?;
            rest.exchange_info(params).await
        })
    })
    .await?;
    let info = response.data().await?;
    Ok(info
        .symbols
        .unwrap_or_default()
        .iter()
        .filter_map(|symbol| {
            let name = symbol.symbol.as_deref()?;
            Some((SmolStr::new(name), parse_symbol_rules(symbol)))
        })
        .collect())
}

/// The reference a symbol's price bands are measured from when it has no reference price of its
/// own: Binance's average price over the filter's `avgPriceMins`, which a simulated venue stands
/// in for with the plain mean of the trade prices over those minutes. At zero minutes Binance
/// takes the last price, which no window stands for, so the reference is then only as reported.
fn average_price_reference(avg_price_mins: Option<i32>) -> ReferenceSource {
    match avg_price_mins.and_then(|minutes| u64::try_from(minutes).ok()) {
        Some(minutes) if minutes > 0 => ReferenceSource::TradeMean {
            window: Duration::from_secs(minutes * 60),
        },
        _ => ReferenceSource::Reported,
    }
}

/// A symbol's [`OrderRules`] from its `exchangeInfo` listing: its filters and `amendAllowed`.
///
/// A filter that is missing, or whose value does not parse, leaves its part off, so a rule that
/// cannot be read is never enforced wrongly: the venue still enforces it. So does a listing without
/// `amendAllowed`: only `false` refuses amends.
pub(crate) fn parse_symbol_rules(symbol: &ExchangeInfoResponseSymbolsInner) -> OrderRules {
    let parse = |value: &Option<String>| {
        value
            .as_deref()
            .and_then(|text| Decimal::from_str(text).ok())
            .unwrap_or(Decimal::ZERO)
    };
    // A market flag that is absent leaves its limit off for market orders.
    let applied = |value: Decimal, to_market: Option<bool>| {
        if to_market == Some(true) {
            value
        } else {
            Decimal::ZERO
        }
    };
    let basis_points = |value: Option<i64>| value.map(Decimal::from).unwrap_or(Decimal::ZERO);
    // A band multiplier that is missing, unparseable or not positive leaves its end open.
    let multiplier = |value: &Option<String>| {
        value
            .as_deref()
            .and_then(|text| Decimal::from_str(text).ok())
            .filter(|multiplier| *multiplier > Decimal::ZERO)
    };
    let mut rules = OrderRules::default();
    // PERCENT_PRICE_BY_SIDE wins over PERCENT_PRICE when a symbol lists both.
    let mut percent_price = None;
    let mut percent_price_by_side = None;
    // MIN_NOTIONAL is the older form of NOTIONAL, which wins when a symbol lists both.
    let mut min_notional = None;
    let mut max_amends = None;
    for filter in symbol.filters.iter().flatten() {
        match filter {
            MyFiltersResponseSymbolFiltersInner::PriceFilter(filter) => {
                rules.price = ValueRule::new(
                    parse(&filter.min_price),
                    parse(&filter.max_price),
                    parse(&filter.tick_size),
                );
            }
            MyFiltersResponseSymbolFiltersInner::LotSize(filter) => {
                rules.quantity = ValueRule::new(
                    parse(&filter.min_qty),
                    parse(&filter.max_qty),
                    parse(&filter.step_size),
                );
            }
            MyFiltersResponseSymbolFiltersInner::MarketLotSize(filter) => {
                rules.market_quantity = ValueRule::new(
                    parse(&filter.min_qty),
                    parse(&filter.max_qty),
                    parse(&filter.step_size),
                );
            }
            MyFiltersResponseSymbolFiltersInner::Notional(filter) => {
                let (min, max) = (parse(&filter.min_notional), parse(&filter.max_notional));
                rules.notional = ValueRule::new(min, max, Decimal::ZERO);
                rules.market_notional = ValueRule::new(
                    applied(min, filter.apply_min_to_market),
                    applied(max, filter.apply_max_to_market),
                    Decimal::ZERO,
                );
            }
            MyFiltersResponseSymbolFiltersInner::MinNotional(filter) => {
                min_notional = Some((parse(&filter.min_notional), filter.apply_to_market));
            }
            MyFiltersResponseSymbolFiltersInner::TrailingDelta(filter) => {
                rules.trailing_offset_above = ValueRule::new(
                    basis_points(filter.min_trailing_above_delta),
                    basis_points(filter.max_trailing_above_delta),
                    Decimal::ZERO,
                );
                rules.trailing_offset_below = ValueRule::new(
                    basis_points(filter.min_trailing_below_delta),
                    basis_points(filter.max_trailing_below_delta),
                    Decimal::ZERO,
                );
            }
            MyFiltersResponseSymbolFiltersInner::MaxNumOrderAmends(filter) => {
                max_amends = filter
                    .max_num_order_amends
                    .and_then(|max| u32::try_from(max).ok())
                    .and_then(NonZeroU32::new);
            }
            MyFiltersResponseSymbolFiltersInner::PercentPriceBySide(filter) => {
                percent_price_by_side = Some((
                    SideMultipliers::new(
                        Multipliers::new(
                            multiplier(&filter.bid_multiplier_down),
                            multiplier(&filter.bid_multiplier_up),
                        ),
                        Multipliers::new(
                            multiplier(&filter.ask_multiplier_down),
                            multiplier(&filter.ask_multiplier_up),
                        ),
                    ),
                    filter.avg_price_mins,
                ));
            }
            MyFiltersResponseSymbolFiltersInner::PercentPrice(filter) => {
                let both = Multipliers::new(
                    multiplier(&filter.multiplier_down),
                    multiplier(&filter.multiplier_up),
                );
                percent_price = Some((SideMultipliers::new(both, both), filter.avg_price_mins));
            }
            // Every other filter depends on account state.
            _ => {}
        }
    }
    if rules.notional.is_off()
        && let Some((min, to_market)) = min_notional
    {
        rules.notional = ValueRule::new(min, Decimal::ZERO, Decimal::ZERO);
        rules.market_notional =
            ValueRule::new(applied(min, to_market), Decimal::ZERO, Decimal::ZERO);
    }
    if let Some((entry, avg_price_mins)) = percent_price_by_side.or(percent_price) {
        rules.reference_band = ReferenceBand::new(entry, SideMultipliers::default())
            .with_reference(average_price_reference(avg_price_mins));
    }
    rules.amend = match (symbol.amend_allowed, max_amends) {
        (Some(false), _) => AmendRule::Refused,
        (_, Some(max)) => AmendRule::AtMost(max),
        (_, None) => AmendRule::Any,
    };
    rules
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::client::binance::shared::WeightPool;
    use rust_decimal_macros::dec;

    fn symbol(filters: serde_json::Value) -> ExchangeInfoResponseSymbolsInner {
        match serde_json::from_value(serde_json::json!({
            "symbol": "BTCUSDT", "status": "TRADING", "filters": filters,
        })) {
            Ok(symbol) => symbol,
            Err(error) => panic!("symbol should parse: {error}"),
        }
    }

    fn some_rules() -> OrderRules {
        OrderRules::new(
            ValueRule::new(dec!(0.01), dec!(0), dec!(0.01)),
            ValueRule::default(),
            ValueRule::default(),
            ValueRule::default(),
        )
    }

    #[test]
    fn the_spot_filters_become_the_rules() {
        let rules = parse_symbol_rules(&symbol(serde_json::json!([
            {"filterType": "PRICE_FILTER", "minPrice": "0.01000000", "maxPrice": "1000000.00000000", "tickSize": "0.01000000"},
            {"filterType": "LOT_SIZE", "minQty": "0.00001000", "maxQty": "9000.00000000", "stepSize": "0.00001000"},
            {"filterType": "MARKET_LOT_SIZE", "minQty": "0.00000000", "maxQty": "100.00000000", "stepSize": "0.00000000"},
            {"filterType": "NOTIONAL", "minNotional": "5.00000000", "applyMinToMarket": true, "maxNotional": "9000000.00000000", "applyMaxToMarket": false, "avgPriceMins": 5},
            {"filterType": "ICEBERG_PARTS", "limit": 10},
            {"filterType": "PERCENT_PRICE_BY_SIDE", "bidMultiplierUp": "5", "bidMultiplierDown": "0.2", "askMultiplierUp": "5", "askMultiplierDown": "0.2", "avgPriceMins": 5},
            {"filterType": "MAX_NUM_ORDER_AMENDS", "maxNumOrderAmends": 10},
        ])));
        assert_eq!(
            rules,
            OrderRules::new(
                ValueRule::new(dec!(0.01), dec!(1000000), dec!(0.01)),
                ValueRule::new(dec!(0.00001), dec!(9000), dec!(0.00001)),
                ValueRule::new(dec!(0), dec!(100), dec!(0)),
                ValueRule::new(dec!(5), dec!(9000000), dec!(0)),
            )
            // `applyMinToMarket` only: the maximum does not hold for a market order.
            .with_market_notional(ValueRule::new(dec!(5), dec!(0), dec!(0)))
            .with_amend(AmendRule::AtMost(NonZeroU32::new(10).unwrap()))
            .with_reference_band(
                ReferenceBand::new(
                    SideMultipliers::new(
                        side(Some(dec!(0.2)), Some(dec!(5))),
                        side(Some(dec!(0.2)), Some(dec!(5))),
                    ),
                    SideMultipliers::default(),
                )
                .with_reference(ReferenceSource::TradeMean {
                    window: Duration::from_secs(300)
                })
            )
        );
        assert_eq!(rules.market_quantity.min, None, "a zero minimum is off");
        assert_eq!(rules.market_quantity.step, None, "a zero step is off");
    }

    /// `amendAllowed: false` refuses amends whatever the limit, a listing without it leaves the
    /// venue to decide, and a limit that is zero or does not fit leaves the count to the venue.
    #[test]
    fn amend_rule_follows_amend_allowed_then_the_amend_limit() {
        let listed = |amend_allowed: serde_json::Value, max: serde_json::Value| {
            let mut listing = serde_json::json!({
                "symbol": "BTCUSDT", "status": "TRADING", "filters": [],
            });
            if !amend_allowed.is_null() {
                listing["amendAllowed"] = amend_allowed;
            }
            if !max.is_null() {
                listing["filters"] = serde_json::json!([
                    {"filterType": "MAX_NUM_ORDER_AMENDS", "maxNumOrderAmends": max},
                ]);
            }
            match serde_json::from_value::<ExchangeInfoResponseSymbolsInner>(listing) {
                Ok(symbol) => parse_symbol_rules(&symbol).amend,
                Err(error) => panic!("symbol should parse: {error}"),
            }
        };
        let null = serde_json::Value::Null;
        let at_most = |n| AmendRule::AtMost(NonZeroU32::new(n).unwrap());
        assert_eq!(
            listed(serde_json::json!(true), null.clone()),
            AmendRule::Any
        );
        assert_eq!(
            listed(null.clone(), null.clone()),
            AmendRule::Any,
            "the venue decides"
        );
        assert_eq!(
            listed(serde_json::json!(false), null.clone()),
            AmendRule::Refused
        );
        assert_eq!(
            listed(serde_json::json!(false), serde_json::json!(10)),
            AmendRule::Refused,
            "a symbol that takes no amend has no limit to count"
        );
        assert_eq!(
            listed(serde_json::json!(true), serde_json::json!(10)),
            at_most(10)
        );
        assert_eq!(listed(null.clone(), serde_json::json!(3)), at_most(3));
        for off in [
            serde_json::json!(0),
            serde_json::json!(-1),
            serde_json::json!(5_000_000_000_i64),
        ] {
            assert_eq!(listed(null.clone(), off.clone()), AmendRule::Any, "{off}");
        }
    }

    #[test]
    fn min_notional_stands_in_for_notional_and_notional_wins_when_both_are_listed() {
        let min_only = parse_symbol_rules(&symbol(serde_json::json!([
            {"filterType": "MIN_NOTIONAL", "minNotional": "10.0", "applyToMarket": true, "avgPriceMins": 5},
        ])));
        assert_eq!(
            min_only.notional,
            ValueRule::new(dec!(10), dec!(0), dec!(0))
        );
        for order in [[0, 1], [1, 0]] {
            let filters = [
                serde_json::json!({"filterType": "MIN_NOTIONAL", "minNotional": "10.0", "applyToMarket": true, "avgPriceMins": 5}),
                serde_json::json!({"filterType": "NOTIONAL", "minNotional": "5.0", "applyMinToMarket": true, "maxNotional": "0", "applyMaxToMarket": false, "avgPriceMins": 5}),
            ];
            let both = parse_symbol_rules(&symbol(serde_json::Value::Array(
                order.iter().map(|&i| filters[i].clone()).collect(),
            )));
            assert_eq!(
                both.notional,
                ValueRule::new(dec!(5), dec!(0), dec!(0)),
                "{order:?}"
            );
        }
    }

    #[test]
    fn the_notional_market_flags_choose_the_market_notional_limits() {
        let market_notional = |apply_min: serde_json::Value, apply_max: serde_json::Value| {
            let mut filter = serde_json::json!({
                "filterType": "NOTIONAL", "minNotional": "5", "maxNotional": "9000", "avgPriceMins": 5,
            });
            for (key, flag) in [
                ("applyMinToMarket", apply_min),
                ("applyMaxToMarket", apply_max),
            ] {
                if !flag.is_null() {
                    filter[key] = flag;
                }
            }
            parse_symbol_rules(&symbol(serde_json::json!([filter]))).market_notional
        };
        use serde_json::Value::{Bool, Null};
        assert_eq!(
            market_notional(Bool(true), Bool(true)),
            ValueRule::new(dec!(5), dec!(9000), dec!(0))
        );
        assert_eq!(
            market_notional(Bool(false), Bool(true)),
            ValueRule::new(dec!(0), dec!(9000), dec!(0))
        );
        assert_eq!(
            market_notional(Bool(true), Bool(false)),
            ValueRule::new(dec!(5), dec!(0), dec!(0))
        );
        assert!(market_notional(Bool(false), Bool(false)).is_off());
        assert!(
            market_notional(Null, Null).is_off(),
            "an absent flag leaves the limit off for market orders"
        );
    }

    #[test]
    fn min_notionals_apply_to_market_flag_chooses_the_market_minimum() {
        let market_notional = |apply_to_market: bool| {
            parse_symbol_rules(&symbol(serde_json::json!([
                {"filterType": "MIN_NOTIONAL", "minNotional": "10.0", "applyToMarket": apply_to_market, "avgPriceMins": 5},
            ])))
            .market_notional
        };
        assert_eq!(
            market_notional(true),
            ValueRule::new(dec!(10), dec!(0), dec!(0))
        );
        assert!(market_notional(false).is_off());
        // NOTIONAL wins over MIN_NOTIONAL for the market limits too.
        let both = parse_symbol_rules(&symbol(serde_json::json!([
            {"filterType": "MIN_NOTIONAL", "minNotional": "10.0", "applyToMarket": true, "avgPriceMins": 5},
            {"filterType": "NOTIONAL", "minNotional": "5.0", "applyMinToMarket": false, "maxNotional": "0", "applyMaxToMarket": false, "avgPriceMins": 5},
        ])));
        assert!(both.market_notional.is_off());
    }

    #[test]
    fn trailing_delta_becomes_the_trailing_offset_ranges() {
        let rules = parse_symbol_rules(&symbol(serde_json::json!([
            {"filterType": "TRAILING_DELTA", "minTrailingAboveDelta": 10, "maxTrailingAboveDelta": 2000, "minTrailingBelowDelta": 20, "maxTrailingBelowDelta": 1000},
        ])));
        assert_eq!(
            rules.trailing_offset_above,
            ValueRule::new(dec!(10), dec!(2000), dec!(0))
        );
        assert_eq!(
            rules.trailing_offset_below,
            ValueRule::new(dec!(20), dec!(1000), dec!(0))
        );
        // A buy trailing stop is held to the range above, a sell to the range below.
        let kind = OrderKind::TrailingStop {
            offset: dec!(15),
            offset_type: crate::order::TrailingOffsetType::BasisPoints,
            activation_price: None,
        };
        assert_eq!(
            rules.check::<(), ()>(Side::Buy, kind, None, dec!(1), ReduceOnly::No),
            Ok(())
        );
        assert!(
            rules
                .check::<(), ()>(Side::Sell, kind, None, dec!(1), ReduceOnly::No)
                .is_err()
        );
        let partial = parse_symbol_rules(&symbol(serde_json::json!([
            {"filterType": "TRAILING_DELTA", "minTrailingAboveDelta": 10},
        ])));
        assert_eq!(
            partial.trailing_offset_above,
            ValueRule::new(dec!(10), dec!(0), dec!(0))
        );
        assert!(partial.trailing_offset_below.is_off());
    }

    #[test]
    fn a_filter_that_is_missing_or_unparseable_leaves_its_part_off() {
        let rules = parse_symbol_rules(&symbol(serde_json::json!([
            {"filterType": "LOT_SIZE", "minQty": "oops", "maxQty": "100", "stepSize": "0.1"},
        ])));
        assert_eq!(
            rules.quantity,
            ValueRule::new(dec!(0), dec!(100), dec!(0.1))
        );
        assert!(rules.price.is_off());
        assert!(parse_symbol_rules(&symbol(serde_json::json!([]))).is_off());
    }

    fn side(down: Option<Decimal>, up: Option<Decimal>) -> Multipliers {
        Multipliers::new(down, up)
    }

    /// `PERCENT_PRICE_BY_SIDE`'s bid multipliers bound a buy and its ask multipliers a sell,
    /// around the trade mean over `avgPriceMins`; the listing gives no execution range.
    #[test]
    fn percent_price_by_side_becomes_the_entry_band() {
        let rules = parse_symbol_rules(&symbol(serde_json::json!([
            {"filterType": "PERCENT_PRICE_BY_SIDE", "bidMultiplierUp": "1.2",
             "bidMultiplierDown": "0.5", "askMultiplierUp": "2", "askMultiplierDown": "0.8",
             "avgPriceMins": 5},
        ])));
        let band = rules.reference_band;
        assert_eq!(band.entry.buy, side(Some(dec!(0.5)), Some(dec!(1.2))));
        assert_eq!(band.entry.sell, side(Some(dec!(0.8)), Some(dec!(2))));
        assert!(band.execution.is_off());
        assert_eq!(
            band.reference,
            ReferenceSource::TradeMean {
                window: Duration::from_secs(300)
            }
        );
        assert_eq!(band.problem(), None);
    }

    /// `PERCENT_PRICE` bounds both sides alike, and `PERCENT_PRICE_BY_SIDE` wins when a symbol
    /// lists both, whichever comes first.
    #[test]
    fn percent_price_bounds_both_sides_alike_and_by_side_wins() {
        let plain = serde_json::json!({"filterType": "PERCENT_PRICE", "multiplierUp": "5",
            "multiplierDown": "0.2", "avgPriceMins": 1});
        let by_side = serde_json::json!({"filterType": "PERCENT_PRICE_BY_SIDE",
            "bidMultiplierUp": "1.2", "bidMultiplierDown": "0.5", "askMultiplierUp": "2",
            "askMultiplierDown": "0.8", "avgPriceMins": 5});

        let band = parse_symbol_rules(&symbol(serde_json::json!([plain.clone()]))).reference_band;
        assert_eq!(band.entry.buy, side(Some(dec!(0.2)), Some(dec!(5))));
        assert_eq!(band.entry.sell, band.entry.buy);
        assert_eq!(
            band.reference,
            ReferenceSource::TradeMean {
                window: Duration::from_secs(60)
            }
        );

        for filters in [
            serde_json::json!([plain.clone(), by_side.clone()]),
            serde_json::json!([by_side, plain]),
        ] {
            let band = parse_symbol_rules(&symbol(filters)).reference_band;
            assert_eq!(band.entry.buy, side(Some(dec!(0.5)), Some(dec!(1.2))));
        }
    }

    /// A multiplier that is missing, unparseable or not positive leaves its end open, and an
    /// `avgPriceMins` of zero, the last price on Binance, leaves the reference only as reported.
    #[test]
    fn an_unreadable_multiplier_leaves_its_end_open_and_zero_minutes_no_mean() {
        let band = parse_symbol_rules(&symbol(serde_json::json!([
            {"filterType": "PERCENT_PRICE_BY_SIDE", "bidMultiplierUp": "0",
             "bidMultiplierDown": "oops", "askMultiplierUp": "-1", "avgPriceMins": 0},
        ])))
        .reference_band;
        assert!(band.entry.is_off());
        assert_eq!(band.reference, ReferenceSource::Reported);
        assert_eq!(band.problem(), None);
        assert_eq!(average_price_reference(None), ReferenceSource::Reported);
        assert_eq!(average_price_reference(Some(-5)), ReferenceSource::Reported);
    }

    fn enforcing() -> Arc<RulesCache> {
        Arc::new(RulesCache::new(PreSendRules::Enforce))
    }

    /// Loads that each give the same answer after a delay, recording the kind of each request made.
    struct Loads {
        answer: Result<Option<OrderRules>, String>,
        delay: Duration,
        kinds: Arc<Mutex<Vec<RequestKind>>>,
    }

    impl Loads {
        fn answering(answer: Result<Option<OrderRules>, String>) -> Self {
            Self {
                answer,
                delay: Duration::ZERO,
                kinds: Arc::default(),
            }
        }

        fn failing() -> Self {
            Self::answering(Err("offline".to_owned()))
        }

        fn after(self, delay: Duration) -> Self {
            Self { delay, ..self }
        }

        /// What an order on `symbol` is checked against, once any refresh it started that is due
        /// at this instant has run.
        async fn order(&self, cache: &Arc<RulesCache>, symbol: &str) -> Option<OrderRules> {
            let rules = self.order_at_once(cache, symbol).await;
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            rules
        }

        async fn order_at_once(&self, cache: &Arc<RulesCache>, symbol: &str) -> Option<OrderRules> {
            cache
                .rules(symbol, |kind| {
                    let (answer, delay) = (self.answer.clone(), self.delay);
                    let kinds = Arc::clone(&self.kinds);
                    async move {
                        kinds.lock().push(kind);
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        answer
                    }
                })
                .await
        }

        fn count(&self) -> usize {
            self.kinds.lock().len()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rules_load_once_and_are_reused_until_the_ttl() {
        assert_eq!(RULES_TTL, Duration::from_secs(3_600));
        let cache = enforcing();
        let loads = Loads::answering(Ok(Some(some_rules())));
        assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(some_rules()));
        assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(some_rules()));
        assert_eq!(loads.count(), 1);

        tokio::time::advance(RULES_TTL - Duration::from_secs(1)).await;
        loads.order(&cache, "BTCUSDT").await;
        assert_eq!(loads.count(), 1, "still fresh a second before the TTL");

        tokio::time::advance(Duration::from_secs(1)).await;
        loads.order(&cache, "BTCUSDT").await;
        assert_eq!(loads.count(), 2, "reloaded at the TTL");
        loads.order(&cache, "BTCUSDT").await;
        assert_eq!(loads.count(), 2, "fresh again");

        loads.order(&cache, "ETHUSDT").await;
        assert_eq!(loads.count(), 3, "each symbol loads on its own");
    }

    #[tokio::test(start_paused = true)]
    async fn off_never_loads_and_checks_nothing() {
        let cache = Arc::new(RulesCache::new(PreSendRules::Off));
        let loads = Loads::answering(Ok(Some(some_rules())));
        assert_eq!(loads.order(&cache, "BTCUSDT").await, None);
        assert_eq!(loads.count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_first_orders_for_a_symbol_share_one_load() {
        let cache = enforcing();
        let loads = Loads::answering(Ok(Some(some_rules()))).after(Duration::from_millis(50));
        let orders = (0..5).map(|_| loads.order(&cache, "BTCUSDT"));
        for rules in futures::future::join_all(orders).await {
            assert_eq!(rules, Some(some_rules()));
        }
        assert_eq!(*loads.kinds.lock(), [RequestKind::Essential]);
    }

    /// Orders use the rules due a refresh at once, while a single refresh runs, as a request that
    /// leaves the last of the weight to orders. The rules it brings are used from then on.
    #[tokio::test(start_paused = true)]
    async fn orders_do_not_wait_for_a_refresh_and_start_only_one() {
        let cache = enforcing();
        cache.loaded("BTCUSDT", Some(some_rules()));
        tokio::time::advance(RULES_TTL).await;
        let changed = OrderRules::default().with_amend(AmendRule::Refused);
        let refresh = Duration::from_secs(60);
        let loads = Loads::answering(Ok(Some(changed))).after(refresh);
        let started = Instant::now();

        for _ in 0..3 {
            assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(some_rules()));
        }
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(*loads.kinds.lock(), [RequestKind::Query]);

        tokio::time::sleep(refresh + Duration::from_millis(1)).await;
        assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(changed));
        assert_eq!(loads.count(), 1);
    }

    /// An order with no rules waits for them only so long, then goes unchecked, as do those after
    /// it until the back-off ends. The load carries on, and its answer ends the back-off.
    #[tokio::test(start_paused = true)]
    async fn an_order_stops_waiting_for_a_slow_first_load_whose_answer_is_still_used() {
        assert_eq!(RULES_LOAD_WAIT, Duration::from_secs(5));
        let cache = enforcing();
        let loads = Loads::answering(Ok(Some(some_rules()))).after(Duration::from_secs(8));
        let started = Instant::now();

        assert_eq!(loads.order_at_once(&cache, "BTCUSDT").await, None);
        assert_eq!(started.elapsed(), RULES_LOAD_WAIT);
        assert_eq!(loads.order_at_once(&cache, "BTCUSDT").await, None);
        assert_eq!(started.elapsed(), RULES_LOAD_WAIT, "backing off");

        tokio::time::sleep(Duration::from_secs(4)).await;
        assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(some_rules()));
        assert_eq!(loads.count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_load_does_not_hold_back_another_symbols_first_order() {
        let cache = enforcing();
        let slow = Loads::answering(Ok(Some(some_rules()))).after(Duration::from_secs(4));
        let quick = Loads::answering(Ok(Some(some_rules())));
        let started = Instant::now();

        let (_, waited) = tokio::join!(slow.order(&cache, "BTCUSDT"), async {
            assert_eq!(quick.order(&cache, "ETHUSDT").await, Some(some_rules()));
            started.elapsed()
        });
        assert_eq!(waited, Duration::ZERO);
    }

    /// A load that panics is a failed one, and leaves the symbol free to load again.
    #[tokio::test(start_paused = true)]
    async fn a_load_that_panics_sends_unchecked_and_can_be_tried_again() {
        let cache = enforcing();
        let rules = cache
            .rules("BTCUSDT", |_| async {
                tokio::task::yield_now().await;
                panic!("the load failed")
            })
            .await;
        assert_eq!(rules, None);

        let loads = Loads::answering(Ok(Some(some_rules())));
        assert_eq!(loads.order(&cache, "BTCUSDT").await, None);
        assert_eq!(loads.count(), 0, "backing off");
        tokio::time::advance(RELOAD_BACKOFF).await;
        assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(some_rules()));
    }

    /// The warning for a load that panicked says that it stopped, and gives the panic.
    #[tokio::test]
    async fn a_stopped_load_is_described_with_its_panic() {
        let error = tokio::spawn(async { panic!("the load failed") })
            .await
            .unwrap_err();
        let described = load_stopped(&error);
        assert!(described.starts_with("the load stopped: "), "{described}");
        assert!(described.contains("the load failed"), "{described}");
    }

    /// A refresh that panics is a failed one: the held rules stay, and it is backed off from.
    #[tokio::test(start_paused = true)]
    async fn a_refresh_that_panics_keeps_the_old_rules_and_backs_off() {
        let cache = enforcing();
        cache.loaded("BTCUSDT", Some(some_rules()));
        tokio::time::advance(RULES_TTL).await;
        let rules = cache
            .rules("BTCUSDT", |_| async { panic!("the refresh failed") })
            .await;
        assert_eq!(rules, Some(some_rules()));
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }

        let loads = Loads::answering(Ok(Some(some_rules())));
        assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(some_rules()));
        assert_eq!(loads.count(), 0, "backing off");
        tokio::time::advance(RELOAD_BACKOFF).await;
        loads.order(&cache, "BTCUSDT").await;
        assert_eq!(loads.count(), 1);
    }

    /// Rules that pass the max age while their refresh is still waiting are loaded for the next
    /// order at once, not after the refresh.
    #[tokio::test(start_paused = true)]
    async fn an_orders_load_does_not_wait_for_a_refresh_under_way() {
        let cache = enforcing();
        cache.loaded("BTCUSDT", Some(some_rules()));
        let second = Duration::from_secs(1);
        tokio::time::advance(RULES_MAX_AGE - second).await;
        let refresh = Loads::failing().after(Duration::from_secs(60));
        assert_eq!(refresh.order(&cache, "BTCUSDT").await, Some(some_rules()));
        assert_eq!(*refresh.kinds.lock(), [RequestKind::Query]);

        tokio::time::advance(second).await;
        let changed = OrderRules::default().with_amend(AmendRule::Refused);
        let loads = Loads::answering(Ok(Some(changed)));
        let started = Instant::now();
        assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(changed));
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(*loads.kinds.lock(), [RequestKind::Essential]);

        // The refresh failing later leaves the newer rules in use.
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(changed));
        assert_eq!(loads.count(), 1);
    }

    /// Orders that give up on the same load one after another count as one failure: the back-off
    /// runs from the first.
    #[tokio::test(start_paused = true)]
    async fn orders_giving_up_on_one_load_back_off_from_the_first() {
        let cache = enforcing();
        let loads = Loads::answering(Ok(Some(some_rules()))).after(Duration::from_secs(20));
        let started = Instant::now();

        let (first, second) = tokio::join!(loads.order_at_once(&cache, "BTCUSDT"), async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            loads.order_at_once(&cache, "BTCUSDT").await
        });
        assert_eq!((first, second), (None, None));
        assert_eq!(started.elapsed(), RULES_LOAD_WAIT + Duration::from_secs(3));
        assert_eq!(
            cache.entries.lock()["BTCUSDT"].retry_at,
            Some(started + RULES_LOAD_WAIT + RELOAD_BACKOFF)
        );
        assert_eq!(loads.count(), 1);
    }

    /// A refresh waits out the weight pool's pause near the limit, so while it lasts none is sent,
    /// and orders use the held rules meanwhile. A first load is sent through the same pause.
    #[tokio::test]
    async fn a_refresh_waits_for_the_weight_pause_and_a_first_load_does_not() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::path("/api/v3/exchangeInfo"))
            .respond_with(
                wiremock::ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "symbols": [] })),
            )
            .mount(&server)
            .await;
        let config = binance_sdk::common::config::ConfigurationRestApi::builder()
            .api_key("key")
            .api_secret("secret")
            .base_path(server.uri())
            .build()
            .unwrap();
        let rate_limiter = Arc::new(RateLimitTracker::new(WeightPool::Spot));
        rate_limiter.throttle(Duration::from_secs(60));
        let loader = RulesLoader::new(
            PreSendRules::Enforce,
            Arc::new(binance_sdk::spot::SpotRestApi::from_config(config)),
            rate_limiter,
        );
        loader.cache.loaded("BTCUSDT", Some(some_rules()));
        if let Some(loaded) = &mut loader
            .cache
            .entries
            .lock()
            .get_mut("BTCUSDT")
            .unwrap()
            .loaded
        {
            loaded.at = loaded.at.checked_sub(RULES_TTL).unwrap();
        }

        assert_eq!(loader.symbol_rules("BTCUSDT").await, Some(some_rules()));
        assert_eq!(loader.symbol_rules("ETHUSDT").await, None);
        // Time for a refresh that did not wait to arrive.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert!(
            requests[0].url.query().unwrap().contains("ETHUSDT"),
            "{requests:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_first_load_sends_unchecked_and_backs_off_before_trying_again() {
        let cache = enforcing();
        let failing = Loads::failing();
        assert_eq!(failing.order(&cache, "BTCUSDT").await, None);
        assert_eq!(failing.order(&cache, "BTCUSDT").await, None);
        assert_eq!(failing.count(), 1, "backing off");
        tokio::time::advance(RELOAD_BACKOFF).await;
        let loads = Loads::answering(Ok(Some(some_rules())));
        assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(some_rules()));
    }

    #[tokio::test(start_paused = true)]
    async fn a_symbol_with_no_rules_is_remembered_so_it_is_not_loaded_per_order() {
        let cache = enforcing();
        let loads = Loads::answering(Ok(None));
        assert_eq!(loads.order(&cache, "XYZ").await, None);
        assert_eq!(loads.order(&cache, "XYZ").await, None);
        assert_eq!(loads.count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_refresh_keeps_the_old_rules_and_backs_off_until_they_are_a_day_old() {
        let cache = enforcing();
        cache.loaded("BTCUSDT", Some(some_rules()));
        let failing = Loads::failing();

        tokio::time::advance(RULES_TTL).await;
        assert_eq!(failing.order(&cache, "BTCUSDT").await, Some(some_rules()));
        assert_eq!(failing.order(&cache, "BTCUSDT").await, Some(some_rules()));
        assert_eq!(failing.count(), 1, "backing off");

        tokio::time::advance(RELOAD_BACKOFF).await;
        assert_eq!(failing.order(&cache, "BTCUSDT").await, Some(some_rules()));
        assert_eq!(failing.count(), 2, "tries again after the back-off");

        tokio::time::advance(RULES_MAX_AGE).await;
        assert_eq!(
            failing.order(&cache, "BTCUSDT").await,
            None,
            "a day old: dropped"
        );
        assert_eq!(
            *failing.kinds.lock(),
            [
                RequestKind::Query,
                RequestKind::Query,
                RequestKind::Essential
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stored_rules_are_used_without_a_load() {
        let cache = enforcing();
        cache.store(&HashMap::from([(SmolStr::new("BTCUSDT"), some_rules())]));
        let loads = Loads::failing();
        assert_eq!(loads.order(&cache, "BTCUSDT").await, Some(some_rules()));
        assert_eq!(loads.count(), 0);
    }

    /// The max age is a day, and rules exactly that old are no longer used, in a back-off or not.
    #[tokio::test(start_paused = true)]
    async fn rules_are_dropped_at_exactly_the_max_age() {
        assert_eq!(RULES_MAX_AGE, Duration::from_secs(86_400));
        let failing = Loads::failing();

        let cache = enforcing();
        cache.loaded("BTCUSDT", Some(some_rules()));
        tokio::time::advance(RULES_MAX_AGE - Duration::from_secs(10)).await;
        assert_eq!(failing.order(&cache, "BTCUSDT").await, Some(some_rules()));
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(failing.order(&cache, "BTCUSDT").await, None);
        assert_eq!(failing.count(), 1, "still backing off");

        let cache = enforcing();
        cache.loaded("BTCUSDT", Some(some_rules()));
        tokio::time::advance(RULES_MAX_AGE).await;
        assert_eq!(failing.order(&cache, "BTCUSDT").await, None);
        assert_eq!(failing.count(), 2);
    }
}
