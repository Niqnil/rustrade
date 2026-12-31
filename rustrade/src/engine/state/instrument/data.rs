use crate::{
    Timed,
    engine::{Processor, state::order::in_flight_recorder::InFlightRequestRecorder},
};
use derive_more::Constructor;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_data::{
    event::{DataKind, MarketEvent},
    subscription::{book::OrderBookL1, candle::Candle, greeks::OptionGreeks},
};
use rustrade_execution::{
    AccountEvent,
    market::MarketSnapshot,
    order::request::{OrderRequestAmend, OrderRequestCancel, OrderRequestOpen},
};
use rustrade_instrument::{
    asset::AssetIndex,
    corporate_action::{SplitRatio, SplitRoundingPolicy},
    exchange::{ExchangeId, ExchangeIndex},
    instrument::InstrumentIndex,
};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::sync::atomic::AtomicU64;

/// Defines a state object for tracking and managing custom instrument level data.
///
/// Implementations must handle market event & account event processing, as well as logic for
/// determining the latest instrument market price.
///
/// This trait enables users to define their own instrument level data, and specify the type of
/// [`MarketEvent`] that is required to update it. The custom instrument data could include
/// market data, strategy-specific data, risk-specific data, or any other instrument level data.
///
/// For an example, see the [`DefaultInstrumentMarketData`] implementation.
pub trait InstrumentDataState<
    ExchangeKey = ExchangeIndex,
    AssetKey = AssetIndex,
    InstrumentKey = InstrumentIndex,
> where
    Self: Debug
        + Clone
        + for<'a> Processor<&'a MarketEvent<InstrumentKey, Self::MarketEventKind>>
        + for<'a> Processor<&'a AccountEvent<ExchangeKey, AssetKey, InstrumentKey>>
        + InFlightRequestRecorder<ExchangeKey, InstrumentKey>,
{
    /// [`MarketEvent<_, EventKind>`](MarketEvent) expected by this instrument data state.
    type MarketEventKind: Debug + Clone + Send;

    /// Latest price for an instrument, if available.
    ///
    /// Return the latest market price for an instrument, if available.
    ///
    /// An instrument price could be derived in many ways, but some common examples include:
    /// - Most recent `PublicTrade` price.
    /// - Volume-weighted mid-price from an `OrderBookL1`.
    /// - Close of the most recent `Candle`.
    /// - Volume-weighted mid-price from an `OrderBookL2`.
    fn price(&self) -> Option<Decimal>;

    /// Market state for this instrument right now, for a simulated venue to price a fill against.
    ///
    /// The `Engine` samples this when it emits an order request and carries the result on
    /// [`RequestOpen::market`](rustrade_execution::order::request::RequestOpen::market). A
    /// simulated venue has no book of its own, so for a market order — which carries no limit price
    /// — this snapshot is the only thing standing between a fill and a rejection.
    ///
    /// # Default body
    ///
    /// Reports [`price`](Self::price) as the last traded price and no book. That is what a state
    /// tracking a single price can honestly say, and it is enough for the default
    /// [`LastPriceFillModel`](rustrade_execution::fill::LastPriceFillModel) to fill. Override it to
    /// supply bid and ask, which the
    /// [`BidAskFillModel`](rustrade_execution::fill::BidAskFillModel) and
    /// [`MidpointFillModel`](rustrade_execution::fill::MidpointFillModel) need in order to model
    /// the spread.
    ///
    /// # Look-ahead
    ///
    /// Return only what this state has already processed. The point of sampling here rather than at
    /// the venue is that this instant has a well-defined position on the simulated timeline;
    /// reaching past it for a price that has not been consumed yet would reintroduce exactly the
    /// look-ahead that sampling here avoids.
    fn market_snapshot(&self) -> MarketSnapshot {
        MarketSnapshot::from_last_price(self.price())
    }

    /// Restate what this state holds from before a stock split of `ratio`, so that
    /// [`price`](Self::price) and [`market_snapshot`](Self::market_snapshot) answer on the scale
    /// the instrument trades at from `effective_time`.
    ///
    /// The `Engine` calls this once for each split it applies: on the split equity, and on every
    /// option it adjusts in place, held or not. It then marks the instrument's open positions at
    /// [`price`](Self::price). A state left on the old scale marks a position held through a
    /// 10-for-1 split at ten times its value until a newer price arrives. It does not call this for
    /// an action it rejects, nor on the options of a split that is not a whole-number forward one,
    /// which it leaves as they are. An audit
    /// [`StateReplicaManager`](crate::engine::audit::state_replica::StateReplicaManager) makes the
    /// same calls on its own copy, so the result must depend only on the state and the arguments.
    ///
    /// # What to restate
    ///
    /// Divide by `ratio` every held price observed **before** `effective_time`, and multiply every
    /// held size by it. Leave alone anything observed at `effective_time` or later: a split can
    /// reach the `Engine` after the first prices on the new scale, and dividing those would break
    /// a price that is right. Decide by the time each value was observed, not by when it was
    /// processed. A [`Candle`] counts by its [`close_time`](Candle::close_time), when its close was
    /// the price. That is the end of its period, which the period does not include, so one closing
    /// at `effective_time` is from before the split.
    ///
    /// The same applies to anything else the state derives from prices or sizes. Scale it as its
    /// own units do: an average price divides by `ratio`, a price variance by its square, and a
    /// return or a traded value does not change. Reset one that cannot be restated, such as an
    /// average already holding prices from both sides of the split.
    ///
    /// [`Candle::after_split`], [`OrderBookL1::after_split`] and [`OptionGreeks::after_split`]
    /// restate those three types. The first two give `None` where a value overflows: drop the
    /// candle or book then, and log it, as keeping it would leave it on the old scale. The third
    /// always gives a value. A state that wraps [`DefaultInstrumentMarketData`] or
    /// [`OptionInstrumentMarketData`] delegates to it.
    ///
    /// `policy` is how the `Engine` rounds this instrument's own positions for the split, and
    /// matters only to a state that keeps positions itself, such as one for each of several
    /// strategies: restate those with
    /// [`Position::apply_split`](crate::engine::state::position::Position::apply_split) under it.
    /// It is the action's policy for the split equity, and
    /// [`Fractional`](SplitRoundingPolicy::Fractional) for an option, whatever the action's, since
    /// whole contracts times a whole ratio leave nothing to round. Prices and sizes in the market
    /// are not rounded by it.
    ///
    /// # What it does not cover
    ///
    /// An observation from before the split that arrives after this call. The library's states hold
    /// one as it came, on the old scale, until a newer one replaces it. A state that must not do so
    /// remembers the split and restates such an observation when it processes it.
    ///
    /// # Why there is no default body
    ///
    /// A default could only do nothing, and a state that keeps a price would then mark positions
    /// wrongly with no error. A state that holds nothing in the instrument's prices or sizes
    /// implements it empty.
    fn apply_split(
        &mut self,
        ratio: SplitRatio,
        policy: SplitRoundingPolicy,
        effective_time: Timestamp,
    );

    /// Put back what [`apply_split`](Self::apply_split) changed for the last split of this
    /// instrument, which was applied by mistake. `before` is this state as it was just before that
    /// split, or `None` if the engine no longer has it (see `# After a restore`), and `ratio` and
    /// `effective_time` are those the split was applied with.
    ///
    /// The `Engine` calls this once for each split it undoes: on the equity, and on each option the
    /// split adjusted. It then marks the instrument's open positions at [`price`](Self::price). It
    /// keeps `before` itself, as a clone taken at each split, until the next one or the undo. An
    /// audit [`StateReplicaManager`](crate::engine::audit::state_replica::StateReplicaManager)
    /// makes the same calls on its own copy, so the result must depend only on the state and the
    /// arguments.
    ///
    /// # What to put back
    ///
    /// Take from `before` every value that nothing has replaced since the split, and keep every
    /// value that something has. One observed since is on the scale the market really trades at,
    /// whatever its time: a value from before `effective_time` that arrived late was never
    /// restated, so it must not be scaled either. Where a newer observation is the only thing that
    /// replaces a value, one that still has the time it has in `before` has not been replaced.
    ///
    /// Taking the value from `before` is exact, while multiplying the held one by `ratio` is not:
    /// dividing by 3 and multiplying by 3 again need not give what was there. `ratio` is for what
    /// cannot be taken whole, such as a sum that holds sizes from both before the split and after.
    /// Reset one that cannot be told apart.
    ///
    /// The `Engine` refuses to undo a split once the instrument has traded, so a state that keeps
    /// positions itself, such as one for each of several strategies, takes those from `before`
    /// whole, then marks them at the price now held. A state that wraps
    /// [`DefaultInstrumentMarketData`] or [`OptionInstrumentMarketData`] delegates to it.
    ///
    /// # After a restore
    ///
    /// `before` is `None` in an engine restored, after the split, from an
    /// [`EngineCheckpoint`](crate::engine::state::position::EngineCheckpoint), which holds no
    /// instrument data. What the state holds was then observed since the restore, and stays, unless
    /// `instrument_data_init` gave the new engine values on the split's scale. Only the state can
    /// tell: one that keeps positions itself, and was restored with them as the split left them,
    /// multiplies their entry prices by `ratio` and divides their quantities by it, which can miss
    /// by the last decimal place.
    ///
    /// Nor does that bring back a fraction of a share or contract which
    /// [`SplitRoundingPolicy::Floor`] rounded away from one of those positions. The `Engine`
    /// refuses to undo a split that disposed of a fraction of its own position, and that does not
    /// cover this: two strategies with 1 share each hold 0 each after a 1-for-2 split, while the
    /// `Engine`'s 2 shares became 1 with nothing disposed of.
    ///
    /// # Why there is no default body
    ///
    /// Taking the whole of `before` would lose what was observed since, and doing nothing would
    /// leave the state on the scale of a split that never took place. A state for which
    /// [`apply_split`](Self::apply_split) does nothing implements this empty too.
    fn undo_split(&mut self, before: Option<Self>, ratio: SplitRatio, effective_time: Timestamp);
}

/// Basic [`InstrumentDataState`] implementation that tracks the [`OrderBookL1`], last traded price,
/// and last [`Candle`] for an instrument.
///
/// This is a simple example of instrument level data. Trading strategies typically maintain more
/// comprehensive data, such as rolling candle windows, technical indicators, market depth (L2 book),
/// volatility metrics, or strategy-specific state data.
///
/// The whole [`Candle`] is retained rather than just its close, since strategies consuming a
/// candle feed generally want OHLCV.
///
/// # Which [`DataKind`]s update this state
/// [`Trade`](DataKind::Trade), [`OrderBookL1`](DataKind::OrderBookL1) and
/// [`Candle`](DataKind::Candle) are price inputs. [`OrderBook`](DataKind::OrderBook) (L2),
/// [`Liquidation`](DataKind::Liquidation), [`OptionGreeks`](DataKind::OptionGreeks),
/// [`TradingStatus`](DataKind::TradingStatus) and [`PriceBand`](DataKind::PriceBand) are
/// deliberately ignored — see the [`Processor`] impl, where each exclusion is stated with its
/// reason.
///
/// Does not implement `Ord`/`PartialOrd`: `last_traded_price` holds a [`Timed`] value, whose
/// whole-struct ordering is intentionally not provided (see [`Timed`] docs).
///
/// # Deserialising state written by an older build
/// Fields added after this type shipped carry `#[serde(default)]` individually, so state persisted
/// before such a field existed still loads with that field taking its `Default`. Without it serde
/// treats a missing key as a hard error even for an `Option` — deriving `Default` does not change
/// that — and an engine-state snapshot, audit replica or replay stream from an earlier version
/// would fail to load outright.
///
/// The attribute is deliberately **per field rather than on the container**. A container-level
/// `#[serde(default)]` also makes `l1` and `last_traded_price` optional, and their `Default` is not
/// a neutral value: an absent `l1` would load as an epoch-stamped empty book, which
/// [`price`](InstrumentDataState::price) reads as "no price yet" rather than as the truncated
/// snapshot it is. Per field, a new field's author has to decide whether its `Default` is a sound
/// stand-in for "written before this existed" — which for `candle` it is, and for a book it is not.
#[derive(Debug, Clone, Eq, PartialEq, Hash, Default, Deserialize, Serialize, Constructor)]
pub struct DefaultInstrumentMarketData {
    pub l1: OrderBookL1,
    pub last_traded_price: Option<Timed<Decimal>>,
    /// Most recent [`Candle`], ordered on its
    /// [`close_time`](rustrade_data::subscription::candle::Candle::close_time).
    ///
    /// Only candles that have actually closed by the event's own `time_exchange` are retained; a
    /// candle closing after it is dropped as lookahead (see the [`Processor`] impl).
    ///
    /// Defaults on deserialisation: this field postdates the type, and `None` is exactly what a
    /// build that never tracked candles meant.
    #[serde(default)]
    pub candle: Option<Candle>,
}

impl DefaultInstrumentMarketData {
    /// Whether processing `candle`, on an event stamped `time_exchange`, keeps it as this
    /// instrument's newest candle: it has closed by its own instant, and closes after the candle
    /// held. See the [`Processor`] impl, which applies exactly this.
    pub(crate) fn takes_candle(&self, candle: &Candle, time_exchange: Timestamp) -> bool {
        candle.close_time <= time_exchange
            && self
                .candle
                .is_none_or(|current| current.close_time < candle.close_time)
    }

    /// Whether `candle`, on an event stamped `time_exchange`, is a bar to count: one
    /// [`takes_candle`](Self::takes_candle) keeps, or one it drops only because a candle of another
    /// timeframe closing at the same instant came first.
    ///
    /// Both describe trading, and a simulated venue tells for itself what one repeats of the other.
    /// The candle held counts once however often it is delivered. The other is not held, so it
    /// counts each time, and the venue leaves out the repeat.
    pub(crate) fn counts_candle(&self, candle: &Candle, time_exchange: Timestamp) -> bool {
        self.takes_candle(candle, time_exchange) || self.shadows_candle(candle, time_exchange)
    }

    /// Whether the candle held keeps `candle` out by closing at the same instant, though the two
    /// are of different timeframes. A candle that does not say its period is not told apart.
    fn shadows_candle(&self, candle: &Candle, time_exchange: Timestamp) -> bool {
        candle.close_time <= time_exchange
            && self.candle.is_some_and(|current| {
                current.close_time == candle.close_time
                    && current
                        .period
                        .zip(candle.period)
                        .is_some_and(|(current, candle)| current != candle)
            })
    }

    /// Whether processing a trade on an event stamped `time_exchange` keeps it as this
    /// instrument's last traded price: it is newer than the one held. See the [`Processor`] impl.
    pub(crate) fn takes_trade(&self, time_exchange: Timestamp) -> bool {
        self.last_traded_price
            .as_ref()
            .is_none_or(|price| price.time < time_exchange)
    }

    /// Whether a trade on an event stamped `time_exchange` is a print to count, one per trade: it
    /// is no older than the last traded price held. Unlike [`takes_trade`](Self::takes_trade), a
    /// trade at that price's own time counts, since several trades share an exchange timestamp.
    /// A trade delivered twice at one instant cannot be told from two trades, so both count.
    pub(crate) fn counts_trade(&self, time_exchange: Timestamp) -> bool {
        self.last_traded_price
            .as_ref()
            .is_none_or(|price| price.time <= time_exchange)
    }

    /// Whether processing `l1` replaces this instrument's book: it was updated after the one held.
    /// See the [`Processor`] impl.
    pub(crate) fn takes_l1(&self, l1: &OrderBookL1) -> bool {
        self.l1.last_update_time < l1.last_update_time
    }
}

impl InstrumentDataState for DefaultInstrumentMarketData {
    type MarketEventKind = DataKind;

    /// Latest price: the **tick-regime** input (the L1 book where it has a mid, else the last
    /// trade), unless a candle has closed more recently than that input's own stamp.
    ///
    /// `None` if the instrument has received no price input at all.
    ///
    /// # Why the two regimes are ranked differently
    /// Recency is the right rule *across* regimes and the wrong rule *within* one, because the three
    /// stamps are not drawn from a single clock.
    ///
    /// **Across regimes — recency.** On a mixed feed, which one provider alone can produce (a
    /// session of quote ticks followed by a year of daily bars), a fixed precedence means whichever
    /// kind sits at the top wins forever: an L1 book that stopped updating a year ago would mark
    /// every position after it, `pnl_unrealised` would stop moving, and the tear sheet would look
    /// entirely normal. A candle therefore wins when it closed strictly later than the held tick.
    /// The gap this decides is usually a *regime change* — days to years — which survives clock skew
    /// of any realistic size. It is not always: subscribing to L1 **and** candles on one connector
    /// concurrently is supported, and on a venue whose book instant is host-stamped that narrows the
    /// gap to the bar interval. What remains there is a skew-sized window just after each bar close
    /// in which the candle can win by the host's error rather than the market's — bounded by the
    /// skew, self-correcting once a tick is stamped past the bar close, and far smaller than ranking
    /// two tick stamps against each other, but not nothing.
    ///
    /// **Within the tick regime — fixed precedence, L1 over trade.** These two stamps routinely come
    /// from different clocks on the same connector, and the gap between them is milliseconds, so a
    /// recency comparison would be decided by the skew rather than by the market.
    /// [`OrderBookL1::last_update_time`] is a *payload* field and several venues publish no book
    /// instant at all — Binance Spot's `bookTicker` and IBKR's tick stream both carry none, so their
    /// connectors stamp it from the host clock — while `time_exchange` on a trade is the venue's own
    /// instant. Ranking those against each other means a host running 200 ms behind the venue (well
    /// inside the skew Binance's own `recvWindow` tolerates, and routine on a VM after
    /// suspend/resume) flips every mark from the book mid to the last trade, with no log and no
    /// error. An NTP step mid-session flips it back. L1 is preferred outright instead: it is the
    /// finer view of the current market, and the choice no longer depends on a clock comparison that
    /// cannot be made soundly.
    ///
    /// # Known limitation
    /// The flip side of that fixed precedence: an L1 book that **freezes while trades keep
    /// arriving** shadows those trades for as long as it stays frozen. That is narrower than the
    /// cross-regime hole above — both inputs come from one connector's live feed, so a book that
    /// stops while the trade tape runs is a connector defect rather than a feed shape — but it is
    /// real, and it is the price of not comparing two clocks. A strategy that needs trade-led marks
    /// on such a feed should implement its own [`InstrumentDataState`].
    ///
    /// # The L1 contribution
    /// The volume-weighted mid-price where the book publishes sizes, else the plain mid.
    /// A **one-sided** book contributes nothing: half a book has no mid, and
    /// marking a position at whichever side happens to be quoted is a judgement this state does not
    /// make on the caller's behalf. A book contributing nothing falls through to the last trade, so
    /// the fixed precedence never *costs* a price.
    ///
    /// # Caller obligation
    /// A candle producer must set `close_time` to the true end of the bar's period, and stamp
    /// `MarketEvent::time_exchange` with it (see the [`Processor`] impl, which rejects a candle
    /// closing after its own `time_exchange` as lookahead). The tick-regime stamps are no longer
    /// ranked against each other, so a producer that stamps [`OrderBookL1::last_update_time`] from a
    /// local clock no longer loses the mark to a *trade*. It still costs the freshness guard in
    /// `process`, and — on a feed carrying candles too — the skew-sized window after each bar close
    /// described above.
    fn price(&self) -> Option<Decimal> {
        self.newest().map(Newest::price)
    }

    /// Both sides of the L1 book, plus [`price`](Self::price) as the last traded price.
    ///
    /// # Why `last_price` is `price`, not `last_traded_price`
    ///
    /// `price` is this state's considered answer to "what is this instrument worth right now",
    /// across all three inputs it tracks — including a candle close on a bar feed, where
    /// `last_traded_price` is `None` and a fill model reading it would find nothing to price
    /// against. Feeding the fill model the same mark the engine values positions at also keeps a
    /// simulated fill consistent with the PnL computed from it.
    ///
    /// The book's own sides are passed through unchanged rather than folded into that answer, so a
    /// fill model that wants to model the spread sees the real one.
    ///
    /// # A candle's spread
    /// Where `price` comes from a candle that gives its bid/ask
    /// [`spread`](Candle::spread), the sides are the candle's instead: bid `close − spread/2` and
    /// ask `close + spread/2`, through
    /// [`MarketSnapshot::from_price_and_spread`]. That is how a bar feed with no book has a
    /// taker cross a spread, under
    /// [`BidAskFillModel`](rustrade_execution::fill::BidAskFillModel), and has a limit order
    /// between the close and the ask rest rather than fill, as it would against a real book. The
    /// sides come from the same candle as the price, so a bar and its spread are one observation:
    /// a simulated venue's [`StaleMarketPolicy`](rustrade_execution::fill::StaleMarketPolicy)
    /// judges it by the candle's own freshness, and a bar reported with zero volume stays stale.
    ///
    /// A book stamped at the candle's close or later gives the sides instead, even with one side
    /// or neither, though such a book has no mid to give `price`: the newer book says what the
    /// market quotes, so a side it has stands and a side it lacks stays missing. A simulated venue
    /// gives a taker on the missing side no price, whatever its fill model: no one stands there to
    /// trade with (see
    /// [`MarketSnapshot::lacks_counterparty`](rustrade_execution::market::MarketSnapshot::lacks_counterparty)).
    ///
    /// A candle's spread is its own: a newer candle with no spread, or one that quotes no market
    /// (below zero, or too wide for `Decimal`), gives no sides, and an earlier candle's spread
    /// does not carry over to its close. What stands then is the L1 book's sides, if one was ever
    /// received and they still describe the market (below), or none, and a taker fills at the
    /// close.
    ///
    /// # An older book beside a newer candle with no usable spread
    /// When the newest input is a candle with no usable spread and the book was last updated before
    /// it closed, the book's sides stand only while they still bracket the candle's close: bid at
    /// or below it, ask at or above it. A close outside them means the market has moved past the
    /// book, so the snapshot drops both sides rather than price a taker, a marketability check or a
    /// post-only order against a book that no longer describes it. A taker then fills at the close,
    /// and the venue reads the book's depth as unknown. The `Processor` logs the drop,
    /// rate-limited, when the candle or the book that causes it arrives.
    ///
    /// Age alone does not drop a book: a quiet book can stay right for a long time, and on a
    /// connector that stamps its book from the host clock, a candle can close after a book that
    /// is still current, by clock skew alone. A book that still brackets the close keeps its
    /// sides, however old. So a book that is old but still brackets the close prices a taker at
    /// its touch, which may be wider or narrower than the market's spread at the close.
    fn market_snapshot(&self) -> MarketSnapshot {
        let newest = self.newest();
        let last_price = newest.map(Newest::price);
        match self.sides(newest) {
            Sides::Candle(quoted) => quoted,
            Sides::Book => MarketSnapshot {
                best_bid: self.l1.best_bid.map(|level| level.price),
                best_ask: self.l1.best_ask.map(|level| level.price),
                last_price,
            },
            Sides::Dropped => MarketSnapshot::from_last_price(last_price),
        }
    }

    /// Restates each input held from before the split, prices divided by `ratio` and sizes
    /// multiplied by it: the last trade and the L1 book where stamped before `effective_time`, and
    /// the candle where it closed at `effective_time` or before.
    ///
    /// An input the restatement would overflow is dropped with a warning, leaving
    /// [`price`](Self::price) to the others: no price is better than one on the wrong scale.
    ///
    /// # Known limitation
    /// The split itself is not remembered. An observation from before the split that is processed
    /// *after* it (a trade delivered late, or a bar closing at `effective_time` itself, which a
    /// backtest shows the engine after the split) is held as it came, on the old scale, until a
    /// newer one replaces it.
    fn apply_split(
        &mut self,
        ratio: SplitRatio,
        _: SplitRoundingPolicy,
        effective_time: Timestamp,
    ) {
        if let Some(last) = &mut self.last_traded_price
            && last.time < effective_time
        {
            match last.value.checked_div(ratio.get()) {
                Some(price) => last.value = price,
                None => {
                    warn_dropped_at_split("last trade", ratio);
                    self.last_traded_price = None;
                }
            }
        }
        if self.l1.last_update_time < effective_time {
            match self.l1.after_split(ratio) {
                Some(l1) => self.l1 = l1,
                None => {
                    warn_dropped_at_split("L1 book", ratio);
                    // The time stays, so an older book still cannot replace this one.
                    self.l1.best_bid = None;
                    self.l1.best_ask = None;
                }
            }
        }
        if let Some(candle) = self.candle
            && candle.close_time <= effective_time
        {
            self.candle = candle.after_split(ratio);
            if self.candle.is_none() {
                warn_dropped_at_split("candle", ratio);
            }
        }
    }

    /// Takes each input back from `before`, exactly, unless a newer one has replaced it since the
    /// split. An input the split dropped, as it overflowed, is taken back too. With no `before`,
    /// it changes nothing: what it holds came since a restore, or from `instrument_data_init`, and
    /// stays.
    fn undo_split(&mut self, before: Option<Self>, _: SplitRatio, _: Timestamp) {
        let Some(before) = before else {
            return;
        };
        let time = |trade: &Option<Timed<Decimal>>| trade.as_ref().map(|trade| trade.time);
        if outlived_split(
            time(&self.last_traded_price),
            time(&before.last_traded_price),
        ) {
            self.last_traded_price = before.last_traded_price;
        }
        // A book the split dropped keeps its time.
        if self.l1.last_update_time == before.l1.last_update_time {
            self.l1 = before.l1;
        }
        let time = |candle: Option<Candle>| candle.map(|candle| candle.close_time);
        if outlived_split(time(self.candle), time(before.candle)) {
            self.candle = before.candle;
        }
    }
}

/// Whether an input held with the time `held` is still the one held with the time `before` when a
/// split restated it, where only a newer input replaces one. Also if none is held: the split then
/// dropped it, or there was none.
fn outlived_split(held: Option<Timestamp>, before: Option<Timestamp>) -> bool {
    held.is_none() || held == before
}

/// Log that [`DefaultInstrumentMarketData`] dropped `input` at a split, because it overflowed
/// [`Decimal`] on the new scale. Not rate-limited: a split is rare, and this rarer.
fn warn_dropped_at_split(input: &'static str, ratio: SplitRatio) {
    tracing::warn!(
        input,
        %ratio,
        "dropping a market input held from before a stock split: restating it overflows Decimal. \
         The instrument is priced from its other inputs, if any, until a newer one arrives"
    );
}

/// Lookahead candles dropped by [`DefaultInstrumentMarketData`] in this process.
///
/// Rate-limits the warning that accompanies the drop. A mis-stamped producer is not a one-off — it
/// stamps every bar the same way — so an unconditional `warn!` is one line per candle, millions of
/// them on a large backtest. Logging on the 1st, 2nd, 4th, 8th … occurrence keeps the condition
/// observable, which is the entire reason it is logged (`Processor::Audit` is `()` here, so there
/// is no error channel to use instead), at a logarithmic number of lines. The running total rides
/// along on each line, so a reader can see the true scale from any one of them.
///
/// Process-global rather than per-instrument: `InstrumentKey` carries no bound this impl could key
/// a map on, which is the same reason the warning cannot name the instrument it came from.
static LOOKAHEAD_CANDLES_DROPPED: AtomicU64 = AtomicU64::new(0);

/// Candles whose spread [`DefaultInstrumentMarketData`] read as unknown because it was below zero,
/// or too wide to quote around the close, in this process. Rate-limits their warning, as
/// [`LOOKAHEAD_CANDLES_DROPPED`] does.
static INVALID_CANDLE_SPREADS_IGNORED: AtomicU64 = AtomicU64::new(0);

/// Candles [`DefaultInstrumentMarketData`] dropped because one of another timeframe closing at the
/// same instant came first, in this process. Rate-limits their warning, as
/// [`LOOKAHEAD_CANDLES_DROPPED`] does.
static SHADOWED_CANDLES_DROPPED: AtomicU64 = AtomicU64::new(0);

/// Candles or books after which [`DefaultInstrumentMarketData`] dropped an older L1 book's sides
/// from its market snapshot, because the candle gave no usable spread and its close fell outside
/// them, in this process. Rate-limits their warning, as [`LOOKAHEAD_CANDLES_DROPPED`] does.
static BOOK_SIDES_DROPPED: AtomicU64 = AtomicU64::new(0);

/// How many market events of a [`DataKind`] the crate does not handle yet have been ignored,
/// process-wide; see [`warn_unhandled_kind`].
static UNHANDLED_KINDS_IGNORED: AtomicU64 = AtomicU64::new(0);

/// Log, rate-limited, that `site` ignored an event of a [`DataKind`] it does not handle.
///
/// [`DataKind`] is `#[non_exhaustive]`, so a `match` on it here needs a wildcard arm, and a kind
/// added later reaches that arm without a compile error to prompt the edit. The warning makes
/// that observable instead: it names the kind, on the 1st, 2nd, 4th, 8th … such event, with the
/// running total.
pub(crate) fn warn_unhandled_kind(site: &str, kind: &DataKind) {
    if let Some(ignored) = crate::logging::rate_limited(&UNHANDLED_KINDS_IGNORED) {
        tracing::warn!(
            site,
            kind = kind.kind_name(),
            ignored,
            "ignoring a market data kind this build does not handle; the match on DataKind needs \
             an arm for it. This warning is rate-limited; `ignored` is the running total for the \
             process"
        );
    }
}

impl DefaultInstrumentMarketData {
    /// The newest price input, which [`price`](InstrumentDataState::price) comes from: the candle
    /// where it is the only input or closes strictly after the tick input's instant, else the
    /// tick input. An exact tie goes to the tick, since `close_time` is the exclusive period end
    /// and an observation stamped at that instant belongs to the next period.
    ///
    /// The tick input is the L1 book where it has a mid, else the last trade: fixed precedence,
    /// not recency. It is evaluated once here, so its callers share one reading of it.
    fn newest(&self) -> Option<Newest<'_>> {
        // A book that has a mid wins outright, and a book with nothing to say (one-sided, or never
        // received) falls through to the last trade.
        let tick = self
            .l1_price()
            .map(|price| (self.l1.last_update_time, price))
            .or_else(|| self.last_traded_price.map(|last| (last.time, last.value)));
        match (self.candle.as_ref(), tick) {
            (Some(candle), Some((tick_time, _))) if candle.close_time > tick_time => {
                Some(Newest::Candle(candle))
            }
            (Some(candle), None) => Some(Newest::Candle(candle)),
            (_, Some((_, price))) => Some(Newest::Tick(price)),
            (None, None) => None,
        }
    }

    /// Whether [`market_snapshot`](InstrumentDataState::market_snapshot) shows the L1 book's
    /// sides, so the book's sizes describe them. Not where a candle's
    /// [`spread`](Candle::spread) gives the sides, or where the book's sides were dropped beside a
    /// newer candle whose close they no longer bracket.
    pub(crate) fn shows_book_sides(&self) -> bool {
        let Some(candle) = self.candle.as_ref() else {
            return true;
        };
        // A candle with no spread beside a book that still describes the market at its close
        // leaves the book's sides whichever input is newest, so the common case of a bar feed
        // with a book that keeps up decides without evaluating the tick input.
        (candle.spread.is_none() && self.book_describes_market_at(candle))
            || matches!(self.sides(self.newest()), Sides::Book)
    }

    /// Log, rate-limited, that [`market_snapshot`](InstrumentDataState::market_snapshot) now
    /// drops the L1 book's sides beside the held candle. Called once either input changes.
    fn warn_if_book_sides_dropped(&self, exchange: &ExchangeId) {
        let Some(candle) = self.candle.as_ref() else {
            return;
        };
        // The bracket test first: two comparisons, where `sides` builds the candle's quote and
        // the book's mid. It is false whenever `sides` can answer `Dropped`.
        if self.book_describes_market_at(candle)
            || !matches!(self.sides(self.newest()), Sides::Dropped)
        {
            return;
        }
        // A bar feed that follows a book which stopped updating drops it on every candle that
        // closes outside it.
        if let Some(dropped) = crate::logging::rate_limited(&BOOK_SIDES_DROPPED) {
            tracing::warn!(
                %exchange,
                close_time = %candle.close_time,
                close = %candle.close,
                book_time = %self.l1.last_update_time,
                best_bid = ?self.l1.best_bid.map(|level| level.price),
                best_ask = ?self.l1.best_ask.map(|level| level.price),
                dropped,
                "candle with no usable spread closes outside the bid and ask of an L1 book older \
                 than it: the market snapshot drops the book's sides, so a taker fills at the \
                 close and the book's depth is unknown, until a book stamped at or after the \
                 candle's close, or one that brackets it, arrives, a later candle closes inside \
                 the book, or one gives a spread. This warning is rate-limited; `dropped` is the \
                 running total for the process"
            );
        }
    }

    /// Where [`market_snapshot`](InstrumentDataState::market_snapshot)'s sides come from, given
    /// the [`newest`](Self::newest) price input.
    fn sides(&self, newest: Option<Newest<'_>>) -> Sides {
        let Some(Newest::Candle(candle)) = newest else {
            return Sides::Book;
        };
        // A one-sided book has no mid, so `newest` ranked the candle against the last trade
        // instead, and the book may be the newer input. A book stamped at the close belongs to the
        // next period, as in `newest`.
        if self.l1.last_update_time >= candle.close_time {
            return Sides::Book;
        }
        if let Some(quoted) = candle_quote(candle) {
            return Sides::Candle(quoted);
        }
        if self.book_describes_market_at(candle) {
            Sides::Book
        } else {
            Sides::Dropped
        }
    }

    /// Whether the L1 book still describes the market at `candle`'s close: it was updated at the
    /// close or later, or each side it has brackets the close (bid at or below, ask at or above).
    /// A book with no sides has nothing to drop, so it describes it too.
    fn book_describes_market_at(&self, candle: &Candle) -> bool {
        // The same boundary as in `sides` and `newest`: a book stamped at the close is newer.
        self.l1.last_update_time >= candle.close_time
            || (self.l1.best_bid.is_none_or(|bid| bid.price <= candle.close)
                && self.l1.best_ask.is_none_or(|ask| candle.close <= ask.price))
    }

    /// The [`OrderBookL1`]'s price contribution, or `None` if it has none to make.
    ///
    /// The volume-weighted mid-price, falling back to the plain mid when **both** best levels carry
    /// a zero amount. That is not a degenerate book: a feed publishing prices without sizes — a
    /// bulk export, an FX quote tape — produces it on every row, and the weighting is undefined
    /// there while the mid is perfectly well defined. Without the fallback such a feed would mark no
    /// position at all.
    fn l1_price(&self) -> Option<Decimal> {
        self.l1
            .volume_weighed_mid_price()
            .or_else(|| self.l1.mid_price())
    }
}

/// The newest price input of a [`DefaultInstrumentMarketData`]; see
/// [`newest`](DefaultInstrumentMarketData::newest).
#[derive(Debug, Clone, Copy)]
enum Newest<'a> {
    /// A candle, newer than any tick input.
    Candle(&'a Candle),
    /// The tick input's price: the L1 book's mid, else the last trade.
    Tick(Decimal),
}

impl Newest<'_> {
    fn price(self) -> Decimal {
        match self {
            Self::Candle(candle) => candle.close,
            Self::Tick(price) => price,
        }
    }
}

/// Where a [`DefaultInstrumentMarketData`]'s market snapshot takes its bid and ask from; see
/// [`sides`](DefaultInstrumentMarketData::sides).
#[derive(Debug, Clone, Copy)]
enum Sides {
    /// The L1 book's, which may have none.
    Book,
    /// The newest candle's [`spread`](Candle::spread), quoted around its close.
    Candle(MarketSnapshot),
    /// None: the newest input is a candle with no usable spread, closing after the book and outside
    /// its sides, so the book no longer describes the market.
    Dropped,
}

/// The market `candle`'s [`spread`](Candle::spread) quotes around its close, or `None` where it
/// gives no spread or one that describes no market.
fn candle_quote(candle: &Candle) -> Option<MarketSnapshot> {
    candle
        .spread
        .and_then(|spread| MarketSnapshot::quoted_around(candle.close, spread))
}

impl<InstrumentKey> Processor<&MarketEvent<InstrumentKey, DataKind>>
    for DefaultInstrumentMarketData
{
    type Audit = ();

    /// Apply a market event, ignoring any that is older than what is already held.
    ///
    /// A candle whose `close_time` is **ahead of its own `time_exchange`** is dropped with a
    /// warning rather than applied: it would mark positions with the outcome of a period the
    /// engine's clock says is still open. Every in-tree candle producer sets the two fields to the
    /// same value, so this can only fire on a third-party producer — see the `DataKind::Candle`
    /// arm, which also records what it does *not* catch. Every such candle is dropped, but the
    /// warning is rate-limited by a
    /// counter shared by **every instance of this type in the process**: on a multi-instrument run
    /// the power-of-two cadence and the `dropped` total on the line count drops across all of them
    /// combined, so neither is scoped to the exchange the line does name.
    ///
    /// Every kind is matched by name, each excluded one with why it is not a price input: a
    /// catch-all is how `DataKind::Candle` went unhandled here for as long as it did. `DataKind`
    /// is `#[non_exhaustive]`, so the match still needs a wildcard arm, and a kind added later
    /// compiles without prompting an edit here; the wildcard arm warns instead
    /// (rate-limited, naming the kind).
    fn process(&mut self, event: &MarketEvent<InstrumentKey, DataKind>) -> Self::Audit {
        match &event.kind {
            DataKind::Trade(trade) => {
                if self.takes_trade(event.time_exchange) {
                    self.last_traded_price
                        .replace(Timed::new(trade.price, event.time_exchange));
                }
            }
            // Ordered on the payload's `last_update_time`, not `event.time_exchange`, for the same
            // reason as the candle below: that is the field `price()` reads, so keying the guard on
            // anything else would let the two disagree.
            //
            // NOT every in-tree producer stamps this from the venue: Binance Spot's `bookTicker` and
            // IBKR's tick stream publish no book instant, so those connectors fill it from the host
            // clock (see `OrderBookL1::last_update_time`). That is why `price()` no longer ranks
            // this field against a trade's venue stamp. It still orders books against each other
            // here, which is sound — one connector's books all carry the same clock.
            DataKind::OrderBookL1(l1) => {
                if self.takes_l1(l1) {
                    self.l1 = l1.clone();
                    // A book older than the held candle can arrive after it (a host clock behind
                    // the venue's, or delivery out of order), and drop its own sides.
                    self.warn_if_book_sides_dropped(&event.exchange);
                }
            }
            // Ordered on `close_time`, not `event.time_exchange`, so the staleness guard and
            // `price()`'s precedence rule key on the same instant. A well-formed producer sets
            // `time_exchange` to `close_time` anyway (see `Candle`'s docs); keying on the payload
            // means a producer that does not cannot desynchronise the two.
            //
            // But that same freedom is a lookahead hole, and the reason for the first guard below.
            // The merge and the engine clock key on `time_exchange`, while everything here keys on
            // `close_time`, so a producer stamping `time_exchange` with the bar's OPEN — an easy
            // and plausible mistake, since that is the timestamp most venues put in the bar record
            // — hands the engine a close price for a period that, by the engine's own clock, has
            // not finished. A strategy would then trade the whole bar on its own outcome. Unlike
            // the L1 arm above, this is not physically impossible input: `close_time` is a computed
            // boundary, not an observed instant, so nothing about the wire format prevents it.
            //
            // Dropped rather than clamped or accepted: there is no correct price to salvage, and a
            // clamp would silently paper over a mis-stamped feed. `process` has no error channel
            // (`Audit = ()`), so the warning is what makes it observable.
            //
            // Reachable only from OUTSIDE this workspace, and worth knowing before trusting it.
            // Every in-tree candle producer sets `time_exchange = close_time` by construction —
            // `lse::parquet`, `databento::transformer` and `massive::transformer` all do — so the
            // two fields are the same value and this comparison cannot fire on any feed this repo
            // ships. It guards a third-party `Processor` input, which is exactly what a public
            // library should guard, but it is not a check on our own transformers.
            //
            // Nor is it a general lookahead check. It compares two fields of one event, so it
            // catches only a producer that disagrees with itself. A producer that derives
            // `close_time` from a wrong bar period and stamps `time_exchange` with that same wrong
            // value — declaring a daily interval over a file of one-minute bars, say — passes here
            // and still injects lookahead. That class has to be caught where the period is
            // declared, not here.
            DataKind::Candle(candle) => {
                if candle.close_time > event.time_exchange {
                    // Rate-limited: see `LOOKAHEAD_CANDLES_DROPPED`. The drop itself is
                    // unconditional; only the line about it is thinned out.
                    if let Some(dropped) = crate::logging::rate_limited(&LOOKAHEAD_CANDLES_DROPPED)
                    {
                        // No instrument field: `InstrumentKey` is unbounded here, and narrowing
                        // this impl to `Debug` keys to name it in a log would be a breaking change
                        // for a downstream key type. The exchange and the two instants identify the
                        // mis-stamped producer, which is what the reader needs to act on.
                        tracing::warn!(
                            exchange = %event.exchange,
                            close_time = %candle.close_time,
                            time_exchange = %event.time_exchange,
                            dropped,
                            "dropping candle closing after its own time_exchange: the producer is \
                             stamping the event before the period it describes has ended, which \
                             would inject lookahead. This warning is rate-limited; `dropped` is \
                             the running total for the process"
                        );
                    }
                } else if self.takes_candle(candle, event.time_exchange) {
                    if candle.spread.is_some_and(|spread| {
                        MarketSnapshot::quoted_around(candle.close, spread).is_none()
                    }) {
                        // Rate-limited like the lookahead drop above. The candle is kept: its
                        // prices stand, and only its spread is read as unknown.
                        if let Some(ignored) =
                            crate::logging::rate_limited(&INVALID_CANDLE_SPREADS_IGNORED)
                        {
                            tracing::warn!(
                                exchange = %event.exchange,
                                close_time = %candle.close_time,
                                spread = %candle.spread.unwrap_or_default(),
                                ignored,
                                "candle carries a bid/ask spread below zero, which describes no \
                                 market, or too wide to quote around its close: its spread is \
                                 read as unknown. This warning is rate-limited; `ignored` is the \
                                 running total for the process"
                            );
                        }
                    }
                    self.candle = Some(*candle);
                    self.warn_if_book_sides_dropped(&event.exchange);
                } else if self.shadows_candle(candle, event.time_exchange)
                    && let Some(dropped) = crate::logging::rate_limited(&SHADOWED_CANDLES_DROPPED)
                {
                    tracing::warn!(
                        exchange = %event.exchange,
                        close_time = %candle.close_time,
                        period = ?candle.period,
                        kept = ?self.candle.and_then(|current| current.period),
                        dropped,
                        "dropping candle from the market state: one of another timeframe closing \
                         at the same instant is already held, and this state holds one candle. A \
                         strategy that needs both must keep them in its own instrument state. A \
                         simulated venue keeps a state of this kind too, so it also logs this, \
                         though the venue is still given both and leaves out what one repeats of \
                         the other. This warning is rate-limited; `dropped` is the running total \
                         for the process"
                    );
                }
            }
            // L2 depth is excluded, not overlooked. Deriving a mid-price from a full book is a real
            // gap (named in `InstrumentDataState::price`'s docs), but satisfying this struct's
            // `Hash` derive would mean threading `Hash` through the entire order book type chain —
            // invasive, and hashing a depth book is close to meaningless. Tracked separately.
            DataKind::OrderBook(_) => {}
            // A liquidation is a FORCED fill at a potentially dislocated price, not a market
            // consensus. Feeding it to `price()` would corrupt `pnl_unrealised`, which is
            // recomputed from that price on every market event. "Handle every variant" is actively
            // wrong here.
            DataKind::Liquidation(_) => {}
            // Greeks are risk sensitivities, not a price, and belong in a dedicated option state
            // rather than a struct cloned per-instrument for every non-option user.
            DataKind::OptionGreeks(_) => {}
            // A trading status says whether the price can be traded, not what it is. This simple
            // state does not track it; a strategy that acts on halts keeps it itself.
            DataKind::TradingStatus(_) => {}
            // A price band bounds where the price may trade, not where it is.
            DataKind::PriceBand(_) => {}
            // `DataKind` is `#[non_exhaustive]`: a kind added later carries no price this state
            // reads until it is handled above, and says so.
            kind => warn_unhandled_kind("DefaultInstrumentMarketData::process", kind),
        }
    }
}

impl<ExchangeKey, AssetKey, InstrumentKey>
    Processor<&AccountEvent<ExchangeKey, AssetKey, InstrumentKey>> for DefaultInstrumentMarketData
{
    type Audit = ();

    fn process(&mut self, _: &AccountEvent<ExchangeKey, AssetKey, InstrumentKey>) -> Self::Audit {}
}

impl<ExchangeKey, InstrumentKey> InFlightRequestRecorder<ExchangeKey, InstrumentKey>
    for DefaultInstrumentMarketData
{
    fn record_in_flight_cancel(
        &mut self,
        _: &OrderRequestCancel<ExchangeKey, InstrumentKey>,
        _: Timestamp,
    ) {
    }

    fn record_in_flight_open(
        &mut self,
        _: &OrderRequestOpen<ExchangeKey, InstrumentKey>,
        _: Timestamp,
    ) {
    }

    fn record_in_flight_amend(
        &mut self,
        _: &OrderRequestAmend<ExchangeKey, InstrumentKey>,
        _: Timestamp,
    ) {
    }
}

/// [`InstrumentDataState`] for an option contract: everything [`DefaultInstrumentMarketData`]
/// tracks, plus the contract's most recent [`OptionGreeks`].
///
/// Greeks are risk sensitivities rather than a price, so they never reach
/// [`price`](InstrumentDataState::price) — marking is delegated unchanged to
/// [`market`](Self::market). This is the dedicated state that type's
/// [`Processor`] impl defers [`DataKind::OptionGreeks`] to, kept separate so non-option users do
/// not clone a greeks field per instrument.
///
/// # ⚠️ Greeks here are only as fresh as their source
/// [`greeks`](Self::greeks) carries the instant it was stamped with, and **nothing ages it out**.
/// Some sources publish greeks only when the contract trades — the London Strategic Edge options
/// feed is one, and it has no snapshot to fall back on — so on an illiquid strike the value held
/// here can be days or weeks old, and a contract that has not traded since the state was built
/// holds `None` however long it has been held. Check [`Timed::time`] against the engine clock
/// before treating it as a current risk figure; this state does not make that judgement for you.
///
/// # Which greeks events update it
/// The newest by `time_exchange`, with a tie going to the event processed later — some sources
/// stamp at whole-second granularity, so several updates for one contract can share an instant
/// and arrival order is the only sequencing left. An event carrying no greek at all
/// ([`OptionGreeks::has_any_greek`] is `false`) is ignored rather than allowed to replace a real
/// value with an empty one: a source that could not compute greeks for one update has said nothing
/// about the contract, and the previous value keeps its own, older, stamp.
#[derive(Debug, Clone, PartialEq, Default, Deserialize, Serialize)]
pub struct OptionInstrumentMarketData {
    pub market: DefaultInstrumentMarketData,
    pub greeks: Option<Timed<OptionGreeks>>,
}

impl OptionInstrumentMarketData {
    /// The most recent greeks and the instant they were stamped with, if any have arrived.
    #[must_use]
    pub fn greeks(&self) -> Option<&Timed<OptionGreeks>> {
        self.greeks.as_ref()
    }
}

impl InstrumentDataState for OptionInstrumentMarketData {
    type MarketEventKind = DataKind;

    /// Delegates to [`DefaultInstrumentMarketData::price`]; greeks never contribute a price.
    fn price(&self) -> Option<Decimal> {
        self.market.price()
    }

    fn market_snapshot(&self) -> MarketSnapshot {
        self.market.market_snapshot()
    }

    /// Restates [`market`](Self::market) as [`DefaultInstrumentMarketData`] does, and the greeks
    /// where stamped before `effective_time`, with [`OptionGreeks::after_split`]. They keep their
    /// stamp.
    fn apply_split(
        &mut self,
        ratio: SplitRatio,
        policy: SplitRoundingPolicy,
        effective_time: Timestamp,
    ) {
        self.market.apply_split(ratio, policy, effective_time);
        if let Some(greeks) = &mut self.greeks
            && greeks.time < effective_time
        {
            greeks.value = greeks.value.after_split(ratio);
        }
    }

    /// Undoes the split of [`market`](Self::market) as [`DefaultInstrumentMarketData`] does, and
    /// takes the greeks back from `before` unless some of another time have replaced them.
    fn undo_split(&mut self, before: Option<Self>, ratio: SplitRatio, effective_time: Timestamp) {
        let Some(before) = before else {
            return self.market.undo_split(None, ratio, effective_time);
        };
        self.market
            .undo_split(Some(before.market), ratio, effective_time);
        let time = |greeks: &Option<Timed<OptionGreeks>>| greeks.as_ref().map(|held| held.time);
        // Greeks of the same time do replace those held. Taking back the earlier of two for one
        // instant is on the right scale, which keeping restated ones would not be.
        if outlived_split(time(&self.greeks), time(&before.greeks)) {
            self.greeks = before.greeks;
        }
    }
}

impl<InstrumentKey> Processor<&MarketEvent<InstrumentKey, DataKind>>
    for OptionInstrumentMarketData
{
    type Audit = ();

    fn process(&mut self, event: &MarketEvent<InstrumentKey, DataKind>) -> Self::Audit {
        if let DataKind::OptionGreeks(greeks) = &event.kind {
            if greeks.has_any_greek()
                && self
                    .greeks
                    .as_ref()
                    .is_none_or(|held| held.time <= event.time_exchange)
            {
                self.greeks = Some(Timed::new(greeks.clone(), event.time_exchange));
            }
        } else {
            self.market.process(event);
        }
    }
}

impl<ExchangeKey, AssetKey, InstrumentKey>
    Processor<&AccountEvent<ExchangeKey, AssetKey, InstrumentKey>> for OptionInstrumentMarketData
{
    type Audit = ();

    fn process(
        &mut self,
        event: &AccountEvent<ExchangeKey, AssetKey, InstrumentKey>,
    ) -> Self::Audit {
        self.market.process(event);
    }
}

impl<ExchangeKey, InstrumentKey> InFlightRequestRecorder<ExchangeKey, InstrumentKey>
    for OptionInstrumentMarketData
{
    fn record_in_flight_cancel(
        &mut self,
        request: &OrderRequestCancel<ExchangeKey, InstrumentKey>,
        time_sent: Timestamp,
    ) {
        self.market.record_in_flight_cancel(request, time_sent);
    }

    fn record_in_flight_open(
        &mut self,
        request: &OrderRequestOpen<ExchangeKey, InstrumentKey>,
        time_sent: Timestamp,
    ) {
        self.market.record_in_flight_open(request, time_sent);
    }

    fn record_in_flight_amend(
        &mut self,
        request: &OrderRequestAmend<ExchangeKey, InstrumentKey>,
        time_sent: Timestamp,
    ) {
        self.market.record_in_flight_amend(request, time_sent);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panicking on a bad fixture is acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use rustrade_data::{
        books::Level,
        subscription::{liquidation::Liquidation, trade::PublicTrade},
    };
    use rustrade_instrument::{Side, instrument::InstrumentIndex};
    use std::sync::atomic::Ordering;

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_second(secs).unwrap()
    }

    fn event(time: Timestamp, kind: DataKind) -> MarketEvent<InstrumentIndex, DataKind> {
        MarketEvent {
            time_exchange: time,
            time_received: time,
            exchange: rustrade_instrument::exchange::ExchangeId::BinanceSpot,
            instrument: InstrumentIndex::new(0),
            kind,
        }
    }

    fn trade(price: Decimal) -> DataKind {
        DataKind::Trade(PublicTrade {
            id: "1".into(),
            price,
            amount: dec!(1),
            side: Some(Side::Buy),
        })
    }

    /// A candle closing at `close_time` with `close` as its close price.
    fn candle(close_time: Timestamp, close: Decimal) -> DataKind {
        DataKind::Candle(
            Candle::new(close_time, close, close, close, close)
                .with_volume(Some(dec!(1)))
                .with_trade_count(Some(1)),
        )
    }

    /// An L1 with a symmetric book, so the volume-weighted mid-price is exactly `price`.
    ///
    /// `last_update_time` is passed explicitly because it — not the wrapping event's
    /// `time_exchange` — is what both the staleness guard and `price()` order on.
    fn l1(last_update_time: Timestamp, price: Decimal) -> DataKind {
        DataKind::OrderBookL1(OrderBookL1 {
            last_update_time,
            best_bid: Some(Level::new(price, dec!(1))),
            best_ask: Some(Level::new(price, dec!(1))),
        })
    }

    /// A two-sided book carrying prices but **no sizes** — what a bulk export or an FX quote tape
    /// publishes. The volume-weighted mid is undefined; the plain mid is `(bid + ask) / 2`.
    fn l1_without_sizes(last_update_time: Timestamp, bid: Decimal, ask: Decimal) -> DataKind {
        DataKind::OrderBookL1(OrderBookL1 {
            last_update_time,
            best_bid: Some(Level::new(bid, Decimal::ZERO)),
            best_ask: Some(Level::new(ask, Decimal::ZERO)),
        })
    }

    /// A candle closing at `close_time` at `close`, with a bid/ask `spread` at its close.
    fn candle_with_spread(close_time: Timestamp, close: Decimal, spread: Decimal) -> DataKind {
        let DataKind::Candle(candle) = candle(close_time, close) else {
            unreachable!("`candle` builds a candle")
        };
        DataKind::Candle(candle.with_spread(Some(spread)))
    }

    #[test]
    fn a_candle_that_gives_its_spread_quotes_the_market_around_its_close() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(
            at(10),
            candle_with_spread(at(10), dec!(100), dec!(2)),
        ));

        assert_eq!(
            data.market_snapshot(),
            MarketSnapshot::new(Some(dec!(99)), Some(dec!(101)), Some(dec!(100)))
        );
    }

    /// The sides come from whichever input `price` comes from: a candle closing after the book
    /// replaces its sides with its spread's, and a book at the candle's close or later keeps its
    /// own.
    #[test]
    fn a_candle_s_spread_quotes_the_market_only_while_the_candle_is_the_newest_input() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(5), l1_without_sizes(at(5), dec!(97), dec!(99))));
        data.process(&event(
            at(10),
            candle_with_spread(at(10), dec!(100), dec!(2)),
        ));
        assert_eq!(
            data.market_snapshot(),
            MarketSnapshot::new(Some(dec!(99)), Some(dec!(101)), Some(dec!(100))),
            "the candle closed after the book"
        );

        // A tie goes to the book, as for `price`.
        data.process(&event(
            at(10),
            l1_without_sizes(at(10), dec!(99.5), dec!(100.5)),
        ));
        assert_eq!(
            data.market_snapshot(),
            MarketSnapshot::new(Some(dec!(99.5)), Some(dec!(100.5)), Some(dec!(100))),
            "the book is as new as the candle"
        );
    }

    /// A candle whose spread gives the sides drops nothing, however far outside an older book it
    /// closes, so it logs no drop.
    #[test]
    fn a_candle_with_a_spread_closing_outside_an_older_book_logs_no_drop() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(1), l1_without_sizes(at(1), dec!(97), dec!(99))));
        // Many candles, since a drop counted here would log only on the shared counter's powers
        // of two: the same 4096 cap as the warning tests below.
        for second in 2..=4096 {
            let ((), logs) = rustrade_instrument::test_utils::logs::capture(|| {
                data.process(&event(
                    at(second),
                    candle_with_spread(at(second), dec!(100), dec!(2)),
                ));
            });
            assert!(logs.is_empty(), "{second}: {logs:?}");
        }
        assert!(!data.shows_book_sides());
        assert_eq!(
            data.market_snapshot(),
            MarketSnapshot::new(Some(dec!(99)), Some(dec!(101)), Some(dec!(100)))
        );
    }

    /// A candle with no spread says nothing about the book's sides, which stand beside the
    /// candle's close while they bracket it, bounds included, however old the book is.
    #[test]
    fn a_candle_without_a_spread_closing_inside_the_book_leaves_its_sides() {
        for close in [dec!(97), dec!(98), dec!(99)] {
            let mut data = DefaultInstrumentMarketData::default();
            data.process(&event(at(5), l1_without_sizes(at(5), dec!(97), dec!(99))));
            let ((), logs) = rustrade_instrument::test_utils::logs::capture(|| {
                data.process(&event(at(86_400), candle(at(86_400), close)));
            });

            assert_eq!(
                data.market_snapshot(),
                MarketSnapshot::new(Some(dec!(97)), Some(dec!(99)), Some(close)),
                "{close}"
            );
            assert!(data.shows_book_sides(), "{close}");
            assert!(logs.is_empty(), "{close}: {logs:?}");
        }
    }

    /// A newer candle with no spread closing outside the older book's sides says the market has
    /// moved past the book: the snapshot drops both sides, and the process is told.
    #[test]
    fn a_candle_without_a_spread_closing_outside_an_older_book_drops_its_sides_and_says_so() {
        for close in [dec!(96.99), dec!(99.01)] {
            let mut data = DefaultInstrumentMarketData::default();
            data.process(&event(at(5), l1_without_sizes(at(5), dec!(97), dec!(99))));
            data.process(&event(at(10), candle(at(10), close)));

            assert_eq!(
                data.market_snapshot(),
                MarketSnapshot::from_last_price(Some(close)),
                "{close}"
            );
            assert!(!data.shows_book_sides(), "{close}");
        }

        // The warning is rate-limited by a counter every test in this binary shares, logging on
        // its 1st, 2nd, 4th … drop, so any one drop here may fall between two lines. Drop until
        // one is logged: from a count c, the next power of two is at most c drops away, and other
        // tests drop only a handful of times, so the cap is never reached.
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(5), l1_without_sizes(at(5), dec!(97), dec!(99))));
        let logged = (1..=4096).any(|second| {
            let ((), logs) = rustrade_instrument::test_utils::logs::capture(|| {
                data.process(&event(at(5 + second), candle(at(5 + second), dec!(100))));
            });
            logs.iter().any(|logged| {
                logged
                    .message()
                    .contains("closes outside the bid and ask of an L1 book older")
            })
        });
        assert!(logged, "4096 drops logged no warning");
    }

    /// A book older than the held candle can arrive after it, as from a host clock behind the
    /// venue's: if it does not bracket the close, it drops its own sides, and says so.
    #[test]
    fn a_book_older_than_the_candle_arriving_after_it_drops_its_sides_and_says_so() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(9_000), candle(at(9_000), dec!(100))));
        data.process(&event(at(1), l1_without_sizes(at(1), dec!(97), dec!(99))));
        assert_eq!(
            data.market_snapshot(),
            MarketSnapshot::from_last_price(Some(dec!(100)))
        );
        assert!(!data.shows_book_sides());

        // Rate-limited on the shared counter, as in the candle case above: books keep arriving
        // until one drop is logged. Each is newer than the last and still older than the candle.
        let logged = (2..=4096).any(|second| {
            let ((), logs) = rustrade_instrument::test_utils::logs::capture(|| {
                data.process(&event(
                    at(second),
                    l1_without_sizes(at(second), dec!(97), dec!(99)),
                ));
            });
            logs.iter().any(|logged| {
                logged
                    .message()
                    .contains("closes outside the bid and ask of an L1 book older")
            })
        });
        assert!(logged, "4095 books logged no warning");
    }

    /// The drop lasts only while that candle is the newest input: a newer book brings its sides
    /// back, and so does a later candle closing inside the old book.
    #[test]
    fn dropped_book_sides_return_with_a_newer_book_or_a_close_inside_the_book() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(5), l1_without_sizes(at(5), dec!(97), dec!(99))));
        data.process(&event(at(10), candle(at(10), dec!(100))));
        data.process(&event(at(20), candle(at(20), dec!(98))));
        assert_eq!(
            data.market_snapshot(),
            MarketSnapshot::new(Some(dec!(97)), Some(dec!(99)), Some(dec!(98))),
            "a later candle closes inside the old book"
        );

        data.process(&event(at(30), candle(at(30), dec!(100))));
        data.process(&event(
            at(30),
            l1_without_sizes(at(30), dec!(99.5), dec!(100.5)),
        ));
        assert_eq!(
            data.market_snapshot(),
            MarketSnapshot::new(Some(dec!(99.5)), Some(dec!(100.5)), Some(dec!(100))),
            "a book as new as the candle"
        );
    }

    /// A one-sided book newer than a candle with a spread keeps its own side, and the side it lacks
    /// stays missing: the older candle's quote gives neither.
    #[test]
    fn a_one_sided_book_newer_than_a_candle_with_a_spread_gives_the_sides() {
        let ask_only = |time, ask| {
            DataKind::OrderBookL1(OrderBookL1 {
                last_update_time: time,
                best_bid: None,
                best_ask: Some(Level::new(ask, dec!(1))),
            })
        };
        for (book_time, why) in [
            (at(20), "the book is newer than the candle"),
            (
                at(10),
                "a book stamped at the close belongs to the next period",
            ),
        ] {
            let mut data = DefaultInstrumentMarketData::default();
            data.process(&event(at(1), trade(dec!(100))));
            data.process(&event(
                at(10),
                candle_with_spread(at(10), dec!(100), dec!(2)),
            ));
            data.process(&event(book_time, ask_only(book_time, dec!(100.5))));

            assert_eq!(
                data.market_snapshot(),
                MarketSnapshot::new(None, Some(dec!(100.5)), Some(dec!(100))),
                "{why}"
            );
            assert!(data.shows_book_sides(), "{why}");
        }

        // A newer book with neither side quotes nothing, so no side stands.
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(
            at(10),
            candle_with_spread(at(10), dec!(100), dec!(2)),
        ));
        data.process(&event(
            at(20),
            DataKind::OrderBookL1(OrderBookL1 {
                last_update_time: at(20),
                best_bid: None,
                best_ask: None,
            }),
        ));
        assert_eq!(
            data.market_snapshot(),
            MarketSnapshot::new(None, None, Some(dec!(100))),
        );

        // Older than the candle, the book gives way to the candle's quote.
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(5), ask_only(at(5), dec!(100.5))));
        data.process(&event(
            at(10),
            candle_with_spread(at(10), dec!(100), dec!(2)),
        ));
        assert_eq!(
            data.market_snapshot(),
            MarketSnapshot::new(Some(dec!(99)), Some(dec!(101)), Some(dec!(100))),
        );
        assert!(!data.shows_book_sides());
    }

    /// A one-sided book has no mid, so the candle is ranked against the last trade instead. Its
    /// side is dropped only if the book is older than the candle as well, and the close is past
    /// that side.
    #[test]
    fn a_one_sided_book_s_side_is_dropped_only_when_older_than_the_candle_and_passed() {
        let one_sided = |time, bid| {
            DataKind::OrderBookL1(OrderBookL1 {
                last_update_time: time,
                best_bid: Some(Level::new(bid, dec!(1))),
                best_ask: None,
            })
        };
        for (book_time, bid, kept, why) in [
            (at(20), dec!(101), true, "the book is newer than the candle"),
            (
                at(10),
                dec!(101),
                true,
                "a book stamped at the close belongs to the next period",
            ),
            (at(5), dec!(99), true, "the close is above the bid"),
            (
                at(5),
                dec!(101),
                false,
                "an older book, and the close is below its bid",
            ),
        ] {
            let mut data = DefaultInstrumentMarketData::default();
            data.process(&event(at(1), trade(dec!(100))));
            data.process(&event(book_time, one_sided(book_time, bid)));
            data.process(&event(at(10), candle(at(10), dec!(100))));

            let expected = if kept { Some(bid) } else { None };
            assert_eq!(data.market_snapshot().best_bid, expected, "{why}");
            assert_eq!(data.market_snapshot().last_price, Some(dec!(100)), "{why}");
        }
    }

    /// A candle's spread is its own: the next candle without one leaves no spread standing at its
    /// close, rather than an earlier candle's spread around a new price.
    #[test]
    fn a_candle_without_a_spread_does_not_inherit_the_previous_candle_s() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(
            at(10),
            candle_with_spread(at(10), dec!(100), dec!(2)),
        ));
        data.process(&event(at(20), candle(at(20), dec!(110))));

        assert_eq!(
            data.market_snapshot(),
            MarketSnapshot::from_last_price(Some(dec!(110)))
        );
    }

    /// A spread below zero describes no market, and one too wide for `Decimal` quotes none: the
    /// candle's prices stand, its spread is read as unknown, and the process is told.
    #[test]
    fn a_candle_with_a_spread_that_quotes_no_market_prices_without_it_and_says_so() {
        for (close, spread) in [(dec!(100), dec!(-2)), (Decimal::MAX, dec!(2))] {
            let mut data = DefaultInstrumentMarketData::default();
            let ((), logs) = rustrade_instrument::test_utils::logs::capture(|| {
                data.process(&event(at(10), candle_with_spread(at(10), close, spread)));
            });

            assert_eq!(
                data.market_snapshot(),
                MarketSnapshot::from_last_price(Some(close)),
                "{spread}"
            );
            assert!(
                logs.iter()
                    .any(|logged| logged.message().contains("too wide to quote")),
                "{spread}: {logs:?}"
            );
        }
    }

    #[test]
    fn price_is_none_without_any_input() {
        assert_eq!(DefaultInstrumentMarketData::default().price(), None);
    }

    /// The compatibility claim `#[serde(default)]` on `candle` is here for: engine state written by
    /// a build predating that field still loads, with the absent field taking its `Default`.
    ///
    /// Pinned because the attribute is easy to drop in a refactor and nothing else would notice.
    /// Serde treats a missing key as a hard error even when the field is an `Option`, and deriving
    /// `Default` does not change that — without the attribute this is `missing field 'candle'`,
    /// and a persisted snapshot, audit replica or replay stream from an earlier version fails to
    /// load outright.
    #[test]
    fn state_written_before_the_candle_field_existed_still_deserialises() {
        // Exactly the pre-field shape: `candle` absent, everything else as it was written.
        let pre_candle = r#"{
            "l1": {
                "last_update_time": "2024-01-01T00:00:00Z",
                "best_bid": null,
                "best_ask": null
            },
            "last_traded_price": null
        }"#;

        let data: DefaultInstrumentMarketData = serde_json::from_str(pre_candle).unwrap();

        assert_eq!(data.candle, None);
        // The fields that *were* present still round-trip rather than being defaulted wholesale.
        assert_eq!(data.l1.last_update_time, at(1_704_067_200));
    }

    /// The other half of that choice: the default is per field, so a snapshot missing a field that
    /// predates `candle` is an error rather than a silent substitution.
    ///
    /// A container-level `#[serde(default)]` would load this as an epoch-stamped empty book, which
    /// `price()` reports as "no price yet" — indistinguishable from an instrument that simply has
    /// not ticked, and it would mark nothing for the rest of the run.
    #[test]
    fn a_snapshot_missing_the_book_is_rejected_rather_than_defaulted_to_an_empty_one() {
        let error =
            serde_json::from_str::<DefaultInstrumentMarketData>(r#"{ "last_traded_price": null }"#)
                .unwrap_err();

        assert!(error.to_string().contains("l1"), "{error}");
    }

    #[test]
    fn newest_l1_beats_older_candle_and_trade() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(10), trade(dec!(200))));
        data.process(&event(at(20), candle(at(20), dec!(300))));
        data.process(&event(at(30), l1(at(30), dec!(100))));

        assert_eq!(data.price(), Some(dec!(100)));
    }

    /// The failure this rule exists to prevent, applied to L1: on a mixed feed — a session of quote
    /// ticks, then a long run of bars, which one provider alone can produce — a book that stopped
    /// updating must not mark every position that follows it.
    #[test]
    fn stale_l1_does_not_shadow_fresh_candle() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(100), l1(at(100), dec!(100))));
        data.process(&event(at(86_500), candle(at(86_500), dec!(300))));

        assert_eq!(data.price(), Some(dec!(300)));
    }

    /// The deliberate counterpart to the candle case above, and the reason it is *not* symmetric.
    ///
    /// An L1 book and a trade are both tick-regime inputs, and their stamps routinely come from
    /// different clocks on one connector — Binance Spot's `bookTicker` publishes no venue instant,
    /// so its book carries a host stamp while its trades carry Binance's `T`. Ranking them by
    /// recency would decide the mark by that skew: a host 200 ms behind the venue flips essentially
    /// every mark from the book mid to the last trade, silently. L1 therefore wins outright,
    /// however old it is.
    ///
    /// The cost is stated in `price`'s "Known limitation": a frozen book shadows a live trade tape.
    /// That is a connector defect rather than a feed shape, which is the trade this rule makes.
    #[test]
    fn stale_l1_still_outranks_a_fresh_trade() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(100), l1(at(100), dec!(100))));
        data.process(&event(at(86_500), trade(dec!(200))));

        assert_eq!(data.price(), Some(dec!(100)));
    }

    /// The property the rule above exists for, stated directly: no timestamp a *trade* carries can
    /// change which source `price()` reads while a two-sided book is held. Sweeping the trade across
    /// both sides of the book's stamp — and onto it exactly — pins that the comparison is gone
    /// rather than merely currently favouring L1.
    #[test]
    fn no_trade_timestamp_can_displace_a_two_sided_book() {
        for trade_seconds in [1, 99, 100, 101, 86_400] {
            let mut data = DefaultInstrumentMarketData::default();
            data.process(&event(at(100), l1(at(100), dec!(100))));
            data.process(&event(at(trade_seconds), trade(dec!(200))));

            assert_eq!(
                data.price(),
                Some(dec!(100)),
                "a trade stamped at t={trade_seconds} must not displace the book mid"
            );
        }
    }

    /// At an exact tie the tick regime wins, which keeps an L1-only feed behaving exactly as it did
    /// before the other two inputs were considered. `close_time` is the exclusive period end, so a
    /// book stamped at that instant belongs to the next period and is the fresher observation.
    #[test]
    fn l1_wins_exact_tie_with_candle_and_trade() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(20), candle(at(20), dec!(300))));
        data.process(&event(at(20), trade(dec!(200))));
        data.process(&event(at(20), l1(at(20), dec!(100))));

        assert_eq!(data.price(), Some(dec!(100)));
    }

    /// A prices-only book must produce a price rather than a panic: `Decimal` division by the zero
    /// total size panics, and this book is what an export-driven backtest feeds in on every row.
    #[test]
    fn two_sided_l1_without_sizes_falls_back_to_plain_mid() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(
            at(10),
            l1_without_sizes(at(10), dec!(100), dec!(200)),
        ));

        assert_eq!(data.price(), Some(dec!(150)));
    }

    /// Half a book has no mid, so it contributes nothing and the other inputs stand.
    #[test]
    fn one_sided_l1_contributes_no_price() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(10), trade(dec!(200))));
        data.process(&event(
            at(20),
            DataKind::OrderBookL1(OrderBookL1 {
                last_update_time: at(20),
                best_bid: Some(Level::new(dec!(100), Decimal::ZERO)),
                best_ask: None,
            }),
        ));

        assert_eq!(data.price(), Some(dec!(200)));
    }

    #[test]
    fn stale_l1_does_not_replace_newer_stored_l1() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(30), l1(at(30), dec!(300))));
        data.process(&event(at(20), l1(at(20), dec!(999))));

        assert_eq!(data.l1.last_update_time, at(30));
        assert_eq!(data.price(), Some(dec!(300)));
    }

    #[test]
    fn newer_candle_beats_older_trade() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(10), trade(dec!(200))));
        data.process(&event(at(20), candle(at(20), dec!(300))));

        assert_eq!(data.price(), Some(dec!(300)));
    }

    #[test]
    fn newer_trade_beats_older_candle() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(20), candle(at(20), dec!(300))));
        data.process(&event(at(30), trade(dec!(200))));

        assert_eq!(data.price(), Some(dec!(200)));
    }

    /// A coarse bar must not shadow a fresher tick — the reason precedence is recency-based rather
    /// than a fixed "candle beats trade".
    #[test]
    fn stale_coarse_candle_does_not_shadow_fresh_trade() {
        let mut data = DefaultInstrumentMarketData::default();
        // A daily bar that closed at t=100, then a tick a long while later.
        data.process(&event(at(100), candle(at(100), dec!(300))));
        data.process(&event(at(86_500), trade(dec!(200))));

        assert_eq!(data.price(), Some(dec!(200)));
    }

    /// `close_time` is the exclusive period end, so a trade stamped on it belongs to the next
    /// period and is the fresher observation.
    #[test]
    fn trade_wins_exact_tie_with_candle_close_time() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(20), candle(at(20), dec!(300))));
        data.process(&event(at(20), trade(dec!(200))));

        assert_eq!(data.price(), Some(dec!(200)));
    }

    /// A producer stamping `time_exchange` with the bar's **open** — the timestamp most venues put
    /// in the bar record — offers the close of a period the engine's clock says is still running.
    /// Applying it would let a strategy trade the whole bar on its own outcome.
    #[test]
    fn candle_closing_after_its_own_time_exchange_is_dropped_as_lookahead() {
        let mut data = DefaultInstrumentMarketData::default();
        // Stamped at the bar open (t=20) but describing the period ending at t=80.
        data.process(&event(at(20), candle(at(80), dec!(300))));

        assert_eq!(data.candle, None, "the lookahead candle must not be stored");
        assert_eq!(data.price(), None);
    }

    /// The guard rejects only what is genuinely ahead. A live feed stamps `time_exchange` at
    /// receipt, which is strictly *after* the close it delivers, and that candle must still apply.
    #[test]
    fn candle_closing_before_its_time_exchange_is_retained() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(85), candle(at(80), dec!(300))));

        assert_eq!(data.candle.unwrap().close_time, at(80));
        assert_eq!(data.price(), Some(dec!(300)));
    }

    /// A dropped lookahead candle must not shadow the state that was already there — the drop is a
    /// no-op on everything else, not a reset.
    #[test]
    fn a_dropped_lookahead_candle_leaves_the_stored_candle_intact() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(30), candle(at(30), dec!(300))));
        data.process(&event(at(40), candle(at(90), dec!(999))));

        assert_eq!(data.candle.unwrap().close_time, at(30));
        assert_eq!(data.price(), Some(dec!(300)));
    }

    #[test]
    fn stale_candle_does_not_replace_newer_stored_candle() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(30), candle(at(30), dec!(300))));
        data.process(&event(at(20), candle(at(20), dec!(999))));

        assert_eq!(data.candle.unwrap().close_time, at(30));
        assert_eq!(data.price(), Some(dec!(300)));
    }

    /// A candle closing when the one held closed is no newer, so the first stays: the same
    /// candle sent twice is one bar, not two.
    #[test]
    fn candle_closing_with_the_stored_candle_does_not_replace_it() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(30), candle(at(30), dec!(300))));
        data.process(&event(at(30), candle(at(30), dec!(999))));

        assert_eq!(data.candle.unwrap().close, dec!(300));
        assert_eq!(data.price(), Some(dec!(300)));
    }

    #[test]
    fn stale_trade_does_not_replace_newer_stored_trade() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(30), trade(dec!(300))));
        data.process(&event(at(20), trade(dec!(999))));

        assert_eq!(data.price(), Some(dec!(300)));
    }

    /// A liquidation is a forced fill at a potentially dislocated price; admitting it would corrupt
    /// `pnl_unrealised`.
    #[test]
    fn excluded_variants_do_not_move_price() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(10), trade(dec!(200))));

        data.process(&event(
            at(20),
            DataKind::Liquidation(Liquidation {
                side: Side::Buy,
                price: dec!(999),
                quantity: dec!(1),
                time: at(20),
            }),
        ));

        assert_eq!(data.price(), Some(dec!(200)));
        assert_eq!(data.candle, None);
    }

    #[test]
    fn a_trading_status_leaves_the_state_alone() {
        use rustrade_data::subscription::trading_status::{TradingState, TradingStatus};
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(10), trade(dec!(200))));
        let before = data.clone();

        data.process(&event(
            at(20),
            DataKind::TradingStatus(TradingStatus::new(TradingState::Halted)),
        ));

        assert_eq!(data, before);
    }

    #[test]
    fn a_price_band_leaves_the_state_alone_and_logs_nothing() {
        use rustrade_data::subscription::price_band::PriceBand;
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(10), trade(dec!(200))));
        let before = data.clone();

        let ((), events) = rustrade_instrument::test_utils::logs::capture(|| {
            data.process(&event(
                at(20),
                DataKind::PriceBand(PriceBand::new(Some(dec!(210)), Some(dec!(190)))),
            ));
        });

        assert_eq!(data, before);
        assert!(events.is_empty(), "{events:?}");
    }

    #[test]
    fn an_unhandled_kind_is_logged_on_each_power_of_two_with_the_running_total() {
        use rustrade_data::subscription::trading_status::{TradingState, TradingStatus};
        let kind = DataKind::TradingStatus(TradingStatus::new(TradingState::Halted));

        for _ in 0..9 {
            // Read before each call: the counter is process-wide.
            let ignored = UNHANDLED_KINDS_IGNORED.load(Ordering::Relaxed) + 1;
            let (_, events) = rustrade_instrument::test_utils::logs::capture(|| {
                warn_unhandled_kind("test", &kind);
            });

            if ignored.is_power_of_two() {
                assert_eq!(events.len(), 1, "event {ignored}: {events:?}");
                let fields = &events[0].fields;
                assert!(
                    fields.contains(&("ignored", ignored.to_string())),
                    "{fields:?}"
                );
                assert!(
                    fields
                        .iter()
                        .any(|(name, value)| *name == "kind" && value.contains("trading_status")),
                    "{fields:?}"
                );
            } else {
                assert!(events.is_empty(), "event {ignored}: {events:?}");
            }
        }
    }

    mod option {
        use super::*;

        fn greeks(delta: Option<f64>) -> DataKind {
            // `OptionGreeks` is `#[non_exhaustive]`, so it is built by mutation outside its crate.
            let mut greeks = OptionGreeks::default();
            greeks.delta = delta;
            DataKind::OptionGreeks(greeks)
        }

        #[test]
        fn greeks_are_held_with_their_stamp_and_never_become_a_price() {
            let mut state = OptionInstrumentMarketData::default();

            state.process(&event(at(10), greeks(Some(0.5))));

            let held = state.greeks().unwrap();
            assert_eq!(held.value.delta, Some(0.5));
            assert_eq!(held.time, at(10));
            assert_eq!(state.price(), None);
        }

        #[test]
        fn price_inputs_reach_the_wrapped_market_state() {
            let mut state = OptionInstrumentMarketData::default();

            state.process(&event(at(10), trade(dec!(1.25))));

            assert_eq!(state.price(), Some(dec!(1.25)));
            assert_eq!(state.greeks(), None);
        }

        #[test]
        fn older_greeks_do_not_replace_newer_but_a_tie_goes_to_the_later_arrival() {
            let mut state = OptionInstrumentMarketData::default();

            state.process(&event(at(10), greeks(Some(0.5))));
            state.process(&event(at(9), greeks(Some(0.1))));
            assert_eq!(state.greeks().unwrap().value.delta, Some(0.5));

            state.process(&event(at(10), greeks(Some(0.6))));
            assert_eq!(state.greeks().unwrap().value.delta, Some(0.6));
        }

        #[test]
        fn an_update_carrying_no_greek_keeps_the_previous_value_and_its_stamp() {
            let mut state = OptionInstrumentMarketData::default();

            state.process(&event(at(10), greeks(Some(0.5))));
            state.process(&event(at(20), greeks(None)));

            let held = state.greeks().unwrap();
            assert_eq!(held.value.delta, Some(0.5));
            assert_eq!(held.time, at(10));
        }

        /// Greeks stamped at the split are from after it, as a trade is.
        #[test]
        fn a_split_restates_the_market_and_the_greeks_from_before_it() {
            let stamped = |time| {
                let mut state = OptionInstrumentMarketData::default();
                state.process(&event(at(5), trade(dec!(12))));
                state.process(&event(
                    at(time),
                    DataKind::OptionGreeks({
                        let mut greeks = OptionGreeks::default();
                        greeks.gamma = Some(0.5);
                        greeks
                    }),
                ));
                state.apply_split(ratio(dec!(4)), SplitRoundingPolicy::Fractional, at(10));
                assert_eq!(state.price(), Some(dec!(3)));
                let held = state.greeks().unwrap().clone();
                assert_eq!(held.time, at(time), "the stamp stays");
                held.value.gamma
            };
            assert_eq!(stamped(9), Some(2.0));
            assert_eq!(stamped(10), Some(0.5));
        }

        /// Greeks that came since stay, and so does the market.
        #[test]
        fn undoing_a_split_takes_back_the_market_and_the_greeks_nothing_replaced() {
            let with_gamma = |gamma| {
                let mut greeks = OptionGreeks::default();
                greeks.gamma = Some(gamma);
                DataKind::OptionGreeks(greeks)
            };
            let mut before = OptionInstrumentMarketData::default();
            before.process(&event(at(5), trade(dec!(12))));
            before.process(&event(at(6), with_gamma(0.5)));
            let mut split = before.clone();
            split.apply_split(ratio(dec!(7)), SplitRoundingPolicy::Fractional, at(10));
            assert_ne!(split, before);

            let mut undone = split.clone();
            undone.undo_split(Some(before.clone()), ratio(dec!(7)), at(10));
            assert_eq!(undone, before);

            split.process(&event(at(8), with_gamma(0.7)));
            split.undo_split(Some(before.clone()), ratio(dec!(7)), at(10));
            assert_eq!(split.greeks().unwrap().value.gamma, Some(0.7));
            assert_eq!(split.market, before.market);

            // With no state from before the split, what is held came since a restore.
            let mut restored = before.clone();
            restored.undo_split(None, ratio(dec!(7)), at(10));
            assert_eq!(restored, before);
        }
    }

    fn ratio(ratio: Decimal) -> SplitRatio {
        SplitRatio::new(ratio).unwrap()
    }

    /// Each input is restated by its own stamp. A trade or a book at the split instant is the
    /// first of the new scale; a candle closing at it covers the period before.
    #[test]
    fn a_split_restates_each_input_from_before_it() {
        for (time, trade_price, bid, close) in [
            (9, dec!(10), dec!(9), dec!(12)),
            (10, dec!(100), dec!(90), dec!(12)),
            (11, dec!(100), dec!(90), dec!(120)),
        ] {
            let mut data = DefaultInstrumentMarketData::default();
            data.process(&event(at(time), trade(dec!(100))));
            data.process(&event(
                at(time),
                l1_without_sizes(at(time), dec!(90), dec!(110)),
            ));
            data.process(&event(at(time), candle(at(time), dec!(120))));

            data.apply_split(ratio(dec!(10)), SplitRoundingPolicy::Fractional, at(10));

            assert_eq!(
                data.last_traded_price,
                Some(Timed::new(trade_price, at(time))),
                "{time}"
            );
            assert_eq!(data.l1.best_bid.unwrap().price, bid, "{time}");
            assert_eq!(data.l1.last_update_time, at(time), "{time}");
            assert_eq!(data.candle.unwrap().close, close, "{time}");
            assert_eq!(data.candle.unwrap().close_time, at(time), "{time}");
        }
    }

    #[test]
    fn a_split_leaves_a_state_that_holds_nothing_empty() {
        let mut data = DefaultInstrumentMarketData::default();
        data.apply_split(ratio(dec!(10)), SplitRoundingPolicy::Fractional, at(10));
        assert_eq!(data, DefaultInstrumentMarketData::default());
    }

    /// The documented limit: a bar closing at the split instant that arrives after the split is
    /// held on the old scale until a newer price.
    #[test]
    fn a_bar_from_before_a_split_that_arrives_after_it_is_held_as_it_came() {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(5), candle(at(5), dec!(100))));
        data.apply_split(ratio(dec!(10)), SplitRoundingPolicy::Fractional, at(10));
        assert_eq!(data.price(), Some(dec!(10)));

        data.process(&event(at(10), candle(at(10), dec!(103))));
        assert_eq!(data.price(), Some(dec!(103)));
    }

    /// The last trade at 100, the book at 90 and 110, and the candle at 120, in that order.
    fn traded_quoted_and_closed() -> DefaultInstrumentMarketData {
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(5), trade(dec!(100))));
        data.process(&event(at(6), l1(at(6), dec!(100))));
        data.process(&event(at(7), candle(at(7), dec!(120))));
        data
    }

    /// By 7, no multiplication gives back what the division left.
    #[test]
    fn undoing_a_split_takes_every_input_back_exactly() {
        let before = traded_quoted_and_closed();
        // From before the split, at it, and after it, so all, one and none are restated.
        for effective in [10, 7, 4] {
            let mut data = before.clone();
            data.apply_split(
                ratio(dec!(7)),
                SplitRoundingPolicy::Fractional,
                at(effective),
            );
            assert_eq!(data == before, effective == 4, "{effective}");
            data.undo_split(Some(before.clone()), ratio(dec!(7)), at(effective));
            assert_eq!(data, before, "{effective}");
        }
    }

    /// An input that came since the split was never restated, whether it is from after the split or
    /// from before it and late. Each is judged alone.
    #[test]
    fn undoing_a_split_keeps_each_input_observed_since() {
        let before = traded_quoted_and_closed();
        for time in [9, 10, 11] {
            for since in [
                trade(dec!(50)),
                l1(at(time), dec!(50)),
                candle(at(time), dec!(50)),
            ] {
                let mut data = before.clone();
                data.apply_split(ratio(dec!(7)), SplitRoundingPolicy::Fractional, at(10));
                data.process(&event(at(time), since.clone()));
                data.undo_split(Some(before.clone()), ratio(dec!(7)), at(10));

                let mut never_split = before.clone();
                never_split.process(&event(at(time), since));
                assert_eq!(data, never_split, "{time}");
            }
        }
    }

    #[test]
    fn undoing_a_split_takes_back_the_inputs_it_dropped() {
        let tiny = ratio(Decimal::new(1, 28));
        let before = traded_quoted_and_closed();
        let mut data = before.clone();
        data.apply_split(tiny, SplitRoundingPolicy::Fractional, at(10));
        assert_eq!(data.price(), None);
        data.undo_split(Some(before.clone()), tiny, at(10));
        assert_eq!(data, before);
    }

    /// An input that overflows on the new scale is dropped and said so, rather than kept on the
    /// old one. The book keeps its time, so an older one still cannot replace it.
    #[test]
    fn a_split_drops_an_input_it_would_overflow() {
        // Divides by 1e-28.
        let tiny = ratio(Decimal::new(1, 28));
        let mut data = DefaultInstrumentMarketData::default();
        data.process(&event(at(5), trade(dec!(100))));
        data.process(&event(at(6), l1(at(6), dec!(100))));
        data.process(&event(at(7), candle(at(7), dec!(100))));

        let ((), logs) = rustrade_instrument::test_utils::logs::capture(|| {
            data.apply_split(tiny, SplitRoundingPolicy::Fractional, at(10));
        });

        assert_eq!(data.price(), None);
        assert_eq!(data.last_traded_price, None);
        assert_eq!(data.candle, None);
        assert_eq!((data.l1.best_bid, data.l1.best_ask), (None, None));
        assert_eq!(data.l1.last_update_time, at(6));
        assert_eq!(logs.len(), 3, "{logs:?}");
    }
}
