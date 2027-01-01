//! How a market event kind becomes a simulated venue's view of an instrument.

use crate::engine::{
    Processor,
    state::instrument::data::{DefaultInstrumentMarketData, InstrumentDataState},
};
use fnv::{FnvHashMap, FnvHashSet};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_data::{
    event::{DataKind, MarketEvent},
    subscription::trading_status::TradingState,
};
use rustrade_execution::map::ExecutionInstrumentMap;
use rustrade_execution::market::{
    MarketBar, MarketDepth, MarketObservation, MarketSnapshot, MarketTrade, VenuePriceBand,
    VenueReferencePrice, VenueTradingState,
};
use rustrade_instrument::{
    corporate_action::{CorporateActionKind, SplitAdjustmentKind, SplitRatio, SplitRoundingPolicy},
    instrument::{InstrumentIndex, kind::InstrumentKind},
};
use smol_str::SmolStr;
use std::{fmt::Debug, sync::atomic::AtomicU64};
use tracing::warn;

/// How many trading-status events reported a state [`DataKind::trading`](VenueMarketUpdate::trading)
/// does not map, for the process: its warning is logged on the 1st, 2nd, 4th, 8th … only, since a
/// feed may repeat a status every few seconds.
static UNMAPPED_TRADING_STATES_IGNORED: AtomicU64 = AtomicU64::new(0);

/// Folds a stream of market events into the [`MarketSnapshot`] a simulated venue holds.
///
/// [`SimRunner`] routes each source market event to the venues trading that instrument before the
/// `Engine` sees it. It cannot do that generically over its `MarketKind` parameter without knowing
/// how to read a price out of one, which is what this trait supplies.
///
/// # Why it is stateful
///
/// A [`MarketSnapshot`] is a complete view — both sides of the book and a price — while a single
/// market event is almost never that. A trade carries no book; an L1 update carries no trade price;
/// a candle carries neither. Deriving a snapshot therefore needs everything seen so far, not just
/// the event in hand, which is why the state is an associated type rather than the conversion being
/// a plain function.
///
/// # Implementing it
///
/// The venue's answer must match the `Engine`'s, because the two price the same fill. The
/// [`DataKind`] implementation gets that by construction: its [`State`](Self::State) **is**
/// [`DefaultInstrumentMarketData`], and its two methods delegate to the same
/// [`Processor`] and
/// [`InstrumentDataState::market_snapshot`] the engine calls. A custom implementation that
/// re-derives prices instead takes on the burden of agreeing with whatever
/// [`InstrumentDataState`] the engine was built with — see
/// `venue_market_update_agrees_with_the_engines_instrument_state`, which pins the shipped one.
///
/// [`SimRunner`]: super::SimRunner
pub trait VenueMarketUpdate: Sized {
    /// Everything needed to answer "what is this instrument's market right now".
    ///
    /// `Clone` because a split keeps a copy of the state before it, for
    /// [`undo_split`](Self::undo_split).
    type State: Clone + Default + Debug;

    /// Folds one market event into `state`.
    fn apply(state: &mut Self::State, event: &MarketEvent<InstrumentIndex, Self>);

    /// The venue-visible market implied by everything folded into `state` so far.
    fn snapshot(state: &Self::State) -> MarketSnapshot;

    /// Restates what `state` holds from before a stock split of `ratio`, so that
    /// [`snapshot`](Self::snapshot) and [`depth`](Self::depth) answer on the scale the instrument
    /// trades at from `effective_time`: prices divided by `ratio`, sizes multiplied by it.
    ///
    /// Called once for each split a venue applies, on the split equity and on each option the
    /// split adjusts in place. The venue restates the market it was last given itself. This keeps
    /// the fold in step, or the next event would hand the venue the old scale back.
    ///
    /// Which observations are from before the split, and what to do with one that overflows, is as
    /// [`InstrumentDataState::apply_split`] says, so that the venue and the `Engine` go on pricing
    /// a fill alike.
    ///
    /// There is no default body: it could only do nothing, and a kind that keeps a price would
    /// then fill orders at the old one with no error.
    fn apply_split(state: &mut Self::State, ratio: SplitRatio, effective_time: Timestamp);

    /// Puts back what [`apply_split`](Self::apply_split) changed in `state` for the last split of
    /// this instrument, which was applied by mistake. `before` is the state as it was just before
    /// that split, and `ratio` and `effective_time` are those the split was applied with.
    ///
    /// Called once for each split a venue undoes, on every state the split restated. Which values
    /// to take from `before`, and which to keep, is as [`InstrumentDataState::undo_split`] says, so
    /// that the venue and the `Engine` go on pricing a fill alike.
    ///
    /// There is no default body, for the reason [`apply_split`](Self::apply_split) has none.
    fn undo_split(
        state: &mut Self::State,
        before: Self::State,
        ratio: SplitRatio,
        effective_time: Timestamp,
    );

    /// How much is on offer at each side of [`snapshot`](Self::snapshot), where the feed says.
    ///
    /// This is what bounds a taker fill at a simulated venue. Returning a size for a side makes
    /// an arriving order fill at most that much of itself there; returning `None` leaves it
    /// uncapped.
    ///
    /// # Default body
    ///
    /// [`MarketDepth::UNKNOWN`] — no size information, which caps nothing. That is the honest
    /// answer for a state tracking prices alone, and it keeps a price-only feed filling exactly
    /// as it did before sizes existed. See [`MarketDepth`] for why absent size means unlimited
    /// rather than unfillable.
    fn depth(_state: &Self::State) -> MarketDepth {
        MarketDepth::UNKNOWN
    }

    /// The completed bar `event` carries, if folding it into `state` takes it as a new bar, or
    /// `None` for any other event.
    ///
    /// Asked **before** [`apply`](Self::apply) folds `event` in, because only the state as it was
    /// can say whether the bar is new. What releases a market order a venue holds for the
    /// instrument's next bar under [`MarketOrderTiming::NextBar`], so a bar the fold will refuse
    /// or has already seen must answer `None`: a candle closing after its own event's instant, or
    /// one sent a second time, is not a next bar.
    ///
    /// Beside a [venue feed](super::SimRunner#a-venue-feed) it is also asked against a default
    /// state, to read the bar's period and range. It must answer with the bar `event` carries
    /// there too, or a bar with no period goes unreported.
    ///
    /// # Default body
    ///
    /// `None`: a kind with no bars. A venue configured for `NextBar` then rejects every market
    /// order, naming the setting, rather than holding orders that nothing would ever release.
    ///
    /// A kind that supplies bars should also override [`fresh`](Self::fresh), whose default
    /// takes every event as fresh: a bar that carries the previous close forward with nothing
    /// traded in it would otherwise count as a live market.
    ///
    /// [`MarketOrderTiming::NextBar`]: rustrade_execution::fill::MarketOrderTiming::NextBar
    fn bar(_state: &Self::State, _event: &MarketEvent<InstrumentIndex, Self>) -> Option<MarketBar> {
        None
    }

    /// Whether `event` shows the market trading or quoting: a trade, a quote, or a bar something
    /// traded in — see [`MarketObservation::fresh`].
    ///
    /// Asked **before** [`apply`](Self::apply) folds `event` in, as [`bar`](Self::bar) is. What a
    /// venue measures a market's age from under [`StaleMarketPolicy::Wait`], so an event the
    /// fold refuses or ignores, or one that only carries a price forward, must answer `false`.
    ///
    /// # Default body
    ///
    /// `true`: every event of a kind that says nothing more is taken as a live observation, so
    /// such a market is never stale while events keep arriving. Right for a kind whose every event
    /// is a trade or a quote; a kind with bars that can be gap-filled must override it.
    ///
    /// [`MarketObservation::fresh`]: rustrade_execution::market::MarketObservation::fresh
    /// [`StaleMarketPolicy::Wait`]: rustrade_execution::fill::StaleMarketPolicy::Wait
    fn fresh(_state: &Self::State, _event: &MarketEvent<InstrumentIndex, Self>) -> bool {
        true
    }

    /// The trading state `event` reports the instrument in, or `None` for an event that reports
    /// none — see [`MarketObservation::trading`].
    ///
    /// What halts the instrument at a simulated venue, which then does with its orders as its
    /// [`HaltPolicy`] says. A report that the feed cannot tell the state must answer `None`, which
    /// keeps the last state the venue heard, rather than a guess.
    ///
    /// # Default body
    ///
    /// `None`: a kind with no trading statuses, whose instruments always trade at the venue.
    ///
    /// [`MarketObservation::trading`]: rustrade_execution::market::MarketObservation::trading
    /// [`HaltPolicy`]: rustrade_execution::fill::HaltPolicy
    fn trading(
        _state: &Self::State,
        _event: &MarketEvent<InstrumentIndex, Self>,
    ) -> Option<VenueTradingState> {
        None
    }

    /// The price band `event` reports for the instrument, or `None` for an event that reports
    /// none — see [`MarketObservation::band`].
    ///
    /// What limits where the instrument trades at a simulated venue, which then does with its
    /// orders as its [`BandPolicy`] says. A band with neither side set removes the last one.
    ///
    /// # Default body
    ///
    /// `None`: a kind with no price bands, whose instruments trade at any price at the venue.
    ///
    /// [`MarketObservation::band`]: rustrade_execution::market::MarketObservation::band
    /// [`BandPolicy`]: rustrade_execution::fill::BandPolicy
    fn band(
        _state: &Self::State,
        _event: &MarketEvent<InstrumentIndex, Self>,
    ) -> Option<VenuePriceBand> {
        None
    }

    /// The trade `event` is, with its size if the feed says, if folding it into `state` takes it,
    /// or `None` for any other event — see [`MarketObservation::trade`].
    ///
    /// Asked **before** [`apply`](Self::apply) folds `event` in, as [`fresh`](Self::fresh) is. What
    /// a simulated venue averages into a reference price for an instrument whose order rules hold
    /// a [`ReferenceSource::TradeMean`], and what it caps a resting order's fill by under
    /// [`RestingLiquidity::Capped`], and what it spends the queue ahead of a resting order with
    /// under [`QueueModel::Displayed`], which needs the book's sizes ([`depth`](Self::depth)) and
    /// each print delivered before the book update it belongs to. A kind whose trades carry no
    /// size, or a zero one, reports [`MarketTrade::size`] as `None`: a zero is how a feed that
    /// publishes no sizes looks, as for [`depth`](Self::depth), and not a trade of nothing.
    ///
    /// # Default body
    ///
    /// `None`: a kind with no trade prints, whose venue then has no trade to average, and whose
    /// resting orders are reached by a last price alone, which a cap fills nothing on.
    ///
    /// [`ReferenceSource::TradeMean`]: rustrade_execution::rules::ReferenceSource::TradeMean
    /// [`RestingLiquidity::Capped`]: rustrade_execution::fill::RestingLiquidity::Capped
    /// [`QueueModel::Displayed`]: rustrade_execution::fill::QueueModel::Displayed
    fn trade(
        _state: &Self::State,
        _event: &MarketEvent<InstrumentIndex, Self>,
    ) -> Option<MarketTrade> {
        None
    }

    /// The reference price `event` reports the venue publishing for the instrument, or `None`
    /// for an event that reports none — see [`MarketObservation::reference`].
    ///
    /// # Default body
    ///
    /// `None`: a kind with no reference reports, whose venue works out its own reference, if its
    /// rules say how, or has none.
    fn reference(
        _state: &Self::State,
        _event: &MarketEvent<InstrumentIndex, Self>,
    ) -> Option<VenueReferencePrice> {
        None
    }
}

/// Folds `event` into `state` and returns the observation a simulated venue is given for it:
/// [`VenueMarketUpdate::snapshot`] and [`depth`](VenueMarketUpdate::depth) after the fold, and
/// what [`bar`](VenueMarketUpdate::bar), [`fresh`](VenueMarketUpdate::fresh),
/// [`trading`](VenueMarketUpdate::trading), [`band`](VenueMarketUpdate::band),
/// [`trade`](VenueMarketUpdate::trade) and
/// [`reference`](VenueMarketUpdate::reference) answer before it.
///
/// One function for every driver, so that `SimRunner` and the paper venues observe the same
/// event the same way. It carries the event's own instant, since a paper venue is given it later
/// than that, by its own clock.
pub(crate) fn observe<Kind>(
    state: &mut Kind::State,
    event: &MarketEvent<InstrumentIndex, Kind>,
) -> MarketObservation
where
    Kind: VenueMarketUpdate,
{
    // Asked before the fold, which is the only point at which the state can say whether the bar
    // is new, or whether it takes the event at all.
    let bar = Kind::bar(state, event);
    let fresh = Kind::fresh(state, event);
    let trading = Kind::trading(state, event);
    let band = Kind::band(state, event);
    let trade = Kind::trade(state, event);
    let reference = Kind::reference(state, event);
    Kind::apply(state, event);
    MarketObservation::new(Kind::snapshot(state))
        .with_depth(Kind::depth(state))
        .with_bar(bar)
        .with_fresh(fresh)
        .with_trading(trading)
        .with_band(band)
        .with_trade(trade)
        .with_reference(reference)
        .with_as_of(Some(event.time_exchange))
}

/// A stock split, or the undoing of one, as the folds of a market feed take it: which it restates,
/// and how.
#[derive(Debug, Clone)]
pub(crate) struct FoldSplit {
    /// The split equity, and each option on it that the split adjusts in place. For an undo, every
    /// option on it, as the action does not say whether its split adjusted them.
    adjusted: Vec<InstrumentIndex>,
    change: FoldChange,
    /// The fills of those instruments the venue had made at the split and the `Engine` had not
    /// been shown, by their number in the runner's queue. None for a paper venue, which does not
    /// know them.
    pub(crate) fills_undelivered: Vec<u64>,
}

#[derive(Debug, Clone)]
enum FoldChange {
    Split {
        ratio: SplitRatio,
        effective_time: Timestamp,
    },
    /// Undoes the split applied to the same equity under this id.
    Undo(SmolStr),
}

/// The splits a set of folds was restated for, so that each is applied to them once, and the last
/// of each equity can be undone.
#[derive(Debug, Default)]
pub(crate) struct FoldedSplits<State> {
    /// Each action applied, by the instrument and the id it was applied to and under.
    applied: FnvHashSet<(InstrumentIndex, SmolStr)>,
    /// The last split of each equity. A venue undoes no earlier one, so nothing is kept of those.
    last: FnvHashMap<InstrumentIndex, LastFoldSplit<State>>,
}

/// The last split a set of folds was restated for on one equity.
#[derive(Debug)]
struct LastFoldSplit<State> {
    id: SmolStr,
    ratio: SplitRatio,
    effective_time: Timestamp,
    /// See [`FoldSplit::fills_undelivered`].
    fills_undelivered: Vec<u64>,
    /// Each fold restated, as it was before.
    before: Vec<(InstrumentIndex, State)>,
}

impl<State> FoldedSplits<State> {
    /// The [`fills_undelivered`](FoldSplit::fills_undelivered) at the split of `instrument` under
    /// `id`, or none if that is not the last split these folds were restated for.
    pub(crate) fn fills_undelivered_at(&self, instrument: InstrumentIndex, id: &SmolStr) -> &[u64] {
        self.last
            .get(&instrument)
            .filter(|split| split.id == *id)
            .map_or(&[], |split| &split.fills_undelivered)
    }

    /// Restates `market` for `split`, applied to `instrument` under `id`, unless it was already.
    ///
    /// An instrument with no event yet is told of a split too, as the `Engine` tells its state: a
    /// kind may remember the split, to restate an older event by.
    ///
    /// Undoing a split these folds were never restated for changes nothing: they began after it,
    /// as a restored venue's do, so they hold no price from before it.
    pub(crate) fn restate<Kind>(
        &mut self,
        instrument: InstrumentIndex,
        id: &SmolStr,
        split: &FoldSplit,
        market: &mut FnvHashMap<InstrumentIndex, State>,
    ) where
        Kind: VenueMarketUpdate<State = State>,
        State: Clone + Default,
    {
        if !self.applied.insert((instrument, id.clone())) {
            return;
        }
        match &split.change {
            FoldChange::Split {
                ratio,
                effective_time,
            } => {
                let restate = |adjusted: &InstrumentIndex| {
                    let state = market.entry(*adjusted).or_default();
                    let before = state.clone();
                    Kind::apply_split(state, *ratio, *effective_time);
                    (*adjusted, before)
                };
                let last = LastFoldSplit {
                    id: id.clone(),
                    ratio: *ratio,
                    effective_time: *effective_time,
                    fills_undelivered: split.fills_undelivered.clone(),
                    before: split.adjusted.iter().map(restate).collect(),
                };
                self.last.insert(instrument, last);
            }
            FoldChange::Undo(undone) => {
                if self
                    .last
                    .get(&instrument)
                    .is_none_or(|last| last.id != *undone)
                {
                    return;
                }
                let Some(last) = self.last.remove(&instrument) else {
                    return;
                };
                for (adjusted, before) in last.before {
                    let state = market.entry(adjusted).or_default();
                    Kind::undo_split(state, before, last.ratio, last.effective_time);
                }
            }
        }
    }
}

impl FoldSplit {
    /// The split in `kind` of `instrument`, or the undoing of one, `instrument` being one of the
    /// venue `listed` belongs to, or `None` where `kind` is neither.
    ///
    /// The options are those the venue and the `Engine` adjust: on the same pair, and only at a
    /// [standard](SplitAdjustmentKind::Standard) split. The pair is of one exchange's assets, each
    /// exchange having its own, so it names the exchange too.
    pub(crate) fn new(
        listed: &ExecutionInstrumentMap,
        instrument: InstrumentIndex,
        kind: &CorporateActionKind,
        effective_time: Timestamp,
    ) -> Option<Self> {
        let (change, options_adjusted) = match kind {
            CorporateActionKind::StockSplit { ratio } => (
                FoldChange::Split {
                    ratio: *ratio,
                    effective_time,
                },
                kind.split_kind() == Some(SplitAdjustmentKind::Standard),
            ),
            CorporateActionKind::UndoStockSplit { id } => (FoldChange::Undo(id.clone()), true),
            _ => return None,
        };
        let equity = listed.instruments.get_index(instrument.index())?;

        let adjusted = listed
            .instruments
            .iter()
            .enumerate()
            .map(|(index, listed)| (InstrumentIndex::new(index), listed))
            .filter(|(key, listed)| {
                *key == instrument
                    || options_adjusted
                        && matches!(listed.kind, InstrumentKind::Option(_))
                        && listed.underlying == equity.underlying
            })
            .map(|(key, _)| key)
            .collect();
        Some(Self {
            adjusted,
            change,
            fills_undelivered: Vec::new(),
        })
    }

    /// Whether the split restates the market of `instrument`.
    pub(crate) fn adjusts(&self, instrument: InstrumentIndex) -> bool {
        self.adjusted.contains(&instrument)
    }
}

impl VenueMarketUpdate for DataKind {
    type State = DefaultInstrumentMarketData;

    /// Delegates to the same `Processor` impl the engine's instrument state uses, so the venue and
    /// the engine cannot fall out of step — including the recency and lookahead guards, which a
    /// second implementation would have to reproduce exactly to agree.
    fn apply(state: &mut Self::State, event: &MarketEvent<InstrumentIndex, Self>) {
        Processor::process(state, event);
    }

    fn snapshot(state: &Self::State) -> MarketSnapshot {
        InstrumentDataState::market_snapshot(state)
    }

    /// Delegates to the state the `Engine` restates at a split, as [`apply`](Self::apply) does to
    /// the one it folds with.
    fn apply_split(state: &mut Self::State, ratio: SplitRatio, effective_time: Timestamp) {
        // The policy rounds positions, and this state keeps none.
        let policy = SplitRoundingPolicy::Fractional;
        InstrumentDataState::apply_split(state, ratio, policy, effective_time);
    }

    /// Delegates as [`apply_split`](Self::apply_split) does.
    fn undo_split(
        state: &mut Self::State,
        before: Self::State,
        ratio: SplitRatio,
        effective_time: Timestamp,
    ) {
        InstrumentDataState::undo_split(state, Some(before), ratio, effective_time);
    }

    /// The best levels' own sizes, read off the same [`OrderBookL1`] whose prices
    /// [`snapshot`](Self::snapshot) reports — so the size and the price a fill is capped and
    /// struck at come from one observation rather than two.
    ///
    /// # A zero amount is no size *information*, not an empty book
    ///
    /// A level carrying a price and a zero amount is what a feed that publishes no sizes looks
    /// like — a bulk export, an FX quote tape — and it is reported on every row rather than on a
    /// degenerate one. `DefaultInstrumentMarketData` already reads it that way when it prices the
    /// book, falling back from the volume-weighted mid to the plain mid. Reading it as "nothing is
    /// on offer" here would stop such a feed filling anything at all, so it maps to `None` and
    /// caps nothing.
    ///
    /// An instrument with no book — a trades-only or candle feed — holds the default
    /// [`OrderBookL1`], whose levels are absent, and so reports [`MarketDepth::UNKNOWN`] by the
    /// same route.
    ///
    /// # A newer candle the book's sides do not describe
    ///
    /// Where the snapshot's sides come from a newer candle's
    /// [`spread`](rustrade_data::subscription::candle::Candle::spread) rather than from the book,
    /// or the snapshot dropped the book's sides because a newer candle with no spread closed
    /// outside them, the book's sizes describe sides the snapshot no longer shows, and a candle
    /// says nothing about size at its close. The depth is then [`MarketDepth::UNKNOWN`].
    ///
    /// [`OrderBookL1`]: rustrade_data::subscription::book::OrderBookL1
    fn depth(state: &Self::State) -> MarketDepth {
        fn sized(level: Option<rustrade_data::books::Level>) -> Option<Decimal> {
            level
                .map(|level| level.amount)
                .filter(|amount| !amount.is_zero())
        }

        if !state.shows_book_sides() {
            return MarketDepth::UNKNOWN;
        }
        MarketDepth::new(sized(state.l1.best_bid), sized(state.l1.best_ask))
    }

    /// A [`Candle`](DataKind::Candle) the state will keep, as the bar it describes.
    ///
    /// Decided by the same rule the `Processor` keeps a candle by, so a candle it drops — one
    /// closing after its event's instant, or no newer than the one held — releases nothing. The
    /// exception is a candle dropped only because one of another timeframe closing at the same
    /// instant came first: it is a bar of its own, and the venue leaves out what it repeats. It
    /// releases nothing either where its event is stamped at the other's instant, since the venue
    /// was given a bar at that instant already.
    /// The bar's period is the candle's. One without a period is never held by a session gate.
    /// Its volume is the candle's, `None` where the candle carries none: unknown, not zero. So is
    /// its spread, which prices a market order held for this bar.
    fn bar(state: &Self::State, event: &MarketEvent<InstrumentIndex, Self>) -> Option<MarketBar> {
        let DataKind::Candle(candle) = &event.kind else {
            return None;
        };
        state.counts_candle(candle, event.time_exchange).then(|| {
            let bar = MarketBar::new(candle.open, candle.high, candle.low, candle.close)
                .with_volume(candle.volume)
                .with_spread(candle.spread);
            match candle.period {
                Some(period) => bar.with_period(period),
                None => bar,
            }
        })
    }

    /// A trade or an L1 book the state will keep, or a candle it will keep unless the candle
    /// reports that nothing traded in it.
    ///
    /// A candle reporting zero volume or zero trades is what a feed that fills gaps produces: the
    /// previous close carried forward. One reporting neither is fresh, since some feeds (spot FX)
    /// report no volume at all, and an unknown volume is not a zero one.
    ///
    /// L2 depth, liquidations, greeks, trading statuses and price bands are never fresh: the state
    /// prices from none of them.
    fn fresh(state: &Self::State, event: &MarketEvent<InstrumentIndex, Self>) -> bool {
        match &event.kind {
            DataKind::Trade(_) => state.takes_trade(event.time_exchange),
            DataKind::OrderBookL1(l1) => state.takes_l1(l1),
            DataKind::Candle(candle) => {
                state.counts_candle(candle, event.time_exchange)
                    && candle.volume != Some(Decimal::ZERO)
                    && candle.trade_count != Some(0)
            }
            DataKind::OrderBook(_)
            | DataKind::Liquidation(_)
            | DataKind::OptionGreeks(_)
            | DataKind::TradingStatus(_)
            | DataKind::PriceBand(_) => false,
            // `DataKind` is `#[non_exhaustive]`: a kind added later prices nothing until it is
            // handled above, and says so.
            kind => {
                crate::engine::state::instrument::data::warn_unhandled_kind(
                    "simulated venue market data",
                    kind,
                );
                false
            }
        }
    }

    /// The state a [`TradingStatus`](DataKind::TradingStatus) reports, as the venue's own:
    /// halted, paused and quoting only each stop it matching, and trading resumes it.
    ///
    /// [`TradingState::Unknown`], a feed's report that it cannot tell, is `None` and keeps the
    /// state the venue last heard. So does a state added to [`TradingState`] later, until it is
    /// mapped here: a venue that halted on a state it does not know could halt for good.
    fn trading(
        _state: &Self::State,
        event: &MarketEvent<InstrumentIndex, Self>,
    ) -> Option<VenueTradingState> {
        let DataKind::TradingStatus(status) = &event.kind else {
            return None;
        };
        match status.state {
            TradingState::Trading => Some(VenueTradingState::Trading),
            TradingState::Halted => Some(VenueTradingState::Halted),
            TradingState::Paused => Some(VenueTradingState::Paused),
            TradingState::QuoteOnly => Some(VenueTradingState::QuoteOnly),
            TradingState::Unknown => None,
            // `TradingState` is `#[non_exhaustive]`.
            state => {
                if let Some(ignored) =
                    crate::logging::rate_limited(&UNMAPPED_TRADING_STATES_IGNORED)
                {
                    warn!(
                        ?state,
                        ignored,
                        "simulated venue ignoring a trading state it does not map, keeping the \
                         last one it heard. This warning is rate-limited; `ignored` is the running \
                         total for the process"
                    );
                }
                None
            }
        }
    }

    /// The band a [`PriceBand`](DataKind::PriceBand) reports, as the venue's own, each side as
    /// published: a side with no price sets no limit, and a band with neither removes the last.
    fn band(
        _state: &Self::State,
        event: &MarketEvent<InstrumentIndex, Self>,
    ) -> Option<VenuePriceBand> {
        let DataKind::PriceBand(band) = &event.kind else {
            return None;
        };
        Some(VenuePriceBand::new(band.upper, band.lower))
    }

    /// A [`Trade`](DataKind::Trade)'s price and size, unless it is older than the last trade the
    /// state has taken, which makes it a late or replayed print. A trade at that trade's own time
    /// is a print of its own: several trades often share an exchange timestamp.
    ///
    /// A zero amount is no size *information*, as for [`depth`](Self::depth): a feed that
    /// publishes no sizes reports one on every print, and reading it as a trade of nothing would
    /// cap every resting fill at zero.
    fn trade(
        state: &Self::State,
        event: &MarketEvent<InstrumentIndex, Self>,
    ) -> Option<MarketTrade> {
        let DataKind::Trade(trade) = &event.kind else {
            return None;
        };
        state.counts_trade(event.time_exchange).then(|| {
            MarketTrade::new(trade.price)
                .with_size(Some(trade.amount).filter(|size| !size.is_zero()))
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::Timestamp;
    use rust_decimal_macros::dec;
    use rustrade_data::{books::Level, subscription::book::OrderBookL1};
    use rustrade_execution::map::generate_execution_instrument_map;
    use rustrade_instrument::{
        Underlying,
        exchange::ExchangeId,
        index::IndexedInstruments,
        instrument::{
            Instrument,
            kind::{
                option::{OptionContract, OptionExercise, OptionKind, OptionSettlement},
                perpetual::PerpetualContract,
            },
            quote::InstrumentQuoteAsset,
        },
    };

    fn book(bid: Option<Level>, ask: Option<Level>) -> DefaultInstrumentMarketData {
        DefaultInstrumentMarketData {
            l1: OrderBookL1 {
                last_update_time: Timestamp::MIN,
                best_bid: bid,
                best_ask: ask,
            },
            ..Default::default()
        }
    }

    #[test]
    fn depth_reads_the_sizes_off_the_same_book_the_snapshot_prices_from() {
        let state = book(
            Some(Level::new(dec!(99), dec!(4))),
            Some(Level::new(dec!(101), dec!(7))),
        );

        assert_eq!(
            <DataKind as VenueMarketUpdate>::depth(&state),
            MarketDepth::new(Some(dec!(4)), Some(dec!(7)))
        );
        assert_eq!(
            <DataKind as VenueMarketUpdate>::snapshot(&state).best_ask,
            Some(dec!(101))
        );
    }

    #[test]
    fn a_feed_publishing_prices_without_sizes_reports_no_size_rather_than_no_liquidity() {
        // A bulk export or an FX quote tape: every row priced, every amount zero. Reading that as
        // an empty book would stop such a feed filling anything at all.
        let state = book(
            Some(Level::new(dec!(99), Decimal::ZERO)),
            Some(Level::new(dec!(101), Decimal::ZERO)),
        );

        assert_eq!(
            <DataKind as VenueMarketUpdate>::depth(&state),
            MarketDepth::UNKNOWN
        );
        assert!(
            <DataKind as VenueMarketUpdate>::snapshot(&state)
                .best_bid
                .is_some()
        );
    }

    #[test]
    fn one_sided_size_information_caps_only_the_side_that_has_it() {
        let state = book(
            Some(Level::new(dec!(99), Decimal::ZERO)),
            Some(Level::new(dec!(101), dec!(7))),
        );

        assert_eq!(
            <DataKind as VenueMarketUpdate>::depth(&state),
            MarketDepth::new(None, Some(dec!(7)))
        );
    }

    /// A book quoted at `Timestamp::MIN`, bid 99 size 4 and ask 101 size 7, then a candle closing
    /// at `close_time` at `close`, with `spread`.
    fn book_then_candle(
        close_time: Timestamp,
        close: Decimal,
        spread: Option<Decimal>,
    ) -> DefaultInstrumentMarketData {
        DefaultInstrumentMarketData {
            candle: Some(
                rustrade_data::subscription::candle::Candle::new(
                    close_time, close, close, close, close,
                )
                .with_spread(spread),
            ),
            ..book(
                Some(Level::new(dec!(99), dec!(4))),
                Some(Level::new(dec!(101), dec!(7))),
            )
        }
    }

    #[test]
    fn a_newer_candle_that_quotes_the_market_reports_no_size() {
        let state = book_then_candle(Timestamp::UNIX_EPOCH, dec!(100), Some(dec!(4)));

        assert_eq!(
            <DataKind as VenueMarketUpdate>::snapshot(&state).best_ask,
            Some(dec!(102)),
            "the candle's ask, close 100 plus half its spread of 4, not the book's 101"
        );
        assert_eq!(
            <DataKind as VenueMarketUpdate>::depth(&state),
            MarketDepth::UNKNOWN,
            "the book's sizes describe sides the snapshot no longer shows"
        );
    }

    #[test]
    fn a_candle_that_does_not_quote_the_market_leaves_the_book_s_sizes() {
        let sizes = MarketDepth::new(Some(dec!(4)), Some(dec!(7)));
        for (state, why) in [
            (
                book_then_candle(Timestamp::UNIX_EPOCH, dec!(100), None),
                "a newer candle with no spread, closing inside the book",
            ),
            (
                book_then_candle(Timestamp::MIN, dec!(100), Some(dec!(2))),
                "a candle with a spread, no newer than the book",
            ),
        ] {
            assert_eq!(
                <DataKind as VenueMarketUpdate>::depth(&state),
                sizes,
                "{why}"
            );
        }
    }

    #[test]
    fn a_newer_candle_closing_outside_the_book_reports_no_size() {
        for close in [dec!(98.99), dec!(101.01)] {
            let state = book_then_candle(Timestamp::UNIX_EPOCH, close, None);

            assert_eq!(
                <DataKind as VenueMarketUpdate>::snapshot(&state),
                MarketSnapshot::from_last_price(Some(close)),
                "{close}: the book no longer describes the market, so the snapshot drops its sides"
            );
            assert_eq!(
                <DataKind as VenueMarketUpdate>::depth(&state),
                MarketDepth::UNKNOWN,
                "{close}: the book's sizes describe sides the snapshot no longer shows"
            );
        }
    }

    #[test]
    fn an_instrument_with_no_book_reports_no_size() {
        // What a trades-only or candle feed holds: the default book, whose levels are absent.
        assert_eq!(
            <DataKind as VenueMarketUpdate>::depth(&DefaultInstrumentMarketData::default()),
            MarketDepth::UNKNOWN
        );
    }

    fn event(at: i64, kind: DataKind) -> MarketEvent<InstrumentIndex, DataKind> {
        MarketEvent {
            time_exchange: instant(at),
            time_received: instant(at),
            exchange: rustrade_instrument::exchange::ExchangeId::Simulated,
            instrument: InstrumentIndex::new(0),
            kind,
        }
    }

    fn instant(seconds: i64) -> Timestamp {
        Timestamp::from_second(1_700_000_000 + seconds).unwrap()
    }

    fn trade(price: Decimal) -> DataKind {
        DataKind::Trade(rustrade_data::subscription::trade::PublicTrade {
            id: "1".into(),
            price,
            amount: dec!(1),
            side: None,
        })
    }

    fn sized_trade(price: Decimal, amount: Decimal) -> DataKind {
        DataKind::Trade(rustrade_data::subscription::trade::PublicTrade {
            id: "1".into(),
            price,
            amount,
            side: None,
        })
    }

    fn l1(at: i64) -> DataKind {
        DataKind::OrderBookL1(OrderBookL1 {
            last_update_time: instant(at),
            best_bid: Some(Level::new(dec!(99), dec!(1))),
            best_ask: Some(Level::new(dec!(101), dec!(1))),
        })
    }

    fn candle(close_at: i64, volume: Option<Decimal>, trade_count: Option<u64>) -> DataKind {
        DataKind::Candle(
            rustrade_data::subscription::candle::Candle::new(
                instant(close_at),
                dec!(100),
                dec!(100),
                dec!(100),
                dec!(100),
            )
            .with_volume(volume)
            .with_trade_count(trade_count),
        )
    }

    /// Whether `event` is fresh to `state`, then `state` with it folded in.
    fn fresh(
        state: &mut DefaultInstrumentMarketData,
        event: MarketEvent<InstrumentIndex, DataKind>,
    ) -> bool {
        let fresh = <DataKind as VenueMarketUpdate>::fresh(state, &event);
        <DataKind as VenueMarketUpdate>::apply(state, &event);
        fresh
    }

    #[test]
    fn a_trade_or_a_quote_is_fresh_unless_the_state_already_holds_a_newer_one() {
        let mut state = DefaultInstrumentMarketData::default();
        assert!(fresh(&mut state, event(2, trade(dec!(100)))));
        assert!(!fresh(&mut state, event(2, trade(dec!(101)))), "no newer");
        assert!(!fresh(&mut state, event(1, trade(dec!(101)))), "older");

        assert!(fresh(&mut state, event(2, l1(2))));
        assert!(!fresh(&mut state, event(3, l1(2))), "the same book again");
        assert!(fresh(&mut state, event(3, l1(3))));
    }

    #[test]
    fn a_candle_is_fresh_unless_it_reports_that_nothing_traded_in_it() {
        for (volume, trade_count, expected) in [
            (Some(dec!(5)), Some(3), true),
            (None, None, true),
            (Some(dec!(5)), None, true),
            (None, Some(3), true),
            (Some(Decimal::ZERO), None, false),
            (None, Some(0), false),
            (Some(Decimal::ZERO), Some(0), false),
        ] {
            let mut state = DefaultInstrumentMarketData::default();
            assert_eq!(
                fresh(&mut state, event(1, candle(1, volume, trade_count))),
                expected,
                "volume {volume:?}, trade count {trade_count:?}"
            );
        }
    }

    #[test]
    fn a_candle_the_state_refuses_is_not_fresh() {
        let mut state = DefaultInstrumentMarketData::default();
        assert!(
            !fresh(&mut state, event(1, candle(2, Some(dec!(5)), None))),
            "closes after its event"
        );
        assert!(fresh(&mut state, event(2, candle(2, Some(dec!(5)), None))));
        assert!(
            !fresh(&mut state, event(3, candle(2, Some(dec!(5)), None))),
            "seen already"
        );
    }

    #[test]
    fn depth_liquidations_greeks_statuses_and_bands_are_never_fresh() {
        let mut state = DefaultInstrumentMarketData::default();
        let liquidation =
            DataKind::Liquidation(rustrade_data::subscription::liquidation::Liquidation {
                side: rustrade_instrument::Side::Sell,
                price: dec!(90),
                quantity: dec!(1),
                time: instant(1),
            });
        assert!(!fresh(&mut state, event(1, liquidation)));
        assert!(!fresh(
            &mut state,
            event(
                1,
                DataKind::OrderBook(rustrade_data::subscription::book::OrderBookEvent::Snapshot(
                    Default::default()
                ))
            )
        ));
        assert!(!fresh(
            &mut state,
            event(1, DataKind::OptionGreeks(Default::default()))
        ));
        let halted = rustrade_data::subscription::trading_status::TradingStatus::new(
            rustrade_data::subscription::trading_status::TradingState::Halted,
        );
        assert!(!fresh(
            &mut state,
            event(1, DataKind::TradingStatus(halted))
        ));
        let band = rustrade_data::subscription::price_band::PriceBand::new(None, None);
        let ((), logs) = rustrade_instrument::test_utils::logs::capture(|| {
            assert!(!fresh(&mut state, event(1, DataKind::PriceBand(band))));
        });
        assert!(
            logs.is_empty(),
            "a price band is handled, not unknown: {logs:?}"
        );
    }

    /// A kind that carries a last price and no bars, implementing only what it must.
    #[derive(Debug)]
    struct LastPrice(Decimal);

    impl VenueMarketUpdate for LastPrice {
        type State = Option<Decimal>;

        fn apply(state: &mut Self::State, event: &MarketEvent<InstrumentIndex, Self>) {
            *state = Some(event.kind.0);
        }

        fn snapshot(state: &Self::State) -> MarketSnapshot {
            MarketSnapshot::from_last_price(*state)
        }

        fn apply_split(state: &mut Self::State, ratio: SplitRatio, _: Timestamp) {
            *state = state.and_then(|price| price.checked_div(ratio.get()));
        }

        fn undo_split(state: &mut Self::State, before: Self::State, _: SplitRatio, _: Timestamp) {
            *state = before;
        }
    }

    /// The folds a split restates: the equity's, and at a whole-number forward split those of the
    /// options on its pair on its own exchange. One with no event yet gets a fold, which is told.
    #[test]
    fn a_split_restates_the_folds_of_the_equity_and_of_the_options_it_adjusts() {
        let (here, there) = (ExchangeId::Simulated, ExchangeId::Mock);
        let option = InstrumentKind::Option(OptionContract {
            contract_size: dec!(100),
            settlement_asset: "usd".into(),
            kind: OptionKind::Call,
            exercise: OptionExercise::American,
            settlement: OptionSettlement::Physical,
            expiry: Timestamp::MAX,
            strike: dec!(100),
        });
        let perpetual = InstrumentKind::Perpetual(PerpetualContract {
            contract_size: dec!(1),
            settlement_asset: "usd".into(),
        });
        let on = |exchange, name: &str, base: &str, kind: &InstrumentKind<_>| {
            Instrument::new(
                exchange,
                name,
                name,
                Underlying::new(base, "usd"),
                InstrumentQuoteAsset::UnderlyingQuote,
                kind.clone(),
                None,
            )
        };
        let instruments = IndexedInstruments::new([
            on(here, "spy", "spy", &InstrumentKind::Spot),
            on(here, "spy_call", "spy", &option),
            on(here, "spy_unseen_call", "spy", &option),
            on(here, "spy_perpetual", "spy", &perpetual),
            on(here, "qqq", "qqq", &InstrumentKind::Spot),
            on(here, "qqq_call", "qqq", &option),
            on(there, "spy_there", "spy", &InstrumentKind::Spot),
            on(there, "spy_call_there", "spy", &option),
        ]);
        let listed = generate_execution_instrument_map(&instruments, here).unwrap();
        let key = |name: &str| {
            let mut found = instruments.instruments().iter();
            found
                .find(|keyed| keyed.value.name_exchange.as_ref() == name)
                .unwrap()
                .key
        };

        for (ratio, restated) in [(dec!(2), vec!["spy", "spy_call"]), (dec!(0.5), vec!["spy"])] {
            let mut market = instruments
                .instruments()
                .iter()
                .filter(|keyed| keyed.key != key("spy_unseen_call"))
                .map(|keyed| (keyed.key, Some(dec!(10))))
                .collect::<FnvHashMap<_, _>>();
            let mut expected = market.clone();
            if ratio > Decimal::ONE {
                expected.insert(key("spy_unseen_call"), None);
            }
            for name in restated {
                expected.insert(key(name), Some(dec!(10) / ratio));
            }

            let kind = CorporateActionKind::StockSplit {
                ratio: SplitRatio::new(ratio).unwrap(),
            };
            let before = market.clone();
            let mut folded = FoldedSplits::default();
            let mut apply = |id: &str, kind| {
                let split = FoldSplit::new(&listed, key("spy"), &kind, Timestamp::MIN).unwrap();
                folded.restate::<LastPrice>(key("spy"), &id.into(), &split, &mut market);
                market.clone()
            };
            assert_eq!(apply("split", kind), expected, "ratio {ratio}");

            // Undone, each is back, and the one with no price has none still.
            let undo = CorporateActionKind::UndoStockSplit { id: "split".into() };
            let undone = apply("undo", undo);
            for (key, price) in before {
                assert_eq!(undone[&key], price, "ratio {ratio}");
            }
        }
    }

    /// A venue undoes only the last split, so the folds keep no copy for an earlier one, and one
    /// undone or applied twice changes nothing more.
    #[test]
    fn the_folds_undo_only_the_last_split_and_each_action_once() {
        let spy = Instrument::new(
            ExchangeId::Simulated,
            "spy",
            "spy",
            Underlying::new("spy", "usd"),
            InstrumentQuoteAsset::UnderlyingQuote,
            InstrumentKind::Spot,
            None,
        );
        let instruments = IndexedInstruments::new([spy]);
        let listed =
            generate_execution_instrument_map(&instruments, ExchangeId::Simulated).unwrap();
        let key = InstrumentIndex::new(0);
        let split = |ratio| CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(ratio).unwrap(),
        };
        let undo = |id: &str| CorporateActionKind::UndoStockSplit { id: id.into() };
        let mut market = FnvHashMap::from_iter([(key, Some(dec!(60)))]);
        let mut folded = FoldedSplits::default();
        let mut apply = |id: &str, kind| {
            let mut split = FoldSplit::new(&listed, key, &kind, Timestamp::MIN).unwrap();
            split.fills_undelivered = vec![7];
            folded.restate::<LastPrice>(key, &id.into(), &split, &mut market);
            let waiting = |id: &str| folded.fills_undelivered_at(key, &id.into()).len();
            (market[&key].unwrap(), waiting("a"), waiting("b"))
        };

        assert_eq!(apply("a", split(dec!(2))), (dec!(30), 1, 0));
        assert_eq!(apply("a", split(dec!(2))), (dec!(30), 1, 0), "again");
        assert_eq!(apply("b", split(dec!(3))), (dec!(10), 0, 1));
        assert_eq!(apply("undo-a", undo("a")), (dec!(10), 0, 1), "not the last");
        assert_eq!(apply("undo-b", undo("b")), (dec!(30), 0, 0));
        assert_eq!(apply("undo-b-again", undo("b")), (dec!(30), 0, 0));
        assert_eq!(
            apply("b", split(dec!(3))),
            (dec!(30), 0, 0),
            "its id stays used"
        );
    }

    /// A kind without bars reports none, so a venue holding market orders for the next bar
    /// refuses them rather than holding them for a bar this kind can never deliver.
    #[test]
    fn a_kind_without_bars_reports_no_bar() {
        let event = MarketEvent {
            time_exchange: Timestamp::MIN,
            time_received: Timestamp::MIN,
            exchange: rustrade_instrument::exchange::ExchangeId::Simulated,
            instrument: InstrumentIndex::new(0),
            kind: LastPrice(dec!(100)),
        };

        assert_eq!(<LastPrice as VenueMarketUpdate>::bar(&None, &event), None);
        assert_eq!(
            <LastPrice as VenueMarketUpdate>::bar(&Some(dec!(99)), &event),
            None
        );
    }

    /// A kind that says nothing about freshness is taken as live on every event, so a venue never
    /// finds its market stale while its events keep arriving.
    #[test]
    fn a_kind_that_says_nothing_about_freshness_is_always_fresh() {
        let event = MarketEvent {
            time_exchange: Timestamp::MIN,
            time_received: Timestamp::MIN,
            exchange: rustrade_instrument::exchange::ExchangeId::Simulated,
            instrument: InstrumentIndex::new(0),
            kind: LastPrice(dec!(100)),
        };

        assert!(<LastPrice as VenueMarketUpdate>::fresh(&None, &event));
    }

    /// A kind that reports no trading statuses never halts a venue.
    #[test]
    fn a_kind_that_says_nothing_about_trading_reports_no_state() {
        let event = MarketEvent {
            time_exchange: Timestamp::MIN,
            time_received: Timestamp::MIN,
            exchange: rustrade_instrument::exchange::ExchangeId::Simulated,
            instrument: InstrumentIndex::new(0),
            kind: LastPrice(dec!(100)),
        };

        assert_eq!(
            <LastPrice as VenueMarketUpdate>::trading(&None, &event),
            None
        );
    }

    #[test]
    fn a_trading_status_reports_its_state_to_the_venue_and_an_unknown_one_reports_none() {
        use rustrade_data::subscription::trading_status::TradingStatus;
        let state = DefaultInstrumentMarketData::default();
        let trading = |kind| <DataKind as VenueMarketUpdate>::trading(&state, &event(1, kind));
        let status = |state| DataKind::TradingStatus(TradingStatus::new(state));

        for (reported, venue) in [
            (TradingState::Trading, Some(VenueTradingState::Trading)),
            (TradingState::Halted, Some(VenueTradingState::Halted)),
            (TradingState::Paused, Some(VenueTradingState::Paused)),
            (TradingState::QuoteOnly, Some(VenueTradingState::QuoteOnly)),
            (TradingState::Unknown, None),
        ] {
            assert_eq!(trading(status(reported)), venue, "{reported:?}");
        }
        assert_eq!(trading(trade(dec!(100))), None, "a trade reports no state");
    }

    #[test]
    fn a_price_band_reports_each_side_to_the_venue_and_other_events_report_none() {
        use rustrade_data::subscription::price_band::PriceBand;
        let state = DefaultInstrumentMarketData::default();
        let band = |kind| <DataKind as VenueMarketUpdate>::band(&state, &event(1, kind));

        assert_eq!(
            band(DataKind::PriceBand(PriceBand::new(
                Some(dec!(105)),
                Some(dec!(95))
            ))),
            Some(VenuePriceBand::new(Some(dec!(105)), Some(dec!(95))))
        );
        assert_eq!(
            band(DataKind::PriceBand(PriceBand::new(None, None))),
            Some(VenuePriceBand::NONE),
            "a band with neither side removes the last"
        );
        assert_eq!(band(trade(dec!(100))), None, "a trade reports no band");
    }

    #[test]
    fn a_trade_the_state_takes_is_a_print_and_nothing_else_is() {
        let mut state = DefaultInstrumentMarketData::default();
        let print = |state: &DefaultInstrumentMarketData, kind| {
            <DataKind as VenueMarketUpdate>::trade(state, &event(5, kind))
        };

        assert_eq!(
            print(&state, trade(dec!(100))),
            Some(MarketTrade::new(dec!(100)).with_size(Some(dec!(1))))
        );
        assert_eq!(print(&state, l1(5)), None, "a quote is no trade");
        assert_eq!(print(&state, candle(5, Some(dec!(3)), Some(2))), None);

        let _ = observe(&mut state, &event(6, trade(dec!(101))));
        assert_eq!(
            print(&state, trade(dec!(99))),
            None,
            "a trade older than one taken is not a new print"
        );
        assert_eq!(
            <DataKind as VenueMarketUpdate>::trade(&state, &event(6, trade(dec!(102)))),
            Some(MarketTrade::new(dec!(102)).with_size(Some(dec!(1)))),
            "a trade at the same instant as the one taken is a print of its own"
        );
    }

    #[test]
    fn the_observation_carries_the_print_and_reports_no_reference_for_a_feed_with_none() {
        let mut state = DefaultInstrumentMarketData::default();

        let observation = observe(&mut state, &event(1, trade(dec!(100))));

        assert_eq!(
            observation.trade,
            Some(MarketTrade::new(dec!(100)).with_size(Some(dec!(1))))
        );
        assert_eq!(observation.reference, None);
        assert_eq!(observation.snapshot.last_price, Some(dec!(100)));
    }

    #[test]
    fn the_observation_is_of_the_market_at_the_event_s_own_instant() {
        let mut state = DefaultInstrumentMarketData::default();
        let event = event(1, trade(dec!(100)));

        let observation = observe(&mut state, &event);

        assert_eq!(observation.as_of, Some(event.time_exchange));
    }

    /// A trade's amount is the size of its print. A zero amount is what a feed that publishes no
    /// sizes reports, so it is no size, and not a print of nothing, which would cap every resting
    /// fill at zero.
    #[test]
    fn a_trades_amount_is_its_size_and_a_zero_amount_is_no_size() {
        let state = DefaultInstrumentMarketData::default();
        let print = |amount| {
            <DataKind as VenueMarketUpdate>::trade(
                &state,
                &event(5, sized_trade(dec!(100), amount)),
            )
        };

        assert_eq!(
            print(dec!(0.25)),
            Some(MarketTrade::new(dec!(100)).with_size(Some(dec!(0.25))))
        );
        assert_eq!(print(Decimal::ZERO), Some(MarketTrade::new(dec!(100))));
    }

    /// A candle's volume is its bar's, and a candle with none gives a bar with none: unknown, not
    /// zero. A candle reporting zero volume says nothing traded, which the bar says too.
    #[test]
    fn a_candles_volume_is_its_bars_and_an_unknown_one_stays_unknown() {
        let state = DefaultInstrumentMarketData::default();
        let volume = |volume| {
            <DataKind as VenueMarketUpdate>::bar(&state, &event(5, candle(5, volume, None)))
                .expect("the state takes the candle")
                .volume
        };

        assert_eq!(volume(Some(dec!(12.5))), Some(dec!(12.5)));
        assert_eq!(volume(None), None);
        assert_eq!(volume(Some(Decimal::ZERO)), Some(Decimal::ZERO));
    }

    /// `kind` as a candle of `seconds`.
    fn lasting(kind: DataKind, seconds: u64) -> DataKind {
        let DataKind::Candle(candle) = kind else {
            panic!("not a candle: {kind:?}");
        };
        DataKind::Candle(candle.with_period(Some(std::time::Duration::from_secs(seconds))))
    }

    #[test]
    fn a_candles_period_is_its_bars_and_an_unknown_one_stays_unknown() {
        let state = DefaultInstrumentMarketData::default();
        let period = |kind| {
            <DataKind as VenueMarketUpdate>::bar(&state, &event(60, kind))
                .expect("the state takes the candle")
                .period
        };
        let candle = candle(60, None, None);

        assert_eq!(period(candle.clone()), None);
        assert_eq!(
            period(lasting(candle, 60)),
            Some(std::time::Duration::from_secs(60))
        );
    }

    /// Two timeframes close together: the state keeps the first, and the venue is given both, each
    /// once.
    #[test]
    fn candles_of_two_timeframes_closing_together_are_both_bars_and_a_repeat_is_not() {
        for (first, second) in [(1, 60), (60, 1)] {
            let mut state = DefaultInstrumentMarketData::default();
            let traded = |seconds| lasting(candle(60, Some(dec!(1)), None), seconds);
            assert!(fresh(&mut state, event(60, traded(first))));

            let other = event(60, traded(second));
            assert!(<DataKind as VenueMarketUpdate>::bar(&state, &other).is_some());
            assert!(fresh(&mut state, other));
            assert_eq!(
                state.candle.and_then(|held| held.period),
                Some(std::time::Duration::from_secs(first)),
                "the first is kept"
            );

            let repeat = event(60, traded(first));
            assert!(<DataKind as VenueMarketUpdate>::bar(&state, &repeat).is_none());
            assert!(!fresh(&mut state, repeat));
            let unsaid = event(60, candle(60, Some(dec!(1)), None));
            assert!(<DataKind as VenueMarketUpdate>::bar(&state, &unsaid).is_none());
            let early = event(59, traded(second));
            assert!(
                <DataKind as VenueMarketUpdate>::bar(&state, &early).is_none(),
                "a candle closing after its event is not counted"
            );
        }
    }

    /// A kind that reports no price bands never limits a venue.
    #[test]
    fn a_kind_that_says_nothing_about_bands_reports_none() {
        let event = MarketEvent {
            time_exchange: Timestamp::MIN,
            time_received: Timestamp::MIN,
            exchange: rustrade_instrument::exchange::ExchangeId::Simulated,
            instrument: InstrumentIndex::new(0),
            kind: LastPrice(dec!(100)),
        };

        assert_eq!(<LastPrice as VenueMarketUpdate>::band(&None, &event), None);
    }

    /// A kind that says nothing about trades or references gives a venue no print to average and
    /// no reference, so a reference band it is under bounds nothing.
    #[test]
    fn a_kind_that_says_nothing_about_trades_reports_no_print_and_no_reference() {
        let event = MarketEvent {
            time_exchange: Timestamp::MIN,
            time_received: Timestamp::MIN,
            exchange: rustrade_instrument::exchange::ExchangeId::Simulated,
            instrument: InstrumentIndex::new(0),
            kind: LastPrice(dec!(100)),
        };

        assert_eq!(<LastPrice as VenueMarketUpdate>::trade(&None, &event), None);
        assert_eq!(
            <LastPrice as VenueMarketUpdate>::reference(&None, &event),
            None
        );
    }
}
