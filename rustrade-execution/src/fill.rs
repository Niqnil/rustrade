use crate::market::{MarketBar, MarketSnapshot};
use rust_decimal::Decimal;
use rustrade_instrument::Side;
use serde::{Deserialize, Serialize};
use std::{fmt::Debug, time::Duration};
use thiserror::Error;

/// Everything a [`FillModel`] may price from.
///
/// # Fields are added, never removed
///
/// An implementation only ever reads this, so every increase in the simulated venue's fidelity —
/// sizes at the touch, depth, a queue position — arrives as a new field rather than as a new
/// parameter on [`fill_price`](FillModel::fill_price). That is what `#[non_exhaustive]` is for
/// here: constructing one outside this crate would turn each such addition back into a breaking
/// change, which is the churn this type exists to end.
///
/// The order's limit price is deliberately absent — see [`FillModel`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct FillContext<'a> {
    /// Which way the order trades.
    pub side: Side,
    /// How much the order asks to trade, which a size-aware impact model prices from.
    ///
    /// This is the order's whole quantity. Where the book shows less size than that, the venue
    /// fills only what the book has and prices that part at what the model returns, so a model
    /// reading this prices the order as if all of it traded.
    pub quantity: Decimal,
    /// The venue's view of the instrument. Every field is optional and absence is ordinary; see
    /// [`MarketSnapshot`].
    pub market: &'a MarketSnapshot,
}

impl<'a> FillContext<'a> {
    pub fn new(side: Side, quantity: Decimal, market: &'a MarketSnapshot) -> Self {
        Self {
            side,
            quantity,
            market,
        }
    }
}

/// Prices a fill the venue has already decided will happen.
///
/// # Backtest-only
///
/// Only simulated execution consults a `FillModel`. Live execution clients receive real fill
/// prices from the venue.
///
/// # Called only for a taker
///
/// A market order, or a limit order that is marketable when it arrives. A resting order matched
/// later fills at *its own limit price* and never reaches a fill model: a maker is paid the price
/// it quoted, and price improvement accrues to the aggressor that crossed it.
///
/// # This model does not see the limit price, and must not
///
/// A limit constrains the *result*, not the pricing. The venue clamps whatever is returned to the
/// order's limit — never above a buy's, never below a sell's — so an implementation models
/// slippage and spread and cannot produce a fill outside the order's terms.
///
/// Reading the limit here is how two of the three models this crate ships came to return the limit
/// *itself* for a marketable order: a buy limit of 51,000 arriving against an ask of 50,000 filled
/// at 51,000 — a worse price than a market order got under the same configuration. The third
/// returned the midpoint even when it sat above a buy's limit. Removing the parameter is what
/// makes that class of error unwritable rather than merely documented.
///
/// # Extensibility
///
/// Implement this to model market impact or other execution dynamics, and hand it to the venue
/// with [`SimulatedVenue::with_fill_model`]. The built-in models ([`LastPriceFillModel`],
/// [`BidAskFillModel`], [`MidpointFillModel`]) are baselines, and [`SimFillConfig`] selects one of
/// them from a serialisable configuration.
///
/// Adverse slippage, fixed or drawn at random, needs no model of its own: the venue applies its
/// [`SlippageConfig`] to whatever price the model returns, whichever model that is.
///
/// # It must be a pure function of its context
///
/// The venue may call [`fill_price`](Self::fill_price) more than once for one order, and for
/// orders that never fill: it asks, for instance, whether a short sale is priceable at all before
/// deciding to refuse it. So the same context must always give the same price, which is why this
/// takes `&self`. Randomness belongs in the venue's [`SlippageConfig`], whose seeded stream
/// advances exactly once per fill.
///
/// The price returned must be a real market price: the venue's arithmetic on it, slippage and
/// settlement included, panics on `Decimal` overflow.
///
/// # It fills optimistically by default
///
/// The venue prices a taker at the market as it stands when the order arrives, which in a backtest
/// on bars is the close of the bar the strategy has just seen. That is not look-ahead, since the
/// close is known when deciding, but it is optimistic: it assumes trading at an observed price with
/// no latency and, unless a model or slippage says otherwise, no cost of crossing.
///
/// # A book that quotes only the other side is not asked
///
/// The venue decides whether a fill can happen, and a book with offers and no bids has no one to
/// sell to: the last price says what traded before, not what anyone will pay now. So the venue
/// gives a taker whose side of the book is empty, beside a side that is not, no price without
/// asking the model, whichever model it is (see [`MarketSnapshot::lacks_counterparty`]). A market
/// with no book at all, trades alone or bars without a spread, is still the model's to price.
///
/// # Returns
///
/// `None` when the context carries nothing this model can price from — no prices at all on the
/// first ticks of a backtest, say. The venue turns that into a rejection naming the instrument
/// rather than a panic.
///
/// [`SimulatedVenue::with_fill_model`]: crate::exchange::mock::SimulatedVenue::with_fill_model
/// [`SlippageConfig`]: crate::slippage::SlippageConfig
pub trait FillModel: Debug + Send + Sync {
    fn fill_price(&self, fill: &FillContext<'_>) -> Option<Decimal>;
}

/// Fills at the last traded price, falling back to the price a taker would have to cross to.
///
/// Fallback chain: `last_price` → `best_ask` (Buy) / `best_bid` (Sell).
///
/// The simplest fill model — it ignores the spread entirely. Useful when spread modelling is
/// handled elsewhere, or when deterministic fills are preferred.
///
/// Note that with both sides of an L1 book present, `last_price` is the *microprice* rather than
/// the most recent print; see [`MarketSnapshot`].
///
/// It reads the last price ahead of the book, but the venue asks it only where the book has a
/// side for the order to trade with, or no book at all: a sell on a book with offers and no bids
/// has no price, whatever this model would give it (see [`FillModel`]).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Deserialize, Serialize,
)]
pub struct LastPriceFillModel;

impl FillModel for LastPriceFillModel {
    fn fill_price(&self, fill: &FillContext<'_>) -> Option<Decimal> {
        fill.market.last_price.or(match fill.side {
            Side::Buy => fill.market.best_ask,
            Side::Sell => fill.market.best_bid,
        })
    }
}

/// Fills at the current best ask (buys) or best bid (sells), crossing the spread as a taker does.
///
/// Falls back to `last_price` when the relevant side of the book is absent. The venue asks it for
/// such a side only where the market has no book at all, such as trades alone or bars without a
/// spread: a sell on a book with offers and no bids has no one to sell to, and the venue gives it
/// no price without asking (see [`FillModel`]). More realistic than [`LastPriceFillModel`] for
/// strategies that frequently cross the spread.
///
/// On a bar feed with no book, the sides can come from the bar: a driver that is given a bar's
/// bid/ask spread at its close builds the market as the close less and plus half of it (see
/// [`MarketSnapshot::from_price_and_spread`]), so a taker crosses half the spread. No quote need
/// be sent beside the bar, and the bar keeps its own freshness under [`StaleMarketPolicy::Wait`].
///
/// [`MarketSnapshot::from_price_and_spread`]: crate::market::MarketSnapshot::from_price_and_spread
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Deserialize, Serialize,
)]
pub struct BidAskFillModel;

impl FillModel for BidAskFillModel {
    fn fill_price(&self, fill: &FillContext<'_>) -> Option<Decimal> {
        touch(fill).or(fill.market.last_price)
    }
}

/// Fills at the midpoint of best bid and best ask.
///
/// A book with one side has no midpoint. A taker on the side the book quotes fills at its touch,
/// the only price anyone offers there. Otherwise it falls back to `last_price`, which the venue
/// asks for only where the market has no book at all: a taker on the side a one-sided book lacks
/// gets no price without the model being asked (see [`FillModel`]).
///
/// Useful when modelling execution quality between taker (crossing the spread) and maker (resting
/// at the quote), or when both sides of the book are always present in the backtest feed.
///
/// # It is optimistic for a taker
///
/// A midpoint is not a price anyone is offering, so a crossing order modelled this way saves half
/// the spread it would really have paid. The venue bounds the result by the order's own limit;
/// nothing bounds it by the touch.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Deserialize, Serialize,
)]
pub struct MidpointFillModel;

impl FillModel for MidpointFillModel {
    fn fill_price(&self, fill: &FillContext<'_>) -> Option<Decimal> {
        fill.market
            .mid_price()
            .or_else(|| touch(fill))
            .or(fill.market.last_price)
    }
}

/// The price a taker on `fill`'s side trades against at the touch: the best ask for a buy, the
/// best bid for a sell.
fn touch(fill: &FillContext<'_>) -> Option<Decimal> {
    match fill.side {
        Side::Buy => fill.market.best_ask,
        Side::Sell => fill.market.best_bid,
    }
}

/// Selects one of the built-in fill models from a serialisable configuration, as
/// [`MockExecutionConfig::fill_model`] does. Defaults to [`LastPriceFillModel`].
///
/// A model of your own cannot be named here; hand it to the venue with
/// [`SimulatedVenue::with_fill_model`] instead.
///
/// [`MockExecutionConfig::fill_model`]: crate::client::mock::MockExecutionConfig::fill_model
/// [`SimulatedVenue::with_fill_model`]: crate::exchange::mock::SimulatedVenue::with_fill_model
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub enum SimFillConfig {
    LastPrice(LastPriceFillModel),
    BidAsk(BidAskFillModel),
    Midpoint(MidpointFillModel),
}

impl Default for SimFillConfig {
    fn default() -> Self {
        Self::LastPrice(LastPriceFillModel)
    }
}

impl FillModel for SimFillConfig {
    fn fill_price(&self, fill: &FillContext<'_>) -> Option<Decimal> {
        match self {
            SimFillConfig::LastPrice(model) => model.fill_price(fill),
            SimFillConfig::BidAsk(model) => model.fill_price(fill),
            SimFillConfig::Midpoint(model) => model.fill_price(fill),
        }
    }
}

/// When a simulated venue fills a market order, as [`MockExecutionConfig::market_order_timing`]
/// selects. Defaults to [`OnArrival`](Self::OnArrival).
///
/// `#[non_exhaustive]`: other rules for when a held order is released may be added.
///
/// [`MockExecutionConfig::market_order_timing`]: crate::client::mock::MockExecutionConfig::market_order_timing
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[non_exhaustive]
pub enum MarketOrderTiming {
    /// Fill the moment the order reaches the venue, against the market it holds then.
    ///
    /// On a bar feed with no latency, that market is the close of the bar the sender has just
    /// seen: the order trades at exactly the price it decided on, with no time to react, no
    /// spread crossed and no impact. A common convention, and an optimistic one — a strategy can
    /// come to depend on it. [`NextBar`](Self::NextBar) is the pessimistic comparison.
    #[default]
    OnArrival,

    /// Hold the order until its instrument's next bar, and fill it at that bar's price.
    ///
    /// For bar data only: the venue must be fed bars, through the `bar` argument of
    /// [`SimulatedVenue::apply_market`](crate::exchange::mock::SimulatedVenue::apply_market).
    /// Anything else fails visibly rather than falling back:
    /// - a market order on an instrument the venue has never been fed a bar for is rejected, naming
    ///   this setting. That includes every market order on a
    ///   [`RequestPriced`](crate::exchange::mock::venue::VenueRegime::RequestPriced) venue, which
    ///   has no feed at all;
    /// - a tick or quote between two bars moves the market but does not release a held order.
    ///
    /// # While it is held
    /// The order is accepted as `Open`, so a cancel takes it back as it would a resting order. The
    /// venue holds what the order would cost at its current price, as it holds a limit order's
    /// cost at its limit, so two held orders cannot both spend one balance. An order the account
    /// cannot cover at that price is refused on arrival, as it is under
    /// [`OnArrival`](Self::OnArrival).
    ///
    /// # When the next bar arrives
    /// The hold is released and the order filled as a taker, at the reference price
    /// [`NextBarPrice`] picks, priced by the venue's [`FillModel`] and moved by its slippage like
    /// any other taker fill. The fill is costed afresh, and an order the account can no longer
    /// afford is cancelled and reported. So is an option sell where the bar's spread leaves no bid
    /// above zero (see [`MarketBar::spread`](crate::market::MarketBar::spread)). Its time in force
    /// decides the rest as on arrival: immediate-or-cancel keeps what the bar's size allows and
    /// ends the remainder, fill-or-kill trades all of it or nothing, and a market order's leftover
    /// is dropped, each ended as [`ImmediateRemainder`] says (cancelled by default). The fill is
    /// stamped by the venue's clock, when it is given the bar.
    ///
    /// # When the data ends first
    /// An order still held when its driver runs out of data is retired as expired, filled
    /// nothing, so every accepted order is answered.
    ///
    /// Only market orders are held for the bar. A limit order rests and matches as it always does,
    /// unless [`StaleMarketPolicy::Wait`] holds it on a stale market.
    ///
    /// Any bar releases a held order, one reported with zero volume included. To have such a bar
    /// release nothing, combine this with [`StaleMarketPolicy::Wait`].
    ///
    /// # Two bars at one instant
    /// Only the first bar of an instrument that the venue is given as of an instant is a next bar,
    /// as where bars of two timeframes close together. The other opened before an order sent on the
    /// first, so it releases nothing, and the order waits for the bar after. The instant is the
    /// bar's own, [`MarketObservation::as_of`](crate::market::MarketObservation::as_of), or the one
    /// the venue is given it at where that is `None`: two bars that closed together but are stamped
    /// apart are both next bars.
    NextBar(NextBarPrice),
}

/// Which price of the next bar fills a market order held for it. See
/// [`MarketOrderTiming::NextBar`].
///
/// `#[non_exhaustive]`: other reference prices may be added.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub enum NextBarPrice {
    /// The next bar's open, or its close for an order that arrived more than a grace period after
    /// the bar began. The realistic choice.
    ///
    /// The open is the first price the market traded at after an order that was there when the bar
    /// began. One that arrives later was not there for it, so it trades at the bar's **close**: if
    /// anything in the bar traded after the order arrived, the close did. An order sent on the
    /// close of the bar before arrives late by its latency alone, and the open is still the best
    /// estimate of what it traded at, so an order within [`MockExecutionConfig::next_bar_grace`] of
    /// the bar's beginning is given the open too.
    ///
    /// **On a live feed a bar is also delivered late,** and the next began when it ended, not when
    /// it came. The default grace allows for latency alone, so an order sent on a bar trades at the
    /// next one's close if the delivery took longer than the grace leaves: set a grace that covers
    /// both.
    ///
    /// # When a bar began
    /// Its [`period`](crate::market::MarketBar::period) before it ended, but no earlier than the end
    /// of the bar before it, if that is of the same timeframe: a bar cut short by its session is
    /// still labelled a whole period long. **Give bars their period.** One that states none is
    /// taken to begin where the instrument's last bar ended, so after a gap in the feed it covers
    /// the gap, and an order sent in the gap trades at the close. Nothing says when the first bar a
    /// venue sees, or sees after a restore, began if it states no period, nor one it is given after
    /// a later bar: that gives the open to every order that arrived by the grace period after it
    /// ended.
    ///
    /// Where the instrument has a session calendar ([`MockExecutionConfig::sessions`]), a bar
    /// begins no earlier than the first session it holds anything from. So an order sent overnight
    /// trades at the open of the next day's bar, though a daily bar begins a day before it ends:
    /// from one trading day to the next, at the close before if bars are stamped at the close.
    /// Without a calendar the venue cannot tell, and an order that arrives more than the grace
    /// period after that instant trades at the close. A bar that holds trading from before the
    /// session too, as on a feed of extended hours, still gives its own open, which can be from
    /// before the order.
    ///
    /// A bar of any timeframe releases the order. Where a longer bar and a shorter one close at one
    /// instant, feed the shorter first: an order sent on the short close before them arrived partway
    /// through the longer bar, and would trade at its close.
    ///
    /// [`MockExecutionConfig::next_bar_grace`]: crate::client::mock::MockExecutionConfig::next_bar_grace
    /// [`MockExecutionConfig::sessions`]: crate::client::mock::MockExecutionConfig::sessions
    Open,

    /// The next bar's worst price for the order: its high for a buy, its low for a sell.
    ///
    /// A deliberately **pessimistic bound**, not a model. A market order fills near the start of
    /// the next bar, not at its extreme, so this overstates the cost of trading, and the more so
    /// the longer or more volatile the bar. Its use is as a stress test: a strategy that still
    /// makes money under it does not owe its edge to fill quality. It already charges more than
    /// any slippage would, so combining it with slippage counts the same cost twice.
    ///
    /// It is the whole bar's extreme for an order that arrived partway through the bar too, which
    /// is never better than the extreme of what was left of it.
    AdverseExtreme,
}

/// What a simulated venue does with an order when the instrument's market is stale, as
/// [`MockExecutionConfig::stale_market`] selects. Defaults to [`Off`](Self::Off).
///
/// # The problem it addresses
/// A venue fed a market keeps the last one it saw for each instrument, and by default fills an
/// order against it however old it is. On a bar feed, a market order on an instrument with no bar
/// at the current instant therefore fills at the close of its last bar, which may be minutes, hours
/// or a weekend old, and so does a limit order that close crosses. A real order would not get that
/// price: in a quiet market it trades against the book, and in an outage, a halt or a closed market
/// it is refused or waits for the reopen, filling at a price that may have gapped. A bar that only
/// carries the previous close forward, with zero volume, makes this worse: it looks recent, but
/// nothing traded.
///
/// A venue cannot tell a quiet market from a dead feed or a halt by looking at bars, and this
/// policy does not try to. It treats an old market as one nobody can trade in yet.
///
/// # When to turn it on, and why it is off by default
/// Turn it on for bar feeds, with a `max_age` a little over the bar interval, so that only a
/// market with a missing bar counts as stale. It stays off by default because a venue cannot know
/// a feed's bar interval, and because on a quote or tick feed the book stays valid until it is
/// replaced: a quiet book is still a book an order can trade against.
///
/// `#[non_exhaustive]`: other actions on a stale market may be added.
///
/// [`MockExecutionConfig::stale_market`]: crate::client::mock::MockExecutionConfig::stale_market
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[non_exhaustive]
pub enum StaleMarketPolicy {
    /// Fill an order against the market the venue holds, however old.
    #[default]
    Off,

    /// An order arriving when the instrument's last fresh observation is more than `max_age` old
    /// waits for the next one, and an observation that is not fresh fills no resting order.
    ///
    /// # What is fresh
    /// An observation the driver marks [`fresh`](crate::market::MarketObservation::fresh): a
    /// trade, a quote, or a bar something traded in. A bar reported with zero volume still moves
    /// the price the venue holds, but not the instant the market's age is measured from. A bar's
    /// spread is part of the bar, not a quote: a driver that builds the market's bid and ask from
    /// it leaves the bar's freshness as it is, so a spread on a bar where nothing traded does not
    /// make the market fresh. A quote sent beside such a bar, by contrast, is an observation of
    /// its own and fresh, which is why a spread on a bar feed belongs on the bar. An
    /// observation exactly `max_age` old is still fresh, so a `max_age` of zero accepts an order
    /// only at the instant of a fresh observation.
    ///
    /// A bar that repeats trading the venue already matched against, as an hourly bar beside
    /// one-second bars does, is as old as the trading it repeats (see [`RestingFill`]'s
    /// `# A feed of more than one timeframe`). However much traded in it, the venue does not take
    /// it as fresh. Beside quotes alone, or quotes and trades unless the queue is modelled
    /// ([`QueueModel::Displayed`]), a bar repeats nothing, and is fresh if something traded in it.
    ///
    /// An instrument whose venue has no price at all is not stale but unpriced: its market orders
    /// are rejected and its limit orders rest, as they do without this policy.
    ///
    /// # A feed reported down
    /// Age alone cannot tell a quiet market from a dead feed. A driver that learns its feed has
    /// stopped delivering an instrument, because the stream is reconnecting or has ended, says so
    /// with
    /// [`SimulatedVenue::mark_market_stale`](crate::exchange::mock::SimulatedVenue::mark_market_stale).
    /// The market then counts as stale, however recently it was observed fresh, until its next
    /// fresh observation. The `rustrade` crate's paper venues and `SimRunner` do this for every
    /// instrument priced from an exchange whose stream reconnects, and paper venues also for every
    /// instrument when the stream ends. `SimRunner` marks nothing when its data ends, since nothing
    /// arrives after it. A driver that never calls it leaves this policy judging by age alone,
    /// which is all it can do for a connection that stays open but goes silent.
    ///
    /// # What waits
    /// Every order arriving on a stale market, market and limit alike: whether the old market
    /// crosses a limit order says nothing about whether the market it will trade in does. The
    /// order is accepted as `Open` and held as [`MarketOrderTiming::NextBar`] holds a market
    /// order: a cancel takes it back, and the venue holds what it would cost arriving now. That
    /// is the current price for a market order, capped at the limit for a limit order that price
    /// crosses, and the limit for one it does not cross. An order the account cannot cover is
    /// refused on arrival. While it is held, nothing fills it: not even an observation that
    /// crosses its limit, until that observation is fresh.
    ///
    /// An immediate-or-cancel or fill-or-kill order is rejected instead, with a reason naming
    /// this policy: it asked to trade now or not at all. That includes the immediate-or-cancel
    /// orders an engine sends to close positions, so a strategy closing out on a stale instrument
    /// has to try again once its market is fresh. An order already past its own deadline expires,
    /// as it would on a fresh market.
    ///
    /// # When it fills
    /// On the instrument's next fresh observation, as if it had arrived just after it, to the
    /// market that observation leaves: a trade's or quote's price, or a bar's close.
    /// - A market order is priced by the venue's [`FillModel`] from that market, moved by its
    ///   slippage, and costed afresh, as any taker fill is.
    /// - A limit order that market crosses trades the same way, capped at its limit, up to the
    ///   size the market has, and the rest of it joins the book at its limit. One that market does
    ///   not cross joins the book whole, at its limit. A post-only one that market crosses is
    ///   cancelled, whatever the venue's [`PostOnlyCrossing`]: it was acknowledged when it was
    ///   held, so it cannot be refused as it would have been on arrival.
    ///
    /// A fill is stamped at the observation's instant and follows the fills of orders already
    /// resting, which the observation crossed first; a limit order joining the book then is not
    /// crossed by the observation that released it. An order the account can no longer afford, or
    /// a market order that the market cannot price, is cancelled and reported.
    ///
    /// Only an observation of that instrument releases a held order: a clock moving, or a fresh
    /// observation of another instrument, never does. A deadline the order carries still retires
    /// it, and an order still waiting when its driver runs out of data is retired as expired,
    /// filled nothing.
    ///
    /// # Resting orders
    /// A limit order already resting is filled, as without this policy, when a fresh observation
    /// reaches it under [`RestingFill`]. An observation that is not fresh, such as a bar reported
    /// with zero volume, still moves the price the venue holds but fills no resting order, however
    /// far it moves: it is not evidence that anything traded there. The close of a bar that repeats
    /// trading already matched is, so it can still fill an order it reaches, as [`RestingFill`]'s
    /// `# A feed of more than one timeframe` says.
    ///
    /// # With [`MarketOrderTiming::NextBar`]
    /// Every market order already waits for its instrument's next bar and fills at that bar's
    /// price, so a fresh market changes nothing for one. A limit order arriving on a stale market
    /// waits for the next bar too, and is decided against that bar's price as a market order is
    /// priced from it. What it does not trade there rests at its limit, joining its queue when the
    /// venue is given that bar. The bar's close can fill it, as [`RestingFill`] says, and lows and
    /// highs count for it from the first bar that began once it was queued: the next one, or the
    /// one after that where the bar was delivered late. On a fresh market a limit order is decided
    /// on arrival, as without this policy. A bar reported with zero volume
    /// releases nothing: the orders held for it wait for the next bar something traded in, except
    /// an immediate-or-cancel or fill-or-kill order, which the bar ends as [`ImmediateRemainder`]
    /// says, since it had nothing to trade. An immediate-or-cancel or fill-or-kill order arriving
    /// on a stale market is rejected, as above.
    ///
    /// A bar that repeats trading already matched releases the orders that arrived before the last
    /// of that trading. For those that arrived at it or later the venue has seen nothing trade
    /// since, so to them it is as a bar with zero volume.
    ///
    /// # Needs a market feed
    /// A [`RequestPriced`](crate::exchange::mock::venue::VenueRegime::RequestPriced) venue, the
    /// kind `MockExchange` drives, has no market feed to measure an age from, so it rejects every
    /// market order, naming this policy (it accepts no limit order at all). On a venue that is fed
    /// a market, an instrument it has never been fed has no price at all, and its market orders are
    /// rejected as unpriced, as above.
    ///
    /// # Serialised
    /// `max_age` is a [`Duration`], so it serialises as seconds and nanoseconds:
    /// `{"Wait":{"max_age":{"secs":90,"nanos":0}}}`.
    Wait {
        /// How old the last fresh observation may be for an order to be decided on arrival.
        max_age: Duration,
    },
}

/// What a simulated venue does with an order at the instrument's price band, such as a Limit
/// Up-Limit Down band, as [`MockExecutionConfig::band_policy`] selects. Defaults to
/// [`Clip`](Self::Clip).
///
/// The venue learns the band from its market feed, through
/// [`MarketObservation::band`](crate::market::MarketObservation::band). An instrument it has heard
/// no band for, or whose band sets no limit on a side, trades as if there were none on that side,
/// under either policy.
///
/// # What both policies share
/// - **Nothing trades beyond the band.** A buy never fills above the band's upper limit, and a
///   sell never below its lower one, whether it arrives, rests, is released after being held, or
///   is amended. Only the side an order trades toward bounds it: see
///   [`VenuePriceBand::limit_for`].
/// - **A market order trades as if the band's limit were its own.** What the market cannot fill
///   within the band is ended as [`ImmediateRemainder`] says (cancelled by default), an
///   immediate-or-cancel order keeping what it got, and a fill-or-kill order is ended whole unless
///   all of it fills within the band. So is a market order the venue held for the next bar or a
///   fresh market, when it is released.
/// - **Cancels always pass,** and an order's own terms never change: the venue reports the limit
///   it was sent with, and holds what the order would cost at that limit.
///
/// # What it does not cover
/// - **Trades the venue starts itself:** a
///   [margin liquidation](crate::margin::SpotMarginLiquidation) and an
///   [expiry sell-out](crate::expiry::ExpirySellOut) trade at the market the venue holds, inside
///   the band or not.
/// - **The band's other side.** A buy is not bounded by the lower limit, nor a sell by the
///   upper: a buy priced below the lower limit rests as it would with no band.
/// - **A band that has gone stale.** The venue keeps the last band its feed reported until the
///   feed reports another, across a feed gap, a reconnection, a session close and the night, as
///   it keeps the last trading state. A feed that republishes bands only when they change can
///   leave an old band bounding orders until its next report.
/// - **A Limit State or a pause the band leads to.** The venue does not watch the market against
///   the band: a feed reports a pause as a trading state, which is [`HaltPolicy`]'s.
/// - **An exchange's slide.** An exchange may reprice an order through the band to the band and
///   report the new price to its members. A broker's client sees its order keep its limit, as
///   here.
/// - **A venue's own reference-price band,** such as Binance's `PERCENT_PRICE_BY_SIDE` filter,
///   which the venue computes rather than publishes. That is an order rule, not this policy:
///   [`OrderRules::reference_band`](crate::rules::OrderRules::reference_band).
///
/// `#[non_exhaustive]`: other venues' rules, such as sliding an order to the band, may be added.
///
/// [`MockExecutionConfig::band_policy`]: crate::client::mock::MockExecutionConfig::band_policy
/// [`VenuePriceBand::limit_for`]: crate::market::VenuePriceBand::limit_for
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[non_exhaustive]
pub enum BandPolicy {
    /// Accept an order priced through the band, keep its limit, and never fill it beyond the band,
    /// as a broker's client sees an order an exchange slid to the band: its limit unchanged, and
    /// filled no further than the band.
    ///
    /// - **A limit order** priced through the band is accepted. On arrival it trades only against
    ///   a market within both its limit and the band, at a price no worse than either, and the
    ///   rest rests at its own limit.
    /// - **A resting limit order** crosses only a market within both. Where the band's limit is
    ///   better than its own, it fills at the band's: filling at its own limit would trade beyond
    ///   the band.
    /// - **An amend** is decided as an arriving order is: an order repriced through the band is
    ///   amended, and trades no further than the band.
    #[default]
    Clip,

    /// Refuse a limit order priced through the band, and an amend that reprices one through it,
    /// as a venue that refuses an order outside its band does.
    ///
    /// Each is rejected with
    /// [`ApiError::OutsidePriceBand`](crate::error::ApiError::OutsidePriceBand), naming the
    /// band's limit and the order's price, and moves nothing. A market order has no price to
    /// refuse, and trades within the band as under [`Clip`](Self::Clip). So does an order resting
    /// when the band moves through its limit: the venue keeps it, since only an arriving order or
    /// an amend is refused.
    Reject,
}

/// What a simulated venue does with an order while the instrument is halted, paused or quoting
/// only, as [`MockExecutionConfig::halt_policy`] selects. Defaults to [`Hold`](Self::Hold).
///
/// The venue learns the state from its market feed, through
/// [`MarketObservation::trading`](crate::market::MarketObservation::trading): every
/// [`VenueTradingState`] but [`Trading`](crate::market::VenueTradingState::Trading) stops it
/// matching, under either policy. An instrument it has heard no state for trades.
///
/// # What both policies share
/// - **Cancels always pass.** Every venue documented takes a cancel during a halt.
/// - **Resting orders stay, unmatched.** An observation during the halt, such as a quote while the
///   instrument quotes only, crosses no resting order and releases no held one, however far it
///   moves the price the venue holds. That price still values what the account holds.
/// - **Deadlines keep running.** A good-till-date order, a day order at the close and an option
///   at its expiry are retired as they would be on a trading market.
/// - **Orders already held wait.** A market order held for the next bar under
///   [`MarketOrderTiming::NextBar`], or an order held for a fresh market under
///   [`StaleMarketPolicy::Wait`], is released only after the resume. A bar during the halt
///   releases nothing, and ends the immediate-or-cancel and fill-or-kill orders held for it as
///   [`ImmediateRemainder`] says (cancelled by default), as a bar with nothing traded in it does.
///
/// # The resume
/// The venue resumes on the feed's report that the instrument trades again, but matches only
/// what it observes after that report. Until its first
/// [`fresh`](crate::market::MarketObservation::fresh) observation after the resume it handles an
/// order as [`Hold`](Self::Hold) does, under either policy, so that nothing fills at a price from
/// the halt. That observation crosses the resting
/// orders it reaches, each at its limit, then releases the held orders, as a fresh observation
/// releases them under [`StaleMarketPolicy::Wait`]. A bar that repeats trading already matched is
/// not one, since that trading may be from before the halt.
///
/// What counts as after the report is the order the venue is fed in, not the observation's own
/// stamp: the venue's clock never runs back, so an observation fed after the report is the
/// venue's next.
///
/// **No reopening auction is modelled.** A venue that reopens with a single-price cross fills
/// every order that crosses at that one price. Here a held market order fills at the first trade
/// or quote after the resume, which in US equity data is the reopening print, and a resting limit
/// order fills at its own limit, as a resting order inside a session does here (see
/// [`RestingFill`]).
///
/// # What it does not cover
/// - **Trades the venue starts itself:** a
///   [margin liquidation](crate::margin::SpotMarginLiquidation) and an
///   [expiry sell-out](crate::expiry::ExpirySellOut) trade at the market the venue holds, halted
///   or not.
/// - **Price bands,** such as Limit Up-Limit Down bands: those are [`BandPolicy`]'s.
/// - **A report the feed never delivers.** The venue trusts the feed to report the resume. A
///   feed gap or reconnection keeps the last state heard, since the instrument may still be
///   halted: a resume reported while the feed was down, or never reported, leaves the instrument
///   halted, holding or refusing every order on it, until the feed next reports it trading and
///   is then observed fresh (see `# The resume`). A caller whose feed can lose statuses must
///   handle that.
///
/// `#[non_exhaustive]`: other venues' rules, such as cancelling every order on a halt, may be
/// added.
///
/// [`MockExecutionConfig::halt_policy`]: crate::client::mock::MockExecutionConfig::halt_policy
/// [`VenueTradingState`]: crate::market::VenueTradingState
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[non_exhaustive]
pub enum HaltPolicy {
    /// Accept an order and hold it until the instrument trades again, as US equity exchanges and
    /// Alpaca do.
    ///
    /// - **A market order** is accepted as `Open` and held, as
    ///   [`StaleMarketPolicy::Wait`] holds one: the venue holds what it would cost at the price
    ///   it holds now, a cancel takes it back, and it fills as a taker at the market of the
    ///   venue's first fresh observation after the resume (under
    ///   [`MarketOrderTiming::NextBar`], its first fresh bar after the resume). An order the
    ///   account cannot cover, or one on an instrument the venue has no price for, is refused on
    ///   arrival, as on a trading market.
    /// - **A limit order** is accepted and rests at its limit, crossed by nothing until the
    ///   resume, whatever the halted market shows. A post-only one rests too.
    /// - **An amend** of a resting order is made, and the order rests as amended, trading nothing:
    ///   the venue does not decide it against the halted market, so a post-only order amended
    ///   through it is not refused, and a stale market under [`StaleMarketPolicy::Wait`] does not
    ///   refuse it either.
    /// - **An immediate-or-cancel or fill-or-kill order** is rejected with
    ///   [`ApiError::NotTrading`](crate::error::ApiError::NotTrading): it asked to trade now or
    ///   not at all. An order already past its own deadline expires, as it would on a trading
    ///   market.
    #[default]
    Hold,

    /// Refuse new orders and amends while the instrument is not trading, as Binance spot does
    /// for a symbol in `HALT` or `BREAK`.
    ///
    /// Each is rejected with [`ApiError::NotTrading`](crate::error::ApiError::NotTrading),
    /// naming the state, and moves nothing. An order already past its own deadline expires, as it
    /// would on a trading market.
    ///
    /// A closed trading session decides before the feed's state: while the instrument's session
    /// is closed under a [`ClosedSessionPolicy`](crate::client::mock::ClosedSessionPolicy) that
    /// holds orders, an order arriving is queued for the open, whatever the feed reports, as a
    /// broker queues it overnight without knowing whether the instrument will trade at the open.
    Reject,
}

/// How a simulated venue ends the part of an order that was asked to trade now and could not, as
/// [`MockExecutionConfig::immediate_remainder`] selects. Defaults to
/// [`Cancelled`](Self::Cancelled).
///
/// # What it covers
/// - **An immediate-or-cancel or fill-or-kill limit order's unfilled part,** all or some of it: the
///   order was not marketable on arrival, or the book held less than its quantity (an
///   immediate-or-cancel order keeps what it got, a fill-or-kill order trades nothing).
/// - **A market order's leftover,** the part the book had no size left to fill, which has no limit
///   price to rest at.
///
/// What the order filled, what it held and released, and the events and their order are the same
/// under [`Cancelled`](Self::Cancelled) and [`Expired`](Self::Expired). What differs is the order's
/// last state, from [`Cancelled`](crate::order::state::InactiveOrderState::Cancelled) to
/// [`Expired`](crate::order::state::InactiveOrderState::Expired), which a later lookup of the
/// order reports, and so the answer to a later cancel or amend of it:
/// [`ApiError::OrderAlreadyCancelled`](crate::error::ApiError::OrderAlreadyCancelled) under
/// `Cancelled`, and
/// [`ApiError::OrderAlreadyExpired`](crate::error::ApiError::OrderAlreadyExpired) under `Expired`.
///
/// [`RefusedWhenUnfilled`](Self::RefusedWhenUnfilled) differs for an order that traded nothing on
/// arrival: the venue refuses it instead of accepting it and ending it.
///
/// # What it does not cover
/// Every other ending stays [`Cancelled`](crate::order::state::InactiveOrderState::Cancelled)
/// under every setting: a cancel the sender asked for, an order the account could no longer afford,
/// one the venue could not price, and one a liquidation or an expiry sell-out cancels. An order
/// that reaches its own deadline, the end of the run, or the venue's execution range expires with
/// its own reason under all of them.
///
/// A post-only order that would have taken liquidity is not ended by this setting either:
/// [`PostOnlyCrossing`] decides it.
///
/// `#[non_exhaustive]`: other venues' endings may be added.
///
/// Serialised as the variant's name (`"Cancelled"`, `"Expired"`). The names are a stored format:
/// they are not renamed. A config naming a variant a build does not know does not deserialise in
/// that build.
///
/// [`MockExecutionConfig::immediate_remainder`]: crate::client::mock::MockExecutionConfig::immediate_remainder
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[non_exhaustive]
pub enum ImmediateRemainder {
    /// End it as [`Cancelled`](crate::order::state::InactiveOrderState::Cancelled), carrying what
    /// the order filled, as Alpaca and IBKR do.
    #[default]
    Cancelled,

    /// End it as [`Expired`](crate::order::state::InactiveOrderState::Expired), carrying what the
    /// order filled, as Binance spot does.
    ///
    /// The reason follows the order's kind:
    /// - **A limit order** (immediate-or-cancel or fill-or-kill) expires with
    ///   [`ImmediateUnfilled`], as Binance reports it.
    /// - **A market order** expires with [`InsufficientLiquidity`]: a market order carries no time
    ///   in force on Binance, and what it leaves unfilled is what the book had no size for.
    ///   Binance documents that it expires such an order, but not which reason it gives; this
    ///   one is the closest Binance names, and has not been observed on its testnet. It also
    ///   covers a market order the venue's price band ([`BandPolicy`]) stops, and a held
    ///   immediate market order that a bar with nothing traded in it, or a halted bar, drops.
    ///
    /// [`ImmediateUnfilled`]: crate::order::state::EndReason::ImmediateUnfilled
    /// [`InsufficientLiquidity`]: crate::order::state::EndReason::InsufficientLiquidity
    Expired,

    /// Refuse an order that trades nothing on arrival, as Hyperliquid does; end one that traded
    /// in part as [`Cancelled`](Self::Cancelled) does, with no reason.
    ///
    /// An immediate-or-cancel or fill-or-kill order that finds nothing to match, a fill-or-kill
    /// order the book cannot fill whole, and a market order the book has no size for, are
    /// rejected with [`ApiError::OpenRefused`](crate::error::ApiError::OpenRefused). Nothing is
    /// reserved and no order id is consumed, as for any other refusal on arrival. The refusal's
    /// reason follows the order's kind:
    /// - **A limit order** (immediate-or-cancel or fill-or-kill) is refused with
    ///   [`OpenRefusal::ImmediateUnfilled`](crate::error::OpenRefusal::ImmediateUnfilled).
    /// - **A market order** is refused with
    ///   [`OpenRefusal::InsufficientLiquidity`](crate::error::OpenRefusal::InsufficientLiquidity).
    ///   Hyperliquid's client sends no plain market order, so this stands in for the venue's
    ///   refusal of a triggered market order that finds no liquidity.
    ///
    /// An order that traded in part keeps its fill, and what it could not fill ends as
    /// [`Cancelled`](crate::order::state::InactiveOrderState::Cancelled) with no reason.
    ///
    /// Only an arrival that trades nothing can be refused. An order the venue held on arrival
    /// (for a stale market, a halt, a closed session, or the next bar under
    /// [`MarketOrderTiming::NextBar`]) was accepted, so one that then trades nothing when it is
    /// released ends as [`Cancelled`](Self::Cancelled) does, with no reason.
    RefusedWhenUnfilled,
}

/// What a simulated venue does with a post-only order that would trade at once when it arrives, as
/// [`MockExecutionConfig::post_only_crossing`] selects. Defaults to [`Refused`](Self::Refused).
///
/// A post-only order promises never to take liquidity, so one the market already crosses cannot be
/// placed as it asked. Venues differ in how they say so: Binance spot and Hyperliquid refuse the
/// order, and some venues accept it and cancel it.
///
/// # What it covers
/// A post-only limit order that the market crosses at the moment it arrives, having traded
/// nothing.
///
/// # What it does not cover
/// An order the venue *held* on arrival (for a stale market, a halt, a closed session, or the next
/// bar) was acknowledged, so one that would take liquidity when it is released cannot be refused:
/// it is cancelled with
/// [`EndReason::PostOnlyWouldTake`](crate::order::state::EndReason::PostOnlyWouldTake) under both
/// settings. An amend that would make a resting post-only order take liquidity is refused with
/// [`AmendRefusal::WouldTakeLiquidity`](crate::error::AmendRefusal::WouldTakeLiquidity) under both
/// as well.
///
/// `#[non_exhaustive]`: other venues' endings may be added.
///
/// Serialised as the variant's name (`"Refused"`, `"Cancelled"`). The names are a stored format:
/// they are not renamed. A config naming a variant a build does not know does not deserialise in
/// that build.
///
/// [`MockExecutionConfig::post_only_crossing`]: crate::client::mock::MockExecutionConfig::post_only_crossing
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[non_exhaustive]
pub enum PostOnlyCrossing {
    /// Refuse the order, as Binance spot and Hyperliquid do: it is rejected with
    /// [`ApiError::OpenRefused`](crate::error::ApiError::OpenRefused) carrying
    /// [`OpenRefusal::WouldTakeLiquidity`](crate::error::OpenRefusal::WouldTakeLiquidity).
    ///
    /// Nothing is reserved and no order id is consumed, as for any other refusal on arrival. The
    /// sender can re-price and resend.
    #[default]
    Refused,

    /// Accept the order and cancel it at once, having traded nothing, with
    /// [`EndReason::PostOnlyWouldTake`](crate::order::state::EndReason::PostOnlyWouldTake), as a
    /// venue that accepts such an order and then cancels it does.
    Cancelled,
}

/// What trade price a simulated venue takes as having filled a resting limit order, as
/// [`MockExecutionConfig::resting_fill`] selects. Defaults to [`TradeThrough`](Self::TradeThrough).
///
/// # What it covers
/// The trade prices a venue sees, which say what traded but not whose order it was:
/// - **a trade print**, on a feed with no book: the observation's
///   [`last_price`](crate::market::MarketSnapshot::last_price). Under
///   [`QueueModel::Displayed`] a print is also evidence on a feed with a book: see [`QueueModel`];
/// - **a bar's extreme**: its [`low`](crate::market::MarketBar::low) for a resting buy, its
///   [`high`](crate::market::MarketBar::high) for a resting sell.
///
/// Orders at one price fill in the order they arrived. A trade **at** a resting order's limit shows
/// that some of the queue at that price traded, not that this order did; a trade **through** it
/// shows that the whole queue at that price was taken first.
///
/// An order whose queue is known under [`QueueModel::Displayed`] is not judged by this rule for a
/// print at or through its limit: the queue is, and `Touch` and `TradeThrough` do not differ for
/// it. This rule then governs the orders whose queue is unknown, and bars.
///
/// # Which bars count for an order
/// A bar counts for an order only if it began once the order had joined its queue at the venue:
/// what traded before the order arrived could not have filled it, and a bar does not say when in
/// it its low or high traded. An order the venue receives during a bar is tested against that
/// bar's close, which traded after it arrived, and against the low and high of the bars after it.
///
/// With [`VenueLatency`](crate::client::mock::VenueLatency) above zero, that includes an order
/// sent on a bar's close where the next bar begins at that close, as within a session or around the
/// clock: it reaches the venue just after the next bar began, so the next bar tests it on its close
/// alone, and its low and high count from the bar after that. A strategy
/// that rests limit orders in reaction to bars sees that one-bar delay on a feed of bars. It
/// errs towards fewer fills: live, such an order misses only what traded in the first moments of
/// the next bar, before it arrived.
///
/// [`NextBarPrice::Open`]'s `# When a bar began` says when that is. So where the instrument has a
/// session calendar, the next day's bar counts for an order sent on a daily close, latency
/// included, or overnight. Without one it counts only for an order there by the instant its period
/// says it began: from one trading day to the next, the close before if bars are stamped at the
/// close. Give the calendar the hours the bars cover: if a bar holds trading from before its
/// session, as on a feed of extended hours, an order sent before the open can fill from a price
/// that traded before it was sent.
///
/// A resting order is judged by the same instant as a market order held for the bar, with two
/// differences. Under [`NextBarPrice::Open`], a held order still trades at the open if it arrived
/// up to [`next_bar_grace`](crate::client::mock::MockExecutionConfig::next_bar_grace) after it. And
/// where nothing says when a bar began, as for an instrument's first one if it states no period, a
/// held order is taken as on time if it arrived up to that grace after the bar ended, while the
/// bar's low and high count for no resting order.
///
/// # A feed of more than one timeframe
/// A bar repeats the trades, or the finer bars, that it was built from. So a bar that says its
/// [`period`](crate::market::MarketBar::period) is left out for resting orders if it began before
/// the last instant they were matched up to, by a trade print or by a bar of another timeframe:
/// what it holds was matched already, in more detail. Its low, its high and its volume then count
/// for nothing. In a stretch with no finer data at all, the coarser bar is matched as the only one
/// is.
///
/// - **A bar left out is as old as what it repeats,** so the venue does not take it as
///   [`fresh`](crate::market::MarketObservation::fresh). See [`StaleMarketPolicy::Wait`] and
///   [`HaltPolicy`]'s `# The resume`.
/// - **Only whole bars are left out.** Where the finer data covers part of a bar, a low or high
///   reached in the rest of it fills nothing.
/// - **The venue still takes its price from a bar left out.** On a feed with no book, its close is
///   the last price traded, and fills an order it reaches unless [`RestingLiquidity::Capped`] limits
///   the fill to a volume. The sides a bar's spread quotes are a book, as from any other bar.
/// - **A bar covers its opening instant and not its closing one,** so a print stamped at its open is
///   one it repeats.
/// - **Bars of one timeframe are never taken as repeats of one another,** but for the latest one
///   delivered again, as of the same instant. Their labels can overlap, where a session cuts a bar
///   short, or a daily bar is labelled from its first trade. A bar whose label begins inside the
///   bar before it is taken to begin where that one ended. Periods of 28 days or more that differ
///   by up to three are one timeframe, since months vary in length.
/// - **A bar with no period is matched as if it were the only one,** so beside finer data it can
///   fill an order twice over under [`RestingLiquidity::Capped`], or from a price that traded
///   before the order arrived.
/// - **A print beside a book** counts only where the queue is modelled
///   ([`QueueModel::Displayed`]). Otherwise it reaches no order, and a bar is still matched.
/// - **A venue restored from a snapshot** does not know what was matched before it, so the first
///   bar that covers trading from before the snapshot can fill a part-filled order from it again,
///   and is fresh.
///
/// # What it does not cover
/// How much fills. A reached order fills its whole remainder unless the venue is configured with
/// [`RestingLiquidity::Capped`], which limits it to what traded in the print or bar that reached
/// it.
///
/// A trade at the limit is given to the order as if it were first in line at its price, unless the
/// venue is configured with [`QueueModel::Displayed`], which puts the size the feed displays there
/// ahead of it.
///
/// A book is judged at the touch under both settings: an offer at or below a resting buy's limit
/// fills it. A book cannot be locked, so an offer resting at the buy's own price means every bid
/// at that price, this one included, was taken first.
///
/// Nor does it change an order that is marketable on arrival, which takes against the market it
/// arrives to as before: on a feed with no book, an order arriving with the last trade at its limit
/// still fills at once.
///
/// `#[non_exhaustive]`: other rules may be added.
///
/// Serialised as the variant's name (`"TradeThrough"`, `"Touch"`). The names are a stored format:
/// they are not renamed. A config naming a variant a build does not know does not deserialise in
/// that build.
///
/// [`MockExecutionConfig::resting_fill`]: crate::client::mock::MockExecutionConfig::resting_fill
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[non_exhaustive]
pub enum RestingFill {
    /// Only a trade strictly through the limit fills it: below a buy's limit, above a sell's.
    ///
    /// The cautious reading: a trade at the limit may have been an order ahead of this one in the
    /// queue at that price.
    #[default]
    TradeThrough,

    /// A trade at the limit fills it too.
    ///
    /// The optimistic reading, as if this order were first in the queue at its price. Running a
    /// backtest under both settings shows how much of a result depends on fills at the limit.
    Touch,
}

impl RestingFill {
    /// Whether a trade at `price` fills an order resting on `side` at `limit`, under this rule.
    pub(crate) fn fills(self, side: Side, limit: Decimal, price: Decimal) -> bool {
        match (self, side) {
            (Self::TradeThrough, Side::Buy) => price < limit,
            (Self::TradeThrough, Side::Sell) => price > limit,
            (Self::Touch, Side::Buy) => price <= limit,
            (Self::Touch, Side::Sell) => price >= limit,
        }
    }
}

/// How much of a resting limit order a simulated venue fills when the market reaches it, as
/// [`MockExecutionConfig::resting_liquidity`] selects. Defaults to [`Unlimited`](Self::Unlimited).
///
/// Which prices reach an order is [`RestingFill`]'s question. This one is how much of the
/// order's remainder they fill.
///
/// # What the cap measures
/// Under [`Capped`](Self::Capped), a resting order that a trade print or a bar reaches fills at
/// most what traded, shared by this account's resting orders on the instrument and spent
/// once per observation:
/// - **A trade print** gives the print's [`size`](crate::market::MarketTrade::size) to the
///   orders it reaches under [`RestingFill`], best price first within a side. A size reached at
///   the limit under [`RestingFill::Touch`] goes whole to this account's orders: with no queue
///   modelled, nothing else is ahead of them.
/// - **A bar** gives a share of its [`volume`](crate::market::MarketBar::volume), the
///   [`bar_share`](Self::Capped::bar_share), to the orders its low or high reaches, or its close
///   where the bar does not count for an order. The share is one pool for the whole bar, both
///   sides together, so a bar reaching a resting buy at its low and a resting sell at its high
///   gives the two at most that share between them, spent by whichever side's next order joined
///   its queue earlier, each side still best price first. This account never trades more than
///   the share of one bar's volume.
///
/// An order given less than its remainder fills that much and keeps resting, in its place in its
/// queue: the rest is tested again on later observations until it fills or is cancelled. Each
/// partial fill is reported as it happens, as a trade and the order's new open state. A fill of
/// exactly the remainder ends the order as filled. Where the instrument has a quantity step (see
/// [`OrderRules`](crate::rules::OrderRules)), a share is rounded down to it, and an order given
/// less than a step is not filled.
///
/// # Where it does not cap
/// - **A book is never capped.** An offer at or below a resting buy's limit fills it whole under
///   both settings, since the size a book shows is what is left after trading, not what traded.
///   So a feed with a book, whether of quotes alone or of quotes and trades, fills a resting
///   order whole once its book reaches it, and the cap changes nothing there. It bites on a feed
///   of trades with no book, on a feed of bars, and, under [`QueueModel::Displayed`], on the
///   prints of a feed that has a book.
/// - **An unsized print or bar is not capped, and warns.** A print whose size is not given, or a
///   bar whose volume is not, reaches the order as it does under `Unlimited`. The venue logs a
///   rate-limited warning, since a cap that quietly does not apply is not the one asked for.
/// - **A price with nothing traded at it does not fill.** The venue holds the last price it was
///   told. An observation that is neither a print nor a bar leaves that price where it was, and
///   is no evidence that more traded at it, so it fills nothing: otherwise an order part-filled
///   by one print would fill the rest on the next quote. So a feed that reports prices alone, with
///   no prints, bars or book, never fills a resting order under `Capped`, and nothing is logged:
///   the cap needs a driver that reports each trade's size or each bar's volume.
///
/// # Known limitations
/// - **No queue**, unless the venue is configured with [`QueueModel::Displayed`]. What traded at
///   or through a limit is given to this account's order as if it were first in line at its
///   price.
/// - **A bar's volume is not split by price.** The share is taken of the whole bar, whatever
///   part of it traded near the low or high, and a bar does not say when in it each price
///   traded.
/// - **An order the venue receives during a bar** is tested against that bar's close, and given
///   the bar's whole share, though only what traded after it arrived could have filled it.
///
/// `#[non_exhaustive]`: other models may be added.
///
/// Serialised as the variant's name (`"Unlimited"`) or as `{"Capped": {"bar_share": "0.1"}}`.
/// The names are a stored format: they are not renamed. A config naming a variant a build does
/// not know does not deserialise in that build.
///
/// [`MockExecutionConfig::resting_liquidity`]: crate::client::mock::MockExecutionConfig::resting_liquidity
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[non_exhaustive]
pub enum RestingLiquidity {
    /// A resting order fills its whole remainder as soon as the market reaches it, however
    /// little traded.
    #[default]
    Unlimited,

    /// A resting order fills at most what traded: see the type's "What the cap measures".
    Capped {
        /// The share of a bar's volume that this account's resting orders may fill between them.
        bar_share: BarShare,
    },
}

/// Whether a simulated venue models what stands ahead of a resting limit order at its price, as
/// [`MockExecutionConfig::resting_queue`] selects. Defaults to [`Ignored`](Self::Ignored).
///
/// Which prices reach an order is [`RestingFill`]'s question, and how much of its remainder fills
/// is [`RestingLiquidity`]'s. This one is whose volume at its price fills first. The three are set
/// separately and combine freely: [`RestingLiquidity::Unlimited`] with the queue on is meaningful,
/// since the queue then decides how much of what traded at the price is this account's.
///
/// # What `Displayed` does
/// An order that starts resting **at the touch or better**, on a feed that says the size displayed
/// there, records that size as the quantity ahead of it. The feed's book is taken not to include
/// this account's own orders, so they are not counted. While the order rests:
/// - **A trade print at its price** spends what is ahead of it first, and the order fills only
///   from the volume beyond: a print of 5 behind 3 ahead gives the order 2. What a print gave the
///   queue stays spent, and the order keeps its place for the next one.
///   For an order whose queue is known, this is how a print at its limit is judged whatever
///   [`RestingFill`] says: `Touch` and `TradeThrough` no longer differ for it. [`RestingFill`]
///   governs only the orders whose queue is unknown, and bars.
/// - **A trade print through its price** shows the whole queue at that price was taken: it
///   reaches the order, and clears what was ahead of it.
/// - **A fall in the size displayed at its price** caps the quantity ahead at the new size.
///   Whatever left the queue is assumed to have been behind the order, the cautious reading. The
///   touch moving away from its price, so that its level is no longer displayed, clears it.
/// - **A book at or through its limit** fills it whole as before, and is never capped.
/// - **A bar** is judged as before, by [`RestingFill`] and [`RestingLiquidity`]: a bar carries
///   no queue information.
/// - **An amend that loses the order's priority** starts its queue again from the book as it
///   then stands; one that keeps its place keeps the quantity ahead.
/// - **This account's own orders at one price** share the print's size in the order they joined,
///   so a later one is given what an earlier one leaves.
///
/// A fill leaves the order with nothing ahead of it: what it did not fill is first in line.
///
/// # When the quantity ahead is unknown
/// An order is judged by [`RestingFill`] and [`RestingLiquidity`] as if the queue were ignored,
/// and nothing moves until it is known, when:
/// - it rests **behind the touch**, and it is not promoted when the book later moves to it;
/// - the feed gives **no size** at its price, or no book at all;
/// - it was **seeded** by the account's initial state: the venue never saw the book it joined.
///   (An order restored from a snapshot of a venue that modelled the queue keeps the quantity it
///   recorded.);
/// - it was placed or amended while its instrument was halted or its session closed: a venue
///   holds only the book it last observed, which is then stale;
/// - a split restated its terms, which leaves the size it recorded in other units.
///
/// # What changes, and what does not
/// - **On a feed with only a book, it changes no fills.** A book reaches an order when the far
///   side is at or through its limit, which is when the level it queued at is gone, and a
///   shrinking queue fills nothing without a print. A last price beside a book is a price held,
///   not a print, and fills no resting order with the queue on or off, even where the book
///   quotes only the order's own side: no one stands on the far side to trade with.
/// - **On a feed with a book and trades, it adds fills.** Without the queue a print is evidence
///   only on a feed that has no book, so a feed whose observations carry both fills a resting
///   order only on a book cross. With the queue on, a print at or through an order's limit is
///   evidence too: through it fills as under [`RestingFill`], and at it fills what the queue
///   leaves. So `Displayed` makes fills more realistic, and it can make a backtest fill more,
///   not less. An unknown queue falls back to [`RestingFill`] for a print too.
/// - **A known queue is not filled by a price the venue merely holds.** A last price that no
///   print or bar of the observation traded at moves no queue and fills no order whose queue is
///   known.
///
/// # What a driver must do
/// - **Deliver a print before the book update it belongs to.** A trade that takes size from the
///   touch shows twice, as the print and as the smaller size the book then displays. The venue
///   applies the print to the queue first, then caps it at the book, so in that order the size
///   is counted once. The other way round counts it twice and fills the order too late. The
///   venue does not guard against the other order.
/// - **Report each print's size.** A print at an order's price that says no size fills nothing
///   and moves no queue, and the venue logs a rate-limited warning: how much of it was ahead of
///   the order is unknowable. Its size is what gives a queue anything to spend.
/// - **Report the book's own size at the touch**, on the observations that carry the touch, and
///   not a book that includes this account's orders.
///
/// # What it cannot see
/// - **Hidden liquidity**, and an order's priority within a level beyond arrival time: the
///   displayed size is the only measure of what is ahead.
/// - **Cancellations ahead of the order** are taken as behind it, and so is every decrease of
///   the displayed size, which is the cautious reading: the order waits for more traded volume.
/// - **Only the touch.** The size at a level beyond it is not read, and an order behind the touch
///   is never promoted to a known queue as the market moves to its price.
/// - **How this account's own orders at one level stand to one another** beyond the order they
///   joined in: a later order's quantity ahead leaves out an earlier one.
///
/// `#[non_exhaustive]`: other models may be added.
///
/// Serialised as the variant's name (`"Ignored"`, `"Displayed"`). The names are a stored format:
/// they are not renamed. A config naming a variant a build does not know does not deserialise in
/// that build.
///
/// [`MockExecutionConfig::resting_queue`]: crate::client::mock::MockExecutionConfig::resting_queue
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize,
)]
#[non_exhaustive]
pub enum QueueModel {
    /// No queue: what traded at or through a limit is given to this account's order as if it were
    /// first in line at its price.
    #[default]
    Ignored,

    /// What the feed displays at the touch is ahead of an order that joins there: see the type's
    /// "What `Displayed` does".
    Displayed,
}

/// A share of a bar's volume: more than zero, and at most one.
///
/// Zero would fill nothing, ever, and more than one would fill more than the bar traded.
/// [`new`](Self::new) refuses either, and so does deserialising one. Serialised as a decimal
/// string (`"0.1"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(try_from = "BarShareRepr", into = "BarShareRepr")]
pub struct BarShare(Decimal);

/// The serialised form of a [`BarShare`], before validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
struct BarShareRepr(#[serde(with = "rust_decimal::serde::str")] Decimal);

impl BarShare {
    /// The share `share`: `0.1` for a tenth of a bar's volume.
    ///
    /// # Errors
    /// Returns [`BarShareError`] if `share` is zero or below, or above one.
    pub fn new(share: Decimal) -> Result<Self, BarShareError> {
        Self::try_from(BarShareRepr(share))
    }

    /// The share, as a fraction of a bar's volume.
    pub fn get(&self) -> Decimal {
        self.0
    }
}

impl TryFrom<BarShareRepr> for BarShare {
    type Error = BarShareError;

    fn try_from(repr: BarShareRepr) -> Result<Self, Self::Error> {
        match repr.0 > Decimal::ZERO && repr.0 <= Decimal::ONE {
            true => Ok(Self(repr.0)),
            false => Err(BarShareError::OutOfRange(repr.0)),
        }
    }
}

impl From<BarShare> for BarShareRepr {
    fn from(share: BarShare) -> Self {
        Self(share.0)
    }
}

/// Why a [`BarShare`] was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum BarShareError {
    /// A share of zero or below, which fills nothing, or above one, which fills more than the bar
    /// traded.
    #[error("bar share {0} is not above 0 and at most 1")]
    OutOfRange(Decimal),
}

impl NextBarPrice {
    /// The reference price `bar` gives an order on `side` that was there when the bar began. One
    /// that arrived too late for that may be given another: see [`Open`](Self::Open).
    pub fn reference(self, side: Side, bar: &MarketBar) -> Decimal {
        match (self, side) {
            (Self::Open, _) => bar.open,
            (Self::AdverseExtreme, Side::Buy) => bar.high,
            (Self::AdverseExtreme, Side::Sell) => bar.low,
        }
    }

    /// The reference price `bar` gives an order on `side` that arrived too late for its open.
    pub(crate) fn late_reference(self, side: Side, bar: &MarketBar) -> Decimal {
        match self {
            Self::Open => bar.close,
            Self::AdverseExtreme => self.reference(side, bar),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    #[test]
    fn an_order_too_late_for_a_bars_open_is_given_its_close_but_the_same_extreme() {
        let price = |units: i64| Decimal::from(units);
        let bar = MarketBar::new(price(101), price(112), price(95), price(110));
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(NextBarPrice::Open.late_reference(side, &bar), price(110));
            let extreme = NextBarPrice::AdverseExtreme;
            assert_eq!(
                extreme.late_reference(side, &bar),
                extreme.reference(side, &bar)
            );
        }
    }

    #[test]
    fn the_next_bar_price_is_its_open_or_its_worst_for_the_side() {
        let bar = MarketBar::new(d("100"), d("110"), d("90"), d("105"));

        assert_eq!(NextBarPrice::Open.reference(Side::Buy, &bar), d("100"));
        assert_eq!(NextBarPrice::Open.reference(Side::Sell, &bar), d("100"));
        assert_eq!(
            NextBarPrice::AdverseExtreme.reference(Side::Buy, &bar),
            d("110")
        );
        assert_eq!(
            NextBarPrice::AdverseExtreme.reference(Side::Sell, &bar),
            d("90")
        );
    }

    #[test]
    fn market_order_timing_defaults_to_on_arrival_and_round_trips() {
        assert_eq!(MarketOrderTiming::default(), MarketOrderTiming::OnArrival);

        for timing in [
            MarketOrderTiming::OnArrival,
            MarketOrderTiming::NextBar(NextBarPrice::Open),
            MarketOrderTiming::NextBar(NextBarPrice::AdverseExtreme),
        ] {
            let json = serde_json::to_string(&timing).unwrap();
            assert_eq!(
                serde_json::from_str::<MarketOrderTiming>(&json).unwrap(),
                timing
            );
        }
    }

    #[test]
    fn stale_market_policy_defaults_to_off_and_round_trips() {
        assert_eq!(StaleMarketPolicy::default(), StaleMarketPolicy::Off);

        let wait = StaleMarketPolicy::Wait {
            max_age: Duration::from_secs(90),
        };
        assert_eq!(
            serde_json::to_string(&wait).unwrap(),
            r#"{"Wait":{"max_age":{"secs":90,"nanos":0}}}"#,
            "the shape the rustdoc promises a configuration file"
        );

        for policy in [StaleMarketPolicy::Off, wait] {
            let json = serde_json::to_string(&policy).unwrap();
            assert_eq!(
                serde_json::from_str::<StaleMarketPolicy>(&json).unwrap(),
                policy
            );
        }
    }

    #[test]
    fn halt_policy_defaults_to_hold_and_round_trips() {
        assert_eq!(HaltPolicy::default(), HaltPolicy::Hold);
        for (policy, json) in [
            (HaltPolicy::Hold, r#""Hold""#),
            (HaltPolicy::Reject, r#""Reject""#),
        ] {
            assert_eq!(serde_json::to_string(&policy).unwrap(), json);
            assert_eq!(serde_json::from_str::<HaltPolicy>(json).unwrap(), policy);
        }
    }

    fn d(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    /// Bid 99.5 / ask 100.5 / last 100.0 — a complete snapshot, mid also 100.0.
    fn prices() -> MarketSnapshot {
        MarketSnapshot::new(Some(d("99.5")), Some(d("100.5")), Some(d("100.0")))
    }

    /// A snapshot from three literal prices, for the partial-book cases.
    fn snapshot(
        bid: Option<Decimal>,
        ask: Option<Decimal>,
        last: Option<Decimal>,
    ) -> MarketSnapshot {
        MarketSnapshot::new(bid, ask, last)
    }

    #[test]
    fn last_price_market_buy_uses_last() {
        let market = prices();
        assert_eq!(
            LastPriceFillModel.fill_price(&FillContext::new(Side::Buy, Decimal::ONE, &market)),
            Some(d("100.0"))
        );
    }

    #[test]
    fn bid_ask_market_buy_uses_ask() {
        let market = prices();
        assert_eq!(
            BidAskFillModel.fill_price(&FillContext::new(Side::Buy, Decimal::ONE, &market)),
            Some(d("100.5"))
        );
    }

    #[test]
    fn bid_ask_market_sell_uses_bid() {
        let market = prices();
        assert_eq!(
            BidAskFillModel.fill_price(&FillContext::new(Side::Sell, Decimal::ONE, &market)),
            Some(d("99.5"))
        );
    }

    #[test]
    fn midpoint_uses_mid() {
        let market = prices();
        assert_eq!(
            MidpointFillModel.fill_price(&FillContext::new(Side::Buy, Decimal::ONE, &market)),
            Some(d("100.0"))
        );
    }

    #[test]
    fn midpoint_falls_back_to_last_when_no_bid_ask() {
        assert_eq!(
            MidpointFillModel.fill_price(&FillContext::new(
                Side::Buy,
                Decimal::ONE,
                &snapshot(None, None, Some(d("100.0")))
            )),
            Some(d("100.0"))
        );
    }

    // --- SimFillConfig enum dispatch ---

    #[test]
    fn fill_model_config_last_price_dispatches() {
        let market = prices();
        let cfg = SimFillConfig::LastPrice(LastPriceFillModel);
        assert_eq!(
            cfg.fill_price(&FillContext::new(Side::Buy, Decimal::ONE, &market)),
            LastPriceFillModel.fill_price(&FillContext::new(Side::Buy, Decimal::ONE, &market))
        );
    }

    #[test]
    fn fill_model_config_bid_ask_dispatches() {
        let market = prices();
        let cfg = SimFillConfig::BidAsk(BidAskFillModel);
        assert_eq!(
            cfg.fill_price(&FillContext::new(Side::Sell, Decimal::ONE, &market)),
            BidAskFillModel.fill_price(&FillContext::new(Side::Sell, Decimal::ONE, &market))
        );
    }

    #[test]
    fn fill_model_config_midpoint_dispatches() {
        let market = prices();
        let cfg = SimFillConfig::Midpoint(MidpointFillModel);
        assert_eq!(
            cfg.fill_price(&FillContext::new(Side::Buy, Decimal::ONE, &market)),
            MidpointFillModel.fill_price(&FillContext::new(Side::Buy, Decimal::ONE, &market))
        );
    }

    #[test]
    fn fill_model_config_default_is_last_price() {
        assert_eq!(
            SimFillConfig::default(),
            SimFillConfig::LastPrice(LastPriceFillModel)
        );
    }

    // --- Edge cases ---

    #[test]
    fn last_price_all_none_returns_none() {
        // No market data at all — e.g. first tick of a backtest before any prices arrive.
        // The mock exchange falls back to request.state.price when fill_price returns None.
        assert_eq!(
            LastPriceFillModel.fill_price(&FillContext::new(
                Side::Buy,
                Decimal::ONE,
                &snapshot(None, None, None)
            )),
            None
        );
        assert_eq!(
            LastPriceFillModel.fill_price(&FillContext::new(
                Side::Sell,
                Decimal::ONE,
                &snapshot(None, None, None)
            )),
            None
        );
    }

    #[test]
    fn last_price_falls_back_to_bid_ask_when_no_last_price() {
        // When last_price=None but bid/ask are present, the model falls back to
        // bid/ask (as documented in the fallback chain). This exercises the tertiary
        // fallback that was previously untested.
        let market = snapshot(Some(d("99.5")), Some(d("100.5")), None);
        assert_eq!(
            LastPriceFillModel.fill_price(&FillContext::new(Side::Buy, Decimal::ONE, &market)),
            Some(d("100.5")),
            "Buy with no last_price should fall back to best_ask"
        );
        assert_eq!(
            LastPriceFillModel.fill_price(&FillContext::new(Side::Sell, Decimal::ONE, &market)),
            Some(d("99.5")),
            "Sell with no last_price should fall back to best_bid"
        );
    }

    /// A book with one side has no midpoint: a taker on that side fills at its touch, the only
    /// price anyone offers there, not at a last price that may sit inside it.
    #[test]
    fn midpoint_on_a_one_sided_book_fills_the_side_it_quotes_at_the_touch() {
        let bid_only = snapshot(Some(d("99.5")), None, Some(d("100.0")));
        assert_eq!(
            MidpointFillModel.fill_price(&FillContext::new(Side::Sell, Decimal::ONE, &bid_only)),
            Some(d("99.5"))
        );
        let ask_only = snapshot(None, Some(d("100.5")), Some(d("100.0")));
        assert_eq!(
            MidpointFillModel.fill_price(&FillContext::new(Side::Buy, Decimal::ONE, &ask_only)),
            Some(d("100.5"))
        );
    }

    /// The models are not the gate: asked directly for the side a one-sided book lacks, each
    /// falls back to the last price as it always has. The venue never asks them there (see
    /// [`FillModel`]); its tests pin that.
    #[test]
    fn the_models_leave_a_one_sided_book_to_the_venue() {
        let ask_only = snapshot(None, Some(d("100.5")), Some(d("100.0")));
        for model in [
            SimFillConfig::LastPrice(LastPriceFillModel),
            SimFillConfig::BidAsk(BidAskFillModel),
            SimFillConfig::Midpoint(MidpointFillModel),
        ] {
            assert_eq!(
                model.fill_price(&FillContext::new(Side::Sell, Decimal::ONE, &ask_only)),
                Some(d("100.0")),
                "{model:?}"
            );
        }
    }

    /// With no book at all, the last price is all there is, and the bid/ask model fills at it.
    #[test]
    fn bid_ask_with_no_book_fills_at_the_last_price() {
        let unbooked = snapshot(None, None, Some(d("100.0")));
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(
                BidAskFillModel.fill_price(&FillContext::new(side, Decimal::ONE, &unbooked)),
                Some(d("100.0")),
                "{side:?}"
            );
        }
    }

    /// A complete book prices at the midpoint even where that sits far from the last print.
    ///
    /// This case had no coverage at all, and it is where the model used to fill a limit buy above
    /// its own limit: `mid_price()` won outright and the limit was never consulted. There is no
    /// limit to consult now — bounding the result is the venue's job — so what this pins is that
    /// the midpoint wins over `last_price`, which is the whole content of the model.
    #[test]
    fn midpoint_complete_book_prices_at_mid_not_last() {
        let market = snapshot(Some(d("99.5")), Some(d("100.5")), Some(d("110.0")));
        assert_eq!(
            MidpointFillModel.fill_price(&FillContext::new(Side::Buy, Decimal::ONE, &market)),
            Some(d("100.0")),
            "the midpoint of 99.5/100.5, not the stale 110.0 print"
        );
    }

    /// No model reads the side it is not given, and none invents a price from nothing.
    #[test]
    fn every_model_returns_none_on_an_empty_snapshot() {
        let empty = MarketSnapshot::default();
        for side in [Side::Buy, Side::Sell] {
            let fill = FillContext::new(side, Decimal::ONE, &empty);
            assert_eq!(LastPriceFillModel.fill_price(&fill), None);
            assert_eq!(BidAskFillModel.fill_price(&fill), None);
            assert_eq!(MidpointFillModel.fill_price(&fill), None);
        }
    }
}
