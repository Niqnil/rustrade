use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::Side;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Market state for a single instrument at a single instant.
///
/// Two things consume this type, and they meet at the simulated venue:
///
/// - [`RequestOpen::market`](crate::order::request::RequestOpen::market) carries it as the market
///   its sender observed at the moment it decided to open the order.
/// - [`FillModel::fill_price`](crate::fill::FillModel::fill_price) prices a fill from it.
///
/// # Every field is optional, and absence is ordinary
///
/// A feed supplies what it has. An instrument subscribed to trades alone has a `last_price` and no
/// book; one subscribed to an L1 book has both sides and no trade price until the first print; one
/// that has received nothing yet has neither, which is what the first ticks of any backtest look
/// like. Each [`FillModel`](crate::fill::FillModel) implementation documents which fields it reads
/// and what it falls back to, and returns `None` when it cannot price the order at all — see
/// [`MockExchange`](crate::exchange::mock::MockExchange), which turns that `None` into a rejection
/// naming the instrument rather than a panic. Before any model is asked, the venue gives a taker on
/// the side a book with one side lacks no price (see
/// [`lacks_counterparty`](Self::lacks_counterparty)).
///
/// # This is a snapshot, not a book
///
/// It holds best bid and best ask prices only — no sizes, no depth. A fill model can therefore
/// model the spread but not market impact or partial fills against resting size. Modelling those
/// needs the venue to own a real book, which is a larger change than this type.
#[derive(
    Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Default, Deserialize, Serialize,
)]
pub struct MarketSnapshot {
    /// Best bid price, if the instrument's feed supplies a book, or gives a bar's spread around
    /// its close (see [`from_price_and_spread`](Self::from_price_and_spread)).
    pub best_bid: Option<Decimal>,

    /// Best ask price, if the instrument's feed supplies a book, or gives a bar's spread around
    /// its close (see [`from_price_and_spread`](Self::from_price_and_spread)).
    pub best_ask: Option<Decimal>,

    /// Most recent trade price, if one has been seen.
    pub last_price: Option<Decimal>,
}

impl MarketSnapshot {
    /// Construct a `MarketSnapshot` from its three optional prices.
    pub fn new(
        best_bid: Option<Decimal>,
        best_ask: Option<Decimal>,
        last_price: Option<Decimal>,
    ) -> Self {
        Self {
            best_bid,
            best_ask,
            last_price,
        }
    }

    /// Construct a `MarketSnapshot` carrying only a last traded price.
    ///
    /// This is what a price-only instrument state can honestly report: a price, and no claim about
    /// either side of a book.
    pub fn from_last_price(last_price: Option<Decimal>) -> Self {
        Self {
            best_bid: None,
            best_ask: None,
            last_price,
        }
    }

    /// The market at `price` with a bid/ask `spread` wide around it: bid `price − spread/2`, ask
    /// `price + spread/2`, and `price` as the last price.
    ///
    /// How a feed that has bars but no book states the market at a bar's close: the close, and
    /// the spread the feed or its caller gives for it (see [`MarketBar::spread`]). The spread is
    /// the whole width, ask minus bid, so a taker crossing it pays half.
    ///
    /// With no spread, or one [`quoted_around`](Self::quoted_around) cannot quote (below zero,
    /// which describes no market, or too wide for `Decimal`), this is
    /// [`from_last_price`](Self::from_last_price): a price and no claim about either side of a
    /// book. A zero spread gives a book with both sides at `price`.
    pub fn from_price_and_spread(price: Decimal, spread: Option<Decimal>) -> Self {
        spread
            .and_then(|spread| Self::quoted_around(price, spread))
            .unwrap_or_else(|| Self::from_last_price(Some(price)))
    }

    /// The market at `price` with a bid/ask `spread` wide around it, as
    /// [`from_price_and_spread`](Self::from_price_and_spread) gives it, or `None` for a spread
    /// below zero, which describes no market, or one so wide that a side overflows `Decimal`.
    ///
    /// The sides are not floored: a spread wider than twice `price` gives a bid below zero. That
    /// is a market only for an instrument that trades below zero, so for any other the caller
    /// keeps the spread narrower.
    pub fn quoted_around(price: Decimal, spread: Decimal) -> Option<Self> {
        if spread.is_sign_negative() && !spread.is_zero() {
            return None;
        }
        let half = spread / Decimal::TWO;
        Some(Self {
            best_bid: Some(price.checked_sub(half)?),
            best_ask: Some(price.checked_add(half)?),
            last_price: Some(price),
        })
    }

    /// Whether this snapshot carries no price at all.
    ///
    /// True for an instrument that has received no market data yet — distinct from no snapshot
    /// having been taken, which [`RequestOpen::market`](crate::order::request::RequestOpen::market)
    /// represents as `None`.
    pub fn is_empty(&self) -> bool {
        self.best_bid.is_none() && self.best_ask.is_none() && self.last_price.is_none()
    }

    /// Mid-price, when both sides of the book are present.
    pub fn mid_price(&self) -> Option<Decimal> {
        match (self.best_bid, self.best_ask) {
            (Some(bid), Some(ask)) => Some((bid + ask) / Decimal::TWO),
            _ => None,
        }
    }

    /// Whether this snapshot quotes a book: either side of it, or both.
    ///
    /// A snapshot with neither side is a feed with no book, such as trades alone or bars without
    /// a spread, whose last price is all it knows of the market.
    pub fn has_book(&self) -> bool {
        self.best_bid.is_some() || self.best_ask.is_some()
    }

    /// Whether the book quotes nothing for a taker on `taker` to trade against: the book shows a
    /// side, but not the one that order takes from (the ask for a buy, the bid for a sell).
    ///
    /// A one-sided book is information: a book with offers and no bids has no one to sell to, and
    /// the last price says what traded before, not what anyone will pay now. So the simulated venue
    /// gives such an order no price, whatever its fill model: a market order is refused, a limit
    /// order does not cross, and a resting order is not reached by the last price (a print can
    /// still reach it where the queue is modelled). A snapshot with no book at all lacks nothing
    /// here, since its last price is all there is to trade at. One whose sides come from a bar's
    /// spread has both, unless it is an option's and the spread puts the bid at or below zero, which
    /// the venue takes for no bid.
    pub fn lacks_counterparty(&self, taker: Side) -> bool {
        match taker {
            Side::Buy => self.best_ask.is_none() && self.best_bid.is_some(),
            Side::Sell => self.best_bid.is_none() && self.best_ask.is_some(),
        }
    }
}

/// The prices of one completed bar (candle): what traded first, highest, lowest and last over its
/// period.
///
/// Carried **alongside** a [`MarketSnapshot`], like [`MarketDepth`], and only by a feed that has
/// bars. A snapshot says where the market is now. A bar also says where it went over the period
/// it covers: a venue fills a resting limit order on the bar's low or high (see
/// [`RestingFill`](crate::fill::RestingFill)), and prices a market order it holds for the next bar
/// from it (see [`MarketOrderTiming::NextBar`](crate::fill::MarketOrderTiming::NextBar)).
///
/// A bar's [`volume`](Self::volume) is optional, and a venue prices a fill without it. Only a
/// venue configured to cap what a resting order may fill reads it: see
/// [`RestingLiquidity`](crate::fill::RestingLiquidity). A bar's instant is the observation's
/// own, and is when the bar **ended**: a completed bar is known only once its period is over, so an
/// observation stamped earlier would show prices from its own future. It is
/// [`MarketObservation::as_of`], and the instant the venue is given the observation at where that
/// is `None`. The four prices are taken as given: nothing checks that `low` and `high` bound the
/// other two.
///
/// # The period
/// How long the bar lasted, if the feed says: see [`with_period`](Self::with_period). A venue
/// whose instrument trades in sessions reads it to tell whether the bar is in a session (see
/// [`ClosedSessionPolicy`](crate::client::mock::ClosedSessionPolicy)): a bar ending at the
/// observation's instant is in one if any length of its period is, so a daily bar is in its day's
/// session whether its feed stamps it at the close or at midnight after it, while a minute bar
/// ending at the open, or beginning at the close, only touches the session and is outside it. A
/// bar with a zero period is judged at its instant, as a print is. A bar with no period is taken
/// as in the session whatever its instant, since its instant alone cannot say.
///
/// The period also says when the bar began, and so which resting orders its low and high count
/// for: only those that joined their queue by then, since what traded before an order arrived
/// could not have filled it. An order that reaches the venue after a bar began, latency included,
/// is tested against that bar's close alone: see [`RestingFill`](crate::fill::RestingFill)'s "Which
/// bars count for an order". It says too whether a market order held for the bar was there for its
/// open: see [`NextBarPrice::Open`](crate::fill::NextBarPrice::Open).
///
/// For both, a bar with no period is taken to have begun where the instrument's last bar ended,
/// whatever was observed between them, which is exact for a feed of contiguous bars and nothing
/// else. Nothing says when the instrument's first bar began if it has no period: its low and high
/// count for no resting order. A correction of the last bar, observed at the same instant, began
/// where that one did. Any bar begins no earlier than the first session it holds anything
/// from, where the instrument has a calendar.
///
/// It also tells apart bars of different timeframes of one instrument, so that a venue fed more
/// than one, or trades beside bars, does not match its resting orders against the same trading
/// twice: see [`RestingFill`](crate::fill::RestingFill)'s "A feed of more than one timeframe".
///
/// No `Default`: a bar of four zero prices is not a bar any market printed. `#[non_exhaustive]`,
/// so build one with [`new`](Self::new).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct MarketBar {
    /// The first price of the bar's period.
    pub open: Decimal,
    /// The highest price of the bar's period.
    pub high: Decimal,
    /// The lowest price of the bar's period.
    pub low: Decimal,
    /// The last price of the bar's period.
    pub close: Decimal,
    /// How long the bar lasted, ending at the observation's instant, or `None` if the feed does
    /// not say. See the type's `# The period`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period: Option<Duration>,
    /// How much traded over the bar's period, in the instrument's base units, if the feed says.
    ///
    /// `None` is "the feed does not say", which is not zero: some feeds (spot FX) publish no
    /// volume at all. A bar that says `Some(0)` says nothing traded in it. A venue that caps a
    /// resting order's fill by the bar's volume fills it uncapped from a bar with `None`, and
    /// warns: see [`RestingLiquidity`](crate::fill::RestingLiquidity).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<Decimal>,
    /// The full bid/ask spread at the bar's close, in price units, if the feed or its caller
    /// says: ask minus bid, not the half a taker pays on one side.
    ///
    /// The market a bar describes is carried by the observation's
    /// [`snapshot`](MarketObservation::snapshot), which a driver builds with the spread already
    /// applied (see [`MarketSnapshot::from_price_and_spread`]). A venue reads this field only
    /// where it prices from the bar alone: a market order it holds for the next bar is priced
    /// from a market this wide around the bar's reference price (see
    /// [`MarketOrderTiming::NextBar`](crate::fill::MarketOrderTiming::NextBar)). That price may
    /// be the bar's open or an extreme, while the spread was measured at its close, so it then
    /// stands in for the spread at that moment.
    ///
    /// `None` is "the feed does not say", and a held order is then priced from the bare
    /// reference price. A spread below zero describes no market and counts as `None`. One wider
    /// than twice the reference price quotes a bid below zero (see
    /// [`MarketSnapshot::quoted_around`]), and a held sell can fill there. Except on an option,
    /// whose price is never below zero: a bid at or below zero is no bid, so a held market sell is
    /// cancelled as [`Unpriceable`](crate::order::state::EndReason::Unpriceable), and a held buy
    /// meets a book with only an ask, so [`MidpointFillModel`](crate::fill::MidpointFillModel)
    /// fills it there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread: Option<Decimal>,
}

impl MarketBar {
    /// Construct a `MarketBar` from its four prices, with no period.
    pub fn new(open: Decimal, high: Decimal, low: Decimal, close: Decimal) -> Self {
        Self {
            open,
            high,
            low,
            close,
            period: None,
            volume: None,
            spread: None,
        }
    }

    /// This bar, lasting `period` up to the observation's instant: a minute bar lasts one minute,
    /// a daily bar one day. See the type's `# The period`.
    #[must_use]
    pub fn with_period(self, period: Duration) -> Self {
        Self {
            period: Some(period),
            ..self
        }
    }

    /// This bar, in which `volume` traded, or whose volume is unknown for `None`. See
    /// [`volume`](Self::volume).
    #[must_use]
    pub fn with_volume(self, volume: Option<Decimal>) -> Self {
        Self { volume, ..self }
    }

    /// This bar, whose full bid/ask spread at the close was `spread`, or unknown for `None`. See
    /// [`spread`](Self::spread).
    #[must_use]
    pub fn with_spread(self, spread: Option<Decimal>) -> Self {
        Self { spread, ..self }
    }
}

/// One trade print: its price, and its size if the feed says. See [`MarketObservation::trade`].
///
/// `#[non_exhaustive]`, so build one with [`new`](Self::new).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct MarketTrade {
    /// The price the trade printed at.
    pub price: Decimal,
    /// How much traded, in the instrument's base units, if the feed says.
    ///
    /// `None` is "the feed does not say", which a feed that publishes no sizes reports on every
    /// print. It is not zero. A venue that caps a resting order's fill by the size traded fills
    /// it uncapped from a print with `None`, and warns: see
    /// [`RestingLiquidity`](crate::fill::RestingLiquidity). A venue that models the queue at a
    /// price spends the size on what stands ahead of an order resting at the print's price, and
    /// fills nothing from a print of unknown size there: see
    /// [`QueueModel`](crate::fill::QueueModel).
    pub size: Option<Decimal>,
}

impl MarketTrade {
    /// A trade printed at `price`, of unknown size.
    pub fn new(price: Decimal) -> Self {
        Self { price, size: None }
    }

    /// This trade, of `size`, or of unknown size for `None`. See [`size`](Self::size).
    #[must_use]
    pub fn with_size(self, size: Option<Decimal>) -> Self {
        Self { size, ..self }
    }
}

/// One observation of one instrument's market, as a driver feeds it to a simulated venue through
/// [`SimulatedVenue::apply_market`](crate::exchange::mock::SimulatedVenue::apply_market).
///
/// Only [`snapshot`](Self::snapshot) is required. Everything else describes what the feed knows
/// beyond it, and defaults to "nothing more": no size, no trade, no bar, and a live observation.
/// Built with [`new`](Self::new) and the `with_` methods.
///
/// `#[non_exhaustive]`: what a feed can tell a venue grows, and each addition arrives as a new
/// field with a default rather than as a new argument every driver must pass.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarketObservation {
    /// The market as it now stands. See [`MarketSnapshot`].
    pub snapshot: MarketSnapshot,

    /// How much is on offer at each side of [`snapshot`](Self::snapshot). See [`MarketDepth`].
    pub depth: MarketDepth,

    /// The completed bar this observation carries, from a feed that has bars, and `None` from
    /// every other observation. See [`MarketBar`].
    ///
    /// An observation is a bar or a [`trade`](Self::trade), not both: under
    /// [`RestingLiquidity::Capped`](crate::fill::RestingLiquidity::Capped) each draws its own
    /// pool of size, so one carrying both would let a resting order trade more than either gave.
    pub bar: Option<MarketBar>,

    /// Whether this observation shows the market trading or quoting: a trade, a quote, or a bar
    /// something traded in.
    ///
    /// `false` for an observation that only carries a price forward: a bar reported with zero
    /// volume, as a feed that fills gaps produces, or an event that is not a price at all. Such an
    /// observation still moves the price the venue holds, but it is not evidence that anyone could
    /// trade at it, which is what a venue's
    /// [`StaleMarketPolicy`](crate::fill::StaleMarketPolicy) measures a market's age from.
    ///
    /// A driver says this of the observation alone. A bar that repeats trading the venue already
    /// matched is as old as that trading, so **the venue does not take it as fresh, whatever this
    /// says**: see [`RestingFill`](crate::fill::RestingFill)'s `# A feed of more than one
    /// timeframe`. A repeated bar that is fresh here still does two things. Its close is still the
    /// venue's price, which can fill a resting order it reaches. And of the orders held for a bar,
    /// it releases those that arrived before the last of the trading it repeats (see
    /// [`StaleMarketPolicy::Wait`](crate::fill::StaleMarketPolicy::Wait)).
    pub fresh: bool,

    /// Whether the instrument can trade now, when this observation is a report of that, and
    /// `None` when it says nothing about it, as a trade, a quote or a bar says nothing.
    ///
    /// The state a venue last heard stands until the next report, so `None` keeps it. A feed
    /// whose own report is that it cannot tell the state passes `None` too, rather than a guess.
    /// See [`VenueTradingState`] for what a venue does in each.
    pub trading: Option<VenueTradingState>,

    /// The prices the instrument may trade between, when this observation is a report of them,
    /// and `None` when it says nothing about them, as a trade, a quote or a bar says nothing.
    ///
    /// The band a venue last heard stands until the next report, so `None` keeps it, and a band
    /// with neither side set ([`VenuePriceBand::NONE`]) removes it. Reports are applied in the
    /// order a driver delivers them, the last standing. See
    /// [`BandPolicy`](crate::fill::BandPolicy) for what a venue does at the band.
    pub band: Option<VenuePriceBand>,

    /// The trade this observation is, when it is one trade, and `None` otherwise: a quote, a bar,
    /// or any other report.
    ///
    /// [`snapshot`](Self::snapshot)'s `last_price` cannot stand in for its price: a driver may
    /// fill that from a mid-price or a bar's close. A venue that works out a reference from
    /// trades, a [`ReferenceSource::TradeMean`](crate::rules::ReferenceSource::TradeMean), counts
    /// these. A venue that caps a resting order's fill by what traded reads its size: see
    /// [`RestingLiquidity`](crate::fill::RestingLiquidity). So does one that models the queue
    /// ahead of a resting order, which also reads the print beside a book, and needs it delivered
    /// before the book update it belongs to: see [`QueueModel`](crate::fill::QueueModel).
    pub trade: Option<MarketTrade>,

    /// The instrument's reference price as the venue publishes it, when this observation is a
    /// report of it, and `None` when it says nothing about it.
    ///
    /// The reference a venue last heard stands until the next report, so `None` keeps it, and
    /// [`VenueReferencePrice::Unavailable`] says the venue has none. A reported reference
    /// overrides one the simulated venue would compute: see
    /// [`ReferenceSource`](crate::rules::ReferenceSource). Read only for an instrument whose
    /// [`OrderRules::reference_band`](crate::rules::OrderRules::reference_band) bounds something.
    pub reference: Option<VenueReferencePrice>,

    /// The instant the market itself was at, by the feed's own stamp: when a trade printed, when
    /// a quote was made, when a bar ended. `None` takes the instant the venue is given the
    /// observation at.
    ///
    /// The two differ on a live feed, by how long the observation took to arrive. A venue dates
    /// what it learns about the market from this one: when a bar began, and so which orders its
    /// low and high count for; whether an observation is in the instrument's session; and whether
    /// a bar repeats trading already matched, or is the last one delivered again. **Everything the
    /// venue does is still at its own clock:** the fills it makes, the orders it expires, the
    /// charges it books, and the age of a market under
    /// [`StaleMarketPolicy::Wait`](crate::fill::StaleMarketPolicy::Wait).
    ///
    /// A price is not held back for being old: seen late, a trade or a bar's close still fills an
    /// order whose limit it reaches, at that limit, though it traded before the order came. It is
    /// the venue's best evidence of where the market stands, and the order would have met that
    /// market when it arrived.
    ///
    /// An instant ahead of the venue's clock, as when a feed's clock runs ahead of the host's,
    /// counts as the clock's. One behind only because the clocks disagree cannot be told from a
    /// late delivery, so keep the host's clock synchronised.
    pub as_of: Option<Timestamp>,
}

impl MarketObservation {
    /// A fresh observation of `snapshot`, with no size information and no bar.
    pub fn new(snapshot: MarketSnapshot) -> Self {
        Self {
            snapshot,
            depth: MarketDepth::UNKNOWN,
            bar: None,
            fresh: true,
            trading: None,
            band: None,
            trade: None,
            reference: None,
            as_of: None,
        }
    }

    /// This observation, reporting `depth` as the size on offer.
    #[must_use]
    pub fn with_depth(self, depth: MarketDepth) -> Self {
        Self { depth, ..self }
    }

    /// This observation, carrying `bar`, or no bar for `None`.
    #[must_use]
    pub fn with_bar(self, bar: Option<MarketBar>) -> Self {
        Self { bar, ..self }
    }

    /// This observation, fresh or not. See [`fresh`](Self::fresh).
    #[must_use]
    pub fn with_fresh(self, fresh: bool) -> Self {
        Self { fresh, ..self }
    }

    /// This observation, reporting the instrument's trading state as `trading`, or reporting
    /// none for `None`. See [`trading`](Self::trading).
    #[must_use]
    pub fn with_trading(self, trading: Option<VenueTradingState>) -> Self {
        Self { trading, ..self }
    }

    /// This observation, reporting the instrument's price band as `band`, or reporting none for
    /// `None`. See [`band`](Self::band).
    #[must_use]
    pub fn with_band(self, band: Option<VenuePriceBand>) -> Self {
        Self { band, ..self }
    }

    /// This observation, as `trade`, or as no trade for `None`. See [`trade`](Self::trade).
    #[must_use]
    pub fn with_trade(self, trade: Option<MarketTrade>) -> Self {
        Self { trade, ..self }
    }

    /// This observation, reporting the instrument's reference price as `reference`, or reporting
    /// none for `None`. See [`reference`](Self::reference).
    #[must_use]
    pub fn with_reference(self, reference: Option<VenueReferencePrice>) -> Self {
        Self { reference, ..self }
    }

    /// This observation, of the market as it was at `as_of`, or at the instant the venue is given
    /// it for `None`. See [`as_of`](Self::as_of).
    #[must_use]
    pub fn with_as_of(self, as_of: Option<Timestamp>) -> Self {
        Self { as_of, ..self }
    }

    /// The instant that tells this observation, given to a venue at `time_exchange`, from another:
    /// its own, if it states one, even one ahead of the venue's clock. See
    /// [`market_time`](Self::market_time) for when the market was there.
    pub(crate) fn stamp(&self, time_exchange: Timestamp) -> Timestamp {
        self.as_of.unwrap_or(time_exchange)
    }

    /// The instant the market this shows was at, to a venue whose clock reads `now`: its own, if
    /// it states one that is not ahead of the clock.
    pub(crate) fn market_time(&self, now: Timestamp) -> Timestamp {
        self.as_of.map_or(now, |as_of| as_of.min(now))
    }
}

/// An instrument's reference price as its venue publishes it: [`MarketObservation::reference`].
/// Binance publishes one per symbol (`GET /api/v3/referencePrice`, the `<symbol>@referencePrice`
/// stream), `null` while it has none.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VenueReferencePrice {
    /// The venue's reference price.
    Price(Decimal),
    /// The venue has no reference price now, so it enforces no band built on one.
    Unavailable,
}

impl VenueReferencePrice {
    /// The price, or `None` while the venue has none.
    pub fn price(&self) -> Option<Decimal> {
        match self {
            Self::Price(price) => Some(*price),
            Self::Unavailable => None,
        }
    }
}

/// The prices an instrument may trade between at a simulated venue, as its market feed last
/// published them: a Limit Up-Limit Down band, say.
///
/// A driver fills it from the feed's own band reports through [`MarketObservation::band`]. The
/// `rustrade` crate's `SimRunner` and paper venues map each market data `PriceBand` event onto it.
///
/// A side with no price sets no limit. An instrument the venue has heard no band for has none,
/// the [`Default`], since most feeds publish no band: nothing limits where it trades. What a venue
/// does with an order at the band is its [`BandPolicy`](crate::fill::BandPolicy).
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Deserialize, Serialize,
)]
pub struct VenuePriceBand {
    /// The highest price the instrument may trade at, if the band sets one.
    pub upper: Option<Decimal>,
    /// The lowest price the instrument may trade at, if the band sets one.
    pub lower: Option<Decimal>,
}

impl VenuePriceBand {
    /// No band: nothing limits where the instrument trades.
    pub const NONE: Self = Self {
        upper: None,
        lower: None,
    };

    /// A band up to `upper` and down to `lower`, either of which may be `None` for no limit on
    /// that side. The order is the market data `PriceBand`'s.
    pub const fn new(upper: Option<Decimal>, lower: Option<Decimal>) -> Self {
        Self { upper, lower }
    }

    /// The worst price an order on `side` may trade at within this band: the upper limit for a
    /// buy, the lower for a sell, or `None` where the band sets no limit on that side.
    ///
    /// Only the side an order trades toward bounds it. A buy pays more the higher it trades, so
    /// the upper limit is the one it could breach; the lower one bounds what sells receive.
    pub fn limit_for(&self, side: Side) -> Option<Decimal> {
        match side {
            Side::Buy => self.upper,
            Side::Sell => self.lower,
        }
    }
}

/// Whether an instrument can trade at a simulated venue, as its market feed last reported.
///
/// A driver fills it from the feed's own status reports through
/// [`MarketObservation::trading`]. The `rustrade` crate's `SimRunner` and paper venues map each
/// market data `TradingStatus` event onto it.
///
/// Only the states that change what a venue does with an order: a feed's report that it cannot
/// tell the state is no state at all, and keeps the last one. An instrument the venue has heard no
/// report for is [`Trading`](Self::Trading), the [`Default`], since most feeds report no status,
/// and a backtest on one must still trade.
///
/// What a venue does with orders while the state is not `Trading` is its
/// [`HaltPolicy`](crate::fill::HaltPolicy).
#[non_exhaustive]
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    Deserialize,
    Serialize,
    derive_more::Display,
)]
pub enum VenueTradingState {
    /// Trading normally.
    #[default]
    Trading,
    /// Halted: no trading and no quoting until the venue resumes it.
    Halted,
    /// Paused for a set time, such as a Limit Up-Limit Down trading pause.
    Paused,
    /// Quoting but not trading: orders may be entered, and nothing executes.
    QuoteOnly,
    /// Outside the instrument's trading session: the market has closed for the day, or has not yet
    /// opened.
    ///
    /// A venue reads it from its own session rule rather than from the feed, and names it in the
    /// [`ApiError::NotTrading`](crate::error::ApiError::NotTrading) it refuses an order with while
    /// the session is closed: see
    /// [`ClosedSessionPolicy`](crate::client::mock::ClosedSessionPolicy). A feed that reports it
    /// is handled like a halt, under [`HaltPolicy`](crate::fill::HaltPolicy).
    Closed,
}

/// How much is on offer at each side's best price, where the feed says.
///
/// Carried **alongside** a [`MarketSnapshot`] rather than inside it. A snapshot is the view a
/// [`FillModel`](crate::fill::FillModel) prices from and the view
/// [`RequestOpen::market`](crate::order::request::RequestOpen::market) persists, and a size is
/// neither: a fill model answers *where* a taker prints, while *how much* that price can absorb is
/// the venue's own arithmetic — and only the venue tracks what is left of it as its orders eat
/// into it.
///
/// # Absent size means unlimited, not unfillable
///
/// `None` says this feed supplies no size information. That is the ordinary case, not a
/// degenerate one: a trades-only feed, a candle feed, a bulk price export and a venue with no
/// market feed at all every one of them report it on every observation. A venue reading `None`
/// therefore caps nothing. The opposite reading — no size information means no size — would
/// silently stop every price-only backtest from filling anything.
///
/// `Some(amount)` is a size that was actually reported, and `Some(Decimal::ZERO)` is a reported
/// *absence* of size: there is nothing to take, so an aggressor takes nothing. Whoever derives
/// this from a feed owns that distinction — a feed publishing prices with a zero amount on every
/// row is stating the former, not the latter, and must say `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MarketDepth {
    /// Size resting at [`MarketSnapshot::best_bid`], if the feed supplies one.
    pub best_bid: Option<Decimal>,

    /// Size resting at [`MarketSnapshot::best_ask`], if the feed supplies one.
    pub best_ask: Option<Decimal>,
}

impl MarketDepth {
    /// Neither side's size is known, so nothing consulting this is capped.
    ///
    /// What a feed carrying no book reports, and what every [`MarketDepth::default()`] is.
    pub const UNKNOWN: Self = Self {
        best_bid: None,
        best_ask: None,
    };

    /// Construct a `MarketDepth` from the size on each side.
    pub fn new(best_bid: Option<Decimal>, best_ask: Option<Decimal>) -> Self {
        Self { best_bid, best_ask }
    }

    /// What an aggressor on `side` can take: the ask for a buy, the bid for a sell.
    ///
    /// The far side of the book, because that is the side an order on this one trades against —
    /// the same rule that decides whether a limit order crosses at all.
    pub fn available_to(&self, side: Side) -> Option<Decimal> {
        match side {
            Side::Buy => self.best_ask,
            Side::Sell => self.best_bid,
        }
    }

    /// Reduces what an aggressor on `side` can still take by `quantity`, never below zero.
    ///
    /// A side whose size is unknown stays unknown: there is nothing to draw down, and an
    /// unbounded quantity less a finite one is still unbounded.
    pub fn consume(&mut self, side: Side, quantity: Decimal) {
        debug_assert!(
            quantity >= Decimal::ZERO,
            "consuming a negative quantity {quantity} of depth would create size that was never \
             on offer"
        );

        let available = match side {
            Side::Buy => &mut self.best_ask,
            Side::Sell => &mut self.best_bid,
        };

        if let Some(available) = available {
            *available = (*available - quantity).max(Decimal::ZERO);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn default_snapshot_is_empty() {
        assert!(MarketSnapshot::default().is_empty());
    }

    #[test]
    fn a_snapshot_carrying_any_price_is_not_empty() {
        assert!(!MarketSnapshot::from_last_price(Some(dec!(100))).is_empty());
        assert!(!MarketSnapshot::new(Some(dec!(99)), None, None).is_empty());
        assert!(!MarketSnapshot::new(None, Some(dec!(101)), None).is_empty());
    }

    #[test]
    fn an_observation_is_fresh_with_no_size_and_no_bar_until_told_otherwise() {
        let snapshot = MarketSnapshot::from_last_price(Some(dec!(100)));
        let observation = MarketObservation::new(snapshot);
        assert_eq!(
            (
                observation.snapshot,
                observation.depth,
                observation.bar,
                observation.fresh,
                observation.trading
            ),
            (snapshot, MarketDepth::UNKNOWN, None, true, None)
        );

        let depth = MarketDepth::new(Some(dec!(1)), Some(dec!(2)));
        let bar = MarketBar::new(dec!(99), dec!(101), dec!(98), dec!(100));
        let observation = observation
            .with_depth(depth)
            .with_bar(Some(bar))
            .with_fresh(false)
            .with_trading(Some(VenueTradingState::Halted));
        assert_eq!(
            (
                observation.snapshot,
                observation.depth,
                observation.bar,
                observation.fresh,
                observation.trading
            ),
            (
                snapshot,
                depth,
                Some(bar),
                false,
                Some(VenueTradingState::Halted)
            )
        );
    }

    #[test]
    fn depth_is_taken_from_the_far_side_of_the_book() {
        let depth = MarketDepth::new(Some(dec!(5)), Some(dec!(3)));
        assert_eq!(depth.available_to(Side::Buy), Some(dec!(3)));
        assert_eq!(depth.available_to(Side::Sell), Some(dec!(5)));
    }

    #[test]
    fn an_unknown_size_stays_unknown_however_much_is_taken() {
        let mut depth = MarketDepth::UNKNOWN;
        depth.consume(Side::Buy, dec!(1000));
        assert_eq!(depth.available_to(Side::Buy), None);
        assert_eq!(MarketDepth::default(), MarketDepth::UNKNOWN);
    }

    #[test]
    fn consuming_draws_down_only_the_side_taken_from() {
        let mut depth = MarketDepth::new(Some(dec!(5)), Some(dec!(3)));
        depth.consume(Side::Buy, dec!(2));
        assert_eq!(depth, MarketDepth::new(Some(dec!(5)), Some(dec!(1))));
    }

    #[test]
    fn consuming_more_than_is_on_offer_leaves_nothing_rather_than_a_debt() {
        let mut depth = MarketDepth::new(None, Some(dec!(3)));
        depth.consume(Side::Buy, dec!(10));
        assert_eq!(depth.available_to(Side::Buy), Some(Decimal::ZERO));
    }

    #[test]
    fn a_spread_quotes_half_of_it_on_each_side_of_the_price() {
        assert_eq!(
            MarketSnapshot::from_price_and_spread(dec!(100), Some(dec!(0.01))),
            MarketSnapshot::new(Some(dec!(99.995)), Some(dec!(100.005)), Some(dec!(100)))
        );
        assert_eq!(
            MarketSnapshot::quoted_around(dec!(100), Decimal::ZERO),
            Some(MarketSnapshot::new(
                Some(dec!(100)),
                Some(dec!(100)),
                Some(dec!(100))
            )),
            "a zero spread is a book at the price"
        );
        assert_eq!(
            MarketSnapshot::quoted_around(dec!(100), -Decimal::ZERO),
            MarketSnapshot::quoted_around(dec!(100), Decimal::ZERO),
            "a negative zero is zero"
        );
    }

    #[test]
    fn no_spread_or_one_below_zero_gives_the_price_alone() {
        assert_eq!(MarketSnapshot::quoted_around(dec!(100), dec!(-0.01)), None);
        for spread in [None, Some(dec!(-0.01))] {
            assert_eq!(
                MarketSnapshot::from_price_and_spread(dec!(100), spread),
                MarketSnapshot::from_last_price(Some(dec!(100))),
                "{spread:?}"
            );
        }
    }

    #[test]
    fn a_spread_too_wide_for_decimal_quotes_no_market_rather_than_panicking() {
        // The ask overflows above the price, and the bid below it.
        assert_eq!(MarketSnapshot::quoted_around(Decimal::MAX, dec!(2)), None);
        assert_eq!(MarketSnapshot::quoted_around(Decimal::MIN, dec!(2)), None);
        assert_eq!(
            MarketSnapshot::from_price_and_spread(Decimal::MAX, Some(dec!(2))),
            MarketSnapshot::from_last_price(Some(Decimal::MAX))
        );
    }

    #[test]
    fn a_spread_wider_than_twice_the_price_quotes_a_bid_below_zero() {
        // Not floored: an instrument that trades below zero quotes such a bid.
        assert_eq!(
            MarketSnapshot::quoted_around(dec!(1), dec!(4)).and_then(|market| market.best_bid),
            Some(dec!(-1))
        );
    }

    #[test]
    fn mid_price_requires_both_sides() {
        assert_eq!(
            MarketSnapshot::new(Some(dec!(99)), Some(dec!(101)), None).mid_price(),
            Some(dec!(100))
        );
        assert_eq!(
            MarketSnapshot::new(Some(dec!(99)), None, None).mid_price(),
            None
        );
        assert_eq!(
            MarketSnapshot::new(None, Some(dec!(101)), None).mid_price(),
            None
        );
    }

    #[test]
    fn a_book_is_either_side_and_a_last_price_alone_is_none() {
        assert!(MarketSnapshot::new(Some(dec!(99)), None, None).has_book());
        assert!(MarketSnapshot::new(None, Some(dec!(101)), None).has_book());
        assert!(MarketSnapshot::new(Some(dec!(99)), Some(dec!(101)), None).has_book());
        assert!(!MarketSnapshot::new(None, None, Some(dec!(100))).has_book());
    }

    /// Only a book that quotes the other side lacks a counterparty: one with the side the taker
    /// needs has it, and a market with no book has only its last price, which it lacks nothing for.
    #[test]
    fn a_taker_lacks_a_counterparty_only_where_the_book_quotes_the_other_side_alone() {
        let last = Some(dec!(100));
        let bid_only = MarketSnapshot::new(Some(dec!(99)), None, last);
        let ask_only = MarketSnapshot::new(None, Some(dec!(101)), last);
        let both = MarketSnapshot::new(Some(dec!(99)), Some(dec!(101)), last);
        let unbooked = MarketSnapshot::new(None, None, last);

        assert!(bid_only.lacks_counterparty(Side::Buy));
        assert!(!bid_only.lacks_counterparty(Side::Sell));
        assert!(ask_only.lacks_counterparty(Side::Sell));
        assert!(!ask_only.lacks_counterparty(Side::Buy));
        for side in [Side::Buy, Side::Sell] {
            assert!(!both.lacks_counterparty(side), "{side:?}");
            assert!(!unbooked.lacks_counterparty(side), "{side:?}");
        }
    }
}
