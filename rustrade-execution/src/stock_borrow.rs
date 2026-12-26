//! What a stock broker charges a margin account for the shares its short sales borrow.
//!
//! A simulated margin account sells a stock short by borrowing it, so its short is a loan of the
//! stock rather than a position a [`HoldingCostModel`](crate::holding_cost::HoldingCostModel) can
//! charge. A [`StockBorrowModel`] charges that short instead, in cash. The one provided,
//! [`StockBorrowFee`], charges a daily fee on the terms given for each hard-to-borrow stock
//! ([`StockBorrowTerms`]), and a locate fee for the shares each short borrows. Give a model to a
//! venue with
//! [`SimulatedVenue::with_stock_borrow`](crate::exchange::mock::SimulatedVenue::with_stock_borrow).

use crate::holding_cost::{DailyAccrual, RateSeries};
use fnv::FnvHashMap;
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_instrument::{
    asset::name::AssetNameExchange, instrument::name::InstrumentNameExchange,
};
use std::fmt::Debug;
use thiserror::Error;

/// Charges a simulated margin account for the stock it is short, at boundaries in time, and for
/// locating the shares before they are borrowed.
///
/// The venue asks for each stock's boundaries through [`next_boundary`](Self::next_boundary), and
/// calls [`charge`](Self::charge) once for each its clock reaches while the account is short the
/// stock. Each charge is debited in cash from the asset the stock is quoted in, and reported as a
/// [`CashFlowKind::BorrowFee`](crate::cash_flow::CashFlowKind::BorrowFee) naming the stock.
///
/// # Which short is charged
/// The short held **across** the boundary. One bought back at the boundary instant is still charged
/// for it, and one opened at that instant is not: at any instant the venue charges what is due
/// before it fills anything. Charging starts at the first instant the venue's clock is moved to, so
/// no boundary at or before it is charged.
///
/// # Locates
/// A broker may charge once, when an order that sells short is accepted, for finding the shares it
/// borrows. The venue asks [`locate`](Self::locate) when an order borrows more of a stock among
/// [`stocks`](Self::stocks) than the account has located and not used, and debits what it answers
/// from the asset the stock is quoted in, as a
/// [`CashFlowKind::LocateFee`](crate::cash_flow::CashFlowKind::LocateFee).
/// - Shares located beyond those borrowed, such as the rest of a lot, wait for the account's next
///   short in the stock, until the stock's next boundary, when they lapse. A stock with no
///   boundary has none that lapse.
/// - A located share is used once. Buying back a short does not return it, but an order that ends
///   unfilled and repays its loan before the locate lapses does. No fee is ever refunded.
/// - An order whose locate fee is more than the account's free balance is refused before anything
///   is borrowed or charged. What the sale itself would bring in does not count.
///
/// # Contract
/// - [`stocks`](Self::stocks) names every stock the model charges. The venue reads it once, when it
///   is given the model, and never asks for a charge on any other.
/// - `next_boundary` must return an instant strictly after `after`, or `None` when the stock has no
///   boundary. A boundary at or before `after` would charge one instant forever, so the venue
///   **panics** on one.
/// - Boundaries are a fixed schedule, whatever instant they are asked from: where
///   `next_boundary` answers `b` for `after`, it answers `b` for every instant from `after` until
///   `b`, and a later one at `b`. One counted from `after`, such as `after` plus an hour, moves
///   each time the clock does, and may never be charged.
/// - A charge's [`fee`](StockBorrowCharge::fee) must not be negative: a borrow fee is never paid to
///   the borrower. The venue **panics** on a negative one, and on a negative
///   [`LocateCharge::fee`].
/// - A locate must cover the shares asked for. The venue **panics** on one that covers fewer.
/// - Every method must be a pure function of its arguments: the venue may ask for the same boundary
///   more than once, and charges it once.
///
/// In return, the venue asks [`charge`](Self::charge) only about a positive
/// [`quantity`](HeldShort::quantity).
///
/// `Send + Sync` because a venue holds its model behind an `Arc`, so that one model, and the
/// history it carries, can be shared by every run of a backtest sweep without being copied.
pub trait StockBorrowModel: Debug + Send + Sync {
    /// The stocks this model charges, in any order, each a spot instrument whose base is the stock.
    ///
    /// The venue refuses a model naming an instrument it does not trade as spot, or two that share
    /// a base asset, which the account borrows as one loan.
    fn stocks(&self) -> Vec<&InstrumentNameExchange>;

    /// The first boundary strictly after `after` at which a short in `stock` is charged, or `None`
    /// if there is none.
    ///
    /// # A stock not among [`stocks`](Self::stocks)
    /// The venue also asks about an asset the account borrows that none of them is charged for,
    /// when it has a [`ShortabilityProvider`](crate::shortability::ShortabilityProvider). It asks
    /// about the first instrument, by name, that borrows the asset. At each boundary answered it
    /// charges nothing, but warns if the provider says any instrument that borrows the asset is
    /// not easy to borrow. `None` means it never checks, so answer for any stock to be warned.
    fn next_boundary(&self, stock: &InstrumentNameExchange, after: Timestamp) -> Option<Timestamp>;

    /// What `short`, held at `boundary`, is charged there.
    ///
    /// `None` says the model has nothing to price it with, which the venue warns of. For a short
    /// that is free, return a charge of zero, which is neither reported nor warned of.
    fn charge(&self, short: &HeldShort<'_>, boundary: Timestamp) -> Option<StockBorrowCharge>;

    /// What locating `shares` of `stock`, one of [`stocks`](Self::stocks), costs at `time`, for an
    /// order that borrows them. `shares` is always positive, and leaves out any the account had
    /// located already.
    ///
    /// [`Locate::NotNeeded`] unless implemented.
    fn locate(
        &self,
        _stock: &InstrumentNameExchange,
        _shares: Decimal,
        _time: Timestamp,
    ) -> Locate {
        Locate::NotNeeded
    }
}

/// A [`StockBorrowModel`]'s answer to an order that borrows a stock.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Locate {
    /// The broker charges nothing to find the shares.
    NotNeeded,
    /// A locate is needed, but the model has nothing to price it with. The venue lends the shares
    /// without a charge, and warns once per stock.
    Unpriced,
    /// The shares are located, at this charge.
    Located(LocateCharge),
}

/// What locating shares costs.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocateCharge {
    /// The fee, in the asset the stock is quoted in. Never negative; zero charges nothing.
    pub fee: Decimal,
    /// The shares located: at least those asked for, and more where they are located in lots.
    pub shares: Decimal,
    /// The fee per share, reported as the cash flow's `price` and used for nothing else.
    pub price: Option<Decimal>,
}

impl LocateCharge {
    /// A charge of `fee`, in the asset the stock is quoted in, for `shares` at `price` each.
    pub fn new(fee: Decimal, shares: Decimal, price: Option<Decimal>) -> Self {
        Self { fee, shares, price }
    }
}

/// A short in a stock as a [`StockBorrowModel`] sees it at one boundary.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldShort<'a> {
    /// The stock, as one of the model's [`stocks`](StockBorrowModel::stocks).
    pub stock: &'a InstrumentNameExchange,
    /// The shares the account is short: the principal it owes less the shares it holds. Always
    /// positive.
    pub quantity: Decimal,
}

impl<'a> HeldShort<'a> {
    /// A short of `quantity` shares of `stock`.
    pub fn new(stock: &'a InstrumentNameExchange, quantity: Decimal) -> Self {
        Self { stock, quantity }
    }
}

/// One charge a [`StockBorrowModel`] makes at one boundary.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StockBorrowCharge {
    /// The fee, in the asset the stock is quoted in. Never negative; zero charges nothing.
    pub fee: Decimal,
    /// The shares charged on, which may be more than the account is short, such as whole lots.
    /// Reported as the cash flow's `quantity` and used for nothing else.
    pub shares: Decimal,
    /// The rate charged, reported as the cash flow's `rate` and used for nothing else.
    /// [`StockBorrowFee`] reports the annualised rate.
    pub rate: Option<Decimal>,
}

impl StockBorrowCharge {
    /// A charge of `fee`, in the asset the stock is quoted in, on `shares` at `rate`.
    pub fn new(fee: Decimal, shares: Decimal, rate: Option<Decimal>) -> Self {
        Self { fee, shares, rate }
    }
}

/// A stock's closing prices as a step function of time: each applies from its instant until the
/// next one's.
///
/// Its own type, so that prices cannot be given where fee rates belong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseSeries(RateSeries);

impl CloseSeries {
    /// A series from `closes`, each a price in the asset the stock is quoted in and the instant it
    /// takes effect.
    ///
    /// A [`StockBorrowFee`] reads the close in effect at its cutoff, so stamp each with when the
    /// broker starts to use it: at its session's close for a broker that values the day's short at
    /// that day's close, or at the next session's for one that uses the close before.
    ///
    /// Across a split, give the close in effect in the shares held then: a close from before the
    /// split needs a point at the split restating it, or the shares after it are valued at the
    /// price of those before.
    ///
    /// # Errors
    /// [`CloseSeriesError`] if there is no close, if the instants are not strictly ascending, or if
    /// a close is not positive.
    pub fn new(closes: Vec<(Timestamp, Decimal)>) -> Result<Self, CloseSeriesError> {
        if closes.is_empty() {
            return Err(CloseSeriesError::Empty);
        }
        if let Some((_, close)) = closes.iter().find(|(_, close)| *close <= Decimal::ZERO) {
            return Err(CloseSeriesError::NotPositive(*close));
        }
        RateSeries::new(closes)
            .map(Self)
            .map_err(|error| CloseSeriesError::Unsorted {
                index: error.index,
                previous: error.previous,
                time: error.time,
            })
    }

    /// The close in effect at `time`, or `None` before the first.
    pub fn at(&self, time: Timestamp) -> Option<Decimal> {
        self.0.at(time)
    }
}

/// Why [`CloseSeries::new`] refused its closes.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CloseSeriesError {
    /// There is no close, so nothing values the shares borrowed.
    #[error("a close series needs at least one closing price")]
    Empty,
    /// The instants are not strictly ascending.
    #[error("closes must be strictly ascending: close {index} at {time} follows {previous}")]
    Unsorted {
        /// The index of the first close that does not follow its predecessor.
        index: usize,
        /// Its predecessor's instant.
        previous: Timestamp,
        /// Its own instant.
        time: Timestamp,
    },
    /// A stock's price is above zero.
    #[error("closing price {0} is not positive")]
    NotPositive(Decimal),
}

/// What a hard-to-borrow stock costs to borrow over time: its annualised fee rates and its closing
/// prices.
///
/// Both are needed, so a stock cannot be listed as hard to borrow and be lent for nothing by
/// omission. For a time the stock was easy to borrow and free, give it a rate of zero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockBorrowTerms {
    rates: RateSeries,
    closes: CloseSeries,
    locate_prices: Option<RateSeries>,
}

impl StockBorrowTerms {
    /// Terms charging the annualised `rates`, as fractions (`0.05` is 5% a year), on shares valued
    /// at `closes`.
    ///
    /// # Errors
    /// [`StockBorrowTermsError`] if there is no rate, or if one is negative.
    pub fn new(rates: RateSeries, closes: CloseSeries) -> Result<Self, StockBorrowTermsError> {
        if rates.rates().next().is_none() {
            return Err(StockBorrowTermsError::NoRates);
        }
        if let Some(rate) = rates.rates().find(|rate| *rate < Decimal::ZERO) {
            return Err(StockBorrowTermsError::NegativeRate(rate));
        }
        Ok(Self {
            rates,
            closes,
            locate_prices: None,
        })
    }

    /// Terms that also charge for locating the shares a short borrows, at `prices`, each a fee per
    /// share in the asset the stock is quoted in and the instant it takes effect. Without them a
    /// locate is free, as at a broker that charges none.
    ///
    /// For a time the stock was easy to borrow, give it a price of zero.
    ///
    /// # Errors
    /// [`StockBorrowTermsError`] if there is no price, or if one is negative.
    pub fn with_locate_prices(mut self, prices: RateSeries) -> Result<Self, StockBorrowTermsError> {
        if prices.rates().next().is_none() {
            return Err(StockBorrowTermsError::NoLocatePrices);
        }
        if let Some(price) = prices.rates().find(|price| *price < Decimal::ZERO) {
            return Err(StockBorrowTermsError::NegativeLocatePrice(price));
        }
        self.locate_prices = Some(prices);
        Ok(self)
    }
}

/// Why [`StockBorrowTerms`] refused its rates or its locate prices.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum StockBorrowTermsError {
    /// There is no fee rate, so the stock would be lent for nothing.
    #[error("a hard-to-borrow stock needs at least one borrow fee rate")]
    NoRates,
    /// A borrow fee is never paid to the borrower.
    #[error("borrow fee rate {0} is negative")]
    NegativeRate(Decimal),
    /// There is no locate price, so what a locate costs is unknown.
    #[error("a stock whose locates are charged needs at least one locate price")]
    NoLocatePrices,
    /// A locate fee is never paid to the borrower.
    #[error("locate price {0} is negative")]
    NegativeLocatePrice(Decimal),
}

/// The daily fee a stock broker charges for the hard-to-borrow shares an account is short.
///
/// At each cutoff of its [`DailyAccrual`], a stock sold short pays
/// `shares × price × rate × days / basis`:
/// - **Shares** are what the account is short, rounded up to a whole lot, 100 unless set by
///   [`with_lot`](Self::with_lot). The short is the principal owed less the shares held, so shares
///   borrowed for a sell that has not filled cost nothing, and neither do shares bought back but
///   not yet returned.
/// - **Price** is the stock's close in effect at the cutoff, marked up by 2% unless set by
///   [`with_markup`](Self::with_markup), then rounded up to a whole unit of its currency unless set
///   by [`with_price_step`](Self::with_price_step). That is the cash US brokers post for a stock
///   loan.
/// - **Rate** is the stock's annualised rate at the cutoff.
///
/// The fee is debited from the asset the stock is quoted in, and reported as a
/// [`CashFlowKind::BorrowFee`](crate::cash_flow::CashFlowKind::BorrowFee) naming the stock, with
/// the rate and the shares it was charged on.
///
/// # What is charged
/// Only the stocks given terms with [`with_stock`](Self::with_stock): list the hard-to-borrow ones.
/// A short in any other is free, as brokers lend most large stocks. If the venue's
/// [`ShortabilityProvider`](crate::shortability::ShortabilityProvider) says at a cutoff that such a
/// stock is not easy to borrow, the venue warns that its short was charged nothing. It warns too
/// for a cutoff before a stock's first rate or close, which charges nothing.
///
/// Terms cover the account's whole short in the asset the stock is borrowed as, whichever
/// instrument sold it: the account has one loan of it. The fee names the stock given the terms and
/// is paid in the asset that one is quoted in, so for a short sold through another instrument the
/// engine adds it to the named stock's position, or to none if there is none.
///
/// # Which cutoff, and which days
/// Give the accrual the time the market's *trade date* ends, 20:00 New York time for US stocks, so
/// that a short opened in extended hours counts on its day. A broker that charges each day's short,
/// weekends included, is [`AccrualDays::Calendar`](crate::holding_cost::AccrualDays::Calendar). One
/// that charges by settlement date is
/// [`AccrualDays::Settlement`](crate::holding_cost::AccrualDays::Settlement).
///
/// # Locates
/// A stock whose terms have [locate prices](StockBorrowTerms::with_locate_prices) also pays, when
/// an order that borrows it is accepted, the price in effect then for each share located, in the
/// same whole lots as the daily fee. What a lot leaves over waits for the next short and lapses at
/// the next cutoff: with the cutoff at 20:00 New York time, as a locate at a US broker does. See
/// [`StockBorrowModel`]'s `# Locates`. Shares borrowed before the first locate price are charged
/// nothing, which the venue warns of once.
///
/// # What it does not model
/// - **Posting.** Each fee is debited at its cutoff, where a broker may post a month's at once.
/// - **Asking for a locate.** A broker may refuse a short until the account has bought a locate
///   itself, as Alpaca does. The venue buys it with the order, so a strategy that never asks for
///   one works here and is refused there.
/// - **Recalls.** No short is closed because the lender wants its shares back.
#[derive(Debug, Clone)]
pub struct StockBorrowFee {
    accrual: DailyAccrual,
    lot: Decimal,
    markup: Decimal,
    price_step: Decimal,
    stocks: FnvHashMap<InstrumentNameExchange, StockBorrowTerms>,
}

impl StockBorrowFee {
    /// A fee charged at each of `accrual`'s cutoffs, by US brokers' conventions: lots of 100, and
    /// 102% of the close rounded up to a whole dollar. No stock is hard to borrow yet.
    pub fn new(accrual: DailyAccrual) -> Self {
        Self {
            accrual,
            lot: Decimal::ONE_HUNDRED,
            markup: Decimal::new(102, 2),
            price_step: Decimal::ONE,
            stocks: FnvHashMap::default(),
        }
    }

    /// Charges a short in `stock`, a spot instrument whose base is the stock, on `terms`, in place
    /// of any it was given before. See `# What is charged` for a stock two instruments sell.
    #[must_use]
    pub fn with_stock(mut self, stock: InstrumentNameExchange, terms: StockBorrowTerms) -> Self {
        self.stocks.insert(stock, terms);
        self
    }

    /// Rounds the shares charged up to a multiple of `lot` instead of 100.
    ///
    /// # Panics
    /// If `lot` is not positive.
    #[must_use]
    pub fn with_lot(mut self, lot: Decimal) -> Self {
        assert!(
            lot > Decimal::ZERO,
            "StockBorrowFee lot must be positive, got {lot}"
        );
        self.lot = lot;
        self
    }

    /// Values the shares at `markup` times the close instead of 1.02 times.
    ///
    /// # Panics
    /// If `markup` is not positive.
    #[must_use]
    pub fn with_markup(mut self, markup: Decimal) -> Self {
        assert!(
            markup > Decimal::ZERO,
            "StockBorrowFee markup must be positive, got {markup}"
        );
        self.markup = markup;
        self
    }

    /// Rounds the marked-up close up to a multiple of `step` instead of 1.
    ///
    /// # Panics
    /// If `step` is not positive.
    #[must_use]
    pub fn with_price_step(mut self, step: Decimal) -> Self {
        assert!(
            step > Decimal::ZERO,
            "StockBorrowFee price step must be positive, got {step}"
        );
        self.price_step = step;
        self
    }
}

impl StockBorrowModel for StockBorrowFee {
    /// The stocks given terms.
    fn stocks(&self) -> Vec<&InstrumentNameExchange> {
        self.stocks.keys().collect()
    }

    /// The first cutoff strictly after `after`, the same for every stock, with terms or without.
    ///
    /// # Panics
    /// As [`DailyAccrual::next_boundary`].
    fn next_boundary(&self, _: &InstrumentNameExchange, after: Timestamp) -> Option<Timestamp> {
        Some(self.accrual.next_boundary(after))
    }

    /// The fee at `boundary`, one of the accrual's cutoffs, or `None` where the stock has no terms,
    /// or no rate or close by then.
    fn charge(&self, short: &HeldShort<'_>, boundary: Timestamp) -> Option<StockBorrowCharge> {
        let terms = self.stocks.get(short.stock)?;
        let rate = terms.rates.at(boundary)?;
        let close = terms.closes.at(boundary)?;
        let shares = round_up(short.quantity, self.lot);
        let price = round_up(close * self.markup, self.price_step);
        let fee = self.accrual.accrue(shares * price * rate, boundary);
        Some(StockBorrowCharge::new(fee, shares, Some(rate)))
    }

    /// The price at `time` for `shares` rounded up to whole lots.
    fn locate(&self, stock: &InstrumentNameExchange, shares: Decimal, time: Timestamp) -> Locate {
        let Some(prices) = self
            .stocks
            .get(stock)
            .and_then(|terms| terms.locate_prices.as_ref())
        else {
            return Locate::NotNeeded;
        };
        let Some(price) = prices.at(time) else {
            return Locate::Unpriced;
        };
        let shares = round_up(shares, self.lot);
        Locate::Located(LocateCharge::new(shares * price, shares, Some(price)))
    }
}

/// `value`, which is not negative, rounded up to a multiple of `step`.
fn round_up(value: Decimal, step: Decimal) -> Decimal {
    (value / step).ceil() * step
}

/// Why a simulated venue refused a [`StockBorrowModel`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StockBorrowError {
    /// The venue has no spot margin configuration: a cash account borrows no shares to charge for.
    #[error("a cash account borrows no shares, so a stock borrow model needs spot_margin")]
    NoSpotMargin,
    /// The model charges something that is not a spot instrument this venue trades.
    #[error("{0} is charged a borrow fee but is not a spot instrument the venue trades")]
    NotSpot(InstrumentNameExchange),
    /// The model charges two instruments with one base asset. The account has one loan of that
    /// asset, so which of the two it is charged as would be a guess.
    #[error("{first} and {second} are both charged a borrow fee, and both are borrowed as {base}")]
    SharedBase {
        /// The asset borrowed.
        base: AssetNameExchange,
        /// The first of the two by name.
        first: InstrumentNameExchange,
        /// The other.
        second: InstrumentNameExchange,
    },
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics are the correct failure mode
mod tests {
    use super::*;
    use crate::holding_cost::{AccrualDays, DayCount};
    use jiff::civil::Time;
    use rust_decimal_macros::dec;
    use rustrade_instrument::zone::new_york;

    fn at(text: &str) -> Timestamp {
        text.parse().unwrap()
    }

    fn gme() -> InstrumentNameExchange {
        InstrumentNameExchange::new("GME")
    }

    fn close(price: Decimal) -> CloseSeries {
        CloseSeries::new(vec![(Timestamp::MIN, price)]).unwrap()
    }

    fn fee(rates: RateSeries, closes: CloseSeries) -> StockBorrowFee {
        StockBorrowFee::new(DailyAccrual::new(
            Time::constant(20, 0, 0, 0),
            new_york().clone(),
            AccrualDays::Calendar,
            DayCount::Act360,
        ))
        .with_stock(gme(), StockBorrowTerms::new(rates, closes).unwrap())
    }

    /// 150 shares are charged as 200, at 24.60 x 1.02 = 25.092 rounded up to 26: 5,200 at 36% is
    /// 1,872 a year, 5.20 a day.
    #[test]
    fn a_short_is_charged_in_whole_lots_at_the_marked_up_close() {
        let fee = fee(RateSeries::constant(dec!(0.36)), close(dec!(24.60)));
        let cutoff = at("2026-12-23T01:00:00Z");

        assert_eq!(
            fee.next_boundary(&gme(), at("2026-12-22T12:00:00Z")),
            Some(cutoff)
        );
        assert_eq!(
            fee.charge(&HeldShort::new(&gme(), dec!(150)), cutoff),
            Some(StockBorrowCharge::new(
                dec!(5.2),
                dec!(200),
                Some(dec!(0.36))
            ))
        );
        // A whole lot is not rounded past itself.
        assert_eq!(
            fee.charge(&HeldShort::new(&gme(), dec!(200)), cutoff)
                .unwrap()
                .shares,
            dec!(200)
        );
        let other = InstrumentNameExchange::new("F");
        assert_eq!(fee.charge(&HeldShort::new(&other, dec!(150)), cutoff), None);
        assert_eq!(fee.stocks(), [&gme()]);
    }

    /// 15 shares at 25 x 1.05 = 26.25, rounded up to 26.5: 397.5 at 36% is 0.3975 a day.
    #[test]
    fn the_lot_markup_and_price_step_can_be_set() {
        let fee = fee(RateSeries::constant(dec!(0.36)), close(dec!(25)))
            .with_lot(dec!(5))
            .with_markup(dec!(1.05))
            .with_price_step(dec!(0.5));

        let charge = fee
            .charge(
                &HeldShort::new(&gme(), dec!(11)),
                at("2026-12-23T01:00:00Z"),
            )
            .unwrap();
        assert_eq!((charge.shares, charge.fee), (dec!(15), dec!(0.3975)));
    }

    #[test]
    fn a_cutoff_reads_the_rate_and_close_in_effect_then() {
        let first = at("2026-12-22T21:00:00Z");
        let second = at("2026-12-23T21:00:00Z");
        let fee = fee(
            RateSeries::new(vec![(first, dec!(0.36)), (second, dec!(0.72))]).unwrap(),
            CloseSeries::new(vec![(first, dec!(49)), (second, dec!(98))]).unwrap(),
        );
        let charged = |cutoff| {
            fee.charge(&HeldShort::new(&gme(), dec!(100)), cutoff)
                .map(|charge| charge.fee)
        };

        assert_eq!(charged(at("2026-12-22T01:00:00Z")), None);
        assert_eq!(charged(at("2026-12-23T01:00:00Z")), Some(dec!(5)));
        assert_eq!(charged(at("2026-12-24T01:00:00Z")), Some(dec!(20)));
    }

    #[test]
    fn terms_that_would_lend_a_stock_for_nothing_by_omission_are_refused() {
        let refused = |rates| StockBorrowTerms::new(rates, close(dec!(1))).unwrap_err();

        assert_eq!(
            refused(RateSeries::default()),
            StockBorrowTermsError::NoRates
        );
        assert_eq!(
            refused(RateSeries::constant(dec!(-0.01))),
            StockBorrowTermsError::NegativeRate(dec!(-0.01))
        );
        assert!(StockBorrowTerms::new(RateSeries::constant(dec!(0)), close(dec!(1))).is_ok());
    }

    #[test]
    fn closes_that_would_misvalue_a_stock_are_refused() {
        let first = at("2026-12-22T21:00:00Z");
        let second = at("2026-12-23T21:00:00Z");

        assert_eq!(CloseSeries::new(vec![]), Err(CloseSeriesError::Empty));
        assert_eq!(
            CloseSeries::new(vec![(first, dec!(1)), (second, dec!(0))]),
            Err(CloseSeriesError::NotPositive(dec!(0)))
        );
        assert_eq!(
            CloseSeries::new(vec![(second, dec!(1)), (first, dec!(2))]),
            Err(CloseSeriesError::Unsorted {
                index: 1,
                previous: second,
                time: first,
            })
        );
        let closes = CloseSeries::new(vec![(second, dec!(2))]).unwrap();
        assert_eq!((closes.at(first), closes.at(second)), (None, Some(dec!(2))));
    }

    fn free() -> StockBorrowFee {
        fee(RateSeries::constant(dec!(0)), close(dec!(1)))
    }

    #[test]
    #[should_panic(expected = "lot must be positive")]
    fn a_lot_of_zero_is_refused() {
        let _ = free().with_lot(dec!(0));
    }

    #[test]
    #[should_panic(expected = "markup must be positive")]
    fn a_markup_of_zero_is_refused() {
        let _ = free().with_markup(dec!(0));
    }

    #[test]
    #[should_panic(expected = "price step must be positive")]
    fn a_price_step_of_zero_is_refused() {
        let _ = free().with_price_step(dec!(0));
    }

    fn easy() -> StockBorrowTerms {
        StockBorrowTerms::new(RateSeries::constant(dec!(0)), close(dec!(10))).unwrap()
    }

    #[test]
    fn a_locate_is_priced_when_it_is_made_for_whole_lots() {
        let later = at("2026-07-02T00:00:00Z");
        let prices = RateSeries::new(vec![
            (at("2026-07-01T00:00:00Z"), dec!(0.05)),
            (later, dec!(0.02)),
        ])
        .unwrap();
        let fee = free().with_stock(gme(), easy().with_locate_prices(prices).unwrap());
        let located =
            |fee, shares, price| Locate::Located(LocateCharge::new(fee, shares, Some(price)));

        let first = at("2026-07-01T15:00:00Z");
        assert_eq!(
            fee.locate(&gme(), dec!(1), first),
            located(dec!(5), dec!(100), dec!(0.05))
        );
        assert_eq!(
            fee.locate(&gme(), dec!(100), first),
            located(dec!(5), dec!(100), dec!(0.05))
        );
        assert_eq!(
            fee.locate(&gme(), dec!(100.5), later),
            located(dec!(4), dec!(200), dec!(0.02))
        );
        assert_eq!(
            fee.locate(&gme(), dec!(1), at("2026-06-30T15:00:00Z")),
            Locate::Unpriced
        );
        let other = InstrumentNameExchange::new("AMC");
        assert_eq!(fee.locate(&other, dec!(1), first), Locate::NotNeeded);
        assert_eq!(
            free()
                .with_stock(gme(), easy())
                .locate(&gme(), dec!(1), first),
            Locate::NotNeeded
        );
    }

    #[test]
    fn locate_prices_must_exist_and_not_be_negative() {
        let refused = |prices: Vec<(Timestamp, Decimal)>| {
            easy().with_locate_prices(RateSeries::new(prices).unwrap())
        };
        assert_eq!(refused(vec![]), Err(StockBorrowTermsError::NoLocatePrices));
        assert_eq!(
            refused(vec![(Timestamp::MIN, dec!(-0.01))]),
            Err(StockBorrowTermsError::NegativeLocatePrice(dec!(-0.01)))
        );
        assert!(refused(vec![(Timestamp::MIN, dec!(0))]).is_ok());
    }
}
