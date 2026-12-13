//! An instrument's order rules (tick, lot step, minimums and maximums) and the check of an order
//! against them before it is sent.
//!
//! A venue publishes, per instrument, the grid a price and a quantity must sit on and the range
//! each must fall in. A client that loads those rules refuses an order that breaks them without
//! sending it, so the caller gets a typed error that says which value and which limit
//! ([`OrderError::InvalidPrecision`] for the grid, [`OrderError::OutOfBounds`] for the range)
//! rather than a venue's text after a round trip. A
//! [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) given an instrument's rules
//! ([`MockExecutionConfig::order_rules`](crate::client::mock::MockExecutionConfig::order_rules))
//! refuses the same orders with the same errors. Neither ever rounds: rounding would place a
//! different order from the one asked for. A caller that sizes or prices an order puts it on the
//! grid first, with [`ValueRule::round_down`] / [`ValueRule::round_up`], or
//! [`OrderRules::round_quantity_down`] / [`OrderRules::round_quantity_up`] for a quantity.
//!
//! A pass is not a guarantee. The check covers the rules a client has loaded, from the last time
//! it loaded them, and only the ones that can be read off the request. The venue has the last say.
//!
//! [`OrderRules::instrument_spec`] describes the same rules as an [`InstrumentSpec`], the static
//! description an [`Instrument`](rustrade_instrument::instrument::Instrument) carries, whose
//! quantity step sets the grid a position is rounded to.

use crate::{
    error::{Bound, BoundsViolation, OrderError, OrderField, PrecisionLimit, PrecisionViolation},
    order::{OrderKind, TrailingOffsetType, request::ReduceOnly},
};
use rust_decimal::Decimal;
use rustrade_instrument::{
    Side,
    instrument::spec::{
        InstrumentSpec, InstrumentSpecNotional, InstrumentSpecPrice, InstrumentSpecQuantity,
        OrderQuantityUnits,
    },
};
use serde::{Deserialize, Serialize};
use std::{fmt, num::NonZeroU32};
use thiserror::Error;

mod reference_band;
pub use reference_band::{Multipliers, ReferenceBand, ReferenceSource, SideMultipliers};

/// Whether a client checks an order against its instrument's [`OrderRules`] before sending it.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PreSendRules {
    /// Refuse an order that breaks a rule, unsent. The default: a refusal costs no request, and
    /// carries the limit that was broken.
    #[default]
    Enforce,
    /// Send every order and leave the rules to the venue. Choose it when the loaded rules could
    /// be wrong, for example because the venue changed them since they were loaded.
    Off,
}

/// The grid and range of one kind of value: a price, a quantity or a notional.
///
/// Each part is optional. A venue that publishes a zero for one means the rule is off, and
/// [`ValueRule::new`] reads zero that way.
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
pub struct ValueRule {
    /// The smallest value allowed.
    pub min: Option<Decimal>,
    /// The largest value allowed.
    pub max: Option<Decimal>,
    /// The value must be a whole multiple of this, counted from zero.
    pub step: Option<Decimal>,
}

impl ValueRule {
    /// A rule from the venue's `min`, `max` and `step`, each off when zero or negative.
    pub fn new(min: Decimal, max: Decimal, step: Decimal) -> Self {
        let on = |value: Decimal| (value > Decimal::ZERO).then_some(value);
        Self {
            min: on(min),
            max: on(max),
            step: on(step),
        }
    }

    /// Whether every part is off.
    pub fn is_off(&self) -> bool {
        self.min.is_none() && self.max.is_none() && self.step.is_none()
    }

    /// The largest multiple of [`step`](Self::step) at or below `value`, counted from zero: the
    /// grid the pre-send check uses. A value on the grid comes back with the same value, and so
    /// does any value when there is no step.
    ///
    /// It does not clamp to [`min`](Self::min) or [`max`](Self::max): rounding down can take a
    /// value below the minimum, down to zero, so check the result before sending it.
    ///
    /// The result has the step's scale, without the step's trailing zeros, whether or not the
    /// value moved: on a step of `0.05` (or `0.0500`), `0.19000` rounds down to `0.15` and
    /// `0.1` comes back as `0.10`. Where the value has no room for that many decimal places (a
    /// large value on a fine step), it has as many as it can hold; the value is the same.
    /// With no step, the value comes back as it is, scale included.
    ///
    /// Returns `None` only when a [`Decimal`] cannot hold the result: within a step of the ends
    /// of its range, or where the result needs more digits than it has.
    #[must_use]
    pub fn round_down(&self, value: Decimal) -> Option<Decimal> {
        round_down_to(value, self.grid())
    }

    /// The smallest multiple of [`step`](Self::step) at or above `value`, counted from zero. As
    /// [`round_down`](Self::round_down) otherwise: rounding up can take a value above the maximum.
    ///
    /// Returns `None` only when a [`Decimal`] cannot hold the result, as for `round_down`.
    #[must_use]
    pub fn round_up(&self, value: Decimal) -> Option<Decimal> {
        round_up_to(value, self.grid())
    }

    /// The step when it makes a grid. A step set to zero or below by hand, not through `new`, is
    /// no grid: `%` would panic on zero.
    fn grid(&self) -> Option<Decimal> {
        self.step.filter(|step| *step > Decimal::ZERO)
    }

    /// `Ok` when `value` is on the grid and in the range, else the first rule it breaks, grid
    /// before range.
    fn check<AssetKey, InstrumentKey>(
        &self,
        field: OrderField,
        value: Decimal,
    ) -> Result<(), OrderError<AssetKey, InstrumentKey>> {
        if let Some(step) = self.grid()
            && !(value % step).is_zero()
        {
            return Err(OrderError::InvalidPrecision(PrecisionViolation::new(
                field,
                value,
                PrecisionLimit::NotOnGrid { step },
            )));
        }
        if let Some(min) = self.min.filter(|min| value < *min) {
            return Err(OrderError::OutOfBounds(BoundsViolation::new(
                field,
                Bound::Min,
                min,
                value,
            )));
        }
        if let Some(max) = self.max.filter(|max| value > *max) {
            return Err(OrderError::OutOfBounds(BoundsViolation::new(
                field,
                Bound::Max,
                max,
                value,
            )));
        }
        Ok(())
    }
}

/// The largest multiple of `step` at or below `value`, or `value` itself with no step.
fn round_down_to(value: Decimal, step: Option<Decimal>) -> Option<Decimal> {
    let Some(step) = step else {
        return Some(value);
    };
    // `%` takes the sign of `value`, so `value - remainder` is the neighbour toward zero.
    let remainder = value % step;
    if remainder.is_zero() {
        return Some(at_grid_scale(value, step));
    }
    let toward_zero = value - remainder;
    let rounded = if remainder.is_sign_negative() {
        toward_zero.checked_sub(step)?
    } else {
        toward_zero
    };
    on_grid(rounded, step)
}

/// The smallest multiple of `step` at or above `value`, or `value` itself with no step.
fn round_up_to(value: Decimal, step: Option<Decimal>) -> Option<Decimal> {
    let Some(step) = step else {
        return Some(value);
    };
    let remainder = value % step;
    if remainder.is_zero() {
        return Some(at_grid_scale(value, step));
    }
    let toward_zero = value - remainder;
    let rounded = if remainder.is_sign_negative() {
        toward_zero
    } else {
        toward_zero.checked_add(step)?
    };
    on_grid(rounded, step)
}

/// `value` at `step`'s scale if it is a multiple of `step`. A difference that needs more digits
/// than a `Decimal` holds is rounded, which can take it off the grid: then there is no answer.
fn on_grid(value: Decimal, step: Decimal) -> Option<Decimal> {
    (value % step).is_zero().then(|| at_grid_scale(value, step))
}

/// `value`, a multiple of `step`, at `step`'s scale less its trailing zeros. Exact: a multiple of
/// `step` has no nonzero digit past that scale, so scaling down drops only zeros, and scaling up
/// stops at the finest scale the value has room for rather than change it.
fn at_grid_scale(mut value: Decimal, step: Decimal) -> Decimal {
    value.rescale(step.normalize().scale());
    value
}

/// The smallest step whose grid lies on both `a`'s and `b`'s, their least common multiple, or
/// `None` when a `Decimal` cannot hold it. Both must be positive.
fn common_step(a: Decimal, b: Decimal) -> Option<Decimal> {
    // As whole numbers of the finer unit, `10^-scale`.
    let scale = a.scale().max(b.scale());
    let whole = |step: Decimal| {
        10_i128
            .checked_pow(scale - step.scale())
            .and_then(|factor| step.mantissa().checked_mul(factor))
    };
    let (a, b) = (whole(a)?, whole(b)?);
    let (mut x, mut y) = (a, b);
    while y != 0 {
        (x, y) = (y, x % y);
    }
    let lcm = (a / x).checked_mul(b)?;
    Decimal::try_from_i128_with_scale(lcm, scale)
        .ok()
        .map(|step| step.normalize())
}

/// One instrument's order rules.
///
/// Venue-agnostic: a client fills it from its venue's rules and calls [`check`](Self::check).
/// [`Default`] is no rules at all, which passes every order.
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
pub struct OrderRules {
    /// The grid and range of a limit, stop and trigger price, and of a trailing order's
    /// activation price.
    pub price: ValueRule,
    /// The grid and range of every order's quantity.
    pub quantity: ValueRule,
    /// The grid and range of a market order's quantity, on top of [`quantity`](Self::quantity).
    pub market_quantity: ValueRule,
    /// The range of the notional, a price times a quantity. Its `step` is not used.
    pub notional: ValueRule,
    /// The part of [`notional`](Self::notional) the venue also applies to a market order: off
    /// where the venue exempts market orders. Its `step` is not used.
    ///
    /// [`check`](Self::check) never applies it: a market order has no price of its own, and the
    /// venue measures its notional at a price of its own choosing, such as a reference price or
    /// an average of recent trades, that the check cannot know. A caller that holds a price it
    /// trusts checks it with [`check_market_notional`](Self::check_market_notional).
    #[serde(default)]
    pub market_notional: ValueRule,
    /// Which orders the minimum of [`notional`](Self::notional) and of
    /// [`market_notional`](Self::market_notional) holds: every order by default, or every order
    /// but a reduce-only one. The maximums hold every order either way.
    ///
    /// Hyperliquid exempts a reduce-only order from its minimum order value, as do Binance's
    /// futures ("unless you choose reduce only"), so a position below the minimum can still be
    /// closed. Binance spot and margin orders have no reduce-only flag, and their rules hold every
    /// order.
    #[serde(default)]
    pub min_notional_scope: MinNotionalScope,
    /// The range of a trailing order's offset, in basis points, when its trigger trails above the
    /// market and fires on a rise: a buy trailing stop. Its `step` is not used.
    #[serde(default)]
    pub trailing_offset_above: ValueRule,
    /// The range of a trailing order's offset, in basis points, when its trigger trails below the
    /// market and fires on a fall: a sell trailing stop. Its `step` is not used.
    #[serde(default)]
    pub trailing_offset_below: ValueRule,
    /// Which amends an order on the instrument may take: any number, at most so many per order,
    /// or none. Any number by default.
    ///
    /// [`check`](Self::check) does not read it, since it checks an order's values; an amend reads
    /// it. The Binance clients (feature `binance`) fill it from the venue's listing. Under
    /// [`PreSendRules::Enforce`], `BinanceSpot` refuses an amend on an instrument whose rule is
    /// [`AmendRule::Refused`] without sending it; under [`PreSendRules::Off`] it sends the amend
    /// and the venue refuses it. It leaves a limit to the venue, which counts its own orders'
    /// amends. No other live client reads it. A
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) refuses both: see
    /// [`MockExecutionConfig::order_rules`](crate::client::mock::MockExecutionConfig::order_rules).
    #[serde(default)]
    pub amend: AmendRule,
    /// The bands the venue computes around a reference price of its own: an entry band for an
    /// order's prices and an execution range for a taker's trades. Off by default.
    ///
    /// [`check`](Self::check) does not apply it, since it needs the reference; see
    /// [`check_reference_band`](Self::check_reference_band). A
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) enforces both bands. The Binance
    /// clients' `load_rules` fill the entry band from the listing; the spot client's
    /// `load_rules_with_reference_bands` fills the whole band.
    #[serde(default)]
    pub reference_band: ReferenceBand,
}

/// Which orders a minimum notional holds: [`OrderRules::min_notional_scope`].
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum MinNotionalScope {
    /// Every order, a reduce-only one included.
    #[default]
    AllOrders,
    /// Every order but a reduce-only one: an order whose
    /// [`ReduceOnly::is_reduce_only`] is true may be worth less than the minimum.
    ExceptReduceOnly,
}

impl MinNotionalScope {
    /// Whether the minimum holds an order with `reduce_only`.
    fn holds(self, reduce_only: ReduceOnly) -> bool {
        match self {
            Self::AllOrders => true,
            Self::ExceptReduceOnly => !reduce_only.is_reduce_only(),
        }
    }
}

/// Which amends an order on an instrument may take: [`OrderRules::amend`].
#[non_exhaustive]
#[derive(
    Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum AmendRule {
    /// As many as the venue's other rules allow.
    #[default]
    Any,
    /// At most this many per order. The venue refuses the one past it, and counts only the amends
    /// it made: one it refused, or one that changed nothing, takes none of them.
    AtMost(NonZeroU32),
    /// None: the venue refuses every amend of an order on the instrument.
    Refused,
}

impl OrderRules {
    /// Rules with `price`, `quantity`, `market_quantity` and `notional` as given, and the rest
    /// off: add them with [`with_market_notional`](Self::with_market_notional) and
    /// [`with_trailing_offsets`](Self::with_trailing_offsets).
    pub fn new(
        price: ValueRule,
        quantity: ValueRule,
        market_quantity: ValueRule,
        notional: ValueRule,
    ) -> Self {
        Self {
            price,
            quantity,
            market_quantity,
            notional,
            market_notional: ValueRule::default(),
            min_notional_scope: MinNotionalScope::AllOrders,
            trailing_offset_above: ValueRule::default(),
            trailing_offset_below: ValueRule::default(),
            amend: AmendRule::Any,
            reference_band: ReferenceBand::default(),
        }
    }

    /// These rules with [`market_notional`](Self::market_notional) as given.
    #[must_use]
    pub fn with_market_notional(self, market_notional: ValueRule) -> Self {
        Self {
            market_notional,
            ..self
        }
    }

    /// These rules with [`min_notional_scope`](Self::min_notional_scope) as given.
    #[must_use]
    pub fn with_min_notional_scope(self, min_notional_scope: MinNotionalScope) -> Self {
        Self {
            min_notional_scope,
            ..self
        }
    }

    /// These rules with [`trailing_offset_above`](Self::trailing_offset_above) and
    /// [`trailing_offset_below`](Self::trailing_offset_below) as given.
    #[must_use]
    pub fn with_trailing_offsets(self, above: ValueRule, below: ValueRule) -> Self {
        Self {
            trailing_offset_above: above,
            trailing_offset_below: below,
            ..self
        }
    }

    /// These rules with [`amend`](Self::amend) as given.
    #[must_use]
    pub fn with_amend(self, amend: AmendRule) -> Self {
        Self { amend, ..self }
    }

    /// These rules with [`reference_band`](Self::reference_band) as given.
    #[must_use]
    pub fn with_reference_band(self, reference_band: ReferenceBand) -> Self {
        Self {
            reference_band,
            ..self
        }
    }

    /// Whether these rules check nothing: every value rule is off, any amend is allowed and there
    /// is no reference band. [`min_notional_scope`](Self::min_notional_scope) only narrows a
    /// minimum, so it checks nothing of its own and is not read.
    pub fn is_off(&self) -> bool {
        // Through `by_field`, whose destructuring makes a rule added to the struct fail to compile
        // until it is listed, so a new rule cannot be left out of this answer.
        self.amend == AmendRule::Any
            && self.reference_band.is_off()
            && self.by_field().iter().all(|(_, rule)| rule.is_off())
    }

    /// The largest quantity at or below `quantity` that an order of `kind` may have on the grid:
    /// a multiple of [`quantity`](Self::quantity)'s step and, for a market order, of
    /// [`market_quantity`](Self::market_quantity)'s too, so a multiple of the smallest step both
    /// grids share. As [`ValueRule::round_down`] otherwise: it does not clamp to either rule's
    /// range, so check the result before sending it.
    ///
    /// Returns `None` when a [`Decimal`] cannot hold the result, as for
    /// [`ValueRule::round_down`], or cannot hold the step of the grid the two steps share.
    ///
    /// Each call works out the grid the two steps share. To round many market quantities on the
    /// same rules, work it out once, as the quantity step of
    /// [`instrument_spec`](Self::instrument_spec), which is that grid, and round on it with a
    /// [`ValueRule`]. The results are the same, scale included. A spec cannot be made where the
    /// shared grid does not fit a [`Decimal`], and a zero step is no grid, as here.
    ///
    /// ```
    /// # use rust_decimal::Decimal;
    /// # use rust_decimal_macros::dec;
    /// # use rustrade_execution::{order::OrderKind, rules::{OrderRules, ValueRule}};
    /// # use rustrade_instrument::instrument::spec::OrderQuantityUnits;
    /// let stepped = |step| ValueRule::new(Decimal::ZERO, Decimal::ZERO, step);
    /// // A lot step of 0.05 and a market step of 0.02 share a grid of 0.1.
    /// let rules = OrderRules::new(
    ///     ValueRule::default(),
    ///     stepped(dec!(0.05)),
    ///     stepped(dec!(0.02)),
    ///     ValueRule::default(),
    /// );
    /// let spec = rules.instrument_spec::<()>(OrderQuantityUnits::Base)?;
    /// let market_grid = stepped(spec.quantity.increment);
    /// for quantity in [dec!(0.19), dec!(0.3333)] {
    ///     // Compared as written, so the scale must match too.
    ///     assert_eq!(
    ///         market_grid.round_down(quantity).map(|value| value.to_string()),
    ///         rules
    ///             .round_quantity_down(OrderKind::Market, quantity)
    ///             .map(|value| value.to_string()),
    ///     );
    /// }
    /// # Ok::<(), rustrade_execution::rules::InstrumentSpecError>(())
    /// ```
    #[must_use]
    pub fn round_quantity_down(&self, kind: OrderKind, quantity: Decimal) -> Option<Decimal> {
        round_down_to(quantity, self.quantity_grid(kind)?)
    }

    /// The smallest quantity at or above `quantity` that an order of `kind` may have on the grid.
    /// As [`round_quantity_down`](Self::round_quantity_down) otherwise.
    #[must_use]
    pub fn round_quantity_up(&self, kind: OrderKind, quantity: Decimal) -> Option<Decimal> {
        round_up_to(quantity, self.quantity_grid(kind)?)
    }

    /// These rules as an [`InstrumentSpec`] whose quantity is counted in `unit`.
    ///
    /// For rules that count an order's quantity in the instrument's own base asset, as on spot,
    /// pass [`OrderQuantityUnits::Base`]: it names no asset, so the spec fits any `AssetKey` and
    /// cannot disagree with the base an instrument gives it.
    ///
    /// The spec has one quantity step where these rules have two, one for every order and one
    /// more for a market order. It takes the grid a market order's quantity must sit on, the one
    /// [`round_quantity_down`](Self::round_quantity_down) rounds a market order to: the grid
    /// [`quantity`](Self::quantity)'s and [`market_quantity`](Self::market_quantity)'s steps
    /// share, or the one step that is on. That grid lies on every order kind's grid, so a
    /// position rounded to it can be closed by an order of any kind, a market order included.
    /// [`Trade::holding_move`](crate::trade::Trade::holding_move) rounds a position to this step
    /// toward zero when a fill's fee is taken from the base asset. Where the market step is
    /// coarser than the lot step, a position built from limit fills can sit between its points
    /// and lose up to one step to dust there. Where a venue's market step is off, the two grids
    /// are the same.
    ///
    /// - **Quantity:** that step, and the larger of the two minimums, the smallest quantity every
    ///   order kind may have.
    /// - **Price:** [`price`](Self::price)'s minimum and step, as the minimum and tick size.
    /// - **Notional:** [`notional`](Self::notional)'s minimum. The spec has no scope, so it is the
    ///   minimum of an order that is not reduce-only: under
    ///   [`MinNotionalScope::ExceptReduceOnly`], a reduce-only order may go below it.
    ///
    /// A part that is off becomes zero, which the spec reads as no rule. The maximums,
    /// [`market_notional`](Self::market_notional) and the trailing offsets have no place in a spec
    /// and are left out.
    ///
    /// The spec is a copy of these rules as they are now. A venue can change its rules, and a
    /// client that reloads them does not change a spec made earlier.
    ///
    /// # Errors
    /// [`InstrumentSpecError::QuantityGridOverflow`] when a [`Decimal`] cannot hold the step of
    /// the grid the two quantity steps share. Neither step alone is put in its place: a position
    /// rounded to the finer grid alone could be left with a quantity a market order cannot close.
    pub fn instrument_spec<AssetKey>(
        &self,
        unit: OrderQuantityUnits<AssetKey>,
    ) -> Result<InstrumentSpec<AssetKey>, InstrumentSpecError> {
        let increment = self
            .quantity_grid(OrderKind::Market)
            .ok_or(InstrumentSpecError::QuantityGridOverflow {
                quantity: self.quantity.grid().unwrap_or_default(),
                market_quantity: self.market_quantity.grid().unwrap_or_default(),
            })?
            .unwrap_or_default();
        let min_quantity = self
            .quantity
            .min
            .max(self.market_quantity.min)
            .unwrap_or_default();
        Ok(InstrumentSpec::new(
            InstrumentSpecPrice::new(
                self.price.min.unwrap_or_default(),
                self.price.grid().unwrap_or_default(),
            ),
            InstrumentSpecQuantity::new(unit, min_quantity, increment),
            InstrumentSpecNotional::new(self.notional.min.unwrap_or_default()),
        ))
    }

    /// The step of the grid an order of `kind`'s quantity must sit on: `Some(None)` when there is
    /// none, `None` when a `Decimal` cannot hold the step of the grid the two steps share.
    fn quantity_grid(&self, kind: OrderKind) -> Option<Option<Decimal>> {
        let quantity = self.quantity.grid();
        if !matches!(kind, OrderKind::Market) {
            return Some(quantity);
        }
        match (quantity, self.market_quantity.grid()) {
            (Some(a), Some(b)) => common_step(a, b).map(Some),
            (step, None) | (None, step) => Some(step),
        }
    }

    /// Check an order on `side` of `kind`, with its limit `price`, `quantity` and `reduce_only`
    /// flag, against the rules.
    ///
    /// Returns the first rule the order breaks, or `Ok` if it breaks none, checking in this order:
    /// - **Prices**, the grid and then the range, each on its own value: the limit `price` of a
    ///   limit, stop-limit, take-profit-limit or fixed-limit trailing order; the trigger price of
    ///   a stop, stop-limit, take-profit or take-profit-limit order; and a trailing order's
    ///   activation price when it has one. A market order has no price to check.
    /// - **Trailing offset**, of a trailing stop of any kind: a buy's against
    ///   [`trailing_offset_above`](Self::trailing_offset_above), a sell's against
    ///   [`trailing_offset_below`](Self::trailing_offset_below). An offset in
    ///   [`Percentage`](TrailingOffsetType::Percentage) is compared in percent, the limits divided
    ///   by 100, so a refusal names both in the order's own unit. An
    ///   [`Absolute`](TrailingOffsetType::Absolute) offset is not checked: its size in basis
    ///   points depends on a price the check does not have.
    /// - **Quantity**, against [`quantity`](Self::quantity) and, for a market order, then
    ///   [`market_quantity`](Self::market_quantity).
    /// - **Notional**, `price × quantity`, only where the price is the order's own limit: a limit,
    ///   stop-limit, take-profit-limit or fixed-limit trailing order. Never a market, plain stop
    ///   or trailing-stop order: the venue prices them at a reference price this check cannot
    ///   know, which is also why [`market_notional`](Self::market_notional) is not checked here
    ///   (see [`check_market_notional`](Self::check_market_notional)). An order with no `price`
    ///   skips it.
    ///
    /// A reduce-only order is checked like any other unless
    /// [`min_notional_scope`](Self::min_notional_scope) exempts it from the minimum notional, as a
    /// venue that takes a reduce-only order below its minimum does. Pass the flag the order is
    /// sent with: a venue with no reduce-only flag holds every order, and its rules say so.
    ///
    /// # Errors
    /// [`OrderError::InvalidPrecision`] with [`PrecisionLimit::NotOnGrid`] for a value off its
    /// grid, [`OrderError::OutOfBounds`] for one outside its range.
    pub fn check<AssetKey, InstrumentKey>(
        &self,
        side: Side,
        kind: OrderKind,
        price: Option<Decimal>,
        quantity: Decimal,
        reduce_only: ReduceOnly,
    ) -> Result<(), OrderError<AssetKey, InstrumentKey>> {
        // A match with no wildcard, so that a new `OrderKind` fails to compile until it is
        // classified here.
        let (limit_price, trigger_price, has_own_limit) = match kind {
            OrderKind::Market => (None, None, false),
            OrderKind::Limit => (price, None, true),
            OrderKind::Stop { trigger_price } | OrderKind::TakeProfit { trigger_price } => {
                (None, Some(trigger_price), false)
            }
            OrderKind::StopLimit { trigger_price }
            | OrderKind::TakeProfitLimit { trigger_price } => (price, Some(trigger_price), true),
            OrderKind::TrailingStop {
                activation_price, ..
            } => (None, activation_price, false),
            OrderKind::TrailingStopFixedLimit {
                activation_price, ..
            } => (price, activation_price, true),
            // The venue prices it from its stop and offset: there is no price to read.
            OrderKind::TrailingStopLimit { .. } => (None, None, false),
            // Never placed, but its prices are the venue's and so on its grids.
            OrderKind::ConditionalUnresolved {
                family,
                trigger_price,
            } => (
                price.filter(|_| family.has_limit_price()),
                trigger_price,
                family.has_limit_price(),
            ),
        };

        if let Some(price) = limit_price {
            self.price.check(OrderField::Price, price)?;
        }
        if let Some(trigger) = trigger_price {
            self.price.check(OrderField::TriggerPrice, trigger)?;
        }
        self.check_trailing_offset(side, kind)?;
        self.quantity.check(OrderField::Quantity, quantity)?;
        if matches!(kind, OrderKind::Market) {
            self.market_quantity.check(OrderField::Quantity, quantity)?;
        }
        if let Some(price) = limit_price.filter(|_| has_own_limit) {
            // A product beyond `Decimal`'s range is beyond any maximum too.
            let notional = price.saturating_mul(quantity);
            self.notional_range(self.notional, reduce_only)
                .check(OrderField::Notional, notional)?;
        }
        Ok(())
    }

    /// `rule`'s range for an order with `reduce_only`: its minimum dropped where
    /// [`min_notional_scope`](Self::min_notional_scope) exempts the order. The step is not used.
    fn notional_range(&self, rule: ValueRule, reduce_only: ReduceOnly) -> ValueRule {
        ValueRule {
            min: rule
                .min
                .filter(|_| self.min_notional_scope.holds(reduce_only)),
            step: None,
            ..rule
        }
    }

    /// Check a market order's notional, `reference_price × quantity`, against the range of
    /// [`market_notional`](Self::market_notional), for a caller that holds a price it trusts to
    /// stand for the one the venue will measure the order at. The rule's `step` is not used, and
    /// its minimum holds the order only as [`min_notional_scope`](Self::min_notional_scope) says
    /// for `reduce_only`.
    ///
    /// [`check`](Self::check) checks the rest of a market order. A
    /// [`SimulatedVenue`](crate::exchange::mock::SimulatedVenue) calls both, this one with the
    /// price its fill model gives before slippage.
    ///
    /// # Errors
    /// [`OrderError::OutOfBounds`] on [`OrderField::Notional`], its
    /// [`value`](BoundsViolation::value) the reference price times the quantity, when that is
    /// outside the range.
    pub fn check_market_notional<AssetKey, InstrumentKey>(
        &self,
        reference_price: Decimal,
        quantity: Decimal,
        reduce_only: ReduceOnly,
    ) -> Result<(), OrderError<AssetKey, InstrumentKey>> {
        // A product beyond `Decimal`'s range is beyond any maximum too.
        let notional = reference_price.saturating_mul(quantity);
        self.notional_range(self.market_notional, reduce_only)
            .check(OrderField::Notional, notional)
    }

    /// Check an order's prices against [`reference_band`](Self::reference_band)'s entry band at
    /// `reference`, for a caller that holds the venue's reference price or one it trusts to
    /// stand for it: see [`ReferenceBand::check_entry`]. `reference` must be positive.
    ///
    /// # Errors
    /// [`OrderError::Rejected`] with [`ApiError::OutsidePriceBand`](crate::error::ApiError::OutsidePriceBand)
    /// for a price outside the band.
    pub fn check_reference_band<AssetKey, InstrumentKey>(
        &self,
        side: Side,
        kind: OrderKind,
        price: Option<Decimal>,
        reference: Decimal,
    ) -> Result<(), OrderError<AssetKey, InstrumentKey>> {
        self.reference_band
            .check_entry(side, kind, price, reference)
    }

    /// Each rule of these rules, with which one it is.
    pub(crate) fn by_field(&self) -> [(OrderRulesField, &ValueRule); 7] {
        // Destructured without `..`, so a rule added to the struct fails to compile here until it
        // is listed, rather than escaping the validation built on this.
        let Self {
            price,
            quantity,
            market_quantity,
            notional,
            market_notional,
            trailing_offset_above,
            trailing_offset_below,
            // Not value rules: `is_off` reads the first two itself, and the scope only narrows
            // the notional minimums.
            amend: _,
            reference_band: _,
            min_notional_scope: _,
        } = self;
        [
            (OrderRulesField::Price, price),
            (OrderRulesField::Quantity, quantity),
            (OrderRulesField::MarketQuantity, market_quantity),
            (OrderRulesField::Notional, notional),
            (OrderRulesField::MarketNotional, market_notional),
            (OrderRulesField::TrailingOffsetAbove, trailing_offset_above),
            (OrderRulesField::TrailingOffsetBelow, trailing_offset_below),
        ]
    }

    /// Check a trailing order's offset against the range for its direction: see
    /// [`check`](Self::check).
    fn check_trailing_offset<AssetKey, InstrumentKey>(
        &self,
        side: Side,
        kind: OrderKind,
    ) -> Result<(), OrderError<AssetKey, InstrumentKey>> {
        let (offset, offset_type) = match kind {
            OrderKind::TrailingStop {
                offset,
                offset_type,
                ..
            }
            | OrderKind::TrailingStopLimit {
                offset,
                offset_type,
                ..
            }
            | OrderKind::TrailingStopFixedLimit {
                offset,
                offset_type,
                ..
            } => (offset, offset_type),
            // No offset to check, and never placed: an unresolved kind's offset is not reported.
            OrderKind::Market
            | OrderKind::Limit
            | OrderKind::Stop { .. }
            | OrderKind::StopLimit { .. }
            | OrderKind::TakeProfit { .. }
            | OrderKind::TakeProfitLimit { .. }
            | OrderKind::ConditionalUnresolved { .. } => return Ok(()),
        };
        // Every trailing kind is a stop: a buy's trigger trails above the market, a sell's below.
        let basis_points = match side {
            Side::Buy => &self.trailing_offset_above,
            Side::Sell => &self.trailing_offset_below,
        };
        // A percent is 100 basis points. Dividing by 100 cannot overflow.
        let percent = |bound: Option<Decimal>| bound.map(|bound| bound / Decimal::ONE_HUNDRED);
        // The range alone: the step is not used.
        let range = match offset_type {
            TrailingOffsetType::BasisPoints => ValueRule {
                step: None,
                ..*basis_points
            },
            TrailingOffsetType::Percentage => ValueRule {
                min: percent(basis_points.min),
                max: percent(basis_points.max),
                step: None,
            },
            TrailingOffsetType::Absolute => return Ok(()),
        };
        range.check(OrderField::TrailingOffset, offset)
    }
}

/// One of the rules an [`OrderRules`] holds, as an error names it.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderRulesField {
    /// [`OrderRules::price`].
    Price,
    /// [`OrderRules::quantity`].
    Quantity,
    /// [`OrderRules::market_quantity`].
    MarketQuantity,
    /// [`OrderRules::notional`].
    Notional,
    /// [`OrderRules::market_notional`].
    MarketNotional,
    /// [`OrderRules::trailing_offset_above`].
    TrailingOffsetAbove,
    /// [`OrderRules::trailing_offset_below`].
    TrailingOffsetBelow,
}

impl fmt::Display for OrderRulesField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Price => "price",
            Self::Quantity => "quantity",
            Self::MarketQuantity => "market_quantity",
            Self::Notional => "notional",
            Self::MarketNotional => "market_notional",
            Self::TrailingOffsetAbove => "trailing_offset_above",
            Self::TrailingOffsetBelow => "trailing_offset_below",
        })
    }
}

/// Why [`OrderRules::instrument_spec`] could not describe an instrument's rules.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Error)]
pub enum InstrumentSpecError {
    /// A [`Decimal`] cannot hold the step of the grid the quantity step and the market quantity
    /// step share.
    #[error(
        "no Decimal holds the grid the quantity step {quantity} and the market quantity step \
         {market_quantity} share"
    )]
    QuantityGridOverflow {
        /// [`OrderRules::quantity`]'s step.
        quantity: Decimal,
        /// [`OrderRules::market_quantity`]'s step.
        market_quantity: Decimal,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::order::{ConditionalFamily, TrailingOffsetType};
    use rust_decimal_macros::dec;

    type Error = OrderError<(), ()>;

    /// BTCUSDT-like: tick 0.01, lot 0.001 in 0.001..=100, market lot up to 10, notional 5..=9e6.
    fn rules() -> OrderRules {
        OrderRules::new(
            ValueRule::new(dec!(0.01), dec!(1000000), dec!(0.01)),
            ValueRule::new(dec!(0.001), dec!(100), dec!(0.001)),
            ValueRule::new(dec!(0), dec!(10), dec!(0)),
            ValueRule::new(dec!(5), dec!(9000000), dec!(0)),
        )
    }

    fn check(kind: OrderKind, price: Option<Decimal>, quantity: Decimal) -> Result<(), Error> {
        rules().check(Side::Buy, kind, price, quantity, ReduceOnly::No)
    }

    fn bounds(field: OrderField, bound: Bound, limit: Decimal, value: Decimal) -> Error {
        OrderError::OutOfBounds(BoundsViolation::new(field, bound, limit, value))
    }

    fn off_grid(field: OrderField, value: Decimal, step: Decimal) -> Error {
        OrderError::InvalidPrecision(PrecisionViolation::new(
            field,
            value,
            PrecisionLimit::NotOnGrid { step },
        ))
    }

    #[test]
    fn zero_or_negative_means_the_part_is_off() {
        let rule = ValueRule::new(dec!(0), dec!(-1), dec!(0));
        assert!(rule.is_off());
        assert!(OrderRules::default().is_off());
        assert!(!rules().is_off());
        // One part on is enough for the rules to be on.
        let on = ValueRule::new(dec!(1), dec!(0), dec!(0));
        let off = ValueRule::default();
        assert!(!OrderRules::new(on, off, off, off).is_off());
        assert!(!OrderRules::new(off, on, off, off).is_off());
        assert!(!OrderRules::new(off, off, on, off).is_off());
        assert!(!OrderRules::new(off, off, off, on).is_off());
        assert_eq!(
            OrderRules::default().check::<(), ()>(
                Side::Buy,
                OrderKind::Limit,
                Some(dec!(0.0001)),
                dec!(7.77),
                ReduceOnly::No
            ),
            Ok(())
        );
    }

    #[test]
    fn a_step_of_zero_set_by_hand_is_no_grid_not_a_panic() {
        let mut rules = OrderRules::default();
        rules.quantity.step = Some(Decimal::ZERO);
        assert_eq!(
            rules.check::<(), ()>(
                Side::Buy,
                OrderKind::Market,
                None,
                dec!(1.5),
                ReduceOnly::No
            ),
            Ok(())
        );
    }

    #[test]
    fn a_limit_order_on_the_grid_and_in_range_passes() {
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(50000.12)), dec!(0.5)),
            Ok(())
        );
    }

    #[test]
    fn a_price_off_the_tick_grid_is_refused_with_the_step() {
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(50000.123)), dec!(0.5)),
            Err(off_grid(OrderField::Price, dec!(50000.123), dec!(0.01)))
        );
    }

    #[test]
    fn a_quantity_off_the_lot_grid_is_refused_with_the_step() {
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(50000)), dec!(0.0015)),
            Err(off_grid(OrderField::Quantity, dec!(0.0015), dec!(0.001)))
        );
    }

    #[test]
    fn a_grid_is_counted_from_zero_not_from_the_minimum() {
        // 0.003 is 1.5 steps of 0.002: off a grid counted from zero, though a minimum of 0.002
        // would put an origin-at-minimum grid's next point at 0.004 as well.
        let rules = OrderRules::new(
            ValueRule::default(),
            ValueRule::new(dec!(0.002), dec!(0), dec!(0.002)),
            ValueRule::default(),
            ValueRule::default(),
        );
        assert_eq!(
            rules.check::<(), ()>(
                Side::Buy,
                OrderKind::Market,
                None,
                dec!(0.003),
                ReduceOnly::No
            ),
            Err(off_grid(OrderField::Quantity, dec!(0.003), dec!(0.002)))
        );
        assert_eq!(
            rules.check::<(), ()>(
                Side::Buy,
                OrderKind::Market,
                None,
                dec!(0.004),
                ReduceOnly::No
            ),
            Ok(())
        );
    }

    #[test]
    fn a_price_beyond_either_bound_is_refused_with_the_limit() {
        // On the grid, but beyond a bound.
        let rules = OrderRules::new(
            ValueRule::new(dec!(1), dec!(10), dec!(0.5)),
            ValueRule::default(),
            ValueRule::default(),
            ValueRule::default(),
        );
        assert_eq!(
            rules.check::<(), ()>(
                Side::Buy,
                OrderKind::Limit,
                Some(dec!(0.5)),
                dec!(1),
                ReduceOnly::No
            ),
            Err(bounds(OrderField::Price, Bound::Min, dec!(1), dec!(0.5)))
        );
        assert_eq!(
            rules.check::<(), ()>(
                Side::Buy,
                OrderKind::Limit,
                Some(dec!(10.5)),
                dec!(1),
                ReduceOnly::No
            ),
            Err(bounds(OrderField::Price, Bound::Max, dec!(10), dec!(10.5)))
        );
        assert_eq!(
            rules.check::<(), ()>(
                Side::Buy,
                OrderKind::Limit,
                Some(dec!(1)),
                dec!(1),
                ReduceOnly::No
            ),
            Ok(())
        );
        assert_eq!(
            rules.check::<(), ()>(
                Side::Buy,
                OrderKind::Limit,
                Some(dec!(10)),
                dec!(1),
                ReduceOnly::No
            ),
            Ok(())
        );
    }

    #[test]
    fn a_quantity_beyond_either_bound_is_refused_and_the_bounds_are_inclusive() {
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(50000)), dec!(100.001)),
            Err(bounds(
                OrderField::Quantity,
                Bound::Max,
                dec!(100),
                dec!(100.001)
            ))
        );
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(50000)), dec!(0)),
            Err(bounds(
                OrderField::Quantity,
                Bound::Min,
                dec!(0.001),
                dec!(0)
            ))
        );
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(50000)), dec!(100)),
            Ok(())
        );
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(50000)), dec!(0.001)),
            Ok(())
        );
    }

    #[test]
    fn the_market_quantity_rule_applies_to_a_market_order_only() {
        assert_eq!(
            check(OrderKind::Market, None, dec!(10.5)),
            Err(bounds(
                OrderField::Quantity,
                Bound::Max,
                dec!(10),
                dec!(10.5)
            ))
        );
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(50000)), dec!(10.5)),
            Ok(())
        );
    }

    #[test]
    fn a_market_order_also_obeys_the_ordinary_quantity_rule() {
        assert_eq!(
            check(OrderKind::Market, None, dec!(0.0005)),
            Err(off_grid(OrderField::Quantity, dec!(0.0005), dec!(0.001)))
        );
    }

    #[test]
    fn the_notional_of_a_limit_order_is_its_price_times_its_quantity() {
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(1000)), dec!(0.004)),
            Err(bounds(OrderField::Notional, Bound::Min, dec!(5), dec!(4)))
        );
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(1000)), dec!(0.005)),
            Ok(())
        );
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(1000000)), dec!(10)),
            Err(bounds(
                OrderField::Notional,
                Bound::Max,
                dec!(9000000),
                dec!(10000000)
            ))
        );
    }

    #[test]
    fn a_notional_beyond_the_decimal_range_is_above_the_maximum_not_a_panic() {
        let rules = OrderRules::new(
            ValueRule::default(),
            ValueRule::default(),
            ValueRule::default(),
            ValueRule::new(dec!(0), dec!(1), dec!(0)),
        );
        assert!(matches!(
            rules.check::<(), ()>(
                Side::Buy,
                OrderKind::Limit,
                Some(Decimal::MAX),
                Decimal::MAX,
                ReduceOnly::No
            ),
            Err(OrderError::OutOfBounds(v)) if v.bound == Bound::Max
        ));
    }

    #[test]
    fn a_stop_limit_checks_the_price_the_trigger_and_the_notional() {
        let kind = |trigger_price| OrderKind::StopLimit { trigger_price };
        assert_eq!(
            check(kind(dec!(100.001)), Some(dec!(100)), dec!(1)),
            Err(off_grid(
                OrderField::TriggerPrice,
                dec!(100.001),
                dec!(0.01)
            ))
        );
        assert_eq!(
            check(kind(dec!(100)), Some(dec!(100.001)), dec!(1)),
            Err(off_grid(OrderField::Price, dec!(100.001), dec!(0.01)))
        );
        assert_eq!(
            check(kind(dec!(100)), Some(dec!(1)), dec!(1)),
            Err(bounds(OrderField::Notional, Bound::Min, dec!(5), dec!(1)))
        );
        assert_eq!(check(kind(dec!(100)), Some(dec!(100)), dec!(1)), Ok(()));
    }

    #[test]
    fn a_take_profit_limit_is_checked_like_a_stop_limit() {
        assert_eq!(
            check(
                OrderKind::TakeProfitLimit {
                    trigger_price: dec!(100.001)
                },
                Some(dec!(100)),
                dec!(1)
            ),
            Err(off_grid(
                OrderField::TriggerPrice,
                dec!(100.001),
                dec!(0.01)
            ))
        );
    }

    #[test]
    fn a_plain_stop_checks_its_trigger_and_never_a_notional() {
        // A 1 USDT order would break the minimum notional if the trigger priced it.
        for kind in [
            OrderKind::Stop {
                trigger_price: dec!(1),
            },
            OrderKind::TakeProfit {
                trigger_price: dec!(1),
            },
        ] {
            assert_eq!(check(kind, None, dec!(1)), Ok(()), "{kind:?}");
        }
        assert_eq!(
            check(
                OrderKind::Stop {
                    trigger_price: dec!(1.001)
                },
                None,
                dec!(1)
            ),
            Err(off_grid(OrderField::TriggerPrice, dec!(1.001), dec!(0.01)))
        );
    }

    #[test]
    fn a_market_order_never_checks_a_notional_or_a_price() {
        // A request price on a market order is ignored.
        assert_eq!(
            check(OrderKind::Market, Some(dec!(0.001)), dec!(0.001)),
            Ok(())
        );
    }

    #[test]
    fn a_trailing_stop_checks_its_activation_price_only() {
        let kind = |activation_price| OrderKind::TrailingStop {
            offset: dec!(50),
            offset_type: TrailingOffsetType::BasisPoints,
            activation_price,
        };
        assert_eq!(check(kind(None), None, dec!(1)), Ok(()));
        assert_eq!(check(kind(Some(dec!(1))), None, dec!(1)), Ok(()));
        assert_eq!(
            check(kind(Some(dec!(1.001))), None, dec!(1)),
            Err(off_grid(OrderField::TriggerPrice, dec!(1.001), dec!(0.01)))
        );
    }

    #[test]
    fn a_fixed_limit_trailing_stop_checks_its_limit_activation_and_notional() {
        let kind = |activation_price| OrderKind::TrailingStopFixedLimit {
            offset: dec!(50),
            offset_type: TrailingOffsetType::BasisPoints,
            activation_price,
        };
        assert_eq!(
            check(kind(None), Some(dec!(100.001)), dec!(1)),
            Err(off_grid(OrderField::Price, dec!(100.001), dec!(0.01)))
        );
        assert_eq!(
            check(kind(Some(dec!(1.001))), Some(dec!(100)), dec!(1)),
            Err(off_grid(OrderField::TriggerPrice, dec!(1.001), dec!(0.01)))
        );
        assert_eq!(
            check(kind(None), Some(dec!(1)), dec!(1)),
            Err(bounds(OrderField::Notional, Bound::Min, dec!(5), dec!(1)))
        );
        assert_eq!(check(kind(None), Some(dec!(100)), dec!(1)), Ok(()));
    }

    /// An unresolved kind is checked as its family: a limit family's price and notional, and
    /// any trigger. A stop family ignores a request price.
    #[test]
    fn an_unresolved_kind_is_checked_as_its_family() {
        let kind = |family, trigger_price| OrderKind::ConditionalUnresolved {
            family,
            trigger_price,
        };
        let stop_limit = |trigger| kind(ConditionalFamily::StopLimit, trigger);
        assert_eq!(
            check(stop_limit(Some(dec!(100.001))), Some(dec!(100)), dec!(1)),
            Err(off_grid(
                OrderField::TriggerPrice,
                dec!(100.001),
                dec!(0.01)
            ))
        );
        assert_eq!(
            check(stop_limit(None), Some(dec!(100.001)), dec!(1)),
            Err(off_grid(OrderField::Price, dec!(100.001), dec!(0.01)))
        );
        assert_eq!(
            check(stop_limit(None), Some(dec!(1)), dec!(1)),
            Err(bounds(OrderField::Notional, Bound::Min, dec!(5), dec!(1)))
        );
        assert_eq!(check(stop_limit(None), Some(dec!(100)), dec!(1)), Ok(()));
        // A stop family carries no limit: an off-grid request price is not read, and no notional.
        assert_eq!(
            check(
                kind(ConditionalFamily::Stop, Some(dec!(1))),
                Some(dec!(1.001)),
                dec!(1)
            ),
            Ok(())
        );
    }

    #[test]
    fn a_limit_order_without_a_price_skips_the_price_and_notional_checks() {
        assert_eq!(check(OrderKind::Limit, None, dec!(1)), Ok(()));
    }

    #[test]
    fn a_grid_break_is_reported_before_a_range_break_of_the_same_value() {
        // 0.0005 is below the minimum quantity and off the grid: the grid is reported.
        assert_eq!(
            check(OrderKind::Limit, Some(dec!(50000)), dec!(0.0005)),
            Err(off_grid(OrderField::Quantity, dec!(0.0005), dec!(0.001)))
        );
    }

    #[test]
    fn a_pre_send_rules_deserializes_from_snake_case_and_defaults_to_enforce() {
        assert_eq!(PreSendRules::default(), PreSendRules::Enforce);
        assert_eq!(
            serde_json::from_str::<PreSendRules>("\"off\"").ok(),
            Some(PreSendRules::Off)
        );
    }

    #[test]
    fn the_refusals_name_the_value_and_the_limit() {
        let text = |result: Result<(), Error>| match result {
            Err(OrderError::OutOfBounds(violation)) => violation.to_string(),
            Err(OrderError::InvalidPrecision(violation)) => violation.to_string(),
            other => panic!("expected a refusal, got {other:?}"),
        };
        assert_eq!(
            text(check(OrderKind::Limit, Some(dec!(1000)), dec!(0.004))),
            "notional 4.000 is below the minimum 5"
        );
        assert_eq!(
            text(check(OrderKind::Limit, Some(dec!(1000)), dec!(101))),
            "quantity 101 is above the maximum 100"
        );
        assert_eq!(
            text(check(OrderKind::Limit, Some(dec!(1000.001)), dec!(1))),
            "price 1000.001 is not a multiple of 0.01"
        );
    }

    fn stepped(step: Decimal) -> ValueRule {
        ValueRule::new(dec!(0), dec!(0), step)
    }

    #[test]
    fn a_value_on_the_grid_rounds_to_itself_either_way() {
        for (step, value) in [
            (dec!(0.01), dec!(50000.12)),
            (dec!(0.05), dec!(1.15)),
            (dec!(0.05), dec!(-1.15)),
            (dec!(0.001), dec!(0)),
        ] {
            assert_eq!(
                stepped(step).round_down(value),
                Some(value),
                "{step} {value}"
            );
            assert_eq!(stepped(step).round_up(value), Some(value), "{step} {value}");
        }
    }

    #[test]
    fn a_value_off_the_grid_rounds_to_the_neighbour_below_or_above() {
        let rule = stepped(dec!(0.01));
        assert_eq!(rule.round_down(dec!(50000.129)), Some(dec!(50000.12)));
        assert_eq!(rule.round_up(dec!(50000.121)), Some(dec!(50000.13)));
    }

    #[test]
    fn a_step_that_is_not_a_power_of_ten_rounds_to_its_own_multiples() {
        let rule = stepped(dec!(0.05));
        assert_eq!(rule.round_down(dec!(1.07)), Some(dec!(1.05)));
        assert_eq!(rule.round_up(dec!(1.07)), Some(dec!(1.10)));
        assert_eq!(rule.round_down(dec!(0.04)), Some(dec!(0)));
        assert_eq!(rule.round_up(dec!(0.01)), Some(dec!(0.05)));
    }

    /// The result's digits as written, which `==` on a `Decimal` ignores.
    fn written(result: Option<Decimal>) -> Option<String> {
        result.map(|value| value.to_string())
    }

    #[test]
    fn a_result_has_the_steps_scale_whether_or_not_the_value_moved() {
        // (step, value, rounded down, rounded up)
        for (step, value, down, up) in [
            // Finer than the step: a value that moves and one that is on the grid.
            (dec!(0.05), dec!(0.19000), "0.15", "0.20"),
            (dec!(0.05), dec!(0.15000), "0.15", "0.15"),
            // Coarser than the step.
            (dec!(0.005), dec!(0.1), "0.100", "0.100"),
            (dec!(0.01), dec!(7), "7.00", "7.00"),
            // A step written with trailing zeros adds none.
            (dec!(0.0500), dec!(0.19), "0.15", "0.20"),
            (dec!(10.0), dec!(17.5), "10", "20"),
            // A value at a Decimal's full scale, as a quantity worked out by division has.
            (dec!(0.00001), dec!(1) / dec!(3), "0.33333", "0.33334"),
            (dec!(0.05), dec!(-1.07), "-1.10", "-1.05"),
            // A result of zero has the step's scale too, and no sign.
            (dec!(0.05), dec!(0.04), "0.00", "0.05"),
            (dec!(0.05), dec!(-0.04), "-0.05", "0.00"),
        ] {
            assert_eq!(
                written(stepped(step).round_down(value)),
                Some(down.to_owned()),
                "down {step} {value}"
            );
            assert_eq!(
                written(stepped(step).round_up(value)),
                Some(up.to_owned()),
                "up {step} {value}"
            );
        }
        // No step, no grid: the value keeps its own scale.
        assert_eq!(
            written(ValueRule::default().round_down(dec!(0.19000))),
            Some("0.19000".to_owned())
        );
    }

    #[test]
    fn a_value_with_no_room_for_the_steps_scale_keeps_the_scale_it_can_hold() {
        // Decimal::MAX is a multiple of 0.3 but has all 96 bits in use, so no decimal place.
        assert_eq!(
            written(stepped(dec!(0.3)).round_down(Decimal::MAX)),
            Some(Decimal::MAX.to_string())
        );
        // Nowhere near the ends of the range: seven whole digits leave room for 22 places of
        // the 28 a step of 1e-28 asks for.
        assert_eq!(
            written(stepped(dec!(1e-28)).round_down(dec!(1234567.891))),
            Some("1234567.8910000000000000000000".to_owned())
        );
    }

    #[test]
    fn a_rounded_quantity_has_the_shared_grids_scale() {
        // Steps 0.05 and 0.02 share a grid of 0.1.
        let rules = two_quantity_steps();
        assert_eq!(
            written(rules.round_quantity_down(OrderKind::Market, dec!(0.1900))),
            Some("0.1".to_owned())
        );
        assert_eq!(
            written(rules.round_quantity_down(OrderKind::Limit, dec!(0.1900))),
            Some("0.15".to_owned())
        );
    }

    #[test]
    fn a_negative_value_rounds_down_away_from_zero_and_up_toward_it() {
        let rule = stepped(dec!(0.05));
        assert_eq!(rule.round_down(dec!(-1.07)), Some(dec!(-1.10)));
        assert_eq!(rule.round_up(dec!(-1.07)), Some(dec!(-1.05)));
        assert_eq!(rule.round_up(dec!(-0.01)), Some(dec!(0)));
    }

    #[test]
    fn with_no_step_a_value_comes_back_unchanged() {
        let mut rule = ValueRule::new(dec!(1), dec!(10), dec!(0));
        assert_eq!(rule.round_down(dec!(1.2345)), Some(dec!(1.2345)));
        assert_eq!(rule.round_up(dec!(1.2345)), Some(dec!(1.2345)));
        // A zero step set by hand is no grid either, not a division by zero.
        rule.step = Some(Decimal::ZERO);
        assert_eq!(rule.round_down(dec!(1.2345)), Some(dec!(1.2345)));
    }

    #[test]
    fn rounding_does_not_clamp_to_the_range() {
        let rule = ValueRule::new(dec!(0.002), dec!(1), dec!(0.002));
        assert_eq!(rule.round_down(dec!(0.001)), Some(dec!(0)));
        assert_eq!(rule.round_up(dec!(1.001)), Some(dec!(1.002)));
    }

    #[test]
    fn a_result_beyond_the_decimal_range_is_none_not_a_panic() {
        // Decimal::MAX is odd, so the multiple of 2 above it is out of range; the one below is not.
        let rule = stepped(dec!(2));
        assert_eq!(rule.round_up(Decimal::MAX), None);
        assert_eq!(rule.round_down(Decimal::MAX), Some(Decimal::MAX - dec!(1)));
        assert_eq!(rule.round_down(Decimal::MIN), None);
        assert_eq!(rule.round_up(Decimal::MIN), Some(Decimal::MIN + dec!(1)));
    }

    #[test]
    fn a_result_that_needs_more_digits_than_a_decimal_holds_is_none() {
        // Decimal::MAX is a multiple of 3, so of 0.3; one less is not, and its neighbours on the
        // grid of 0.3 need a decimal place a Decimal that large has no room for.
        let rule = stepped(dec!(0.3));
        assert_eq!(rule.round_down(Decimal::MAX), Some(Decimal::MAX));
        assert_eq!(rule.round_down(Decimal::MAX - dec!(1)), None);
        assert_eq!(rule.round_up(Decimal::MAX - dec!(1)), None);
    }

    /// Quantity step 0.05, market quantity step 0.02: a market order's grid is 0.1.
    fn two_quantity_steps() -> OrderRules {
        OrderRules::new(
            ValueRule::default(),
            stepped(dec!(0.05)),
            stepped(dec!(0.02)),
            ValueRule::default(),
        )
    }

    #[test]
    fn a_market_quantity_rounds_to_the_grid_both_quantity_steps_share() {
        let rules = two_quantity_steps();
        assert_eq!(
            rules.round_quantity_down(OrderKind::Market, dec!(0.19)),
            Some(dec!(0.1))
        );
        assert_eq!(
            rules.round_quantity_up(OrderKind::Market, dec!(0.11)),
            Some(dec!(0.2))
        );
        // The result passes both grids in the check.
        assert_eq!(
            rules.check::<(), ()>(
                Side::Buy,
                OrderKind::Market,
                None,
                dec!(0.1),
                ReduceOnly::No
            ),
            Ok(())
        );
    }

    #[test]
    fn any_other_quantity_rounds_to_the_quantity_step_alone() {
        let rules = two_quantity_steps();
        assert_eq!(
            rules.round_quantity_down(OrderKind::Limit, dec!(0.19)),
            Some(dec!(0.15))
        );
        assert_eq!(
            rules.round_quantity_up(
                OrderKind::Stop {
                    trigger_price: dec!(1)
                },
                dec!(0.11)
            ),
            Some(dec!(0.15))
        );
    }

    #[test]
    fn a_market_quantity_with_one_step_off_rounds_to_the_other() {
        let quantity_only = OrderRules::new(
            ValueRule::default(),
            stepped(dec!(0.05)),
            ValueRule::default(),
            ValueRule::default(),
        );
        assert_eq!(
            quantity_only.round_quantity_down(OrderKind::Market, dec!(0.19)),
            Some(dec!(0.15))
        );
        let market_only = OrderRules::new(
            ValueRule::default(),
            ValueRule::default(),
            stepped(dec!(0.02)),
            ValueRule::default(),
        );
        assert_eq!(
            market_only.round_quantity_down(OrderKind::Market, dec!(0.19)),
            Some(dec!(0.18))
        );
        assert_eq!(
            OrderRules::default().round_quantity_up(OrderKind::Market, dec!(0.19)),
            Some(dec!(0.19))
        );
    }

    #[test]
    fn the_shared_grid_is_the_least_common_multiple_of_the_steps() {
        assert_eq!(common_step(dec!(0.05), dec!(0.02)), Some(dec!(0.1)));
        assert_eq!(common_step(dec!(0.001), dec!(0.01)), Some(dec!(0.01)));
        assert_eq!(common_step(dec!(0.01), dec!(0.001)), Some(dec!(0.01)));
        assert_eq!(common_step(dec!(0.4), dec!(0.6)), Some(dec!(1.2)));
        assert_eq!(common_step(dec!(0.4), dec!(6)), Some(dec!(6)));
        assert_eq!(common_step(dec!(3), dec!(0.5)), Some(dec!(3)));
        assert_eq!(common_step(dec!(0.25), dec!(0.25)), Some(dec!(0.25)));
    }

    #[test]
    fn steps_whose_shared_grid_a_decimal_cannot_hold_round_to_none() {
        // Two near-coprime 28-digit steps: their least common multiple has some 56 digits.
        let a = Decimal::from_i128_with_scale(7_922_816_251_426_433_759_354_395_033, 27);
        let b = Decimal::from_i128_with_scale(7_922_816_251_426_433_759_354_395_031, 27);
        assert_eq!(common_step(a, b), None);
        let rules = OrderRules::new(
            ValueRule::default(),
            stepped(a),
            stepped(b),
            ValueRule::default(),
        );
        assert_eq!(rules.round_quantity_down(OrderKind::Market, dec!(1)), None);
        assert_eq!(rules.round_quantity_up(OrderKind::Market, dec!(1)), None);
        // A limit order needs only one of them.
        assert_eq!(rules.round_quantity_down(OrderKind::Limit, a), Some(a));
    }

    /// Trailing offsets of 10..=2000 basis points above the market and 20..=1000 below.
    fn trailing_rules() -> OrderRules {
        OrderRules::default().with_trailing_offsets(
            ValueRule::new(dec!(10), dec!(2000), dec!(0)),
            ValueRule::new(dec!(20), dec!(1000), dec!(0)),
        )
    }

    fn trailing_stop(offset: Decimal, offset_type: TrailingOffsetType) -> OrderKind {
        OrderKind::TrailingStop {
            offset,
            offset_type,
            activation_price: None,
        }
    }

    #[test]
    fn a_buy_trailing_offset_is_checked_against_the_range_above_and_a_sell_against_below() {
        let check = |side, offset| {
            trailing_rules().check::<(), ()>(
                side,
                trailing_stop(offset, TrailingOffsetType::BasisPoints),
                None,
                dec!(1),
                ReduceOnly::No,
            )
        };
        // 15 is inside the range above (from 10) but under the range below (from 20).
        assert_eq!(check(Side::Buy, dec!(15)), Ok(()));
        assert_eq!(
            check(Side::Sell, dec!(15)),
            Err(bounds(
                OrderField::TrailingOffset,
                Bound::Min,
                dec!(20),
                dec!(15)
            ))
        );
        // 1500 is inside the range above (to 2000) but over the range below (to 1000).
        assert_eq!(check(Side::Buy, dec!(1500)), Ok(()));
        assert_eq!(
            check(Side::Sell, dec!(1500)),
            Err(bounds(
                OrderField::TrailingOffset,
                Bound::Max,
                dec!(1000),
                dec!(1500)
            ))
        );
        assert_eq!(
            check(Side::Buy, dec!(9)),
            Err(bounds(
                OrderField::TrailingOffset,
                Bound::Min,
                dec!(10),
                dec!(9)
            ))
        );
        assert_eq!(
            check(Side::Buy, dec!(2001)),
            Err(bounds(
                OrderField::TrailingOffset,
                Bound::Max,
                dec!(2000),
                dec!(2001)
            ))
        );
        // The bounds are inclusive.
        for (side, offset) in [
            (Side::Buy, dec!(10)),
            (Side::Buy, dec!(2000)),
            (Side::Sell, dec!(20)),
            (Side::Sell, dec!(1000)),
        ] {
            assert_eq!(check(side, offset), Ok(()), "{side:?} {offset}");
        }
    }

    #[test]
    fn a_percentage_offset_is_checked_and_reported_in_percent() {
        let check = |offset| {
            trailing_rules().check::<(), ()>(
                Side::Buy,
                trailing_stop(offset, TrailingOffsetType::Percentage),
                None,
                dec!(1),
                ReduceOnly::No,
            )
        };
        // 10..=2000 basis points is 0.1..=20 percent.
        assert_eq!(check(dec!(0.1)), Ok(()));
        assert_eq!(check(dec!(20)), Ok(()));
        assert_eq!(
            check(dec!(0.09)),
            Err(bounds(
                OrderField::TrailingOffset,
                Bound::Min,
                dec!(0.1),
                dec!(0.09)
            ))
        );
        assert_eq!(
            check(dec!(20.5)),
            Err(bounds(
                OrderField::TrailingOffset,
                Bound::Max,
                dec!(20),
                dec!(20.5)
            ))
        );
    }

    #[test]
    fn an_absolute_offset_is_not_checked() {
        assert_eq!(
            trailing_rules().check::<(), ()>(
                Side::Buy,
                trailing_stop(dec!(0.0001), TrailingOffsetType::Absolute),
                None,
                dec!(1),
                ReduceOnly::No,
            ),
            Ok(())
        );
    }

    #[test]
    fn every_trailing_kind_checks_its_offset() {
        let offset = dec!(5);
        for kind in [
            OrderKind::TrailingStopLimit {
                offset,
                offset_type: TrailingOffsetType::BasisPoints,
                stop_price: dec!(100),
                limit_offset: dec!(1),
            },
            OrderKind::TrailingStopFixedLimit {
                offset,
                offset_type: TrailingOffsetType::BasisPoints,
                activation_price: None,
            },
        ] {
            assert_eq!(
                trailing_rules().check::<(), ()>(
                    Side::Sell,
                    kind,
                    Some(dec!(100)),
                    dec!(1),
                    ReduceOnly::No
                ),
                Err(bounds(
                    OrderField::TrailingOffset,
                    Bound::Min,
                    dec!(20),
                    offset
                )),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn a_trailing_offset_is_checked_after_the_prices_and_before_the_quantity() {
        let rules = rules().with_trailing_offsets(
            ValueRule::new(dec!(10), dec!(0), dec!(0)),
            ValueRule::default(),
        );
        let kind = |activation_price| OrderKind::TrailingStop {
            offset: dec!(1),
            offset_type: TrailingOffsetType::BasisPoints,
            activation_price,
        };
        assert_eq!(
            rules.check::<(), ()>(
                Side::Buy,
                kind(Some(dec!(1.001))),
                None,
                dec!(0.0005),
                ReduceOnly::No
            ),
            Err(off_grid(OrderField::TriggerPrice, dec!(1.001), dec!(0.01)))
        );
        assert_eq!(
            rules.check::<(), ()>(Side::Buy, kind(None), None, dec!(0.0005), ReduceOnly::No),
            Err(bounds(
                OrderField::TrailingOffset,
                Bound::Min,
                dec!(10),
                dec!(1)
            ))
        );
    }

    #[test]
    fn a_trailing_rules_step_is_not_used() {
        let rules = OrderRules::default().with_trailing_offsets(
            ValueRule::new(dec!(0), dec!(0), dec!(10)),
            ValueRule::new(dec!(0), dec!(0), dec!(10)),
        );
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(
                rules.check::<(), ()>(
                    side,
                    trailing_stop(dec!(15), TrailingOffsetType::BasisPoints),
                    None,
                    dec!(1),
                    ReduceOnly::No
                ),
                Ok(()),
                "{side:?}"
            );
        }
    }

    #[test]
    fn the_trailing_ranges_leave_other_kinds_alone() {
        let rules = OrderRules::default().with_trailing_offsets(
            ValueRule::new(dec!(10), dec!(20), dec!(0)),
            ValueRule::new(dec!(10), dec!(20), dec!(0)),
        );
        for kind in [
            OrderKind::Market,
            OrderKind::Limit,
            OrderKind::Stop {
                trigger_price: dec!(1),
            },
            OrderKind::ConditionalUnresolved {
                family: ConditionalFamily::Stop,
                trigger_price: None,
            },
        ] {
            assert_eq!(
                rules.check::<(), ()>(Side::Sell, kind, Some(dec!(1)), dec!(1), ReduceOnly::No),
                Ok(()),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn the_market_notional_is_never_checked() {
        let rules =
            OrderRules::default().with_market_notional(ValueRule::new(dec!(5), dec!(10), dec!(0)));
        for (kind, price) in [
            (OrderKind::Market, Some(dec!(1))),
            (OrderKind::Limit, Some(dec!(1))),
        ] {
            assert_eq!(
                rules.check::<(), ()>(Side::Buy, kind, price, dec!(1), ReduceOnly::No),
                Ok(()),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn a_market_notional_is_checked_at_the_reference_price_times_the_quantity() {
        // A step of 3 that would put 6 off the grid: the step is not used.
        let rules =
            OrderRules::default().with_market_notional(ValueRule::new(dec!(5), dec!(10), dec!(3)));
        let check = |reference, quantity| {
            rules.check_market_notional::<(), ()>(reference, quantity, ReduceOnly::No)
        };

        assert_eq!(check(dec!(2), dec!(3)), Ok(()), "6, in range, off the step");
        assert_eq!(check(dec!(5), dec!(1)), Ok(()), "the minimum is inclusive");
        assert_eq!(check(dec!(2), dec!(5)), Ok(()), "and so is the maximum");
        assert_eq!(
            check(dec!(2), dec!(2.4)),
            Err(bounds(OrderField::Notional, Bound::Min, dec!(5), dec!(4.8)))
        );
        assert_eq!(
            check(dec!(2), dec!(5.5)),
            Err(bounds(OrderField::Notional, Bound::Max, dec!(10), dec!(11)))
        );
    }

    #[test]
    fn a_market_notional_beyond_the_decimal_range_is_above_the_maximum_not_a_panic() {
        let rules =
            OrderRules::default().with_market_notional(ValueRule::new(dec!(0), dec!(10), dec!(0)));

        assert_eq!(
            rules.check_market_notional::<(), ()>(Decimal::MAX, dec!(2), ReduceOnly::No),
            Err(bounds(
                OrderField::Notional,
                Bound::Max,
                dec!(10),
                Decimal::MAX
            ))
        );
    }

    #[test]
    fn an_off_market_notional_passes_any_market_order() {
        assert_eq!(
            rules().check_market_notional::<(), ()>(dec!(0.0001), dec!(0.001), ReduceOnly::No),
            Ok(()),
            "the notional rule alone does not apply to a market order"
        );
    }

    #[test]
    fn by_field_names_each_rule_once_in_order() {
        let distinct = |n: u32| ValueRule::new(Decimal::from(n), Decimal::ZERO, Decimal::ZERO);
        let rules = OrderRules::new(distinct(1), distinct(2), distinct(3), distinct(4))
            .with_market_notional(distinct(5))
            .with_trailing_offsets(distinct(6), distinct(7));

        let named = rules
            .by_field()
            .map(|(field, rule)| (field.to_string(), rule.min));

        assert_eq!(
            named,
            [
                ("price", 1),
                ("quantity", 2),
                ("market_quantity", 3),
                ("notional", 4),
                ("market_notional", 5),
                ("trailing_offset_above", 6),
                ("trailing_offset_below", 7),
            ]
            .map(|(name, min)| (name.to_owned(), Some(Decimal::from(min))))
        );
    }

    #[test]
    fn the_new_rules_count_towards_being_on_and_new_leaves_them_off() {
        let on = ValueRule::new(dec!(1), dec!(0), dec!(0));
        let off = ValueRule::default();
        assert!(!OrderRules::default().with_market_notional(on).is_off());
        assert!(
            !OrderRules::default()
                .with_trailing_offsets(on, off)
                .is_off()
        );
        assert!(
            !OrderRules::default()
                .with_trailing_offsets(off, on)
                .is_off()
        );
        let built = rules();
        assert!(built.market_notional.is_off());
        assert!(built.trailing_offset_above.is_off());
        assert!(built.trailing_offset_below.is_off());
        // The builders leave the other parts as they were.
        let with = built
            .with_market_notional(on)
            .with_trailing_offsets(on, off);
        assert_eq!(with.price, built.price);
        assert_eq!(with.notional, built.notional);
        assert_eq!(with.market_notional, on);
        assert_eq!(with.trailing_offset_above, on);
        assert_eq!(with.trailing_offset_below, off);
    }

    /// Notional at least 5 and at most 10, a market order's too.
    fn notional_5_to_10(scope: MinNotionalScope) -> OrderRules {
        let range = ValueRule::new(dec!(5), dec!(10), dec!(0));
        OrderRules::new(
            ValueRule::default(),
            ValueRule::default(),
            ValueRule::default(),
            range,
        )
        .with_market_notional(range)
        .with_min_notional_scope(scope)
    }

    #[test]
    fn the_minimum_notional_holds_every_order_by_default() {
        assert_eq!(
            OrderRules::default().min_notional_scope,
            MinNotionalScope::AllOrders
        );
        let rules = notional_5_to_10(MinNotionalScope::AllOrders);
        for reduce_only in [
            ReduceOnly::No,
            ReduceOnly::Position,
            ReduceOnly::PositionAndFreeBase,
        ] {
            assert_eq!(
                rules.check::<(), ()>(
                    Side::Sell,
                    OrderKind::Limit,
                    Some(dec!(2)),
                    dec!(2),
                    reduce_only
                ),
                Err(bounds(OrderField::Notional, Bound::Min, dec!(5), dec!(4))),
                "{reduce_only:?}"
            );
            assert_eq!(
                rules.check_market_notional::<(), ()>(dec!(2), dec!(2), reduce_only),
                Err(bounds(OrderField::Notional, Bound::Min, dec!(5), dec!(4))),
                "{reduce_only:?}, market"
            );
        }
    }

    #[test]
    fn a_reduce_only_order_is_exempt_from_the_minimum_notional_only_where_the_scope_says() {
        let rules = notional_5_to_10(MinNotionalScope::ExceptReduceOnly);
        let limit = |quantity, reduce_only| {
            rules.check::<(), ()>(
                Side::Sell,
                OrderKind::Limit,
                Some(dec!(2)),
                quantity,
                reduce_only,
            )
        };
        let market = |quantity, reduce_only| {
            rules.check_market_notional::<(), ()>(dec!(2), quantity, reduce_only)
        };

        for reduce_only in [ReduceOnly::Position, ReduceOnly::PositionAndFreeBase] {
            assert_eq!(
                limit(dec!(2), reduce_only),
                Ok(()),
                "{reduce_only:?}: 4, under 5"
            );
            assert_eq!(
                market(dec!(2), reduce_only),
                Ok(()),
                "{reduce_only:?}, market"
            );
            assert_eq!(
                limit(dec!(6), reduce_only),
                Err(bounds(OrderField::Notional, Bound::Max, dec!(10), dec!(12))),
                "{reduce_only:?}: the maximum still holds"
            );
            assert_eq!(
                market(dec!(6), reduce_only),
                Err(bounds(OrderField::Notional, Bound::Max, dec!(10), dec!(12))),
                "{reduce_only:?}: the maximum still holds, market"
            );
        }
        assert_eq!(
            limit(dec!(2), ReduceOnly::No),
            Err(bounds(OrderField::Notional, Bound::Min, dec!(5), dec!(4))),
            "an order that is not reduce-only is still held to it"
        );
        assert_eq!(
            market(dec!(2), ReduceOnly::No),
            Err(bounds(OrderField::Notional, Bound::Min, dec!(5), dec!(4))),
        );
    }

    #[test]
    fn the_scope_leaves_the_other_rules_of_a_reduce_only_order_in_force() {
        let rules = OrderRules::new(
            ValueRule::new(dec!(0), dec!(0), dec!(0.01)),
            ValueRule::new(dec!(1), dec!(0), dec!(0)),
            ValueRule::default(),
            ValueRule::new(dec!(5), dec!(0), dec!(0)),
        )
        .with_min_notional_scope(MinNotionalScope::ExceptReduceOnly);
        let check = |price, quantity| {
            rules.check::<(), ()>(
                Side::Sell,
                OrderKind::Limit,
                Some(price),
                quantity,
                ReduceOnly::Position,
            )
        };

        assert_eq!(
            check(dec!(1.005), dec!(2)),
            Err(Error::InvalidPrecision(PrecisionViolation::new(
                OrderField::Price,
                dec!(1.005),
                PrecisionLimit::NotOnGrid { step: dec!(0.01) },
            )))
        );
        assert_eq!(
            check(dec!(1), dec!(0.5)),
            Err(bounds(OrderField::Quantity, Bound::Min, dec!(1), dec!(0.5)))
        );
    }

    #[test]
    fn a_limit_notional_is_checked_on_its_range_alone() {
        // A step of 3 that would put 4 off the grid: the step is not used, as for a market order.
        let rules = OrderRules::new(
            ValueRule::default(),
            ValueRule::default(),
            ValueRule::default(),
            ValueRule::new(dec!(1), dec!(0), dec!(3)),
        );

        assert_eq!(
            rules.check::<(), ()>(
                Side::Buy,
                OrderKind::Limit,
                Some(dec!(2)),
                dec!(2),
                ReduceOnly::No
            ),
            Ok(())
        );
    }

    #[test]
    fn a_min_notional_scope_deserializes_from_snake_case() {
        assert_eq!(
            serde_json::from_str::<MinNotionalScope>("\"except_reduce_only\"").ok(),
            Some(MinNotionalScope::ExceptReduceOnly)
        );
        assert_eq!(
            serde_json::from_str::<MinNotionalScope>("\"all_orders\"").ok(),
            Some(MinNotionalScope::AllOrders)
        );
    }

    #[test]
    fn the_scope_alone_checks_nothing() {
        assert!(
            OrderRules::default()
                .with_min_notional_scope(MinNotionalScope::ExceptReduceOnly)
                .is_off()
        );
    }

    /// Rules serialised before the market notional and trailing offsets were added still load,
    /// with those parts off.
    #[test]
    fn rules_serialised_without_the_newer_parts_load_with_them_off() {
        let rule = r#"{"min":"1","max":null,"step":null}"#;
        let json = format!(
            r#"{{"price":{rule},"quantity":{rule},"market_quantity":{rule},"notional":{rule}}}"#
        );
        let loaded: OrderRules = match serde_json::from_str(&json) {
            Ok(loaded) => loaded,
            Err(error) => panic!("older rules should load: {error}"),
        };
        let on = ValueRule::new(dec!(1), dec!(0), dec!(0));
        assert_eq!(loaded, OrderRules::new(on, on, on, on));
    }

    /// The spec of BTCUSDT-like rules with a lot step of `lot` and a market step of `market`,
    /// each `0` for off, counted in the base. Steps whose shared grid a `Decimal` holds.
    fn spec_with_steps<AssetKey>(lot: Decimal, market: Decimal) -> InstrumentSpec<AssetKey> {
        let rules = OrderRules::new(
            ValueRule::new(dec!(0.01), dec!(1000000), dec!(0.01)),
            ValueRule::new(dec!(0.001), dec!(100), lot),
            ValueRule::new(dec!(0), dec!(10), market),
            ValueRule::new(dec!(5), dec!(9000000), dec!(0)),
        );
        match rules.instrument_spec(OrderQuantityUnits::Base) {
            Ok(spec) => spec,
            Err(error) => panic!("steps {lot} and {market}: {error}"),
        }
    }

    #[test]
    fn a_spec_takes_the_market_orders_quantity_grid_and_the_minimums() {
        let spec = spec_with_steps::<&str>(dec!(0.001), dec!(0));
        assert_eq!(
            spec,
            InstrumentSpec::new(
                InstrumentSpecPrice::new(dec!(0.01), dec!(0.01)),
                InstrumentSpecQuantity::new(OrderQuantityUnits::Base, dec!(0.001), dec!(0.001)),
                InstrumentSpecNotional::new(dec!(5)),
            )
        );
        // Both steps on: the grid they share, which a market order is rounded to.
        let shared = spec_with_steps::<&str>(dec!(0.05), dec!(0.02));
        assert_eq!(shared.quantity.increment, dec!(0.1));
        assert_eq!(
            rules_with_steps(dec!(0.05), dec!(0.02))
                .round_quantity_down(OrderKind::Market, dec!(0.19)),
            Some(shared.quantity.increment)
        );
        // The market step alone.
        assert_eq!(
            spec_with_steps::<&str>(dec!(0), dec!(0.02))
                .quantity
                .increment,
            dec!(0.02)
        );
    }

    fn rules_with_steps(lot: Decimal, market: Decimal) -> OrderRules {
        OrderRules::new(
            ValueRule::default(),
            stepped(lot),
            stepped(market),
            ValueRule::default(),
        )
    }

    #[test]
    fn a_spec_takes_the_larger_quantity_minimum_and_zero_for_what_is_off() {
        let rules = OrderRules::new(
            ValueRule::default(),
            ValueRule::new(dec!(0.001), dec!(0), dec!(0)),
            ValueRule::new(dec!(0.01), dec!(0), dec!(0)),
            ValueRule::default(),
        );
        assert_eq!(
            rules.instrument_spec(OrderQuantityUnits::<()>::Contract),
            Ok(InstrumentSpec::new(
                InstrumentSpecPrice::new(dec!(0), dec!(0)),
                InstrumentSpecQuantity::new(OrderQuantityUnits::Contract, dec!(0.01), dec!(0)),
                InstrumentSpecNotional::new(dec!(0)),
            ))
        );

        let lot_minimum_only = OrderRules::new(
            ValueRule::default(),
            ValueRule::new(dec!(0.001), dec!(0), dec!(0)),
            ValueRule::default(),
            ValueRule::default(),
        );
        let min = |rules: OrderRules| {
            rules
                .instrument_spec(OrderQuantityUnits::<()>::Quote)
                .map(|spec| spec.quantity.min)
        };
        assert_eq!(min(lot_minimum_only), Ok(dec!(0.001)));
        assert_eq!(min(OrderRules::default()), Ok(dec!(0)));
    }

    #[test]
    fn a_spec_whose_shared_quantity_grid_a_decimal_cannot_hold_is_refused() {
        let a = Decimal::from_i128_with_scale(7_922_816_251_426_433_759_354_395_033, 27);
        let b = Decimal::from_i128_with_scale(7_922_816_251_426_433_759_354_395_031, 27);
        assert_eq!(
            rules_with_steps(a, b).instrument_spec(OrderQuantityUnits::<()>::Contract),
            Err(InstrumentSpecError::QuantityGridOverflow {
                quantity: a,
                market_quantity: b,
            })
        );
    }

    /// The spec's step is the one an instrument rounds positions to, however the instrument
    /// spells its base.
    #[test]
    fn a_spec_gives_a_spot_instrument_its_quantity_step() {
        use rustrade_instrument::{
            Underlying, asset::name::AssetNameExchange, exchange::ExchangeId,
            instrument::Instrument,
        };

        let instrument = Instrument::spot(
            ExchangeId::BinanceSpot,
            "binance_spot-btc_usdt",
            "BTCUSDT",
            Underlying::<AssetNameExchange>::new("BTC", "USDT"),
            Some(spec_with_steps(dec!(0.05), dec!(0.02))),
        );
        assert_eq!(instrument.quantity_step(), Some(dec!(0.1)));
    }

    /// The rules check an order against their own reference band, and a price within it passes.
    #[test]
    fn the_rules_check_an_order_against_their_reference_band() {
        let banded = rules().with_reference_band(ReferenceBand::new(
            SideMultipliers::new(
                Multipliers::new(Some(dec!(0.8)), Some(dec!(1.2))),
                Multipliers::default(),
            ),
            SideMultipliers::default(),
        ));
        let check = |price| {
            banded.check_reference_band::<(), ()>(
                Side::Buy,
                OrderKind::Limit,
                Some(price),
                dec!(100),
            )
        };

        assert_eq!(check(dec!(100)), Ok(()));
        assert_eq!(
            check(dec!(79)),
            Err(OrderError::Rejected(
                crate::error::ApiError::OutsidePriceBand(BoundsViolation::new(
                    OrderField::Price,
                    Bound::Min,
                    dec!(80.0),
                    dec!(79)
                ))
            ))
        );
        // Rules with no reference band take the same order.
        assert_eq!(
            rules().check_reference_band::<(), ()>(
                Side::Buy,
                OrderKind::Limit,
                Some(dec!(79)),
                dec!(100)
            ),
            Ok(())
        );
    }
}
