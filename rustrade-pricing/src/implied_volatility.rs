//! Implied volatility: the volatility at which a model reproduces an option's price.

use crate::black_scholes::{bisect_volatility, discounted_forward, european_price};
use crate::inputs::{OptionInputs, PricingError, price_ceiling};
use crate::model::OptionModel;
use rustrade_instrument::instrument::kind::option::{OptionExercise, OptionKind};

/// Settings for [`implied_volatility`] and [`implied_volatility_seeded`].
///
/// The defaults search volatilities from 1e-7 to 4.0 (400%) and stop once the price is reproduced
/// within 1e-8 of `max(1, price)`, or the volatility is pinned within 1e-8. A seeded solve first
/// brackets 5% either side of its guess.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct ImpliedVolatilityConfig {
    /// Lowest volatility searched. Must be finite and positive.
    pub min_volatility: f64,
    /// Highest volatility searched. Must be finite and above `min_volatility`.
    pub max_volatility: f64,
    /// The solve stops once the volatility is known within this. Must be finite and positive.
    pub volatility_tolerance: f64,
    /// The solve stops once the model price is within this of the target, relative to
    /// `max(1, price)`. Also the slack the bound checks allow. Must be finite and positive.
    pub price_tolerance: f64,
    /// Most root-finding iterations before giving up with [`ImpliedVolatilityError::NoConvergence`].
    /// Each iteration prices the option once. Must be at least 1. Only Brent's iterations count:
    /// a solve's bound checks and bracketing prices are not counted (a search below volatilities
    /// the model refuses ends once its gap closes to `volatility_tolerance`). Should a seeded
    /// solve's search not converge, the unseeded solve that follows has its own limit.
    pub max_iterations: usize,
    /// How far either side of its guess [`implied_volatility_seeded`] first brackets, relative to
    /// the guess: from `guess / (1 + seed_half_width)` to `guess * (1 + seed_half_width)`. Must be
    /// finite, and large enough that `1 + seed_half_width > 1` (more than 2^-53, about 1.11e-16); a width
    /// near that limit takes some fifty model prices to move the bracket usefully. Unused by
    /// [`implied_volatility`], which still refuses settings where it is invalid.
    pub seed_half_width: f64,
}

impl Default for ImpliedVolatilityConfig {
    fn default() -> Self {
        Self {
            min_volatility: 1e-7,
            max_volatility: 4.0,
            volatility_tolerance: 1e-8,
            price_tolerance: 1e-8,
            max_iterations: 100,
            seed_half_width: 0.05,
        }
    }
}

impl ImpliedVolatilityConfig {
    /// Sets the lowest volatility searched.
    pub fn with_min_volatility(mut self, min_volatility: f64) -> Self {
        self.min_volatility = min_volatility;
        self
    }

    /// Sets the highest volatility searched.
    pub fn with_max_volatility(mut self, max_volatility: f64) -> Self {
        self.max_volatility = max_volatility;
        self
    }

    /// Sets the volatility tolerance.
    pub fn with_volatility_tolerance(mut self, volatility_tolerance: f64) -> Self {
        self.volatility_tolerance = volatility_tolerance;
        self
    }

    /// Sets the price tolerance, relative to `max(1, price)`.
    pub fn with_price_tolerance(mut self, price_tolerance: f64) -> Self {
        self.price_tolerance = price_tolerance;
        self
    }

    /// Sets the most root-finding iterations.
    pub fn with_max_iterations(mut self, max_iterations: usize) -> Self {
        self.max_iterations = max_iterations;
        self
    }

    /// Sets how far either side of its guess a seeded solve first brackets, relative to the guess.
    pub fn with_seed_half_width(mut self, seed_half_width: f64) -> Self {
        self.seed_half_width = seed_half_width;
        self
    }

    fn validate(&self) -> Result<(), ImpliedVolatilityError> {
        let invalid = |reason| Err(ImpliedVolatilityError::InvalidConfig { reason });
        if !(self.min_volatility.is_finite() && self.min_volatility > 0.0) {
            return invalid("min_volatility must be finite and positive");
        }
        if !(self.max_volatility.is_finite() && self.max_volatility > self.min_volatility) {
            return invalid("max_volatility must be finite and above min_volatility");
        }
        if !(self.volatility_tolerance.is_finite() && self.volatility_tolerance > 0.0) {
            return invalid("volatility_tolerance must be finite and positive");
        }
        if !(self.price_tolerance.is_finite() && self.price_tolerance > 0.0) {
            return invalid("price_tolerance must be finite and positive");
        }
        if self.max_iterations == 0 {
            return invalid("max_iterations must be at least 1");
        }
        // At or below 2^-53, `1 + seed_half_width` rounds to 1 and the bracket never moves.
        if !(self.seed_half_width.is_finite() && 1.0 + self.seed_half_width > 1.0) {
            return invalid("seed_half_width must be finite and make 1 + seed_half_width exceed 1");
        }
        Ok(())
    }
}

/// Why no implied volatility was found for a price.
///
/// Each case says what is wrong with the price relative to the model, so a caller can tell a bad
/// quote from a model limit. Prices are in the option's currency.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ImpliedVolatilityError {
    /// The model could not price the option (invalid inputs, expired, unsupported exercise).
    #[error(transparent)]
    Pricing(#[from] PricingError),
    /// The price is negative or not finite.
    #[error("option price must be finite and not negative, got {price}")]
    InvalidPrice {
        /// The price given.
        price: f64,
    },
    /// The guess given to [`implied_volatility_seeded`] is not finite and positive.
    #[error("implied volatility guess must be finite and positive, got {guess}")]
    InvalidGuess {
        /// The guess given.
        guess: f64,
    },
    /// The settings are invalid.
    #[error("invalid implied volatility settings: {reason}")]
    InvalidConfig {
        /// What is wrong.
        reason: &'static str,
    },
    /// The price is below the option's no-arbitrage floor, which usually means a stale or bad
    /// quote. For an American option the floor is its exercise value (`spot - strike` for a call,
    /// `strike - spot` for a put). For a European option, which cannot be exercised now, it is the
    /// discounted forward intrinsic value: the same difference with the spot replaced by the
    /// present value of the stock delivered at expiry (net of the yield and of the dividends paid
    /// before expiry), and the strike discounted to today.
    #[error("price {price} is below the no-arbitrage floor {intrinsic}")]
    BelowIntrinsic {
        /// The price given.
        price: f64,
        /// The option's no-arbitrage floor.
        intrinsic: f64,
    },
    /// The price is at or below the option's floor: the model's price at the lowest volatility
    /// searched, which is at least the no-arbitrage floor of
    /// [`BelowIntrinsic`](Self::BelowIntrinsic) (and above it when holding beats exercising, for
    /// example an American call when rates are positive). No volatility is determined: either
    /// none reproduces the price, or every volatility up to some level does, as for a deep
    /// in-the-money American put that should be exercised now, or any option deep enough in the
    /// money that its price does not move with volatility. Where vega is that small, a model's
    /// discretisation error can put even a price it produced itself at or below the floor (see
    /// [`FiniteDifferenceModel`](crate::FiniteDifferenceModel)'s accuracy): such a price carries no
    /// usable volatility either.
    #[error("price {price} is at the option's floor {floor}: volatility is undetermined")]
    AtIntrinsic {
        /// The price given.
        price: f64,
        /// The model's price at the lowest volatility searched.
        floor: f64,
    },
    /// The price is above what any volatility searched can give: above the spot for a call, the
    /// strike for an American put (its discounted strike for a European put), or the model's price
    /// at the highest volatility searched.
    #[error("price {price} is above the upper bound {bound}")]
    AboveUpperBound {
        /// The price given.
        price: f64,
        /// The bound it exceeds.
        bound: f64,
    },
    /// The solve did not settle within the iteration limit, or settled on a volatility where the
    /// model's price jumps rather than crosses the target.
    #[error(
        "no convergence after {iterations} iterations: volatility {volatility}, price residual {residual}"
    )]
    NoConvergence {
        /// Iterations run.
        iterations: usize,
        /// The best volatility found.
        volatility: f64,
        /// The model price at that volatility minus the target.
        residual: f64,
    },
}

/// The volatility at which `model` prices the option at `price`.
///
/// `price` is one number, for example a quote's mid; [`mid_price`](crate::mid_price) turns a bid
/// and ask into one, refusing a quote that has none.
///
/// # Method
/// 1. The inputs, the settings and the price are checked.
/// 2. The price is checked against the option's bounds before any search: below its no-arbitrage
///    floor gives [`BelowIntrinsic`](ImpliedVolatilityError::BelowIntrinsic); at or below the
///    model's price at the lowest volatility gives
///    [`AtIntrinsic`](ImpliedVolatilityError::AtIntrinsic); at or above the most the option can
///    be worth, or above the model's price at the highest volatility, gives
///    [`AboveUpperBound`](ImpliedVolatilityError::AboveUpperBound). The most it can be worth is
///    what it can pay, discounted: `K·e^{-rT}` for a put and `S·e^{-qT}` for a call held to
///    expiry, and for an option that can be exercised early the larger of that and `K` or `S`,
///    so a negative rate or yield raises it.
/// 3. Brent's method searches the bracket. Its top is the European Black-Scholes implied volatility
///    of the price, with margin, when the model's price there is above the target (an American
///    option is worth at least its European counterpart, so that volatility is at or above the
///    answer); otherwise the highest volatility searched. Where the model refuses a volatility as
///    outside its range ([`OutsideModelRange`](PricingError::OutsideModelRange)), as a
///    finite-difference grid does a long-dated option at a high volatility, the top is sought
///    below it, between the highest volatility priced and the lowest refused. If the price lies
///    only where the model refuses, the search returns that refusal as
///    [`Pricing`](ImpliedVolatilityError::Pricing).
/// 4. The solve stops when the price is reproduced within `price_tolerance` (relative to
///    `max(1, price)`) or the bracket is narrower than `volatility_tolerance`. A result pinned by
///    the volatility tolerance is accepted if its price is within 1e-4 of `max(1, price)` of the
///    target, and otherwise refused with
///    [`NoConvergence`](ImpliedVolatilityError::NoConvergence): that happens only if the model's
///    price jumps.
///
/// The result is deterministic: the same model, inputs, price and settings give the same
/// volatility.
pub fn implied_volatility<M: OptionModel + ?Sized>(
    model: &M,
    inputs: &OptionInputs,
    price: f64,
    config: &ImpliedVolatilityConfig,
) -> Result<f64, ImpliedVolatilityError> {
    let tolerance = checked_tolerance(inputs, price, config)?;
    check_bounds(inputs, price, tolerance)?;
    solve_unseeded(model, inputs, price, config, tolerance)
}

/// The volatility at which `model` prices the option at `price`, searched for first around
/// `guess`: a neighbouring strike's implied volatility, say, or the previous snapshot's.
///
/// Answers as [`implied_volatility`] does, with the same errors, and costs fewer model prices when
/// the guess is close: two to bracket the answer, then Brent's method on that narrow bracket,
/// where the unseeded solve prices the floor and a bracket top before a wider search. Each model
/// price is a full solve for a grid model such as
/// [`FiniteDifferenceModel`](crate::FiniteDifferenceModel).
///
/// # Method
/// 1. The inputs, the settings, the price and the guess are checked, and the price against its
///    no-arbitrage bounds, as in [`implied_volatility`]. A guess outside the searched range is
///    taken as the nearer end of it.
/// 2. The model prices the option `seed_half_width` either side of the guess (see
///    [`ImpliedVolatilityConfig::seed_half_width`]). While both prices are on one side of the
///    target, the bracket moves that way, each step farther than the last, until it holds the
///    answer or reaches the end of the searched range. An end priced at the lowest volatility
///    that is still not below the target gives
///    [`AtIntrinsic`](ImpliedVolatilityError::AtIntrinsic), and one at the highest that is still
///    below it gives [`AboveUpperBound`](ImpliedVolatilityError::AboveUpperBound), as the
///    unseeded solve's bound checks would. A bracket that holds the answer proves both bound
///    checks, so neither is priced, as long as the model's price rises with volatility. Where the
///    bracket's lower end prices within 1e-4 of `max(1, price)` below the target, the price there
///    may be flat rather than rising (a grid model's discretisation can make it dip and rise deep
///    in the money), so the floor is priced and checked as in [`implied_volatility`], and a price
///    at it gives [`AtIntrinsic`](ImpliedVolatilityError::AtIntrinsic) rather than a volatility
///    the noise happens to fit. Should the model refuse a volatility the bracket reaches as
///    outside its range ([`OutsideModelRange`](PricingError::OutsideModelRange)), the unseeded
///    solve runs instead, which searches below such a volatility, and its answer or error is
///    returned.
/// 3. Brent's method searches the bracket, stopping as [`implied_volatility`] does. Should it not
///    converge, the unseeded solve runs instead, and its answer or error is returned.
///
/// # Results
/// The answer is the unseeded solve's to within the tolerances, not bit for bit: Brent takes a
/// different path from a different bracket. It is deterministic: the same model, inputs, price,
/// guess and settings give the same volatility. A caller who needs one answer whatever the guess,
/// a backtest and a live system that must agree exactly, say, should use [`implied_volatility`],
/// or seed both from the same guesses.
///
/// # Errors
/// As [`implied_volatility`], and [`InvalidGuess`](ImpliedVolatilityError::InvalidGuess) for a
/// guess that is not finite and positive. The guess is checked after the inputs, the settings and
/// the price, and before the price's bounds: an invalid guess and a price below the floor give
/// `InvalidGuess`.
///
/// # Example: a chain
/// Solve strikes outward from the money, seeding each from the last answer, so each guess is the
/// neighbouring strike's. Where a strike has no answer, keep the last guess for the next.
/// ```
/// use rustrade_pricing::{
///     implied_volatility, implied_volatility_seeded, FiniteDifferenceModel,
///     ImpliedVolatilityConfig, OptionInputs, OptionModel,
/// };
/// use rustrade_instrument::instrument::kind::option::{OptionExercise, OptionKind};
///
/// let model = FiniteDifferenceModel::default();
/// let config = ImpliedVolatilityConfig::default();
/// let put = |strike| {
///     OptionInputs::new(OptionKind::Put, OptionExercise::American, 100.0, strike, 0.5, 0.04)
/// };
/// // Quotes for strikes at and above the money, in that order.
/// let quotes: Vec<(f64, f64)> = [100.0, 105.0, 110.0]
///     .into_iter()
///     .map(|strike| (strike, model.price(&put(strike), 0.3).unwrap()))
///     .collect();
///
/// let mut guess = None;
/// for (strike, price) in quotes {
///     let solved = match guess {
///         Some(guess) => implied_volatility_seeded(&model, &put(strike), price, guess, &config),
///         None => implied_volatility(&model, &put(strike), price, &config),
///     };
///     if let Ok(volatility) = solved {
///         assert!((volatility - 0.3).abs() < 1e-6);
///         guess = Some(volatility);
///     }
/// }
/// ```
pub fn implied_volatility_seeded<M: OptionModel + ?Sized>(
    model: &M,
    inputs: &OptionInputs,
    price: f64,
    guess: f64,
    config: &ImpliedVolatilityConfig,
) -> Result<f64, ImpliedVolatilityError> {
    let tolerance = checked_tolerance(inputs, price, config)?;
    if !(guess.is_finite() && guess > 0.0) {
        return Err(ImpliedVolatilityError::InvalidGuess { guess });
    }
    check_bounds(inputs, price, tolerance)?;
    let ((low, low_price), (high, high_price)) =
        match seeded_bracket(model, inputs, price, guess, tolerance, config) {
            // A volatility the model refuses: the unseeded solve searches past it.
            Err(ImpliedVolatilityError::Pricing(PricingError::OutsideModelRange { .. })) => {
                return solve_unseeded(model, inputs, price, config, tolerance);
            }
            bracket => bracket?,
        };
    let min = config.min_volatility;

    // The lower end prices below the target. Well below it, the price is rising toward the
    // target there, and the floor is lower still. Within the jump tolerance, it may sit where the
    // price is flat and only noise crosses the target, so the bracket proves nothing about the
    // floor: check it as the unseeded solve does.
    let tolerances = tolerances(price, tolerance, config);
    if low > min && price - low_price < tolerances.jump {
        let floor = model.price(inputs, min)?;
        if price <= floor + tolerance {
            return Err(ImpliedVolatilityError::AtIntrinsic { price, floor });
        }
    }

    match brent(
        |volatility| {
            model
                .price(inputs, volatility)
                .map(|model_price| model_price - price)
        },
        (low, low_price - price),
        (high, high_price - price),
        tolerances,
        config.max_iterations,
    ) {
        Err(ImpliedVolatilityError::NoConvergence { .. }) => {
            solve_unseeded(model, inputs, price, config, tolerance)
        }
        solved => solved,
    }
}

/// A volatility and the model's price there.
type Priced = (f64, f64);

/// A seeded solve's bracket, `(low, its price)` and `(high, its price)`: widened from the guess
/// until the model prices `low` below the target beyond the tolerance and `high` not below it.
fn seeded_bracket<M: OptionModel + ?Sized>(
    model: &M,
    inputs: &OptionInputs,
    price: f64,
    guess: f64,
    tolerance: f64,
    config: &ImpliedVolatilityConfig,
) -> Result<(Priced, Priced), ImpliedVolatilityError> {
    let (min, max) = (config.min_volatility, config.max_volatility);
    let guess = guess.clamp(min, max);

    // Model prices proving the answer above `low` (one below the target beyond the tolerance, so
    // the price is above the floor too) and at or below `high` (one not below the target beyond
    // the tolerance, so the price is not above the ceiling either).
    let widen = 1.0 + config.seed_half_width;
    let mut ratio = widen * widen;
    let mut low = (guess / widen).max(min);
    let mut high = (guess * widen).min(max);
    let mut low_price = model.price(inputs, low)?;
    let mut high_price = model.price(inputs, high)?;
    loop {
        if low_price >= price - tolerance {
            // The answer is at or below `low`, which becomes the top. Once `low` is the lowest
            // volatility searched, there is nowhere lower to look: that is the floor.
            if low <= min {
                return Err(ImpliedVolatilityError::AtIntrinsic {
                    price,
                    floor: low_price,
                });
            }
            (high, high_price) = (low, low_price);
            low = (low / ratio).max(min);
            low_price = model.price(inputs, low)?;
        } else if high_price < price - tolerance {
            if high >= max {
                return Err(ImpliedVolatilityError::AboveUpperBound {
                    price,
                    bound: high_price,
                });
            }
            (low, low_price) = (high, high_price);
            high = (high * ratio).min(max);
            high_price = model.price(inputs, high)?;
        } else {
            break;
        }
        // Each step twice as far as the last, in the ratio of its ends.
        ratio *= ratio;
    }
    Ok(((low, low_price), (high, high_price)))
}

/// Checks the inputs, the settings and the price. Returns the absolute price tolerance.
fn checked_tolerance(
    inputs: &OptionInputs,
    price: f64,
    config: &ImpliedVolatilityConfig,
) -> Result<f64, ImpliedVolatilityError> {
    inputs.validate()?;
    config.validate()?;
    if !price.is_finite() || price < 0.0 {
        return Err(ImpliedVolatilityError::InvalidPrice { price });
    }
    Ok(config.price_tolerance * price.max(1.0))
}

/// Checks the price against the option's no-arbitrage bounds, which need no model price, allowing
/// `tolerance` below the floor.
fn check_bounds(
    inputs: &OptionInputs,
    price: f64,
    tolerance: f64,
) -> Result<(), ImpliedVolatilityError> {
    let intrinsic = lower_bound(inputs);
    if price < intrinsic - tolerance {
        return Err(ImpliedVolatilityError::BelowIntrinsic { price, intrinsic });
    }
    let bound = upper_bound(inputs);
    if price >= bound {
        return Err(ImpliedVolatilityError::AboveUpperBound { price, bound });
    }
    Ok(())
}

/// [`brent`]'s tolerances for `price`, given its absolute price tolerance.
fn tolerances(price: f64, tolerance: f64, config: &ImpliedVolatilityConfig) -> Tolerances {
    Tolerances {
        price: tolerance,
        jump: JUMP_TOLERANCE * price.max(1.0),
        volatility: config.volatility_tolerance,
    }
}

/// [`implied_volatility`] after [`checked_tolerance`] and [`check_bounds`]: the floor, the bracket
/// top, then Brent's method between them.
fn solve_unseeded<M: OptionModel + ?Sized>(
    model: &M,
    inputs: &OptionInputs,
    price: f64,
    config: &ImpliedVolatilityConfig,
    tolerance: f64,
) -> Result<f64, ImpliedVolatilityError> {
    let low = config.min_volatility;
    let floor = model.price(inputs, low)?;
    if price <= floor + tolerance {
        return Err(ImpliedVolatilityError::AtIntrinsic { price, floor });
    }

    let (high, high_price) = bracket_top(model, inputs, price, tolerance, (low, floor), config)?;
    if high_price < price - tolerance {
        return Err(ImpliedVolatilityError::AboveUpperBound {
            price,
            bound: high_price,
        });
    }

    brent(
        |volatility| {
            model
                .price(inputs, volatility)
                .map(|model_price| model_price - price)
        },
        (low, floor - price),
        (high, high_price - price),
        tolerances(price, tolerance, config),
        config.max_iterations,
    )
}

/// No-arbitrage floor on the price: the exercise value for an American option, the discounted
/// forward intrinsic value for a European one.
fn lower_bound(inputs: &OptionInputs) -> f64 {
    if inputs.exercise != OptionExercise::European {
        return inputs.intrinsic_value();
    }
    let forward = stock_forward(inputs);
    let strike = inputs.strike * libm::exp(-inputs.rate * inputs.time_to_expiry);
    match inputs.kind {
        OptionKind::Call => (forward - strike).max(0.0),
        OptionKind::Put => (strike - forward).max(0.0),
    }
}

/// The present value of the stock delivered at expiry, net of the yield and of the dividends paid
/// before expiry.
fn stock_forward(inputs: &OptionInputs) -> f64 {
    discounted_forward(
        inputs.spot,
        inputs.time_to_expiry,
        inputs.rate,
        inputs.dividend_yield,
        inputs
            .dividends_before_expiry()
            .iter()
            .map(|dividend| (dividend.time, dividend.amount)),
    )
}

/// No-arbitrage ceiling on the price: [`price_ceiling`], the bound the finite-difference model
/// checks its own prices against.
fn upper_bound(inputs: &OptionInputs) -> f64 {
    price_ceiling(
        inputs.kind,
        inputs.exercise != OptionExercise::European,
        inputs.spot,
        inputs.strike,
        inputs.time_to_expiry,
        inputs.rate,
        inputs.dividend_yield,
    )
}

/// Margin over the European implied volatility for the bracket's top: the American model differs
/// from the European formula by its early-exercise premium (which only lowers the answer), by its
/// discretisation, and by the dividends being taken out of the spot for the European estimate.
const EUROPEAN_HINT_SCALE: f64 = 1.25;
const EUROPEAN_HINT_MARGIN: f64 = 0.05;

/// The top of the search bracket and the model's price there.
///
/// The top is the widened European estimate when the model prices it at or above the target, and
/// otherwise the highest volatility searched, whatever its price: the caller refuses a target
/// that price does not reach. `below` is a volatility the model prices below the target, with
/// that price.
///
/// A model may refuse a volatility as outside its range
/// ([`OutsideModelRange`](PricingError::OutsideModelRange)): a finite-difference grid at a high
/// volatility over a long life, say. The top is then sought between the highest volatility priced
/// below the target and the lowest refused, by halving the gap, until a volatility prices at or
/// above the target. Should the gap close to `volatility_tolerance` first, the highest price below
/// is the top if it is within `tolerance` of the target, and otherwise the refusal is returned:
/// the answer, if any, lies where the model refuses to price.
fn bracket_top<M: OptionModel + ?Sized>(
    model: &M,
    inputs: &OptionInputs,
    price: f64,
    tolerance: f64,
    mut below: Priced,
    config: &ImpliedVolatilityConfig,
) -> Result<Priced, ImpliedVolatilityError> {
    let max = config.max_volatility;
    let mut candidate = european_hint(inputs, price, config)
        .map(|hint| (hint * EUROPEAN_HINT_SCALE + EUROPEAN_HINT_MARGIN).min(max))
        .unwrap_or(max);
    let mut refused: Option<(f64, PricingError)> = None;
    loop {
        match model.price(inputs, candidate) {
            Ok(candidate_price) if candidate_price >= price || candidate >= max => {
                return Ok((candidate, candidate_price));
            }
            Ok(candidate_price) => below = (candidate, candidate_price),
            Err(error @ PricingError::OutsideModelRange { .. }) => {
                refused = Some((candidate, error));
            }
            Err(error) => return Err(error.into()),
        }
        let Some((refused_at, error)) = &refused else {
            candidate = max;
            continue;
        };
        let middle = 0.5 * (below.0 + refused_at);
        if refused_at - below.0 <= config.volatility_tolerance
            || middle <= below.0
            || middle >= *refused_at
        {
            return if below.1 >= price - tolerance {
                Ok(below)
            } else {
                Err(error.clone().into())
            };
        }
        candidate = middle;
    }
}

/// The European Black-Scholes implied volatility of `price`, with the dividends taken out of the
/// spot, if one exists in the searched range.
///
/// The spot given to the formula is the stock's discounted forward grown back by the yield, so the
/// formula's own yield discount recovers that forward exactly.
fn european_hint(
    inputs: &OptionInputs,
    price: f64,
    config: &ImpliedVolatilityConfig,
) -> Option<f64> {
    let spot = stock_forward(inputs) * libm::exp(inputs.dividend_yield * inputs.time_to_expiry);
    if spot <= 0.0 {
        return None;
    }
    let price_at = |volatility| {
        european_price(
            inputs.kind,
            spot,
            inputs.strike,
            inputs.time_to_expiry,
            inputs.rate,
            inputs.dividend_yield,
            volatility,
        )
    };
    bisect_volatility(
        price_at,
        price,
        config.min_volatility,
        config.max_volatility,
    )
}

/// How far from the target, relative to `max(1, price)`, a result pinned by the volatility
/// tolerance may still price before it counts as a jump rather than a root.
const JUMP_TOLERANCE: f64 = 1e-4;

/// Absolute tolerances for [`brent`].
#[derive(Debug, Clone, Copy)]
struct Tolerances {
    /// Stop once `|f|` is within this.
    price: f64,
    /// A result pinned by the volatility tolerance is refused when `|f|` is beyond this.
    jump: f64,
    /// Stop once the bracket is narrower than this.
    volatility: f64,
}

/// Brent's method for the root of `f` between `a` and `b`, given `f` at both with opposite signs
/// (or zero).
fn brent<F>(
    mut f: F,
    (mut a, mut fa): (f64, f64),
    (mut b, mut fb): (f64, f64),
    tolerances: Tolerances,
    max_iterations: usize,
) -> Result<f64, ImpliedVolatilityError>
where
    F: FnMut(f64) -> Result<f64, PricingError>,
{
    let tolerance = tolerances.price;
    let step = 0.5 * tolerances.volatility;
    if fa.abs() <= tolerance {
        return Ok(a);
    }
    if fb.abs() <= tolerance {
        return Ok(b);
    }
    // `c` is the previous iterate and the other end of the bracket [b, c].
    let (mut c, mut fc) = (a, fa);
    let mut d = b - a;
    let mut e = d;
    for iteration in 1..=max_iterations {
        if (fb > 0.0) == (fc > 0.0) {
            c = a;
            fc = fa;
            d = b - a;
            e = d;
        }
        if fc.abs() < fb.abs() {
            a = b;
            b = c;
            c = a;
            fa = fb;
            fb = fc;
            fc = fa;
        }
        let half_width = 0.5 * (c - b);
        if half_width.abs() <= step {
            return if fb.abs() <= tolerances.jump {
                Ok(b)
            } else {
                Err(ImpliedVolatilityError::NoConvergence {
                    iterations: iteration,
                    volatility: b,
                    residual: fb,
                })
            };
        }
        if e.abs() >= step && fa.abs() > fb.abs() {
            // Try inverse quadratic interpolation (secant when only two points are distinct).
            let s = fb / fa;
            let (mut p, mut q) = if a == c {
                (2.0 * half_width * s, 1.0 - s)
            } else {
                let q = fa / fc;
                let r = fb / fc;
                (
                    s * (2.0 * half_width * q * (q - r) - (b - a) * (r - 1.0)),
                    (q - 1.0) * (r - 1.0) * (s - 1.0),
                )
            };
            if p > 0.0 {
                q = -q;
            } else {
                p = -p;
            }
            let bounded = 3.0 * half_width * q - (step * q).abs();
            if 2.0 * p < bounded.min((e * q).abs()) {
                e = d;
                d = p / q;
            } else {
                d = half_width;
                e = d;
            }
        } else {
            d = half_width;
            e = d;
        }
        a = b;
        fa = fb;
        b += if d.abs() > step {
            d
        } else {
            step.copysign(half_width)
        };
        fb = f(b)?;
        if fb.abs() <= tolerance {
            return Ok(b);
        }
    }
    Err(ImpliedVolatilityError::NoConvergence {
        iterations: max_iterations,
        volatility: b,
        residual: fb,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    const TIGHT: Tolerances = Tolerances {
        price: 1e-14,
        jump: 1e-10,
        volatility: 1e-14,
    };

    fn quadratic_root(target: f64, max_iterations: usize) -> Result<f64, ImpliedVolatilityError> {
        let f = |x: f64| Ok(x * x - target);
        brent(
            f,
            (0.0, -target),
            (4.0, 16.0 - target),
            TIGHT,
            max_iterations,
        )
    }

    #[test]
    fn brent_finds_a_smooth_root() {
        let root = quadratic_root(2.0, 100).unwrap();
        assert!((root - 2f64.sqrt()).abs() < 1e-12, "{root}");
    }

    #[test]
    fn brent_accepts_an_end_that_already_fits() {
        assert_eq!(quadratic_root(0.0, 100), Ok(0.0));
        assert_eq!(quadratic_root(16.0, 100), Ok(4.0));
    }

    #[test]
    fn brent_gives_up_after_the_iteration_limit() {
        assert!(matches!(
            quadratic_root(2.0, 2),
            Err(ImpliedVolatilityError::NoConvergence { iterations: 2, .. })
        ));
    }

    #[test]
    fn brent_converges_superlinearly() {
        // Bisection needs about 48 halvings to pin a root in [0, 4] within 1e-14. Interpolation
        // needs a handful of evaluations on a smooth function, and its safeguards keep a flat or
        // steep one from doing worse than bisection. These counts pin that behaviour.
        // A function, its bracket, and the evaluations Brent takes.
        type Case = (fn(f64) -> f64, (f64, f64), usize);
        let cases: [Case; 8] = [
            (|x| x * x - 2.0, (0.0, 4.0), 9),
            (|x| x.exp() - 3.0, (0.0, 4.0), 9),
            (
                |x| (x - 1.0).powi(3) + 0.5 * (x - 1.0) - 0.3,
                (0.0, 4.0),
                11,
            ),
            (|x| (5.0 * (x - 1.3)).atan(), (0.0, 4.0), 8),
            (|x| x * x * x - 2.0 * x - 5.0, (2.0, 3.0), 5),
            // Flat around its root.
            (|x| (x - 1.0).powi(5), (0.0, 4.0), 25),
            // Steep: interpolation overshoots without the safeguards.
            (|x| (10.0 * x).exp() - 2.0, (0.0, 4.0), 8),
            (|x| (100.0 * (x - 1.7)).tanh(), (0.0, 4.0), 12),
        ];
        for (index, (g, (low, high), expected)) in cases.into_iter().enumerate() {
            let mut evaluations = 0;
            let f = |x: f64| {
                evaluations += 1;
                Ok(g(x))
            };
            let root = brent(f, (low, g(low)), (high, g(high)), TIGHT, 100).unwrap();
            assert!(g(root).abs() <= 1e-13, "case {index}: {root}");
            assert_eq!(evaluations, expected, "case {index}");
        }
    }

    #[test]
    fn brent_refuses_a_jump() {
        // A step function crosses zero without a root: the bracket shrinks onto the step.
        let f = |x: f64| Ok(if x < 1.0 { -1.0 } else { 1.0 });
        let tolerances = Tolerances {
            price: 1e-8,
            jump: 1e-4,
            volatility: 1e-8,
        };
        let result = brent(f, (0.0, -1.0), (4.0, 1.0), tolerances, 100);
        match result {
            Err(ImpliedVolatilityError::NoConvergence { volatility, .. }) => {
                assert!((volatility - 1.0).abs() < 1e-7, "{volatility}")
            }
            other => panic!("expected NoConvergence, got {other:?}"),
        }
    }

    #[test]
    fn config_setters_set_only_their_field() {
        let base = ImpliedVolatilityConfig::default();
        let cases = [
            (
                base.with_min_volatility(0.01),
                ImpliedVolatilityConfig {
                    min_volatility: 0.01,
                    ..base
                },
            ),
            (
                base.with_max_volatility(2.5),
                ImpliedVolatilityConfig {
                    max_volatility: 2.5,
                    ..base
                },
            ),
            (
                base.with_volatility_tolerance(1e-6),
                ImpliedVolatilityConfig {
                    volatility_tolerance: 1e-6,
                    ..base
                },
            ),
            (
                base.with_price_tolerance(1e-5),
                ImpliedVolatilityConfig {
                    price_tolerance: 1e-5,
                    ..base
                },
            ),
            (
                base.with_max_iterations(7),
                ImpliedVolatilityConfig {
                    max_iterations: 7,
                    ..base
                },
            ),
            (
                base.with_seed_half_width(0.25),
                ImpliedVolatilityConfig {
                    seed_half_width: 0.25,
                    ..base
                },
            ),
        ];
        for (set, expected) in cases {
            assert_eq!(set, expected);
            assert_ne!(set, base);
        }
    }

    #[test]
    fn config_validation_names_each_problem() {
        let base = ImpliedVolatilityConfig::default();
        assert_eq!(base.validate(), Ok(()));
        let cases = [
            ImpliedVolatilityConfig {
                seed_half_width: 1e-17,
                ..base
            },
            ImpliedVolatilityConfig {
                min_volatility: 0.0,
                ..base
            },
            ImpliedVolatilityConfig {
                max_volatility: base.min_volatility,
                ..base
            },
            ImpliedVolatilityConfig {
                max_volatility: f64::INFINITY,
                ..base
            },
            ImpliedVolatilityConfig {
                volatility_tolerance: 0.0,
                ..base
            },
            ImpliedVolatilityConfig {
                price_tolerance: f64::NAN,
                ..base
            },
            ImpliedVolatilityConfig {
                price_tolerance: f64::INFINITY,
                ..base
            },
            ImpliedVolatilityConfig {
                price_tolerance: 0.0,
                ..base
            },
            ImpliedVolatilityConfig {
                max_iterations: 0,
                ..base
            },
            ImpliedVolatilityConfig {
                seed_half_width: 0.0,
                ..base
            },
            ImpliedVolatilityConfig {
                seed_half_width: -0.1,
                ..base
            },
            ImpliedVolatilityConfig {
                seed_half_width: f64::NAN,
                ..base
            },
            ImpliedVolatilityConfig {
                seed_half_width: f64::INFINITY,
                ..base
            },
        ];
        for case in cases {
            assert!(
                matches!(
                    case.validate(),
                    Err(ImpliedVolatilityError::InvalidConfig { .. })
                ),
                "{case:?}"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod model_tests {
    use super::*;
    use crate::finite_difference::FiniteDifferenceModel;
    use crate::inputs::{CashDividend, ModelRangeReason};
    use crate::model::Valuation;
    use OptionExercise::{American, European};
    use OptionKind::{Call, Put};
    use std::cell::RefCell;

    fn solve(inputs: &OptionInputs, price: f64) -> Result<f64, ImpliedVolatilityError> {
        implied_volatility(
            &FiniteDifferenceModel::default(),
            inputs,
            price,
            &ImpliedVolatilityConfig::default(),
        )
    }

    #[test]
    fn round_trips_across_options_and_volatilities() {
        let model = FiniteDifferenceModel::default();
        let dividends = vec![CashDividend::new(0.1, 0.8), CashDividend::new(0.35, 0.8)];
        for kind in [Call, Put] {
            for exercise in [American, European] {
                for strike in [80.0, 100.0, 115.0] {
                    for volatility in [0.05, 0.25, 0.8, 2.0] {
                        let inputs = OptionInputs::new(kind, exercise, 100.0, strike, 0.5, 0.04)
                            .with_dividends(dividends.clone());
                        let price = model.price(&inputs, volatility).unwrap();
                        let label = format!("{kind} {exercise} K{strike} vol {volatility}");
                        match solve(&inputs, price) {
                            Ok(solved) => {
                                // The solve stops once the price is within its tolerance or the
                                // volatility within 1e-8, so the volatility is found within the
                                // larger of 1e-8 and the price tolerance over vega. Deep in the
                                // money at low volatility vega vanishes: any volatility that
                                // reproduces the price fits.
                                let tolerance = 1e-8 * price.max(1.0);
                                let vega = model.vega(&inputs, volatility).unwrap();
                                if vega > 1e-3 {
                                    let allowed = 2.0 * tolerance / vega + 1e-8;
                                    assert!(
                                        (solved - volatility).abs() <= allowed,
                                        "{label}: {solved}"
                                    );
                                } else {
                                    let repriced = model.price(&inputs, solved).unwrap();
                                    assert!((repriced - price).abs() <= tolerance, "{label}");
                                }
                            }
                            // Deep in the money at low volatility the price sits on its floor,
                            // where no single volatility fits.
                            Err(ImpliedVolatilityError::AtIntrinsic { .. }) => {
                                assert!(model.vega(&inputs, volatility).unwrap() < 1e-3, "{label}")
                            }
                            Err(other) => panic!("{label}: {other:?}"),
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn refuses_a_price_below_the_exercise_value() {
        let inputs = OptionInputs::new(Put, American, 90.0, 100.0, 0.5, 0.04);
        assert_eq!(
            solve(&inputs, 9.5),
            Err(ImpliedVolatilityError::BelowIntrinsic {
                price: 9.5,
                intrinsic: 10.0
            })
        );
    }

    #[test]
    fn a_european_floor_is_its_discounted_forward_intrinsic_value() {
        // Below spot - strike is no arbitrage for a European call on a dividend payer; below the
        // discounted forward intrinsic value is.
        let inputs = OptionInputs::new(Call, European, 100.0, 80.0, 0.5, 0.04)
            .with_dividends(vec![CashDividend::new(0.25, 2.0)]);
        let floor = 100.0 - 2.0 * (-0.04f64 * 0.25).exp() - 80.0 * (-0.04f64 * 0.5).exp();
        assert!((lower_bound(&inputs) - floor).abs() < 1e-12);
        assert!(floor < 20.0);
        match solve(&inputs, floor - 0.01) {
            Err(ImpliedVolatilityError::BelowIntrinsic { intrinsic, .. }) => {
                assert!((intrinsic - floor).abs() < 1e-12)
            }
            other => panic!("expected BelowIntrinsic, got {other:?}"),
        }
        let put = OptionInputs {
            kind: Put,
            ..inputs
        };
        assert_eq!(lower_bound(&put), 0.0);
    }

    #[test]
    fn a_european_floor_counts_the_yield_lost_on_its_dividends() {
        // A dividend paid at t leaves the stock with that amount less, which would have earned the
        // stock's growth r - q until expiry: its present value is D·exp(-r·t - q·(T - t)).
        let (s, k, t, r, q) = (100.0, 110.0, 0.75, 0.05, 0.03);
        let (paid_at, amount) = (0.25, 2.0);
        let put = OptionInputs::new(Put, European, s, k, t, r)
            .with_dividend_yield(q)
            .with_dividends(vec![CashDividend::new(paid_at, amount)]);
        let forward = s * (-q * t).exp() - amount * (-r * paid_at - q * (t - paid_at)).exp();
        let floor = k * (-r * t).exp() - forward;
        assert!((lower_bound(&put) - floor).abs() < 1e-12);
        // Just above the floor is a valid price, and solves.
        let price = floor + 0.01;
        assert!(solve(&put, price).is_ok());
        let call = OptionInputs {
            kind: Call,
            strike: 80.0,
            ..put
        };
        let call_floor = forward - 80.0 * (-r * t).exp();
        assert!((lower_bound(&call) - call_floor).abs() < 1e-12);
    }

    #[test]
    fn the_price_tolerance_is_relative_to_the_price() {
        // 1e-3 of a price near 50 is 0.05: a deep in-the-money put 0.01 above its exercise value
        // is at its floor.
        let inputs = OptionInputs::new(Put, American, 50.0, 100.0, 0.25, 0.05);
        let config = ImpliedVolatilityConfig {
            price_tolerance: 1e-3,
            ..ImpliedVolatilityConfig::default()
        };
        assert!(matches!(
            implied_volatility(&FiniteDifferenceModel::default(), &inputs, 50.01, &config),
            Err(ImpliedVolatilityError::AtIntrinsic { .. })
        ));
    }

    #[test]
    fn the_slack_below_the_exercise_value_is_inclusive() {
        // A put 0.75 in the money, priced exactly the tolerance of 0.25 below that: within the
        // slack, so the price is at the floor rather than below it.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.75, 0.5, 0.04);
        let config = ImpliedVolatilityConfig {
            price_tolerance: 0.25,
            ..ImpliedVolatilityConfig::default()
        };
        assert!(matches!(
            implied_volatility(&FiniteDifferenceModel::default(), &inputs, 0.5, &config),
            Err(ImpliedVolatilityError::AtIntrinsic { .. })
        ));
    }

    #[test]
    fn a_price_at_the_floor_has_no_volatility() {
        // A deep in-the-money American put priced at its exercise value.
        let deep = OptionInputs::new(Put, American, 50.0, 100.0, 0.25, 0.05);
        assert!(matches!(
            solve(&deep, 50.0),
            Err(ImpliedVolatilityError::AtIntrinsic { price: 50.0, .. })
        ));
        // A far out-of-the-money option priced at zero.
        let far = OptionInputs::new(Call, American, 100.0, 300.0, 0.1, 0.05);
        assert!(matches!(
            solve(&far, 0.0),
            Err(ImpliedVolatilityError::AtIntrinsic { price: 0.0, .. })
        ));
        // A call between its exercise value and its zero-volatility value, S - K·exp(-rT).
        let call = OptionInputs::new(Call, American, 100.0, 90.0, 1.0, 0.05);
        let floor = 100.0 - 90.0 * (-0.05f64).exp();
        match solve(&call, 11.0) {
            Err(ImpliedVolatilityError::AtIntrinsic { floor: found, .. }) => {
                assert!((found - floor).abs() < 1e-6, "{found} vs {floor}")
            }
            other => panic!("expected AtIntrinsic, got {other:?}"),
        }
    }

    #[test]
    fn refuses_a_price_above_the_bounds() {
        let call = OptionInputs::new(Call, American, 100.0, 100.0, 0.5, 0.04);
        assert_eq!(
            solve(&call, 100.0),
            Err(ImpliedVolatilityError::AboveUpperBound {
                price: 100.0,
                bound: 100.0
            })
        );
        let american_put = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        assert_eq!(
            solve(&american_put, 100.0),
            Err(ImpliedVolatilityError::AboveUpperBound {
                price: 100.0,
                bound: 100.0
            })
        );
        let european_put = OptionInputs {
            exercise: European,
            ..american_put
        };
        let discounted = 100.0 * (-0.04f64 * 0.5).exp();
        assert_eq!(
            solve(&european_put, 99.0),
            Err(ImpliedVolatilityError::AboveUpperBound {
                price: 99.0,
                bound: discounted
            })
        );
        // Below the spot but above what 400% volatility gives.
        let short = OptionInputs::new(Call, American, 100.0, 100.0, 0.01, 0.04);
        match solve(&short, 60.0) {
            Err(ImpliedVolatilityError::AboveUpperBound { bound, .. }) => {
                assert!(bound < 60.0, "{bound}")
            }
            other => panic!("expected AboveUpperBound, got {other:?}"),
        }
    }

    #[test]
    fn refuses_invalid_prices_inputs_and_settings() {
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        for price in [-0.1, f64::NAN, f64::INFINITY] {
            assert!(matches!(
                solve(&inputs, price),
                Err(ImpliedVolatilityError::InvalidPrice { .. })
            ));
        }
        let expired = OptionInputs {
            time_to_expiry: 0.0,
            ..inputs.clone()
        };
        assert!(matches!(
            solve(&expired, 1.0),
            Err(ImpliedVolatilityError::Pricing(
                PricingError::Expired { .. }
            ))
        ));
        let config = ImpliedVolatilityConfig {
            max_iterations: 0,
            ..ImpliedVolatilityConfig::default()
        };
        assert!(matches!(
            implied_volatility(&FiniteDifferenceModel::default(), &inputs, 5.0, &config),
            Err(ImpliedVolatilityError::InvalidConfig { .. })
        ));
    }

    #[test]
    fn iteration_limit_is_reported() {
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig {
            max_iterations: 1,
            ..ImpliedVolatilityConfig::default()
        };
        assert!(matches!(
            implied_volatility(&FiniteDifferenceModel::default(), &inputs, 6.0, &config),
            Err(ImpliedVolatilityError::NoConvergence { iterations: 1, .. })
        ));
    }

    /// A model whose price is `slope · volatility`, to drive the solver without a grid.
    struct Linear {
        slope: f64,
    }

    impl OptionModel for Linear {
        fn value(
            &self,
            _inputs: &OptionInputs,
            volatility: f64,
        ) -> Result<Valuation, PricingError> {
            Ok(Valuation {
                price: self.slope * volatility,
                delta: 0.0,
                gamma: 0.0,
                theta: 0.0,
            })
        }
    }

    #[test]
    fn works_with_any_model() {
        // An at-the-money put has no exercise value, so only the model's prices bound it.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let model = Linear { slope: 10.0 };
        let solved =
            implied_volatility(&model, &inputs, 3.0, &ImpliedVolatilityConfig::default()).unwrap();
        assert!((solved - 0.3).abs() < 1e-9, "{solved}");
    }

    #[test]
    fn falls_back_to_the_widest_bracket_when_the_european_hint_is_too_low() {
        // The European estimate of 2.0 at the money is about 0.29; a model this flat needs 0.6,
        // above the narrowed bracket's top, so the solver must widen to the configured maximum.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let model = Linear { slope: 10.0 / 3.0 };
        let solved =
            implied_volatility(&model, &inputs, 2.0, &ImpliedVolatilityConfig::default()).unwrap();
        assert!((solved - 0.6).abs() < 1e-9, "{solved}");
    }

    #[test]
    fn a_price_within_tolerance_of_the_range_top_solves_to_it() {
        // The model gives 3.0 at the top of the range, exactly the tolerance of 1.0 below the
        // price: the top fits.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let model = Linear { slope: 0.75 };
        let config = ImpliedVolatilityConfig {
            price_tolerance: 0.25,
            ..ImpliedVolatilityConfig::default()
        };
        assert_eq!(implied_volatility(&model, &inputs, 4.0, &config), Ok(4.0));
    }

    /// A model priced as [`Linear`] that refuses every volatility above `refuse_above`, as a
    /// finite-difference grid refuses a long-dated option at a high volatility.
    struct Refusing {
        slope: f64,
        refuse_above: f64,
    }

    impl OptionModel for Refusing {
        fn value(&self, inputs: &OptionInputs, volatility: f64) -> Result<Valuation, PricingError> {
            if volatility > self.refuse_above {
                return Err(PricingError::OutsideModelRange {
                    reason: ModelRangeReason::OutsideNoArbitrageBounds,
                });
            }
            Linear { slope: self.slope }.value(inputs, volatility)
        }
    }

    fn refused() -> ImpliedVolatilityError {
        ImpliedVolatilityError::Pricing(PricingError::OutsideModelRange {
            reason: ModelRangeReason::OutsideNoArbitrageBounds,
        })
    }

    #[test]
    fn the_search_steps_its_top_down_past_a_refused_volatility() {
        // The answer is 0.8. The European estimate's top prices below it, and the range's top of
        // 4.0 is refused, so the top is sought between the two.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        let model = Recording::new(Refusing {
            slope: 10.0,
            refuse_above: 1.0,
        });
        let solved = implied_volatility(&model, &inputs, 8.0, &config).unwrap();
        assert!((solved - 0.8).abs() < 1e-9, "{solved}");
        assert!(model.priced().contains(&config.max_volatility));
    }

    #[test]
    fn a_refused_european_estimate_is_searched_below_without_pricing_the_range_top() {
        // The model prices ten times the volatility, so the answer for 8.0 is 0.08, while the
        // European estimate's top is about 0.4, above the refusal at 0.2. The top is sought
        // between the floor and that estimate; the range's top is never priced.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        let hint = european_hint(&inputs, 8.0, &config).unwrap();
        assert!(
            hint * EUROPEAN_HINT_SCALE + EUROPEAN_HINT_MARGIN > 0.2,
            "{hint}"
        );
        let model = Recording::new(Refusing {
            slope: 100.0,
            refuse_above: 0.2,
        });
        let solved = implied_volatility(&model, &inputs, 8.0, &config).unwrap();
        assert!((solved - 0.08).abs() < 1e-9, "{solved}");
        assert!(!model.priced().contains(&config.max_volatility));
    }

    #[test]
    fn a_seeded_search_that_meets_a_refused_volatility_falls_back_to_the_unseeded_one() {
        // Widening up from 0.3 reaches 1.36, which the model refuses. The seeded search never
        // prices the range's floor; the unseeded one starts there.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        let model = Recording::new(Refusing {
            slope: 10.0,
            refuse_above: 1.0,
        });
        let solved = implied_volatility_seeded(&model, &inputs, 8.0, 0.3, &config).unwrap();
        assert!((solved - 0.8).abs() < 1e-9, "{solved}");
        assert!(model.priced().contains(&config.min_volatility));
    }

    #[test]
    fn a_price_only_a_refused_volatility_reaches_gives_the_refusal() {
        // Up to 0.5 the model prices at most 5.0 and above it refuses: a price of 8.0 lies where
        // it refuses to price.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        let model = Recording::new(Refusing {
            slope: 10.0,
            refuse_above: 0.5,
        });
        assert_eq!(
            implied_volatility(&model, &inputs, 8.0, &config),
            Err(refused())
        );
        // The search below the refusal ends once its gap of about 3.6 halves to within the
        // volatility tolerance of 1e-8, some 29 prices, not at the float spacing, some 50.
        let priced = model.priced().len();
        assert!(priced <= 35, "{priced} model prices");
        assert_eq!(
            implied_volatility_seeded(&model, &inputs, 8.0, 0.3, &config),
            Err(refused())
        );
    }

    #[test]
    fn a_volatility_tolerance_finer_than_the_float_spacing_still_ends_the_search_below_a_refusal() {
        // The gap between the highest volatility priced and the lowest refused can never close to
        // the smallest positive tolerance: the search ends once no float lies between them.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig {
            volatility_tolerance: f64::MIN_POSITIVE,
            ..ImpliedVolatilityConfig::default()
        };
        let model = Recording::new(Refusing {
            slope: 10.0,
            refuse_above: 0.5,
        });
        assert_eq!(
            implied_volatility(&model, &inputs, 8.0, &config),
            Err(refused())
        );
    }

    #[test]
    fn a_price_within_tolerance_of_the_highest_priced_volatility_solves_there() {
        // The model prices at most 5.0, at 0.5. A price of 5.000001 is within the tolerance of
        // 5e-6 of it, so the edge of what the model prices is the answer, not a refusal.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig {
            price_tolerance: 1e-6,
            ..ImpliedVolatilityConfig::default()
        };
        let model = Refusing {
            slope: 10.0,
            refuse_above: 0.5,
        };
        let solved = implied_volatility(&model, &inputs, 5.000001, &config).unwrap();
        assert!((solved - 0.5).abs() < 1e-7, "{solved}");
    }

    #[test]
    fn long_dated_calls_solve_back_on_the_default_model() {
        // The default model refuses these calls at the range's top of 4.0 (lives of more than
        // about ten years), so both searches must step below it.
        let model = FiniteDifferenceModel::default();
        let config = ImpliedVolatilityConfig::default();
        for (expiry, volatility) in [
            (15.0, 0.8),
            (15.0, 1.5),
            (20.0, 0.8),
            (20.0, 1.5),
            (30.0, 0.8),
            (30.0, 1.2),
        ] {
            let inputs = OptionInputs::new(Call, American, 100.0, 100.0, expiry, 0.04);
            assert!(model.price(&inputs, config.max_volatility).is_err());
            let price = model.price(&inputs, volatility).unwrap();
            let unseeded = implied_volatility(&model, &inputs, price, &config).unwrap();
            let seeded = implied_volatility_seeded(&model, &inputs, price, 0.3, &config).unwrap();
            for solved in [unseeded, seeded] {
                assert!(
                    (solved - volatility).abs() < 1e-6,
                    "T {expiry}, volatility {volatility}: {solved}"
                );
            }
        }
    }

    #[test]
    fn a_negative_rate_american_put_quoted_above_its_strike_solves() {
        // At a rate of -0.2 over two years, the strike paid at expiry is worth 100·e^0.4 ≈ 149
        // now, so a put on a stock at 30 is worth well above its strike of 100.
        let model = FiniteDifferenceModel::default();
        let inputs = OptionInputs::new(Put, American, 30.0, 100.0, 2.0, -0.2);
        let price = model.price(&inputs, 1.0).unwrap();
        assert!(price > 100.0, "{price}");
        let solved =
            implied_volatility(&model, &inputs, price, &ImpliedVolatilityConfig::default())
                .unwrap();
        assert!((solved - 1.0).abs() < 1e-6, "{solved}");
    }

    /// A model whose price rises with volatility and jumps by `2·jump` at 0.5.
    struct Stepped {
        jump: f64,
    }

    impl OptionModel for Stepped {
        fn value(
            &self,
            _inputs: &OptionInputs,
            volatility: f64,
        ) -> Result<Valuation, PricingError> {
            let side = if volatility < 0.5 { -1.0 } else { 1.0 };
            Ok(Valuation {
                price: 10.0 + 2.0 * (volatility - 0.5) + side * self.jump,
                delta: 0.0,
                gamma: 0.0,
                theta: 0.0,
            })
        }
    }

    #[test]
    fn the_jump_tolerance_is_relative_to_the_price() {
        // The solve ends pinned at the jump, missing a price of 10 by `jump`; it accepts a miss
        // within 1e-4 of the price (1e-3 here) and refuses a larger one.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        let small = implied_volatility(&Stepped { jump: 5e-4 }, &inputs, 10.0, &config).unwrap();
        assert!((small - 0.5).abs() < 1e-7, "{small}");
        assert!(matches!(
            implied_volatility(&Stepped { jump: 2e-3 }, &inputs, 10.0, &config),
            Err(ImpliedVolatilityError::NoConvergence { .. })
        ));
    }

    /// Wraps a model and records each volatility it prices.
    struct Recording<M> {
        inner: M,
        priced: RefCell<Vec<f64>>,
    }

    impl<M> Recording<M> {
        fn new(inner: M) -> Self {
            Self {
                inner,
                priced: RefCell::new(Vec::new()),
            }
        }

        fn priced(&self) -> Vec<f64> {
            self.priced.borrow().clone()
        }
    }

    /// More model prices than any solve takes: a search that runs past it has stopped ending, and
    /// is failed here before its record grows without bound.
    const RUNAWAY: usize = 1_000;

    impl<M: OptionModel> OptionModel for Recording<M> {
        fn value(&self, inputs: &OptionInputs, volatility: f64) -> Result<Valuation, PricingError> {
            let mut priced = self.priced.borrow_mut();
            assert!(
                priced.len() < RUNAWAY,
                "a runaway search: {RUNAWAY} model prices"
            );
            priced.push(volatility);
            drop(priced);
            self.inner.value(inputs, volatility)
        }
    }

    #[test]
    fn the_bracket_top_is_the_widened_european_estimate() {
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        let price = FiniteDifferenceModel::default()
            .price(&inputs, 0.3)
            .unwrap();
        let hint = european_hint(&inputs, price, &config).unwrap();
        let model = Recording::new(FiniteDifferenceModel::default());
        let (top, top_price) = bracket_top(
            &model,
            &inputs,
            price,
            1e-8,
            (config.min_volatility, 0.0),
            &config,
        )
        .unwrap();
        assert_eq!(top, hint * EUROPEAN_HINT_SCALE + EUROPEAN_HINT_MARGIN);
        assert!(top_price >= price);
        assert_eq!(model.priced(), vec![top]);
    }

    #[test]
    fn a_bracket_top_clamped_to_the_range_is_priced_once() {
        // The widened estimate is above the range's top, which then prices below the target:
        // the top is priced once, not once as the estimate and again as the fallback.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig {
            max_volatility: 0.12,
            ..ImpliedVolatilityConfig::default()
        };
        let price = 2.0;
        let hint = european_hint(&inputs, price, &config).unwrap();
        assert!(
            hint * EUROPEAN_HINT_SCALE + EUROPEAN_HINT_MARGIN >= 0.12,
            "{hint}"
        );
        let model = Recording::new(Linear { slope: 10.0 });
        let (top, top_price) = bracket_top(
            &model,
            &inputs,
            price,
            1e-8,
            (config.min_volatility, 0.0),
            &config,
        )
        .unwrap();
        assert_eq!((top, top_price), (0.12, 1.2));
        assert_eq!(model.priced(), vec![0.12]);
    }

    #[test]
    fn solves_in_few_model_evaluations() {
        // Each evaluation is a full grid solve; these counts pin the bracket and Brent's rate.
        let dividends = vec![CashDividend::new(0.1, 0.8), CashDividend::new(0.35, 0.8)];
        let cases = [
            (
                OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04),
                0.3,
                5,
            ),
            (
                OptionInputs::new(Call, American, 100.0, 115.0, 0.5, 0.04)
                    .with_dividends(dividends),
                0.25,
                8,
            ),
            (
                OptionInputs::new(Put, European, 100.0, 115.0, 0.5, 0.04),
                0.8,
                6,
            ),
        ];
        for (inputs, volatility, most) in cases {
            let price = FiniteDifferenceModel::default()
                .price(&inputs, volatility)
                .unwrap();
            let model = Recording::new(FiniteDifferenceModel::default());
            let solved =
                implied_volatility(&model, &inputs, price, &ImpliedVolatilityConfig::default())
                    .unwrap();
            assert!(
                (solved - volatility).abs() < 1e-6,
                "{solved} vs {volatility}"
            );
            let evaluations = model.priced().len();
            assert!(
                evaluations <= most,
                "{evaluations} evaluations, expected at most {most}"
            );
        }
    }

    fn solve_seeded(
        inputs: &OptionInputs,
        price: f64,
        guess: f64,
    ) -> Result<f64, ImpliedVolatilityError> {
        implied_volatility_seeded(
            &FiniteDifferenceModel::default(),
            inputs,
            price,
            guess,
            &ImpliedVolatilityConfig::default(),
        )
    }

    #[test]
    fn a_seeded_solve_agrees_with_the_unseeded_one_whatever_the_guess() {
        let model = FiniteDifferenceModel::default();
        let dividends = vec![CashDividend::new(0.1, 0.8), CashDividend::new(0.35, 0.8)];
        for kind in [Call, Put] {
            for exercise in [American, European] {
                for strike in [80.0, 100.0, 115.0] {
                    for volatility in [0.05, 0.25, 0.8] {
                        let inputs = OptionInputs::new(kind, exercise, 100.0, strike, 0.5, 0.04)
                            .with_dividends(dividends.clone());
                        let price = model.price(&inputs, volatility).unwrap();
                        let unseeded = solve(&inputs, price);
                        // Close (1.05 puts the bracket's lower end on the answer, 1.02 and 0.97
                        // put the answer inside it), far below, far above, and beyond the
                        // searched range.
                        for guess in [
                            volatility * 1.05,
                            volatility * 1.02,
                            volatility * 0.97,
                            volatility * 0.2,
                            volatility * 3.0,
                            10.0,
                        ] {
                            let label = format!(
                                "{kind} {exercise} K{strike} vol {volatility} guess {guess}"
                            );
                            match (solve_seeded(&inputs, price, guess), &unseeded) {
                                (Ok(seeded), Ok(unseeded)) => {
                                    // Both reproduce the price within its tolerance; where vega
                                    // is large enough to tell, they agree within the tolerance
                                    // over vega.
                                    let tolerance = 1e-8 * price.max(1.0);
                                    let repriced = model.price(&inputs, seeded).unwrap();
                                    let vega = model.vega(&inputs, volatility).unwrap();
                                    if vega > 1e-3 {
                                        let allowed = 4.0 * tolerance / vega + 2e-8;
                                        assert!(
                                            (seeded - unseeded).abs() <= allowed,
                                            "{label}: {seeded} vs {unseeded}"
                                        );
                                    } else {
                                        assert!(
                                            (repriced - price).abs() <= 2.0 * tolerance,
                                            "{label}"
                                        );
                                    }
                                }
                                (seeded, unseeded) => assert_eq!(&seeded, unseeded, "{label}"),
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_seeded_solve_is_deterministic() {
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let price = FiniteDifferenceModel::default()
            .price(&inputs, 0.3)
            .unwrap();
        let first = solve_seeded(&inputs, price, 0.32).unwrap();
        assert_eq!(solve_seeded(&inputs, price, 0.32).unwrap(), first);
    }

    #[test]
    fn a_close_guess_solves_in_fewer_model_prices_than_no_guess() {
        let dividends = vec![CashDividend::new(0.1, 0.8), CashDividend::new(0.35, 0.8)];
        let cases = [
            OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04),
            OptionInputs::new(Call, American, 100.0, 115.0, 0.5, 0.04).with_dividends(dividends),
            OptionInputs::new(Put, European, 100.0, 115.0, 0.5, 0.04),
        ];
        let config = ImpliedVolatilityConfig::default();
        for inputs in cases {
            let price = FiniteDifferenceModel::default()
                .price(&inputs, 0.3)
                .unwrap();
            let unseeded = Recording::new(FiniteDifferenceModel::default());
            implied_volatility(&unseeded, &inputs, price, &config).unwrap();
            let seeded = Recording::new(FiniteDifferenceModel::default());
            let solved = implied_volatility_seeded(&seeded, &inputs, price, 0.31, &config).unwrap();
            assert!((solved - 0.3).abs() < 1e-6, "{solved}");
            let (unseeded, seeded) = (unseeded.priced().len(), seeded.priced().len());
            assert!(
                seeded <= 5 && seeded < unseeded,
                "{seeded} model prices seeded, {unseeded} unseeded"
            );
        }
    }

    #[test]
    fn a_seeded_bracket_that_holds_the_answer_prices_neither_bound() {
        // Linear, so Brent's first secant step lands on the answer: the two bracket ends, then it.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let model = Recording::new(Linear { slope: 10.0 });
        let solved = implied_volatility_seeded(
            &model,
            &inputs,
            3.0,
            0.3,
            &ImpliedVolatilityConfig::default(),
        )
        .unwrap();
        assert!((solved - 0.3).abs() < 1e-9, "{solved}");
        let priced = model.priced();
        assert_eq!(priced.len(), 3, "{priced:?}");
        assert_eq!(&priced[..2], &[0.3 / 1.05, 0.3 * 1.05]);
    }

    #[test]
    fn a_far_guess_moves_its_bracket_toward_the_answer_in_growing_steps() {
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        // The first step spans the first bracket, in the ratio of its ends.
        let first = 2.0 * (1.0 + config.seed_half_width).ln();
        for (guess, answer) in [(0.01, 0.6), (3.0, 0.02)] {
            let model = Recording::new(Linear { slope: 10.0 });
            let solved =
                implied_volatility_seeded(&model, &inputs, 10.0 * answer, guess, &config).unwrap();
            assert!((solved - answer).abs() < 1e-9, "{solved}");
            let priced = model.priced();
            assert!(priced.len() <= 12, "{priced:?}");
            // The end toward the answer moves until Brent's method prices a volatility inside the
            // bracket. Each step, in the ratio of its ends, is twice the last; only one reaching
            // the end of the searched range may be cut short.
            let up = answer > guess;
            let mut ends = vec![if up { priced[1] } else { priced[0] }];
            for &volatility in &priced[2..] {
                let last = ends[ends.len() - 1];
                if (up && volatility > last) || (!up && volatility < last) {
                    ends.push(volatility);
                } else {
                    break;
                }
            }
            assert!(ends.len() >= 4, "{priced:?}");
            let mut expected = first;
            for w in ends.windows(2) {
                let step = (w[1] / w[0]).ln().abs();
                if w[1] == config.max_volatility || w[1] == config.min_volatility {
                    assert!(step <= expected * (1.0 + 1e-9), "{priced:?}");
                } else {
                    assert!((step - expected).abs() <= 1e-9 * expected, "{priced:?}");
                }
                expected *= 2.0;
            }
        }
    }

    #[test]
    fn a_seeded_solve_reports_the_unseeded_bound_errors() {
        // A deep in-the-money American put at its exercise value, a price above what 400%
        // volatility gives, and prices beyond the analytic bounds.
        let cases = [
            (
                OptionInputs::new(Put, American, 50.0, 100.0, 0.25, 0.05),
                50.0,
            ),
            (
                OptionInputs::new(Call, American, 100.0, 300.0, 0.1, 0.05),
                0.0,
            ),
            (
                OptionInputs::new(Call, American, 100.0, 90.0, 1.0, 0.05),
                11.0,
            ),
            (
                OptionInputs::new(Call, American, 100.0, 100.0, 0.01, 0.04),
                60.0,
            ),
            (
                OptionInputs::new(Call, American, 100.0, 100.0, 0.5, 0.04),
                100.0,
            ),
            (
                OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04),
                100.0,
            ),
            (
                OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04),
                -1.0,
            ),
        ];
        for (inputs, price) in cases {
            let unseeded = solve(&inputs, price);
            assert!(unseeded.is_err(), "{unseeded:?}");
            for guess in [1e-6, 0.3, 4.0] {
                assert_eq!(
                    solve_seeded(&inputs, price, guess),
                    unseeded,
                    "guess {guess}"
                );
            }
        }
    }

    /// A model whose price dips just below 10 around 0.4 and rises back, by less than a
    /// millionth: flat, as a grid model can be deep in the money.
    struct Dipped;

    impl OptionModel for Dipped {
        fn value(
            &self,
            _inputs: &OptionInputs,
            volatility: f64,
        ) -> Result<Valuation, PricingError> {
            Ok(Valuation {
                price: 10.0 + 1e-5 * ((volatility - 0.4).powi(2) - 0.04),
                delta: 0.0,
                gamma: 0.0,
                theta: 0.0,
            })
        }
    }

    #[test]
    fn a_flat_seeded_bracket_checks_the_floor() {
        // The bracket around 0.5 settles on [0.525, 0.58], whose lower end prices within the jump
        // tolerance of 10; the floor, at 10.0000012, is above the price, so no volatility is
        // determined, as the unseeded solve says.
        // At the floor itself, the bracket moves up past the dip to [0.70, 1.04]: its top prices
        // above the target and its lower end still within the jump tolerance below it.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        let floor = Dipped.price(&inputs, config.min_volatility).unwrap();
        for price in [10.0, floor] {
            let seeded = implied_volatility_seeded(&Dipped, &inputs, price, 0.5, &config);
            assert!(
                matches!(seeded, Err(ImpliedVolatilityError::AtIntrinsic { .. })),
                "{price}: {seeded:?}"
            );
            assert_eq!(seeded, implied_volatility(&Dipped, &inputs, price, &config));
        }
    }

    #[test]
    fn a_seeded_solve_refuses_a_price_on_a_grid_models_flat_floor() {
        // Deep in the money at low volatility the grid's price is flat to about 1e-5 and noise
        // crosses the target at several volatilities. Whether the bracket lands in the flat region
        // or straddles it and the rising one above, the floor is checked.
        let inputs =
            OptionInputs::new(Put, American, 100.0, 115.0, 0.5, 0.04).with_dividends(vec![
                CashDividend::new(0.1, 0.8),
                CashDividend::new(0.35, 0.8),
            ]);
        let price = FiniteDifferenceModel::default()
            .price(&inputs, 0.05)
            .unwrap();
        let unseeded = solve(&inputs, price);
        assert!(
            matches!(unseeded, Err(ImpliedVolatilityError::AtIntrinsic { .. })),
            "{unseeded:?}"
        );
        for guess in [0.0525, 0.15] {
            assert_eq!(
                solve_seeded(&inputs, price, guess),
                unseeded,
                "guess {guess}"
            );
        }
    }

    #[test]
    fn a_seeded_bracket_clamped_to_the_range_is_priced_once() {
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        // At the floor: the bracket walks down to the lowest volatility, which still prices above
        // the target. Above the top: it walks up to 4.0, which prices 40, below 45.
        for (price, end, expected) in [
            (
                0.0,
                config.min_volatility,
                ImpliedVolatilityError::AtIntrinsic {
                    price: 0.0,
                    floor: 10.0 * config.min_volatility,
                },
            ),
            (
                45.0,
                config.max_volatility,
                ImpliedVolatilityError::AboveUpperBound {
                    price: 45.0,
                    bound: 40.0,
                },
            ),
        ] {
            let model = Recording::new(Linear { slope: 10.0 });
            assert_eq!(
                implied_volatility_seeded(&model, &inputs, price, 0.3, &config),
                Err(expected)
            );
            let priced = model.priced();
            assert_eq!(priced.last(), Some(&end), "{priced:?}");
            let mut unique = priced.clone();
            unique.sort_by(f64::total_cmp);
            unique.dedup();
            assert_eq!(
                unique.len(),
                priced.len(),
                "a volatility priced twice: {priced:?}"
            );
        }
    }

    #[test]
    fn a_seeded_solve_from_the_lowest_volatility_refuses_a_price_at_its_floor() {
        // The guess is taken as the lowest volatility, which prices exactly at the target: there
        // is nowhere lower to look, so the price is at the floor, as the unseeded solve says.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        let model = Linear { slope: 10.0 };
        let price = 10.0 * config.min_volatility;
        let seeded = implied_volatility_seeded(&model, &inputs, price, 1e-12, &config);
        assert!(
            matches!(seeded, Err(ImpliedVolatilityError::AtIntrinsic { .. })),
            "{seeded:?}"
        );
        assert_eq!(seeded, implied_volatility(&model, &inputs, price, &config));
    }

    #[test]
    fn a_seeded_bracket_at_the_lowest_volatility_does_not_price_it_again() {
        // The bracket starts at the lowest volatility, priced within the jump tolerance under the
        // target: that price is the floor, so the flat check has nothing to add. (The lowest
        // volatility is raised so the bracket is wider than the volatility tolerance.)
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default().with_min_volatility(0.01);
        let model = Recording::new(Linear { slope: 10.0 });
        let answer = 0.010005;
        let solved =
            implied_volatility_seeded(&model, &inputs, 10.0 * answer, 1e-12, &config).unwrap();
        assert!((solved - answer).abs() < 1e-8, "{solved}");
        let priced = model.priced();
        let at_floor = priced
            .iter()
            .filter(|volatility| **volatility == config.min_volatility)
            .count();
        assert_eq!(at_floor, 1, "{priced:?}");
    }

    #[test]
    fn the_smallest_seed_width_accepted_still_ends() {
        // Just above 2^-53, each step moves the bracket by an ulp at first, and the doubling
        // takes it to the answer in some fifty prices.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default().with_seed_half_width(1.2e-16);
        let model = Recording::new(Linear { slope: 10.0 });
        let solved = implied_volatility_seeded(&model, &inputs, 6.0, 0.01, &config).unwrap();
        assert!((solved - 0.6).abs() < 1e-8, "{solved}");
        let priced = model.priced().len();
        assert!(priced < 100, "{priced} model prices");
    }

    #[test]
    fn a_seeded_bracket_top_within_the_price_tolerance_is_accepted() {
        // A tolerance of half the price: 4.0, the highest volatility, prices 40, exactly the
        // tolerance below 80. Both solves accept it rather than call the price out of reach.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default().with_price_tolerance(0.5);
        let model = Linear { slope: 10.0 };
        let unseeded = implied_volatility(&model, &inputs, 80.0, &config);
        assert_eq!(unseeded, Ok(config.max_volatility));
        assert_eq!(
            implied_volatility_seeded(&model, &inputs, 80.0, 3.9, &config),
            unseeded
        );
    }

    #[test]
    fn a_guess_outside_the_searched_range_is_taken_as_its_nearer_end() {
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        for (guess, first) in [
            (100.0, [4.0 / 1.05, 4.0]),
            (1e-12, [config.min_volatility, config.min_volatility * 1.05]),
        ] {
            let model = Recording::new(Linear { slope: 10.0 });
            let solved = implied_volatility_seeded(&model, &inputs, 3.0, guess, &config).unwrap();
            assert!((solved - 0.3).abs() < 1e-9, "{solved}");
            assert_eq!(&model.priced()[..2], &first);
        }
    }

    #[test]
    fn refuses_a_guess_that_is_not_finite_and_positive() {
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        for guess in [0.0, -0.2, f64::NAN, f64::INFINITY] {
            assert!(matches!(
                solve_seeded(&inputs, 5.0, guess),
                Err(ImpliedVolatilityError::InvalidGuess { .. })
            ));
        }
        // Checked before the price's bounds: a price below the floor of an in-the-money put.
        let in_the_money = OptionInputs::new(Put, American, 80.0, 100.0, 0.5, 0.04);
        assert!(matches!(
            solve_seeded(&in_the_money, 5.0, f64::NAN),
            Err(ImpliedVolatilityError::InvalidGuess { .. })
        ));
        assert!(matches!(
            solve(&in_the_money, 5.0),
            Err(ImpliedVolatilityError::BelowIntrinsic { .. })
        ));
        let config = ImpliedVolatilityConfig {
            seed_half_width: 0.0,
            ..ImpliedVolatilityConfig::default()
        };
        assert!(matches!(
            implied_volatility_seeded(
                &FiniteDifferenceModel::default(),
                &inputs,
                5.0,
                0.3,
                &config
            ),
            Err(ImpliedVolatilityError::InvalidConfig { .. })
        ));
    }

    #[test]
    fn a_seeded_solve_that_does_not_converge_answers_as_the_unseeded_one() {
        // Pinned at the jump, a miss of 2e-3 is refused: the seeded search falls back to the
        // unseeded solve, which prices the floor, and returns its answer.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.04);
        let config = ImpliedVolatilityConfig::default();
        let model = Recording::new(Stepped { jump: 2e-3 });
        let seeded = implied_volatility_seeded(&model, &inputs, 10.0, 0.5, &config);
        assert!(matches!(
            seeded,
            Err(ImpliedVolatilityError::NoConvergence { .. })
        ));
        assert_eq!(
            seeded,
            implied_volatility(&Stepped { jump: 2e-3 }, &inputs, 10.0, &config)
        );
        assert!(model.priced().contains(&config.min_volatility));
    }

    #[test]
    fn upper_bound_by_kind_and_exercise() {
        let call = OptionInputs::new(Call, European, 100.0, 90.0, 1.0, 0.05);
        assert_eq!(upper_bound(&call), 100.0);
        let american_put = OptionInputs::new(Put, American, 100.0, 90.0, 1.0, 0.05);
        assert_eq!(upper_bound(&american_put), 90.0);
        let european_put = OptionInputs {
            exercise: European,
            ..american_put
        };
        assert_eq!(upper_bound(&european_put), 90.0 * (-0.05f64).exp());

        // A negative rate makes the strike at expiry worth more than now, and a negative yield
        // the stock at expiry; an option that can be exercised early takes the larger.
        let negative_rate_put = OptionInputs::new(Put, American, 100.0, 90.0, 1.0, -0.05);
        assert_eq!(upper_bound(&negative_rate_put), 90.0 * 0.05f64.exp());
        let bermudan_put = OptionInputs {
            exercise: OptionExercise::Bermudan,
            ..negative_rate_put
        };
        assert_eq!(upper_bound(&bermudan_put), 90.0 * 0.05f64.exp());
        // Two years, so an exponent that divided by the time would show.
        let negative_yield_call =
            OptionInputs::new(Call, American, 100.0, 90.0, 2.0, 0.05).with_dividend_yield(-0.02);
        assert_eq!(upper_bound(&negative_yield_call), 100.0 * 0.04f64.exp());
        let yielding_call =
            OptionInputs::new(Call, American, 100.0, 90.0, 2.0, 0.05).with_dividend_yield(0.03);
        assert_eq!(upper_bound(&yielding_call), 100.0);
        let yielding_european_call = OptionInputs {
            exercise: European,
            ..yielding_call
        };
        assert_eq!(
            upper_bound(&yielding_european_call),
            100.0 * (-0.06f64).exp()
        );
        let two_year_put = OptionInputs::new(Put, American, 100.0, 90.0, 2.0, -0.05);
        assert_eq!(upper_bound(&two_year_put), 90.0 * 0.1f64.exp());
    }

    #[test]
    fn european_hint_takes_the_dividends_out_of_the_spot() {
        let config = ImpliedVolatilityConfig::default();
        let plain = OptionInputs::new(Call, European, 100.0, 100.0, 1.0, 0.0);
        let with_dividend = plain
            .clone()
            .with_dividends(vec![CashDividend::new(0.5, 5.0)]);
        let price = 8.0;
        let plain_hint = european_hint(&plain, price, &config).unwrap();
        let dividend_hint = european_hint(&with_dividend, price, &config).unwrap();
        // A lower spot needs a higher volatility for the same call price.
        assert!(
            dividend_hint > plain_hint,
            "{dividend_hint} vs {plain_hint}"
        );
        // With a yield and no dividends, the estimate is the European volatility itself.
        let yielding =
            OptionInputs::new(Call, European, 100.0, 95.0, 0.75, 0.04).with_dividend_yield(0.03);
        let european = european_price(Call, 100.0, 95.0, 0.75, 0.04, 0.03, 0.35);
        let hint = european_hint(&yielding, european, &config).unwrap();
        assert!((hint - 0.35).abs() < 1e-10, "{hint}");
        // Dividends worth more than the spot leave no estimate.
        let swamped = plain.with_dividends(vec![CashDividend::new(0.5, 150.0)]);
        assert_eq!(european_hint(&swamped, price, &config), None);
    }

    #[test]
    fn coarser_grids_imply_volatilities_close_to_the_default_grids() {
        // American calls and puts a week to a year out, at and one standard deviation either side
        // of the money, with and without a cash dividend halfway to expiry. Each is priced on the
        // default grid at 30% and solved on a coarser grid; the bounds are the figures the
        // model's "Accuracy and cost" rustdoc gives, with a little room.
        let reference = FiniteDifferenceModel::default();
        let config = ImpliedVolatilityConfig::default();
        let volatility = 0.30;
        for (space, time, bound) in [(200, 100, 1.5e-4), (100, 50, 6e-4)] {
            let coarse = FiniteDifferenceModel::new(space, time).unwrap();
            let mut worst: f64 = 0.0;
            for days in [7.0, 30.0, 90.0, 365.0] {
                let expiry: f64 = days / 365.0;
                for dividend in [false, true] {
                    for kind in [Call, Put] {
                        for moneyness in [-1.0, 0.0, 1.0] {
                            let strike = 100.0 * (moneyness * volatility * expiry.sqrt()).exp();
                            let mut inputs =
                                OptionInputs::new(kind, American, 100.0, strike, expiry, 0.04);
                            if dividend {
                                inputs = inputs
                                    .with_dividends(vec![CashDividend::new(expiry / 2.0, 0.5)]);
                            }
                            let price = reference.price(&inputs, volatility).unwrap();
                            let solved = implied_volatility(&coarse, &inputs, price, &config)
                                .unwrap_or_else(|error| {
                                    panic!("{space}x{time} {inputs:?}: {error:?}")
                                });
                            let error = (solved - volatility).abs();
                            assert!(
                                error <= bound,
                                "{space}x{time} {kind} {days}d K{strike} dividend {dividend}: \
                                 {solved}"
                            );
                            worst = worst.max(error);
                        }
                    }
                }
            }
            // The coarse grid really is off the default one, so the bound is not met trivially.
            assert!(worst > bound / 10.0, "{space}x{time}: worst {worst}");
        }
    }
}
