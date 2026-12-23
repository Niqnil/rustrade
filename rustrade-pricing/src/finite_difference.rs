//! A Crank-Nicolson finite-difference model for American and European options on a stock with
//! discrete cash dividends and a continuous yield.
//!
//! # Method
//! The model solves the Black-Scholes equation backward from expiry on a uniform grid in
//! `y = ln(S) + c·τ`, where `τ` is the time left to expiry and `c` a shift chosen per grid. Each
//! node's stock price is `exp(y - c·τ)`. The shift trades two errors:
//! - With `c = -q` the stock price is a steady solution on the grid, so its value carries no time
//!   stepping error however large `σ²τ`. This is the choice whenever the grid allows it.
//! - At low volatility the drift left in `y`, `r - σ²/2` there, would dominate the diffusion and
//!   make the scheme oscillate. The shift then absorbs as much of the drift as keeps the scheme
//!   monotone (an M-matrix), down to removing all of it as the volatility goes to zero.
//!
//! Both the diffusion and drift terms use coefficients fitted so the scheme is exact for the stock
//! price and for constants. The deep in- and out-of-the-money values, which combine the two, then
//! carry no grid error.
//!
//! - **Grid.** Centred on the spot, `std_devs` standard deviations of `ln(S)` over the option's
//!   life each side (at least a quarter of the dividends' total drop, so a low volatility does not
//!   leave the spot at an edge), widened by the drift left in `y` over the option's life and
//!   downward by the dividends' drops, with the strike placed on a node when it falls inside.
//!   Values beyond the edges come from the option's deep in- or out-of-the-money limit.
//! - **Time stepping.** Crank-Nicolson, with the first `damping_steps` steps each replaced by two
//!   implicit half steps, which damps the oscillation the payoff's kink at the strike would
//!   otherwise cause. Ex-dividend instants are step boundaries.
//! - **Dividends.** At each ex-dividend instant the stock drops by the cash amount: the value just
//!   before is the value just after at the lower price, interpolated on the grid. A stock worth
//!   less than the dividend pays what it is worth and falls to zero.
//! - **Early exercise.** An American option's value is floored at its exercise value at every step
//!   and just before every ex-dividend instant. Each step solves its early-exercise problem
//!   exactly: the floor is applied inside the step's linear solve (the Brennan-Schwartz method),
//!   which is exact when the exercise region is one interval at the in-the-money end. That holds
//!   in every case except a put with `q < r < 0` and a call with `r < q < 0`, where the region can
//!   split in two; there the result is corrected by policy iteration, which is exact whatever the
//!   region's shape. Every case thus gives the same discrete solution, so the price has no seam
//!   where the case changes.
//! - **Sensitivities.** Price, delta and gamma are read at the spot from a natural cubic spline
//!   through the grid's values, so all three are continuous in the spot, across nodes included.
//!   Theta comes from the Black-Scholes equation at that point (zero where immediate exercise is
//!   optimal). Vega and rho bump the volatility and rate on the same grid, so the bump measures
//!   the input's effect and not a change of grid.

use crate::black_scholes::discounted_forward;
use crate::inputs::{
    ModelRangeReason, OptionInputs, PricingError, payoff, price_ceiling, validate_volatility,
};
use crate::model::{Greeks, OptionModel, RATE_BUMP, Valuation, volatility_bump};
use rustrade_instrument::instrument::kind::option::{OptionExercise, OptionKind};

/// Fewest space steps a model accepts. The read at the spot needs only the interval that holds it,
/// so this is a floor against degenerate grids, not a need of the read. A price on so few steps is
/// far from converged; [`DEFAULT_SPACE_STEPS`] is the practical choice.
pub const MIN_SPACE_STEPS: usize = 4;

/// Default space steps.
pub const DEFAULT_SPACE_STEPS: usize = 400;

/// Default time steps.
pub const DEFAULT_TIME_STEPS: usize = 200;

/// Default number of Crank-Nicolson steps replaced by implicit half steps at expiry.
pub const DEFAULT_DAMPING_STEPS: usize = 2;

/// Default grid half-width, in standard deviations of `ln(S)` over the option's life.
pub const DEFAULT_STD_DEVS: f64 = 5.0;

/// A finite-difference grid could not be configured as asked.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum FiniteDifferenceConfigError {
    /// Fewer than [`MIN_SPACE_STEPS`] space steps.
    #[error("space_steps must be at least {MIN_SPACE_STEPS}, got {0}")]
    TooFewSpaceSteps(usize),
    /// Zero time steps.
    #[error("time_steps must be at least 1")]
    NoTimeSteps,
    /// A grid half-width that is not finite and positive.
    #[error("std_devs must be finite and positive, got {0}")]
    InvalidStdDevs(f64),
}

/// A Crank-Nicolson finite-difference model for American and European options, with discrete cash
/// dividends and a continuous yield. See the [module docs](self) for the method.
///
/// # Accuracy and cost
/// With the defaults ([`DEFAULT_SPACE_STEPS`] × [`DEFAULT_TIME_STEPS`]), listed equity options
/// from a few hours to a year out at 20–40% volatility price within about 1e-5 of the spot of a
/// 4000 × 4000 grid's value: a tenth of a cent on a $100 stock. Long-dated, high-volatility options
/// are less accurate (about 5e-5 of the spot for two years at 60%). Delta is within about 5e-5.
/// The cost of one price grows with `space_steps × time_steps`; an implied-volatility solve prices
/// around five to fifteen times, and [`greeks`](OptionModel::greeks) five times (vega and rho each
/// re-solve twice on the same grid). Finer grids cost more and converge toward the exact value;
/// coarser ones are faster and less accurate. Against the default grid's prices, a 200 × 100 grid
/// gives implied volatilities within about 1.2e-4 (0.012 volatility points) and a 100 × 50 grid
/// within about 5e-4. That holds for American options on a $100 stock at a 4% rate, from a week to
/// a year out at 30% volatility, at and one standard deviation either side of the money, with no
/// dividend or one $0.50 cash dividend halfway to expiry. Each halving of both step counts makes a
/// solve about four times faster; from 200 × 100 to 100 × 50 the error grows about four times too.
///
/// The grid is laid out for each volatility, so its error varies with the volatility. Where the
/// price barely moves with volatility (deep in the money, or very close to expiry) that error can
/// outweigh vega: the price can then fall slightly as volatility rises, by up to the accuracy
/// above.
///
/// With a large negative rate the time step limits accuracy too: the error grows quickly with
/// `dt·|r|`, where `dt` is about `time_to_expiry / time_steps`, and compounds over the option's
/// life. A five-year at-the-money put at a −40% rate, on 400 space steps, prices 3% high with 10
/// time steps (`dt·|r|` = 0.2); with 4 or 2 its price passes the most a put can be worth, and the
/// model refuses it (see Errors). The default time steps keep `dt·|r|` about 0.01 for a five-year
/// option at that rate.
///
/// Results depend on the grid: two models with different settings give slightly different prices
/// and implied volatilities for the same inputs. Use one configuration everywhere a result must
/// match, for example in a backtest and live.
///
/// # Determinism
/// The same inputs, volatility and settings give bit-identical results on every platform, for a
/// given version of the `libm` crate: the arithmetic is IEEE 754 double precision in a fixed
/// order, and every transcendental function comes from `libm` rather than the platform's maths
/// library. A different `libm` version (or a new release of this crate) may change the last
/// digits, so build every system whose results must match from one lock file.
///
/// # Errors
/// Besides the inputs' own validation ([`OptionInputs::validate`]), valid but extreme inputs are
/// refused with [`PricingError::OutsideModelRange`], whose [`ModelRangeReason`] says why:
/// - [`UnrepresentableGrid`](ModelRangeReason::UnrepresentableGrid): the grid's stock prices
///   cannot be represented in `f64`.
/// - [`TimeStepTooLong`](ModelRangeReason::TimeStepTooLong), before solving: a negative rate
///   with `dt·|r|` of 2 or more, where a step's implicit matrix loses its dominant diagonal and
///   its discount factor turns singular or negative. More time steps fix it.
/// - [`NonFiniteResult`](ModelRangeReason::NonFiniteResult): the solve gives a non-finite price
///   or Greek.
/// - [`OutsideNoArbitrageBounds`](ModelRangeReason::OutsideNoArbitrageBounds): the price lies
///   more than 1% of its upper bound outside the model-free bounds: below the discounted forward
///   intrinsic value (or an American option's exercise value), or above the most it can pay,
///   discounted (`K·e^{-rT}` for a European put, `S·e^{-qT}` for a European call, and for an
///   American option the larger of that and `K` or `S`). On the default grid, ordinary inputs
///   with lives up to about ten years stay within about 1e-3 of the upper bound; a refusal
///   means the grid is too coarse for the inputs: a few dozen steps or fewer, a large negative
///   rate against the time steps, or a high volatility over a long life. A price within the
///   bounds can still be inaccurate.
///
/// Vega, rho and the Greeks refuse when any of their solves does.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FiniteDifferenceModel {
    space_steps: usize,
    time_steps: usize,
    damping_steps: usize,
    std_devs: f64,
}

impl Default for FiniteDifferenceModel {
    fn default() -> Self {
        Self {
            space_steps: DEFAULT_SPACE_STEPS,
            time_steps: DEFAULT_TIME_STEPS,
            damping_steps: DEFAULT_DAMPING_STEPS,
            std_devs: DEFAULT_STD_DEVS,
        }
    }
}

impl FiniteDifferenceModel {
    /// A model with `space_steps` intervals in the stock-price dimension and about `time_steps` in
    /// time (each ex-dividend instant can add one), with the default damping and grid width.
    pub fn new(space_steps: usize, time_steps: usize) -> Result<Self, FiniteDifferenceConfigError> {
        if space_steps < MIN_SPACE_STEPS {
            return Err(FiniteDifferenceConfigError::TooFewSpaceSteps(space_steps));
        }
        if time_steps == 0 {
            return Err(FiniteDifferenceConfigError::NoTimeSteps);
        }
        Ok(Self {
            space_steps,
            time_steps,
            ..Self::default()
        })
    }

    /// Sets how many of the first time steps from expiry are each replaced by two implicit half
    /// steps. Zero gives plain Crank-Nicolson, which can oscillate near the strike close to
    /// expiry.
    pub fn with_damping_steps(mut self, damping_steps: usize) -> Self {
        self.damping_steps = damping_steps;
        self
    }

    /// Sets the grid's half-width, in standard deviations of `ln(S)` over the option's life.
    pub fn with_std_devs(mut self, std_devs: f64) -> Result<Self, FiniteDifferenceConfigError> {
        if !std_devs.is_finite() || std_devs <= 0.0 {
            return Err(FiniteDifferenceConfigError::InvalidStdDevs(std_devs));
        }
        self.std_devs = std_devs;
        Ok(self)
    }

    /// Intervals in the stock-price dimension.
    pub fn space_steps(&self) -> usize {
        self.space_steps
    }

    /// Target intervals in time.
    pub fn time_steps(&self) -> usize {
        self.time_steps
    }

    /// Time steps at expiry replaced by implicit half steps.
    pub fn damping_steps(&self) -> usize {
        self.damping_steps
    }

    /// Grid half-width, in standard deviations of `ln(S)` over the option's life.
    pub fn std_devs(&self) -> f64 {
        self.std_devs
    }

    /// Solves at `volatility` and `rate` on `grid`. Refuses a time step too long for the rate
    /// before solving, and after it a non-finite result or a price outside the no-arbitrage
    /// bounds.
    fn solve_at(
        &self,
        problem: &Problem,
        volatility: f64,
        rate: f64,
        grid: &Grid,
    ) -> Result<Valuation, PricingError> {
        let refuse = |reason| Err(PricingError::OutsideModelRange { reason });
        let solver = Solver {
            problem,
            grid,
            volatility,
            rate,
            model: self,
        };
        if !solver.steps_keep_diagonal_dominance() {
            return refuse(ModelRangeReason::TimeStepTooLong);
        }
        let valuation = solver.solve();
        let Valuation {
            price,
            delta,
            gamma,
            theta,
        } = valuation;
        if ![price, delta, gamma, theta].iter().all(|x| x.is_finite()) {
            return refuse(ModelRangeReason::NonFiniteResult);
        }
        if !solver.within_bounds(price) {
            return refuse(ModelRangeReason::OutsideNoArbitrageBounds);
        }
        Ok(valuation)
    }
}

impl FiniteDifferenceModel {
    /// Central difference over volatility ± 1e-4 (or half the volatility, when smaller), on a
    /// grid already laid out.
    fn vega_on(
        &self,
        problem: &Problem,
        grid: &Grid,
        volatility: f64,
    ) -> Result<f64, PricingError> {
        let bump = volatility_bump(volatility);
        let up = self.solve_at(problem, volatility + bump, problem.rate, grid)?;
        let down = self.solve_at(problem, volatility - bump, problem.rate, grid)?;
        Ok((up.price - down.price) / (2.0 * bump))
    }

    /// Central difference over rate ± 1e-4, holding the dividend yield fixed, on a grid already
    /// laid out.
    fn rho_on(&self, problem: &Problem, grid: &Grid, volatility: f64) -> Result<f64, PricingError> {
        let up = self.solve_at(problem, volatility, problem.rate + RATE_BUMP, grid)?;
        let down = self.solve_at(problem, volatility, problem.rate - RATE_BUMP, grid)?;
        Ok((up.price - down.price) / (2.0 * RATE_BUMP))
    }
}

impl OptionModel for FiniteDifferenceModel {
    fn value(&self, inputs: &OptionInputs, volatility: f64) -> Result<Valuation, PricingError> {
        let problem = Problem::new(inputs, volatility)?;
        let grid = Grid::new(&problem, volatility, self)?;
        self.solve_at(&problem, volatility, problem.rate, &grid)
    }

    /// Central difference over volatility ± 1e-4 (or half the volatility, when smaller), both
    /// solved on the grid laid out for `volatility`.
    fn vega(&self, inputs: &OptionInputs, volatility: f64) -> Result<f64, PricingError> {
        let problem = Problem::new(inputs, volatility)?;
        let grid = Grid::new(&problem, volatility, self)?;
        self.vega_on(&problem, &grid, volatility)
    }

    /// Central difference over rate ± 1e-4, holding the dividend yield fixed, both solved on the
    /// grid laid out for `volatility`.
    fn rho(&self, inputs: &OptionInputs, volatility: f64) -> Result<f64, PricingError> {
        let problem = Problem::new(inputs, volatility)?;
        let grid = Grid::new(&problem, volatility, self)?;
        self.rho_on(&problem, &grid, volatility)
    }

    /// The valuation, vega and rho from one grid layout: five solves.
    fn greeks(&self, inputs: &OptionInputs, volatility: f64) -> Result<Greeks, PricingError> {
        let problem = Problem::new(inputs, volatility)?;
        let grid = Grid::new(&problem, volatility, self)?;
        let valuation = self.solve_at(&problem, volatility, problem.rate, &grid)?;
        Ok(Greeks {
            price: valuation.price,
            delta: valuation.delta,
            gamma: valuation.gamma,
            theta: valuation.theta,
            vega: self.vega_on(&problem, &grid, volatility)?,
            rho: self.rho_on(&problem, &grid, volatility)?,
        })
    }
}

/// Validated inputs, with the dividends reduced to the drops the solver applies.
#[derive(Debug)]
struct Problem {
    kind: OptionKind,
    american: bool,
    spot: f64,
    strike: f64,
    expiry: f64,
    rate: f64,
    dividend_yield: f64,
    /// Ex-dividend drops as `(time from valuation, amount)`, by time, one per distinct instant.
    dividends: Vec<(f64, f64)>,
}

impl Problem {
    fn new(inputs: &OptionInputs, volatility: f64) -> Result<Self, PricingError> {
        inputs.validate()?;
        validate_volatility(volatility)?;
        let mut dividends: Vec<(f64, f64)> = Vec::new();
        for dividend in inputs.dividends_before_expiry() {
            match dividends.last_mut() {
                Some((time, amount)) if *time == dividend.time => *amount += dividend.amount,
                _ => dividends.push((dividend.time, dividend.amount)),
            }
        }
        Ok(Self {
            kind: inputs.kind,
            american: inputs.exercise == OptionExercise::American,
            spot: inputs.spot,
            strike: inputs.strike,
            expiry: inputs.time_to_expiry,
            rate: inputs.rate,
            dividend_yield: inputs.dividend_yield,
            dividends,
        })
    }
}

/// A uniform grid in `y = ln(S) + shift·τ`, with each node's `exp(y)` precomputed, and its time
/// segments.
#[derive(Debug)]
struct Grid {
    y_min: f64,
    dy: f64,
    /// The `c` in `y = ln(S) + c·τ`; see the module docs.
    shift: f64,
    exp_y: Vec<f64>,
    /// The time segments between ex-dividend instants, in the order the solve runs them.
    segments: Vec<Segment>,
}

impl Grid {
    fn new(
        problem: &Problem,
        volatility: f64,
        model: &FiniteDifferenceModel,
    ) -> Result<Self, PricingError> {
        let expiry = problem.expiry;
        let variance = volatility * volatility;
        let drift = problem.rate - problem.dividend_yield - 0.5 * variance;
        let half_width = model.std_devs * volatility * expiry.sqrt();

        // The dividends move the stock down by these log amounts along its expected path; widen
        // the grid below by the same, so values just after an ex-dividend instant are read from
        // the grid rather than from its edge.
        let mut dividend_drop = 0.0;
        let mut stock = problem.spot;
        let mut previous = 0.0;
        for &(time, amount) in &problem.dividends {
            let before =
                stock * libm::exp((problem.rate - problem.dividend_yield) * (time - previous));
            // A dividend that would take the stock to (nearly) zero widens the grid by a capped
            // amount: below that, the edge's limit value is used.
            let after = (before - amount).max(before * MIN_DIVIDEND_SURVIVAL);
            dividend_drop += libm::log(before / after);
            stock = after;
            previous = time;
        }

        // The drift left in y. The ideal, which makes the stock price a steady solution, is
        // r - σ²/2 (shift -q). It is capped so the scheme stays monotone: the fitted coefficients
        // form an M-matrix while |drift| <= σ²/(2·tanh(dy/2)), checked at the widest grid this
        // can produce. It is also capped at one half-width over the option's life, so following it
        // at most doubles one side of the grid.
        // Keep the spot well inside the grid even when the volatility is too low for the
        // standard deviations to give it room: the edges carry only limit values, and the
        // dividends' drops otherwise set the grid's spacing.
        let margin = half_width.max(MIN_MARGIN_SHARE * dividend_drop);
        let steps = model.space_steps as f64;
        let widest_dy = (2.0 * margin + half_width + dividend_drop) / steps;
        let monotone = variance / (2.0 * libm::tanh(0.5 * widest_dy));
        let cap = monotone.min(half_width / expiry);
        let residual = (problem.rate - 0.5 * variance).clamp(-cap, cap);
        let shift = drift - residual;

        // Paths from the spot drift by `residual · expiry` in y over the option's life.
        let y_spot = libm::log(problem.spot) + shift * expiry;
        let travel = residual * expiry;
        let mut y_min = y_spot + travel.min(0.0) - margin - dividend_drop;
        let y_max = y_spot + travel.max(0.0) + margin;
        let dy = (y_max - y_min) / steps;

        // Put the strike on a node when it is inside the grid: the payoff's kink then sits on the
        // grid rather than between two nodes.
        let y_strike = libm::log(problem.strike);
        if y_strike > y_min && y_strike < y_max {
            let node = ((y_strike - y_min) / dy).round();
            y_min += y_strike - (y_min + node * dy);
        }

        let exp_y: Vec<f64> = (0..=model.space_steps)
            .map(|node| libm::exp(y_min + node as f64 * dy))
            .collect();
        // Every node's stock price must be a positive, finite number, distinct from its
        // neighbours', and the spacing must keep the fitted coefficients finite.
        let representable = exp_y.first().is_some_and(|&low| low > 0.0)
            && exp_y.last().is_some_and(|high| high.is_finite())
            && exp_y.windows(2).all(|pair| pair[0] < pair[1])
            && libm::sinh(0.5 * dy) > 0.0;
        if !representable {
            return Err(PricingError::OutsideModelRange {
                reason: ModelRangeReason::UnrepresentableGrid,
            });
        }
        Ok(Self {
            y_min,
            dy,
            shift,
            exp_y,
            segments: segments(problem, model.time_steps),
        })
    }

    fn len(&self) -> usize {
        self.exp_y.len()
    }
}

/// The share of its pre-dividend price below which the grid stops widening for a dividend.
const MIN_DIVIDEND_SURVIVAL: f64 = 1e-6;

/// The least room each side of the spot, as a share of the dividends' total log drop.
const MIN_MARGIN_SHARE: f64 = 0.25;

/// One backward solve at a given volatility and rate on a given grid.
struct Solver<'a> {
    problem: &'a Problem,
    grid: &'a Grid,
    volatility: f64,
    rate: f64,
    model: &'a FiniteDifferenceModel,
}

impl Solver<'_> {
    /// The drift of `y` at this solve's volatility and rate: what the grid's shift leaves of
    /// `r - q - σ²/2`.
    fn residual_drift(&self) -> f64 {
        self.rate
            - self.problem.dividend_yield
            - 0.5 * self.volatility * self.volatility
            - self.grid.shift
    }

    /// The space operator at this solve's volatility and rate on its grid.
    fn operator(&self) -> Operator {
        // On the grid, exp(y)'s second difference is exp(y)·4·sinh²(dy/2) and its central
        // difference exp(y)·2·sinh(dy), not exp(y)·dy² and exp(y)·2·dy. Dividing by those makes
        // the scheme exact for the stock price itself (and for constants).
        let dy = self.grid.dy;
        let half_sinh = libm::sinh(0.5 * dy);
        Operator {
            diffusion: 0.5 * self.volatility * self.volatility / (4.0 * half_sinh * half_sinh),
            convection: self.residual_drift() / (2.0 * libm::sinh(dy)),
            rate: self.rate,
        }
    }

    /// The factor turning a node's `exp(y)` into its stock price at `tau` years before expiry.
    fn stock_factor(&self, tau: f64) -> f64 {
        libm::exp(-self.grid.shift * tau)
    }

    fn exercise_value(&self, stock: f64) -> f64 {
        payoff(self.problem.kind, stock, self.problem.strike)
    }

    /// The option's limit value deep in or out of the money at `tau` years before expiry, used
    /// beyond the grid's edges: its discounted forward intrinsic value, and for an American option
    /// at least its exercise value.
    fn edge_value(&self, tau: f64, stock: f64) -> f64 {
        let problem = self.problem;
        // Dividends still to come before expiry are those whose instant is less than `tau` before
        // expiry, each `tau - dividend_tau` years from this instant. A stock cannot pay out more
        // than it is worth, so the forward is floored at zero.
        let pending = problem
            .dividends
            .iter()
            .map(|&(time, amount)| (problem.expiry - time, amount))
            .filter(|&(dividend_tau, _)| dividend_tau < tau)
            .map(|(dividend_tau, amount)| (tau - dividend_tau, amount));
        let forward =
            discounted_forward(stock, tau, self.rate, problem.dividend_yield, pending).max(0.0);
        let strike = problem.strike * libm::exp(-self.rate * tau);
        let european = match problem.kind {
            OptionKind::Call => (forward - strike).max(0.0),
            OptionKind::Put => (strike - forward).max(0.0),
        };
        if problem.american {
            european.max(self.exercise_value(stock))
        } else {
            european
        }
    }

    /// The option's value when the stock is worth nothing at `tau` years before expiry: nothing
    /// for a call; for a European put the strike at expiry, discounted; for an American put the
    /// larger of that and the strike now (with a negative rate the strike at expiry is worth more,
    /// so the holder waits).
    fn value_at_zero(&self, tau: f64) -> f64 {
        let strike = self.problem.strike;
        match self.problem.kind {
            OptionKind::Call => 0.0,
            OptionKind::Put => {
                let held = strike * libm::exp(-self.rate * tau);
                if self.problem.american {
                    held.max(strike)
                } else {
                    held
                }
            }
        }
    }

    /// Whether every step's implicit matrix keeps its diagonal larger than its off-diagonals'
    /// total, as far as the time step decides it.
    ///
    /// The implicit weight is `dt/2` in a Crank-Nicolson step and in a damped half step alike
    /// ([`Operator::implicit_matrix`]), so the diagonal is `1 + dt/2·(2D + r)` and the
    /// off-diagonals total `dt·D`, with `D` the diffusion weight. The diagonal is the larger
    /// exactly while `1 + dt·r/2 > 0`: always for a non-negative rate, and for a negative one while
    /// `dt·|r| < 2`. At `dt·r = -2` the step's discount factor for a value that does not vary in
    /// the stock, `(1 - dt·r/2) / (1 + dt·r/2)`, is singular, and beyond it negative, so the solve
    /// has no meaning. The off-diagonals' signs are the grid's concern, not the time step's: its
    /// shift keeps them non-positive at the volatility it was laid out for, and the matrix is then
    /// an M-matrix. (A Crank-Nicolson step's explicit half is not monotone when `dt` exceeds
    /// about `dy²/σ²`, as on the default grid; the damped steps at expiry deal with that.)
    fn steps_keep_diagonal_dominance(&self) -> bool {
        self.grid
            .segments
            .iter()
            .all(|segment| 1.0 + 0.5 * segment.dt * self.rate > 0.0)
    }

    /// The model-free bounds on the option's price at valuation, at this solve's rate, as
    /// `(lower, upper)`.
    ///
    /// The lower bound is the discounted forward intrinsic value, and for an American option at
    /// least the exercise value. A stock pays at most what it is worth, so its discounted forward
    /// lies between the one with every dividend paid in full and the one with none paid: a call's
    /// bound takes the first, a put's the second, so neither bound assumes a dividend the stock
    /// may not pay. The upper bound is [`price_ceiling`], the one the implied-volatility search
    /// checks a quote against.
    fn price_bounds(&self) -> (f64, f64) {
        let problem = self.problem;
        let (spot, expiry) = (problem.spot, problem.expiry);
        let discounted_strike = problem.strike * libm::exp(-self.rate * expiry);
        let undivided = spot * libm::exp(-problem.dividend_yield * expiry);
        let european = match problem.kind {
            OptionKind::Call => {
                let dividends = problem.dividends.iter().copied();
                let forward =
                    discounted_forward(spot, expiry, self.rate, problem.dividend_yield, dividends);
                forward.max(0.0) - discounted_strike
            }
            OptionKind::Put => discounted_strike - undivided,
        };
        let exercise = if problem.american {
            self.exercise_value(spot)
        } else {
            0.0
        };
        let upper = price_ceiling(
            problem.kind,
            problem.american,
            spot,
            problem.strike,
            expiry,
            self.rate,
            problem.dividend_yield,
        );
        // `f64::max` drops a NaN, so the lower bound is never NaN. One arises only from `inf -
        // inf`, when the upper bound is infinite too, and `within_bounds` refuses that.
        (european.max(exercise).max(0.0), upper)
    }

    /// Whether `price` lies within [`price_bounds`](Self::price_bounds), give or take
    /// [`BOUND_TOLERANCE`] of the upper bound for the grid's error. False for a NaN price or an
    /// upper bound that is not finite, so a meaningless result is never let through.
    fn within_bounds(&self, price: f64) -> bool {
        let (lower, upper) = self.price_bounds();
        let slack = BOUND_TOLERANCE * upper;
        upper.is_finite() && price >= lower - slack && price <= upper + slack
    }

    fn solve(&self) -> Valuation {
        let grid = self.grid;
        let n = grid.len() - 1;
        let operator = self.operator();

        // At expiry the value is the payoff, and the stock price at each node is exp(y).
        let mut values: Vec<f64> = grid
            .exp_y
            .iter()
            .map(|&stock| self.exercise_value(stock))
            .collect();
        let mut scratch = Scratch::new(n);

        let mut tau = 0.0;
        let mut steps_taken = 0;
        for &Segment {
            stop,
            steps,
            dt,
            dividend,
        } in &grid.segments
        {
            let mut start = tau;
            for step in 1..=steps {
                // The last step lands exactly on the stop, so rounding never skips the dividend
                // or the valuation instant.
                let next = if step == steps {
                    stop
                } else {
                    tau + dt * step as f64
                };
                // Every step of the segment is given the same length, `dt`, so they share one
                // factored matrix (a damped half step's implicit weight, 1·dt/2, equals Crank-
                // Nicolson's 0.5·dt). The times still land exactly on the stops.
                if steps_taken < self.model.damping_steps {
                    let middle = 0.5 * (start + next);
                    self.advance(&mut values, &mut scratch, &operator, 1.0, 0.5 * dt, middle);
                    self.advance(&mut values, &mut scratch, &operator, 1.0, 0.5 * dt, next);
                } else {
                    self.advance(&mut values, &mut scratch, &operator, 0.5, dt, next);
                }
                steps_taken += 1;
                start = next;
            }
            tau = stop;
            if let Some(amount) = dividend {
                self.pay_dividend(&mut values, &mut scratch.jumped, tau, amount);
            }
        }

        self.read_spot(&values)
    }

    /// Whether the region where early exercise is optimal can split in two at this solve's rate,
    /// so that the Brennan-Schwartz floor alone is not exact.
    ///
    /// It can only when the rate and the yield are both negative and the carry favours holding
    /// the option deep in the money: a put with `q < r < 0`, or a call with `r < q < 0` (the
    /// put's case with the rate and the yield swapped, by put-call symmetry). Otherwise the region
    /// is one interval at the in-the-money end, or empty.
    fn exercise_region_can_split(&self) -> bool {
        let rate = self.rate;
        let dividend_yield = self.problem.dividend_yield;
        match self.problem.kind {
            OptionKind::Put => dividend_yield < rate && rate < 0.0,
            OptionKind::Call => rate < dividend_yield && dividend_yield < 0.0,
        }
    }

    /// One theta-scheme step to `tau` of length `dt` (`theta` 1 is implicit, 0.5 Crank-Nicolson),
    /// with the early-exercise floor.
    fn advance(
        &self,
        values: &mut [f64],
        scratch: &mut Scratch,
        operator: &Operator,
        theta: f64,
        dt: f64,
        tau: f64,
    ) {
        let n = values.len() - 1;
        let explicit = (1.0 - theta) * dt;
        let implicit = theta * dt;
        let factor = self.stock_factor(tau);
        let low = self.edge_value(tau, self.grid.exp_y[0] * factor);
        let high = self.edge_value(tau, self.grid.exp_y[n] * factor);
        let (to_lower, to_self, to_upper) = operator.weights();

        // Right-hand side over the interior nodes 1..n-1.
        let rhs = &mut scratch.rhs;
        for node in 1..n {
            let applied =
                to_lower * values[node - 1] + to_upper * values[node + 1] - to_self * values[node];
            rhs[node - 1] = values[node] + explicit * applied;
        }
        rhs[0] += implicit * to_lower * low;
        rhs[n - 2] += implicit * to_upper * high;

        let american = self.problem.american;
        if american {
            for (exercise, &exp_y) in scratch.exercise.iter_mut().zip(&self.grid.exp_y) {
                *exercise = self.exercise_value(exp_y * factor);
            }
        }
        let matrix = operator.implicit_matrix(implicit);
        // The Brennan-Schwartz floor inside the solve is exact where the exercise region is one
        // interval at the grid's in-the-money end. Where it can split, policy iteration corrects
        // the result, from the right-hand side kept before the solve overwrites it.
        let correct = american && self.exercise_region_can_split();
        if correct {
            scratch.policy.keep_rhs(rhs);
        }
        let factorization = &mut scratch.factorization;
        factorization.refresh(matrix, self.problem.kind);
        factorization.solve(rhs, american.then_some(&scratch.exercise[1..n]));
        if correct {
            scratch.policy.solve(matrix, &scratch.exercise[1..n], rhs);
        }

        values[0] = low;
        values[n] = high;
        values[1..n].copy_from_slice(&rhs[..n - 1]);
    }

    /// Steps back across an ex-dividend instant at `tau`: the value just before is the value just
    /// after at the stock price less the dividend, then the early-exercise floor.
    fn pay_dividend(&self, values: &mut [f64], jumped: &mut [f64], tau: f64, amount: f64) {
        let grid = self.grid;
        let n = values.len() - 1;
        let factor = self.stock_factor(tau);
        for (node, slot) in jumped.iter_mut().enumerate() {
            let stock = grid.exp_y[node] * factor;
            let after = stock - amount;
            let mut value = if after <= 0.0 {
                self.value_at_zero(tau)
            } else {
                let position = (libm::log(after) + grid.shift * tau - grid.y_min) / grid.dy;
                if position < 0.0 {
                    self.edge_value(tau, after)
                } else {
                    // `after < stock`, so the position never passes this node; the clamp only
                    // guards the last interval against rounding.
                    let lower = index_below(position).min(n - 1);
                    let weight = position - lower as f64;
                    (1.0 - weight) * values[lower] + weight * values[lower + 1]
                }
            };
            if self.problem.american {
                value = value.max(self.exercise_value(stock));
            }
            *slot = value;
        }
        values.copy_from_slice(jumped);
    }

    /// Reads price, delta, gamma and theta at the spot from the solution at the valuation instant.
    fn read_spot(&self, values: &[f64]) -> Valuation {
        let problem = self.problem;
        let grid = self.grid;
        let n = values.len() - 1;
        let y_spot = libm::log(problem.spot) + grid.shift * problem.expiry;

        // A natural cubic spline through every node, read on the interval holding the spot. Its
        // value and first two derivatives are continuous across nodes, so price, delta and gamma
        // move smoothly as the spot crosses one; a cubic through only the four nearest nodes
        // switched stencil there, and delta stepped. Zero curvature at the grid's edges is wrong
        // for the option, but the error it starts shrinks by about 3.7 times a node inward. The
        // spot is at least a seventh of the grid from either edge (a third without dividends), so
        // on the default grid it is lost below rounding there; on a grid of a few dozen steps some
        // remains, but such a grid is far from converged anyway.
        let position = (y_spot - grid.y_min) / grid.dy;
        let node = index_below(position).min(n - 1);
        let u = position - node as f64;
        let curvature = natural_spline_curvatures(values);
        let (at, after) = (values[node], values[node + 1]);
        let (curve_at, curve_after) = (curvature[node], curvature[node + 1]);
        let w = 1.0 - u;
        let value = w * at
            + u * after
            + ((w * w - 1.0) * w * curve_at + (u * u - 1.0) * u * curve_after) / 6.0;
        let d_du =
            after - at + ((3.0 * u * u - 1.0) * curve_after - (3.0 * w * w - 1.0) * curve_at) / 6.0;
        let d_dy = d_du / grid.dy;
        let d2_dy2 = (w * curve_at + u * curve_after) / (grid.dy * grid.dy);

        let spot = problem.spot;
        let delta = d_dy / spot;
        let gamma = (d2_dy2 - d_dy) / (spot * spot);

        // Where immediate exercise is optimal the value is the exercise value, which does not
        // change with time. Inside that region the solve leaves each node at its exercise value,
        // so the spot is inside it when both nodes around it are: the valuation is then the
        // exercise value's own, free of the spline's interpolation error. Where the spot is only
        // at the region's edge, its price is the exercise value (the spline's last-digit error
        // around it dropped) and theta zero. Elsewhere the price is floored at zero (and an
        // American option's at its exercise value) and the Black-Scholes equation gives theta
        // from the others.
        let intrinsic = self.exercise_value(spot);
        let tolerance = EXERCISE_TOLERANCE * problem.strike;
        let factor = self.stock_factor(problem.expiry);
        // Out of the money the value and the exercise value are both about zero, so only a node
        // in the money counts.
        let exercised = |node: usize| {
            let exercise = self.exercise_value(grid.exp_y[node] * factor);
            exercise > 0.0 && values[node] - exercise <= tolerance
        };
        if problem.american && exercised(node) && exercised(node + 1) {
            let exercise_delta = match problem.kind {
                OptionKind::Call => 1.0,
                OptionKind::Put => -1.0,
            };
            return Valuation {
                price: intrinsic,
                delta: exercise_delta,
                gamma: 0.0,
                theta: 0.0,
            };
        }
        let exercising = problem.american && value - intrinsic <= tolerance;
        let (price, theta) = if exercising {
            (intrinsic, 0.0)
        } else {
            let price = value.max(0.0);
            let theta = self.rate * price
                - (self.rate - problem.dividend_yield) * spot * delta
                - 0.5 * self.volatility * self.volatility * spot * spot * gamma;
            (price, theta)
        };

        Valuation {
            price,
            delta,
            gamma,
            theta,
        }
    }
}

/// One stretch of the backward solve, from the previous segment's end (or expiry) to `stop`.
#[derive(Debug, Clone, Copy)]
struct Segment {
    /// Where the segment ends, in years before expiry.
    stop: f64,
    /// Its time steps, all of length `dt`.
    steps: usize,
    /// The length of each of its steps, in years.
    dt: f64,
    /// The cash dividend paid at `stop`, or `None` at the valuation instant.
    dividend: Option<f64>,
}

/// The share of the upper no-arbitrage bound by which a solved price may pass either bound before
/// it is refused. It absorbs the grid's error on a coarse grid; a result outside it is not an
/// inaccurate price but a meaningless one.
const BOUND_TOLERANCE: f64 = 1e-2;

/// How close to its exercise value, relative to the strike, an American option's price must be
/// for it to count as being exercised (theta zero).
const EXERCISE_TOLERANCE: f64 = 1e-12;

/// Reusable buffers for one solve.
struct Scratch {
    rhs: Vec<f64>,
    factorization: Factorization,
    policy: PolicyIteration,
    jumped: Vec<f64>,
    exercise: Vec<f64>,
}

impl Scratch {
    fn new(n: usize) -> Self {
        Self {
            rhs: vec![0.0; n - 1],
            factorization: Factorization::new(n - 1),
            policy: PolicyIteration::default(),
            jumped: vec![0.0; n + 1],
            exercise: vec![0.0; n + 1],
        }
    }
}

/// Solves one step's early-exercise problem exactly, whatever the shape of the exercise region.
///
/// The problem is a linear complementarity problem: find `v` with `v >= floor`, `M v >= rhs`, and
/// equality in one of the two at every row. Policy iteration guesses which rows are exercised
/// (`v = floor`) and which hold the equation (`M v = rhs`), solves that linear system, and
/// re-chooses each row as the one whose constraint is the tighter. For a matrix with a positive
/// diagonal, non-positive off-diagonals and strict diagonal dominance
/// ([`Tridiagonal::is_dominant_m_matrix`]), every policy's system is solvable and the iterates
/// fall monotonically, so it reaches the exact solution in finitely many iterations: one or two
/// from the Brennan-Schwartz result it starts from, in practice. The fitted operator gives such a
/// matrix at the volatility and rate the grid was built for whenever `dt·|r| < 2`: the implicit
/// weight is `dt/2` (in a Crank-Nicolson step and in a damped half step alike), so the diagonal
/// `1 + dt/2·(2D + r)` exceeds the off-diagonals' total `dt·D` while `dt·r > -2`. A solve with a
/// longer step is refused before it starts ([`Solver::steps_keep_diagonal_dominance`]).
///
/// Where the matrix is still not a dominant M-matrix, two policies can cycle; the last iterate is
/// then kept.
///
/// Its buffers are sized on first use, so a solve that never needs it allocates nothing.
#[derive(Debug, Default)]
struct PolicyIteration {
    /// The right-hand side, kept before the Brennan-Schwartz solve overwrites it.
    rhs: Vec<f64>,
    /// Whether each row is exercised under the current policy.
    exercised: Vec<bool>,
    /// The forward sweep's coupling of each row to the next.
    ratios: Vec<f64>,
}

impl PolicyIteration {
    /// Keeps `rhs` for the next [`solve`](Self::solve).
    fn keep_rhs(&mut self, rhs: &[f64]) {
        self.rhs.clear();
        self.rhs.extend_from_slice(rhs);
    }

    /// Replaces `values`, a first guess (the Brennan-Schwartz result), with the exact solution
    /// for `matrix`, `floor` and the kept right-hand side.
    fn solve(&mut self, matrix: Tridiagonal, floor: &[f64], values: &mut [f64]) {
        let len = values.len();
        debug_assert_eq!(self.rhs.len(), len, "keep_rhs before solve");
        self.exercised.resize(len, false);
        self.ratios.resize(len, 0.0);
        self.choose(matrix, floor, values);
        // For a dominant M-matrix the bound guards only against rounding cycling between two
        // policies that tie, and has not been seen to bind: one or two iterations settle. Beyond
        // it policies can cycle for real. Either way the last iterate is kept.
        let mut settled = false;
        for _ in 0..len {
            self.solve_policy(matrix, floor, values);
            if !self.choose(matrix, floor, values) {
                settled = true;
                break;
            }
        }
        debug_assert!(
            settled || !matrix.is_dominant_m_matrix(),
            "policy iteration did not settle in {len} iterations on a dominant M-matrix {matrix:?}"
        );
    }

    /// Chooses each row's constraint for `values`: exercised where `v - floor` is below the
    /// equation's residual `(M v - rhs)`. Returns whether any row changed.
    fn choose(&mut self, matrix: Tridiagonal, floor: &[f64], values: &[f64]) -> bool {
        let len = values.len();
        let mut changed = false;
        for row in 0..len {
            let below = if row > 0 { values[row - 1] } else { 0.0 };
            let above = if row + 1 < len { values[row + 1] } else { 0.0 };
            let residual =
                matrix.lower * below + matrix.diagonal * values[row] + matrix.upper * above
                    - self.rhs[row];
            let exercised = values[row] - floor[row] < residual;
            changed |= exercised != self.exercised[row];
            self.exercised[row] = exercised;
        }
        changed
    }

    /// Solves the linear system of the current policy into `values` (the Thomas algorithm, with
    /// an exercised row read as `v = floor`).
    fn solve_policy(&mut self, matrix: Tridiagonal, floor: &[f64], values: &mut [f64]) {
        let len = values.len();
        let mut previous_ratio = 0.0;
        let mut previous_value = 0.0;
        for row in 0..len {
            let (lower, diagonal, upper, target) = if self.exercised[row] {
                (0.0, 1.0, 0.0, floor[row])
            } else {
                (matrix.lower, matrix.diagonal, matrix.upper, self.rhs[row])
            };
            let pivot = diagonal - lower * previous_ratio;
            previous_ratio = upper / pivot;
            previous_value = (target - lower * previous_value) / pivot;
            self.ratios[row] = previous_ratio;
            values[row] = previous_value;
        }
        for row in (0..len - 1).rev() {
            values[row] -= self.ratios[row] * values[row + 1];
        }
    }
}

/// The space operator `L V_i = diffusion·(V_{i+1} - 2V_i + V_{i-1}) + convection·(V_{i+1} -
/// V_{i-1}) - rate·V_i`, with fitted coefficients.
#[derive(Debug, Clone, Copy)]
struct Operator {
    diffusion: f64,
    convection: f64,
    rate: f64,
}

impl Operator {
    /// The operator's weights on a node's lower neighbour, on the node itself (taken away), and
    /// on its upper neighbour.
    fn weights(&self) -> (f64, f64, f64) {
        (
            self.diffusion - self.convection,
            2.0 * self.diffusion + self.rate,
            self.diffusion + self.convection,
        )
    }

    /// The matrix a theta-scheme step solves, `I - implicit·L`, for the step's implicit weight
    /// (`theta·dt`).
    fn implicit_matrix(&self, implicit: f64) -> Tridiagonal {
        let (to_lower, to_self, to_upper) = self.weights();
        Tridiagonal {
            lower: -implicit * to_lower,
            diagonal: 1.0 + implicit * to_self,
            upper: -implicit * to_upper,
        }
    }
}

/// A tridiagonal matrix with constant diagonals.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Tridiagonal {
    lower: f64,
    diagonal: f64,
    upper: f64,
}

impl Tridiagonal {
    /// Whether the matrix has non-positive off-diagonals and a diagonal larger than their total
    /// size: an M-matrix, by strict diagonal dominance. Policy iteration then settles in finitely
    /// many iterations.
    fn is_dominant_m_matrix(&self) -> bool {
        self.lower <= 0.0 && self.upper <= 0.0 && self.diagonal > -(self.lower + self.upper)
    }
}

/// A [`Tridiagonal`] matrix factored for the Thomas algorithm, in the elimination order of one
/// option kind.
///
/// The matrix depends only on the step length, which is the same for every step of a segment
/// between dividends, so the factorization is reused across steps and each solve needs no
/// division.
///
/// Elimination runs away from the exercise end, so that with a floor each unknown is floored as
/// the back substitution reaches it. That solves the early-exercise problem exactly when the
/// exercise region is one interval at the in-the-money end (Brennan-Schwartz). The back
/// substitution must start from that end: the high end for a call, the low end for a put, so a
/// put eliminates from the top down.
struct Factorization {
    /// The matrix and kind factored, or `None` before the first.
    factored: Option<(Tridiagonal, OptionKind)>,
    /// Whether elimination runs from the last row to the first (a put).
    reversed: bool,
    /// The coupling of a row to the row eliminated before it.
    to_previous: f64,
    /// `1 / pivot` for each elimination step.
    inverse_pivots: Vec<f64>,
    /// The coupling of each step's row to the next row, divided by its pivot.
    ratios: Vec<f64>,
}

impl Factorization {
    fn new(len: usize) -> Self {
        Self {
            factored: None,
            reversed: false,
            to_previous: 0.0,
            inverse_pivots: vec![0.0; len],
            ratios: vec![0.0; len],
        }
    }

    /// Factors `matrix` for `kind`, unless it is already the one factored.
    fn refresh(&mut self, matrix: Tridiagonal, kind: OptionKind) {
        if self.factored == Some((matrix, kind)) {
            return;
        }
        // `to_previous` couples a row to the row eliminated before it, `to_next` to the one
        // after.
        let (reversed, to_previous, to_next) = match kind {
            OptionKind::Call => (false, matrix.lower, matrix.upper),
            OptionKind::Put => (true, matrix.upper, matrix.lower),
        };
        // The first row has no row before it: a previous ratio of zero leaves its pivot the
        // diagonal exactly.
        let mut previous_ratio = 0.0;
        for (inverse_pivot, ratio) in self.inverse_pivots.iter_mut().zip(&mut self.ratios) {
            let pivot = matrix.diagonal - to_previous * previous_ratio;
            *inverse_pivot = 1.0 / pivot;
            *ratio = to_next / pivot;
            previous_ratio = *ratio;
        }
        self.factored = Some((matrix, kind));
        self.reversed = reversed;
        self.to_previous = to_previous;
    }

    /// Solves the factored system for `rhs`, in place, flooring each unknown at `floor` when
    /// given (see the type's docs).
    fn solve(&self, rhs: &mut [f64], floor: Option<&[f64]>) {
        let len = rhs.len();
        let reversed = self.reversed;
        let index = |step: usize| if reversed { len - 1 - step } else { step };
        let to_previous = self.to_previous;

        rhs[index(0)] *= self.inverse_pivots[0];
        for (step, inverse_pivot) in self.inverse_pivots[..len].iter().enumerate().skip(1) {
            let (row, previous) = (index(step), index(step - 1));
            rhs[row] = (rhs[row] - to_previous * rhs[previous]) * inverse_pivot;
        }

        let floored = |row: usize, value: f64| match floor {
            Some(floor) => value.max(floor[row]),
            None => value,
        };
        let last = index(len - 1);
        rhs[last] = floored(last, rhs[last]);
        for step in (0..len - 1).rev() {
            let (row, next) = (index(step), index(step + 1));
            rhs[row] = floored(row, rhs[row] - self.ratios[step] * rhs[next]);
        }
    }
}

/// The second derivatives, in grid units (`d²v/du²` with `u = y / dy`), of the natural cubic spline
/// through `values` at equally spaced nodes: zero at both ends, and inside
/// `m[i-1] + 4·m[i] + m[i+1] = 6·(v[i-1] - 2·v[i] + v[i+1])`, solved by the Thomas algorithm. The
/// matrix is strictly diagonally dominant, so every pivot is at least `4 - 1/(2 + √3) > 3.7`.
fn natural_spline_curvatures(values: &[f64]) -> Vec<f64> {
    let n = values.len() - 1;
    let mut curvature = vec![0.0; n + 1];
    // No inside row: the spline is the straight line through the nodes. This also keeps the
    // back-substitution's `n - 1` from underflowing.
    if n < 2 {
        return curvature;
    }
    // Forward elimination over the inside rows 1..n: `ratios[i]` is the eliminated upper
    // coefficient of row i, and `curvature[i]` holds its eliminated right-hand side.
    let mut ratios = vec![0.0; n];
    let mut previous_ratio = 0.0;
    for i in 1..n {
        let pivot = 4.0 - previous_ratio;
        let rhs = 6.0 * (values[i - 1] - 2.0 * values[i] + values[i + 1]);
        curvature[i] = (rhs - curvature[i - 1]) / pivot;
        ratios[i] = 1.0 / pivot;
        previous_ratio = ratios[i];
    }
    for i in (1..n - 1).rev() {
        curvature[i] -= ratios[i] * curvature[i + 1];
    }
    curvature
}

/// The solve's segments between ex-dividend instants, in the order it runs them (tau increasing):
/// each ex-dividend instant, latest first, then the valuation instant. They depend on neither the
/// volatility nor the rate, so every solve on one grid shares them.
fn segments(problem: &Problem, time_steps: usize) -> Vec<Segment> {
    let mut start = 0.0;
    problem
        .dividends
        .iter()
        .rev()
        .map(|&(time, amount)| (problem.expiry - time, Some(amount)))
        .chain(std::iter::once((problem.expiry, None)))
        .map(|(stop, dividend)| {
            let length = stop - start;
            let steps = segment_steps(length, problem.expiry, time_steps);
            start = stop;
            Segment {
                stop,
                steps,
                dt: length / steps as f64,
                dividend,
            }
        })
        .collect()
}

/// Steps for a segment of `length` out of an option life of `expiry`, so the whole life gets about
/// `time_steps`; at least one.
fn segment_steps(length: f64, expiry: f64, time_steps: usize) -> usize {
    index_below((time_steps as f64 * length / expiry).round()).max(1)
}

/// The grid index at or below a position in grid units; zero for a negative position.
// The saturating cast is the intent: see the comment in the body.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn index_below(position: f64) -> usize {
    // `as` saturates: a negative or NaN position gives 0, and the callers clamp the top.
    position.floor() as usize
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::black_scholes::{european_price, norm_cdf, norm_pdf};

    #[test]
    fn index_below_floors_and_saturates() {
        assert_eq!(index_below(2.7), 2);
        assert_eq!(index_below(3.0), 3);
        assert_eq!(index_below(-0.5), 0);
        assert_eq!(index_below(f64::NAN), 0);
    }
    use crate::inputs::CashDividend;
    use OptionExercise::{American, European};
    use OptionKind::{Call, Put};

    fn model() -> FiniteDifferenceModel {
        FiniteDifferenceModel::default()
    }

    /// Closed-form European price and Greeks, the oracle for the grid.
    fn closed_form(inputs: &OptionInputs, volatility: f64) -> (Valuation, f64, f64) {
        let (s, k, t, r, q) = (
            inputs.spot,
            inputs.strike,
            inputs.time_to_expiry,
            inputs.rate,
            inputs.dividend_yield,
        );
        let std_dev = volatility * t.sqrt();
        let d1 = ((s / k).ln() + (r - q) * t) / std_dev + 0.5 * std_dev;
        let d2 = d1 - std_dev;
        let (dq, dr) = ((-q * t).exp(), (-r * t).exp());
        let price = european_price(inputs.kind, s, k, t, r, q, volatility);
        let gamma = dq * norm_pdf(d1) / (s * std_dev);
        let vega = s * dq * norm_pdf(d1) * t.sqrt();
        let decay = -s * dq * norm_pdf(d1) * volatility / (2.0 * t.sqrt());
        let (delta, theta, rho) = match inputs.kind {
            Call => (
                dq * norm_cdf(d1),
                decay - r * k * dr * norm_cdf(d2) + q * s * dq * norm_cdf(d1),
                k * t * dr * norm_cdf(d2),
            ),
            Put => (
                -dq * norm_cdf(-d1),
                decay + r * k * dr * norm_cdf(-d2) - q * s * dq * norm_cdf(-d1),
                -k * t * dr * norm_cdf(-d2),
            ),
        };
        (
            Valuation {
                price,
                delta,
                gamma,
                theta,
            },
            vega,
            rho,
        )
    }

    fn assert_close(actual: f64, expected: f64, tolerance: f64, what: &str) {
        assert!(
            (actual - expected).abs() <= tolerance,
            "{what}: {actual} vs {expected} (tolerance {tolerance})"
        );
    }

    #[test]
    fn european_matches_closed_form() {
        let cases = [
            (Call, 100.0, 100.0, 0.5, 0.05, 0.0, 0.2),
            (Put, 100.0, 100.0, 0.5, 0.05, 0.0, 0.2),
            (Call, 100.0, 120.0, 1.0, 0.03, 0.02, 0.35),
            (Put, 100.0, 80.0, 0.25, 0.01, 0.015, 0.4),
            (Put, 50.0, 60.0, 2.0, -0.005, 0.0, 0.25),
            (Call, 100.0, 101.0, 2.0 / 365.0, 0.04, 0.0, 0.15),
        ];
        for (kind, s, k, t, r, q, v) in cases {
            let inputs = OptionInputs::new(kind, European, s, k, t, r).with_dividend_yield(q);
            let (expected, vega, rho) = closed_form(&inputs, v);
            let actual = model().value(&inputs, v).unwrap();
            let label = format!("{kind} S{s} K{k} T{t}");
            assert_close(
                actual.price,
                expected.price,
                2e-5 * s,
                &format!("{label} price"),
            );
            assert_close(
                actual.delta,
                expected.delta,
                2e-4,
                &format!("{label} delta"),
            );
            assert_close(
                actual.gamma,
                expected.gamma,
                2e-3 * expected.gamma.abs() + 1e-6,
                &format!("{label} gamma"),
            );
            assert_close(
                actual.theta,
                expected.theta,
                1e-2 * expected.theta.abs() + 1e-3,
                &format!("{label} theta"),
            );
            assert_close(
                model().vega(&inputs, v).unwrap(),
                vega,
                1e-3 * vega + 1e-4,
                &format!("{label} vega"),
            );
            assert_close(
                model().rho(&inputs, v).unwrap(),
                rho,
                1e-3 * rho.abs() + 1e-4,
                &format!("{label} rho"),
            );
        }
    }

    #[test]
    fn american_call_without_dividends_is_european() {
        // With no dividends and a non-negative rate a call is never exercised early.
        let inputs = OptionInputs::new(Call, American, 100.0, 95.0, 0.75, 0.05);
        let (expected, _, _) = closed_form(&inputs, 0.3);
        let actual = model().value(&inputs, 0.3).unwrap();
        assert_close(actual.price, expected.price, 2e-3, "price");
        assert_close(actual.delta, expected.delta, 2e-4, "delta");
    }

    #[test]
    fn american_put_carries_an_early_exercise_premium() {
        let american = OptionInputs::new(Put, American, 90.0, 100.0, 1.0, 0.08);
        let european = OptionInputs {
            exercise: European,
            ..american.clone()
        };
        let american_price = model().price(&american, 0.25).unwrap();
        let european_price = model().price(&european, 0.25).unwrap();
        assert!(
            american_price > european_price + 0.5,
            "{american_price} vs {european_price}"
        );
        assert!(american_price >= american.intrinsic_value());
    }

    #[test]
    fn american_put_reference_value() {
        // S = K = 50, r = 10%, sigma = 40%, 5 months: the converged value is 4.2842.
        let inputs = OptionInputs::new(Put, American, 50.0, 50.0, 5.0 / 12.0, 0.10);
        let price = model().price(&inputs, 0.4).unwrap();
        assert_close(price, 4.2842, 1e-3, "price");
    }

    #[test]
    fn american_put_call_symmetry() {
        // An American call (S, K, r, q) is worth the American put (K, S, q, r).
        let call =
            OptionInputs::new(Call, American, 100.0, 90.0, 1.0, 0.03).with_dividend_yield(0.07);
        let put =
            OptionInputs::new(Put, American, 90.0, 100.0, 1.0, 0.07).with_dividend_yield(0.03);
        let call_price = model().price(&call, 0.3).unwrap();
        let put_price = model().price(&put, 0.3).unwrap();
        assert_close(call_price, put_price, 2e-3, "symmetry");
        // The call is worth more than its European value: the high yield makes early exercise pay.
        let (european, _, _) = closed_form(
            &OptionInputs {
                exercise: European,
                ..call.clone()
            },
            0.3,
        );
        assert!(call_price > european.price + 0.1);
    }

    /// The value of a call with no yield and one cash dividend `amount` at `ex`, by quadrature
    /// over the stock price just before the ex-dividend instant. After it the call is European,
    /// so the value there is the closed form; an American call may also be exercised just before.
    fn one_dividend_call(inputs: &OptionInputs, ex: f64, amount: f64, volatility: f64) -> f64 {
        let (s, k, t, r) = (
            inputs.spot,
            inputs.strike,
            inputs.time_to_expiry,
            inputs.rate,
        );
        let american = inputs.exercise == American;
        let points = 8000;
        let (low, high) = (-10.0, 10.0);
        let h = (high - low) / points as f64;
        let mut sum = 0.0;
        for point in 0..=points {
            let z = low + point as f64 * h;
            let before =
                s * ((r - 0.5 * volatility * volatility) * ex + volatility * ex.sqrt() * z).exp();
            let after = before - amount;
            let held = if after > 0.0 {
                european_price(Call, after, k, t - ex, r, 0.0, volatility)
            } else {
                0.0
            };
            let value = if american { held.max(before - k) } else { held };
            let weight = if point == 0 || point == points {
                1.0
            } else if point % 2 == 1 {
                4.0
            } else {
                2.0
            };
            sum += weight * value * norm_pdf(z);
        }
        (-r * ex).exp() * sum * h / 3.0
    }

    #[test]
    fn one_cash_dividend_matches_quadrature() {
        let cases = [
            (American, 100.0, 100.0, 0.5, 0.25, 2.0),
            (European, 100.0, 100.0, 0.5, 0.25, 2.0),
            (American, 100.0, 90.0, 0.5, 0.45, 5.0),
            (European, 100.0, 90.0, 0.5, 0.45, 5.0),
            (American, 100.0, 110.0, 1.0, 0.1, 3.0),
        ];
        for (exercise, s, k, t, ex, amount) in cases {
            let inputs = OptionInputs::new(Call, exercise, s, k, t, 0.05)
                .with_dividends(vec![CashDividend::new(ex, amount)]);
            let expected = one_dividend_call(&inputs, ex, amount, 0.25);
            let actual = model().price(&inputs, 0.25).unwrap();
            assert_close(
                actual,
                expected,
                2e-3,
                &format!("{exercise} K{k} ex{ex} D{amount}"),
            );
        }
    }

    #[test]
    fn a_late_large_dividend_makes_early_exercise_pay() {
        let inputs = OptionInputs::new(Call, American, 100.0, 90.0, 0.5, 0.05)
            .with_dividends(vec![CashDividend::new(0.45, 5.0)]);
        let american = model().price(&inputs, 0.25).unwrap();
        let european = model()
            .price(
                &OptionInputs {
                    exercise: European,
                    ..inputs.clone()
                },
                0.25,
            )
            .unwrap();
        assert!(american > european + 0.5, "{american} vs {european}");
    }

    #[test]
    fn dividends_lower_calls_and_raise_puts() {
        let plain = OptionInputs::new(Call, American, 100.0, 100.0, 0.5, 0.03);
        let with_dividend = plain
            .clone()
            .with_dividends(vec![CashDividend::new(0.2, 1.5)]);
        assert!(model().price(&with_dividend, 0.3).unwrap() < model().price(&plain, 0.3).unwrap());
        let put = OptionInputs { kind: Put, ..plain };
        let put_with_dividend = OptionInputs {
            kind: Put,
            ..with_dividend
        };
        assert!(
            model().price(&put_with_dividend, 0.3).unwrap() > model().price(&put, 0.3).unwrap()
        );
    }

    #[test]
    fn dividends_outside_the_options_life_change_nothing() {
        let plain = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.03);
        let outside = plain.clone().with_dividends(vec![
            CashDividend::new(0.0, 1.0),
            CashDividend::new(-0.1, 1.0),
            CashDividend::new(0.5, 1.0),
            CashDividend::new(0.8, 1.0),
            CashDividend::new(0.2, 0.0),
        ]);
        assert_eq!(model().value(&outside, 0.3), model().value(&plain, 0.3));
    }

    #[test]
    fn dividends_at_one_instant_add_up() {
        let split =
            OptionInputs::new(Call, American, 100.0, 100.0, 0.5, 0.03).with_dividends(vec![
                CashDividend::new(0.2, 0.5),
                CashDividend::new(0.2, 1.0),
            ]);
        let summed = OptionInputs {
            dividends: vec![CashDividend::new(0.2, 1.5)],
            ..split.clone()
        };
        assert_eq!(model().value(&split, 0.3), model().value(&summed, 0.3));
    }

    #[test]
    fn a_dividend_larger_than_the_stock_leaves_it_worthless() {
        // The stock pays what it is worth and falls to zero: the call is worth only its
        // exercise before the ex-dividend instant, and the put is worth about the strike.
        let call = OptionInputs::new(Call, American, 100.0, 50.0, 0.5, 0.0)
            .with_dividends(vec![CashDividend::new(0.25, 500.0)]);
        let call_value = model().value(&call, 0.3).unwrap();
        assert!(call_value.price >= 50.0 && call_value.price.is_finite());
        let put = OptionInputs { kind: Put, ..call };
        let put_price = model().price(&put, 0.3).unwrap();
        assert_close(put_price, 50.0, 1e-6, "put");
    }

    #[test]
    fn deep_in_the_money_put_is_exercised_now() {
        // Inside the exercise region the option is its exercise value: K - S, delta -1, no gamma
        // and no time decay. A long life and a high volatility give a wide grid, whose spline read
        // of the exercise value errs in the ninth digit; the valuation must not carry that.
        for (spot, expiry, volatility) in [(50.0, 0.05, 0.2), (50.0, 0.5, 0.3), (70.0, 0.5, 0.3)] {
            let inputs = OptionInputs::new(Put, American, spot, 100.0, expiry, 0.05);
            let valuation = model().value(&inputs, volatility).unwrap();
            let expected = Valuation {
                price: 100.0 - spot,
                delta: -1.0,
                gamma: 0.0,
                theta: 0.0,
            };
            assert_eq!(valuation, expected, "S {spot} T {expiry} vol {volatility}");
        }
    }

    #[test]
    fn a_puts_time_value_rises_from_zero_at_the_exercise_boundary() {
        // Below the boundary the put is exercised: worth K - S exactly, delta -1. Just above it,
        // its time value starts from zero; the grid cell that holds the boundary is valued from
        // the solution, not counted as exercised, or the time value would jump there.
        for (expiry, volatility) in [(0.5, 0.3), (0.25, 0.2), (1.0, 0.4)] {
            let value = |spot: f64| {
                let inputs = OptionInputs::new(Put, American, spot, 100.0, expiry, 0.05);
                model().value(&inputs, volatility).unwrap()
            };
            let (mut exercised, mut held) = (40.0, 100.0);
            assert_eq!(value(exercised).delta, -1.0);
            assert!(value(held).delta > -1.0);
            while held - exercised > 1e-9 {
                let middle = 0.5 * (exercised + held);
                if value(middle).delta == -1.0 {
                    exercised = middle;
                } else {
                    held = middle;
                }
            }
            // Measured exactly zero; counting the boundary's cell as exercised gives about 1e-3.
            let time_value = value(held).price - (100.0 - held);
            assert!(
                time_value.abs() <= 1e-9,
                "T {expiry} vol {volatility}: time value {time_value} just above {held}"
            );
        }
    }

    #[test]
    fn far_out_of_the_money_american_options_have_no_delta() {
        // Out of the money the value and the exercise value are both about zero: that is not
        // the exercise region, and delta stays about zero.
        let cases = [
            (Put, 200.0, 0.05, 0.2),
            (Put, 300.0, 1.0, 0.1),
            (Call, 50.0, 0.05, 0.2),
            (Call, 40.0, 0.25, 0.2),
        ];
        for (kind, spot, expiry, volatility) in cases {
            let inputs = OptionInputs::new(kind, American, spot, 100.0, expiry, 0.05);
            let valuation = model().value(&inputs, volatility).unwrap();
            let label = format!("{kind} S {spot} T {expiry} vol {volatility}");
            assert_close(valuation.price, 0.0, 1e-9, &label);
            assert_close(valuation.delta, 0.0, 1e-6, &label);
            assert_close(valuation.theta, 0.0, 1e-6, &label);
        }
    }

    #[test]
    fn inputs_beyond_the_grids_range_are_refused() {
        // Valid but extreme: the grid's stock prices would overflow, underflow or coincide.
        let base = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.05);
        let long = OptionInputs {
            time_to_expiry: 1e8,
            ..base.clone()
        };
        let instant = OptionInputs {
            time_to_expiry: 1e-320,
            ..base.clone()
        };
        for (inputs, volatility) in [
            (&base, 1e-300),
            (&base, 1e200),
            (&long, 0.2),
            (&instant, 0.2),
        ] {
            let label = format!("T {} vol {volatility}", inputs.time_to_expiry);
            for result in [
                model()
                    .value(inputs, volatility)
                    .map(|valuation| valuation.price),
                model().vega(inputs, volatility),
                model().rho(inputs, volatility),
            ] {
                assert!(
                    matches!(
                        result,
                        Err(PricingError::OutsideModelRange {
                            reason: ModelRangeReason::UnrepresentableGrid
                        })
                    ),
                    "{label}: {result:?}"
                );
            }
        }

        // A grid that is representable and steps short enough for the rate, but a rate so negative
        // that the solve overflows.
        let overflowing = OptionInputs {
            rate: -1450.0,
            ..base.clone()
        };
        let result = FiniteDifferenceModel::new(DEFAULT_SPACE_STEPS, 2000)
            .unwrap()
            .value(&overflowing, 0.2);
        assert!(
            matches!(
                result,
                Err(PricingError::OutsideModelRange {
                    reason: ModelRangeReason::NonFiniteResult
                })
            ),
            "{result:?}"
        );
    }

    #[test]
    fn delta_and_theta_match_bumped_prices() {
        let inputs = OptionInputs::new(Put, American, 100.0, 105.0, 0.4, 0.04)
            .with_dividends(vec![CashDividend::new(0.2, 1.0)]);
        let volatility = 0.3;
        let valuation = model().value(&inputs, volatility).unwrap();

        let at_spot = |spot: f64| {
            model()
                .price(
                    &OptionInputs {
                        spot,
                        ..inputs.clone()
                    },
                    volatility,
                )
                .unwrap()
        };
        let bump = 0.5;
        let delta = (at_spot(100.0 + bump) - at_spot(100.0 - bump)) / (2.0 * bump);
        let gamma =
            (at_spot(100.0 + bump) - 2.0 * valuation.price + at_spot(100.0 - bump)) / (bump * bump);
        assert_close(valuation.delta, delta, 2e-3, "delta");
        assert_close(valuation.gamma, gamma, 2e-3, "gamma");

        // A day passes: the dividend and expiry are a day nearer.
        let day = 1.0 / 365.0;
        let later = OptionInputs {
            time_to_expiry: inputs.time_to_expiry - day,
            dividends: vec![CashDividend::new(0.2 - day, 1.0)],
            ..inputs.clone()
        };
        let theta = (model().price(&later, volatility).unwrap() - valuation.price) / day;
        assert_close(valuation.theta, theta, 0.03 * theta.abs(), "theta");
    }

    #[test]
    fn a_put_with_a_yield_below_a_negative_rate_keeps_its_early_exercise_value() {
        // q < r < 0: the put's exercise region can split, and each step is solved by policy
        // iteration.
        let american =
            OptionInputs::new(Put, American, 100.0, 105.0, 1.0, -0.01).with_dividend_yield(-0.03);
        let european = OptionInputs {
            exercise: European,
            ..american.clone()
        };
        let american_price = model().price(&american, 0.2).unwrap();
        let european_price = model().price(&european, 0.2).unwrap();
        assert!(american_price.is_finite());
        // Early exercise is worth about 0.17 here: the floor is applied, not skipped.
        assert!(
            american_price > european_price + 0.1,
            "{american_price} vs {european_price}"
        );
        assert!(american_price >= american.intrinsic_value());
    }

    #[test]
    fn a_split_exercise_region_is_solved_exactly_for_both_kinds() {
        // q < r < 0 for the put, r < q < 0 for the call (the put's case by put-call symmetry):
        // both regions can split. Here the put's spot sits at the lower end of its exercise
        // band, where the Brennan-Schwartz floor alone leaves each default-grid price about 1e-4
        // below a fine grid's; with policy iteration the gap is under 3e-5.
        let fine = FiniteDifferenceModel::new(1600, 800).unwrap();
        let put =
            OptionInputs::new(Put, American, 50.0, 100.0, 1.0, -0.02).with_dividend_yield(-0.04);
        let call =
            OptionInputs::new(Call, American, 100.0, 50.0, 1.0, -0.04).with_dividend_yield(-0.02);
        for (label, inputs) in [("put", put), ("call", call)] {
            let reference = fine.price(&inputs, 0.3).unwrap();
            let price = model().price(&inputs, 0.3).unwrap();
            assert_close(price, reference, 6e-5, label);
        }
    }

    #[test]
    fn puts_with_two_exercise_boundaries_match_published_prices() {
        // q < r < 0, strike 100. The reference prices come from another scheme (TR-BDF2, each step
        // solved exactly by policy iteration) and are published to three decimals. At the longest
        // life of each set the two boundaries have met, so early exercise only starts to pay later
        // in the option's life.
        //
        // Both spots lie above the exercise region, so this checks the prices, not the correction
        // the second boundary needs: `a_split_exercise_region_is_solved_exactly_for_both_kinds`
        // covers that.
        let cases = [
            // (volatility, rate, yield, years, spot, European, American)
            (0.08, -0.005, -0.01, 10.0, 100.0, 8.368, 8.598),
            (0.08, -0.005, -0.01, 10.0, 120.0, 2.886, 2.952),
            (0.08, -0.005, -0.01, 15.0, 100.0, 9.988, 10.287),
            (0.08, -0.005, -0.01, 15.0, 120.0, 4.295, 4.410),
            (0.08, -0.005, -0.01, 20.0, 100.0, 11.337, 11.684),
            (0.08, -0.005, -0.01, 20.0, 120.0, 5.527, 5.687),
            (0.22, -0.01, -0.03, 3.0, 100.0, 13.062, 13.321),
            (0.22, -0.01, -0.03, 3.0, 120.0, 6.979, 7.102),
            (0.22, -0.01, -0.03, 5.0, 100.0, 16.405, 16.763),
            (0.22, -0.01, -0.03, 5.0, 120.0, 10.312, 10.525),
            (0.22, -0.01, -0.03, 7.0, 100.0, 19.082, 19.494),
            (0.22, -0.01, -0.03, 7.0, 120.0, 13.035, 13.315),
        ];
        let fine = FiniteDifferenceModel::new(1600, 800).unwrap();
        for (volatility, rate, dividend_yield, years, spot, european, american) in cases {
            for (exercise, expected) in [(European, european), (American, american)] {
                let inputs = OptionInputs::new(Put, exercise, spot, 100.0, years, rate)
                    .with_dividend_yield(dividend_yield);
                let price = fine.price(&inputs, volatility).unwrap();
                let label = format!("{exercise} vol {volatility}, {years} y, spot {spot}");
                // The published rounding, plus what either grid is still off by.
                assert_close(price, expected, 1.5e-3, &label);
            }
        }
    }

    #[test]
    fn an_american_price_has_no_seam_where_the_exercise_region_can_start_to_split() {
        // Each case gives the exact solution of the same discrete problem, so the price does not
        // jump where the case changes: across q = 0 at a positive rate, across r = 0 for a put
        // with a negative yield, and across q = 0 for a call with a negative rate.
        let cases = [
            (Put, 101.0, 30.0, 0.04, false),
            (Put, 90.0, 30.0, 0.04, false),
            (Put, 101.0, 365.0, 0.04, false),
            (Call, 101.0, 30.0, 0.04, false),
            (Call, 110.0, 365.0, 0.04, false),
            (Put, 101.0, 365.0, -0.01, true),
            (Call, 105.0, 365.0, -0.01, false),
        ];
        // Strikes avoid the spot: when the strike equals the spot and q = 0, the spot sits
        // exactly on a grid node, and the delta read from the grid can step by about 1e-6 for a
        // one-ulp change in the spot's position.
        for (kind, strike, days, other, crosses_rate) in cases {
            // `other` is the input held fixed: the rate when the yield crosses zero, the yield
            // when the rate does.
            let inputs = |x: f64| {
                let (rate, dividend_yield) = if crosses_rate { (x, other) } else { (other, x) };
                OptionInputs::new(kind, American, 100.0, strike, days / 365.0, rate)
                    .with_dividend_yield(dividend_yield)
            };
            let below = model().greeks(&inputs(-1e-12), 0.3).unwrap();
            let at = model().greeks(&inputs(0.0), 0.3).unwrap();
            let label = format!("{kind} K{strike} {days} d, crosses rate {crosses_rate}");
            assert_close(below.price, at.price, 1e-9, &format!("{label} price"));
            assert_close(below.delta, at.delta, 1e-9, &format!("{label} delta"));
            assert_close(below.rho, at.rho, 1e-6, &format!("{label} rho"));
        }
    }

    #[test]
    fn rho_is_smooth_where_its_rate_bumps_straddle_zero() {
        // At |r| < RATE_BUMP the two bumped solves fall on either side of r = 0, where a put
        // with a negative yield changes case. Rho there stays in line with rho either side.
        let rho = |rate: f64| {
            let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 1.0, rate)
                .with_dividend_yield(-0.01);
            model().greeks(&inputs, 0.3).unwrap().rho
        };
        let (below, at, above) = (rho(-2e-4), rho(0.0), rho(2e-4));
        assert_close(at, 0.5 * (below + above), 5e-3, "rho at r = 0");
    }

    #[test]
    fn policy_iteration_solves_a_problem_whose_exercise_rows_are_in_the_middle() {
        // Exercise is worth taking only in the middle rows, so the rows either side hold the
        // equation: the shape the Brennan-Schwartz floor cannot solve from either end.
        let matrix = Tridiagonal {
            lower: -1.0,
            diagonal: 2.5,
            upper: -1.0,
        };
        let floor = [0.0, 0.0, 0.0, 5.0, 5.0, 5.0, 0.0, 0.0, 0.0];
        let rhs = [0.1; 9];
        let residual = |values: &[f64], row: usize| {
            let below = if row > 0 { values[row - 1] } else { 0.0 };
            let above = values.get(row + 1).copied().unwrap_or(0.0);
            matrix.lower * below + matrix.diagonal * values[row] + matrix.upper * above - rhs[row]
        };
        let complementary = |values: &[f64]| {
            (0..values.len()).all(|row| {
                let (gap, residual) = (values[row] - floor[row], residual(values, row));
                gap >= -1e-12 && residual >= -1e-12 && gap.min(residual).abs() <= 1e-12
            })
        };

        let mut brennan_schwartz = rhs;
        let mut factorization = Factorization::new(rhs.len());
        factorization.refresh(matrix, Put);
        factorization.solve(&mut brennan_schwartz, Some(&floor));
        assert!(!complementary(&brennan_schwartz), "{brennan_schwartz:?}");

        // From the Brennan-Schwartz result, and from a guess that exercises nothing at first
        // and so needs a second iteration.
        for start in [brennan_schwartz, [10.0; 9]] {
            let mut values = start;
            let mut policy = PolicyIteration::default();
            policy.keep_rhs(&rhs);
            policy.solve(matrix, &floor, &mut values);
            assert!(complementary(&values), "from {start:?}: {values:?}");
            assert_eq!(values[3..6], [5.0; 3]);
            assert!(
                values[..3]
                    .iter()
                    .chain(&values[6..])
                    .all(|&value| value > 0.0)
            );
        }
    }

    #[test]
    fn a_time_step_long_against_a_negative_rate_is_refused_and_solves_without_panicking() {
        // One step over six years at r = -40% (dt·|r| about 2.5) on 4 space steps: the step's
        // matrix is no longer an M-matrix, and policy iteration does not settle on this input.
        // The model refuses it before solving.
        let model = FiniteDifferenceModel::new(4, 1).unwrap();
        let inputs = OptionInputs::new(Call, American, 49.5039, 283.856, 6.2468, -0.40478)
            .with_dividend_yield(-0.11441);
        let volatility = 0.8527;
        assert_eq!(
            model.price(&inputs, volatility),
            Err(PricingError::OutsideModelRange {
                reason: ModelRangeReason::TimeStepTooLong
            })
        );
        // Solved anyway, the settle check must not fire where the matrix is not dominant.
        let problem = Problem::new(&inputs, volatility).unwrap();
        let grid = Grid::new(&problem, volatility, &model).unwrap();
        let solver = Solver {
            problem: &problem,
            grid: &grid,
            volatility,
            rate: problem.rate,
            model: &model,
        };
        assert!(!solver.steps_keep_diagonal_dominance());
        assert!(solver.solve().price.is_finite());
    }

    #[test]
    fn a_dominant_m_matrix_needs_non_positive_off_diagonals_and_a_strictly_larger_diagonal() {
        let dominant = |lower, diagonal, upper| {
            Tridiagonal {
                lower,
                diagonal,
                upper,
            }
            .is_dominant_m_matrix()
        };
        assert!(dominant(-1.0, 2.5, -1.0));
        assert!(dominant(0.0, 2.5, -1.0));
        assert!(dominant(-1.0, 2.5, 0.0));
        assert!(!dominant(-1.0, 2.0, -1.0));
        assert!(!dominant(-1.0, 1.5, -1.0));
        assert!(!dominant(0.1, 2.5, -1.0));
        assert!(!dominant(-1.0, 2.5, 0.1));
    }

    #[test]
    fn extreme_volatilities_stay_finite_and_bounded() {
        for volatility in [1e-7, 1e-3, 4.0] {
            for kind in [Call, Put] {
                for exercise in [American, European] {
                    let inputs = OptionInputs::new(kind, exercise, 100.0, 100.0, 2.0, 0.03)
                        .with_dividends(vec![CashDividend::new(1.0, 1.0)]);
                    let valuation = model().value(&inputs, volatility).unwrap();
                    let label = format!("{kind} {exercise} vol {volatility}");
                    assert!(
                        valuation.price.is_finite() && valuation.delta.is_finite(),
                        "{label}"
                    );
                    assert!(
                        valuation.price >= 0.0 && valuation.price <= 100.0,
                        "{label}"
                    );
                }
            }
        }
        // At almost no volatility the European call is its discounted forward intrinsic value.
        let call = OptionInputs::new(Call, European, 100.0, 90.0, 1.0, 0.05);
        let expected = 100.0 - 90.0 * (-0.05f64).exp();
        assert_close(
            model().price(&call, 1e-7).unwrap(),
            expected,
            1e-6,
            "zero-vol call",
        );
    }

    #[test]
    fn near_zero_volatility_follows_the_deterministic_path() {
        // With no volatility the stock grows at r and drops by each dividend; the American put is
        // worth its best discounted exercise along that path. Here that is just after the first
        // dividend: the drop is worth more than the interest on the strike.
        let (s, k, r) = (100.0, 115.0, 0.04);
        let dividends = [(0.1, 0.8), (0.35, 0.8)];
        let inputs = OptionInputs::new(Put, American, s, k, 0.5, r).with_dividends(
            dividends
                .iter()
                .map(|&(time, amount)| CashDividend::new(time, amount))
                .collect(),
        );
        let mut best = k - s;
        let mut stock = s;
        let mut previous = 0.0;
        for (time, amount) in dividends {
            stock = stock * (r * (time - previous)).exp() - amount;
            previous = time;
            best = best.max((-r * time).exp() * (k - stock));
        }
        assert!(best > k - s + 0.3, "{best}");
        for volatility in [1e-7, 1e-4] {
            let price = model().price(&inputs, volatility).unwrap();
            assert_close(price, best, 1e-5, &format!("vol {volatility}"));
        }
    }

    #[test]
    fn invalid_inputs_are_refused() {
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.03);
        for volatility in [0.0, -0.2, f64::NAN] {
            assert!(matches!(
                model().value(&inputs, volatility),
                Err(PricingError::InvalidInput {
                    name: "volatility",
                    ..
                })
            ));
            assert!(model().vega(&inputs, volatility).is_err());
            assert!(model().rho(&inputs, volatility).is_err());
        }
        let expired = OptionInputs {
            time_to_expiry: 0.0,
            ..inputs
        };
        assert!(matches!(
            model().value(&expired, 0.2),
            Err(PricingError::Expired { .. })
        ));
    }

    #[test]
    fn greeks_combine_the_valuation_vega_and_rho() {
        let inputs = OptionInputs::new(Call, American, 100.0, 100.0, 0.5, 0.03)
            .with_dividends(vec![CashDividend::new(0.3, 1.0)]);
        let greeks = model().greeks(&inputs, 0.25).unwrap();
        let valuation = model().value(&inputs, 0.25).unwrap();
        assert_eq!(greeks.price, valuation.price);
        assert_eq!(greeks.delta, valuation.delta);
        assert_eq!(greeks.gamma, valuation.gamma);
        assert_eq!(greeks.theta, valuation.theta);
        assert_eq!(greeks.vega, model().vega(&inputs, 0.25).unwrap());
        assert_eq!(greeks.rho, model().rho(&inputs, 0.25).unwrap());
        assert!(greeks.vega > 0.0);
    }

    #[test]
    fn results_scale_with_the_currency_unit() {
        // Quoting the stock, the strike and the dividends in a unit λ times smaller multiplies
        // the price, delta's numerator and theta by λ and gamma by 1/λ: the model has no scale of
        // its own. Tolerances such as the exercise test's must therefore be relative to the
        // strike. Covers a put near the money, a call ahead of a large dividend and a put inside
        // its exercise region.
        let cases = [
            OptionInputs::new(Put, American, 101.0, 100.0, 0.25, 0.04)
                .with_dividend_yield(0.01)
                .with_dividends(vec![CashDividend::new(6.0 / 52.0, 0.75)]),
            OptionInputs::new(Call, American, 100.0, 95.0, 0.5, 0.03)
                .with_dividends(vec![CashDividend::new(0.4, 6.0)]),
            OptionInputs::new(Put, American, 60.0, 100.0, 0.5, 0.05),
        ];
        for inputs in cases {
            let base = model().value(&inputs, 0.3).unwrap();
            for scale in [1e-8, 1e8] {
                let mut scaled = inputs.clone();
                scaled.spot *= scale;
                scaled.strike *= scale;
                for dividend in &mut scaled.dividends {
                    dividend.amount *= scale;
                }
                let valuation = model().value(&scaled, 0.3).unwrap();
                let what = format!("{inputs:?} scaled by {scale}");
                let relative = |actual: f64, expected: f64| {
                    (actual - expected).abs() / expected.abs().max(f64::MIN_POSITIVE)
                };
                for (name, actual, expected) in [
                    ("price", valuation.price / scale, base.price),
                    ("delta", valuation.delta, base.delta),
                    ("gamma", valuation.gamma * scale, base.gamma),
                    ("theta", valuation.theta / scale, base.theta),
                ] {
                    // Measured at most about 1e-12; zero (inside the exercise region) stays zero.
                    assert!(
                        relative(actual, expected) <= 1e-10,
                        "{what}: {name} {actual} vs {expected}"
                    );
                }
            }
        }
    }

    #[test]
    fn results_are_pinned_to_the_bit() {
        // Bit-identical results are part of the contract: this pins a price, its Greeks and an
        // implied volatility to the bit. A change here means results changed, through this
        // crate's arithmetic or a `libm` release; it must be deliberate and noted in the
        // changelog.
        let inputs = OptionInputs::new(Put, American, 101.0, 100.0, 0.25, 0.04)
            .with_dividend_yield(0.01)
            .with_dividends(vec![CashDividend::new(6.0 / 52.0, 0.75)]);
        let greeks = model().greeks(&inputs, 0.3).unwrap();
        let volatility = crate::implied_volatility(
            &model(),
            &inputs,
            5.0,
            &crate::ImpliedVolatilityConfig::default(),
        )
        .unwrap();
        let bits = [
            greeks.price,
            greeks.delta,
            greeks.gamma,
            greeks.theta,
            greeks.vega,
            greeks.rho,
            volatility,
        ]
        .map(f64::to_bits);
        let expected: [u64; 7] = [
            0x4016_2814_c3be_0614,
            0xbfdc_b7bf_9397_a638,
            0x3f9b_511a_2504_e15d,
            0xc025_5442_d90b_969b,
            0x4033_d10e_265c_c9e8,
            0xc024_cc3c_822d_1fb4,
            0x3fd1_7555_1538_1f65,
        ];
        assert_eq!(bits, expected);
    }

    #[test]
    fn results_are_deterministic() {
        let inputs = OptionInputs::new(Put, American, 97.3, 100.0, 0.3, 0.04)
            .with_dividends(vec![CashDividend::new(0.1, 0.8)]);
        let first = model().greeks(&inputs, 0.27).unwrap();
        let second = model().greeks(&inputs, 0.27).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn configuration_is_validated_and_kept() {
        assert_eq!(
            FiniteDifferenceModel::new(3, 10),
            Err(FiniteDifferenceConfigError::TooFewSpaceSteps(3))
        );
        assert_eq!(
            FiniteDifferenceModel::new(10, 0),
            Err(FiniteDifferenceConfigError::NoTimeSteps)
        );
        for bad in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert!(matches!(
                model().with_std_devs(bad),
                Err(FiniteDifferenceConfigError::InvalidStdDevs(_))
            ));
        }
        let custom = FiniteDifferenceModel::new(MIN_SPACE_STEPS, 7)
            .unwrap()
            .with_damping_steps(0)
            .with_std_devs(6.0)
            .unwrap();
        assert_eq!(custom.space_steps(), MIN_SPACE_STEPS);
        assert_eq!(custom.time_steps(), 7);
        assert_eq!(custom.damping_steps(), 0);
        assert_eq!(custom.std_devs(), 6.0);

        let default = model();
        assert_eq!(default.space_steps(), DEFAULT_SPACE_STEPS);
        assert_eq!(default.time_steps(), DEFAULT_TIME_STEPS);
        assert_eq!(default.damping_steps(), DEFAULT_DAMPING_STEPS);
        assert_eq!(default.std_devs(), DEFAULT_STD_DEVS);

        // The smallest grid still prices.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, 0.03);
        assert!(custom.price(&inputs, 0.2).unwrap().is_finite());
    }

    #[test]
    fn damping_removes_oscillation_near_expiry() {
        // Plain Crank-Nicolson leaves the payoff's kink oscillating in gamma near expiry; the
        // damped start does not.
        let inputs = OptionInputs::new(Call, European, 100.0, 100.0, 1.0 / 365.0, 0.0);
        let (expected, _, _) = closed_form(&inputs, 0.2);
        let coarse_time = FiniteDifferenceModel::new(400, 4).unwrap();
        let damped = coarse_time.value(&inputs, 0.2).unwrap();
        let plain = coarse_time
            .with_damping_steps(0)
            .value(&inputs, 0.2)
            .unwrap();
        let damped_error = (damped.gamma - expected.gamma).abs();
        let plain_error = (plain.gamma - expected.gamma).abs();
        assert!(
            damped_error < 0.5 * plain_error,
            "{damped_error} vs {plain_error}"
        );
    }

    #[test]
    fn no_damping_starts_with_plain_crank_nicolson() {
        // With one time step, one damped step replaces Crank-Nicolson with two implicit half
        // steps; with none the step stays Crank-Nicolson, so the two prices differ.
        let inputs = OptionInputs::new(Call, European, 100.0, 100.0, 0.1, 0.04);
        let one_step = FiniteDifferenceModel::new(400, 1).unwrap();
        let plain = one_step.with_damping_steps(0).price(&inputs, 0.2).unwrap();
        let damped = one_step.with_damping_steps(1).price(&inputs, 0.2).unwrap();
        assert!((plain - damped).abs() > 1e-6, "{plain} vs {damped}");
    }

    #[test]
    fn linear_payoffs_are_priced_exactly() {
        // Every node of a deep in-the-money European option is in the money, so its value is
        // linear in the stock, and the fitted scheme is exact for the stock and for constants.
        // The grid's edges carry the same linear value, so any error there would show here. A
        // zero rate keeps the strike's leg constant: time steps only approximate its discounting.
        let (s, t, q) = (100.0, 0.75, 0.03);
        let call = OptionInputs::new(Call, European, s, 1.0, t, 0.0).with_dividend_yield(q);
        let put = OptionInputs::new(Put, European, s, 400.0, t, 0.0).with_dividend_yield(q);
        let forward = s * (-q * t).exp();
        let call_price = model().price(&call, 0.2).unwrap();
        assert_close(call_price, forward - 1.0, 1e-9, "call");
        let put_price = model().price(&put, 0.2).unwrap();
        assert_close(put_price, 400.0 - forward, 1e-9, "put");
    }

    /// Runs `check` on a solver for `inputs` at `volatility` on the default grid.
    fn with_solver(inputs: &OptionInputs, volatility: f64, check: impl FnOnce(&Solver<'_>)) {
        let model = model();
        let problem = Problem::new(inputs, volatility).unwrap();
        let grid = Grid::new(&problem, volatility, &model).unwrap();
        check(&Solver {
            problem: &problem,
            grid: &grid,
            volatility,
            rate: problem.rate,
            model: &model,
        });
    }

    #[test]
    fn edge_value_is_the_discounted_forward_intrinsic_value() {
        // Dividends at 0.25 and 0.75 of a one-year life are 0.75 and 0.25 before expiry.
        let (r, q) = (0.05, 0.03);
        let dividends = vec![CashDividend::new(0.25, 1.5), CashDividend::new(0.75, 2.0)];
        let call = OptionInputs::new(Call, European, 100.0, 90.0, 1.0, r)
            .with_dividend_yield(q)
            .with_dividends(dividends);
        // Each dividend still to come costs its amount discounted at r to its instant and at q
        // from there to expiry.
        let pending = |tau: f64| {
            let mut total = 0.0;
            if tau > 0.75 {
                total += 1.5 * (-r * (tau - 0.75) - q * 0.75).exp();
            }
            if tau > 0.25 {
                total += 2.0 * (-r * (tau - 0.25) - q * 0.25).exp();
            }
            total
        };
        let forward = |tau: f64, stock: f64| stock * (-q * tau).exp() - pending(tau);
        with_solver(&call, 0.2, |solver| {
            // At 0.25 before expiry the later dividend has just been paid: none is still to come.
            for tau in [0.25, 0.5, 1.0] {
                let expected = forward(tau, 100.0) - 90.0 * (-r * tau).exp();
                assert_close(
                    solver.edge_value(tau, 100.0),
                    expected,
                    1e-12,
                    &format!("{tau}"),
                );
            }
            // A stock worth less than its dividends delivers nothing.
            assert_eq!(solver.edge_value(1.0, 3.0), 0.0);
        });
        let put = OptionInputs {
            kind: Put,
            strike: 110.0,
            ..call
        };
        with_solver(&put, 0.2, |solver| {
            let expected = 110.0 * (-r * 0.5).exp() - forward(0.5, 50.0);
            assert_close(solver.edge_value(0.5, 50.0), expected, 1e-12, "put");
        });
        // An American put deep in the money is worth at least its exercise value.
        let american = OptionInputs {
            exercise: American,
            ..put
        };
        with_solver(&american, 0.2, |solver| {
            assert!(110.0 * (-r * 0.5).exp() - forward(0.5, 50.0) < 60.0);
            assert_eq!(solver.edge_value(0.5, 50.0), 60.0);
        });
    }

    #[test]
    fn value_at_zero_by_kind_and_exercise() {
        let r = 0.05;
        let put = OptionInputs::new(Put, European, 100.0, 110.0, 1.0, r);
        with_solver(&put, 0.2, |solver| {
            assert_close(
                solver.value_at_zero(0.5),
                110.0 * (-r * 0.5).exp(),
                1e-12,
                "european",
            )
        });
        let american = OptionInputs {
            exercise: American,
            ..put.clone()
        };
        with_solver(&american, 0.2, |solver| {
            assert_eq!(solver.value_at_zero(0.5), 110.0)
        });
        // With a negative rate the strike at expiry is worth more than the strike now: an American
        // put waits, as a European one must.
        for exercise in [European, American] {
            let negative = OptionInputs {
                exercise,
                rate: -0.5,
                ..put.clone()
            };
            with_solver(&negative, 0.2, |solver| {
                assert_close(
                    solver.value_at_zero(0.5),
                    110.0 * 0.25_f64.exp(),
                    1e-12,
                    &format!("{exercise:?} at a negative rate"),
                )
            });
        }
        let call = OptionInputs { kind: Call, ..put };
        with_solver(&call, 0.2, |solver| {
            assert_eq!(solver.value_at_zero(0.5), 0.0)
        });
    }

    #[test]
    fn an_american_put_on_a_stock_a_dividend_can_wipe_out_keeps_its_bound_at_a_negative_rate() {
        // The stock's median at the dividend is far below the dividend, so most paths reach zero
        // there. Valuing those at the strike instead of the strike at expiry, discounted, priced
        // this put at less than half its lower bound.
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 5.0, -0.5)
            .with_dividends(vec![CashDividend::new(2.5, 2.0)]);
        let price = model().price(&inputs, 2.0).unwrap();
        let lower = 100.0 * 2.5_f64.exp() - 100.0;
        assert!(price >= lower, "{price} below {lower}");
    }

    #[test]
    fn a_time_step_too_long_for_a_negative_rate_is_refused_before_solving() {
        let refused_for_the_step = |result: &Result<f64, PricingError>| {
            matches!(
                result,
                Err(PricingError::OutsideModelRange {
                    reason: ModelRangeReason::TimeStepTooLong
                })
            )
        };
        // Half a year in 200 steps: dt·|r| passes 2 between rates of -790 and -810. The reported
        // band, -1000 to -1375, gave finite prices with no meaning (0.0, 1e295, a call at 80).
        for kind in [Put, Call] {
            for exercise in [American, European] {
                let base = OptionInputs::new(kind, exercise, 100.0, 100.0, 0.5, 0.0);
                // -800 sits on dt·|r| = 2 itself, where rounding decides; it is left out.
                for rate in [-810.0, -900.0, -1000.0, -1200.0, -1375.0] {
                    let inputs = OptionInputs {
                        rate,
                        ..base.clone()
                    };
                    let label = format!("{kind:?} {exercise:?} at {rate}");
                    for result in [
                        model().value(&inputs, 0.2).map(|valuation| valuation.price),
                        model().vega(&inputs, 0.2),
                        model().rho(&inputs, 0.2),
                        model().greeks(&inputs, 0.2).map(|greeks| greeks.price),
                    ] {
                        assert!(refused_for_the_step(&result), "{label}: {result:?}");
                    }
                    // More time steps are the remedy.
                    let finer = FiniteDifferenceModel::new(DEFAULT_SPACE_STEPS, 2000).unwrap();
                    let result = finer.price(&inputs, 0.2);
                    assert!(!refused_for_the_step(&result), "{label} finer: {result:?}");
                }
                let inputs = OptionInputs {
                    rate: -790.0,
                    ..base
                };
                let result = model().price(&inputs, 0.2);
                assert!(
                    !refused_for_the_step(&result),
                    "{kind:?} at -790: {result:?}"
                );
            }
        }

        // The check covers the longest step. A dividend 0.15 years before expiry splits a year in
        // four steps into one of 0.15 and three of 0.2833: at -7.5, the even 0.25 gives dt·|r| =
        // 1.875, the longest 2.125.
        let coarse = FiniteDifferenceModel::new(DEFAULT_SPACE_STEPS, 4).unwrap();
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 1.0, -7.5);
        assert!(!refused_for_the_step(&coarse.price(&inputs, 0.2)));
        let split = inputs.with_dividends(vec![CashDividend::new(0.85, 1.0)]);
        assert!(refused_for_the_step(&coarse.price(&split, 0.2)));
    }

    /// Runs `check` on a solver at `rate` whose grid's segments are replaced by steps of the
    /// given lengths.
    fn with_steps(rate: f64, lengths: &[f64], check: impl FnOnce(&Solver<'_>)) {
        let inputs = OptionInputs::new(Put, European, 100.0, 100.0, 1.0, rate);
        let model = model();
        let problem = Problem::new(&inputs, 0.2).unwrap();
        let mut grid = Grid::new(&problem, 0.2, &model).unwrap();
        grid.segments = lengths
            .iter()
            .map(|&dt| Segment {
                stop: 1.0,
                steps: 1,
                dt,
                dividend: None,
            })
            .collect();
        check(&Solver {
            problem: &problem,
            grid: &grid,
            volatility: 0.2,
            rate,
            model: &model,
        });
    }

    #[test]
    fn steps_keep_diagonal_dominance_by_rate_and_longest_step() {
        for rate in [0.0, 0.05, 5.0] {
            with_steps(rate, &[1.0, 1e6], |solver| {
                assert!(solver.steps_keep_diagonal_dominance());
            });
        }
        with_steps(-4.0, &[0.49], |solver| {
            assert!(solver.steps_keep_diagonal_dominance())
        });
        with_steps(-4.0, &[0.49, 0.5], |solver| {
            assert!(!solver.steps_keep_diagonal_dominance())
        });
        with_steps(-4.0, &[0.51], |solver| {
            assert!(!solver.steps_keep_diagonal_dominance())
        });
    }

    #[test]
    fn the_step_check_agrees_with_the_matrix_a_step_solves() {
        // On a real grid, whose off-diagonals are non-positive, the scalar check and the matrix
        // `advance` builds agree either side of dt·|r| = 2. `advance` passes `theta·dt` as the
        // implicit weight, which is dt/2 for both step kinds (a Crank-Nicolson step, and each
        // half of a damped step), so one matrix covers both.
        for rate in [-4.0, -40.0] {
            for share in [0.9, 0.999, 1.001, 1.1] {
                let dt = share * 2.0 / -rate;
                with_steps(rate, &[dt], |solver| {
                    let operator = solver.operator();
                    let crank_nicolson = operator.implicit_matrix(0.5 * dt);
                    assert!(crank_nicolson.lower <= 0.0 && crank_nicolson.upper <= 0.0);
                    assert_eq!(
                        crank_nicolson.is_dominant_m_matrix(),
                        solver.steps_keep_diagonal_dominance(),
                        "rate {rate}, dt·|r| = {}",
                        2.0 * share
                    );
                    assert_eq!(solver.steps_keep_diagonal_dominance(), share < 1.0);
                });
            }
        }
    }

    #[test]
    fn segments_run_from_expiry_through_each_dividend_to_valuation() {
        // Dividends 0.25 and 0.75 years from valuation, in a one-year life of 8 steps: segments
        // end 0.25 and 0.75 years before expiry, then at the valuation instant.
        let inputs =
            OptionInputs::new(Put, American, 100.0, 100.0, 1.0, 0.05).with_dividends(vec![
                CashDividend::new(0.25, 1.0),
                CashDividend::new(0.75, 2.0),
            ]);
        let problem = Problem::new(&inputs, 0.2).unwrap();
        let segments = segments(&problem, 8);
        let stops: Vec<f64> = segments.iter().map(|segment| segment.stop).collect();
        assert_eq!(stops, [0.25, 0.75, 1.0]);
        let dividends: Vec<Option<f64>> = segments.iter().map(|segment| segment.dividend).collect();
        assert_eq!(dividends, [Some(2.0), Some(1.0), None]);
        let steps: Vec<usize> = segments.iter().map(|segment| segment.steps).collect();
        assert_eq!(steps, [2, 4, 2]);
        let mut start = 0.0;
        for segment in &segments {
            assert_close(
                segment.dt * segment.steps as f64,
                segment.stop - start,
                1e-15,
                "segment length",
            );
            start = segment.stop;
        }
    }

    #[test]
    fn price_bounds_by_kind_exercise_and_rate() {
        let (r, q, t) = (0.05, 0.02, 1.0);
        let dividends = vec![CashDividend::new(0.5, 3.0)];
        let put = OptionInputs::new(Put, European, 100.0, 110.0, t, r)
            .with_dividend_yield(q)
            .with_dividends(dividends);
        // A put's lower bound assumes no dividend is paid: the stock may not pay it.
        // A European option's upper bound is the most it pays at expiry, discounted.
        with_solver(&put, 0.2, |solver| {
            let (lower, upper) = solver.price_bounds();
            let expected = 110.0 * (-r * t).exp() - 100.0 * (-q * t).exp();
            assert_close(lower, expected, 1e-12, "put lower");
            assert_close(upper, 110.0 * (-r * t).exp(), 1e-12, "put upper");
        });
        // A call's assumes every dividend is paid in full.
        let call = OptionInputs {
            kind: Call,
            strike: 90.0,
            ..put.clone()
        };
        with_solver(&call, 0.2, |solver| {
            let (lower, upper) = solver.price_bounds();
            let forward = 100.0 * (-q * t).exp() - 3.0 * (-r * 0.5 - q * 0.5).exp();
            assert_close(lower, forward - 90.0 * (-r * t).exp(), 1e-12, "call lower");
            assert_close(upper, 100.0 * (-q * t).exp(), 1e-12, "call upper");
        });
        // An American option can pay now: its bound is at least the strike or the spot.
        for kind in [Put, Call] {
            let american = OptionInputs {
                kind,
                exercise: American,
                ..put.clone()
            };
            let expected = match kind {
                Put => 110.0,
                Call => 100.0,
            };
            with_solver(&american, 0.2, |solver| {
                assert_eq!(solver.price_bounds().1, expected, "{kind:?}");
            });
        }
        // Out of the money the lower bound is zero; an American option's is at least its exercise
        // value.
        let out = OptionInputs {
            strike: 50.0,
            ..put.clone()
        };
        with_solver(&out, 0.2, |solver| assert_eq!(solver.price_bounds().0, 0.0));
        let american = OptionInputs {
            exercise: American,
            rate: 0.3,
            ..put
        };
        with_solver(&american, 0.2, |solver| {
            assert!(110.0 * (-0.3_f64).exp() - 100.0 * (-q * t).exp() < 10.0);
            assert_eq!(solver.price_bounds().0, 10.0);
        });
        // Negative carry raises an American option's bound above the strike or the spot: K·e^{-rT}
        // for a put, S·e^{-qT} for a call.
        let negative_put = OptionInputs::new(Put, American, 100.0, 110.0, t, -0.1);
        with_solver(&negative_put, 0.2, |solver| {
            assert_close(solver.price_bounds().1, 110.0 * 0.1_f64.exp(), 1e-12, "put");
        });
        let negative_call =
            OptionInputs::new(Call, American, 100.0, 110.0, t, 0.05).with_dividend_yield(-0.1);
        with_solver(&negative_call, 0.2, |solver| {
            assert_close(
                solver.price_bounds().1,
                100.0 * 0.1_f64.exp(),
                1e-12,
                "call",
            );
        });
    }

    #[test]
    fn within_bounds_allows_the_tolerance_and_refuses_beyond_it() {
        let inputs = OptionInputs::new(Put, European, 100.0, 110.0, 1.0, 0.05);
        with_solver(&inputs, 0.2, |solver| {
            let (lower, upper) = solver.price_bounds();
            let slack = BOUND_TOLERANCE * upper;
            assert!(
                lower > 1.01 * slack,
                "the lower bound is above zero by more than the slack"
            );
            assert!(solver.within_bounds(lower - 0.99 * slack));
            assert!(!solver.within_bounds(lower - 1.01 * slack));
            assert!(solver.within_bounds(upper + 0.99 * slack));
            assert!(!solver.within_bounds(upper + 1.01 * slack));
            assert!(!solver.within_bounds(f64::NAN));
        });
        // An upper bound that overflows refuses every price.
        let overflowing = OptionInputs {
            rate: -1450.0,
            time_to_expiry: 0.5,
            ..inputs
        };
        with_solver(&overflowing, 0.2, |solver| {
            assert!(!solver.price_bounds().1.is_finite());
            assert!(!solver.within_bounds(0.0));
            assert!(!solver.within_bounds(f64::MAX));
        });
    }

    #[test]
    fn a_price_outside_the_no_arbitrage_bounds_is_refused() {
        let outside = |result: &Result<f64, PricingError>| {
            matches!(
                result,
                Err(PricingError::OutsideModelRange {
                    reason: ModelRangeReason::OutsideNoArbitrageBounds
                })
            )
        };
        // Steps short enough for the rate, but the error compounds over a life of T·|r| = 687:
        // the put solves to about 1000 times its upper bound.
        let finer = FiniteDifferenceModel::new(DEFAULT_SPACE_STEPS, 2000).unwrap();
        let inputs = OptionInputs::new(Put, American, 100.0, 100.0, 0.5, -1375.0);
        assert!(outside(&finer.price(&inputs, 0.2)));
        // A grid far too coarse for its inputs: this call solves to about 6e12 against a stock of
        // 100.
        let coarse = FiniteDifferenceModel::new(MIN_SPACE_STEPS, 1).unwrap();
        let inputs = OptionInputs::new(Call, American, 100.0, 400.0, 5.0, 0.3)
            .with_dividend_yield(0.2)
            .with_dividends(vec![CashDividend::new(2.5, 2.0)]);
        assert!(outside(&coarse.price(&inputs, 2.0)));
        assert!(outside(&coarse.vega(&inputs, 2.0)));
        assert!(outside(&coarse.rho(&inputs, 2.0)));
    }

    #[test]
    fn a_dividend_reads_each_value_at_the_stock_less_the_dividend() {
        // A deep in-the-money European call is linear in the stock: just after the dividend it is
        // worth its edge value, and just before, the same at the stock less the dividend.
        let (amount, tau) = (2.0, 0.5);
        let inputs = OptionInputs::new(Call, European, 100.0, 1.0, 1.0, 0.05)
            .with_dividend_yield(0.03)
            .with_dividends(vec![CashDividend::new(0.5, amount)]);
        with_solver(&inputs, 0.2, |solver| {
            let factor = solver.stock_factor(tau);
            let stocks: Vec<f64> = solver.grid.exp_y.iter().map(|&y| y * factor).collect();
            let mut values: Vec<f64> = stocks
                .iter()
                .map(|&stock| solver.edge_value(tau, stock))
                .collect();
            let mut jumped = vec![0.0; values.len()];
            solver.pay_dividend(&mut values, &mut jumped, tau, amount);
            let dy = solver.grid.dy;
            let mut below = 0;
            for (node, (&stock, &value)) in stocks.iter().zip(&values).enumerate() {
                let after = stock - amount;
                let expected = solver.edge_value(tau, after);
                if after < stocks[0] {
                    // Below the grid: the edge's limit value, exactly.
                    below += 1;
                    assert_eq!(value, expected, "node {node}");
                } else {
                    // Linear interpolation in ln(S) of a value linear in S errs by at most
                    // S·dy²/8.
                    let tolerance = stock * dy * dy / 8.0 + 1e-12;
                    assert_close(value, expected, tolerance, &format!("node {node}"));
                }
            }
            assert!(below > 0);
        });
    }

    #[test]
    fn the_spot_is_read_exactly_from_a_cubic() {
        // The read is a natural spline, whose zero end curvature a cubic does not have, but the
        // error that starts at the edges is lost long before the default grid's spot, so values on
        // a cubic in y give back its value and derivatives there. A strike off the spot and a
        // yield keep the spot between nodes.
        let inputs =
            OptionInputs::new(Call, European, 100.0, 94.7, 0.5, 0.04).with_dividend_yield(0.01);
        with_solver(&inputs, 0.2, |solver| {
            let grid = solver.grid;
            let y_spot = 100f64.ln() + grid.shift * 0.5;
            let position = (y_spot - grid.y_min) / grid.dy;
            assert!((position - position.round()).abs() > 0.1, "{position}");
            let cubic = |y: f64| {
                let x = y - y_spot;
                10.0 + x * (50.0 + x * (30.0 + x * 40.0))
            };
            let values: Vec<f64> = (0..grid.len())
                .map(|node| cubic(grid.y_min + node as f64 * grid.dy))
                .collect();
            let valuation = solver.read_spot(&values);
            // At the spot the cubic is 10, its first derivative in y 50 and its second 60.
            assert_close(valuation.price, 10.0, 1e-9, "price");
            assert_close(valuation.delta, 50.0 / 100.0, 1e-9, "delta");
            assert_close(
                valuation.gamma,
                (60.0 - 50.0) / (100.0 * 100.0),
                1e-9,
                "gamma",
            );
        });
    }

    #[test]
    fn the_read_does_not_jump_where_the_spot_crosses_a_node() {
        // A spot a hair either side of a node reads one spline, so price, delta and gamma agree
        // to rounding. A cubic through the four nearest nodes switched stencil there, and delta
        // stepped by about 1e-6.
        let inputs = OptionInputs::new(Call, European, 100.0, 100.0, 0.5, 0.04);
        let volatility = 0.2;
        with_solver(&inputs, volatility, |solver| {
            let grid = solver.grid;
            let factor = solver.stock_factor(0.5);
            let values: Vec<f64> = grid
                .exp_y
                .iter()
                .map(|&stock| {
                    crate::black_scholes::european_price(
                        Call,
                        stock * factor,
                        100.0,
                        0.5,
                        0.04,
                        0.0,
                        volatility,
                    )
                })
                .collect();
            let position = (100f64.ln() + grid.shift * 0.5 - grid.y_min) / grid.dy;
            let node = position.round();
            let read_at = |position: f64| {
                let spot = (grid.y_min + position * grid.dy - grid.shift * 0.5).exp();
                let problem = Problem::new(
                    &OptionInputs {
                        spot,
                        ..inputs.clone()
                    },
                    volatility,
                )
                .unwrap();
                let valuation = Solver {
                    problem: &problem,
                    ..*solver
                }
                .read_spot(&values);
                (spot, valuation)
            };
            let (spot_below, below) = read_at(node - 1e-7);
            let (spot_above, above) = read_at(node + 1e-7);
            // Over a spot step of about 2e-5, smooth values move by about gamma · step; a jump in
            // delta would show as far more.
            let step = spot_above - spot_below;
            assert_close(
                above.price,
                below.price,
                below.delta.abs() * step * 1.01 + 1e-12,
                "price",
            );
            assert_close(
                above.delta,
                below.delta,
                below.gamma.abs() * step * 1.01 + 1e-12,
                "delta",
            );
            assert_close(above.gamma, below.gamma, 1e-9, "gamma");
        });
    }

    #[test]
    fn natural_spline_curvatures_solve_the_spline_equations() {
        // Solved by hand from `m[i-1] + 4·m[i] + m[i+1] = 6·(v[i-1] - 2·v[i] + v[i+1])` with zero
        // ends. Four nodes have two inside rows, so the back-substitution runs.
        let close = |got: Vec<f64>, want: &[f64]| {
            assert_eq!(got.len(), want.len());
            for (g, w) in got.iter().zip(want) {
                assert!((g - w).abs() < 1e-12, "{got:?} vs {want:?}");
            }
        };
        close(natural_spline_curvatures(&[2.0]), &[0.0]);
        close(natural_spline_curvatures(&[2.0, 5.0]), &[0.0, 0.0]);
        close(
            natural_spline_curvatures(&[0.0, 1.0, 0.0]),
            &[0.0, -3.0, 0.0],
        );
        close(
            natural_spline_curvatures(&[0.0, 1.0, 0.0, 0.0]),
            &[0.0, -3.6, 2.4, 0.0],
        );
        // Three inside rows: `m1 = m3 = 18/7` and `m2 = -30/7`, so the back-substitution carries a
        // nonzero value over more than one step.
        close(
            natural_spline_curvatures(&[0.0, 0.0, 1.0, 0.0, 0.0]),
            &[0.0, 18.0 / 7.0, -30.0 / 7.0, 18.0 / 7.0, 0.0],
        );
        // A straight line has no curvature.
        close(
            natural_spline_curvatures(&[1.0, 3.0, 5.0, 7.0, 9.0]),
            &[0.0; 5],
        );
    }

    #[test]
    fn segment_steps_share_the_life_and_never_drop_to_zero() {
        assert_eq!(segment_steps(0.5, 1.0, 200), 100);
        assert_eq!(segment_steps(1e-9, 1.0, 200), 1);
        assert_eq!(segment_steps(1.0, 1.0, 200), 200);
    }
}
