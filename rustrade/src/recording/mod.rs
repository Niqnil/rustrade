//! Recording a run, simulated, paper or live: its fills, closed positions, cash flows and balances,
//! and its PnL over time.
//!
//! A backtest's [`TradingSummary`](crate::statistic::summary::TradingSummary) aggregates closed
//! positions. A [`Recording`] keeps what a chart, a notebook or a statistic of one's own is made
//! from: when each position was entered and left, and the PnL at every instant between, open
//! positions included. It is plain data and serialises.
//!
//! Recording is opt-in, and a run that does not ask for it does exactly what it did without this
//! module. How to ask depends on what drives the run:
//! - [`backtest`](crate::backtest::backtest) and [`run_backtests`](crate::backtest::run_backtests):
//!   [`BacktestArgsConstant::with_recording`](crate::backtest::BacktestArgsConstant::with_recording).
//! - A [`SimRunner`](crate::execution::sim::SimRunner) driven directly: hand the run loop a
//!   [`RecordingEngine`] in place of the `Engine`.
//! - A [`SimStepper`](crate::execution::sim::SimStepper): pass what each call returns to
//!   [`Recorder::record`].
//! - A live or paper [`System`](crate::system::System):
//!   [`SystemBuild::with_recording`](crate::system::builder::SystemBuild::with_recording).
//! - An `Engine` driven by a loop of your own, live or not: pass what each call returns to
//!   [`Recorder::record`].
//!
//! # What the PnL is
//!
//! Trading PnL, per instrument, in the instrument's quote asset: what its closed and open positions
//! have realised after fees, their carry, and what its open positions would gain or lose at the
//! price the engine marks them with. It is read from the engine's positions, not from balances,
//! which mean different things at different venues. The [`balances`](Recording::balances) and
//! [`cash_flows`](Recording::cash_flows) are recorded beside it.
//!
//! - It differs from [`Position::pnl_unrealised`], which also takes off an estimate of the fee to
//!   close. A sample takes off only fees charged.
//! - Nothing is converted between assets. Instruments quoted in one asset of one exchange are
//!   totalled ([`PnlSample`]); different quote assets stay apart.
//! - Left out, as the engine's positions leave them out: carry on the account as a whole, carry in
//!   an asset that is neither the instrument's base nor its quote, and a flow the engine could not
//!   apply to a position, such as funding that posts just after a close. All are in
//!   [`cash_flows`](Recording::cash_flows), with what became of each. So are fees with no quote
//!   equivalent, which are on the [`fills`](Recording::fills).
//! - It starts from what the engine's state held when the recording began: see
//!   [`opening_pnl`](Recording::opening_pnl). That is zero unless the state was seeded with
//!   positions or came from an earlier run. No drawdown is measured from before then.
//!
//! # When it is sampled
//!
//! Once per instant of the engine's clock, after everything at that instant. In simulated time one
//! fill is several events at one instant, so a sample between them would show a loss that never
//! was. Live, each event has an instant of its own, so every price of an instrument with an open
//! position adds samples: a long run wants an interval. A sample is written only when
//! something changed, so **a value holds until the next sample**, and an instrument with no position
//! adds no sample. With [`RecordingOptions::with_interval`] the samples are thinned to one per
//! interval, each keeping the interval's [high, low and worst drawdown](PnlRange).
//!
//! If a live host's wall clock is set back, the series stay at the latest instant reached until the
//! clock is past it again. What happens meanwhile is in that instant's sample, its high, low and
//! drawdown included.
//!
//! # Records as they happen
//!
//! A [`Recording`] in memory is lost if the process ends early, and a live run's grows for as long
//! as it lasts. Give a [`RecordSink`] instead to have each thing recorded handed over as a
//! [`Record`]: [`SystemBuild::with_recording_sink`], [`RecordingEngine::with_sink`] or
//! [`Recorder::with_sink`]. [`Recording::from_records`] makes the recording of them again, the same
//! one the run would have had in memory, and says how much of it is missing.
//!
//! - **Nothing is waited for.** The sink is called where the engine runs. It should pass the record
//!   on, to a queue that another task empties, and refuse it when it can't. A refusal is
//!   [counted](Recorder::refused), and shows as a gap in the [`sequence`](Record::sequence).
//! - **Fills, exits, cash flows and marks** are handed over in the call that records their event.
//!   **Samples and balances** are of an instant's end, so they are once the clock has moved past
//!   it. With an [interval](RecordingOptions::with_interval), samples wait for its end too, or for
//!   a fill if [asked](RecordingOptions::with_fill_samples), and balances do not. It takes an event
//!   to move on, or a [`finish`](Recorder::finish): a run cut short lacks the last of them.
//! - **Each run wants a [`RunId`]** of its own where several are stored together.
//!
//! [`SystemBuild::with_recording_sink`]: crate::system::builder::SystemBuild::with_recording_sink
//!
//! # Limits
//!
//! - While a stream is down nothing it would have sent is known. With market data down, an open
//!   position keeps its last price. With only the account stream down, it is still valued at each
//!   new price, but on the quantity last known, so its PnL moves and can be wrong.
//!   [`marks`](Recording::marks) says when a stream was down, and what else may be missing. They
//!   are per exchange, so an outage of one of several market data connections can look shorter than
//!   it was: see [`RecordedMarkKind::StreamUp`].
//! - Between two of the strategy's own market events an open position's price does not move. With a
//!   [venue feed](crate::backtest::BacktestArgsConstant::with_venue_feed), which the engine never
//!   sees, the PnL between the strategy's bars is known only at fills.
//! - A price from before a split that reaches the engine after it can mark the position on the old
//!   scale until the instrument's next price, so the PnL can be wrong in that gap, by up to several
//!   times the position's value. See
//!   [`InstrumentDataState::apply_split`](crate::engine::state::instrument::data::InstrumentDataState::apply_split).
//! - A [`SimStepper`](crate::execution::sim::SimStepper) is sampled once a call, at the instant it
//!   moved to, though a call can book fills from before it. See [`Recorder::record`].
//! - When fills held back for their order's acknowledgement are booked together and close several
//!   positions, [`exits`](Recording::exits) holds only the last. The PnL and the fills hold them all.
//!
//! # Data licences
//!
//! A recording holds prices: of fills, and of the market at each sample. If a data provider's terms
//! forbid passing its data on, check them before sharing a recording, or a chart that embeds one.
//!
//! [`Position::pnl_unrealised`]: crate::engine::state::position::Position::pnl_unrealised

use crate::engine::state::{
    connectivity::ConnectivityDimension,
    instrument::{CashFlowRouted, FillBooked},
    position::{AssetCarry, Position, PositionDrift, PositionExited},
};
use jiff::Timestamp;
use rust_decimal::Decimal;
use rustrade_execution::{
    balance::Balance, cash_flow::CashFlow, fill_recovery::FillRecoveryGap, order::id::PositionId,
};
use rustrade_instrument::{
    Side,
    asset::{AssetIndex, ExchangeAsset, name::AssetNameInternal},
    exchange::{ExchangeId, ExchangeIndex},
    instrument::{Instrument, InstrumentIndex},
};
use serde::{Deserialize, Deserializer, Serialize, de::IgnoredAny};
use std::time::Duration;

mod engine;
mod record;
mod recorder;

pub use engine::RecordingEngine;
pub use record::{
    RebuildError, RebuiltRecording, Record, RecordKind, RecordRefused, RecordSink, RecordingStart,
    RunId,
};
pub use recorder::Recorder;

/// The [`Recording::format`] this version writes. It goes up when what a field means changes, not
/// when a field is added.
//
// So that an older recording still loads, a field added to any type a `Recording` or a `Record`
// holds, once one has been released, needs `#[serde(default)]`: to `Record` and `RecordingStart`,
// and to those in other modules and crates too, such as `Trade` and `Instrument`.
// `tests/data/recording_format_1.json` has one of each struct, and `records_format_1.jsonl` one of
// each kind of record.
pub const RECORDING_FORMAT: u32 = 1;

/// How a run is recorded. [`Default`] samples the PnL at every instant it changes.
///
/// `#[non_exhaustive]`: start from [`Default`] and use the `with_*` methods.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default)]
#[non_exhaustive]
pub struct RecordingOptions {
    /// See [`with_interval`](Self::with_interval).
    pub interval: Option<Duration>,
    /// See [`with_fill_samples`](Self::with_fill_samples).
    pub fill_samples: bool,
    /// See [`with_capital`](Self::with_capital). The last entry of an asset stands.
    pub capital: Vec<(AssetIndex, Decimal)>,
    /// See [`with_run_id`](Self::with_run_id).
    pub run_id: Option<RunId>,
}

impl RecordingOptions {
    /// Name the run, which each [`Record`] of it then states. Wanted when the records of several
    /// runs go to one place.
    #[must_use]
    pub fn with_run_id(self, run_id: RunId) -> Self {
        Self {
            run_id: Some(run_id),
            ..self
        }
    }

    /// Keep at most one PnL sample per `interval`, for a long run on fine data. An `interval` of
    /// zero samples every instant, as the default does.
    ///
    /// Intervals are aligned to the Unix epoch and include their end but not their start, as a bar
    /// stamped at its close does: with an hour, a bar closing at 01:00 belongs to the hour before.
    /// Each sample's [`PnlRange`] is worked out from every instant, so no drawdown is lost.
    #[must_use]
    pub fn with_interval(self, interval: Duration) -> Self {
        Self {
            interval: (!interval.is_zero()).then_some(interval),
            ..self
        }
    }

    /// With an [interval](Self::with_interval), also write a sample at each instant a fill was
    /// booked, so that the PnL and position are exact there. Without one, every instant that
    /// changes anything has a sample already.
    ///
    /// Such a sample ends the interval's so far, and its [`PnlRange`] covers the time since the
    /// one before it. No drawdown is lost.
    #[must_use]
    pub fn with_fill_samples(self) -> Self {
        Self {
            fill_samples: true,
            ..self
        }
    }

    /// Measure the drawdown of the PnL in `asset` as a fraction of `capital`, in that asset, in
    /// place of the opening balance. See [`Recording::capital`] for when that is needed.
    ///
    /// `capital` is what the account was worth when the recording began, any position it held then
    /// included.
    #[must_use]
    pub fn with_capital(mut self, asset: AssetIndex, capital: Decimal) -> Self {
        self.capital.retain(|(given, _)| *given != asset);
        self.capital.push((asset, capital));
        self
    }
}

/// What a run did, as [`Recorder`] recorded it. See the [module docs](self).
///
/// Exchanges, assets and instruments are named by their index into [`exchanges`](Self::exchanges),
/// [`assets`](Self::assets) and [`instruments`](Self::instruments), so a recording can be read
/// without the program that made it.
///
/// Deserialising refuses a [`format`](Self::format) newer than this version's, and checks nothing
/// else: not that an index is in range, nor that a series is in time order. It needs a
/// self-describing data format, such as JSON.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct Recording {
    /// The version of this layout: [`RECORDING_FORMAT`] when it was written.
    #[serde(deserialize_with = "supported_format")]
    pub format: u32,
    /// When the recording began, on the engine's clock.
    pub time_start: Timestamp,
    /// The last instant recorded, which the last value of every series holds until.
    pub time_end: Timestamp,
    /// The options it was made with.
    pub options: RecordingOptions,
    /// The engine's exchanges, each at its [`ExchangeIndex`].
    pub exchanges: Vec<ExchangeId>,
    /// The engine's assets, each at its [`AssetIndex`].
    pub assets: Vec<ExchangeAsset<AssetNameInternal>>,
    /// The engine's instruments, each at its [`InstrumentIndex`], as they were when the recording
    /// began. A split changes an option's strike afterwards.
    pub instruments: Vec<Instrument<ExchangeIndex, AssetIndex>>,
    /// The balances the account opened with, which is what [`capital`](Self::capital) reads.
    pub opening_balances: Vec<BalanceSample>,
    /// The positions the engine held when the recording began, by instrument.
    pub opening_positions: Vec<OpeningPosition>,
    /// The PnL there already was when the recording began, one entry a quote asset. The samples
    /// include it. What a position held with no price had gained is in them only from its
    /// instrument's first price on.
    pub opening_pnl: Vec<OpeningPnl>,
    /// Every fill the engine booked, in the order it booked them.
    pub fills: Vec<FillBooked>,
    /// Every position the engine reported closed, in that order. See the module's `# Limits`.
    pub exits: Vec<PositionExited<AssetIndex>>,
    /// Every cash flow the account was sent: funding, interest, borrow fees and transfers.
    pub cash_flows: Vec<RecordedCashFlow>,
    /// What may have left the recording wrong or incomplete, in the order the engine learned of it.
    pub marks: Vec<RecordedMark>,
    /// Each asset's balance, at each instant it changed.
    pub balances: Vec<BalanceSample>,
    /// Each instrument's position and PnL, at each instant or interval they changed.
    pub positions: Vec<PositionSample>,
    /// The PnL of all the instruments quoted in one asset, at each instant or interval it changed.
    pub pnl: Vec<PnlSample>,
}

/// A cash flow, and which position it was applied to.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct RecordedCashFlow {
    /// When the engine learned of it, on its clock, which is when it shows in the PnL, if it
    /// does: see [What the PnL is](self#what-the-pnl-is). The [`flow`](Self::flow) has the venue's
    /// own time.
    pub time: Timestamp,
    /// The exchange that sent it.
    pub exchange: ExchangeIndex,
    /// The flow as the engine applied it, with the instrument the strategy attributed it to.
    pub flow: CashFlow<AssetIndex, InstrumentIndex>,
    /// Where it went, and what it did to that instrument's carry.
    pub routed: CashFlowRouted,
}

/// Something that may have left a recording wrong or incomplete, such as a stream that went down.
///
/// Like a [`Recording`], it needs a self-describing data format, such as JSON.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct RecordedMark {
    /// When the engine learned of it, on its clock.
    pub time: Timestamp,
    /// What it was.
    pub kind: RecordedMarkKind,
}

/// What a [`RecordedMark`] marks.
///
/// `#[non_exhaustive]`, so a kind can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub enum RecordedMarkKind {
    /// A stream went down, or the client lost the connection an account stream comes over and is
    /// restoring it. Until its [`StreamUp`](Self::StreamUp), what it would have sent is
    /// missing: a market stream's prices, or an account stream's fills and balances, unless the
    /// venue sends them later. Prices, or quantities and balances, stay as they were last known.
    /// The PnL can still move, by what the other stream sends. Marked once, however often the
    /// stream then tries to reconnect.
    ///
    /// An exchange's market data can come over several connections, which the engine cannot tell
    /// apart. This is then any one of them.
    StreamDown {
        /// The exchange it is a stream of.
        exchange: ExchangeIndex,
        /// Which of the exchange's two it is.
        stream: ConnectivityDimension,
    },
    /// A stream that was down sent something again. One that went down before the recording began
    /// has none.
    ///
    /// For an account stream that is the account snapshot it starts with when it is opened again,
    /// just after any fills it recovered, or the client's report that it restored the connection.
    /// For market data it is the exchange's next event, which can come over a connection that never
    /// went down while the other still is.
    StreamUp {
        /// The exchange it is a stream of.
        exchange: ExchangeIndex,
        /// Which of the exchange's two it is.
        stream: ConnectivityDimension,
    },
    /// The venue's client gave up reading the fills of a span of time, so some of them may be
    /// missing.
    FillRecoveryGaveUp {
        /// The exchange whose fills they are.
        exchange: ExchangeIndex,
        /// What was not read, and why.
        gap: FillRecoveryGap<InstrumentIndex>,
    },
    /// An account snapshot reported a position that differs from the engine's. The recording's
    /// positions and PnL are the engine's. Marked for each snapshot that does.
    PositionDrift(PositionDrift),
    /// A mark this version cannot read. What it said is dropped.
    ///
    /// Usually a newer version wrote it: a kind this one does not know, or a kind it knows holding
    /// a value it does not, such as a new reason in a
    /// [`FillRecoveryGaveUp`](Self::FillRecoveryGaveUp). A damaged mark reads as this too.
    #[serde(untagged, deserialize_with = "anything")]
    Unknown,
}

/// A position the engine held when a recording began.
///
/// With it, the recording of a run can be joined to that of the run before it.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct OpeningPosition {
    /// The instrument held.
    pub instrument: InstrumentIndex,
    /// The engine's id of the position.
    pub position_id: PositionId,
    /// The quantity held, positive long and negative short.
    pub quantity: Decimal,
    /// The average price it was entered at.
    pub price_entry_average: Decimal,
    /// What it had realised, net of the fees charged, in the instrument's quote asset.
    pub realised: Decimal,
    /// The carry it had been paid, in the quote asset, positive when received.
    pub carry: Decimal,
    /// The carry it had been paid in other assets.
    pub carry_assets: AssetCarry<AssetIndex>,
    /// When it was entered.
    pub time_enter: Timestamp,
}

impl OpeningPosition {
    fn new(instrument: InstrumentIndex, position_id: PositionId, held: &Position) -> Self {
        Self {
            instrument,
            position_id,
            quantity: signed_quantity(held),
            price_entry_average: held.price_entry_average,
            realised: held.pnl_realised,
            carry: held.carry,
            carry_assets: held.carry_assets.clone(),
            time_enter: held.time_enter,
        }
    }
}

/// The quantity of `position`, positive long and negative short.
fn signed_quantity(position: &Position) -> Decimal {
    match position.side {
        Side::Buy => position.quantity_abs,
        Side::Sell => -position.quantity_abs,
    }
}

/// The PnL of every instrument quoted in one asset when the recording began.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub struct OpeningPnl {
    /// The quote asset.
    pub asset: AssetIndex,
    /// What those instruments had made: see [What the PnL is](self#what-the-pnl-is).
    ///
    /// What a position held with no price had gained is not known until its instrument has a price,
    /// or until it closes and leaves none open. The change in the instrument's PnL when that
    /// happens counts as made before the recording. Besides the position's own gain, that is:
    /// - the gain by then of what fills added or opened while there was no price;
    /// - a fee or cash flow that comes with it: that of the closing fill, or any in the same call
    ///   to [`Recorder::record`].
    ///
    /// What was realised or paid while there was no price counts as made since.
    pub net: Decimal,
}

/// An asset's balance from an instant on.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub struct BalanceSample {
    /// When the engine learned of it, on its clock.
    pub time: Timestamp,
    /// The asset.
    pub asset: AssetIndex,
    /// The balance, as the venue states it. What [`Balance::total`] covers differs by venue.
    pub balance: Balance,
}

/// An instrument's position and PnL from an instant on.
///
/// The amounts are in the instrument's quote asset, and are totals, what there was when the
/// recording began included (see [What the PnL is](self#what-the-pnl-is)).
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub struct PositionSample {
    /// The instant sampled: the last in the interval that changed anything, when thinned.
    pub time: Timestamp,
    /// The instrument.
    pub instrument: InstrumentIndex,
    /// The quantity held, positive long and negative short, summed over the instrument's positions.
    pub quantity: Decimal,
    /// The price open positions are valued at. `None` with no open position, or before the
    /// instrument has a price. A price that changes no other figure adds no sample, as when a long
    /// and a short position of one size are held at once.
    pub price: Option<Decimal>,
    /// PnL realised by reducing and closing positions, after every fee charged so far, those of
    /// entering included.
    pub realised: Decimal,
    /// Funding, interest and borrow fees applied to its positions, positive when received.
    /// Base-asset carry is valued at [`price`](Self::price).
    pub carry: Decimal,
    /// What the open positions have gained since entry at [`price`](Self::price), before the fees
    /// of closing them. `None` while a position is held with no price to value it at: it then
    /// counts as zero in [`net`](Self::net), as does base-asset carry.
    pub unrealised: Option<Decimal>,
    /// The sum of the three.
    pub net: PnlRange,
}

/// The PnL of every instrument quoted in one asset, from an instant on.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub struct PnlSample {
    /// The instant sampled: the last in the interval that changed anything, when thinned.
    pub time: Timestamp,
    /// The quote asset. The same asset at another exchange is another [`AssetIndex`].
    pub asset: AssetIndex,
    /// The sum of the instruments' [`PositionSample::net`].
    pub net: PnlRange,
    /// Whether any of them, at any instant in the interval, held a position with no price, whose
    /// unrealised PnL is left out.
    pub unvalued: bool,
}

/// A PnL over a sample's interval. Sampled at every instant, the close, high and low are one value.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub struct PnlRange {
    /// The value at the end of the interval.
    pub close: Decimal,
    /// The highest value in the interval.
    pub high: Decimal,
    /// The lowest value in the interval.
    pub low: Decimal,
    /// The furthest the value was below its highest since the recording began, at any instant in
    /// the interval. Never negative. What a position turns out, at its first price, to have
    /// gained or lost before the recording is no rise or fall: see [`OpeningPnl::net`].
    pub drawdown: Decimal,
    /// What had been made since the recording began at the highest value before that fall, the one
    /// [`drawdown`](Self::drawdown) is below. Never negative. It is that value itself unless there
    /// was PnL to begin with, which it leaves out.
    pub drawdown_from: Decimal,
}

/// The worst fall of a PnL from its highest value so far. See [`Recording::max_drawdown`].
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub struct RecordedDrawdown {
    /// The largest fall, in the asset. Never negative.
    pub amount: Decimal,
    /// The largest fall as a fraction of what the account was worth at the peak it fell from, its
    /// capital and the PnL made since the recording began: 0.1 is a tenth. It need not be the fall that gives [`amount`](Self::amount). `None` when the
    /// [capital](Recording::capital) is unknown, or when that worth was not positive.
    pub fraction: Option<Decimal>,
}

impl Recording {
    /// The capital the PnL in `asset` was made with, in that asset: what a drawdown in percent is
    /// measured against.
    ///
    /// The amount given to [`RecordingOptions::with_capital`], if one was. Otherwise the opening
    /// balance, when that is the account's whole worth: `asset` is the only asset it opened with,
    /// free of debt, and it held no position. `None` in any other case, since what else the account
    /// opened with would have to be valued in `asset`.
    pub fn capital(&self, asset: AssetIndex) -> Option<Decimal> {
        let given = self.options.capital.iter().rfind(|(of, _)| *of == asset);
        if let Some((_, capital)) = given {
            return Some(*capital);
        }
        if !self.opening_positions.is_empty() {
            return None;
        }
        let mut held = self
            .opening_balances
            .iter()
            .filter(|opening| !opening.balance.total.is_zero() || owes(&opening.balance));
        let opening = held.next().filter(|opening| opening.asset == asset)?;
        (held.next().is_none() && !owes(&opening.balance)).then_some(opening.balance.total)
    }

    /// The worst drawdown of the PnL in `asset`, open positions included, over the whole recording.
    /// `None` when nothing quoted in `asset` ever had any PnL.
    ///
    /// It counts every instant, whatever interval the samples were thinned to. The fraction alone
    /// can then be slightly low: within an interval, only the largest fall by amount is kept.
    pub fn max_drawdown(&self, asset: AssetIndex) -> Option<RecordedDrawdown> {
        let falls = || {
            let samples = self.pnl.iter().filter(move |sample| sample.asset == asset);
            samples.map(|sample| sample.net)
        };
        let amount = falls().map(|net| net.drawdown).max()?;
        let fraction = self.capital(asset).and_then(|capital| {
            falls().try_fold(Decimal::ZERO, |worst, net| {
                if net.drawdown.is_zero() {
                    return Some(worst);
                }
                let worth = capital.checked_add(net.drawdown_from)?;
                let positive = worth > Decimal::ZERO;
                let fraction = positive.then(|| net.drawdown.checked_div(worth))??;
                Some(worst.max(fraction))
            })
        });
        Some(RecordedDrawdown { amount, fraction })
    }
}

/// A [`Recording::format`], refused when it is newer than this version writes: its fields may mean
/// something else.
fn supported_format<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    let format = u32::deserialize(deserializer)?;
    if format > RECORDING_FORMAT {
        return Err(serde::de::Error::custom(format_args!(
            "recording format {format} is newer than {RECORDING_FORMAT}, the newest this version reads"
        )));
    }
    Ok(format)
}

/// Accepts any value, and drops it.
fn anything<'de, D: Deserializer<'de>>(deserializer: D) -> Result<(), D::Error> {
    IgnoredAny::deserialize(deserializer).map(|_| ())
}

/// Whether `balance` states a debt.
fn owes(balance: &Balance) -> bool {
    balance
        .margin
        .is_some_and(|margin| !margin.owed().is_zero())
}
