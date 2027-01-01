//! A recording as a stream of records: what a [`Recorder`](super::Recorder) hands its sink, and the
//! [`Recording`] made from them again.

use super::{
    BalanceSample, OpeningPnl, OpeningPosition, PnlSample, PositionSample, RECORDING_FORMAT,
    RecordedCashFlow, RecordedMark, Recording, RecordingOptions, anything,
};
use crate::engine::state::{instrument::FillBooked, position::PositionExited};
use derive_more::{Display, From};
use jiff::Timestamp;
use rustrade_instrument::{
    asset::{AssetIndex, ExchangeAsset, name::AssetNameInternal},
    exchange::{ExchangeId, ExchangeIndex},
    instrument::Instrument,
};
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use thiserror::Error;

/// A name for one run, which tells its records from those of another in one store.
///
/// Give each run its own, a restart of the same program included: the
/// [`sequence`](Record::sequence) starts at 0 again.
#[derive(
    Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize, Display, From,
)]
pub struct RunId(pub SmolStr);

impl RunId {
    /// A run named `id`.
    pub fn new<S: AsRef<str>>(id: S) -> Self {
        Self(SmolStr::new(id))
    }
}

/// One thing a [`Recorder`](super::Recorder) recorded, as it hands it to its [`RecordSink`].
///
/// A run's first is its [`Started`](RecordKind::Started), and
/// [`Recording::from_records`] makes its [`Recording`] of them all. Reading one back needs a
/// self-describing data format, such as JSON.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct Record {
    /// The run it is of: [`RecordingOptions::run_id`].
    pub run_id: Option<RunId>,
    /// Its place among the run's records, counted from 0 with none left out. A number that is
    /// missing is a record the sink refused, or one that was lost after it.
    pub sequence: u64,
    /// The instant of the engine's clock the recording had reached. It never goes back. A sample
    /// has a time of its own, which can be earlier.
    pub time: Timestamp,
    /// What was recorded.
    pub kind: RecordKind,
}

/// What a [`Record`] holds.
///
/// `#[non_exhaustive]`, so a kind can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub enum RecordKind {
    /// The recording began. The other records name exchanges, assets and instruments by their index
    /// in this one's lists.
    Started(Box<RecordingStart>),
    /// A balance the account opened with, learned from the first account snapshot rather than from
    /// the engine's state. See [`Recording::opening_balances`].
    OpeningBalance(BalanceSample),
    /// The [`Recording::opening_pnl`] of a quote asset, restated: a position held since before the
    /// recording got its first price.
    OpeningPnl(OpeningPnl),
    /// A fill the engine booked. See [`Recording::fills`].
    Fill(Box<FillBooked>),
    /// A position the engine reported closed. See [`Recording::exits`].
    Exit(Box<PositionExited<AssetIndex>>),
    /// See [`Recording::cash_flows`].
    CashFlow(Box<RecordedCashFlow>),
    /// See [`Recording::marks`].
    Mark(Box<RecordedMark>),
    /// See [`Recording::balances`].
    Balance(BalanceSample),
    /// See [`Recording::positions`].
    Position(PositionSample),
    /// See [`Recording::pnl`].
    Pnl(PnlSample),
    /// The recording was finished. A run whose last record is another was cut short, or is still
    /// going.
    Finished,
    /// A record this version cannot read. What it said is dropped. Usually a newer version wrote
    /// it, but a damaged one reads as this too.
    #[serde(untagged, deserialize_with = "anything")]
    Unknown,
}

/// What is known of a run when its recording begins: the fields of [`Recording`] of the same names.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct RecordingStart {
    /// See [`Recording::format`]. Any is read: it is [`Recording::from_records`] that refuses one
    /// newer than this version's.
    pub format: u32,
    /// See [`Recording::time_start`].
    pub time_start: Timestamp,
    /// See [`Recording::options`].
    pub options: RecordingOptions,
    /// See [`Recording::exchanges`].
    pub exchanges: Vec<ExchangeId>,
    /// See [`Recording::assets`].
    pub assets: Vec<ExchangeAsset<AssetNameInternal>>,
    /// See [`Recording::instruments`].
    pub instruments: Vec<Instrument<ExchangeIndex, AssetIndex>>,
    /// Those of [`Recording::opening_balances`] the engine's state already held.
    pub opening_balances: Vec<BalanceSample>,
    /// See [`Recording::opening_positions`].
    pub opening_positions: Vec<OpeningPosition>,
    /// See [`Recording::opening_pnl`]. What a position with no price had gained is not in it.
    pub opening_pnl: Vec<OpeningPnl>,
}

/// Where a [`Recorder`](super::Recorder) puts what it records, as it records it.
///
/// [`Recording`] is one, which keeps it all in memory. Implemented for a closure too, such as one
/// that hands each record to a task of its own, which stores them:
///
/// ```
/// use rustrade::recording::{Record, RecordRefused};
///
/// let (tx, rx) = tokio::sync::mpsc::channel::<Record>(10_000);
/// let sink = move |record| tx.try_send(record).map_err(|_| RecordRefused);
/// # fn is_sink(_: impl rustrade::recording::RecordSink) {}
/// # is_sink(sink);
/// ```
pub trait RecordSink {
    /// Take the run's next record, or refuse it.
    ///
    /// Called where the engine runs, between two of its events, and perhaps under a lock that
    /// guards it: **do not block or wait here**. A sink that cannot take a record at once, its
    /// queue being full, should refuse it. Nor should it panic, which would end the engine's task.
    ///
    /// # Errors
    ///
    /// [`RecordRefused`] when the record was not taken. It is not offered again: the recorder
    /// [counts it](super::Recorder::refused) and goes on, and its
    /// [`sequence`](Record::sequence) is missing from what was taken.
    fn take_record(&mut self, record: Record) -> Result<(), RecordRefused>;
}

impl<F> RecordSink for F
where
    F: FnMut(Record) -> Result<(), RecordRefused>,
{
    fn take_record(&mut self, record: Record) -> Result<(), RecordRefused> {
        self(record)
    }
}

/// Keeps every record in memory. One of a [`Started`](RecordKind::Started) begins the recording
/// again, and an [`Unknown`](RecordKind::Unknown) one is refused.
///
/// To make a recording of stored records, use [`from_records`](Recording::from_records), which
/// puts them in order and says what is missing.
impl RecordSink for Recording {
    fn take_record(&mut self, record: Record) -> Result<(), RecordRefused> {
        match record.kind {
            RecordKind::Started(start) => *self = Self::from(*start),
            RecordKind::OpeningBalance(opening) => self.opening_balances.push(opening),
            RecordKind::OpeningPnl(opening) => {
                let mut known = self.opening_pnl.iter_mut();
                match known.find(|known| known.asset == opening.asset) {
                    Some(known) => *known = opening,
                    None => self.opening_pnl.push(opening),
                }
            }
            RecordKind::Fill(fill) => self.fills.push(*fill),
            RecordKind::Exit(exit) => self.exits.push(*exit),
            RecordKind::CashFlow(flow) => self.cash_flows.push(*flow),
            RecordKind::Mark(mark) => self.marks.push(*mark),
            RecordKind::Balance(sample) => self.balances.push(sample),
            RecordKind::Position(sample) => self.positions.push(sample),
            RecordKind::Pnl(sample) => self.pnl.push(sample),
            RecordKind::Finished => {}
            RecordKind::Unknown => return Err(RecordRefused),
        }
        self.time_end = record.time;
        Ok(())
    }
}

/// A [`RecordSink`] did not take a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("the sink refused the record")]
pub struct RecordRefused;

impl From<RecordingStart> for Recording {
    /// The recording of a run that has only begun.
    fn from(start: RecordingStart) -> Self {
        Self {
            format: start.format,
            time_start: start.time_start,
            time_end: start.time_start,
            options: start.options,
            exchanges: start.exchanges,
            assets: start.assets,
            instruments: start.instruments,
            opening_balances: start.opening_balances,
            opening_positions: start.opening_positions,
            opening_pnl: start.opening_pnl,
            fills: Vec::new(),
            exits: Vec::new(),
            cash_flows: Vec::new(),
            marks: Vec::new(),
            balances: Vec::new(),
            positions: Vec::new(),
            pnl: Vec::new(),
        }
    }
}

/// A [`Recording`] made from stored records, and how much of the run it holds. See
/// [`Recording::from_records`].
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct RebuiltRecording {
    /// What the records hold.
    pub recording: Recording,
    /// Whether the run's [`Finished`](RecordKind::Finished) is among them. If not, how many came
    /// after the last is unknown.
    pub finished: bool,
    /// How many before the last are missing: refused by the sink, or lost after it.
    pub missing: u64,
    /// How many this version [cannot read](RecordKind::Unknown).
    pub unknown: u64,
}

/// Why [`Recording::from_records`] could make no recording.
///
/// `#[non_exhaustive]`, so a reason can be added without breaking a caller.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RebuildError {
    /// The run's first record, its [`Started`](RecordKind::Started), is missing, or this version
    /// cannot read it. The others mean nothing without it.
    #[error("the record that starts the run is missing, or cannot be read")]
    NoStart,
    /// A newer version wrote them, whose fields may mean something else.
    #[error(
        "recording format {0} is newer than {newest}, the newest this version reads",
        newest = RECORDING_FORMAT
    )]
    NewerFormat(u32),
    /// They are of more than one run.
    #[error("the records are of more than one run: {} and {}", name(.0), name(.1))]
    SeveralRuns(Option<RunId>, Option<RunId>),
    /// The record with this [`sequence`](Record::sequence) does not fit: another has the same one,
    /// or it starts a run that had started. So it is when two runs were given one id, or none.
    #[error("record {0} does not fit the run: are the records of two?")]
    Conflict(u64),
}

/// How an error names a run.
fn name(run_id: &Option<RunId>) -> &str {
    run_id.as_ref().map_or("one with no id", |id| &id.0)
}

impl Recording {
    /// Make the recording of one run from the records its sink was handed, in any order. One that
    /// is there twice counts once.
    ///
    /// From all of them, it is the recording the run would have had in memory. From some of them it
    /// is what those say, and [`RebuiltRecording`] says how many are missing:
    /// - A sample holds totals, so the PnL is right again from the next one on, but
    ///   [`max_drawdown`](Self::max_drawdown) does not see a fall in a sample that is missing.
    /// - What the account opened with can be a record of its own for each asset. Without one,
    ///   [`capital`](Self::capital) can take another asset's for the whole account, and the
    ///   drawdown as a fraction is then wrong, unless
    ///   [given](RecordingOptions::with_capital).
    /// - A run cut short ends at its last record, though the engine may have gone on with nothing
    ///   to record.
    ///
    /// # Errors
    ///
    /// [`RebuildError`] when the record that starts the run is missing or is of a newer format, or
    /// when the records are of more than one run.
    pub fn from_records(
        records: impl IntoIterator<Item = Record>,
    ) -> Result<RebuiltRecording, RebuildError> {
        let mut records = records.into_iter().collect::<Vec<_>>();
        records.sort_by_key(|record| record.sequence);
        if let [first, rest @ ..] = records.as_slice()
            && let Some(other) = rest.iter().find(|record| record.run_id != first.run_id)
        {
            let runs = (first.run_id.clone(), other.run_id.clone());
            return Err(RebuildError::SeveralRuns(runs.0, runs.1));
        }
        records.dedup();
        let same = |pair: &&[Record]| pair[0].sequence == pair[1].sequence;
        if let Some(pair) = records.windows(2).find(same) {
            return Err(RebuildError::Conflict(pair[0].sequence));
        }

        let mut records = records.into_iter();
        let start = match records.next() {
            Some(Record {
                sequence: 0,
                kind: RecordKind::Started(start),
                ..
            }) => *start,
            _ => return Err(RebuildError::NoStart),
        };
        if start.format > RECORDING_FORMAT {
            return Err(RebuildError::NewerFormat(start.format));
        }
        let mut rebuilt = RebuiltRecording {
            recording: Self::from(start),
            finished: false,
            missing: 0,
            unknown: 0,
        };
        let mut last = 0;
        for record in records {
            rebuilt.missing += record.sequence - last - 1;
            last = record.sequence;
            match record.kind {
                // A run starts once, with its first.
                RecordKind::Started(_) => return Err(RebuildError::Conflict(record.sequence)),
                RecordKind::Finished => rebuilt.finished = true,
                _ => {}
            }
            let time = record.time;
            if rebuilt.recording.take_record(record).is_err() {
                rebuilt.unknown += 1;
                rebuilt.recording.time_end = time;
            }
        }
        Ok(rebuilt)
    }
}
