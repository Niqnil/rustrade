use derive_more::Constructor;
use jiff::{
    Timestamp,
    civil::{Date, Time},
    tz::Offset,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;

mod split_history;
pub use split_history::{SplitHistory, SplitHistoryError};

/// A validated stock-split ratio: strictly positive (`> 0`).
///
/// `SplitRatio` makes a degenerate ratio **unconstructible**. Every value is `> 0`, so the engine's
/// split arithmetic (`Position::apply_split` in the `rustrade` crate and the
/// `EngineEvent::CorporateAction` handler) can never receive a zero or negative ratio *through the
/// type system* — the failure mode is moved from a runtime panic to a compile-time guarantee.
///
/// Construct with [`SplitRatio::new`] (returns `Option`), [`SplitRatio::try_from`] (returns a typed
/// [`InvalidSplitRatio`] error, for `?`-propagation), or via [`CorporateActionKind::stock_split`]
/// which builds one from a provider's `split_to` / `split_from` pair. Read the inner value with
/// [`SplitRatio::get`].
///
/// # Serde
/// Serializes **transparently** as its inner [`Decimal`] (the wire format is a JSON string — the
/// same format a raw [`Decimal`] field produces — so persisted [`CorporateAction`] / `EngineEvent`
/// payloads are unchanged). Deserialization is
/// **validated**: a non-positive ratio on the wire is a hard deserialization error, so a
/// persisted/replayed event can never reintroduce a degenerate ratio.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct SplitRatio(Decimal);

impl SplitRatio {
    /// Construct a `SplitRatio`, returning `Some` iff `ratio` is strictly positive (`> 0`).
    ///
    /// Returns `None` for zero or negative input — the same degeneracy
    /// [`CorporateActionKind::stock_split`] rejects, enforced here at the type boundary.
    #[must_use]
    pub fn new(ratio: Decimal) -> Option<Self> {
        (ratio > Decimal::ZERO).then_some(Self(ratio))
    }

    /// The inner ratio value, always `> 0`.
    #[must_use]
    pub const fn get(self) -> Decimal {
        self.0
    }

    /// The ratio that takes a price or a size back across this split, `1 / self`, or `None` where
    /// that does not fit a [`Decimal`] or rounds to zero.
    ///
    /// Rounded to [`Decimal`]'s 28 significant digits, so the inverse of 3 does not take a value
    /// back exactly. Good enough for a market price held only until the next one; restore what an
    /// account holds from what it was.
    #[must_use]
    pub fn inverse(self) -> Option<Self> {
        Decimal::ONE.checked_div(self.0).and_then(Self::new)
    }
}

impl From<SplitRatio> for Decimal {
    /// Infallible downcast: every [`SplitRatio`] is a valid [`Decimal`]. The inverse of the
    /// validated [`TryFrom<Decimal>`] upcast — prefer `.into()` / `Decimal::from(ratio)` over
    /// [`SplitRatio::get`] in generic (`impl Into<Decimal>`) contexts.
    fn from(ratio: SplitRatio) -> Self {
        ratio.0
    }
}

impl std::fmt::Display for SplitRatio {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Error from constructing a [`SplitRatio`] from a non-positive [`Decimal`].
///
/// Carries the rejected value so callers (and serde's deserializer) can report it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidSplitRatio(Decimal);

impl InvalidSplitRatio {
    /// The rejected (non-positive) [`Decimal`] that failed the `> 0` invariant.
    #[must_use]
    pub const fn rejected(self) -> Decimal {
        self.0
    }
}

impl std::fmt::Display for InvalidSplitRatio {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "split ratio must be strictly positive, got {}", self.0)
    }
}

impl std::error::Error for InvalidSplitRatio {}

impl TryFrom<Decimal> for SplitRatio {
    type Error = InvalidSplitRatio;

    /// Fallible construction for `?`-propagation. Mirrors [`SplitRatio::new`]'s `> 0` rule but
    /// returns the rejected value in [`InvalidSplitRatio`] instead of discarding it (`None`).
    fn try_from(ratio: Decimal) -> Result<Self, Self::Error> {
        SplitRatio::new(ratio).ok_or(InvalidSplitRatio(ratio))
    }
}

// Validated deserialization: read the inner `Decimal`, then enforce the `> 0` invariant via
// `TryFrom` (the single source of validation logic). A hand-written impl is still required because
// `#[serde(transparent)]` `Serialize` and `#[serde(try_from)]` `Deserialize` cannot coexist on one
// derive — this keeps the transparent wire format while reusing `TryFrom`'s check.
impl<'de> Deserialize<'de> for SplitRatio {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let ratio = <Decimal as Deserialize>::deserialize(deserializer)?;
        SplitRatio::try_from(ratio).map_err(serde::de::Error::custom)
    }
}

/// A corporate-action market fact — *what* happened to an instrument, independent of any
/// account, broker, or rounding policy.
///
/// This type carries **market facts only**. It deliberately contains no rounding policy, no
/// account context, and no resolved timestamp: a data source emitting a split knows the ratio,
/// not how a particular broker will round fractional shares or when a particular engine should
/// stamp the adjustment. Those concerns live with the consumer (see [`SplitRoundingPolicy`] and
/// the `effective_time` resolved via [`split_event_instant`]).
///
/// `#[non_exhaustive]`: further corporate actions (dividends, spin-offs, symbol changes, …) can
/// be added without breaking downstream exhaustive matches.
// `Ord`/`PartialOrd`/`Hash` are derived (over and above `Eq`) so this type can be embedded in
// engine outputs such as `EngineOutput::UnsupportedCorporateAction`, which derive those traits.
// `rust_decimal::Decimal` implements all three, so the derives are sound for `StockSplit`.
// MAINTAINER NOTE: every future variant must use field types whose `Ord`/`Hash` stay consistent
// with `Eq` (e.g. no `f32`/`f64`, which lack `Ord`); otherwise these derives must be dropped.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub enum CorporateActionKind {
    /// A forward or reverse stock split, expressed as a single multiplicative `ratio`.
    ///
    /// `ratio = split_to / split_from`:
    /// - **Forward** split → `ratio > 1` (e.g. a 2-for-1 split is `2.0`; share count scales up,
    ///   per-share price scales down).
    /// - **Reverse** split → `ratio < 1` (e.g. a 1-for-10 reverse split is `0.1`; share count
    ///   scales down, per-share price scales up).
    StockSplit {
        /// `split_to / split_from`, as a validated [`SplitRatio`] (always `> 0`). See the variant
        /// docs for the forward/reverse convention.
        ratio: SplitRatio,
    },
    /// Undoes a stock split that was applied by mistake: one that never took place, or one given
    /// the wrong ratio. To correct a ratio, undo the split, then apply the right one under an id of
    /// its own.
    ///
    /// Not a market fact, as a venue announces no such thing, but a correction to one. It names
    /// the split by the id it was applied under, so whoever applied it puts back exactly what that
    /// split changed, the options on the equity included. A second split of `1 / ratio` does not:
    /// it leaves the options as they are, being no whole-number forward split, and rounds.
    ///
    /// Whoever applied the split decides when it can still be undone: see
    /// `EngineEvent::CorporateAction` in `rustrade`, and `SimulatedVenue::apply_corporate_action`
    /// in `rustrade-execution`.
    UndoStockSplit {
        /// The id the split was applied under.
        id: SmolStr,
    },
}

impl CorporateActionKind {
    /// Construct a [`StockSplit`](CorporateActionKind::StockSplit) from a provider's raw
    /// `split_to` / `split_from` pair, computing `ratio = split_to / split_from` **once, in one
    /// place**, so every data source derives the ratio identically (no per-provider arithmetic).
    ///
    /// Providers report a split as two share counts — shares *after* the split (`split_to`) over
    /// shares *before* (`split_from`): a 2-for-1 forward split is `split_to = 2, split_from = 1`
    /// (`ratio = 2`); a 1-for-10 reverse split is `split_to = 1, split_from = 10` (`ratio = 0.1`).
    ///
    /// Returns `None` for **degenerate** inputs rather than panicking or fabricating a nonsensical
    /// action. Both share counts must be strictly positive: a non-positive `split_to` or
    /// `split_from` (zero or negative) is rejected up front. This also closes the both-negative
    /// normalization hole, where two negative components would divide to a positive quotient (e.g.
    /// `-2 / -1 = 2`) and otherwise slip through. The resulting quotient is then re-validated as a
    /// [`SplitRatio`] (`> 0`). Callers should treat `None` as bad source data and log + skip it, per
    /// the library's "observable failures over silent ones" principle.
    ///
    /// Note: `ratio` is computed at `rust_decimal`'s 28-significant-digit precision, so an inexact
    /// quotient (e.g. 1-for-3) is rounded there — identical to how the engine's `apply_split`
    /// consumes it.
    ///
    /// # Argument order
    /// The order is **`split_to` then `split_from`** — a 2-for-1 forward split is
    /// `stock_split(2, 1)`, *not* `stock_split(1, 2)`. Both parameters are [`Decimal`], so the
    /// compiler cannot catch a swap, and there is no runtime signal either: passing them reversed
    /// silently yields the reciprocal ratio — turning a forward split into a reverse split (or vice
    /// versa) — which is still a valid [`SplitRatio`]. The call site is the only place this
    /// convention is enforced, so keep the arguments in `to, from` order.
    ///
    /// ```
    /// use rustrade_instrument::corporate_action::{CorporateActionKind, SplitAdjustmentKind};
    /// use rust_decimal::Decimal;
    ///
    /// // 2-for-1 forward split: split_to = 2, split_from = 1 → ratio 2 (shares scale up).
    /// let forward = CorporateActionKind::stock_split(Decimal::from(2), Decimal::from(1)).unwrap();
    /// assert_eq!(forward.split_kind(), Some(SplitAdjustmentKind::Standard));
    ///
    /// // Arguments swapped: ratio 0.5 — a *reverse* split, accepted silently. Order matters.
    /// let swapped = CorporateActionKind::stock_split(Decimal::from(1), Decimal::from(2)).unwrap();
    /// assert_eq!(swapped.split_kind(), Some(SplitAdjustmentKind::NonStandard));
    /// ```
    #[must_use]
    pub fn stock_split(split_to: Decimal, split_from: Decimal) -> Option<Self> {
        let positive = |d: Decimal| d > Decimal::ZERO;
        if !positive(split_to) || !positive(split_from) {
            return None;
        }
        // `checked_div` can only return `None` via overflow here: the zero divisor is already
        // excluded by the `positive()` guard above, so division-by-zero never reaches this point.
        split_to
            .checked_div(split_from)
            .and_then(SplitRatio::new)
            .map(|ratio| Self::StockSplit { ratio })
    }

    /// Classify how this action affects listed **options** on the underlying, per the OCC
    /// option-adjustment rules (OCC By-Laws Article VI, §11):
    /// - `Some(`[`Standard`](SplitAdjustmentKind::Standard)`)` — a whole-number forward split, which
    ///   the engine adjusts in place;
    /// - `Some(`[`NonStandard`](SplitAdjustmentKind::NonStandard)`)` — every reverse split, every
    ///   *fractional* forward split, and the `ratio == 1` no-op, none of which the engine can adjust
    ///   in place;
    /// - `None` — this action is **not a split** and so has no split classification: an
    ///   [`UndoStockSplit`](Self::UndoStockSplit), which names a split without its ratio, or a
    ///   future dividend, spin-off, ….
    ///
    /// A `StockSplit`'s `ratio` is **standard** iff it is a whole number strictly greater than one
    /// (`ratio > 1 && ratio.fract() == 0`). A non-positive `ratio` cannot occur: the field is a
    /// [`SplitRatio`], whose own type invariant is `> 0` (enforced at construction and on
    /// deserialization), so this classifier is only ever reached with a positive `ratio` — no local
    /// runtime check is needed. Downstream consumers of the same `ratio` (including
    /// `Position::apply_split`) likewise rely on this type-level guarantee rather than re-checking it.
    #[must_use]
    pub fn split_kind(&self) -> Option<SplitAdjustmentKind> {
        // No `_` catch-all: `CorporateActionKind` is `#[non_exhaustive]`, so adding a future
        // non-split variant (dividend, spin-off, …) makes this match fail to compile, forcing an
        // explicit `None` mapping here rather than silently classifying it as `NonStandard`. The
        // `Option` return already expresses "not a split ⇒ no split kind".
        match self {
            Self::StockSplit { ratio } => {
                let ratio = ratio.get();
                Some(if ratio > Decimal::ONE && ratio.fract().is_zero() {
                    SplitAdjustmentKind::Standard
                } else {
                    SplitAdjustmentKind::NonStandard
                })
            }
            Self::UndoStockSplit { .. } => None,
        }
    }
}

/// How a broker rounds a share count that a stock split or reverse split leaves fractional.
///
/// This is **broker policy, not arithmetic**: brokers round differently, so there is
/// intentionally **no `Default`** and the caller must choose. It is not part of
/// [`CorporateActionKind`], which carries market facts only: the holder declares it alongside the
/// action, and every consumer of that action (an engine rescaling its positions, a simulated
/// venue rescaling its balances and orders) applies the same one.
///
/// The rounding itself is [`round_shares`](Self::round_shares), so that every consumer rounds
/// alike.
///
/// `#[non_exhaustive]`: a future broker rounding mode (e.g. net-then-round across lots) can be
/// added without breaking downstream exhaustive matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[non_exhaustive]
pub enum SplitRoundingPolicy {
    /// Whole-share brokers: round the scaled share count toward zero to a whole share. The
    /// disposed fraction is paid out as cash in lieu.
    Floor,
    /// Fractional-share brokers (e.g. Alpaca): keep the exact fractional share count. No cash in
    /// lieu.
    Fractional,
}

impl SplitRoundingPolicy {
    /// `shares`, a share count already multiplied by a split's ratio, as this policy keeps it:
    /// rounded toward zero to a whole share under [`Floor`](Self::Floor), unchanged under
    /// [`Fractional`](Self::Fractional).
    ///
    /// What it takes off, `shares - policy.round_shares(shares)`, is the fraction disposed of as
    /// cash in lieu. It lies between zero and `shares`.
    #[must_use]
    pub fn round_shares(self, shares: Decimal) -> Decimal {
        match self {
            Self::Floor => shares.trunc(),
            Self::Fractional => shares,
        }
    }
}

/// How the OCC adjusts listed **options** on an underlying that undergoes a stock split (OCC
/// By-Laws Article VI, §11) — the classification returned by [`CorporateActionKind::split_kind`].
///
/// The two cases demand opposite handling, so the engine branches on them when a split targets an
/// underlying that has open option positions. A downstream wrapper that PULL-sources corporate
/// actions can use the same classification to decide how to react *before* injecting the event.
///
/// `#[non_exhaustive]`: were the OCC rule ever to gain a further category, it can be added without
/// breaking downstream exhaustive matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[non_exhaustive]
pub enum SplitAdjustmentKind {
    /// A *whole-number forward* split (2-for-1, 3-for-1, …). The option survives with the **same**
    /// contract identity: strike is divided by `ratio`, contract count is multiplied by `ratio`,
    /// and the deliverable/multiplier stays 100. A purely mechanical adjustment that keeps the
    /// existing position valid, so the engine applies it in place.
    Standard,
    /// Every *reverse* split (always `ratio < 1`), every *fractional* forward split (e.g. 3-for-2 →
    /// `1.5`), and the `ratio == 1` no-op. The OCC changes the deliverable and assigns a **new**
    /// option symbol (e.g. `MSFT` → `MSFT1`), destroying the instrument identity. No mechanical
    /// in-place adjustment keeps the position valid, so the response is a downstream policy decision.
    NonStandard,
}

/// Resolve a **stock split**'s *effective date* (a calendar [`Date`] market fact) to the exact
/// [`Timestamp`] at which the adjustment takes effect: **midnight (00:00) UTC** on that date.
///
/// `None` if that instant is outside [`Timestamp`]'s range: only for 9999-12-31 and dates on or
/// before -9999-01-02.
///
/// # Why midnight UTC
///
/// This is a convenience default tuned for **US equities**, where corporate actions take effect at
/// the start of the effective session. Midnight UTC falls in the overnight gap after the prior
/// session's close and before the effective session's open, so it divides the two sessions' data by
/// when a bar opens: a daily bar, or an intraday one of the regular session, that opens before it
/// is on the old scale, and one that opens at it or later is on the new.
///
/// # When to override
///
/// Exchanges whose sessions are not naturally bracketed by midnight UTC (non-UTC venues) may need
/// a different resolution. Callers owning that context should construct the [`Timestamp`]
/// themselves rather than relying on this default.
///
/// The same goes for intraday data that carries US extended hours. After-hours trading ends at
/// 20:00 New York time, which is 01:00 UTC in winter, so the last hour of it is at the old scale
/// but opens at this instant or later. Take 20:00 New York time on the day before instead.
///
/// # Not for an engine event
///
/// A daily bar commonly closes at midnight UTC, and an event injected into a backtest goes ahead of
/// a market event at the same instant. A split injected at this instant is therefore applied before
/// the previous day's bar, which then puts the old price on the split position. Stamp an engine
/// event with [`split_event_instant`]. This instant suits comparing with bars keyed by their open,
/// as [`SplitHistory`] does.
pub fn split_effective_instant(date: Date) -> Option<Timestamp> {
    Offset::UTC
        .to_timestamp(date.to_datetime(Time::midnight()))
        .ok()
}

/// The instant to stamp an engine's split event with, for a **US equity** split effective on
/// `date`: **08:00 UTC** on that date.
///
/// `None` if that instant is outside [`Timestamp`]'s range: only for dates at its very ends.
///
/// # Why 08:00 UTC
///
/// It lies between the last trade at the old scale and the first at the new one, all year:
/// - after-hours trading ends at 20:00 New York time, which is 00:00 UTC in summer and 01:00 in
///   winter, and a daily bar that ends with its calendar day closes at 00:00 UTC, or at 04:00 or
///   05:00 where the day is New York's;
/// - pre-market trading opens at 04:00 New York time, 08:00 UTC in summer and 09:00 in winter.
///
/// So a backtest that merges the event with market data by time shows the engine the previous day's
/// last bar and prints, then the split, then the effective day's first print.
///
/// # When to override
///
/// Construct the [`Timestamp`] yourself where that gap does not hold: for a feed with overnight
/// trading (20:00 to 04:00 New York), which is already at the new scale, or for another market.
/// Choose an instant after every observation at the old scale, including the end of its last bar,
/// and no later than the first at the new one.
///
/// It does not hold either for daily bars that close 24 hours after their day's first trade. If the
/// day before `date` traded, its bar closes on `date` itself, at the time of that first trade:
/// 08:00 UTC at the earliest. With such bars alone, midnight UTC at the end of `date` serves: it is
/// after that bar, and before the one for `date`, which closes a day later.
///
/// Weekly and monthly bars that close a week or a month after their first trade can close on `date`
/// or later still. Stamp the split after the last one that opened before `date` has closed, and
/// before the next one closes.
pub fn split_event_instant(date: Date) -> Option<Timestamp> {
    Offset::UTC
        .to_timestamp(date.to_datetime(Time::constant(8, 0, 0, 0)))
        .ok()
}

/// A corporate-action market fact **bound to a specific instrument**, as yielded by a PULL
/// reference-data source (see `StockSplitSource` in `rustrade-integration`).
///
/// Generic over the instrument key `K` so the *same* descriptor serves both ends of the sourcing
/// pipeline: a **source** yields `CorporateAction<Symbol>` carrying an unresolved provider ticker
/// (e.g. `CorporateAction<SmolStr>`), and a **wrapper** resolves that symbol to the engine's
/// instrument key, producing `CorporateAction<InstrumentKey>` before constructing the engine event.
///
/// This is a *fact*, not an engine event: it carries **no rounding policy** (the source does not
/// know the account/broker) and **no resolved `effective_time` instant**. `effective_date` is the
/// calendar date the action takes effect (the market fact; `None` if the source omits it);
/// resolving it to the [`Timestamp`] the engine stamps is the caller's job via
/// [`split_event_instant`].
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Constructor, Deserialize, Serialize,
)]
// Public descriptor likely to grow (e.g. an action `id` or `declaration_date`). `#[non_exhaustive]`
// blocks downstream struct-literal construction and forces `..` in their destructuring patterns, so
// adding a field stays non-breaking for consumers that only read or match. There is no `Default`, so
// the derived `CorporateAction::new` is the only constructor; its arity grows with each field, making
// a new field a breaking change for direct `::new` callers (call it out in the changelog when added).
// `#[non_exhaustive]` shields only *Rust-code* matching/construction: this struct also derives
// `Deserialize`, so a new field without `#[serde(default)]` is still a breaking change at the data
// layer — it fails to deserialize payloads written before the field existed. Give new fields
// `#[serde(default)]` (or accept the serde break deliberately).
#[non_exhaustive]
pub struct CorporateAction<K> {
    /// The instrument the action applies to — a provider symbol at the source boundary, an engine
    /// instrument key after the wrapper's resolution.
    pub instrument: K,
    /// The corporate-action market fact (e.g. a stock-split ratio).
    pub kind: CorporateActionKind,
    /// The calendar date the action takes effect, if the source supplies one. Resolve it to the
    /// engine's stamping instant with [`split_event_instant`].
    pub effective_date: Option<Date>,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

    #[test]
    fn split_effective_instant_is_midnight_utc_on_the_date() {
        let date = jiff::civil::date(2026, 6, 22);
        let instant = split_effective_instant(date).unwrap();

        assert_eq!(instant.to_string(), "2026-06-22T00:00:00Z");
        // The last date's midnight is past the last instant.
        assert_eq!(split_effective_instant(Date::MAX), None);
        assert!(split_effective_instant(Date::MAX.yesterday().unwrap()).is_some());
    }

    /// After the last after-hours trade and the previous day's bar, and no later than the first
    /// pre-market trade, on both sides of the clock change.
    #[test]
    fn split_event_instant_is_between_the_old_scale_and_the_new() {
        for (date, after_hours_end, pre_market_open) in [
            (
                jiff::civil::date(2026, 1, 15),
                "2026-01-14T20:00:00-05:00",
                "2026-01-15T04:00:00-05:00",
            ),
            (
                jiff::civil::date(2026, 7, 15),
                "2026-07-14T20:00:00-04:00",
                "2026-07-15T04:00:00-04:00",
            ),
        ] {
            let instant = split_event_instant(date).unwrap();
            assert!(instant > after_hours_end.parse().unwrap(), "{date}");
            assert!(instant > split_effective_instant(date).unwrap(), "{date}");
            assert!(instant <= pre_market_open.parse().unwrap(), "{date}");
        }
        assert_eq!(split_event_instant(Date::MAX), None);
    }

    #[test]
    fn floor_rounds_shares_toward_zero_and_fractional_keeps_them() {
        use std::str::FromStr;
        let d = |value: &str| Decimal::from_str(value).unwrap();
        for (shares, floor) in [
            ("2.5", "2"),
            ("-2.5", "-2"),
            ("3", "3"),
            ("0.4", "0"),
            ("0", "0"),
        ] {
            assert_eq!(SplitRoundingPolicy::Floor.round_shares(d(shares)), d(floor));
            assert_eq!(
                SplitRoundingPolicy::Fractional.round_shares(d(shares)),
                d(shares)
            );
        }
    }

    #[test]
    fn the_inverse_of_a_ratio_takes_a_price_back() {
        let ratio = |value: Decimal| SplitRatio::new(value).unwrap();
        let inverse = ratio(Decimal::from(4)).inverse().unwrap();
        assert_eq!(inverse.get(), Decimal::new(25, 2));
        assert_eq!(
            Decimal::from(25) / inverse.get(),
            Decimal::from(25) * Decimal::from(4)
        );
        // Below the smallest `Decimal`, where a ratio of zero would be left.
        assert_eq!(ratio(Decimal::MAX).inverse(), None);
        // Above the largest one.
        assert_eq!(ratio(Decimal::new(1, 28)).inverse().map(SplitRatio::get), {
            Decimal::ONE.checked_div(Decimal::new(1, 28))
        });
    }

    #[test]
    fn an_undone_split_has_no_split_kind_and_keeps_its_id_on_the_wire() {
        let undo = CorporateActionKind::UndoStockSplit { id: "xyz".into() };
        assert_eq!(undo.split_kind(), None);
        let json = serde_json::to_string(&undo).unwrap();
        assert_eq!(json, r#"{"UndoStockSplit":{"id":"xyz"}}"#);
        assert_eq!(
            serde_json::from_str::<CorporateActionKind>(&json).unwrap(),
            undo
        );
    }

    /// Build a `StockSplit` from a raw ratio for assertions (panics on a non-positive ratio, which
    /// is fine in test code).
    fn split_kind_with(ratio: Decimal) -> CorporateActionKind {
        CorporateActionKind::StockSplit {
            ratio: SplitRatio::new(ratio).unwrap(),
        }
    }

    #[test]
    fn stock_split_computes_ratio_from_components() {
        // Forward 2-for-1.
        assert_eq!(
            CorporateActionKind::stock_split(Decimal::from(2), Decimal::from(1)),
            Some(split_kind_with(Decimal::from(2)))
        );
        // Reverse 1-for-10 → 0.1.
        assert_eq!(
            CorporateActionKind::stock_split(Decimal::from(1), Decimal::from(10)),
            Some(split_kind_with(Decimal::new(1, 1)))
        );
        // Inexact 3-for-2 → 1.5.
        assert_eq!(
            CorporateActionKind::stock_split(Decimal::from(3), Decimal::from(2)),
            Some(split_kind_with(Decimal::new(15, 1)))
        );
    }

    #[test]
    fn stock_split_rejects_degenerate_components() {
        // Division by zero (split_from == 0).
        assert_eq!(
            CorporateActionKind::stock_split(Decimal::from(1), Decimal::ZERO),
            None
        );
        // Zero ratio (split_to == 0).
        assert_eq!(
            CorporateActionKind::stock_split(Decimal::ZERO, Decimal::from(5)),
            None
        );
        // Single negative component — `split_to` negative alone.
        assert_eq!(
            CorporateActionKind::stock_split(Decimal::from(-2), Decimal::from(1)),
            None
        );
        // Single negative component — `split_from` negative alone (the symmetric case: a positive
        // `split_to` over a negative `split_from` yields a negative quotient the guard also rejects).
        assert_eq!(
            CorporateActionKind::stock_split(Decimal::from(2), Decimal::from(-1)),
            None
        );
        // Both-negative components: -2 / -1 = 2 is positive and would slip past a quotient-only
        // check, but the component guard rejects it (no real provider reports negative share counts).
        assert_eq!(
            CorporateActionKind::stock_split(Decimal::from(-2), Decimal::from(-1)),
            None
        );
    }

    #[test]
    fn split_ratio_rejects_non_positive() {
        assert!(SplitRatio::new(Decimal::from(2)).is_some());
        assert!(SplitRatio::new(Decimal::new(1, 1)).is_some()); // 0.1
        assert!(SplitRatio::new(Decimal::ZERO).is_none());
        assert!(SplitRatio::new(Decimal::from(-1)).is_none());
        assert_eq!(
            SplitRatio::new(Decimal::from(2)).unwrap().get(),
            Decimal::from(2)
        );
        // `From<SplitRatio> for Decimal` is the infallible inverse of `get()`.
        assert_eq!(
            Decimal::from(SplitRatio::new(Decimal::from(2)).unwrap()),
            Decimal::from(2)
        );
    }

    #[test]
    fn split_ratio_try_from_matches_new_and_carries_rejected_value() {
        // Same `> 0` rule as `new`, but `?`-friendly and the error carries the rejected value.
        assert_eq!(
            SplitRatio::try_from(Decimal::from(2)).unwrap().get(),
            Decimal::from(2)
        );
        assert_eq!(
            SplitRatio::try_from(Decimal::from(-3)),
            Err(InvalidSplitRatio(Decimal::from(-3)))
        );
        assert_eq!(
            SplitRatio::try_from(Decimal::ZERO),
            Err(InvalidSplitRatio(Decimal::ZERO))
        );
    }

    #[test]
    fn split_ratio_serde_roundtrips_and_validates() {
        // Serializes transparently as a JSON string — the same wire format a raw `Decimal`
        // produces (wire format unchanged).
        let ratio = SplitRatio::new(Decimal::from(2)).unwrap();
        let json = serde_json::to_string(&ratio).unwrap();
        assert_eq!(json, "\"2\"");
        assert_eq!(serde_json::from_str::<SplitRatio>(&json).unwrap(), ratio);

        // A fractional positive ratio (e.g. a 1-for-2 reverse split = 0.5) round-trips through the
        // validating `Deserialize` impl — the `> 0` re-check accepts sub-integer ratios.
        let frac = SplitRatio::new(Decimal::new(5, 1)).unwrap(); // 0.5
        let frac_json = serde_json::to_string(&frac).unwrap();
        assert_eq!(
            serde_json::from_str::<SplitRatio>(&frac_json).unwrap(),
            frac
        );

        // A non-positive ratio on the wire is rejected at deserialization — a persisted/replayed
        // event can never reintroduce a degenerate ratio.
        assert!(serde_json::from_str::<SplitRatio>("\"0\"").is_err());
        assert!(serde_json::from_str::<SplitRatio>("\"-1\"").is_err());
    }

    #[test]
    fn split_kind_classifies_per_occ_rules() {
        use SplitAdjustmentKind::{NonStandard, Standard};
        let split = split_kind_with;

        // Standard: whole-number forward splits.
        assert_eq!(split(Decimal::from(2)).split_kind(), Some(Standard)); // 2-for-1
        assert_eq!(split(Decimal::from(3)).split_kind(), Some(Standard)); // 3-for-1
        assert_eq!(split(Decimal::from(10)).split_kind(), Some(Standard)); // 10-for-1

        // Standard regardless of internal scale: a whole number carried at non-zero scale (2.0,
        // 3.00) is still standard. Guards the `fract().is_zero()` classifier against a future
        // `scale() == 0` regression that would misread these as non-standard.
        assert_eq!(split(Decimal::new(20, 1)).split_kind(), Some(Standard)); // 2.0
        assert_eq!(split(Decimal::new(300, 2)).split_kind(), Some(Standard)); // 3.00

        // Non-standard: fractional forward splits.
        assert_eq!(split(Decimal::new(15, 1)).split_kind(), Some(NonStandard)); // 3-for-2 = 1.5
        assert_eq!(split(Decimal::new(43, 10)).split_kind(), Some(NonStandard)); // odd fractional

        // Non-standard: every reverse split (ratio < 1).
        assert_eq!(split(Decimal::new(5, 1)).split_kind(), Some(NonStandard)); // 1-for-2 = 0.5
        assert_eq!(split(Decimal::new(1, 1)).split_kind(), Some(NonStandard)); // 1-for-10 = 0.1

        // Boundary: a 1-for-1 no-op is not a standard adjustment to apply.
        assert_eq!(split(Decimal::ONE).split_kind(), Some(NonStandard));
    }

    #[test]
    fn corporate_action_descriptor_is_generic_over_the_key() {
        let kind = split_kind_with(Decimal::from(4));
        let date = Some(jiff::civil::date(2020, 8, 31));

        // Source boundary: keyed by an unresolved provider symbol.
        let sourced = CorporateAction::new("AAPL", kind.clone(), date);
        assert_eq!(sourced.instrument, "AAPL");
        assert_eq!(sourced.effective_date, date);

        // Wrapper re-keys the same fact to an engine-style index.
        let resolved = CorporateAction::new(0_usize, sourced.kind.clone(), sourced.effective_date);
        assert_eq!(resolved.instrument, 0_usize);
        assert_eq!(resolved.kind, kind);
    }
}
