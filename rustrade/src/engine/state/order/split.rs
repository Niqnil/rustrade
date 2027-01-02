//! Rescaling the orders an instrument tracks when its shares split.
//!
//! A split changes the unit an order is counted in, not the order: a resting order for 10 shares
//! at 100 is, after a 2-for-1 split, one for 20 shares at 50. A venue that keeps such orders
//! working restates them that way, filled part included. So the engine rescales its view of each
//! tracked order exactly, with no rounding: quantities × the ratio, prices ÷ the ratio. Rounding to
//! a lot or a tick is the venue's, and its next report of the order says what it chose (see "After
//! a split" on [`TrackedOrder`]).
//!
//! What is a price is rescaled: the limit price, every trigger and activation price, a trailing
//! stop-limit's stop price and limit offset, and an [`Absolute`](TrailingOffsetType::Absolute)
//! trailing offset. A [`Percentage`](TrailingOffsetType::Percentage) or
//! [`BasisPoints`](TrailingOffsetType::BasisPoints) offset is a proportion, which a split leaves
//! as it is. The time in force is not a quantity or a price.

use crate::engine::{
    OpenOrderAtSplit,
    state::{
        order::{Orders, TrackedOrder, terms::OrderTerms},
        position::SplitError,
    },
};
use rust_decimal::Decimal;
use rustrade_execution::order::{
    OrderKind, TrailingOffsetType,
    amend::AmendPatch,
    id::ClientOrderId,
    state::{ActiveOrderState, AmendInFlight, CancelInFlight, Open, UnansweredAmend},
};
use rustrade_instrument::corporate_action::SplitRatio;
use serde::{Deserialize, Serialize};

/// Where the engine hears of a split, or of its undoing, from. It decides what becomes of an open
/// or an amend the venue has not answered yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SplitSource {
    /// An [`EngineEvent::CorporateAction`](crate::EngineEvent::CorporateAction). Nothing says
    /// whether the venue took an unanswered request before the split, so each is rescaled, as a
    /// venue that had it then adjusts it with the rest.
    Injected,
    /// The venue's own account stream. The venue sends its reports of what it took before the
    /// split ahead of the split, and those of what the split did to its orders after it. So it
    /// took an unanswered request after the split, on the terms sent, which are kept; or it took
    /// it before, its answer is late on another path, and it restates or ends the order next.
    Venue,
}

/// Which way a split takes an order's sizes and prices.
///
/// Undone by dividing by the ratio, not by multiplying by its inverse, which rounds.
#[derive(Debug, Clone, Copy)]
enum Scale {
    /// Across the split, to the new scale.
    Split(Decimal),
    /// Back across it, to the old one.
    Undo(Decimal),
}

impl SplitSource {
    /// Whether an order in `state` is rescaled.
    fn rescales(self, state: &ActiveOrderState) -> bool {
        match self {
            Self::Injected => true,
            // `None` while the venue has not reported the order open, a cancel of it included.
            Self::Venue => state.open_meta().is_some(),
        }
    }
}

impl Scale {
    fn size(self, size: Decimal) -> Option<Decimal> {
        match self {
            Self::Split(ratio) => size.checked_mul(ratio),
            Self::Undo(ratio) => size.checked_div(ratio),
        }
    }

    fn price(self, price: Decimal) -> Option<Decimal> {
        match self {
            Self::Split(ratio) => price.checked_div(ratio),
            Self::Undo(ratio) => price.checked_mul(ratio),
        }
    }
}

/// A tracked order as it was before a split, for the split to be undone.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct OrderBeforeSplit {
    cid: ClientOrderId,
    terms: OrderTerms,
    /// What had filled, or `None` for an order the venue had not yet reported open.
    filled_quantity: Option<Decimal>,
}

/// The tracked orders of one instrument, rescaled for a split but not yet written back: built by
/// [`Orders::prepare_split`], written by [`Orders::commit_split`].
#[derive(Debug)]
pub(crate) struct PreparedOrdersSplit<ExchangeKey, InstrumentKey>(
    Vec<TrackedOrder<ExchangeKey, InstrumentKey>>,
);

impl<ExchangeKey, InstrumentKey> Orders<ExchangeKey, InstrumentKey>
where
    ExchangeKey: Clone,
    InstrumentKey: Clone,
{
    /// The tracked orders a split of `ratio` rescales, rescaled, mutating nothing: every one, but
    /// for an open request unanswered at a split heard of from the venue. See [`SplitSource`].
    ///
    /// # Errors
    /// [`SplitError::Overflow`] when a rescaled value does not fit a [`Decimal`].
    pub(crate) fn prepare_split(
        &self,
        ratio: SplitRatio,
        source: SplitSource,
    ) -> Result<PreparedOrdersSplit<ExchangeKey, InstrumentKey>, SplitError> {
        self.0
            .values()
            .filter(|tracked| source.rescales(&tracked.order.state))
            .map(|tracked| {
                tracked
                    .split(Scale::Split(ratio.get()), source)
                    .ok_or(SplitError::Overflow)
            })
            .collect::<Result<_, _>>()
            .map(PreparedOrdersSplit)
    }

    /// Every tracked order a split heard of from `source` rescales, as it is now, by client order
    /// id: what [`prepare_split_undo`](Self::prepare_split_undo) puts back.
    pub(crate) fn before_split(&self, source: SplitSource) -> Vec<OrderBeforeSplit> {
        let mut orders = self
            .0
            .iter()
            .filter(|(_, tracked)| source.rescales(&tracked.order.state))
            .map(|(cid, tracked)| OrderBeforeSplit {
                cid: cid.clone(),
                terms: OrderTerms::of(&tracked.order),
                filled_quantity: tracked
                    .order
                    .state
                    .open_meta()
                    .map(|open| open.filled_quantity),
            })
            .collect::<Vec<_>>();
        // The map has no order, and two states that hold the same orders must compare equal.
        orders.sort_unstable_by(|a, b| a.cid.cmp(&b.cid));
        orders
    }

    /// The tracked orders a split of `ratio` rescaled, put back on the scale before it, mutating
    /// nothing. `before` holds each order the split rescaled, as it was before.
    ///
    /// The values of an amend still unanswered are divided back, so they can differ in the last
    /// decimal place from what was sent. They are kept if the undo is heard of from the venue: see
    /// [`SplitSource`].
    ///
    /// Only an order the venue has not reported since is put back. A report since states the
    /// venue's own word on the order, and an order sent since was never rescaled.
    ///
    /// # Errors
    /// [`SplitError::Overflow`] when a rescaled value does not fit a [`Decimal`].
    pub(crate) fn prepare_split_undo(
        &self,
        ratio: SplitRatio,
        before: &[OrderBeforeSplit],
        source: SplitSource,
    ) -> Result<PreparedOrdersSplit<ExchangeKey, InstrumentKey>, SplitError> {
        before
            .iter()
            .filter_map(|before| {
                let tracked = self.0.get(&before.cid)?;
                tracked.split_unreported().then_some((tracked, before))
            })
            .map(|(tracked, before)| {
                let mut undone = tracked
                    .split(Scale::Undo(ratio.get()), source)
                    .ok_or(SplitError::Overflow)?;
                // As they were, rather than as dividing back gives them.
                before.terms.apply_to(&mut undone.order);
                if let (Some(open), Some(filled)) =
                    (undone.order.state.open_meta_mut(), before.filled_quantity)
                {
                    open.filled_quantity = filled;
                }
                Ok(undone)
            })
            .collect::<Result<_, _>>()
            .map(PreparedOrdersSplit)
    }

    /// Write the orders `prepared` rescaled, returning each one's terms before and after.
    ///
    /// # Panics
    /// When `prepared` holds an order no longer tracked: it was prepared from these orders, so
    /// that is plan and state out of step.
    pub(crate) fn commit_split(
        &mut self,
        prepared: PreparedOrdersSplit<ExchangeKey, InstrumentKey>,
    ) -> Vec<OpenOrderAtSplit> {
        prepared
            .0
            .into_iter()
            .map(|rescaled| {
                let cid = rescaled.order.key.cid.clone();
                let post_split = OrderTerms::of(&rescaled.order);
                match self.0.insert(cid.clone(), rescaled) {
                    Some(held) => OpenOrderAtSplit {
                        cid,
                        pre_split: OrderTerms::of(&held.order),
                        post_split,
                    },
                    None => unreachable!(
                        "a split prepared order {cid} that its instrument no longer tracks"
                    ),
                }
            })
            .collect()
    }
}

impl<ExchangeKey, InstrumentKey> TrackedOrder<ExchangeKey, InstrumentKey>
where
    ExchangeKey: Clone,
    InstrumentKey: Clone,
{
    /// This order rescaled as `scale` says, marked to take the venue's next report of it, with no
    /// term stated yet. `None` when a value overflows.
    fn split(&self, scale: Scale, source: SplitSource) -> Option<Self> {
        let mut order = self.order.clone();
        split_terms(OrderTerms::of(&order), scale)?.apply_to(&mut order);
        order.state = split_state(&order.state, scale, source)?;
        Some(Self {
            order,
            // The venue stated the terms held before the split, on the old scale: none of them
            // speaks for the rescaled ones.
            terms_times: Default::default(),
            superseded_ids: self.superseded_ids.clone(),
            split_unreported: true,
        })
    }
}

/// `terms` rescaled as `scale` says, or `None` when a value overflows.
fn split_terms(terms: OrderTerms, scale: Scale) -> Option<OrderTerms> {
    Some(OrderTerms {
        price: split_price(terms.price, scale)?,
        quantity: scale.size(terms.quantity)?,
        kind: split_kind(terms.kind, scale)?,
        time_in_force: terms.time_in_force,
    })
}

/// `price` rescaled as `scale` says, `Some(None)` for no price, `None` on overflow.
fn split_price(price: Option<Decimal>, scale: Scale) -> Option<Option<Decimal>> {
    match price {
        Some(price) => scale.price(price).map(Some),
        None => Some(None),
    }
}

/// A trailing offset rescaled: an absolute one is a price; a proportion is unchanged.
fn split_offset(offset: Decimal, offset_type: TrailingOffsetType, scale: Scale) -> Option<Decimal> {
    match offset_type {
        TrailingOffsetType::Absolute => scale.price(offset),
        TrailingOffsetType::Percentage | TrailingOffsetType::BasisPoints => Some(offset),
    }
}

fn split_kind(kind: OrderKind, scale: Scale) -> Option<OrderKind> {
    Some(match kind {
        OrderKind::Market | OrderKind::Limit => kind,
        OrderKind::Stop { trigger_price } => OrderKind::Stop {
            trigger_price: scale.price(trigger_price)?,
        },
        OrderKind::StopLimit { trigger_price } => OrderKind::StopLimit {
            trigger_price: scale.price(trigger_price)?,
        },
        OrderKind::TakeProfit { trigger_price } => OrderKind::TakeProfit {
            trigger_price: scale.price(trigger_price)?,
        },
        OrderKind::TakeProfitLimit { trigger_price } => OrderKind::TakeProfitLimit {
            trigger_price: scale.price(trigger_price)?,
        },
        OrderKind::TrailingStop {
            offset,
            offset_type,
            activation_price,
        } => OrderKind::TrailingStop {
            offset: split_offset(offset, offset_type, scale)?,
            offset_type,
            activation_price: split_price(activation_price, scale)?,
        },
        OrderKind::TrailingStopLimit {
            offset,
            offset_type,
            stop_price,
            limit_offset,
        } => OrderKind::TrailingStopLimit {
            offset: split_offset(offset, offset_type, scale)?,
            offset_type,
            stop_price: scale.price(stop_price)?,
            limit_offset: scale.price(limit_offset)?,
        },
        OrderKind::TrailingStopFixedLimit {
            offset,
            offset_type,
            activation_price,
        } => OrderKind::TrailingStopFixedLimit {
            offset: split_offset(offset, offset_type, scale)?,
            offset_type,
            activation_price: split_price(activation_price, scale)?,
        },
        OrderKind::ConditionalUnresolved {
            family,
            trigger_price,
        } => OrderKind::ConditionalUnresolved {
            family,
            trigger_price: split_price(trigger_price, scale)?,
        },
        // `OrderKind` is `#[non_exhaustive]` in another crate. A kind added there carrying a
        // price must gain an arm here; until then it keeps its terms, and the venue's next report
        // of the order restates them. Warned of, so the gap shows. The audit replica runs this
        // pass too, so it warns a second time.
        other => {
            tracing::warn!(
                kind = ?other,
                "A split rescaled an order of a kind it does not know - its prices keep the old scale"
            );
            other
        }
    })
}

/// `state` with every quantity it carries rescaled as `scale` says, `None` on overflow.
fn split_state(
    state: &ActiveOrderState,
    scale: Scale,
    source: SplitSource,
) -> Option<ActiveOrderState> {
    let split_patch = |patch| match source {
        SplitSource::Injected => split_patch(patch, scale),
        SplitSource::Venue => Some(patch),
    };
    Some(match state {
        ActiveOrderState::OpenInFlight(in_flight) => ActiveOrderState::OpenInFlight(*in_flight),
        ActiveOrderState::Open(open) => ActiveOrderState::Open(split_open(open, scale)?),
        ActiveOrderState::CancelInFlight(cancel) => {
            ActiveOrderState::CancelInFlight(CancelInFlight {
                order: match &cancel.order {
                    Some(open) => Some(split_open(open, scale)?),
                    None => None,
                },
                time_sent: cancel.time_sent,
                open_sent: cancel.open_sent,
                amend: match cancel.amend {
                    Some(amend) => Some(UnansweredAmend {
                        patch: split_patch(amend.patch)?,
                        time_sent: amend.time_sent,
                    }),
                    None => None,
                },
            })
        }
        ActiveOrderState::AmendInFlight(amend) => ActiveOrderState::AmendInFlight(AmendInFlight {
            order: split_open(&amend.order, scale)?,
            patch: split_patch(amend.patch)?,
            time_sent: amend.time_sent,
        }),
    })
}

fn split_open(open: &Open, scale: Scale) -> Option<Open> {
    Some(Open {
        filled_quantity: scale.size(open.filled_quantity)?,
        ..open.clone()
    })
}

/// An amend's new values rescaled, so the order it was sent for and its answer compare on one
/// scale.
///
/// `AmendPatch` is `#[non_exhaustive]` in another crate, so its fields are rescaled in place. A
/// field added there carrying a quantity or a price must be rescaled here too.
fn split_patch(mut patch: AmendPatch, scale: Scale) -> Option<AmendPatch> {
    patch.price = split_price(patch.price, scale)?;
    patch.quantity = match patch.quantity {
        Some(quantity) => Some(scale.size(quantity)?),
        None => None,
    };
    patch.trigger_price = split_price(patch.trigger_price, scale)?;
    Some(patch)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::Timestamp;
    use rust_decimal_macros::dec;
    use rustrade_execution::order::{
        ConditionalFamily, Order, OrderKey, TimeInForce,
        id::{ClientOrderId, OrderId, StrategyId, VenueOrderId},
        state::OpenInFlight,
    };
    use rustrade_instrument::{Side, exchange::ExchangeId};

    const TIME: Timestamp = Timestamp::UNIX_EPOCH;

    fn open(filled: Decimal) -> Open {
        Open::new(VenueOrderId::Assigned(OrderId::new("1")), TIME, filled)
    }

    fn terms(price: Option<Decimal>, quantity: Decimal, kind: OrderKind) -> OrderTerms {
        OrderTerms {
            price,
            quantity,
            kind,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: true },
        }
    }

    fn orders(price: Option<Decimal>, quantity: Decimal) -> Orders<ExchangeId, u64> {
        let order = Order {
            key: OrderKey {
                exchange: ExchangeId::Simulated,
                instrument: 1,
                strategy: StrategyId::unknown(),
                cid: ClientOrderId::new("split"),
            },
            side: Side::Buy,
            price,
            quantity,
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            state: ActiveOrderState::Open(open(Decimal::ZERO)),
        };
        Orders::new([(order.key.cid.clone(), order)].into_iter().collect())
    }

    /// Every price a kind carries is divided by the ratio, a proportion is not, and the quantity
    /// is multiplied by it.
    #[test]
    fn a_split_divides_every_price_and_multiplies_the_quantity() {
        let ratio = dec!(4);
        let trailing = |offset_type| OrderKind::TrailingStop {
            offset: dec!(8),
            offset_type,
            activation_price: Some(dec!(40)),
        };
        let trailing_limit = |offset_type| OrderKind::TrailingStopLimit {
            offset: dec!(8),
            offset_type,
            stop_price: dec!(40),
            limit_offset: dec!(2),
        };
        let cases = [
            (OrderKind::Market, OrderKind::Market),
            (OrderKind::Limit, OrderKind::Limit),
            (
                OrderKind::Stop {
                    trigger_price: dec!(40),
                },
                OrderKind::Stop {
                    trigger_price: dec!(10),
                },
            ),
            (
                OrderKind::StopLimit {
                    trigger_price: dec!(40),
                },
                OrderKind::StopLimit {
                    trigger_price: dec!(10),
                },
            ),
            (
                OrderKind::TakeProfit {
                    trigger_price: dec!(40),
                },
                OrderKind::TakeProfit {
                    trigger_price: dec!(10),
                },
            ),
            (
                OrderKind::TakeProfitLimit {
                    trigger_price: dec!(40),
                },
                OrderKind::TakeProfitLimit {
                    trigger_price: dec!(10),
                },
            ),
            (
                trailing(TrailingOffsetType::Absolute),
                OrderKind::TrailingStop {
                    offset: dec!(2),
                    offset_type: TrailingOffsetType::Absolute,
                    activation_price: Some(dec!(10)),
                },
            ),
            (
                trailing(TrailingOffsetType::Percentage),
                OrderKind::TrailingStop {
                    offset: dec!(8),
                    offset_type: TrailingOffsetType::Percentage,
                    activation_price: Some(dec!(10)),
                },
            ),
            (
                OrderKind::TrailingStop {
                    offset: dec!(8),
                    offset_type: TrailingOffsetType::BasisPoints,
                    activation_price: None,
                },
                OrderKind::TrailingStop {
                    offset: dec!(8),
                    offset_type: TrailingOffsetType::BasisPoints,
                    activation_price: None,
                },
            ),
            (
                trailing_limit(TrailingOffsetType::Absolute),
                OrderKind::TrailingStopLimit {
                    offset: dec!(2),
                    offset_type: TrailingOffsetType::Absolute,
                    stop_price: dec!(10),
                    limit_offset: dec!(0.5),
                },
            ),
            (
                trailing_limit(TrailingOffsetType::BasisPoints),
                OrderKind::TrailingStopLimit {
                    offset: dec!(8),
                    offset_type: TrailingOffsetType::BasisPoints,
                    stop_price: dec!(10),
                    limit_offset: dec!(0.5),
                },
            ),
            (
                OrderKind::TrailingStopFixedLimit {
                    offset: dec!(8),
                    offset_type: TrailingOffsetType::Absolute,
                    activation_price: Some(dec!(40)),
                },
                OrderKind::TrailingStopFixedLimit {
                    offset: dec!(2),
                    offset_type: TrailingOffsetType::Absolute,
                    activation_price: Some(dec!(10)),
                },
            ),
            (
                OrderKind::TrailingStopFixedLimit {
                    offset: dec!(8),
                    offset_type: TrailingOffsetType::Percentage,
                    activation_price: None,
                },
                OrderKind::TrailingStopFixedLimit {
                    offset: dec!(8),
                    offset_type: TrailingOffsetType::Percentage,
                    activation_price: None,
                },
            ),
            (
                OrderKind::ConditionalUnresolved {
                    family: ConditionalFamily::Stop,
                    trigger_price: Some(dec!(40)),
                },
                OrderKind::ConditionalUnresolved {
                    family: ConditionalFamily::Stop,
                    trigger_price: Some(dec!(10)),
                },
            ),
        ];
        for (kind, expected) in cases {
            assert_eq!(
                split_terms(terms(Some(dec!(40)), dec!(3), kind), Scale::Split(ratio)),
                Some(terms(Some(dec!(10)), dec!(12), expected)),
                "{kind:?}"
            );
        }
        assert_eq!(
            split_terms(terms(None, dec!(3), OrderKind::Market), Scale::Split(ratio)),
            Some(terms(None, dec!(12), OrderKind::Market))
        );
    }

    /// Every filled quantity a state carries is multiplied by the ratio, and an amend's values are
    /// rescaled as the order's terms are.
    #[test]
    fn a_split_rescales_the_filled_quantity_in_every_state() {
        let ratio = dec!(2);
        let cases = [
            (
                ActiveOrderState::OpenInFlight(OpenInFlight::new(TIME)),
                ActiveOrderState::OpenInFlight(OpenInFlight::new(TIME)),
            ),
            (
                ActiveOrderState::Open(open(dec!(3))),
                ActiveOrderState::Open(open(dec!(6))),
            ),
            (
                ActiveOrderState::CancelInFlight(CancelInFlight::new(
                    Some(open(dec!(3))),
                    TIME,
                    None,
                    None,
                )),
                ActiveOrderState::CancelInFlight(CancelInFlight::new(
                    Some(open(dec!(6))),
                    TIME,
                    None,
                    None,
                )),
            ),
            (
                ActiveOrderState::CancelInFlight(CancelInFlight::new(
                    None,
                    TIME,
                    Some(Timestamp::MIN),
                    None,
                )),
                ActiveOrderState::CancelInFlight(CancelInFlight::new(
                    None,
                    TIME,
                    Some(Timestamp::MIN),
                    None,
                )),
            ),
            (
                ActiveOrderState::CancelInFlight(CancelInFlight::new(
                    Some(open(dec!(3))),
                    TIME,
                    None,
                    Some(UnansweredAmend::new(
                        AmendPatch::default().with_quantity(dec!(7)),
                        Timestamp::MIN,
                    )),
                )),
                ActiveOrderState::CancelInFlight(CancelInFlight::new(
                    Some(open(dec!(6))),
                    TIME,
                    None,
                    Some(UnansweredAmend::new(
                        AmendPatch::default().with_quantity(dec!(14)),
                        Timestamp::MIN,
                    )),
                )),
            ),
            (
                ActiveOrderState::AmendInFlight(AmendInFlight::new(
                    open(dec!(3)),
                    AmendPatch::default()
                        .with_price(dec!(10))
                        .with_quantity(dec!(7))
                        .with_trigger_price(dec!(8)),
                    TIME,
                )),
                ActiveOrderState::AmendInFlight(AmendInFlight::new(
                    open(dec!(6)),
                    AmendPatch::default()
                        .with_price(dec!(5))
                        .with_quantity(dec!(14))
                        .with_trigger_price(dec!(4)),
                    TIME,
                )),
            ),
            (
                ActiveOrderState::AmendInFlight(AmendInFlight::new(
                    open(dec!(3)),
                    AmendPatch::default(),
                    TIME,
                )),
                ActiveOrderState::AmendInFlight(AmendInFlight::new(
                    open(dec!(6)),
                    AmendPatch::default(),
                    TIME,
                )),
            ),
        ];
        for (state, expected) in cases {
            assert_eq!(
                split_state(&state, Scale::Split(ratio), SplitSource::Injected),
                Some(expected),
                "{state:?}"
            );
        }
    }

    /// At a split heard of from the venue, what the venue has not answered yet is left as sent: an
    /// order not yet open, a cancel of one included, and the values of an amend.
    #[test]
    fn a_split_the_venue_announces_keeps_what_is_unanswered_as_sent() {
        let ratio = SplitRatio::new(dec!(2)).expect("positive");
        let patch = AmendPatch::default().with_price(dec!(10));
        let amending =
            |filled| ActiveOrderState::AmendInFlight(AmendInFlight::new(open(filled), patch, TIME));
        let in_state = |state| {
            let mut orders = orders(Some(dec!(40)), dec!(3));
            for tracked in orders.0.values_mut() {
                tracked.order.state = ActiveOrderState::clone(&state);
            }
            orders
        };
        let open_sent = OpenInFlight::new(TIME);
        let unopened = [
            ActiveOrderState::OpenInFlight(open_sent),
            ActiveOrderState::CancelInFlight(CancelInFlight {
                order: None,
                time_sent: TIME,
                open_sent: Some(TIME),
                amend: None,
            }),
        ];

        for state in unopened {
            let mut orders = in_state(state);
            let before = orders.clone();
            assert!(orders.before_split(SplitSource::Venue).is_empty());
            assert_eq!(orders.before_split(SplitSource::Injected).len(), 1);
            let prepared = orders
                .prepare_split(ratio, SplitSource::Venue)
                .expect("fits");
            assert!(orders.commit_split(prepared).is_empty());
            assert_eq!(orders, before);
        }

        let mut orders = in_state(amending(dec!(1)));
        let recorded = orders.before_split(SplitSource::Venue);
        let prepared = orders
            .prepare_split(ratio, SplitSource::Venue)
            .expect("fits");
        orders.commit_split(prepared);
        let held = |orders: &Orders<ExchangeId, u64>| {
            let order = &orders.0.values().next().expect("one").order;
            (order.price, order.quantity, order.state.clone())
        };
        assert_eq!(held(&orders), (Some(dec!(20)), dec!(6), amending(dec!(2))));

        let undone = orders
            .prepare_split_undo(ratio, &recorded, SplitSource::Venue)
            .expect("fits");
        orders.commit_split(undone);
        assert_eq!(held(&orders), (Some(dec!(40)), dec!(3), amending(dec!(1))));
    }

    /// A rescale that overflows refuses the split and leaves the orders as they were.
    #[test]
    fn a_split_that_overflows_is_refused_without_changing_any_order() {
        let tiny = SplitRatio::new(dec!(0.0000000000000000000000000001)).expect("positive");
        let huge = SplitRatio::new(Decimal::MAX).expect("positive");
        for (orders, ratio) in [
            // The quantity × the ratio.
            (orders(None, dec!(2)), huge),
            // The price ÷ the ratio.
            (orders(Some(Decimal::MAX), dec!(1)), tiny),
        ] {
            let before = orders.clone();
            assert!(matches!(
                orders.prepare_split(ratio, SplitSource::Injected),
                Err(SplitError::Overflow)
            ));
            assert_eq!(orders, before);
        }
    }
}
