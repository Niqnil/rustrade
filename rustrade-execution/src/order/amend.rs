//! Amending a resting order in place: what an amend changes, what a client can amend, and the
//! answer to one.
//!
//! An amend changes a working order's price, total quantity or trigger price, and nothing else.
//! A change of side, kind or time in force is a different order: send a
//! [`CancelThenOpen`](crate::order::request::CancelThenOpen) instead.
//!
//! A client declares what it can amend in [`AmendSupport`](crate::order::amend::AmendSupport).
//! An amend it cannot carry is refused with
//! [`OrderError::AmendRefused`](crate::error::OrderError::AmendRefused), never served some other
//! way, such as by cancelling and placing a new order.

use crate::{
    error::{AmendField, AmendRefusal},
    order::{OrderKind, TimeInForce, id::VenueOrderId, request::ReduceOnly, state::Open},
};
use rust_decimal::Decimal;
use rustrade_instrument::Side;
use serde::{Deserialize, Serialize};

/// What an amend changes: each field is `Some` with its new value, or `None` to leave it.
///
/// - `price`: the new limit price. Only an order that has one (a limit, stop-limit,
///   take-profit-limit or trailing stop with a fixed limit) can change it.
/// - `quantity`: the new **total** quantity of the order, filled part included, not the quantity
///   left to fill. It must be above the quantity already filled.
/// - `trigger_price`: the new trigger of a [`Stop`](OrderKind::Stop),
///   [`StopLimit`](OrderKind::StopLimit), [`TakeProfit`](OrderKind::TakeProfit) or
///   [`TakeProfitLimit`](OrderKind::TakeProfitLimit). A trailing stop's offset and activation
///   cannot be amended.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller. Outside this crate,
/// build one from [`AmendPatch::default`] and the `with_*` methods.
#[non_exhaustive]
#[derive(
    Debug, Copy, Clone, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
pub struct AmendPatch {
    pub price: Option<Decimal>,
    pub quantity: Option<Decimal>,
    pub trigger_price: Option<Decimal>,
}

impl AmendPatch {
    /// This patch, setting the new limit price.
    pub fn with_price(self, price: Decimal) -> Self {
        Self {
            price: Some(price),
            ..self
        }
    }

    /// This patch, setting the new total quantity.
    pub fn with_quantity(self, quantity: Decimal) -> Self {
        Self {
            quantity: Some(quantity),
            ..self
        }
    }

    /// This patch, setting the new trigger price.
    pub fn with_trigger_price(self, trigger_price: Decimal) -> Self {
        Self {
            trigger_price: Some(trigger_price),
            ..self
        }
    }

    /// The fields this patch sets, in the order price, quantity, trigger price.
    pub fn fields(&self) -> impl Iterator<Item = AmendField> {
        [
            self.price.map(|_| AmendField::Price),
            self.quantity.map(|_| AmendField::Quantity),
            self.trigger_price.map(|_| AmendField::TriggerPrice),
        ]
        .into_iter()
        .flatten()
    }

    /// Checks this patch against the order it amends, `current`, and returns the order as the
    /// patch would leave it.
    ///
    /// `filled` is the quantity already filled. Refused when the patch sets nothing, or changes
    /// nothing; when it sets a price on an order without one, or a trigger on a kind without
    /// one; or when its quantity is not above `filled`.
    pub fn apply(
        &self,
        current: &AmendTarget,
        filled: Decimal,
    ) -> Result<AmendTarget, AmendRefusal> {
        let mut amended = current.clone();

        if let Some(price) = self.price {
            if current.price.is_none() || current.kind.is_conditional_unresolved() {
                return Err(AmendRefusal::NotOnKind {
                    field: AmendField::Price,
                });
            }
            amended.price = Some(price);
        }

        if let Some(quantity) = self.quantity {
            if quantity <= filled {
                return Err(AmendRefusal::QuantityNotAboveFilled { filled });
            }
            amended.quantity = quantity;
        }

        if let Some(trigger_price) = self.trigger_price {
            amended.kind = match current.kind {
                OrderKind::Stop { .. } => OrderKind::Stop { trigger_price },
                OrderKind::StopLimit { .. } => OrderKind::StopLimit { trigger_price },
                OrderKind::TakeProfit { .. } => OrderKind::TakeProfit { trigger_price },
                OrderKind::TakeProfitLimit { .. } => OrderKind::TakeProfitLimit { trigger_price },
                _ => {
                    return Err(AmendRefusal::NotOnKind {
                        field: AmendField::TriggerPrice,
                    });
                }
            };
        }

        if amended == *current {
            return Err(AmendRefusal::NoChange);
        }

        Ok(amended)
    }
}

/// What an amend made at the venue does to an order: see [`AmendPatch::apply_at_venue`].
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum VenueAmend {
    /// The order as the patch leaves it, still working.
    Amended(AmendTarget),
    /// The patch's quantity is not above what has filled, so nothing is left to fill and the
    /// order ends.
    Ends,
}

impl AmendPatch {
    /// [`apply`](Self::apply) for an amend the venue makes itself, as a change outside any client
    /// is: a positive quantity not above `filled` ends the order, as a venue that accepts such an
    /// amend does, rather than refusing it. The rest of the patch is checked as `apply` checks
    /// it, except that the end is a change, so a patch whose other fields change nothing is not
    /// refused for it. A quantity of zero or less is refused as `apply` refuses it.
    pub(crate) fn apply_at_venue(
        &self,
        current: &AmendTarget,
        filled: Decimal,
    ) -> Result<VenueAmend, AmendRefusal> {
        match self.quantity {
            Some(quantity) if quantity <= filled && quantity > Decimal::ZERO => {
                let rest = Self {
                    quantity: None,
                    ..*self
                };
                match rest.apply(current, filled) {
                    Ok(_) | Err(AmendRefusal::NoChange) => Ok(VenueAmend::Ends),
                    Err(refusal) => Err(refusal),
                }
            }
            _ => self.apply(current, filled).map(VenueAmend::Amended),
        }
    }
}

/// The order an amend applies to, as tracked when the amend was sent.
///
/// A venue that takes an amend only as the whole order sent again reads the fields an amend
/// leaves from here.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct AmendTarget {
    pub side: Side,
    pub price: Option<Decimal>,
    pub quantity: Decimal,
    pub kind: OrderKind,
    /// [`TimeInForce::Unreported`] when the venue never stated it, for an order the engine
    /// adopted from a report that did not. A client that sends the whole order again to amend it
    /// must read it with [`AmendTarget::known_time_in_force`], which refuses that stand-in.
    pub time_in_force: TimeInForce,
    /// As the order was opened with: see [`RequestOpen::reduce_only`](super::request::RequestOpen::reduce_only).
    ///
    /// `None` when the flag is not known: the engine knows it only for an order it sent itself,
    /// not for one it adopted from a venue's listing of open orders (at start-up or after a
    /// reconnect) or one placed outside it. A client that sends the whole order again must not
    /// guess it: read it with [`AmendTarget::known_reduce_only`], which refuses the amend when
    /// it is `None`.
    pub reduce_only: Option<ReduceOnly>,
}

impl AmendTarget {
    /// The order's reduce-only flag, for a client that must send it again with the amend.
    ///
    /// # Errors
    /// [`AmendRefusal::ReduceOnlyUnknown`] when the flag is not known, since sending the order
    /// again without it could turn a reduce-only order into one that opens a position.
    pub fn known_reduce_only(&self) -> Result<ReduceOnly, AmendRefusal> {
        self.reduce_only.ok_or(AmendRefusal::ReduceOnlyUnknown)
    }

    /// The order's time in force, for a client that must send it again with the amend.
    ///
    /// # Errors
    /// [`AmendRefusal::TimeInForceUnknown`] when it is [`TimeInForce::Unreported`]: the venue
    /// never stated it, and that stand-in is never sent to a venue.
    pub fn known_time_in_force(&self) -> Result<TimeInForce, AmendRefusal> {
        match self.time_in_force {
            TimeInForce::Unreported => Err(AmendRefusal::TimeInForceUnknown),
            time_in_force => Ok(time_in_force),
        }
    }
}

/// An amend of a working order, as sent to a client.
///
/// The engine builds it from the order it tracks: `id` and `current` describe that order, and
/// `patch` is the change.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller. Outside this crate,
/// build one with [`RequestAmend::new`].
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct RequestAmend {
    /// How the venue addresses the order: an amend applies only to an order the venue has
    /// acknowledged. [`VenueOrderId::ClientAssigned`] means by the `ClientOrderId` in the
    /// request's key.
    pub id: VenueOrderId,
    /// What to change.
    pub patch: AmendPatch,
    /// The order before the change.
    pub current: AmendTarget,
    /// The quantity already filled when the amend was sent.
    pub filled: Decimal,
}

impl RequestAmend {
    pub fn new(id: VenueOrderId, patch: AmendPatch, current: AmendTarget, filled: Decimal) -> Self {
        Self {
            id,
            patch,
            current,
            filled,
        }
    }

    /// The order as this amend would leave it.
    ///
    /// # Errors
    /// As [`AmendPatch::apply`].
    pub fn amended(&self) -> Result<AmendTarget, AmendRefusal> {
        self.patch.apply(&self.current, self.filled)
    }
}

/// The answer to an amend the venue made: the order as it now stands.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller. Outside this crate,
/// build one with [`Amended::new`].
#[non_exhaustive]
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct Amended {
    /// The order's state after the amend, with the identifier the venue now addresses it by.
    pub open: Open,
    /// The order's limit price after the amend.
    pub price: Option<Decimal>,
    /// The order's total quantity after the amend, filled part included.
    pub quantity: Decimal,
    /// The order's kind after the amend, carrying its trigger price.
    pub kind: OrderKind,
    /// The identifier the venue addressed the order by before the amend, when the amend changed
    /// it. `None` when the order kept its identifier.
    pub previous_id: Option<VenueOrderId>,
}

impl Amended {
    pub fn new(
        open: Open,
        price: Option<Decimal>,
        quantity: Decimal,
        kind: OrderKind,
        previous_id: Option<VenueOrderId>,
    ) -> Self {
        Self {
            open,
            price,
            quantity,
            kind,
            previous_id,
        }
    }
}

/// Whether a client can amend one field of an order.
#[derive(
    Debug, Copy, Clone, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
pub enum AmendAllowed {
    /// The field cannot be amended.
    #[default]
    Unsupported,
    /// The field can be amended to any value.
    Any,
    /// The field can only be lowered.
    DecreaseOnly,
}

/// What an amend does to an order's place in the venue's queue.
#[non_exhaustive]
#[derive(
    Debug, Copy, Clone, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize,
)]
pub enum AmendPriority {
    /// The venue does not say.
    #[default]
    Unknown,
    /// The order keeps its place when only its quantity is lowered; any other amend sends it to
    /// the back of the queue at its price.
    KeptOnQuantityDecrease,
    /// Every amend sends the order to the back of the queue at its price, whatever it changes, as
    /// on a venue that carries out an amend by replacing the order with a new one.
    Lost,
}

/// What a client can amend.
///
/// [`ExecutionClient::amend_support`](crate::client::ExecutionClient::amend_support) declares it,
/// and the engine's `ExecutionManager` refuses an amend it does not
/// [`permit`](Self::permits) without sending it. A client may still refuse an amend this permits,
/// for what only the venue knows, such as an instrument or order type it cannot amend.
///
/// `#[non_exhaustive]`, so a field can be added without breaking a caller. Outside this crate,
/// start from [`AmendSupport::NONE`] and the `with_*` methods.
///
/// The [`Default`] is [`AmendSupport::NONE`].
#[non_exhaustive]
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct AmendSupport {
    pub price: AmendAllowed,
    pub quantity: AmendAllowed,
    pub trigger_price: AmendAllowed,
    /// Whether one amend may change more than one field. When `false`, an amend setting two or
    /// more is refused, rather than applied in part.
    pub multi_field: bool,
    /// Whether an amended order keeps the identifier the venue addresses it by.
    pub keeps_id: bool,
    /// What an amend does to the order's queue position.
    pub priority: AmendPriority,
}

impl Default for AmendSupport {
    /// [`AmendSupport::NONE`]: nothing can be amended.
    fn default() -> Self {
        Self::NONE
    }
}

impl AmendSupport {
    /// Nothing can be amended: every amend is refused.
    pub const NONE: Self = Self {
        price: AmendAllowed::Unsupported,
        quantity: AmendAllowed::Unsupported,
        trigger_price: AmendAllowed::Unsupported,
        multi_field: false,
        keeps_id: true,
        priority: AmendPriority::Unknown,
    };

    /// Every field can be amended to any value, several at once, and the order keeps its
    /// identifier.
    pub const ALL: Self = Self {
        price: AmendAllowed::Any,
        quantity: AmendAllowed::Any,
        trigger_price: AmendAllowed::Any,
        multi_field: true,
        keeps_id: true,
        priority: AmendPriority::Unknown,
    };

    pub fn with_price(self, price: AmendAllowed) -> Self {
        Self { price, ..self }
    }

    pub fn with_quantity(self, quantity: AmendAllowed) -> Self {
        Self { quantity, ..self }
    }

    pub fn with_trigger_price(self, trigger_price: AmendAllowed) -> Self {
        Self {
            trigger_price,
            ..self
        }
    }

    pub fn with_multi_field(self, multi_field: bool) -> Self {
        Self {
            multi_field,
            ..self
        }
    }

    pub fn with_keeps_id(self, keeps_id: bool) -> Self {
        Self { keeps_id, ..self }
    }

    pub fn with_priority(self, priority: AmendPriority) -> Self {
        Self { priority, ..self }
    }

    /// Whether nothing can be amended.
    pub fn is_none(&self) -> bool {
        [self.price, self.quantity, self.trigger_price]
            .iter()
            .all(|allowed| *allowed == AmendAllowed::Unsupported)
    }

    /// Checks `request` against what this declares.
    ///
    /// # Errors
    /// - [`AmendRefusal::Unsupported`] for the first field the request changes that cannot be
    ///   amended;
    /// - [`AmendRefusal::Increase`] for a field that can only be lowered and is raised;
    /// - [`AmendRefusal::NotOnKind`] for a field that can only be lowered and the order's kind
    ///   does not have. Other checks of the order's kind are
    ///   [`RequestAmend::amended`](RequestAmend::amended)'s;
    /// - [`AmendRefusal::MultipleFields`] for a request changing more than one field where
    ///   [`multi_field`](Self::multi_field) is `false`.
    pub fn permits(&self, request: &RequestAmend) -> Result<(), AmendRefusal> {
        let patch = &request.patch;
        let current = &request.current;
        let current_trigger = trigger_price(&current.kind);

        for (field, allowed, new, old) in [
            (AmendField::Price, self.price, patch.price, current.price),
            (
                AmendField::Quantity,
                self.quantity,
                patch.quantity,
                Some(current.quantity),
            ),
            (
                AmendField::TriggerPrice,
                self.trigger_price,
                patch.trigger_price,
                current_trigger,
            ),
        ] {
            let Some(new) = new else { continue };
            match allowed {
                AmendAllowed::Unsupported => return Err(AmendRefusal::Unsupported { field }),
                AmendAllowed::Any => {}
                AmendAllowed::DecreaseOnly => match old {
                    None => return Err(AmendRefusal::NotOnKind { field }),
                    Some(old) if new > old => return Err(AmendRefusal::Increase { field }),
                    Some(_) => {}
                },
            }
        }

        if !self.multi_field && patch.fields().count() > 1 {
            return Err(AmendRefusal::MultipleFields);
        }

        Ok(())
    }
}

/// The trigger price of a kind whose trigger can be amended.
fn trigger_price(kind: &OrderKind) -> Option<Decimal> {
    match kind {
        OrderKind::Stop { trigger_price }
        | OrderKind::StopLimit { trigger_price }
        | OrderKind::TakeProfit { trigger_price }
        | OrderKind::TakeProfitLimit { trigger_price } => Some(*trigger_price),
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use crate::order::id::OrderId;
    use rust_decimal_macros::dec;

    fn target(kind: OrderKind, price: Option<Decimal>) -> AmendTarget {
        AmendTarget {
            side: Side::Buy,
            price,
            quantity: dec!(10),
            kind,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: false },
            reduce_only: Some(ReduceOnly::No),
        }
    }

    fn limit() -> AmendTarget {
        target(OrderKind::Limit, Some(dec!(100)))
    }

    fn request(patch: AmendPatch, current: AmendTarget) -> RequestAmend {
        RequestAmend::new(
            VenueOrderId::Assigned(OrderId::new("1")),
            patch,
            current,
            dec!(0),
        )
    }

    #[test]
    fn a_time_in_force_the_venue_never_stated_is_not_known() {
        assert_eq!(
            limit().known_time_in_force(),
            Ok(TimeInForce::GoodUntilCancelled { post_only: false })
        );
        let unreported = AmendTarget {
            time_in_force: TimeInForce::Unreported,
            ..limit()
        };
        assert_eq!(
            unreported.known_time_in_force(),
            Err(AmendRefusal::TimeInForceUnknown)
        );
    }

    #[test]
    fn a_patch_sets_only_the_fields_it_names() {
        let amended = AmendPatch::default()
            .with_price(dec!(99))
            .apply(&limit(), dec!(0))
            .unwrap();
        assert_eq!(amended.price, Some(dec!(99)));
        assert_eq!(amended.quantity, dec!(10));
        assert_eq!(amended.kind, OrderKind::Limit);
    }

    #[test]
    fn a_patch_that_changes_nothing_is_refused() {
        assert_eq!(
            AmendPatch::default().apply(&limit(), dec!(0)),
            Err(AmendRefusal::NoChange)
        );
        assert_eq!(
            AmendPatch::default()
                .with_price(dec!(100))
                .apply(&limit(), dec!(0)),
            Err(AmendRefusal::NoChange)
        );
    }

    #[test]
    fn a_quantity_must_stay_above_what_filled() {
        assert_eq!(
            AmendPatch::default()
                .with_quantity(dec!(4))
                .apply(&limit(), dec!(4)),
            Err(AmendRefusal::QuantityNotAboveFilled { filled: dec!(4) })
        );
        assert_eq!(
            AmendPatch::default()
                .with_quantity(dec!(5))
                .apply(&limit(), dec!(4))
                .unwrap()
                .quantity,
            dec!(5)
        );
    }

    /// At the venue, a positive quantity not above what filled ends the order instead of being
    /// refused, whatever else the patch changes or leaves; a field the order cannot take is still
    /// refused, as are a quantity of zero or less, and a quantity above the fill amends as `apply`
    /// does.
    #[test]
    fn at_the_venue_a_quantity_not_above_what_filled_ends_the_order() {
        for quantity in [dec!(4), dec!(3)] {
            for patch in [
                AmendPatch::default().with_quantity(quantity),
                AmendPatch::default()
                    .with_quantity(quantity)
                    .with_price(dec!(99)),
                AmendPatch::default()
                    .with_quantity(quantity)
                    .with_price(dec!(100)),
            ] {
                assert_eq!(
                    patch.apply_at_venue(&limit(), dec!(4)),
                    Ok(VenueAmend::Ends),
                    "{patch:?}"
                );
            }
        }
        assert_eq!(
            AmendPatch::default()
                .with_quantity(dec!(4))
                .with_trigger_price(dec!(90))
                .apply_at_venue(&limit(), dec!(4)),
            Err(AmendRefusal::NotOnKind {
                field: AmendField::TriggerPrice
            })
        );
        for quantity in [dec!(0), dec!(-1)] {
            assert_eq!(
                AmendPatch::default()
                    .with_quantity(quantity)
                    .apply_at_venue(&limit(), dec!(4)),
                Err(AmendRefusal::QuantityNotAboveFilled { filled: dec!(4) })
            );
        }
        let above = AmendPatch::default().with_quantity(dec!(5));
        assert_eq!(
            above.apply_at_venue(&limit(), dec!(4)),
            above.apply(&limit(), dec!(4)).map(VenueAmend::Amended)
        );
        assert_eq!(
            AmendPatch::default().apply_at_venue(&limit(), dec!(4)),
            Err(AmendRefusal::NoChange)
        );
    }

    #[test]
    fn a_price_needs_an_order_with_one() {
        let stop = target(
            OrderKind::Stop {
                trigger_price: dec!(90),
            },
            None,
        );
        assert_eq!(
            AmendPatch::default()
                .with_price(dec!(95))
                .apply(&stop, dec!(0)),
            Err(AmendRefusal::NotOnKind {
                field: AmendField::Price
            })
        );
    }

    /// Each kind with a trigger: a `Stop`, `StopLimit`, `TakeProfit` and `TakeProfitLimit` at
    /// `trigger_price`.
    fn triggered_kinds(trigger_price: Decimal) -> [OrderKind; 4] {
        [
            OrderKind::Stop { trigger_price },
            OrderKind::StopLimit { trigger_price },
            OrderKind::TakeProfit { trigger_price },
            OrderKind::TakeProfitLimit { trigger_price },
        ]
    }

    #[test]
    fn a_trigger_moves_the_trigger_of_every_kind_with_one() {
        for (kind, moved) in triggered_kinds(dec!(90))
            .into_iter()
            .zip(triggered_kinds(dec!(92)))
        {
            let amended = AmendPatch::default()
                .with_trigger_price(dec!(92))
                .apply(&target(kind, None), dec!(0))
                .unwrap();
            assert_eq!(amended.kind, moved);
        }
    }

    #[test]
    fn a_trigger_moves_the_trigger_of_its_kind() {
        let stop_limit = target(
            OrderKind::StopLimit {
                trigger_price: dec!(90),
            },
            Some(dec!(89)),
        );
        let amended = AmendPatch::default()
            .with_trigger_price(dec!(92))
            .apply(&stop_limit, dec!(0))
            .unwrap();
        assert_eq!(
            amended.kind,
            OrderKind::StopLimit {
                trigger_price: dec!(92)
            }
        );
        assert_eq!(amended.price, Some(dec!(89)));

        assert_eq!(
            AmendPatch::default()
                .with_trigger_price(dec!(92))
                .apply(&limit(), dec!(0)),
            Err(AmendRefusal::NotOnKind {
                field: AmendField::TriggerPrice
            })
        );
    }

    #[test]
    fn support_refuses_a_field_it_cannot_amend() {
        let request = request(AmendPatch::default().with_price(dec!(99)), limit());
        assert_eq!(
            AmendSupport::NONE.permits(&request),
            Err(AmendRefusal::Unsupported {
                field: AmendField::Price
            })
        );
        assert_eq!(AmendSupport::ALL.permits(&request), Ok(()));
    }

    #[test]
    fn support_for_decreases_only_refuses_an_increase() {
        let support = AmendSupport::NONE.with_quantity(AmendAllowed::DecreaseOnly);
        assert_eq!(
            support.permits(&request(
                AmendPatch::default().with_quantity(dec!(11)),
                limit()
            )),
            Err(AmendRefusal::Increase {
                field: AmendField::Quantity
            })
        );
        assert_eq!(
            support.permits(&request(
                AmendPatch::default().with_quantity(dec!(10)),
                limit()
            )),
            Ok(())
        );
        assert_eq!(
            support.permits(&request(
                AmendPatch::default().with_quantity(dec!(9)),
                limit()
            )),
            Ok(())
        );
    }

    /// A trigger that can only be lowered is compared with the order's own trigger, whatever
    /// its kind.
    #[test]
    fn support_for_trigger_decreases_reads_the_current_trigger() {
        let support = AmendSupport::NONE.with_trigger_price(AmendAllowed::DecreaseOnly);
        for kind in triggered_kinds(dec!(90)) {
            let order = target(kind, None);
            let to = |trigger| {
                request(
                    AmendPatch::default().with_trigger_price(trigger),
                    order.clone(),
                )
            };
            assert_eq!(
                support.permits(&to(dec!(91))),
                Err(AmendRefusal::Increase {
                    field: AmendField::TriggerPrice
                }),
                "{kind:?}"
            );
            assert_eq!(support.permits(&to(dec!(89))), Ok(()), "{kind:?}");
        }
    }

    /// A field that can only be lowered, on an order whose kind does not have it, is refused as
    /// not on the kind: there is nothing to compare with.
    #[test]
    fn support_for_decreases_only_refuses_a_field_the_kind_lacks() {
        let support = AmendSupport::NONE.with_trigger_price(AmendAllowed::DecreaseOnly);
        assert_eq!(
            support.permits(&request(
                AmendPatch::default().with_trigger_price(dec!(1)),
                limit()
            )),
            Err(AmendRefusal::NotOnKind {
                field: AmendField::TriggerPrice
            })
        );
    }

    #[test]
    fn support_builders_set_their_field_only() {
        let support = AmendSupport::NONE
            .with_price(AmendAllowed::Any)
            .with_quantity(AmendAllowed::DecreaseOnly)
            .with_trigger_price(AmendAllowed::Any)
            .with_multi_field(true)
            .with_keeps_id(false)
            .with_priority(AmendPriority::KeptOnQuantityDecrease);
        assert_eq!(
            support,
            AmendSupport {
                price: AmendAllowed::Any,
                quantity: AmendAllowed::DecreaseOnly,
                trigger_price: AmendAllowed::Any,
                multi_field: true,
                keeps_id: false,
                priority: AmendPriority::KeptOnQuantityDecrease,
            }
        );
        assert_eq!(AmendSupport::default(), AmendSupport::NONE);
    }

    #[test]
    fn support_for_one_field_refuses_two() {
        let request = request(
            AmendPatch::default()
                .with_price(dec!(99))
                .with_quantity(dec!(9)),
            limit(),
        );
        assert_eq!(
            AmendSupport::ALL.with_multi_field(false).permits(&request),
            Err(AmendRefusal::MultipleFields)
        );
        assert_eq!(AmendSupport::ALL.permits(&request), Ok(()));
    }

    #[test]
    fn none_is_none_and_all_is_not() {
        assert!(AmendSupport::NONE.is_none());
        assert!(!AmendSupport::ALL.is_none());
        assert!(
            !AmendSupport::NONE
                .with_trigger_price(AmendAllowed::Any)
                .is_none()
        );
    }

    /// A client that sends the whole order again reads the reduce-only flag when it is known,
    /// and refuses the amend when it is not.
    #[test]
    fn known_reduce_only_refuses_an_unknown_flag() {
        let mut current = limit();
        current.reduce_only = Some(ReduceOnly::Position);
        assert_eq!(current.known_reduce_only(), Ok(ReduceOnly::Position));
        current.reduce_only = None;
        assert_eq!(
            current.known_reduce_only(),
            Err(AmendRefusal::ReduceOnlyUnknown)
        );
    }
}
