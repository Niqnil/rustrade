//! The engine's settlement of an open or an amend whose outcome is unknown, on the lookup loop
//! in [`rustrade_execution::client::unknown_outcome`]. A cancel is settled with
//! [`look_up_cancel`](rustrade_execution::client::unknown_outcome::look_up_cancel) itself.

use rustrade_execution::{
    client::{
        OrderStatusClient, VenueOrderStatus,
        unknown_outcome::{LookupEnd, LookupStep, look_up_order},
    },
    order::{Order, UnindexedInactiveOrder, UnindexedOrderKey, amend::AmendTarget, state::Open},
};
use rustrade_instrument::{exchange::ExchangeId, instrument::name::InstrumentNameExchange};
use std::time::Duration;
use tokio::time::Instant;

/// How the [`ExecutionManager`](super::manager::ExecutionManager) settles a request whose outcome
/// is unknown. Set per venue with
/// [`AccountStreamOptions::with_unknown_outcome`](super::manager::AccountStreamOptions::with_unknown_outcome);
/// [`ExecutionBuilder::add_live`](super::builder::ExecutionBuilder::add_live) uses [`Default`].
/// An order the lookups cannot settle stays in flight, and the engine's in-flight deadline flags
/// it with [`InFlightOverdue`](crate::engine::in_flight::InFlightOverdue).
pub use rustrade_execution::client::unknown_outcome::UnknownOutcomeLookup;

/// What the lookups of an order found.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum LookupOutcome {
    /// The order is live at the venue, in this state.
    Live(Box<Order<ExchangeId, InstrumentNameExchange, Open>>),
    /// The order has ended, as this says.
    Ended(Box<UnindexedInactiveOrder>),
    /// The venue answered `Unknown` as many times in a row as the policy asks.
    NeverPlaced,
    /// The lookups ran out without a conclusion.
    Exhausted,
}

/// Look the order under `key`, handed to the client at `sent`, up at the venue as `policy` says,
/// until it is found
/// or concluded never placed, or the lookups run out. A lookup still unanswered after
/// `lookup_timeout` counts as failed.
pub(crate) async fn look_up_unknown_outcome<Client>(
    client: &Client,
    key: &UnindexedOrderKey,
    sent: Instant,
    policy: UnknownOutcomeLookup,
    lookup_timeout: Duration,
) -> LookupOutcome
where
    Client: OrderStatusClient + Sync,
{
    let found = look_up_order(
        client,
        key,
        sent,
        policy,
        lookup_timeout,
        "open",
        |status| match status {
            VenueOrderStatus::Live(order) => LookupStep::Found(LookupOutcome::Live(order)),
            VenueOrderStatus::Ended(order) => LookupStep::Found(LookupOutcome::Ended(order)),
            VenueOrderStatus::Unknown => LookupStep::Unknown(()),
        },
    )
    .await;
    match found {
        LookupEnd::Found(outcome) => outcome,
        LookupEnd::Concluded(()) => LookupOutcome::NeverPlaced,
        // `Exhausted`, and any end added later: the lookups concluded nothing.
        _ => LookupOutcome::Exhausted,
    }
}

/// What the lookups of an order whose amend's outcome is unknown found.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum AmendLookupOutcome {
    /// The order is live at the venue, no longer as it was before the amend: the venue's state
    /// and terms, to adopt.
    Live(Box<Order<ExchangeId, InstrumentNameExchange, Open>>),
    /// The order has ended, as this says.
    Ended(Box<UnindexedInactiveOrder>),
    /// The venue listed the order as it was before the amend as many times in a row as the policy
    /// asks.
    NotApplied,
    /// The lookups ran out without a conclusion.
    Exhausted,
}

/// Look up at the venue the order under `key` whose amend, handed to the client at `sent`, has an
/// unknown outcome, as [`look_up_unknown_outcome`] does an open.
///
/// The order listed with `before`'s price, quantity and kind counts as `Unknown` does for an
/// open: the venue may not have applied the amend yet, so only `unknowns_to_conclude` such
/// listings in a row after the grace period conclude it was not. Listed any other way, the order
/// is found, and its terms are the venue's. A venue that does not know the order at all is
/// asked again, and never concludes anything.
pub(crate) async fn look_up_unknown_amend<Client>(
    client: &Client,
    key: &UnindexedOrderKey,
    before: &AmendTarget,
    sent: Instant,
    policy: UnknownOutcomeLookup,
    lookup_timeout: Duration,
) -> AmendLookupOutcome
where
    Client: OrderStatusClient + Sync,
{
    let found = look_up_order(
        client,
        key,
        sent,
        policy,
        lookup_timeout,
        "amend",
        |status| match status {
            VenueOrderStatus::Live(order)
                if order.price == before.price
                    && order.quantity == before.quantity
                    && order.kind == before.kind =>
            {
                LookupStep::Unknown(())
            }
            VenueOrderStatus::Live(order) => LookupStep::Found(AmendLookupOutcome::Live(order)),
            VenueOrderStatus::Ended(order) => LookupStep::Found(AmendLookupOutcome::Ended(order)),
            VenueOrderStatus::Unknown => LookupStep::Retry,
        },
    )
    .await;
    match found {
        LookupEnd::Found(outcome) => outcome,
        LookupEnd::Concluded(()) => AmendLookupOutcome::NotApplied,
        // `Exhausted`, and any end added later: the lookups concluded nothing.
        _ => AmendLookupOutcome::Exhausted,
    }
}
