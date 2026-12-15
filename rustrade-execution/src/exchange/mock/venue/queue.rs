//! The arithmetic of [`QueueModel::Displayed`]: what stands ahead of a resting order at its price,
//! what a print does to it, and what a book then caps it at.
//!
//! Pure functions of prices and sizes, so that what the venue does with them (when it reads the
//! book, which orders a print reaches, what is reported) stays in the venue.

use crate::{
    fill::QueueModel,
    market::{MarketDepth, MarketSnapshot},
};
use rust_decimal::Decimal;
use rustrade_instrument::Side;
use std::cmp::Ordering;

/// What the venue knows of the queue an order rests in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Standing {
    /// The venue does not model the queue: [`QueueModel::Ignored`].
    Unmodelled,
    /// It models the queue, and does not know what is ahead of this order.
    Unknown,
    /// It models the queue, and this much is ahead of the order.
    Ahead(Decimal),
}

impl Standing {
    /// The standing of an order that records `queue_ahead`, on a venue modelling the queue as
    /// `model` says. A venue that does not model it reads nothing an order records. A quantity
    /// below zero, which only an edited snapshot holds, is read as zero.
    pub(super) fn of(model: QueueModel, queue_ahead: Option<Decimal>) -> Self {
        match (model, queue_ahead) {
            (QueueModel::Ignored, _) => Self::Unmodelled,
            (QueueModel::Displayed, None) => Self::Unknown,
            (QueueModel::Displayed, Some(ahead)) => Self::Ahead(ahead.max(Decimal::ZERO)),
        }
    }

    /// The quantity ahead of the order, where it is known.
    pub(super) fn ahead(self) -> Option<Decimal> {
        match self {
            Self::Ahead(ahead) => Some(ahead),
            Self::Unmodelled | Self::Unknown => None,
        }
    }
}

/// How good `price` is for an order resting on `side`, next to `other`: `Greater` for the price
/// that rests ahead of the other (higher for a buy, lower for a sell), `Equal` at it, `Less` behind.
fn priority(side: Side, price: Decimal, other: Decimal) -> Ordering {
    match side {
        Side::Buy => price.cmp(&other),
        Side::Sell => other.cmp(&price),
    }
}

/// The touch on `side`'s own side of the book: the best bid for a buy, the best ask for a sell.
pub(super) fn touch(side: Side, snapshot: &MarketSnapshot) -> Option<Decimal> {
    match side {
        Side::Buy => snapshot.best_bid,
        Side::Sell => snapshot.best_ask,
    }
}

/// Whether `price` is at the touch of `snapshot` on `side`'s own side of the book, or better:
/// whether an order resting there is one the model reads a queue for. `false` while the book has
/// no touch on that side.
pub(super) fn at_or_better_than_touch(
    side: Side,
    price: Decimal,
    snapshot: &MarketSnapshot,
) -> bool {
    touch(side, snapshot).is_some_and(|touch| priority(side, price, touch) != Ordering::Less)
}

/// How much `depth` shows ahead of an order that joins the book at `price` on `side` now, or
/// `None` where it does not say.
///
/// - **At the touch**, the size displayed there, if the feed gives one. A reported zero is a
///   reported size: nothing is ahead.
/// - **Better than the touch**, nothing: the order would be first at a price the book does not
///   display, so nothing is ahead of it.
/// - **Behind the touch**, `None`: the size at a price beyond the touch is not read.
/// - **With no touch** on that side, `None`: there is no book to compare with.
///
/// A size below zero is read as zero, so a book can only ever show a quantity that is not less than
/// nothing.
pub(super) fn displayed_at(
    side: Side,
    price: Decimal,
    snapshot: &MarketSnapshot,
    depth: &MarketDepth,
) -> Option<Decimal> {
    let touch = touch(side, snapshot)?;
    let size = match side {
        Side::Buy => depth.best_bid,
        Side::Sell => depth.best_ask,
    };
    match priority(side, price, touch) {
        Ordering::Greater => Some(Decimal::ZERO),
        Ordering::Equal => size.map(|size| size.max(Decimal::ZERO)),
        Ordering::Less => None,
    }
}

/// `ahead` after the book shows `displayed` at the order's price: no more than that, since what
/// left the queue is taken to have been behind the order. Unchanged where the book says nothing.
pub(super) fn capped_by_book(ahead: Decimal, displayed: Option<Decimal>) -> Decimal {
    displayed.map_or(ahead, |displayed| ahead.min(displayed.max(Decimal::ZERO)))
}

/// How a trade print's price meets an order's limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Meets {
    /// The print is behind the limit: it says nothing about the order.
    Short,
    /// The print is at the limit: some of the queue at the price traded, not necessarily the order.
    At,
    /// The print is through the limit: everything queued at the price traded first.
    Through,
}

/// How a print at `price` meets an order on `side` resting at `limit`.
pub(super) fn meets(side: Side, limit: Decimal, price: Decimal) -> Meets {
    // A print below a buy's limit, or above a sell's, is through it.
    match priority(side, limit, price) {
        Ordering::Greater => Meets::Through,
        Ordering::Equal => Meets::At,
        Ordering::Less => Meets::Short,
    }
}

/// What a print at an order's price did to it: see [`spend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Spend {
    /// How much of the order's remainder the print fills, whole of the remainder at most.
    pub(super) granted: Decimal,
    /// What is still ahead of the order.
    pub(super) ahead: Decimal,
}

/// What a print at the order's price does to it, `traded` being what is left of the print for
/// this account's orders at the price: the print spends `ahead` first, and the order is given only
/// what is left beyond it, up to `remaining`, its unfilled quantity.
///
/// A print of 5 behind 3 ahead gives 2 and leaves nothing ahead; one of 2 gives nothing and leaves
/// 1. A `traded` below zero spends nothing.
///
/// # Panics
/// If `ahead` is below zero, or `remaining` is not above it: a queue cannot be shorter than empty,
/// and an order with nothing left to fill does not rest.
pub(super) fn spend(ahead: Decimal, traded: Decimal, remaining: Decimal) -> Spend {
    assert!(
        ahead >= Decimal::ZERO,
        "a quantity ahead of {ahead} is below zero"
    );
    assert!(
        remaining > Decimal::ZERO,
        "an order with {remaining} left is not one the venue holds"
    );
    let traded = traded.max(Decimal::ZERO);
    Spend {
        granted: (traded - ahead).clamp(Decimal::ZERO, remaining),
        ahead: (ahead - traded).max(Decimal::ZERO),
    }
}
