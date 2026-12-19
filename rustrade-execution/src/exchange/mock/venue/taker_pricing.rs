//! The one way the venue prices a taker. See [`TakerPricing`].

use crate::{
    fill::{FillContext, FillModel},
    market::MarketSnapshot,
};
use rust_decimal::Decimal;
use rustrade_instrument::Side;
use std::sync::Arc;

/// The venue's [`FillModel`], reachable only through [`price`](Self::price), which decides first
/// whether a fill can happen at all.
///
/// The model sits in a private field so that no code in the venue can ask it directly and skip
/// that decision: a market whose book quotes only the other side has no one for the order to
/// trade with, whatever the model would make of the last price (see
/// [`MarketSnapshot::lacks_counterparty`]).
#[derive(Debug, Clone)]
pub(super) struct TakerPricing(Arc<dyn FillModel>);

impl TakerPricing {
    pub(super) fn new(model: Arc<dyn FillModel>) -> Self {
        Self(model)
    }

    /// The price a taker on `side` for `quantity` trades at in `market`, before slippage, or
    /// `None` where nothing prices it: the book quotes only the other side, or the model has
    /// nothing to price from.
    pub(super) fn price(
        &self,
        side: Side,
        quantity: Decimal,
        market: &MarketSnapshot,
    ) -> Option<Decimal> {
        if market.lacks_counterparty(side) {
            return None;
        }
        self.0.fill_price(&FillContext::new(side, quantity, market))
    }
}
