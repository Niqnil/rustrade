//! A book that quotes one side only. The side it lacks has no one to trade with, so the venue gives
//! an order that would take from it no price, whatever its fill model makes of the last price: a
//! market order is refused, a limit does not cross, and the side the book does quote trades as
//! ever. A market with no book at all still trades at its last price.

use super::*;
use crate::fill::{LastPriceFillModel, MidpointFillModel};

/// Offers at 101 and no bids, after a trade at 100.
fn ask_only() -> MarketSnapshot {
    MarketSnapshot {
        best_bid: None,
        best_ask: Some(d("101")),
        last_price: Some(d("100")),
    }
}

fn models() -> [SimFillConfig; 3] {
    [
        SimFillConfig::LastPrice(LastPriceFillModel),
        SimFillConfig::BidAsk(BidAskFillModel),
        SimFillConfig::Midpoint(MidpointFillModel),
    ]
}

/// A funded venue under `model`, holding `market` for the instrument.
fn venue_at(model: SimFillConfig, market: MarketSnapshot) -> SimulatedVenue {
    let config = spot_config_with_fill("10", "1000000", FeeModelConfig::default(), model);
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(
        venue
            .apply_market(&instrument_name(), MarketObservation::new(market), time(1))
            .is_empty()
    );
    venue
}

fn refusal(outcome: &OpenOutcome) -> &str {
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::OrderRejected(reason),
        ))) => reason,
        other => panic!("expected an OrderRejected, got: {other:?}"),
    }
}

#[test]
fn a_market_sell_on_a_book_with_no_bid_is_refused_under_every_model() {
    for model in models() {
        let mut venue = make_venue("10", "10000");
        venue.fill_model = taker_pricing::TakerPricing::new(Arc::new(model));

        let outcome = venue.open_order(sell_request("1", Some(ask_only())));

        let reason = refusal(&outcome);
        assert!(
            reason.contains("the book quotes no bid to sell to"),
            "{model:?}: {reason}"
        );
        assert!(outcome.events.is_empty(), "{model:?}");
    }
}

#[test]
fn a_market_buy_on_a_book_with_no_offer_is_refused_naming_the_missing_side() {
    let bid_only = MarketSnapshot {
        best_bid: Some(d("99")),
        best_ask: None,
        last_price: Some(d("100")),
    };
    let mut venue = make_venue("0", "10000");
    venue.fill_model =
        taker_pricing::TakerPricing::new(Arc::new(SimFillConfig::BidAsk(BidAskFillModel)));

    let outcome = venue.open_order(buy_request("1", Some(bid_only)));

    let reason = refusal(&outcome);
    assert!(
        reason.contains("the book quotes no ask to buy from"),
        "{reason}"
    );
}

/// The venue decides whether a fill can happen, so a model of the caller's own is not asked for a
/// side the book lacks, however willing it is to price one.
#[test]
fn a_custom_fill_model_is_not_asked_to_price_a_side_the_book_lacks() {
    #[derive(Debug)]
    struct Anything;
    impl FillModel for Anything {
        fn fill_price(&self, _: &FillContext<'_>) -> Option<Decimal> {
            Some(d("100"))
        }
    }
    let mut venue = make_venue("10", "10000");
    venue.fill_model = taker_pricing::TakerPricing::new(Arc::new(Anything));

    let outcome = venue.open_order(sell_request("1", Some(ask_only())));
    assert!(refusal(&outcome).contains("no bid"));

    // The side the book quotes is the model's to price, as ever.
    let outcome = venue.open_order(buy_request("1", Some(ask_only())));
    assert_eq!(filled_trade(&outcome).price, d("100"));
}

/// The side the book quotes trades as it would beside the other: at the touch under the models
/// that read the book, at the last price under the one that reads that first.
#[test]
fn the_side_a_one_sided_book_quotes_trades_as_ever() {
    for (model, price) in [
        (SimFillConfig::LastPrice(LastPriceFillModel), "100"),
        (SimFillConfig::BidAsk(BidAskFillModel), "101"),
        (SimFillConfig::Midpoint(MidpointFillModel), "101"),
    ] {
        let mut venue = make_venue("0", "10000");
        venue.fill_model = taker_pricing::TakerPricing::new(Arc::new(model));

        let outcome = venue.open_order(buy_request("1", Some(ask_only())));

        assert_eq!(filled_trade(&outcome).price, d(price), "{model:?}");
    }
}

/// A sell limit below the last trade would have crossed it, but no one is bidding: it rests, under
/// every model, and nothing trades.
#[test]
fn a_sell_limit_below_the_last_price_rests_on_a_book_with_no_bid() {
    for model in models() {
        let mut venue = venue_at(model, ask_only());

        let outcome = venue.open_order(limit_request("sell", Side::Sell, "1", "99", gtc()));

        assert_eq!(
            rested_open(&outcome).filled_quantity,
            Decimal::ZERO,
            "{model:?}"
        );
        assert!(
            outcome
                .events
                .iter()
                .all(|event| !matches!(event.kind, AccountEventKind::Trade(_))),
            "{model:?}: {:?}",
            outcome.events
        );
    }
}

/// An immediate-or-cancel sell finds nothing to take, so it ends having traded nothing rather than
/// filling at the last price.
#[test]
fn an_immediate_sell_limit_on_a_book_with_no_bid_ends_unfilled() {
    let mut venue = venue_at(SimFillConfig::BidAsk(BidAskFillModel), ask_only());

    let outcome = venue.open_order(limit_request(
        "ioc",
        Side::Sell,
        "1",
        "99",
        TimeInForce::ImmediateOrCancel,
    ));

    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
            assert_eq!(cancelled.filled_quantity, Some(Decimal::ZERO));
        }
        OrderState::Inactive(InactiveOrderState::Expired(expired)) => {
            assert_eq!(expired.filled_quantity, Some(Decimal::ZERO));
        }
        other => panic!("expected the order to end unfilled, got: {other:?}"),
    }
}

/// A post-only sell below the last trade takes nothing from a book with no bid, so it rests rather
/// than being refused as one that would take.
#[test]
fn a_post_only_sell_below_the_last_price_rests_on_a_book_with_no_bid() {
    let mut venue = venue_at(SimFillConfig::BidAsk(BidAskFillModel), ask_only());

    let outcome = venue.open_order(limit_request(
        "post",
        Side::Sell,
        "1",
        "99",
        TimeInForce::GoodUntilCancelled { post_only: true },
    ));

    assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
}

/// With no book at all, the last price is all there is: a limit it crosses fills at it, and so
/// does a market order.
#[test]
fn a_market_with_no_book_still_trades_at_its_last_price() {
    let mut venue = venue_at(SimFillConfig::BidAsk(BidAskFillModel), traded("100"));
    let outcome = venue.open_order(limit_request("sell", Side::Sell, "1", "99", gtc()));
    assert_eq!(filled_trade(&outcome).price, d("100"));

    let mut venue = make_venue("10", "10000");
    venue.fill_model =
        taker_pricing::TakerPricing::new(Arc::new(SimFillConfig::BidAsk(BidAskFillModel)));
    let outcome = venue.open_order(sell_request("1", Some(traded("100"))));
    assert_eq!(filled_trade(&outcome).price, d("100"));
}
