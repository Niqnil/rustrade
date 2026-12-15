//! A post-only order that would trade at once when it arrives, under each [`PostOnlyCrossing`]:
//! refused by default, or cancelled. What does not depend on the setting is covered too: an order
//! the venue held, which was acknowledged and so cannot be refused, and an amend.

use super::{amend::amend, *};
use crate::{
    error::OpenRefusal,
    fill::{ImmediateRemainder, PostOnlyCrossing},
    order::state::EndReason,
};

/// The venue's config under `crossing`.
fn config_under(crossing: PostOnlyCrossing) -> MockExecutionConfig {
    spot_config_with_fill(
        "10",
        "1000000",
        maker_taker_fee(),
        SimFillConfig::BidAsk(BidAskFillModel),
    )
    .with_post_only_crossing(crossing)
}

/// A venue under `config`, fed one book of a bid at 47800 and an offer at 47900, 5 deep.
fn offering(config: &MockExecutionConfig) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    advance(&mut venue, time(1));
    assert!(
        venue
            .apply_market(
                &instrument_name(),
                MarketObservation::new(book("47800", "47900")).with_depth(sized("5")),
                time(1)
            )
            .is_empty()
    );
    venue
}

/// A post-only order the market crosses: a buy through the offer, and a sell through the bid.
fn crossing_orders() -> [OrderRequestOpen<ExchangeId, InstrumentNameExchange>; 2] {
    [
        limit_request("post", Side::Buy, "1", "48000", post_only()),
        limit_request("post", Side::Sell, "1", "47700", post_only()),
    ]
}

/// What an arrival the venue refused answered, or a panic naming what it answered instead.
fn refusal_of(outcome: &OpenOutcome) -> OpenRefusal {
    match &outcome.response.state {
        OrderState::Inactive(InactiveOrderState::OpenFailed(OrderError::Rejected(
            ApiError::OpenRefused(refusal),
        ))) => *refusal,
        other => panic!("expected an open refusal, got: {other:?}"),
    }
}

#[test]
fn the_default_refuses_a_crossing_post_only_order() {
    let config = spot_config_with_fill(
        "10",
        "1000000",
        maker_taker_fee(),
        SimFillConfig::BidAsk(BidAskFillModel),
    );
    assert_eq!(config.post_only_crossing, PostOnlyCrossing::Refused);

    for request in crossing_orders() {
        let mut venue = offering(&config);
        let cid = request.key.cid.clone();
        let before = format!("{:?}", venue.balances(&[]));

        let outcome = venue.open_order(request);

        assert_eq!(refusal_of(&outcome), OpenRefusal::WouldTakeLiquidity);
        assert!(
            outcome.events.is_empty(),
            "nothing was reserved or traded: {:?}",
            outcome.events
        );
        assert_eq!(format!("{:?}", venue.balances(&[])), before);
        assert!(
            venue.orders_open(&[]).unwrap().is_empty(),
            "it must not rest"
        );
        assert!(venue.trades(time(0)).is_empty(), "it must not trade");
        assert!(!venue.account.orders().contains(&cid));
        assert!(
            venue.account.order_ended(&cid).is_none(),
            "a refusal leaves no record of the order, as any other refusal on arrival"
        );
    }
}

/// A refusal on arrival takes no order id and leaves the client order id free, as a refusal for
/// any other reason does.
#[test]
fn a_refused_post_only_order_takes_no_order_id_and_frees_its_client_order_id() {
    let config = config_under(PostOnlyCrossing::Refused);
    let resting = || limit_request("post", Side::Buy, "1", "47000", post_only());

    let mut venue = offering(&config);
    let refused = venue.open_order(limit_request("post", Side::Buy, "1", "48000", post_only()));
    assert_eq!(refusal_of(&refused), OpenRefusal::WouldTakeLiquidity);
    let after = venue.open_order(resting());

    let control = offering(&config).open_order(resting());
    assert_eq!(rested_open(&after).id, rested_open(&control).id);
    assert_eq!(venue.orders_open(&[]).unwrap().len(), 1);
}

/// Under every venue rule for an immediate remainder: the two settings are independent.
#[test]
fn a_crossing_post_only_order_is_refused_whatever_the_immediate_remainder() {
    for policy in [
        ImmediateRemainder::Cancelled,
        ImmediateRemainder::Expired,
        ImmediateRemainder::RefusedWhenUnfilled,
    ] {
        let config = config_under(PostOnlyCrossing::Refused).with_immediate_remainder(policy);
        let mut venue = offering(&config);
        let [request, _] = crossing_orders();
        assert_eq!(
            refusal_of(&venue.open_order(request)),
            OpenRefusal::WouldTakeLiquidity,
            "{policy:?}"
        );
    }
}

#[test]
fn under_cancelled_a_crossing_post_only_order_is_cancelled_having_traded_nothing() {
    let config = config_under(PostOnlyCrossing::Cancelled);
    for request in crossing_orders() {
        let mut venue = offering(&config);
        let cid = request.key.cid.clone();
        let before = format!("{:?}", venue.balances(&[]));

        let outcome = venue.open_order(request);

        match &outcome.response.state {
            OrderState::Inactive(InactiveOrderState::Cancelled(cancelled)) => {
                assert_eq!(cancelled.filled_quantity, Some(Decimal::ZERO));
                assert_eq!(cancelled.reason, Some(EndReason::PostOnlyWouldTake));
            }
            other => panic!("expected a cancelled order, got: {other:?}"),
        }
        assert!(outcome.events.is_empty(), "{:?}", outcome.events);
        assert_eq!(format!("{:?}", venue.balances(&[])), before);
        assert!(venue.orders_open(&[]).unwrap().is_empty());
        assert!(venue.trades(time(0)).is_empty());
        assert!(
            matches!(
                venue.account.order_ended(&cid).map(|ended| ended.state),
                Some(InactiveOrderState::Cancelled(_))
            ),
            "a later lookup reports it cancelled"
        );
    }
}

#[test]
fn a_post_only_order_the_market_does_not_cross_rests_under_either_setting() {
    for crossing in [PostOnlyCrossing::Refused, PostOnlyCrossing::Cancelled] {
        let mut venue = offering(&config_under(crossing));

        // A buy below the offer holds its notional and its maker fee.
        let buy = venue.open_order(limit_request("buy", Side::Buy, "1", "47000", post_only()));
        assert_eq!(rested_open(&buy).filled_quantity, Decimal::ZERO);
        assert_eq!(
            balance_of(&buy.events[0]).balance.free,
            d("1000000") - d("47000") - d("9.4"),
            "{crossing:?}"
        );

        // A sell above the bid rests too.
        let sell = venue.open_order(limit_request("sell", Side::Sell, "1", "48000", post_only()));
        assert_eq!(rested_open(&sell).filled_quantity, Decimal::ZERO);

        assert_eq!(venue.orders_open(&[]).unwrap().len(), 2, "{crossing:?}");
    }
}

/// An order the venue held was acknowledged, so it cannot be refused when its release finds the
/// market crosses it: it is cancelled whatever the setting.
#[test]
fn a_held_post_only_order_the_release_finds_crossed_is_cancelled_under_either_setting() {
    for crossing in [PostOnlyCrossing::Refused, PostOnlyCrossing::Cancelled] {
        let config = stale_config(MAX_AGE).with_post_only_crossing(crossing);
        let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
        advance(&mut venue, time(1));
        assert!(observe(&mut venue, 1, traded("100")).is_empty());
        advance(&mut venue, time(12));
        let held = venue.open_order(limit_request("maker", Side::Buy, "1", "105", post_only()));
        assert_eq!(
            balance_of(&held.events[0]).balance.free,
            d("9895"),
            "held at its limit, as the maker it promises to be: {crossing:?}"
        );

        let events = observe(&mut venue, 20, traded("104"));

        assert_eq!(events.len(), 2, "{crossing:?}: {events:?}");
        assert_eq!(balance_of(&events[0]).balance.free, d("10000"));
        assert!(
            matches!(
                &order_of(&events[1]).state,
                OrderState::Inactive(InactiveOrderState::Cancelled(cancelled))
                    if cancelled.filled_quantity == Some(Decimal::ZERO)
                        && cancelled.reason == Some(EndReason::PostOnlyWouldTake)
            ),
            "{crossing:?}: {events:?}"
        );
        assert!(venue.orders_open(&[]).unwrap().is_empty());
    }
}

/// An amend of a resting post-only order that would make it take is refused as it is on a venue
/// that refuses the order on arrival, whatever the setting: the order is unchanged.
#[test]
fn an_amend_that_would_make_a_post_only_order_take_is_refused_under_either_setting() {
    for crossing in [PostOnlyCrossing::Refused, PostOnlyCrossing::Cancelled] {
        let mut venue = offering(&config_under(crossing));
        let rested = venue.open_order(limit_request("maker", Side::Buy, "1", "47000", post_only()));
        assert_eq!(rested_open(&rested).filled_quantity, Decimal::ZERO);
        let before = format!("{:?}", venue.balances(&[]));

        // Through the offer of 47900.
        let outcome = amend(
            &mut venue,
            "maker",
            AmendPatch::default().with_price(d("48000")),
        );

        assert!(
            matches!(
                outcome.response.state,
                Err(OrderError::AmendRefused(AmendRefusal::WouldTakeLiquidity))
            ),
            "{crossing:?}: {:?}",
            outcome.response.state
        );
        assert!(outcome.events.is_empty(), "{:?}", outcome.events);
        assert_eq!(format!("{:?}", venue.balances(&[])), before);
        let resting = venue
            .account
            .orders()
            .get(&ClientOrderId::new("maker"))
            .expect("the order still rests");
        assert_eq!(resting.price, Some(d("47000")));
    }
}
