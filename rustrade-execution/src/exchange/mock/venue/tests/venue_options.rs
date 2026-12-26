//! An order carrying venue options, under each [`VenueOptionsPolicy`]: refused by default, or
//! placed as the order beneath them.

use super::*;
use crate::{client::mock::VenueOptionsPolicy, order::venue_options::ibkr_adaptive};

/// A venue under `policy`, fed one book of a bid at 47800 and an offer at 47900, 5 deep.
fn offering(policy: VenueOptionsPolicy) -> SimulatedVenue {
    let config = spot_config_with_fill(
        "10",
        "1000000",
        maker_taker_fee(),
        SimFillConfig::BidAsk(BidAskFillModel),
    )
    .with_venue_order_options(policy);
    let mut venue = SimulatedVenue::new_market_driven(&config, spot_instruments());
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

/// A buy limit through the offer, which fills at once, carrying IBKR's Adaptive options when `options` says so.
fn marketable_buy(options: bool) -> OrderRequestOpen<ExchangeId, InstrumentNameExchange> {
    let mut request = limit_request("algo", Side::Buy, "1", "48000", gtc());
    if options {
        request.state = request.state.with_venue_options(ibkr_adaptive());
    }
    request
}

#[test]
fn the_default_refuses_an_order_carrying_venue_options() {
    assert_eq!(VenueOptionsPolicy::default(), VenueOptionsPolicy::Refused);
    let mut venue = offering(VenueOptionsPolicy::default());
    let before = format!("{:?}", venue.balances(&[]));

    let outcome = venue.open_order(marketable_buy(true));

    assert_eq!(
        outcome.response.state,
        OrderState::inactive(OrderError::UnsupportedVenueOptions(ibkr_adaptive()))
    );
    assert!(
        outcome.events.is_empty(),
        "nothing was reserved or traded: {:?}",
        outcome.events
    );
    assert_eq!(format!("{:?}", venue.balances(&[])), before);
}

#[test]
fn filled_as_base_places_the_order_as_if_it_carried_none() {
    let mut with_options = offering(VenueOptionsPolicy::FilledAsBase);
    let mut without = offering(VenueOptionsPolicy::Refused);

    let placed = with_options.open_order(marketable_buy(true));
    let plain = without.open_order(marketable_buy(false));

    assert!(
        matches!(
            placed.response.state,
            OrderState::Inactive(InactiveOrderState::FullyFilled(_))
        ),
        "{:?}",
        placed.response.state
    );
    assert_eq!(format!("{placed:?}"), format!("{plain:?}"));
    assert_eq!(
        format!("{:?}", with_options.balances(&[])),
        format!("{:?}", without.balances(&[]))
    );
}

#[test]
fn an_order_without_venue_options_is_placed_under_either_policy() {
    for policy in [
        VenueOptionsPolicy::Refused,
        VenueOptionsPolicy::FilledAsBase,
    ] {
        let outcome = offering(policy).open_order(marketable_buy(false));
        assert!(
            matches!(
                outcome.response.state,
                OrderState::Inactive(InactiveOrderState::FullyFilled(_))
            ),
            "{policy:?}: {:?}",
            outcome.response.state
        );
    }
}
