//! What a shortability provider allows a margin account to borrow for a spot short: the same
//! refusals a CFD short gets, measured on the loan.

use super::{
    amend::{amend, price},
    *,
};
use crate::order::amend::AmendPatch;

/// `config`'s venue, its book at 49,000 / 49,100, whose spot instrument the lender describes as
/// `shortability`.
fn lending_venue(config: &MockExecutionConfig, shortability: Shortability) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments())
        .with_shortability(Arc::new(ShortabilityTable::new(shortability)));
    advance(&mut venue, time(1));
    assert!(
        venue
            .apply_market(
                &instrument_name(),
                MarketObservation::new(book("49000", "49100")),
                time(1)
            )
            .is_empty()
    );
    venue
}

/// A margin account holding `btc` and 1,000,000 of quote, on a [`lending_venue`].
fn short_venue(btc: &str, shortability: Shortability) -> SimulatedVenue {
    lending_venue(&margin_config(btc, "1000000", "3"), shortability)
}

fn available(available: &str) -> Shortability {
    Shortability::new().with_available(d(available))
}

fn not_shortable() -> Shortability {
    Shortability::new().with_shortable(false)
}

fn sell(venue: &mut SimulatedVenue, cid: &str, quantity: &str) -> OpenOutcome {
    venue.open_order(market_order(
        cid,
        Side::Sell,
        quantity,
        TimeInForce::ImmediateOrCancel,
    ))
}

fn borrowed(venue: &SimulatedVenue) -> Decimal {
    venue.account.borrowed(&base())
}

/// The reason an amend was refused the borrow, and what it was told is left.
fn amend_rejection(outcome: &AmendOutcome) -> (BorrowRejectReason, Option<Decimal>) {
    match &outcome.response.state {
        Err(OrderError::Rejected(ApiError::BorrowRejected(reject))) => {
            (reject.reason, reject.available)
        }
        other => panic!("expected BorrowRejected, got: {other:?}"),
    }
}

#[test]
fn a_margin_sell_that_borrows_what_is_not_shortable_is_refused_before_the_ledger_moves() {
    for shortability in [
        not_shortable(),
        Shortability::new()
            .with_shortable(true)
            .with_delisting_at(time(1)),
    ] {
        let mut venue = short_venue("0.25", shortability);
        let before = balance_now(&venue, base());

        let outcome = sell(&mut venue, "short", "1");

        assert_eq!(
            borrow_rejection(&outcome).reason,
            BorrowRejectReason::NotShortable
        );
        assert_eq!(balance_now(&venue, base()), before);
    }
}

#[test]
fn a_sell_the_account_can_deliver_a_buy_and_a_sell_that_may_not_borrow_are_not_asked_about() {
    let mut venue = short_venue("1", not_shortable());

    assert_eq!(
        filled_trade(&sell(&mut venue, "owned", "1")).quantity,
        d("1")
    );
    let bought = venue.open_order(market_order(
        "buy",
        Side::Buy,
        "0.5",
        TimeInForce::ImmediateOrCancel,
    ));
    assert_eq!(filled_trade(&bought).quantity, d("0.5"));

    for effect in [MarginEffect::NoSideEffect, MarginEffect::Repay] {
        let outcome = venue.open_order(with_effect(
            market_order("lacks", Side::Sell, "1", TimeInForce::ImmediateOrCancel),
            effect,
        ));
        let _ = insufficient_reason(&outcome);
    }
}

#[test]
fn a_margin_short_counts_what_it_borrows_and_what_is_already_owed_against_what_is_available() {
    let mut venue = short_venue("0.25", available("1"));

    // 0.75 of the 1 is borrowed: the rest of the sale is the account's own.
    assert_eq!(
        filled_trade(&sell(&mut venue, "first", "1")).quantity,
        d("1")
    );
    assert_eq!(borrowed(&venue), d("0.75"));

    let past = sell(&mut venue, "past", "0.26");
    let reject = borrow_rejection(&past);
    assert_eq!(reject.reason, BorrowRejectReason::InventoryUnavailable);
    assert_eq!(reject.available, Some(d("0.25")));

    assert_eq!(
        filled_trade(&sell(&mut venue, "rest", "0.25")).quantity,
        d("0.25")
    );
    assert_eq!(borrowed(&venue), d("1"));
}

#[test]
fn a_minimum_borrow_is_what_counts_against_what_is_available() {
    let config = with_min_borrow(margin_config("0", "1000000", "3"), base(), "1");

    let mut venue = lending_venue(&config, available("0.9"));
    assert_eq!(
        borrow_rejection(&sell(&mut venue, "short", "0.1")).reason,
        BorrowRejectReason::InventoryUnavailable
    );

    let mut venue = lending_venue(&config, available("1"));
    assert_eq!(
        filled_trade(&sell(&mut venue, "short", "0.1")).quantity,
        d("0.1")
    );
}

#[test]
fn a_resting_margin_sell_has_borrowed_what_it_holds() {
    let mut venue = short_venue("0", available("1.5"));
    let rested = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
    assert!(rested.response.state.is_accepted());

    let past = venue.open_order(gtc_limit("past", Side::Sell, "1", "50000"));

    let reject = borrow_rejection(&past);
    assert_eq!(reject.reason, BorrowRejectReason::InventoryUnavailable);
    assert_eq!(reject.available, Some(d("0.5")));
}

/// An amend frees what the order holds and leaves its loan owed, so a raise borrows only what it
/// adds, whether or not the venue repays an unused loan when an order ends.
#[test]
fn a_raised_margin_sell_borrows_only_what_it_adds() {
    let to = |quantity: &str| AmendPatch::default().with_quantity(d(quantity));
    for repays in [true, false] {
        let mut config = margin_config("0", "1000000", "3");
        config.spot_margin = config
            .spot_margin
            .map(|margin| margin.with_auto_repay_at_cancel(repays));
        let mut venue = lending_venue(&config, available("1.5"));
        let rested = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
        assert!(rested.response.state.is_accepted());

        assert_eq!(
            amend_rejection(&amend(&mut venue, "resting", to("1.6"))),
            (BorrowRejectReason::InventoryUnavailable, Some(d("0.5"))),
            "repays: {repays}"
        );
        assert_eq!(borrowed(&venue), d("1"));

        let raised = amend(&mut venue, "resting", to("1.5"));
        assert!(raised.response.state.is_ok(), "repays: {repays}");
        assert_eq!(borrowed(&venue), d("1.5"));
    }
}

/// What a minimum borrow lent beyond the order's shortfall is free, so a raise it covers borrows
/// nothing, and is made whatever the lender says by then.
#[test]
fn a_raise_the_minimum_borrow_already_covers_is_not_asked_about() {
    let config = with_min_borrow(margin_config("0", "1000000", "3"), base(), "1");
    let mut venue = lending_venue(&config, available("1"));
    let rested = venue.open_order(gtc_limit("resting", Side::Sell, "0.2", "50000"));
    assert!(rested.response.state.is_accepted());
    venue = venue.with_shortability(Arc::new(ShortabilityTable::new(not_shortable())));

    let raised = amend(
        &mut venue,
        "resting",
        AmendPatch::default().with_quantity(d("1")),
    );

    assert!(raised.response.state.is_ok());
    assert_eq!(borrowed(&venue), d("1"));
}

/// Interest is owed on the loan but was never lent, so it takes nothing from what is available.
#[test]
fn interest_takes_nothing_from_what_is_available() {
    let mut venue =
        short_venue("0", available("1.5")).with_margin_interest(Arc::new(hourly_interest(base())));
    let _ = sell(&mut venue, "first", "1");
    assert_eq!(venue.account.owed(&base()), d("1.0001"));

    assert_eq!(
        filled_trade(&sell(&mut venue, "rest", "0.5")).quantity,
        d("0.5")
    );
    assert_eq!(borrowed(&venue), d("1.5"));
}

/// A resting margin sell borrowed what it holds when it was placed, so repricing it through the
/// market borrows nothing the lender could refuse. It is still a short sale, which a restriction
/// keeps above the bid.
#[test]
fn a_repriced_margin_sell_is_asked_only_about_the_restriction() {
    let resting = |table: ShortabilityTable| {
        let mut venue = margin_market_venue("0", "1000000").with_shortability(Arc::new(table));
        let rested = venue.open_order(gtc_limit("resting", Side::Sell, "1", "50000"));
        assert!(rested.response.state.is_accepted());
        advance(&mut venue, time(5));
        venue
    };

    let mut withdrawn = resting(
        ShortabilityTable::new(Shortability::new()).with_shortability(
            instrument_name(),
            time(5),
            not_shortable(),
        ),
    );
    let through = amend(&mut withdrawn, "resting", price("48000"));
    assert!(through.response.state.is_ok());

    let mut restricted = resting(
        ShortabilityTable::new(Shortability::new()).with_short_sale_restriction(
            instrument_name(),
            time(5),
            time(10),
        ),
    );
    let away = amend(&mut restricted, "resting", price("51000"));
    assert!(away.response.state.is_ok());
    let through = amend(&mut restricted, "resting", price("48000"));
    assert_eq!(
        amend_rejection(&through).0,
        BorrowRejectReason::ShortSaleRestricted
    );
}

/// Base a minimum borrow lent beyond an order's shortfall is free to sell, and selling it is still
/// a short sale. Selling only what the account owns beyond its loan is not.
#[test]
fn a_restriction_applies_to_a_sale_of_base_borrowed_earlier() {
    let config = with_min_borrow(margin_config("0", "1000000", "3"), base(), "1");
    let mut venue = lending_venue(&config, Shortability::new());
    let _ = sell(&mut venue, "first", "0.4");
    assert_eq!(balance_now(&venue, base()).free, d("0.6"));
    let restricted = || {
        Arc::new(
            ShortabilityTable::new(not_shortable()).with_short_sale_restriction(
                instrument_name(),
                time(0),
                time(10),
            ),
        )
    };
    venue = venue.with_shortability(restricted());

    assert_eq!(
        borrow_rejection(&sell(&mut venue, "lent", "0.1")).reason,
        BorrowRejectReason::ShortSaleRestricted
    );

    // Bought back to 0.7 beyond the 1 owed: 0.7 is its own.
    let _ = venue.open_order(market_order(
        "buy",
        Side::Buy,
        "1.1",
        TimeInForce::ImmediateOrCancel,
    ));
    assert_eq!(balance_now(&venue, base()).free, d("1.7"));
    assert_eq!(
        borrow_rejection(&sell(&mut venue, "past", "0.71")).reason,
        BorrowRejectReason::ShortSaleRestricted
    );
    assert_eq!(
        filled_trade(&sell(&mut venue, "owned", "0.7")).quantity,
        d("0.7")
    );
}

#[test]
fn a_restricted_margin_short_must_rest_above_the_bid() {
    let table = || {
        ShortabilityTable::new(Shortability::new()).with_short_sale_restriction(
            instrument_name(),
            time(0),
            time(10),
        )
    };
    let mut venue = margin_market_venue("0.5", "1000000").with_shortability(Arc::new(table()));

    assert_eq!(
        borrow_rejection(&sell(&mut venue, "short", "1")).reason,
        BorrowRejectReason::ShortSaleRestricted
    );
    let rested = venue.open_order(gtc_limit("above", Side::Sell, "1", "49050"));
    assert!(rested.response.state.is_accepted());

    let mut venue = margin_market_venue("0.5", "1000000").with_shortability(Arc::new(table()));
    assert_eq!(
        filled_trade(&sell(&mut venue, "owned", "0.5")).quantity,
        d("0.5"),
        "a sale of what the account holds is no short"
    );
}

#[test]
fn a_borrow_capacity_leaves_no_more_than_the_lender_has() {
    let capacity = |venue: &SimulatedVenue, side| {
        venue
            .borrow_capacity(&instrument_name(), side)
            .unwrap()
            .borrowable_now
    };

    let mut venue = short_venue("0", available("1"));
    assert_eq!(capacity(&venue, Side::Sell), Some(d("1")));
    let _ = sell(&mut venue, "short", "0.4");
    assert_eq!(capacity(&venue, Side::Sell), Some(d("0.6")));

    let refused = short_venue("0", not_shortable());
    assert_eq!(capacity(&refused, Side::Sell), Some(Decimal::ZERO));
    let delisted = short_venue("0", Shortability::new().with_delisting_at(time(1)));
    assert_eq!(capacity(&delisted, Side::Sell), Some(Decimal::ZERO));
    let ahead = short_venue("0", Shortability::new().with_delisting_at(time(2)));
    let unlimited = short_venue("0", Shortability::new());
    assert_eq!(
        capacity(&ahead, Side::Sell),
        capacity(&unlimited, Side::Sell)
    );
    assert_eq!(
        capacity(&refused, Side::Buy),
        capacity(&unlimited, Side::Buy),
        "a buy borrows quote, which the provider says nothing about"
    );
}
