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

fn capacity(venue: &SimulatedVenue, side: Side) -> Option<Decimal> {
    venue
        .borrow_capacity(&instrument_name(), side)
        .unwrap()
        .borrowable_now
}

/// `config`, whose account already has an order on `side` resting under `seeded`, `filled` of its
/// `quantity` done: a sell at 50,000, a buy at 48,000.
fn seeding(
    mut config: MockExecutionConfig,
    side: Side,
    quantity: &str,
    filled: &str,
) -> MockExecutionConfig {
    let price = match side {
        Side::Buy => "48000",
        Side::Sell => "50000",
    };
    let order = Order {
        side,
        quantity: d(quantity),
        time_in_force: gtc(),
        state: OrderState::active(Open::new(
            VenueOrderId::Assigned(OrderId::new("seeded")),
            time(0),
            d(filled),
        )),
        ..seeded_gtd("seeded", price, time(0), time(1000))
    };
    config
        .initial_state
        .instruments
        .push(InstrumentAccountSnapshot {
            instrument: instrument_name(),
            orders: vec![OrderReport::state_only(order)],
            orders_complete: true,
            position: PositionReport::Unreported,
            isolated: None,
        });
    config
}

/// Trades the market up through 50,000, filling what rests there.
fn rise(venue: &mut SimulatedVenue) {
    advance(venue, time(2));
    let _ = venue.apply_market(
        &instrument_name(),
        MarketObservation::new(book("50100", "50200")),
        time(2),
    );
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
        let config = with_cross(margin_config("0", "1000000", "3"), |margin| {
            margin.with_auto_repay_at_cancel(repays)
        });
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

#[test]
fn a_borrow_capacity_is_the_least_any_limit_leaves_and_never_below_zero() {
    // More is owed than the lender now has.
    let mut venue = short_venue("0", available("1"));
    let _ = sell(&mut venue, "short", "1");
    let venue = venue.with_shortability(Arc::new(ShortabilityTable::new(available("0.4"))));
    assert_eq!(capacity(&venue, Side::Sell), Some(Decimal::ZERO));

    // No loan may be under the minimum, so less than it is nothing.
    let config = with_min_borrow(margin_config("0", "1000000", "3"), base(), "1");
    let below = lending_venue(&config, available("0.9"));
    assert_eq!(capacity(&below, Side::Sell), Some(Decimal::ZERO));
    let at = lending_venue(&config, available("1"));
    assert_eq!(capacity(&at, Side::Sell), Some(d("1")));

    // The asset's cap and the lender's limit, whichever is less.
    let config = with_max_borrow(margin_config("0", "1000000", "3"), base(), "2");
    for (lent, left) in [("1", "1"), ("3", "2")] {
        let venue = lending_venue(&config, available(lent));
        assert_eq!(capacity(&venue, Side::Sell), Some(d(left)), "lent {lent}");
    }
}

#[test]
fn a_short_refused_for_what_is_available_or_a_restriction_moves_no_balance() {
    let restricted = ShortabilityTable::new(Shortability::new()).with_short_sale_restriction(
        instrument_name(),
        time(0),
        time(10),
    );
    for (table, reason) in [
        (
            ShortabilityTable::new(available("0.5")),
            BorrowRejectReason::InventoryUnavailable,
        ),
        (restricted, BorrowRejectReason::ShortSaleRestricted),
    ] {
        let mut venue = short_venue("0.25", Shortability::new()).with_shortability(Arc::new(table));
        let before = venue.balances(&[]);

        let outcome = sell(&mut venue, "short", "1");

        assert_eq!(borrow_rejection(&outcome).reason, reason);
        assert_eq!(venue.balances(&[]), before);
    }
}

/// A sell held for the next bar borrowed what it holds when it was accepted: it counts from then
/// on, and is not asked about again when the bar releases it.
#[test]
fn a_held_margin_sell_counts_and_is_released_without_a_second_check() {
    let bar = |venue: &mut SimulatedVenue, at| {
        advance(venue, time(at));
        venue.apply_market(
            &instrument_name(),
            MarketObservation::new(traded("49000"))
                .with_bar(Some(ohlc("49000", "49000", "49000", "49000"))),
            time(at),
        )
    };
    let config = margin_config("0", "1000000", "3")
        .with_market_order_timing(MarketOrderTiming::NextBar(NextBarPrice::Open));
    let mut venue = lending_venue(&config, available("1.5"));
    let _ = bar(&mut venue, 2);
    let _ = sell(&mut venue, "held", "1");
    assert!(venue.account.orders().is_held(&ClientOrderId::new("held")));

    let past = sell(&mut venue, "past", "1");
    assert_eq!(borrow_rejection(&past).available, Some(d("0.5")));

    venue = venue.with_shortability(Arc::new(ShortabilityTable::new(not_shortable())));
    let _ = bar(&mut venue, 3);
    assert!(venue.account.is_filled(&ClientOrderId::new("held")));
    assert_eq!(borrowed(&venue), d("1"));
}

/// A sell seeded through `initial_state` holds nothing and borrows at its fill, so what it will
/// borrow is out of what an order placed before then may.
#[test]
fn a_seeded_sell_counts_as_the_loan_its_fill_will_take() {
    let config = seeding(
        margin_config("0.5", "1000000", "3"),
        Side::Sell,
        "1.4",
        "0.4",
    );
    let mut venue = lending_venue(&config, available("1.25"));
    // The 1 it has left takes the 0.5 held and borrows 0.5.
    assert_eq!(borrowed(&venue), Decimal::ZERO);
    assert_eq!(capacity(&venue, Side::Sell), Some(d("0.75")));

    let past = sell(&mut venue, "past", "0.76");
    let reject = borrow_rejection(&past);
    assert_eq!(reject.reason, BorrowRejectReason::InventoryUnavailable);
    assert_eq!(reject.available, Some(d("0.75")));

    assert_eq!(
        filled_trade(&sell(&mut venue, "rest", "0.75")).quantity,
        d("0.75")
    );
    rise(&mut venue);
    assert!(venue.account.is_filled(&ClientOrderId::new("seeded")));
    assert_eq!(borrowed(&venue), d("1.25"), "all there was, and no more");
}

/// What a seeded sell needs is measured with the minimum borrow, whose excess is left free.
#[test]
fn a_seeded_sells_loan_is_no_less_than_the_minimum_borrow() {
    let config = with_min_borrow(margin_config("0", "1000000", "3"), base(), "1");
    let mut venue = lending_venue(&seeding(config, Side::Sell, "0.2", "0"), available("1"));
    assert_eq!(capacity(&venue, Side::Sell), Some(Decimal::ZERO));
    assert_eq!(
        borrow_rejection(&sell(&mut venue, "past", "0.9")).available,
        Some(Decimal::ZERO)
    );

    assert_eq!(
        filled_trade(&sell(&mut venue, "rest", "0.8")).quantity,
        d("0.8")
    );
    rise(&mut venue);
    assert_eq!(borrowed(&venue), d("1"));
}

/// Only a seeded sell the venue would lend to counts: a buy pays quote, and under a default effect
/// that does not borrow the seeded sell takes the free base and no loan.
#[test]
fn a_seeded_order_that_will_not_borrow_base_takes_nothing_from_what_is_available() {
    let buy = seeding(margin_config("0", "1000000", "3"), Side::Buy, "1", "0");
    assert_eq!(
        capacity(&lending_venue(&buy, available("1")), Side::Sell),
        Some(d("1"))
    );

    let mut config = seeding(margin_config("0.5", "1000000", "3"), Side::Sell, "1", "0");
    config.spot_margin = Some(
        SpotMarginConfig::new(quote(), d("3"), MarginEffect::NoSideEffect)
            .unwrap()
            .into(),
    );
    let mut venue = lending_venue(&config, available("0.2"));
    assert_eq!(capacity(&venue, Side::Sell), Some(d("0.2")));
    let mut short = |cid, quantity| {
        venue.open_order(with_effect(
            market_order(cid, Side::Sell, quantity, TimeInForce::ImmediateOrCancel),
            MarginEffect::Borrow,
        ))
    };
    assert_eq!(
        borrow_rejection(&short("past", "0.71")).available,
        Some(d("0.2"))
    );
    assert_eq!(filled_trade(&short("rest", "0.7")).quantity, d("0.7"));

    // With no price nothing ever fills it.
    let mut config = seeding(margin_config("0", "1000000", "3"), Side::Sell, "1", "0");
    for report in &mut config.initial_state.instruments[0].orders {
        report.order.price = None;
        report.order.kind = OrderKind::Market;
    }
    let unpriced = lending_venue(&config, available("1"));
    assert_eq!(capacity(&unpriced, Side::Sell), Some(d("1")));
}

/// What a seeded sell's minimum borrow will leave free is not there until it fills: an order placed
/// before then borrows for itself, and the lender is asked.
#[test]
fn a_sell_cannot_use_a_loan_a_seeded_sell_has_not_taken() {
    let config = with_min_borrow(margin_config("0", "1000000", "3"), base(), "1");
    let config = seeding(config, Side::Sell, "0.5", "0");

    let mut venue = lending_venue(&config, not_shortable());
    assert_eq!(
        borrow_rejection(&sell(&mut venue, "short", "0.3")).reason,
        BorrowRejectReason::NotShortable
    );

    // The loan the order takes covers the seeded sell too.
    let mut venue = lending_venue(&config, available("1"));
    assert_eq!(
        filled_trade(&sell(&mut venue, "short", "0.3")).quantity,
        d("0.3")
    );
    rise(&mut venue);
    assert_eq!(borrowed(&venue), d("1"));
}

/// Seeded sells at one price fill in the order they were listed, which is not their ids'.
#[test]
fn seeded_sells_at_one_price_borrow_in_the_books_order() {
    let config = with_min_borrow(margin_config("0.5", "1000000", "3"), base(), "1");
    let mut config = seeding(config, Side::Sell, "1.5", "0");
    let mut second = config.initial_state.instruments[0].orders[0].clone();
    second.order.key.cid = ClientOrderId::new("a");
    second.order.quantity = d("0.5");
    config.initial_state.instruments[0].orders.push(second);
    let mut venue = lending_venue(&config, available("3"));

    // The 1.5 takes the 0.5 held and borrows 1, then the 0.5 borrows 1.
    assert_eq!(capacity(&venue, Side::Sell), Some(d("1")));
    rise(&mut venue);
    assert_eq!(borrowed(&venue), d("2"));
}

/// Base a seeded sell will take is spoken for whether or not that sell can borrow, so selling past
/// the rest is selling what is owed.
#[test]
fn a_restriction_counts_base_a_seeded_sell_will_take() {
    let seeded = seeding(margin_config("0", "1000000", "3"), Side::Sell, "1", "0");
    for effect in [MarginEffect::Borrow, MarginEffect::NoSideEffect] {
        let mut config = seeded.clone();
        config.spot_margin = Some(
            SpotMarginConfig::new(quote(), d("3"), effect)
                .unwrap()
                .into(),
        );
        config.initial_state.balances[0].balance =
            Balance::new_margin(d("1.5"), d("1.5"), d("1"), Decimal::ZERO);
        let table = ShortabilityTable::new(Shortability::new()).with_short_sale_restriction(
            instrument_name(),
            time(0),
            time(10),
        );
        let mut venue =
            lending_venue(&config, Shortability::new()).with_shortability(Arc::new(table));

        assert_eq!(
            borrow_rejection(&sell(&mut venue, "owed", "0.5")).reason,
            BorrowRejectReason::ShortSaleRestricted,
            "{effect:?}"
        );
    }
}

/// Each seeded sell borrows for itself, no less than the minimum each time, best price first.
#[test]
fn seeded_sells_each_borrow_in_turn() {
    let config = with_min_borrow(margin_config("0", "1000000", "3"), base(), "1");
    let mut config = seeding(config, Side::Sell, "0.6", "0");
    let mut second = config.initial_state.instruments[0].orders[0].clone();
    second.order.key.cid = ClientOrderId::new("second");
    second.order.price = Some(d("50050"));
    second.order.quantity = d("1.5");
    second.order.state = OrderState::active(Open::new(
        VenueOrderId::Assigned(OrderId::new("second")),
        time(0),
        Decimal::ZERO,
    ));
    config.initial_state.instruments[0].orders.push(second);
    let mut venue = lending_venue(&config, available("3.5"));

    // 1 for the first, leaving 0.4, then 1.1 for the second. The other way round it would be 2.5.
    assert_eq!(capacity(&venue, Side::Sell), Some(d("1.4")));
    rise(&mut venue);
    assert_eq!(borrowed(&venue), d("2.1"));
}

/// A seeded sell takes its hold when it is first changed, and may borrow it, so the lender is asked
/// even when the change lowers it.
#[test]
fn a_seeded_sell_is_asked_about_when_a_change_first_makes_it_borrow() {
    let lowered = || AmendPatch::default().with_quantity(d("0.8"));
    let seeded = ClientOrderId::new("seeded");
    let config = seeding(margin_config("0", "1000000", "3"), Side::Sell, "1", "0");

    let mut venue = lending_venue(&config, available("0.7"));
    match venue.modify_externally(&seeded, lowered()) {
        Err(OrderError::Rejected(ApiError::BorrowRejected(reject))) => {
            assert_eq!(reject.reason, BorrowRejectReason::InventoryUnavailable);
            // As it rests it will already take 1.
            assert_eq!(reject.available, Some(Decimal::ZERO));
        }
        other => panic!("expected BorrowRejected, got: {other:?}"),
    }
    assert_eq!(borrowed(&venue), Decimal::ZERO);

    let mut venue = lending_venue(&config, available("0.8"));
    assert!(venue.modify_externally(&seeded, lowered()).is_ok());
    assert_eq!(borrowed(&venue), d("0.8"));

    // What is left is beyond the 1 it takes as it rests.
    let mut venue = lending_venue(&config, available("1.5"));
    match venue.modify_externally(&seeded, AmendPatch::default().with_quantity(d("2"))) {
        Err(OrderError::Rejected(ApiError::BorrowRejected(reject))) => {
            assert_eq!(reject.available, Some(d("0.5")));
        }
        other => panic!("expected BorrowRejected, got: {other:?}"),
    }

    // Covered by the account's own base, it borrows nothing, so nothing is asked.
    let config = seeding(margin_config("1", "1000000", "3"), Side::Sell, "1", "0");
    let mut venue = lending_venue(&config, not_shortable());
    assert!(venue.modify_externally(&seeded, lowered()).is_ok());
}

/// A seeded sell on another instrument counts where it sells the same base, and not otherwise.
#[test]
fn a_seeded_sell_counts_across_the_instruments_sharing_its_base() {
    for (sold, left) in [(base(), "0.4"), (eth(), "1")] {
        let mut config = seeding(margin_config("0", "1000000", "3"), Side::Sell, "0.6", "0");
        let seeded = &mut config.initial_state.instruments[0];
        seeded.instrument = eth_instrument_name();
        seeded.orders[0].order.key.instrument = eth_instrument_name();
        let mut instruments = btc_and_eth_instruments();
        instruments
            .get_mut(&eth_instrument_name())
            .unwrap()
            .underlying
            .base = sold.clone();
        let mut venue = SimulatedVenue::new_market_driven(&config, instruments)
            .with_shortability(Arc::new(ShortabilityTable::new(available("1"))));
        advance(&mut venue, time(1));
        let _ = venue.apply_market(
            &instrument_name(),
            MarketObservation::new(book("49000", "49100")),
            time(1),
        );

        assert_eq!(capacity(&venue, Side::Sell), Some(d(left)), "{sold}");
    }
}

/// Selling the account's own base out from under a seeded sell leaves that sell to borrow, so the
/// lender is asked before the base goes.
#[test]
fn selling_base_a_seeded_sell_needs_is_asked_about() {
    let config = seeding(margin_config("0.5", "1000000", "3"), Side::Sell, "0.5", "0");
    let mut venue = lending_venue(&config, not_shortable());

    assert_eq!(
        borrow_rejection(&sell(&mut venue, "short", "0.5")).reason,
        BorrowRejectReason::NotShortable
    );
}

/// An order that may not borrow, but sells all that is free with some of it owed, is still a short
/// sale.
#[test]
fn a_restriction_applies_to_owed_base_sold_without_borrowing() {
    let mut config = margin_config("0", "1000000", "3");
    config.initial_state.balances[0].balance =
        Balance::new_margin(d("1.5"), d("1.5"), d("1"), Decimal::ZERO);
    let table = ShortabilityTable::new(Shortability::new()).with_short_sale_restriction(
        instrument_name(),
        time(0),
        time(10),
    );
    let mut venue = lending_venue(&config, Shortability::new()).with_shortability(Arc::new(table));

    let outcome = venue.open_order(with_effect(
        market_order("all", Side::Sell, "1.5", TimeInForce::ImmediateOrCancel),
        MarginEffect::NoSideEffect,
    ));

    assert_eq!(
        borrow_rejection(&outcome).reason,
        BorrowRejectReason::ShortSaleRestricted
    );
}
