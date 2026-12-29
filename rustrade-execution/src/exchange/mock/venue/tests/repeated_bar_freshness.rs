//! A bar that repeats trading the venue was already matched against does not show the market
//! trading again: it is as old as what it repeats.

use super::*;

/// A venue under `config`, whose BTCUSDT traded at 100 in `source` at `time(10)`, and in nothing
/// since. It was fed a bar before that, which it needs to have been to hold an order for the next.
fn last_traded_at_10(config: &MockExecutionConfig, source: MarketObservation) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    advance(&mut venue, time(5));
    assert!(feed(&mut venue, 5, bar_of(1, "100")).is_empty());
    assert!(feed(&mut venue, 10, source).is_empty());
    venue
}

fn feed(
    venue: &mut SimulatedVenue,
    seconds: i64,
    observation: MarketObservation,
) -> Vec<UnindexedAccountEvent> {
    venue.apply_market(&instrument_name(), observation, time(seconds))
}

/// A bar of `seconds` that something traded in, all at `price`.
fn bar_of(seconds: u64, price: &str) -> MarketObservation {
    MarketObservation::new(traded(price)).with_bar(Some(
        ohlc(price, price, price, price)
            .with_period(Duration::from_secs(seconds))
            .with_volume(Some(d("5"))),
    ))
}

fn print(price: &str) -> MarketObservation {
    MarketObservation::new(traded(price)).with_trade(Some(MarketTrade::new(d(price))))
}

/// What the last trading is known from: a finer bar, or a print.
fn sources() -> [MarketObservation; 2] {
    [bar_of(1, "100"), print("100")]
}

fn holds(venue: &SimulatedVenue) -> bool {
    venue.account.orders().holds(&instrument_name())
}

fn fresh_at(venue: &SimulatedVenue) -> Option<Timestamp> {
    venue.market(&instrument_name()).unwrap().fresh_at
}

fn prices(events: &[UnindexedAccountEvent]) -> Vec<Decimal> {
    trades_in(events).iter().map(|trade| trade.price).collect()
}

/// Trading stopped at 10 s, and the minute's bar closes at 60 s. An order sent on that close finds
/// a market 50 s old, and waits for the next trade.
#[test]
fn a_repeated_bar_does_not_make_a_stale_market_fresh() {
    for source in sources() {
        let mut venue = last_traded_at_10(&stale_config(MAX_AGE), source);
        assert!(feed(&mut venue, 60, bar_of(60, "100")).is_empty());
        assert_eq!(fresh_at(&venue), Some(time(10)));

        let outcome = venue.open_order(gtc_buy("late", "1"));
        assert_eq!(rested_open(&outcome).filled_quantity, Decimal::ZERO);
        assert!(holds(&venue));

        let events = feed(&mut venue, 61, bar_of(1, "105"));
        assert_eq!(prices(&events), [d("105")]);
    }
}

#[test]
fn a_repeated_bar_does_not_release_an_order_waiting_for_a_fresh_market() {
    for source in sources() {
        let mut venue = last_traded_at_10(&stale_config(MAX_AGE), source);
        advance(&mut venue, time(30));
        let _ = venue.open_order(gtc_buy("waiting", "1"));

        assert!(feed(&mut venue, 60, bar_of(60, "100")).is_empty());
        assert!(holds(&venue));

        let events = feed(&mut venue, 61, print("105"));
        assert_eq!(prices(&events), [d("105")]);
    }
}

#[test]
fn a_repeated_bar_does_not_end_a_feed_reported_down() {
    // Too long for age to matter, so only the mark makes the market stale.
    let mut venue = last_traded_at_10(&stale_config(Duration::from_secs(3_600)), bar_of(1, "100"));
    venue.mark_market_stale(&instrument_name(), time(30));

    let _ = feed(&mut venue, 60, bar_of(60, "100"));
    let _ = venue.open_order(gtc_buy("waiting", "1"));
    assert!(holds(&venue));
}

/// The bar holds trading from before the halt alone, which is no market seen since the resume.
#[test]
fn a_repeated_bar_is_no_market_observed_since_a_resume() {
    for source in sources() {
        let config = spot_config("10", "10000", FeeModelConfig::default());
        let mut venue = last_traded_at_10(&config, source);
        for (seconds, state) in [
            (20, VenueTradingState::Halted),
            (50, VenueTradingState::Trading),
        ] {
            let status = MarketObservation::new(traded("100"))
                .with_fresh(false)
                .with_trading(Some(state));
            assert!(feed(&mut venue, seconds, status).is_empty());
        }
        let _ = venue.open_order(gtc_buy("held", "1"));

        assert!(feed(&mut venue, 60, bar_of(60, "100")).is_empty());
        assert!(holds(&venue));

        let events = feed(&mut venue, 61, print("105"));
        assert_eq!(prices(&events), [d("105")]);
    }
}

/// Under `NextBar` the venue says beforehand that neither an idle bar nor a repeated one releases
/// anything after a resume, as they then do not.
#[test]
fn after_a_resume_only_a_bar_of_new_trading_is_announced_as_releasing_the_orders_held() {
    let mut venue = last_traded_at_10(
        &next_bar_config("10000", NextBarPrice::Open),
        bar_of(1, "100"),
    );
    let _ = venue.open_order(gtc_buy("held", "1"));
    for (seconds, state) in [
        (20, VenueTradingState::Halted),
        (50, VenueTradingState::Trading),
    ] {
        let status = MarketObservation::new(traded("100"))
            .with_fresh(false)
            .with_trading(Some(state));
        assert!(feed(&mut venue, seconds, status).is_empty());
    }

    for (seconds, bar, released) in [
        (55, bar_of(1, "100").with_fresh(false), false),
        (60, bar_of(60, "100"), false),
        (61, bar_of(1, "105"), true),
    ] {
        let ahead = venue.fills_ahead_of(&instrument_name(), &bar, time(seconds));
        let events = feed(&mut venue, seconds, bar);
        assert_eq!((ahead, !prices(&events).is_empty()), (released, released));
    }
}

/// Next-bar timing, waiting out a market more than [`MAX_AGE`] old.
fn next_fresh_bar_config() -> MockExecutionConfig {
    next_bar_config("10000", NextBarPrice::Open)
        .with_stale_market(StaleMarketPolicy::Wait { max_age: MAX_AGE })
}

/// A bar of a minute that opened at `open` and closed at 100.
fn minute_from(open: &str) -> MarketObservation {
    MarketObservation::new(traded("100")).with_bar(Some(
        ohlc(open, "110", "80", "100")
            .with_period(Duration::from_secs(60))
            .with_volume(Some(d("5"))),
    ))
}

/// Feeds `bar`, checking that the venue said beforehand whether it fills anything.
fn feed_announced(
    venue: &mut SimulatedVenue,
    seconds: i64,
    bar: MarketObservation,
) -> Vec<UnindexedAccountEvent> {
    let ahead = venue.fills_ahead_of(&instrument_name(), &bar, time(seconds));
    let events = feed(venue, seconds, bar);
    assert_eq!(ahead, !prices(&events).is_empty(), "{events:?}");
    events
}

/// Prints release no order held for a bar, so the bar over them must, or nothing ever would.
#[test]
fn a_bar_that_repeats_prints_releases_an_order_held_since_before_them() {
    let mut venue = last_traded_at_10(&next_fresh_bar_config(), bar_of(1, "100"));
    let _ = venue.open_order(gtc_buy("held", "1"));
    assert!(feed(&mut venue, 40, print("104")).is_empty());

    // At its close, since the order was not there for its open.
    let events = feed_announced(&mut venue, 60, minute_from("102"));
    assert_eq!(prices(&events), [d("100")]);
}

/// Nothing has traded since the order arrived, so a bar of what traded before it fills nothing,
/// whether the market was stale by age or its feed was reported down.
#[test]
fn a_repeated_bar_releases_no_order_held_since_the_last_trading() {
    for source in sources() {
        for (sent_at, feed_down) in [(10, false), (15, false), (15, true), (50, false)] {
            let mut venue = last_traded_at_10(&next_fresh_bar_config(), source);
            if feed_down {
                venue.mark_market_stale(&instrument_name(), time(11));
            }
            advance(&mut venue, time(sent_at));
            let _ = venue.open_order(gtc_buy("market", "1"));
            let _ = venue.open_order(gtc_limit("limit", Side::Buy, "1", "50"));

            assert_eq!(
                prices(&feed_announced(&mut venue, 60, minute_from("90"))),
                []
            );
            assert!(holds(&venue), "sent at {sent_at}");

            // The market trades again, and the next bar over that releases it.
            let _ = feed(&mut venue, 70, print("104"));
            let events = feed_announced(&mut venue, 120, minute_from("105"));
            assert_eq!(prices(&events), [d("105")], "sent at {sent_at}");
            assert!(!holds(&venue));
        }
    }
}

/// One bar releases the order that something traded after, ends the immediate one that nothing did,
/// and leaves the other waiting.
#[test]
fn a_repeated_bar_decides_each_held_order_by_what_traded_since_it() {
    let mut venue = last_traded_at_10(&next_fresh_bar_config(), bar_of(1, "100"));
    let _ = venue.open_order(gtc_buy("early", "1"));
    assert!(feed(&mut venue, 40, print("104")).is_empty());
    advance(&mut venue, time(45));
    let _ = venue.open_order(gtc_buy("late", "1"));
    let _ = venue.open_order(ioc_buy("immediate", "1"));

    let events = feed_announced(&mut venue, 60, minute_from("102"));
    let filled = trades_in(&events)
        .iter()
        .map(|trade| trade.client_order_id.clone())
        .collect::<Vec<_>>();
    assert_eq!(filled, [Some(ClientOrderId::new("early"))]);
    let ended = order_of(events.last().unwrap());
    assert_eq!(ended.key.cid, ClientOrderId::new("immediate"));
    assert!(matches!(
        ended.state,
        OrderState::Inactive(InactiveOrderState::Cancelled(_))
    ));
    assert_eq!(
        venue.account.orders().held_on(&instrument_name()),
        [ClientOrderId::new("late")]
    );
}

/// The only order something traded after reaches its deadline with the bar, so the bar fills
/// nothing, though another is still held.
#[test]
fn a_repeated_bar_is_not_announced_for_an_order_that_expires_with_it() {
    let mut venue = last_traded_at_10(&next_fresh_bar_config(), bar_of(1, "100"));
    let expiry = time(60);
    let _ = venue.open_order(market_order(
        "early",
        Side::Buy,
        "1",
        TimeInForce::GoodTillDate { expiry },
    ));
    assert!(feed(&mut venue, 40, print("104")).is_empty());
    advance(&mut venue, time(45));
    let _ = venue.open_order(gtc_buy("late", "1"));

    assert_eq!(
        prices(&feed_announced(&mut venue, 60, minute_from("102"))),
        []
    );
    assert!(holds(&venue));
}

/// Without `Wait`, the first bar after an order releases it, whatever it holds.
#[test]
fn without_a_stale_market_policy_a_repeated_bar_releases_every_held_order() {
    for source in sources() {
        let mut venue = last_traded_at_10(&next_bar_config("10000", NextBarPrice::Open), source);
        advance(&mut venue, time(50));
        let _ = venue.open_order(gtc_buy("held", "1"));

        let events = feed_announced(&mut venue, 60, minute_from("90"));
        assert_eq!(prices(&events), [d("100")]);
    }
}

/// The close of a repeated bar is a price the market traded at, however old, so it fills an order
/// already resting.
#[test]
fn the_close_of_a_repeated_bar_still_fills_a_resting_order_it_reaches() {
    for source in sources() {
        let mut venue = last_traded_at_10(&stale_config(MAX_AGE), source);
        let _ = venue.open_order(limit_request("resting", Side::Buy, "1", "99", gtc()));

        let events = feed(&mut venue, 60, bar_of(60, "98"));
        assert_eq!(prices(&events), [d("99")]);
        assert_eq!(fresh_at(&venue), Some(time(10)));
    }
}

/// With nothing finer over it, the bar is the only record of its minute.
#[test]
fn a_bar_that_repeats_nothing_is_fresh() {
    for source in sources() {
        let mut venue = last_traded_at_10(&stale_config(MAX_AGE), source);
        let _ = feed(&mut venue, 120, bar_of(60, "101"));
        assert_eq!(fresh_at(&venue), Some(time(120)));

        let outcome = venue.open_order(gtc_buy("late", "1"));
        assert_eq!(filled_trade(&outcome).price, d("101"));
    }
}
