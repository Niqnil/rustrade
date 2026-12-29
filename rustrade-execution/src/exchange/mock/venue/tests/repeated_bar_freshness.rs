//! A bar that repeats trading the venue was already matched against does not show the market
//! trading again: it is as old as what it repeats.

use super::*;

/// A venue under `config`, whose BTCUSDT traded at 100 in `source` at `time(10)`, and in nothing
/// since.
fn last_traded_at_10(config: &MockExecutionConfig, source: MarketObservation) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    advance(&mut venue, time(10));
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

/// Prints release no order held for a bar, so the bar over them must, or nothing ever would.
#[test]
fn a_bar_that_repeats_prints_still_releases_an_order_held_for_the_next_bar() {
    let config = next_bar_config("10000", NextBarPrice::Open)
        .with_stale_market(StaleMarketPolicy::Wait { max_age: MAX_AGE });
    let mut venue = last_traded_at_10(&config, bar_of(1, "100"));
    let _ = venue.open_order(gtc_buy("held", "1"));
    assert!(feed(&mut venue, 40, print("104")).is_empty());

    let events = feed(&mut venue, 60, bar_of(60, "102"));
    assert_eq!(prices(&events), [d("102")]);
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
