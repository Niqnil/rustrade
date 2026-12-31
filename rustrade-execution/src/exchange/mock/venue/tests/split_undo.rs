//! Undoing the last split applied to an equity, and the ids a venue keeps by instrument.

use super::options::{
    buy, config as option_config, driven_instruments, driven_venue, feed, option_name,
    option_position, sell, spy_name, totals, usd,
};
use super::*;
use crate::exchange::mock::venue::corporate_action::CorporateActionOutcome;
use rustrade_instrument::{
    corporate_action::{CorporateActionKind, SplitRatio, SplitRoundingPolicy},
    instrument::kind::option::{OptionKind, OptionSettlement},
};

fn act(
    venue: &mut SimulatedVenue,
    id: &str,
    instrument: &InstrumentNameExchange,
    kind: &CorporateActionKind,
    policy: SplitRoundingPolicy,
    seconds: i64,
) -> CorporateActionOutcome {
    venue.apply_corporate_action(id, instrument, kind, policy, time(seconds))
}

fn split(
    venue: &mut SimulatedVenue,
    id: &str,
    instrument: &InstrumentNameExchange,
    ratio: &str,
    seconds: i64,
) {
    let ratio = SplitRatio::new(d(ratio)).unwrap();
    let kind = CorporateActionKind::StockSplit { ratio };
    let policy = SplitRoundingPolicy::Floor;
    let outcome = act(venue, id, instrument, &kind, policy, seconds);
    assert_eq!(outcome.response, CorporateActionResponse::Applied, "{id}");
}

fn undo(
    venue: &mut SimulatedVenue,
    id: &str,
    instrument: &InstrumentNameExchange,
    undone: &str,
    seconds: i64,
) -> CorporateActionOutcome {
    let kind = CorporateActionKind::UndoStockSplit { id: undone.into() };
    let policy = SplitRoundingPolicy::Floor;
    act(venue, id, instrument, &kind, policy, seconds)
}

/// Undoes `undone`, which must be refused for `reason`, reporting nothing and changing nothing.
fn assert_refused(
    venue: &mut SimulatedVenue,
    instrument: &InstrumentNameExchange,
    undone: &str,
    seconds: i64,
    reason: CorporateActionRefusal,
) {
    let _ = venue.advance_time(time(seconds));
    let before = venue.snapshot();
    let outcome = undo(venue, "refused-undo", instrument, undone, seconds);
    assert_eq!(outcome.response, CorporateActionResponse::Refused(reason));
    assert!(outcome.events.is_empty(), "{:?}", outcome.events);
    assert_eq!(venue.snapshot(), before);
}

fn strike(venue: &SimulatedVenue) -> Decimal {
    match &venue.instruments()[&option_name()].kind {
        InstrumentKind::Option(contract) => contract.strike,
        other => panic!("not an option: {other:?}"),
    }
}

/// `venue`'s snapshot but for what a split and its undo leave behind: the ids, and when each
/// balance and the clock last moved.
fn holdings(venue: &SimulatedVenue) -> serde_json::Value {
    fn forget_times(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(fields) => {
                fields.retain(|name, _| !name.starts_with("time_") && name != "accrued_through");
                fields.values_mut().for_each(forget_times);
            }
            serde_json::Value::Array(values) => values.iter_mut().for_each(forget_times),
            _ => {}
        }
    }
    let mut json = serde_json::to_value(venue.snapshot()).unwrap();
    let fields = json.as_object_mut().unwrap();
    fields.remove("corporate_actions_by_instrument");
    forget_times(&mut json);
    json
}

/// A ratio of 3 divides the strike by a value no multiplication undoes, and of 7 leaves the put
/// holding cash that differs in the last decimal place.
#[test]
fn an_undone_split_leaves_the_account_and_its_options_as_they_were() {
    for (kind, ratio) in [
        (OptionKind::Call, "3"),
        (OptionKind::Put, "3"),
        (OptionKind::Put, "7"),
        (OptionKind::Put, "10"),
    ] {
        let case = format!("{kind:?} by {ratio}");
        let mut venue = driven_venue(kind, OptionSettlement::Physical, |_| {});
        feed(&mut venue, "100", "1.5", time(2));
        match kind {
            OptionKind::Call => buy(&mut venue, "2"),
            OptionKind::Put => drop(sell(&mut venue, "1")),
        }
        let before = holdings(&venue);

        split(&mut venue, "wrong", &spy_name(), ratio, 5);
        assert_ne!(holdings(&venue), before, "{case}");
        let outcome = undo(&mut venue, "undo", &spy_name(), "wrong", 6);

        assert_eq!(outcome.response, CorporateActionResponse::Applied, "{case}");
        assert_eq!(holdings(&venue), before, "{case}");
        // The restored venue is checked for holding what its positions call for.
        let restored = SimulatedVenue::from_snapshot(
            &option_config("10000", FeeModelConfig::default()),
            driven_instruments(kind, OptionSettlement::Physical),
            venue.snapshot(),
        );
        assert_eq!(restored.unwrap().snapshot(), venue.snapshot(), "{case}");
    }
}

/// The right split then acts on what the wrong one found.
#[test]
fn a_split_undone_and_applied_again_right_ends_as_the_right_one_alone() {
    let sold = || {
        let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
        feed(&mut venue, "100", "1.5", time(2));
        sell(&mut venue, "1");
        venue
    };
    let mut corrected = sold();
    split(&mut corrected, "wrong", &spy_name(), "10", 5);
    let _ = undo(&mut corrected, "undo", &spy_name(), "wrong", 5);
    split(&mut corrected, "right", &spy_name(), "2", 5);
    let mut right = sold();
    split(&mut right, "right", &spy_name(), "2", 5);

    assert_eq!(strike(&corrected), d("50"));
    assert_eq!(option_position(&corrected), Some(d("-2")));
    assert_eq!(holdings(&corrected), holdings(&right));
    assert_eq!(
        corrected.market(&spy_name()).unwrap().snapshot,
        right.market(&spy_name()).unwrap().snapshot
    );
}

/// Two splits, the second undone: the option goes back to the strike the first gave it.
#[test]
fn undoing_the_second_split_keeps_the_strike_of_the_first() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    split(&mut venue, "first", &spy_name(), "2", 5);
    let before = holdings(&venue);
    split(&mut venue, "second", &spy_name(), "5", 6);
    assert_eq!(strike(&venue), d("10"));

    let _ = undo(&mut venue, "undo", &spy_name(), "second", 7);

    assert_eq!(strike(&venue), d("50"));
    assert_eq!(holdings(&venue), before);
    assert_refused(
        &mut venue,
        &spy_name(),
        "first",
        8,
        CorporateActionRefusal::SplitNotLast,
    );
}

/// The orders sent since the split are at its scale, so the undo cancels them, as a split does.
#[test]
fn an_undo_cancels_the_orders_on_the_equity_and_its_options() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    let before = totals(&venue, usd());
    split(&mut venue, "wrong", &spy_name(), "10", 5);
    for (cid, instrument) in [("a", spy_name()), ("b", option_name())] {
        let mut request = limit_request(cid, Side::Buy, "1", "1", gtc());
        request.key.instrument = instrument;
        assert!(matches!(
            venue.open_order(request).response.state,
            OrderState::Active(ActiveOrderState::Open(_))
        ));
    }

    let outcome = undo(&mut venue, "undo", &spy_name(), "wrong", 6);

    let cancelled = outcome
        .events
        .iter()
        .filter_map(|event| match &event.kind {
            AccountEventKind::OrderSnapshot(report) => {
                let order = &report.0.order;
                let state = &order.state;
                assert!(
                    matches!(
                        state,
                        OrderState::Inactive(InactiveOrderState::Cancelled(_))
                    ),
                    "{state:?}"
                );
                Some(order.key.cid.to_string())
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(cancelled, ["a", "b"]);
    assert_eq!(totals(&venue, usd()), before);
}

#[test]
fn a_split_never_applied_or_already_undone_is_not_undone() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    let refuse = |venue: &mut SimulatedVenue, undone, seconds, reason| {
        assert_refused(venue, &spy_name(), undone, seconds, reason);
    };
    refuse(
        &mut venue,
        "wrong",
        4,
        CorporateActionRefusal::SplitNotApplied,
    );

    split(&mut venue, "wrong", &spy_name(), "10", 5);
    let _ = undo(&mut venue, "first-undo", &spy_name(), "wrong", 6);
    refuse(&mut venue, "wrong", 7, CorporateActionRefusal::SplitNotLast);
    refuse(
        &mut venue,
        "first-undo",
        7,
        CorporateActionRefusal::SplitNotLast,
    );

    // Neither the split nor its undo is applied again.
    let ratio = SplitRatio::new(d("10")).unwrap();
    let kind = CorporateActionKind::StockSplit { ratio };
    let policy = SplitRoundingPolicy::Floor;
    let again = act(&mut venue, "wrong", &spy_name(), &kind, policy, 8);
    assert_eq!(again.response, CorporateActionResponse::AlreadyApplied);
    let again = undo(&mut venue, "first-undo", &spy_name(), "wrong", 8);
    assert_eq!(again.response, CorporateActionResponse::AlreadyApplied);
}

#[test]
fn a_split_is_not_undone_once_the_option_has_traded_even_there_and_back() {
    for round_trip in [false, true] {
        let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
        split(&mut venue, "wrong", &spy_name(), "10", 5);
        feed(&mut venue, "10", "0.15", time(6));
        buy(&mut venue, "1");
        if round_trip {
            sell(&mut venue, "1");
            assert_eq!(option_position(&venue), None);
        }
        assert_refused(
            &mut venue,
            &spy_name(),
            "wrong",
            7,
            CorporateActionRefusal::TradedSinceSplit,
        );
    }
}

fn spot_venue(config: &MockExecutionConfig) -> SimulatedVenue {
    let mut venue = SimulatedVenue::new_market_driven(config, spot_instruments());
    observe(&mut venue, "49000", "49100", 1);
    venue
}

/// A market order of `quantity`, which must fill.
fn trade(venue: &mut SimulatedVenue, cid: &str, side: Side, quantity: &str) {
    let mut request = limit_request(cid, side, quantity, "1", TimeInForce::ImmediateOrCancel);
    request.state.kind = OrderKind::Market;
    request.state.price = None;
    let outcome = venue.open_order(request);
    let traded = outcome
        .events
        .iter()
        .any(|event| matches!(event.kind, AccountEventKind::Trade(_)));
    assert!(traded, "{outcome:?}");
}

fn observe(venue: &mut SimulatedVenue, bid: &str, ask: &str, seconds: i64) {
    advance(venue, time(seconds));
    let _ = venue.apply_market(
        &instrument_name(),
        MarketObservation::new(book(bid, ask)),
        time(seconds),
    );
}

/// A fill before the split does not count, and one after it does, bought and sold back or not.
#[test]
fn a_split_is_not_undone_once_the_equity_has_traded() {
    let config = spot_config("10", "1000000", FeeModelConfig::default());
    for sides in [vec![Side::Buy], vec![Side::Buy, Side::Sell]] {
        let mut venue = spot_venue(&config);
        trade(&mut venue, "before", Side::Buy, "1");
        split(&mut venue, "wrong", &instrument_name(), "2", 5);
        let mut untraded =
            SimulatedVenue::from_snapshot(&config, spot_instruments(), venue.snapshot()).unwrap();
        observe(&mut venue, "49000", "49000", 6);
        for (index, side) in sides.into_iter().enumerate() {
            trade(&mut venue, &index.to_string(), side, "1");
        }

        assert_refused(
            &mut venue,
            &instrument_name(),
            "wrong",
            7,
            CorporateActionRefusal::TradedSinceSplit,
        );
        let undone = undo(&mut untraded, "undo", &instrument_name(), "wrong", 7);
        assert_eq!(undone.response, CorporateActionResponse::Applied);
        assert_eq!(untraded.account.free(&base()), d("11"));
        // Whether it traded is part of the snapshot too.
        let mut restored =
            SimulatedVenue::from_snapshot(&config, spot_instruments(), venue.snapshot()).unwrap();
        assert_refused(
            &mut restored,
            &instrument_name(),
            "wrong",
            8,
            CorporateActionRefusal::TradedSinceSplit,
        );
    }
}

/// 11 shares by a half leave one half, which `Floor` pays out.
#[test]
fn a_split_that_paid_cash_in_lieu_is_not_undone() {
    let mut venue = spot_venue(&spot_config("11", "1000000", FeeModelConfig::default()));
    split(&mut venue, "wrong", &instrument_name(), "0.5", 5);
    assert_eq!(venue.account.free(&base()), d("5"));
    assert_refused(
        &mut venue,
        &instrument_name(),
        "wrong",
        6,
        CorporateActionRefusal::SplitPaidOutFraction,
    );
}

/// An order on another pair holds shares of the equity at the split's scale.
#[test]
fn a_split_is_not_undone_while_an_order_on_another_instrument_holds_the_equity() {
    let btceur = InstrumentNameExchange::new("BTCEUR");
    let eur = AssetNameExchange::new("EUR");
    let mut instruments = spot_instruments();
    let mut other = instruments[&instrument_name()].clone();
    other.name_exchange = btceur.clone();
    other.name_internal = InstrumentNameInternal::new("btceur");
    other.underlying.quote = eur.clone();
    instruments.insert(btceur.clone(), other);
    let config = config_from_balances(
        vec![
            funded(base(), d("10")),
            funded(quote(), d("1000000")),
            funded(eur, d("1000000")),
        ],
        maker_taker_fee(),
    );
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments);
    observe(&mut venue, "49000", "49100", 1);
    split(&mut venue, "wrong", &instrument_name(), "2", 5);
    let mut sell = limit_request("eur-ask", Side::Sell, "1", "60000", gtc());
    sell.key.instrument = btceur;
    assert!(matches!(
        venue.open_order(sell).response.state,
        OrderState::Active(ActiveOrderState::Open(_))
    ));

    assert_refused(
        &mut venue,
        &instrument_name(),
        "wrong",
        6,
        CorporateActionRefusal::HeldByAnotherInstrument,
    );
}

/// By 122, the put holds a hair less cash than before, as its strike is rounded down, and an
/// account with none left cannot hold the rest again.
#[test]
fn a_split_is_not_undone_without_the_cash_a_short_put_held_before_it() {
    let mut venue = driven_venue(OptionKind::Put, OptionSettlement::Physical, |_| {});
    feed(&mut venue, "100", "1.5", time(2));
    sell(&mut venue, "1");
    split(&mut venue, "wrong", &spy_name(), "122", 5);
    let cash = &mut venue.account.balance_mut(&usd()).unwrap().balance;
    cash.total -= cash.free;
    cash.free = Decimal::ZERO;

    assert_refused(
        &mut venue,
        &spy_name(),
        "wrong",
        6,
        CorporateActionRefusal::OptionCollateralShortfall,
    );
}

/// A market observed since is on its own scale, and one that was not is taken back.
#[test]
fn an_undo_takes_back_only_the_market_from_before_the_split() {
    let bar = MarketBar::new(d("49000"), d("49200"), d("48900"), d("49050"));
    let band = VenuePriceBand::new(Some(d("60000")), Some(d("40000")));
    let config = spot_config("10", "1000000", FeeModelConfig::default());
    let split_venue = || {
        let mut venue = spot_venue(&config);
        advance(&mut venue, time(2));
        let observation = MarketObservation::new(book("49000", "49100"))
            .with_bar(Some(bar))
            .with_band(Some(band));
        let _ = venue.apply_market(&instrument_name(), observation, time(2));
        split(&mut venue, "wrong", &instrument_name(), "10", 5);
        venue
    };

    let mut unobserved = split_venue();
    let _ = undo(&mut unobserved, "undo", &instrument_name(), "wrong", 7);
    let market = unobserved.market(&instrument_name()).unwrap();
    assert_eq!(market.snapshot, book("49000", "49100"));
    assert_eq!((market.bar, market.band), (Some(bar), band));
    assert_eq!(market.split_at, Some(time(7)), "until it is observed again");
    assert_eq!(market.stale_since, None);

    let mut down = split_venue();
    down.mark_market_stale(&instrument_name(), time(6));
    let _ = undo(&mut down, "undo", &instrument_name(), "wrong", 7);
    let market = down.market(&instrument_name()).unwrap();
    assert_eq!(market.snapshot, book("49000", "49100"));
    assert_eq!(market.stale_since, Some(time(6)), "the feed is still down");

    let mut observed = split_venue();
    observe(&mut observed, "49300", "49400", 6);
    let _ = undo(&mut observed, "undo", &instrument_name(), "wrong", 7);
    let market = observed.market(&instrument_name()).unwrap();
    assert_eq!(market.snapshot, book("49300", "49400"));
    assert_eq!(
        (market.bar, market.band),
        (Some(bar), band),
        "a quote replaces neither"
    );
    assert_eq!(market.split_at, None);

    let newer = MarketBar::new(d("49300"), d("49500"), d("49200"), d("49400"));
    let limits = VenuePriceBand::new(Some(d("61000")), Some(d("41000")));
    let mut replaced = split_venue();
    advance(&mut replaced, time(6));
    let observation = MarketObservation::new(book("49300", "49400"))
        .with_bar(Some(newer))
        .with_band(Some(limits));
    let _ = replaced.apply_market(&instrument_name(), observation, time(6));
    let _ = undo(&mut replaced, "undo", &instrument_name(), "wrong", 7);
    let market = replaced.market(&instrument_name()).unwrap();
    assert_eq!((market.bar, market.band), (Some(newer), limits));
}

/// A trade is observed beside the book held before it, which is then still the split's.
#[test]
fn an_undo_takes_back_the_book_a_trade_was_observed_beside() {
    let depth = |bid, ask| MarketDepth {
        best_bid: Some(d(bid)),
        best_ask: Some(d(ask)),
    };
    let config = spot_config("10", "1000000", FeeModelConfig::default());
    let observed_since = |snapshot, sizes| {
        let mut venue = spot_venue(&config);
        advance(&mut venue, time(2));
        let first = MarketObservation::new(book("49000", "49100")).with_depth(depth("3", "4"));
        let _ = venue.apply_market(&instrument_name(), first, time(2));
        split(&mut venue, "wrong", &instrument_name(), "10", 5);
        advance(&mut venue, time(6));
        let since = MarketObservation::new(snapshot).with_depth(sizes);
        let _ = venue.apply_market(&instrument_name(), since, time(6));
        let _ = undo(&mut venue, "undo", &instrument_name(), "wrong", 7);
        let market = venue.market(&instrument_name()).unwrap();
        (market.snapshot, market.depth)
    };

    let traded = MarketSnapshot {
        last_price: Some(d("49070")),
        ..book("4900", "4910")
    };
    let expected = MarketSnapshot {
        last_price: Some(d("49070")),
        ..book("49000", "49100")
    };
    assert_eq!(
        observed_since(traded, depth("30", "40")),
        (expected, depth("3", "4"))
    );

    // A new book is kept whole, though its sizes are what the split made of the old ones.
    let since = book("49050", "49150");
    assert_eq!(
        observed_since(since, depth("30", "40")),
        (since, depth("30", "40"))
    );

    // Each side by itself, and the price by itself.
    let before = book("49000", "49100");
    let half = MarketSnapshot {
        best_bid: Some(d("49050")),
        best_ask: Some(d("4910")),
        last_price: before.last_price.map(|price| price / d("10")),
    };
    let expected = MarketSnapshot {
        best_bid: Some(d("49050")),
        ..before
    };
    assert_eq!(
        observed_since(half, depth("30", "40")),
        (expected, depth("30", "4"))
    );
}

#[test]
fn an_undo_takes_the_borrow_price_window_back() {
    let config = spot_config("10", "1000000", FeeModelConfig::default()).with_spot_margin(
        SpotMarginConfig::new(quote(), d("3"), MarginEffect::Borrow)
            .unwrap()
            .with_borrow_price_window(SignedDuration::from_hours(1))
            .unwrap(),
    );
    let mut venue = spot_venue(&config);
    split(&mut venue, "wrong", &instrument_name(), "10", 5);
    observe(&mut venue, "48000", "48000", 6);

    let _ = undo(&mut venue, "undo", &instrument_name(), "wrong", 7);

    let window = &venue.borrow_prices[&instrument_name()];
    assert_eq!(window.low(time(0)), Some(d("48000")));
    assert_eq!(window.high(time(0)), Some(d("49050")));
}

/// Both instruments split, whichever is first, as an engine splits both.
#[test]
fn one_id_used_for_two_instruments_is_applied_to_both() {
    let other = InstrumentNameExchange::new("ETHUSDT");
    let mut instruments = spot_instruments();
    let mut second = instruments[&instrument_name()].clone();
    second.name_exchange = other.clone();
    second.name_internal = InstrumentNameInternal::new("ethusdt");
    second.underlying.base = AssetNameExchange::new("ETH");
    instruments.insert(other.clone(), second);
    let config = config_from_balances(
        vec![
            funded(base(), d("10")),
            funded(AssetNameExchange::new("ETH"), d("10")),
            funded(quote(), d("1000000")),
        ],
        maker_taker_fee(),
    );
    let mut venue = SimulatedVenue::new_market_driven(&config, instruments.clone());
    advance(&mut venue, time(1));

    split(&mut venue, "split", &instrument_name(), "2", 5);
    split(&mut venue, "split", &other, "3", 5);

    let free = |venue: &SimulatedVenue| {
        [base(), AssetNameExchange::new("ETH")].map(|asset| venue.account.free(&asset))
    };
    assert_eq!(free(&venue), [d("20"), d("30")]);

    // Each is undone apart, by a restored venue too.
    let json = serde_json::to_value(venue.snapshot()).unwrap();
    let mut restored =
        SimulatedVenue::from_snapshot(&config, instruments, serde_json::from_value(json).unwrap())
            .unwrap();
    let outcome = undo(&mut restored, "undo", &other, "split", 6);
    assert_eq!(outcome.response, CorporateActionResponse::Applied);
    assert_eq!(free(&restored), [d("20"), d("10")]);
}

/// A snapshot from before ids were kept by instrument does not say which one each was applied to,
/// nor what a split changed.
#[test]
fn an_id_from_an_older_snapshot_counts_for_every_instrument_and_is_not_undone() {
    let config = spot_config("10", "1000000", FeeModelConfig::default());
    let mut json = serde_json::to_value(spot_venue(&config).snapshot()).unwrap();
    json["corporate_actions_applied"] = serde_json::json!(["old"]);
    let mut venue = SimulatedVenue::from_snapshot(
        &config,
        spot_instruments(),
        serde_json::from_value(json.clone()).unwrap(),
    )
    .unwrap();

    let ratio = SplitRatio::new(d("2")).unwrap();
    let kind = CorporateActionKind::StockSplit { ratio };
    let policy = SplitRoundingPolicy::Floor;
    let again = act(&mut venue, "old", &instrument_name(), &kind, policy, 5);
    assert_eq!(again.response, CorporateActionResponse::AlreadyApplied);
    assert_refused(
        &mut venue,
        &instrument_name(),
        "old",
        6,
        CorporateActionRefusal::SplitNotLast,
    );
    assert_eq!(
        serde_json::to_value(venue.snapshot()).unwrap()["corporate_actions_applied"],
        json["corporate_actions_applied"],
        "carried on by the restored venue"
    );
}

#[test]
fn a_snapshot_naming_an_unlisted_or_repeated_instrument_in_its_actions_is_refused() {
    let mut venue = driven_venue(OptionKind::Call, OptionSettlement::Physical, |_| {});
    split(&mut venue, "split", &spy_name(), "2", 5);
    feed(&mut venue, "50", "0.75", time(6));
    buy(&mut venue, "1");
    let json = serde_json::to_value(venue.snapshot()).unwrap();
    let restore = |json: serde_json::Value| {
        SimulatedVenue::from_snapshot(
            &option_config("10000", FeeModelConfig::default()),
            driven_instruments(OptionKind::Call, OptionSettlement::Physical),
            serde_json::from_value(json).unwrap(),
        )
        .err()
    };
    assert_eq!(restore(json.clone()), None);

    let unknown = InstrumentNameExchange::new("unknown");
    let refused = Some(VenueRestoreError::UnknownInstrument(unknown.clone()));
    for path in [
        "/corporate_actions_by_instrument/0/0",
        "/corporate_actions_by_instrument/0/1/last_split/options/0/option",
        "/traded_since_split/0",
    ] {
        let mut edited = json.clone();
        *edited.pointer_mut(path).expect(path) = serde_json::json!(unknown);
        assert_eq!(restore(edited), refused, "{path}");
    }

    let mut not_an_option = json.clone();
    let path = "/corporate_actions_by_instrument/0/1/last_split/options/0/option";
    *not_an_option.pointer_mut(path).expect(path) = serde_json::json!(spy_name());
    assert_eq!(
        restore(not_an_option),
        Some(VenueRestoreError::RestatedStrikeOfNonOption(spy_name()))
    );

    let mut repeated = json;
    let entry = repeated["corporate_actions_by_instrument"][0].clone();
    let actions = repeated["corporate_actions_by_instrument"].as_array_mut();
    actions.unwrap().push(entry);
    assert_eq!(
        restore(repeated),
        Some(VenueRestoreError::DuplicateInstrument(spy_name()))
    );
}

/// A loan of the equity is restated with it, and interest on it since moves the balance.
#[test]
fn a_loan_of_the_equity_is_taken_back_until_interest_is_charged_on_it() {
    let config = spot_config("0", "1000000", FeeModelConfig::default())
        .with_spot_margin(SpotMarginConfig::new(quote(), d("3"), MarginEffect::Borrow).unwrap());
    let hourly = |venue: SimulatedVenue| {
        venue.with_margin_interest(Arc::new(
            PeriodicMarginInterest::new(SignedDuration::from_hours(1), DayCount::Act365)
                .with_rates(base(), RateSeries::constant(d("0.1"))),
        ))
    };
    let mut venue = hourly(SimulatedVenue::new_market_driven(
        &config,
        spot_instruments(),
    ));
    observe(&mut venue, "49000", "49100", 1);
    trade(&mut venue, "short", Side::Sell, "2");
    let owed = |venue: &SimulatedVenue| venue.balances(&[base()])[0].balance;
    let before = owed(&venue);
    split(&mut venue, "wrong", &instrument_name(), "10", 5);
    assert_eq!(owed(&venue).margin.unwrap().borrowed, d("20"));
    let snapshot = venue.snapshot();

    let undone = undo(&mut venue, "undo", &instrument_name(), "wrong", 6);
    assert_eq!(undone.response, CorporateActionResponse::Applied);
    assert_eq!(owed(&venue), before);
    assert!(
        undone
            .events
            .iter()
            .any(|event| matches!(event.kind, AccountEventKind::MarginDebt(_))),
        "the loan it changed is reported"
    );

    let mut charged =
        hourly(SimulatedVenue::from_snapshot(&config, spot_instruments(), snapshot).unwrap());
    assert!(!charged.advance_time(time(7_300)).is_empty(), "charged");
    assert_refused(
        &mut charged,
        &instrument_name(),
        "wrong",
        7_301,
        CorporateActionRefusal::TradedSinceSplit,
    );
}
