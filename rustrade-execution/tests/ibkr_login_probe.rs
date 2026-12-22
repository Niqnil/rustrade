//! Trial only: what IB's account summary holds right after a Gateway login, and what a reconnect
//! under a client ID just released gets. Prints counts, tag names and masked error texts, never an
//! account figure or id: the workflow's log is public.
#![cfg(feature = "ibkr")]
#![allow(clippy::unwrap_used, clippy::expect_used)] // Integration test: panics are the correct failure mode

use ibapi::{
    accounts::{AccountSummaryResult, AccountSummaryTags, AccountUpdate},
    client::blocking::Client,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

const TAGS: &[&str] = &[
    AccountSummaryTags::AVAILABLE_FUNDS,
    AccountSummaryTags::LEDGER_ALL,
];

fn address() -> String {
    format!("127.0.0.1:{}", std::env::var("IBKR_PORT").unwrap_or("4002".into()))
}

/// `text` with every run of digits longer than four masked.
fn masked(text: &str) -> String {
    let (mut out, mut digits) = (String::new(), String::new());
    for c in text.chars().chain(['\n']) {
        if c.is_ascii_digit() {
            digits.push(c);
            continue;
        }
        out.push_str(if digits.len() > 4 { "#" } else { &digits });
        digits.clear();
        out.push(c);
    }
    out.trim_end().to_owned()
}

#[derive(Default)]
struct Rows {
    tags: BTreeMap<String, usize>,
    currencies: BTreeSet<String>,
}

impl Rows {
    fn add(&mut self, tag: &str, currency: &str) {
        *self.tags.entry(tag.to_owned()).or_default() += 1;
        self.currencies.insert(currency.to_owned());
    }

    fn names(&self) -> String {
        self.tags.keys().cloned().collect::<Vec<_>>().join(" ")
    }

    #[allow(dead_code)] // Trial only
    fn describe(&self) -> String {
        format!(
            "rows={} tags={} AvailableFunds={} TotalCashBalance={} CashBalance={} ExchangeRate={} \
             currencies={} base_row={}",
            self.tags.values().sum::<usize>(),
            self.tags.len(),
            self.tags.get("AvailableFunds").unwrap_or(&0),
            self.tags.get("TotalCashBalance").unwrap_or(&0),
            self.tags.get("CashBalance").unwrap_or(&0),
            self.tags.get("ExchangeRate").unwrap_or(&0),
            self.currencies.len(),
            self.currencies.contains("BASE"),
        )
    }
}

fn read_once(client: &Client, tags: &[&str], names: bool) -> String {
    let mut rows = Rows::default();
    let subscription = client.account_summary("All", tags).expect("account_summary");
    for item in subscription.timeout_iter_data(Duration::from_secs(5)) {
        match item {
            Ok(AccountSummaryResult::Summary(s)) => rows.add(&s.tag, &s.currency),
            Ok(AccountSummaryResult::End) => return if names { format!("end rows={} names: {}", rows.tags.values().sum::<usize>(), rows.names()) } else { "end".to_owned() },
            Err(e) => return format!("error {} {}", masked(&e.to_string()), rows.describe()),
        }
    }
    format!("no end {}", rows.describe())
}


#[test]
#[ignore = "trial"]
fn a_names() {
    let client = Client::connect(&address(), 980).expect("connect");
    println!("names: summary: {}", masked(&read_once(&client, TAGS, true)));
    drop(client);
    let client = Client::connect(&address(), 983).expect("connect");
    if let Ok(account) = std::env::var("IBKR_PAPER_ACCOUNT") {
        let mut rows = Rows::default();
        let updates = client.account_updates(account.as_str()).expect("account_updates");
        for item in updates.timeout_iter_data(Duration::from_secs(5)) {
            match item {
                Ok(AccountUpdate::AccountValue(v)) => rows.add(&v.key, &v.currency),
                Ok(AccountUpdate::End) => break,
                Ok(_) => {}
                Err(e) => println!("names: updates error {}", masked(&e.to_string())),
            }
        }
        println!("names: updates: {}", masked(&rows.names()));
    }
}

/// How often one connection can read the summary, dropping each read's subscription.
#[test]
#[ignore = "trial"]
fn b_repeated_reads() {
    for (id, pause) in [(984, 0), (985, 1500), (986, 6000)] {
        let client = Client::connect(&address(), id).expect("connect");
        for n in 0..5 {
            println!("repeat: pause {pause} ms, read {n}: {}", masked(&read_once(&client, TAGS, false)));
            std::thread::sleep(Duration::from_millis(pause));
        }
    }
}

/// The connect test's steps, with the error it hides.
#[test]
#[ignore = "trial"]
fn c_connect_after_a_refused_one() {
    use rustrade_execution::client::ibkr::{ContractConfig, IbkrClient, IbkrConfig};
    let account = std::env::var("IBKR_PAPER_ACCOUNT").expect("account");
    let port = std::env::var("IBKR_PORT").unwrap_or("4002".into()).parse().unwrap();
    let aapl = ContractConfig {
        name: "AAPL".to_string(),
        symbol: "AAPL".to_string(),
        security_type: "STK".to_string(),
        exchange: "SMART".to_string(),
        currency: "USD".to_string(),
        last_trade_date: None,
        strike: None,
        right: None,
    };
    let good = || IbkrConfig::new("127.0.0.1", port, 987, account.clone()).with_contracts(vec![aapl.clone()]);
    for round in 0..8 {
        let mut bad = good();
        bad.contracts.push(ContractConfig {
            name: "NOSUCH".to_string(),
            symbol: "NOSUCHSYMBOLXQZ".to_string(),
            ..aapl.clone()
        });
        let started = Instant::now();
        if IbkrClient::connect_sync(bad).is_ok() {
            println!("connect {round}: the bad contract connected");
        }
        let refused_in = started.elapsed().as_millis();
        for wait in [0_u64, 250, 1000, 3000] {
            std::thread::sleep(Duration::from_millis(wait));
            match IbkrClient::connect_sync(good()) {
                Ok(_) => {
                    println!("connect {round}: refused in {refused_in} ms, ok after a wait of {wait} ms");
                    break;
                }
                Err(e) => println!("connect {round}: after a wait of {wait} ms: {}", masked(&format!("{e:?}"))),
            }
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}
