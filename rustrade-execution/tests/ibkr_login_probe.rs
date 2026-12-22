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

fn read_once(client: &Client, tags: &[&str]) -> String {
    let mut rows = Rows::default();
    let subscription = client.account_summary("All", tags).expect("account_summary");
    for item in subscription.timeout_iter_data(Duration::from_secs(5)) {
        match item {
            Ok(AccountSummaryResult::Summary(s)) => rows.add(&s.tag, &s.currency),
            Ok(AccountSummaryResult::End) => return format!("end {}", rows.describe()),
            Err(e) => return format!("error {} {}", masked(&e.to_string()), rows.describe()),
        }
    }
    format!("no end {}", rows.describe())
}

#[test]
#[ignore = "trial"]
fn a_summary_after_login() {
    let started = Instant::now();
    let held = Client::connect(&address(), 980).expect("connect");
    let fresh = Client::connect(&address(), 981).expect("connect");
    let open = held.account_summary("All", TAGS).expect("account_summary");
    let mut rows = Rows::default();
    let mut seen = 0;
    for round in 0..24 {
        let until = Instant::now() + Duration::from_secs(8);
        while let Some(left) = until.checked_duration_since(Instant::now()) {
            match open.next_timeout(left) {
                None => break,
                Some(Err(e)) => println!("held: error {}", masked(&e.to_string())),
                Some(Ok(item)) => match item.into_data() {
                    Some(AccountSummaryResult::Summary(s)) => rows.add(&s.tag, &s.currency),
                    Some(AccountSummaryResult::End) => println!(
                        "held: END at {:.1} s, {}",
                        started.elapsed().as_secs_f32(),
                        rows.describe()
                    ),
                    None => println!("held: notice"),
                },
            }
        }
        println!("held: at {:.1} s, {}", started.elapsed().as_secs_f32(), rows.describe());
        let read = read_once(&fresh, TAGS);
        println!("fresh: at {:.1} s, {read}", started.elapsed().as_secs_f32());
        if round == 0 {
            println!("fresh, base ledger only: {}", read_once(&fresh, &["$LEDGER"]));
        }
        if !read.contains("TotalCashBalance=0") {
            seen += 1;
            if seen == 2 {
                break;
            }
        }
    }
    if let Ok(account) = std::env::var("IBKR_PAPER_ACCOUNT") {
        let mut rows = Rows::default();
        let updates = fresh.account_updates(account.as_str()).expect("account_updates");
        for item in updates.timeout_iter_data(Duration::from_secs(5)) {
            match item {
                Ok(AccountUpdate::AccountValue(v)) => rows.add(&v.key, &v.currency),
                Ok(AccountUpdate::End) => break,
                Ok(_) => {}
                Err(e) => println!("updates: error {}", masked(&e.to_string())),
            }
        }
        println!("updates: {}", rows.describe());
    }
}

#[test]
#[ignore = "trial"]
fn b_reconnect_under_the_same_id() {
    for round in 0..15 {
        drop(Client::connect(&address(), 982).expect("first connect"));
        let started = Instant::now();
        loop {
            match Client::connect(&address(), 982) {
                Ok(_) => {
                    println!("reconnect {round}: ok after {} ms", started.elapsed().as_millis());
                    break;
                }
                Err(e) => println!(
                    "reconnect {round}: at {} ms: {}",
                    started.elapsed().as_millis(),
                    masked(&format!("{e:?}"))
                ),
            }
            assert!(started.elapsed() < Duration::from_secs(30));
            std::thread::sleep(Duration::from_millis(100));
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}
