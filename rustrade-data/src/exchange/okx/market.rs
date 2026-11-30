use super::Okx;
use crate::{Identifier, instrument::MarketInstrumentData, subscription::Subscription};
use chrono::{
    DateTime, Utc,
    format::{DelayedFormat, StrftimeItems},
};
use rustrade_instrument::{
    Keyed,
    instrument::{
        kind::option::OptionKind,
        market_data::{MarketDataInstrument, kind::MarketDataInstrumentKind::*},
    },
};
use serde::{Deserialize, Serialize};
use smol_str::{SmolStr, StrExt, format_smolstr};

/// Type that defines how to translate a [`Subscription`] into a
/// [`Okx`] market that can be subscribed to.
///
/// See docs: <https://www.okx.com/docs-v5/en/#websocket-api-public-channel>
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug, Deserialize, Serialize)]
pub struct OkxMarket(pub SmolStr);

impl<Kind> Identifier<OkxMarket> for Subscription<Okx, MarketDataInstrument, Kind> {
    fn id(&self) -> OkxMarket {
        okx_market(&self.instrument)
    }
}

impl<InstrumentKey, Kind> Identifier<OkxMarket>
    for Subscription<Okx, Keyed<InstrumentKey, MarketDataInstrument>, Kind>
{
    fn id(&self) -> OkxMarket {
        okx_market(&self.instrument.value)
    }
}

impl<InstrumentKey, Kind> Identifier<OkxMarket>
    for Subscription<Okx, MarketInstrumentData<InstrumentKey>, Kind>
{
    fn id(&self) -> OkxMarket {
        OkxMarket(self.instrument.name_exchange.name().clone())
    }
}

impl AsRef<str> for OkxMarket {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

fn okx_market(instrument: &MarketDataInstrument) -> OkxMarket {
    let MarketDataInstrument { base, quote, kind } = instrument;

    OkxMarket(match kind {
        // `Cfd` is unreachable -- Okx lists no CFDs, so `exchange_supports_instrument_kind` denies
        // the subscription first. `Identifier` is infallible, so the arm exists only to keep this
        // match total, and takes the identically shaped spot form.
        Spot | Cfd => format_smolstr!("{base}-{quote}").to_uppercase_smolstr(),
        Future(contract) => format_smolstr!("{base}-{quote}-{}", format_expiry(contract.expiry))
            .to_uppercase_smolstr(),
        Perpetual => format_smolstr!("{base}-{quote}-SWAP").to_uppercase_smolstr(),
        Option(contract) => format_smolstr!(
            "{base}-{quote}-{}-{}-{}",
            format_expiry(contract.expiry),
            contract.strike,
            match contract.kind {
                OptionKind::Call => "C",
                OptionKind::Put => "P",
            },
        )
        .to_uppercase_smolstr(),
    })
}

/// Format the expiry `DateTime<Utc>` to be Okx API compatible: the UTC calendar date as `YYMMDD`.
///
/// eg/ "230526" (26th of May 2023)
///
/// See docs: <https://www.okx.com/docs-v5/en/#rest-api-public-data-get-instruments>
fn format_expiry<'a>(expiry: DateTime<Utc>) -> DelayedFormat<StrftimeItems<'a>> {
    expiry.date_naive().format("%y%m%d")
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use rustrade_instrument::instrument::{
        kind::option::OptionExercise,
        market_data::kind::{
            MarketDataFutureContract, MarketDataInstrumentKind, MarketDataOptionContract,
        },
    };

    fn expiry(date: &str) -> DateTime<Utc> {
        format!("{date}T08:00:00Z").parse().unwrap()
    }

    fn name(kind: MarketDataInstrumentKind) -> SmolStr {
        okx_market(&MarketDataInstrument::new("btc", "usd", kind)).0
    }

    #[test]
    fn a_future_is_named_by_the_calendar_date_of_its_expiry() {
        let future = |date| {
            name(MarketDataInstrumentKind::Future(MarketDataFutureContract {
                expiry: expiry(date),
            }))
        };

        assert_eq!(future("2023-05-26"), "BTC-USD-230526");
        // Days whose ISO 8601 week-based year differs from the calendar year: 2024-12-30 falls in
        // week 1 of 2025, and 2027-01-01 in week 53 of 2026.
        assert_eq!(future("2024-12-30"), "BTC-USD-241230");
        assert_eq!(future("2027-01-01"), "BTC-USD-270101");
    }

    #[test]
    fn an_option_is_named_by_the_calendar_date_of_its_expiry() {
        let option = |date, kind| {
            name(MarketDataInstrumentKind::Option(MarketDataOptionContract {
                kind,
                exercise: OptionExercise::European,
                expiry: expiry(date),
                strike: dec!(50000),
            }))
        };

        assert_eq!(
            option("2023-05-26", OptionKind::Call),
            "BTC-USD-230526-50000-C"
        );
        assert_eq!(
            option("2027-01-01", OptionKind::Put),
            "BTC-USD-270101-50000-P"
        );
    }
}
