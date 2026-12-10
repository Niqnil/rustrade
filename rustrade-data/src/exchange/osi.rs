//! OSI option contract symbols, in the unpadded spelling London Strategic Edge and Massive both
//! publish: `SPY260930C00700000`. Massive prefixes it with `O:`, which is its own and left to it.
//!
//! The spelling itself is [`OccSymbol`]'s. What this module adds is the providers' convention for
//! the expiry: a [`MarketDataOptionContract`] carries an instant, and its symbol names that
//! instant's UTC date.
//!
//! [`OccSymbol`]: rustrade_instrument::instrument::kind::option::occ::OccSymbol
//! [`MarketDataOptionContract`]: rustrade_instrument::instrument::market_data::kind::MarketDataOptionContract

use jiff::tz::Offset;
use rustrade_instrument::instrument::{
    kind::option::occ::OccSymbol, market_data::kind::MarketDataOptionContract,
};
use smol_str::{SmolStr, ToSmolStr};

/// Spell `contract` on `root` as an OSI symbol.
///
/// The root is upper-cased, because the symbol is also the key a tick is resolved through and the
/// providers publish it upper-case.
///
/// The expiry is the **UTC calendar date** of `contract.expiry`, the convention the other option
/// connectors in this crate follow. An instant set at the US close (20:00 or 21:00 UTC) or at
/// midnight UTC names the right date; one set late on the New York evening falls on the next UTC
/// day and names the wrong contract.
///
/// `None` when [`OccSymbol::new`] refuses the contract: a root longer than six characters, or a
/// strike OSI cannot carry in thousandths across eight digits (more than three decimal places,
/// non-positive, or 100,000 or more).
pub(crate) fn symbol(root: &str, contract: &MarketDataOptionContract) -> Option<SmolStr> {
    let expiration = Offset::UTC.to_datetime(contract.expiry).date();
    OccSymbol::new(root, expiration, contract.kind, contract.strike)
        .ok()
        .map(|symbol| symbol.to_smolstr())
}

/// The underlying's root of an OSI symbol, or `None` if `symbol` is not one.
///
/// The root is whatever precedes the fixed-width suffix, so a root carrying a class suffix
/// (`BRK.B`) or a digit survives. `None` for anything [`OccSymbol::parse`] refuses, including a
/// symbol whose `YYMMDD` names no date or whose strike is zero.
pub(crate) fn root(symbol: &str) -> Option<&str> {
    let parsed = OccSymbol::parse(symbol).ok()?;
    symbol.get(..parsed.root().len())
}

/// Read an OSI symbol back into its parts. Only the LSE connector reads contracts from symbols.
///
/// Exact by construction: the strike is a count of thousandths and the expiry a date, so no float
/// is involved. Reading a contract from here rather than from a provider's separate fields is what
/// guarantees [`symbol`] spells it back to the same symbol.
#[cfg(feature = "lse")]
pub(crate) fn parse(symbol: &str) -> Option<OccSymbol> {
    OccSymbol::parse(symbol).ok()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::Timestamp;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use rustrade_instrument::instrument::kind::option::{OptionExercise, OptionKind};

    fn contract(kind: OptionKind, expiry: &str, strike: Decimal) -> MarketDataOptionContract {
        MarketDataOptionContract {
            kind,
            exercise: OptionExercise::American,
            expiry: expiry.parse::<Timestamp>().unwrap(),
            strike,
        }
    }

    #[test]
    fn a_contract_is_spelled_unpadded_in_thousandths() {
        let call = contract(OptionKind::Call, "2026-09-30T20:00:00Z", dec!(700));
        assert_eq!(symbol("spy", &call).unwrap(), "SPY260930C00700000");

        let put = contract(OptionKind::Put, "2026-09-25T00:00:00Z", dec!(327.5));
        assert_eq!(symbol("AAPL", &put).unwrap(), "AAPL260925P00327500");
    }

    /// Adjusted contracts carry strikes like 2.67, which OSI spells to the thousandth.
    #[test]
    fn a_fractional_strike_is_spelled_to_the_thousandth() {
        let call = contract(OptionKind::Call, "2026-10-16T20:00:00Z", dec!(2.67));
        assert_eq!(symbol("F", &call).unwrap(), "F261016C00002670");
    }

    #[test]
    fn a_strike_osi_cannot_carry_has_no_symbol() {
        for strike in [dec!(1.2345), dec!(0), dec!(-5), dec!(100000)] {
            let call = contract(OptionKind::Call, "2026-09-30T20:00:00Z", strike);
            assert_eq!(symbol("SPY", &call), None, "strike {strike}");
        }
    }

    #[test]
    fn a_root_longer_than_six_characters_has_no_symbol() {
        let call = contract(OptionKind::Call, "2026-09-30T20:00:00Z", dec!(700));
        assert_eq!(symbol("ABCDEFG", &call), None);
        assert_eq!(root("ABCDEFG260930C00700000"), None);
    }

    /// The date is the expiry's UTC date: the close and midnight UTC both name it, while an instant
    /// on the New York evening crosses into the next UTC day.
    #[test]
    fn the_expiry_date_is_read_in_utc() {
        for expiry in ["2026-09-30T00:00:00Z", "2026-09-30T21:00:00Z"] {
            let call = contract(OptionKind::Call, expiry, dec!(700));
            assert_eq!(symbol("SPY", &call).unwrap(), "SPY260930C00700000");
        }

        let late = contract(OptionKind::Call, "2026-10-01T03:59:00Z", dec!(700));
        assert_eq!(symbol("SPY", &late).unwrap(), "SPY261001C00700000");
    }

    #[test]
    fn a_root_is_read_back_from_a_symbol() {
        assert_eq!(root("SPY260930C00700000"), Some("SPY"));
        assert_eq!(root("F261016P00002670"), Some("F"));
        assert_eq!(root("BRK.B261016C00450000"), Some("BRK.B"));
    }

    #[test]
    fn a_symbol_that_is_not_osi_has_no_root() {
        for symbol in [
            "SPY",
            "EUR/USD",
            "260930C00700000",
            "SPY260930X00700000",
            "SPY26093AC00700000",
            "SPY260930C0070000",
            "SPY 260930C00700000",
            "SPY260931C00700000",
            "SPY260930C00000000",
            "SPY (not an option contract: spot)",
        ] {
            assert_eq!(root(symbol), None, "{symbol}");
        }
    }

    #[cfg(feature = "lse")]
    #[test]
    fn a_symbol_is_read_back_into_its_parts_exactly() {
        let put = parse("SPY261130P00505000").unwrap();
        assert_eq!(put.root(), "SPY");
        assert_eq!(put.expiration(), jiff::civil::date(2026, 11, 30));
        assert_eq!(put.kind(), OptionKind::Put);
        // Normalised, so it prints and serialises as `505` rather than `505.000`.
        assert_eq!(put.strike().to_string(), "505");

        let call = parse("F261016C00002670").unwrap();
        assert_eq!(call.kind(), OptionKind::Call);
        assert_eq!(call.strike().to_string(), "2.67");

        assert_eq!(parse("BRK.B261016C00450500").unwrap().root(), "BRK.B");
    }

    #[cfg(feature = "lse")]
    #[test]
    fn a_symbol_that_cannot_be_spelled_back_does_not_parse() {
        for symbol in [
            "SPY",
            "SPY260930X00700000",
            "SPY260930C0070000",
            "SPY260931C00700000",
            "SPY261330C00700000",
            "SPY260930C00000000",
        ] {
            assert_eq!(parse(symbol), None, "{symbol}");
        }
    }

    /// The round trip the option-contract subscriptions depend on: a contract read from a symbol
    /// spells that same symbol back.
    #[cfg(feature = "lse")]
    #[test]
    fn a_parsed_symbol_spells_itself_back() {
        for osi in [
            "SPY261130P00505000",
            "F261016C00002670",
            "BRK.B261016C00450500",
        ] {
            let parsed = parse(osi).unwrap();
            let contract = MarketDataOptionContract {
                kind: parsed.kind(),
                exercise: OptionExercise::American,
                expiry: Offset::UTC
                    .to_timestamp(parsed.expiration().at(20, 0, 0, 0))
                    .unwrap(),
                strike: parsed.strike(),
            };

            assert_eq!(symbol(parsed.root(), &contract).unwrap(), osi);
        }
    }

    #[test]
    fn a_spelled_symbol_reads_back_to_its_root() {
        let call = contract(OptionKind::Call, "2026-09-30T20:00:00Z", dec!(700));
        let spelled = symbol("qqq", &call).unwrap();
        assert_eq!(root(&spelled), Some("QQQ"));
    }
}
