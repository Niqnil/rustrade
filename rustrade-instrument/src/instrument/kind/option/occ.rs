//! OCC option symbols (the Options Symbology Initiative), as US equity option venues and data
//! providers spell a contract: `SPY261218C00600000`.

use super::OptionKind;
use jiff::civil::Date;
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use smol_str::{SmolStr, StrExt, format_smolstr};
use std::{
    fmt::{Display, Formatter},
    str::FromStr,
};

/// The most characters a root may have, and the width the padded form pads it to.
const ROOT_WIDTH: usize = 6;

/// Characters after the root: `YYMMDD`, `C` or `P`, and an eight-digit strike.
const SUFFIX_LEN: usize = 15;

/// The largest strike, in thousandths, that the eight-digit field can carry.
const MAX_STRIKE_THOUSANDTHS: u32 = 99_999_999;

/// An option contract's OCC symbol: its root, expiration date, kind and strike.
///
/// The symbol is the root, then the expiration as `YYMMDD`, then `C` or `P`, then the strike in
/// thousandths over eight digits. The root is the option's own symbol, usually the underlying's
/// ticker; an adjusted contract has its own (`SPY1`).
///
/// It has two spellings, both read by [`parse`](Self::parse):
/// - **unpadded**, as [`Display`] writes it: `SPY261218C00600000`. Alpaca and the market data
///   providers spell contracts this way;
/// - **padded**, as [`padded`](Self::padded) writes it: the root padded with spaces to six
///   characters, 21 in all, `SPY   261218C00600000`. The OCC's own form, and IBKR's
///   `localSymbol`.
///
/// The expiration is a calendar date, the date the symbol names. A caller holding an expiry
/// instant (such as [`OptionContract::expiry`](super::OptionContract::expiry)) converts it in the
/// time zone it means first; for a US listed option that is New York.
///
/// Serialises as the unpadded string, and deserialises from either spelling.
///
/// Ordered by root, then expiration, then kind (calls before puts), then strike.
///
/// ```
/// use jiff::civil::date;
/// use rust_decimal_macros::dec;
/// use rustrade_instrument::instrument::kind::option::{OptionKind, occ::OccSymbol};
///
/// let symbol = OccSymbol::new("SPY", date(2026, 12, 18), OptionKind::Call, dec!(600)).unwrap();
/// assert_eq!(symbol.to_string(), "SPY261218C00600000");
/// assert_eq!(symbol.padded(), "SPY   261218C00600000");
/// assert_eq!(OccSymbol::parse("SPY   261218C00600000").unwrap(), symbol);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OccSymbol {
    root: SmolStr,
    expiration: Date,
    kind: OptionKind,
    /// The strike in thousandths, as the symbol spells it: 1 to 99,999,999.
    strike_thousandths: u32,
}

impl OccSymbol {
    /// The symbol of a contract on `root`, expiring on `expiration`.
    ///
    /// The root is upper-cased, as the symbol is always spelled.
    ///
    /// # Errors
    /// - [`OccSymbolError::Root`] if `root` is empty, longer than six characters, or holds a
    ///   character that is not printable ASCII, whitespace included;
    /// - [`OccSymbolError::Expiration`] if `expiration` is outside 2000–2099, the century the
    ///   two-digit year names;
    /// - [`OccSymbolError::Strike`] if `strike` is not positive, has more than three decimal
    ///   places, or is 100,000 or more.
    pub fn new(
        root: &str,
        expiration: Date,
        kind: OptionKind,
        strike: Decimal,
    ) -> Result<Self, OccSymbolError> {
        let root = root.to_ascii_uppercase_smolstr();
        check_root(&root)?;
        if !(2000..=2099).contains(&expiration.year()) {
            return Err(OccSymbolError::Expiration);
        }
        let strike_thousandths = to_thousandths(strike)?;
        Ok(Self {
            root,
            expiration,
            kind,
            strike_thousandths,
        })
    }

    /// Read an OCC symbol in either spelling, unpadded or padded.
    ///
    /// The root is taken as written, so it must already be upper-case; read back unpadded, the
    /// symbol is the one given. The two-digit year is read as 20YY.
    ///
    /// # Errors
    /// - [`OccSymbolError::Format`] if `symbol` is not a root followed by `YYMMDD`, `C` or `P`,
    ///   and eight digits;
    /// - [`OccSymbolError::Root`] if the root is longer than six characters, or holds a lower-case
    ///   letter or a character that is not printable ASCII, whitespace included;
    /// - [`OccSymbolError::Expiration`] if `YYMMDD` names no calendar date;
    /// - [`OccSymbolError::Strike`] if the strike is zero.
    pub fn parse(symbol: &str) -> Result<Self, OccSymbolError> {
        let split = symbol
            .len()
            .checked_sub(SUFFIX_LEN)
            .filter(|split| *split > 0)
            .ok_or(OccSymbolError::Format)?;
        let (Some(root), Some(suffix)) = (symbol.get(..split), symbol.get(split..)) else {
            return Err(OccSymbolError::Format);
        };
        let suffix = suffix.as_bytes();
        let kind = match suffix[6] {
            b'C' => OptionKind::Call,
            b'P' => OptionKind::Put,
            _ => return Err(OccSymbolError::Format),
        };
        if !suffix[..6]
            .iter()
            .chain(&suffix[7..])
            .all(u8::is_ascii_digit)
        {
            return Err(OccSymbolError::Format);
        }

        // The padded spelling: the root and its spaces fill exactly six characters.
        let root = if split == ROOT_WIDTH && root.ends_with(' ') {
            root.trim_end_matches(' ')
        } else {
            root
        };
        if root.bytes().any(|byte| byte.is_ascii_lowercase()) {
            return Err(OccSymbolError::Root);
        }
        check_root(root)?;

        // Every byte below is an ASCII digit, checked above.
        let number = |digits: &[u8]| {
            digits
                .iter()
                .fold(0_u32, |value, digit| value * 10 + u32::from(digit - b'0'))
        };
        let field = |range: std::ops::Range<usize>| {
            i8::try_from(number(&suffix[range])).map_err(|_| OccSymbolError::Expiration)
        };
        let expiration = Date::new(2000 + i16::from(field(0..2)?), field(2..4)?, field(4..6)?)
            .map_err(|_| OccSymbolError::Expiration)?;
        let strike_thousandths = number(&suffix[7..]);
        if strike_thousandths == 0 {
            return Err(OccSymbolError::Strike);
        }

        Ok(Self {
            root: SmolStr::new(root),
            expiration,
            kind,
            strike_thousandths,
        })
    }

    /// The root: the option's own symbol, usually the underlying's ticker.
    #[must_use]
    pub fn root(&self) -> &str {
        &self.root
    }

    /// The expiration date the symbol names.
    #[must_use]
    pub fn expiration(&self) -> Date {
        self.expiration
    }

    /// Call or put.
    #[must_use]
    pub fn kind(&self) -> OptionKind {
        self.kind
    }

    /// The strike, normalised (`600`, not `600.000`).
    #[must_use]
    pub fn strike(&self) -> Decimal {
        Decimal::new(i64::from(self.strike_thousandths), 3).normalize()
    }

    /// The padded spelling, 21 characters: the root padded with spaces to six, as the OCC and
    /// IBKR's `localSymbol` spell it.
    #[must_use]
    pub fn padded(&self) -> SmolStr {
        format_smolstr!("{:<ROOT_WIDTH$}{}", self.root, Suffix(self))
    }
}

/// Refuse a root that is empty, too long, or holds a character that is not printable ASCII.
fn check_root(root: &str) -> Result<(), OccSymbolError> {
    let valid = !root.is_empty()
        && root.len() <= ROOT_WIDTH
        && root.bytes().all(|byte| byte.is_ascii_graphic());
    if valid {
        Ok(())
    } else {
        Err(OccSymbolError::Root)
    }
}

/// The strike as the symbol's count of thousandths, or why it has none.
fn to_thousandths(strike: Decimal) -> Result<u32, OccSymbolError> {
    strike
        .checked_mul(Decimal::ONE_THOUSAND)
        // A negative strike fails at `to_u32`.
        .filter(|thousandths| thousandths.fract().is_zero())
        .and_then(|thousandths| thousandths.to_u32())
        .filter(|thousandths| (1..=MAX_STRIKE_THOUSANDTHS).contains(thousandths))
        .ok_or(OccSymbolError::Strike)
}

/// Everything after the root: `YYMMDD`, `C` or `P`, and the strike's eight digits.
struct Suffix<'a>(&'a OccSymbol);

impl Display for Suffix<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let symbol = self.0;
        let kind = match symbol.kind {
            OptionKind::Call => 'C',
            OptionKind::Put => 'P',
        };
        write!(
            f,
            "{:02}{:02}{:02}{kind}{:08}",
            symbol.expiration.year() % 100,
            symbol.expiration.month(),
            symbol.expiration.day(),
            symbol.strike_thousandths,
        )
    }
}

impl Display for OccSymbol {
    /// The unpadded spelling: `SPY261218C00600000`.
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}{}", self.root, Suffix(self))
    }
}

impl FromStr for OccSymbol {
    type Err = OccSymbolError;

    /// As [`OccSymbol::parse`].
    fn from_str(symbol: &str) -> Result<Self, Self::Err> {
        Self::parse(symbol)
    }
}

impl Serialize for OccSymbol {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for OccSymbol {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let symbol = String::deserialize(deserializer)?;
        Self::parse(&symbol).map_err(serde::de::Error::custom)
    }
}

/// Why a contract has no OCC symbol, or a string is not one.
///
/// Each variant names the part at fault; the causes behind each, listed on it, may grow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, thiserror::Error)]
#[non_exhaustive]
pub enum OccSymbolError {
    /// Not a root followed by `YYMMDD`, `C` or `P`, and eight digits.
    #[error("not an OCC option symbol: a root, then YYMMDD, C or P, and eight digits")]
    Format,
    /// The root is empty, longer than six characters, or holds a character that is not printable
    /// ASCII; or, read from a symbol, holds a lower-case letter or is padded wrongly.
    #[error("the OCC root must be one to six printable ASCII characters, upper-case, no spaces")]
    Root,
    /// The expiration is outside 2000–2099, or the symbol's `YYMMDD` names no date.
    #[error("the OCC expiration must be a calendar date in 2000-2099")]
    Expiration,
    /// The strike is not positive, is finer than a thousandth, or is 100,000 or more.
    #[error("the OCC strike must be positive, in whole thousandths, and below 100,000")]
    Strike,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use jiff::civil::date;
    use rust_decimal_macros::dec;

    fn spy(strike: Decimal) -> Result<OccSymbol, OccSymbolError> {
        OccSymbol::new("SPY", date(2026, 12, 18), OptionKind::Call, strike)
    }

    #[test]
    fn a_contract_is_spelled_unpadded_and_padded() {
        let symbol = OccSymbol::new("qs", date(2024, 3, 1), OptionKind::Put, dec!(6.5)).unwrap();

        assert_eq!(symbol.to_string(), "QS240301P00006500");
        assert_eq!(symbol.padded(), "QS    240301P00006500");
        assert_eq!(symbol.padded().len(), 21);
        let six = OccSymbol::new("ABCDEF", date(2030, 1, 2), OptionKind::Call, dec!(1)).unwrap();
        assert_eq!(six.padded(), "ABCDEF300102C00001000");
    }

    #[test]
    fn a_strike_is_spelled_in_thousandths_and_refused_where_it_cannot_be() {
        assert_eq!(spy(dec!(0.001)).unwrap().to_string(), "SPY261218C00000001");
        assert_eq!(
            spy(dec!(99999.999)).unwrap().to_string(),
            "SPY261218C99999999"
        );
        assert_eq!(spy(dec!(600.000)).unwrap().strike().to_string(), "600");
        // One contract whatever the strike's scale: equal, and hashed alike.
        let scales: std::collections::HashSet<_> = [dec!(600), dec!(600.0), dec!(600.000)]
            .into_iter()
            .map(|strike| spy(strike).unwrap())
            .collect();
        assert_eq!(scales.len(), 1);
        for no_symbol in [dec!(0), dec!(-1), dec!(0.0005), dec!(100000), Decimal::MAX] {
            assert_eq!(spy(no_symbol), Err(OccSymbolError::Strike), "{no_symbol}");
        }
    }

    #[test]
    fn a_root_or_an_expiration_the_symbol_cannot_carry_is_refused() {
        let with_root =
            |root: &str| OccSymbol::new(root, date(2026, 12, 18), OptionKind::Call, dec!(1));
        for bad in ["", "ABCDEFG", "S Y", "SPÝ", "SP\t"] {
            assert_eq!(with_root(bad), Err(OccSymbolError::Root), "{bad:?}");
        }
        assert_eq!(with_root("BRK.B").unwrap().root(), "BRK.B");
        assert_eq!(with_root("SPY1").unwrap().root(), "SPY1");

        let on = |day: Date| OccSymbol::new("SPY", day, OptionKind::Call, dec!(1));
        assert!(on(date(2000, 1, 1)).is_ok());
        assert!(on(date(2099, 12, 31)).is_ok());
        assert_eq!(on(date(1999, 12, 31)), Err(OccSymbolError::Expiration));
        assert_eq!(on(date(2100, 1, 1)), Err(OccSymbolError::Expiration));
    }

    #[test]
    fn both_spellings_parse_to_the_same_contract() {
        let unpadded = OccSymbol::parse("AAPL240119P00150000").unwrap();

        assert_eq!(unpadded.root(), "AAPL");
        assert_eq!(unpadded.expiration(), date(2024, 1, 19));
        assert_eq!(unpadded.kind(), OptionKind::Put);
        assert_eq!(unpadded.strike(), dec!(150));
        // Normalised: `150`, not the `150.000` its thousandths would give.
        assert_eq!(unpadded.strike().to_string(), "150");
        assert_eq!(OccSymbol::parse("AAPL  240119P00150000").unwrap(), unpadded);
        assert_eq!("AAPL240119P00150000".parse(), Ok(unpadded));
    }

    #[test]
    fn every_root_length_reads_back_from_both_spellings() {
        for root in ["A", "AB", "ABC", "ABCD", "ABCDE", "ABCDEF"] {
            let symbol =
                OccSymbol::new(root, date(2026, 12, 18), OptionKind::Put, dec!(12.5)).unwrap();

            assert_eq!(symbol.padded().len(), 21, "{root}");
            assert_eq!(
                OccSymbol::parse(&symbol.padded()).unwrap(),
                symbol,
                "{root}"
            );
            assert_eq!(
                OccSymbol::parse(&symbol.to_string()).unwrap(),
                symbol,
                "{root}"
            );
        }
    }

    #[test]
    fn an_unpadded_symbol_reads_back_to_itself() {
        for symbol in [
            "SPY261218C00600000",
            "QS240301C00006500",
            "SPY1261218P00000001",
            "BRK.B991231C99999999",
            "ABCDEF000101P00012345",
        ] {
            assert_eq!(OccSymbol::parse(symbol).unwrap().to_string(), symbol);
        }
    }

    #[test]
    fn a_string_that_is_not_an_occ_symbol_is_refused_with_its_reason() {
        for (symbol, error) in [
            ("", OccSymbolError::Format),
            ("SPY", OccSymbolError::Format),
            ("261218C00600000", OccSymbolError::Format),
            ("SPY261218X00600000", OccSymbolError::Format),
            ("SPY261218c00600000", OccSymbolError::Format),
            ("SPY2612l8C00600000", OccSymbolError::Format),
            ("SPY261218C0060000O", OccSymbolError::Format),
            ("SPY261218C006000000", OccSymbolError::Format),
            ("SPY🦀61218C00600000", OccSymbolError::Format),
            ("spy261218C00600000", OccSymbolError::Root),
            ("ABCDEFG261218C00600000", OccSymbolError::Root),
            (" SPY  261218C00600000", OccSymbolError::Root),
            ("SPY 261218C00600000", OccSymbolError::Root),
            ("SPY    261218C00600000", OccSymbolError::Root),
            ("SPY261318C00600000", OccSymbolError::Expiration),
            ("SPY260230C00600000", OccSymbolError::Expiration),
            ("SPY261200C00600000", OccSymbolError::Expiration),
            ("SPY261218C00000000", OccSymbolError::Strike),
        ] {
            assert_eq!(OccSymbol::parse(symbol), Err(error), "{symbol:?}");
        }
    }

    #[test]
    fn it_serialises_unpadded_and_deserialises_either_spelling() {
        let symbol = spy(dec!(600)).unwrap();

        let json = serde_json::to_string(&symbol).unwrap();

        assert_eq!(json, r#""SPY261218C00600000""#);
        assert_eq!(serde_json::from_str::<OccSymbol>(&json).unwrap(), symbol);
        assert_eq!(
            serde_json::from_str::<OccSymbol>(r#""SPY   261218C00600000""#).unwrap(),
            symbol
        );
        assert!(serde_json::from_str::<OccSymbol>(r#""SPY""#).is_err());
        assert!(serde_json::from_str::<OccSymbol>(r#""spy261218C00600000""#).is_err());
    }
}
