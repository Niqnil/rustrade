use derive_more::Display;
use serde::Serialize;
use smol_str::{SmolStr, StrExt};
use std::borrow::Borrow;

/// `name` in lowercase, as [`StrExt::to_lowercase_smolstr`] gives it, without a copy when `name`
/// is ASCII with no uppercase letter.
///
/// An ASCII name with no uppercase letter is already lowercase, so it is returned as is. Any other
/// name is lowercased in full: the fast path cannot be widened to "no uppercase character",
/// because titlecase letters (U+01C5 and others) are neither upper- nor lowercase and still change
/// under lowercasing. Shared by the internal asset and instrument name constructors, whose names
/// (`binance_spot-btc_usdt`, an OCC option symbol) are almost always lowercase ASCII already.
pub(crate) fn to_lowercase_name(name: SmolStr) -> SmolStr {
    if name.is_ascii() && !name.bytes().any(|byte| byte.is_ascii_uppercase()) {
        name
    } else {
        name.to_lowercase_smolstr()
    }
}

/// Lowercase `SmolStr` representation for an [`Asset`](super::Asset) - not unique across
/// exchanges.
///
/// This may or may not be different from an execution's representation.
///
/// For example, some exchanges may refer to "btc" as "xbt".
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Display)]
pub struct AssetNameInternal(SmolStr);

impl AssetNameInternal {
    /// Construct a new lowercase [`Self`] from the provided `Into<SmolStr>`.
    pub fn new<S>(name: S) -> Self
    where
        S: Into<SmolStr>,
    {
        Self(to_lowercase_name(name.into()))
    }

    /// Return the internal asset `SmolStr` name of [`Self`].
    pub fn name(&self) -> &SmolStr {
        &self.0
    }
}

impl From<&str> for AssetNameInternal {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<SmolStr> for AssetNameInternal {
    fn from(value: SmolStr) -> Self {
        Self::new(value)
    }
}

impl From<String> for AssetNameInternal {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl Borrow<str> for AssetNameInternal {
    fn borrow(&self) -> &str {
        self.0.borrow()
    }
}

impl AsRef<str> for AssetNameInternal {
    fn as_ref(&self) -> &str {
        self.0.as_ref()
    }
}

impl<'de> serde::de::Deserialize<'de> for AssetNameInternal {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::de::Deserializer<'de>,
    {
        let name = std::borrow::Cow::<'de, str>::deserialize(deserializer)?;
        Ok(AssetNameInternal::new(name))
    }
}

/// Exchange `SmolStr` representation for an [`Asset`](super::Asset) - not unique across exchanges.
///
/// For example: `AssetNameExchange("XBT")`, which is distinct from the internal representation
/// of the asset, such as `AssetIndex(1)` or `AssetNameInternal("btc")`.
#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Display)]
pub struct AssetNameExchange(SmolStr);

impl AssetNameExchange {
    /// Construct a new [`Self`] from the provided `Into<SmolStr>`.
    pub fn new<S>(name: S) -> Self
    where
        S: Into<SmolStr>,
    {
        Self(name.into())
    }

    /// Return the execution asset `SmolStr` name of [`Self`].
    pub fn name(&self) -> &SmolStr {
        &self.0
    }
}

impl From<&str> for AssetNameExchange {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<SmolStr> for AssetNameExchange {
    fn from(value: SmolStr) -> Self {
        Self::new(value)
    }
}

impl From<String> for AssetNameExchange {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl Borrow<str> for AssetNameExchange {
    fn borrow(&self) -> &str {
        self.0.borrow()
    }
}

impl AsRef<str> for AssetNameExchange {
    fn as_ref(&self) -> &str {
        self.0.as_ref()
    }
}

impl<'de> serde::de::Deserialize<'de> for AssetNameExchange {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::de::Deserializer<'de>,
    {
        let name = std::borrow::Cow::<'de, str>::deserialize(deserializer)?;
        Ok(AssetNameExchange::new(name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The fast path must never change the result: for every char, the name is what a full
    // lowercase gives.
    #[test]
    fn to_lowercase_name_matches_a_full_lowercase_for_every_char() {
        for c in (0..=u32::from(char::MAX)).filter_map(char::from_u32) {
            let name = SmolStr::from(c.to_string());
            assert_eq!(
                to_lowercase_name(name.clone()),
                name.to_lowercase_smolstr(),
                "U+{:04X}",
                u32::from(c)
            );
        }
    }

    // Titlecase letters are neither upper- nor lowercase but change under lowercasing, so a
    // name holding one beside lowercase ASCII still takes the full path.
    #[test]
    fn to_lowercase_name_lowercases_a_titlecase_letter() {
        for name in ["\u{01C5}", "btc_\u{01C5}", "\u{1F88}-usdt"] {
            let name = SmolStr::new(name);
            assert_eq!(to_lowercase_name(name.clone()), name.to_lowercase_smolstr());
            assert_ne!(to_lowercase_name(name.clone()), name);
        }
    }

    #[test]
    fn to_lowercase_name_lowercases_uppercase_ascii() {
        assert_eq!(to_lowercase_name(SmolStr::new("BTC")), "btc");
        assert_eq!(
            to_lowercase_name(SmolStr::new("ALPACA_BROKER-SPY261218C00580000")),
            "alpaca_broker-spy261218c00580000"
        );
    }

    // A lowercase ASCII name longer than `SmolStr`'s inline capacity is returned as is: the
    // result shares the input's heap buffer, so no copy was made.
    #[test]
    fn to_lowercase_name_does_not_copy_a_lowercase_ascii_name() {
        let name = SmolStr::new("alpaca_broker-spy261218c00580000");
        assert!(name.is_heap_allocated());
        let lowered = to_lowercase_name(name.clone());
        assert_eq!(lowered, name);
        assert_eq!(lowered.as_ptr(), name.as_ptr());
    }

    #[test]
    fn asset_name_internal_new_lowercases() {
        assert_eq!(AssetNameInternal::new("USDT").name(), "usdt");
        assert_eq!(AssetNameInternal::new("usdt").name(), "usdt");
    }
}
