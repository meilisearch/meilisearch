use bumpalo::Bump;
use serde::de::Error;
use time::OffsetDateTime;

use crate::Result;

/// A `&str` guaranteed to start with a prefixed character.
#[derive(Clone, Copy, PartialOrd, Ord, PartialEq, Eq, Hash, serde::Serialize)]
pub struct PrefixedId<'a, const PREFIX: char>(&'a str);

impl<'a, const PREFIX: char> PrefixedId<'a, PREFIX> {
    /// prefix of this prefixed id.
    pub const PREFIX: char = PREFIX;

    /// Validates that `prefixed_id` starts with the prefix, and if so returns a new `PrefixedId`.
    ///
    /// Otherwise returns `None`.
    pub fn from_prefixed(prefixed_id: &'a str) -> Result<Self, serde_json::Error> {
        if prefixed_id.starts_with(PREFIX) {
            Ok(Self(prefixed_id))
        } else {
            Err(serde_json::Error::invalid_value(
                serde::de::Unexpected::Str(prefixed_id),
                &format!("expected a string prefixed with {PREFIX}").as_str(),
            ))
        }
    }

    /// Preprend the prefix to `id` and then returns a new `PrefixedId`.
    pub fn new_in(id: &str, bump: &'a Bump) -> Self {
        Self(bumpalo::format!(in bump, "{}{id}", PREFIX).into_bump_str())
    }

    /// Modify a `String` in place to preprend the prefix.
    ///
    /// Calling `from_prefixed` on a borrow of the modified string is guaranteed to succeed.
    pub fn append_prefix(id: &mut String) {
        id.insert(0, PREFIX);
    }

    /// The prefixed id as an str.
    pub fn to_prefixed_str(self) -> &'a str {
        let Self(s) = self;
        s
    }

    /// The str with the prefixed part removed.
    pub fn unprefixed_str(self) -> &'a str {
        let Self(s) = self;
        &s[PREFIX.len_utf8()..]
    }
}

/// Helper struct that makes it sure that an OffsetDateTime is de/serialized according to RFC3339
#[derive(serde::Serialize)]
pub(super) struct Rfc3339OffsetDateTime(
    #[serde(with = "time::serde::rfc3339")] pub(super) OffsetDateTime,
);
