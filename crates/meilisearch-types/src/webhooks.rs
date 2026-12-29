use std::{collections::BTreeMap, str::FromStr};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Webhook {
    pub url: String,
    #[serde(default)]
    pub headers: BTreeMap<InsensitiveString, String>,
}

impl Webhook {
    pub fn redact_authorization_header(&mut self) {
        let authorization = InsensitiveString::new("authorization".to_owned());
        if let Some(value) = self.headers.get_mut(&authorization) {
            if value.starts_with("Bearer ") {
                crate::settings::hide_secret(value, "Bearer ".len());
            } else {
                crate::settings::hide_secret(value, 0);
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct LowercaseString(String);

impl LowercaseString {
    fn new(s: &str) -> Self {
        Self(s.to_ascii_lowercase())
    }
}

#[derive(Debug, Clone)]
pub struct InsensitiveString {
    original: String,
    lowercased: LowercaseString,
}

impl serde::Serialize for InsensitiveString {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.original)
    }
}

impl<'de> serde::Deserialize<'de> for InsensitiveString {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct InsensitiveVisitor;
        impl<'de> serde::de::Visitor<'de> for InsensitiveVisitor {
            type Value = InsensitiveString;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                write!(formatter, "a string")
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(InsensitiveString::new(v))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(InsensitiveString::new(v.to_owned()))
            }
        }

        deserializer.deserialize_string(InsensitiveVisitor)
    }
}

impl FromStr for InsensitiveString {
    type Err = !;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(InsensitiveString::new(s.to_owned()))
    }
}

impl InsensitiveString {
    pub fn new(original: String) -> Self {
        let lowercased = LowercaseString::new(&original);
        Self { original, lowercased }
    }
    pub fn as_str(&self) -> &str {
        &self.original
    }
}

impl PartialEq for InsensitiveString {
    fn eq(&self, other: &Self) -> bool {
        self.lowercased == other.lowercased
    }
}
impl Eq for InsensitiveString {}

impl PartialOrd for InsensitiveString {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for InsensitiveString {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.lowercased.cmp(&other.lowercased)
    }
}

#[derive(Debug, Serialize, Default, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WebhooksView {
    #[serde(default)]
    pub webhooks: BTreeMap<Uuid, Webhook>,
}

// Same as the WebhooksView instead it should never contains the CLI webhooks.
// It's the right structure to use in the dump
#[derive(Debug, Deserialize, Serialize, Default, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WebhooksDumpView {
    #[serde(default)]
    pub webhooks: BTreeMap<Uuid, Webhook>,
}
