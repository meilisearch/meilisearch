use serde::Serialize;
use serde_json::{json, Value as Json};
use valuable::{Listable, Mappable, Valuable, Value, Visit};

pub struct NestedLog<'a> {
    value: Json,
    redact: &'a [&'static str],
    count: Option<&'static str>,
}

impl<'a> NestedLog<'a> {
    pub fn new<T: Serialize>(
        value: &T,
        count: Option<&'static str>,
        redact: &'a [&'static str],
    ) -> Self {
        Self { value: json!(value), count, redact }
    }

    pub fn into_log(&self) -> valuable::Value<'_> {
        self.as_value()
    }

    fn with_value(&self, value: Json) -> Self {
        let Self { value: _, redact, count } = self;

        Self { value, redact, count: *count }
    }
}

impl<'a> Valuable for NestedLog<'a> {
    fn as_value(&self) -> Value<'_> {
        match &self.value {
            Json::Null => Value::Unit,
            Json::Bool(value) => Value::Bool(*value),
            Json::Number(number) => {
                if let Some(value) = number.as_i64() {
                    Value::I64(value)
                } else if let Some(value) = number.as_u64() {
                    Value::U64(value)
                } else if let Some(value) = number.as_f64() {
                    Value::F64(value)
                } else {
                    Value::Unit
                }
            }
            Json::String(value) => Value::String(value),
            Json::Array(_) => Value::Listable(self),
            Json::Object(_) => Value::Mappable(self),
        }
    }

    fn visit(&self, visit: &mut dyn Visit) {
        match &self.value {
            Json::Array(items) => {
                for item in items {
                    visit.visit_value(self.with_value(item.clone()).as_value());
                }
            }
            Json::Object(map) => {
                for (key, value) in map {
                    if self.count == Some(key.as_str()) {
                        if let Some(len) =
                            value.as_array().map(|a| a.len()).or(value.as_object().map(|o| o.len()))
                        {
                            visit.visit_entry(
                                Value::String(key),
                                self.with_value(json!(len)).as_value(),
                            );
                        }
                    } else if self.redact.contains(&key.as_str()) {
                        let redacted = value.as_str().map(|redact| {
                            let mut to_redact = redact.to_string();
                            meilisearch_types::settings::hide_secret(&mut to_redact, 0);
                            to_redact
                        });
                        visit.visit_entry(
                            Value::String(key),
                            self.with_value(json!(redacted)).as_value(),
                        );
                    } else {
                        visit.visit_entry(
                            Value::String(key),
                            self.with_value(value.clone()).as_value(),
                        );
                    }
                }
            }
            _ => visit.visit_value(self.as_value()),
        }
    }
}

impl<'a> Listable for NestedLog<'a> {
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.value {
            Json::Array(items) => (items.len(), Some(items.len())),
            _ => (0, Some(0)),
        }
    }
}

impl<'a> Mappable for NestedLog<'a> {
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.value {
            Json::Object(map) => (map.len(), Some(map.len())),
            _ => (0, Some(0)),
        }
    }
}

#[macro_export]
macro_rules! nested_log {
    ($value:expr, $(redact:$redact_field:expr),+) => {
        $crate::routes::NestedLog::new($value, None, &[$($redact_field),+]).into_log()
    };
    ($value:expr, count:$count_field:expr) => {
        $crate::routes::NestedLog::new($value, Some($count_field), &[]).into_log()
    };
    ($value:expr) => {
        $crate::routes::NestedLog::new($value, None, &[]).into_log()
    };
}
