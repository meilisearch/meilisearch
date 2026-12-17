use serde::Serialize;
use serde_json::{json, Value as Json};
use valuable::{Listable, Mappable, Valuable, Value, Visit};

pub struct NestedLog {
    value: Json,
    skip_field: Option<&'static str>,
}

impl NestedLog {
    pub fn new<T: Serialize>(value: &T, skip_field: Option<&'static str>) -> Self {
        Self { value: json!(value), skip_field }
    }

    pub fn into_log(&self) -> valuable::Value<'_> {
        self.as_value()
    }
}

impl Valuable for NestedLog {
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
                    visit.visit_value(NestedLog::new(item, self.skip_field).as_value());
                }
            }
            Json::Object(map) => {
                for (key, value) in map {
                    if self.skip_field != Some(key.as_str()) {
                        visit.visit_entry(
                            Value::String(key),
                            NestedLog::new(value, self.skip_field).as_value(),
                        );
                    }
                }
            }
            _ => visit.visit_value(self.as_value()),
        }
    }
}

impl Listable for NestedLog {
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.value {
            Json::Array(items) => (items.len(), Some(items.len())),
            _ => (0, Some(0)),
        }
    }
}

impl Mappable for NestedLog {
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.value {
            Json::Object(map) => (map.len(), Some(map.len())),
            _ => (0, Some(0)),
        }
    }
}

#[macro_export]
macro_rules! nested_log {
    ($value:expr, $skip_field:expr) => {
        $crate::routes::NestedLog::new($value, Some($skip_field)).into_log()
    };
    ($value:expr) => {
        $crate::routes::NestedLog::new($value, None).into_log()
    };
}
