use serde::Serialize;
use serde_json::{json, Value as Json};
use valuable::{Listable, Mappable, Valuable, Value, Visit};

#[repr(transparent)]
pub struct JsonLog(Json);

impl JsonLog {
    pub fn from_ref<T: Serialize>(value: &T) -> Self {
        Self(json!(value))
    }

    pub fn into_log(&self) -> valuable::Value<'_> {
        self.as_value()
    }
}

impl Valuable for JsonLog {
    fn as_value(&self) -> Value<'_> {
        match &self.0 {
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
        match &self.0 {
            Json::Array(items) => {
                for item in items {
                    visit.visit_value(JsonLog::from_ref(item).as_value());
                }
            }
            Json::Object(map) => {
                for (key, value) in map {
                    visit.visit_entry(Value::String(key), JsonLog::from_ref(value).as_value());
                }
            }
            _ => visit.visit_value(self.as_value()),
        }
    }
}

impl Listable for JsonLog {
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            Json::Array(items) => (items.len(), Some(items.len())),
            _ => (0, Some(0)),
        }
    }
}

impl Mappable for JsonLog {
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            Json::Object(map) => (map.len(), Some(map.len())),
            _ => (0, Some(0)),
        }
    }
}

#[macro_export]
macro_rules! json_log {
    ($value:expr) => {
        $crate::routes::JsonLog::from_ref($value).into_log()
    };
}
