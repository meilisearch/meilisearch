use bumpalo::Bump;
use bumparaw_collections::de::RawValueExt as _;
use serde_json::value::RawValue;
use serde_json::Deserializer;

use crate::{InternalError, Result};

use super::{ProfileUid, VerbUid};

/// Deserialize the `EventView` from a payload containing them.
///
/// Errors if one of the events containing in the payload cannot be deserialized.
pub fn iter_event_payload<'a>(
    payload: &'a [u8],
    bump: &'a Bump,
) -> impl Iterator<Item = Result<EventView<'a>>> {
    use fields::*;
    Deserializer::from_slice(payload).into_iter::<&RawValue>().filter_map(|v| {
        let (mut subject, mut verb, mut objects) = (None, None, None);

        match (|v| -> Result<_, serde_json::Error> {
            let v: &RawValue = v?;
            v.visit_as_map(bump, |k, v| match k.to_de() {
                EVENTLOG_KEY_SUBJECT => subject = Some(v),
                EVENTLOG_KEY_VERB => verb = Some(v),
                EVENTLOG_KEY_OBJECTS => objects = Some(v),
                _ => {}
            })
        })(v)
        {
            Ok(v) => v,
            Err(err) => {
                return Some(Err(InternalError::SerdeJson(err).into()));
            }
        }

        let subject = subject?;
        let verb = verb?;
        let objects = objects?;

        Some(Ok(EventView { subject, verb, objects }))
    })
}

/// A view of a log entry deserialized from a payload
pub struct EventView<'a> {
    subject: &'a RawValue,
    verb: &'a RawValue,
    objects: &'a RawValue,
}

impl<'de> EventView<'de> {
    /// Subject of a log entry, usually the userid
    pub fn subject<'a: 'de>(&self, bump: &'a Bump) -> Result<ProfileUid<'de>, serde_json::Error> {
        ProfileUid::from_prefixed(self.subject.as_str(bump)?.to_de())
    }

    /// Verb of a log entry
    pub fn verb<'a: 'de>(&self, bump: &'a Bump) -> Result<VerbUid<'de>, serde_json::Error> {
        VerbUid::from_prefixed(self.verb.as_str(bump)?.to_de())
    }

    /// Visit each object of a log entry as a pair of representing a facet name and a facet value.
    pub fn try_visit_objects<'a: 'de>(
        &self,
        bump: &'a Bump,
        mut f: impl FnMut(&'de str, &'de RawValue) -> Result<(), serde_json::Error>,
    ) -> Result<(), serde_json::Error> {
        let (mut name, mut value) = (None, None);
        self.objects.try_visit_as_array(|object| {
            object.try_visit_as_map(bump, |k, v| {
                match k.to_de() {
                    fields::EVENTLOG_KEY_OBJECTS_NAME => name = Some(v),
                    fields::EVENTLOG_KEY_OBJECTS_VALUE => value = Some(v),
                    _ => {}
                }
                if let Some((k, v)) = name.zip(value) {
                    name = None;
                    value = None;
                    let k = k.as_str(bump)?.to_de();

                    f(k, v)?;
                }
                Ok(())
            })
        })
    }
}

mod fields {
    /// Name of the subject field in an event log
    pub const EVENTLOG_KEY_SUBJECT: &str = "s";
    /// Name of the verb field in an event log
    pub const EVENTLOG_KEY_VERB: &str = "v";
    /// Name of the objects field in an event log
    pub const EVENTLOG_KEY_OBJECTS: &str = "o";
    /// Name of the objects.name field in an event log
    pub const EVENTLOG_KEY_OBJECTS_NAME: &str = "n";
    /// Name of the objects.value field in an event log
    pub const EVENTLOG_KEY_OBJECTS_VALUE: &str = "v";
}
