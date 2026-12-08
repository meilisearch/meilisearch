//! Defines types related to the events route
//!
//! The events route was first implemented in the Cloud Analytics. Due to this peculiar design process,
//! the naming of parameters is not consistent with the engine's API.
//!
//! As analytics and personalization will likely share the same endpoint, this API keeps the untypical naming
//! for backward-compatibility purposes.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use crate::{deserr::DeserrJsonError, index_uid::IndexUid};
use arc_swap::ArcSwap;
use deserr::Deserr;
use milli::personalization::{ProfileUid, VerbUid};
use time::OffsetDateTime;
use uuid::Uuid;

/// An event that can be used to build a profile
#[derive(Clone)]
pub struct ProfileEvent {
    /// Action this event is about
    verb: String,
    /// Actor performing this action
    subject: String,
    /// Index containing the document acting as the object of this action
    pub index_uid: IndexUid,
    /// Document id of the document acting as the object of this action
    pub id: String,
}

impl ProfileEvent {
    pub fn verb(&self) -> VerbUid<'_> {
        VerbUid::from_prefixed(&self.verb).unwrap()
    }

    pub fn subject(&self) -> ProfileUid<'_> {
        ProfileUid::from_prefixed(&self.subject).unwrap()
    }
}

impl From<Event> for Option<ProfileEvent> {
    fn from(value: Event) -> Self {
        let Event {
            mut event_type,
            event_name: _,
            mut user_id,
            index_uid,
            object_id,
            object_name: _,
            query_uid: _,
            position: _,
        } = value;

        let id = object_id?;
        VerbUid::append_prefix(&mut event_type);
        ProfileUid::append_prefix(&mut user_id);
        Some(ProfileEvent { verb: event_type, subject: user_id, index_uid, id })
    }
}

/// Represents a pushable list of in-memory events
///
/// - Multiple producer threads can concurrently push to the backlog in a mostly wait-free manner, and fully lock-free
/// - A single consumer can atomically swap a backlog with a fresh one so it can consume the contained events
pub struct EventProducer {
    inner: ArcSwap<EventStore>,
}

/// Represents a consumable list of in-memory events
///
/// - A single consumer can read all the in-memory events and then reuse the storage as a producer again
pub struct EventConsumer {
    inner: Arc<EventStore>,
}

#[derive(Clone)]
struct EventStore {
    events: boxcar::Vec<ProfileEvent>,
    started_at: OffsetDateTime,
}

pub struct EventStoreGuard {
    inner: arc_swap::Guard<Arc<EventStore>>,
}

impl EventStoreGuard {
    pub fn push(&self, event: ProfileEvent) -> usize {
        self.inner.events.push(event)
    }

    pub fn len(&self) -> usize {
        self.inner.events.count()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.events.is_empty()
    }
    pub fn started_at(&self) -> OffsetDateTime {
        self.inner.started_at
    }
}

impl EventProducer {
    pub fn empty() -> Self {
        Self {
            inner: ArcSwap::from_pointee(EventStore {
                events: boxcar::Vec::new(),
                started_at: OffsetDateTime::now_utc(),
            }),
        }
    }

    pub fn load(&self) -> EventStoreGuard {
        EventStoreGuard { inner: self.inner.load() }
    }

    /// Turns the produced events into an `EventConsumer`.
    ///
    /// Already produced events will be removed from the backlog of this producer, and returned as a fresh `EventConsumer`.
    ///
    /// This method will attempt to reuse the storage of the passed `reuse_consumer`.
    pub fn consume(&self, mut reuse_consumer: EventConsumer) -> EventConsumer {
        // attempt to reuse `reuse_consumer` if we have the only reference to it
        let inner = if let Some(events) = Arc::get_mut(&mut reuse_consumer.inner) {
            events.events.clear();
            events.started_at = OffsetDateTime::now_utc();
            reuse_consumer.inner
        } else {
            // start over,
            // as we drop `self`, `self.inner` will be dropped eventually
            EventConsumer::empty().inner
        };
        let inner = self.inner.swap(inner);
        EventConsumer { inner }
    }
}

impl EventConsumer {
    pub fn empty() -> Self {
        Self {
            inner: Arc::new(EventStore {
                events: boxcar::Vec::new(),
                started_at: OffsetDateTime::now_utc(),
            }),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.inner.events.is_empty()
    }

    pub fn len(&self) -> usize {
        self.inner.events.count()
    }

    pub fn iter(&self) -> impl Iterator<Item = (usize, &ProfileEvent)> {
        self.inner.events.iter()
    }

    pub fn get(&self, event_id: EventId) -> Option<&ProfileEvent> {
        // `as` cast: we don't support archs where usize < u32
        self.inner.events.get(event_id as usize)
    }

    pub fn documents_to_retrieve(&self) -> HashMap<&IndexUid, IndexOrder<'_>> {
        let mut by_indexes = HashMap::new();
        for (event_id, event) in self.iter() {
            let entry: &mut IndexOrder = by_indexes.entry(&event.index_uid).or_default();

            entry.verbs.insert(event.verb());
            let entry = entry.ids.entry(event.id.as_str()).or_default();
            // unwrap: we don't allow a flush of more than u32::MAX events
            entry.push(event_id.try_into().unwrap());
        }
        by_indexes
    }
}

type EventId = u32;

/// List documents to retrieve for an index, as well as the verbs applied to documents in the index.
#[derive(Default)]
pub struct IndexOrder<'a> {
    /// List of docids to retrieve and the associated event ids
    pub ids: HashMap<&'a str, Vec<EventId>>,
    /// List of verbs applicable to the documents to retrieve
    ///
    /// At document-retrieval time, the verbs will be turned into their appropriate facets
    pub verbs: HashSet<VerbUid<'a>>,
}

/// An event describes a simple sentence where a subject (`userId`) performs and action (verb, `eventType`) on an object (document in an index, `objectId`).
#[routes::request]
pub struct Event {
    /// A verb corresponding to the event.
    ///
    /// Profile rules will build the profile depending on the verb and the object it applies to.
    #[request(required)]
    pub event_type: String,
    /// A description for the event.
    ///
    /// Unused when building profiles.
    #[request(required)]
    pub event_name: String,
    /// Arbitrary ID identifying the subject of the event.
    #[request(required)]
    pub user_id: String,

    /// Uid of the index containing the document that is the object of the event.
    #[request(required)]
    pub index_uid: IndexUid,

    /// Uid of the document that is the object of the event.
    ///
    /// While optional for compatibility with the analytics, events lacking this field will not
    /// be processed for building profiles.
    ///
    /// In other routes this parameter is usually called `id` or `docid`.
    #[request(default)]
    pub object_id: Option<String>,

    /// Description of the object of the event.
    ///
    /// Unused when building profiles.
    #[request(default)]
    pub object_name: Option<String>,

    /// Uid of the query associated to this event.
    ///
    /// Provides more context about when an event occurred.
    ///
    /// Unused when building profiles.
    #[request(default, schema_type = Option<Uuid>)]
    pub query_uid: Option<DeserrUuid>,

    /// Position of the object in the query results, if applicable.
    ///
    /// Provides more context about how an event occurred.
    ///
    /// Unused when building profiles.
    #[request(default)]
    pub position: Option<usize>,
}

#[derive(Deserr)]
#[deserr(try_from(String) = try_uuid_from_string -> uuid::Error)]
pub struct DeserrUuid(pub Uuid);

fn try_uuid_from_string(v: String) -> Result<DeserrUuid, uuid::Error> {
    Uuid::try_from(v).map(DeserrUuid)
}

#[derive(Debug, PartialEq, Clone)]
#[routes::request(proxied, db)]
pub struct VerbUpdateRequest {
    #[request(required)]
    pub object_fields: BTreeMap<String, ObjectFieldUpdateRequest>,
}

#[derive(Debug, PartialEq, Clone)]
#[routes::request(proxied, db)]
pub struct ObjectFieldUpdateRequest {
    #[request(required)]
    pub weights: Vec<f64>,
    #[request(default)]
    pub index_uid: Option<IndexUid>,
    #[request(default)]
    pub target_facet: Option<String>,
    #[request(default)]
    pub log_count: Option<u16>,
}
