use meilisearch_types::{index_uid::PersonalizationIndex, milli::personalization::Personalization};

use crate::Error;
use crate::IndexScheduler;
use crate::Result;
use crate::RoFeatures;

impl IndexScheduler {
    pub fn personalization(
        &self,
        features: RoFeatures,
        disabled_action: &'static str,
    ) -> Result<Option<Personalization>> {
        features.check_personalization(disabled_action)?;
        let from_milli = |err| {
            Error::from_milli(err, Some(PersonalizationIndex::personalization_uid().to_string()))
        };
        let rtxn = self.read_txn()?;
        let index = match self.index_mapper.index(&rtxn, PersonalizationIndex) {
            Ok(index) => index,
            Err(crate::Error::IndexNotFound(_)) => return Ok(None),
            Err(err) => return Err(err),
        };
        drop(rtxn);

        Ok(Some(Personalization::new(index).map_err(from_milli)?))
    }
}
