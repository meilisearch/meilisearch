use meilisearch_types::{index_uid::ProfileIndex, milli::personalization::Profiles};

use crate::Error;
use crate::IndexScheduler;
use crate::Result;
use crate::RoFeatures;

impl IndexScheduler {
    pub fn profiles(
        &self,
        features: RoFeatures,
        disabled_action: &'static str,
    ) -> Result<Option<Profiles>> {
        features.check_personalization(disabled_action)?;
        let from_milli =
            |err| Error::from_milli(err, Some(ProfileIndex::profile_uid().to_string()));
        let rtxn = self.read_txn()?;
        let index = match self.index_mapper.index(&rtxn, ProfileIndex) {
            Ok(index) => index,
            Err(crate::Error::IndexNotFound(_)) => return Ok(None),
            Err(err) => return Err(err),
        };
        drop(rtxn);

        Ok(Some(Profiles::new(index).map_err(from_milli)?))
    }
}
