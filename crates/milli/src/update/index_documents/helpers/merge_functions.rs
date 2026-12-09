use std::borrow::Cow;
use std::collections::BTreeSet;

use grenad::MergeFunction;

use crate::heed_codec::CboRoaringBitmapCodec;
use crate::update::del_add::{DelAdd, KvReaderDelAdd, KvWriterDelAdd};
use crate::Result;

/// Do a union of all the CboRoaringBitmaps in the values.
pub struct MergeCboRoaringBitmaps;

impl MergeFunction for MergeCboRoaringBitmaps {
    type Error = crate::Error;

    fn merge<'a>(&self, _key: &[u8], values: &[Cow<'a, [u8]>]) -> Result<Cow<'a, [u8]>> {
        if values.len() == 1 {
            Ok(values[0].clone())
        } else {
            let mut vec = Vec::new();
            CboRoaringBitmapCodec::merge_into(values, &mut vec)?;
            Ok(Cow::from(vec))
        }
    }
}

/// Do a union of CboRoaringBitmaps on both sides of a DelAdd obkv
/// separately and outputs a new DelAdd with both unions.
pub struct MergeDeladdCboRoaringBitmaps;

impl MergeFunction for MergeDeladdCboRoaringBitmaps {
    type Error = crate::Error;

    fn merge<'a>(&self, _key: &[u8], values: &[Cow<'a, [u8]>]) -> Result<Cow<'a, [u8]>> {
        if values.len() == 1 {
            Ok(values[0].clone())
        } else {
            // Retrieve the bitmaps from both sides
            let mut del_bitmaps_bytes = Vec::new();
            let mut add_bitmaps_bytes = Vec::new();
            for value in values {
                let obkv = KvReaderDelAdd::from_slice(value);
                if let Some(bitmap_bytes) = obkv.get(DelAdd::Deletion) {
                    del_bitmaps_bytes.push(bitmap_bytes);
                }
                if let Some(bitmap_bytes) = obkv.get(DelAdd::Addition) {
                    add_bitmaps_bytes.push(bitmap_bytes);
                }
            }

            let mut output_deladd_obkv = KvWriterDelAdd::memory();
            let mut buffer = Vec::new();
            CboRoaringBitmapCodec::merge_into(del_bitmaps_bytes, &mut buffer)?;
            output_deladd_obkv.insert(DelAdd::Deletion, &buffer)?;
            buffer.clear();
            CboRoaringBitmapCodec::merge_into(add_bitmaps_bytes, &mut buffer)?;
            output_deladd_obkv.insert(DelAdd::Addition, &buffer)?;
            output_deladd_obkv.into_inner().map(Cow::from).map_err(Into::into)
        }
    }
}

/// Do a union of BtreeSet on both sides of a DelAdd obkv
/// separately and outputs a new DelAdd with both unions.
pub struct MergeDeladdBtreesetString;

impl MergeFunction for MergeDeladdBtreesetString {
    type Error = crate::Error;

    fn merge<'a>(&self, _key: &[u8], values: &[Cow<'a, [u8]>]) -> Result<Cow<'a, [u8]>> {
        if values.len() == 1 {
            Ok(values[0].clone())
        } else {
            // Retrieve the bitmaps from both sides
            let mut del_set = BTreeSet::new();
            let mut add_set = BTreeSet::new();
            for value in values {
                let obkv = KvReaderDelAdd::from_slice(value);
                if let Some(bytes) = obkv.get(DelAdd::Deletion) {
                    let set = serde_json::from_slice::<BTreeSet<String>>(bytes).unwrap();
                    for value in set {
                        del_set.insert(value);
                    }
                }
                if let Some(bytes) = obkv.get(DelAdd::Addition) {
                    let set = serde_json::from_slice::<BTreeSet<String>>(bytes).unwrap();
                    for value in set {
                        add_set.insert(value);
                    }
                }
            }

            let mut output_deladd_obkv = KvWriterDelAdd::memory();
            let del = serde_json::to_vec(&del_set).unwrap();
            output_deladd_obkv.insert(DelAdd::Deletion, &del)?;
            let add = serde_json::to_vec(&add_set).unwrap();
            output_deladd_obkv.insert(DelAdd::Addition, &add)?;
            output_deladd_obkv.into_inner().map(Cow::from).map_err(Into::into)
        }
    }
}
