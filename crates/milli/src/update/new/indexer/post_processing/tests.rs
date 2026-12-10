use meili_snap::snapshot;

use super::compute_word_fst;
use crate::index::tests::TempIndex;
use crate::progress::{Progress, ProgressVerbosityMode};
use crate::update::new::indexer::WordDelta;

#[test]
fn unchanged_vocabulary_skips_word_fst() {
    let index = TempIndex::new();
    let mut wtxn = index.write_txn().unwrap();
    let words = fst::Set::from_iter(["hello"]).unwrap();
    index.put_words_fst(&mut wtxn, &words).unwrap();

    for delta in [
        WordDelta::default(),
        WordDelta { modified: ["hello".to_owned()].into(), ..Default::default() },
    ] {
        let progress = Progress::new(ProgressVerbosityMode::Trace);
        compute_word_fst(&index, &mut wtxn, &delta, &progress).unwrap();
        assert!(progress.accumulated_durations().is_empty());
        assert_eq!(index.words_fst(&wtxn).unwrap().as_fst().as_bytes(), words.as_fst().as_bytes());
    }
}

#[test]
fn existing_words_update_prefix_docids() {
    let index = TempIndex::new();
    index
        .update_settings(|settings| settings.set_searchable_fields(vec!["content".to_owned()]))
        .unwrap();

    // 100 words sharing a prefix make the index cache that prefix.
    let content = (0..100)
        .map(|i| format!("word{}{}", (b'a' + i / 26) as char, (b'a' + i % 26) as char))
        .collect::<Vec<_>>()
        .join(" ");
    index.add_documents(documents!({"id": 1, "content": content})).unwrap();
    index.add_documents(documents!({"id": 2, "content": "wordaa"})).unwrap();

    let rtxn = index.read_txn().unwrap();
    let docids = index.word_prefix_docids.get(&rtxn, "word").unwrap().unwrap();
    snapshot!(format!("{docids:?}"), @"RoaringBitmap<[0, 1]>");

    let fields_ids_map = index.fields_ids_map(&rtxn).unwrap();
    let results = index.search(&rtxn, &fields_ids_map).query("word").execute().unwrap();
    snapshot!(format!("{:?}", results.candidates), @"RoaringBitmap<[0, 1]>");
}
