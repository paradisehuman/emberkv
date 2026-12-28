//! Runs random operations against the store and a plain `HashMap`, which must
//! always agree. On failure, proptest shrinks the sequence to a minimal one.

mod common;

use std::collections::HashMap;

use common::fast;
use emberkv::{Options, Store};
use proptest::prelude::*;
use tempfile::tempdir;

#[derive(Debug, Clone)]
enum Op {
    Set(u8, Vec<u8>),
    Delete(u8),
    Compact,
    Reopen,
}

fn op() -> impl Strategy<Value = Op> {
    // Few keys, so that overwrites and deletions are common.
    prop_oneof![
        8 => (0..8u8, prop::collection::vec(any::<u8>(), 0..200)).prop_map(|(k, v)| Op::Set(k, v)),
        4 => (0..8u8).prop_map(Op::Delete),
        1 => Just(Op::Compact),
        1 => Just(Op::Reopen),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn behaves_like_a_hash_map(ops in prop::collection::vec(op(), 1..80)) {
        let dir = tempdir().unwrap();
        let open = || {
            let options = Options { max_segment_bytes: 1024, ..fast() };
            Store::open_with(dir.path(), options).unwrap()
        };
        let mut store = Some(open());
        let mut model = HashMap::new();

        for op in ops {
            let current = store.as_ref().unwrap();
            match op {
                Op::Set(key, value) => {
                    current.set(&[key], &value).unwrap();
                    model.insert(key, value);
                }
                Op::Delete(key) => {
                    prop_assert_eq!(current.delete(&[key]).unwrap(), model.remove(&key).is_some());
                }
                Op::Compact => current.compact().unwrap(),
                Op::Reopen => {
                    drop(store.take()); // must be closed before opening it again
                    store = Some(open());
                }
            }
            let current = store.as_ref().unwrap();
            prop_assert_eq!(current.len(), model.len());
            for key in 0..8 {
                prop_assert_eq!(current.get(&[key]).unwrap(), model.get(&key).cloned());
            }
        }
    }
}
