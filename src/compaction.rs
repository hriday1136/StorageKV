//! Compaction: merge several SSTables into one, keeping only the newest version
//! of each key and dropping tombstones.
//!
//! The merge is a heap-based k-way merge of sorted inputs.

use crate::record::{Kind, Record};
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

/// Merge sorted inputs (oldest table first) into one sorted run holding the
/// newest version of each key; tombstones are dropped if `drop_tombstones`.
///
/// Heap-based k-way merge: O(N log k) time for N records in k inputs. The
/// merge itself holds only k records (one per input) besides the output; the
/// inputs are still fully loaded by the caller (`SSTable::records`).
///
/// Precondition: each input is sorted by key with no duplicate keys within an
/// input (true for `SSTable::records`).
pub fn merge(inputs: Vec<Vec<Record>>, drop_tombstones: bool) -> Vec<Record> {
    merge_sorted_iters(
        inputs.into_iter().map(Vec::into_iter).collect(),
        drop_tombstones,
    )
}

/// One candidate record in the heap, tagged with the input it came from.
struct HeapEntry {
    record: Record,
    input: usize,
}

impl HeapEntry {
    /// Merge order: key ascending, then seq descending (newest version of a key
    /// first), then input index ascending (on an exact seq tie the earlier
    /// input wins, matching the old implementation).
    fn sort_key(&self) -> (&[u8], Reverse<u64>, usize) {
        (&self.record.key, Reverse(self.record.seq), self.input)
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.sort_key().cmp(&other.sort_key())
    }
}
impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for HeapEntry {}

/// k-way merge over sorted iterators. The heap holds at most one record per
/// input. The first record popped for each key is its winner (newest seq);
/// later records with the same key are shadowed older versions and skipped.
fn merge_sorted_iters<I: Iterator<Item = Record>>(
    mut inputs: Vec<I>,
    drop_tombstones: bool,
) -> Vec<Record> {
    // BinaryHeap is a max-heap; Reverse makes it pop the smallest entry first.
    let mut heap = BinaryHeap::with_capacity(inputs.len());
    for (input, it) in inputs.iter_mut().enumerate() {
        if let Some(record) = it.next() {
            heap.push(Reverse(HeapEntry { record, input }));
        }
    }

    let mut out = Vec::new();
    let mut last_key: Option<Vec<u8>> = None;
    while let Some(Reverse(HeapEntry { record, input })) = heap.pop() {
        // Refill from the same input before deciding, so the heap always holds
        // the next unread record of every non-exhausted input.
        if let Some(next) = inputs[input].next() {
            debug_assert!(
                next.key > record.key,
                "merge input {input} is not sorted by unique key"
            );
            heap.push(Reverse(HeapEntry {
                record: next,
                input,
            }));
        }

        if last_key.as_deref() == Some(record.key.as_slice()) {
            continue; // an older version of a key already decided
        }
        // Remember the key even if its winner is a dropped tombstone, so the
        // older versions it shadows are dropped too.
        last_key = Some(record.key.clone());
        if !(drop_tombstones && record.kind == Kind::Tombstone) {
            out.push(record);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// Inputs shaped like SSTables: each sorted by key with unique keys.
    /// A small key alphabet forces overlap between inputs; a small seq range
    /// forces exact seq ties, so tie-breaking is compared too.
    fn sstable_like_inputs() -> impl Strategy<Value = Vec<Vec<Record>>> {
        let rec = (
            0u64..6,
            any::<bool>(),
            prop::collection::vec(any::<u8>(), 0..4),
        );
        let table = prop::collection::btree_map(
            prop::collection::vec(prop::sample::select(vec![b'a', b'b', b'c', b'd']), 0..4),
            rec,
            0..12,
        )
        .prop_map(|m| {
            m.into_iter()
                .map(|(key, (seq, tomb, value))| Record {
                    seq,
                    kind: if tomb { Kind::Tombstone } else { Kind::Put },
                    key,
                    value: if tomb { Vec::new() } else { value },
                })
                .collect::<Vec<_>>()
        });
        prop::collection::vec(table, 0..7)
    }

    /// The original BTreeMap implementation, kept as a reference to check the
    /// heap merge against: flatten every record into a map of key -> newest
    /// record (an exact seq tie keeps the earlier input), then emit in key order.
    fn merge_btreemap_reference(inputs: Vec<Vec<Record>>, drop_tombstones: bool) -> Vec<Record> {
        use std::collections::BTreeMap;
        let mut winners: BTreeMap<Vec<u8>, Record> = BTreeMap::new();
        for input in inputs {
            for rec in input {
                match winners.get(&rec.key) {
                    Some(existing) if existing.seq >= rec.seq => {}
                    _ => {
                        winners.insert(rec.key.clone(), rec);
                    }
                }
            }
        }
        winners
            .into_values()
            .filter(|rec| !(drop_tombstones && rec.kind == Kind::Tombstone))
            .collect()
    }

    fn encode_all(records: &[Record]) -> Vec<u8> {
        records.iter().flat_map(|r| r.encode()).collect()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(5000))]

        #[test]
        fn heap_merge_matches_btreemap_merge(inputs in sstable_like_inputs(), drop in any::<bool>()) {
            let old = merge_btreemap_reference(inputs.clone(), drop);
            let new = merge(inputs, drop);
            prop_assert_eq!(encode_all(&new), encode_all(&old)); // byte for byte
            prop_assert_eq!(new, old);
        }
    }

    fn put(seq: u64, key: &str, val: &str) -> Record {
        Record {
            seq,
            kind: Kind::Put,
            key: key.into(),
            value: val.into(),
        }
    }
    fn del(seq: u64, key: &str) -> Record {
        Record {
            seq,
            kind: Kind::Tombstone,
            key: key.into(),
            value: Vec::new(),
        }
    }

    #[test]
    fn newest_version_wins() {
        // key "a" written in an older table (seq 1) and a newer table (seq 5).
        let old = vec![put(1, "a", "old"), put(2, "b", "b1")];
        let new = vec![put(5, "a", "new")];
        let merged = merge(vec![old, new], true);
        // "a" -> "new", "b" -> "b1", sorted.
        assert_eq!(merged, vec![put(5, "a", "new"), put(2, "b", "b1")]);
    }

    #[test]
    fn output_is_sorted() {
        let t1 = vec![put(1, "banana", "1"), put(2, "date", "2")];
        let t2 = vec![put(3, "apple", "3"), put(4, "cherry", "4")];
        let merged = merge(vec![t1, t2], true);
        let keys: Vec<&[u8]> = merged.iter().map(|r| r.key.as_slice()).collect();
        assert_eq!(keys, vec![&b"apple"[..], b"banana", b"cherry", b"date"]);
    }

    #[test]
    fn tombstone_dropped_when_allowed() {
        // "a" was put (seq 1) then deleted (seq 3). Merging all -> "a" vanishes.
        let old = vec![put(1, "a", "v"), put(2, "keep", "k")];
        let new = vec![del(3, "a")];
        let merged = merge(vec![old, new], true);
        assert_eq!(merged, vec![put(2, "keep", "k")]); // "a" gone entirely
    }

    #[test]
    fn tombstone_kept_when_not_allowed() {
        // Same as above but drop_tombstones=false: the tombstone survives, so it can
        // still shadow older data in tables we didn't merge.
        let old = vec![put(1, "a", "v")];
        let new = vec![del(3, "a")];
        let merged = merge(vec![old, new], false);
        assert_eq!(merged, vec![del(3, "a")]); // tombstone retained
    }

    #[test]
    fn put_after_delete_survives() {
        // put(1) -> del(2) -> put(4): the final put wins, key is live.
        let inputs = vec![
            vec![put(1, "a", "first")],
            vec![del(2, "a")],
            vec![put(4, "a", "third")],
        ];
        let merged = merge(inputs, true);
        assert_eq!(merged, vec![put(4, "a", "third")]);
    }

    #[test]
    fn exact_seq_tie_keeps_earlier_input() {
        // Never produced by the engine (seqs are unique per key), but pinned so
        // the merge stays identical to the original implementation.
        let first = vec![put(7, "k", "from input 0")];
        let second = vec![put(7, "k", "from input 1")];
        assert_eq!(
            merge(vec![first, second], false),
            vec![put(7, "k", "from input 0")]
        );
    }

    #[test]
    fn empty_inputs() {
        assert_eq!(merge(vec![], true), vec![]);
        assert_eq!(merge(vec![vec![]], true), vec![]);
    }
}
