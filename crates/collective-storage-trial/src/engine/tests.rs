use super::*;
use crate::runner::{measure, prepare, prime};
use crate::schedule::{Case, Phase};
use crate::workload::{LAST, Workload};

#[derive(Default)]
struct Logged {
    store: Memory,
    puts: Vec<Key>,
    reads: Vec<Key>,
    events: Vec<&'static str>,
}

impl TrialEngine for Logged {
    fn begin_phase(&mut self) -> Result<()> {
        self.store.begin_phase()
    }
    fn counters(&self) -> Result<EngineCounters> {
        self.store.counters()
    }
    fn put(&mut self, key: Key, bytes: Buffer) -> Result<()> {
        self.puts.push(key);
        self.store.put(key, bytes)
    }
    fn get(&mut self, key: &Key) -> Result<Option<Buffer>> {
        self.reads.push(*key);
        self.store.get(key)
    }
    fn keys(&mut self) -> Result<Vec<Key>> {
        self.store.keys()
    }
    fn catalog(&mut self, label: u32) -> Result<Option<Entry>> {
        self.store.catalog(label)
    }
    fn records(&mut self) -> Result<Records> {
        self.store.records()
    }
    fn save(&mut self, label: u32, entry: Entry, commit: Key) -> Result<()> {
        self.events.push("save");
        self.store.save(label, entry, commit)
    }
    fn release(&mut self, labels: RangeInclusive<u32>) -> Result<()> {
        self.events.push("release");
        self.store.release(labels)
    }
    fn delete(&mut self, key: &Key) -> Result<()> {
        self.events.push("delete");
        self.store.delete(key)
    }
    fn flush(&mut self) -> Result<()> {
        self.events.push("flush");
        self.store.flush()
    }
    fn checkpoint(&mut self) -> Result<()> {
        self.events.push("checkpoint");
        self.store.checkpoint()
    }
    fn compact(&mut self) -> Result<()> {
        self.events.push("compact");
        self.store.compact()
    }
    fn reopen(&mut self) -> Result<()> {
        self.events.push("reopen");
        self.store.reopen()
    }
}

#[test]
fn blog_replay_verifies_order_retries_barriers_and_survivors() {
    let input = Workload::generate(Case::Blog, 1);
    let mut engine = Logged::default();
    let import = measure(&input, &mut engine, Phase::Import);
    assert_eq!(import.failures, []);
    assert_eq!(engine.events, ["save", "flush", "reopen"]);
    let mut inserted = BTreeSet::new();
    for (i, key) in engine.puts.iter().enumerate() {
        assert!(input.nodes[key].links.iter().all(|k| inserted.contains(k)));
        if !inserted.insert(*key) {
            assert_eq!(i % 5, 4);
            assert_eq!(*key, engine.puts[i - 1]);
        }
    }
    assert_eq!(engine.puts.len(), 256 + 64 + 5 + 1);
    assert_eq!(engine.records().unwrap().object_bytes, 261 * 4096 + 1024);
    let read = measure(&input, &mut engine, Phase::Read);
    assert_eq!(read.failures, []);
    assert_eq!(read.measurement.unwrap().timings.operations_ns.len(), 1024);
    let paths = 4 * (1 + 1024);
    assert_eq!(engine.reads[3], input.leaf(1, 0));
    for (i, &index) in input.paths.iter().enumerate() {
        assert_eq!(engine.reads[4 * i + 7], input.leaf(1, index));
    }
    assert_eq!(&engine.reads[paths..paths + 128], input.absent);
    assert_eq!(engine.reads[paths + 128..], input.save(1).puts[..256]);

    engine.events.clear();
    let edit = measure(&input, &mut engine, Phase::Edit);
    assert_eq!(edit.failures, []);
    assert_eq!(edit.measurement.unwrap().timings.operations_ns.len(), 100);
    assert_eq!(engine.events, ["save", "flush"].repeat(100));
    assert_eq!(engine.records().unwrap().pins.len(), 101);
    engine.events.clear();
    let gc = measure(&input, &mut engine, Phase::ReleaseGc);
    assert_eq!(gc.failures, []);
    assert_eq!(engine.events[..2], ["release", "flush"]);
    assert_eq!(engine.events[2..398], ["delete"; 396]);
    assert_eq!(
        engine.events[398..],
        ["flush", "checkpoint", "compact", "reopen"]
    );
    let records = engine.records().unwrap();
    assert_eq!(
        records.pins,
        BTreeSet::from([input.save(1).commit, input.save(101).commit])
    );
    assert_eq!(records.tip, Some(input.save(101).commit));
    assert_eq!(records.object_bytes, (261 + 3) * 4096 + 2 * 1024);
    assert_eq!(records.metadata_bytes, 2 * (7 + 4 + 256 + 32) + 24 + 5 + 32);
}

#[test]
fn warm_setup_replays_once_and_corrupt_shared_data_blocks_sweeping() {
    let input = Workload::generate(Case::Blog, 2);
    let mut engine = Logged::default();
    prepare(&input, &mut engine, Phase::ReleaseGc).unwrap();
    let before = engine.events.clone();
    prime(&input, &mut engine, Phase::ReleaseGc).unwrap();
    assert_eq!(engine.events, before);
    assert_eq!(engine.reads[3], input.leaf(LAST, 0));
    let key = input.leaf(1, 255);
    engine.store.live.objects.insert(key, Buffer::from([1]));
    let gc = measure(&input, &mut engine, Phase::ReleaseGc);
    assert_eq!(gc.failures, [Failure::IncorrectBytes]);
    assert!(!engine.events.contains(&"delete"));
}

#[test]
fn reopening_discards_unflushed_changes_and_the_oracle_checks_charges() {
    let input = Workload::generate(Case::Blog, 3);
    let mut engine = Memory::default();
    prepare(&input, &mut engine, Phase::Edit).unwrap();
    let key = input.leaf(2, 0);
    engine.put(key, input.nodes[&key].bytes.clone()).unwrap();
    engine.reopen().unwrap();
    assert!(engine.get(&key).unwrap().is_none());
    engine.live.records.object_bytes += 1;
    assert_eq!(
        measure(&input, &mut engine, Phase::Edit).failures,
        [Failure::IncorrectCharge]
    );
}
