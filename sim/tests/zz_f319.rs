//! Issue #319's measurement of checks 9, 10, 18 and 19: a trial's file, never committed.
//!
//! Each line of a variant's sweep is one seed: what the run's verdict said, the record at which
//! each of the folds was first in violation and its words, how often each waited, and what each
//! still had waiting at the end. A correct sweep prints one line, and one for each seed that
//! failed or waited.

use std::fmt::Write as _;

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::invariants::{Checker, Fold, folded};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{
    collection, membership, raft, ranges, reseed, reseed_cut_short, seeds, shard, split, sweep,
};

const FOLDS: [(Fold, &str); 5] = [
    (Fold::ServingWithinSpan, "9"),
    (Fold::GenerationsRise, "10"),
    (Fold::RangeIds, "18i"),
    (Fold::SplitLineage, "18"),
    (Fold::Tiling, "19"),
];

struct Fnv(u64);

impl std::fmt::Write for Fnv {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        for byte in s.bytes() {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
        Ok(())
    }
}

fn hash(records: &[TraceRecord]) -> u64 {
    let mut fnv = Fnv(0xcbf2_9ce4_8422_2325);
    for record in records {
        write!(fnv, "{record:?}").unwrap();
    }
    fnv.0
}

fn cut(words: &str, chars: usize) -> String {
    words
        .chars()
        .take(chars)
        .map(|c| if c == '\t' || c == '\n' { ' ' } else { c })
        .collect()
}

type Outcome = Result<(), String>;

/// One seed of a variant.
fn line(sweep: &str, seed: u64, records: &[TraceRecord], check: &Outcome) -> String {
    let mut checker = Checker::new(true);
    let mut first: Vec<Option<(usize, String)>> = vec![None; FOLDS.len()];
    for (i, record) in records.iter().enumerate() {
        checker.push(record);
        for (k, (fold, _)) in FOLDS.iter().enumerate() {
            if first[k].is_none()
                && let Err(words) = checker.verdict_of(*fold)
            {
                first[k] = Some((i, words));
            }
        }
    }
    let mut out = format!(
        "F319\t{sweep}\t{seed}\tn={}\th={:016x}\tc={}",
        records.len(),
        hash(records),
        check
            .as_ref()
            .err()
            .map_or(String::from("ok"), |w| cut(w, 700))
    );
    for (k, (_, name)) in FOLDS.iter().enumerate() {
        match &first[k] {
            None => write!(out, "\t{name}=-").unwrap(),
            Some((i, words)) => {
                write!(
                    out,
                    "\t{name}=@{i} {:?} {}",
                    records[*i].at,
                    cut(words, 700)
                )
                .unwrap();
            }
        }
    }
    write!(out, "\tw={:?}", checker.f319_waited()).unwrap();
    for (name, end) in ["9", "10", "18", "19"].iter().zip(checker.f319_ends()) {
        write!(
            out,
            "\te{name}={}",
            end.map_or(String::from("-"), |w| cut(&w, 700))
        )
        .unwrap();
    }
    out
}

fn variant(name: &str, run: impl Fn(u64) -> (Vec<TraceRecord>, Outcome) + Sync + Send) {
    let lines = sweep(seeds(), |seed| {
        let (records, check) = run(seed);
        line(name, seed, &records, &check)
    });
    for line in lines {
        println!("{line}");
    }
    println!("F319DONE\t{name}\t{}", seeds());
}

fn correct(name: &str, count: u64, run: impl Fn(u64) -> (Vec<TraceRecord>, Outcome) + Sync + Send) {
    let found = sweep(count, |seed| {
        let (records, check) = run(seed);
        let checker = folded(&records);
        let waited = checker.f319_waited();
        let tripped = FOLDS
            .iter()
            .any(|(fold, _)| checker.verdict_of(*fold).is_err());
        let ends = checker.f319_ends().iter().any(Option::is_some);
        let detail = (check.is_err() || tripped || ends || waited != [0; 4])
            .then(|| line(name, seed, &records, &check));
        (
            records.len(),
            hash(&records),
            waited,
            check.is_err(),
            ends,
            detail,
        )
    });
    let mut all = Fnv(0xcbf2_9ce4_8422_2325);
    let mut waited = [0usize; 4];
    let mut waits = [0usize; 4];
    for (n, h, w, ..) in &found {
        write!(all, "{n} {h:016x};").unwrap();
        for k in 0..4 {
            waited[k] += w[k];
            waits[k] += usize::from(w[k] > 0);
        }
    }
    println!(
        "F319SUM\t{name}\t{count} seeds\trecords {}\thash {:016x}\tfailed {}\twaited {waited:?} on {waits:?} seeds\tstill waiting at the end on {}",
        found.iter().map(|f| f.0).sum::<usize>(),
        all.0,
        found.iter().filter(|f| f.3).count(),
        found.iter().filter(|f| f.4).count(),
    );
    for detail in found.into_iter().filter_map(|f| f.5) {
        println!("{detail}");
    }
}

fn nodes() -> NodeVariants {
    NodeVariants::correct()
}

fn right() -> RangeVariants {
    RangeVariants::correct()
}

#[test]
fn f319_correct_sharded() {
    correct("sharded", seeds(), |seed| {
        let r = shard::run(seed);
        let check = r.check();
        (r.records().to_vec(), check)
    });
}

#[test]
fn f319_correct_node() {
    correct("node", seeds(), |seed| {
        let r = raft::run_on_the_node(seed, Variants::default(), nodes(), right());
        let check = r.check();
        (r.records, check)
    });
    correct("membership on the node", seeds(), |seed| {
        let r = membership::run_on_node(Cluster::Node, seed, Variants::default(), nodes(), right());
        let check = r.check();
        (r.records, check)
    });
}

#[test]
fn f319_correct_small() {
    let n = seeds();
    correct("ranges", n, |seed| {
        let r = ranges::run(seed, Variants::default(), nodes());
        let check = r.check();
        (r.records().to_vec(), check)
    });
    correct("split, the vote shape", n, |seed| {
        let r = split::run(seed, right());
        let check = r.check();
        (r.records, check)
    });
    correct("split, the overlap shape", n, |seed| {
        let r = split::run_overlap(seed, right());
        let check = r.check();
        (r.records, check)
    });
    correct("split, the overlap shape split again", n, |seed| {
        let r = split::run_overlap_resplit(seed, nodes());
        let check = r.check();
        (r.records, check)
    });
    correct("split, cut from the start", n, |seed| {
        let r = split::run_cut_from_the_start(seed);
        let check = r.check();
        (r.records, check)
    });
    correct("split, the late copy", n, |seed| {
        let r = split::run_late_copy(seed, right());
        let check = r.check();
        (r.records, check)
    });
    correct("re-seed", n, |seed| {
        let r = reseed::run(seed, Variants::default(), nodes());
        let check = r.check();
        (r.records, check)
    });
    correct("re-seed, restarted again", n, |seed| {
        let r = reseed::run_restarted_again(seed, Variants::default(), nodes());
        let check = r.check();
        (r.records, check)
    });
    correct("re-seed after a split", n, |seed| {
        let r = reseed::run_after_split(seed);
        let check = r.check();
        (r.records, check)
    });
    correct("split after a re-seed", n, |seed| {
        let r = reseed::run_split_after_reseed(seed, nodes());
        let check = r.check();
        (r.records, check)
    });
    correct("split of a replayed range", n, |seed| {
        let r = reseed::run_split_of_a_replayed_range(seed, nodes());
        let check = r.check();
        (r.records, check)
    });
    correct("re-seed cut short", n, |seed| {
        let r = reseed_cut_short::run(seed, reseed_cut_short::Crash::of(seed), nodes());
        let check = r.check();
        (r.records, check)
    });
    for shape in collection::Shape::ALL {
        correct(shape.name(), n / 10, |seed| {
            let r = collection::run(seed, shape, right());
            let check = r.check().map(|_| ());
            (r.records, check)
        });
    }
}

const SHARDED: [(&str, RangeVariant); 5] = [
    ("TrustStaleDescriptor", RangeVariant::TrustStaleDescriptor),
    ("ApplyIgnoresSpan", RangeVariant::ApplyIgnoresSpan),
    (
        "ReadCheckAtReceiptOnly",
        RangeVariant::ReadCheckAtReceiptOnly,
    ),
    ("SplitLeavesGap", RangeVariant::SplitLeavesGap),
    ("IdBlockResumed", RangeVariant::IdBlockResumed),
];

#[test]
fn f319_variants_sharded() {
    for (name, taken) in SHARDED {
        variant(&format!("sharded {name}"), |seed| {
            let r = shard::run_of(
                seed,
                Variants::default(),
                nodes(),
                RangeVariants::of(&[taken]),
            );
            let check = r.check();
            (r.records().to_vec(), check)
        });
        variant(&format!("sharded to the end {name}"), |seed| {
            let r = shard::run_to_the_end(
                seed,
                Variants::default(),
                nodes(),
                RangeVariants::of(&[taken]),
            );
            let check = r.check();
            (r.records().to_vec(), check)
        });
    }
}

#[test]
fn f319_variants_node() {
    let both = [
        RangeVariant::TrustStaleDescriptor,
        RangeVariant::ApplyIgnoresSpan,
    ];
    let on_the_node: [(&str, &[RangeVariant]); 5] = [
        (
            "TrustStaleDescriptor",
            &[RangeVariant::TrustStaleDescriptor],
        ),
        ("TrustStaleDescriptor+ApplyIgnoresSpan", &both),
        ("ApplyIgnoresSpan", &[RangeVariant::ApplyIgnoresSpan]),
        ("IdBlockResumed", &[RangeVariant::IdBlockResumed]),
        ("SplitLeavesGap", &[RangeVariant::SplitLeavesGap]),
    ];
    for (name, taken) in on_the_node {
        variant(&format!("node {name}"), |seed| {
            let r =
                raft::run_on_the_node(seed, Variants::default(), nodes(), RangeVariants::of(taken));
            let check = r.check();
            (r.records, check)
        });
    }
    variant(
        "split, the late copy, TrustStaleDescriptor+ApplyIgnoresSpan",
        |seed| {
            let r = split::run_late_copy(seed, RangeVariants::of(&both));
            let check = r.check();
            (r.records, check)
        },
    );
    variant("membership AnyFreshNodeBootstraps", |seed| {
        let r = membership::run_on_node(
            Cluster::Node,
            seed,
            Variants::default(),
            nodes(),
            RangeVariants::of(&[RangeVariant::AnyFreshNodeBootstraps]),
        );
        let check = r.check();
        (r.records, check)
    });
}
