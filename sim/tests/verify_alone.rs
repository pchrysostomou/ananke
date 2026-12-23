//! The verification's shape: a leader that is alone in its group after a hand-over that came to
//! nothing (`lease::alone`).

use ananke_raft::core::{Variant, Variants};
use ananke_sim::lease::{self, Alone};
use ananke_sim::raft::Cluster;
use ananke_sim::{seeds, sweep};

fn tell(cluster: Cluster) {
    let as_built: Variants = Variant::LeaseOutlivesHandOver.into();
    let mut short = Vec::new();
    for (what, variants, hands_over) in [
        ("no hand-over", Variants::default(), false),
        ("a hand-over that came to nothing, as built", as_built, true),
        (
            "a hand-over that came to nothing",
            Variants::default(),
            true,
        ),
    ] {
        let runs = sweep(seeds(), |seed| {
            lease::alone(cluster, seed, variants, hands_over)
        });
        let sum = |of: fn(&Alone) -> usize| runs.iter().map(of).sum::<usize>();
        println!(
            "alone, {cluster:?}, {what}: of {} reads on {} seeds {} have an answer and {} are served \
             while nobody writes; {} are served once somebody has; it still leads on {}",
            sum(|run| run.asked),
            runs.len(),
            sum(|run| run.answered),
            sum(|run| run.served),
            sum(|run| run.served_after_a_write),
            runs.iter().filter(|run| run.still_leads).count()
        );
        if sum(|run| run.answered) < sum(|run| run.asked) {
            short.push(what);
        }
    }
    assert_eq!(short, [""; 0], "reads that nobody answers");
}

#[test]
fn verify_alone_on_one_group() {
    tell(Cluster::OneGroup);
}

#[test]
fn verify_alone_on_the_node() {
    tell(Cluster::Node);
}
