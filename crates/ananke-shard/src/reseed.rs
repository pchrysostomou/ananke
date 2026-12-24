//! Q15's whole-node refusal and its re-seed: which directory a node opens, and which
//! one it builds its re-seed in.
//!
//! A node owns one engine (Q2). A loss in it is therefore not one range's problem: the
//! node is refused *whole*, every replica on it with it, and it rebuilds every range it
//! holds from its leaders' snapshots (SHARD.md §11, storage 8; §12's "A loss in the
//! shared engine"). What this module owns is the part of that path that is a decision
//! about names rather than about bytes — which directory the node opens at a start, and
//! which directory a re-seed builds in — because three rules meet there and none is
//! obvious:
//!
//! - **D-041: a directory that held a store never opens fresh.** The refused directory
//!   stays marked lost and quiesced for the rest of the run. Nothing reopens it, nothing
//!   deletes it, and no re-seed installs into it. A node that re-seeded in place would
//!   be opening, fresh, a directory that held a store — and a crash part way through
//!   would leave it neither the old store nor the new one.
//! - **D-066: at start a node looks at the newest directory.** Having refused into a new
//!   directory, the node must find that directory again at its next start, and must not
//!   find the refused one. "Newest" is the generation in the name, not a timestamp: the
//!   simulator has no wall clock a directory listing could be ordered by, and a
//!   generation is what the node itself chose.
//! - **D-212: a directory a re-seed built opens only when the re-seed finished.** A
//!   re-seed's last write is the directory's marker, which says the store there is whole.
//!   A crash before it leaves replicas that carry no refused mark, and a server that
//!   opened them would vote on state it lost (#99). So a later generation with any other
//!   marker, or with none, is not opened: the node is refused again and re-seeds into
//!   the generation after it. It never steps back to an older directory, which holds a
//!   store the node has already said it lost.
//!
//! The three together fix the naming. A node's configured directory is generation 0, and
//! each re-seed opens the generation after the highest *present*, lost or not
//! ([`next_generation`]) — never the lowest free one, because a generation a lost store
//! held is a name D-041 has spent. Then a start looks at the highest generation present
//! ([`start_dir`]).
//!
//! Nothing here touches a disk: the caller lists the parent and reads each marker, and
//! hands the names and their verdicts in. That keeps the decision assertable without a
//! simulation, as [`mod@crate::snapshot`]'s and [`mod@crate::round`]'s are, and it is
//! how each of the known-buggy alternatives below is caught beside the correct one.
//!
//! What this module does *not* decide is the order of the re-seed itself — the fresh
//! engine opened at once, each range's store created in it, its durable refused mark
//! written before it serves, the directory's own marker written after the last of them,
//! each range installed live as its stream completes. That is [`mod@crate::server`]'s,
//! where the disks and the sockets are.

use std::path::{Path, PathBuf};

use ananke_raft::store::Marker;

use crate::variant::{NodeVariant, NodeVariants};

/// The generation of a node's configured engine directory: the one configuration names,
/// before any refusal.
pub const FIRST_GENERATION: u64 = 0;

/// Why a start refuses a directory whose re-seed never finished, as `RaftRefused` traces
/// it and the directory's marker records it.
// D-212: a re-seed is whole or it is not opened.
pub const UNFINISHED_RESEED: &str = "the last re-seed of this node never finished";

/// One engine directory beside a node's configured one, as a listing found it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    /// Its generation: [`FIRST_GENERATION`] for the configured directory itself.
    pub generation: u64,
    /// Its path.
    pub path: PathBuf,
    /// What its marker says of the store there (`ananke_raft::store::marker`).
    pub marker: Marker,
}

impl Candidate {
    /// Whether its marker says the store there lost state.
    #[must_use]
    pub fn lost(&self) -> bool {
        matches!(self.marker, Marker::Lost(_))
    }

    /// Whether a re-seed built it and never finished: a later generation that is marked
    /// neither whole nor lost. The configured directory is no re-seed's, and one with no
    /// marker is a store that never lost anything, or a fresh one.
    // D-212: a re-seed is whole or it is not opened.
    #[must_use]
    pub fn unfinished(&self) -> bool {
        self.generation != FIRST_GENERATION && self.marker == Marker::Absent
    }
}

/// The name generation `generation` takes beside `base`.
///
/// Generation 0 *is* `base`: a node that has never been refused keeps the directory
/// configuration gave it, so nothing about an unrefused node's layout changes. Later
/// generations are siblings — `base-g1`, `base-g2` — which is what §12 means by "a fresh
/// engine in a new directory beside the refused one": beside it, in the same parent, and
/// never inside it, since a directory inside the refused one would be inside a directory
/// that is quiesced.
// PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
#[must_use]
pub fn generation_dir(base: &Path, generation: u64) -> PathBuf {
    if generation == FIRST_GENERATION {
        return base.to_path_buf();
    }
    let name = base.file_name().map_or_else(
        || String::from("engine"),
        |name| name.to_string_lossy().into_owned(),
    );
    base.with_file_name(format!("{name}-g{generation}"))
}

/// The generation `name` is of `base`, if it is one of `base`'s at all.
///
/// `base` itself is [`FIRST_GENERATION`]; `base-g<n>` is `n`. A name that is neither —
/// a staging directory, a version directory, anything else the node keeps beside its
/// engine — is not a generation and is `None`, so a listing of a busy parent does not
/// have to be filtered before it gets here.
// PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
#[must_use]
pub fn generation_of(base: &Path, name: &str) -> Option<u64> {
    let base_name = base.file_name()?.to_string_lossy().into_owned();
    if name == base_name {
        return Some(FIRST_GENERATION);
    }
    let rest = name.strip_prefix(&base_name)?.strip_prefix("-g")?;
    // A leading zero would make `-g01` a second name for generation 1, and two names
    // for one generation is exactly what D-041 cannot have.
    if rest.is_empty() || (rest.len() > 1 && rest.starts_with('0')) {
        return None;
    }
    let generation = rest.parse::<u64>().ok()?;
    (generation != FIRST_GENERATION).then_some(generation)
}

/// The directory a start looks at, and whether it may open what is there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartDir {
    /// The directory.
    pub path: PathBuf,
    /// Whether the start is refused before anything there is opened, because a re-seed
    /// built the directory and never finished ([`UNFINISHED_RESEED`]). A directory whose
    /// marker says lost is refused too, by the store's own start, on that marker.
    pub unfinished: bool,
}

/// The directory a start looks at: the newest generation present, or `base` where none is
/// (D-066). The start opens the configured directory as it finds it, and a later one only
/// if the re-seed that built it marked it whole at its end. Whatever else the newest one's
/// marker says, or if it has none, the node is refused again and re-seeds, whatever is
/// left beside it: the refused directory, or nothing, where someone cleared it away.
///
/// [`NodeVariant::OpenNewestEvenIfLost`] is the same choice without the question, which is
/// the way to get this wrong that reads most like a simplification. A node that was refused
/// and crashed inside its re-seed then opens the half-built directory as a store. Its
/// replicas carry no refused mark, so the server votes and leads on state it lost.
///
/// [`NodeVariant::UnfinishedReseedOpened`] is the rule before D-212: the newest directory
/// not marked lost, opened whatever its marker says otherwise. It opens the half-built
/// directory as well, and steps back over one that is marked lost.
// PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
// D-212: a re-seed is whole or it is not opened.
#[must_use]
pub fn start_dir(base: &Path, candidates: &[Candidate], variants: NodeVariants) -> StartDir {
    let whatever = variants.contains(NodeVariant::OpenNewestEvenIfLost);
    let as_before = crate::variant::forced_node(variants).contains(NodeVariant::UnfinishedReseedOpened);
    let newest = candidates
        .iter()
        .filter(|candidate| whatever || !as_before || !candidate.lost())
        .max_by_key(|candidate| candidate.generation);
    StartDir {
        path: newest.map_or_else(|| base.to_path_buf(), |newest| newest.path.clone()),
        unfinished: !whatever && !as_before && newest.is_some_and(Candidate::unfinished),
    }
}

/// The generation a re-seed builds in: one past the highest present, lost or not.
///
/// Counting the lost ones is the whole of D-041 in this module. A refused directory is
/// still there — marked lost, quiesced, never deleted — so its generation is spent, and
/// the next re-seed must step over it rather than into it. A node refused twice in a run
/// therefore goes 0, 1, 2, and generation 1 is never opened again even though nothing
/// live is using it.
///
/// [`NodeVariant::ReuseLostGeneration`] is the alternative that looks equivalent and is
/// not: the lowest generation not in use, which after a second refusal hands back the
/// first refusal's directory, opening fresh a directory that held a store.
// PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
#[must_use]
pub fn next_generation(candidates: &[Candidate], variants: NodeVariants) -> u64 {
    if variants.contains(NodeVariant::ReuseLostGeneration) {
        let mut generation = FIRST_GENERATION;
        while candidates
            .iter()
            .any(|candidate| candidate.generation == generation && !candidate.lost())
        {
            generation += 1;
        }
        return generation;
    }
    candidates
        .iter()
        .map(|candidate| candidate.generation)
        .max()
        .map_or(FIRST_GENERATION, |highest| highest + 1)
}

/// The directory a refused node re-seeds into, given what is beside it.
///
/// [`NodeVariant::ReseedIntoRefusedDir`] re-seeds in place, which is the version D-041
/// exists to forbid: the refused directory is marked lost, and a fresh store opened in
/// it is a store whose directory's marker says its state was lost.
// PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
#[must_use]
pub fn reseed_dir(
    base: &Path,
    refused: &Path,
    candidates: &[Candidate],
    variants: NodeVariants,
) -> PathBuf {
    if variants.contains(NodeVariant::ReseedIntoRefusedDir) {
        return refused.to_path_buf();
    }
    generation_dir(base, next_generation(candidates, variants))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> PathBuf {
        PathBuf::from("/n1/engine")
    }

    fn candidate(generation: u64, marker: Marker) -> Candidate {
        Candidate {
            generation,
            path: generation_dir(&base(), generation),
            marker,
        }
    }

    fn lost(generation: u64) -> Candidate {
        candidate(generation, Marker::Lost("a table is gone".to_owned()))
    }

    fn whole(generation: u64) -> Candidate {
        candidate(generation, Marker::Whole)
    }

    fn unmarked(generation: u64) -> Candidate {
        candidate(generation, Marker::Absent)
    }

    fn correct() -> NodeVariants {
        NodeVariants::correct()
    }

    #[test]
    fn generation_zero_is_the_configured_directory_and_later_ones_are_beside_it() {
        assert_eq!(generation_dir(&base(), 0), PathBuf::from("/n1/engine"));
        assert_eq!(generation_dir(&base(), 1), PathBuf::from("/n1/engine-g1"));
        assert_eq!(generation_dir(&base(), 7), PathBuf::from("/n1/engine-g7"));
        // Beside, never inside: a re-seed directory shares the refused one's parent.
        assert_eq!(
            generation_dir(&base(), 2).parent(),
            base().parent(),
            "a re-seed directory is beside the refused one, not inside it"
        );
    }

    #[test]
    fn a_generation_name_round_trips_and_nothing_else_is_one() {
        for generation in [0, 1, 2, 9, 10, 4096] {
            let dir = generation_dir(&base(), generation);
            let name = dir
                .file_name()
                .expect("a name")
                .to_string_lossy()
                .into_owned();
            assert_eq!(generation_of(&base(), &name), Some(generation));
        }
        // The node's other directories live beside the engine's and are not
        // generations of it.
        for name in [
            "engine-g",
            "engine-g01",
            "engine-gx",
            "engine-staging-1-s2",
            "engine-snap-4-0",
            "engineer",
            "other",
            "",
        ] {
            assert_eq!(
                generation_of(&base(), name),
                None,
                "{name} is not a generation"
            );
        }
    }

    /// What a start does with `present`: the generation it looks at, and whether it is
    /// refused there for a re-seed that never finished.
    fn start(present: &[Candidate], variants: &[NodeVariant]) -> (u64, bool) {
        let dir = start_dir(&base(), present, NodeVariants::of(variants));
        let name = dir
            .path
            .file_name()
            .expect("a name")
            .to_string_lossy()
            .into_owned();
        let generation = generation_of(&base(), &name).expect("one of this node's");
        (generation, dir.unfinished)
    }

    #[test]
    fn a_start_opens_the_newest_directory_and_a_later_one_only_if_it_is_whole() {
        // Nothing yet, and a node that was never refused: the configured directory, opened
        // as it is found, marker or no marker.
        assert_eq!(start(&[], &[]), (0, false));
        assert_eq!(start(&[unmarked(0)], &[]), (0, false));
        // A refusal whose re-seed finished: 0 and 1 are refusals behind the live 2.
        assert_eq!(start(&[lost(0), lost(1), whole(2)], &[]), (2, false));
        // The configured directory marked lost, and no re-seed begun: the store's own start
        // refuses it on the marker, so this decision does not.
        assert_eq!(start(&[lost(0)], &[]), (0, false));
        // A later directory marked lost: the same, and no step back to an older one.
        assert_eq!(start(&[lost(0), whole(1), lost(2)], &[]), (2, false));
        // A crash inside the re-seed (#99): refused, with the lost directory beside it and
        // with that one cleared away.
        assert_eq!(start(&[lost(0), unmarked(1)], &[]), (1, true));
        assert_eq!(start(&[unmarked(1)], &[]), (1, true));
        assert_eq!(start(&[lost(0), lost(1), unmarked(2)], &[]), (2, true));

        // The pairs. Both open the half-built directory as a store, and they differ on a
        // lost one: `OpenNewestEvenIfLost` still looks at the newest, and the rule before
        // D-212 steps back over it.
        for variant in [
            NodeVariant::OpenNewestEvenIfLost,
            NodeVariant::UnfinishedReseedOpened,
        ] {
            assert_eq!(
                start(&[lost(0), unmarked(1)], &[variant]),
                (1, false),
                "{variant} opens what a crash left of a re-seed"
            );
            assert_eq!(start(&[unmarked(1)], &[variant]), (1, false));
        }
        let stepped = [lost(0), whole(1), lost(2)];
        assert_eq!(
            start(&stepped, &[NodeVariant::OpenNewestEvenIfLost]),
            (2, false)
        );
        assert_eq!(
            start(&stepped, &[NodeVariant::UnfinishedReseedOpened]),
            (1, false),
            "the rule before D-212 went back to a directory it had left"
        );
        assert_eq!(
            start(&[lost(0)], &[NodeVariant::UnfinishedReseedOpened]),
            (0, false),
            "nothing but lost ones: the configured directory, which refuses on its marker"
        );
    }

    #[test]
    fn a_reseed_steps_over_every_generation_present_including_the_lost_ones() {
        // One refusal: 0 is lost, the re-seed builds 1.
        let once = [lost(0)];
        assert_eq!(next_generation(&once, correct()), 1);
        assert_eq!(
            reseed_dir(&base(), &generation_dir(&base(), 0), &once, correct()),
            PathBuf::from("/n1/engine-g1")
        );

        // Twice: 0 and 1 are both lost, and the re-seed builds 2 rather than
        // reopening 1. This is the case the variant gets wrong.
        let twice = [lost(0), lost(1)];
        assert_eq!(next_generation(&twice, correct()), 2);
        // And over one a crash left half built (D-212).
        assert_eq!(next_generation(&[lost(0), unmarked(1)], correct()), 2);
        let variant = NodeVariants::of(&[NodeVariant::ReuseLostGeneration]);
        assert_eq!(
            next_generation(&twice, variant),
            0,
            "ReuseLostGeneration hands back a directory a lost store held"
        );
        assert_eq!(
            reseed_dir(&base(), &generation_dir(&base(), 1), &twice, variant),
            PathBuf::from("/n1/engine"),
            "and the directory it hands back is the one D-041 spent first"
        );
    }

    #[test]
    fn the_reseed_never_builds_in_the_refused_directory() {
        let present = [lost(0)];
        let refused = generation_dir(&base(), 0);
        assert_ne!(
            reseed_dir(&base(), &refused, &present, correct()),
            refused,
            "D-041: a directory that held a store never opens fresh"
        );
        let variant = NodeVariants::of(&[NodeVariant::ReseedIntoRefusedDir]);
        assert_eq!(
            reseed_dir(&base(), &refused, &present, variant),
            refused,
            "ReseedIntoRefusedDir re-seeds in place"
        );
    }

    #[test]
    fn a_generation_a_reseed_took_is_never_offered_to_a_later_one() {
        // The run of a node refused three times: every directory it ever opened is
        // distinct, which is the property D-041 asks of the whole run rather than of
        // one refusal.
        let mut present: Vec<Candidate> = vec![unmarked(0)];
        let mut taken: Vec<PathBuf> = vec![generation_dir(&base(), 0)];
        for _ in 0..3 {
            let refused = start_dir(&base(), &present, correct()).path;
            for candidate in &mut present {
                if candidate.path == refused {
                    candidate.marker = Marker::Lost("a table is gone".to_owned());
                }
            }
            let next = reseed_dir(&base(), &refused, &present, correct());
            assert!(
                !taken.contains(&next),
                "{} was opened before",
                next.display()
            );
            taken.push(next.clone());
            present.push(Candidate {
                generation: next_generation(&present, correct()),
                path: next,
                marker: Marker::Whole,
            });
        }
        assert_eq!(taken.len(), 4);
    }
}
