//! What a node does with the order `replace` (ananke#43): what happens goes to the steps of
//! [`mod@super::replacing`], and what they say is done as the steps of a founding are.
//!
//! Only a blank disk takes the order. It is under way until the node's server runs, also behind a start, and
//! until then no other order is taken. One that comes again goes on with the store that was drawn. Where waiting
//! is of no use ([`Waits::ends`]) the order ends as long as nothing is written, and the node is as before it.
//! What is written stays, so from then on the node asks on, whatever it hears.
// D-323

use ananke_env::TraceEvent;

use super::replacing::{Replacing, Waits};
use super::step::{Action, At, EngineSays, State};
use super::{NodeFile, Standing, Told};

/// The order `replace`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Replaces {
    /// The node that it is for, as a person has typed it: with the wrong file that is another one.
    pub node: u64,
    /// The person's word that the lost disk cannot be read any more ([`super::head::Take::gone`]).
    pub gone: bool,
}

impl State {
    /// Whether an order `replace` is under way.
    pub(super) fn replaces(&self) -> bool {
        self.replaces.is_some()
    }

    /// A person's order.
    pub(super) fn replace(&mut self, order: Replaces) -> Vec<Action> {
        let told = if order.node != self.is.node {
            Told::OtherNode(self.is.node)
        } else if let Some((steps, _)) = &mut self.replaces {
            steps.again(order.gone);
            return Vec::new();
        } else if let Some(node) = &self.node {
            match node.standing {
                Standing::Member => Told::Member(node.node, node.cluster),
                // D-324: this one is at a founding.
                Standing::Joining(_) => Told::Founds(node.cluster),
            }
        } else {
            // An `init` that still waits for its answers has written nothing, and the last order counts.
            (self.order, self.question) = (None, None);
            self.heard.clear();
            let steps = Replacing::new(self.is, self.random, order.gone, self.variant);
            self.replaces = Some((steps, None));
            return Vec::new();
        };
        vec![Action::Tell(told)]
    }

    /// A start that finds `joining replace` goes on with it.
    pub(super) fn replace_goes_on(&mut self, node: NodeFile, engine: &EngineSays) -> Vec<Action> {
        let goes = Replacing::goes_on(self.is, node.clone(), engine, self.random, self.variant);
        let (steps, actions) = match goes {
            Ok(goes) => goes,
            Err(why) => return self.end(why),
        };
        (self.replaces, self.node) = (Some((steps, None)), Some(node.clone()));
        let says = self.says("joining", "goes on", Some(&node.started(self.random)));
        let does = self.does_order(actions);
        [says].into_iter().chain(does).collect()
    }

    /// What the order comes to at this moment, for whoever has typed it. Before its first question, and where one has
    /// just ended, nobody can have answered yet, so it names nobody.
    // D-324
    pub(super) fn order_says(&self) -> Told {
        let steps = self.replaces.as_ref().map(|(steps, _)| steps);
        let waits = steps
            .filter(|steps| steps.asks())
            .and_then(Replacing::waits);
        Told::Replaces(steps.is_some_and(|steps| steps.node().is_some()), waits)
    }

    /// A second: what the order waits for, for whoever has typed it, and in the trace where that last said something
    /// else, and then its questions. It is looked at before these, when each answer to the last ones has had a second
    /// to come.
    pub(super) fn order_second(&mut self, fresh: u64) -> Vec<Action> {
        // D-324: that the store is written is said before the first `Take`, which goes out by the answers to what is
        // asked behind this.
        let told = self.order_says();
        let Some((steps, said)) = &mut self.replaces else {
            return Vec::new();
        };
        let waits = steps.waits();
        let mut actions = vec![Action::Tell(told)];
        if let Some(waits) = waits.filter(|waits| *said != Some(*waits)) {
            *said = Some(waits);
            let (why, of, ranges) = waits.parts();
            actions.push(Action::Say(TraceEvent::NodeReplaceWaits {
                node: self.is.node,
                why,
                of,
                ranges,
            }));
        }
        if waits.is_some_and(Waits::ends) && steps.node().is_none() {
            self.replaces = None;
            return actions;
        }
        actions.extend(self.order_hears(|steps| steps.second(fresh)));
        actions
    }

    /// Gives something that has happened to the steps of the order, and does what they say.
    pub(super) fn order_hears(
        &mut self,
        event: impl FnOnce(&mut Replacing) -> Vec<Action>,
    ) -> Vec<Action> {
        let Some((steps, _)) = &mut self.replaces else {
            return Vec::new();
        };
        let actions = event(steps);
        self.does_order(actions)
    }

    /// `NODE` holds the last of what `actions` write once they are done. No engine is whole behind any of them.
    fn does_order(&mut self, actions: Vec<Action>) -> Vec<Action> {
        let written = actions.iter().rev().find_map(|action| match action {
            Action::Write(node) => Some(node.clone()),
            _ => None,
        });
        if let Some(node) = written {
            self.at = At::Doing(node, false);
        }
        actions
    }
}

#[cfg(test)]
#[path = "ordered_tests.rs"]
mod tests;
