//! Node 3 comes back on a copy of its disk from before its last start, and node 2 is to say so, whatever it has asked before
//! and whichever answer is missing (ananke#534).

use super::*;

/// The first start of node 3, the one that the copy has forgotten, and the one on the copy.
const STARTS: [(u64, u32); 3] = [(1, 10), (2, 20), (2, 30)];

/// Node `id` behind this start.
fn behind(id: u64, (count, random): (u64, u32)) -> Book {
    let mut is = is(Standing::Member, Variant::Correct);
    is.node.run = Run { count, random };
    (is.node.node, is.node.store, is.listen) = (id, 100 + id, place(id));
    Book::new(is, 1000 * id)
}

/// Node 3 asks node 2, and hears the answer.
fn asks_two(two: &mut Book, three: &Book, now: Instant) {
    let verdict = two.judge(place(3), &three.head(Kind::Ask, 0), &ask(9), now);
    assert!(matches!(verdict, Verdict::Answer(Kind::Here, ..)));
}

/// The number under which node 2 asks node 3 now.
fn asked_now(two: &mut Book, now: Instant) -> Option<u64> {
    let asked = two.questions(now);
    asked
        .into_iter()
        .find(|(at, _)| *at == place(3))
        .map(|(_, number)| number)
}

/// Node 3 answers the question of this number.
fn answers(two: &mut Book, three: &Book, number: u64, now: Instant) {
    let (head, here) = (
        three.head(Kind::Here, 102),
        three.here(number, CLUSTER, now),
    );
    two.judge(place(3), &head, &here.encode(), now);
}

fn second(number: u64) -> Instant {
    Instant::ZERO + Duration::from_secs(number)
}

/// Node 2 as it is once node 3 has answered its first question, or has not, and has started again since.
fn two(answered: bool) -> Book {
    let (mut two, three) = (behind(2, (1, 7)), behind(3, STARTS[0]));
    asks_two(&mut two, &three, second(1));
    let number = asked_now(&mut two, second(1)).expect("it asks at its start");
    if answered {
        answers(&mut two, &three, number, second(1));
        assert_eq!(asked_now(&mut two, second(2)), None, "they agree");
    }
    asks_two(&mut two, &behind(3, STARTS[1]), second(2));
    two
}

/// The order of the issue: the question from before the last start is open yet. The answer to it fits what node 2 knew
/// then, and gives a doubt again. So the next question has the last start in it, and the answer to that one tells. An
/// answer to the first number that comes late says nothing.
// D-311
#[test]
fn an_older_copy_is_named_though_an_earlier_question_is_open() {
    let (mut two, copy) = (two(false), behind(3, STARTS[2]));
    asks_two(&mut two, &copy, second(3));
    let first = asked_now(&mut two, second(3)).expect("it asks on");
    answers(&mut two, &copy, first, second(3));
    assert!(
        two.older.is_empty(),
        "the answer fits what it knew at first"
    );
    let next = asked_now(&mut two, second(4)).expect("the doubt is there again");
    assert_ne!(next, first, "another question");
    answers(&mut two, &copy, first, second(4));
    assert!(two.older.is_empty(), "a late answer to the first question");
    answers(&mut two, &copy, next, second(4));
    assert_eq!(two.older.len(), 1, "it is named");
}

/// Node 3 holds its first answer back, as it does until it has written where node 2 is, and sends nothing more of its own.
/// So node 2 asks it again.
// D-311, D-314
#[test]
fn an_older_copy_is_named_though_it_holds_its_first_answer_back() {
    let (mut two, copy) = (two(true), behind(3, STARTS[2]));
    asks_two(&mut two, &copy, second(3));
    assert!(
        asked_now(&mut two, second(3)).is_some(),
        "the doubt is asked"
    );
    let again = asked_now(&mut two, second(4)).expect("asked again, since no answer came");
    answers(&mut two, &copy, again, second(4));
    assert_eq!(two.older.len(), 1, "it is named");
    assert_eq!(asked_now(&mut two, second(5)), None, "and asked no more");
}

/// Where nobody answers, node 2 asks for ten seconds.
#[test]
fn a_doubt_that_nobody_answers_ends() {
    let (mut two, copy) = (two(true), behind(3, STARTS[2]));
    asks_two(&mut two, &copy, second(3));
    let asked = (3..30).filter(|at| asked_now(&mut two, second(*at)).is_some());
    assert_eq!(asked.count(), 10, "one question a second");
}
