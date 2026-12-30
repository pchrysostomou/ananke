//! The bodies of an order and of its end.
// D-309

use super::*;

#[test]
fn an_order_and_what_it_comes_to_are_read_as_they_were_written() {
    for (code, order) in ORDERS.into_iter().enumerate() {
        for give_up in [None, Some(7)] {
            let asked = Asked { order, give_up };
            let mut bytes = asked.encode().to_vec();
            assert_eq!((bytes.len(), usize::from(bytes[0])), (9, code));
            assert_eq!(Asked::decode(&bytes[..8]), None, "cut off");
            bytes.push(9);
            assert_eq!(Asked::decode(&bytes), Some(asked), "with a byte behind it");
        }
    }
    let told = [
        Told::Founds(5),
        Told::NotFirst(1),
        Told::Member(2, 5),
        Told::OtherFounding(3),
        Told::Held(3, 5),
        Told::TooMany,
        Told::Unknown,
        Told::Waits(2, 3),
    ];
    for (code, told) in told.into_iter().enumerate() {
        let bytes = told.encode();
        assert_eq!((bytes.len(), usize::from(bytes[0])), (17, code));
        assert_eq!(Told::decode(&bytes[..16]), None, "cut off");
        assert_eq!(Told::decode(&bytes), Some(told));
    }
    assert_eq!(Asked::decode(&[4, 0, 0, 0, 0, 0, 0, 0, 0]), None);
    assert_eq!(Told::decode(&[8; 17]), None);
}
