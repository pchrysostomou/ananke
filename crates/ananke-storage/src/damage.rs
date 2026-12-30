//! What the engine takes for damage of a store, as against an error of the disk (D-304).
//!
//! An open can fail for two reasons. What is on the disk is not what was written there: a hole in
//! the log, a file that a manifest names and that is not there, a checksum or a form that is wrong.
//! Or an operation failed: a file may not be opened at this moment, the process has no descriptor
//! left, one read gave an error. The first says that the store lost state. The second says nothing
//! of the store, which can be whole at the next open. Whoever gives up a store for an error asks
//! [`is_damage`] first.
//!
//! Damage is told by its type and not by [`io::ErrorKind::InvalidData`], which the errors here carry
//! as well: a disk or a change to come can give that kind for something else. An error of a type that is
//! not named here is no damage. So whoever adds a kind of damage and forgets this file costs a start
//! of the store, and not the store.

use std::io;

use crate::engine::OpenRefused;
use crate::wal::{HeadGap, LogDamaged};

/// Bytes that were read and are not what was written: a checksum, a length, an order or a form is
/// wrong.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Malformed(String);

impl Malformed {
    /// The error that says it, of the kind `InvalidData`. For bytes that were read, and never for a
    /// read that failed.
    #[must_use]
    pub fn error(what: &str) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidData, Self(what.to_owned()))
    }
}

impl std::fmt::Display for Malformed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Malformed {}

/// Whether the engine recognised what `error` says as damage of what is on the disk: an
/// [`OpenRefused`], a [`HeadGap`], a [`LogDamaged`] or something [`Malformed`]. Every other error is
/// one of the disk or of the process, and leaves open what the store holds.
#[must_use]
pub fn is_damage(error: &io::Error) -> bool {
    error.get_ref().is_some_and(|inner| {
        inner.is::<OpenRefused>()
            || inner.is::<HeadGap>()
            || inner.is::<LogDamaged>()
            || inner.is::<Malformed>()
    })
}
