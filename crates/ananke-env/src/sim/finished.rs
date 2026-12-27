//! The trace of a run that is over: read-only, and shared by everyone who reads it
//! (D-NNN).

use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

use super::TraceRecord;

/// The records of a run that is over, as [`Sim::finish`](super::Sim::finish) hands them
/// over. A clone shares the records and copies none of them, so the report of a scenario
/// and what a sweep prints of a panic (D-198) hold the same ones.
///
/// It reads as a slice of records. Nobody can change one, whoever else holds it: a test
/// that wants other records takes a copy (`to_vec`) and makes a trace of that.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Trace(Arc<Vec<TraceRecord>>);

impl Trace {
    /// Whether both are the same records in memory, and not only equal ones.
    #[must_use]
    pub fn shares_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Another trace, with what `change` makes of a copy of these records. This one stays as
    /// it is: a check's test writes a wrong run so, out of a right one.
    #[must_use]
    pub fn with(&self, change: impl FnOnce(&mut Vec<TraceRecord>)) -> Self {
        let mut records = self.to_vec();
        change(&mut records);
        Self::from(records)
    }
}

impl fmt::Debug for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Deref for Trace {
    type Target = [TraceRecord];

    fn deref(&self) -> &[TraceRecord] {
        &self.0
    }
}

impl From<Vec<TraceRecord>> for Trace {
    fn from(mut records: Vec<TraceRecord>) -> Self {
        // A vector that grew one record at a time has room for up to as many again, and this
        // one will not grow any more.
        records.shrink_to_fit();
        Self(Arc::new(records))
    }
}

impl FromIterator<TraceRecord> for Trace {
    fn from_iter<I: IntoIterator<Item = TraceRecord>>(records: I) -> Self {
        Self::from(records.into_iter().collect::<Vec<_>>())
    }
}

impl<'a> IntoIterator for &'a Trace {
    type Item = &'a TraceRecord;
    type IntoIter = std::slice::Iter<'a, TraceRecord>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
