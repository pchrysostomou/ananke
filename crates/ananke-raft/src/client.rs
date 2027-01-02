//! What clients and servers say to each other (RAFT.md §3): a request carries a
//! [`Command`] and a response its outcome, or the leader to try instead. Requests
//! and responses share the servers' socket with the protocol's frames and are told
//! apart by the first byte: [`REQUEST_TAG`] and [`RESPONSE_TAG`] sit above every
//! [`Message`](crate::message::Message) tag.
//!
//! A request is `tag | client: u64 | seq: u64 | command`, a response `tag | client |
//! seq | reply: u8 | fields`, everything little-endian. The client and sequence
//! number identify the operation, so a late or duplicated response for an earlier
//! operation is recognised and ignored.
//!
//! A server answers a request in one of four ways: with the command's outcome once
//! the entry it became is applied; with [`Reply::NotLeader`] at once when it is not
//! the leader; with [`Reply::RangeMismatch`] when the key is not the named range's to
//! serve, at receipt, at a read's serving or at apply (SHARD.md §3), carrying the
//! descriptors the node holds for the key as bytes this crate does not read — a range
//! is the range layer's to name (SHARD.md, Q40), and a one-group server never answers
//! this; or never, when the entry it proposed did not commit under its leadership and
//! no leader after it carried the entry to commit. The client that hears nothing does
//! not resend a write: the entry may yet commit, and a second copy would be a second
//! write. It abandons the operation as pending (RAFT.md §4) and continues as a new
//! process. Exactly-once retries need client sessions (thesis §6.3), which are
//! deferred (issue #21). A delivery of a write that a replica answered `RangeMismatch`
//! did not take effect, and the write is sent again under a fresh sequence number
//! (SHARD.md §3), unless a node with no replica of the range had refused it before, when
//! it waits as below; another delivery of it may have taken effect (Q10, issue #327). One
//! a node with no replica of the range answered so did not take effect either. The write
//! is then sent again, under the same number and to the same range only, if every send of
//! that number so far was refused by such a node. Otherwise it sends nothing more, waits
//! out its deadline for its outcome, and is abandoned as pending if none comes. With
//! nothing to wait for, it is abandoned at once when the key has moved to another range or
//! every server has refused it (D-195).

use std::io;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use moirae_trace::Json;

use crate::apply::{Command, Outcome, SplitRefusal};
use crate::types::ServerId;

/// The first byte of a request.
pub const REQUEST_TAG: u8 = 0x40;
/// The first byte of a response.
pub const RESPONSE_TAG: u8 = 0x41;

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

/// A client's request: apply `command` and tell me the outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    /// The client process.
    pub client: u64,
    /// The operation's number within the process.
    pub seq: u64,
    /// The command.
    pub command: Command,
}

/// What a server answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// The command was applied with this outcome.
    Outcome(Outcome),
    /// This server is not the leader; try `leader` if it knows one.
    NotLeader {
        /// The leader, if known.
        leader: Option<ServerId>,
    },
    /// The key is not the named range's to serve here (SHARD.md §3): refused at
    /// receipt, at a read's serving or at apply, and never taken effect.
    // D-097: `RangeMismatch` beside `NotLeader` (SHARD.md §11, raft 5).
    RangeMismatch {
        /// The descriptors the node holds whose span contains the key, each encoded
        /// by the range layer (`ananke_shard::descriptor::RangeDescriptor`): a
        /// replica's own first. A node with no replica of the range carries none of
        /// the range's own, and often nothing; what the client does then is the module
        /// doc's rule (D-195).
        descriptors: Vec<Bytes>,
    },
}

/// A server's response to a [`Request`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Response {
    /// The client process the request named.
    pub client: u64,
    /// The operation's number the request named.
    pub seq: u64,
    /// The answer.
    pub reply: Reply,
}

/// Whether a payload is a client request or response rather than a protocol frame.
#[must_use]
pub fn is_client(payload: &[u8]) -> bool {
    matches!(payload.first(), Some(&REQUEST_TAG | &RESPONSE_TAG))
}

fn header(bytes: &mut Bytes, tag: u8) -> io::Result<(u64, u64)> {
    if bytes.len() < 17 {
        return Err(bad("client packet too short"));
    }
    if bytes.get_u8() != tag {
        return Err(bad("client packet tag"));
    }
    Ok((bytes.get_u64_le(), bytes.get_u64_le()))
}

fn put_bytes(out: &mut BytesMut, bytes: &[u8]) {
    out.put_u32_le(u32::try_from(bytes.len()).expect("length fits u32"));
    out.put_slice(bytes);
}

fn get_bytes(rest: &mut Bytes) -> io::Result<Bytes> {
    if rest.len() < 4 {
        return Err(bad("client packet torn"));
    }
    let len = rest.get_u32_le() as usize;
    if rest.len() < len {
        return Err(bad("client packet torn"));
    }
    Ok(rest.split_to(len))
}

impl Request {
    /// The wire form.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(48);
        out.put_u8(REQUEST_TAG);
        out.put_u64_le(self.client);
        out.put_u64_le(self.seq);
        out.put_slice(&self.command.encode());
        out.freeze()
    }

    /// Parses a request.
    ///
    /// # Errors
    ///
    /// `InvalidData` for anything [`encode`](Self::encode) did not produce.
    pub fn decode(mut bytes: Bytes) -> io::Result<Self> {
        let (client, seq) = header(&mut bytes, REQUEST_TAG)?;
        let command = Command::decode(bytes)?;
        Ok(Self {
            client,
            seq,
            command,
        })
    }
}

impl Response {
    /// The wire form.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(32);
        out.put_u8(RESPONSE_TAG);
        out.put_u64_le(self.client);
        out.put_u64_le(self.seq);
        match &self.reply {
            Reply::Outcome(Outcome::Done) => out.put_u8(0),
            Reply::Outcome(Outcome::Swapped(swapped)) => {
                out.put_u8(1);
                out.put_u8(u8::from(*swapped));
            }
            Reply::Outcome(Outcome::Value(value)) => {
                out.put_u8(2);
                match value {
                    Some(value) => {
                        out.put_u8(1);
                        put_bytes(&mut out, value);
                    }
                    None => out.put_u8(0),
                }
            }
            Reply::Outcome(Outcome::Refused(reason)) => {
                out.put_u8(5);
                out.put_u8(reason.code());
            }
            Reply::NotLeader { leader } => {
                out.put_u8(3);
                out.put_u64_le(leader.map_or(u64::MAX, |l| l.0));
            }
            Reply::RangeMismatch { descriptors } => {
                out.put_u8(4);
                out.put_u16_le(u16::try_from(descriptors.len()).expect("descriptors fit u16"));
                for descriptor in descriptors {
                    put_bytes(&mut out, descriptor);
                }
            }
        }
        out.freeze()
    }

    /// Parses a response.
    ///
    /// # Errors
    ///
    /// `InvalidData` for anything [`encode`](Self::encode) did not produce.
    pub fn decode(mut bytes: Bytes) -> io::Result<Self> {
        let (client, seq) = header(&mut bytes, RESPONSE_TAG)?;
        if bytes.is_empty() {
            return Err(bad("client packet torn"));
        }
        let reply = match bytes.get_u8() {
            0 => Reply::Outcome(Outcome::Done),
            1 => {
                if bytes.is_empty() {
                    return Err(bad("client packet torn"));
                }
                Reply::Outcome(Outcome::Swapped(bytes.get_u8() != 0))
            }
            2 => {
                if bytes.is_empty() {
                    return Err(bad("client packet torn"));
                }
                let value = match bytes.get_u8() {
                    0 => None,
                    1 => Some(get_bytes(&mut bytes)?),
                    _ => return Err(bad("client packet malformed")),
                };
                Reply::Outcome(Outcome::Value(value))
            }
            5 => {
                if bytes.is_empty() {
                    return Err(bad("client packet torn"));
                }
                let reason = SplitRefusal::from_code(bytes.get_u8())
                    .ok_or_else(|| bad("client packet malformed"))?;
                Reply::Outcome(Outcome::Refused(reason))
            }
            3 => {
                if bytes.len() < 8 {
                    return Err(bad("client packet torn"));
                }
                let leader = match bytes.get_u64_le() {
                    u64::MAX => None,
                    id => Some(ServerId(id)),
                };
                Reply::NotLeader { leader }
            }
            4 => {
                if bytes.len() < 2 {
                    return Err(bad("client packet torn"));
                }
                let count = bytes.get_u16_le();
                let mut descriptors = Vec::with_capacity(usize::from(count));
                for _ in 0..count {
                    descriptors.push(get_bytes(&mut bytes)?);
                }
                Reply::RangeMismatch { descriptors }
            }
            _ => return Err(bad("client packet malformed")),
        };
        if !bytes.is_empty() {
            return Err(bad("client packet has trailing bytes"));
        }
        Ok(Self { client, seq, reply })
    }
}

fn int(v: u64) -> Json {
    i64::try_from(v).map_or_else(|_| Json::Str(v.to_string()), Json::Int)
}

fn text(bytes: &[u8]) -> Json {
    Json::str(&String::from_utf8_lossy(bytes))
}

/// The studio's view of a client packet, `client.request` or `client.response`
/// with the client, the sequence number and the operation or the reply; `None` for
/// a payload that is not one, and `client.malformed` for one that does not decode.
#[must_use]
pub fn studio(payload: &[u8]) -> Option<Json> {
    if !is_client(payload) {
        return None;
    }
    let bytes = Bytes::copy_from_slice(payload);
    let malformed = || {
        Json::obj(vec![
            ("type", Json::str("client.malformed")),
            ("len", int(payload.len() as u64)),
        ])
    };
    Some(if payload[0] == REQUEST_TAG {
        let Ok(request) = Request::decode(bytes) else {
            return Some(malformed());
        };
        let op = match &request.command {
            Command::Put { .. } => "put",
            Command::Delete { .. } => "delete",
            Command::Cas { .. } => "cas",
            Command::Get { .. } => "get",
            Command::Transfer { .. } => "transfer",
            Command::Change { .. } => "change",
            Command::MetaUpdate { .. } => "meta-update",
            Command::Lookup { .. } => "lookup",
            Command::Refill { .. } => "refill",
            Command::Split { .. } => "split",
            Command::AddNode { .. } => "add-node",
            Command::RemoveNode { .. } => "remove-node",
            Command::LookupNode { .. } => "lookup-node",
            Command::DescribeRange => "describe-range",
            Command::ProbeReplica => "probe-replica",
            Command::NodeSummary => "node-summary",
            Command::WriteAt { .. } => "write-at",
            Command::MoveReplica { .. } => "move-replica",
            Command::MergeBegin { .. } => "merge-begin",
            Command::Subsume { .. } => "subsume",
            Command::Merge { .. } => "merge",
            Command::MergeAbort { .. } => "merge-abort",
            Command::Unfreeze { .. } => "unfreeze",
            Command::RequestMerge { .. } => "request-merge",
            Command::MergeStatus { .. } => "merge-status",
        };
        let mut fields = vec![
            ("type", Json::str("client.request")),
            ("client", int(request.client)),
            ("seq", int(request.seq)),
            ("op", Json::str(op)),
        ];
        match &request.command {
            Command::AddNode {
                node,
                address,
                replaces,
                ..
            }
            | Command::RemoveNode {
                node,
                address,
                replaces,
            } => {
                fields.push(("node", int(*node)));
                fields.push(("address", text(address)));
                if let Some(count) = replaces {
                    fields.push(("replaces", int(*count)));
                }
                // D-330
                if let Command::AddNode {
                    store: Some((count, store)),
                    ..
                } = &request.command
                {
                    fields.push(("count", int(*count)));
                    fields.push(("store", Json::str(&format!("{store:016x}"))));
                }
            }
            Command::MoveReplica {
                generation,
                from,
                to,
            } => {
                fields.extend([
                    ("generation", int(*generation)),
                    ("from", int(*from)),
                    ("to", int(*to)),
                ]);
            }
            Command::LookupNode { node } => fields.push(("node", int(*node))),
            // A merge's packet names its attempt, by the names of the trace's records.
            Command::MergeBegin {
                right,
                right_generation,
                ..
            } => fields.extend([
                ("right", int(*right)),
                ("rightGeneration", int(*right_generation)),
            ]),
            Command::Subsume {
                into,
                begun,
                right_generation,
                ..
            } => fields.extend([
                ("into", int(*into)),
                ("begun", int(*begun)),
                ("rightGeneration", int(*right_generation)),
            ]),
            Command::Merge {
                begun, right_index, ..
            } => fields.extend([("begun", int(*begun)), ("rightIndex", int(*right_index))]),
            Command::MergeAbort { right, begun } => {
                fields.extend([("right", int(*right)), ("begun", int(*begun))]);
            }
            Command::Unfreeze { from, begun, index } => fields.extend([
                ("from", int(*from)),
                ("begun", int(*begun)),
                ("subsumed", int(*index)),
            ]),
            Command::RequestMerge { right } => fields.push(("right", int(*right))),
            Command::MergeStatus { left, begun } => {
                fields.extend([("left", int(*left)), ("begun", int(*begun))]);
            }
            Command::Transfer { to } => fields.push(("to", int(*to))),
            Command::MetaUpdate { descriptors } => {
                fields.push(("descriptors", int(descriptors.len() as u64)));
            }
            Command::Lookup { key } => fields.push(("about", text(key))),
            Command::Change { voters } => fields.push((
                "voters",
                Json::Array(voters.iter().map(|&v| int(v)).collect()),
            )),
            command => {
                if let Some(key) = command.key() {
                    fields.push(("key", text(key)));
                }
            }
        }
        Json::obj(fields)
    } else {
        let Ok(response) = Response::decode(bytes) else {
            return Some(malformed());
        };
        let mut fields = vec![
            ("type", Json::str("client.response")),
            ("client", int(response.client)),
            ("seq", int(response.seq)),
        ];
        match &response.reply {
            Reply::Outcome(Outcome::Done) => fields.push(("reply", Json::str("done"))),
            Reply::Outcome(Outcome::Refused(reason)) => {
                fields.push(("reply", Json::str("refused")));
                fields.push(("reason", Json::str(reason.name())));
            }
            Reply::Outcome(Outcome::Swapped(swapped)) => {
                fields.push(("reply", Json::str("swapped")));
                fields.push(("swapped", Json::Bool(*swapped)));
            }
            Reply::Outcome(Outcome::Value(value)) => {
                fields.push(("reply", Json::str("value")));
                fields.push(("value", value.as_ref().map_or(Json::Null, |v| text(v))));
            }
            Reply::NotLeader { leader } => {
                fields.push(("reply", Json::str("not-leader")));
                fields.push(("leader", leader.map_or(Json::Null, |l| int(l.0))));
            }
            Reply::RangeMismatch { descriptors } => {
                fields.push(("reply", Json::str("range-mismatch")));
                fields.push(("descriptors", int(descriptors.len() as u64)));
            }
        }
        Json::obj(fields)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_and_responses_round_trip_and_torn_ones_are_refused() {
        let request = Request {
            client: 7 << 32 | 2,
            seq: 9,
            command: Command::Cas {
                key: Bytes::from_static(b"k"),
                expect: None,
                value: Bytes::from_static(b"v"),
            },
        };
        let bytes = request.encode();
        assert!(is_client(&bytes));
        assert_eq!(Request::decode(bytes.clone()).unwrap(), request);
        for cut in 0..bytes.len() {
            assert!(Request::decode(bytes.slice(..cut)).is_err(), "cut at {cut}");
        }
        let replies = [
            Reply::Outcome(Outcome::Done),
            Reply::Outcome(Outcome::Swapped(true)),
            Reply::Outcome(Outcome::Value(None)),
            Reply::Outcome(Outcome::Refused(SplitRefusal::NoRangeId)),
            Reply::Outcome(Outcome::Refused(SplitRefusal::KeyOutsideSpan)),
            Reply::Outcome(Outcome::Refused(SplitRefusal::SplitOpen)),
            Reply::Outcome(Outcome::Value(Some(Bytes::from_static(b"v")))),
            Reply::NotLeader { leader: None },
            Reply::NotLeader {
                leader: Some(ServerId(3)),
            },
            Reply::RangeMismatch {
                descriptors: Vec::new(),
            },
            Reply::RangeMismatch {
                descriptors: vec![Bytes::from_static(b"d1"), Bytes::from_static(b"")],
            },
        ];
        for reply in replies {
            let response = Response {
                client: 1,
                seq: 2,
                reply,
            };
            let bytes = response.encode();
            assert!(is_client(&bytes));
            assert_eq!(Response::decode(bytes.clone()).unwrap(), response);
            for cut in 0..bytes.len() {
                assert!(
                    Response::decode(bytes.slice(..cut)).is_err(),
                    "{response:?} cut at {cut}"
                );
            }
        }
        assert!(Request::decode(Bytes::from_static(b"\x01garbage")).is_err());
    }

    /// Each command of a merge has a name of its own in the studio, and its line names the
    /// attempt as far as the packet does.
    // D-240
    #[test]
    fn the_studio_names_each_command_of_a_merge_and_its_attempt() {
        let key = || Bytes::from_static(b"k");
        let seen = [
            Command::MergeBegin {
                right: 3,
                right_generation: 6,
                boundary: key(),
                voters: vec![1, 2, 3],
            },
            Command::Subsume {
                into: 2,
                into_start: key(),
                begun: 40,
                right_generation: 6,
                voters: vec![1, 2, 3],
            },
            Command::Merge {
                right: key(),
                begun: 40,
                right_index: 17,
            },
            Command::MergeAbort {
                right: 3,
                begun: 40,
            },
            Command::Unfreeze {
                from: 2,
                begun: 40,
                index: 17,
            },
            Command::RequestMerge { right: 3 },
            Command::MergeStatus { left: 2, begun: 40 },
        ]
        .map(|command| {
            let request = Request {
                client: 1,
                seq: 2,
                command,
            };
            let json = studio(&request.encode()).unwrap().to_json().unwrap();
            let (_, own) = json.split_once("\"seq\":2,").expect("the packet's fields");
            own.to_owned()
        });
        assert_eq!(
            seen,
            [
                r#""op":"merge-begin","right":3,"rightGeneration":6}"#,
                r#""op":"subsume","into":2,"begun":40,"rightGeneration":6}"#,
                r#""op":"merge","begun":40,"rightIndex":17}"#,
                r#""op":"merge-abort","right":3,"begun":40}"#,
                r#""op":"unfreeze","from":2,"begun":40,"subsumed":17}"#,
                r#""op":"request-merge","right":3}"#,
                r#""op":"merge-status","left":2,"begun":40}"#,
            ]
        );
    }

    #[test]
    fn the_studio_sees_client_packets_and_nothing_else() {
        let request = Request {
            client: 1,
            seq: 2,
            command: Command::Get {
                key: Bytes::from_static(b"key"),
            },
        };
        let json = studio(&request.encode()).unwrap().to_json().unwrap();
        assert!(json.contains("client.request"), "{json}");
        assert!(json.contains("\"get\""), "{json}");
        let response = Response {
            client: 1,
            seq: 2,
            reply: Reply::NotLeader {
                leader: Some(ServerId(2)),
            },
        };
        let json = studio(&response.encode()).unwrap().to_json().unwrap();
        assert!(json.contains("not-leader"), "{json}");
        assert!(studio(b"\x01not a client packet").is_none());
        let json = studio(&[REQUEST_TAG, 1, 2]).unwrap().to_json().unwrap();
        assert!(json.contains("client.malformed"), "{json}");
    }
}
