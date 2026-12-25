//! Never committed: seed 4088's one write, message by message, and how often a range's every
//! write after the heal was lost on the way.
use std::collections::{BTreeMap, BTreeSet};

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variants;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, sweep};

fn ms(at: Instant) -> f64 {
    at.as_nanos() as f64 / 1e6
}

/// Seed 4088's messages of the client that sent the write, from the write on.
#[test]
fn n_messages_4088() {
    let report = membership::run_on(Cluster::Node, 4_088, Variants::correct());
    let heal = ms(report.last_heal);
    let mut ids = BTreeSet::new();
    let mut from_node = None;
    let mut armed = false;
    for record in &report.records {
        let since = ms(record.at) - heal;
        if !(2_120.0..=2_400.0).contains(&since) {
            continue;
        }
        let text = format!("{:?}", record.event);
        match &record.event {
            TraceEvent::ClientSend { client, seq, .. } if *client == 8_589_934_613 && *seq == 152 => {
                armed = true;
                println!("N|{since:.2}|{text:.200}");
            }
            TraceEvent::MessageSent { id, from, .. } if armed && from_node.is_none() => {
                from_node = Some(*from);
                ids.insert(*id);
                println!("N|{since:.2}|sent {id:?} by {from:?}|{text:.260}");
                armed = false;
            }
            TraceEvent::MessageDelivered { id, .. } | TraceEvent::MessageDropped { id, .. } if ids.contains(id) => {
                println!("N|{since:.2}|{text:.260}");
            }
            TraceEvent::ClientInvoke { client, .. } | TraceEvent::ClientReturn { client, .. } | TraceEvent::ClientSend { client, .. } if (8_589_934_613..=8_589_934_614).contains(client) => {
                println!("N|{since:.2}|{text:.200}");
            }
            _ => {}
        }
    }
}

/// What came of each range's writes after the last heal: how many were asked, how many of them
/// reached a server, how many were done.
fn asked(from: u64, count: u64) {
    let rows = sweep(count, |step| {
        let seed = from + step;
        let report = membership::run_on(Cluster::Node, seed, Variants::correct());
        let key_range = Cluster::Node.key_range();
        let heal = report.last_heal;
        let end = report.records.last().map_or(heal, |r| r.at);
        let mut writes: BTreeMap<(u64, u64), (u64, Instant)> = BTreeMap::new();
        let mut done: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut sent: BTreeMap<_, (u64, u64)> = BTreeMap::new();
        let mut heard: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut now_sending: Option<(u64, u64)> = None;
        for record in report.records.iter().filter(|r| r.at >= heal) {
            match &record.event {
                TraceEvent::ClientInvoke { client, seq, op } if op.is_write() => {
                    writes.insert((*client, *seq), (key_range(op.key()), record.at));
                }
                TraceEvent::ClientSend { client, invoked, .. } => now_sending = Some((*client, *invoked)),
                TraceEvent::MessageSent { id, .. } => {
                    if let Some(key) = now_sending.take() {
                        sent.insert(*id, key);
                    }
                }
                TraceEvent::MessageDelivered { id, .. } => {
                    if let Some(key) = sent.get(id) {
                        heard.insert(*key);
                    }
                }
                TraceEvent::ClientReturn { client, seq, .. } => {
                    done.insert((*client, *seq));
                }
                _ => {}
            }
        }
        let mut by: BTreeMap<u64, (usize, usize, usize, f64)> = BTreeMap::new();
        for (key, (range, called)) in &writes {
            let row = by.entry(*range).or_insert((0, 0, 0, f64::MAX));
            row.0 += 1;
            row.1 += usize::from(heard.contains(key));
            row.2 += usize::from(done.contains(key));
            row.3 = row.3.min(ms(end) - ms(*called));
        }
        (seed, report.uniform(), report.check().err(), by)
    });
    let mut table: BTreeMap<(usize, usize), usize> = BTreeMap::new();
    for (seed, uniform, verdict, by) in &rows {
        if !uniform {
            continue;
        }
        for (range, (asked, heard, done, left)) in by {
            if *done == 0 {
                *table.entry((*asked, *heard)).or_default() += 1;
                println!("NONE DONE|seed {seed}|range {range}|asked {asked}|heard by a server {heard}|the first called {left:.0} ms before the end|{:.150}", verdict.as_deref().unwrap_or("passes"));
            }
        }
        if let Some(why) = verdict {
            println!("FAILS|seed {seed}|{why:.230}");
        }
    }
    println!("TABLE|{from}..{}|(asked, heard) of ranges with no write done after the heal: {table:?}", from + count);
}

#[test]
fn n_asked_0() {
    asked(0, 5_000);
}

#[test]
fn n_asked_1() {
    asked(5_000, 5_000);
}

#[test]
fn n_asked_2() {
    asked(10_000, 5_000);
}

#[test]
fn n_asked_3() {
    asked(15_000, 5_000);
}

#[test]
fn n_asked_4() {
    asked(20_000, 5_000);
}

#[test]
fn n_asked_5() {
    asked(25_000, 5_000);
}
