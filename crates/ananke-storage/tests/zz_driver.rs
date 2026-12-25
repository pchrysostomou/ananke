//! rf383, never committed: one break at a time, chosen by ZZ, over the tests that should see it.
use std::process::Command;

fn run(zz: u32, args: &str) {
    let more: &[&str] = if zz == 0 {
        &["--", "--show-output"]
    } else {
        &[]
    };
    let out = Command::new("cargo")
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .env("ZZ", zz.to_string())
        .env("ANANKE_SEEDS", "20")
        .args(["test", "--profile", "sweep", "--no-fail-fast"])
        .args(args.split(' '))
        .args(more)
        .output()
        .unwrap();
    let text = [out.stdout, out.stderr].map(|b| String::from_utf8_lossy(&b).into_owned());
    println!("ZZ| break {zz}: {args}: {}", out.status);
    let mut follow = 0;
    for line in text.iter().flat_map(|t| t.lines()) {
        let said = [
            "... FAILED",
            "error[",
            "error:",
            "node 3 compares",
            "wrong tables and",
        ];
        if line.contains("panicked at") {
            follow = 4;
        } else if !said.iter().any(|s| line.contains(s))
            && !["test result", "ZT|", "TAKES| drawn", "TAKES| boundary"]
                .iter()
                .any(|s| line.starts_with(s))
            && follow == 0
        {
            continue;
        }
        follow = follow.max(1) - 1;
        println!("ZZ|   {}", line.chars().take(420).collect::<String>());
    }
}

#[test]
fn zz_breaks() {
    let storage = "-p ananke-storage --test engine --test sst";
    let raft = "-p ananke-raft --test retaken --test snapshot";
    let shard = "-p ananke-shard --lib install::tests::takes";
    let node = "-p ananke-sim --test node seed_1684";
    let sweeps = "-p ananke-sim --test engine";
    for args in [storage, raft, shard, node] {
        run(0, args);
    }
    for (zz, args) in [
        (1, storage),
        (2, storage),
        (2, shard),
        (3, storage),
        (3, shard),
        (4, storage),
        (5, storage),
        (6, storage),
        (8, raft),
        (15, raft),
        (7, node),
        (14, node),
        (10, node),
        (10, shard),
        (12, shard),
        (13, node),
        (4, sweeps),
        (6, sweeps),
    ] {
        run(zz, args);
    }
}
