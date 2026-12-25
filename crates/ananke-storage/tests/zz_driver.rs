//! rf383, never committed: one break at a time, chosen by ZZ, over the tests that should see it.
use std::process::Command;

fn run(zz: u32, zb: &str, args: &str) {
    let more: &[&str] = if zz == 0 {
        &["--", "--show-output"]
    } else {
        &[]
    };
    let out = Command::new("cargo")
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .env("ZZ", zz.to_string())
        .env("ANANKE_SEEDS", "20")
        .env("ZB", zb)
        .args(["test", "--profile", "sweep", "--no-fail-fast"])
        .args(args.split(' '))
        .args(more)
        .output()
        .unwrap();
    let text = [out.stdout, out.stderr].map(|b| String::from_utf8_lossy(&b).into_owned());
    println!("ZZ| break {zz}, mode {zb}: {args}: {}", out.status);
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
            && ![
                "test result",
                "ZT|",
                "TAKES| drawn",
                "TAKES| boundary",
                "test install",
            ]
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
    let shard = "-p ananke-shard --lib install::tests::takes";
    for zz in [0, 21, 22] {
        for zb in ["0", "1", "2"] {
            run(zz, zb, shard);
        }
    }
}
