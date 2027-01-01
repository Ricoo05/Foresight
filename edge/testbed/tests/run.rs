use serde_json::Value;
use std::process::Command;

#[test]
fn runs_the_same_schedule_direct_and_proxied() {
    for (site, runtime) in [("thread-pool", "python3"), ("node-db", "node")] {
        let result = Command::new(env!("CARGO_BIN_EXE_foresight-testbed"))
            .args([
                "compare",
                "--site",
                site,
                "--scenario",
                "short-slowdown",
                "--seconds",
                "1",
                "--rate",
                "16",
            ])
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let value: Value = serde_json::from_slice(&result.stdout).unwrap();
        if value.get("skipped").is_some() {
            assert_eq!(
                Command::new(runtime)
                    .arg("--version")
                    .output()
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::NotFound
            );
            eprintln!("{}", value["skipped"]);
            continue;
        }
        let runs = value["runs"].as_array().unwrap();
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[0]["route"], "direct");
        assert_eq!(runs[1]["route"], "passthrough");
        assert_eq!(runs[0]["visits"], runs[1]["visits"]);
        for run in runs {
            assert!(run["answers"].as_u64().unwrap() > 0);
            let outcomes: u64 = ["answers", "errors", "refusals"]
                .iter()
                .map(|name| run[name].as_u64().unwrap())
                .sum();
            assert_eq!(run["arrivals"], outcomes);
            assert_eq!(run["true_capacity"][0]["answers_per_second"], 100.0);
            assert_eq!(run["true_capacity"][1]["service_ms"], 120);
            assert_eq!(run["true_capacity"][2]["service_ms"], 40);
        }
    }
}
