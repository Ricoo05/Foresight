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
            assert_eq!(run["capacity_changes"][0]["answers_per_second"], 100.0);
            assert_eq!(run["true_capacity"].as_array().unwrap().len(), 2);
            assert_eq!(run["true_capacity"][0]["requests_per_second"], 100.0);
            assert_eq!(run["true_capacity"][1]["at_seconds"], 0.5);
            assert_eq!(run["capacity_changes"][1]["service_ms"], 120);
            assert_eq!(run["capacity_changes"][2]["service_ms"], 40);
        }
    }
}

#[test]
fn two_real_replicas_restart_one_at_a_time() {
    let result = Command::new(env!("CARGO_BIN_EXE_foresight-testbed"))
        .args([
            "run",
            "--site",
            "cpu",
            "--scenario",
            "deploy",
            "--seconds",
            "2",
            "--rate",
            "10",
        ])
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    let capacity: Vec<_> = value["capacity_changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["requests_per_second"].as_f64().unwrap())
        .collect();
    assert_eq!(capacity, [100.0, 50.0, 100.0, 50.0, 100.0]);
    assert!(value["answers"].as_u64().unwrap() > 0);
}
