"""Demonstrate that specific small regressions fail the intended test."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent
# Test a changed copy. No failing version is ever written into the checkout.
CASES = [
    ("headers.rs", 'headers.remove("keep-alive");', "",
     "http", "forwarding_and_hop_headers"),
    ("headers.rs", 'if secure { "https" } else { "http" }',
     'if secure { "http" } else { "https" }',
     "http", "forwarding_and_hop_headers"),
    ("upstream.rs", "destination(site, path)?",
     "destination(site, PathAndQuery::from_static(\"/\"))?",
     "http", "passes_path_and_headers_before_body_and_reuses_connection"),
    ("door.rs", "pending::<()>().await;", "return;",
     "door", "losing_sender_keeps_accepting"),
]


def run(work, suite, name, mutated):
    result = subprocess.run(
        ["cargo", "test", "--locked", "-p", "foresight-wire", "--test", suite, name, "--", "--exact"],
        cwd=work, env={**os.environ, "CARGO_TARGET_DIR": str(ROOT / "target")},
        capture_output=True, text=True, timeout=240,
    )
    marker = "FAILED" if mutated else "ok"
    if (result.returncode != (101 if mutated else 0)
            or f"test {name} ... {marker}" not in result.stdout):
        raise RuntimeError(f"Expected {marker} for {name}\n{result.stdout}\n{result.stderr}")


def main():
    (ROOT / "target").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=ROOT / "target") as folder:
        work = Path(folder)
        for name in ["Cargo.toml", "Cargo.lock"]:
            shutil.copy(ROOT / name, work)
        for name in ["wire", "testbed"]:
            shutil.copytree(ROOT / name, work / name)
        for suite, name in sorted({(suite, name) for _, _, _, suite, name in CASES}):
            run(work, suite, name, False)
        for source, old, new, suite, name in CASES:
            path = work / "wire" / "src" / source
            original = path.read_text()
            if original.count(old) != 1:
                raise ValueError(f"Expected one occurrence of {old!r} in {source}")
            path.write_text(original.replace(old, new))
            run(work, suite, name, True)
            print(f"{name} caught {source} change to {old!r}", flush=True)
            path.write_text(original)


if __name__ == "__main__":
    main()
