//! Where traffic comes from: edits happening on Wikipedia right now, or a
//! generator with the same average pace.

use foresight_engine::draw::{Purpose, exponential, uniform};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

const URL: &str = "https://stream.wikimedia.org/v2/stream/recentchange";
/// Wikimedia asks automated clients to identify the software.
const AGENT: &str = concat!("foresight-demo/", env!("CARGO_PKG_VERSION"));
/// Roughly how many edits a second the wikis see together.
pub const USUAL_PACE: f64 = 22.0;
const LONGEST_LINE: usize = 1 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Wikipedia,
    Generated,
}

pub struct Edit {
    pub site: Box<str>,
}

pub struct Feed {
    wanted: Mutex<Source>,
    last_edit: Mutex<Option<Instant>>,
    seed: u64,
    made: AtomicU64,
}

impl Feed {
    pub fn new(wanted: Source, seed: u64) -> Self {
        Self {
            wanted: Mutex::new(wanted),
            last_edit: Mutex::new(None),
            seed,
            made: AtomicU64::new(0),
        }
    }

    pub fn wanted(&self) -> Source {
        *self.wanted.lock().expect("never poisoned")
    }

    pub fn want(&self, source: Source) {
        *self.wanted.lock().expect("never poisoned") = source;
    }

    /// The source in use. Generated traffic fills in while Wikipedia is silent.
    pub fn actual(&self) -> Source {
        let last = *self.last_edit.lock().expect("never poisoned");
        let fresh = last.is_some_and(|t| t.elapsed() < Duration::from_secs(5));
        if self.wanted() == Source::Wikipedia && fresh {
            Source::Wikipedia
        } else {
            Source::Generated
        }
    }

    pub async fn generate(&self, out: mpsc::Sender<Edit>) {
        let mut next = tokio::time::Instant::now();
        loop {
            let u = uniform(
                self.seed,
                Purpose::Arrival,
                self.made.fetch_add(1, Ordering::Relaxed),
                0,
            );
            next += Duration::from_secs_f64(exponential(u, 1.0 / USUAL_PACE));
            tokio::time::sleep_until(next).await;
            if self.actual() == Source::Generated
                && out
                    .send(Edit {
                        site: "generated".into(),
                    })
                    .await
                    .is_err()
            {
                return;
            }
        }
    }

    pub async fn listen(&self, out: mpsc::Sender<Edit>) {
        let client = reqwest::Client::builder()
            .user_agent(AGENT)
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(15))
            .build();
        let Ok(client) = client else { return };
        let mut wait = Duration::from_secs(1);
        loop {
            if self.wanted() == Source::Generated {
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
            let began = Instant::now();
            if self.read(&client, &out).await.is_none() {
                return;
            }
            wait = if began.elapsed() > Duration::from_secs(30) {
                Duration::from_secs(1)
            } else {
                (wait * 2).min(Duration::from_secs(30))
            };
            tokio::time::sleep(wait).await;
        }
    }

    /// Read until the connection ends. Returns nothing when nobody is listening.
    async fn read(&self, client: &reqwest::Client, out: &mpsc::Sender<Edit>) -> Option<()> {
        let request = client
            .get(URL)
            .header("accept", "text/event-stream")
            .send()
            .await;
        let Ok(response) = request.and_then(|r| r.error_for_status()) else {
            return Some(());
        };
        let mut stream = response.bytes_stream();
        let mut lines = Lines::default();
        while let Some(Ok(chunk)) = stream.next().await {
            if self.wanted() == Source::Generated {
                return Some(());
            }
            for line in lines.push(&chunk) {
                if let Some(edit) = parse(&line) {
                    *self.last_edit.lock().expect("never poisoned") = Some(Instant::now());
                    // If requests cannot keep up, old edits are not worth keeping.
                    if let Err(mpsc::error::TrySendError::Closed(_)) = out.try_send(edit) {
                        return None;
                    }
                }
            }
        }
        Some(())
    }
}

/// Splits a byte stream into lines, dropping any that are absurdly long.
#[derive(Default)]
struct Lines {
    partial: Vec<u8>,
    skipping: bool,
}

impl Lines {
    fn push(&mut self, chunk: &[u8]) -> Vec<Vec<u8>> {
        let mut done = Vec::new();
        let mut parts = chunk.split(|b| *b == b'\n').peekable();
        while let Some(part) = parts.next() {
            if !self.skipping {
                self.partial.extend_from_slice(part);
                if self.partial.len() > LONGEST_LINE {
                    self.partial = Vec::new();
                    self.skipping = true;
                }
            }
            if parts.peek().is_some() {
                if !self.skipping {
                    done.push(std::mem::take(&mut self.partial));
                }
                self.skipping = false;
            }
        }
        done
    }
}

fn parse(line: &[u8]) -> Option<Edit> {
    #[derive(Deserialize)]
    struct Change {
        #[serde(rename = "type")]
        kind: String,
        meta: Meta,
    }
    #[derive(Deserialize)]
    struct Meta {
        domain: String,
    }
    let change: Change = serde_json::from_slice(line.strip_prefix(b"data:")?).ok()?;
    let site = change.meta.domain;
    let plain = site.len() <= 64
        && site
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-');
    let counts = matches!(change.kind.as_str(), "edit" | "new") && plain && site != "canary";
    counts.then(|| Edit {
        site: site.trim_start_matches("www.").into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const EDIT: &str =
        r#"data: {"type":"edit","title":"A\nB","meta":{"domain":"www.wikidata.org","id":"x"}}"#;

    #[test]
    fn lines_survive_any_split() {
        let text = format!(":ok\n\nevent: message\n{EDIT}\r\n\n{EDIT}\n");
        for size in 1..text.len() {
            let mut lines = Lines::default();
            let edits: Vec<Edit> = text
                .as_bytes()
                .chunks(size)
                .flat_map(|c| lines.push(c))
                .filter_map(|l| parse(&l))
                .collect();
            assert_eq!(edits.len(), 2, "chunks of {size}");
            assert!(edits.iter().all(|e| &*e.site == "wikidata.org"));
        }
    }

    #[test]
    fn endless_lines_are_dropped_and_reading_continues() {
        let mut lines = Lines::default();
        for _ in 0..40 {
            assert!(lines.push(&[b'x'; 100_000]).is_empty());
            assert!(lines.partial.len() <= LONGEST_LINE);
        }
        assert_eq!(lines.push(b"tail\nnext\n"), vec![b"next".to_vec()]);
    }

    #[test]
    fn anything_but_an_edit_is_ignored() {
        for text in [
            "",
            "data:",
            "data: {",
            "data: null",
            "data: []",
            "event: message",
            "id: [{}]",
            r#"data: {"type":"log","meta":{"domain":"en.wikipedia.org"}}"#,
            r#"data: {"type":"edit","meta":{"domain":"canary"}}"#,
            r#"data: {"type":"edit","meta":{"domain":"<script>"}}"#,
            r#"data: {"type":"edit","meta":{}}"#,
        ] {
            assert!(parse(text.as_bytes()).is_none(), "{text}");
        }
        assert!(parse(b"data: \xff\xfe").is_none());
    }
}
