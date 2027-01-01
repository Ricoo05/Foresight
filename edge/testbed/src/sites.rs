use std::{
    fmt, io,
    net::{SocketAddr, TcpListener},
    process::Stdio,
    time::Duration,
};

use bytes::Bytes;
use foresight_wire::{Body, BoxError, Door, Site, Upstream, passthrough};
use http::{Request, Response};
use http_body_util::{BodyExt, Empty};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpStream,
    process::{Child, Command},
    sync::watch,
    task::JoinHandle,
    time::{sleep, timeout},
};

#[derive(Debug, Clone, Copy)]
pub enum Kind {
    Python,
    Node,
}

impl Kind {
    pub fn parse(value: &str) -> Result<Self, BoxError> {
        match value {
            "thread-pool" => Ok(Self::Python),
            "node-db" => Ok(Self::Node),
            _ => Err(format!("unknown site {value}").into()),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Python => "thread-pool",
            Self::Node => "node-db",
        }
    }
}

#[derive(Debug)]
pub struct MissingRuntime(&'static str);

impl fmt::Display for MissingRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "skipping site because {} is missing", self.0)
    }
}
impl std::error::Error for MissingRuntime {}

#[derive(Clone, Copy)]
pub struct Capacity {
    pub limit: u32,
    pub ms: u32,
    pub mode: &'static str,
}

impl Capacity {
    pub fn normal() -> Self {
        Self {
            limit: 4,
            ms: 40,
            mode: "ok",
        }
    }

    pub fn point(self, at: f64) -> Value {
        json!({
            "at_seconds": at, "slots": self.limit, "service_ms": self.ms, "mode": self.mode,
            "answers_per_second": if self.mode == "ok" {
                1000.0 * self.limit as f64 / self.ms as f64
            } else { 0.0 }
        })
    }
}

// All requests, including control traffic and proxy forwarding, cross this
// boundary. Never accept a hostname that can resolve differently on reuse.
#[derive(Clone)]
pub struct Target {
    site: Site,
    visitor: Option<usize>,
}

impl Target {
    pub fn with_visitor(mut self, visitor: usize) -> Self {
        self.visitor = Some(visitor);
        self
    }

    fn identify(&self, request: &mut Request<Body>) {
        let Some(visitor) = self.visitor else { return };
        let headers = request.headers_mut();
        headers.insert(
            "user-agent",
            http::HeaderValue::from_static("TestbedBrowser/1.0"),
        );
        // One in five visitors shares an office address and browser with no session cookie.
        if !visitor.is_multiple_of(5) {
            headers.insert("cookie", format!("session={visitor}").parse().unwrap());
        }
    }

    fn local(addr: SocketAddr) -> Result<Self, BoxError> {
        if !addr.ip().is_loopback() || addr.port() == 0 {
            return Err(format!("refusing non-loopback or zero-port target {addr}").into());
        }
        Ok(Self {
            site: format!("http://{addr}").parse()?,
            visitor: None,
        })
    }

    pub async fn get(&self, client: &Upstream, path: &str) -> Result<Response<Body>, BoxError> {
        let mut req = Request::get(path)
            .header("host", self.site.host_header())
            .body(Empty::<Bytes>::new().map_err(Into::into).boxed_unsync())?;
        self.identify(&mut req);
        Ok(client.send(&self.site, req).await?)
    }
}

pub struct Replica {
    child: Child,
    pub target: Target,
}

impl Replica {
    pub async fn launch(kind: Kind, port: u16) -> Result<Self, BoxError> {
        let (runtime, flag, code) = match kind {
            Kind::Python => ("python3", "-c", include_str!("../sites/pool.py")),
            Kind::Node => ("node", "-e", include_str!("../sites/node.js")),
        };
        let mut child = Command::new(runtime)
            .args([flag, code, &port.to_string()])
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|err| -> BoxError {
                if err.kind() == io::ErrorKind::NotFound {
                    Box::new(MissingRuntime(runtime))
                } else {
                    Box::new(err)
                }
            })?;
        let mut line = String::new();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        timeout(Duration::from_secs(5), stdout.read_line(&mut line)).await??;
        let port: u16 = line
            .trim()
            .parse()
            .map_err(|_| format!("{runtime} site did not report a port"))?;
        let target = Target::local(([127, 0, 0, 1], port).into())?;
        Ok(Self { child, target })
    }

    pub async fn configure(&self, client: &Upstream, state: Capacity) -> Result<(), BoxError> {
        let path = format!(
            "/__control?limit={}&ms={}&mode={}",
            state.limit, state.ms, state.mode
        );
        let response = timeout(Duration::from_secs(2), self.target.get(client, &path)).await??;
        if !response.status().is_success() {
            return Err("site rejected a control change".into());
        }
        response.into_body().collect().await?;
        Ok(())
    }

    pub fn check(&mut self) -> Result<(), BoxError> {
        check(&mut self.child, "site")
    }

    pub async fn stop(mut self) -> io::Result<()> {
        self.child.kill().await
    }
}

fn check(child: &mut Child, name: &str) -> Result<(), BoxError> {
    if let Some(status) = child.try_wait()? {
        return Err(format!("{name} exited early with {status}").into());
    }
    Ok(())
}

enum Guard {
    Direct,
    Pass(watch::Sender<bool>, JoinHandle<()>),
    Proxy(Child),
}

pub struct Front {
    pub name: &'static str,
    pub target: Target,
    guard: Guard,
}

impl Front {
    pub async fn open(route: &str, site: Target, client: &Upstream) -> Result<Self, BoxError> {
        match route {
            "direct" => Ok(Self {
                name: "direct",
                target: site,
                guard: Guard::Direct,
            }),
            "passthrough" => {
                let door = Door::open("127.0.0.1:0", None).await?;
                let target = Target::local(door.local_addr())?;
                let (stop, rx) = watch::channel(false);
                let upstream = client.clone();
                let task = tokio::spawn(door.serve(
                    move |visit| passthrough(visit, upstream.clone(), site.site.clone()),
                    rx,
                ));
                Ok(Self {
                    name: "passthrough",
                    target,
                    guard: Guard::Pass(stop, task),
                })
            }
            template => {
                let listen = TcpListener::bind("127.0.0.1:0")?;
                let page = TcpListener::bind("127.0.0.1:0")?;
                let addr = listen.local_addr()?;
                let page_port = page.local_addr()?.port().to_string();
                let target = Target::local(addr)?;
                if !(template.contains("{site}") && template.contains("{listen}")) {
                    return Err("proxy command must include {site} and {listen}".into());
                }
                let args = shell_words::split(template)?
                    .into_iter()
                    .map(|arg| {
                        arg.replace("{site}", &format!("http://{}", site.site.authority()))
                            .replace("{listen}", &addr.to_string())
                            .replace("{page}", &page_port)
                    })
                    .collect::<Vec<_>>();
                // Start the program directly so we can reap it on every exit path.
                drop((listen, page));
                let mut child = Command::new(&args[0])
                    .args(&args[1..])
                    .kill_on_drop(true)
                    .stdout(Stdio::null())
                    .spawn()?;
                timeout(Duration::from_secs(10), async {
                    loop {
                        check(&mut child, "proxy")?;
                        if TcpStream::connect(addr).await.is_ok() {
                            break Ok::<_, BoxError>(());
                        }
                        sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .map_err(|_| "proxy did not start within 10 seconds")??;
                Ok(Self {
                    name: "proxy",
                    target,
                    guard: Guard::Proxy(child),
                })
            }
        }
    }

    pub async fn stop(self) -> Result<(), BoxError> {
        match self.guard {
            Guard::Direct => {}
            Guard::Pass(stop, task) => {
                stop.send_replace(true);
                task.await?;
            }
            Guard::Proxy(mut child) => {
                check(&mut child, "proxy")?;
                child.kill().await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn controls_reach_the_site_even_when_workers_hang() -> Result<(), BoxError> {
        for kind in [Kind::Python, Kind::Node] {
            let site = match Replica::launch(kind, 0).await {
                Err(error) if error.is::<MissingRuntime>() => {
                    eprintln!("{error}");
                    continue;
                }
                site => site?,
            };
            let client = Upstream::new(Default::default());
            let mut state = Capacity {
                mode: "hung",
                limit: 1,
                ms: 20,
            };
            site.configure(&client, state).await?;
            let target = site.target.clone();
            let waiting = target.get(&client, "/");
            tokio::pin!(waiting);
            assert!(
                timeout(Duration::from_millis(80), &mut waiting)
                    .await
                    .is_err()
            );
            state.mode = "fail";
            site.configure(&client, state).await?;
            assert_eq!(
                timeout(Duration::from_secs(2), waiting).await??.status(),
                500
            );
            state.mode = "ok";
            site.configure(&client, state).await?;
            assert_eq!(site.target.get(&client, "/").await?.status(), 200);
            site.stop().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn refreshes_keep_identity_and_office_visitors_share_it() -> Result<(), BoxError> {
        let door = Door::open("127.0.0.1:0", None).await?;
        let addr = door.local_addr();
        let target = Target::local(addr)?;
        let (stop, rx) = watch::channel(false);
        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(door.serve(
            move |v| {
                sent.send(v.request.headers().clone()).unwrap();
                async { Response::new(Empty::<Bytes>::new().map_err(Into::into).boxed_unsync()) }
            },
            rx,
        ));
        let client = Upstream::new(Default::default());
        for visitor in [1, 1, 2, 5, 10] {
            target
                .clone()
                .with_visitor(visitor)
                .get(&client, "/")
                .await?;
        }
        let mut identities = vec![];
        for _ in 0..5 {
            let h = received.try_recv()?;
            assert!(h.contains_key("user-agent"));
            assert!(!h.contains_key("x-request-id"));
            identities.push((h["user-agent"].clone(), h.get("cookie").cloned()));
        }
        assert_eq!(identities[0], identities[1]);
        assert_ne!(identities[0], identities[2]);
        assert_eq!(identities[3], identities[4]);
        assert!(identities[3].1.is_none());
        stop.send(true)?;
        server.await?;
        Ok(())
    }

    #[test]
    fn refuses_all_non_loopback_targets() {
        for addr in [
            "0.0.0.0:80",
            "10.0.0.1:80",
            "192.0.2.1:80",
            "[::]:80",
            "[::ffff:192.0.2.1]:80",
            "127.0.0.1:0",
        ] {
            assert!(Target::local(addr.parse().unwrap()).is_err());
        }
        for addr in ["127.0.0.1:80", "[::1]:80"] {
            assert!(Target::local(addr.parse().unwrap()).is_ok());
        }
    }
}
