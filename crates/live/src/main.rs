use foresight::{api, demo::Demo, feed::Source, proxy::Proxy, steer::Steering};
use foresight_engine::{MILLI, Mode, Policy, SECOND, Settings, Spread, World};
use std::error::Error;
use tokio::net::TcpListener;
use tokio::sync::watch;

const HELP: &str = "\
Foresight steers a live system away from overload collapse.

  foresight [options]           run the live demo and its page
    --port <n>                  page address, default 7070
    --generated                 use generated traffic instead of Wikipedia's feed
    --seed <n>                  seed for generated traffic and service times

  foresight proxy [options]     protect a service of your own
    --listen <address>          default 127.0.0.1:8080
    --upstream <host:port>      a replica; repeat for each one
    --slots <n>                 requests one replica handles at once
    --service-ms <n>            usual time to handle a request
    --rate <n>                  usual requests a second
    --timeout-ms <n>            how long clients wait, default 1000
    --retries <n>               retries clients make, default 3
";

fn main() {
    // Each request holds several sockets, far beyond the usual default.
    let _ = rlimit::increase_nofile_limit(16_384);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("start the runtime");
    let result = runtime.block_on(start(std::env::args().skip(1).collect()));
    runtime.shutdown_background();
    if let Err(error) = result {
        eprintln!("foresight: {error}");
        std::process::exit(1);
    }
}

struct Args(Vec<String>);

impl Args {
    fn flag(&mut self, name: &str) -> bool {
        let found = self.0.iter().position(|a| a == name);
        found.map(|i| self.0.remove(i)).is_some()
    }

    fn text(&mut self, name: &str) -> Result<Option<String>, String> {
        let Some(i) = self.0.iter().position(|a| a == name) else {
            return Ok(None);
        };
        if i + 1 >= self.0.len() {
            return Err(format!("{name} needs a value"));
        }
        self.0.remove(i);
        Ok(Some(self.0.remove(i)))
    }

    fn number<T: std::str::FromStr>(&mut self, name: &str) -> Result<Option<T>, String> {
        let Some(text) = self.text(name)? else {
            return Ok(None);
        };
        text.parse()
            .map(Some)
            .map_err(|_| format!("{name} cannot be {text:?}"))
    }

    fn done(self) -> Result<(), String> {
        self.0
            .first()
            .map_or(Ok(()), |a| Err(format!("unknown option {a:?}, try --help")))
    }
}

async fn start(args: Vec<String>) -> Result<(), Box<dyn Error>> {
    let mut args = Args(args);
    if args.flag("--help") || args.flag("-h") {
        print!("{HELP}");
        return Ok(());
    }
    match args.0.first().map(String::as_str) {
        Some("proxy") => {
            args.0.remove(0);
            protect(args).await
        }
        _ => show(args).await,
    }
}

async fn show(mut args: Args) -> Result<(), Box<dyn Error>> {
    let port = args.number("--port")?.unwrap_or(7070);
    let seed = args.number("--seed")?.unwrap_or(1);
    let source = if args.flag("--generated") {
        Source::Generated
    } else {
        Source::Wikipedia
    };
    args.done()?;
    let listener = TcpListener::bind(("127.0.0.1", port))
        .await
        .map_err(|e| format!("port {port}: {e}"))?;
    let port = listener.local_addr()?.port();
    let demo = Demo::start(source, seed).await?;
    println!("Foresight is running at http://127.0.0.1:{port}");
    let server = axum::serve(listener, api::router(demo, port));
    tokio::select! {
        result = server => result?,
        _ = tokio::signal::ctrl_c() => {}
    }
    Ok(())
}

async fn protect(mut args: Args) -> Result<(), Box<dyn Error>> {
    let listen = args.text("--listen")?.unwrap_or("127.0.0.1:8080".into());
    let mut upstreams = Vec::new();
    while let Some(upstream) = args.text("--upstream")? {
        let address = upstream
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_string();
        let parsed = address.parse::<hyper::http::uri::Authority>();
        if !parsed.is_ok_and(|a| a.port().is_some()) {
            return Err(format!("--upstream {upstream} should look like 10.0.0.5:8000").into());
        }
        upstreams.push(address);
    }
    let needed = |name: &str| format!("{name} is required, try --help");
    if upstreams.is_empty() {
        return Err(needed("--upstream").into());
    }
    let world = World {
        arrival_rate: args.number("--rate")?.ok_or_else(|| needed("--rate"))?,
        service_mean: u64::from(
            args.number::<u32>("--service-ms")?
                .ok_or_else(|| needed("--service-ms"))?,
        ) * MILLI,
        spread: Spread::LogNormal(0.5),
        replicas: upstreams.len() as u32,
        slots_per_replica: args.number("--slots")?.ok_or_else(|| needed("--slots"))?,
        queue_per_replica: 10_000,
        client_timeout: u64::from(args.number::<u32>("--timeout-ms")?.unwrap_or(1000)) * MILLI,
        max_retries: args.number("--retries")?.unwrap_or(3),
        retry_chance: 1.0,
        backoff: 100 * MILLI,
        boot_time: 30 * SECOND,
    };
    args.done()?;
    let sane = [
        ("--slots", (1..=100_000).contains(&world.slots_per_replica)),
        (
            "--service-ms",
            (MILLI..=600 * SECOND).contains(&world.service_mean),
        ),
        (
            "--timeout-ms",
            (MILLI..=600 * SECOND).contains(&world.client_timeout),
        ),
        ("--rate", (0.0..=1e6).contains(&world.arrival_rate)),
        ("--retries", world.max_retries <= 20),
    ];
    if let Some((name, _)) = sane.iter().find(|s| !s.1) {
        return Err(format!("{name} is outside the range Foresight can work with").into());
    }
    let proxy = Proxy::new(world, Policy::default());
    for upstream in upstreams {
        proxy.add_replica(upstream, false);
    }
    let listener = TcpListener::bind(&listen)
        .await
        .map_err(|e| format!("{listen}: {e}"))?;
    println!("Listening on http://{}", listener.local_addr()?);
    tokio::spawn(proxy.clone().probe());
    let settings = Settings {
        max_extra: 0,
        ..Settings::default()
    };
    let steering = Steering::start(&proxy, settings, &world, 1);
    let reporter = tokio::spawn(report(proxy.clone(), steering));
    let (stop, stopping) = watch::channel(false);
    let server = tokio::spawn(proxy.serve(listener, stopping));
    tokio::signal::ctrl_c().await?;
    println!("Finishing requests in progress");
    let _ = stop.send(true);
    server.await?;
    reporter.abort();
    Ok(())
}

/// Print a line whenever the setting or the mode changes.
async fn report(proxy: std::sync::Arc<Proxy>, steering: std::sync::Arc<Steering>) {
    let mut last = None;
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let Some(plan) = steering.plan() else {
            continue;
        };
        let now = (plan.decision.policy, steering.mode().0);
        if last == Some(now) {
            continue;
        }
        last = Some(now);
        let (p, mode) = now;
        let retries = p
            .retry_percent
            .map_or("any retries".into(), |r| format!("retries up to {r}%"));
        let limit = p
            .inflight_limit
            .map_or("no limit inside".into(), |l| format!("at most {l} inside"));
        let who = if mode == Mode::Steering {
            "Steering"
        } else {
            "Fixed limits"
        };
        let collapse = plan.decision.futures[0].collapses_at;
        let why = collapse.map_or(String::new(), |t| {
            format!(", because doing nothing fails in {} s", t / SECOND)
        });
        println!(
            "{who}: {retries}, {limit}{why}. {} inside now.",
            proxy.inflight()
        );
    }
}
