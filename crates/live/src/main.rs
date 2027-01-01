use foresight::{api, api::Site, demo::Demo, feed::Source, proxy::Proxy, steer::Steering};
use foresight_engine::{MILLI, Mode, Policy, SECOND, Settings, Spread, World};
use std::error::Error;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;

const HELP: &str = "\
Foresight steers a live system away from overload collapse.

  foresight [options]           run the live demo and its page
    --port <n>                  page address, default 7070
    --generated                 use generated traffic instead of Wikipedia's feed
    --seed <n>                  seed for generated traffic and service times

  foresight protect <site>...   protect a website of your own, learning as it goes
    <site>                      such as http://localhost:3000; repeat for each replica
    --listen <address>          where visitors connect, default 127.0.0.1:8080
    --port <n>                  its live page, on this computer only, default 7070

  foresight proxy [options]     protect a service you can describe in numbers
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
            describe(args).await
        }
        Some("protect") => {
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

async fn describe(mut args: Args) -> Result<(), Box<dyn Error>> {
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
    serve(proxy, upstreams, &listen, Some(world), None).await
}

/// "http://localhost:3000" as "localhost:3000".
fn site(text: &str) -> Result<String, String> {
    let wrong = || format!("{text} should look like http://localhost:3000");
    if text.starts_with("https://") {
        return Err(format!("{text}: sites over HTTPS are not supported yet"));
    }
    let rest = text.strip_prefix("http://").unwrap_or(text);
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    let parsed: hyper::http::uri::Authority = rest.parse().map_err(|_| wrong())?;
    if parsed.host().is_empty() || rest.contains('@') {
        return Err(wrong());
    }
    match parsed.port_u16() {
        Some(0) => Err(wrong()),
        Some(_) => Ok(rest.to_string()),
        // A port that is present but unreadable, such as 99999.
        None if parsed.as_str().len() != parsed.host().len() => Err(wrong()),
        None => Ok(format!("{rest}:80")),
    }
}

async fn protect(mut args: Args) -> Result<(), Box<dyn Error>> {
    let listen = args.text("--listen")?.unwrap_or("127.0.0.1:8080".into());
    let port = args.number("--port")?.unwrap_or(7070);
    let (options, sites): (Vec<_>, Vec<_>) = args.0.into_iter().partition(|a| a.starts_with('-'));
    Args(options).done()?;
    if sites.is_empty() {
        return Err("which site? For example: foresight protect http://localhost:3000".into());
    }
    let names = sites.clone();
    let sites = sites
        .iter()
        .map(|s| site(s))
        .collect::<Result<Vec<_>, _>>()?;
    if sites.contains(&listen) {
        return Err(
            format!("{listen} is the site itself, so visitors need another address").into(),
        );
    }
    let proxy = Proxy::learning(sites.len() as u32);
    println!("Learning what the site can do. Nothing is limited until that is known.");
    serve(proxy, sites, &listen, None, Some((port, names))).await
}

/// Put the proxy in front of the replicas until told to stop.
async fn serve(
    proxy: std::sync::Arc<Proxy>,
    upstreams: Vec<String>,
    listen: &str,
    normal: Option<World>,
    page: Option<(u16, Vec<String>)>,
) -> Result<(), Box<dyn Error>> {
    for upstream in upstreams {
        proxy.add_replica(upstream, false);
    }
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|e| format!("{listen}: {e}"))?;
    let address = listener.local_addr()?;
    // Both addresses must be free before anything starts.
    let page = match page {
        Some((port, names)) => {
            let page = TcpListener::bind(("127.0.0.1", port))
                .await
                .map_err(|e| format!("the page's port {port}: {e}, choose another with --port"))?;
            Some((page, names))
        }
        None => None,
    };
    println!("Listening on http://{address}");
    // An overloaded site can be slow to accept a connection without being gone.
    let (every, patience) = (Duration::from_secs(1), Duration::from_secs(3));
    tokio::spawn(proxy.clone().probe(every, patience));
    let settings = Settings {
        max_extra: 0,
        ..Settings::default()
    };
    let steering = Steering::start(&proxy, settings, normal.as_ref(), 1);
    if let Some((listener, names)) = page {
        let port = listener.local_addr()?.port();
        let site = Site {
            proxy: proxy.clone(),
            steering: steering.clone(),
            at: names,
            listen: address.to_string(),
        };
        println!("Watch it at http://127.0.0.1:{port}");
        let router = api::site_router(site, port);
        tokio::spawn(async move { axum::serve(listener, router).await });
    }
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

#[cfg(test)]
mod tests {
    use super::site;

    #[test]
    fn sites_are_read_the_way_people_write_them() {
        for (text, want) in [
            ("http://localhost:3000", "localhost:3000"),
            ("http://localhost:3000/", "localhost:3000"),
            ("localhost:3000", "localhost:3000"),
            ("http://example.com", "example.com:80"),
            ("http://[::1]:3000", "[::1]:3000"),
            ("http://[::1]", "[::1]:80"),
        ] {
            assert_eq!(site(text).as_deref(), Ok(want), "{text}");
        }
        for bad in [
            "",
            "http://",
            "https://example.com",
            "http://a b",
            "http://me:secret@example.com",
            "http://example.com:99999",
            "http://example.com:0",
            "http://example.com/shop",
            "ftp://example.com",
        ] {
            assert!(site(bad).is_err(), "{bad}");
        }
    }
}
