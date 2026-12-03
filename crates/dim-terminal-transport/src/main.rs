mod proxy;
mod streams;
use rutis::{
    Ctx,
    host::{CtxHost, FiberState},
};
use rutis_bridge::{
    Close, LocalId, PeerId, Session,
    channel::{ChannelError, Closer, Sender},
    pipe,
};
use std::{io, path::PathBuf, sync::Arc};

struct ShareEndpoint(PathBuf);

impl rutis::host::DynPlugin for ShareEndpoint {
    fn name(&self) -> &str {
        "terminal-transport"
    }
    fn apply<'a>(
        &'a self,
        ctx: &'a Ctx,
    ) -> rutis::host::BoxFuture<'a, Result<rutis::host::Effect, rutis::Error>> {
        Box::pin(async move {
            ctx.provide(streams::TerminalTransport::new(self.0.clone()))?;
            Ok(rutis::host::Effect::Done)
        })
    }
}

struct PipeEnd;
impl Closer for PipeEnd {
    fn close(&self, _: Close) {}
}

struct LinkSender {
    pipe: Box<dyn Sender>,
    max_message: usize,
}

impl Sender for LinkSender {
    fn send(&mut self, message: &[u8]) -> Result<(), ChannelError> {
        if message.len() > self.max_message {
            return Err(ChannelError::Closed {
                reason: "negotiated link message limit exceeded".into(),
            });
        }
        self.pipe.send(message)
    }

    fn max_message(&self) -> Option<usize> {
        Some(self.max_message)
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("{e}");
        std::process::exit(1)
    }
}
type Error = Box<dyn std::error::Error + Send + Sync>;
async fn run() -> Result<(), Error> {
    let mut args = std::env::args_os().skip(1);
    let mode = args.next().ok_or("missing terminal transport role")?;
    let target = PathBuf::from(args.next().ok_or("missing endpoint")?);
    if mode == "mobile-app-server" && args.next().is_none() {
        return Ok(streams::serve_mobile_app_server(&target).await?);
    }
    if mode == "discover"
        || mode == "announce"
        || mode == "link"
        || mode == "tailnet"
        || mode == "rcp"
    {
        return run_rows(&target, &mode, args).await;
    }
    let root = Ctx::root()?;
    let serving = mode == "serve";
    if serving {
        root.plugin(ShareEndpoint(target.clone())).await?;
    } else if mode != "connect" {
        return Err("unknown terminal role".into());
    }
    root.provide(LocalId(PeerId::new(if serving {
        "dim-sharing"
    } else {
        "dim-terminal"
    })?))?;
    let ready = if serving {
        None
    } else {
        Some(PathBuf::from(args.next().ok_or("missing readiness path")?))
    };
    let mut channel = pipe::framed(io::stdin(), io::stdout(), Arc::new(PipeEnd));
    if let Some(flag) = args.next() {
        if flag != "--max-message" {
            return Err("unknown terminal option".into());
        }
        let limit = args
            .next()
            .and_then(|v| v.to_str()?.parse::<std::num::NonZeroUsize>().ok())
            .ok_or("invalid link message limit")?;
        if args.next().is_some() {
            return Err("unexpected terminal argument".into());
        }
        channel.sender = Box::new(LinkSender {
            pipe: channel.sender,
            max_message: limit.get().min(pipe::MAX_MESSAGE),
        });
    }
    let greeted = Session::handshake(&root, channel).await?;
    if greeted.id()
        != if serving {
            "dim-terminal"
        } else {
            "dim-sharing"
        }
    {
        return Err("unexpected terminal peer".into());
    }
    let session = root.plugin(greeted);
    (&session).await?;
    let mut state = session.watch();
    let closed = state.wait_for(|s| matches!(s.state, FiberState::Disposed | FiberState::Failed));
    if let Some(ready) = ready {
        let connect = async {
            let service = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                let key = rutis_bridge::session::host_key("terminalTransport");
                loop {
                    if let Some(service) = root.get_at(&key) {
                        return service;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await?;
            proxy::serve(service, &target, &ready).await
        };
        tokio::select! {
            _ = closed => {},
            result = connect => result?,
        }
    } else {
        let _ = closed.await;
    }
    root.shutdown().await?;
    Ok(())
}

async fn run_rows(
    path: &std::path::Path,
    mode: &std::ffi::OsStr,
    mut services: impl Iterator<Item = std::ffi::OsString>,
) -> Result<(), Error> {
    use rutis_host::{config::HostConfig, host::Host};
    let config = HostConfig::read(path)?;
    let host = Host::start(&config).await?;
    let run = async {
        host.start_rows(config.rows()).await?;
        if mode == "link" {
            report_link(&host).await?;
        } else if mode == "tailnet" || mode == "rcp" {
            #[derive(serde::Serialize)]
            #[serde(tag = "phase", rename_all = "lowercase")]
            enum Status {
                Mounted,
                Failed {
                    #[serde(rename = "lastError")]
                    error: String,
                },
            }
            let ready = wait_for_rows(&host).await;
            let status = match &ready {
                Ok(()) => Status::Mounted,
                Err(e) => Status::Failed {
                    error: e.to_string(),
                },
            };
            println!("{}", serde_json::to_string(&status)?);
            ready?;
            let session = if mode == "tailnet" {
                "tailnetSession"
            } else {
                "rcpDevice"
            };
            let root = host.root();
            let ended = rutis_bridge::session::call_service::<()>(&root, session, "wait", ());
            if mode == "tailnet"
                && let Some(name) = services.next()
            {
                let name = name.to_str().ok_or("invalid readiness service")?;
                tokio::select! {
                    result = ended => result?,
                    result = report_tailnet_readiness(&host, name) => result?,
                }
            } else {
                ended.await?;
            }
        } else if mode == "announce" {
            std::future::pending::<()>().await;
        } else {
            #[derive(serde::Deserialize, serde::Serialize)]
            struct Snapshot {
                candidates: Vec<serde_json::Value>,
            }
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            let mut candidates = Vec::new();
            for name in services {
                let name = name.to_str().ok_or("invalid discovery service")?;
                if host.service(name).is_some() {
                    let snapshot: Snapshot =
                        rutis_bridge::session::call_service(&host.root(), name, "snapshot", ())
                            .await?;
                    candidates.extend(snapshot.candidates);
                }
            }
            println!("{}", serde_json::to_string(&candidates)?);
        }
        Ok::<_, Error>(())
    };
    let (stop, ended) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = std::io::Read::read(&mut std::io::stdin(), &mut [0; 1]);
        let _ = stop.send(());
    });
    let result = tokio::select! {
        result = run => result,
        _ = ended => {
            if mode == "link" && host.service("lanRegistration").is_some() {
                let root = host.root();
                let finish = rutis_bridge::session::call_service::<()>(&root, "lanRegistration", "finish", ());
                tokio::time::timeout(std::time::Duration::from_secs(2), finish)
                    .await.map_err(Error::from).and_then(|result| result.map_err(Error::from))
            } else {
                Ok(())
            }
        }
    };
    host.root().shutdown().await?;
    result
}

async fn wait_for_rows(host: &rutis_host::host::Host) -> Result<(), Error> {
    loop {
        let rows = host.loader.entries();
        let mut active = !rows.is_empty();
        for row in rows {
            use rutis::host::FiberState;
            use rutis_loader::report::EntryStatus;
            match &row.status {
                EntryStatus::Running(s) if s.state == FiberState::Active => {}
                EntryStatus::Running(s)
                    if matches!(s.state, FiberState::Loading | FiberState::Pending) =>
                {
                    active = false
                }
                other => {
                    return Err(
                        format!("{}: {}", row.id, rutis_host::status::describe(other)).into(),
                    );
                }
            }
        }
        if active {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    Ok(())
}

async fn report_tailnet_readiness(host: &rutis_host::host::Host, name: &str) -> Result<(), Error> {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Readiness {
        state: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    }
    let root = host.root();
    loop {
        let status: Readiness = rutis_bridge::session::call_service(&root, name, "status", ())
            .await
            .unwrap_or_else(|_| Readiness {
                state: "unknown".into(),
                reason: Some("status-unavailable".into()),
            });
        println!("{}", serde_json::to_string(&status)?);
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

async fn report_link(host: &rutis_host::host::Host) -> Result<(), Error> {
    #[derive(serde::Deserialize, serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    struct LinkStatus {
        cursor: String,
        phase: String,
        #[serde(default)]
        local_address: String,
        #[serde(default)]
        last_error: String,
    }

    let root = host.root();
    let service = "lanControl";
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while host.service(service).is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await?;
    let mut status: LinkStatus =
        rutis_bridge::session::call_service(&root, service, "status", ()).await?;
    let mut reported = false;
    loop {
        match status.phase.as_str() {
            "listening" | "connected" if !reported => {
                println!("{}", serde_json::to_string(&status)?);
                reported = true;
            }
            "failed" => {
                if !reported {
                    println!("{}", serde_json::to_string(&status)?);
                }
                return Err(status.last_error.into());
            }
            _ => {}
        }
        status =
            rutis_bridge::session::call_service(&root, service, "waitForChange", (status.cursor,))
                .await?;
    }
}
