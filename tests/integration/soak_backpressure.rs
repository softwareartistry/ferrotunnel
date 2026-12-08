//! Backpressure soak: many gRPC-like streams over a shaped tunnel link. Run:
//! REPRO_STREAMS=30 REPRO_SECS=180 REPRO_LINK_MBPS=4 REPRO_RTT_MS=60 cargo test --release \
//!   -p ferrotunnel-tests --test integration soak_backpressure -- --ignored --nocapture
//! REPRO_ASSERT=1 fails the run on any reset, non-200, or fairness (min/median) < 0.5.
//!
//! upstream h2 "gRPC" server (infinite 64 KB frames)  <-  agent (ferrotunnel Client)
//!   -> shaping proxy (rate, one-way delay, bytes in flight) -> server -> ingress <- N h2 readers

use super::{get_free_port, wait_for_server};
use bytes::Bytes;
use ferrotunnel::{Client, Server};
use http_body_util::{BodyExt, Empty, StreamBody};
use hyper::body::Frame;
use hyper::Request;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Semaphore};

fn env_u64(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

static UPSTREAM_GONE: AtomicU64 = AtomicU64::new(0);
static GONE_TIMES: Mutex<Vec<Instant>> = Mutex::new(Vec::new());
static READ_BYTES: AtomicU64 = AtomicU64::new(0);
/// Per reader: bytes read and the longest gap between two data frames (ms).
static PER_READER: Mutex<Vec<(u64, u64)>> = Mutex::new(Vec::new());

async fn start_upstream(addr: SocketAddr, stop: Arc<AtomicBool>) {
    let listener = TcpListener::bind(addr).await.unwrap();
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            let stop = stop.clone();
            tokio::spawn(async move {
                let svc =
                    hyper::service::service_fn(move |_req: Request<hyper::body::Incoming>| {
                        let stop = stop.clone();
                        async move {
                            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, hyper::Error>>(4);
                            tokio::spawn(async move {
                                let chunk = Bytes::from(vec![7u8; 64 * 1024]);
                                loop {
                                    if tx.send(Ok(Frame::data(chunk.clone()))).await.is_err() {
                                        if !stop.load(Relaxed) {
                                            UPSTREAM_GONE.fetch_add(1, Relaxed);
                                            GONE_TIMES.lock().unwrap().push(Instant::now());
                                        }
                                        return;
                                    }
                                }
                            });
                            let body =
                                StreamBody::new(futures_util::stream::unfold(rx, |mut rx| async {
                                    rx.recv().await.map(|f| (f, rx))
                                }));
                            Ok::<_, hyper::Error>(
                                hyper::Response::builder()
                                    .status(200)
                                    .header("content-type", "application/grpc")
                                    .body(body)
                                    .unwrap(),
                            )
                        }
                    });
                let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(s), svc)
                    .await;
            });
        }
    });
}

/// One direction of the emulated link: `rate` bytes/s serialization, one-way `delay`,
/// at most `window` bytes in flight (models a fixed socket buffer over a real RTT).
fn pipe(
    mut rd: tokio::net::tcp::OwnedReadHalf,
    mut wr: tokio::net::tcp::OwnedWriteHalf,
    rate: u64,
    delay: Duration,
    window: usize,
) {
    let units = (window / 1024).max(64);
    let sem = Arc::new(Semaphore::new(units));
    let (txq, mut rxq) = mpsc::unbounded_channel::<(
        tokio::time::Instant,
        Vec<u8>,
        tokio::sync::OwnedSemaphorePermit,
    )>();
    tokio::spawn(async move {
        let mut buf = vec![0u8; 64 * 1024];
        let mut next = tokio::time::Instant::now();
        loop {
            let n = match rd.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => n,
            };
            let need = u32::try_from(n.div_ceil(1024)).unwrap();
            let Ok(permit) = sem.clone().acquire_many_owned(need).await else {
                return;
            };
            if rate > 0 {
                let now = tokio::time::Instant::now();
                next = next.max(now) + Duration::from_secs_f64(n as f64 / rate as f64);
                tokio::time::sleep_until(next).await;
            }
            let due = tokio::time::Instant::now() + delay;
            if txq.send((due, buf[..n].to_vec(), permit)).is_err() {
                return;
            }
        }
    });
    tokio::spawn(async move {
        while let Some((due, data, permit)) = rxq.recv().await {
            tokio::time::sleep_until(due).await;
            if wr.write_all(&data).await.is_err() {
                return;
            }
            drop(permit);
        }
        let _ = wr.shutdown().await;
    });
}

async fn start_proxy(
    listen: SocketAddr,
    target: SocketAddr,
    rate: u64,
    delay: Duration,
    window: usize,
) {
    let l = TcpListener::bind(listen).await.unwrap();
    tokio::spawn(async move {
        while let Ok((a, _)) = l.accept().await {
            let Ok(b) = TcpStream::connect(target).await else {
                continue;
            };
            let _ = a.set_nodelay(true);
            let _ = b.set_nodelay(true);
            let (ar, aw) = a.into_split();
            let (br, bw) = b.into_split();
            pipe(ar, bw, rate, delay, window);
            pipe(br, aw, rate, delay, window);
        }
    });
}

#[derive(Default)]
struct Outcomes {
    deaths: Vec<(usize, f64, String)>,
    statuses: Vec<(usize, f64, u16)>,
    connect_errs: u64,
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn reader(
    i: usize,
    ingress: SocketAddr,
    host: &'static str,
    read_bps: u64,
    pause: Option<(Duration, Duration)>,
    t0: Instant,
    end: Instant,
    out: Arc<Mutex<Outcomes>>,
) {
    let mut paused = false;
    while Instant::now() < end {
        let Ok(tcp) = TcpStream::connect(ingress).await else {
            out.lock().unwrap().connect_errs += 1;
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        };
        let Ok((mut sender, conn)) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tcp)).await
        else {
            out.lock().unwrap().connect_errs += 1;
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        };
        tokio::spawn(conn);
        let req = Request::builder()
            .method("POST")
            .uri("/arrow.flight.protocol.FlightService/DoGet")
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .header("host", host)
            .body(Empty::<Bytes>::new())
            .unwrap();
        let res = match sender.send_request(req).await {
            Ok(r) => r,
            Err(e) => {
                out.lock().unwrap().deaths.push((
                    i,
                    t0.elapsed().as_secs_f64(),
                    format!("send: {e}"),
                ));
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        if res.status() != 200 {
            out.lock().unwrap().statuses.push((
                i,
                t0.elapsed().as_secs_f64(),
                res.status().as_u16(),
            ));
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        let mut body = res.into_body();
        let mut next = tokio::time::Instant::now();
        let mut last_frame = Instant::now();
        loop {
            if Instant::now() >= end {
                return;
            }
            if let Some((at, len)) = pause {
                if !paused && t0.elapsed() >= at {
                    paused = true;
                    println!(
                        "[{:6.1}s] reader {i} pausing {:?}",
                        t0.elapsed().as_secs_f64(),
                        len
                    );
                    tokio::time::sleep(len).await;
                    println!("[{:6.1}s] reader {i} resumes", t0.elapsed().as_secs_f64());
                    last_frame = Instant::now();
                }
            }
            let f = tokio::time::timeout(Duration::from_secs(1), body.frame()).await;
            match f {
                Err(_) => continue,
                Ok(None) => {
                    out.lock()
                        .unwrap()
                        .deaths
                        .push((i, t0.elapsed().as_secs_f64(), "eof".into()));
                    break;
                }
                Ok(Some(Err(e))) => {
                    out.lock().unwrap().deaths.push((
                        i,
                        t0.elapsed().as_secs_f64(),
                        format!("{e:?}"),
                    ));
                    break;
                }
                Ok(Some(Ok(fr))) => {
                    if let Ok(d) = fr.into_data() {
                        let n = d.len() as u64;
                        READ_BYTES.fetch_add(n, Relaxed);
                        {
                            let mut per = PER_READER.lock().unwrap();
                            per[i].0 += n;
                            let gap = last_frame.elapsed().as_millis() as u64;
                            per[i].1 = per[i].1.max(gap);
                        }
                        last_frame = Instant::now();
                        if read_bps > 0 {
                            next += Duration::from_secs_f64(n as f64 / read_bps as f64);
                            tokio::time::sleep_until(next).await;
                        }
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual soak"]
#[allow(clippy::too_many_lines)] // one linear scenario script
async fn soak_backpressure() {
    let streams = env_u64("REPRO_STREAMS", 20) as usize;
    let secs = env_u64("REPRO_SECS", 60);
    let link_bps = env_u64("REPRO_LINK_MBPS", 0) * 1024 * 1024;
    let delay = Duration::from_millis(env_u64("REPRO_RTT_MS", 0) / 2);
    let window = env_u64("REPRO_WINDOW_KB", 1024) as usize * 1024;
    let read_bps = env_u64("REPRO_READ_KBPS", 0) * 1024;
    let pause_secs = env_u64("REPRO_PAUSE_SECS", 0);
    let pause_at = env_u64("REPRO_PAUSE_AT", 15);
    let pause_readers = env_u64("REPRO_PAUSE_READERS", 1) as usize;
    let label = std::env::var("REPRO_LABEL").unwrap_or_default();

    let server_addr: SocketAddr = format!("127.0.0.1:{}", get_free_port()).parse().unwrap();
    let http_addr: SocketAddr = format!("127.0.0.1:{}", get_free_port()).parse().unwrap();
    let proxy_addr: SocketAddr = format!("127.0.0.1:{}", get_free_port()).parse().unwrap();
    let up_addr: SocketAddr = format!("127.0.0.1:{}", get_free_port()).parse().unwrap();
    let stop = Arc::new(AtomicBool::new(false));

    start_upstream(up_addr, stop.clone()).await;
    let mut server = Server::builder()
        .bind(server_addr)
        .http_bind(http_addr)
        .token("t")
        .build()
        .unwrap();
    server.start().await.unwrap();
    assert!(wait_for_server(server_addr, Duration::from_secs(5)).await);
    start_proxy(proxy_addr, server_addr, link_bps, delay, window).await;

    let mut client = Client::builder()
        .server_addr(proxy_addr.to_string())
        .token("t")
        .local_addr(up_addr.to_string())
        .tunnel_id("repro")
        .auto_reconnect(true)
        .reconnect_delay(Duration::from_secs(1))
        .build()
        .unwrap();
    client.start().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    *PER_READER.lock().unwrap() = vec![(0, 0); streams];

    let t0 = Instant::now();
    let end = t0 + Duration::from_secs(secs);
    let out = Arc::new(Mutex::new(Outcomes::default()));
    let mut tasks = Vec::new();
    for i in 0..streams {
        let pause = (pause_secs > 0 && i < pause_readers).then(|| {
            (
                Duration::from_secs(pause_at),
                Duration::from_secs(pause_secs),
            )
        });
        tasks.push(tokio::spawn(reader(
            i,
            http_addr,
            "repro",
            read_bps,
            pause,
            t0,
            end,
            out.clone(),
        )));
    }
    // A fresh request every 5 s: how long its first body byte waits behind the
    // saturated tunnel.
    let probe_end = t0 + Duration::from_secs(secs.saturating_sub(5));
    let probe = tokio::spawn(async move {
        let mut firsts = Vec::new();
        tokio::time::sleep(Duration::from_secs(10)).await;
        while Instant::now() < probe_end {
            let started = Instant::now();
            let first = async {
                let tcp = TcpStream::connect(http_addr).await.ok()?;
                let (mut sender, conn) =
                    hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tcp))
                        .await
                        .ok()?;
                tokio::spawn(conn);
                let req = Request::builder()
                    .method("POST")
                    .uri("/arrow.flight.protocol.FlightService/DoGet")
                    .header("content-type", "application/grpc")
                    .header("te", "trailers")
                    .header("host", "repro")
                    .body(Empty::<Bytes>::new())
                    .unwrap();
                let mut body = sender.send_request(req).await.ok()?.into_body();
                body.frame().await?.ok()?;
                Some(started.elapsed().as_secs_f64())
            };
            match tokio::time::timeout(Duration::from_secs(60), first).await {
                Ok(Some(t)) => firsts.push(t),
                _ => firsts.push(f64::INFINITY),
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        firsts
    });
    let mut last = 0u64;
    while Instant::now() < end {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let b = READ_BYTES.load(Relaxed);
        let o = out.lock().unwrap();
        println!(
            "[{:6.1}s] {:7.1} MiB/s  deaths={} statuses={} upstream_gone={}",
            t0.elapsed().as_secs_f64(),
            (b - last) as f64 / 5.0 / 1_048_576.0,
            o.deaths.len(),
            o.statuses.len(),
            UPSTREAM_GONE.load(Relaxed),
        );
        last = b;
    }
    stop.store(true, Relaxed);
    for t in tasks {
        let _ = t.await;
    }
    let mut firsts = probe.await.unwrap();
    firsts.sort_by(f64::total_cmp);
    let o = std::mem::take(&mut *out.lock().unwrap());
    let gone: Vec<f64> = GONE_TIMES
        .lock()
        .unwrap()
        .iter()
        .map(|t| t.duration_since(t0).as_secs_f64())
        .filter(|t| *t < secs as f64 - 0.5)
        .collect();
    println!("==== SUMMARY {label}: streams={streams} secs={secs} link={}MiB/s rtt={}ms window={}KiB read={}KiB/s pause={}s@{}s x{}",
        link_bps / 1_048_576, delay.as_millis() * 2, window / 1024, read_bps / 1024, pause_secs, pause_at, pause_readers);
    println!(
        "avg throughput {:.1} MiB/s",
        READ_BYTES.load(Relaxed) as f64 / secs as f64 / 1_048_576.0
    );
    println!("reader deaths {}  non-200 {}  connect errs {}  upstream gone before end (agent-side 'client gone') {} at {:?}",
        o.deaths.len(), o.statuses.len(), o.connect_errs, gone.len(), gone.iter().map(|t| format!("{t:.1}")).collect::<Vec<_>>());
    for d in o.deaths.iter().take(30) {
        println!(
            "  death reader={} t={:.1}s {}",
            d.0,
            d.1,
            d.2.chars().take(140).collect::<String>()
        );
    }
    for s in o.statuses.iter().take(10) {
        println!("  status reader={} t={:.1}s {}", s.0, s.1, s.2);
    }
    let per = PER_READER.lock().unwrap().clone();
    let paused = if pause_secs > 0 { pause_readers } else { 0 };
    let mut bytes: Vec<f64> = per[paused..].iter().map(|p| p.0 as f64).collect();
    bytes.sort_by(f64::total_cmp);
    let (min, median) = (bytes[0], bytes[bytes.len() / 2]);
    let sum: f64 = bytes.iter().sum();
    let jain = sum * sum / (bytes.len() as f64 * bytes.iter().map(|b| b * b).sum::<f64>());
    let mut gaps: Vec<u64> = per[paused..].iter().map(|p| p.1).collect();
    gaps.sort_unstable();
    let fairness = if median > 0.0 { min / median } else { 0.0 };
    println!(
        "fairness (unpaused readers): min/median {:.2}  jain {:.3}  per-reader MiB min {:.1} median {:.1} max {:.1}",
        fairness, jain, min / 1_048_576.0, median / 1_048_576.0, bytes[bytes.len() - 1] / 1_048_576.0
    );
    println!(
        "longest gap between frames per reader (ms): median {} p90 {} max {}",
        gaps[gaps.len() / 2],
        gaps[gaps.len() * 9 / 10],
        gaps[gaps.len() - 1]
    );
    if !firsts.is_empty() {
        println!(
            "new request, first byte (s): n {} median {:.2} max {:.2} (inf = none within 60 s)",
            firsts.len(),
            firsts[firsts.len() / 2],
            firsts[firsts.len() - 1]
        );
    }
    let hwm = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|st| {
            st.lines()
                .find(|l| l.starts_with("VmHWM"))
                .map(str::to_owned)
        })
        .unwrap_or_default();
    println!("process peak RSS (server+agent+readers): {}", hwm.trim());
    if std::env::var("REPRO_ASSERT").is_ok() {
        assert!(o.deaths.is_empty(), "stream resets: {}", o.deaths.len());
        assert!(
            o.statuses.is_empty(),
            "non-200 responses: {}",
            o.statuses.len()
        );
        assert!(gone.is_empty(), "agent-side drops: {}", gone.len());
        assert!(fairness >= 0.5, "fairness min/median {fairness:.2} < 0.5");
    }
    drop(o);
    let _ = client.shutdown().await;
    let _ = server.shutdown().await;
}

/// HTTP/1 uploads have no inner flow control (unlike gRPC's h2 windows): does a
/// slow consumer on one stream stall another stream on the same tunnel?
/// Upstream reads `/slow` at `REPRO_SLOW_KBPS` and `/fast` at full speed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual soak"]
async fn slow_http1_consumer() {
    let slow_bps = env_u64("REPRO_SLOW_KBPS", 1024) * 1024;
    let mib = env_u64("REPRO_UPLOAD_MIB", 48);
    let server_addr: SocketAddr = format!("127.0.0.1:{}", get_free_port()).parse().unwrap();
    let http_addr: SocketAddr = format!("127.0.0.1:{}", get_free_port()).parse().unwrap();
    let up_addr: SocketAddr = format!("127.0.0.1:{}", get_free_port()).parse().unwrap();

    let listener = TcpListener::bind(up_addr).await.unwrap();
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(
                    move |req: Request<hyper::body::Incoming>| async move {
                        let slow = req.uri().path() == "/slow";
                        let mut body = req.into_body();
                        let mut n = 0u64;
                        let mut next = tokio::time::Instant::now();
                        while let Some(Ok(f)) = body.frame().await {
                            if let Ok(d) = f.into_data() {
                                n += d.len() as u64;
                                if slow {
                                    next +=
                                        Duration::from_secs_f64(d.len() as f64 / slow_bps as f64);
                                    tokio::time::sleep_until(next).await;
                                }
                            }
                        }
                        Ok::<_, hyper::Error>(hyper::Response::new(http_body_util::Full::new(
                            Bytes::from(n.to_string()),
                        )))
                    },
                );
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(s), svc)
                    .await;
            });
        }
    });

    let mut server = Server::builder()
        .bind(server_addr)
        .http_bind(http_addr)
        .token("t")
        .build()
        .unwrap();
    server.start().await.unwrap();
    assert!(wait_for_server(server_addr, Duration::from_secs(5)).await);
    let mut client = Client::builder()
        .server_addr(server_addr.to_string())
        .token("t")
        .local_addr(up_addr.to_string())
        .tunnel_id("h1")
        .build()
        .unwrap();
    client.start().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let upload = |path: &'static str| async move {
        let t = Instant::now();
        let tcp = TcpStream::connect(http_addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
            .await
            .unwrap();
        tokio::spawn(conn);
        let chunk = Bytes::from(vec![1u8; 64 * 1024]);
        let n = mib * 16;
        let body =
            StreamBody::new(futures_util::stream::iter((0..n).map(move |_| {
                Ok::<_, std::convert::Infallible>(Frame::data(chunk.clone()))
            })));
        let req = Request::builder()
            .method("PUT")
            .uri(path)
            .header("host", "h1")
            .header("content-length", (n * 64 * 1024).to_string())
            .body(body)
            .unwrap();
        let res = sender.send_request(req).await;
        let ok = res.map(|r| r.status().as_u16()).unwrap_or(0);
        (ok, t.elapsed().as_secs_f64())
    };
    let t0 = Instant::now();
    let slow = tokio::spawn(upload("/slow"));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let fast = tokio::spawn(upload("/fast"));
    let (fs, ft) = fast.await.unwrap();
    println!("fast upload {mib} MiB: status {fs} in {ft:.1}s (started at 2.0s)");
    let (ss, st) = slow.await.unwrap();
    println!(
        "slow upload {mib} MiB at {} KiB/s: status {ss} in {st:.1}s",
        slow_bps / 1024
    );
    println!("total {:.1}s", t0.elapsed().as_secs_f64());
    let _ = client.shutdown().await;
    let _ = server.shutdown().await;
}
