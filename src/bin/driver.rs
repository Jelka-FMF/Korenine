use futures_util::{SinkExt, StreamExt};
use http::HeaderValue;
use std::collections::VecDeque;
use std::fs::OpenOptions;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use nix::sys::stat::Mode;
use nix::unistd;
use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, BufReader as AsyncBufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Notify};
use tokio::time::{sleep, timeout, Instant, MissedTickBehavior};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message, MaybeTlsStream, WebSocketStream};
use tracing::{debug, info, warn, error};
use serde::Deserialize;

/// How many frames are kept for the WebSocket. When the connection is slow or
/// down, older frames are discarded so the driver never blocks or grows in memory.
const WS_BUFFER_FRAMES: usize = 10;
const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// A send that takes longer than this means the connection is dead (e.g. the
/// server restarted without closing the TCP connection).
const WS_SEND_TIMEOUT: Duration = Duration::from_secs(5);
const WS_PING_INTERVAL: Duration = Duration::from_secs(10);
/// Reconnect if nothing (not even a pong) was received for this long.
const WS_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const WS_MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Debug, Deserialize, Clone)]
struct DriverConfig {
    ws_url: String,
    auth_token: String,
    led_count: usize,
    leds_per_device: usize,
    global_pipe: String,
    devices: Vec<String>,
}

#[derive(Debug, Clone, Copy)]
struct Rgb(u8, u8, u8);

impl Rgb {
    fn to_led_bytes(self) -> [u8; 4] {
        [self.1, self.0, self.2, 0x00]
    }
}

/// Queue that holds at most `capacity` frames. Pushing never blocks: when the
/// queue is full the oldest frame is dropped.
struct FrameBuffer {
    frames: Mutex<VecDeque<String>>,
    capacity: usize,
    notify: Notify,
}

impl FrameBuffer {
    fn new(capacity: usize) -> Self {
        Self {
            frames: Mutex::new(VecDeque::with_capacity(capacity)),
            capacity,
            notify: Notify::new(),
        }
    }

    fn push(&self, frame: String) {
        {
            let mut frames = self.frames.lock().expect("frame buffer lock poisoned");
            while frames.len() >= self.capacity {
                frames.pop_front();
            }
            frames.push_back(frame);
        }
        self.notify.notify_one();
    }

    /// Waits for the oldest buffered frame. Cancel safe: a frame is only taken
    /// out of the queue when it is returned.
    async fn pop(&self) -> String {
        loop {
            let next = self.frames.lock().expect("frame buffer lock poisoned").pop_front();
            if let Some(frame) = next {
                return frame;
            }
            self.notify.notified().await;
        }
    }
}

fn setup_fifo(path: &str) -> anyhow::Result<()> {
    if Path::new(path).exists() {
        fs::remove_file(path)?;
    }
    unistd::mkfifo(path, Mode::S_IRWXU | Mode::S_IRWXG | Mode::S_IRWXO)?;
    let mut perms = fs::metadata(path)?.permissions();
    perms.set_mode(0o777);
    fs::set_permissions(path, perms)?;
    Ok(())
}

fn decode_frame(frame: &str, led_count: usize) -> Result<Vec<Rgb>, String> {
    let expected_len = led_count * 6;
    if frame.len() != expected_len {
        return Err(format!("Size mismatch: expected {}, got {}", expected_len, frame.len()));
    }
    // The byte slicing below would panic in the middle of a multi-byte character.
    if !frame.is_ascii() {
        return Err("Frame contains non-ASCII characters".to_string());
    }
    let mut pixels = Vec::with_capacity(led_count);
    for i in (0..frame.len()).step_by(6) {
        let r = u8::from_str_radix(&frame[i..i+2], 16).map_err(|e| e.to_string())?;
        let g = u8::from_str_radix(&frame[i+2..i+4], 16).map_err(|e| e.to_string())?;
        let b = u8::from_str_radix(&frame[i+4..i+6], 16).map_err(|e| e.to_string())?;
        pixels.push(Rgb(r, g, b));
    }
    Ok(pixels)
}

fn device_writer(dev_path: String, mut rx: mpsc::Receiver<Vec<Rgb>>) {
    while let Some(pixels) = rx.blocking_recv() {
        let mut buffer = Vec::with_capacity(pixels.len() * 4);
        for p in pixels { buffer.extend_from_slice(&p.to_led_bytes()); }
        for _ in 1..=5 {
            if let Ok(mut file) = fs::OpenOptions::new().write(true).open(&dev_path) {
                if file.write_all(&buffer).is_ok() { let _ = file.flush(); break; }
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

fn build_ws_request(url: &str, token: &str) -> anyhow::Result<Request> {
    let mut request = url.into_client_request()?;
    request.headers_mut().insert("Sec-WebSocket-Protocol", HeaderValue::from_str(&format!("auth-{}", token))?);
    Ok(request)
}

/// Keeps a WebSocket connection open forever, reconnecting with backoff, and
/// sends whatever frames are in `frames`. Runs independently of the LED path,
/// so a dead or slow server never stalls the lights.
async fn ws_sender(url: String, token: String, frames: Arc<FrameBuffer>) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let request = match build_ws_request(&url, &token) {
            Ok(r) => r,
            Err(e) => {
                error!("Invalid WebSocket URL/token, not streaming frames: {}", e);
                return;
            }
        };

        info!("Connecting to WebSocket...");
        match timeout(WS_CONNECT_TIMEOUT, connect_async(request)).await {
            Ok(Ok((stream, _))) => {
                info!("WebSocket connected.");
                backoff = Duration::from_secs(1);
                if let Err(e) = ws_session(stream, &frames).await {
                    warn!("WebSocket connection lost: {}", e);
                }
            }
            Ok(Err(e)) => warn!("WebSocket connect failed: {}", e),
            Err(_) => warn!("WebSocket connect timed out after {:?}", WS_CONNECT_TIMEOUT),
        }

        info!("Reconnecting to WebSocket in {:?}", backoff);
        sleep(backoff).await;
        backoff = (backoff * 2).min(WS_MAX_BACKOFF);
    }
}

/// Runs one connection until it fails. Always returns an error describing why
/// the connection ended.
async fn ws_session(stream: WebSocketStream<MaybeTlsStream<TcpStream>>, frames: &FrameBuffer) -> anyhow::Result<()> {
    let (mut ws_write, mut ws_read) = stream.split();

    let mut ping = tokio::time::interval(WS_PING_INTERVAL);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ping.tick().await; // The first tick fires immediately.
    let mut last_received = Instant::now();

    loop {
        tokio::select! {
            frame = frames.pop() => {
                timeout(WS_SEND_TIMEOUT, ws_write.send(Message::Text(frame))).await
                    .map_err(|_| anyhow::anyhow!("send timed out after {:?}", WS_SEND_TIMEOUT))??;
            }
            // The read half must be polled, otherwise pings/close frames from the
            // server are never processed and a closed connection goes unnoticed.
            msg = ws_read.next() => match msg {
                Some(Ok(Message::Close(frame))) => anyhow::bail!("server closed the connection ({:?})", frame),
                Some(Ok(_)) => last_received = Instant::now(),
                Some(Err(e)) => return Err(e.into()),
                None => anyhow::bail!("connection closed"),
            },
            _ = ping.tick() => {
                if last_received.elapsed() > WS_IDLE_TIMEOUT {
                    anyhow::bail!("nothing received from server for {:?}", last_received.elapsed());
                }
                timeout(WS_SEND_TIMEOUT, ws_write.send(Message::Ping(Vec::new()))).await
                    .map_err(|_| anyhow::anyhow!("ping timed out after {:?}", WS_SEND_TIMEOUT))??;
            }
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let settings = config::Config::builder().add_source(config::File::with_name("config")).build()?;
    let cfg: DriverConfig = settings.try_deserialize()?;

    setup_fifo(&cfg.global_pipe)?;

    let mut channels = Vec::new();
    for dev in cfg.devices {
        let (tx, rx) = mpsc::channel::<Vec<Rgb>>(1);
        channels.push(tx);
        std::thread::spawn(move || device_writer(dev, rx));
    }

    // The WebSocket runs in its own task and only ever sees the newest
    // WS_BUFFER_FRAMES frames. The driver starts even when the server is down.
    let ws_frames = Arc::new(FrameBuffer::new(WS_BUFFER_FRAMES));
    tokio::spawn(ws_sender(cfg.ws_url.clone(), cfg.auth_token.clone(), ws_frames.clone()));

    let file = OpenOptions::new().read(true).write(true).open(&cfg.global_pipe)?;
    let mut reader = AsyncBufReader::new(File::from_std(file)).lines();

    loop {
        let line = match reader.next_line().await {
            Ok(Some(line)) => line,
            // We hold the pipe open for writing ourselves, so EOF should not happen.
            Ok(None) => anyhow::bail!("Global pipe closed"),
            Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                warn!("Skipping invalid line from pipe: {}", e);
                continue;
            }
            Err(e) => return Err(e.into()),
        };

        let trimmed = line.trim();
        if trimmed.is_empty() || !trimmed.starts_with('#') || trimmed.starts_with("#{") { continue; }

        // LEDs first: this path never waits on the network.
        match decode_frame(&trimmed[1..], cfg.led_count) {
            Ok(full_frame) => {
                for (i, tx) in channels.iter().enumerate() {
                    let start = i * cfg.leds_per_device;
                    let end = (start + cfg.leds_per_device).min(full_frame.len());
                    let _ = tx.try_send(full_frame[start..end].to_vec());
                }
                ws_frames.push(trimmed.to_string());
            }
            Err(e) => debug!("Dropping invalid frame: {}", e),
        }
    }
}
