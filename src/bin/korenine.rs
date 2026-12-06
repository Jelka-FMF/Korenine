use anyhow::{Context, Result};
use bollard::container::{Config as DockerConfig, CreateContainerOptions, StartContainerOptions, RemoveContainerOptions, ListContainersOptions, LogsOptions};
use bollard::image::{CreateImageOptions, PruneImagesOptions, RemoveImageOptions};
use bollard::models::HostConfig;
use bollard::auth::DockerCredentials;
use bollard::Docker;
use chrono::{DateTime, Utc, Duration as ChronoDuration};
use futures_util::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{SqlitePool, FromRow};
use std::sync::Arc;
use tokio::sync::{Mutex, oneshot, Notify};
use tokio::time::{sleep, Duration};
use tokio_util::io::StreamReader;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, BufReader, AsyncWriteExt};
use tokio::net::unix::pipe;
use std::collections::{HashMap, HashSet};
use tracing::{error, info, warn, debug};
use uuid::Uuid;
use std::str::FromStr;
use std::path::Path;
use std::os::unix::fs::PermissionsExt;
use nix::unistd::{getuid, getgid, mkfifo};
use nix::sys::stat::Mode;

// --- Config & Models ---

#[derive(Debug, serde::Deserialize, Clone)]
struct ManagerConfig {
    server_addr: String,
    token: String,
    interaction_url: String,
    docker_socket: String,
    global_pipe: String, // Renamed for clarity: this is where throttler writes TO
    position_location: String,
    db_url: String,
    load_time_secs: i64,
    registry_user: String,
    registry_pass: String,
}

#[derive(Debug, Serialize, Deserialize, FromRow, Clone)]
struct Pattern {
    identifier: String,
    name: String,
    docker_image: String,
    duration: i64,
    enabled: bool,
    changed: DateTime<Utc>,
    last_run: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
struct RemotePattern {
    identifier: String,
    name: String,
    #[serde(default)]
    description: Option<String>,
    docker: String,
    duration: i64,
    author: String,
    #[serde(default)]
    school: Option<String>,
    changed: String,
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    visible: bool,
}

#[derive(Debug, Deserialize)]
struct PatternHeader {
    fps: Option<f64>,
}

struct AppState {
    db: SqlitePool,
    interruption: Option<String>,
    config: ManagerConfig,
    notify: Arc<Notify>,
}

// --- Interaction Models ---

#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "kebab-case")]
enum Sensor {
    JoystickDistance,
    JoystickAngle,
    ButtonArrowUp,
    ButtonArrowDown,
    ButtonArrowLeft,
    ButtonArrowRight,
    ButtonLetterA,
    ButtonLetterB,
    ButtonLetterC,
    ButtonLetterD,
    OrientationAlpha,
    OrientationBeta,
    OrientationGamma,
    AccelerationX,
    AccelerationY,
    AccelerationZ,
    GyroscopeAlpha,
    GyroscopeBeta,
    GyroscopeGamma,
}

impl Sensor {
    // Helper to get the filename quickly without allocating new Strings
    // This matches the kebab-case names expected by your frontend
    fn as_filename(&self) -> &'static str {
        match self {
            Sensor::JoystickDistance => "joystick-distance",
            Sensor::JoystickAngle    => "joystick-angle",
            Sensor::ButtonArrowUp    => "button-arrow-up",
            Sensor::ButtonArrowDown  => "button-arrow-down",
            Sensor::ButtonArrowLeft  => "button-arrow-left",
            Sensor::ButtonArrowRight => "button-arrow-right",
            Sensor::ButtonLetterA    => "button-letter-a",
            Sensor::ButtonLetterB    => "button-letter-b",
            Sensor::ButtonLetterC    => "button-letter-c",
            Sensor::ButtonLetterD    => "button-letter-d",
            Sensor::OrientationAlpha => "orientation-alpha",
            Sensor::OrientationBeta  => "orientation-beta",
            Sensor::OrientationGamma => "orientation-gamma",
            Sensor::AccelerationX    => "acceleration-x",
            Sensor::AccelerationY    => "acceleration-y",
            Sensor::AccelerationZ    => "acceleration-z",
            Sensor::GyroscopeAlpha   => "gyroscope-alpha",
            Sensor::GyroscopeBeta    => "gyroscope-beta",
            Sensor::GyroscopeGamma   => "gyroscope-gamma",
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum SensorValue {
    Bool(bool),
    Number(f64),
}

// Helper to convert the value to bytes for writing
impl ToString for SensorValue {
    fn to_string(&self) -> String {
        match self {
            SensorValue::Bool(b) => if *b { "1".to_string() } else { "0".to_string() },
            SensorValue::Number(n) => n.to_string(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct InteractionUpdate {
    sensor: Sensor, // Now strictly typed
    value: SensorValue,
}

async fn write_atomic(dir: &str, filename: &str, content: String) -> Result<()> {
    // 1. Create a hidden temp file in the SAME directory (required for atomic rename)
    let temp_path = format!("{}/.{}", dir, filename);
    let target_path = format!("{}/{}", dir, filename);

    // 2. Write data to the temp file
    let mut file = tokio::fs::File::create(&temp_path).await?;
    file.write_all(content.as_bytes()).await?;
    file.flush().await?; // Ensure data is in the "disk" buffer (RAM in this case)
    
    // 3. Atomically replace the target
    tokio::fs::rename(temp_path, target_path).await?;
    
    Ok(())
}

async fn start_interaction_listener(
    base_url: String, 
    token: String, 
    shm_path: String
) {
    let client = reqwest::Client::new();
    let url = format!("{}/interaction/stream", base_url);

    // Ensure SHM directory exists
    if let Err(e) = tokio::fs::create_dir_all(&shm_path).await {
        error!("Failed to create interaction SHM directory: {}", e);
        return;
    }
    // Set permissions so Docker user can read/write if necessary
    let _ = std::fs::set_permissions(&shm_path, std::fs::Permissions::from_mode(0o777));

    loop {
        info!("Connecting to interaction stream...");
        match client.get(&url)
            .header("Authorization", format!("Token {}", token))
            .send()
            .await 
        {
            Ok(resp) => {
                let mut stream = resp.bytes_stream();
                let mut buffer = String::new();

                while let Ok(Some(chunk)) = stream.try_next().await {
                    if let Ok(text) = std::str::from_utf8(&chunk) {
                        buffer.push_str(text);
                        
                        let lines: Vec<&str> = buffer.split('\n').collect();
                        let last_incomplete = if buffer.ends_with('\n') { 
                            String::new() 
                        } else { 
                            lines.last().unwrap_or(&"").to_string() 
                        };

                        for line in lines {
                            let trimmed = line.trim();
                            if trimmed.is_empty() { continue; }

                            if let Ok(updates) = serde_json::from_str::<Vec<InteractionUpdate>>(trimmed) {
                                for update in updates {
                                    let filename = update.sensor.as_filename();
                                    let content = update.value.to_string();

                                    // Use the Atomic Helper
                                    if let Err(e) = write_atomic(&shm_path, filename, content).await {
                                        debug!("Failed to update sensor {}: {}", filename, e);
                                    }
                                }
                            }
                        }
                        buffer = last_incomplete;
                    }
                }
            }
            Err(e) => {
                error!("Interaction stream connection failed: {}", e);
            }
        }
        sleep(Duration::from_secs(2)).await;
    }
}

// --- Throttler Task ---

/// Longest line accepted from a pattern (a frame is ~6 KB). Longer lines are
/// thrown away, so a pattern that never prints a newline can't make the
/// manager buffer an unbounded amount of data.
const MAX_LINE_BYTES: usize = 64 * 1024;

enum LineRead {
    Line,
    TooLong,
    Eof,
}

/// Reads one `\n`-terminated line into `buf` (without the newline), keeping at
/// most `max` bytes in memory.
async fn read_line_bounded<R: AsyncBufRead + Unpin>(reader: &mut R, buf: &mut Vec<u8>, max: usize) -> std::io::Result<LineRead> {
    buf.clear();
    let mut too_long = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(if too_long { LineRead::TooLong } else if buf.is_empty() { LineRead::Eof } else { LineRead::Line });
        }
        let (chunk, consumed, done) = match available.iter().position(|&b| b == b'\n') {
            Some(i) => (&available[..i], i + 1, true),
            None => (available, available.len(), false),
        };
        if !too_long {
            if buf.len() + chunk.len() > max {
                too_long = true;
                buf.clear();
            } else {
                buf.extend_from_slice(chunk);
            }
        }
        reader.consume(consumed);
        if done {
            return Ok(if too_long { LineRead::TooLong } else { LineRead::Line });
        }
    }
}

async fn start_throttler(
    pattern_pipe_path: String,
    global_pipe_path: String,
    expected_leds: usize,
    ready_tx: oneshot::Sender<()>,
) -> Result<()> {
    // Both FIFOs are opened read+write, so open() never blocks, and use tokio's
    // non-blocking pipe types. tokio::fs::File does its I/O on blocking threads
    // that abort() can't stop: a throttler blocked on a full or silent pipe used
    // to keep a thread (and the pipe) alive forever. These close on abort.

    // 1. Open global pipe (Output)
    let file_out_std = std::fs::OpenOptions::new()
        .write(true)
        .read(true)
        .open(&global_pipe_path)
        .context("Global pipe missing. Driver running?")?;
    let mut writer = pipe::Sender::from_file(file_out_std).context("Global pipe is not a FIFO")?;

    // 2. Open pattern pipe (Input). We hold a write end too, so we never see EOF
    // when the pattern exits; the main loop notices that and aborts this task.
    let file_in = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&pattern_pipe_path)
        .context("Failed to open pattern FIFO")?;
    let mut reader = BufReader::new(pipe::Receiver::from_file(file_in).context("Pattern pipe is not a FIFO")?);
    let _ = ready_tx.send(());

    let mut fps = 60.0;
    let mut header_received = false;
    let expected_len = 1 + (expected_leds * 6);
    let mut buf = Vec::with_capacity(expected_len + 2);
    let mut warned_too_long = false;

    loop {
        match read_line_bounded(&mut reader, &mut buf, MAX_LINE_BYTES).await? {
            LineRead::Eof => break,
            LineRead::TooLong => {
                if !warned_too_long {
                    warn!("Throttler: pattern wrote a line longer than {} bytes, discarding it", MAX_LINE_BYTES);
                    warned_too_long = true;
                }
                continue;
            }
            LineRead::Line => {}
        }
        let Ok(line) = std::str::from_utf8(&buf) else { continue };
        let trimmed = line.trim();
        if trimmed.is_empty() { continue; }

        if !header_received && trimmed.starts_with("#{") {
            if let Ok(h) = serde_json::from_str::<PatternHeader>(trimmed) {
                if let Some(f) = h.fps {
                    fps = f.clamp(1.0, 144.0);
                    info!("Throttler: Adjusted to {} FPS", fps);
                }
            }
            header_received = true;
            continue;
        }

        // Only forward well-formed frames: '#' followed by hex digits.
        if !trimmed.starts_with('#')
            || trimmed.len() != expected_len
            || !trimmed.as_bytes()[1..].iter().all(u8::is_ascii_hexdigit)
        {
            continue;
        }

        let start = tokio::time::Instant::now();
        let frame_duration = Duration::from_secs_f64(1.0 / fps);

        let _ = writer.write_all(format!("{}\n", trimmed).as_bytes()).await;

        let elapsed = start.elapsed();
        if elapsed < frame_duration {
            sleep(frame_duration - elapsed).await;
        }
    }
    Ok(())
}

// --- Database & Pattern Logic ---

async fn get_next_pattern(db: &SqlitePool, current: Option<&Pattern>) -> Result<Option<Pattern>> {
    match current {
        None => {
            sqlx::query_as::<_, Pattern>("SELECT * FROM patterns WHERE enabled = 1 ORDER BY last_run ASC LIMIT 1")
                .fetch_optional(db).await.map_err(Into::into)
        }
        Some(curr) => {
            let next = sqlx::query_as::<_, Pattern>(
                "SELECT * FROM patterns WHERE enabled = 1 AND identifier > ? ORDER BY identifier ASC LIMIT 1"
            ).bind(&curr.identifier).fetch_optional(db).await?;

            if let Some(p) = next {
                Ok(Some(p))
            } else {
                sqlx::query_as::<_, Pattern>("SELECT * FROM patterns WHERE enabled = 1 ORDER BY identifier ASC LIMIT 1")
                    .fetch_optional(db).await.map_err(Into::into)
            }
        }
    }
}

/// Only one sync at a time: the startup sync and SSE updates can overlap.
static SYNC_LOCK: Mutex<()> = Mutex::const_new(());

/// The Docker API pulls *every* tag of a repository when the reference has no
/// tag, so make the implicit `:latest` explicit (it is what `create_container`
/// runs anyway).
fn normalize_image_ref(image: &str) -> String {
    let image = image.trim();
    let last_segment = image.rsplit('/').next().unwrap_or(image);
    if last_segment.contains(':') || last_segment.contains('@') {
        image.to_string()
    } else {
        format!("{}:latest", image)
    }
}

async fn pull_image(docker: &Docker, image: &str, creds: &DockerCredentials) -> Result<()> {
    let mut pull = docker.create_image(
        Some(CreateImageOptions { from_image: image.to_string(), ..Default::default() }),
        None,
        Some(creds.clone()),
    );
    while let Some(item) = pull.next().await {
        if let Some(err) = item?.error {
            anyhow::bail!("{}", err);
        }
    }
    Ok(())
}

/// Deletes images no pattern uses any more, then prunes dangling images (an
/// image becomes dangling when its tag, e.g. `:latest`, is pulled again).
async fn remove_unused_images(db: &SqlitePool, docker: &Docker, candidates: HashSet<String>) -> Result<()> {
    let still_used: HashSet<String> = sqlx::query_scalar::<_, String>("SELECT docker_image FROM patterns")
        .fetch_all(db).await?
        .iter()
        .map(|image| normalize_image_ref(image))
        .collect();

    for image in candidates.difference(&still_used) {
        info!("Removing unused image: {}", image);
        // force: if a container still uses the image, Docker only removes the
        // tag and keeps the (now dangling) image until the container is gone;
        // a later prune then deletes it.
        let options = RemoveImageOptions { force: true, ..Default::default() };
        if let Err(e) = docker.remove_image(image, Some(options), None).await {
            warn!("Failed to remove image {}: {}", image, e);
        }
    }

    match docker.prune_images(None::<PruneImagesOptions<String>>).await {
        Ok(resp) => {
            if resp.images_deleted.is_some_and(|d| !d.is_empty()) {
                info!("Pruned dangling images, reclaimed {} MB", resp.space_reclaimed.unwrap_or(0) / 1_000_000);
            }
        }
        Err(e) => warn!("Image prune failed: {}", e),
    }
    Ok(())
}

async fn process_patterns_update(db: &SqlitePool, docker: &Docker, config: &ManagerConfig, remote_patterns: Vec<RemotePattern>) -> Result<()> {
    let _sync_guard = SYNC_LOCK.lock().await;
    info!("Syncing {} patterns from remote...", remote_patterns.len());
    let creds = DockerCredentials {
        username: Some(config.registry_user.clone()),
        password: Some(config.registry_pass.clone()),
        ..Default::default()
    };

    let local_patterns = sqlx::query_as::<_, Pattern>("SELECT * FROM patterns").fetch_all(db).await?;
    // Images that may have become unused: from removed patterns and replaced images.
    let mut stale_images: HashSet<String> = HashSet::new();

    for rp in &remote_patterns {
        // One bad entry must not abort the whole sync (including the removals below).
        let changed_date = match DateTime::parse_from_rfc3339(&rp.changed) {
            Ok(d) => d.with_timezone(&Utc),
            Err(e) => {
                warn!("Skipping pattern {}: invalid 'changed' date {:?}: {}", rp.identifier, rp.changed, e);
                continue;
            }
        };
        let image = normalize_image_ref(&rp.docker);
        let existing = local_patterns.iter().find(|p| p.identifier == rp.identifier);
        let needs_pull = match existing {
            None => true,
            Some(lp) => changed_date > lp.changed || normalize_image_ref(&lp.docker_image) != image,
        };

        if needs_pull {
            info!("Updating image: {} ({})", rp.identifier, image);
            match pull_image(docker, &image, &creds).await {
                Ok(()) => {
                    sqlx::query("INSERT INTO patterns (identifier, name, docker_image, duration, enabled, changed, last_run)
                                 VALUES (?,?,?,?,?,?,?) ON CONFLICT(identifier) DO UPDATE SET
                                    name=excluded.name, docker_image=excluded.docker_image,
                                    duration=excluded.duration, changed=excluded.changed, enabled=excluded.enabled")
                        .bind(&rp.identifier).bind(&rp.name).bind(&image).bind(rp.duration)
                        .bind(rp.enabled).bind(changed_date).bind(Utc::now()).execute(db).await?;
                    if let Some(lp) = existing {
                        let old_image = normalize_image_ref(&lp.docker_image);
                        if old_image != image {
                            stale_images.insert(old_image);
                        }
                    }
                }
                // Don't record the new version, so the next sync retries the pull.
                // An existing pattern keeps its old image in the meantime.
                Err(e) => error!("Failed to pull {} for pattern {}: {:#}", image, rp.identifier, e),
            }
        }

        // Settings that don't need a new image (e.g. enabling/disabling a
        // pattern) are applied on every sync, not only when `changed` moves.
        sqlx::query("UPDATE patterns SET name = ?, duration = ?, enabled = ? WHERE identifier = ?")
            .bind(&rp.name).bind(rp.duration).bind(rp.enabled).bind(&rp.identifier)
            .execute(db).await?;
    }

    let remote_ids: HashSet<&String> = remote_patterns.iter().map(|rp| &rp.identifier).collect();
    for lp in &local_patterns {
        if !remote_ids.contains(&lp.identifier) {
            info!("Removing obsolete pattern: {}", lp.identifier);
            sqlx::query("DELETE FROM patterns WHERE identifier = ?").bind(&lp.identifier).execute(db).await?;
            stale_images.insert(normalize_image_ref(&lp.docker_image));
        }
    }

    remove_unused_images(db, docker, stale_images).await
}

// --- Container Helpers ---

async fn prepare_container(docker: &Docker, p: &Pattern, cfg: &ManagerConfig) -> Result<(String, String)> {
    let run_id = Uuid::new_v4().simple().to_string();
    let container_name = format!("jelka-runner-{}", run_id);
    let pattern_pipe = format!("/tmp/jelka_p_{}", run_id);
    
    // Interaction RAM disk path
    let interaction_shm = "/dev/shm/jelka_interaction";

    let uid = getuid().as_raw().to_string();
    let gid = getgid().as_raw().to_string();

    if !Path::new(&pattern_pipe).exists() {
        mkfifo(pattern_pipe.as_str(), Mode::S_IRWXU | Mode::S_IRWXG | Mode::S_IRWXO)?;
        std::fs::set_permissions(&pattern_pipe, std::fs::Permissions::from_mode(0o777))?;
    }

    let config = DockerConfig {
        image: Some(p.docker_image.clone()),
        user: Some(format!("{}:{}", uid, gid)),
        host_config: Some(HostConfig {
            binds: Some(vec![
                format!("{}:{}", pattern_pipe, cfg.global_pipe),
                format!("{}:/app/positions.csv:ro", cfg.position_location),
                // NEW: Mount the RAM disk read-only to the container
                format!("{}:/interaction:ro", interaction_shm) 
            ]),
            network_mode: Some("host".into()), 
            ..Default::default()
        }),
        env: Some(vec![
            format!("JELKA_POSITIONS=/app/positions.csv"),
            format!("JELKA_INTERACTION=/interaction") // Optional: let the app know where to look
        ]), 
        ..Default::default()
    };
    
    if let Err(e) = docker.create_container(
        Some(CreateContainerOptions { name: container_name.as_str(), ..Default::default() }),
        config
    ).await {
        let _ = std::fs::remove_file(&pattern_pipe);
        return Err(e.into());
    }

    Ok((container_name, pattern_pipe))
}

/// Kills and removes a runner container. Errors are logged, not returned.
/// (force-remove sends SIGKILL right away. A pattern runs as PID 1, which
/// ignores SIGTERM unless it installs a handler, so a graceful stop would
/// usually just wait out its timeout between patterns.)
async fn destroy_container(docker: &Docker, container_name: &str) {
    let options = RemoveContainerOptions { force: true, ..Default::default() };
    if let Err(e) = docker.remove_container(container_name, Some(options)).await {
        warn!("Failed to remove container {}: {}", container_name, e);
    }
}

async fn get_container_logs(docker: &Docker, container_name: &str) -> String {
    let mut logs = docker.logs(container_name, Some(LogsOptions::<String> { 
        stdout: true, stderr: true, tail: "20".into(), ..Default::default() 
    }));
    let mut output = String::new();
    while let Some(Ok(log)) = logs.next().await { 
        output.push_str(&log.to_string()); 
    }
    output
}

// --- Background Tasks ---

async fn sse_listener(state_lock: Arc<Mutex<AppState>>, docker: Docker) {
    let client = reqwest::Client::new();
    loop {
        let (url, token) = { 
            let s = state_lock.lock().await; 
            (format!("{}/runner/events/control", s.config.server_addr), s.config.token.clone()) 
        };

        if let Ok(res) = client.get(&url).header("Authorization", format!("Token {}", token)).header("Accept", "text/event-stream").send().await {
            info!("SSE Connected.");
            let stream = res.bytes_stream().map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e));
            let reader = StreamReader::new(stream);
            let mut lines = BufReader::new(reader).lines();
            
            let mut current_event = String::new(); 
            let mut data_buffer = String::new();

            while let Ok(Some(line)) = lines.next_line().await {
                if line.is_empty() {
                    if !data_buffer.is_empty() {
                        match current_event.as_str() {
                            "run" => if let Ok(v) = serde_json::from_str::<serde_json::Value>(&data_buffer) {
                                if let Some(id) = v["identifier"].as_str() { 
                                    let mut s = state_lock.lock().await;
                                    s.interruption = Some(id.to_string());
                                    s.notify.notify_one();
                                }
                            },
                            "patterns" => if let Ok(rem) = serde_json::from_str::<Vec<RemotePattern>>(&data_buffer) {
                                let (db, d, cfg) = { let s = state_lock.lock().await; (s.db.clone(), docker.clone(), s.config.clone()) };
                                tokio::spawn(async move {
                                    if let Err(e) = process_patterns_update(&db, &d, &cfg, rem).await {
                                        error!("Pattern sync failed: {:#}", e);
                                    }
                                });
                            },
                            _ => {}
                        }
                    }
                    data_buffer.clear(); current_event.clear();
                } else if let Some(e) = line.strip_prefix("event: ") { current_event = e.trim().to_string(); }
                else if let Some(d) = line.strip_prefix("data: ") { data_buffer.push_str(d.trim()); }
            }
        }
        sleep(Duration::from_secs(5)).await;
    }
}

// --- Main Runner ---

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    info!("Jelka Manager Initializing...");

    let settings = config::Config::builder().add_source(config::File::with_name("config")).build()?;
    let config: ManagerConfig = settings.try_deserialize()?;

    std::fs::create_dir_all("data")?;
    let conn = SqliteConnectOptions::from_str(&config.db_url)?.create_if_missing(true).journal_mode(sqlx::sqlite::SqliteJournalMode::Wal);
    let pool = SqlitePoolOptions::new().connect_with(conn).await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS patterns (identifier TEXT PRIMARY KEY, name TEXT, docker_image TEXT, duration INTEGER, enabled BOOLEAN, changed DATETIME, last_run DATETIME)").execute(&pool).await?;

    let docker = Docker::connect_with_unix(&config.docker_socket, 120, bollard::API_DEFAULT_VERSION)?;

    // 1. Clean/Create the RAM directory on startup
    let shm_path = "/dev/shm/jelka_interaction".to_string();
    if Path::new(&shm_path).exists() {
        let _ = std::fs::remove_dir_all(&shm_path);
    }
    std::fs::create_dir_all(&shm_path)?;
    // std::fs::set_permissions(&shm_path, std::fs::Permissions::from_mode(0o777))?;

    // 2. Spawn the listener
    let interact_url = config.interaction_url.clone(); // Or load from config if different
    let interact_token = config.token.clone();
    let interact_shm = shm_path.clone();
    
    tokio::spawn(async move {
        // start_interaction_listener(interact_url, interact_token, interact_shm).await;
    });

    println!("Listing ontainers");

    // Remove runner containers left over from a previous run (crash/restart);
    // some may still be running and using memory. The list is taken before we
    // create any container of our own. Docker filters by name, and removal runs
    // in the background because there can be many of them.
    let mut filters = HashMap::new();
    filters.insert("name".to_string(), vec!["jelka-runner-".to_string()]);
    match docker.list_containers(Some(ListContainersOptions { all: true, filters, ..Default::default() })).await {
        Ok(leftovers) => {
            let ids: Vec<String> = leftovers.into_iter().filter_map(|c| c.id).collect();
            if !ids.is_empty() {
                info!("Removing {} leftover runner containers in the background", ids.len());
                let d = docker.clone();
                tokio::spawn(async move {
                    futures_util::stream::iter(ids)
                        .for_each_concurrent(4, |id| {
                            let d = d.clone();
                            async move { destroy_container(&d, &id).await }
                        })
                        .await;
                    info!("Leftover runner containers removed.");
                });
            }
        }
        Err(e) => warn!("Could not list leftover runner containers: {}", e),
    }

    println!("Zlistano");

    let state = Arc::new(Mutex::new(AppState {
        db: pool.clone(),
        interruption: None,
        config: config.clone(),
        notify: Arc::new(Notify::new())
    }));
    
    println!("Neki z bazo");

    let (db_c, cfg_c, dock_c) = (pool.clone(), config.clone(), docker.clone());
    tokio::spawn(async move {
        let client = reqwest::Client::new();
        let result = async {
            let rem = client.get(format!("{}/runner/patterns", cfg_c.server_addr)).send().await?
                .error_for_status()?
                .json::<Vec<RemotePattern>>().await?;
            process_patterns_update(&db_c, &dock_c, &cfg_c, rem).await
        }.await;
        if let Err(e) = result {
            error!("Initial pattern sync failed: {:#}", e);
        }
    });

   println!("Neki drugega");

    tokio::spawn(sse_listener(state.clone(), docker.clone()));
    let cfg_p = config.clone();
    tokio::spawn(async move {
        let client = reqwest::Client::new();
        loop {
            let _ = client.post(format!("{}/runner/state/ping", cfg_p.server_addr)).header("Authorization", format!("Token {}", cfg_p.token)).send().await;
            sleep(Duration::from_secs(30)).await;
        }
    });

    let mut current_p: Option<Pattern> = None;
    let mut next_pattern_data: Option<(Pattern, String, String)> = None;
    let _ = std::fs::read_dir("/tmp")?.for_each(|entry| {
        if let Ok(entry) = entry {
            let path = entry.path();
            if path.to_str().map_or(false, |s| s.contains("jelka_p_")) {
                let _ = std::fs::remove_file(path);
            }
        }
    });
       loop {
        // --- STEP 1: Check for Interruption & Cleanup Preload ---
        // If an interruption occurred, the preloaded "sequential" pattern is wrong.
        // We must drop it to free resources and allow the interruption to load immediately.
        let interruption_pending = state.lock().await.interruption.is_some();
        if interruption_pending && next_pattern_data.is_some() {
            info!("Interruption detected. Dropping pre-loaded sequential pattern.");
            if let Some((_, name, pipe)) = next_pattern_data.take() {
                destroy_container(&docker, &name).await;
                let _ = tokio::fs::remove_file(&pipe).await;
            }
        }

        // --- STEP 2: Determine Next Pattern ---
        let (p, container_name, p_pipe) = match next_pattern_data.take() {
            Some(data) => data,
            None => {
                let (pat, cfg) = {
                    let mut s = state.lock().await;
                    let id_inter = s.interruption.take();
                    let p_res = if let Some(id) = id_inter {
                        sqlx::query_as::<_, Pattern>("SELECT * FROM patterns WHERE identifier = ?").bind(id).fetch_optional(&s.db).await?
                    } else {
                        get_next_pattern(&s.db, current_p.as_ref()).await?
                    };
                    (p_res, s.config.clone())
                };
                match pat {
                    Some(pat) => { 
                        // Prepare the container
                        match prepare_container(&docker, &pat, &cfg).await {
                            Ok((name, pipe)) => (pat, name, pipe),
                            Err(e) => {
                                error!("Failed to prepare container for {}: {}", pat.identifier, e);
                                // Move past it, or the rotation retries this same pattern forever.
                                current_p = Some(pat);
                                sleep(Duration::from_secs(1)).await;
                                continue;
                            }
                        }
                    },
                    None => { sleep(Duration::from_secs(5)).await; continue; }
                }
            }
        };

        // Notify server
        let _ = reqwest::Client::new().post(format!("{}/runner/state/started", config.server_addr))
            .header("Authorization", format!("Token {}", config.token))
            .json(&serde_json::json!({"pattern": p.identifier, "started": Utc::now()})).send().await;

        // --- STEP 3: Start Throttler & Container ---
        let (ready_tx, ready_rx) = oneshot::channel();
        let t_pipe = p_pipe.clone();
        let g_pipe = config.global_pipe.clone(); 
        
        let throttler_handle = tokio::spawn(async move {
            if let Err(e) = start_throttler(t_pipe, g_pipe, 1000, ready_tx).await { 
                error!("Throttler error: {}", e); 
            }
        });

        let _ = ready_rx.await; // Wait for throttler to open pipe
        info!(">>> Starting: {} ({})", p.name, p.identifier);
        
        if let Err(e) = docker.start_container(&container_name, None::<StartContainerOptions<String>>).await {
            error!("Start failed for {}: {}", p.identifier, e);
            // Cleanup on start fail
            destroy_container(&docker, &container_name).await;
            throttler_handle.abort();
            let _ = tokio::fs::remove_file(&p_pipe).await;
            // Move past it, or the rotation retries this same pattern forever.
            current_p = Some(p);
            sleep(Duration::from_secs(1)).await;
            continue;
        }

        current_p = Some(p.clone());
        let _ = sqlx::query("UPDATE patterns SET last_run = ? WHERE identifier = ?").bind(Utc::now()).bind(&p.identifier).execute(&pool).await;

        let end = Utc::now() + ChronoDuration::seconds(p.duration);
        let preload_time = end - ChronoDuration::seconds(config.load_time_secs);
        let mut preloaded = false;

        // --- STEP 4: Execution Loop with Immediate Interruption Handling ---
        // Get the notify handle for the loop
        let notify = state.lock().await.notify.clone();

        loop {
            // Calculate time remaining for this pattern
            let now = Utc::now();
            if now >= end { break; }

            // Check if container is still alive
            match docker.inspect_container(&container_name, None).await {
                Ok(resp) => if let Some(st) = resp.state { 
                    if st.running == Some(false) { 
                        warn!("Container exited code {:?}.", st.exit_code);
                        break; 
                    } 
                },
                Err(_) => break,
            }

            // Preloading logic
            if !preloaded && now >= preload_time {
                // Ensure we don't preload if we are about to be interrupted
                if state.lock().await.interruption.is_none() {
                    let s = state.lock().await;
                    if let Ok(Some(nxt)) = get_next_pattern(&s.db, Some(&p)).await {
                        info!("Look-ahead: Pre-loading {}", nxt.identifier);
                        if let Ok((name, pipe)) = prepare_container(&docker, &nxt, &s.config).await {
                            next_pattern_data = Some((nxt, name, pipe)); 
                            preloaded = true;
                        }
                    }
                }
            }

            // KEY FIX: Use select! instead of sleep
            tokio::select! {
                // Case A: Interruption signal received
                _ = notify.notified() => {
                    // notify_one() leaves a permit behind when nobody is waiting. If the
                    // interruption arrived during the previous cleanup, STEP 2 already
                    // picked it up and it is the pattern running now, so only stop if an
                    // interruption is still pending.
                    if state.lock().await.interruption.is_some() {
                        info!("Interruption triggered! stopping current pattern.");
                        break;
                    }
                }
                // Case B: Wait for next tick (500ms) or end of pattern
                _ = sleep(Duration::from_millis(500)) => {}
            }
        }

        // --- Cleanup ---
        // Must be awaited: a bollard future that is dropped without `.await` sends
        // nothing to Docker, and the pattern would keep running.
        destroy_container(&docker, &container_name).await;

        throttler_handle.abort();
        let _ = throttler_handle.await; 

        if let Err(e) = tokio::fs::remove_file(&p_pipe).await {
            debug!("Failed to delete pattern pipe (might be already gone): {}", e);
        }
        info!("<<< Finished: {}", p.identifier); 
    } 
}
