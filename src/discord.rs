use discord_rich_presence::{DiscordIpc, DiscordIpcClient, activity};
use log::{debug, error, info, warn};
use serde_json::json;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::config::StatusDisplay;
use crate::media::PlaybackState;
use crate::presence::{ActivityType, Presence};

// Timestamps this far out render as a frozen clock in Discord
const PAUSED_OFFSET: i64 = 9999 * 3600;
const RECONNECT_INTERVAL: Duration = Duration::from_secs(5);
const PAUSED_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const MAX_FIELD_BYTES: usize = 128;

// Opcodes in Discord's IPC framing
const OP_FRAME: u32 = 1;
const OP_CLOSE: u32 = 2;

enum Command {
    Update(Presence),
    Clear,
    Shutdown(tokio::sync::oneshot::Sender<()>),
}

enum SendResult {
    Sent,
    RetryLater,
    Failed,
}

/// The IPC client is synchronous and timeout-free, so it lives on a dedicated
/// thread; the async side only posts commands, and a stalled Discord cannot
/// block the runtime or shutdown.
#[derive(Clone)]
pub struct DiscordHandle {
    tx: mpsc::Sender<Command>,
}

impl DiscordHandle {
    pub fn update(&self, presence: Presence) {
        let _ = self.tx.send(Command::Update(presence));
    }

    pub fn clear(&self) {
        let _ = self.tx.send(Command::Clear);
    }

    /// The returned receiver resolves once the actor has disconnected and
    /// exited (immediately if already gone). Bound the wait: a hung Discord
    /// pipe can block the actor indefinitely — the detached thread dies with
    /// the process.
    pub fn shutdown(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        let _ = self.tx.send(Command::Shutdown(ack_tx));
        ack_rx
    }
}

pub fn spawn(client_id: &str) -> DiscordHandle {
    let (tx, rx) = mpsc::channel();
    let client_id = client_id.to_string();
    thread::spawn(move || actor(&client_id, &rx));
    DiscordHandle { tx }
}

struct Connection {
    client: DiscordIpcClient,
    connected: bool,
    retrying_quietly: bool,
}

impl Connection {
    fn new(client_id: &str) -> Self {
        Self {
            client: DiscordIpcClient::new(client_id),
            connected: false,
            retrying_quietly: false,
        }
    }

    fn reset_client(&mut self) {
        let id = self.client.get_client_id().to_string();
        self.client = DiscordIpcClient::new(&id);
        self.connected = false;
    }

    fn ensure_connected(&mut self) -> bool {
        if self.connected {
            return true;
        }
        match handshake(&mut self.client) {
            Ok(_) => {
                info!("Connected to Discord");
                self.connected = true;
                self.retrying_quietly = false;
            }
            Err(e) => {
                self.reset_client();
                if self.retrying_quietly {
                    debug!("Discord connect failed: {}", e);
                } else {
                    warn!("Discord connect failed (will keep retrying quietly): {}", e);
                    self.retrying_quietly = true;
                }
            }
        }
        self.connected
    }

    fn disconnect(&mut self) {
        if self.connected {
            let _ = self.client.close();
            self.reset_client();
        }
    }

    fn send_presence(&mut self, p: &Presence) -> SendResult {
        let was_connected = self.connected;
        if !self.ensure_connected() {
            return SendResult::RetryLater;
        }
        match self.client.set_activity(build_activity(p, unix_now())) {
            Ok(_) => SendResult::Sent,
            Err(e) if was_connected => {
                warn!("Presence update failed ({}), reconnecting...", e);
                self.disconnect();
                if !self.ensure_connected() {
                    return SendResult::RetryLater;
                }
                match self.client.set_activity(build_activity(p, unix_now())) {
                    Ok(_) => SendResult::Sent,
                    Err(e) => {
                        error!("Presence update failed after reconnect: {}", e);
                        self.disconnect();
                        SendResult::Failed
                    }
                }
            }
            Err(e) => {
                error!("Presence update failed: {}", e);
                self.disconnect();
                SendResult::Failed
            }
        }
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn next_timeout(
    has_pending: bool,
    paused_since: Option<Instant>,
    now: Instant,
) -> Option<Duration> {
    let retry_wait = has_pending.then_some(RECONNECT_INTERVAL);
    let pause_wait = paused_since
        .map(|since| PAUSED_TIMEOUT.saturating_sub(now.saturating_duration_since(since)));
    match (retry_wait, pause_wait) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn actor(client_id: &str, rx: &mpsc::Receiver<Command>) {
    let mut conn = Connection::new(client_id);
    conn.ensure_connected();
    let mut pending: Option<(Presence, Instant)> = None;
    let mut paused_since: Option<Instant> = None;

    loop {
        let cmd = match next_timeout(pending.is_some(), paused_since, Instant::now()) {
            Some(dur) => match rx.recv_timeout(dur) {
                Ok(cmd) => cmd,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if paused_since.is_some_and(|s| s.elapsed() >= PAUSED_TIMEOUT) {
                        info!("Clearing presence after extended pause");
                        paused_since = None;
                        pending = None;
                        if conn.connected && conn.client.clear_activity().is_err() {
                            conn.disconnect();
                        }
                        continue;
                    }
                    if let Some((mut p, received_at)) = pending.take() {
                        if p.playback_state == PlaybackState::Playing {
                            let elapsed = received_at.elapsed().as_millis() as u64;
                            p.progress_ms = p.progress_ms.saturating_add(elapsed);
                            if p.duration_ms > 0 {
                                p.progress_ms = p.progress_ms.min(p.duration_ms);
                            }
                        }
                        if matches!(conn.send_presence(&p), SendResult::RetryLater) {
                            pending = Some((p, Instant::now()));
                        }
                    }
                    continue;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            },
            None => match rx.recv() {
                Ok(cmd) => cmd,
                Err(_) => break,
            },
        };

        match cmd {
            Command::Update(p) => {
                let is_paused = matches!(
                    p.playback_state,
                    PlaybackState::Paused | PlaybackState::Buffering
                );
                match conn.send_presence(&p) {
                    SendResult::Sent => {
                        pending = None;
                        paused_since = is_paused.then(Instant::now);
                    }
                    SendResult::RetryLater => {
                        pending = Some((p, Instant::now()));
                        paused_since = is_paused.then(Instant::now);
                    }
                    SendResult::Failed => {
                        pending = None;
                        paused_since = None;
                    }
                }
            }
            Command::Clear => {
                pending = None;
                paused_since = None;
                if conn.connected && conn.client.clear_activity().is_err() {
                    conn.disconnect();
                }
            }
            Command::Shutdown(ack) => {
                conn.disconnect();
                let _ = ack.send(());
                return;
            }
        }
    }
    conn.disconnect();
}

/// `DiscordIpcClient::connect` reads the handshake reply and discards it, so a
/// rejected client id looks like a healthy connection until the first write
/// fails with a bare "failed to write to IPC socket". Handshake by hand instead
/// and report what Discord actually said.
fn handshake(client: &mut DiscordIpcClient) -> Result<(), String> {
    let client_id = client.get_client_id().to_string();
    client.connect_ipc().map_err(|e| e.to_string())?;
    client
        .send(json!({ "v": 1, "client_id": client_id }), 0)
        .map_err(|e| e.to_string())?;
    match client.recv().map_err(|e| e.to_string())? {
        (OP_FRAME, _) => Ok(()),
        (OP_CLOSE, payload) => Err(format!(
            "Discord rejected client id {}: {}",
            client_id,
            payload["message"].as_str().unwrap_or("connection closed")
        )),
        (op, _) => Err(format!("unexpected handshake opcode {}", op)),
    }
}

fn secs(ms: u64) -> i64 {
    (ms / 1000) as i64
}

fn fit_discord(s: &str) -> Option<&str> {
    if s.chars().count() < 2 {
        return None;
    }
    if s.len() <= MAX_FIELD_BYTES {
        return Some(s);
    }
    let mut end = MAX_FIELD_BYTES;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let sliced = &s[..end];
    (sliced.chars().count() >= 2).then_some(sliced)
}

fn build_activity(p: &Presence, now: i64) -> activity::Activity<'_> {
    let display = match p.status_display {
        StatusDisplay::Name => activity::StatusDisplayType::Name,
        StatusDisplay::State => activity::StatusDisplayType::State,
        StatusDisplay::Details => activity::StatusDisplayType::Details,
    };
    let activity_type = match p.activity_type {
        ActivityType::Listening => activity::ActivityType::Listening,
        ActivityType::Watching => activity::ActivityType::Watching,
    };

    let mut b = activity::Activity::new()
        .activity_type(activity_type)
        .status_display_type(display);

    // Discord rejects strings under 2 chars or over 128 bytes
    if let Some(details) = fit_discord(&p.details) {
        b = b.details(details);
    }
    if let Some(state) = fit_discord(&p.state) {
        b = b.state(state);
    }

    if p.show_timestamps {
        b = match p.playback_state {
            PlaybackState::Playing => {
                let played = secs(p.progress_ms);
                let remaining = secs(p.duration_ms.saturating_sub(p.progress_ms));
                b.timestamps(
                    activity::Timestamps::new()
                        .start(now - played)
                        .end(now + remaining),
                )
            }
            PlaybackState::Paused | PlaybackState::Buffering => b.timestamps(
                activity::Timestamps::new()
                    .start(now + PAUSED_OFFSET)
                    .end(now + PAUSED_OFFSET + secs(p.duration_ms)),
            ),
        };
    }

    let mut assets = activity::Assets::new();
    let mut has_assets = false;
    if !p.large_image.is_empty() {
        assets = assets.large_image(&p.large_image);
        has_assets = true;
    }
    if let Some(text) = fit_discord(&p.large_image_text) {
        assets = assets.large_text(text);
        has_assets = true;
    }
    if p.playback_state == PlaybackState::Paused {
        assets = assets.small_image("paused").small_text("Paused");
        has_assets = true;
    }
    if has_assets {
        b = b.assets(assets);
    }

    if !p.buttons.is_empty() {
        b = b.buttons(
            p.buttons
                .iter()
                .take(2)
                .map(|btn| activity::Button::new(&btn.label, &btn.url))
                .collect(),
        );
    }

    b
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::presence::Button;

    fn presence() -> Presence {
        Presence {
            details: "Some Movie".into(),
            state: "Drama".into(),
            large_image: "https://img.example/x.jpg".into(),
            large_image_text: "Some Movie".into(),
            progress_ms: 90_000,
            duration_ms: 600_000,
            show_timestamps: true,
            activity_type: ActivityType::Watching,
            status_display: StatusDisplay::Details,
            playback_state: PlaybackState::Playing,
            buttons: Vec::new(),
        }
    }

    fn to_json(p: &Presence, now: i64) -> serde_json::Value {
        serde_json::to_value(build_activity(p, now)).unwrap()
    }

    #[test]
    fn playing_timestamps_span_the_item() {
        let v = to_json(&presence(), 1_000_000);
        assert_eq!(v["timestamps"]["start"], 1_000_000 - 90);
        assert_eq!(v["timestamps"]["end"], 1_000_000 + 510);
    }

    #[test]
    fn paused_timestamps_freeze_the_clock_and_show_the_pause_badge() {
        let mut p = presence();
        p.playback_state = PlaybackState::Paused;
        let v = to_json(&p, 1_000_000);
        assert_eq!(v["timestamps"]["start"], 1_000_000 + PAUSED_OFFSET);
        assert_eq!(v["timestamps"]["end"], 1_000_000 + PAUSED_OFFSET + 600);
        assert_eq!(v["assets"]["small_image"], "paused");
    }

    #[test]
    fn timestamps_omitted_when_progress_disabled() {
        let mut p = presence();
        p.show_timestamps = false;
        assert!(to_json(&p, 0).get("timestamps").is_none());
    }

    #[test]
    fn strings_under_two_chars_are_omitted() {
        let mut p = presence();
        p.details = "X".into();
        p.state = "".into();
        p.large_image_text = "".into();
        let v = to_json(&p, 0);
        assert!(v.get("details").is_none());
        assert!(v.get("state").is_none());
        assert!(v["assets"].get("large_text").is_none());
    }

    #[test]
    fn long_fields_are_truncated_to_discord_limit() {
        let mut p = presence();
        p.details = "ÅÄÖ · ".repeat(30);
        let v = to_json(&p, 0);
        let details = v["details"].as_str().unwrap();
        assert!(details.len() <= MAX_FIELD_BYTES);
        assert!(details.chars().count() >= 2);
    }

    #[test]
    fn buttons_are_capped_at_two() {
        let mut p = presence();
        p.buttons = (1..=3)
            .map(|i| Button {
                label: format!("B{i}"),
                url: format!("https://example.com/{i}"),
            })
            .collect();
        let v = to_json(&p, 0);
        assert_eq!(v["buttons"].as_array().unwrap().len(), 2);
        assert_eq!(v["buttons"][0]["label"], "B1");
    }

    #[test]
    fn listening_uses_listening_type_and_configured_display() {
        let mut p = presence();
        p.activity_type = ActivityType::Listening;
        p.status_display = StatusDisplay::State;
        let v = to_json(&p, 0);
        assert_eq!(v["type"], 2);
        assert_eq!(v["status_display_type"], 1);
        let v = to_json(&presence(), 0);
        assert_eq!(v["type"], 3);
        assert_eq!(v["status_display_type"], 2);
    }

    #[test]
    fn next_timeout_picks_earliest_deadline() {
        let now = Instant::now();
        assert_eq!(next_timeout(false, None, now), None);
        assert_eq!(next_timeout(true, None, now), Some(RECONNECT_INTERVAL));
        assert_eq!(next_timeout(false, Some(now), now), Some(PAUSED_TIMEOUT));
        assert_eq!(next_timeout(true, Some(now), now), Some(RECONNECT_INTERVAL));
    }
}
