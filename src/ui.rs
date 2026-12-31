use crate::discord::DiscordClient;
use crate::ffmpeg::FfmpegTools;
use crate::migrator::run_migration;
use crate::models::{
    format_bytes, DiscordChannel, DiscordGuild, LogEntry, LogLevel, MigrationRequest,
    MigrationStats, MigrationStatus, StoatChannel, StoatServer, WorkerEvent,
};
use crate::stoat::{StoatClient, DEFAULT_STOAT_API_URL, DEFAULT_STOAT_AUTUMN_URL};
use chrono::Local;
use egui::{Color32, RichText, ScrollArea, Stroke, Vec2};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::runtime::Runtime;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

const MAX_LOG_ITEMS: usize = 200;

#[derive(Default, Serialize, Deserialize)]
struct SavedSettings {
    #[serde(default)]
    discord_token: String,
    #[serde(default)]
    stoat_token: String,
    #[serde(default)]
    stoat_api_url: String,
    #[serde(default)]
    stoat_autumn_override: String,
    #[serde(default)]
    ffmpeg_path: Option<String>,
}

fn settings_file_path() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        std::env::var_os("APPDATA")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .map(PathBuf::from)
            .map(|p| p.join("discord_to_stoat_migrator").join("settings.json"))
    }
    #[cfg(not(windows))]
    {
        std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME")
                    .map(PathBuf::from)
                    .map(|p| p.join(".config"))
            })
            .map(|p| p.join("discord_to_stoat_migrator").join("settings.json"))
    }
}

fn load_saved_settings() -> Option<SavedSettings> {
    let path = settings_file_path()?;
    let raw = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&raw).ok()
}

pub struct MigratorApp {
    rt: Arc<Runtime>,
    tx: UnboundedSender<WorkerEvent>,
    rx: UnboundedReceiver<WorkerEvent>,

    // Screenshot automation
    screenshot_path: Option<PathBuf>,
    frame_count: u32,
    screenshot_requested: bool,
    screenshot_saved: bool,
    screenshot_saved_flag: Arc<AtomicBool>,
    repaint_pump_started: bool,
    post_save_frames: u32,

    // Discord state
    discord_token: String,
    show_discord_token: bool,
    discord_connecting: bool,
    discord_bot_tag: Option<String>,
    discord_guilds: Vec<DiscordGuild>,
    selected_discord_guild_id: Option<String>,
    discord_channels: Vec<DiscordChannel>,
    selected_discord_channel_id: Option<String>,
    manual_discord_channel_id: String,
    discord_status_err: Option<String>,

    // Stoat state
    stoat_token: String,
    show_stoat_token: bool,
    stoat_connecting: bool,
    stoat_bot_name: Option<String>,
    stoat_api_url: String,
    stoat_autumn_override: String,
    show_stoat_advanced: bool,
    stoat_servers: Vec<StoatServer>,
    selected_stoat_server_id: Option<String>,
    stoat_all_channels: Vec<StoatChannel>,
    selected_stoat_channel_id: Option<String>,
    manual_stoat_channel_id: String,
    stoat_status_err: Option<String>,

    // FFmpeg & Options
    ffmpeg_tools: FfmpegTools,
    rate_limit_delay_ms: u64,
    max_upload_mb: f64,
    auto_compress_videos: bool,
    retain_masquerade: bool,
    include_timestamps: bool,
    resume_after_id: String,

    // Migration runtime
    status: MigrationStatus,
    stats: MigrationStats,
    cancel_flag: Option<Arc<AtomicBool>>,
    logs: Vec<LogEntry>,
}

impl MigratorApp {
    pub fn new(rt: Arc<Runtime>, screenshot_path: Option<PathBuf>) -> Self {
        let (tx, rx) = unbounded_channel();
        let saved = load_saved_settings();
        let mut ffmpeg_tools = FfmpegTools::detect();
        if let Some(ref s) = saved {
            if let Some(ref ff) = s.ffmpeg_path {
                let p = PathBuf::from(ff);
                if p.exists() {
                    let probe = p.parent().and_then(|dir| {
                        let fp = dir.join(if cfg!(windows) {
                            "ffprobe.exe"
                        } else {
                            "ffprobe"
                        });
                        if fp.is_file() { Some(fp) } else { None }
                    });
                    ffmpeg_tools.ffmpeg = Some(p);
                    if probe.is_some() {
                        ffmpeg_tools.ffprobe = probe;
                    }
                }
            }
        }

        let mut logs = Vec::new();
        logs.push(LogEntry {
            timestamp: Local::now().format("%H:%M:%S").to_string(),
            level: LogLevel::Info,
            text: format!(
                "Ready (OS: {}, Stoat API: {}, CDN: {}, max log history: {} entries).",
                std::env::consts::OS,
                DEFAULT_STOAT_API_URL,
                DEFAULT_STOAT_AUTUMN_URL,
                MAX_LOG_ITEMS
            ),
        });
        if let Some(ref s) = saved {
            let has_d = !s.discord_token.trim().is_empty();
            let has_s = !s.stoat_token.trim().is_empty();
            if has_d || has_s {
                logs.push(LogEntry {
                    timestamp: Local::now().format("%H:%M:%S").to_string(),
                    level: LogLevel::Info,
                    text: format!(
                        "Restored saved bot token(s) ({}{}).",
                        if has_d { "Discord" } else { "" },
                        if has_d && has_s { " + Stoat" } else if has_s { "Stoat" } else { "" }
                    ),
                });
            }
        }
        if let Some(p) = &ffmpeg_tools.ffmpeg {
            let ffprobe_note = ffmpeg_tools
                .ffprobe
                .as_ref()
                .map(|fp| format!("{}", fp.display()))
                .unwrap_or_else(|| "not found".to_string());
            logs.push(LogEntry {
                timestamp: Local::now().format("%H:%M:%S").to_string(),
                level: LogLevel::Success,
                text: format!(
                    "FFmpeg detected at: {} (FFprobe: {}).",
                    p.display(),
                    ffprobe_note
                ),
            });
        } else {
            logs.push(LogEntry {
                timestamp: Local::now().format("%H:%M:%S").to_string(),
                level: LogLevel::Warning,
                text: "FFmpeg not found in PATH or app folder. Click 'Browse FFmpeg...' to enable >20MB video/photo compression.".to_string(),
            });
        }

        let (discord_token, stoat_token, stoat_api_url, stoat_autumn_override) = match saved {
            Some(s) => (
                s.discord_token,
                s.stoat_token,
                if s.stoat_api_url.trim().is_empty() {
                    DEFAULT_STOAT_API_URL.to_string()
                } else {
                    s.stoat_api_url
                },
                s.stoat_autumn_override,
            ),
            None => (
                String::new(),
                String::new(),
                DEFAULT_STOAT_API_URL.to_string(),
                String::new(),
            ),
        };

        Self {
            rt,
            tx,
            rx,
            screenshot_path,
            frame_count: 0,
            screenshot_requested: false,
            screenshot_saved: false,
            screenshot_saved_flag: Arc::new(AtomicBool::new(false)),
            repaint_pump_started: false,
            post_save_frames: 0,

            discord_token,
            show_discord_token: false,
            discord_connecting: false,
            discord_bot_tag: None,
            discord_guilds: Vec::new(),
            selected_discord_guild_id: None,
            discord_channels: Vec::new(),
            selected_discord_channel_id: None,
            manual_discord_channel_id: String::new(),
            discord_status_err: None,

            stoat_token,
            show_stoat_token: false,
            stoat_connecting: false,
            stoat_bot_name: None,
            stoat_api_url,
            stoat_autumn_override,
            show_stoat_advanced: false,
            stoat_servers: Vec::new(),
            selected_stoat_server_id: None,
            stoat_all_channels: Vec::new(),
            selected_stoat_channel_id: None,
            manual_stoat_channel_id: String::new(),
            stoat_status_err: None,

            ffmpeg_tools,
            rate_limit_delay_ms: 1200,
            max_upload_mb: 19.0,
            auto_compress_videos: true,
            retain_masquerade: true,
            include_timestamps: false,
            resume_after_id: String::new(),

            status: MigrationStatus::Idle,
            stats: MigrationStats::default(),
            cancel_flag: None,
            logs,
        }
    }

    fn save_settings(&self) {
        let Some(path) = settings_file_path() else {
            return;
        };
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let payload = SavedSettings {
            discord_token: self.discord_token.clone(),
            stoat_token: self.stoat_token.clone(),
            stoat_api_url: self.stoat_api_url.clone(),
            stoat_autumn_override: self.stoat_autumn_override.clone(),
            ffmpeg_path: self
                .ffmpeg_tools
                .ffmpeg
                .as_ref()
                .map(|p| p.to_string_lossy().to_string()),
        };
        if let Ok(json) = serde_json::to_string_pretty(&payload) {
            if std::fs::write(&path, json).is_ok() {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
                }
            }
        }
    }

    fn append_log_entry(&mut self, entry: LogEntry) {
        self.logs.push(entry);
        if self.logs.len() > MAX_LOG_ITEMS {
            let drain = self.logs.len() - MAX_LOG_ITEMS;
            self.logs.drain(0..drain);
        }
    }

    fn push_log(&mut self, level: LogLevel, text: impl Into<String>) {
        self.append_log_entry(LogEntry {
            timestamp: Local::now().format("%H:%M:%S").to_string(),
            level,
            text: text.into(),
        });
    }

    fn poll_events(&mut self, ctx: &egui::Context) {
        while let Ok(ev) = self.rx.try_recv() {
            match ev {
                WorkerEvent::DiscordConnected { bot_tag, guilds } => {
                    self.discord_connecting = false;
                    self.discord_status_err = None;
                    let count = guilds.len();
                    let preview: Vec<String> = guilds
                        .iter()
                        .take(5)
                        .map(|g| format!("{} ({})", g.name, g.id))
                        .collect();
                    self.discord_bot_tag = Some(bot_tag.clone());
                    self.discord_guilds = guilds;
                    let first_gid = self.discord_guilds.first().map(|g| g.id.clone());
                    self.selected_discord_guild_id = first_gid.clone();
                    self.discord_channels.clear();
                    self.selected_discord_channel_id = None;
                    self.push_log(
                        LogLevel::Success,
                        format!(
                            "Connected to Discord as '{}' — {} server(s) found{}.",
                            bot_tag,
                            count,
                            if preview.is_empty() {
                                String::new()
                            } else {
                                format!(": {}", preview.join(", "))
                            }
                        ),
                    );
                    if let Some(gid) = first_gid {
                        self.load_discord_channels(gid, ctx);
                    } else {
                        self.push_log(
                            LogLevel::Warning,
                            "Discord bot is not a member of any servers yet. Invite the bot to a server and reconnect.",
                        );
                    }
                }
                WorkerEvent::DiscordChannelsLoaded { guild_id, channels } => {
                    if self.selected_discord_guild_id.as_deref() == Some(guild_id.as_str()) {
                        let count = channels.len();
                        let forum_count = channels.iter().filter(|c| c.is_forum()).count();
                        let thread_count = channels
                            .iter()
                            .filter(|c| matches!(c.kind, 10..=12))
                            .count();
                        let text_count = count.saturating_sub(forum_count + thread_count);
                        let srv_name = self
                            .discord_guilds
                            .iter()
                            .find(|g| g.id == guild_id)
                            .map(|g| g.name.as_str())
                            .unwrap_or(&guild_id);

                        self.selected_discord_channel_id =
                            channels.first().map(|c| c.id.clone());
                        self.discord_channels = channels;

                        if count == 0 {
                            self.push_log(
                                LogLevel::Warning,
                                format!(
                                    "Discord server '{}' returned 0 readable text/forum/thread channels. Ensure the bot has 'View Channel' permission.",
                                    srv_name
                                ),
                            );
                        } else {
                            self.push_log(
                                LogLevel::Info,
                                format!(
                                    "Loaded {} Discord channel(s) for '{}' ({} text/announcement, {} forum/media, {} thread(s)).",
                                    count, srv_name, text_count, forum_count, thread_count
                                ),
                            );
                        }
                    }
                }
                WorkerEvent::DiscordError(err) => {
                    self.discord_connecting = false;
                    self.discord_status_err = Some(err.clone());
                    self.push_log(LogLevel::Error, format!("Discord error: {}", err));
                }
                WorkerEvent::StoatConnected {
                    bot_name,
                    autumn_url,
                    ws_url,
                    servers,
                    channels,
                } => {
                    self.stoat_connecting = false;
                    self.stoat_status_err = None;
                    let s_count = servers.len();
                    let c_count = channels.len();
                    self.stoat_bot_name = Some(bot_name.clone());
                    self.stoat_servers = servers;
                    self.stoat_all_channels = channels;
                    self.selected_stoat_server_id =
                        self.stoat_servers.first().map(|s| s.id.clone());
                    self.sync_default_stoat_channel();
                    self.push_log(
                        LogLevel::Success,
                        format!(
                            "Connected to Stoat as '{}' — {} server(s), {} text channel(s) (WS: {}, CDN: {}).",
                            bot_name, s_count, c_count, ws_url, autumn_url
                        ),
                    );
                }
                WorkerEvent::StoatPartialConnected {
                    bot_name,
                    autumn_url,
                    ws_url,
                    ws_error,
                } => {
                    self.stoat_connecting = false;
                    self.stoat_bot_name = Some(format!("{} (manual channel ID)", bot_name));
                    self.stoat_status_err = Some(
                        "Gateway list unavailable — paste a Stoat Channel ID below to copy.".to_string(),
                    );
                    self.push_log(
                        LogLevel::Warning,
                        format!(
                            "Stoat bot '{}' authenticated via REST (CDN: {}), but WebSocket '{}' could not load server/channel lists ({}). You can still paste a Stoat Channel ID in 'Or Manual Stoat Channel ID'.",
                            bot_name, autumn_url, ws_url, ws_error
                        ),
                    );
                }
                WorkerEvent::StoatError(err) => {
                    self.stoat_connecting = false;
                    self.stoat_status_err = Some(err.clone());
                    self.push_log(LogLevel::Error, format!("Stoat error: {}", err));
                }
                WorkerEvent::Log(entry) => {
                    self.append_log_entry(entry);
                }
                WorkerEvent::Progress(stats) => {
                    if let Some(id) = &stats.last_discord_message_id {
                        self.resume_after_id = id.clone();
                    }
                    self.stats = stats;
                }
                WorkerEvent::Finished(res) => {
                    self.cancel_flag = None;
                    match res {
                        Ok(final_stats) => {
                            if let Some(id) = &final_stats.last_discord_message_id {
                                self.resume_after_id = id.clone();
                            }
                            self.stats = final_stats;
                            if self.status == MigrationStatus::Stopping {
                                self.status = MigrationStatus::Idle;
                            } else {
                                self.status = MigrationStatus::Completed;
                            }
                        }
                        Err(e) => {
                            self.status = MigrationStatus::Failed(e);
                        }
                    }
                }
            }
        }
    }

    fn sync_default_stoat_channel(&mut self) {
        let server_id = self.selected_stoat_server_id.as_deref();
        self.selected_stoat_channel_id = self
            .stoat_all_channels
            .iter()
            .find(|c| c.server.as_deref() == server_id)
            .map(|c| c.id.clone());
    }

    fn send_worker_log(tx: &UnboundedSender<WorkerEvent>, level: LogLevel, text: impl Into<String>) {
        let _ = tx.send(WorkerEvent::Log(LogEntry {
            timestamp: Local::now().format("%H:%M:%S").to_string(),
            level,
            text: text.into(),
        }));
    }

    fn connect_discord(&mut self, ctx: &egui::Context) {
        if self.discord_token.trim().is_empty() {
            self.discord_status_err = Some("Please paste a Discord bot token first.".to_string());
            return;
        }
        self.discord_connecting = true;
        self.discord_status_err = None;
        self.push_log(LogLevel::Info, "Connecting to Discord REST API (v10)...");
        let token = self.discord_token.clone();
        let tx = self.tx.clone();
        let ctx_clone = ctx.clone();

        self.rt.spawn(async move {
            let res = async {
                let client = DiscordClient::new(token)?;
                Self::send_worker_log(&tx, LogLevel::Info, "Verifying Discord bot token (GET /users/@me)...");
                let tag = client.get_bot_tag().await?;
                Self::send_worker_log(
                    &tx,
                    LogLevel::Info,
                    format!("Discord bot verified as '{}'. Fetching server list...", tag),
                );
                let guilds = client.list_guilds().await?;
                Ok::<_, anyhow::Error>((tag, guilds))
            }
            .await;

            match res {
                Ok((bot_tag, guilds)) => {
                    let _ = tx.send(WorkerEvent::DiscordConnected { bot_tag, guilds });
                }
                Err(e) => {
                    let _ = tx.send(WorkerEvent::DiscordError(format!("{:#}", e)));
                }
            }
            ctx_clone.request_repaint();
        });
    }

    fn load_discord_channels(&mut self, guild_id: String, ctx: &egui::Context) {
        let srv_name = self
            .discord_guilds
            .iter()
            .find(|g| g.id == guild_id)
            .map(|g| g.name.clone())
            .unwrap_or_else(|| guild_id.clone());
        self.push_log(
            LogLevel::Info,
            format!(
                "Loading Discord channels & forum threads for server '{}' ({})...",
                srv_name, guild_id
            ),
        );
        let token = self.discord_token.clone();
        let tx = self.tx.clone();
        let ctx_clone = ctx.clone();

        self.rt.spawn(async move {
            let res = async {
                let client = DiscordClient::new(token)?;
                client.list_channels(&guild_id).await
            }
            .await;

            match res {
                Ok(channels) => {
                    let _ = tx.send(WorkerEvent::DiscordChannelsLoaded { guild_id, channels });
                }
                Err(e) => {
                    let _ = tx.send(WorkerEvent::DiscordError(format!("{:#}", e)));
                }
            }
            ctx_clone.request_repaint();
        });
    }

    fn connect_stoat(&mut self, ctx: &egui::Context) {
        if self.stoat_token.trim().is_empty() {
            self.stoat_status_err = Some("Please paste a Stoat bot token first.".to_string());
            return;
        }
        self.stoat_connecting = true;
        self.stoat_status_err = None;
        let token = self.stoat_token.clone();
        let api_url = self.stoat_api_url.clone();
        let autumn_override = if self.stoat_autumn_override.trim().is_empty() {
            None
        } else {
            Some(self.stoat_autumn_override.clone())
        };
        self.push_log(
            LogLevel::Info,
            format!("Connecting to Stoat API ({})...", api_url),
        );
        let tx = self.tx.clone();
        let ctx_clone = ctx.clone();

        self.rt.spawn(async move {
            let mut client = match StoatClient::new(token, api_url, autumn_override.clone()) {
                Ok(c) => c,
                Err(e) => {
                    let _ = tx.send(WorkerEvent::StoatError(format!("{:#}", e)));
                    ctx_clone.request_repaint();
                    return;
                }
            };

            Self::send_worker_log(
                &tx,
                LogLevel::Info,
                format!("Discovering Stoat endpoints at {}/ ...", client.api_url()),
            );
            match client.discover(autumn_override.as_deref()).await {
                Ok(report) => Self::send_worker_log(&tx, LogLevel::Info, report),
                Err(e) => {
                    let _ = tx.send(WorkerEvent::StoatError(format!("{:#}", e)));
                    ctx_clone.request_repaint();
                    return;
                }
            }

            Self::send_worker_log(
                &tx,
                LogLevel::Info,
                "Verifying Stoat bot token via GET /users/@me...",
            );
            let bot_name = match client.get_bot_name().await {
                Ok(name) => {
                    Self::send_worker_log(
                        &tx,
                        LogLevel::Info,
                        format!("Stoat bot verified as '{}'. Connecting to WebSocket gateway for server/channel list...", name),
                    );
                    name
                }
                Err(e) => {
                    let _ = tx.send(WorkerEvent::StoatError(format!("{:#}", e)));
                    ctx_clone.request_repaint();
                    return;
                }
            };

            let autumn_url = client.autumn_url().to_string();
            let ws_url = client.ws_url().to_string();
            let tx_ws = tx.clone();
            match client
                .fetch_servers_and_channels(|msg| {
                    Self::send_worker_log(&tx_ws, LogLevel::Info, msg);
                })
                .await
            {
                Ok((servers, channels)) => {
                    let _ = tx.send(WorkerEvent::StoatConnected {
                        bot_name,
                        autumn_url,
                        ws_url,
                        servers,
                        channels,
                    });
                }
                Err(e) => {
                    let _ = tx.send(WorkerEvent::StoatPartialConnected {
                        bot_name,
                        autumn_url,
                        ws_url,
                        ws_error: format!("{:#}", e),
                    });
                }
            }
            ctx_clone.request_repaint();
        });
    }

    fn effective_discord_channel_id(&self) -> Option<String> {
        let manual = self.manual_discord_channel_id.trim();
        if !manual.is_empty() {
            Some(manual.to_string())
        } else {
            self.selected_discord_channel_id.clone()
        }
    }

    fn effective_stoat_channel_id(&self) -> Option<String> {
        let manual = self.manual_stoat_channel_id.trim();
        if !manual.is_empty() {
            Some(manual.to_string())
        } else {
            self.selected_stoat_channel_id.clone()
        }
    }

    fn start_migration(&mut self, ctx: &egui::Context) {
        let Some(discord_channel_id) = self.effective_discord_channel_id() else {
            self.push_log(
                LogLevel::Error,
                "Select a Source Discord Channel (or enter its ID) before starting.",
            );
            return;
        };
        let Some(stoat_channel_id) = self.effective_stoat_channel_id() else {
            self.push_log(
                LogLevel::Error,
                "Select a Destination Stoat Channel (or enter its ID) before starting.",
            );
            return;
        };
        if self.discord_token.trim().is_empty() || self.stoat_token.trim().is_empty() {
            self.push_log(
                LogLevel::Error,
                "Both Discord and Stoat bot tokens are required.",
            );
            return;
        }

        let cancel = Arc::new(AtomicBool::new(false));
        self.cancel_flag = Some(cancel.clone());
        self.status = MigrationStatus::Running;
        self.stats = MigrationStats::default();

        let req = MigrationRequest {
            discord_token: self.discord_token.clone(),
            discord_channel_id,
            stoat_token: self.stoat_token.clone(),
            stoat_api_url: self.stoat_api_url.clone(),
            stoat_autumn_url_override: if self.stoat_autumn_override.trim().is_empty() {
                None
            } else {
                Some(self.stoat_autumn_override.clone())
            },
            stoat_channel_id,
            rate_limit_delay_ms: self.rate_limit_delay_ms,
            max_upload_mb: self.max_upload_mb,
            auto_compress_videos: self.auto_compress_videos,
            retain_masquerade: self.retain_masquerade,
            include_timestamps: self.include_timestamps,
            resume_after_id: if self.resume_after_id.trim().is_empty() {
                None
            } else {
                Some(self.resume_after_id.trim().to_string())
            },
            ffmpeg_path: self
                .ffmpeg_tools
                .ffmpeg
                .as_ref()
                .map(|p| p.to_string_lossy().to_string()),
            ffprobe_path: self
                .ffmpeg_tools
                .ffprobe
                .as_ref()
                .map(|p| p.to_string_lossy().to_string()),
        };

        let tx = self.tx.clone();
        let ctx_clone = ctx.clone();
        let repaint: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            ctx_clone.request_repaint();
        });

        self.rt.spawn(async move {
            run_migration(req, cancel, tx, repaint).await;
        });
    }

    fn stop_migration(&mut self) {
        if let Some(flag) = &self.cancel_flag {
            flag.store(true, Ordering::Relaxed);
            self.status = MigrationStatus::Stopping;
            self.push_log(
                LogLevel::Warning,
                "Stopping after the current step finishes...",
            );
        }
    }

    fn handle_screenshot_mode(&mut self, ctx: &egui::Context) {
        let Some(target_path) = self.screenshot_path.clone() else {
            return;
        };

        if !self.repaint_pump_started {
            self.repaint_pump_started = true;
            let ctx_pump = ctx.clone();
            let done_flag = self.screenshot_saved_flag.clone();
            std::thread::spawn(move || {
                let start = std::time::Instant::now();
                while !done_flag.load(Ordering::Relaxed)
                    && start.elapsed() < std::time::Duration::from_secs(45)
                {
                    ctx_pump.request_repaint();
                    std::thread::sleep(std::time::Duration::from_millis(8));
                }
            });
        }

        self.frame_count += 1;
        if !self.screenshot_saved {
            ctx.request_repaint();
            ctx.request_repaint_after(std::time::Duration::from_millis(8));
        }

        if self.frame_count >= 120
            && (!self.screenshot_requested
                || (!self.screenshot_saved && self.frame_count % 20 == 0))
        {
            self.screenshot_requested = true;
            ctx.send_viewport_cmd(egui::ViewportCommand::Screenshot);
        }

        let captured = ctx.input(|i| {
            i.events.iter().find_map(|ev| {
                if let egui::Event::Screenshot { image, .. } = ev {
                    Some(image.clone())
                } else {
                    None
                }
            })
        });

        if let Some(color_img) = captured {
            if !self.screenshot_saved {
                self.screenshot_saved = true;
                self.screenshot_saved_flag.store(true, Ordering::Relaxed);
                if let Some(parent) = target_path.parent() {
                    if !parent.as_os_str().is_empty() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                }
                let width = color_img.width() as u32;
                let height = color_img.height() as u32;
                let rgba_bytes: Vec<u8> = color_img
                    .pixels
                    .iter()
                    .flat_map(|c| [c.r(), c.g(), c.b(), c.a()])
                    .collect();
                if let Some(buf) = image::RgbaImage::from_raw(width, height, rgba_bytes) {
                    if let Err(e) = buf.save(&target_path) {
                        eprintln!("Failed saving screenshot to {}: {}", target_path.display(), e);
                    }
                }
                ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            }
        }

        if self.screenshot_saved {
            self.post_save_frames += 1;
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            if self.post_save_frames >= 10 {
                std::process::exit(0);
            }
        }
    }
}

impl eframe::App for MigratorApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_events(ctx);

        // Dark, Discord/Stoat-inspired theme
        let mut style = (*ctx.style()).clone();
        style.visuals = egui::Visuals::dark();
        style.visuals.window_fill = Color32::from_rgb(24, 26, 32);
        style.visuals.panel_fill = Color32::from_rgb(24, 26, 32);
        style.visuals.widgets.noninteractive.bg_fill = Color32::from_rgb(33, 36, 45);
        style.visuals.widgets.inactive.bg_fill = Color32::from_rgb(43, 47, 58);
        style.visuals.widgets.hovered.bg_fill = Color32::from_rgb(58, 64, 80);
        style.visuals.selection.bg_fill = Color32::from_rgb(88, 101, 242);
        ctx.set_style(style);

        let is_running = matches!(
            self.status,
            MigrationStatus::Running | MigrationStatus::Stopping
        );

        let prev_guild = self.selected_discord_guild_id.clone();

        egui::CentralPanel::default()
            .frame(egui::Frame::none().fill(Color32::from_rgb(24, 26, 32)).inner_margin(16.0))
            .show(ctx, |ui| {
                // Header
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new("Discord -> Stoat.chat Channel Migrator")
                            .size(21.0)
                            .strong()
                            .color(Color32::from_rgb(240, 242, 248)),
                    );

                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let (status_text, status_col) = match &self.status {
                            MigrationStatus::Idle => ("Ready", Color32::from_rgb(90, 180, 120)),
                            MigrationStatus::Running => ("Migrating...", Color32::from_rgb(88, 101, 242)),
                            MigrationStatus::Stopping => ("Stopping...", Color32::from_rgb(230, 170, 60)),
                            MigrationStatus::Completed => ("Completed", Color32::from_rgb(70, 200, 120)),
                            MigrationStatus::Failed(_) => ("Error", Color32::from_rgb(235, 90, 90)),
                        };
                        badge(ui, status_text, status_col);

                        if ui.button("Browse FFmpeg...").clicked() {
                            if let Some(path) = rfd::FileDialog::new()
                                .set_title("Select ffmpeg executable (ffmpeg.exe on Windows)")
                                .pick_file()
                            {
                                let probe = path.parent().and_then(|dir| {
                                    let p = dir.join(if cfg!(windows) {
                                        "ffprobe.exe"
                                    } else {
                                        "ffprobe"
                                    });
                                    if p.is_file() { Some(p) } else { None }
                                });
                                self.push_log(
                                    LogLevel::Success,
                                    format!("FFmpeg selected: {}", path.display()),
                                );
                                self.ffmpeg_tools.ffmpeg = Some(path);
                                if probe.is_some() {
                                    self.ffmpeg_tools.ffprobe = probe;
                                }
                                self.save_settings();
                            }
                        }

                        if self.ffmpeg_tools.is_ready() {
                            badge(ui, "FFmpeg Ready", Color32::from_rgb(64, 165, 110));
                        } else {
                            badge(ui, "FFmpeg Missing", Color32::from_rgb(215, 145, 50));
                        }
                    });
                });
                ui.label(
                    RichText::new("Caches posts locally, shrinks videos & photos under 20 MB via FFmpeg, and copies in chronological order")
                        .size(12.5)
                        .color(Color32::from_rgb(160, 168, 184)),
                );

                ui.add_space(12.0);

                // Two balanced columns: Source (Discord) on the left, Destination (Stoat.chat) on the right
                ui.columns(2, |cols| {
                    // Left Column: Source (Discord)
                    column_card(&mut cols[0], |ui| {
                        ui.label(
                            RichText::new("Source (Discord)")
                                .size(16.0)
                                .strong()
                                .color(Color32::from_rgb(138, 152, 255)),
                        );
                        ui.add_space(6.0);

                        ui.label(
                            RichText::new("Discord Bot Token")
                                .size(12.0)
                                .color(Color32::from_rgb(190, 196, 210)),
                        );
                        ui.allocate_ui_with_layout(
                            Vec2::new(ui.available_width(), 28.0),
                            egui::Layout::right_to_left(egui::Align::Center),
                            |ui| {
                                let btn = ui.add_enabled(
                                    !self.discord_connecting && !is_running,
                                    egui::Button::new(if self.discord_connecting {
                                        "Loading..."
                                    } else {
                                        "Connect"
                                    }),
                                );
                                if btn.clicked() {
                                    self.connect_discord(ctx);
                                }
                                if ui
                                    .button(if self.show_discord_token { "Hide" } else { "Show" })
                                    .clicked()
                                {
                                    self.show_discord_token = !self.show_discord_token;
                                }
                                let tok_resp = ui.add(
                                    egui::TextEdit::singleline(&mut self.discord_token)
                                        .password(!self.show_discord_token)
                                        .desired_width(ui.available_width())
                                        .hint_text("Paste Discord Bot Token...")
                                        .interactive(!is_running),
                                );
                                if tok_resp.changed() {
                                    self.save_settings();
                                }
                            },
                        );

                        if let Some(tag) = &self.discord_bot_tag {
                            ui.label(
                                RichText::new(format!("Connected as {}", tag))
                                    .size(11.5)
                                    .color(Color32::from_rgb(95, 200, 130)),
                            );
                        } else if let Some(err) = &self.discord_status_err {
                            ui.label(
                                RichText::new(err)
                                    .size(11.5)
                                    .color(Color32::from_rgb(240, 100, 100)),
                            );
                        } else {
                            ui.label(
                                RichText::new("Needs View Channel + Read Message History permissions")
                                    .size(11.5)
                                    .color(Color32::from_rgb(140, 148, 165)),
                            );
                        }

                        ui.add_space(8.0);
                        ui.label(
                            RichText::new("Source (Discord) Server")
                                .size(12.0)
                                .color(Color32::from_rgb(190, 196, 210)),
                        );
                        let selected_guild_name = self
                            .discord_guilds
                            .iter()
                            .find(|g| Some(&g.id) == self.selected_discord_guild_id.as_ref())
                            .map(|g| g.name.clone())
                            .unwrap_or_else(|| "Select Discord Server...".to_string());

                        ui.add_enabled_ui(!is_running, |ui| {
                            egui::ComboBox::from_id_salt("discord_server_combo")
                                .width(ui.available_width())
                                .height(260.0)
                                .selected_text(selected_guild_name)
                                .show_ui(ui, |ui| {
                                    for g in &self.discord_guilds {
                                        ui.selectable_value(
                                            &mut self.selected_discord_guild_id,
                                            Some(g.id.clone()),
                                            &g.name,
                                        );
                                    }
                                });
                        });

                        ui.add_space(8.0);
                        ui.label(
                            RichText::new("Source (Discord) Channel")
                                .size(12.0)
                                .color(Color32::from_rgb(190, 196, 210)),
                        );
                        let selected_ch_name = self
                            .discord_channels
                            .iter()
                            .find(|c| Some(&c.id) == self.selected_discord_channel_id.as_ref())
                            .map(|c| c.display_name())
                            .unwrap_or_else(|| "Select Discord Channel...".to_string());

                        ui.add_enabled_ui(!is_running, |ui| {
                            egui::ComboBox::from_id_salt("discord_channel_combo")
                                .width(ui.available_width())
                                .height(340.0)
                                .selected_text(selected_ch_name)
                                .show_ui(ui, |ui| {
                                    for c in &self.discord_channels {
                                        ui.selectable_value(
                                            &mut self.selected_discord_channel_id,
                                            Some(c.id.clone()),
                                            c.display_name(),
                                        );
                                    }
                                });
                        });

                        ui.add_space(8.0);
                        ui.label(
                            RichText::new("Or Manual Discord Channel ID")
                                .size(11.5)
                                .color(Color32::from_rgb(150, 158, 175)),
                        );
                        ui.add(
                            egui::TextEdit::singleline(&mut self.manual_discord_channel_id)
                                .desired_width(ui.available_width())
                                .hint_text("Optional manual Discord Channel ID")
                                .interactive(!is_running),
                        );
                    });

                    // Right Column: Destination (Stoat.chat)
                    column_card(&mut cols[1], |ui| {
                        ui.horizontal(|ui| {
                            ui.label(
                                RichText::new("Destination (Stoat.chat)")
                                    .size(16.0)
                                    .strong()
                                    .color(Color32::from_rgb(255, 118, 128)),
                            );
                            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                if ui.small_button("Advanced URL").clicked() {
                                    self.show_stoat_advanced = !self.show_stoat_advanced;
                                }
                            });
                        });
                        ui.add_space(6.0);

                        ui.label(
                            RichText::new("Stoat Bot Token")
                                .size(12.0)
                                .color(Color32::from_rgb(190, 196, 210)),
                        );
                        ui.allocate_ui_with_layout(
                            Vec2::new(ui.available_width(), 28.0),
                            egui::Layout::right_to_left(egui::Align::Center),
                            |ui| {
                                let btn = ui.add_enabled(
                                    !self.stoat_connecting && !is_running,
                                    egui::Button::new(if self.stoat_connecting {
                                        "Loading..."
                                    } else {
                                        "Connect"
                                    }),
                                );
                                if btn.clicked() {
                                    self.connect_stoat(ctx);
                                }
                                if ui
                                    .button(if self.show_stoat_token { "Hide" } else { "Show" })
                                    .clicked()
                                {
                                    self.show_stoat_token = !self.show_stoat_token;
                                }
                                let tok_resp = ui.add(
                                    egui::TextEdit::singleline(&mut self.stoat_token)
                                        .password(!self.show_stoat_token)
                                        .desired_width(ui.available_width())
                                        .hint_text("Paste Stoat Bot Token...")
                                        .interactive(!is_running),
                                );
                                if tok_resp.changed() {
                                    self.save_settings();
                                }
                            },
                        );

                        if self.show_stoat_advanced {
                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                ui.label(RichText::new("API:").size(11.0));
                                let api_resp = ui.add(
                                    egui::TextEdit::singleline(&mut self.stoat_api_url)
                                        .desired_width((ui.available_width() * 0.45).max(80.0))
                                        .interactive(!is_running),
                                );
                                ui.label(RichText::new("CDN:").size(11.0));
                                let cdn_resp = ui.add(
                                    egui::TextEdit::singleline(&mut self.stoat_autumn_override)
                                        .desired_width(ui.available_width())
                                        .hint_text("https://cdn.revoltusercontent.com")
                                        .interactive(!is_running),
                                );
                                if api_resp.changed() || cdn_resp.changed() {
                                    self.save_settings();
                                }
                            });
                        }

                        if let Some(name) = &self.stoat_bot_name {
                            ui.label(
                                RichText::new(format!("Connected as {}", name))
                                    .size(11.5)
                                    .color(Color32::from_rgb(95, 200, 130)),
                            );
                        } else if let Some(err) = &self.stoat_status_err {
                            ui.label(
                                RichText::new(err)
                                    .size(11.5)
                                    .color(Color32::from_rgb(240, 100, 100)),
                            );
                        } else {
                            ui.label(
                                RichText::new("Needs Send Messages + Upload Files + Masquerade permissions")
                                    .size(11.5)
                                    .color(Color32::from_rgb(140, 148, 165)),
                            );
                        }

                        ui.add_space(8.0);
                        ui.label(
                            RichText::new("Destination (Stoat) Server")
                                .size(12.0)
                                .color(Color32::from_rgb(190, 196, 210)),
                        );
                        let selected_srv_name = self
                            .stoat_servers
                            .iter()
                            .find(|s| Some(&s.id) == self.selected_stoat_server_id.as_ref())
                            .map(|s| s.name.clone())
                            .unwrap_or_else(|| "Select Stoat Server...".to_string());

                        let prev_stoat_srv = self.selected_stoat_server_id.clone();
                        ui.add_enabled_ui(!is_running, |ui| {
                            egui::ComboBox::from_id_salt("stoat_server_combo")
                                .width(ui.available_width())
                                .height(260.0)
                                .selected_text(selected_srv_name)
                                .show_ui(ui, |ui| {
                                    for s in &self.stoat_servers {
                                        ui.selectable_value(
                                            &mut self.selected_stoat_server_id,
                                            Some(s.id.clone()),
                                            &s.name,
                                        );
                                    }
                                });
                        });
                        if prev_stoat_srv != self.selected_stoat_server_id {
                            self.sync_default_stoat_channel();
                        }

                        ui.add_space(8.0);
                        ui.label(
                            RichText::new("Destination (Stoat) Channel")
                                .size(12.0)
                                .color(Color32::from_rgb(190, 196, 210)),
                        );
                        let srv_channels: Vec<&StoatChannel> = self
                            .stoat_all_channels
                            .iter()
                            .filter(|c| c.server.as_deref() == self.selected_stoat_server_id.as_deref())
                            .collect();
                        let selected_stoat_ch_name = srv_channels
                            .iter()
                            .find(|c| Some(&c.id) == self.selected_stoat_channel_id.as_ref())
                            .map(|c| c.display_name())
                            .unwrap_or_else(|| "Select Stoat Channel...".to_string());

                        ui.add_enabled_ui(!is_running, |ui| {
                            egui::ComboBox::from_id_salt("stoat_channel_combo")
                                .width(ui.available_width())
                                .height(340.0)
                                .selected_text(selected_stoat_ch_name)
                                .show_ui(ui, |ui| {
                                    for c in srv_channels {
                                        ui.selectable_value(
                                            &mut self.selected_stoat_channel_id,
                                            Some(c.id.clone()),
                                            c.display_name(),
                                        );
                                    }
                                });
                        });

                        ui.add_space(8.0);
                        ui.label(
                            RichText::new("Or Manual Stoat Channel ID")
                                .size(11.5)
                                .color(Color32::from_rgb(150, 158, 175)),
                        );
                        ui.add(
                            egui::TextEdit::singleline(&mut self.manual_stoat_channel_id)
                                .desired_width(ui.available_width())
                                .hint_text("Optional manual Stoat Channel ID")
                                .interactive(!is_running),
                        );
                    });
                });

                // Load channels when Discord server selection changes
                if prev_guild != self.selected_discord_guild_id {
                    if let Some(gid) = self.selected_discord_guild_id.clone() {
                        self.discord_channels.clear();
                        self.selected_discord_channel_id = None;
                        self.load_discord_channels(gid, ctx);
                    }
                }

                ui.add_space(10.0);

                // Options & Action Bar
                egui::Frame::none()
                    .fill(Color32::from_rgb(31, 34, 43))
                    .stroke(Stroke::new(1.0_f32, Color32::from_rgb(48, 53, 66)))
                    .rounding(8.0)
                    .inner_margin(12.0)
                    .show(ui, |ui| {
                        ui.horizontal_wrapped(|ui| {
                            ui.add_enabled(
                                !is_running,
                                egui::Checkbox::new(
                                    &mut self.retain_masquerade,
                                    "Retain usernames & avatars (Masquerade)",
                                ),
                            );
                            ui.add_space(12.0);
                            ui.add_enabled(
                                !is_running,
                                egui::Checkbox::new(
                                    &mut self.auto_compress_videos,
                                    "Auto-compress videos & photos >20 MB via FFmpeg",
                                ),
                            );
                            ui.add_space(12.0);
                            ui.add_enabled(
                                !is_running,
                                egui::Checkbox::new(
                                    &mut self.include_timestamps,
                                    "Include original UTC timestamp",
                                ),
                            );
                        });

                        ui.add_space(8.0);

                        ui.allocate_ui_with_layout(
                            Vec2::new(ui.available_width(), 36.0),
                            egui::Layout::right_to_left(egui::Align::Center),
                            |ui| {
                                if is_running {
                                    let stop_btn = egui::Button::new(
                                        RichText::new("Stop Copy").size(14.5).strong(),
                                    )
                                    .fill(Color32::from_rgb(205, 68, 68))
                                    .min_size(Vec2::new(135.0, 32.0));
                                    if ui
                                        .add_enabled(self.status == MigrationStatus::Running, stop_btn)
                                        .clicked()
                                    {
                                        self.stop_migration();
                                    }
                                } else {
                                    let start_btn = egui::Button::new(
                                        RichText::new("Start Copy").size(14.5).strong(),
                                    )
                                    .fill(Color32::from_rgb(88, 101, 242))
                                    .min_size(Vec2::new(135.0, 32.0));
                                    if ui.add(start_btn).clicked() {
                                        self.start_migration(ctx);
                                    }
                                }

                                ui.with_layout(
                                    egui::Layout::left_to_right(egui::Align::Center),
                                    |ui| {
                                        ui.horizontal_wrapped(|ui| {
                                            ui.label("Rate limit delay (ms):");
                                            ui.add_enabled(
                                                !is_running,
                                                egui::DragValue::new(&mut self.rate_limit_delay_ms)
                                                    .range(250..=10000)
                                                    .speed(50),
                                            );

                                            ui.add_space(10.0);
                                            ui.label("Max file target (MB):");
                                            ui.add_enabled(
                                                !is_running,
                                                egui::DragValue::new(&mut self.max_upload_mb)
                                                    .range(5.0..=19.9)
                                                    .speed(0.1)
                                                    .fixed_decimals(1),
                                            );

                                            ui.add_space(10.0);
                                            ui.label("Resume after ID:");
                                            ui.add(
                                                egui::TextEdit::singleline(&mut self.resume_after_id)
                                                    .desired_width(140.0)
                                                    .hint_text("Start from oldest")
                                                    .interactive(!is_running),
                                            );
                                        });
                                    },
                                );
                            },
                        );
                    });

                ui.add_space(10.0);

                // Stats & Activity Log
                egui::Frame::none()
                    .fill(Color32::from_rgb(28, 31, 39))
                    .stroke(Stroke::new(1.0_f32, Color32::from_rgb(46, 51, 63)))
                    .rounding(8.0)
                    .inner_margin(12.0)
                    .show(ui, |ui| {
                        ui.horizontal_wrapped(|ui| {
                            stat_pill(ui, "Messages Copied", &self.stats.messages_copied.to_string());
                            stat_pill(ui, "Attachments", &self.stats.attachments_uploaded.to_string());
                            stat_pill(ui, "Videos Compressed", &self.stats.videos_compressed.to_string());
                            stat_pill(ui, "Space Saved", &format_bytes(self.stats.bytes_saved));
                            if !self.stats.current_action.is_empty() {
                                ui.label(
                                    RichText::new(&self.stats.current_action)
                                        .size(12.0)
                                        .color(Color32::from_rgb(175, 185, 210)),
                                );
                            }
                        });

                        ui.add_space(8.0);
                        ui.separator();
                        ui.add_space(6.0);

                        ScrollArea::vertical()
                            .stick_to_bottom(true)
                            .auto_shrink([false, false])
                            .show(ui, |ui| {
                                for entry in &self.logs {
                                    let col = match entry.level {
                                        LogLevel::Info => Color32::from_rgb(195, 202, 216),
                                        LogLevel::Success => Color32::from_rgb(100, 210, 140),
                                        LogLevel::Warning => Color32::from_rgb(240, 190, 80),
                                        LogLevel::Error => Color32::from_rgb(245, 105, 105),
                                    };
                                    ui.horizontal_wrapped(|ui| {
                                        ui.label(
                                            RichText::new(format!("[{}]", entry.timestamp))
                                                .monospace()
                                                .size(11.5)
                                                .color(Color32::from_rgb(115, 122, 138)),
                                        );
                                        ui.label(
                                            RichText::new(&entry.text)
                                                .monospace()
                                                .size(12.0)
                                                .color(col),
                                        );
                                    });
                                }
                            });
                    });
            });

        self.handle_screenshot_mode(ctx);
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        if self.screenshot_path.is_none() {
            self.save_settings();
        }
    }
}

fn column_card(ui: &mut egui::Ui, add_contents: impl FnOnce(&mut egui::Ui)) {
    egui::Frame::none()
        .fill(Color32::from_rgb(31, 34, 43))
        .stroke(Stroke::new(1.0_f32, Color32::from_rgb(48, 53, 66)))
        .rounding(8.0)
        .inner_margin(12.0)
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            add_contents(ui);
        });
}

fn badge(ui: &mut egui::Ui, text: &str, color: Color32) {
    egui::Frame::none()
        .fill(Color32::from_rgba_unmultiplied(color.r(), color.g(), color.b(), 36))
        .stroke(Stroke::new(1.0_f32, color))
        .rounding(12.0)
        .inner_margin(egui::Margin::symmetric(10.0, 4.0))
        .show(ui, |ui| {
            ui.label(RichText::new(text).size(12.0).strong().color(color));
        });
}

fn stat_pill(ui: &mut egui::Ui, label: &str, val: &str) {
    egui::Frame::none()
        .fill(Color32::from_rgb(39, 43, 54))
        .rounding(6.0)
        .inner_margin(egui::Margin::symmetric(10.0, 4.0))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new(format!("{}:", label))
                        .size(11.5)
                        .color(Color32::from_rgb(150, 158, 175)),
                );
                ui.label(
                    RichText::new(val)
                        .size(12.5)
                        .strong()
                        .color(Color32::from_rgb(235, 240, 250)),
                );
            });
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_settings_roundtrip() {
        let s = SavedSettings {
            discord_token: "d_tok".to_string(),
            stoat_token: "s_tok".to_string(),
            stoat_api_url: DEFAULT_STOAT_API_URL.to_string(),
            stoat_autumn_override: String::new(),
            ffmpeg_path: Some("/usr/bin/ffmpeg".to_string()),
        };
        let json = serde_json::to_string(&s).unwrap();
        let parsed: SavedSettings = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.discord_token, "d_tok");
        assert_eq!(parsed.stoat_token, "s_tok");
        assert_eq!(parsed.ffmpeg_path.as_deref(), Some("/usr/bin/ffmpeg"));
    }
}
