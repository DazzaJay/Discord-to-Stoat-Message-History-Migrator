use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordGuild {
    pub id: String,
    pub name: String,
    pub icon: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordThreadMetadata {
    pub archive_timestamp: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordChannel {
    pub id: String,
    pub name: Option<String>,
    #[serde(rename = "type")]
    pub kind: u8,
    pub parent_id: Option<String>,
    pub guild_id: Option<String>,
    #[serde(default)]
    pub position: i32,
    pub thread_metadata: Option<DiscordThreadMetadata>,
}

impl DiscordChannel {
    pub fn display_name(&self) -> String {
        let name = self.name.as_deref().unwrap_or("unnamed-channel");
        match self.kind {
            5 => format!("#{} (announcement)", name),
            10..=12 => format!("  -> thread: {}", name),
            15 => format!("#{} (forum - all threads)", name),
            16 => format!("#{} (media - all threads)", name),
            _ => format!("#{}", name),
        }
    }

    pub fn is_text_like(&self) -> bool {
        // 0 = GuildText, 5 = GuildAnnouncement, 10/11/12 = Threads, 15 = GuildForum, 16 = GuildMedia
        matches!(self.kind, 0 | 5 | 10 | 11 | 12 | 15 | 16)
    }

    pub fn is_forum(&self) -> bool {
        matches!(self.kind, 15 | 16)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordAuthor {
    pub id: String,
    pub username: String,
    pub global_name: Option<String>,
    pub avatar: Option<String>,
    pub discriminator: Option<String>,
    #[serde(default)]
    pub bot: Option<bool>,
}

impl DiscordAuthor {
    pub fn display_name(&self) -> String {
        let raw = self
            .global_name
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&self.username);
        // Stoat masquerade names have a 32-character limit
        let truncated = truncate_chars(raw.trim(), 32);
        if truncated.is_empty() {
            "User".to_string()
        } else {
            truncated
        }
    }

    pub fn avatar_url(&self) -> String {
        if let Some(hash) = &self.avatar {
            let ext = if hash.starts_with("a_") { "gif" } else { "png" };
            format!(
                "https://cdn.discordapp.com/avatars/{}/{}.{}?size=256",
                self.id, hash, ext
            )
        } else {
            let idx = if let Some(disc) = &self.discriminator {
                if disc != "0" {
                    disc.parse::<u64>().unwrap_or(0) % 5
                } else {
                    (self.id.parse::<u64>().unwrap_or(0) >> 22) % 6
                }
            } else {
                (self.id.parse::<u64>().unwrap_or(0) >> 22) % 6
            };
            format!("https://cdn.discordapp.com/embed/avatars/{}.png", idx)
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordAttachment {
    pub id: String,
    pub filename: String,
    pub size: u64,
    pub url: String,
    pub proxy_url: Option<String>,
    pub content_type: Option<String>,
}

impl DiscordAttachment {
    pub fn is_video(&self) -> bool {
        if let Some(ct) = &self.content_type {
            if ct.to_lowercase().starts_with("video/") {
                return true;
            }
        }
        let lower = self.filename.to_lowercase();
        [".mp4", ".mov", ".webm", ".mkv", ".avi", ".m4v", ".flv", ".wmv"]
            .iter()
            .any(|ext| lower.ends_with(ext))
    }

    pub fn is_image(&self) -> bool {
        if let Some(ct) = &self.content_type {
            if ct.to_lowercase().starts_with("image/") {
                return true;
            }
        }
        let lower = self.filename.to_lowercase();
        [".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp"]
            .iter()
            .any(|ext| lower.ends_with(ext))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordEmbedAuthor {
    pub name: Option<String>,
    pub icon_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordEmbed {
    pub title: Option<String>,
    pub description: Option<String>,
    pub url: Option<String>,
    pub author: Option<DiscordEmbedAuthor>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordGuildMember {
    pub nick: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordMessageReference {
    pub message_id: Option<String>,
    pub channel_id: Option<String>,
    pub guild_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordSticker {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscordMessage {
    pub id: String,
    pub channel_id: String,
    pub author: DiscordAuthor,
    #[serde(default)]
    pub webhook_id: Option<String>,
    #[serde(default)]
    pub member: Option<DiscordGuildMember>,
    #[serde(default)]
    pub content: String,
    pub timestamp: String,
    #[serde(default)]
    pub attachments: Vec<DiscordAttachment>,
    #[serde(default)]
    pub embeds: Vec<DiscordEmbed>,
    pub message_reference: Option<DiscordMessageReference>,
    #[serde(default)]
    pub sticker_items: Vec<DiscordSticker>,
}

impl DiscordMessage {
    /// Resolves the best display name and avatar URL to preserve in Stoat Masquerade.
    /// Returns `(name, avatar_url, is_prior_masquerade)`:
    /// - Webhook / proxy masquerade posts (`webhook_id` present, e.g. Tupperbox, PluralKit, webhooks)
    ///   keep the webhook's per-message `author.username` & avatar rather than any bot name.
    /// - Bot embed-masquerade posts (`author.bot == true`, empty message content, `embeds[0].author.name`)
    ///   keep the embedded author's masquerade name & icon URL instead of the bot's username.
    /// - Normal / member posts use guild nickname -> global_name -> username.
    pub fn effective_masquerade(&self) -> (String, String, bool) {
        if self.webhook_id.is_some() {
            let name = truncate_chars(self.author.username.trim(), 32);
            let safe_name = if name.is_empty() {
                self.author.display_name()
            } else {
                name
            };
            return (safe_name, self.author.avatar_url(), true);
        }

        if self.author.bot == Some(true) && self.content.trim().is_empty() {
            if let Some(ea) = self.embeds.first().and_then(|e| e.author.as_ref()) {
                if let Some(raw_name) = ea.name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    let safe_name = truncate_chars(raw_name, 32);
                    let avatar = ea
                        .icon_url
                        .as_deref()
                        .map(str::trim)
                        .filter(|u| (u.starts_with("https://") || u.starts_with("http://")) && u.len() <= 256)
                        .map(|u| u.to_string())
                        .unwrap_or_else(|| self.author.avatar_url());
                    return (safe_name, avatar, true);
                }
            }
        }

        if let Some(nick) = self
            .member
            .as_ref()
            .and_then(|m| m.nick.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return (truncate_chars(nick, 32), self.author.avatar_url(), false);
        }

        (self.author.display_name(), self.author.avatar_url(), false)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoatServer {
    #[serde(rename = "_id")]
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub channels: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoatChannel {
    #[serde(rename = "_id")]
    pub id: String,
    pub name: Option<String>,
    pub channel_type: String,
    pub server: Option<String>,
}

impl StoatChannel {
    pub fn display_name(&self) -> String {
        let name = self.name.as_deref().unwrap_or("unnamed");
        format!("#{}", name)
    }

    pub fn is_text_channel(&self) -> bool {
        self.channel_type == "TextChannel"
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoatMasquerade {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub colour: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Info,
    Success,
    Warning,
    Error,
}

#[derive(Debug, Clone)]
pub struct LogEntry {
    pub timestamp: String,
    pub level: LogLevel,
    pub text: String,
}

#[derive(Debug, Clone, Default)]
pub struct MigrationStats {
    pub messages_copied: usize,
    pub messages_skipped: usize,
    pub attachments_uploaded: usize,
    pub videos_compressed: usize,
    pub bytes_saved: u64,
    pub last_discord_message_id: Option<String>,
    pub current_action: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MigrationStatus {
    Idle,
    Running,
    Stopping,
    Completed,
    Failed(String),
}

#[derive(Debug, Clone)]
pub struct MigrationRequest {
    pub discord_token: String,
    pub discord_channel_id: String,
    pub stoat_token: String,
    pub stoat_api_url: String,
    pub stoat_autumn_url_override: Option<String>,
    pub stoat_channel_id: String,
    pub rate_limit_delay_ms: u64,
    pub max_upload_mb: f64,
    pub auto_compress_videos: bool,
    pub retain_masquerade: bool,
    pub include_timestamps: bool,
    pub resume_after_id: Option<String>,
    pub ffmpeg_path: Option<String>,
    pub ffprobe_path: Option<String>,
}

#[derive(Debug)]
pub enum WorkerEvent {
    DiscordConnected {
        bot_tag: String,
        guilds: Vec<DiscordGuild>,
    },
    DiscordChannelsLoaded {
        guild_id: String,
        channels: Vec<DiscordChannel>,
    },
    DiscordError(String),

    StoatConnected {
        bot_name: String,
        autumn_url: String,
        ws_url: String,
        servers: Vec<StoatServer>,
        channels: Vec<StoatChannel>,
    },
    StoatPartialConnected {
        bot_name: String,
        autumn_url: String,
        ws_url: String,
        ws_error: String,
    },
    StoatError(String),

    Log(LogEntry),
    Progress(MigrationStats),
    Finished(Result<MigrationStats, String>),
}

pub fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        s.chars().take(max_chars).collect()
    }
}

pub fn format_bytes(bytes: u64) -> String {
    const MB: f64 = 1024.0 * 1024.0;
    const KB: f64 = 1024.0;
    if bytes as f64 >= MB {
        format!("{:.2} MB", bytes as f64 / MB)
    } else if bytes as f64 >= KB {
        format!("{:.1} KB", bytes as f64 / KB)
    } else {
        format!("{} B", bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_channel(kind: u8, name: &str) -> DiscordChannel {
        DiscordChannel {
            id: "123".to_string(),
            name: Some(name.to_string()),
            kind,
            parent_id: None,
            guild_id: None,
            position: 0,
            thread_metadata: None,
        }
    }

    #[test]
    fn recognizes_forums_media_and_threads() {
        let forum = mk_channel(15, "help-forum");
        let media = mk_channel(16, "showcase");
        let thread = mk_channel(11, "bug-report");
        let voice = mk_channel(2, "General Voice");

        assert!(forum.is_text_like());
        assert!(forum.is_forum());
        assert!(media.is_text_like());
        assert!(media.is_forum());
        assert!(thread.is_text_like());
        assert!(!thread.is_forum());
        assert!(!voice.is_text_like());
    }

    #[test]
    fn preserves_webhook_and_embed_masquerade_names() {
        let webhook_msg = DiscordMessage {
            id: "1".to_string(),
            channel_id: "10".to_string(),
            author: DiscordAuthor {
                id: "999".to_string(),
                username: "Captain Nova".to_string(),
                global_name: Some("IgnoredBotName".to_string()),
                avatar: Some("abc".to_string()),
                discriminator: Some("0000".to_string()),
                bot: Some(true),
            },
            webhook_id: Some("999".to_string()),
            member: None,
            content: "Hello!".to_string(),
            timestamp: "2025-01-01T00:00:00Z".to_string(),
            attachments: Vec::new(),
            embeds: Vec::new(),
            message_reference: None,
            sticker_items: Vec::new(),
        };
        let (name, _av, was_masq) = webhook_msg.effective_masquerade();
        assert_eq!(name, "Captain Nova");
        assert!(was_masq);

        let embed_masq_msg = DiscordMessage {
            id: "2".to_string(),
            channel_id: "10".to_string(),
            author: DiscordAuthor {
                id: "888".to_string(),
                username: "RelayBot".to_string(),
                global_name: None,
                avatar: None,
                discriminator: None,
                bot: Some(true),
            },
            webhook_id: None,
            member: None,
            content: String::new(),
            timestamp: "2025-01-01T00:00:00Z".to_string(),
            attachments: Vec::new(),
            embeds: vec![DiscordEmbed {
                title: None,
                description: Some("Masqueraded body".to_string()),
                url: None,
                author: Some(DiscordEmbedAuthor {
                    name: Some("Masked Sender".to_string()),
                    icon_url: Some("https://example.com/icon.png".to_string()),
                }),
            }],
            message_reference: None,
            sticker_items: Vec::new(),
        };
        let (name2, av2, was_masq2) = embed_masq_msg.effective_masquerade();
        assert_eq!(name2, "Masked Sender");
        assert_eq!(av2, "https://example.com/icon.png");
        assert!(was_masq2);
    }
}
