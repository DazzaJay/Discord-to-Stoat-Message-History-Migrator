use crate::models::{DiscordChannel, DiscordGuild, DiscordMessage};
use anyhow::{anyhow, Context, Result};
use futures_util::StreamExt;
use reqwest::{Client, Method, Response, StatusCode};
use serde::Deserialize;
use std::path::Path;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::time::sleep;

const DISCORD_API_BASE: &str = "https://discord.com/api/v10";
const USER_AGENT: &str = "DiscordToStoatMigrator/0.1 (https://github.com/local/migrator)";

#[derive(Clone)]
pub struct DiscordClient {
    http: Client,
    token: String,
}

#[derive(Deserialize)]
struct DiscordUserMe {
    username: String,
    discriminator: Option<String>,
}

#[derive(Deserialize)]
struct DiscordRateLimitBody {
    retry_after: Option<f64>,
    #[serde(default, rename = "global")]
    _global: bool,
}

#[derive(Deserialize)]
struct DiscordThreadListResponse {
    #[serde(default)]
    threads: Vec<DiscordChannel>,
    #[serde(default)]
    has_more: bool,
}

impl DiscordClient {
    pub fn new(token: impl Into<String>) -> Result<Self> {
        let http = Client::builder()
            .user_agent(USER_AGENT)
            .timeout(Duration::from_secs(120))
            .build()
            .context("Failed to create Discord HTTP client")?;
        Ok(Self {
            http,
            token: token.into().trim().to_string(),
        })
    }

    async fn request_with_retry(&self, method: Method, path: &str) -> Result<Response> {
        let url = format!("{}{}", DISCORD_API_BASE, path);
        let auth = format!("Bot {}", self.token);

        for attempt in 0..6u32 {
            let resp = self
                .http
                .request(method.clone(), &url)
                .header("Authorization", &auth)
                .send()
                .await;

            match resp {
                Ok(r) => {
                    if r.status() == StatusCode::TOO_MANY_REQUESTS {
                        let header_retry = r
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|s| s.parse::<f64>().ok());
                        let body_text = r.text().await.unwrap_or_default();
                        let body_retry = serde_json::from_str::<DiscordRateLimitBody>(&body_text)
                            .ok()
                            .and_then(|b| b.retry_after);
                        let wait_secs = body_retry.or(header_retry).unwrap_or(2.0).max(0.25) + 0.15;
                        sleep(Duration::from_secs_f64(wait_secs)).await;
                        continue;
                    }

                    if r.status().is_server_error() && attempt < 5 {
                        sleep(Duration::from_millis(500 * (1 << attempt))).await;
                        continue;
                    }

                    // Proactive bucket rate-limit check
                    let remaining = r
                        .headers()
                        .get("x-ratelimit-remaining")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse::<u64>().ok());
                    let reset_after = r
                        .headers()
                        .get("x-ratelimit-reset-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse::<f64>().ok());

                    if remaining == Some(0) {
                        if let Some(secs) = reset_after {
                            sleep(Duration::from_secs_f64(secs.max(0.1) + 0.1)).await;
                        }
                    }

                    return Ok(r);
                }
                Err(e) if attempt < 5 => {
                    sleep(Duration::from_millis(500 * (1 << attempt))).await;
                    if attempt == 4 {
                        return Err(anyhow!("Discord network error: {}", e));
                    }
                }
                Err(e) => return Err(anyhow!("Discord network error: {}", e)),
            }
        }

        Err(anyhow!("Discord request failed after repeated rate limits"))
    }

    pub async fn get_bot_tag(&self) -> Result<String> {
        let resp = self.request_with_retry(Method::GET, "/users/@me").await?;
        let status = resp.status();
        if status == StatusCode::UNAUTHORIZED {
            return Err(anyhow!(
                "Discord rejected the bot token (401 Unauthorized). Check that you pasted a Bot Token."
            ));
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!("Discord error {}: {}", status, body));
        }
        let me: DiscordUserMe = resp.json().await.context("Invalid Discord user response")?;
        if let Some(disc) = me.discriminator.as_deref().filter(|d| *d != "0") {
            Ok(format!("{}#{}", me.username, disc))
        } else {
            Ok(me.username)
        }
    }

    pub async fn list_guilds(&self) -> Result<Vec<DiscordGuild>> {
        let mut all = Vec::new();
        let mut after: Option<String> = None;

        loop {
            let path = match &after {
                Some(id) => format!("/users/@me/guilds?limit=200&after={}", id),
                None => "/users/@me/guilds?limit=200".to_string(),
            };
            let resp = self.request_with_retry(Method::GET, &path).await?;
            let status = resp.status();
            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                return Err(anyhow!("Failed to list Discord servers ({}): {}", status, body));
            }
            let batch: Vec<DiscordGuild> =
                resp.json().await.context("Invalid Discord guild list")?;
            if batch.is_empty() {
                break;
            }
            let last_id = batch.last().map(|g| g.id.clone());
            let count = batch.len();
            all.extend(batch);
            if count < 200 {
                break;
            }
            after = last_id;
        }

        Ok(all)
    }

    pub async fn get_channel(&self, channel_id: &str) -> Result<DiscordChannel> {
        let path = format!("/channels/{}", channel_id);
        let resp = self.request_with_retry(Method::GET, &path).await?;
        let status = resp.status();
        if status == StatusCode::FORBIDDEN {
            return Err(anyhow!(
                "Discord returned 403 Forbidden for channel {}. Make sure the bot has 'View Channel' and 'Read Message History' permissions.",
                channel_id
            ));
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Failed to inspect Discord channel {} ({}): {}",
                channel_id,
                status,
                body
            ));
        }
        resp.json().await.context("Invalid Discord channel JSON")
    }

    pub async fn list_active_guild_threads(&self, guild_id: &str) -> Result<Vec<DiscordChannel>> {
        let path = format!("/guilds/{}/threads/active", guild_id);
        let resp = self.request_with_retry(Method::GET, &path).await?;
        if !resp.status().is_success() {
            return Ok(Vec::new());
        }
        let parsed: DiscordThreadListResponse = resp
            .json()
            .await
            .unwrap_or(DiscordThreadListResponse {
                threads: Vec::new(),
                has_more: false,
            });
        Ok(parsed.threads)
    }

    pub async fn list_channels(&self, guild_id: &str) -> Result<Vec<DiscordChannel>> {
        let path = format!("/guilds/{}/channels", guild_id);
        let resp = self.request_with_retry(Method::GET, &path).await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Failed to list Discord channels ({}): {}",
                status,
                body
            ));
        }
        let mut channels: Vec<DiscordChannel> =
            resp.json().await.context("Invalid Discord channel list")?;
        channels.retain(|c| c.is_text_like());
        channels.sort_by_key(|c| (c.position, c.id.clone()));

        // Include active threads (and archived public threads for Forum/Media channels) so users
        // can pick either a whole Forum channel (exporting all threads) or any individual thread.
        let active_threads = self
            .list_active_guild_threads(guild_id)
            .await
            .unwrap_or_default();

        let mut combined = Vec::with_capacity(channels.len() + active_threads.len());
        for ch in channels {
            let ch_id = ch.id.clone();
            let is_forum = ch.is_forum();
            combined.push(ch);

            let mut by_id: std::collections::HashMap<String, DiscordChannel> =
                std::collections::HashMap::new();
            for t in &active_threads {
                if t.parent_id.as_deref() == Some(ch_id.as_str()) {
                    by_id.insert(t.id.clone(), t.clone());
                }
            }

            if is_forum {
                let arch_path = format!("/channels/{}/threads/archived/public?limit=100", ch_id);
                if let Ok(resp) = self.request_with_retry(Method::GET, &arch_path).await {
                    if resp.status().is_success() {
                        if let Ok(parsed) = resp.json::<DiscordThreadListResponse>().await {
                            for t in parsed.threads {
                                by_id.entry(t.id.clone()).or_insert(t);
                            }
                        }
                    }
                }
            }

            let mut child_threads: Vec<DiscordChannel> = by_id.into_values().collect();
            child_threads.sort_by_key(|t| t.id.parse::<u64>().unwrap_or(0));
            combined.extend(child_threads);
        }

        Ok(combined)
    }

    /// Collects all active + archived threads inside a Discord Forum (or Media) channel,
    /// sorted chronologically from oldest thread to newest thread.
    pub async fn list_forum_threads(
        &self,
        forum_channel_id: &str,
        guild_id: Option<&str>,
    ) -> Result<Vec<DiscordChannel>> {
        let mut by_id: std::collections::HashMap<String, DiscordChannel> =
            std::collections::HashMap::new();

        if let Some(gid) = guild_id {
            if let Ok(active) = self.list_active_guild_threads(gid).await {
                for t in active {
                    if t.parent_id.as_deref() == Some(forum_channel_id) {
                        by_id.insert(t.id.clone(), t);
                    }
                }
            }
        }

        for kind in ["public", "private"] {
            let mut before: Option<String> = None;
            loop {
                let path = match &before {
                    Some(ts) => format!(
                        "/channels/{}/threads/archived/{}?limit=100&before={}",
                        forum_channel_id, kind, ts
                    ),
                    None => format!(
                        "/channels/{}/threads/archived/{}?limit=100",
                        forum_channel_id, kind
                    ),
                };
                let resp = self.request_with_retry(Method::GET, &path).await?;
                if !resp.status().is_success() {
                    // Private archived threads return 403 if bot lacks Manage Threads; ignore gracefully
                    break;
                }
                let parsed: DiscordThreadListResponse = match resp.json().await {
                    Ok(p) => p,
                    Err(_) => break,
                };
                if parsed.threads.is_empty() {
                    break;
                }
                let next_before = parsed
                    .threads
                    .last()
                    .and_then(|t| t.thread_metadata.as_ref())
                    .and_then(|m| m.archive_timestamp.clone());

                for t in parsed.threads {
                    by_id.insert(t.id.clone(), t);
                }

                if !parsed.has_more {
                    break;
                }
                if next_before.is_none() || next_before == before {
                    break;
                }
                before = next_before;
            }
        }

        let mut threads: Vec<DiscordChannel> = by_id.into_values().collect();
        threads.sort_by_key(|t| t.id.parse::<u64>().unwrap_or(0));
        Ok(threads)
    }

    /// Fetches up to 100 messages strictly after `after_id` (use "0" to start from the oldest message)
    /// and sorts them in chronological order (oldest -> newest).
    pub async fn fetch_messages_after(
        &self,
        channel_id: &str,
        after_id: &str,
        limit: u8,
    ) -> Result<Vec<DiscordMessage>> {
        let limit = limit.clamp(1, 100);
        let path = format!(
            "/channels/{}/messages?after={}&limit={}",
            channel_id, after_id, limit
        );
        let resp = self.request_with_retry(Method::GET, &path).await?;
        let status = resp.status();
        if status == StatusCode::FORBIDDEN {
            return Err(anyhow!(
                "Discord returned 403 Forbidden for channel {}. Make sure the bot has 'View Channel' and 'Read Message History' permissions.",
                channel_id
            ));
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Failed to fetch Discord messages ({}): {}",
                status,
                body
            ));
        }

        let mut msgs: Vec<DiscordMessage> =
            resp.json().await.context("Invalid Discord messages JSON")?;
        msgs.sort_by_key(|m| m.id.parse::<u64>().unwrap_or(0));
        Ok(msgs)
    }

    pub async fn download_attachment(
        &self,
        primary_url: &str,
        fallback_url: Option<&str>,
        dest_path: &Path,
    ) -> Result<u64> {
        match self.stream_to_file(primary_url, dest_path).await {
            Ok(bytes) => Ok(bytes),
            Err(first_err) => {
                if let Some(alt) = fallback_url {
                    if let Ok(bytes) = self.stream_to_file(alt, dest_path).await {
                        return Ok(bytes);
                    }
                }
                Err(first_err)
            }
        }
    }

    async fn stream_to_file(&self, url: &str, dest_path: &Path) -> Result<u64> {
        let resp = self
            .http
            .get(url)
            .send()
            .await
            .with_context(|| format!("Failed downloading {}", url))?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "Attachment download failed with HTTP {}",
                resp.status()
            ));
        }

        let mut file = tokio::fs::File::create(dest_path)
            .await
            .with_context(|| format!("Failed creating temp file {}", dest_path.display()))?;
        let mut stream = resp.bytes_stream();
        let mut total: u64 = 0;

        while let Some(chunk) = stream.next().await {
            let bytes = chunk.context("Error reading attachment stream")?;
            file.write_all(&bytes).await?;
            total += bytes.len() as u64;
        }
        file.flush().await?;
        Ok(total)
    }
}
