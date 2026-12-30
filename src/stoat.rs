use crate::models::{StoatChannel, StoatMasquerade, StoatServer};
use anyhow::{anyhow, Context, Result};
use futures_util::{SinkExt, StreamExt};
use reqwest::multipart::{Form, Part};
use reqwest::{Client, Method, Response, StatusCode};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use url::Url;
use uuid::Uuid;

pub const DEFAULT_STOAT_API_URL: &str = "https://api.stoat.chat";
pub const DEFAULT_STOAT_AUTUMN_URL: &str = "https://cdn.revoltusercontent.com";

#[derive(Clone)]
pub struct StoatClient {
    http: Client,
    token: String,
    api_url: String,
    autumn_url: String,
    ws_url: String,
}

#[derive(Debug, Deserialize)]
struct ApiRootResponse {
    features: Option<ApiFeatures>,
    ws: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ApiFeatures {
    autumn: Option<AutumnFeature>,
}

#[derive(Debug, Deserialize)]
struct AutumnFeature {
    enabled: Option<bool>,
    url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct StoatUserMe {
    #[serde(rename = "_id")]
    _id: String,
    username: String,
}

#[derive(Debug, Deserialize)]
struct AutumnUploadResponse {
    id: String,
}

#[derive(Debug, Deserialize)]
struct StoatRateLimitBody {
    retry_after: Option<f64>,
}

#[derive(Debug, Serialize)]
struct SendMessagePayload<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    attachments: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    masquerade: Option<&'a StoatMasquerade>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum WsEvent {
    Ready {
        #[serde(default)]
        servers: Vec<StoatServer>,
        #[serde(default)]
        channels: Vec<StoatChannel>,
    },
    Error {
        error: Option<String>,
    },
    #[serde(other)]
    Other,
}

fn parse_retry_duration(raw: f64) -> Duration {
    // Revolt/Stoat typically reports retry_after in milliseconds (e.g. 1500),
    // while standard HTTP Retry-After headers are in seconds.
    let secs = if raw > 60.0 {
        (raw / 1000.0).clamp(0.25, 60.0)
    } else {
        raw.clamp(0.25, 60.0)
    };
    Duration::from_secs_f64(secs + 0.15)
}

impl StoatClient {
    pub fn new(
        token: impl Into<String>,
        api_url: impl Into<String>,
        autumn_override: Option<String>,
    ) -> Result<Self> {
        let http = Client::builder()
            .user_agent("DiscordToStoatMigrator/0.1")
            .timeout(Duration::from_secs(180))
            .build()
            .context("Failed to create Stoat HTTP client")?;

        let api_url = api_url.into().trim().trim_end_matches('/').to_string();
        let api_url = if api_url.is_empty() {
            DEFAULT_STOAT_API_URL.to_string()
        } else {
            api_url
        };

        let autumn_url = autumn_override
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_STOAT_AUTUMN_URL.to_string());

        let ws_url = derive_ws_url(&api_url);

        Ok(Self {
            http,
            token: token.into().trim().to_string(),
            api_url,
            autumn_url,
            ws_url,
        })
    }

    pub fn autumn_url(&self) -> &str {
        &self.autumn_url
    }

    pub fn ws_url(&self) -> &str {
        &self.ws_url
    }

    pub fn api_url(&self) -> &str {
        &self.api_url
    }

    pub async fn discover(&mut self, autumn_override: Option<&str>) -> Result<String> {
        let url = format!("{}/", self.api_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .with_context(|| format!("Failed connecting to Stoat API at {}", url))?;

        let status = resp.status();
        let body_text = resp.text().await.unwrap_or_default();
        if status.is_success() {
            if let Ok(info) = serde_json::from_str::<ApiRootResponse>(&body_text) {
                if autumn_override.map(|s| s.trim().is_empty()).unwrap_or(true) {
                    if let Some(autumn) = info.features.and_then(|f| f.autumn) {
                        if autumn.enabled.unwrap_or(true) {
                            if let Some(u) = autumn.url {
                                let trimmed = u.trim().trim_end_matches('/').to_string();
                                if !trimmed.is_empty() {
                                    self.autumn_url = trimmed;
                                }
                            }
                        }
                    }
                }
                if let Some(ws) = info.ws {
                    let normalized = normalize_ws_url(&ws);
                    if !normalized.is_empty() {
                        self.ws_url = normalized;
                    }
                }
                return Ok(format!(
                    "GET {} -> HTTP {} (ws={}, autumn={})",
                    url, status, self.ws_url, self.autumn_url
                ));
            }
            return Ok(format!(
                "GET {} -> HTTP {} (non-JSON discovery response; using defaults ws={}, autumn={})",
                url, status, self.ws_url, self.autumn_url
            ));
        }

        Ok(format!(
            "GET {} -> HTTP {} (using defaults ws={}, autumn={})",
            url, status, self.ws_url, self.autumn_url
        ))
    }

    async fn request_json<T: Serialize + ?Sized>(
        &self,
        method: Method,
        path: &str,
        body: Option<&T>,
        idempotency_key: Option<&str>,
    ) -> Result<Response> {
        let url = format!("{}{}", self.api_url, path);

        for attempt in 0..6u32 {
            let mut req = self
                .http
                .request(method.clone(), &url)
                .header("x-bot-token", &self.token);

            if let Some(key) = idempotency_key {
                req = req.header("Idempotency-Key", key);
            }
            if let Some(b) = body {
                req = req.json(b);
            }

            let resp = req.send().await;
            match resp {
                Ok(r) => {
                    if r.status() == StatusCode::TOO_MANY_REQUESTS {
                        let header_retry = r
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|s| s.parse::<f64>().ok());
                        let text = r.text().await.unwrap_or_default();
                        let body_retry = serde_json::from_str::<StoatRateLimitBody>(&text)
                            .ok()
                            .and_then(|b| b.retry_after);
                        let wait = body_retry
                            .map(parse_retry_duration)
                            .or_else(|| header_retry.map(|s| Duration::from_secs_f64(s.clamp(0.25, 60.0) + 0.15)))
                            .unwrap_or_else(|| Duration::from_secs(2));
                        sleep(wait).await;
                        continue;
                    }

                    if r.status().is_server_error() && attempt < 5 {
                        sleep(Duration::from_millis(600 * (1 << attempt))).await;
                        continue;
                    }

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
                        if let Some(raw) = reset_after {
                            sleep(parse_retry_duration(raw)).await;
                        }
                    }

                    return Ok(r);
                }
                Err(e) if attempt < 5 => {
                    sleep(Duration::from_millis(600 * (1 << attempt))).await;
                    if attempt == 4 {
                        return Err(anyhow!("Stoat network error: {}", e));
                    }
                }
                Err(e) => return Err(anyhow!("Stoat network error: {}", e)),
            }
        }

        Err(anyhow!("Stoat request failed after repeated retries"))
    }

    pub async fn get_bot_name(&self) -> Result<String> {
        let resp = self
            .request_json::<serde_json::Value>(Method::GET, "/users/@me", None, None)
            .await?;
        let status = resp.status();
        if status == StatusCode::UNAUTHORIZED {
            return Err(anyhow!(
                "Stoat rejected the bot token (401 Unauthorized). Check your Stoat bot token."
            ));
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!("Stoat error {}: {}", status, body));
        }
        let me: StoatUserMe = resp.json().await.context("Invalid Stoat user response")?;
        Ok(me.username)
    }

    /// Connects briefly to Stoat's WebSocket gateway to receive the `Ready` packet,
    /// which contains the full list of servers and channels the bot belongs to.
    pub async fn fetch_servers_and_channels<F: Fn(&str)>(
        &self,
        log_fn: F,
    ) -> Result<(Vec<StoatServer>, Vec<StoatChannel>)> {
        let mut base_candidates = vec![normalize_ws_url(&self.ws_url)];
        if self.api_url.contains("stoat.chat") {
            for fallback in ["wss://events.stoat.chat", "wss://ws.stoat.chat"] {
                let norm = fallback.to_string();
                if !base_candidates.iter().any(|u| u.eq_ignore_ascii_case(&norm)) {
                    base_candidates.push(norm);
                }
            }
        }

        let mut errors: Vec<String> = Vec::new();

        for base_ws in &base_candidates {
            for include_query_token in [true, false] {
                let mut parsed = match Url::parse(base_ws) {
                    Ok(u) => u,
                    Err(e) => {
                        errors.push(format!("{} (invalid URL: {})", base_ws, e));
                        break;
                    }
                };
                {
                    let mut qp = parsed.query_pairs_mut();
                    qp.append_pair("version", "1");
                    qp.append_pair("format", "json");
                    if include_query_token {
                        qp.append_pair("token", &self.token);
                    }
                }

                let mode = if include_query_token {
                    "query-token"
                } else {
                    "auth-packet"
                };
                log_fn(&format!(
                    "Trying Stoat WebSocket {} ({})...",
                    base_ws, mode
                ));

                match self.try_ws_ready(parsed.as_str()).await {
                    Ok(res) => return Ok(res),
                    Err(e) => {
                        let detail = format!("{:#}", e);
                        log_fn(&format!(
                            "WebSocket attempt {} ({}) failed: {}",
                            base_ws, mode, detail
                        ));
                        errors.push(format!("{} ({}): {}", base_ws, mode, detail));
                    }
                }
            }
        }

        Err(anyhow!(
            "Failed to connect to Stoat WebSocket gateway: {}",
            errors.join(" | ")
        ))
    }

    async fn try_ws_ready(&self, ws_full_url: &str) -> Result<(Vec<StoatServer>, Vec<StoatChannel>)> {
        let mut request = ws_full_url
            .into_client_request()
            .context("Failed creating WebSocket upgrade request")?;
        request.headers_mut().insert(
            "User-Agent",
            "DiscordToStoatMigrator/0.1".parse().unwrap(),
        );
        if let Ok(val) = self.token.parse() {
            request.headers_mut().insert("x-bot-token", val);
        }

        let connect_fut = tokio_tungstenite::connect_async(request);
        let (mut ws_stream, _resp) = timeout(Duration::from_secs(15), connect_fut)
            .await
            .context("Timed out connecting to Stoat WebSocket gateway")?
            .with_context(|| format!("WebSocket handshake failed ({})", resp_hint(ws_full_url)))?;

        let auth_pkt = serde_json::json!({
            "type": "Authenticate",
            "token": self.token,
        });
        let _ = ws_stream
            .send(WsMessage::Text(auth_pkt.to_string().into()))
            .await;

        let read_res = timeout(Duration::from_secs(15), async {
            while let Some(msg) = ws_stream.next().await {
                let msg = msg.context("Error reading Stoat WebSocket frame")?;
                if let WsMessage::Text(text) = msg {
                    if let Ok(ev) = serde_json::from_str::<WsEvent>(&text) {
                        match ev {
                            WsEvent::Ready {
                                mut servers,
                                mut channels,
                            } => {
                                servers.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
                                channels.retain(|c| c.is_text_channel());
                                channels.sort_by(|a, b| {
                                    a.name
                                        .as_deref()
                                        .unwrap_or("")
                                        .to_lowercase()
                                        .cmp(&b.name.as_deref().unwrap_or("").to_lowercase())
                                });
                                let _ = ws_stream.close(None).await;
                                return Ok((servers, channels));
                            }
                            WsEvent::Error { error } => {
                                return Err(anyhow!(
                                    "Stoat gateway returned error: {}",
                                    error.unwrap_or_else(|| "unknown error".to_string())
                                ));
                            }
                            WsEvent::Other => {}
                        }
                    }
                } else if let WsMessage::Close(frame) = msg {
                    return Err(anyhow!("Stoat gateway closed connection: {:?}", frame));
                }
            }
            Err(anyhow!("Stoat gateway closed before sending Ready payload"))
        })
        .await
        .context("Timed out waiting for Stoat Ready event")??;

        Ok(read_res)
    }

    pub async fn upload_attachment(&self, file_path: &Path, filename: &str) -> Result<String> {
        let upload_url = format!("{}/attachments", self.autumn_url);
        let bytes = tokio::fs::read(file_path)
            .await
            .with_context(|| format!("Failed reading attachment {}", file_path.display()))?;

        let mime = guess_mime(filename);

        for attempt in 0..5u32 {
            let part = Part::bytes(bytes.clone())
                .file_name(filename.to_string())
                .mime_str(mime)
                .unwrap_or_else(|_| Part::bytes(bytes.clone()).file_name(filename.to_string()));
            let form = Form::new().part("file", part);

            let resp = self
                .http
                .post(&upload_url)
                .header("x-bot-token", &self.token)
                .multipart(form)
                .send()
                .await;

            match resp {
                Ok(r) => {
                    if r.status() == StatusCode::TOO_MANY_REQUESTS {
                        let text = r.text().await.unwrap_or_default();
                        let wait = serde_json::from_str::<StoatRateLimitBody>(&text)
                            .ok()
                            .and_then(|b| b.retry_after)
                            .map(parse_retry_duration)
                            .unwrap_or_else(|| Duration::from_secs(2));
                        sleep(wait).await;
                        continue;
                    }
                    if r.status() == StatusCode::PAYLOAD_TOO_LARGE {
                        return Err(anyhow!(
                            "Stoat CDN rejected '{}' (413 Payload Too Large — exceeds 20 MB limit).",
                            filename
                        ));
                    }
                    if r.status().is_server_error() && attempt < 4 {
                        sleep(Duration::from_millis(600 * (1 << attempt))).await;
                        continue;
                    }
                    if !r.status().is_success() {
                        let status = r.status();
                        let body = r.text().await.unwrap_or_default();
                        return Err(anyhow!(
                            "Stoat Autumn upload failed ({}): {}",
                            status,
                            body
                        ));
                    }
                    let parsed: AutumnUploadResponse =
                        r.json().await.context("Invalid Autumn upload response")?;
                    return Ok(parsed.id);
                }
                Err(e) if attempt < 4 => {
                    sleep(Duration::from_millis(600 * (1 << attempt))).await;
                    if attempt == 3 {
                        return Err(anyhow!("Autumn upload error: {}", e));
                    }
                }
                Err(e) => return Err(anyhow!("Autumn upload error: {}", e)),
            }
        }

        Err(anyhow!("Failed uploading attachment after retries"))
    }

    pub async fn send_message(
        &self,
        channel_id: &str,
        content: Option<&str>,
        attachments: Vec<String>,
        masquerade: Option<&StoatMasquerade>,
    ) -> Result<()> {
        let path = format!("/channels/{}/messages", channel_id);
        let idempotency = Uuid::new_v4().to_string();
        let payload = SendMessagePayload {
            content,
            attachments: attachments.clone(),
            masquerade,
        };

        let resp = self
            .request_json(Method::POST, &path, Some(&payload), Some(&idempotency))
            .await?;

        let status = resp.status();
        if status == StatusCode::BAD_REQUEST {
            if let Some(masq) = masquerade {
                if masq.avatar.is_some() {
                    let fallback_masq = StoatMasquerade {
                        name: masq.name.clone(),
                        avatar: None,
                        colour: masq.colour.clone(),
                    };
                    let fallback_payload = SendMessagePayload {
                        content,
                        attachments,
                        masquerade: Some(&fallback_masq),
                    };
                    let retry_idemp = Uuid::new_v4().to_string();
                    let retry_resp = self
                        .request_json(
                            Method::POST,
                            &path,
                            Some(&fallback_payload),
                            Some(&retry_idemp),
                        )
                        .await?;
                    if retry_resp.status().is_success() {
                        return Ok(());
                    }
                    let retry_status = retry_resp.status();
                    let retry_body = retry_resp.text().await.unwrap_or_default();
                    return Err(anyhow!(
                        "Stoat send message failed ({}): {}",
                        retry_status,
                        retry_body
                    ));
                }
            }
        }
        if status == StatusCode::FORBIDDEN {
            let body = resp.text().await.unwrap_or_default();
            if body.contains("Masquerade") {
                return Err(anyhow!(
                    "Stoat returned 403 Forbidden: Bot lacks the 'Masquerade' permission in channel {}. Enable Masquerade or uncheck 'Retain usernames & avatars'.",
                    channel_id
                ));
            }
            return Err(anyhow!(
                "Stoat returned 403 Forbidden for channel {}: {}. Check SendMessage / UploadFiles / Masquerade permissions.",
                channel_id,
                body
            ));
        }

        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!("Stoat send message failed ({}): {}", status, body));
        }

        Ok(())
    }
}

fn normalize_ws_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("https://") {
        format!("wss://{}", rest)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        format!("ws://{}", rest)
    } else {
        trimmed.to_string()
    }
}

fn resp_hint(url_with_token: &str) -> String {
    match Url::parse(url_with_token) {
        Ok(mut u) => {
            u.set_query(None);
            u.to_string()
        }
        Err(_) => "invalid URL".to_string(),
    }
}

fn derive_ws_url(api_url: &str) -> String {
    if api_url.contains("api.stoat.chat") {
        "wss://events.stoat.chat".to_string()
    } else if api_url.contains("api.revolt.chat") {
        "wss://ws.revolt.chat".to_string()
    } else if let Some(rest) = api_url.strip_prefix("https://") {
        format!("wss://{}/ws", rest)
    } else if let Some(rest) = api_url.strip_prefix("http://") {
        format!("ws://{}/ws", rest)
    } else {
        "wss://events.stoat.chat".to_string()
    }
}

fn guess_mime(filename: &str) -> &'static str {
    let lower = filename.to_lowercase();
    if lower.ends_with(".mp4") || lower.ends_with(".m4v") {
        "video/mp4"
    } else if lower.ends_with(".webm") {
        "video/webm"
    } else if lower.ends_with(".mov") {
        "video/quicktime"
    } else if lower.ends_with(".mkv") {
        "video/x-matroska"
    } else if lower.ends_with(".png") {
        "image/png"
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        "image/jpeg"
    } else if lower.ends_with(".gif") {
        "image/gif"
    } else if lower.ends_with(".webp") {
        "image/webp"
    } else if lower.ends_with(".mp3") {
        "audio/mpeg"
    } else if lower.ends_with(".ogg") {
        "audio/ogg"
    } else if lower.ends_with(".wav") {
        "audio/wav"
    } else {
        "application/octet-stream"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_and_derives_ws_urls() {
        assert_eq!(normalize_ws_url("https://events.stoat.chat/"), "wss://events.stoat.chat");
        assert_eq!(normalize_ws_url("wss://ws.stoat.chat/"), "wss://ws.stoat.chat");
        assert_eq!(derive_ws_url("https://api.stoat.chat"), "wss://events.stoat.chat");
        assert_eq!(
            resp_hint("wss://events.stoat.chat?version=1&format=json&token=secret"),
            "wss://events.stoat.chat/"
        );
    }
}
