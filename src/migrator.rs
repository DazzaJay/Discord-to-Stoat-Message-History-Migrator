use crate::discord::DiscordClient;
use crate::ffmpeg;
use crate::models::{
    format_bytes, truncate_chars, DiscordMessage, LogEntry, LogLevel, MigrationRequest,
    MigrationStats, StoatMasquerade, WorkerEvent,
};
use crate::stoat::StoatClient;
use anyhow::Result;
use chrono::Local;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::UnboundedSender;
use tokio::time::sleep;

const STOAT_MAX_ATTACHMENTS_PER_MSG: usize = 5;
const STOAT_MAX_CONTENT_CHARS: usize = 1900;

fn now_hms() -> String {
    Local::now().format("%H:%M:%S").to_string()
}

fn send_log(
    tx: &UnboundedSender<WorkerEvent>,
    repaint: &Arc<dyn Fn() + Send + Sync>,
    level: LogLevel,
    text: impl Into<String>,
) {
    let _ = tx.send(WorkerEvent::Log(LogEntry {
        timestamp: now_hms(),
        level,
        text: text.into(),
    }));
    repaint();
}

fn send_progress(
    tx: &UnboundedSender<WorkerEvent>,
    repaint: &Arc<dyn Fn() + Send + Sync>,
    stats: &MigrationStats,
) {
    let _ = tx.send(WorkerEvent::Progress(stats.clone()));
    repaint();
}

pub async fn run_migration(
    req: MigrationRequest,
    cancel: Arc<AtomicBool>,
    tx: UnboundedSender<WorkerEvent>,
    repaint: Arc<dyn Fn() + Send + Sync>,
) {
    let result = run_migration_inner(req, cancel, &tx, &repaint).await;
    match result {
        Ok(stats) => {
            send_log(
                &tx,
                &repaint,
                LogLevel::Success,
                format!(
                    "Migration finished cleanly: {} copied, {} skipped, {} attachment(s) uploaded, {} video(s) compressed.",
                    stats.messages_copied,
                    stats.messages_skipped,
                    stats.attachments_uploaded,
                    stats.videos_compressed
                ),
            );
            let _ = tx.send(WorkerEvent::Finished(Ok(stats)));
        }
        Err(e) => {
            let full_err = format!("{:#}", e);
            send_log(&tx, &repaint, LogLevel::Error, format!("Migration stopped: {}", full_err));
            let _ = tx.send(WorkerEvent::Finished(Err(full_err)));
        }
    }
    repaint();
}

async fn run_migration_inner(
    req: MigrationRequest,
    cancel: Arc<AtomicBool>,
    tx: &UnboundedSender<WorkerEvent>,
    repaint: &Arc<dyn Fn() + Send + Sync>,
) -> Result<MigrationStats> {
    let discord = DiscordClient::new(&req.discord_token)?;
    let mut stoat = StoatClient::new(
        &req.stoat_token,
        &req.stoat_api_url,
        req.stoat_autumn_url_override.clone(),
    )?;
    let discovery_report = stoat.discover(req.stoat_autumn_url_override.as_deref()).await?;
    send_log(tx, repaint, LogLevel::Info, discovery_report);

    let max_bytes = ((req.max_upload_mb * 1024.0 * 1024.0) as u64).min(20 * 1024 * 1024 - 1024);
    let temp_dir = std::env::temp_dir().join("discord_stoat_migrator");
    tokio::fs::create_dir_all(&temp_dir).await?;

    let mut stats = MigrationStats::default();
    let initial_after_id = req
        .resume_after_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("0")
        .to_string();

    send_log(
        tx,
        repaint,
        LogLevel::Info,
        format!(
            "Local PC cache: {} | Stoat upload cap: {} | FFmpeg auto-compress: {} | Delay: {} ms | Masquerade: {}",
            temp_dir.display(),
            format_bytes(max_bytes),
            if req.auto_compress_videos && req.ffmpeg_path.is_some() {
                "ON"
            } else if req.auto_compress_videos {
                "OFF (FFmpeg not found)"
            } else {
                "OFF"
            },
            req.rate_limit_delay_ms,
            if req.retain_masquerade { "ON" } else { "OFF" }
        ),
    );

    let source_channel = discord.get_channel(&req.discord_channel_id).await?;
    send_log(
        tx,
        repaint,
        LogLevel::Info,
        format!(
            "Inspected source Discord channel: {} (ID {}, kind={})",
            source_channel.display_name(),
            source_channel.id,
            source_channel.kind
        ),
    );
    if source_channel.is_forum() {
        let forum_name = source_channel
            .name
            .as_deref()
            .unwrap_or("forum-channel");
        send_log(
            tx,
            repaint,
            LogLevel::Info,
            format!(
                "Detected Discord Forum channel '#{}' — gathering active & archived threads...",
                forum_name
            ),
        );
        let threads = discord
            .list_forum_threads(&source_channel.id, source_channel.guild_id.as_deref())
            .await?;

        if threads.is_empty() {
            send_log(
                tx,
                repaint,
                LogLevel::Warning,
                "No threads found in this Discord Forum channel.",
            );
        } else {
            send_log(
                tx,
                repaint,
                LogLevel::Success,
                format!(
                    "Found {} forum thread(s) in '#{}' — exporting oldest to newest into Stoat channel {}.",
                    threads.len(),
                    forum_name,
                    req.stoat_channel_id
                ),
            );
        }

        let total_threads = threads.len();
        for (idx, thread) in threads.into_iter().enumerate() {
            if cancel.load(Ordering::Relaxed) {
                send_log(tx, repaint, LogLevel::Warning, "Migration cancelled by user.");
                break;
            }

            let title = thread.name.as_deref().unwrap_or("Untitled Thread");
            send_log(
                tx,
                repaint,
                LogLevel::Info,
                format!(
                    "Exporting forum thread {}/{}: '{}' (ID {})",
                    idx + 1,
                    total_threads,
                    title,
                    thread.id
                ),
            );

            let banner = format!("--- **Forum Thread: {}** ---", title);
            stoat
                .send_message(&req.stoat_channel_id, Some(&banner), Vec::new(), None)
                .await?;
            if req.rate_limit_delay_ms > 0 {
                sleep(Duration::from_millis(req.rate_limit_delay_ms.min(800))).await;
            }

            copy_channel_messages(
                &discord,
                &stoat,
                &req,
                &thread.id,
                "0",
                max_bytes,
                &temp_dir,
                &mut stats,
                &cancel,
                tx,
                repaint,
            )
            .await?;
        }
    } else {
        send_log(
            tx,
            repaint,
            LogLevel::Info,
            format!(
                "Starting chronological copy from Discord channel {} to Stoat channel {} (starting after ID {})",
                req.discord_channel_id, req.stoat_channel_id, initial_after_id
            ),
        );
        copy_channel_messages(
            &discord,
            &stoat,
            &req,
            &req.discord_channel_id,
            &initial_after_id,
            max_bytes,
            &temp_dir,
            &mut stats,
            &cancel,
            tx,
            repaint,
        )
        .await?;
    }

    stats.current_action = "Done".to_string();
    send_progress(tx, repaint, &stats);
    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
async fn copy_channel_messages(
    discord: &DiscordClient,
    stoat: &StoatClient,
    req: &MigrationRequest,
    discord_channel_id: &str,
    start_after_id: &str,
    max_bytes: u64,
    temp_dir: &PathBuf,
    stats: &mut MigrationStats,
    cancel: &Arc<AtomicBool>,
    tx: &UnboundedSender<WorkerEvent>,
    repaint: &Arc<dyn Fn() + Send + Sync>,
) -> Result<()> {
    let mut after_id = start_after_id.to_string();

    loop {
        if cancel.load(Ordering::Relaxed) {
            send_log(tx, repaint, LogLevel::Warning, "Migration cancelled by user.");
            break;
        }

        stats.current_action = format!("Fetching Discord history after ID {}...", after_id);
        send_progress(tx, repaint, stats);

        let batch = discord
            .fetch_messages_after(discord_channel_id, &after_id, 100)
            .await?;

        if batch.is_empty() {
            send_log(
                tx,
                repaint,
                LogLevel::Success,
                format!("Finished reading channel {}.", discord_channel_id),
            );
            break;
        }

        send_log(
            tx,
            repaint,
            LogLevel::Info,
            format!("Fetched batch of {} historic messages (oldest -> newest)...", batch.len()),
        );

        for msg in batch {
            if cancel.load(Ordering::Relaxed) {
                send_log(tx, repaint, LogLevel::Warning, "Migration cancelled by user.");
                stats.current_action = "Stopped".to_string();
                send_progress(tx, repaint, stats);
                return Ok(());
            }

            after_id = msg.id.clone();
            stats.last_discord_message_id = Some(msg.id.clone());

            let (author_name, avatar_url, is_prior_masquerade) = msg.effective_masquerade();
            stats.current_action = format!("Copying post {} by {}...", msg.id, author_name);
            send_progress(tx, repaint, stats);

            let masquerade = if req.retain_masquerade || is_prior_masquerade {
                let safe_avatar = if req.retain_masquerade && avatar_url.len() <= 256 {
                    Some(avatar_url)
                } else {
                    None
                };
                Some(StoatMasquerade {
                    name: author_name.clone(),
                    avatar: safe_avatar,
                    colour: None,
                })
            } else {
                None
            };

            let mut uploaded_ids: Vec<String> = Vec::new();
            let mut skipped_notes: Vec<String> = Vec::new();

            for (idx, att) in msg.attachments.iter().enumerate() {
                if cancel.load(Ordering::Relaxed) {
                    break;
                }

                let safe_name = sanitize_filename(&att.filename);
                let raw_path = temp_dir.join(format!("{}_{}_{}", msg.id, idx, safe_name));
                let mut upload_path = raw_path.clone();
                let mut upload_name = att.filename.clone();
                let mut cleanup_paths: Vec<PathBuf> = vec![raw_path.clone()];

                let kind_label = if att.is_video() {
                    "video"
                } else if att.is_image() {
                    "picture"
                } else {
                    "file"
                };
                stats.current_action = format!(
                    "Downloading {} '{}' ({})...",
                    kind_label,
                    att.filename,
                    format_bytes(att.size)
                );
                send_progress(tx, repaint, stats);

                let dl_size = match discord
                    .download_attachment(&att.url, att.proxy_url.as_deref(), &raw_path)
                    .await
                {
                    Ok(sz) => sz,
                    Err(e) => {
                        send_log(
                            tx,
                            repaint,
                            LogLevel::Warning,
                            format!("Could not download '{}': {}", att.filename, e),
                        );
                        skipped_notes.push(format!("[Failed to download attachment: {}]", att.filename));
                        let _ = tokio::fs::remove_file(&raw_path).await;
                        continue;
                    }
                };

                if dl_size > max_bytes {
                    if att.is_video() && req.auto_compress_videos {
                        if let Some(ffmpeg_str) = &req.ffmpeg_path {
                            let ffmpeg_bin = PathBuf::from(ffmpeg_str);
                            let ffprobe_bin = req.ffprobe_path.as_ref().map(PathBuf::from);
                            let stem = raw_path
                                .file_stem()
                                .and_then(|s| s.to_str())
                                .unwrap_or("video");
                            let compressed_path =
                                temp_dir.join(format!("{}_compressed.mp4", stem));
                            cleanup_paths.push(compressed_path.clone());

                            send_log(
                                tx,
                                repaint,
                                LogLevel::Info,
                                format!(
                                    "Compressing oversized video '{}' ({} -> target <= {}) with FFmpeg...",
                                    att.filename,
                                    format_bytes(dl_size),
                                    format_bytes(max_bytes)
                                ),
                            );
                            stats.current_action =
                                format!("Compressing video '{}' with FFmpeg...", att.filename);
                            send_progress(tx, repaint, stats);

                            match ffmpeg::compress_video_under_limit(
                                &ffmpeg_bin,
                                ffprobe_bin.as_deref(),
                                &raw_path,
                                &compressed_path,
                                max_bytes,
                            )
                            .await
                            {
                                Ok(new_size) => {
                                    stats.videos_compressed += 1;
                                    stats.bytes_saved += dl_size.saturating_sub(new_size);
                                    upload_path = compressed_path;
                                    upload_name = replace_ext(&att.filename, "mp4");
                                    send_log(
                                        tx,
                                        repaint,
                                        LogLevel::Success,
                                        format!(
                                            "Compressed '{}' from {} to {}!",
                                            att.filename,
                                            format_bytes(dl_size),
                                            format_bytes(new_size)
                                        ),
                                    );
                                }
                                Err(e) => {
                                    send_log(
                                        tx,
                                        repaint,
                                        LogLevel::Warning,
                                        format!(
                                            "FFmpeg compression failed for '{}': {}",
                                            att.filename, e
                                        ),
                                    );
                                    skipped_notes.push(format!(
                                        "[Video too large for Stoat 20MB limit and compression failed: {}]",
                                        att.filename
                                    ));
                                    cleanup_files(&cleanup_paths).await;
                                    continue;
                                }
                            }
                        } else {
                            send_log(
                                tx,
                                repaint,
                                LogLevel::Warning,
                                format!(
                                    "Skipped video '{}' ({}) — exceeds 20 MB limit and FFmpeg is not configured.",
                                    att.filename,
                                    format_bytes(dl_size)
                                ),
                            );
                            skipped_notes.push(format!(
                                "[Skipped video >20MB (FFmpeg missing): {}]",
                                att.filename
                            ));
                            cleanup_files(&cleanup_paths).await;
                            continue;
                        }
                    } else if att.is_image() && req.auto_compress_videos {
                        if let Some(ffmpeg_str) = &req.ffmpeg_path {
                            let ffmpeg_bin = PathBuf::from(ffmpeg_str);
                            let is_gif = att.filename.to_lowercase().ends_with(".gif");
                            let out_ext = if is_gif { "gif" } else { "jpg" };
                            let stem = raw_path
                                .file_stem()
                                .and_then(|s| s.to_str())
                                .unwrap_or("image");
                            let compressed_path =
                                temp_dir.join(format!("{}_shrunk.{}", stem, out_ext));
                            cleanup_paths.push(compressed_path.clone());

                            send_log(
                                tx,
                                repaint,
                                LogLevel::Info,
                                format!(
                                    "Shrinking oversized picture '{}' ({} -> target <= {}) with FFmpeg...",
                                    att.filename,
                                    format_bytes(dl_size),
                                    format_bytes(max_bytes)
                                ),
                            );
                            stats.current_action =
                                format!("Shrinking picture '{}' with FFmpeg...", att.filename);
                            send_progress(tx, repaint, stats);

                            match ffmpeg::compress_image_under_limit(
                                &ffmpeg_bin,
                                &raw_path,
                                &compressed_path,
                                max_bytes,
                                is_gif,
                            )
                            .await
                            {
                                Ok(new_size) => {
                                    stats.bytes_saved += dl_size.saturating_sub(new_size);
                                    upload_path = compressed_path;
                                    upload_name = if is_gif {
                                        att.filename.clone()
                                    } else {
                                        replace_ext(&att.filename, "jpg")
                                    };
                                    send_log(
                                        tx,
                                        repaint,
                                        LogLevel::Success,
                                        format!(
                                            "Shrunk '{}' from {} to {}!",
                                            att.filename,
                                            format_bytes(dl_size),
                                            format_bytes(new_size)
                                        ),
                                    );
                                }
                                Err(e) => {
                                    send_log(
                                        tx,
                                        repaint,
                                        LogLevel::Warning,
                                        format!(
                                            "FFmpeg could not shrink picture '{}': {}",
                                            att.filename, e
                                        ),
                                    );
                                    skipped_notes.push(format!(
                                        "[Picture >20MB could not be shrunk: {}]",
                                        att.filename
                                    ));
                                    cleanup_files(&cleanup_paths).await;
                                    continue;
                                }
                            }
                        } else {
                            send_log(
                                tx,
                                repaint,
                                LogLevel::Warning,
                                format!(
                                    "Skipped picture '{}' ({}) — exceeds 20 MB limit and FFmpeg is not configured.",
                                    att.filename,
                                    format_bytes(dl_size)
                                ),
                            );
                            skipped_notes.push(format!(
                                "[Skipped picture >20MB (FFmpeg missing): {}]",
                                att.filename
                            ));
                            cleanup_files(&cleanup_paths).await;
                            continue;
                        }
                    } else {
                        send_log(
                            tx,
                            repaint,
                            LogLevel::Warning,
                            format!(
                                "Skipped '{}' ({}) — exceeds Stoat's {} limit.",
                                att.filename,
                                format_bytes(dl_size),
                                format_bytes(max_bytes)
                            ),
                        );
                        skipped_notes.push(format!(
                            "[Skipped attachment >20MB: {} ({})]",
                            att.filename,
                            format_bytes(dl_size)
                        ));
                        cleanup_files(&cleanup_paths).await;
                        continue;
                    }
                }

                stats.current_action = format!("Uploading '{}' to Stoat CDN...", upload_name);
                send_progress(tx, repaint, stats);

                match stoat.upload_attachment(&upload_path, &upload_name).await {
                    Ok(file_id) => {
                        send_log(
                            tx,
                            repaint,
                            LogLevel::Info,
                            format!(
                                "Uploaded '{}' ({}) -> Autumn ID {}",
                                upload_name,
                                format_bytes(
                                    tokio::fs::metadata(&upload_path)
                                        .await
                                        .map(|m| m.len())
                                        .unwrap_or(dl_size)
                                ),
                                file_id
                            ),
                        );
                        uploaded_ids.push(file_id);
                        stats.attachments_uploaded += 1;
                    }
                    Err(e) => {
                        send_log(
                            tx,
                            repaint,
                            LogLevel::Warning,
                            format!("Failed uploading '{}' to Stoat: {:#}", upload_name, e),
                        );
                        skipped_notes.push(format!("[Failed upload: {}]", upload_name));
                    }
                }

                cleanup_files(&cleanup_paths).await;
                sleep(Duration::from_millis(250)).await;
            }

            let full_text = build_message_text(&msg, req.include_timestamps, &skipped_notes);

            if full_text.is_empty() && uploaded_ids.is_empty() {
                stats.messages_skipped += 1;
                send_progress(tx, repaint, stats);
                continue;
            }

            let text_chunks = split_text(&full_text, STOAT_MAX_CONTENT_CHARS);
            let attachment_chunks: Vec<Vec<String>> = if uploaded_ids.is_empty() {
                vec![Vec::new()]
            } else {
                uploaded_ids
                    .chunks(STOAT_MAX_ATTACHMENTS_PER_MSG)
                    .map(|c| c.to_vec())
                    .collect()
            };

            let total_parts = text_chunks.len().max(attachment_chunks.len());
            for part_idx in 0..total_parts {
                let text_opt = text_chunks
                    .get(part_idx)
                    .map(|s| s.as_str())
                    .filter(|s| !s.trim().is_empty());
                let att_vec = attachment_chunks.get(part_idx).cloned().unwrap_or_default();

                // Stoat requires either non-empty content or at least one attachment
                let content_to_send = if text_opt.is_none() && att_vec.is_empty() {
                    continue;
                } else {
                    text_opt
                };

                stoat
                    .send_message(
                        &req.stoat_channel_id,
                        content_to_send,
                        att_vec,
                        masquerade.as_ref(),
                    )
                    .await?;

                if part_idx + 1 < total_parts {
                    sleep(Duration::from_millis(req.rate_limit_delay_ms.max(400))).await;
                }
            }

            stats.messages_copied += 1;
            send_log(
                tx,
                repaint,
                LogLevel::Info,
                format!(
                    "Copied #{} (Discord ID {}) by {}{} — {} chars, {} attachment(s), {} Stoat post(s)",
                    stats.messages_copied,
                    msg.id,
                    truncate_chars(&author_name, 24),
                    if is_prior_masquerade { " [masquerade]" } else { "" },
                    full_text.chars().count(),
                    uploaded_ids.len(),
                    total_parts
                ),
            );
            send_progress(tx, repaint, stats);

            if req.rate_limit_delay_ms > 0 {
                sleep(Duration::from_millis(req.rate_limit_delay_ms)).await;
            }
        }
    }

    Ok(())
}

async fn cleanup_files(paths: &[PathBuf]) {
    for p in paths {
        let _ = tokio::fs::remove_file(p).await;
    }
}

fn sanitize_filename(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn replace_ext(name: &str, ext: &str) -> String {
    match name.rsplit_once('.') {
        Some((stem, _)) => format!("{}.{}", stem, ext),
        None => format!("{}.{}", name, ext),
    }
}

fn build_message_text(
    msg: &DiscordMessage,
    include_timestamps: bool,
    skipped_notes: &[String],
) -> String {
    let mut parts: Vec<String> = Vec::new();

    if include_timestamps {
        let short_ts = msg
            .timestamp
            .get(..16)
            .unwrap_or(&msg.timestamp)
            .replace('T', " ");
        parts.push(format!("*{} UTC*", short_ts));
    }

    if !msg.content.trim().is_empty() {
        parts.push(msg.content.trim().to_string());
    }

    if msg.content.trim().is_empty() && !msg.embeds.is_empty() {
        for embed in &msg.embeds {
            let mut lines = Vec::new();
            if let Some(t) = &embed.title {
                if !t.trim().is_empty() {
                    lines.push(format!("**{}**", t.trim()));
                }
            }
            if let Some(d) = &embed.description {
                if !d.trim().is_empty() {
                    lines.push(d.trim().to_string());
                }
            }
            if let Some(u) = &embed.url {
                if !u.trim().is_empty() {
                    lines.push(u.trim().to_string());
                }
            }
            if !lines.is_empty() {
                parts.push(lines.join("\n"));
            }
        }
    }

    for sticker in &msg.sticker_items {
        parts.push(format!("[Sticker: {}]", sticker.name));
    }

    for note in skipped_notes {
        parts.push(note.clone());
    }

    parts.join("\n")
}

fn split_text(text: &str, max_chars: usize) -> Vec<String> {
    if text.is_empty() {
        return Vec::new();
    }
    if text.chars().count() <= max_chars {
        return vec![text.to_string()];
    }

    let mut chunks = Vec::new();
    let mut current = String::new();
    for line in text.lines() {
        if current.chars().count() + line.chars().count() + 1 <= max_chars {
            if !current.is_empty() {
                current.push('\n');
            }
            current.push_str(line);
        } else {
            if !current.is_empty() {
                chunks.push(current);
                current = String::new();
            }
            if line.chars().count() <= max_chars {
                current.push_str(line);
            } else {
                // Split very long single line
                let mut buf = String::new();
                for ch in line.chars() {
                    buf.push(ch);
                    if buf.chars().count() >= max_chars {
                        chunks.push(buf);
                        buf = String::new();
                    }
                }
                if !buf.is_empty() {
                    current = buf;
                }
            }
        }
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_long_text_cleanly() {
        let long = "hello world ".repeat(300);
        let parts = split_text(&long, 500);
        assert!(parts.len() > 1);
        assert!(parts.iter().all(|p| p.chars().count() <= 500));
    }
}
