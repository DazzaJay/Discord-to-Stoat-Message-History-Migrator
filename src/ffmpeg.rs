use anyhow::{anyhow, Context, Result};
use std::path::{Path, PathBuf};
use tokio::process::Command;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Debug, Clone)]
pub struct FfmpegTools {
    pub ffmpeg: Option<PathBuf>,
    pub ffprobe: Option<PathBuf>,
}

impl FfmpegTools {
    pub fn detect() -> Self {
        let ffmpeg = find_binary("ffmpeg");
        let ffprobe = find_binary("ffprobe").or_else(|| {
            ffmpeg.as_ref().and_then(|p| {
                let name = if cfg!(windows) { "ffprobe.exe" } else { "ffprobe" };
                let sibling = p.parent()?.join(name);
                if sibling.is_file() {
                    Some(sibling)
                } else {
                    None
                }
            })
        });
        Self { ffmpeg, ffprobe }
    }

    pub fn is_ready(&self) -> bool {
        self.ffmpeg.is_some()
    }
}

fn find_binary(base: &str) -> Option<PathBuf> {
    let exe_name = if cfg!(windows) {
        format!("{}.exe", base)
    } else {
        base.to_string()
    };

    if let Ok(current_exe) = std::env::current_exe() {
        if let Some(dir) = current_exe.parent() {
            let candidates = [
                dir.join(&exe_name),
                dir.join("ffmpeg").join(&exe_name),
                dir.join("ffmpeg").join("bin").join(&exe_name),
            ];
            for c in candidates {
                if c.is_file() {
                    return Some(c);
                }
            }
        }
    }

    if let Ok(cwd) = std::env::current_dir() {
        let local = cwd.join(&exe_name);
        if local.is_file() {
            return Some(local);
        }
    }

    if let Ok(found) = which::which(base) {
        return Some(found);
    }

    #[cfg(windows)]
    {
        let mut win_candidates = vec![
            PathBuf::from(format!("C:\\ffmpeg\\bin\\{}", exe_name)),
            PathBuf::from(format!("C:\\ProgramData\\chocolatey\\bin\\{}", exe_name)),
        ];
        if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
            win_candidates.push(
                PathBuf::from(local_app)
                    .join("Microsoft")
                    .join("WinGet")
                    .join("Links")
                    .join(&exe_name),
            );
        }
        for c in win_candidates {
            if c.is_file() {
                return Some(c);
            }
        }
    }

    None
}

fn apply_no_window(cmd: &mut Command) {
    #[cfg(windows)]
    {
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    #[cfg(not(windows))]
    {
        let _ = cmd;
    }
}

pub async fn probe_duration_secs(
    ffmpeg_path: &Path,
    ffprobe_path: Option<&Path>,
    input: &Path,
) -> Result<f64> {
    if let Some(probe) = ffprobe_path {
        let mut cmd = Command::new(probe);
        apply_no_window(&mut cmd);
        let out = cmd
            .args([
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
            ])
            .arg(input)
            .output()
            .await;

        if let Ok(o) = out {
            if o.status.success() {
                let s = String::from_utf8_lossy(&o.stdout);
                if let Ok(secs) = s.trim().parse::<f64>() {
                    if secs > 0.0 {
                        return Ok(secs);
                    }
                }
            }
        }
    }

    // Fallback: parse `Duration: HH:MM:SS.xx` from `ffmpeg -i` stderr
    let mut cmd = Command::new(ffmpeg_path);
    apply_no_window(&mut cmd);
    let out = cmd
        .arg("-i")
        .arg(input)
        .output()
        .await
        .context("Failed launching ffmpeg to inspect video duration")?;
    let stderr = String::from_utf8_lossy(&out.stderr);
    parse_ffmpeg_duration(&stderr)
        .ok_or_else(|| anyhow!("Could not determine video duration from ffmpeg output"))
}

pub fn parse_ffmpeg_duration(stderr: &str) -> Option<f64> {
    let marker = "Duration:";
    let idx = stderr.find(marker)?;
    let rest = stderr[idx + marker.len()..].trim_start();
    let token = rest.split(',').next()?.trim();
    let mut parts = token.split(':');
    let hours: f64 = parts.next()?.parse().ok()?;
    let mins: f64 = parts.next()?.parse().ok()?;
    let secs: f64 = parts.next()?.parse().ok()?;
    let total = hours * 3600.0 + mins * 60.0 + secs;
    if total > 0.0 {
        Some(total)
    } else {
        None
    }
}

pub fn compute_target_bitrates(target_bytes: u64, duration_secs: f64) -> (u64, u64) {
    let safe_dur = duration_secs.max(1.0);
    // Use 88% of limit for bitrate calculation so MP4 container overhead stays under max_bytes
    let target_bits = (target_bytes as f64) * 8.0 * 0.88;
    let total_kbps = (target_bits / safe_dur / 1000.0).max(96.0);

    let audio_kbps: u64 = if total_kbps > 650.0 {
        128
    } else if total_kbps > 260.0 {
        96
    } else {
        64
    };

    let video_kbps = (total_kbps - audio_kbps as f64).max(64.0) as u64;
    (video_kbps, audio_kbps)
}

pub async fn compress_video_under_limit(
    ffmpeg_path: &Path,
    ffprobe_path: Option<&Path>,
    input: &Path,
    output: &Path,
    max_bytes: u64,
) -> Result<u64> {
    let duration = probe_duration_secs(ffmpeg_path, ffprobe_path, input).await?;
    let (mut video_kbps, mut audio_kbps) = compute_target_bitrates(max_bytes, duration);

    for attempt in 0..3 {
        let vf = if attempt >= 2 || video_kbps < 400 {
            "scale='min(640,iw)':-2,scale=trunc(iw/2)*2:trunc(ih/2)*2"
        } else if attempt == 1 || video_kbps < 1100 {
            "scale='min(1280,iw)':-2,scale=trunc(iw/2)*2:trunc(ih/2)*2"
        } else {
            "scale=trunc(iw/2)*2:trunc(ih/2)*2"
        };

        let v_rate = format!("{}k", video_kbps);
        let max_rate = format!("{}k", (video_kbps * 3 / 2).max(video_kbps + 32));
        let buf_size = format!("{}k", (video_kbps * 2).max(video_kbps + 64));
        let a_rate = format!("{}k", audio_kbps);

        let mut cmd = Command::new(ffmpeg_path);
        apply_no_window(&mut cmd);
        let out = cmd
            .arg("-y")
            .arg("-i")
            .arg(input)
            .args([
                "-c:v",
                "libx264",
                "-preset",
                if attempt == 0 { "fast" } else { "medium" },
                "-b:v",
                &v_rate,
                "-maxrate",
                &max_rate,
                "-bufsize",
                &buf_size,
                "-vf",
                vf,
                "-pix_fmt",
                "yuv420p",
                "-c:a",
                "aac",
                "-b:a",
                &a_rate,
                "-movflags",
                "+faststart",
            ])
            .arg(output)
            .output()
            .await
            .context("Failed executing ffmpeg")?;

        if !out.status.success() {
            let err_tail = String::from_utf8_lossy(&out.stderr);
            let last_lines: Vec<&str> = err_tail.lines().rev().take(6).collect();
            return Err(anyhow!(
                "FFmpeg failed compressing video: {}",
                last_lines.into_iter().rev().collect::<Vec<_>>().join(" | ")
            ));
        }

        let meta = tokio::fs::metadata(output)
            .await
            .context("Compressed video file missing")?;
        let new_size = meta.len();
        if new_size <= max_bytes {
            return Ok(new_size);
        }

        // Tighten bitrates for next attempt
        let ratio = (max_bytes as f64 / new_size as f64) * 0.85;
        video_kbps = ((video_kbps as f64) * ratio).max(48.0) as u64;
        audio_kbps = 64;
    }

    let final_size = tokio::fs::metadata(output).await?.len();
    if final_size <= max_bytes {
        Ok(final_size)
    } else {
        Err(anyhow!(
            "Video remained {} after 3 FFmpeg compression passes (limit is {} bytes)",
            crate::models::format_bytes(final_size),
            max_bytes
        ))
    }
}

pub async fn compress_image_under_limit(
    ffmpeg_path: &Path,
    input: &Path,
    output: &Path,
    max_bytes: u64,
    is_gif: bool,
) -> Result<u64> {
    let attempts: &[(&str, &str)] = if is_gif {
        &[
            ("fps=15,scale='min(960,iw)':-2:flags=lanczos", "0"),
            ("fps=12,scale='min(640,iw)':-2:flags=lanczos", "0"),
            ("fps=10,scale='min(480,iw)':-2:flags=lanczos", "0"),
        ]
    } else {
        &[
            ("scale='min(3840,iw)':-2", "2"),
            ("scale='min(2048,iw)':-2", "4"),
            ("scale='min(1280,iw)':-2", "7"),
        ]
    };

    for (vf, q) in attempts {
        let mut cmd = Command::new(ffmpeg_path);
        apply_no_window(&mut cmd);
        cmd.arg("-y").arg("-i").arg(input).args(["-vf", vf]);
        if !is_gif {
            cmd.args(["-q:v", q]);
        }
        let out = cmd
            .arg(output)
            .output()
            .await
            .context("Failed executing ffmpeg for image compression")?;

        if !out.status.success() {
            let err_tail = String::from_utf8_lossy(&out.stderr);
            let last_lines: Vec<&str> = err_tail.lines().rev().take(4).collect();
            return Err(anyhow!(
                "FFmpeg failed shrinking image: {}",
                last_lines.into_iter().rev().collect::<Vec<_>>().join(" | ")
            ));
        }

        let new_size = tokio::fs::metadata(output)
            .await
            .context("Compressed image file missing")?
            .len();
        if new_size <= max_bytes {
            return Ok(new_size);
        }
    }

    let final_size = tokio::fs::metadata(output).await?.len();
    Err(anyhow!(
        "Image remained {} after 3 FFmpeg shrink passes (limit is {} bytes)",
        crate::models::format_bytes(final_size),
        max_bytes
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_duration_from_ffmpeg_stderr() {
        let sample = "  Duration: 00:02:15.42, start: 0.000000, bitrate: 3421 kb/s";
        let secs = parse_ffmpeg_duration(sample).unwrap();
        assert!((secs - 135.42).abs() < 0.01);
    }

    #[test]
    fn bitrates_fit_under_limit() {
        let (v, a) = compute_target_bitrates(19 * 1024 * 1024, 60.0);
        // ~19 MiB * 0.88 * 8 / 60s ~ 2.23 Mbps total
        assert!(v > 1800 && v < 2400);
        assert_eq!(a, 128);
    }
}
