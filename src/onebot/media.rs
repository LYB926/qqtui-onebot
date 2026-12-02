use crate::{
    bridge::{BridgeClient, Peer, ResolvedMedia},
    config::{InboundMediaMode, MediaConfig},
};
use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use futures::StreamExt;
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Clone)]
pub struct MediaManager {
    pub config: MediaConfig,
    temp_dir: PathBuf,
    http: reqwest::Client,
}

pub struct PreparedFile {
    pub path: PathBuf,
    pub display_name: Option<String>,
    cleanup: bool,
}

impl Drop for PreparedFile {
    fn drop(&mut self) {
        if self.cleanup {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl MediaManager {
    pub fn new(config: MediaConfig, temp_dir: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&temp_dir)?;
        crate::config::set_private_dir_mode(&temp_dir)?;
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.download_timeout_secs.max(5)))
            .redirect(reqwest::redirect::Policy::limited(5))
            .build()
            .context("构建媒体 HTTP 客户端失败")?;
        Ok(Self {
            config,
            temp_dir,
            http,
        })
    }

    pub async fn resolve_inbound_attachment(
        &self,
        bridge: &BridgeClient,
        peer: &Peer,
        msg_id: &str,
        element_id: &str,
        existing_path: &str,
        forward_path: &[String],
    ) -> Result<(String, PathBuf)> {
        let local_path = if !existing_path.is_empty() && Path::new(existing_path).is_file() {
            PathBuf::from(existing_path)
        } else {
            let resolved: ResolvedMedia = bridge
                .call(
                    "media.resolve",
                    json!({
                        "peer": peer,
                        "id": msg_id,
                        "element_id": element_id,
                        "forward_path": forward_path,
                    }),
                )
                .await?;
            PathBuf::from(resolved.path)
        };

        let encoded = self.encode_local_file_for_onebot(&local_path).await?;
        Ok((encoded, local_path))
    }

    pub async fn encode_local_file_for_onebot(&self, path: &Path) -> Result<String> {
        let metadata = tokio::fs::metadata(path)
            .await
            .with_context(|| format!("读取本地媒体失败：{}", path.display()))?;
        anyhow::ensure!(
            metadata.is_file(),
            "媒体路径不是普通文件：{}",
            path.display()
        );

        match self.config.inbound_mode {
            InboundMediaMode::File => Ok(path_to_file_uri(path)),
            InboundMediaMode::Base64 => {
                if metadata.len() > self.config.max_inline_bytes as u64 {
                    tracing::warn!(
                        path = %path.display(),
                        bytes = metadata.len(),
                        limit = self.config.max_inline_bytes,
                        "媒体体积超过 max_inline_bytes，回退为 file:// URI"
                    );
                    return Ok(path_to_file_uri(path));
                }
                let bytes = tokio::fs::read(path).await?;
                let b64_len = bytes.len().div_ceil(3) * 4;
                let mut out = String::with_capacity("base64://".len() + b64_len);
                out.push_str("base64://");
                BASE64.encode_string(&bytes, &mut out);
                Ok(out)
            }
        }
    }

    pub async fn prepare_outbound_file(
        &self,
        file_spec: &str,
        explicit_name: Option<&str>,
    ) -> Result<PreparedFile> {
        let spec = file_spec.trim();
        if spec.is_empty() {
            bail!("空的媒体 file 参数");
        }

        if let Some(b64_body) = spec.strip_prefix("base64://") {
            let bytes = if b64_body.bytes().any(|b| b.is_ascii_whitespace()) {
                let clean: Vec<u8> = b64_body
                    .bytes()
                    .filter(|b| !b.is_ascii_whitespace())
                    .collect();
                BASE64.decode(&clean).context("解码 base64:// 媒体失败")?
            } else {
                BASE64
                    .decode(b64_body.as_bytes())
                    .context("解码 base64:// 媒体失败")?
            };
            anyhow::ensure!(!bytes.is_empty(), "base64:// 媒体内容为空");
            let ext = guess_extension(&bytes, explicit_name);
            let target = self
                .temp_dir
                .join(format!("ob11-{}{}", uuid::Uuid::new_v4(), ext));
            crate::config::write_private_file(&target, &bytes)?;
            return Ok(PreparedFile {
                path: target,
                display_name: explicit_name.map(str::to_owned),
                cleanup: true,
            });
        }

        if spec.starts_with("http://") || spec.starts_with("https://") {
            let parsed = url::Url::parse(spec).context("无效的媒体 URL")?;
            let inferred_name = explicit_name.map(str::to_owned).or_else(|| {
                parsed
                    .path_segments()
                    .and_then(|mut s| s.next_back())
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            });
            let resp = self
                .http
                .get(parsed)
                .send()
                .await
                .context("请求远程媒体 URL 失败")?
                .error_for_status()
                .context("远程媒体返回错误状态码")?;

            let mut stream = resp.bytes_stream();
            let mut buf = Vec::new();
            const MAX_DOWNLOAD_BYTES: usize = 128 * 1024 * 1024;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.context("读取远程媒体字节流失败")?;
                if buf.len() + chunk.len() > MAX_DOWNLOAD_BYTES {
                    bail!("远程媒体超过 128 MiB 上限");
                }
                buf.extend_from_slice(&chunk);
            }
            anyhow::ensure!(!buf.is_empty(), "远程媒体内容为空");
            let ext = guess_extension(&buf, inferred_name.as_deref());
            let target = self
                .temp_dir
                .join(format!("ob11-{}{}", uuid::Uuid::new_v4(), ext));
            crate::config::write_private_file(&target, &buf)?;
            return Ok(PreparedFile {
                path: target,
                display_name: inferred_name,
                cleanup: true,
            });
        }

        let local = if spec.starts_with("file://") {
            let url = url::Url::parse(spec).context("解析 file:// URL 失败")?;
            url.to_file_path()
                .map_err(|_| anyhow::anyhow!("无法将 file:// URL 转换为本地路径：{spec}"))?
        } else {
            PathBuf::from(spec)
        };

        let canonical = tokio::fs::canonicalize(&local)
            .await
            .with_context(|| format!("本地媒体文件不存在：{}", local.display()))?;
        let meta = tokio::fs::metadata(&canonical).await?;
        anyhow::ensure!(meta.is_file() && meta.len() > 0, "无效的本地媒体文件");

        Ok(PreparedFile {
            path: canonical,
            display_name: explicit_name.map(str::to_owned),
            cleanup: false,
        })
    }
}

pub fn probe_image_dimensions(path: &Path) -> Result<(u32, u32)> {
    let reader = image::ImageReader::open(path)
        .with_context(|| format!("打开图片失败：{}", path.display()))?
        .with_guessed_format()
        .context("识别图片格式失败")?;
    let (w, h) = reader.into_dimensions().context("读取图片尺寸头失败")?;
    anyhow::ensure!(w > 0 && h > 0, "图片宽高无效");
    Ok((w, h))
}

pub fn path_to_file_uri(path: &Path) -> String {
    url::Url::from_file_path(path)
        .map(|u| u.to_string())
        .unwrap_or_else(|_| format!("file://{}", path.display()))
}

fn guess_extension(bytes: &[u8], hint_name: Option<&str>) -> &'static str {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return ".png";
    }
    if bytes.starts_with(b"\xff\xd8\xff") {
        return ".jpg";
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return ".gif";
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return ".webp";
    }
    if bytes.starts_with(b"BM") {
        return ".bmp";
    }
    if let Some(name) = hint_name
        && let Some((_, ext)) = name.rsplit_once('.')
        && ext.len() <= 8
        && ext.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        match ext.to_ascii_lowercase().as_str() {
            "pdf" => return ".pdf",
            "zip" => return ".zip",
            "txt" => return ".txt",
            "mp4" => return ".mp4",
            "mp3" => return ".mp3",
            "wav" => return ".wav",
            "ogg" => return ".ogg",
            "json" => return ".json",
            _ => {}
        }
    }
    ".bin"
}
