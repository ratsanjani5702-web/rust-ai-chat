use std::time::Duration;

use futures_util::StreamExt;
use reqwest::{Client, RequestBuilder, StatusCode};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::models::{ChatMessage, ChatRequest, EndpointConfig, ModelsResponse, StreamChunk};

#[derive(Debug)]
pub enum StreamEvent {
    Token(String),
    Done,
    Cancelled,
    Error(String),
}

pub fn build_http_client() -> Result<Client, String> {
    Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| format!("Failed to initialize HTTP client: {e}"))
}

fn apply_auth(req: RequestBuilder, api_key: &str) -> RequestBuilder {
    let trimmed = api_key.trim();
    if trimmed.is_empty() {
        req
    } else {
        req.bearer_auth(trimmed)
    }
}

fn format_http_error(status: StatusCode, url: &str, body: &str) -> String {
    let detail = body.trim();
    let snippet = if detail.chars().count() > 160 {
        let truncated: String = detail.chars().take(160).collect();
        format!("{truncated}…")
    } else {
        detail.to_string()
    };

    match status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            format!("HTTP {} (check your API key): {}", status.as_u16(), snippet)
        }
        StatusCode::NOT_FOUND => {
            format!(
                "HTTP 404 (wrong model ID or endpoint path: {url}): {}",
                snippet
            )
        }
        StatusCode::TOO_MANY_REQUESTS => {
            format!("HTTP 429 (rate limited): {}", snippet)
        }
        _ => format!("HTTP {} from {url}: {}", status.as_u16(), snippet),
    }
}

fn format_reqwest_error(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        "Connection timed out. Check the host address and network.".to_string()
    } else if err.is_connect() {
        format!("Could not connect to endpoint: {err}")
    } else {
        format!("Network error: {err}")
    }
}

pub async fn fetch_models(client: &Client, config: &EndpointConfig) -> Result<Vec<String>, String> {
    let base = config.normalized_base_url();
    if base.is_empty() {
        return Err("Base URL is empty.".to_string());
    }
    let url = format!("{base}/models");
    let req = apply_auth(client.get(&url), &config.api_key).timeout(Duration::from_secs(15));

    let resp = req.send().await.map_err(|e| format_reqwest_error(&e))?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(format_http_error(status, &url, &body));
    }

    let parsed: ModelsResponse = resp
        .json()
        .await
        .map_err(|e| format!("Invalid /models JSON response: {e}"))?;
    let mut ids: Vec<String> = parsed.data.into_iter().map(|m| m.id).collect();
    ids.sort();
    ids.dedup();
    Ok(ids)
}

pub async fn stream_chat(
    client: Client,
    config: EndpointConfig,
    history: Vec<ChatMessage>,
    tx: mpsc::UnboundedSender<StreamEvent>,
    cancel: CancellationToken,
) {
    let base = config.normalized_base_url();
    if base.is_empty() {
        let _ = tx.send(StreamEvent::Error("Base URL is empty.".to_string()));
        return;
    }
    if config.model_id.trim().is_empty() {
        let _ = tx.send(StreamEvent::Error(
            "Model ID is empty. Open Settings to pick or enter a model.".to_string(),
        ));
        return;
    }

    let mut messages = Vec::with_capacity(history.len() + 1);
    let sys_prompt = config.system_prompt.trim();
    if !sys_prompt.is_empty() {
        messages.push(ChatMessage {
            role: "system".to_string(),
            content: sys_prompt.to_string(),
        });
    }
    messages.extend(history);

    let url = format!("{base}/chat/completions");
    let payload = ChatRequest {
        model: config.model_id.trim().to_string(),
        messages,
        stream: true,
        temperature: config.temperature,
    };

    let req = apply_auth(client.post(&url), &config.api_key).json(&payload);

    let resp = tokio::select! {
        _ = cancel.cancelled() => {
            let _ = tx.send(StreamEvent::Cancelled);
            return;
        }
        res = req.send() => match res {
            Ok(r) => r,
            Err(err) => {
                let _ = tx.send(StreamEvent::Error(format_reqwest_error(&err)));
                return;
            }
        }
    };

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        let _ = tx.send(StreamEvent::Error(format_http_error(status, &url, &body)));
        return;
    }

    let mut byte_stream = resp.bytes_stream();
    let mut line_buf: Vec<u8> = Vec::new();

    loop {
        let next_chunk = tokio::select! {
            _ = cancel.cancelled() => {
                let _ = tx.send(StreamEvent::Cancelled);
                return;
            }
            item = byte_stream.next() => item,
        };

        let Some(chunk_res) = next_chunk else {
            // Process any trailing unterminated line left in the buffer.
            if !line_buf.is_empty() {
                let line = String::from_utf8_lossy(&line_buf);
                if handle_sse_line(&line, &tx) {
                    return;
                }
            }
            let _ = tx.send(StreamEvent::Done);
            return;
        };

        let chunk = match chunk_res {
            Ok(bytes) => bytes,
            Err(err) => {
                let _ = tx.send(StreamEvent::Error(format!("Stream read error: {err}")));
                return;
            }
        };

        line_buf.extend_from_slice(&chunk);

        while let Some(pos) = line_buf.iter().position(|&b| b == b'\n') {
            let mut raw_line = line_buf.drain(..=pos).collect::<Vec<u8>>();
            // Drop trailing '\n' and optional '\r'
            raw_line.pop();
            if raw_line.last() == Some(&b'\r') {
                raw_line.pop();
            }
            let line = String::from_utf8_lossy(&raw_line);
            if handle_sse_line(&line, &tx) {
                return;
            }
        }
    }
}

/// Returns `true` if the stream has finished (`[DONE]` or receiver dropped).
fn handle_sse_line(line: &str, tx: &mpsc::UnboundedSender<StreamEvent>) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with(':') {
        return false;
    }
    let Some(rest) = trimmed.strip_prefix("data:") else {
        return false;
    };
    let data = rest.trim_start();
    if data == "[DONE]" {
        let _ = tx.send(StreamEvent::Done);
        return true;
    }

    match serde_json::from_str::<StreamChunk>(data) {
        Ok(chunk) => {
            if let Some(content) = chunk
                .choices
                .into_iter()
                .next()
                .and_then(|c| c.delta.content)
            {
                if !content.is_empty() && tx.send(StreamEvent::Token(content)).is_err() {
                    return true;
                }
            }
        }
        Err(err) => {
            log::debug!("Skipping non-delta SSE line ({}): {}", err, data);
        }
    }
    false
}
