//! aria2 JSON-RPC 客户端（CLI 子命令用）：基于 libcurl 的阻塞 POST，经 `spawn_blocking` 接入异步。

use crate::download::curlffi::{self, EasyHandle, Slist};
use anyhow::{anyhow, Context, Result};
use serde_json::Value;

/// 调用 daemon 的 `/jsonrpc`。`secret` 非空时自动注入 `token:` 参数。
pub async fn call(
    port: u16,
    secret: Option<String>,
    method: &str,
    params: Vec<Value>,
) -> Result<Value> {
    let url = format!("http://127.0.0.1:{port}/jsonrpc");
    let mut body_params = params;
    if let Some(sec) = secret {
        if !sec.is_empty() {
            body_params.insert(0, serde_json::json!(format!("token:{sec}")));
        }
    }
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": "cli",
        "method": method,
        "params": body_params,
    });
    let body_str = body.to_string();

    let handle = tokio::task::spawn_blocking(move || {
        curlffi::ensure_init().map_err(|e| anyhow!("libcurl 加载失败: {e}"))?;
        let mut easy = EasyHandle::new().context("libcurl 句柄创建失败")?;
        easy.set_str(curlffi::OPT_URL, &url)
            .map_err(|e| anyhow!("连接 daemon 失败: {e}"))?;
        easy.set_long(curlffi::OPT_POST, 1)
            .map_err(|e| anyhow!("连接 daemon 失败: {e}"))?;
        // 请求体不拷贝：body_str 在 perform 结束前一直存活于本闭包
        easy.set_post_fields(body_str.as_bytes())
            .map_err(|e| anyhow!("连接 daemon 失败: {e}"))?;
        let mut list = Slist::new();
        list.append("Content-Type: application/json-rpc")?;
        easy.set_slist(curlffi::OPT_HTTPHEADER, list)?;
        easy.set_long(curlffi::OPT_CONNECTTIMEOUT_MS, 10_000)?;
        easy.set_long(curlffi::OPT_TIMEOUT_MS, 30_000)?;

        let (result, status, buf) = easy.perform_collect();
        result.map_err(|e| anyhow!("连接 daemon 失败: {e}"))?;
        if !(200..300).contains(&status) {
            anyhow::bail!("连接 daemon 失败: HTTP {status}");
        }
        let text = String::from_utf8(buf).context("daemon 响应不是 UTF-8")?;
        serde_json::from_str(&text).context("daemon 响应解析失败")
    })
    .await
    .context("RPC 调用任务异常退出")??;
    Ok(handle)
}
