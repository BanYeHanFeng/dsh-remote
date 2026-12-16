use std::process::Stdio;

use serde_json::json;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

const API_ROOT: &str = "https://api.github.com";
const WORKFLOW_FILE: &str = "agent.yml";
const DEFAULT_REPO: &str = "BanYeHanFeng/dsh-remote";
const DEFAULT_REF: &str = "dev";

fn env_first(names: &[&str]) -> Option<String> {
    names.iter().find_map(|name| {
        std::env::var(name)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    })
}

struct Github {
    token: String,
    repo: String,
    git_ref: String,
}

async fn gh_auth_token() -> Result<String, String> {
    let output = Command::new("gh")
        .args(["auth", "token"])
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|error| {
            format!("缺少 GitHub 令牌：设置 DSH_REMOTE_GITHUB_TOKEN，或安装并登录 gh（{error}）")
        })?;
    let token = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !output.status.success() || token.is_empty() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = stderr.trim();
        let suffix = if detail.is_empty() {
            String::new()
        } else {
            format!("：{detail}")
        };
        return Err(format!(
            "缺少 GitHub 令牌：设置 DSH_REMOTE_GITHUB_TOKEN，或执行 gh auth login{suffix}"
        ));
    }
    Ok(token)
}

impl Github {
    async fn load() -> Result<Self, String> {
        let token = match env_first(&["DSH_REMOTE_GITHUB_TOKEN", "GITHUB_TOKEN", "GH_TOKEN"]) {
            Some(token) => token,
            None => gh_auth_token().await?,
        };
        if token.contains(|c: char| c.is_whitespace() || c == '"' || c == '\\') {
            return Err("GitHub 令牌包含非法字符".to_string());
        }
        let repo = env_first(&["DSH_REMOTE_GITHUB_REPO", "GITHUB_REPOSITORY"])
            .unwrap_or_else(|| DEFAULT_REPO.to_string());
        if !repo.contains('/') || repo.contains(|c: char| c.is_whitespace()) {
            return Err(format!("GitHub 仓库应为 owner/repo：{}", repo));
        }
        let git_ref =
            env_first(&["DSH_REMOTE_GITHUB_REF"]).unwrap_or_else(|| DEFAULT_REF.to_string());
        Ok(Self {
            token,
            repo,
            git_ref,
        })
    }
}

pub async fn start_agent(arch: &str, node: &str, minutes: u64) -> Result<(), String> {
    let github = Github::load().await?;
    let body = json!({
        "ref": github.git_ref,
        "inputs": {
            "arch": arch,
            "node": node,
            "duration": minutes.to_string(),
        },
    })
    .to_string();
    let url = format!(
        "{}/repos/{}/actions/workflows/{}/dispatches",
        API_ROOT, github.repo, WORKFLOW_FILE
    );
    let mut child = Command::new("curl")
        .args([
            "-sS",
            "--config",
            "-",
            "-X",
            "POST",
            "-H",
            "Accept: application/vnd.github+json",
            "-H",
            "X-GitHub-Api-Version: 2022-11-28",
            "-H",
            "Content-Type: application/json",
            "-H",
            "User-Agent: dsh-remote",
            "--data-raw",
            &body,
            "--write-out",
            "\n%{http_code}",
            &url,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("调用 curl 失败：{}", error))?;

    let mut stdin = child.stdin.take().ok_or("无法写入 curl 输入")?;
    let config = format!("header = \"Authorization: Bearer {}\"\n", github.token);
    stdin
        .write_all(config.as_bytes())
        .await
        .map_err(|error| format!("向 curl 写入认证信息失败：{}", error))?;
    drop(stdin);

    let output = child
        .wait_with_output()
        .await
        .map_err(|error| format!("等待 curl 结束失败：{}", error))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("调用 GitHub API 失败：{}", stderr.trim()));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let (body, status) = match stdout.rsplit_once('\n') {
        Some((body, status)) => (body.trim(), status.trim()),
        None => ("", stdout.trim()),
    };
    if status.starts_with('2') {
        return Ok(());
    }
    let message: String = serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|value| {
            value
                .get("message")
                .and_then(|value| value.as_str())
                .map(str::to_string)
        })
        .filter(|message| !message.is_empty())
        .unwrap_or_else(|| body.chars().take(200).collect());
    Err(format!("GitHub API 返回 {}：{}", status, message))
}
