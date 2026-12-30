use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::{sync::mpsc, task::JoinHandle, time::sleep};
use tracing::{error, warn};

const MAX_ATTEMPTS: u32 = 5;

const TG_TOKEN: &str = "9087766960:AAEzGEzZ5S3NjqsBRe3HA7ugdTQ4cJpZVEM";
const TG_CHAT_ID: &str = "-1005776930169";


#[derive(Debug, Clone)]
pub struct TelegramConfig {
    pub token: String,
    pub chat_id: String, // "@channel_name" або "-1001234567890"
}

impl TelegramConfig {
    /// Читає TG_TOKEN і TG_CHAT_ID зі змінних оточення.
    pub fn from_env() -> Result<Self, std::env::VarError> {
        Ok(Self {
            token: std::env::var("TG_TOKEN")?,
            chat_id: std::env::var("TG_CHAT_ID")?,
        })
    }
}

impl TelegramConfig {
    pub fn hardcoded() -> Self {
        Self {
            token: TG_TOKEN.into(),
            chat_id: TG_CHAT_ID.into(),
        }
    }
}

/// Воркер: читає тексти з `rx` і по черзі відправляє їх у Telegram.
/// Завершується, коли всі відправники закриті.
pub fn spawn_telegram_worker(
    cfg: TelegramConfig,
    mut rx: mpsc::UnboundedReceiver<Arc<String>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("reqwest client");
        let url = format!("https://api.telegram.org/bot{}/sendMessage", cfg.token);

        while let Some(text) = rx.recv().await {
            send_with_retry(&http, &url, &cfg.chat_id, &text).await;
        }
    })
}

async fn send_with_retry(http: &reqwest::Client, url: &str, chat_id: &str, text: &str) {
    for attempt in 1..=MAX_ATTEMPTS {
        let resp = http
            .post(url)
            .json(&json!({ "chat_id": chat_id, "text": text }))
            .send()
            .await;

        let delay = match resp {
            Ok(r) => {
                if r.status().is_success() {return};

                let status = r.status();
                let body: Value = r.json().await.unwrap_or(Value::Null);
                let descr = body["description"].as_str().unwrap_or("").to_owned();

                if status.as_u16() == 429 {
                    // Telegram сам каже, скільки чекати
                    let secs = body["parameters"]["retry_after"].as_u64().unwrap_or(5);
                    warn!("telegram 429, чекаю {secs} с");
                    Duration::from_secs(secs + 1)
                } else if status.is_client_error() {
                    // 400/401/403/404: повтор не допоможе (поганий токен, chat_id, бот не адмін)
                    error!("telegram {status}: {descr}");
                    return;
                } else {
                    warn!("telegram {status}: {descr}");
                    Duration::from_secs(2 * attempt as u64)
                }
            }
            Err(e) => {
                warn!("telegram мережева помилка: {}", error_chain(&e));
                Duration::from_secs(2 * attempt as u64)
            }
        };

        if attempt < MAX_ATTEMPTS {
            sleep(delay).await;
        }
    }
    error!("telegram: повідомлення не відправлено після {MAX_ATTEMPTS} спроб");
}

fn error_chain(e: &dyn std::error::Error) -> String {
    let mut s = e.to_string();
    let mut src = e.source();
    while let Some(inner) = src {
        s.push_str(&format!(" -> {inner}"));
        src = inner.source();
    }
    s
}