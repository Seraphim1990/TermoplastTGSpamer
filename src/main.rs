use tokio::sync::mpsc;
use std::{
    io::{self, IsTerminal, Write},
    process::ExitCode,
};
use std::sync::Arc;

mod web_api;
mod tg;
use web_api::web_api_worker::{
    Config,
    ApiClient,
    Subscription
};
use tg::tg_sender::{
    TelegramConfig,
    spawn_telegram_worker
};
use tg::report_worker::spawn_termoplast_monitor;

fn main() -> ExitCode {
    // Keep startup errors and panic diagnostics visible in an interactive console.
    let status = match std::panic::catch_unwind(run) {
        Ok(Ok(())) => ExitCode::SUCCESS,
        Ok(Err(error)) => {
            eprintln!("Помилка: {error}");
            ExitCode::FAILURE
        }
        Err(_) => ExitCode::FAILURE, // The default panic hook prints the details.
    };
    if io::stdin().is_terminal() {
        eprint!("Натисніть Enter, щоб закрити програму...");
        let _ = io::stderr().flush();
        let mut input = String::new();
        let _ = io::stdin().read_line(&mut input);
    }
    status
}

#[tokio::main]
async fn run() -> Result<(), String> {
    #[cfg(windows)]
    let _ = colored::control::set_virtual_terminal(true);
    tracing_subscriber::fmt::init();

    let cfg = Config::load("setting/settings.ini")?;
    let client = ApiClient::spawn(cfg);

    let tg_cfg = TelegramConfig::hardcoded();

    let (notify_tx, notify_rx) = mpsc::unbounded_channel::<Arc<String>>();
    spawn_telegram_worker(tg_cfg, notify_rx);

    spawn_termoplast_monitor(client.data(), notify_tx);

    client.subscribe(Subscription {
        tags: vec!["FormMashine1_wasStop".into(), "Zupunka_TP_1".into()],
        nodes: vec![],
    });

    tokio::signal::ctrl_c().await.map_err(|e| e.to_string())?;
    Ok(())
}
