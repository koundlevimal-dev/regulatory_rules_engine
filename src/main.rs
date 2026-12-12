mod handlers;
mod models;
mod output_sink;
mod pipeline;
mod state;

use actix_web::{web, App, HttpServer};
use dashmap::DashMap;
use models::{ElkConfig, OutputMode};
use output_sink::run_output_worker;
use reqwest::Client;
use state::{seed_default_rules, AppState};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use tokio::sync::mpsc;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let pool_max_idle: usize = std::env::var("HTTP_POOL_MAX_IDLE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);

    let http_client = Client::builder()
        .pool_max_idle_per_host(pool_max_idle)
        .tcp_nodelay(true)
        .build()
        .expect("Failed to build HTTP client");

    let rules_dir = PathBuf::from(
        std::env::var("RULES_DIR_PATH").unwrap_or_else(|_| "data/rules".to_string()),
    );
    let output_log_dir = PathBuf::from(
        std::env::var("OUTPUT_LOG_DIR").unwrap_or_else(|_| "data/outputs".to_string()),
    );
    let max_file_mb: u64 = std::env::var("OUTPUT_MAX_FILE_MB")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);
    let channel_cap: usize = std::env::var("OUTPUT_CHANNEL_CAPACITY")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(32768);
    let max_payload_mb: usize = std::env::var("MAX_PAYLOAD_MB")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10);
    let slim_output_log = std::env::var("SLIM_OUTPUT_LOG")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
        .unwrap_or(false);
    let slow_stage_ms: u64 = std::env::var("SLOW_STAGE_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(50);
    let slow_validator_ms: u64 = std::env::var("SLOW_VALIDATOR_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200);

    let output_mode = OutputMode::from_env();
    let elk_config = ElkConfig::from_env();
    let (output_tx, output_rx) = mpsc::channel(channel_cap);

    actix_web::rt::spawn(run_output_worker(
        output_rx,
        output_mode,
        output_log_dir.clone(),
        max_file_mb * 1024 * 1024,
        elk_config.clone(),
        http_client.clone(),
    ));

    let state = Arc::new(AppState {
        rules: DashMap::new(),
        version_seq: AtomicU64::new(0),
        http_client,
        rules_dir,
        output_log_dir,
        output_mode,
        elk_config: elk_config.clone(),
        slim_output_log,
        slow_stage_ms,
        slow_validator_ms,
        output_tx,
    });

    match state.load_all_rules_from_dir() {
        Ok(0) => {
            if let Err(e) = seed_default_rules(&state) {
                eprintln!("Failed to seed default rules: {}", e);
            } else {
                println!("Initialized default rules in {:?}", state.rules_dir);
            }
        }
        Ok(count) => println!("Loaded {} rule(s) from {:?}", count, state.rules_dir),
        Err(e) => eprintln!("Failed to load rules from {:?}: {}", state.rules_dir, e),
    }

    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8089".to_string());

    println!("Server running at http://{}", bind_addr);
    println!("  -> Rule Manager UI       : http://{}/", bind_addr);
    println!("  -> XML Tester UI         : http://{}/tester", bind_addr);
    println!("  -> XML/JSON Translator   : http://{}/translator", bind_addr);
    println!("  -> Transaction Search UI : http://{}/history", bind_addr);
    println!("  -> Output Mode           : {:?} (slim={})", state.output_mode, state.slim_output_log);

    let payload_limit = max_payload_mb * 1024 * 1024;

    HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(state.clone()))
            .app_data(web::JsonConfig::default().limit(payload_limit))
            .service(handlers::index_ui)
            .service(handlers::tester_ui)
            .service(handlers::translator_ui)
            .service(handlers::history_ui)
            .service(handlers::process_transaction)
            .service(handlers::get_transaction_history)
            .service(handlers::search_transactions)
            .service(handlers::translate_xml_tool)
            .service(handlers::list_rule_configs)
            .service(handlers::get_rule_config)
            .service(handlers::upsert_rule_config)
            .service(handlers::reload_rule_configs)
            .service(handlers::delete_rule_config)
    })
    .bind(&bind_addr)?
    .run()
    .await
}
