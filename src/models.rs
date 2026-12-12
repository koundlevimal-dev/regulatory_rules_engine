use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum PayloadFormat {
    Json,
    Xml,
}

impl Default for PayloadFormat {
    fn default() -> Self {
        PayloadFormat::Json
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputMode {
    File,
    Elk,
    Both,
}

impl OutputMode {
    pub fn from_env() -> Self {
        match std::env::var("OUTPUT_MODE")
            .unwrap_or_else(|_| "FILE".to_string())
            .trim()
            .to_uppercase()
            .as_str()
        {
            "ELK" => OutputMode::Elk,
            "BOTH" => OutputMode::Both,
            _ => OutputMode::File,
        }
    }

    pub fn writes_file(self) -> bool {
        matches!(self, OutputMode::File | OutputMode::Both)
    }

    pub fn sends_elk(self) -> bool {
        matches!(self, OutputMode::Elk | OutputMode::Both)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElkTarget {
    Elasticsearch,
    Logstash,
}

#[derive(Debug, Clone)]
pub struct ElkConfig {
    pub url: String,
    pub target: ElkTarget,
    pub index: String,
    pub api_key: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub batch_size: usize,
    pub flush_ms: u64,
    pub workers: usize,
    pub gzip: bool,
}

impl ElkConfig {
    pub fn from_env() -> Self {
        let target = match std::env::var("ELK_TARGET")
            .unwrap_or_else(|_| "ELASTICSEARCH".to_string())
            .trim()
            .to_uppercase()
            .as_str()
        {
            "LOGSTASH" => ElkTarget::Logstash,
            _ => ElkTarget::Elasticsearch,
        };

        let gzip = std::env::var("ELK_GZIP")
            .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no"))
            .unwrap_or(true);

        Self {
            url: std::env::var("ELK_URL")
                .unwrap_or_else(|_| "http://127.0.0.1:9200".to_string())
                .trim_end_matches('/')
                .to_string(),
            target,
            index: std::env::var("ELK_INDEX")
                .unwrap_or_else(|_| "regulatory-transactions".to_string()),
            api_key: std::env::var("ELK_API_KEY").ok().filter(|s| !s.is_empty()),
            username: std::env::var("ELK_USERNAME").ok().filter(|s| !s.is_empty()),
            password: std::env::var("ELK_PASSWORD").ok().filter(|s| !s.is_empty()),
            batch_size: std::env::var("ELK_BATCH_SIZE")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(500),
            flush_ms: std::env::var("ELK_FLUSH_MS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(500),
            workers: std::env::var("ELK_WORKERS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(4)
                .max(1),
            gzip,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnrichmentCondition {
    pub field: String,
    pub operator: String,
    #[serde(default)]
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnrichmentRule {
    pub target_field: String,
    pub rule_type: String,
    pub value_or_source: String,
    #[serde(default)]
    pub condition: Option<EnrichmentCondition>,
}

fn default_execution_order() -> u32 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationEndpoint {
    pub name: String,
    pub url: String,
    pub timeout_ms: u64,
    #[serde(default = "default_execution_order")]
    pub execution_order: u32,
    #[serde(default)]
    pub payload_format: PayloadFormat,
    #[serde(default)]
    pub xml_root_element: Option<String>,
    #[serde(default)]
    pub field_mappings: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuleConfig {
    pub regulation: String,
    pub product_type: String,
    pub xpath_mappings: HashMap<String, String>,
    pub enrichments: Vec<EnrichmentRule>,
    pub validators: Vec<ValidationEndpoint>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RuleSummary {
    pub regulation: String,
    pub product_type: String,
    pub xpath_count: usize,
    pub enrichment_count: usize,
    pub validator_count: usize,
    pub version: u64,
}

#[derive(Debug, Deserialize)]
pub struct TransactionRequest {
    pub regulation: String,
    pub product_type: String,
    pub xml_payload: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageStatus {
    pub name: String,
    pub status: String, // "SUCCESS", "SLOW", "FAILED", "SKIPPED"
    pub duration_ms: u64,
    #[serde(default)]
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationResult {
    pub validator: String,
    #[serde(default = "default_execution_order")]
    pub execution_order: u32,
    pub passed: bool,
    #[serde(default)]
    pub skipped: bool,
    #[serde(default)]
    pub duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub request_format: PayloadFormat,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub request_payload: String,
    pub details: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionResponse {
    pub status: String,
    pub regulation: String,
    pub product_type: String,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub normalized_json: Value,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub enriched_json: Value,
    #[serde(default)]
    pub stage_trace: Vec<StageStatus>,
    pub validation_results: Vec<ValidationResult>,
}

impl TransactionResponse {
    pub fn into_slim(mut self) -> Self {
        self.normalized_json = Value::Null;
        self.enriched_json = Value::Null;
        for v in &mut self.validation_results {
            v.request_payload.clear();
        }
        self
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputRecord {
    pub timestamp_epoch_ms: u128,
    #[serde(flatten)]
    pub response: TransactionResponse,
}

#[derive(Debug, Deserialize)]
pub struct TranslateRequest {
    pub xml_payload: String,
    pub xpath_mappings: HashMap<String, String>,
    #[serde(default)]
    pub field_mappings: HashMap<String, String>,
    #[serde(default)]
    pub xml_root_element: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TranslateResponse {
    pub normalized_json: Value,
    pub mapped_json: Value,
    pub translated_xml: String,
}

#[derive(Debug, Deserialize)]
pub struct SearchQuery {
    pub q: Option<String>,
    pub regulation: Option<String>,
    pub product_type: Option<String>,
    pub status: Option<String>,
    pub limit: Option<usize>,
}
