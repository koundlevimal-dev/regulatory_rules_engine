use crate::models::{
    ElkConfig, EnrichmentRule, OutputMode, OutputRecord, PayloadFormat, RuleConfig,
    ValidationEndpoint,
};
use dashmap::DashMap;
use reqwest::Client;
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc;

pub struct CachedRule {
    pub version: u64,
    pub config: RuleConfig,
}

pub struct AppState {
    pub rules: DashMap<String, CachedRule>,
    pub version_seq: AtomicU64,
    pub http_client: Client,
    pub rules_dir: PathBuf,
    pub output_log_dir: PathBuf,
    pub output_mode: OutputMode,
    pub elk_config: ElkConfig,
    pub slim_output_log: bool,
    pub slow_stage_ms: u64,
    pub slow_validator_ms: u64,
    pub output_tx: mpsc::Sender<OutputRecord>,
}

impl AppState {
    pub fn rule_key(regulation: &str, product_type: &str) -> String {
        format!(
            "{}:{}",
            regulation.trim().to_uppercase(),
            product_type.trim().to_uppercase()
        )
    }

    fn rule_file_path(&self, regulation: &str, product_type: &str) -> PathBuf {
        let safe_reg = regulation.trim().to_uppercase().replace(['/', '\\', ':'], "_");
        let safe_prod = product_type.trim().to_uppercase().replace(['/', '\\', ':'], "_");
        self.rules_dir.join(format!("{}_{}.json", safe_reg, safe_prod))
    }

    pub fn next_version(&self) -> u64 {
        self.version_seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn save_rule_to_file(&self, config: &RuleConfig) -> Result<(), String> {
        fs::create_dir_all(&self.rules_dir)
            .map_err(|e| format!("Failed to create rules directory: {}", e))?;

        let target_path = self.rule_file_path(&config.regulation, &config.product_type);
        let tmp_path = target_path.with_extension("json.tmp");

        let serialized = serde_json::to_string_pretty(config)
            .map_err(|e| format!("Failed to serialize rule: {}", e))?;

        fs::write(&tmp_path, serialized)
            .map_err(|e| format!("Failed to write temp rule file: {}", e))?;
        fs::rename(&tmp_path, &target_path)
            .map_err(|e| format!("Failed to replace rule file: {}", e))?;

        Ok(())
    }

    pub fn delete_rule_file(&self, regulation: &str, product_type: &str) -> Result<(), String> {
        let target_path = self.rule_file_path(regulation, product_type);
        if target_path.exists() {
            fs::remove_file(&target_path)
                .map_err(|e| format!("Failed to delete rule file: {}", e))?;
        }
        Ok(())
    }

    pub fn load_all_rules_from_dir(&self) -> Result<usize, String> {
        if !self.rules_dir.exists() {
            return Ok(0);
        }

        let entries = fs::read_dir(&self.rules_dir)
            .map_err(|e| format!("Failed to read rules directory: {}", e))?;

        let mut loaded = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let content = fs::read_to_string(&path)
                .map_err(|e| format!("Failed to read {:?}: {}", path, e))?;
            let mut cfg: RuleConfig = serde_json::from_str(&content)
                .map_err(|e| format!("Failed to parse {:?}: {}", path, e))?;
            cfg.regulation = cfg.regulation.trim().to_uppercase();
            cfg.product_type = cfg.product_type.trim().to_uppercase();
            loaded.push(cfg);
        }

        self.rules.clear();
        let count = loaded.len();
        for cfg in loaded {
            let key = Self::rule_key(&cfg.regulation, &cfg.product_type);
            let version = self.next_version();
            self.rules.insert(key, CachedRule { version, config: cfg });
        }

        Ok(count)
    }
}

pub fn seed_default_rules(state: &AppState) -> Result<(), String> {
    let mut default_xpaths = HashMap::new();
    default_xpaths.insert(
        "trade_id".to_string(),
        "string(//trade/tradeHeader/partyTradeIdentifier/tradeId)".to_string(),
    );
    default_xpaths.insert(
        "notional".to_string(),
        "string(//swap/swapStream/calculationPeriodAmount/calculation/notionalSchedule/notionalStepSchedule/initialValue)".to_string(),
    );
    default_xpaths.insert(
        "currency".to_string(),
        "string(//swap/swapStream/calculationPeriodAmount/calculation/notionalSchedule/notionalStepSchedule/currency)".to_string(),
    );

    let irs_rule = RuleConfig {
        regulation: "EMIR".to_string(),
        product_type: "IRS".to_string(),
        xpath_mappings: default_xpaths,
        enrichments: vec![
            EnrichmentRule {
                target_field: "jurisdiction".to_string(),
                rule_type: "STATIC".to_string(),
                value_or_source: "EU_ESMA".to_string(),
                condition: None,
            },
            EnrichmentRule {
                target_field: "asset_class".to_string(),
                rule_type: "STATIC".to_string(),
                value_or_source: "InterestRate".to_string(),
                condition: None,
            },
        ],
        validators: vec![ValidationEndpoint {
            name: "Droit_ADEPT_Decision".to_string(),
            url: "mock://droit-engine/api/v1/evaluate".to_string(),
            timeout_ms: 500,
            execution_order: 1,
            payload_format: PayloadFormat::Json,
            xml_root_element: None,
            field_mappings: HashMap::new(),
        }],
    };

    let mut frrfxs_xpaths = HashMap::new();
    frrfxs_xpaths.insert("message_id".to_string(), "string(//fpml:header/fpml:messageId)".to_string());
    frrfxs_xpaths.insert("uti".to_string(), "string(//fpml:partyTradeIdentifier/fpml:tradeId)".to_string());
    frrfxs_xpaths.insert("trade_date".to_string(), "string(//fpml:tradeHeader/fpml:tradeDate)".to_string());
    frrfxs_xpaths.insert("asset_class".to_string(), "string(//fpml:genericProduct/fpml:primaryAssetClass)".to_string());
    frrfxs_xpaths.insert("product_code".to_string(), "string(//fpml:genericProduct/fpml:productType)".to_string());
    frrfxs_xpaths.insert("underlying_isin".to_string(), "string(//fpml:underlyer/fpml:bond/fpml:instrumentId)".to_string());
    frrfxs_xpaths.insert("notional_amount".to_string(), "number(//fpml:genericProduct/fpml:notional/fpml:amount)".to_string());
    frrfxs_xpaths.insert("notional_currency".to_string(), "string(//fpml:genericProduct/fpml:notional/fpml:currency)".to_string());
    frrfxs_xpaths.insert("reporting_party_lei".to_string(), "string(//fpml:party[@id='party1']/fpml:partyId)".to_string());
    frrfxs_xpaths.insert("counterparty_lei".to_string(), "string(//fpml:party[@id='party2']/fpml:partyId)".to_string());

    let mut esma_lei_mappings = HashMap::new();
    esma_lei_mappings.insert("trade.uti".to_string(), "uti".to_string());
    esma_lei_mappings.insert("parties.reportingLei".to_string(), "reporting_party_lei".to_string());
    esma_lei_mappings.insert("parties.counterpartyLei".to_string(), "counterparty_lei".to_string());

    let frrfxs_rule = RuleConfig {
        regulation: "EMIR".to_string(),
        product_type: "FRRFXS".to_string(),
        xpath_mappings: frrfxs_xpaths,
        enrichments: vec![
            EnrichmentRule {
                target_field: "jurisdiction".to_string(),
                rule_type: "STATIC".to_string(),
                value_or_source: "EU_ESMA_EMIR_REFIT".to_string(),
                condition: None,
            },
            EnrichmentRule {
                target_field: "product_family".to_string(),
                rule_type: "STATIC".to_string(),
                value_or_source: "BondForward".to_string(),
                condition: None,
            },
            EnrichmentRule {
                target_field: "uti_copy".to_string(),
                rule_type: "COPY_FIELD".to_string(),
                value_or_source: "uti".to_string(),
                condition: None,
            },
        ],
        validators: vec![
            ValidationEndpoint {
                name: "Droit_ADEPT_EMIR_Eligibility".to_string(),
                url: "mock://droit-engine/api/v1/emir/evaluate".to_string(),
                timeout_ms: 500,
                execution_order: 1,
                payload_format: PayloadFormat::Json,
                xml_root_element: None,
                field_mappings: HashMap::new(),
            },
            ValidationEndpoint {
                name: "ESMA_UTI_LEI_Validator".to_string(),
                url: "mock://compliance-engine/api/v1/validate-lei".to_string(),
                timeout_ms: 300,
                execution_order: 2,
                payload_format: PayloadFormat::Xml,
                xml_root_element: Some("LeiValidationRequest".to_string()),
                field_mappings: esma_lei_mappings,
            },
        ],
    };

    for rule in [irs_rule, frrfxs_rule] {
        state.save_rule_to_file(&rule)?;
        let key = AppState::rule_key(&rule.regulation, &rule.product_type);
        let version = state.next_version();
        state.rules.insert(key, CachedRule { version, config: rule });
    }
    Ok(())
}
