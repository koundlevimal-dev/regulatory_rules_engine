use crate::models::{
    OutputRecord, RuleConfig, RuleSummary, SearchQuery, TransactionRequest, TransactionResponse,
    TranslateRequest, TranslateResponse,
};
use crate::output_sink::{read_latest_history, search_elk_history, search_file_history};
use crate::pipeline::{
    build_validator_json, enrich_json, json_to_xml, normalize_xml_adhoc, normalize_xml_to_json,
    run_validations, validate_xpaths,
};
use crate::state::{AppState, CachedRule};
use actix_web::{delete, get, post, web, HttpResponse, Responder};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[post("/api/v1/transactions/process")]
pub async fn process_transaction(
    state: web::Data<Arc<AppState>>,
    req: web::Json<TransactionRequest>,
) -> impl Responder {
    let key = AppState::rule_key(&req.regulation, &req.product_type);

    let (rule_version, config) = match state.rules.get(&key) {
        Some(entry) => (entry.version, entry.config.clone()),
        None => {
            return HttpResponse::NotFound().json(json!({
                "error": format!("No configuration found for Regulation '{}' and Product '{}'", req.regulation, req.product_type)
            }));
        }
    };

    let normalized_map = match normalize_xml_to_json(
        &key,
        rule_version,
        &req.xml_payload,
        &config.xpath_mappings,
    ) {
        Ok(map) => map,
        Err(e) => return HttpResponse::BadRequest().json(json!({ "error": e })),
    };

    let normalized_json = Value::Object(normalized_map.clone());
    let enriched_map = enrich_json(normalized_map, &config);
    let enriched_json = Value::Object(enriched_map);

    let validation_results =
        run_validations(&state.http_client, &enriched_json, &config.validators).await;

    let all_passed = validation_results.iter().all(|r| r.passed);

    let response = TransactionResponse {
        status: if all_passed { "APPROVED" } else { "REJECTED" }.to_string(),
        regulation: config.regulation,
        product_type: config.product_type,
        normalized_json,
        enriched_json,
        validation_results,
    };

    let logged_response = if state.slim_output_log {
        response.clone().into_slim()
    } else {
        response.clone()
    };

    let record = OutputRecord {
        timestamp_epoch_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
        response: logged_response,
    };

    if let Err(e) = state.output_tx.try_send(record) {
        eprintln!("Warning: Output sink queue full or closed: {}", e);
    }

    HttpResponse::Ok().json(response)
}

#[get("/api/v1/transactions/history")]
pub async fn get_transaction_history(state: web::Data<Arc<AppState>>) -> impl Responder {
    if !state.output_mode.writes_file() {
        return HttpResponse::Ok().json(json!({
            "mode": "ELK",
            "message": "OUTPUT_MODE is set to ELK; use /history or query Elasticsearch.",
            "records": []
        }));
    }

    let dir = state.output_log_dir.clone();
    match actix_web::rt::task::spawn_blocking(move || read_latest_history(&dir, 100)).await {
        Ok(Ok(records)) => HttpResponse::Ok().json(records),
        Ok(Err(e)) => HttpResponse::InternalServerError().json(json!({ "error": e })),
        Err(e) => HttpResponse::InternalServerError().json(json!({ "error": e.to_string() })),
    }
}

#[get("/api/v1/transactions/search")]
pub async fn search_transactions(
    state: web::Data<Arc<AppState>>,
    query: web::Query<SearchQuery>,
) -> impl Responder {
    let q = query.into_inner();
    if state.output_mode.writes_file() {
        let dir = state.output_log_dir.clone();
        match actix_web::rt::task::spawn_blocking(move || search_file_history(&dir, &q)).await {
            Ok(Ok(records)) => HttpResponse::Ok().json(records),
            Ok(Err(e)) => HttpResponse::InternalServerError().json(json!({ "error": e })),
            Err(e) => HttpResponse::InternalServerError().json(json!({ "error": e.to_string() })),
        }
    } else {
        match search_elk_history(&state.http_client, &state.elk_config, &q).await {
            Ok(records) => HttpResponse::Ok().json(records),
            Err(e) => HttpResponse::InternalServerError().json(json!({ "error": e })),
        }
    }
}

#[post("/api/v1/tools/translate")]
pub async fn translate_xml_tool(req: web::Json<TranslateRequest>) -> impl Responder {
    let normalized_map = match normalize_xml_adhoc(&req.xml_payload, &req.xpath_mappings) {
        Ok(map) => map,
        Err(e) => return HttpResponse::BadRequest().json(json!({ "error": e })),
    };

    let normalized_json = Value::Object(normalized_map);
    let mapped_json = build_validator_json(&normalized_json, &req.field_mappings);
    let root_tag = req
        .xml_root_element
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("TranslatedPayload");
    let translated_xml = json_to_xml(&mapped_json, root_tag);

    HttpResponse::Ok().json(TranslateResponse {
        normalized_json,
        mapped_json,
        translated_xml,
    })
}

#[get("/api/v1/config/rules")]
pub async fn list_rule_configs(state: web::Data<Arc<AppState>>) -> impl Responder {
    let mut summaries: Vec<RuleSummary> = state
        .rules
        .iter()
        .map(|entry| {
            let r = &entry.value().config;
            RuleSummary {
                regulation: r.regulation.clone(),
                product_type: r.product_type.clone(),
                xpath_count: r.xpath_mappings.len(),
                enrichment_count: r.enrichments.len(),
                validator_count: r.validators.len(),
                version: entry.value().version,
            }
        })
        .collect();

    summaries.sort_by(|a, b| {
        a.regulation
            .cmp(&b.regulation)
            .then_with(|| a.product_type.cmp(&b.product_type))
    });
    HttpResponse::Ok().json(summaries)
}

#[get("/api/v1/config/rules/{regulation}/{product_type}")]
pub async fn get_rule_config(
    state: web::Data<Arc<AppState>>,
    path: web::Path<(String, String)>,
) -> impl Responder {
    let (regulation, product_type) = path.into_inner();
    let key = AppState::rule_key(&regulation, &product_type);
    match state.rules.get(&key) {
        Some(entry) => HttpResponse::Ok().json(&entry.config),
        None => HttpResponse::NotFound().json(json!({ "error": "Rule not found" })),
    }
}

#[post("/api/v1/config/rules")]
pub async fn upsert_rule_config(
    state: web::Data<Arc<AppState>>,
    cfg: web::Json<RuleConfig>,
) -> impl Responder {
    let mut rule = cfg.into_inner();
    rule.regulation = rule.regulation.trim().to_uppercase();
    rule.product_type = rule.product_type.trim().to_uppercase();

    if let Err(e) = validate_xpaths(&rule.xpath_mappings) {
        return HttpResponse::BadRequest().json(json!({ "error": e }));
    }

    if let Err(e) = state.save_rule_to_file(&rule) {
        return HttpResponse::InternalServerError().json(json!({ "error": e }));
    }

    let key = AppState::rule_key(&rule.regulation, &rule.product_type);
    let version = state.next_version();
    state.rules.insert(key.clone(), CachedRule { version, config: rule });

    HttpResponse::Ok().json(json!({
        "message": "Rule validated, saved, and persisted",
        "key": key,
        "version": version
    }))
}

#[post("/api/v1/config/reload")]
pub async fn reload_rule_configs(state: web::Data<Arc<AppState>>) -> impl Responder {
    match state.load_all_rules_from_dir() {
        Ok(count) => HttpResponse::Ok().json(json!({
            "message": "Rules reloaded from directory",
            "count": count
        })),
        Err(e) => HttpResponse::InternalServerError().json(json!({ "error": e })),
    }
}

#[delete("/api/v1/config/rules/{regulation}/{product_type}")]
pub async fn delete_rule_config(
    state: web::Data<Arc<AppState>>,
    path: web::Path<(String, String)>,
) -> impl Responder {
    let (regulation, product_type) = path.into_inner();
    let key = AppState::rule_key(&regulation, &product_type);
    if state.rules.remove(&key).is_some() {
        if let Err(e) = state.delete_rule_file(&regulation, &product_type) {
            return HttpResponse::InternalServerError().json(json!({
                "error": format!("Rule removed from memory, but failed to delete file: {}", e)
            }));
        }
        HttpResponse::Ok().json(json!({ "message": "Rule deleted", "key": key }))
    } else {
        HttpResponse::NotFound().json(json!({ "error": "Rule not found" }))
    }
}

#[get("/")]
pub async fn index_ui() -> impl Responder {
    HttpResponse::Ok()
        .content_type("text/html; charset=utf-8")
        .body(include_str!("../static/index.html"))
}

#[get("/tester")]
pub async fn tester_ui() -> impl Responder {
    HttpResponse::Ok()
        .content_type("text/html; charset=utf-8")
        .body(include_str!("../static/tester.html"))
}

#[get("/translator")]
pub async fn translator_ui() -> impl Responder {
    HttpResponse::Ok()
        .content_type("text/html; charset=utf-8")
        .body(include_str!("../static/translator.html"))
}

#[get("/history")]
pub async fn history_ui() -> impl Responder {
    HttpResponse::Ok()
        .content_type("text/html; charset=utf-8")
        .body(include_str!("../static/history.html"))
}
