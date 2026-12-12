use crate::models::{
    EnrichmentCondition, PayloadFormat, RuleConfig, ValidationEndpoint, ValidationResult,
};
use futures::future::join_all;
use reqwest::Client;
use serde_json::{json, Map, Value};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use sxd_document::parser;
use sxd_xpath::{Context, Factory, Value as XPathValue, XPath};

thread_local! {
    static XPATH_CACHE: RefCell<HashMap<String, (u64, Vec<(String, XPath)>)>> =
        RefCell::new(HashMap::new());
}

pub fn validate_xpaths(xpath_mappings: &HashMap<String, String>) -> Result<(), String> {
    let factory = Factory::new();
    for (json_key, expr) in xpath_mappings {
        factory
            .build(expr)
            .map_err(|e| format!("Invalid XPath for '{}': '{}' ({:?})", json_key, expr, e))?
            .ok_or_else(|| format!("Empty XPath for '{}'", json_key))?;
    }
    Ok(())
}

pub fn normalize_xml_adhoc(
    xml: &str,
    xpath_mappings: &HashMap<String, String>,
) -> Result<Map<String, Value>, String> {
    let package = parser::parse(xml).map_err(|e| format!("XML Parse Error: {:?}", e))?;
    let document = package.as_document();

    let mut context = Context::new();
    context.set_namespace("fpml", "http://fpml.org");

    let factory = Factory::new();
    let mut normalized = Map::with_capacity(xpath_mappings.len());

    for (json_key, expr) in xpath_mappings {
        let xpath = factory
            .build(expr)
            .map_err(|e| format!("Invalid XPath '{}': {:?}", expr, e))?
            .ok_or_else(|| format!("Empty XPath '{}'", expr))?;
        let val = xpath
            .evaluate(&context, document.root())
            .map_err(|e| format!("XPath evaluation failed for '{}': {:?}", json_key, e))?;
        normalized.insert(json_key.clone(), xpath_value_to_json(val));
    }

    Ok(normalized)
}

fn xpath_value_to_json(val: XPathValue<'_>) -> Value {
    match val {
        XPathValue::String(s) => Value::String(s),
        XPathValue::Number(n) => json!(n),
        XPathValue::Boolean(b) => Value::Bool(b),
        XPathValue::Nodeset(nodes) => {
            let text = nodes
                .document_order_first()
                .map(|n| n.string_value())
                .unwrap_or_default();
            Value::String(text)
        }
    }
}

pub fn normalize_xml_to_json(
    rule_key: &str,
    rule_version: u64,
    xml: &str,
    xpath_mappings: &HashMap<String, String>,
) -> Result<Map<String, Value>, String> {
    let package = parser::parse(xml).map_err(|e| format!("XML Parse Error: {:?}", e))?;
    let document = package.as_document();

    let mut context = Context::new();
    context.set_namespace("fpml", "http://fpml.org");

    XPATH_CACHE.with(|cache_cell| {
        let mut cache = cache_cell.borrow_mut();

        let needs_compile = match cache.get(rule_key) {
            Some((cached_ver, _)) => *cached_ver != rule_version,
            None => true,
        };

        if needs_compile {
            let factory = Factory::new();
            let mut compiled = Vec::with_capacity(xpath_mappings.len());
            for (json_key, expr) in xpath_mappings {
                let xpath = factory
                    .build(expr)
                    .map_err(|e| format!("Invalid XPath '{}': {:?}", expr, e))?
                    .ok_or_else(|| format!("Empty XPath '{}'", expr))?;
                compiled.push((json_key.clone(), xpath));
            }
            cache.insert(rule_key.to_string(), (rule_version, compiled));
        }

        let (_, compiled_xpaths) = cache.get(rule_key).expect("just populated");
        let mut normalized = Map::with_capacity(compiled_xpaths.len());

        for (json_key, xpath) in compiled_xpaths {
            let val = xpath
                .evaluate(&context, document.root())
                .map_err(|e| format!("XPath evaluation failed for '{}': {:?}", json_key, e))?;
            normalized.insert(json_key.clone(), xpath_value_to_json(val));
        }

        Ok(normalized)
    })
}

fn value_as_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn value_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn evaluate_condition(data: &Map<String, Value>, cond: &EnrichmentCondition) -> bool {
    let field_name = cond.field.trim();
    if field_name.is_empty() {
        return true;
    }

    let val_opt = data.get(field_name);
    let op = cond.operator.trim().to_uppercase();

    match op.as_str() {
        "EXISTS" => val_opt.is_some_and(|v| !v.is_null() && !value_as_string(v).is_empty()),
        "EQUALS" => val_opt.is_some_and(|v| value_as_string(v) == cond.value),
        "NOT_EQUALS" => val_opt.map_or(true, |v| value_as_string(v) != cond.value),
        "CONTAINS" => val_opt.is_some_and(|v| value_as_string(v).contains(&cond.value)),
        "GT" => val_opt
            .and_then(value_as_f64)
            .zip(cond.value.trim().parse::<f64>().ok())
            .is_some_and(|(a, b)| a > b),
        "GTE" => val_opt
            .and_then(value_as_f64)
            .zip(cond.value.trim().parse::<f64>().ok())
            .is_some_and(|(a, b)| a >= b),
        "LT" => val_opt
            .and_then(value_as_f64)
            .zip(cond.value.trim().parse::<f64>().ok())
            .is_some_and(|(a, b)| a < b),
        "LTE" => val_opt
            .and_then(value_as_f64)
            .zip(cond.value.trim().parse::<f64>().ok())
            .is_some_and(|(a, b)| a <= b),
        _ => true,
    }
}

/// Step B: Enrich JSON based on Regulation & Product Type rules (supports optional conditions)
pub fn enrich_json(mut data: Map<String, Value>, config: &RuleConfig) -> Map<String, Value> {
    data.insert("_regulation".to_string(), json!(config.regulation));
    data.insert("_product_type".to_string(), json!(config.product_type));

    for rule in &config.enrichments {
        if let Some(ref cond) = rule.condition {
            if !evaluate_condition(&data, cond) {
                continue;
            }
        }

        match rule.rule_type.as_str() {
            "STATIC" => {
                data.insert(rule.target_field.clone(), json!(rule.value_or_source));
            }
            "COPY_FIELD" => {
                if let Some(existing) = data.get(&rule.value_or_source).cloned() {
                    data.insert(rule.target_field.clone(), existing);
                }
            }
            "UPPERCASE" => {
                if let Some(Value::String(s)) = data.get(&rule.value_or_source) {
                    data.insert(rule.target_field.clone(), json!(s.to_uppercase()));
                }
            }
            "LOWERCASE" => {
                if let Some(Value::String(s)) = data.get(&rule.value_or_source) {
                    data.insert(rule.target_field.clone(), json!(s.to_lowercase()));
                }
            }
            _ => {}
        }
    }

    data
}

/// Step C: Staged Concurrent / Ordered Validator Execution
/// Validators with the same `execution_order` run in parallel; lower `execution_order` runs first.
/// Subsequent stages can reference previous validator responses via `_prev.<field>` or `_responses.<ValidatorName>.<field>`.
pub async fn run_validations(
    client: &Client,
    enriched_json: &Value,
    validators: &[ValidationEndpoint],
) -> Vec<ValidationResult> {
    let mut stages: BTreeMap<u32, Vec<&ValidationEndpoint>> = BTreeMap::new();
    for v in validators {
        stages.entry(v.execution_order).or_default().push(v);
    }

    let mut context_map: Map<String, Value> = match enriched_json {
        Value::Object(m) => m.clone(),
        _ => Map::new(),
    };
    let mut responses_map = Map::new();
    let mut prev_response = Value::Null;

    let mut all_results = Vec::with_capacity(validators.len());
    let mut halted_reason: Option<String> = None;

    for (stage_order, stage_validators) in stages {
        if let Some(ref reason) = halted_reason {
            for v in stage_validators {
                all_results.push(ValidationResult {
                    validator: v.name.clone(),
                    execution_order: stage_order,
                    passed: false,
                    skipped: true,
                    duration_ms: 0,
                    http_status: None,
                    error: Some(reason.clone()),
                    request_format: v.payload_format.clone(),
                    request_payload: String::new(),
                    details: json!({ "skipped": true, "reason": reason }),
                });
            }
            continue;
        }

        if !responses_map.is_empty() {
            context_map.insert("_responses".to_string(), Value::Object(responses_map.clone()));
        }
        if !prev_response.is_null() {
            context_map.insert("_prev".to_string(), prev_response.clone());
        }
        let stage_context = Value::Object(context_map.clone());

        let futures = stage_validators.into_iter().map(|v| {
            let client = client.clone();
            let validator = v.clone();
            let mapped_json = build_validator_json(&stage_context, &validator.field_mappings);

            async move {
                let started = std::time::Instant::now();
                let root_tag = validator
                    .xml_root_element
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("ValidationRequest");

                let (request_payload, content_type) = match validator.payload_format {
                    PayloadFormat::Json => (
                        serde_json::to_string_pretty(&mapped_json)
                            .unwrap_or_else(|_| "{}".to_string()),
                        "application/json",
                    ),
                    PayloadFormat::Xml => (json_to_xml(&mapped_json, root_tag), "application/xml"),
                };

                if validator.url.starts_with("mock://") {
                    return ValidationResult {
                        validator: validator.name,
                        execution_order: stage_order,
                        passed: true,
                        skipped: false,
                        duration_ms: started.elapsed().as_millis() as u64,
                        http_status: Some(200),
                        error: None,
                        request_format: validator.payload_format,
                        request_payload,
                        details: json!({
                            "decision": "ELIGIBLE",
                            "engine": "Simulated Droit Rule Engine",
                            "rule_triggered": "AUTO_PASS_MOCK"
                        }),
                    };
                }

                let req = client
                    .post(&validator.url)
                    .timeout(std::time::Duration::from_millis(validator.timeout_ms))
                    .header("Content-Type", content_type)
                    .body(request_payload.clone())
                    .send()
                    .await;

                let duration_ms = started.elapsed().as_millis() as u64;
                match req {
                    Ok(resp) => {
                        let status = resp.status();
                        let status_code = status.as_u16();
                        let status_ok = status.is_success();
                        let raw_text = resp.text().await.unwrap_or_default();
                        let error_msg = if status_ok {
                            None
                        } else {
                            let snippet: String = raw_text.chars().take(400).collect();
                            Some(if snippet.trim().is_empty() {
                                format!("HTTP {} {}", status_code, status.canonical_reason().unwrap_or("Error"))
                            } else {
                                format!("HTTP {}: {}", status_code, snippet)
                            })
                        };
                        let details = serde_json::from_str::<Value>(&raw_text)
                            .unwrap_or_else(|_| Value::String(raw_text));
                        ValidationResult {
                            validator: validator.name,
                            execution_order: stage_order,
                            passed: status_ok,
                            skipped: false,
                            duration_ms,
                            http_status: Some(status_code),
                            error: error_msg,
                            request_format: validator.payload_format,
                            request_payload,
                            details,
                        }
                    }
                    Err(err) => {
                        let err_str = if err.is_timeout() {
                            format!("Timeout after {} ms: {}", validator.timeout_ms, err)
                        } else if err.is_connect() {
                            format!("Connection failed to {}: {}", validator.url, err)
                        } else {
                            format!("Request error: {}", err)
                        };
                        ValidationResult {
                            validator: validator.name,
                            execution_order: stage_order,
                            passed: false,
                            skipped: false,
                            duration_ms,
                            http_status: None,
                            error: Some(err_str.clone()),
                            request_format: validator.payload_format,
                            request_payload,
                            details: json!({ "error": err_str }),
                        }
                    }
                }
            }
        });

        let stage_results = join_all(futures).await;
        let mut stage_merged = Map::new();
        let non_skipped_count = stage_results.iter().filter(|r| !r.skipped).count();
        for r in &stage_results {
            if !r.skipped {
                responses_map.insert(r.validator.clone(), r.details.clone());
                if let Value::Object(obj) = &r.details {
                    for (k, val) in obj {
                        stage_merged.insert(k.clone(), val.clone());
                    }
                } else if non_skipped_count == 1 {
                    prev_response = r.details.clone();
                }
            }
        }
        if !stage_merged.is_empty() {
            prev_response = Value::Object(stage_merged);
        }

        if let Some(failed) = stage_results.iter().find(|r| !r.passed) {
            halted_reason = Some(format!(
                "Halted because '{}' in Order {} failed",
                failed.validator, stage_order
            ));
        }
        all_results.extend(stage_results);
    }

    all_results
}

fn get_json_by_path<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    let mut current = root;
    for part in path.split('.') {
        match current {
            Value::Object(map) => current = map.get(part)?,
            _ => return None,
        }
    }
    Some(current)
}

fn set_json_by_path(root: &mut Map<String, Value>, path: &str, value: Value) {
    let parts: Vec<&str> = path.split('.').collect();
    if parts.is_empty() {
        return;
    }

    let mut current = root;
    for part in &parts[..parts.len() - 1] {
        let entry = current
            .entry((*part).to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !entry.is_object() {
            *entry = Value::Object(Map::new());
        }
        current = entry.as_object_mut().expect("verified object");
    }

    current.insert(parts[parts.len() - 1].to_string(), value);
}

pub fn build_validator_json(
    source_json: &Value,
    field_mappings: &HashMap<String, String>,
) -> Value {
    if field_mappings.is_empty() {
        return source_json.clone();
    }

    let mut mapped = Map::new();
    for (target_path, source_path) in field_mappings {
        if let Some(val) = get_json_by_path(source_json, source_path) {
            set_json_by_path(&mut mapped, target_path, val.clone());
        }
    }
    Value::Object(mapped)
}

fn escape_xml(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn sanitize_xml_tag(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for (idx, ch) in name.chars().enumerate() {
        let valid = ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' || (idx > 0 && ch == '.');
        if idx == 0 && !(ch.is_ascii_alphabetic() || ch == '_') {
            out.push('_');
            if ch.is_ascii_alphanumeric() {
                out.push(ch);
            }
        } else if valid {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        "field".to_string()
    } else {
        out
    }
}

fn write_json_value_as_xml(tag: &str, val: &Value, buf: &mut String, indent: usize) {
    let pad = "  ".repeat(indent);
    let safe_tag = sanitize_xml_tag(tag);

    match val {
        Value::Null => buf.push_str(&format!("{}<{}/>\n", pad, safe_tag)),
        Value::Bool(b) => buf.push_str(&format!("{}<{}>{}</{}>\n", pad, safe_tag, b, safe_tag)),
        Value::Number(n) => buf.push_str(&format!("{}<{}>{}</{}>\n", pad, safe_tag, n, safe_tag)),
        Value::String(s) => buf.push_str(&format!(
            "{}<{}>{}</{}>\n",
            pad,
            safe_tag,
            escape_xml(s),
            safe_tag
        )),
        Value::Array(items) => {
            for item in items {
                write_json_value_as_xml(&safe_tag, item, buf, indent);
            }
        }
        Value::Object(map) => {
            buf.push_str(&format!("{}<{}>\n", pad, safe_tag));
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            for k in keys {
                if let Some(v) = map.get(k) {
                    write_json_value_as_xml(k, v, buf, indent + 1);
                }
            }
            buf.push_str(&format!("{}</{}>\n", pad, safe_tag));
        }
    }
}

pub fn json_to_xml(value: &Value, root_element: &str) -> String {
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    write_json_value_as_xml(root_element, value, &mut xml, 0);
    xml
}
