use crate::models::{ElkConfig, ElkTarget, OutputMode, OutputRecord, SearchQuery};
use flate2::write::GzEncoder;
use flate2::Compression;
use reqwest::Client;
use serde_json::{json, Value};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, Semaphore};

fn current_utc_date() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let z = secs / 86_400 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    format!("{:04}-{:02}-{:02}", year, m, d)
}

struct RotatingFileWriter {
    dir: PathBuf,
    max_bytes: u64,
    active_date: String,
    part: u32,
    current_bytes: u64,
    writer: Option<BufWriter<File>>,
}

impl RotatingFileWriter {
    fn new(dir: PathBuf, max_bytes: u64) -> Self {
        Self {
            dir,
            max_bytes,
            active_date: String::new(),
            part: 1,
            current_bytes: 0,
            writer: None,
        }
    }

    fn ensure_file(&mut self) -> Result<(), String> {
        let today = current_utc_date();
        let date_changed = self.active_date != today;
        let size_exceeded = self.current_bytes >= self.max_bytes;

        if self.writer.is_none() || date_changed || size_exceeded {
            fs::create_dir_all(&self.dir)
                .map_err(|e| format!("Failed to create output dir: {}", e))?;

            if date_changed {
                self.active_date = today.clone();
                self.part = 1;
            } else if size_exceeded {
                self.part += 1;
            }

            loop {
                let candidate = self
                    .dir
                    .join(format!("transactions_{}_part{}.jsonl", self.active_date, self.part));
                let existing_len = fs::metadata(&candidate).map(|m| m.len()).unwrap_or(0);
                if existing_len < self.max_bytes {
                    let file = OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&candidate)
                        .map_err(|e| format!("Failed to open {:?}: {}", candidate, e))?;
                    self.current_bytes = existing_len;
                    self.writer = Some(BufWriter::new(file));
                    break;
                }
                self.part += 1;
            }
        }
        Ok(())
    }

    fn write_batch(&mut self, batch: &[OutputRecord]) {
        if batch.is_empty() {
            return;
        }
        for rec in batch {
            if let Err(e) = self.ensure_file() {
                eprintln!("Output file rotation error: {}", e);
                return;
            }
            if let Ok(line) = serde_json::to_string(rec) {
                if let Some(ref mut w) = self.writer {
                    if writeln!(w, "{}", line).is_ok() {
                        self.current_bytes += (line.len() + 1) as u64;
                    }
                }
            }
        }
        if let Some(ref mut w) = self.writer {
            let _ = w.flush();
        }
    }
}

fn gzip_compress(raw: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    let mut encoder = GzEncoder::new(Vec::with_capacity(raw.len() / 3), Compression::fast());
    encoder.write_all(raw)?;
    encoder.finish()
}

async fn send_batch_to_elk(client: &Client, cfg: &ElkConfig, batch: &[OutputRecord]) {
    if batch.is_empty() {
        return;
    }

    let (url, raw_body, content_type) = match cfg.target {
        ElkTarget::Elasticsearch => {
            let mut ndjson = String::with_capacity(batch.len() * 512);
            let action = json!({ "index": { "_index": cfg.index } }).to_string();
            for rec in batch {
                if let Ok(doc) = serde_json::to_string(rec) {
                    ndjson.push_str(&action);
                    ndjson.push('\n');
                    ndjson.push_str(&doc);
                    ndjson.push('\n');
                }
            }
            (
                format!("{}/{}/_bulk", cfg.url, cfg.index),
                ndjson.into_bytes(),
                "application/x-ndjson",
            )
        }
        ElkTarget::Logstash => {
            let body = serde_json::to_vec(batch).unwrap_or_else(|_| b"[]".to_vec());
            (cfg.url.clone(), body, "application/json")
        }
    };

    let mut req = client
        .post(&url)
        .timeout(Duration::from_secs(10))
        .header("Content-Type", content_type);

    if cfg.gzip {
        match gzip_compress(&raw_body) {
            Ok(compressed) => {
                req = req.header("Content-Encoding", "gzip").body(compressed);
            }
            Err(_) => {
                req = req.body(raw_body);
            }
        }
    } else {
        req = req.body(raw_body);
    }

    if let Some(ref key) = cfg.api_key {
        req = req.header("Authorization", format!("ApiKey {}", key));
    } else if let Some(ref user) = cfg.username {
        req = req.basic_auth(user, cfg.password.as_deref());
    }

    match req.send().await {
        Ok(resp) if resp.status().is_success() => {}
        Ok(resp) => {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            eprintln!("ELK shipping error ({}): {}", status, text);
        }
        Err(err) => {
            eprintln!("ELK connection error: {}", err);
        }
    }
}

/// High-throughput background output worker with parallel gzip-compressed ELK tasks
pub async fn run_output_worker(
    mut rx: mpsc::Receiver<OutputRecord>,
    mode: OutputMode,
    output_dir: PathBuf,
    max_file_bytes: u64,
    elk_cfg: ElkConfig,
    http_client: Client,
) {
    let mut file_writer = if mode.writes_file() {
        Some(RotatingFileWriter::new(output_dir, max_file_bytes))
    } else {
        None
    };

    let batch_limit = elk_cfg.batch_size.max(1);
    let flush_interval = Duration::from_millis(elk_cfg.flush_ms.max(50));
    let elk_sem = Arc::new(Semaphore::new(elk_cfg.workers));
    let mut buffer: Vec<OutputRecord> = Vec::with_capacity(batch_limit);

    loop {
        let mut timed_out = false;
        match tokio::time::timeout(flush_interval, rx.recv()).await {
            Ok(Some(rec)) => {
                buffer.push(rec);
                while buffer.len() < batch_limit {
                    match rx.try_recv() {
                        Ok(next_rec) => buffer.push(next_rec),
                        Err(_) => break,
                    }
                }
            }
            Ok(None) => {
                if !buffer.is_empty() {
                    if let Some(ref mut fw) = file_writer {
                        fw.write_batch(&buffer);
                    }
                    if mode.sends_elk() {
                        send_batch_to_elk(&http_client, &elk_cfg, &buffer).await;
                    }
                }
                break;
            }
            Err(_) => {
                timed_out = true;
            }
        }

        if !buffer.is_empty() && (buffer.len() >= batch_limit || timed_out) {
            let batch = std::mem::replace(&mut buffer, Vec::with_capacity(batch_limit));
            if let Some(ref mut fw) = file_writer {
                fw.write_batch(&batch);
            }
            if mode.sends_elk() {
                if let Ok(permit) = elk_sem.clone().acquire_owned().await {
                    let client = http_client.clone();
                    let cfg = elk_cfg.clone();
                    actix_web::rt::spawn(async move {
                        let _permit = permit;
                        send_batch_to_elk(&client, &cfg, &batch).await;
                    });
                }
            }
        }
    }
}

pub fn read_latest_history(log_dir: &Path, limit: usize) -> Result<Vec<OutputRecord>, String> {
    if !log_dir.exists() {
        return Ok(Vec::new());
    }

    let mut newest_file: Option<(SystemTime, PathBuf)> = None;
    for entry in fs::read_dir(log_dir).map_err(|e| format!("Failed to read output dir: {}", e))? {
        if let Ok(entry) = entry {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) == Some("jsonl") {
                if let Ok(meta) = entry.metadata() {
                    let modified = meta.modified().unwrap_or(UNIX_EPOCH);
                    if newest_file.as_ref().map_or(true, |(t, _)| modified > *t) {
                        newest_file = Some((modified, path));
                    }
                }
            }
        }
    }

    let Some((_, path)) = newest_file else {
        return Ok(Vec::new());
    };

    let mut file = File::open(&path).map_err(|e| format!("Failed to open {:?}: {}", path, e))?;
    let len = file.metadata().map(|m| m.len()).unwrap_or(0);
    let tail_bytes: u64 = 2 * 1024 * 1024;
    if len > tail_bytes {
        file.seek(SeekFrom::End(-(tail_bytes as i64)))
            .map_err(|e| format!("Seek failed: {}", e))?;
    }

    let mut buf = String::new();
    file.read_to_string(&mut buf)
        .map_err(|e| format!("Read failed: {}", e))?;

    let mut records: Vec<OutputRecord> = buf
        .lines()
        .filter_map(|line| serde_json::from_str::<OutputRecord>(line).ok())
        .collect();

    if records.len() > limit {
        records = records.split_off(records.len() - limit);
    }
    records.reverse();
    Ok(records)
}

pub fn search_file_history(log_dir: &Path, query: &SearchQuery) -> Result<Vec<OutputRecord>, String> {
    if !log_dir.exists() {
        return Ok(Vec::new());
    }

    let mut files: Vec<(SystemTime, PathBuf)> = Vec::new();
    for entry in fs::read_dir(log_dir).map_err(|e| format!("Failed to read output dir: {}", e))? {
        if let Ok(entry) = entry {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) == Some("jsonl") {
                let modified = entry
                    .metadata()
                    .and_then(|m| m.modified())
                    .unwrap_or(UNIX_EPOCH);
                files.push((modified, path));
            }
        }
    }

    files.sort_by(|a, b| b.0.cmp(&a.0));

    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let q_lower = query
        .q
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_lowercase);
    let reg_filter = query
        .regulation
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_uppercase);
    let prod_filter = query
        .product_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_uppercase);
    let status_filter = query
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("ALL"))
        .map(str::to_uppercase);

    let mut matches: Vec<OutputRecord> = Vec::new();

    for (_, path) in files {
        if matches.len() >= limit {
            break;
        }
        let file = match File::open(&path) {
            Ok(f) => f,
            Err(_) => continue,
        };
        let reader = BufReader::new(file);
        let mut file_matches: Vec<OutputRecord> = Vec::new();

        for line in reader.lines().map_while(Result::ok) {
            if let Some(ref q) = q_lower {
                if !line.to_lowercase().contains(q) {
                    continue;
                }
            }
            let Ok(rec) = serde_json::from_str::<OutputRecord>(&line) else {
                continue;
            };
            if let Some(ref reg) = reg_filter {
                if !rec.response.regulation.eq_ignore_ascii_case(reg) {
                    continue;
                }
            }
            if let Some(ref prod) = prod_filter {
                if !rec.response.product_type.eq_ignore_ascii_case(prod) {
                    continue;
                }
            }
            if let Some(ref st) = status_filter {
                if !rec.response.status.eq_ignore_ascii_case(st) {
                    continue;
                }
            }
            file_matches.push(rec);
        }

        file_matches.reverse();
        for rec in file_matches {
            matches.push(rec);
            if matches.len() >= limit {
                break;
            }
        }
    }

    Ok(matches)
}

pub async fn search_elk_history(
    client: &Client,
    cfg: &ElkConfig,
    query: &SearchQuery,
) -> Result<Vec<OutputRecord>, String> {
    if cfg.target != ElkTarget::Elasticsearch {
        return Err("Search in ELK mode is only supported when ELK_TARGET=ELASTICSEARCH".to_string());
    }

    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let mut must_clauses: Vec<Value> = Vec::new();

    if let Some(ref q) = query.q.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        must_clauses.push(json!({ "query_string": { "query": format!("*{}*", q) } }));
    }
    if let Some(ref reg) = query.regulation.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        must_clauses.push(json!({ "term": { "regulation.keyword": reg.to_uppercase() } }));
    }
    if let Some(ref prod) = query.product_type.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        must_clauses.push(json!({ "term": { "product_type.keyword": prod.to_uppercase() } }));
    }
    if let Some(ref st) = query
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("ALL"))
    {
        must_clauses.push(json!({ "term": { "status.keyword": st.to_uppercase() } }));
    }

    let es_query = if must_clauses.is_empty() {
        json!({ "match_all": {} })
    } else {
        json!({ "bool": { "must": must_clauses } })
    };

    let body = json!({
        "size": limit,
        "sort": [{ "timestamp_epoch_ms": { "order": "desc" } }],
        "query": es_query
    });

    let url = format!("{}/{}/_search", cfg.url, cfg.index);
    let mut req = client.post(&url).timeout(Duration::from_secs(10)).json(&body);

    if let Some(ref key) = cfg.api_key {
        req = req.header("Authorization", format!("ApiKey {}", key));
    } else if let Some(ref user) = cfg.username {
        req = req.basic_auth(user, cfg.password.as_deref());
    }

    let resp = req
        .send()
        .await
        .map_err(|e| format!("Elasticsearch search failed: {}", e))?;
    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Invalid Elasticsearch response: {}", e))?;

    let mut records = Vec::new();
    if let Some(hits) = val.pointer("/hits/hits").and_then(|h| h.as_array()) {
        for hit in hits {
            if let Some(src) = hit.get("_source") {
                if let Ok(rec) = serde_json::from_value::<OutputRecord>(src.clone()) {
                    records.push(rec);
                }
            }
        }
    }
    Ok(records)
}
