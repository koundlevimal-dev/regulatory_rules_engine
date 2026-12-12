# Regulatory Rules Engine (1,000 req/sec Production Edition)

A high-throughput Rust (`actix-web`) service for normalizing financial XML payloads (such as FpML) into JSON, enriching fields conditionally based on regulation and product type, mapping and dispatching validation requests in **JSON** or **XML** to external validation APIs (in parallel or ordered stages), and shipping outputs either to **rotating JSONL files** or **directly to ELK (Elasticsearch / Logstash)** via parallel gzip-compressed batch workers.
## How to run
```
cargo run
```
### Windows Installation

1. Install C++ Build Tools. Download and run the Microsoft C++ Build Tools installer. During setup, check "Desktop development with C++" and finish the installation. (Skipping this step causes linker 'link.exe' not found errors when running cargo build.)
2. Download and run rustup. Visit the official Rust Installation Page and download rustup-init.exe.
3. Follow the prompts. Run the .exe file, press 1 and Enter to proceed with the default installation.
4. Verify. Close and reopen your terminal (Command Prompt or PowerShell), then check the version:powershell
```
   cargo --version
```

### Linux Installation

1. Install a C compiler/linker. Open your terminal and install your distribution's standard build tools (needed by Cargo to link executables):

• **Ubuntu / Debian:bash**
```
   sudo apt update && sudo apt install build-essential curl
```
   • **Fedora / RHEL:bash**
```
   sudo dnf groupinstall "Development Tools"
```
   • **Arch Linux:bash**
```
   sudo pacman -S base-devel
```
2. Install rustup via terminal. Run the official installation script:bash
```
   curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
``` 
   When prompted, press 1 and Enter for the default installation.
3. Reload your PATH and verify. Apply the environment changes to your current shell and verify Cargo is active:bash
``` 
    source "$HOME/.cargo/env"
    cargo --version
```
## Architecture & How It Works

1. **Per-Rule Persistent Storage (`data/rules/{REG}_{PROD}.json`)**:

   * Each regulation + product configuration is stored in its own JSON file, eliminating multi-megabyte full-file rewrites when a single rule changes.

   * Rules are cached in a lock-free `DashMap` with a monotonic `version` counter.

2. **Thread-Local Pre-Compiled XPath Cache (`src/pipeline.rs`)**:

   * XPath syntax is validated immediately on `POST /api/v1/config/rules`.

   * Each Actix worker thread maintains a `thread_local!` cache of compiled `sxd_xpath::XPath` objects keyed by `(rule_key, version)`. XPaths are compiled **once per worker** and reused across thousands of requests.

3. **Step A — XML Normalization**: Evaluates pre-compiled XPath expressions against the incoming XML (`fpml` namespace bound to `http://fpml.org`).

4. **Step B — Conditional JSON Enrichment**:

   * Injects `_regulation` and `_product_type`, then applies `STATIC`, `COPY_FIELD`, `UPPERCASE`, and `LOWERCASE` rules.

   * Each enrichment rule supports an optional `condition` (`field`, `operator`, `value`) using `EQUALS`, `NOT_EQUALS`, `CONTAINS`, `GT`, `GTE`, `LT`, `LTE`, or `EXISTS`.

5. **Step C — Staged Parallel/Ordered Validator Execution & Mapping**:

   * Validators are grouped by `execution_order` (`1, 2, 3...`). Validators sharing the same `execution_order` run **in parallel** via `join_all`; lower orders complete before higher orders start.

   * Maps `enriched_json` into each validator's target schema using dot-notation (`field_mappings`), or forwards the full `enriched_json` if empty.

   * Serializes each request as **JSON** (`application/json`) or **XML** (`application/xml`, wrapped in `xml_root_element`) over a tuned `reqwest::Client` (`pool_max_idle_per_host=500`, `tcp_nodelay=true`).

6. **High-Throughput Output Pipeline (`src/output_sink.rs`)**:

   * Processed `OutputRecord`s are pushed onto a bounded `tokio::sync::mpsc` channel (`OUTPUT_CHANNEL_CAPACITY=32768`) so disk or ELK network I/O never blocks API responses.

   * Optional `SLIM_OUTPUT_LOG=true` strips duplicate 500-field JSON/XML payloads from logged records while still returning the full response to callers.

   * In `ELK` or `BOTH` mode, up to `ELK_WORKERS` (default `4`) parallel tasks gzip-compress batches (`ELK_BATCH_SIZE=500`) and ship them concurrently.

## Project Structure

| File | Responsibility | 
| ----- | ----- | 
| `Cargo.toml` | Crate manifest (`actix-web`, `dashmap`, `flate2`, `futures`, `reqwest`, `serde`, `sxd-xpath`, `tokio`) | 
| `src/main.rs` | Loads per-rule files, configures tuned HTTP pool & channel capacity, spawns the output worker, and starts the server | 
| `src/models.rs` | Domain models (`RuleConfig`, `EnrichmentCondition`, `ValidationEndpoint`, `OutputMode`, `ElkConfig`, `OutputRecord`) | 
| `src/state.rs` | `AppState`, per-rule atomic file persistence (`data/rules/`), directory reload, and default seed rules | 
| `src/pipeline.rs` | XPath validator, thread-local XPath cache, conditional enrichment engine, dot-notation mapper, XML serializer, and staged validator runner | 
| `src/output_sink.rs` | Async background worker for rotating `.jsonl` files, parallel gzip-compressed ELK `_bulk` / Logstash shipping, tail reader, and search | 
| `src/handlers.rs` | HTTP endpoints for transaction processing, history search, XML-to-XML/JSON translation, paginated rule summaries, single-rule CRUD, and UI pages | 
| `static/index.html` | **Rule Configuration Manager**: UI Single-Value Quick Update, conditional enrichments, ordered/parallel validators, line-by-line request mapping + live preview, and Full JSON Editor | 
| `static/tester.html` | **XML Transaction Tester**: submit XML transactions and view live pipeline output | 
| `static/translator.html` | **XML-to-XML / JSON Translator**: test XPath extraction and JSON-to-XML mapping interactively | 
| `static/history.html` | **Transaction History Search**: search all old transactions by keyword, regulation, product type, or status | 

## Environment Variables

### Storage & High-Throughput Tuning

| Variable | Default | Description | 
| ----- | ----- | ----- | 
| `BIND_ADDR` | `127.0.0.1:8089` | Server bind address and port | 
| `RULES_DIR_PATH` | `data/rules` | Directory storing one JSON file per `{REGULATION}_{PRODUCT_TYPE}` rule | 
| `MAX_PAYLOAD_MB` | `10` | Maximum allowed JSON/XML request body size in MB | 
| `HTTP_POOL_MAX_IDLE` | `500` | Max idle keep-alive connections per validator/ELK host | 
| `OUTPUT_CHANNEL_CAPACITY` | `32768` | Bounded async queue size for output records | 
| `SLIM_OUTPUT_LOG` | `false` | Set `true` to omit duplicate 500-field `normalized_json`/`enriched_json`/`request_payload` from logged records | 

### Output Mode (`FILE`, `ELK`, or `BOTH`)

| Variable | Default | Description | 
| ----- | ----- | ----- | 
| `OUTPUT_MODE` | `FILE` | `FILE` (rotating JSONL), `ELK` (direct to Elasticsearch/Logstash), or `BOTH` | 
| `OUTPUT_LOG_DIR` | `data/outputs` | Directory for rotated `transactions_YYYY-MM-DD_partN.jsonl` files | 
| `OUTPUT_MAX_FILE_MB` | `100` | Rotates to a new `.jsonl` part file when the active file exceeds this size | 

### Direct ELK Integration (`OUTPUT_MODE=ELK` or `BOTH`)

| Variable | Default | Description | 
| ----- | ----- | ----- | 
| `ELK_URL` | `http://127.0.0.1:9200` | Base URL for Elasticsearch (`_bulk` / `_search`) or Logstash HTTP input endpoint | 
| `ELK_TARGET` | `ELASTICSEARCH` | `ELASTICSEARCH` (posts NDJSON to `{ELK_URL}/{ELK_INDEX}/_bulk`) or `LOGSTASH` (posts JSON array to `{ELK_URL}`) | 
| `ELK_INDEX` | `regulatory-transactions` | Target Elasticsearch index name | 
| `ELK_WORKERS` | `4` | Number of concurrent ELK batch shipping tasks | 
| `ELK_BATCH_SIZE` | `500` | Number of records buffered per ELK batch | 
| `ELK_FLUSH_MS` | `500` | Maximum milliseconds before flushing a partial batch to ELK | 
| `ELK_GZIP` | `true` | Gzip-compress ELK payloads (`Content-Encoding: gzip`) | 
| `ELK_API_KEY` | *(unset)* | Optional Elasticsearch API Key (`Authorization: ApiKey <key>`) | 
| `ELK_USERNAME` / `ELK_PASSWORD` | *(unset)* | Optional HTTP Basic Auth credentials for ELK | 

## Running the Service

### 1. Local File Mode (Default)

```
cargo run --release

```

* **Rule Manager UI**: `http://127.0.0.1:8089/`

* **XML Transaction Tester**: `http://127.0.0.1:8089/tester`

* **XML-to-XML / JSON Translator**: `http://127.0.0.1:8089/translator`

* **Transaction Search UI**: `http://127.0.0.1:8089/history`

### 2. High-Throughput 1,000 req/sec Direct ELK Mode

```
ulimit -n 65535
OUTPUT_MODE=ELK \
SLIM_OUTPUT_LOG=true \
ELK_TARGET=ELASTICSEARCH \
ELK_URL=http://localhost:9200 \
ELK_WORKERS=8 \
ELK_BATCH_SIZE=500 \
ELK_GZIP=true \
cargo run --release

```

## API Operations & Rule Examples

### Data Plane & Tools

| Method & Path | Description | 
| ----- | ----- | 
| `POST /api/v1/transactions/process` | Normalizes XML, applies conditional enrichments, runs staged validators in JSON/XML, and enqueues the output to File and/or ELK. | 
| `GET /api/v1/transactions/history` | Reads the latest 100 records from the tail of the newest `.jsonl` file (when `OUTPUT_MODE` is `FILE` or `BOTH`). | 
| `GET /api/v1/transactions/search` | Searches all old transactions across rotated `.jsonl` files (or Elasticsearch `_search` in `ELK` mode) using `q`, `regulation`, `product_type`, `status`, and `limit`. | 
| `POST /api/v1/tools/translate` | Stateless XML-to-JSON and JSON-to-XML translation endpoint for testing XPath and dot-notation `field_mappings`. | 

### Control Plane (Paginated for 800+ Rules)

| Method & Path | Description | 
| ----- | ----- | 
| `GET /api/v1/config/rules` | Returns lightweight `RuleSummary` items (`regulation`, `product_type`, counts, `version`). | 
| `GET /api/v1/config/rules/{regulation}/{product_type}` | Fetches the full `RuleConfig` (including all 500+ XPath mappings) on demand. | 
| `POST /api/v1/config/rules` | Validates XPaths, increments `version`, updates `DashMap`, and atomically writes `data/rules/{REG}_{PROD}.json`. | 
| `POST /api/v1/config/reload` | Reloads all `*.json` files from `RULES_DIR_PATH` into memory without restarting. | 
| `DELETE /api/v1/config/rules/{regulation}/{product_type}` | Removes the rule from memory and deletes its `.json` file on disk. | 

**Example `POST /api/v1/config/rules` with Conditional Enrichment & Ordered/Parallel Validators:**

```
{
  "regulation": "EMIR",
  "product_type": "FRRFXS",
  "xpath_mappings": {
    "uti": "string(//fpml:partyTradeIdentifier/fpml:tradeId)",
    "notional_amount": "number(//fpml:genericProduct/fpml:notional/fpml:amount)",
    "reporting_party_lei": "string(//fpml:party[@id='party1']/fpml:partyId)"
  },
  "enrichments": [
    {
      "target_field": "large_trade_flag",
      "rule_type": "STATIC",
      "value_or_source": "HIGH_NOTIONAL",
      "condition": {
        "field": "notional_amount",
        "operator": "GT",
        "value": "1000000"
      }
    }
  ],
  "validators": [
    {
      "name": "Droit_ADEPT_EMIR_Eligibility",
      "url": "mock://droit-engine/api/v1/emir/evaluate",
      "timeout_ms": 500,
      "execution_order": 1,
      "payload_format": "JSON",
      "xml_root_element": null,
      "field_mappings": {}
    },
    {
      "name": "ESMA_UTI_LEI_Validator",
      "url": "mock://compliance-engine/api/v1/validate-lei",
      "timeout_ms": 300,
      "execution_order": 2,
      "payload_format": "XML",
      "xml_root_element": "LeiValidationRequest",
      "field_mappings": {
        "trade.uti": "uti",
        "parties.reportingLei": "reporting_party_lei"
      }
    }
  ]
}

```

## Capacity & Scaling Guide (1,000 req/sec Target)

* **App Compute**: **3 × (8 vCPUs, 4 GB RAM)** behind an L7 load balancer, or **16–24 vCPUs, 8 GB RAM** single-node.

* **ELK Cluster**: **3+ Elasticsearch data nodes** (8 vCPUs, 32 GB RAM, NVMe) to sustain 1,000 docs/sec ingestion.

* **Further Optimization**: For 500+ simple XPath paths per request at 1,000 req/sec, replace `sxd-xpath` DOM parsing with a single-pass `quick-xml` streaming extractor for non-predicate paths and add `mimalloc` as the global allocator.
---

## Execution Flow Telemetry & Fail-Fast Validation

- **Fail-Fast Across Stages**: If any validator in `execution_order = N` fails, subsequent stages (`N + 1`, etc.) are **halted** and marked `SKIPPED` without making outbound calls.
- **Per-Trade Flow Chart (`GET /history`)**: Clicking **View Flow** on any transaction renders `Mapping -> Enrichment -> Validators (grouped by Order)` color-coded as **Green** (`SUCCESS`), **Yellow** (`SLOW`, exceeding `SLOW_STAGE_MS=50` or `SLOW_VALIDATOR_MS=200`), **Red** (`FAILED`), or **Gray** (`SKIPPED`).
