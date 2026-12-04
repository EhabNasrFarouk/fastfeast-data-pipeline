# 🍔 FastFeast Data Pipeline

A modular Python data pipeline for **FastFeast**, a fictional Egyptian food-delivery company. It ingests two kinds of operational data — **daily batch snapshots** (master/reference data) and **hourly micro-batch streams** (orders, support tickets, ticket events) — then tracks every file, validates every row, masks PII, and quarantines bad records into a DuckDB store. The repo also ships a **synthetic data generator** that deliberately injects realistic data-quality problems (nulls, duplicates, bad dates, negative amounts, orphan foreign keys) so the validation layer has something real to catch.

![Python](https://img.shields.io/badge/python3%2B-blue)
![Polars](https://img.shields.io/badge/polars-lazy%20engine-orange)
![DuckDB](https://img.shields.io/badge/duckdb-embedded%20OLAP-yellow)
![Status](https://img.shields.io/badge/status-in%20development-lightgrey)

---

## Table of Contents

1. [Project status](#1-project-status)
2. [Architecture](#2-architecture)
3. [Tech stack](#3-tech-stack)
4. [Repository structure](#4-repository-structure)
5. [Data model](#5-data-model)
6. [How the pipeline works](#6-how-the-pipeline-works)
7. [Validation engine](#7-validation-engine)
8. [PII protection](#8-pii-protection)
9. [Observability tables](#9-observability-tables)
10. [Configuration](#10-configuration)
11. [Getting started](#11-getting-started)
12. [Synthetic data generator](#12-synthetic-data-generator)
13. [Inspecting results](#13-inspecting-results)
14. [Planned warehouse design](#14-planned-warehouse-design)
15. [Known issues and gotchas](#15-known-issues-and-gotchas)
16. [Roadmap](#16-roadmap)
17. [GitHub rendering notes](#github-rendering-notes)

---


## 2. Architecture

### 2.1 System overview

**Legend:** Solid borders represent components implemented in the current codebase. Dashed borders represent planned components.

```mermaid
flowchart LR
    subgraph SRC["Sources (files on disk)"]
        direction TB
        GEN["data_gen/<br/>synthetic generators"]
        BATCHDIR[("data/input/batch/<br/>YYYY-MM-DD/<br/>13 reference files")]
        STREAMDIR[("data/input/stream/<br/>YYYY-MM-DD/HH/<br/>orders, tickets, events")]
        GEN --> BATCHDIR
        GEN --> STREAMDIR
    end

    subgraph ING["Ingestion layer"]
        direction TB
        CRON["Batch Scheduler<br/>APScheduler cron"]
        WATCH["Stream Watcher<br/>watchdog Observer"]
        POOL["PipelineManager<br/>ThreadPoolExecutor x5"]
        CRON --> POOL
        WATCH --> POOL
    end

    subgraph PROC["process_file() - per file, per thread"]
        direction TB
        TRACK["1. Track<br/>file_tracker.py"]
        PARSE["2. Parse<br/>parser.py"]
        VALID["3. Validate<br/>file_validation.py"]
        MASK["4. PII mask<br/>pii_masking.py"]
        LOGQ["5. Log + quarantine<br/>logger.py"]
        TRACK --> PARSE --> VALID --> MASK --> LOGQ
    end

    subgraph STORE["DuckDB: warehouse/fastfeast.duckdb"]
        direction TB
        T1[("etl_file_tracker")]
        T2[("validation_log")]
        T3[("quarantine")]
    end

    subgraph FUTURE["Planned"]
        direction TB
        LOAD["Load valid rows<br/>staging / clean"]
        WH["Star schema<br/>dims + facts, SCD2"]
        OBS["Metrics + reporting"]
        LOAD -.-> WH -.-> OBS
    end

    BATCHDIR --> CRON
    STREAMDIR --> WATCH
    POOL --> TRACK
    TRACK --> T1
    LOGQ --> T2
    LOGQ --> T3
    LOGQ -.-> LOAD

    classDef planned stroke-dasharray: 5 5,fill:#f6f6f6,color:#666;
    class LOAD,WH,OBS planned;
```

### 2.2 Threading model

`ingestion/watchers_starter.py` is the runtime entry point. It spawns two daemon threads and supervises them from the main thread; both feed one shared pool.

```mermaid
flowchart TB
    MAIN["Main thread<br/>watchers_starter.py<br/>health check every 5 s"]
    T1["Thread: Stream Watcher<br/>run_stream_watcher()"]
    T2["Thread: Batch Watcher<br/>run_batch_watcher()"]
    OBS["watchdog Observer thread<br/>Handler.on_created()"]
    SCH["APScheduler background thread<br/>cron: batch_ingest()"]
    POOL["PipelineManager<br/>ThreadPoolExecutor, max_workers=5<br/>internal work queue"]
    W1["worker 1<br/>process_file"]
    W2["worker 2<br/>process_file"]
    W3["worker ... 5<br/>process_file"]

    MAIN -->|"starts + monitors"| T1
    MAIN -->|"starts + monitors"| T2
    T1 --> OBS
    T2 --> SCH
    OBS -->|"submit_file()"| POOL
    SCH -->|"submit_file()"| POOL
    POOL --> W1
    POOL --> W2
    POOL --> W3
    MAIN -.->|"if a watcher thread dies,<br/>the program exits"| MAIN
```

### 2.3 Stream path (hourly micro-batches)

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer (data_gen)
    participant FS as stream/YYYY-MM-DD/HH/
    participant H as Handler.on_created
    participant FT as file_tracker
    participant TP as PipelineManager
    participant W as Worker thread
    participant DB as DuckDB

    P->>FS: write orders.json, tickets.csv, ticket_events.json
    FS-->>H: file-created event (first file in folder)
    loop until file count is stable for 1 s
        H->>FS: count files, sleep 1 s, count again
    end
    H->>H: parse date + hour from folder path
    H->>FT: new_run_id() (UUID4)
    H->>FT: get_unprocessed_files(paths, date, hour)
    FT->>DB: look up file_id, compare stored MD5 + status
    FT-->>H: only new or changed files
    loop each unprocessed file
        H->>TP: submit_file(run_id, path, "stream", date, hour)
        TP->>W: process_file(...)
        W->>DB: INSERT pending row into etl_file_tracker
        W->>W: parse, validate, mask, log, quarantine
    end
```

### 2.4 Batch path (daily reference snapshot)

```mermaid
sequenceDiagram
    autonumber
    participant C as APScheduler (cron)
    participant B as batch_ingest()
    participant FT as file_tracker
    participant TP as PipelineManager
    participant W as Worker thread

    C->>B: fire at configured day/hour/minute
    B->>B: batch_date = today (YYYY-MM-DD)
    B->>B: list data/input/batch/batch_date/
    B->>FT: new_run_id()
    B->>FT: get_unprocessed_files(paths, batch_date)
    FT-->>B: files not yet successful / changed
    loop each file (up to 13)
        B->>TP: submit_file(run_id, path, "Batch", batch_date)
        TP->>W: process_file(...)
    end
```

---

## 3. Tech stack

| Concern | Library | Used for |
|---|---|---|
| DataFrame engine | **Polars** (lazy API) | Parsing, validation expressions, PII masking |
| Storage | **DuckDB** (embedded) | File tracker, validation log, quarantine |
| File watching | **watchdog** | Detecting new stream folders/files |
| Scheduling | **APScheduler** | Cron trigger for batch ingestion |
| Concurrency | `concurrent.futures`, `threading` | Worker pool + watcher threads |
| Config | **PyYAML** | `config.yaml`, `tables_metadata.yaml` |
| Test data | **pandas** | Synthetic data generators only |

Requires **Python 3.10+** (the parser uses `match` statements and `X | None` type hints).

---

## 4. Repository structure

```text
fastfeast-data-pipeline/
├── main.py                       # empty placeholder (planned single entry point)
├── README.md
│
├── config/
│   ├── config.yaml               # paths, DuckDB, cron, stream files, SLA, warehouse plan
│   ├── tables_metadata.yaml      # per-table validation rules + PII policy (the live rule source)
│   └── config_loader.py          # load_config() / load_metadata()
│
├── data_gen/                     # synthetic data (see section 12)
│   ├── generate_master_data.py   # one-time: base OLTP tables -> data/master/
│   ├── generate_batch_data.py    # daily snapshot with metric drift -> data/input/batch/<date>/
│   ├── generate_stream_data.py   # hourly orders/tickets/events + injected defects
│   ├── add_new_customers.py      # mid-day signups (creates orphan potential)
│   ├── add_new_drivers.py        # mid-day onboarding (creates orphan potential)
│   └── simulate_day.py           # orchestrates all of the above for one day
│
├── ingestion/
│   ├── watchers_starter.py       # RUNTIME ENTRY POINT: starts both watchers + pool
│   ├── stream/stream_watcher.py  # watchdog handler for hourly folders
│   ├── batch/
│   │   ├── scheduler.py          # APScheduler cron wrapper
│   │   └── batch_ingestion.py    # picks up today's batch folder
│   ├── thread_pool.py            # PipelineManager (ThreadPoolExecutor)
│   ├── pipeline.py               # process_file(): track -> parse -> validate
│   ├── parser.py                 # CSV/JSON -> Polars LazyFrame (all strings)
│   └── file_tracker.py           # etl_file_tracker, run ids, hashing, log tables DDL
│
├── validation/
│   ├── file_validation.py        # validate_file(): runs rules, masks PII, logs, quarantines
│   ├── validators.py             # null / unique / dtype / range / regex / allowed-values
│   ├── pii_masking.py            # mask + hash strategies
│   └── logger.py                 # writes validation_log and quarantine
│
├── warehouse/
│   ├── fastfeast.duckdb          # the DuckDB database (git-ignored by *.duckdb)
│   └── test.sql                  # scratch query against etl_file_tracker
│
├── observability/  reporting/    # empty stubs for planned work
│
└── data/
    ├── master/                   # generated base tables + metadata.json (max ids)
    └── input/
        ├── batch/YYYY-MM-DD/     # daily snapshots (13 files)
        └── stream/YYYY-MM-DD/HH/ # hourly micro-batches (3 files)
```

---

## 5. Data model

### 5.1 Input files

**Batch** (daily, 13 files): reference and slowly changing entities.

| File | Format | Description |
|---|---|---|
| `customers` | CSV | Customer profile (region, segment, signup date) |
| `drivers` | CSV | Drivers with shift, vehicle, ratings, national ID |
| `agents` | CSV | Support agents with team, skill level, CSAT |
| `restaurants` | JSON | Restaurants with category, price tier, prep time |
| `cities` | JSON | Cities and time zones |
| `regions`, `segments`, `categories`, `teams`, `channels`, `priorities`, `reasons`, `reason_categories` | CSV | Lookup tables |

**Stream** (hourly, up to 3 files per `YYYY-MM-DD/HH/` folder):

| File | Format | Description |
|---|---|---|
| `orders.json` | JSON | One row per order with amounts, status, timestamps |
| `tickets.csv` | CSV | Support tickets raised against orders (~12% of orders) |
| `ticket_events.json` | JSON | Ticket status transitions (Open → InProgress → Resolved/Closed, sometimes Reopened) |

### 5.2 Entity relationships (source systems)

This is the relational shape the validation rules assume (derived from the `foreign_keys` entries in `tables_metadata.yaml`).

```mermaid
erDiagram
    CITIES ||--o{ REGIONS : "city_id"
    REGIONS ||--o{ CUSTOMERS : "region_id"
    REGIONS ||--o{ DRIVERS : "region_id"
    REGIONS ||--o{ RESTAURANTS : "region_id"
    REGIONS ||--o{ ORDERS : "region_id"
    SEGMENTS ||--o{ CUSTOMERS : "segment_id"
    CATEGORIES ||--o{ RESTAURANTS : "category_id"
    TEAMS ||--o{ AGENTS : "team_id"
    CUSTOMERS ||--o{ ORDERS : "customer_id"
    RESTAURANTS ||--o{ ORDERS : "restaurant_id"
    DRIVERS ||--o{ ORDERS : "driver_id"
    ORDERS ||--o{ TICKETS : "order_id"
    CUSTOMERS ||--o{ TICKETS : "customer_id"
    AGENTS ||--o{ TICKETS : "agent_id"
    REASON_CATEGORIES ||--o{ REASONS : "reason_category_id"
    REASONS ||--o{ TICKETS : "reason_id"
    PRIORITIES ||--o{ TICKETS : "priority_id"
    CHANNELS ||--o{ TICKETS : "channel_id"
    TICKETS ||--o{ TICKET_EVENTS : "ticket_id"
    AGENTS ||--o{ TICKET_EVENTS : "agent_id"

    CUSTOMERS {
        int customer_id PK
        string full_name "PII mask"
        string email "PII mask"
        string phone "PII mask"
        int region_id FK
        int segment_id FK
        date signup_date
        string gender
    }
    DRIVERS {
        int driver_id PK
        string driver_name "PII mask"
        string driver_phone "PII mask"
        string national_id "PII hash"
        int region_id FK
        string shift
        string vehicle_type
        float rating_avg
        float on_time_rate
        float cancel_rate
        int completed_deliveries
        boolean is_active
    }
    RESTAURANTS {
        int restaurant_id PK
        string restaurant_name
        int region_id FK
        int category_id FK
        string price_tier
        float rating_avg
        int prep_time_avg_min
        boolean is_active
    }
    AGENTS {
        int agent_id PK
        string agent_name "PII mask"
        string agent_email "PII mask"
        string agent_phone "PII mask"
        int team_id FK
        string skill_level
        float resolution_rate
        float csat_score
    }
    ORDERS {
        string order_id PK
        int customer_id FK
        int restaurant_id FK
        int driver_id FK
        int region_id FK
        string order_status
        string payment_method
        float order_amount
        float delivery_fee
        float discount_amount
        float total_amount
        timestamp order_created_at
        timestamp delivered_at
    }
    TICKETS {
        string ticket_id PK
        string order_id FK
        int customer_id FK
        int agent_id FK
        int reason_id FK
        int priority_id FK
        int channel_id FK
        string status
        float refund_amount
        timestamp created_at
        timestamp first_response_at
        timestamp resolved_at
        timestamp sla_first_due_at
        timestamp sla_resolve_due_at
    }
    TICKET_EVENTS {
        string event_id PK
        string ticket_id FK
        int agent_id FK
        timestamp event_ts
        string old_status
        string new_status
        string notes
    }
```

> `tickets` also carries `driver_id` and `restaurant_id` (both optional, WARNING severity if null).

### 5.3 Business rules baked into the generator

- **SLA targets:** first response within **1 minute**, resolution within **15 minutes**. Breach rates are randomized per run (first response ~15–35%, resolution ~20–45%).
- **Ticket status values:** `Open`, `InProgress`, `Resolved`, `Closed`, `Reopened` (about 8% of tickets are reopened).
- **Order status values:** `Delivered`, `Cancelled`, `Refunded`. **Payment methods:** `card`, `cash`, `wallet`.
- **Customer segments** carry a discount percentage and a priority-support flag.
- **Egyptian formats:** mobile numbers like `01[0-25]XXXXXXXX`, 15-digit national IDs starting with 2 or 3, time zone `Africa/Cairo`.

---

## 6. How the pipeline works

### 6.1 File lifecycle and idempotency

Every file gets a stable `file_id` = `MD5(filepath | run_date | run_hour)`. On each pass the tracker compares the stored MD5 **content hash** and `status`; a file is skipped only if it was previously `success` **and** its content is unchanged. Changed or failed files are picked up again, and `retry_count` is incremented each time they are re-registered.

```mermaid
stateDiagram-v2
    [*] --> Discovered: watcher or cron sees file
    Discovered --> Skipped: already success and hash unchanged
    Discovered --> Tracking: get_unprocessed_files passes it
    Tracking --> Parsing: pending row written
    Parsing --> Failed: unsupported extension, corrupt, missing
    Parsing --> Validation: LazyFrame built
    Validation --> Logged: errors + quarantine written
    Logged --> Success: mark_processed (planned wiring)
    Failed --> Discovered: next pass, retry_count + 1
    Skipped --> [*]
    Success --> [*]

    note right of Failed
        status = failed
        error_message = reason
    end note
    note right of Logged
        Today the row stays pending
        with layer = Validation
    end note
```

`etl_file_tracker.layer` currently doubles as the **phase marker** (`Tracking Phase` → `Parsing` → `Validation`), while `status` carries `pending` / `failed` / `success`.

### 6.2 Parsing (`ingestion/parser.py`)

- Looks up the table's expected columns from `tables_metadata.yaml` (stream tables = `orders`, `tickets`, `ticket_events`; everything else is batch).
- Reads **every column as a string** (`schema_overrides` → `pl.String`) so that type problems become *validation findings*, not parse crashes.
- CSV: `pl.scan_csv` (lazy). JSON: reads the text, replaces the literal `NaN` with `null` (the generators emit `NaN`), then `pl.read_json`.
- Adds a `row_number` index column, used to join errors back to source rows later.
- Failures are written to the tracker (`status='failed'`, `retry_count + 1`) with a friendly message: *"This file is corrupted."*, *"This file does not exist in this path."*, or the exception name. Unsupported extensions are recorded as `InvalidFormat`.

### 6.3 Processing steps inside `process_file()`

| # | Step | Module | Output |
|---|---|---|---|
| 1 | Register file (`pending`, MD5, size, pipeline version, start time) | `file_tracker.start_file_tracking` | row in `etl_file_tracker` |
| 2 | Parse into a Polars `LazyFrame` | `parser.read_file` | typed-as-string frame + `row_number` |
| 3 | Run configured validators | `file_validation.validate_file` | one error frame (all severities) |
| 4 | Mask / hash PII columns | `pii_masking.pii_mask` | masked frame |
| 5 | Write all findings | `logger.logging_errors` | rows in `validation_log` |
| 6 | Quarantine CRITICAL rows | `logger.store_quarantine` | rows in `quarantine` |

---

## 7. Validation engine

Rules are **data, not code**: add a rule to `config/tables_metadata.yaml` and the engine applies it, with no Python changes.

```mermaid
flowchart TB
    IN["LazyFrame + row_number"] --> RULES

    subgraph RULES["Rule dispatch (RULES dict in file_validation.py)"]
        direction LR
        R1["not_null"]
        R2["unique"]
        R3["data_types"]
        R4["range"]
        R5["regex"]
        R6["allowed_values"]
    end

    RULES --> ERR["Concat into one error LazyFrame<br/>row_number, column_name, error_type,<br/>invalid_value, severity"]
    IN --> PII["PII mask / hash"]

    ERR --> LOG[("validation_log<br/>all errors")]
    ERR --> SPLIT{"severity = CRITICAL?"}
    SPLIT -->|"yes"| Q["Join back to masked rows<br/>build reason text + JSON payload"]
    Q --> QT[("quarantine<br/>one row per bad record")]
    SPLIT -->|"no, WARNING only"| OK["Row remains loadable<br/>(load step planned)"]
    PII --> Q

    classDef planned stroke-dasharray: 5 5,fill:#f6f6f6,color:#666;
    class OK planned;
```

### 7.1 Rule types, error codes, and severity

| Rule key | Error code | Severity | What it checks |
|---|---|---|---|
| `not_null` | `NULL_VALUE` | **Per column** (`CRITICAL` or `WARNING`) | Column must be present |
| `unique` | `DUPLICATE_KEY` | `CRITICAL` | Second and later occurrences of a key are flagged (first is kept) |
| `data_types` | `INVALID_DTYPE` | `CRITICAL` | Non-null value fails to cast to target type |
| `range` | `OUT_OF_RANGE` | **Per rule** (third list element) | Numeric bounds; `INF` supported |
| `regex` | `REGEX_MISMATCH` | `WARNING` | Value must match pattern |
| `allowed_values` | `INVALID_VALUE` | `WARNING` | Value must be in an enum list |

**Routing rule:** a row with **at least one CRITICAL** error is quarantined. A row with only WARNINGs is logged but stays eligible to load.

### 7.2 Type handling details

| YAML type | Polars behavior |
|---|---|
| `pl.Int64` | Cast with `strict=False`; with `float_to_int: True`, goes `Float64 → Int64` (CSV exports like `16.0`) |
| `pl.Utf8` | String |
| `pl.Decimal` | Parsed as `Float64` |
| `pl.Date` / `pl.Timestamp` | `str.to_date` / `str.to_datetime` using the column's entry in `date_formats` |
| `pl.Boolean` | Accepts `true/1/yes/t/y` and `false/0/no/f/n` (case-insensitive) |

### 7.3 Example rule block

```yaml
Stream:
  orders:
    not_null:
      order_id:      CRITICAL
      delivered_at:  WARNING
    date_formats:
      order_created_at: "%Y-%m-%d %H:%M:%S"
    data_types:
      order_id: pl.Utf8
      total_amount: pl.Decimal
      order_created_at: pl.Timestamp
    unique: [order_id]
    range:
      total_amount: [0.01, 10000, CRITICAL]   # [low, high, severity]
    allowed_values:
      payment_method: [card, cash, wallet]
```

---

## 8. PII protection

PII policy is declared per table under `pii:` in `tables_metadata.yaml`.

| Table | Column | Strategy |
|---|---|---|
| `customers` | `full_name`, `email`, `phone` | `mask` |
| `drivers` | `driver_name`, `driver_phone` | `mask` |
| `drivers` | `national_id` | `hash` |
| `agents` | `agent_name`, `agent_email`, `agent_phone` | `mask` |

- **`mask`** keeps the first 2 and last 2 characters and replaces the middle with `*` (values of 4 characters or fewer are fully starred; nulls stay null).
- **`hash`** replaces the value with Polars' `hash()` of it, cast to string. This keeps a stable join key without exposing the ID. Note that this is a fast non-cryptographic hash and is not guaranteed stable across Polars versions, so see [Known issues](#15-known-issues-and-gotchas) before relying on it long term.

Validation runs against the **raw** values (so a malformed phone number is still detected), and masking is applied to the frame afterward. Quarantined payloads are therefore masked.

---

## 9. Observability tables

All three tables live in `warehouse/fastfeast.duckdb`.

```mermaid
erDiagram
    ETL_FILE_TRACKER ||--o{ VALIDATION_LOG : "run_id + source_table"
    ETL_FILE_TRACKER ||--o{ QUARANTINE : "run_id + source"

    ETL_FILE_TRACKER {
        varchar file_id PK "MD5 of path|date|hour"
        varchar run_id "UUID4 per watcher/cron pass"
        varchar filepath
        varchar file_type
        varchar file_hash "MD5 of content"
        bigint file_size_bytes
        varchar layer "phase marker"
        varchar source_table
        date run_date
        integer run_hour
        varchar status "pending, failed, success"
        bigint rows_read
        bigint rows_inserted
        bigint rows_rejected
        varchar error_message
        integer retry_count
        varchar pipeline_version
        timestamp started_at
        timestamp processed_at
        bigint duration_ms
    }
    VALIDATION_LOG {
        uuid id PK "uuidv7()"
        varchar run_id
        varchar filepath
        varchar file_type
        varchar source_table
        varchar severity
        varchar record_idx "row_number in source file"
        varchar error_category
        varchar column_name
        varchar invalid_value
        timestamp logged_at
    }
    QUARANTINE {
        uuid id PK "uuidv7()"
        varchar run_id
        varchar file_path
        varchar file_type
        varchar source
        varchar record_idx
        varchar record_raw "row as JSON (PII masked)"
        varchar quarantine_reason "col: CODE (value); ..."
        timestamp quarantined_at
    }
```

`quarantine_reason` concatenates every CRITICAL finding for the row, for example `phone: NULL_VALUE (NULL); region_id: INVALID_DTYPE (abc)`.

---

## 10. Configuration

### 10.1 `config/config.yaml`

| Section  | Purpose |
|------|---|
| `project`  | Name, version (`pipeline_version` in tracker), time zone |
| `Ingestion`  | Paths to `Batch`, `Stream`, `Master` folders |
| `database.duckdb`  | DB file path (`warehouse/fastfeast.duckdb`) |
| `cron`  | Batch schedule (`day_of_week`, `hour`, `minute`) |
| `batch`, `stream` | Table lists, type overrides, micro-batch interval, stream file names |
| `validation`  Legacy | Earlier rules format, superseded by `tables_metadata.yaml` |
| `orphan_handling`, `sla`, `warehouse`, `observability`, `file_tracker`, `paths` |  Design intent for upcoming stages |



### 10.2 `config/tables_metadata.yaml`

The authoritative, code-consumed rule file. Top-level keys are `Batch` and `Stream`; under each is a table with any of: `not_null`, `date_formats`, `data_types`, `unique`, `range`, `regex`, `allowed_values`, `foreign_keys` , and `pii`.

### 10.3 Recipe: add a new table

1. Add the file name to the generator or drop the file in the appropriate input folder.
2. Add a block under `Batch:` or `Stream:` in `tables_metadata.yaml` with at least `not_null` and `data_types`.
3. If it is a stream table, add its name to the hard-coded list in `parser.read_file` (`["orders", "tickets", "ticket_events"]`), since the parser uses that list to choose `Stream` vs `Batch`.
4. Use the file name (without extension) as the table key, since it becomes `source_table`.

---

## 11. Getting started

### 11.1 Prerequisites

- Python **3.10+**
- Windows is the platform the code currently targets (see the path-handling note in [Known issues](#15-known-issues-and-gotchas)).

### 11.2 Install

```bash
git clone https://github.com/EhabNasrFarouk/fastfeast-data-pipeline.git  
cd fastfeast-data-pipeline

python -m venv .venv
# Windows:  .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate

pip install polars duckdb watchdog APScheduler PyYAML pandas
pip install streamlit   # needed only because validation/validators.py has a stray import (see Known issues)
```


### 11.3 Generate sample data

```bash
# One command: master data (if missing) + daily batch + hourly stream files
python data_gen/simulate_day.py --date 2026-06-20 --hours 8 12 18 --skip-master
```

First run with no `data/master/metadata.json` will generate the master tables automatically.

### 11.4 Run the pipeline

```bash
python ingestion/watchers_starter.py
```

You should see `Stream Watcher started.` and `[BATCH] Batch scheduler started`. The process then idles, supervising both threads. Stop with `Ctrl+C`.

Two things to know about how it reacts:

- The stream watcher reacts only to **files created after it starts**; it does **not** back-fill existing folders.
- The batch job fires only at the cron time and reads **today's** folder (`data/input/batch/<today>/`).

### 11.5 Feed it data while it is running

In a second terminal:

```bash
python data_gen/generate_stream_data.py --date 2026-06-20 --hour 14
```

The watcher notices the new `2026-06-20/14/` folder, waits for it to stop growing, and dispatches its files to the thread pool. To exercise the batch path without waiting for the cron time, call it directly:

```bash
python -c "from ingestion.watchers_starter import pipeline_mng; from ingestion.batch.batch_ingestion import batch_ingest; batch_ingest(pipeline_mng)"
```

(This also starts both watchers as a side effect of importing `watchers_starter`; a dedicated CLI entry point is on the roadmap.)

---

## 12. Synthetic data generator

`data_gen/` simulates a realistic day *and* its messiness.

```mermaid
flowchart TD
    A["generate_master_data.py<br/>500 customers, 60 restaurants,<br/>100 drivers, 30 agents + lookups"] --> M[("data/master/*.csv<br/>metadata.json: max ids")]
    M --> B["generate_batch_data.py --date D<br/>copy master + daily drift<br/>(ratings, rates, 2% active flips)"]
    B --> BD[("data/input/batch/D/")]

    BD --> L{"for each hour H"}
    L -->|"60% chance"| C["add_new_customers.py<br/>2-8 new signups"]
    L -->|"40% chance"| DR["add_new_drivers.py<br/>1-4 new drivers"]
    C --> M
    DR --> M
    L --> S["generate_stream_data.py --date D --hour H"]
    M -. "max ids newer than batch snapshot" .-> S
    BD -. "valid ids in batch" .-> S
    S --> SD[("data/input/stream/D/H/<br/>orders.json, tickets.csv,<br/>ticket_events.json")]
```

**Why the interleaving matters:** new customers/drivers are added to *master* after the day's batch snapshot was taken. Stream orders can then reference IDs the batch never contained, which are **orphans** a downstream integrity check should detect.

### 12.1 Injected data-quality issues

Rates are re-rolled for every generated hour:

| Defect | Rate range | How it appears |
|---|---|---|
| Nulls | 1–5% of rows | Random non-key column set to null |
| Invalid dates | 0.5–2% | Timestamp column becomes `N/A`, `invalid`, or empty |
| Negative amounts | 0.2–1% | Amount/fee column becomes negative |
| Duplicates | 0.5–3% | Rows appended twice |
| Orphan references | 1–3% | `customer_id`, `driver_id`, or `restaurant_id` points at a non-existent id |

### 12.2 CLI reference

| Script | Arguments |
|---|---|
| `generate_master_data.py` | none (seeded with `42`) |
| `generate_batch_data.py` | `--date YYYY-MM-DD` (required) |
| `generate_stream_data.py` | `--date YYYY-MM-DD` `--hour 0-23` (both required) |
| `add_new_customers.py` | `--count N` (required), `--verbose` |
| `add_new_drivers.py` | `--count N` (required), `--verbose` |
| `simulate_day.py` | `--date`, `--hours 8 10 12 ...` (default: 8,10,…,22), `--skip-master`, `--verbose` |

> `simulate_day.py` launches children with the `python` executable, so make sure `python` resolves to your virtual environment.

---

## 13. Inspecting results

Open the database with the DuckDB CLI, Python, or the DuckDB VS Code extension (already configured in `.vscode/settings.json`).

```python
import duckdb
con = duckdb.connect("warehouse/fastfeast.duckdb", read_only=True)

# 1) Where is every file in its lifecycle?
con.sql("""
    SELECT source_table, layer, status, retry_count, error_message, started_at
    FROM etl_file_tracker
    ORDER BY started_at DESC
""").show()

# 2) What kinds of problems are we seeing, and how severe?
con.sql("""
    SELECT source_table, error_category, severity, count(*) AS n
    FROM validation_log
    GROUP BY ALL
    ORDER BY n DESC
""").show()

# 3) Worst columns per table
con.sql("""
    SELECT source_table, column_name, count(*) AS n
    FROM validation_log
    WHERE severity = 'CRITICAL'
    GROUP BY ALL
    ORDER BY n DESC
    LIMIT 20
""").show()

# 4) Quarantined records with their reasons
con.sql("""
    SELECT source, record_idx, quarantine_reason, record_raw
    FROM quarantine
    ORDER BY quarantined_at DESC
    LIMIT 20
""").show()
```

---

## 14.  Warehouse design

`config.yaml` already names the target model: **7 dimensions, 3 facts, SCD Type 2, surrogate keys prefixed `sk_`**, and four schemas (`staging`, `clean`, `warehouse`, `audit`). The diagram below is a *proposal derived from those names*; it is not implemented.

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_ORDERS : "order date"
    DIM_TIME ||--o{ FACT_ORDERS : "order time"
    DIM_CUSTOMERS ||--o{ FACT_ORDERS : sk_customer
    DIM_DRIVERS ||--o{ FACT_ORDERS : sk_driver
    DIM_RESTAURANTS ||--o{ FACT_ORDERS : sk_restaurant
    DIM_REGIONS ||--o{ FACT_ORDERS : sk_region

    FACT_ORDERS ||--o{ FACT_TICKETS : order_id
    DIM_CUSTOMERS ||--o{ FACT_TICKETS : sk_customer
    DIM_AGENTS ||--o{ FACT_TICKETS : sk_agent
    DIM_DATE ||--o{ FACT_TICKETS : "created date"

    FACT_TICKETS ||--o{ FACT_TICKET_EVENTS : ticket_id
    DIM_AGENTS ||--o{ FACT_TICKET_EVENTS : sk_agent
    DIM_DATE ||--o{ FACT_TICKET_EVENTS : "event date"
    DIM_TIME ||--o{ FACT_TICKET_EVENTS : "event time"

    FACT_ORDERS {
        string order_id
        int sk_customer FK
        int sk_driver FK
        int sk_restaurant FK
        int sk_region FK
        float total_amount
        float delivery_fee
        float discount_amount
    }
    FACT_TICKETS {
        string ticket_id
        string order_id FK
        int sk_customer FK
        int sk_agent FK
        float refund_amount
        boolean first_response_breached
        boolean resolution_breached
    }
    FACT_TICKET_EVENTS {
        string event_id
        string ticket_id FK
        int sk_agent FK
        string new_status
    }
    DIM_CUSTOMERS {
        int sk_customer PK
        int customer_id
        date valid_from
        date valid_to
        boolean is_current
    }
```

Design notes already visible in the code:

- **SLA breach flags are meant to be computed in the warehouse**, not in the source data (a comment in the generator says so). Facts carry `sla_*_due_at` and actual timestamps.
- The batch layer produces daily drift in driver, restaurant, and agent metrics, which is exactly the use case SCD2 dimensions are for.
- The `orphan_handling` config proposes `quarantine`, `enrich`, or `drop` strategies for fact rows whose keys are missing from dimensions.

---