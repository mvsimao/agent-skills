---
name: migration-spec-refiner
description: >-
  Orchestrates modern data platform migration refinement using a .py-First + Native Rust Engine +
  Surgical LLM + 1-Subagent-per-Card Parallelism architecture with chained micro-batch queue control
  (<=4 cards), per-repo fcntl.flock mutex, ephemeral per-card sandbox workspaces, and Exit Code 10
  translation pause (or opt-in --auto-llm self-healing via Vertex AI gemini-3.8-flash).
  Features live BigQuery physical inspection of upstreams & targets, AST x Catalog auto-discovery,
  AI/LLM Gateway & file dispatch detection, bifurcated temporal typing, Dataset-Driven DAG scheduling,
  zero-assertion refinement policy, pre-audit auto-healing, BL_00–BL_64 semantic validation,
  37 architectural rules, BigQuery Live Dry-Run with Smart Virtual Target Wrapper, Fast-Track risk
  classification, 5/5 Confidence Scorecard, and Suites S1–S6 PBI publishing with human Refining lock.
---

# ⚙️ Migration Spec Refiner (`.py`-First + Native Rust Engine + Surgical LLM + 1 Subagent/Card)

End-to-end technical refinement orchestrator skill founded on the **`.py`-First + Native Rust Engine + Surgical LLM + 1-Subagent-per-Card Parallelism** paradigm — replacing 10 legacy multi-agent prompt chains with **4 deterministic Python engines**, a **native Rust bridge (`rust_engine_bridge.py`)**, and a self-contained semantic and architectural validation suite (`scripts/validators/`).

```mermaid
flowchart TD
    subgraph PARALLEL["3-Layer Safe Parallelism & Persistent Queue (refine_card_orchestrator.py)"]
        MAESTRO["Maestro Orchestrator\n--enqueue <ids...> | --next | --queue-status | --clear-queue / --keep-queue"] --> QUEUE[("refinement_batch_queue.json\nSession Cache: fcntl.flock + TTL 15-30m")]
        QUEUE --> DISPATCH["Dispatch up to 4 Dedicated Subagents\n(1 Subagent / Card across distinct repos)\nAtomic --next Claim + Per-Repo Mutex (flock)"]
        DISPATCH --> SANDBOX["Ephemeral Per-Card Sandbox (--sandbox-workspace)\n/tmp/df_sandbox/<cid>_<code_name>_<pid>\nInstant node_modules symlink -> Atomic Promotion on Gate 3 Pass"]
    end

    subgraph STAGE1["Stage 1: Rust Engine + Live origin/main SSOT + BQ Inspection + AST Reconciliation"]
        SANDBOX --> S1["resolve_refinement_context.py\n• rust_engine_bridge.py + shared_canonical_resolver.py\n• Regional repos (sam/nam/eur) + Anti-Ghost Multi-Region + hmg -> dev\n• Live BQ inspection of Upstreams AND Targets (schema_drift, is_legacy_incremental)\n• AST x Catalog reconciliation + %run call-graph + multi-project BQ auto-discovery\n• Critical detectors: AI/LLM (ai_query), File Dispatch (CSV/Excel/SFTP), Temporal Policy\n• Dataset-Driven scheduling (dag://dag_<UPSTREAM>) + 6-Pillar Infra & 6-Layer Lineage"]
        S1 --> CTX[("context_locked.json (Immutable Contract)")]
    end

    subgraph STAGE2["Stage 2: Multi-Target Scaffolding, Zero Assertions, Dynamic YAML & Surgical Prompt"]
        CTX --> S2["scaffold_dataform_and_review.py\n• includes/utils.js projectId(acronym)\n• 01_sources/*.sqlx strictly for external tables (in-repo uses ${ref('table')})\n• 03_silver/04_gold: partitionBy, updatePartitionFilter, columns, dual Controller tags\n• Zero Assertions Policy during refinement (no broken 05_assertions)\n• 06_legacy_contracts/<domain>/vw_<table>.sqlx (1-Shot 1:1 Contract Views)\n• dags/<region>/<dag_id>.yaml + workflow_settings.yaml (params:/vars: + JS ternary)"]
        S2 --> DETECT{"Contains [PENDING_LLM_TRANSLATION]\nor SELECT *?"}
    end

    subgraph SURGICAL["Exit Code 10 Anti-Skip Lock OR Opt-In --auto-llm Self-Healing Loop"]
        DETECT -->|Yes - Default| PROMPT["Generate *_surgical_llm_prompt.md\n(Legacy Code + %run + live_bq_schema + Drift + AI/Dispatch/Temporal/Pruning Guards)"]
        PROMPT --> PAUSE["🛑 Exit Code 10 (AWAITING_LLM_SQLX)\nDedicated card subagent performs surgical SQL translation (~3k-5k tokens)"]
        DETECT -->|Yes - Opt-In --auto-llm| AUTO["gemini-3.8-flash (Vertex AI global, temp=0.1)\nClosed Self-Healing Loop (up to 3 retries) + Deterministic SSOT Re-Lock"]
    end

    subgraph STAGE3["Stage 3: Purge + Auto-Healing + BL_00–BL_64 + Live Dry-Run + 5/5 Scorecard"]
        PAUSE & AUTO & DETECT -->|Ready| S3["validate_refinement_gate.py"]
        S3 --> PURGE["_purge_forbidden_legacy_dataform_files\n(05_data_migration, 00_ddl, broken assertions, duplicate in-repo 01_sources)"]
        PURGE --> HEAL["_auto_heal_sqlx_before_audit (Balanced-Brace Parser)\nMerges configs, utils.projectId(), 2-arg ref(), partitionBy/updatePartitionFilter, JSON ['[]']"]
        HEAL --> BL["validators/business_logic_validator.py (BL_00–BL_64)\n+ unified_gate_linter_bridge + view_and_tag_guard + semantic_smoke_probe\n+ 37 Architectural Rules + contract_test.py + dataform compile --json"]
        BL --> DRYRUN["BigQuery Live Dry-Run (dryRun: True, 0 bytes)\nSmart Virtual Target Subquery Wrapper (${self()} & new views)\nAudits snake_case, column parity & live target type drift"]
        DRYRUN --> SCORE["5/5 Confidence Scorecard + Fast-Track Risk Classifier\n(fast-track | fast-track-pending | complex-review) + 98+ Regression Tests"]
    end

    subgraph STAGE4["Stage 4: Parity by Construction, Suites S1–S6 & Human Refining Lock"]
        SCORE --> S4["build_and_publish_pbi.py\n• Section 1 & 3.3 from identical in-memory canonical list\n• Suites S1–S6 (test_pbi_consistency.py) + Pre-Wave preservation\n• Persists *_ready_confidence_report.json\n• Governance Lock: ALWAYS remains in Refining (tag Refined + risk tag)\n• Topological links (Predecessor -> Successor) + Atomic telemetry (flock)"]
        S4 --> PR_CHECK{"Maestro --open-pr / --upstream-checker?"}
        PR_CHECK -->|Yes| GIT_PR["Clean branch from origin/main, strict batch staging,\nrestore original HEAD in try...finally & open consolidated PR"]
    end
```

---

## 🏛️ Queue Control, 3-Layer Safe Parallelism & Self-Healing Loop

### Chained Queue & Safe Parallelism (`refine_card_orchestrator.py`)
- **Two-Stage Execution & Batch Queue:** Supports `--phase pre-llm` and `--phase post-llm`, batch queueing (`--enqueue <ids...>`, `--next`, `--queue-status`, `--clear-queue` / `--keep-queue`) with controlled concurrency (`--max-active 1` to `4`), plus integrated `--upstream-checker` (runs lineage audit immediately after Stage 4) and `--open-pr` (branches cleanly from `origin/main`, stages strictly batch artifacts, preserves/restores original `HEAD` inside `try ... finally`, and opens/updates a consolidated Pull Request).
- **3-Layer Safe Parallelism (Maestro + 1 Subagent per Card):**
  1. **1 Dedicated Subagent per Card (up to 4 in parallel):** The Maestro initializes the queue and dispatches up to 4 concurrent subagents for cards targeting distinct repositories; each subagent executes Stages 1–4 (including surgical `.sqlx` translation) in parallel, with a single consolidated PR closed by the Maestro at batch completion.
  2. **Atomic Claim on `--next` + Per-Repository Mutex (`fcntl.flock`):** Protects selection of the next `QUEUED` card and prevents write collisions between two cards sharing a Dataform repository (hardened against `flock` self-deadlock).
  3. **Ephemeral Per-Card Sandbox (`--sandbox-workspace`, enabled by default):** Each card compiles inside its own isolated directory (`/tmp/df_sandbox/<cid>_<code_name>_<pid>`) with an instant `node_modules` symlink, atomically promoting only its validated artifacts upon passing Gate 3.
- **Anti-Skip Translation Lock (`Exit Code 10 — AWAITING_LLM_SQLX`) & Opt-In `--auto-llm` / `--self-heal-llm` (Wave 3):**
  - By default (`--auto-llm` opt-in), pauses after Stage 2 so the card's dedicated subagent performs surgical SQL translation, blocking new cards in the same slot while translations remain pending.
  - When `--auto-llm` is enabled, invokes `gemini-3.8-flash` on Vertex AI (global endpoint, `temperature=0.1`) in a closed self-healing loop of up to 3 iterations fed back with exact Dataform compiler tracebacks, BigQuery Live Dry-Run errors, and `BL_00–BL_64` violations, deterministically reapplying SSOT coordinate scaffolding after each iteration to prevent hallucinations in `config {}` or `01_sources`.
- **Session Cache Auto-Reset:** Automatically clears previous queues and temporary caches when starting a new batch (`--clear-queue` default, preservable via `--keep-queue`), maintaining a **Safe Session Cache (`fcntl.flock`, TTL 15–30 min for positive `READY` results only)** across phases of the same batch.

---

## ⚙️ The 4 Deterministic Stages + Surgical Pause

### Stage 1: Rust Engine + Live `origin/main` SSOT Lock + Live BQ Inspection + AST Reconciliation (`resolve_refinement_context.py`)
- **Native Rust Engine & Unified Declarative Catalog:** Syncs with `origin/main` and runs the native Rust bridge (`rust_engine_bridge.py`, enabled by default) + unified declarative catalog (`shared_canonical_resolver.py`) to resolve regional repositories (`sam`/`nam`/`eur`), sovereign region lock (**Anti-Ghost Multi-Region**, locking to a single region when no physical multi-region evidence exists), homologation protection (`hmg -> dev`), universal view canonization (`vw*`), mandatory raw-to-`silver_*` promotion, domain table family consolidation, helper function redirection, anti-self-dependency lock, duplicate-source lock, and 1-part token lock.
- **Live Physical BigQuery Inspection of Upstreams AND Targets + Drift Detection (Wave 1 & Backfill Protection):** Queries BigQuery REST API for real physical schemas (`live_bq_schema`), physical partitions (`live_partition_field`, `require_partition_filter`), and clustering of all upstream tables **and** target tables (`locked_targets`: `live_bq_exists`, `live_bq_num_rows`, `live_bq_schema`), overriding stale static partitions, computing structural drift (`schema_drift_missing_in_bq`), and detecting legacy incremental writes (`is_legacy_incremental`).
- **AST x Catalog Reconciliation & Multi-Project/Cell BigQuery Auto-Discovery (Wave 2):** Scans legacy AST/Regex, full `%run` call-graph (`imported_libraries_code`), and local Python modules to detect auxiliary join tables omitted from static catalogs (`ast_reconciliation`), auto-discovering physical coordinates across target and sibling projects (or recording `unmapped_blocking` if nonexistent).
- **Specialized Critical Pattern Detectors:**
  - **AI/LLM Patterns (`detect_ai_ml_patterns`):** Locks `ai_ml_detected` in `context_locked.json` when legacy code invokes `ai_query(...)` or external completions.
  - **File Dispatch / Multi-Output Egress (`detect_file_dispatch_patterns` & `BL_19`):** Detects email/excel/csv/sftp channels, multiple outputs/tabs (`to_csv`, `to_excel`, `sheet_name`), dynamic loops, filter widgets (`dbutils.widgets` / `getArgument`), and derives target table names from each exported file's real stem (including generating Cloud Run Job + External Table specs for SFTP CSV ingestions).
  - **Bifurcated Temporal Type Policy (`resolve_target_temporal_type_policy`):** Deterministically selects `STRICT_1TO1_LEGACY` (`TIMESTAMP -> TIMESTAMP` / `DATETIME -> DATETIME` for shared projects and file-dispatch connectors) or `PREFER_DATETIME_SILVER` (`TIMESTAMP -> DATETIME` in local timezone for analytical/BI domains).
  - **Dataset-Driven Scheduling:** Automatically resolves `schedule_datasets: ["dag://dag_<UPSTREAM_PIPELINE_ID>"]` when a matching-cadence batch upstream DAG exists (ignoring streaming, Google Sheets/External Tables/Seeds, and incompatible frequencies).
- **Pre-Flight & Immutable Contract:** Filters discarded targets (`discarded_by`) and non-table egress endpoints (`EMAIL`, `SFTP`, `WEBHOOK`, `DATA_APPLICATION_API`), executes 6-pillar infra & 6-layer upstream lineage checks, and persists `context_locked.json`.

---

### Stage 2: Multi-Target Scaffolding, Zero Assertions Policy, Dynamic DAG YAML & Surgical Prompt (`scaffold_dataform_and_review.py`)
Ensures `projectId(acronym)` in `includes/utils.js` and deterministically scaffolds artifacts for all card destinations (`ctx["targets"]` — native Multi-Target, Multi-Region `BL_35`, and multi-DataFrame/tab consolidation):
1. **`definitions/01_sources/*.sqlx`:** Created strictly for tables **external** to the Dataform repository (dispensing and removing declarations for models generated in the same repo, which must use `${ref("table")}`); reuses existing declarations without duplication and injects `database: utils.projectId("<acronym>")` for 100% of cross-project upstreams.
2. **`definitions/03_silver/<domain>/<table>.sqlx` (or `04_gold`):** Injects `bigquery: { partitionBy: "..." }`, `updatePartitionFilter`, and column descriptions (`columns: {}`) in `config {}`; preserves incremental load semantics (`type: "incremental"` + `uniqueKey`/`pre_operations`); injects dual tags in Controller DAGs (`pipeline:<slug>` + individual table tag for granular UI reprocessing); references external sources via `${ref("schema", "table")}` (2 arguments); normalizes columns to `snake_case` without corrupting `GROUP BY`.
3. **Zero Assertions Policy during Refinement:** Disables automatic generation of `definitions/05_assertions/assert_unique_*.sqlx` during refinement (eliminating grain and typing false positives), keeping only core models and contract views.
4. **`definitions/06_legacy_contracts/<domain>/vw_<table>.sqlx` (1-Shot Contract Views):** Mandatory legacy contract view projecting original aliases 1:1 (`PascalCase`/`camelCase`, accented/spaced identifiers in backticks, exact column order, zero extra technical columns) for full backward compatibility.
5. **`dags/<region>/<dag_id>.yaml` & `workflow_settings.yaml`:** Generated from the canonical Airflow DAG Factory template (supporting Dataform, Dataflow `JdbcToBigQuery`, and Cloud Run Jobs), with Dataset-Driven scheduling (`schedule: ["dag://dag_<UPSTREAM_PIPELINE_ID>"]`), coherent `runner_options.project_id` and `service_account_email` in Data Application (`-a-*`) projects, and **Dynamic Parameters (`params:` + `vars:`)**: declares `params:` (`start_date`, `end_date`, business filters) at YAML root, passes via `{% raw %}{{ params.start_date or '' }}{% endraw %}`, declares `""` defaults in `workflow_settings.yaml`, and uses JS ternary expressions in `.sqlx` (`${dataform.projectConfig.vars.start_date ? ... : ...}`), making `.sqlx` the sole owner of the default window.
- **Mandatory Pause & Surgical Prompt (`*_surgical_llm_prompt.md`):** If any `.sqlx` contains `[PENDING_LLM_TRANSLATION]` or `SELECT *`, generates a surgical prompt containing full legacy code, `%run` libraries, real physical BigQuery upstream schemas (`live_bq_schema`), `require_partition_filter`, `schema_drift_missing_in_bq` alerts, AI/LLM Proxy Gateway & file dispatch warnings, bifurcated temporal policy, alias-scoped Partition Pruning (`D - 1`), explicit timezone conversion (`DATETIME(..., '<Timezone_Local>')`), and JSON array guard (`['[]']`), pausing with **Exit Code 10**.

---

### Stage 3: Purge + Auto-Healing + `BL_00–BL_64` + 37 Rules + Live Dry-Run + Fast-Track + 5/5 Scorecard (`validate_refinement_gate.py`)
- **Forbidden Legacy Artifact Purge (`_purge_forbidden_legacy_dataform_files`):** Removes and blocks manual backfill scripts (`05_data_migration/backfill_*.sqlx`), standalone DDLs (`00_ddl/create_*.sqlx`), remaining broken assertions, duplicate in-repo `01_sources/` declarations (`[DUPLICATE_SOURCE_DECLARATION]`), and nested duplicate subdirectories.
- **Pre-Audit Structural Auto-Healing (`_auto_heal_sqlx_before_audit`):** Balanced-brace parser curing deviations prior to audit: strips comments before `config {}`, merges duplicate `config {}` blocks, converts hardcoded `database:` to `utils.projectId()`, restores `schema:`/`name:` against `context_locked.json`, injects missing `tags`/`partitionBy`/`updatePartitionFilter`, expands 1-arg `${ref("table")}` to 2-arg when external, fixes invalid `GROUP BY ... AS`, strips redundant aliases (`col AS col`) in contract views, and heals empty JSON array serializations (`['[]']`).
- **Semantic Business Logic Validator (`validators/business_logic_validator.py` — Rules `BL_00` to `BL_64`) + Specialized Bridges (`unified_gate_linter_bridge.py`, `view_and_tag_guard.py`, `semantic_smoke_probe.py`):**
  - **Completeness, Incremental Loads & Backfill Protection (`BL_00–BL_01`, `BL_33`, `BL_42–BL_44`, `BL_50–BL_51`):** Ensures `.sqlx` coverage for 100% of multi-target outputs (`[BL_0_MISSING_TARGET_SQLX]`), blocks `type: "table"` (`CREATE OR REPLACE TABLE`) when populated BigQuery history exists, `requires_backfill=True`, or short rolling windows apply (`[BACKFILL_DATA_LOSS_TABLE_TYPE_GUARD]`, `[BL_01_ROLLING_WINDOW_TABLE_WIPES_HISTORY]`), enforces `uniqueKey`/`updatePartitionFilter`/`pre_operations` with `${when(incremental(), ...)}`, and validates upsert, insert-new-only (`NOT EXISTS`), delete-from-target, and TTL/retention (`BL_50`).
  - **Partition Pruning, Performance & Timezone (`BL_10`, `BL_16–BL_18`, `BL_54`, `BL_58`, `BL_63–BL_64`):** Audits alias-scoped Partition Pruning on massive tables (+5B rows) with `D - 1` UTC-to-local margin (`[PARTITION_PRUNING_UTC_OFFSET_GUARD]`, `[BL_17_UNPRUNED_MASSIVE_TABLE_SCAN]`), blocks duplicate `UNION ALL` across homonymous source variants (`[BL_16_DUPLICATE_UPSTREAM_UNION_ALL]`), prevents broken partition pushdown in staging views (`[BL_10_STAGING_VIEW_PARTITION_PUSHDOWN_BLOCKED]`), enforces whitespace/newline normalization before JSON parsing for SHA-256 parity (`[BL_17_JSON_WHITESPACE_NORMALIZATION_GUARD]`), detects Spark vs. BigQuery `GROUP BY` alias shadowing (`[BL_18_GROUP_BY_PARSED_ALIAS_SHADOWING]`), prohibits legacy `COALESCE(NULLIF(...))` date variables (`[BL_58_LEGACY_COALESCE_NULLIF_DATE_VARS_GUARD]`), blocks double timezone shifts (`[BL_63_DOUBLE_TIMEZONE_SHIFT_GUARD]`), and protects monthly filters from invalid daily lookbacks (`[BL_64_MONTHLY_ANO_MES_DAILY_LOOKBACK_GUARD]`).
  - **AI/LLM Gateway, File Dispatch, Contract Parity & Bifurcated Typing (`BL_11`, `BL_14–BL_15`, `BL_19`, `BL_26–BL_29`, `BL_34`, `BL_49`, `BL_52–BL_53`):** Requires the LLM Proxy Gateway whenever legacy code uses `ai_query` (`[AI_QUERY_GATEWAY_PARITY_GUARD]`), prohibiting static-rule replacements; validates 1:1 tables/views for multi-CSV/Excel file dispatch (`BL_19`, `BL_26`, `BL_29`), widget filters (`BL_11`), JSON/millisecond serialization accuracy, column order/count in `06_legacy_contracts/` (blocking `SELECT *`, truncation, and extra technical columns), and enforces the bifurcated `TIMESTAMP` vs `DATETIME` policy (`STRICT_1TO1_LEGACY` vs `PREFER_DATETIME_SILVER`).
  - **Architectural Governance, Multi-Region & Anti-Hallucination (`BL_32`, `BL_35–BL_40`, `BL_60–BL_62`):** Blocks non-existent Git repositories (`BL_32`), enforces complete regional multi-tenancy (`BL_35`), blocks `ARRAY` in `DISTINCT`/`GROUP BY` and non-deterministic aggregations (`BL_36–BL_38`), ensures executor project/SA coherence across sibling targets (`BL_60`), blocks hallucinated deduplication (`BL_61`), and validates literal tenant/workspace filter parity (`BL_62`).
- **Anti-Boilerplate, Contract Tests, 37 Rules & Real Compilation:** Rejects placeholders/`SELECT *` (`[ANTI_BOILERPLATE_GUARD]`), runs `validators/contract_test.py`, validates the 37 architectural rules (`validators/test_architect_consistency.py`), runs real `dataform compile --json` (`[DATAFORM_COMPILE_ERROR]`), and audits 4x4 parity + unmapped AST reads (`[AST_UNMAPPED_UPSTREAM_GUARD]` — Wave 2).
- **BigQuery Live Dry-Run over Compiled Graph (`run_bigquery_live_dry_run` — Wave 1):** Submits compiled SQL for every target table and contract view with `dryRun: True` (zero bytes billed), using a **Smart Virtual Target Subquery Wrapper** (`LIMIT 0` virtual subqueries from compiled SQL or `config.columns`) to validate unmaterialized `type: "incremental"` models referencing `${self()}` and new `06_legacy_contracts` views. Inspects `statistics.query.schema.fields` to enforce `[BIGQUERY_DRY_RUN_ERROR]`, `[DRY_RUN_OUTPUT_SNAKE_CASE_GUARD]`, `[DRY_RUN_OUTPUT_COLUMNS_PARITY_GUARD]`, and `[LIVE_TARGET_SCHEMA_TYPE_DRIFT_GUARD]`.
- **5/5 Confidence Scorecard (`compute_ready_confidence_gate` — Wave 3) & Fast-Track Risk Classification (`validators/fast_track_validator.py`):**
  - Scores 5 objective gates simultaneously: (1) Clean Dataform compilation, (2) 100% BigQuery Live Dry-Run pass, (3) Strict Dry-Run output column parity & `snake_case`, (4) Zero semantic (`BL_00–BL_64`), architectural (37 rules), or contract failures, and (5) 100% AST-read tables reconciled and active in BigQuery.
  - Deterministically classifies cards as `fast-track` (low risk, categories A–D), `fast-track-pending`, or `complex-review` (AI/LLM, file dispatch, complex logic), emitting `unit_test_report_*.md` only after full approval.
- **Continuous Regression Gate (RCA ➔ Test):** Every skill evolution or incident fix adds a reproducible unit test to the regression suite (**98+ regression tests**) executed automatically before any PR.

---

### Stage 4: Parity by Construction, Suites S1–S6, 5/5 Report & Human Refining Lock (`build_and_publish_pbi.py`)
- **Parity by Construction:** Generates Section 1 and Section 3.3 from the identical in-memory canonical list, Section 3 directly from the infrastructure auditor, and Section 4.1 with clickable links to all generated `.sqlx` and canonical DAG YAMLs, preserving Pre-Wave sections without truncation.
- **Suites S1–S6:** Executes `validators/test_pbi_consistency.py`.
- **5/5 Confidence Report & Human Governance Lock in `Refining` (Wave 3):** Persists `output/refinement_context/<CARD_ID>_ready_confidence_report.json` (including 5/5 Scorecard and Fast-Track risk classification) and embeds it in the test report. Even at 5/5 confidence, never auto-moves the card to `Ready` — keeps it strictly in **`Refining`** with tag **`Refined`** + routing tag (`fast-track`, `fast-track-pending`, or `complex-review`) for final human engineering approval.
- **Topological Linking & Atomic Telemetry:** On `--publish-ado`, creates dependency links in exact topological direction (`Hierarchy-Forward` / `Predecessor -> Successor`) and persists performance, accuracy, and token telemetry atomically (`flock` / `tempfile` + `os.replace`).

---

## 🛠️ CLI Execution & Usage

### 1. Enqueue and Run Pre-LLM Phase (Parallel Micro-Batch `<=4` Cards with Ephemeral Sandbox)
```bash
python3 skills/migration-spec-refiner/scripts/refine_card_orchestrator.py \
  --enqueue MIG-101 MIG-102 MIG-103 MIG-104 \
  --max-active 4 \
  --phase pre-llm
```

### 2. Resume Post-LLM Phase (Purge + Auto-Heal + `BL_00–BL_64` + Live Dry-Run + 5/5 Scorecard + PR)
```bash
python3 skills/migration-spec-refiner/scripts/refine_card_orchestrator.py \
  --phase post-llm \
  --upstream-checker \
  --open-pr
```

### 3. Opt-In Closed Self-Healing Loop via Vertex AI `gemini-3.8-flash`
```bash
python3 skills/migration-spec-refiner/scripts/refine_card_orchestrator.py \
  --enqueue MIG-205 \
  --auto-llm \
  --self-heal-llm
```

### 4. Standalone Single-Card Refinement
```bash
python3 skills/migration-spec-refiner/scripts/refiner_pipeline.py \
  --ticket-id MIG-502 \
  --output-dir /tmp/refined_mig_502
```
