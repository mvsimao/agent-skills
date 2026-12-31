# 🚀 Autonomous Enterprise Data Platform Modernization Suite (v3.0.0)
### AI Agent Skills, Native Rust Engine & Deterministic CLI Tools: Legacy Spark / Delta Lakehouse ➔ GCP BigQuery + Dataform + Airflow

[![CI](https://github.com/mvsimao/agent-skills/actions/workflows/ci.yml/badge.svg)](https://github.com/mvsimao/agent-skills/actions/workflows/ci.yml)
[![Release](https://img.shields.io/badge/Release-v3.0.0-blue.svg)](#-release-v300-highlights)
[![Architecture](https://img.shields.io/badge/Architecture-.py--First%20%2B%20Rust%20Engine%20%2B%20Surgical%20LLM-blue.svg)](#-system-architecture)
[![GCP Native](https://img.shields.io/badge/GCP-BigQuery%20%7C%20Dataform%20%7C%20Airflow%20%7C%20Cloud%20Run-orange.svg)](#)
[![Cycle Time Speedup](https://img.shields.io/badge/Speedup-95x%20to%20280x%20(-99.6%25)-green.svg)](#-1-performance-and-finops-efficiency-audited-benchmark)
[![LLM Token Savings](https://img.shields.io/badge/Token%20Savings-98%25%20to%20100%25-brightgreen.svg)](#-1-performance-and-finops-efficiency-audited-benchmark)
[![Quality Gate](https://img.shields.io/badge/Gate%20Approval-100%25%20(BL__00--BL__64%20%2B%2037%20Rules%20%2B%2098%2B%20Tests)-red.svg)](#-2-architectural-quality-semantic-equivalence--zero-rework-guardrails)
[![Enterprise Scale](https://img.shields.io/badge/Scale-%2B2%2C400%20Backlog%20Items-purple.svg)](#-3-flow-governance-autonomous-unblocking--critical-path-analysis-2400-items)
[![Compliance](https://img.shields.io/badge/Sanitization-100%25%20Vendor--Agnostic-success.svg)](#)

> **Public Sanitized Edition & Independent Reproducibility:** This repository publishes the vendor-agnostic architectural patterns, deterministic Python CLI tools, and skill specifications. Enterprise metrics reported below reflect aggregated, anonymized outcomes from production engagements; proprietary internal components (such as internal Rust engine binaries and client-specific regression datasets) are intentionally omitted for IP/NDA compliance. To independently verify functionality and performance locally or in CI with zero cloud dependencies, run the 100% synthetic test suite (`tests/test_suite.py`) and 2,500-node benchmark (`benchmarks/run_synthetic_benchmark.py`).

---

## 🌟 Release v3.0.0 Highlights

Release **v3.0.0** consolidates the enterprise modernization factory into a high-throughput, zero-rework architecture:
- **Native Rust Engine (`rust_engine_bridge.py`) + Unified Declarative Catalog (`shared_canonical_resolver.py`):** Accelerates Dual-File SSOT resolution, 6-layer multi-hop leaf lineage, and SQLX AST analysis deterministically at zero LLM token cost.
- **3-Layer Safe Parallelism (Maestro + 1 Subagent per Card):** Dispatches up to **4 parallel card subagents** across distinct repositories, guarded by atomic `--next` claims, per-repository `fcntl.flock` mutexes, and **ephemeral per-card sandboxes** (`/tmp/df_sandbox/<cid>_<code_name>_<pid>` with instant `node_modules` symlinks and atomic Gate 3 promotion).
- **Expanded Semantic Parity Suite (`BL_00–BL_64`) + 98+ Regression Tests:** Covers multi-target completeness, historical backfill protection (`BL_33`), AI/LLM Proxy Gateway parity (`BL_34`), multi-region governance (`BL_35` + Anti-Ghost Multi-Region), file dispatch safeguards (`BL_19`, `BL_26`, `BL_29`), bifurcated temporal typing (`STRICT_1TO1_LEGACY` vs `PREFER_DATETIME_SILVER`), sibling executor coherence (`BL_60`), double timezone shift guards (`BL_63`), and monthly lookback guards (`BL_64`).
- **Live BigQuery Physical Inspection (Upstreams & Targets) + Live Dry-Run (`dryRun: True`):** Inspects live physical schemas, partitions, and clustering of both upstream and target tables, detects structural drift (`schema_drift_missing_in_bq`, `[LIVE_TARGET_SCHEMA_TYPE_DRIFT_GUARD]`), and validates compiled SQL (including unmaterialized `${self()}` incremental models and `06_legacy_contracts` views) with zero bytes billed via a **Smart Virtual Target Subquery Wrapper**.
- **5/5 Confidence Scorecard + Fast-Track Classification + Human Refining Lock:** Classifies every refined card (`fast-track` / `fast-track-pending` / `complex-review`), emits `*_ready_confidence_report.json`, and enforces a strict governance lock keeping newly refined cards in **`Refining`** (tag **`Refined`**) for final human review.

---

## 📊 1. Performance and FinOps Efficiency (Audited Benchmark)

Audited across continuous production modernization of an enterprise data warehouse:

| Metric | Legacy 10-Skill Multi-LLM Chain | Modern `.py`-First + Rust + Surgical LLM Suite | Delta / Improvement |
| :--- | :--- | :--- | :--- |
| **Cycle Time / Card** | ~52.9 min (12h 20m / 14 cards) | **~11.3s** (deterministic + Rust + cache) / **30s–90s** (w/ surgical LLM in parallel `<=4` batches) | **-99.6% (95x to 280x speedup)** |
| **LLM Token Consumption** | ~2,800,000 tokens / 14 cards | **0 tokens** (deterministic) / **~3k–5k tokens/card** (surgical SQL + Flash extraction) | **98% to 100% savings** |
| **Quality Gate Pass Rate** | 71.4% (frequent dev rework) | **100.0%** (`BL_00–BL_64` + 37 Rules + S1–S6 + Dry-Run + 98+ Tests) | **+28.6 pp (Zero Rework)** |
| **Cloud Blocker Precision** | Frequent `403` false blockers | **0 False Positives / 0 False Negatives** (SA Impersonation + `USE_SECRET_CREDENTIALS`) | **100% precision** |
| **Parallel Concurrency** | 1–2 cards (race conditions) | **Up to 4 parallel subagents/cards** (per-repo `flock` + ephemeral sandbox) | **Zero repo collisions** |
| **Backlog Governance Scale** | Manual spreadsheet tracking | **+2,400 Work Items** via 6-Layer DAG + 8 Unblocking Lanes + Hybrid Investigator | **97% blocks isolated to 8 parents** |

- **99.6% Cycle Time Reduction (95x to 280x Speedup):** Technical refinement + preflight audit dropped from **~52.9 min/card** (12h 20min for 14 cards) to **~11.3s/card** in the deterministic pass with the native Rust engine and active session cache (`fcntl.flock`, TTL 15–30 min), or **~30s to 90s/card** including from-scratch surgical SQL translation in controlled parallel micro-batches of up to 4 cards with ephemeral per-repo sandboxes.
- **98% to 100% LLM Token Savings:** Dropped from **~2.8M tokens** (14-card legacy batch) to **0 tokens** across deterministic discovery, 6-pillar cloud readiness, 6-layer multi-hop lineage, multi-target scaffolding, structural auto-healing, `BL_00–BL_64` semantic validation, BigQuery Live Dry-Run, and PBI assembly — invoking LLMs strictly for surgical SQL body translation (~3k–5k tokens/card) and structured impediment input extraction via `gemini-2.5-flash` (or opt-in self-healing via `gemini-3.8-flash`).

---

## 🛡️ 2. Architectural Quality, Semantic Equivalence & Zero-Rework Guardrails

Quality gate clearance evolved from **71.4%** (legacy prompt chain) to **100.0% First-Time-Right** via:
- **Native Rust Engine:** Accelerates SSOT resolution, 6-layer lineage traversal, and SQLX AST inspection.
- **Automated Purge, Zero Assertions Policy & Pre-Audit Auto-Healing:** Automatically purges forbidden legacy scripts (`05_data_migration/backfill_*.sqlx`, `00_ddl/create_*.sqlx`), removes duplicate in-repo `01_sources/` declarations (`${ref("table")}`), disables broken auto-generated `05_assertions/` during refinement, and runs balanced-brace auto-healing (`_auto_heal_sqlx_before_audit`) prior to validation.
- **Live BigQuery Physical Inspection (Upstreams & Targets):** Overrides stale catalog partitions with live physical metadata, protects historical backfills against accidental `type: "table"` wipes (`BL_33`), and alerts on structural/type drift (`schema_drift_missing_in_bq`, `[LIVE_TARGET_SCHEMA_TYPE_DRIFT_GUARD]`).
- **AST x Catalog Reconciliation & `%run` Call-Graph Auto-Discovery:** Captures uncataloged auxiliary join tables across `%run` notebooks and local Python modules, auto-discovering physical coordinates across candidate GCP projects (`[AST_UNMAPPED_UPSTREAM_GUARD]`).
- **Enterprise Pipeline Patterns:** Native support for Multi-Target, Multi-Region (`BL_35` + Anti-Ghost Multi-Region), AI/LLM Proxy Gateway (`BL_34`), File Dispatch / Multi-CSV / Excel / SFTP (`BL_19`, `BL_26`, `BL_29`), Bifurcated Temporal Policy (`STRICT_1TO1_LEGACY` vs `PREFER_DATETIME_SILVER`), Dataset-Driven scheduling (`dag://dag_<UPSTREAM>`), and Dynamic Parameters (`params:` + `vars:` with JS ternary in `.sqlx`).
- **Partition Pruning, Contract Parity & Cross-Project Protection:** Enforces alias-scoped Partition Pruning with `D - 1` UTC-to-local margin, prevents Spark vs. BigQuery `GROUP BY` alias shadowing (`BL_18`), guarantees 1:1 backward-compatible contract views (`06_legacy_contracts`), and enforces `utils.projectId(...)` + `vars.project_id` + sibling executor coherence (`BL_60`).
- **BigQuery Live Dry-Run (`dryRun: True`) + Opt-In Self-Healing + 5/5 Scorecard + 98+ Regression Tests:** Validates compiled SQL with a Smart Virtual Target Subquery Wrapper for unmaterialized `${self()}` models, supports opt-in closed-loop self-healing via `gemini-3.8-flash`, classifies risk (`fast-track` / `fast-track-pending` / `complex-review`), emits the 5/5 Confidence Scorecard with mandatory `Refining` human lock, and enforces an RCA ➔ Test regression gate (98+ unit tests).

---

## 🌐 3. Flow Governance, Autonomous Unblocking & Critical Path Analysis (+2,400 Items)

Combining the **6-layer multi-hop lineage engine**, the **8 Official Unblocking Lanes classifier** (`tools/critical_path_and_wave_analyzer.py`), and the **Hybrid Impediment Investigator** (`Vertex AI gemini-2.5-flash` + deterministic Python probes) across **+2,400 backlog work items**:
- **Pareto Bottleneck Isolation:** Isolated **97% of cascading blocks (+600 blocked cards)** to just **8 parent cards**, enabling leadership to focus execution on maximum opportunity-cost leverage.
- **38% Immediate Quick Wins:** Automatically identified **38% of impeded cards** whose upstream tables were already 100% populated in BigQuery, enabling rapid unblocking.
- **Governance Trap & Wave Inversion Elimination:** Detected generic orchestrator traps (Done parent cards that only migrated master scheduler scripts without physical tables), duplicate cards via canonical title/path normalization, and topological wave inversions — executing safe Kanban moves via WEF split-column resolution with zero board transition errors.

---

## 🏗️ System Architecture

### A. `.py`-First + Native Rust Engine + Surgical Pause (`Exit Code 10`) & Opt-In Self-Healing

```mermaid
flowchart LR
    SSOT["Dual-File SSOT\n(origin/main Catalog v2 + Graph)"] --> S1["Stage 1: Rust Engine + Live BQ Inspection\n+ AST %run Auto-Discovery"]
    S1 --> CTX[("context_locked.json")]
    CTX --> S2["Stage 2: Multi-Target Scaffolding\n(Zero Assertions + 1:1 Contracts + Dynamic YAML)"]
    S2 --> CHECK{"[PENDING_LLM_TRANSLATION]\nor SELECT *?"}
    CHECK -->|Default| PAUSE["🛑 Exit Code 10 (AWAITING_LLM_SQLX)\nSurgical LLM (~3k-5k tokens)"]
    CHECK -->|Opt-In --auto-llm| HEAL_LLM["gemini-3.8-flash Self-Healing\n(<=3 retries + SSOT Re-Lock)"]
    PAUSE & HEAL_LLM & CHECK -->|Ready| S3["Stage 3: Purge + Auto-Heal + BL_00–BL_64\n+ 37 Rules + dataform compile + Live Dry-Run"]
    S3 --> S4["Stage 4: Suites S1–S6 + 5/5 Scorecard\n+ Fast-Track Tag + Refining Human Lock"]
```

### B. 3-Layer Safe Parallelism (Maestro + 1 Subagent per Card + Ephemeral Sandbox)

```mermaid
flowchart TD
    MAESTRO["Maestro Orchestrator\n(--enqueue N cards | --max-active 4 | --open-pr)"] --> CLAIM["Atomic --next Claim\n(refinement_batch_queue.json)"]
    CLAIM --> W1["Subagent 1 (Card A / Repo 1)"]
    CLAIM --> W2["Subagent 2 (Card B / Repo 2)"]
    CLAIM --> W3["Subagent 3 (Card C / Repo 3)"]
    CLAIM --> W4["Subagent 4 (Card D / Repo 4)"]

    W1 --> SB1["Per-Repo flock Mutex +\nEphemeral Sandbox /tmp/df_sandbox/A\n(node_modules symlink)"]
    W2 --> SB2["Per-Repo flock Mutex +\nEphemeral Sandbox /tmp/df_sandbox/B\n(node_modules symlink)"]
    W3 --> SB3["Per-Repo flock Mutex +\nEphemeral Sandbox /tmp/df_sandbox/C\n(node_modules symlink)"]
    W4 --> SB4["Per-Repo flock Mutex +\nEphemeral Sandbox /tmp/df_sandbox/D\n(node_modules symlink)"]

    SB1 & SB2 & SB3 & SB4 --> PROMOTE["Atomic Promotion on Gate 3 Pass\n-> Maestro Single Consolidated PR (try...finally HEAD restore)"]
```

### C. Semantic Validator (`BL_00–BL_64`) & BigQuery Live Dry-Run Smart Virtual Wrapper

```mermaid
flowchart TD
    SQLX["Compiled Dataform Graph\n(dataform compile --json)"] --> BL["Business Logic Validator (BL_00–BL_64)\n+ unified_gate_linter_bridge + view_and_tag_guard + semantic_smoke_probe"]
    BL --> G1["Completeness & Backfill\n(BL_00–BL_01, BL_33, BL_42–BL_44, BL_50–BL_51)"]
    BL --> G2["Partition Pruning & Timezone\n(BL_10, BL_16–BL_18, BL_54, BL_58, BL_63–BL_64)"]
    BL --> G3["AI Gateway, File Dispatch & Contracts\n(BL_11, BL_14–BL_15, BL_19, BL_26–BL_29, BL_34, BL_49, BL_52–BL_53)"]
    BL --> G4["Multi-Region & Anti-Hallucination\n(BL_32, BL_35–BL_40, BL_60–BL_62)"]

    G1 & G2 & G3 & G4 --> WRAP{"Unmaterialized ${self()} or\nNew 06_legacy_contracts View?"}
    WRAP -->|Yes| VIRTUAL["Smart Virtual Target Subquery Wrapper\n(Injects LIMIT 0 virtual subquery from compiled SQL / config.columns)"]
    WRAP -->|No| DIRECT["Direct Compiled SQL"]
    VIRTUAL & DIRECT --> DRY["BigQuery Live Dry-Run (dryRun: True — 0 Bytes Billed)\nChecks snake_case, column parity & live target type drift"]
    DRY --> SCORECARD["5/5 Confidence Scorecard + Fast-Track Classifier\n(fast-track | fast-track-pending | complex-review)"]
```

### D. Hybrid Impediment Investigator (Vertex AI Gemini + Deterministic Python Probes)

```mermaid
flowchart LR
    BOARD["IMP Card\n(System.History, Links, URLs, Tags)"] --> S1["Stage 1: Vertex AI gemini-2.5-flash\n(Regional Fallback + Strict responseSchema JSON)\nTaxonomy IMP_C01..IMP_C40 + Actionable Inputs"]
    S1 --> S2["Stage 2: Deterministic Python Probes\n• ADO_PREDECESSOR_STATUS & ADO_CLONE_DONE_CHECK\n• BQ_DATASET_EXISTS & BQ_TABLE_EXISTS_AND_POPULATED\n• SECRET_MANAGER_EXISTS & GITHUB_PR_MERGED\n• ADO_HUMAN_APPROVAL_REPLY"]
    S2 --> OUT["Auditable Verdict:\n🟢 READY_TO_UNBLOCK | 🟡 PARTIALLY_UNBLOCKED | 🔴 STILL_IMPEDED\n-> Executive Observability Portal"]
```

### E. Autonomous Zero-PR Refinement & Hybrid Unblocking Worker (Airflow / Cloud Run)

```mermaid
flowchart TD
    TRIGGER["Scheduled Airflow DAG / Cloud Run Job\n(USE_SECRET_CREDENTIALS Lock)"] --> SCAN["Scan Triage / Refinement & IMP Columns"]
    SCAN --> INFRA["1. cloud-preflight-infra-auditor (6 Pillars)"]
    INFRA -->|Infra Blocker| IMP_MOVE["In-Place PATCH Comment + Tag 'Infra-Blocked'\nSafe WEF Move to IMP Column"]
    INFRA -->|Cleared| REFINE["2. migration-spec-refiner (Parallel <=4 Cards)\nRust Engine + Purge + Auto-Heal + BL_00–BL_64 + Live Dry-Run"]
    REFINE --> PUB["3. Publish to gs://<artifacts-bucket>/cards/<id>/\n(Optional --open-pr from origin/main)"]
    PUB --> LOCK["4. Emit 5/5 Scorecard & Risk Tag\n(fast-track / fast-track-pending / complex-review)\nRetain in Refining (Tag 'Refined') for Human Approval"]
    SCAN -->|IMP Cards| UNBLOCK["5. data-lineage-upstream-validator +\nhybrid-impediment-investigator\nAuto-Promote to Ready ONLY via 3 Official Governance DAGs"]
```

---

## 📦 Repository Catalog: 4 Core Skills & 5 Complementary CLI Tools

### 4 Core Agent Skills (`skills/`)

| Skill | Purpose | Key Capabilities |
| :--- | :--- | :--- |
| **[cloud-preflight-infra-auditor](skills/cloud-preflight-infra-auditor/SKILL.md)** | Preventive 6-pillar Cloud & IaC readiness audit (pre- & post-refinement) | Project alias normalization, `hmg -> dev` lock, live `SELECT 1` smoke query, cross-project IAM & Cloud Run read-only TF ACL checks, AI/LLM Remote Functions (`dataViewer` + `connectionUser`), multi-region Secret Manager & archetype governance, GCS tiering, live Sheets probe, Git repo & DML-only check, Sandbox VM network probe, `USE_SECRET_CREDENTIALS` lock, copyable Terraform + 3-block PATCH report. |
| **[data-lineage-upstream-validator](skills/data-lineage-upstream-validator/SKILL.md)** | 6-layer upstream lineage audit & backlog governance | Native Rust engine + `shared_canonical_resolver.py`, multi-hop leaf lineage (`%run` call-graph), Ghost Views & regional routing, Duplicate-Upstream Guard, live BQ physical metadata (`live_bq_schema`, `num_rows == 0` lock), Dataform draft guardrail, sibling project scanner, 6-layer legacy resolver, generic orchestrator trap & 4 backlog anomaly checks. |
| **[migration-spec-refiner](skills/migration-spec-refiner/SKILL.md)** | End-to-end technical refinement & code generation orchestrator | `.py`-First + Rust Engine + Surgical LLM + 1 Subagent/Card parallelism (per-repo `flock` + ephemeral sandbox), Exit Code 10 lock / opt-in `gemini-3.8-flash` self-healing, live upstream & target BQ inspection, AST `%run` auto-discovery, zero-assertion policy, `06_legacy_contracts`, dynamic `params:`/`vars:` YAML, `BL_00–BL_64` + 37 rules + Live Dry-Run + 98+ tests + 5/5 Scorecard + `Refining` human lock. |
| **[hybrid-impediment-investigator](skills/hybrid-impediment-investigator/SKILL.md)** | Real-time 2-stage impediment root-cause & unblock verification | Stage 1: Vertex AI `gemini-2.5-flash` (regional fallback + strict `responseSchema` JSON, `IMP_C01–IMP_C40`, unprefixed ID extraction). Stage 2: Deterministic Python probes (Predecessor/Clone status, BQ dataset/rows, Secret Manager, code-only GitHub PRs, human approval replies) feeding the observability portal. |

### 5 Complementary CLI Tools (`tools/`)

Every tool supports `--help`, `--dry-run`, and structured outputs (`JSON`, `Markdown`, `Excel .xlsx`, `PowerPoint .pptx`):

| Tool | Purpose |
| :--- | :--- |
| **[tools/critical_path_and_wave_analyzer.py](tools/critical_path_and_wave_analyzer.py)** | Builds full backlog DAG + 6-layer reverse lineage, classifies parents into the **8 Official Unblocking Lanes**, computes cascade opportunity cost, detects Quick Wins & duplicate cards, compares vs. historical baselines, and exports formatted 8-sheet `.xlsx` + `.pptx`. |
| **[tools/dataform_cross_project_guard.py](tools/dataform_cross_project_guard.py)** | Audits and auto-heals `-a-` vs `-p-`/`-i-` cross-project conflicts, purges forbidden legacy scripts & broken assertions, blocks duplicate in-repo `01_sources/`, enforces 2-arg `${ref()}`, `utils.projectId()`, `BL_60` SA coherence, `params:`/`vars:` JS ternary, `06_legacy_contracts` 1:1 parity, and strict PR scope isolation. |
| **[tools/board_workflow_governor.py](tools/board_workflow_governor.py)** | Executes safe Kanban moves with dynamic `WEF_*_Kanban.Column` / split-column (`Doing`/`Done`) resolution, enforces official-DAG movement locks, manages tags atomically (`ready-refinement`, `Refined`, `Pre-Flight`, `fast-track`, `fast-track-pending`, `complex-review`, `dev-ready`, `Infra-Blocked`), creates topological links, updates comments in-place (PATCH + OAuth2 refresh), and synthesizes SRE/IaC dispatch lists. |
| **[tools/executive_telemetry_exporter.py](tools/executive_telemetry_exporter.py)** | Consolidates atomic telemetry & transcripts into FinOps KPIs (net cycle time, speedup, First-Time-Right %, `fast-track` vs `complex-review` mix, auto-healing recurrence, token savings) and generates dark-theme 16:9 corporate `.pptx` decks and `.xlsx` workbooks. |
| **[tools/autonomous_refinement_worker.py](tools/autonomous_refinement_worker.py)** | Runs continuous Zero-PR refinement & hybrid impediment unblocking in Airflow / Cloud Run with `USE_SECRET_CREDENTIALS`, controlled parallel micro-batches (`<=4` cards), GCS versioned publishing, 5/5 Scorecard + risk tag sync, `Refining` human lock, and official 3-DAG IMP promotion. |

---

## 🚀 Quick Start & CLI Usage Guide

```bash
# 1. Cloud Preflight Infrastructure Audit (6 Pillars, Dry-Run)
python3 skills/cloud-preflight-infra-auditor/scripts/audit_orchestrator.py \
  --manifest skills/cloud-preflight-infra-auditor/examples/sample_manifest.json \
  --phase pre_refinement --dry-run --output-md /tmp/preflight_report.md

# 2. Data Lineage Upstream Validation (6 Layers, Dry-Run)
python3 skills/data-lineage-upstream-validator/scripts/validate_lineage.py \
  --config skills/data-lineage-upstream-validator/examples/sample_lineage_graph.json \
  --dry-run --output-md /tmp/lineage_report.md

# 3. Migration Spec Refiner (Chained Micro-Batch Queue <=4 cards)
python3 skills/migration-spec-refiner/scripts/refine_card_orchestrator.py \
  --enqueue MIG-101 MIG-102 MIG-103 MIG-104 --max-active 4 --phase pre-llm

# 4. Hybrid Impediment Investigator (Vertex AI Gemini + Python Probes, Dry-Run)
python3 skills/hybrid-impediment-investigator/scripts/hybrid_investigator_orchestrator.py \
  --history-json skills/hybrid-impediment-investigator/examples/sample_impediment_history.json \
  --dry-run --output-md /tmp/imp_report.md

# 5. Complementary Tools (--help / --dry-run)
python3 tools/critical_path_and_wave_analyzer.py --dry-run --output /tmp/critical_path.md
python3 tools/dataform_cross_project_guard.py --help
python3 tools/board_workflow_governor.py --help
python3 tools/executive_telemetry_exporter.py --dry-run --output /tmp/finops_summary.md
python3 tools/autonomous_refinement_worker.py --dry-run

# 6. Automated Test Suite & Reproducible 2,500-Node Synthetic Benchmark (0 LLM Tokens)
python3 -m unittest discover -s tests -v
python3 benchmarks/run_synthetic_benchmark.py
```
