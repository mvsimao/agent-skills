---
name: data-lineage-upstream-validator
description: >-
  Audits upstream data lineage across 6 verification layers (with native Rust engine acceleration
  and a unified declarative catalog) before modernization pipelines advance to development.
  Features multi-target extraction, multi-hop leaf lineage resolution, Ghost Views & regional routing,
  Duplicate-Upstream Guard, DW Live physical metadata inspection with SA Impersonation, 0-rows lock,
  Dataform draft workspace guardrail, sibling project scanner, 6-layer legacy lineage resolver,
  generic orchestrator trap detection, and 4 backlog governance anomaly checks.
---

# 🔗 Data Lineage Upstream Validator

Preflight and deep audit upstream data lineage skill across **6 verification layers** — accelerated by a **native Rust engine** and a **unified declarative catalog** (`shared_canonical_resolver.py`), with **multi-hop leaf-table resolution** and **regional routing** — preventing phantom development by guaranteeing that upstream source tables physically exist, contain data, have synchronized contracts, and have accurate predecessor dependencies mapped in the backlog.

```mermaid
flowchart TD
    LEG["Legacy Code: Spark / SQL / %run Call-Graph / Local Python Modules"] --> EXTRACT["Multi-Target Structured Extraction\nStrict Read vs Write Segregation (02_bronze / 03_silver / 04_gold)\nPure External Ingestion (JDBC / DB / API / SFTP CSV)"]
    EXTRACT --> LEAF["Multi-Hop Leaf Lineage, Ghost Views & Regional Routing\n• Recursive view & %run call-graph expansion to leaf tables\n• Streaming vs regional batch canonical mapping\n• Mandatory raw/ERP/CRM -> silver_* promotion\n• Duplicate-Upstream Guard & Non-AS-IS consolidations"]

    LEAF --> C1{"Layer 1: BigQuery DW Live + SA Impersonation\n+ Live Physical Metadata (Wave 1)"}
    C1 -->|Exists & num_rows > 0| LIVE_OK["🟢 Verified in DW Live\n(live_bq_schema, partition, clustering, require_partition_filter)"]
    C1 -->|Exists physically but .sqlx diverges| ALRT["🟢 Approved with Surgical Coordinate Alert"]
    C1 -->|Exists with 0 rows & Predecessor unstarted| B_UNPOP["🔴 Blocker: UNPOPULATED_UPSTREAM"]
    C1 -->|Missing in DW| C2{"Layer 2: Fallback Dataform Repos (Primary + Sibling)"}

    C2 -->|Contract merged into main| DF_OK["🟢 Approved: DATAFORM_VALIDATED (Wave-Based Delivery)"]
    C2 -->|Only in Draft Workspace| B_DRAFT["🔴 Blocker: UNSTARTED_PREDECESSOR (is_draft_workspace)"]
    C2 -->|Sibling Project Discrepancy| W_CROSS["🟡 Warning: CROSS_PROJECT_MISMATCH"]
    C2 -->|Missing in Repositories| C3["Layer 3: 6-Layer Cascaded Legacy Lineage Resolver\n(resolve_legacy_lineage.py / Native Rust Engine)"]

    subgraph L6["The 6 Layers of Legacy Lineage Resolution"]
        C3 --> L1["1. Recursive multi-hop View expansion in data dictionary"]
        C3 --> L2["2. Sovereign dependency graph + manual overrides + shared_canonical_resolver.py"]
        C3 --> L3["3. Parameterized historical/recovery ingestion templates"]
        C3 --> L4["4. Exact & clean_stem radical match + recurrent writer score + regional routing"]
        C3 --> L5["5. Reverse scan in static code metadata (lists/dicts, normalized paths)"]
        C3 --> L6A["6. AST / Regex write scanner (.write, .saveAsTable, INSERT, MERGE, CREATE)\n+ legacy orchestrator params + static dimensional tables"]
    end

    L6 --> DISCOVERED["Mapped Legacy Producer"]
    DISCOVERED --> C4{"Layer 4: Backlog Task Graph Audit & Trap Detection"}
    C4 --> DETECT_GEN["Generic Orchestrator Trap Detection\n(Done card that migrated only master scheduler without DW tables)"]
    C4 --> DETECT_ANOM["Audit of 4 Governance Anomalies:\n• INVERTED_LINK\n• UNLINKED_PREDECESSOR\n• PREDECESSOR_WITHOUT_PBI\n• OMITTED_SOURCES"]

    DETECT_GEN & DETECT_ANOM --> SEMAPHORE["Executive Traffic Light & 3-Block Diagnostic HTML\n(🟢 READY | 🟡 TASK DEPENDENCY / CROSS-PROJECT MISMATCH | 🔴 BLOCKED / GOVERNANCE GAP)"]
```

---

## 🏛️ Verification Pillars and Lineage Layers

### Structured Extraction, Multi-Hop Leaf Lineage, Ghost Views & Non-AS-IS Filters
- **Strict Read/Write Segregation:** Strictly separates read tables (*upstream sources*) from write targets (*target tables* in `02_bronze`, `03_silver`, `04_gold`), natively supporting multi-target pipelines, multiple auxiliary DataFrames, and pure external ingestion flows (JDBC / Relational Databases / REST APIs / SFTP CSV with zero upstream DW tables).
- **Multi-Hop Leaf Lineage & Ghost Views Resolution:** Recursively expands intermediate views and chained helper notebooks/libraries (`%run` call-graph and local Python modules) until reaching the real physical origin tables (*leaf tables*). Maps legacy logical views to their canonical physical streaming or batch tables while honoring regional routing between continuous streaming pipelines and regional batch jobs.
- **Mandatory Raw-to-Silver Promotion & Duplicate-Upstream Guard:** Mandatorily promotes reads from raw/legacy layers (e.g., raw/ERP/CRM schemas and domain auxiliary tables) to their corresponding `silver_*` layers, recognizes architectural consolidations (*Non-AS-IS*), and blocks duplicate declarations of the exact same physical source (**Duplicate-Upstream Guard**).

---

### Layer 1: Data Warehouse Live + SA Impersonation + Live Physical Metadata Inspection
- **Physical BigQuery Inspection:** Validates physical table existence in BigQuery (`num_rows`, last modified timestamp) with automated *Service Account Impersonation* fallback.
- **Surgical `.sqlx` Coordinate Alert:** If the table physically exists at the architected coordinate but `01_sources/*.sqlx` points to a divergent project/dataset, approves the card while issuing a surgical coordinate-adjustment alert to the developer.
- **Empty Table Guard (`UNPOPULATED_UPSTREAM`):** If the table exists with `0 rows` (empty structure) and the producing predecessor card is still unstarted (`Pre-Wave` / `Refining`), halts progression with a dependency blocker (`UNPOPULATED_UPSTREAM`).
- **Live Physical BigQuery Metadata Inspection (Wave 1):** Directly extracts from the BigQuery API (`tables.get`) the real physical schema (`live_bq_schema`: column name, type, and mode), real partitioning column and type (`live_partition_field`, `live_partition_type`), the `require_partition_filter` flag, and clustering keys (`clustering_fields`), exposing this metadata to lock `.sqlx` generation against stale static catalog schemas.

---

### Layer 2: Dataform Repository Fallback + Draft Workspace Guardrail + Sibling Scanner
- **Wave-Based Modernization Approval:** In wave-based rollouts, approves `.sqlx` contracts already merged into the Dataform repository even when the production DAG has not yet materialized the physical table (`DATAFORM_VALIDATED`).
- **Draft Workspace Guardrail (`is_draft_workspace`):** If the `.sqlx` exists only inside a draft workspace and the predecessor card is still in `New`/`Refinement`, blocks progression as `UNSTARTED_PREDECESSOR`.
- **Sibling Project Scanner:** Scans sibling ingestion/domain/cell projects to detect cross-project discrepancies (`CROSS_PROJECT_MISMATCH`).

---

### Layer 3: 6-Layer Cascaded Legacy Lineage Resolver (`resolve_legacy_lineage.py` / Rust Engine)
When an upstream source is missing in BigQuery, the cascaded resolver (accelerated by the native Rust engine) traces the legacy producer across 6 layers:
1. **Recursive Multi-Hop View Expansion:** Recursively expands views in the data dictionary down to leaf physical tables.
2. **Sovereign Dependency Graph & Unified Declarative Catalog:** Navigates the sovereign dependency graph + manual architecture overrides + unified declarative catalog (`shared_canonical_resolver.py`).
3. **Parameterized Historical/Recovery Ingestion Templates:** Evaluates parameterized ingestion templates (CDC, batch historical backfill, recovery loaders).
4. **Exact & `clean_stem` Radical Match:** Matches targets in the catalog by exact name and normalized stem (`clean_stem`) with a recurrent writer score and regional routing.
5. **Static Metadata Reverse Scan:** Performs reverse scans across static code metadata (supporting lists/dictionaries and normalizing paths with slashes or special characters).
6. **AST / Regex Write Scanner:** Scans source code via AST/Regex for explicit write operations (`.write`, `.saveAsTable`, `INSERT INTO`, `MERGE INTO`, `CREATE TABLE`), plus legacy orchestrator pipeline parameters and static dimensional tables.

---

### Layer 4: Backlog Task Graph Audit, Generic Orchestrator Trap & Executive Traffic Light
- **Generic Orchestrator Trap Detection:** Detects false-positive links to cards marked `Done` that only migrated a master scheduler script without materializing the physical child tables in the Data Warehouse.
- **Audit of 4 Backlog Governance Anomalies:**
  1. `INVERTED_LINK`: Predecessor mistakenly linked as successor.
  2. `UNLINKED_PREDECESSOR`: Physical code dependency missing a Kanban predecessor link.
  3. `PREDECESSOR_WITHOUT_PBI`: Upstream source table with no corresponding card in the backlog (`SEM_PBI`).
  4. `OMITTED_SOURCES`: Sources read in legacy code omitted from the card's technical specification.
- **Standardized 3-Block Diagnostic HTML:**
  - `📌 Block 1: Executive Summary`: Readiness verdict and Traffic Light semaphore.
  - `🎯 Block 2: Refinement Squad Playbook`: Actionable linkage fixes and unblock priorities.
  - `🔬 Block 3: Complementary Lineage Analysis`: Complete multi-hop source-to-target evidence.

---

## 🚦 Executive Governance Traffic Light

| Status | Semaphore | Description | Pipeline Action |
| :--- | :---: | :--- | :--- |
| **`READY`** | 🟢 | All upstream sources physically exist and are populated in the DW (or merged in Dataform). | Approved for immediate development. |
| **`TASK DEPENDENCY`** | 🟡 | Legitimate dependency mapped to an active predecessor card in progress. | Awaits predecessor completion. |
| **`CROSS-PROJECT MISMATCH`** | 🟡 | Table exists in a sibling project, but local declaration points elsewhere. | Adjust `.sqlx` project coordinates. |
| **`BLOCKED / GOVERNANCE GAP`** | 🔴 | Table contains 0 rows (`UNPOPULATED_UPSTREAM`), draft-only predecessor, orphan (`SEM_PBI`), or inverted link. | Blocked: immediate squad escalation. |

---

## 🛠️ CLI Execution & Usage

### 1. Standard Upstream Lineage Audit
```bash
python3 skills/data-lineage-upstream-validator/scripts/validate_lineage.py \
  --config skills/data-lineage-upstream-validator/examples/sample_lineage_graph.json \
  --output-md /tmp/lineage_report.md \
  --fail-on-missing
```

### 2. With SA Impersonation & 0-Rows Lock
```bash
python3 skills/data-lineage-upstream-validator/scripts/validate_lineage.py \
  --config /path/to/lineage_config.json \
  --impersonate-sa sa-dataform-executor@acme-dwh-prod.iam.gserviceaccount.com \
  --output-md /tmp/lineage_audit.md
```

### 3. Simulated Dry-Run Mode
```bash
python3 skills/data-lineage-upstream-validator/scripts/validate_lineage.py \
  --config skills/data-lineage-upstream-validator/examples/sample_lineage_graph.json \
  --dry-run \
  --output-md /tmp/lineage_dryrun.md
```
