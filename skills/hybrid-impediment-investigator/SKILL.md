---
name: hybrid-impediment-investigator
description: >-
  Deep two-stage impediment investigation skill (Vertex AI Gemini 2.5 Flash with resilient regional
  endpoint fallback + Deterministic Python Probes) for diagnosing and resolving cards blocked in IMP
  columns across GCP, GitHub, and Agile Boards, feeding an executive observability portal.
---

# 🔍 Hybrid Impediment Investigator (Vertex AI Gemini + Deterministic Python Probes)

An enterprise-grade, two-stage deep investigation skill (runnable locally via CLI or autonomously inside **Google Cloud Run Jobs** / **Apache Airflow**) designed to diagnose in real time the root cause of every card trapped in impediment columns (`IMP`) and deterministically verify whether the blocking condition has already been cleared in the cloud environment.

```mermaid
flowchart TD
    IMP["Card Trapped in IMP Column\n(System.History, Tags, Origin Column, Mover Author, Links & Unprefixed URL/Comment IDs)"] --> STAGE1["Stage 1: LLM Structured Extraction\n(Vertex AI gemini-2.5-flash + Resilient Regional Endpoint Fallback\nStrict responseSchema: application/json)"]

    subgraph S1["Stage 1: Semantic Root-Cause & Actionable Inputs Extraction"]
        STAGE1 --> TAX["Canonical Root-Cause Taxonomy: IMP_C01 to IMP_C40"]
        STAGE1 --> SUM["Executive Diagnostic Summary"]
        STAGE1 --> INP["Actionable Inputs:\n• upstream_card_ids & sibling_or_duplicate_card_ids\n• required_bq_tables & required_bq_datasets\n• required_service_accounts & required_secrets\n• required_gcs_buckets & github_prs_to_watch\n• awaiting_human_approval"]
        STAGE1 --> HYP["suspicions_to_investigate (Testable Hypotheses)"]
    end

    INP & HYP --> STAGE2["Stage 2: Deterministic Python Probes Runner\n(python_imp_probe_runner.py)"]

    subgraph S2["Stage 2: Live Cloud, GitHub & Task Board API Probes"]
        STAGE2 --> P1["Probe 1: ADO_PREDECESSOR_STATUS & ADO_CLONE_DONE_CHECK\n(Done/Validation status + twin/clone table delivery check)"]
        STAGE2 --> P2["Probe 2: BQ_DATASET_EXISTS & BQ_TABLE_EXISTS_AND_POPULATED\n(Terraform-provisioned datasets + num_rows > 0)"]
        STAGE2 --> P3["Probe 3: SECRET_MANAGER_EXISTS & GITHUB_PR_MERGED\n(ENABLED secret versions + blocking code PRs; ignores evidence-only PRs)"]
        STAGE2 --> P4["Probe 4: ADO_HUMAN_APPROVAL_REPLY\n(Post-impediment human approval/decision comments)"]
    end

    P1 & P2 & P3 & P4 --> VERDICT{"Auditable Card Verdict"}
    VERDICT -->|All Probes Cleared| UNBLOCK["🟢 READY_TO_UNBLOCK\nEligible for Official Governance DAG Promotion"]
    VERDICT -->|Partial Clearance| PARTIAL["🟡 PARTIALLY_UNBLOCKED\nEscalate Remaining Blockers"]
    VERDICT -->|Still Blocked| STILL["🔴 STILL_IMPEDED\nPreserve Blocker with Actionable SRE/Squad Context"]

    UNBLOCK & PARTIAL & STILL --> PORTAL["In-Place Card Update (PATCH) & Executive Observability Portal"]
```

---

## 🏛️ Two-Stage Architectural Breakdown

### Stage 1: Structured Cause & Inputs Extraction via Vertex AI Gemini (`vertex_gemini_imp_extractor.py`)
- **Full Context Ingestion:** Consumes the complete card discussion history (`System.History`), tags, origin column, mover identity, and board links — extracting even blocker IDs cited without standard prefixes inside free-text comments and URLs.
- **Vertex AI `gemini-2.5-flash` with Resilient Regional Fallback:** Invokes `gemini-2.5-flash` on Vertex AI with automatic regional endpoint fallback and strict structured outputs (`responseSchema` enforcing `application/json` at low temperature) to eliminate hallucinations.
- **Canonical Root-Cause Taxonomy (`IMP_C01` to `IMP_C40`):**
  Classifies impediments into 40 canonical enterprise codes, including:
  - `IMP_C01`: Unstarted or unpopulated upstream predecessor table (`0 rows`).
  - `IMP_C02`: Predecessor finished as a generic orchestrator without materializing physical DW tables.
  - `IMP_C03`: Circular or inverted dependency link on the board.
  - `IMP_C04`: Orphan upstream source table without a mapped backlog card (`SEM_PBI`).
  - `IMP_C05`: Topological wave inversion (predecessor scheduled in a future wave).
  - `IMP_C07`: Missing BigQuery target or source dataset (`404 Not Found`).
  - `IMP_C08`: Missing Cross-Project IAM ACL (`roles/bigquery.dataViewer`).
  - `IMP_C10`: Secret Manager secret or `ENABLED` version missing in target region.
  - `IMP_C12`: External Table Google Sheets Drive permission denied (`403`).
  - `IMP_C17`: Awaiting Cloud Foundation / SRE Terraform provisioning PR.
- **Structured Actionable Inputs & Hypotheses:**
  - `upstream_card_ids` & `sibling_or_duplicate_card_ids`
  - `required_bq_tables` & `required_bq_datasets`
  - `required_service_accounts` & `required_secrets` & `required_gcs_buckets`
  - `github_prs_to_watch` & `awaiting_human_approval`
  - `suspicions_to_investigate`: Concrete hypotheses passed to Stage 2.

---

### Stage 2: Deterministic Python Probes Engine (`python_imp_probe_runner.py`)
Reads the structured Stage 1 outputs and executes live, non-hallucinated API probes against GCP, GitHub, and the task manager:
1. **`ADO_PREDECESSOR_STATUS` & `ADO_CLONE_DONE_CHECK`:** Verifies whether predecessor cards have reached `Done`/`Validation` or whether a twin/clone card delivering the same physical table has already completed.
2. **`BQ_DATASET_EXISTS` & `BQ_TABLE_EXISTS_AND_POPULATED`:** Queries the BigQuery API to confirm whether previously `404` datasets have been provisioned via Terraform and whether upstream tables exist with `num_rows > 0`.
3. **`SECRET_MANAGER_EXISTS` & `GITHUB_PR_MERGED`:** Verifies whether pending secrets now have an active `ENABLED` version in Secret Manager and whether blocking code PRs (explicitly ignoring PRs that only contain validation evidence) have been merged.
4. **`ADO_HUMAN_APPROVAL_REPLY`:** Scans discussion comments posted *after* the card entered impediment to detect human sign-off or architectural decisions.

---

## 🚦 Auditable Verdict & Executive Observability

| Verdict | Meaning | Action Taken |
| :--- | :--- | :--- |
| **`🟢 READY_TO_UNBLOCK`** | 100% of blocking conditions have been verified as resolved in the environment. | Feeds the executive observability portal and triggers official governance DAG promotion. |
| **`🟡 PARTIALLY_UNBLOCKED`** | Some blockers cleared (e.g., Terraform PR merged), while others remain (e.g., table still has 0 rows). | Updates in-place comment with the exact remaining items for focused squad follow-up. |
| **`🔴 STILL_IMPEDED`** | Blocking conditions remain active in GCP, GitHub, or the backlog. | Keeps card in impediment with structured SRE/IaC or squad remediation context. |

---

## 🛠️ CLI Execution & Usage

### 1. Run Complete Hybrid Investigation (Dry-Run)
```bash
python3 skills/hybrid-impediment-investigator/scripts/hybrid_investigator_orchestrator.py \
  --history-json skills/hybrid-impediment-investigator/examples/sample_impediment_history.json \
  --output-md /tmp/investigation_report.md \
  --output-json /tmp/investigation_result.json \
  --dry-run
```

### 2. Run Stage 1 Extractor Only (Vertex AI `gemini-2.5-flash`)
```bash
python3 skills/hybrid-impediment-investigator/scripts/vertex_gemini_imp_extractor.py \
  --history-json /path/to/card_history.json \
  --project-id acme-dwh-prod \
  --output-json /tmp/extracted_diagnosis.json
```

### 3. Run Stage 2 Deterministic Probes Only
```bash
python3 skills/hybrid-impediment-investigator/scripts/python_imp_probe_runner.py \
  --diagnosis-json /tmp/extracted_diagnosis.json \
  --card-id CARD-773 \
  --output-md /tmp/probes_report.md
```
