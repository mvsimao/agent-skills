---
name: cloud-preflight-infra-auditor
description: >-
  Audits Cloud & IaC infrastructure readiness across 6 pillars before legacy Databricks/Spark
  modernization to GCP (BigQuery + Dataform + Airflow). Features project alias normalization,
  strict non-prod protection, SA Impersonation cascade with USE_SECRET_CREDENTIALS lock,
  live BigQuery smoke query, cross-project IAM ACL checks (including read-only Terraform ACL checks
  in Cloud Run), Remote Functions AI/LLM Gateway audit, Secret Manager multi-region & archetype
  governance, GCS tiering, Google Sheets live read probes, Git repo validation, and copyable
  Terraform auto-remediations.
---

# 🛡️ Cloud Preflight Infrastructure Auditor

Preventive Cloud & IaC infrastructure readiness audit skill across **6 critical pillars**. Executes both **prior to technical refinement** (reading exclusively from the central Dual-File SSOT — central mapping catalog v2 + dependency graph in `origin/main` — and legacy source code) and **during/after refinement and development** (validating with strict `AND` logic across the specification, generated `.sqlx` artifacts, and sovereign catalog cascade).

```mermaid
flowchart TD
    CAT["Dual-File SSOT (origin/main Catalog v2 + Dependency Graph) & Legacy Code"] --> AUDITOR["cloud-preflight-infra-auditor Engine"]

    subgraph P1["Pillar 1: Cloud Projects, Aliases, SAs & Smoke Query"]
        AUDITOR --> PIL1["Validates ACTIVE status (Target, Upstream, Regional Secrets, Staging/Backfill)\nIaC alias normalization (short_name, legacy vs post-modernization suffixes, domain acronyms)\nStrict non-prod protection (hmg/dev never points to prd; hmg -> dev redirect)\nRegional Service Account existence & activation\nLive Smoke Query: SELECT 1 (APIs, billing, bigquery.jobs.create quotas)"]
    end

    subgraph P2["Pillar 2: BigQuery Datasets, Remote Functions & Cross-Project IAM ACL"]
        AUDITOR --> PIL2["Physical dataset checks (bronze_*, silver_*, gold_*, staging_*)\nCloud Foundation Fabric / FAST & infra-reviewed manual overrides\nRegex false-positive filter (.iam.gserviceaccount.com, NA/EMAIL/SFTP)\nPre-Refinement Cross-Project IAM Discovery (roles/bigquery.dataViewer + Cloud Run read-only TF ACL check)\nCross-Domain BigQuery Remote Functions (AI/LLM Gateway: dataViewer + connectionUser)\nReady-to-apply Terraform blocks + CLI bq/gcloud + grouped SRE/IaC dispatch list"]
    end

    subgraph P3["Pillar 3: Multi-Region Secret Manager, Scope Isolation & Archetype Governance"]
        AUDITOR --> PIL3["Cascaded scanning (canonical catalogs, legacy orchestrator params, specs, secrets.get, .yaml/.py)\nArchetype governance (DATAFORM_SQL_TRANSFORM never blocks) & own-secret scope isolation\nSecrets block strictly Ingestion, Data Applications/Egress, or Orchestration (Airflow/Cloud Run)\nMulti-region resolution (exact, regional prefix, synchronized OAuth2/refresh_token) & ENABLED version check"]
    end

    subgraph P4["Pillar 4: Object Storage (GCS Buckets) & Tiering Governance"]
        AUDITOR --> PIL4["gs:// URI extraction & REST API existence verification\nArchitectural segregation: Managed Iceberg/Raw vs regional landing/staging/egress/SFTP\nZero false positives on hybrid export cards"]
    end

    subgraph P5["Pillar 5: External Sources (Drive/Sheets), Git Repos & DML-Only Tables"]
        AUDITOR --> PIL5["Live Probe: SELECT 1 FROM ext_table LIMIT 1 (Captures 403 Drive Credentials)\nAuto-discards write-only egress sheets & deprecated %run submodule sheets\nGit API live validation of target Dataform repository (prevents HTTP 404)\nPhysical DW existence of DML-Only tables (MERGE/UPDATE/DELETE without DDL)"]
    end

    subgraph P6["Pillar 6: External Network Connectivity (VPC / Cloud NAT / Firewall via Sandbox VM)"]
        AUDITOR --> PIL6["Endpoint scanning (host:port, JDBC, SFTP, APIs, Kafka, EventHub)\nTCP / Layer 7 handshake via active regional Sandbox VM\nCloud NAT Egress IP discovery for firewall whitelisting"]
    end

    PIL1 & PIL2 & PIL3 & PIL4 & PIL5 & PIL6 --> CASCADE{"SA Impersonation Cascade + USE_SECRET_CREDENTIALS Lock"}
    CASCADE -->|404 Not Found| B1["🔴 MISSING_INFRA: Generates Terraform + IaC Block"]
    CASCADE -->|200 OK without SA in ACL| B2["🔴 MISSING_IAM_ACL: google_bigquery_dataset_iam_member block"]
    CASCADE -->|403 Drive Credentials| B3["🔴 MISSING_GSHEETS_SHARE: Escalation with exact ingestion SA email"]
    CASCADE -->|403 Runner without local SA| W1["🟡 EXISTS_RESTRICTED_RUNNER: Technical Note (Never Blocks)"]
    CASCADE -->|200 OK via Group / Sandbox Offline| W2["🟡 GROUP_ACL_VERIFIED_OR_NOTE / SKIPPED_SANDBOX_OFFLINE (Never Blocks)"]
    CASCADE -->|200 OK / Validated| PASS["🟢 READY: Infrastructure Readiness Approved"]

    B1 & B2 & B3 & W1 & W2 & PASS --> REPORT["In-Place 3-Block Executive Comment (PATCH + Deduplication)"]
```

---

## 🏛️ The 6 Infrastructure Readiness Pillars

### Pillar 1 — Cloud Projects, Alias Normalization, Service Accounts & Smoke Query
- **`ACTIVE` Project Status:** Verifies that all involved GCP projects (Target, Upstream Sources, Regional Secrets, and Staging/Backfill) are `ACTIVE` in Google Cloud Resource Manager.
- **IaC Alias Normalization:** Resolves historical IaC naming aliases (`short_name`, legacy vs. post-modernization suffix mappings, and explicit domain acronym exceptions; e.g., `raw` ➔ `acme-lakehouse-raw-prod`, `dwh` ➔ `acme-dwh-prod`).
- **Strict Non-Production Protection:** Strictly enforces that non-production environments (`hmg`, `dev`, `uat`) never accidentally point to production coordinates (`prd`), automatically redirecting staging/homologation to corresponding development targets.
- **Regional Service Accounts:** Validates existence and activation of regional ingestion and processing Service Accounts (e.g., `sa-dataform-executor@acme-dwh-prod.iam.gserviceaccount.com`).
- **Live Smoke Query in BigQuery:** Executes a live smoke query (`SELECT 1 AS live_smoke_probe`) to confirm that the BigQuery API is enabled, billing is linked, and job quotas exist (`bigquery.jobs.create`).

### Pillar 2 — BigQuery Datasets, Remote Functions (AI/LLM Gateway) & Cross-Project IAM ACL
- **Physical Dataset Verification:** Inspects physical datasets across all layers (`bronze_*`, `silver_*`, `gold_*`, `staging_*`), recognizing pre- and post-modernization IaC conventions (e.g., Cloud Foundation Fabric / FAST).
- **Manual Review Overrides & Regex False-Positive Filtering:** Honors approved manual infrastructure review overrides (`infra-reviewed`) and filters out regex false positives such as `.iam.gserviceaccount.com` or non-table destinations (`NA`, `EMAIL`, `SFTP`, `WEBHOOK`).
- **Pre-Refinement Cross-Project IAM Discovery:** Even before `.sqlx` files exist, cross-references the dependency graph and static metadata to identify cross-project reads (`source_project != target_project`), live-inspecting each dataset ACL (`datasets.get` / `getIamPolicy`) to guarantee the consumer SA holds `roles/bigquery.dataViewer` (directly or via a Google Group), including read-only Terraform ACL verification in Cloud Run executions.
- **Cross-Domain BigQuery Remote Functions (AI/LLM Gateway):** When pipelines invoke remote inference/LLM functions from another domain, concurrently validates read permission on the shared dataset (`roles/bigquery.dataViewer`) and Cloud Resource connection usage binding (`roles/bigquery.connectionUser`).
- **Automated Terraform, CLI & SRE Dispatch Synthesis:** Automatically generates copy-pasteable Terraform blocks (`google_bigquery_dataset_iam_member`), CLI commands (`gcloud`/`bq`), and a grouped SRE/IaC dispatch list ready to send to the infrastructure team.

### Pillar 3 — Multi-Region Secret Manager, Scope Isolation & Archetype Governance
- **Cascaded Secret Scanning:** Scans secret references across canonical-path catalogs, legacy orchestrator parameters, technical specification sections, and legacy source code (`secrets.get`, `.yaml`, `.py`).
- **Archetype Governance & Own-Secret Scope Isolation:** Pure SQL transformation pipelines (`DATAFORM_SQL_TRANSFORM`) never access external secret vaults at Dataform runtime and never block on secret references. Secrets strictly block only Ingestion, Data Application/Egress, or external Orchestration (Airflow/Cloud Run) pipelines that actually consume them, enforcing strict own-secret scope isolation.
- **Multi-Region & Synchronized OAuth2 Resolution:** Supports exact names, regional prefixes (`southamerica-east1`, `us-central1`), and synchronized resolution of OAuth2/`refresh_token` credentials, verifying at least one version is `ENABLED`.

### Pillar 4 — Object Storage (GCS Buckets) & Tiering Governance
- **`gs://` URI Extraction:** Extracts storage URIs and validates physical existence via Google Cloud Storage REST API.
- **Architectural Tier Segregation:** Enforces separation between managed lakehouse table buckets (Apache Iceberg / Raw) and regional buckets dedicated to landing/staging/egress/SFTP, without triggering false positives on hybrid export cards.

### Pillar 5 — External Sources (Drive/Sheets), Git Repos & DML-Only Tables
- **Google Sheets Live Read Probe:** Executes a real read (`SELECT 1 FROM <external_table> LIMIT 1`) on External Tables backed by Google Sheets to intercept genuine `403 Permission denied while getting Drive credentials` errors and generate an escalation block with the exact ingestion SA email. Automatically discards write-only egress spreadsheets and spreadsheets inherited from deprecated `%run` submodules.
- **Live Git Repository Verification:** Validates live against the Git provider API whether the target Dataform repository exists (preventing HTTP `404` references).
- **Physical DW Check for DML-Only Tables:** For target tables operated exclusively via DML (`type: "operations"` with `MERGE`/`UPDATE`/`DELETE` and no DDL), verifies physical existence in the Data Warehouse, ignoring discarded targets (`discarded_by`) or pure application/API layer endpoints.

### Pillar 6 — External Network Connectivity (VPC / Cloud NAT / Firewall via Sandbox VM)
- **External Endpoint Identification:** Detects external endpoints (`host:port`, JDBC, SFTP, APIs, Kafka, EventHub) from connection signatures and source code.
- **TCP/Layer 7 Handshake & Cloud NAT IP Discovery:** When triggered (or via an active regional Sandbox VM), executes TCP/Layer 7 handshakes and discovers the Cloud NAT egress IP for firewall whitelisting rules.

---

## 🎯 Impersonation Cascade, Auth Lock & Zero False-Positive Matrix

When the local runner receives `403 Forbidden`, the engine automatically attempts **Service Account Impersonation** (or locked credentials via Secret Manager using `USE_SECRET_CREDENTIALS` in automated Cloud Run / Airflow executions).

| Scenario | Status Code | Pipeline Action | Classification |
| :--- | :--- | :--- | :--- |
| **Resource missing in GCP** | `404 Not Found` | Halts refinement (`🔴 MISSING_INFRA`) | True Blocker (Pending IaC) |
| **Dataset exists, SA not in ACL** | `200 OK` (without SA) | Halts refinement (`🔴 MISSING_IAM_ACL`) | True Blocker (Terraform Generated) |
| **Google Sheets lacking SA share** | `403 Drive Credentials` | Halts refinement (`🔴 MISSING_GSHEETS_SHARE`) | True Blocker (Escalates with SA email) |
| **Local runner restricted, resource exists** | `403 Forbidden` on Runner | Proceeds with note (`🟡 EXISTS_RESTRICTED_RUNNER`) | **Zero False Positive** |
| **Permission inherited via Google Group** | `200 OK via Group` | Proceeds with note (`🟡 GROUP_ACL_VERIFIED_OR_NOTE`) | **Zero False Positive** |
| **Sandbox VM offline for network check** | Timeout / Offline | Proceeds with note (`🟡 SKIPPED_SANDBOX_OFFLINE`) | **Zero False Positive** |

### Standardized 3-Block Executive Comment (In-Place via `PATCH` + Deduplication)
Updates the diagnostic comment in-place via `PATCH` (deduplicating prior comments) in a scannable 3-block executive format:
1. **`📌 Block 1: Executive Summary`**: High-level verdict, traffic light indicator, and resource inventory table.
2. **`🎯 Block 2: Infrastructure / SRE Actionable Playbook`**: Copy-pasteable Terraform HCL blocks, CLI commands (`gcloud`/`bq`), and grouped SRE/IaC dispatch checklist.
3. **`🔬 Block 3: Detailed 6-Pillar Audit Analysis`**: In-depth pillar breakdown with latencies, HTTP statuses, and audit evidence.

---

## 🛠️ CLI Execution & Usage

### 1. Pre-Refinement Audit (`origin/main` Dual-File SSOT + Legacy Code)
```bash
python3 skills/cloud-preflight-infra-auditor/scripts/audit_orchestrator.py \
  --manifest skills/cloud-preflight-infra-auditor/examples/sample_manifest.json \
  --phase pre_refinement \
  --output-md /tmp/preflight_report.md \
  --fail-on-blocker
```

### 2. Post-Refinement Cross-Check (Strict `AND` Logic: Spec + `.sqlx` + Catalogs)
```bash
python3 skills/cloud-preflight-infra-auditor/scripts/audit_orchestrator.py \
  --manifest skills/cloud-preflight-infra-auditor/examples/sample_manifest.json \
  --phase post_refinement \
  --output-md /tmp/post_refinement_report.md
```

### 3. Automated Cloud Run / Airflow Mode with `USE_SECRET_CREDENTIALS` Lock & Dry-Run
```bash
USE_SECRET_CREDENTIALS=true python3 skills/cloud-preflight-infra-auditor/scripts/audit_orchestrator.py \
  --manifest skills/cloud-preflight-infra-auditor/examples/sample_manifest.json \
  --dry-run \
  --output-md /tmp/simulated_preflight.md
```
