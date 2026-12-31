"""
Comprehensive synthetic test suite for Agent Skills & Deterministic CLI Tools.

Runs with both `python3 -m unittest` (zero external dependencies) and `pytest`.
All fixtures are 100% synthetic and vendor-agnostic.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
TOOLS_DIR = REPO_ROOT / "tools"
VALIDATORS_DIR = REPO_ROOT / "skills" / "migration-spec-refiner" / "scripts" / "validators"

for p in (str(TOOLS_DIR), str(VALIDATORS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from autonomous_refinement_worker import AutonomousRefinementWorker
from board_workflow_governor import BoardWorkflowGovernor
from business_logic_validator import BusinessLogicValidator
from critical_path_and_wave_analyzer import CriticalPathAndWaveAnalyzer
from dataform_cross_project_guard import DataformCrossProjectGuard
from executive_telemetry_exporter import ExecutiveTelemetryExporter
from fast_track_validator import FastTrackValidator
from office_export_helpers import create_corporate_pptx, create_minimal_xlsx


class TestCriticalPathAndWaveAnalyzer(unittest.TestCase):
    def setUp(self) -> None:
        self.analyzer = CriticalPathAndWaveAnalyzer(dry_run=True)

    def test_normalize_title_strips_prefixes_and_separators(self) -> None:
        self.assertEqual(
            self.analyzer.normalize_title("MIG: sales_fact-line.items"),
            "sales fact line items",
        )
        self.assertEqual(
            self.analyzer.normalize_title("feat: sales fact line items"),
            "sales fact line items",
        )

    def test_parse_wave_number(self) -> None:
        self.assertEqual(self.analyzer.parse_wave_number("Wave 3"), 3)
        self.assertEqual(self.analyzer.parse_wave_number("Backlog"), 99)
        self.assertEqual(self.analyzer.parse_wave_number(2), 2)
        self.assertIsNone(self.analyzer.parse_wave_number("N/A"))

    def test_cascade_impact_and_8_lanes_classification(self) -> None:
        cards = [
            {"id": "P1", "title": "Done Source Table", "status": "Done", "wave": "Wave 1", "predecessors": [], "target_table": "silver.t1"},
            {"id": "P2", "title": "Master Airflow Scheduler", "status": "Done", "wave": "Wave 1", "predecessors": [], "target_table": None},
            {"id": "P3", "title": "Validation Table", "status": "Validation", "wave": "Wave 2", "predecessors": [], "target_table": "silver.t3"},
            {"id": "P4", "title": "Future Wave Parent", "status": "In Progress", "wave": "Wave 5", "predecessors": [], "target_table": "silver.t4"},
            {"id": "P5", "title": "Impeded Parent", "status": "IMP", "wave": "Wave 2", "predecessors": [], "target_table": "silver.t5"},
            {"id": "P6", "title": "Stalled Pre-Wave", "status": "Pre-Wave", "wave": "Wave 2", "predecessors": [], "target_table": "silver.t6"},
            {"id": "C1", "title": "Child 1", "status": "IMP", "wave": "Wave 2", "predecessors": ["P1", "P2", "P3", "P4", "P5", "P6", "SEM_PBI_ORPHAN"]},
            {"id": "C2", "title": "Grandchild", "status": "New", "wave": "Wave 3", "predecessors": ["C1"]},
        ]
        p2c, c2p, card_map = self.analyzer.build_graph(cards)
        impact = self.analyzer.calculate_cascade_impact(p2c, card_map)
        p1_impact = next(item for item in impact if item["parent_id"] == "P1")
        self.assertEqual(p1_impact["cascade_unblocked_count"], 2)

        lanes = {
            item["parent_id"]: item["lane_key"]
            for item in self.analyzer.classify_into_8_lanes(card_map, p2c, c2p)
        }
        self.assertEqual(lanes["P1"], "LANE_1")
        self.assertEqual(lanes["P2"], "LANE_5")
        self.assertEqual(lanes["P3"], "LANE_2")
        self.assertEqual(lanes["P4"], "LANE_4")
        self.assertEqual(lanes["P5"], "LANE_3C")
        self.assertEqual(lanes["P6"], "LANE_3B")
        self.assertEqual(lanes["SEM_PBI_ORPHAN"], "LANE_6")

    def test_detect_wave_inversions_and_duplicates(self) -> None:
        cards = [
            {"id": "A", "title": "mig: orders_daily", "status": "New", "wave": "Wave 6", "predecessors": [], "target_table": "gold.orders"},
            {"id": "B", "title": "feat: orders-daily", "status": "New", "wave": "Wave 2", "predecessors": ["A"], "target_table": "gold.orders"},
        ]
        _, c2p, _ = self.analyzer.build_graph(cards)
        inversions = self.analyzer.detect_wave_inversions(cards, c2p)
        self.assertEqual(len(inversions), 1)
        self.assertEqual(inversions[0]["inversion_severity"], "CRITICAL")

        duplicates = self.analyzer.detect_duplicates(cards)
        self.assertEqual(len(duplicates), 1)
        self.assertEqual({c["id"] for c in duplicates[0]["cards"]}, {"A", "B"})

    def test_identify_quick_wins(self) -> None:
        cards = [
            {"id": "Q1", "title": "Blocked Ready", "status": "IMP", "upstream_sources": ["silver.ready_tbl"]},
            {"id": "Q2", "title": "Blocked Empty", "status": "IMP", "upstream_sources": ["silver.empty_tbl"]},
        ]
        analyzer = CriticalPathAndWaveAnalyzer(dry_run=False)
        wins = analyzer.identify_quick_wins(
            cards,
            {},
            live_dwh_tables={"silver.ready_tbl": 12000, "silver.empty_tbl": 0},
        )
        self.assertEqual([w["card_id"] for w in wins], ["Q1"])


class TestDataformCrossProjectGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.guard = DataformCrossProjectGuard(dry_run=False)

    def test_is_cross_project_detection(self) -> None:
        self.assertTrue(self.guard.is_cross_project("acme-a-dwh-prod", "acme-p-lake-prod"))
        self.assertTrue(self.guard.is_cross_project("a-analytics", "i-ingestion"))
        self.assertFalse(self.guard.is_cross_project("acme-a-dwh-prod", "acme-a-dwh-prod"))
        self.assertFalse(self.guard.is_cross_project("acme-a-dwh-prod", ""))

    def test_purge_forbidden_artifacts_respects_apply_fixes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            defs = Path(tmp) / "definitions"
            (defs / "05_data_migration").mkdir(parents=True)
            (defs / "00_ddl").mkdir(parents=True)
            bad1 = defs / "05_data_migration" / "backfill_orders.sqlx"
            bad2 = defs / "00_ddl" / "create_orders.sqlx"
            bad1.write_text("-- forbidden", encoding="utf-8")
            bad2.write_text("-- forbidden", encoding="utf-8")

            findings = self.guard.purge_forbidden_artifacts(defs, apply_fixes=False)
            self.assertEqual(len(findings), 2)
            self.assertTrue(bad1.exists() and bad2.exists())

            self.guard.purge_forbidden_artifacts(defs, apply_fixes=True)
            self.assertFalse(bad1.exists())
            self.assertFalse(bad2.exists())

    def test_audit_and_fix_sources_injects_utils_project_id(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sources = Path(tmp) / "01_sources"
            sources.mkdir()
            src = sources / "raw_orders.sqlx"
            src.write_text(
                'config {\n  type: "declaration",\n  database: "acme-p-raw-prod",\n  schema: "bronze",\n  name: "raw_orders"\n}\n',
                encoding="utf-8",
            )

            findings = self.guard.audit_and_fix_sources(
                sources, target_project="acme-a-dwh-prod", apply_fixes=True
            )
            self.assertEqual(findings[0]["issue"], "MISSING_UTILS_PROJECT_ID")
            updated = src.read_text(encoding="utf-8")
            self.assertIn('database: utils.projectId("acme-p-raw-prod")', updated)

    def test_audit_and_fix_models_heals_groupby_and_refs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            models = Path(tmp) / "03_silver"
            models.mkdir()
            model = models / "fct_orders.sqlx"
            model.write_text(
                'SELECT id, COUNT(*) FROM ${ref("raw_orders")} GROUP BY id AS order_id;\n'
                'SELECT ${ref("p", "s", "t")};\n',
                encoding="utf-8",
            )
            findings = self.guard.audit_and_fix_models(models, apply_fixes=True)
            issues = {f["issue"] for f in findings}
            self.assertIn("INVALID_THREE_ARG_REF", issues)
            self.assertIn("SINGLE_ARG_REF", issues)
            self.assertIn("INVALID_GROUP_BY_ALIAS", issues)

            healed = model.read_text(encoding="utf-8")
            self.assertIn('${ref("bronze_raw", "raw_orders")}', healed)
            self.assertNotIn("GROUP BY id AS order_id", healed)

    def test_audit_and_fix_assertions_and_dag_yaml(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            assertions = Path(tmp) / "05_assertions"
            dags = Path(tmp) / "dags"
            assertions.mkdir()
            dags.mkdir()

            af = assertions / "assert_orders.sqlx"
            af.write_text('config {\n  type: "assertion"\n}\nSELECT 1 WHERE FALSE\n', encoding="utf-8")
            df = dags / "dag_orders.yaml"
            df.write_text("dag_id: dag_orders\nschedule: '@daily'\n", encoding="utf-8")

            a_findings = self.guard.audit_and_fix_assertions(assertions, target_table="fct_orders", apply_fixes=True)
            d_findings = self.guard.audit_dag_yaml(dags, "acme-p-raw", "acme-a-dwh", apply_fixes=True)

            self.assertEqual(a_findings[0]["issue"], "ASSERTION_MISSING_DEPENDENCIES")
            self.assertIn('dependencies: ["fct_orders"]', af.read_text(encoding="utf-8"))
            self.assertEqual(d_findings[0]["issue"], "DAG_MISSING_VARS_PROJECT_ID")
            self.assertIn('"project_id": "acme-p-raw"', df.read_text(encoding="utf-8"))


class TestBoardGovernorAndTelemetry(unittest.TestCase):
    def test_governance_lock_blocks_unauthorized_caller(self) -> None:
        gov = BoardWorkflowGovernor(caller_identity="manual_script_user", dry_run=True)
        res = gov.move_card("CARD-1", "Ready")
        self.assertEqual(res["status"], "BLOCKED_BY_GOVERNANCE_LOCK")

    def test_safe_wef_move_and_tags_and_sre_synthesis(self) -> None:
        gov = BoardWorkflowGovernor(caller_identity="autonomous_refinement_worker", dry_run=True)
        res = gov.move_card("CARD-2", "Refining", subcolumn_done=True, current_state="Active")
        self.assertEqual(res["status"], "MOVED_SIMULATED")
        self.assertNotIn("System.State", res["payload_fields"])
        self.assertTrue(res["payload_fields"]["WEF_Kanban.Column.Done"])

        tags = gov.update_tags("CARD-2", add_tags=["Refined", "fast-track"], remove_tags=["ready-refinement"])
        self.assertEqual(tags["tags"], "Refined; fast-track")

        summary = gov.format_batch_communication_list(["CARD-1"], ["CARD-2"])
        self.assertIn("CARD-1", summary)
        self.assertIn("CARD-2", summary)

        sre_md = gov.synthesize_sre_requests([
            {"resource_type": "BIGQUERY_DATASET", "resource_id": "silver_sales", "details": "Missing dataset"},
            {"resource_type": "SECRET_MANAGER", "resource_id": "s-api-key", "details": "Missing secret"},
        ])
        self.assertIn("BigQuery Datasets", sre_md)
        self.assertIn("Secret Manager Vaults", sre_md)

    def test_office_openxml_and_telemetry_exports(self) -> None:
        exporter = ExecutiveTelemetryExporter(dry_run=True)
        metrics = exporter.consolidate_metrics([])
        self.assertEqual(metrics["summary"]["first_time_right_percent"], 100.0)
        self.assertGreater(metrics["summary"]["speedup_factor_deterministic"], 200.0)

        with tempfile.TemporaryDirectory() as tmp:
            xlsx_path = Path(tmp) / "report.xlsx"
            pptx_path = Path(tmp) / "deck.pptx"
            exporter.export_xlsx(metrics, str(xlsx_path))
            exporter.export_pptx(metrics, str(pptx_path))

            with zipfile.ZipFile(xlsx_path, "r") as zf:
                self.assertIn("xl/workbook.xml", zf.namelist())
                self.assertIn("xl/worksheets/sheet1.xml", zf.namelist())

            with zipfile.ZipFile(pptx_path, "r") as zf:
                self.assertIn("ppt/presentation.xml", zf.namelist())
                self.assertIn("ppt/slides/slide1.xml", zf.namelist())

    def test_office_helpers_direct(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            x = create_minimal_xlsx({"KPIs": [["Metric", "Value"], ["Tokens", 0]]}, str(Path(tmp) / "k.xlsx"))
            p = create_corporate_pptx([{"title": "T", "subtitle": "S", "bullets": ["B1"]}], str(Path(tmp) / "d.pptx"))
            self.assertTrue(Path(x).exists() and Path(p).exists())


class TestRefinerValidators(unittest.TestCase):
    def test_business_logic_validator_catches_downgrade_and_wrapped_partition(self) -> None:
        validator = BusinessLogicValidator(dry_run=True)
        with tempfile.TemporaryDirectory() as tmp:
            art = Path(tmp)
            model_dir = art / "definitions" / "03_silver"
            model_dir.mkdir(parents=True)
            (model_dir / "fct_sales.sqlx").write_text(
                'config {\n  type: "table",\n  schema: "silver_sales"\n}\n'
                'SELECT order_id FROM ${ref("bronze_raw", "orders")} '
                'WHERE DATE(event_ts) >= CURRENT_DATE() - INTERVAL 3 DAY\n',
                encoding="utf-8",
            )
            ctx = {
                "target_table": "fct_sales",
                "target_dataset": "silver_sales",
                "table_type": "incremental",
                "partition_field": "event_ts",
                "legacy_source_code": "MERGE INTO silver_sales.fct_sales -- start_date",
            }
            res = validator.validate_all(ctx, str(art))
            failed = set(res.rules_failed)
            self.assertIn("BL_01", failed)
            self.assertIn("BL_05", failed)

    def test_business_logic_validator_detects_missing_target(self) -> None:
        validator = BusinessLogicValidator(dry_run=True)
        with tempfile.TemporaryDirectory() as tmp:
            res = validator.validate_all(
                {"target_table": "missing_tbl", "table_type": "incremental"}, tmp
            )
            self.assertIn("BL_00", res.rules_failed)

    def test_business_logic_validator_extended_guards_bl33_to_bl64(self) -> None:
        validator = BusinessLogicValidator(dry_run=True)
        with tempfile.TemporaryDirectory() as tmp:
            art = Path(tmp)
            model_dir = art / "definitions" / "03_silver"
            model_dir.mkdir(parents=True)
            (model_dir / "fct_monthly.sqlx").write_text(
                'config {\n  type: "table",\n  schema: "silver_fin"\n}\n'
                'SELECT DATETIME(TIMESTAMP(DATETIME(ts, "America/Sao_Paulo"))) AS dt\n'
                'FROM ${ref("bronze_raw", "events")}\n'
                'WHERE dt = COALESCE(NULLIF("${start_date}", ""), CURRENT_DATE())\n'
                '  AND ano_mes = CURRENT_DATE() - INTERVAL 3 DAY\n',
                encoding="utf-8",
            )
            ctx = {
                "target_table": "fct_monthly",
                "target_dataset": "silver_fin",
                "table_type": "incremental",
                "requires_backfill": True,
                "ai_ml_detected": True,
                "legacy_source_code": "SELECT ai_query('endpoint', text) FROM src",
            }
            res = validator.validate_all(ctx, str(art))
            failed = set(res.rules_failed)
            for expected_rule in ("BL_33", "BL_34", "BL_58", "BL_63", "BL_64"):
                self.assertIn(expected_rule, failed)

    def test_fast_track_classifier_tiers(self) -> None:
        ft = FastTrackValidator()
        self.assertEqual(ft.classify({}, confidence_score=5, upstream_ready=True).tier, "fast-track")
        self.assertEqual(ft.classify({}, confidence_score=5, upstream_ready=False).tier, "fast-track-pending")
        self.assertEqual(ft.classify({"ai_ml_detected": True}, confidence_score=5).tier, "complex-review")
        self.assertEqual(ft.classify({"requires_backfill": True}, confidence_score=5).tier, "complex-review")
        self.assertEqual(ft.classify({"targets": [1, 2, 3, 4]}, confidence_score=5).tier, "complex-review")


class TestEndToEndCLISmoke(unittest.TestCase):
    def test_autonomous_worker_cycle_dry_run(self) -> None:
        worker = AutonomousRefinementWorker(dry_run=True)
        res = worker.execute_cycle(max_cards=2)
        self.assertEqual(res["processed_refinement_cards"], 2)
        self.assertEqual(res["processed_impediments"], 1)
        self.assertTrue(all(r["status"] == "REFINED_KEPT_IN_REFINING" for r in res["refinement_results"]))

    def test_all_skill_clis_exit_zero_in_dry_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            commands = [
                [
                    sys.executable,
                    str(REPO_ROOT / "skills/cloud-preflight-infra-auditor/scripts/audit_orchestrator.py"),
                    "--manifest", str(REPO_ROOT / "skills/cloud-preflight-infra-auditor/examples/sample_manifest.json"),
                    "--phase", "pre_refinement", "--dry-run", "--output-md", str(Path(tmp) / "preflight.md"),
                ],
                [
                    sys.executable,
                    str(REPO_ROOT / "skills/data-lineage-upstream-validator/scripts/validate_lineage.py"),
                    "--config", str(REPO_ROOT / "skills/data-lineage-upstream-validator/examples/sample_lineage_graph.json"),
                    "--dry-run", "--output-md", str(Path(tmp) / "lineage.md"),
                ],
                [
                    sys.executable,
                    str(REPO_ROOT / "skills/hybrid-impediment-investigator/scripts/hybrid_investigator_orchestrator.py"),
                    "--history-json", str(REPO_ROOT / "skills/hybrid-impediment-investigator/examples/sample_impediment_history.json"),
                    "--dry-run", "--output-md", str(Path(tmp) / "imp.md"),
                ],
                [
                    sys.executable,
                    str(REPO_ROOT / "tools/critical_path_and_wave_analyzer.py"),
                    "--dry-run", "--output", str(Path(tmp) / "cp.md"),
                ],
                [
                    sys.executable,
                    str(REPO_ROOT / "tools/executive_telemetry_exporter.py"),
                    "--dry-run", "--output", str(Path(tmp) / "finops.md"),
                ],
            ]
            for cmd in commands:
                proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
                self.assertEqual(proc.returncode, 0, f"Command failed: {cmd}\nSTDERR: {proc.stderr}")


if __name__ == "__main__":
    unittest.main()
