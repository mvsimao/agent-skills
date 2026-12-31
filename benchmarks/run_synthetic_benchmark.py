#!/usr/bin/env python3
"""
Reproducible Synthetic Benchmark for Agent Skills Deterministic Engine.

Generates a 100% synthetic 2,500-node 6-layer backlog DAG and a planted Dataform
SQLX anti-pattern corpus to independently measure:
1. Deterministic graph traversal & 8-lane classification latency (ms);
2. Pareto bottleneck isolation & wave inversion detection;
3. Semantic/architectural guard precision (planted bugs detected vs. clean files);
4. LLM token consumption (0 tokens for all deterministic stages).
"""

from __future__ import annotations

import json
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
TOOLS_DIR = REPO_ROOT / "tools"
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

from critical_path_and_wave_analyzer import CriticalPathAndWaveAnalyzer
from dataform_cross_project_guard import DataformCrossProjectGuard


def generate_synthetic_backlog(num_nodes: int = 2500) -> list[dict]:
    """Generates a deterministic 6-layer backlog DAG with 8 Pareto root blockers."""
    cards: list[dict] = []
    root_ids = [f"ROOT-{i:02d}" for i in range(1, 9)]

    for idx, rid in enumerate(root_ids, start=1):
        cards.append({
            "id": rid,
            "title": f"Synthetic Core Ingestion Pipeline {idx}",
            "status": "Done" if idx == 1 else ("Validation" if idx == 2 else "In Progress"),
            "wave": "Wave 6" if idx == 8 else "Wave 1",
            "predecessors": [],
            "target_table": f"silver_synthetic.core_entity_{idx}",
        })

    for i in range(1, num_nodes - len(root_ids) + 1):
        layer = (i % 6) + 1
        cid = f"CARD-{i:04d}"
        if layer == 1:
            preds = [root_ids[i % len(root_ids)]]
        else:
            prev_idx = max(1, i - 1)
            preds = [f"CARD-{prev_idx:04d}"] if i % 5 == 0 else [root_ids[i % len(root_ids)]]
        cards.append({
            "id": cid,
            "title": f"Synthetic Downstream Model #{i}",
            "status": "IMP" if i % 4 == 0 else "New",
            "wave": f"Wave {min(5, layer)}",
            "predecessors": preds,
            "upstream_sources": ["silver_synthetic.core_entity_1"] if i % 8 == 0 else [],
            "target_table": f"gold_synthetic.mart_{i}",
        })
    return cards


def run_guard_precision_benchmark() -> dict:
    """Runs DataformCrossProjectGuard against planted defects + clean controls."""
    guard = DataformCrossProjectGuard(dry_run=False)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        defs = root / "definitions"
        (defs / "05_data_migration").mkdir(parents=True)
        (defs / "01_sources").mkdir(parents=True)
        (defs / "03_silver").mkdir(parents=True)
        (defs / "05_assertions").mkdir(parents=True)
        (root / "dags").mkdir(parents=True)

        # 5 planted defects
        (defs / "05_data_migration" / "backfill_legacy.sqlx").write_text("-- forbidden", encoding="utf-8")
        (defs / "01_sources" / "raw_events.sqlx").write_text(
            'config { type: "declaration", database: "acme-p-raw", schema: "bronze", name: "raw_events" }\n',
            encoding="utf-8",
        )
        (defs / "03_silver" / "bad_model.sqlx").write_text(
            'SELECT id FROM ${ref("raw_events")} GROUP BY id AS uid;\n',
            encoding="utf-8",
        )
        (defs / "05_assertions" / "bad_assert.sqlx").write_text(
            'config { type: "assertion" }\nSELECT 1 WHERE FALSE\n',
            encoding="utf-8",
        )
        (root / "dags" / "bad_dag.yaml").write_text("dag_id: dag_bad\n", encoding="utf-8")

        # 2 clean controls (must yield 0 findings)
        (defs / "01_sources" / "clean_source.sqlx").write_text(
            'config { type: "declaration", database: utils.projectId("acme-p-raw"), schema: "bronze", name: "clean_source" }\n',
            encoding="utf-8",
        )
        (defs / "03_silver" / "clean_model.sqlx").write_text(
            'SELECT id FROM ${ref("bronze_raw", "clean_source")} GROUP BY id;\n',
            encoding="utf-8",
        )

        t0 = time.perf_counter()
        findings = []
        findings.extend(guard.purge_forbidden_artifacts(defs, apply_fixes=True))
        findings.extend(guard.audit_and_fix_sources(defs / "01_sources", "acme-a-dwh", apply_fixes=True))
        findings.extend(guard.audit_and_fix_models(defs / "03_silver", apply_fixes=True))
        findings.extend(guard.audit_and_fix_assertions(defs / "05_assertions", "fct_sales", apply_fixes=True))
        findings.extend(guard.audit_dag_yaml(root / "dags", "acme-p-raw", "acme-a-dwh", apply_fixes=True))

        # Re-audit after auto-healing to verify 0 remaining issues
        post_findings = []
        post_findings.extend(guard.purge_forbidden_artifacts(defs, apply_fixes=False))
        post_findings.extend(guard.audit_and_fix_sources(defs / "01_sources", "acme-a-dwh", apply_fixes=False))
        post_findings.extend(guard.audit_and_fix_models(defs / "03_silver", apply_fixes=False))
        post_findings.extend(guard.audit_and_fix_assertions(defs / "05_assertions", "fct_sales", apply_fixes=False))
        post_findings.extend(guard.audit_dag_yaml(root / "dags", "acme-p-raw", "acme-a-dwh", apply_fixes=False))
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)

        false_positives = [f for f in findings if "clean_" in f["file"]]
        return {
            "defects_detected": len(findings),
            "false_positives": len(false_positives),
            "post_autoheal_remaining_issues": len(post_findings),
            "elapsed_ms": elapsed_ms,
        }


def main() -> None:
    cards = generate_synthetic_backlog(2500)
    analyzer = CriticalPathAndWaveAnalyzer(dry_run=False)
    live_dwh = {"silver_synthetic.core_entity_1": 1_500_000}

    t0 = time.perf_counter()
    p2c, c2p, card_map = analyzer.build_graph(cards)
    impact = analyzer.calculate_cascade_impact(p2c, card_map)
    lanes = analyzer.classify_into_8_lanes(card_map, p2c, c2p, live_dwh_tables=live_dwh)
    inversions = analyzer.detect_wave_inversions(cards, c2p)
    quick_wins = analyzer.identify_quick_wins(cards, c2p, live_dwh_tables=live_dwh)
    duplicates = analyzer.detect_duplicates(cards)
    graph_elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)

    guard_metrics = run_guard_precision_benchmark()

    report = {
        "benchmark_edition": "100% Synthetic Vendor-Agnostic Suite",
        "llm_tokens_consumed": 0,
        "backlog_dag_benchmark": {
            "nodes_analyzed": len(cards),
            "elapsed_ms": graph_elapsed_ms,
            "top_bottleneck_parent": impact[0]["parent_id"] if impact else None,
            "top_bottleneck_cascade_reach": impact[0]["cascade_unblocked_count"] if impact else 0,
            "lanes_classified": len(lanes),
            "wave_inversions_detected": len(inversions),
            "quick_wins_identified": len(quick_wins),
            "duplicates_detected": len(duplicates),
        },
        "dataform_guard_benchmark": guard_metrics,
    }

    print(json.dumps(report, indent=2))
    assert guard_metrics["defects_detected"] >= 5, "Expected all planted defects to be caught"
    assert guard_metrics["false_positives"] == 0, "Expected zero false positives on clean controls"
    assert guard_metrics["post_autoheal_remaining_issues"] == 0, "Expected zero remaining issues after auto-heal"


if __name__ == "__main__":
    main()
