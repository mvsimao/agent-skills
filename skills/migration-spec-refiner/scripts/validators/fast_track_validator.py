"""
Fast-Track Risk Classifier (fast_track_validator.py).

Deterministically classifies a refined migration card into one of three routing tiers:
- fast-track: Low-risk, straightforward SQL transformations (Categories A-D) passing 5/5 Confidence Scorecard.
- fast-track-pending: Low-risk structure with pending upstream or non-blocking review items.
- complex-review: High-risk patterns (AI/LLM Gateway, multi-file dispatch/egress, complex windowing,
  backfill protection triggers, or multi-region orchestration) requiring senior architect review.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List


@dataclass
class FastTrackClassification:
    tier: str  # fast-track | fast-track-pending | complex-review
    category: str  # A | B | C | D | COMPLEX
    reasons: List[str] = field(default_factory=list)
    score_out_of_5: int = 5


class FastTrackValidator:
    """Deterministic risk classifier for refinement routing tags."""

    def classify(
        self,
        context_locked: Dict[str, Any],
        confidence_score: int,
        upstream_ready: bool = True,
    ) -> FastTrackClassification:
        reasons: List[str] = []

        if context_locked.get("ai_ml_detected"):
            reasons.append("AI/LLM Gateway inference detected (requires complex-review).")
        if context_locked.get("file_dispatch_detected"):
            reasons.append("Multi-file dispatch / egress routing detected (requires complex-review).")
        if context_locked.get("requires_backfill"):
            reasons.append("Historical backfill protection active (requires complex-review).")
        if len(context_locked.get("targets", [])) > 3:
            reasons.append("High fan-out multi-target pipeline (>3 targets).")

        if reasons:
            return FastTrackClassification(
                tier="complex-review",
                category="COMPLEX",
                reasons=reasons,
                score_out_of_5=confidence_score,
            )

        if confidence_score < 5 or not upstream_ready:
            pending_reasons = []
            if confidence_score < 5:
                pending_reasons.append(f"Confidence Scorecard {confidence_score}/5 (<5).")
            if not upstream_ready:
                pending_reasons.append("One or more upstream dependencies not yet populated in DW.")
            return FastTrackClassification(
                tier="fast-track-pending",
                category="B",
                reasons=pending_reasons,
                score_out_of_5=confidence_score,
            )

        return FastTrackClassification(
            tier="fast-track",
            category="A",
            reasons=["5/5 Confidence Scorecard passed with low-risk SQL transformation profile."],
            score_out_of_5=confidence_score,
        )
