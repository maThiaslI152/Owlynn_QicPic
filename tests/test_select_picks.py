"""Unit tests for select_picks_for_cluster() in core/balance.py."""

from __future__ import annotations

import datetime as dt
import logging

import numpy as np
import pytest

from core.balance import AssetCandidate, select_picks_for_cluster


# ---------------------------------------------------------------------------
# Helper factories
# ---------------------------------------------------------------------------


def _make_candidate(
    asset_id: int,
    quality_score: float = 0.8,
    captured_at: dt.datetime | None = None,
    embedding: np.ndarray | None = None,
) -> AssetCandidate:
    """Create an AssetCandidate with sensible defaults."""
    if captured_at is None:
        captured_at = dt.datetime(2024, 1, 1, 12, 0, 0) + dt.timedelta(minutes=asset_id)
    return AssetCandidate(
        asset_id=asset_id,
        quality_score=quality_score,
        captured_at=captured_at,
        embedding=embedding,
    )


# ---------------------------------------------------------------------------
# Basic Selection Tests
# ---------------------------------------------------------------------------


class TestBasicSelection:
    """Tests for basic pick selection behavior."""

    def test_selects_highest_quality(self):
        """Selects candidates in quality score order."""
        candidates = [
            _make_candidate(1, quality_score=0.5),
            _make_candidate(2, quality_score=0.9),
            _make_candidate(3, quality_score=0.7),
        ]
        result = select_picks_for_cluster(candidates, allocation=2)
        assert result == [2, 3]

    def test_respects_allocation_limit(self):
        """Returns at most `allocation` picks."""
        candidates = [_make_candidate(i, quality_score=0.9 - i * 0.1) for i in range(10)]
        result = select_picks_for_cluster(candidates, allocation=3)
        assert len(result) == 3

    def test_empty_candidates(self):
        """Returns empty list for empty candidates."""
        result = select_picks_for_cluster([], allocation=5)
        assert result == []

    def test_zero_allocation(self):
        """Returns empty list for zero allocation."""
        candidates = [_make_candidate(1)]
        result = select_picks_for_cluster(candidates, allocation=0)
        assert result == []

    def test_allocation_exceeds_candidates(self):
        """Selects all candidates when allocation exceeds count."""
        candidates = [
            _make_candidate(1, quality_score=0.9),
            _make_candidate(2, quality_score=0.8),
        ]
        result = select_picks_for_cluster(candidates, allocation=5)
        assert len(result) == 2
        assert set(result) == {1, 2}


# ---------------------------------------------------------------------------
# Temporal Spread Constraint Tests
# ---------------------------------------------------------------------------


class TestTemporalSpread:
    """Tests for minimum time gap enforcement."""

    def test_enforces_min_time_gap(self):
        """Candidates too close in time are skipped in first pass."""
        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(seconds=30)),
            _make_candidate(3, quality_score=0.8, captured_at=base + dt.timedelta(seconds=120)),
        ]
        result = select_picks_for_cluster(candidates, allocation=2, min_time_gap_seconds=60)
        # Should pick 1 (best) and 3 (passes time gap), skip 2 (too close to 1)
        assert result == [1, 3]

    def test_time_gap_zero_allows_all(self):
        """With min_time_gap=0, all candidates pass time constraint."""
        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(seconds=1)),
            _make_candidate(3, quality_score=0.8, captured_at=base + dt.timedelta(seconds=2)),
        ]
        result = select_picks_for_cluster(candidates, allocation=3, min_time_gap_seconds=0)
        assert len(result) == 3

    def test_fallback_when_time_gap_prevents_filling(self, caplog):
        """Falls back to best remaining when time gap prevents filling allocation."""
        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        # All candidates within 30 seconds of each other
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(seconds=10)),
            _make_candidate(3, quality_score=0.8, captured_at=base + dt.timedelta(seconds=20)),
        ]
        with caplog.at_level(logging.WARNING):
            result = select_picks_for_cluster(candidates, allocation=3, min_time_gap_seconds=60)

        # Should select all 3 (first pass gets 1, fallback gets 2 and 3)
        assert len(result) == 3
        assert set(result) == {1, 2, 3}
        assert "Temporal spread constraint" in caplog.text

    def test_time_gap_checked_against_all_selected(self):
        """Time gap is checked against ALL already-selected, not just the previous one."""
        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.95, captured_at=base),
            _make_candidate(2, quality_score=0.9, captured_at=base + dt.timedelta(seconds=120)),
            # This one is 90s from candidate 1 but only 30s from candidate 2
            _make_candidate(3, quality_score=0.85, captured_at=base + dt.timedelta(seconds=90)),
        ]
        result = select_picks_for_cluster(candidates, allocation=2, min_time_gap_seconds=60)
        # Picks 1 (best), then 2 (120s from 1, passes). 3 is only 30s from 2.
        assert result == [1, 2]


# ---------------------------------------------------------------------------
# Diversity Bonus (Penalty) Tests
# ---------------------------------------------------------------------------


class TestDiversityPenalty:
    """Tests for embedding diversity penalty."""

    def test_similar_embedding_penalized(self):
        """Candidate with similar embedding to selected gets penalized."""
        emb_a = np.array([1.0, 0.0, 0.0])
        emb_b = np.array([0.99, 0.1, 0.0])  # Very similar to emb_a
        emb_c = np.array([0.0, 1.0, 0.0])   # Very different from emb_a

        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base, embedding=emb_a),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(minutes=5), embedding=emb_b),
            _make_candidate(3, quality_score=0.84, captured_at=base + dt.timedelta(minutes=10), embedding=emb_c),
        ]
        # After selecting candidate 1, candidate 2 (similar embedding) gets penalized
        # 0.85 * 0.5 = 0.425, which is less than 0.84 (candidate 3)
        result = select_picks_for_cluster(
            candidates, allocation=2, min_time_gap_seconds=0, diversity_threshold=0.3
        )
        assert result[0] == 1
        assert result[1] == 3  # 3 preferred over 2 due to diversity penalty

    def test_no_penalty_when_embeddings_distant(self):
        """No penalty when embedding distance exceeds threshold."""
        emb_a = np.array([1.0, 0.0, 0.0])
        emb_b = np.array([0.0, 1.0, 0.0])  # Orthogonal = distance 1.0

        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base, embedding=emb_a),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(minutes=5), embedding=emb_b),
        ]
        result = select_picks_for_cluster(
            candidates, allocation=2, min_time_gap_seconds=0, diversity_threshold=0.3
        )
        # Both selected in quality order, no penalty applied
        assert result == [1, 2]

    def test_no_penalty_without_embeddings(self):
        """No penalty when candidates have no embeddings."""
        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(minutes=5)),
        ]
        result = select_picks_for_cluster(
            candidates, allocation=2, min_time_gap_seconds=0, diversity_threshold=0.3
        )
        assert result == [1, 2]

    def test_selected_embeddings_from_other_clusters(self):
        """Pre-existing selected_embeddings affect diversity penalty."""
        prior_emb = np.array([1.0, 0.0, 0.0])
        emb_similar = np.array([0.98, 0.1, 0.0])  # Similar to prior
        emb_different = np.array([0.0, 0.0, 1.0])  # Different from prior

        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base, embedding=emb_similar),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(minutes=5), embedding=emb_different),
        ]
        result = select_picks_for_cluster(
            candidates,
            allocation=1,
            min_time_gap_seconds=0,
            diversity_threshold=0.3,
            selected_embeddings=[prior_emb],
        )
        # Candidate 1 (0.9) gets penalized to 0.45, candidate 2 (0.85) wins
        assert result == [2]


# ---------------------------------------------------------------------------
# Duplicate Group Exclusion Tests
# ---------------------------------------------------------------------------


class TestDuplicateGroupExclusion:
    """Tests for duplicate group filtering."""

    def test_excludes_same_duplicate_group(self):
        """Assets in same duplicate group as selected are excluded."""
        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(minutes=5)),
            _make_candidate(3, quality_score=0.8, captured_at=base + dt.timedelta(minutes=10)),
        ]
        # Assets 1 and 2 are in the same duplicate group
        duplicate_groups = {1: 100, 2: 100, 3: 200}

        result = select_picks_for_cluster(
            candidates, allocation=2, min_time_gap_seconds=0, duplicate_groups=duplicate_groups
        )
        # Should pick 1 (best), then 3 (2 is excluded as duplicate of 1)
        assert result == [1, 3]

    def test_no_duplicate_groups_no_exclusion(self):
        """Without duplicate_groups, no exclusion happens."""
        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(minutes=5)),
        ]
        result = select_picks_for_cluster(candidates, allocation=2, min_time_gap_seconds=0)
        assert result == [1, 2]

    def test_all_in_same_group_selects_one(self):
        """When all candidates share a duplicate group, only one is selected."""
        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(minutes=5)),
            _make_candidate(3, quality_score=0.8, captured_at=base + dt.timedelta(minutes=10)),
        ]
        duplicate_groups = {1: 100, 2: 100, 3: 100}

        result = select_picks_for_cluster(
            candidates, allocation=3, min_time_gap_seconds=0, duplicate_groups=duplicate_groups
        )
        assert result == [1]


# ---------------------------------------------------------------------------
# Combined Constraints Tests
# ---------------------------------------------------------------------------


class TestCombinedConstraints:
    """Tests combining multiple constraints."""

    def test_time_gap_and_duplicates(self):
        """Both time gap and duplicate constraints applied together."""
        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.95, captured_at=base),
            _make_candidate(2, quality_score=0.9, captured_at=base + dt.timedelta(seconds=30)),  # too close to 1
            _make_candidate(3, quality_score=0.85, captured_at=base + dt.timedelta(minutes=2)),
            _make_candidate(4, quality_score=0.8, captured_at=base + dt.timedelta(minutes=3)),  # dup of 3
        ]
        duplicate_groups = {3: 50, 4: 50}

        result = select_picks_for_cluster(
            candidates, allocation=3, min_time_gap_seconds=60, duplicate_groups=duplicate_groups
        )
        # Pick 1 (best, passes all), pick 3 (2min from 1, passes time gap)
        # Pick 4 excluded (dup of 3), pick 2 fails time gap in first pass
        # Fallback: pick 2 (best remaining ignoring time gap)
        assert 1 in result
        assert 3 in result
        assert 4 not in result
        assert len(result) == 3

    def test_diversity_and_time_gap(self):
        """Diversity penalty and time gap work together."""
        emb_a = np.array([1.0, 0.0, 0.0])
        emb_b = np.array([0.99, 0.05, 0.0])  # Very similar to a
        emb_c = np.array([0.0, 1.0, 0.0])    # Different

        base = dt.datetime(2024, 1, 1, 12, 0, 0)
        candidates = [
            _make_candidate(1, quality_score=0.9, captured_at=base, embedding=emb_a),
            _make_candidate(2, quality_score=0.85, captured_at=base + dt.timedelta(minutes=2), embedding=emb_b),
            _make_candidate(3, quality_score=0.84, captured_at=base + dt.timedelta(minutes=4), embedding=emb_c),
        ]
        result = select_picks_for_cluster(
            candidates, allocation=2, min_time_gap_seconds=60, diversity_threshold=0.3
        )
        # After selecting 1, candidate 2 gets penalized (0.85*0.5=0.425 < 0.84)
        # So 3 is preferred
        assert result == [1, 3]
