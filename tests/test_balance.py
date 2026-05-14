"""Unit tests for core/balance.py — BalanceStrategy enum and compute_cluster_allocations()."""

from __future__ import annotations

import pytest

from core.balance import (
    BalanceStrategy,
    ClusterInfo,
    compute_cluster_allocations,
    _largest_remainder_allocate,
)


# ---------------------------------------------------------------------------
# BalanceStrategy Enum Tests
# ---------------------------------------------------------------------------


class TestBalanceStrategy:
    """Tests for BalanceStrategy enum."""

    def test_has_four_modes(self):
        """Enum has exactly four modes."""
        assert len(BalanceStrategy) == 4

    def test_values(self):
        """Enum values match expected strings."""
        assert BalanceStrategy.EQUAL.value == "equal"
        assert BalanceStrategy.PROPORTIONAL.value == "proportional"
        assert BalanceStrategy.HIGHLIGHT.value == "highlight"
        assert BalanceStrategy.ACTIVITY.value == "activity"

    def test_from_string(self):
        """Can construct from string value."""
        assert BalanceStrategy("equal") == BalanceStrategy.EQUAL
        assert BalanceStrategy("proportional") == BalanceStrategy.PROPORTIONAL


# ---------------------------------------------------------------------------
# ClusterInfo Dataclass Tests
# ---------------------------------------------------------------------------


class TestClusterInfo:
    """Tests for ClusterInfo dataclass."""

    def test_defaults(self):
        """Default values for optional fields."""
        c = ClusterInfo(cluster_id=1, asset_count=10)
        assert c.is_vip is False
        assert c.activity_weight == 1.0

    def test_custom_values(self):
        """Custom values are stored correctly."""
        c = ClusterInfo(cluster_id=5, asset_count=20, is_vip=True, activity_weight=3.5)
        assert c.cluster_id == 5
        assert c.asset_count == 20
        assert c.is_vip is True
        assert c.activity_weight == 3.5


# ---------------------------------------------------------------------------
# _largest_remainder_allocate() Tests
# ---------------------------------------------------------------------------


class TestLargestRemainderAllocate:
    """Tests for the largest-remainder method helper."""

    def test_exact_integers_unchanged(self):
        """When allocations are already integers, no rounding needed."""
        result = _largest_remainder_allocate([3.0, 4.0, 3.0])
        assert result == [3, 4, 3]

    def test_sum_equals_target(self):
        """Sum of allocated values equals the target (rounded sum of inputs)."""
        raw = [2.5, 3.3, 4.2]
        result = _largest_remainder_allocate(raw)
        assert sum(result) == 10

    def test_largest_remainders_get_extra(self):
        """Entries with largest fractional parts get the extra units."""
        # 10 total: 3.33, 3.33, 3.33 → floors: 3,3,3 = 9, need 1 more
        # All remainders equal (0.33), so first by index gets it
        raw = [10 / 3, 10 / 3, 10 / 3]
        result = _largest_remainder_allocate(raw)
        assert sum(result) == 10
        # One of them should be 4, others 3
        assert sorted(result) == [3, 3, 4]

    def test_single_element(self):
        """Single element gets the full target."""
        result = _largest_remainder_allocate([7.0])
        assert result == [7]

    def test_empty_list(self):
        """Empty list returns empty list."""
        result = _largest_remainder_allocate([])
        assert result == []


# ---------------------------------------------------------------------------
# compute_cluster_allocations() — PROPORTIONAL Strategy Tests
# ---------------------------------------------------------------------------


class TestProportionalStrategy:
    """Tests for compute_cluster_allocations() with PROPORTIONAL strategy."""

    def test_basic_proportional(self):
        """Allocations are proportional to asset counts."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100),
            ClusterInfo(cluster_id=2, asset_count=50),
            ClusterInfo(cluster_id=3, asset_count=50),
        ]
        result = compute_cluster_allocations(clusters, target_total=20, strategy=BalanceStrategy.PROPORTIONAL)

        assert result[1] == 10  # 100/200 * 20 = 10
        assert result[2] == 5   # 50/200 * 20 = 5
        assert result[3] == 5   # 50/200 * 20 = 5
        assert sum(result.values()) == 20

    def test_sum_equals_target(self):
        """Sum of allocations always equals target_total."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=7),
            ClusterInfo(cluster_id=2, asset_count=3),
            ClusterInfo(cluster_id=3, asset_count=11),
        ]
        result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.PROPORTIONAL)
        assert sum(result.values()) == 10

    def test_minimum_one_per_cluster(self):
        """Every cluster gets at least 1 pick when target >= num_clusters."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100),
            ClusterInfo(cluster_id=2, asset_count=1),
            ClusterInfo(cluster_id=3, asset_count=1),
        ]
        result = compute_cluster_allocations(clusters, target_total=5, strategy=BalanceStrategy.PROPORTIONAL)

        assert result[2] >= 1
        assert result[3] >= 1
        assert sum(result.values()) == 5

    def test_target_exceeds_total_assets(self):
        """When target > total assets, allocate all available."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=5),
            ClusterInfo(cluster_id=2, asset_count=3),
        ]
        result = compute_cluster_allocations(clusters, target_total=100, strategy=BalanceStrategy.PROPORTIONAL)

        assert result[1] == 5
        assert result[2] == 3
        assert sum(result.values()) == 8

    def test_cap_at_asset_count(self):
        """No cluster gets more picks than its asset_count."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=2),
            ClusterInfo(cluster_id=2, asset_count=100),
        ]
        result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.PROPORTIONAL)

        assert result[1] <= 2
        assert result[2] <= 100
        assert sum(result.values()) == 10

    def test_surplus_redistribution(self):
        """When capping creates surplus, it's redistributed to uncapped clusters."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=2),   # would get ~5 proportionally but capped at 2
            ClusterInfo(cluster_id=2, asset_count=50),
        ]
        # Equal weights: each gets 5 proportionally, but cluster 1 capped at 2
        # Surplus of 3 goes to cluster 2
        result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.PROPORTIONAL)

        assert result[1] <= 2
        assert sum(result.values()) == 10

    def test_largest_remainder_rounding(self):
        """Fractional allocations are rounded using largest-remainder method."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=33),
            ClusterInfo(cluster_id=2, asset_count=33),
            ClusterInfo(cluster_id=3, asset_count=34),
        ]
        result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.PROPORTIONAL)

        # Sum must be exactly 10
        assert sum(result.values()) == 10
        # Each should be close to 3.3
        for v in result.values():
            assert v in (3, 4)


# ---------------------------------------------------------------------------
# compute_cluster_allocations() — EQUAL Strategy Tests
# ---------------------------------------------------------------------------


class TestEqualStrategy:
    """Tests for compute_cluster_allocations() with EQUAL strategy."""

    def test_basic_equal(self):
        """Equal strategy distributes evenly regardless of cluster size."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100),
            ClusterInfo(cluster_id=2, asset_count=10),
            ClusterInfo(cluster_id=3, asset_count=5),
        ]
        result = compute_cluster_allocations(clusters, target_total=9, strategy=BalanceStrategy.EQUAL)

        assert result[1] == 3
        assert result[2] == 3
        assert result[3] == 3
        assert sum(result.values()) == 9

    def test_equal_with_remainder(self):
        """Equal strategy handles non-divisible targets with largest-remainder."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=50),
            ClusterInfo(cluster_id=2, asset_count=50),
            ClusterInfo(cluster_id=3, asset_count=50),
        ]
        result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.EQUAL)

        assert sum(result.values()) == 10
        # Should be 3, 3, 4 or similar distribution
        values = sorted(result.values())
        assert values == [3, 3, 4]

    def test_equal_capped_at_asset_count(self):
        """Equal strategy caps at asset_count for small clusters."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=2),
            ClusterInfo(cluster_id=2, asset_count=2),
            ClusterInfo(cluster_id=3, asset_count=50),
        ]
        result = compute_cluster_allocations(clusters, target_total=12, strategy=BalanceStrategy.EQUAL)

        assert result[1] <= 2
        assert result[2] <= 2
        assert sum(result.values()) == 12

    def test_equal_minimum_one(self):
        """Equal strategy ensures minimum 1 per cluster when target >= num_clusters."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100),
            ClusterInfo(cluster_id=2, asset_count=100),
            ClusterInfo(cluster_id=3, asset_count=100),
        ]
        result = compute_cluster_allocations(clusters, target_total=3, strategy=BalanceStrategy.EQUAL)

        assert result[1] == 1
        assert result[2] == 1
        assert result[3] == 1


# ---------------------------------------------------------------------------
# Edge Cases
# ---------------------------------------------------------------------------


class TestEdgeCases:
    """Edge case tests for compute_cluster_allocations()."""

    def test_empty_clusters_list(self):
        """Empty cluster list returns empty dict."""
        result = compute_cluster_allocations([], target_total=10, strategy=BalanceStrategy.PROPORTIONAL)
        assert result == {}

    def test_single_cluster(self):
        """Single cluster gets all picks (capped at asset_count)."""
        clusters = [ClusterInfo(cluster_id=1, asset_count=20)]
        result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.PROPORTIONAL)
        assert result == {1: 10}

    def test_single_cluster_capped(self):
        """Single cluster capped at asset_count when target exceeds it."""
        clusters = [ClusterInfo(cluster_id=1, asset_count=5)]
        result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.PROPORTIONAL)
        assert result == {1: 5}

    def test_target_zero(self):
        """Target of 0 gives 0 to all clusters."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=10),
            ClusterInfo(cluster_id=2, asset_count=10),
        ]
        result = compute_cluster_allocations(clusters, target_total=0, strategy=BalanceStrategy.PROPORTIONAL)
        assert sum(result.values()) == 0

    def test_target_equals_num_clusters(self):
        """When target equals num_clusters, each cluster gets exactly 1."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=10),
            ClusterInfo(cluster_id=2, asset_count=20),
            ClusterInfo(cluster_id=3, asset_count=30),
        ]
        result = compute_cluster_allocations(clusters, target_total=3, strategy=BalanceStrategy.PROPORTIONAL)

        assert result[1] >= 1
        assert result[2] >= 1
        assert result[3] >= 1
        assert sum(result.values()) == 3

    def test_all_clusters_asset_count_one(self):
        """All clusters with 1 asset each, target less than num_clusters."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=1),
            ClusterInfo(cluster_id=2, asset_count=1),
            ClusterInfo(cluster_id=3, asset_count=1),
            ClusterInfo(cluster_id=4, asset_count=1),
            ClusterInfo(cluster_id=5, asset_count=1),
        ]
        result = compute_cluster_allocations(clusters, target_total=3, strategy=BalanceStrategy.EQUAL)

        assert sum(result.values()) == 3
        # Each allocation should be 0 or 1
        for v in result.values():
            assert v in (0, 1)

    def test_target_one_with_multiple_clusters(self):
        """Target of 1 with multiple clusters — only one cluster gets a pick."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=10),
            ClusterInfo(cluster_id=2, asset_count=20),
            ClusterInfo(cluster_id=3, asset_count=30),
        ]
        result = compute_cluster_allocations(clusters, target_total=1, strategy=BalanceStrategy.PROPORTIONAL)

        assert sum(result.values()) == 1
