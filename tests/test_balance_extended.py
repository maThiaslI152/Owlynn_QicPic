"""Extended unit tests for core/balance.py — cross-strategy comparison, stress tests, and rounding consistency."""

from __future__ import annotations

import pytest

from core.balance import (
    BalanceStrategy,
    ClusterInfo,
    compute_cluster_allocations,
    _largest_remainder_allocate,
)


# ---------------------------------------------------------------------------
# Cross-Strategy Comparison Tests
# ---------------------------------------------------------------------------


class TestCrossStrategyComparison:
    """Tests verifying that different strategies produce different results for the same input."""

    def test_equal_vs_proportional_unequal_clusters(self):
        """Equal and Proportional produce different allocations for unequal clusters."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100),
            ClusterInfo(cluster_id=2, asset_count=20),
            ClusterInfo(cluster_id=3, asset_count=10),
        ]
        equal_result = compute_cluster_allocations(clusters, target_total=12, strategy=BalanceStrategy.EQUAL)
        prop_result = compute_cluster_allocations(clusters, target_total=12, strategy=BalanceStrategy.PROPORTIONAL)

        # Both must sum to target
        assert sum(equal_result.values()) == 12
        assert sum(prop_result.values()) == 12

        # Equal gives same to each; proportional gives more to larger clusters
        assert equal_result[1] == equal_result[2] == equal_result[3] == 4
        assert prop_result[1] > prop_result[2] > prop_result[3]

    def test_highlight_vs_proportional_with_vip(self):
        """Highlight mode gives VIP clusters more than Proportional would."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=50, is_vip=True),
            ClusterInfo(cluster_id=2, asset_count=50, is_vip=False),
        ]
        prop_result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.PROPORTIONAL)
        highlight_result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.HIGHLIGHT)

        # Proportional: equal asset counts → equal allocation
        assert prop_result[1] == prop_result[2] == 5

        # Highlight: VIP gets more
        assert highlight_result[1] > highlight_result[2]
        assert sum(highlight_result.values()) == 10

    def test_activity_vs_equal_with_different_weights(self):
        """Activity mode allocates differently from Equal when weights differ."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=50, activity_weight=1.0),
            ClusterInfo(cluster_id=2, asset_count=50, activity_weight=9.0),
        ]
        equal_result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.EQUAL)
        activity_result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.ACTIVITY)

        # Equal: same allocation regardless of weight
        assert equal_result[1] == equal_result[2] == 5

        # Activity: cluster 2 gets much more
        assert activity_result[2] > activity_result[1]
        assert sum(activity_result.values()) == 10

    def test_all_strategies_same_sum(self):
        """All four strategies produce allocations summing to target_total."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=40, is_vip=True, activity_weight=3.0),
            ClusterInfo(cluster_id=2, asset_count=30, is_vip=False, activity_weight=5.0),
            ClusterInfo(cluster_id=3, asset_count=20, is_vip=False, activity_weight=2.0),
        ]
        target = 15

        for strategy in BalanceStrategy:
            result = compute_cluster_allocations(clusters, target_total=target, strategy=strategy)
            assert sum(result.values()) == target, f"{strategy.value} sum != {target}"


# ---------------------------------------------------------------------------
# Stress Tests with Many Clusters
# ---------------------------------------------------------------------------


class TestManyClusterStress:
    """Stress tests with large numbers of clusters."""

    def test_20_clusters_proportional(self):
        """20 clusters with varying sizes, proportional allocation sums correctly."""
        clusters = [
            ClusterInfo(cluster_id=i, asset_count=10 + i * 5)
            for i in range(1, 21)
        ]
        result = compute_cluster_allocations(clusters, target_total=50, strategy=BalanceStrategy.PROPORTIONAL)

        assert sum(result.values()) == 50
        assert len(result) == 20
        # Every cluster should get at least 1 (target 50 >= 20 clusters)
        for v in result.values():
            assert v >= 1

    def test_50_clusters_equal(self):
        """50 clusters with equal strategy and target matching cluster count."""
        clusters = [
            ClusterInfo(cluster_id=i, asset_count=100)
            for i in range(1, 51)
        ]
        result = compute_cluster_allocations(clusters, target_total=50, strategy=BalanceStrategy.EQUAL)

        assert sum(result.values()) == 50
        # Each cluster gets exactly 1
        for v in result.values():
            assert v == 1

    def test_100_clusters_proportional_large_target(self):
        """100 clusters with large target, all allocations valid."""
        clusters = [
            ClusterInfo(cluster_id=i, asset_count=i * 2)
            for i in range(1, 101)
        ]
        result = compute_cluster_allocations(clusters, target_total=500, strategy=BalanceStrategy.PROPORTIONAL)

        assert sum(result.values()) == 500
        assert len(result) == 100
        # No allocation exceeds asset_count
        for i, c in enumerate(clusters):
            assert result[c.cluster_id] <= c.asset_count

    def test_many_clusters_highlight_with_few_vips(self):
        """30 clusters, 3 VIPs, highlight mode distributes correctly."""
        clusters = []
        for i in range(1, 31):
            clusters.append(
                ClusterInfo(cluster_id=i, asset_count=20, is_vip=(i <= 3))
            )
        result = compute_cluster_allocations(clusters, target_total=60, strategy=BalanceStrategy.HIGHLIGHT)

        assert sum(result.values()) == 60
        # VIP clusters should get more than non-VIP clusters
        vip_avg = sum(result[i] for i in range(1, 4)) / 3
        non_vip_avg = sum(result[i] for i in range(4, 31)) / 27
        assert vip_avg > non_vip_avg


# ---------------------------------------------------------------------------
# Edge Case: All Clusters Have 1 Asset (All Strategies)
# ---------------------------------------------------------------------------


class TestAllClustersOneAsset:
    """Edge case: every cluster has exactly 1 asset."""

    def _make_single_asset_clusters(self, n: int) -> list[ClusterInfo]:
        return [ClusterInfo(cluster_id=i, asset_count=1) for i in range(1, n + 1)]

    def test_proportional_target_less_than_clusters(self):
        """Proportional with target < num_clusters: some get 0."""
        clusters = self._make_single_asset_clusters(5)
        result = compute_cluster_allocations(clusters, target_total=3, strategy=BalanceStrategy.PROPORTIONAL)

        assert sum(result.values()) == 3
        for v in result.values():
            assert v in (0, 1)

    def test_equal_target_equals_clusters(self):
        """Equal with target == num_clusters: each gets exactly 1."""
        clusters = self._make_single_asset_clusters(5)
        result = compute_cluster_allocations(clusters, target_total=5, strategy=BalanceStrategy.EQUAL)

        assert sum(result.values()) == 5
        for v in result.values():
            assert v == 1

    def test_highlight_target_less_than_clusters(self):
        """Highlight with VIPs and target < num_clusters."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=1, is_vip=True),
            ClusterInfo(cluster_id=2, asset_count=1, is_vip=False),
            ClusterInfo(cluster_id=3, asset_count=1, is_vip=False),
            ClusterInfo(cluster_id=4, asset_count=1, is_vip=False),
        ]
        result = compute_cluster_allocations(clusters, target_total=2, strategy=BalanceStrategy.HIGHLIGHT)

        assert sum(result.values()) == 2
        # VIP should be prioritized
        assert result[1] == 1
        for v in result.values():
            assert v in (0, 1)

    def test_activity_all_single_assets(self):
        """Activity mode with single-asset clusters and varying weights."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=1, activity_weight=5.0),
            ClusterInfo(cluster_id=2, asset_count=1, activity_weight=1.0),
            ClusterInfo(cluster_id=3, asset_count=1, activity_weight=1.0),
        ]
        result = compute_cluster_allocations(clusters, target_total=2, strategy=BalanceStrategy.ACTIVITY)

        assert sum(result.values()) == 2
        # Cluster 1 (highest weight) should get a pick
        assert result[1] == 1
        for v in result.values():
            assert v in (0, 1)

    def test_target_exceeds_all_single_assets(self):
        """Target exceeds total assets when all clusters have 1."""
        clusters = self._make_single_asset_clusters(3)
        result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.PROPORTIONAL)

        # Should cap at total available (3)
        assert sum(result.values()) == 3
        for v in result.values():
            assert v == 1


# ---------------------------------------------------------------------------
# Rounding Consistency: Sum Always Equals Target
# ---------------------------------------------------------------------------


class TestRoundingConsistency:
    """Parametrized tests ensuring sum always equals target for various inputs."""

    @pytest.mark.parametrize("target_total", [1, 2, 3, 5, 7, 10, 13, 17, 25, 50, 99])
    def test_proportional_sum_equals_target(self, target_total):
        """Proportional allocation sum equals target for various targets."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100),
            ClusterInfo(cluster_id=2, asset_count=73),
            ClusterInfo(cluster_id=3, asset_count=47),
            ClusterInfo(cluster_id=4, asset_count=31),
            ClusterInfo(cluster_id=5, asset_count=19),
        ]
        result = compute_cluster_allocations(clusters, target_total=target_total, strategy=BalanceStrategy.PROPORTIONAL)
        assert sum(result.values()) == target_total

    @pytest.mark.parametrize("target_total", [1, 2, 3, 5, 7, 10, 13, 17, 25, 50, 99])
    def test_equal_sum_equals_target(self, target_total):
        """Equal allocation sum equals target for various targets."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100),
            ClusterInfo(cluster_id=2, asset_count=100),
            ClusterInfo(cluster_id=3, asset_count=100),
            ClusterInfo(cluster_id=4, asset_count=100),
            ClusterInfo(cluster_id=5, asset_count=100),
        ]
        result = compute_cluster_allocations(clusters, target_total=target_total, strategy=BalanceStrategy.EQUAL)
        assert sum(result.values()) == target_total

    @pytest.mark.parametrize("target_total", [1, 2, 3, 5, 7, 10, 13, 17, 25, 50, 99])
    def test_highlight_sum_equals_target(self, target_total):
        """Highlight allocation sum equals target for various targets."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100, is_vip=True),
            ClusterInfo(cluster_id=2, asset_count=80, is_vip=False),
            ClusterInfo(cluster_id=3, asset_count=60, is_vip=True),
            ClusterInfo(cluster_id=4, asset_count=40, is_vip=False),
            ClusterInfo(cluster_id=5, asset_count=20, is_vip=False),
        ]
        result = compute_cluster_allocations(clusters, target_total=target_total, strategy=BalanceStrategy.HIGHLIGHT)
        assert sum(result.values()) == target_total

    @pytest.mark.parametrize("target_total", [1, 2, 3, 5, 7, 10, 13, 17, 25, 50, 99])
    def test_activity_sum_equals_target(self, target_total):
        """Activity allocation sum equals target for various targets."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100, activity_weight=2.5),
            ClusterInfo(cluster_id=2, asset_count=80, activity_weight=4.0),
            ClusterInfo(cluster_id=3, asset_count=60, activity_weight=1.0),
            ClusterInfo(cluster_id=4, asset_count=40, activity_weight=7.0),
            ClusterInfo(cluster_id=5, asset_count=20, activity_weight=3.0),
        ]
        result = compute_cluster_allocations(clusters, target_total=target_total, strategy=BalanceStrategy.ACTIVITY)
        assert sum(result.values()) == target_total

    @pytest.mark.parametrize("num_clusters", [2, 3, 5, 7, 10, 15, 20])
    def test_largest_remainder_sum_for_various_cluster_counts(self, num_clusters):
        """Largest-remainder method preserves sum for various cluster counts."""
        # Create raw allocations that don't divide evenly
        target = 17
        raw = [target / num_clusters] * num_clusters
        result = _largest_remainder_allocate(raw)
        assert sum(result) == target
        assert len(result) == num_clusters

    def test_rounding_with_extreme_imbalance(self):
        """Rounding works correctly with extreme size differences."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=1000),
            ClusterInfo(cluster_id=2, asset_count=1),
            ClusterInfo(cluster_id=3, asset_count=1),
        ]
        result = compute_cluster_allocations(clusters, target_total=10, strategy=BalanceStrategy.PROPORTIONAL)

        assert sum(result.values()) == 10
        # Small clusters should still get minimum 1 each (target 10 >= 3 clusters)
        assert result[2] >= 1
        assert result[3] >= 1

    def test_no_allocation_exceeds_asset_count(self):
        """No cluster ever gets more picks than its asset_count across strategies."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=3, is_vip=True, activity_weight=10.0),
            ClusterInfo(cluster_id=2, asset_count=5, is_vip=False, activity_weight=1.0),
            ClusterInfo(cluster_id=3, asset_count=2, is_vip=True, activity_weight=8.0),
        ]
        for strategy in BalanceStrategy:
            result = compute_cluster_allocations(clusters, target_total=8, strategy=strategy)
            for c in clusters:
                assert result[c.cluster_id] <= c.asset_count, (
                    f"{strategy.value}: cluster {c.cluster_id} got {result[c.cluster_id]} > {c.asset_count}"
                )
