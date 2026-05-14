"""Unit tests for Highlight mode: is_vip column migration and allocation logic."""

from __future__ import annotations

import sqlite3

import pytest

from core.balance import (
    BalanceStrategy,
    ClusterInfo,
    compute_cluster_allocations,
)
from core.indexer import init_db, _ensure_face_clusters_columns


# ---------------------------------------------------------------------------
# Migration Tests
# ---------------------------------------------------------------------------


class TestIsVipMigration:
    """Tests for _ensure_face_clusters_columns() adding is_vip column."""

    def test_adds_is_vip_column_to_fresh_db(self):
        """is_vip column is added after init_db() on a fresh database."""
        conn = sqlite3.connect(":memory:")
        init_db(conn)

        columns = {
            row[1] for row in conn.execute("PRAGMA table_info(face_clusters)").fetchall()
        }
        assert "is_vip" in columns
        conn.close()

    def test_is_vip_default_value_is_zero(self):
        """is_vip column defaults to 0 for new rows."""
        conn = sqlite3.connect(":memory:")
        init_db(conn)

        conn.execute(
            "INSERT INTO face_clusters (session_id, label, asset_count, created_at) "
            "VALUES (1, 'person_0', 10, '2024-01-01T00:00:00')"
        )
        row = conn.execute("SELECT is_vip FROM face_clusters WHERE label = 'person_0'").fetchone()
        assert row[0] == 0
        conn.close()

    def test_is_vip_can_be_set_to_one(self):
        """is_vip column can be updated to 1 for VIP clusters."""
        conn = sqlite3.connect(":memory:")
        init_db(conn)

        conn.execute(
            "INSERT INTO face_clusters (session_id, label, asset_count, created_at) "
            "VALUES (1, 'person_0', 10, '2024-01-01T00:00:00')"
        )
        conn.execute("UPDATE face_clusters SET is_vip = 1 WHERE label = 'person_0'")
        row = conn.execute("SELECT is_vip FROM face_clusters WHERE label = 'person_0'").fetchone()
        assert row[0] == 1
        conn.close()

    def test_idempotent_migration(self):
        """Calling _ensure_face_clusters_columns() twice does not error."""
        conn = sqlite3.connect(":memory:")
        init_db(conn)
        # Call again — should be a no-op
        _ensure_face_clusters_columns(conn)
        columns = {
            row[1] for row in conn.execute("PRAGMA table_info(face_clusters)").fetchall()
        }
        assert "is_vip" in columns
        conn.close()

    def test_migration_on_existing_table_without_column(self):
        """Migration adds is_vip to an existing face_clusters table that lacks it."""
        conn = sqlite3.connect(":memory:")
        # Create table without is_vip (simulating old schema)
        conn.execute(
            """
            CREATE TABLE face_clusters (
                id INTEGER PRIMARY KEY,
                session_id INTEGER NOT NULL,
                label TEXT NOT NULL,
                display_name TEXT,
                asset_count INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "INSERT INTO face_clusters (session_id, label, asset_count, created_at) "
            "VALUES (1, 'old_person', 5, '2024-01-01T00:00:00')"
        )

        # Run migration
        _ensure_face_clusters_columns(conn)

        columns = {
            row[1] for row in conn.execute("PRAGMA table_info(face_clusters)").fetchall()
        }
        assert "is_vip" in columns

        # Existing row should have default value 0
        row = conn.execute("SELECT is_vip FROM face_clusters WHERE label = 'old_person'").fetchone()
        assert row[0] == 0
        conn.close()


# ---------------------------------------------------------------------------
# Highlight Mode Allocation Tests
# ---------------------------------------------------------------------------


class TestHighlightModeAllocation:
    """Tests for compute_cluster_allocations() with HIGHLIGHT strategy."""

    def test_vip_gets_more_picks(self):
        """VIP cluster gets proportionally more picks than non-VIP with same asset count."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=50, is_vip=True),
            ClusterInfo(cluster_id=2, asset_count=50, is_vip=False),
        ]
        result = compute_cluster_allocations(
            clusters, target_total=12, strategy=BalanceStrategy.HIGHLIGHT, highlight_multiplier=2.0
        )

        # VIP weight = 50 * 2.0 = 100, non-VIP weight = 50 * 1.0 = 50
        # VIP gets 100/150 * 12 = 8, non-VIP gets 50/150 * 12 = 4
        assert result[1] == 8
        assert result[2] == 4
        assert sum(result.values()) == 12

    def test_no_vip_same_as_proportional(self):
        """When no clusters are VIP, Highlight mode behaves like Proportional."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=60, is_vip=False),
            ClusterInfo(cluster_id=2, asset_count=40, is_vip=False),
        ]
        highlight_result = compute_cluster_allocations(
            clusters, target_total=10, strategy=BalanceStrategy.HIGHLIGHT
        )
        proportional_result = compute_cluster_allocations(
            clusters, target_total=10, strategy=BalanceStrategy.PROPORTIONAL
        )

        assert highlight_result == proportional_result

    def test_custom_multiplier(self):
        """Custom highlight_multiplier changes VIP allocation."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=30, is_vip=True),
            ClusterInfo(cluster_id=2, asset_count=30, is_vip=False),
        ]
        # With multiplier 3.0: VIP weight = 90, non-VIP weight = 30
        # VIP gets 90/120 * 12 = 9, non-VIP gets 30/120 * 12 = 3
        result = compute_cluster_allocations(
            clusters, target_total=12, strategy=BalanceStrategy.HIGHLIGHT, highlight_multiplier=3.0
        )

        assert result[1] == 9
        assert result[2] == 3
        assert sum(result.values()) == 12

    def test_multiple_vip_clusters(self):
        """Multiple VIP clusters all get the multiplier boost."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=20, is_vip=True),
            ClusterInfo(cluster_id=2, asset_count=20, is_vip=True),
            ClusterInfo(cluster_id=3, asset_count=20, is_vip=False),
        ]
        # VIP weights: 20*2=40, 20*2=40, non-VIP: 20*1=20. Total=100
        # VIP1: 40/100*12=4.8, VIP2: 40/100*12=4.8, non-VIP: 20/100*12=2.4
        result = compute_cluster_allocations(
            clusters, target_total=12, strategy=BalanceStrategy.HIGHLIGHT, highlight_multiplier=2.0
        )

        assert result[1] > result[3]
        assert result[2] > result[3]
        assert result[1] == result[2]  # Same asset_count, both VIP
        assert sum(result.values()) == 12

    def test_vip_capped_at_asset_count(self):
        """VIP cluster allocation is still capped at its asset_count."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=3, is_vip=True),
            ClusterInfo(cluster_id=2, asset_count=50, is_vip=False),
        ]
        # VIP weight = 3*2=6, non-VIP weight = 50*1=50. Total=56
        # VIP raw: 6/56*20 ≈ 2.14, non-VIP raw: 50/56*20 ≈ 17.86
        # VIP gets 2, non-VIP gets 18
        result = compute_cluster_allocations(
            clusters, target_total=20, strategy=BalanceStrategy.HIGHLIGHT, highlight_multiplier=2.0
        )

        assert result[1] <= 3  # Capped at asset_count
        assert sum(result.values()) == 20

    def test_highlight_sum_always_equals_target(self):
        """Highlight mode allocations always sum to target_total."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100, is_vip=True),
            ClusterInfo(cluster_id=2, asset_count=80, is_vip=False),
            ClusterInfo(cluster_id=3, asset_count=60, is_vip=True),
            ClusterInfo(cluster_id=4, asset_count=40, is_vip=False),
        ]
        result = compute_cluster_allocations(
            clusters, target_total=25, strategy=BalanceStrategy.HIGHLIGHT, highlight_multiplier=2.0
        )

        assert sum(result.values()) == 25

    def test_highlight_minimum_one_per_cluster(self):
        """Highlight mode still ensures minimum 1 pick per cluster when target >= num_clusters."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=100, is_vip=True),
            ClusterInfo(cluster_id=2, asset_count=5, is_vip=False),
        ]
        result = compute_cluster_allocations(
            clusters, target_total=10, strategy=BalanceStrategy.HIGHLIGHT, highlight_multiplier=2.0
        )

        assert result[2] >= 1
        assert sum(result.values()) == 10
