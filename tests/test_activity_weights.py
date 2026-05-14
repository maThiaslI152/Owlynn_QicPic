"""Unit tests for compute_activity_weights() and Activity mode integration in core/balance.py."""

from __future__ import annotations

import datetime as dt
import sqlite3
from pathlib import Path

import pytest

from core.balance import (
    BalanceStrategy,
    ClusterInfo,
    compute_activity_weights,
    compute_cluster_allocations,
    generate_balanced_suggestions,
)


def _create_test_db(db_path: Path) -> None:
    """Create a minimal test database with the required schema."""
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        PRAGMA journal_mode=WAL;

        CREATE TABLE IF NOT EXISTS sessions (
            id INTEGER PRIMARY KEY,
            started_at TEXT NOT NULL,
            ended_at TEXT NOT NULL,
            asset_count INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS assets (
            id INTEGER PRIMARY KEY,
            file_hash TEXT UNIQUE NOT NULL,
            file_path TEXT NOT NULL,
            file_name TEXT NOT NULL,
            file_ext TEXT,
            file_size INTEGER,
            captured_at TEXT,
            captured_at_local TEXT,
            captured_at_source TEXT,
            gps_lat REAL,
            gps_lon REAL,
            timezone_name TEXT,
            location_source TEXT,
            parent_dir TEXT,
            source_group TEXT,
            session_id INTEGER,
            ingested_at TEXT NOT NULL,
            FOREIGN KEY(session_id) REFERENCES sessions(id)
        );

        CREATE TABLE IF NOT EXISTS face_clusters (
            id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            label TEXT NOT NULL,
            display_name TEXT,
            asset_count INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS faces (
            id INTEGER PRIMARY KEY,
            asset_id INTEGER NOT NULL,
            bbox TEXT NOT NULL,
            embedding_id TEXT,
            cluster_id INTEGER,
            detector_confidence REAL,
            FOREIGN KEY(asset_id) REFERENCES assets(id),
            FOREIGN KEY(cluster_id) REFERENCES face_clusters(id)
        );

        CREATE TABLE IF NOT EXISTS asset_quality (
            asset_id INTEGER PRIMARY KEY,
            blur_score REAL,
            aesthetic_score REAL,
            overall_score REAL,
            scored_at TEXT NOT NULL,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );

        CREATE TABLE IF NOT EXISTS quick_picks (
            asset_id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            suggested INTEGER NOT NULL DEFAULT 0,
            picked INTEGER NOT NULL DEFAULT 0,
            reason TEXT,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );

        CREATE TABLE IF NOT EXISTS asset_similarities (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            asset_id_a INTEGER NOT NULL REFERENCES assets(id),
            asset_id_b INTEGER NOT NULL REFERENCES assets(id),
            session_id INTEGER NOT NULL REFERENCES sessions(id),
            hamming_distance INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(asset_id_a, asset_id_b)
        );
        """
    )
    conn.commit()
    conn.close()


def _populate_activity_session(db_path: Path) -> None:
    """Populate a session with 2 clusters having different activity levels.

    Cluster 1: 5 assets, all taken within same 15-min bucket, same GPS location
      → 1 time bucket + 1 location = weight 2.0

    Cluster 2: 5 assets, spread across 3 different 15-min buckets, 2 GPS locations
      → 3 time buckets + 2 locations = weight 5.0
    """
    conn = sqlite3.connect(str(db_path))
    now = dt.datetime.now(dt.timezone.utc).isoformat()

    # Create session
    conn.execute(
        "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, ?, ?, 10)",
        (now, now),
    )

    # Create 2 clusters
    conn.execute(
        "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (1, 1, 'Person A', 5, ?)",
        (now,),
    )
    conn.execute(
        "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (2, 1, 'Person B', 5, ?)",
        (now,),
    )

    # Cluster 1: all assets within same 15-min bucket, same GPS
    base_time = dt.datetime(2024, 6, 15, 10, 0, 0, tzinfo=dt.timezone.utc)
    for i in range(1, 6):
        captured = (base_time + dt.timedelta(minutes=i)).isoformat()  # 10:01 to 10:05
        conn.execute(
            """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext,
               captured_at, gps_lat, gps_lon, session_id, ingested_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?)""",
            (i, f"hash_{i}", f"/photos/img_{i}.jpg", f"img_{i}.jpg", ".jpg",
             captured, 40.7128, -74.0060, now),  # Same NYC location
        )

    # Cluster 2: assets spread across 3 time buckets and 2 locations
    times_and_locations = [
        (dt.datetime(2024, 6, 15, 10, 0, 0, tzinfo=dt.timezone.utc), 40.7128, -74.0060),   # Bucket 10:00, NYC
        (dt.datetime(2024, 6, 15, 10, 20, 0, tzinfo=dt.timezone.utc), 40.7128, -74.0060),  # Bucket 10:15, NYC
        (dt.datetime(2024, 6, 15, 10, 35, 0, tzinfo=dt.timezone.utc), 40.7580, -73.9855),  # Bucket 10:30, Central Park
        (dt.datetime(2024, 6, 15, 10, 40, 0, tzinfo=dt.timezone.utc), 40.7580, -73.9855),  # Bucket 10:30, Central Park
        (dt.datetime(2024, 6, 15, 10, 45, 0, tzinfo=dt.timezone.utc), 40.7580, -73.9855),  # Bucket 10:45, Central Park
    ]
    for i, (ts, lat, lon) in enumerate(times_and_locations, start=6):
        conn.execute(
            """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext,
               captured_at, gps_lat, gps_lon, session_id, ingested_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?)""",
            (i, f"hash_{i}", f"/photos/img_{i}.jpg", f"img_{i}.jpg", ".jpg",
             ts.isoformat(), lat, lon, now),
        )

    # Assign faces: assets 1-5 to cluster 1, assets 6-10 to cluster 2
    for i in range(1, 6):
        conn.execute(
            "INSERT INTO faces(id, asset_id, bbox, embedding_id, cluster_id, detector_confidence) VALUES (?, ?, '[]', ?, ?, 0.9)",
            (i, i, f"emb_{i}", 1),
        )
    for i in range(6, 11):
        conn.execute(
            "INSERT INTO faces(id, asset_id, bbox, embedding_id, cluster_id, detector_confidence) VALUES (?, ?, '[]', ?, ?, 0.9)",
            (i, i, f"emb_{i}", 2),
        )

    # Add quality scores
    for i in range(1, 11):
        score = 0.5 + (i % 5) * 0.1
        conn.execute(
            "INSERT INTO asset_quality(asset_id, overall_score, scored_at) VALUES (?, ?, ?)",
            (i, score, now),
        )

    conn.commit()
    conn.close()


# ---------------------------------------------------------------------------
# compute_activity_weights() Tests
# ---------------------------------------------------------------------------


class TestComputeActivityWeights:
    """Tests for compute_activity_weights()."""

    def test_basic_activity_weights(self, tmp_path):
        """Cluster with more time/location variety gets higher weight."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_activity_session(db_path)

        weights = compute_activity_weights(db_path, session_id=1, cluster_ids=[1, 2])

        # Cluster 1: 1 time bucket + 1 location = 2.0
        assert weights[1] == 2.0
        # Cluster 2: 4 time buckets + 2 locations = 6.0
        assert weights[2] > weights[1]

    def test_empty_cluster_ids(self, tmp_path):
        """Empty cluster_ids returns empty dict."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        weights = compute_activity_weights(db_path, session_id=1, cluster_ids=[])
        assert weights == {}

    def test_cluster_with_no_assets(self, tmp_path):
        """Cluster with no assets gets default weight of 1.0."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        now = dt.datetime.now(dt.timezone.utc).isoformat()

        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, ?, ?, 0)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (99, 1, 'Empty', 0, ?)",
            (now,),
        )
        conn.commit()
        conn.close()

        weights = compute_activity_weights(db_path, session_id=1, cluster_ids=[99])
        assert weights[99] == 1.0

    def test_no_gps_data(self, tmp_path):
        """Cluster with no GPS data only counts time periods."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        now = dt.datetime.now(dt.timezone.utc).isoformat()

        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, ?, ?, 3)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (1, 1, 'No GPS', 3, ?)",
            (now,),
        )

        # 3 assets in different time buckets, no GPS
        times = [
            dt.datetime(2024, 6, 15, 10, 0, 0, tzinfo=dt.timezone.utc),
            dt.datetime(2024, 6, 15, 10, 20, 0, tzinfo=dt.timezone.utc),
            dt.datetime(2024, 6, 15, 10, 40, 0, tzinfo=dt.timezone.utc),
        ]
        for i, ts in enumerate(times, start=1):
            conn.execute(
                """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext,
                   captured_at, gps_lat, gps_lon, session_id, ingested_at)
                   VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, 1, ?)""",
                (i, f"hash_{i}", f"/photos/img_{i}.jpg", f"img_{i}.jpg", ".jpg",
                 ts.isoformat(), now),
            )
            conn.execute(
                "INSERT INTO faces(id, asset_id, bbox, cluster_id, detector_confidence) VALUES (?, ?, '[]', 1, 0.9)",
                (i, i),
            )

        conn.commit()
        conn.close()

        weights = compute_activity_weights(db_path, session_id=1, cluster_ids=[1])
        # 3 distinct time buckets + 0 locations = 3.0
        assert weights[1] == 3.0

    def test_no_timestamps(self, tmp_path):
        """Cluster with no timestamps only counts locations."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        now = dt.datetime.now(dt.timezone.utc).isoformat()

        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, ?, ?, 2)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (1, 1, 'No Time', 2, ?)",
            (now,),
        )

        # 2 assets with GPS but no captured_at
        locations = [(40.7128, -74.0060), (40.7580, -73.9855)]
        for i, (lat, lon) in enumerate(locations, start=1):
            conn.execute(
                """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext,
                   captured_at, gps_lat, gps_lon, session_id, ingested_at)
                   VALUES (?, ?, ?, ?, ?, NULL, ?, ?, 1, ?)""",
                (i, f"hash_{i}", f"/photos/img_{i}.jpg", f"img_{i}.jpg", ".jpg",
                 lat, lon, now),
            )
            conn.execute(
                "INSERT INTO faces(id, asset_id, bbox, cluster_id, detector_confidence) VALUES (?, ?, '[]', 1, 0.9)",
                (i, i),
            )

        conn.commit()
        conn.close()

        weights = compute_activity_weights(db_path, session_id=1, cluster_ids=[1])
        # 0 time buckets + 2 locations = 2.0
        assert weights[1] == 2.0

    def test_minimum_weight_is_one(self, tmp_path):
        """Weight never goes below 1.0 even with no data."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        now = dt.datetime.now(dt.timezone.utc).isoformat()

        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, ?, ?, 1)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (1, 1, 'Minimal', 1, ?)",
            (now,),
        )
        # Asset with no timestamp and no GPS
        conn.execute(
            """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext,
               captured_at, gps_lat, gps_lon, session_id, ingested_at)
               VALUES (1, 'hash_1', '/photos/img_1.jpg', 'img_1.jpg', '.jpg',
               NULL, NULL, NULL, 1, ?)""",
            (now,),
        )
        conn.execute(
            "INSERT INTO faces(id, asset_id, bbox, cluster_id, detector_confidence) VALUES (1, 1, '[]', 1, 0.9)",
        )
        conn.commit()
        conn.close()

        weights = compute_activity_weights(db_path, session_id=1, cluster_ids=[1])
        assert weights[1] == 1.0

    def test_gps_rounding_groups_nearby_locations(self, tmp_path):
        """GPS coordinates within ~111m are grouped as same location."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        now = dt.datetime.now(dt.timezone.utc).isoformat()

        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, ?, ?, 3)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (1, 1, 'GPS Test', 3, ?)",
            (now,),
        )

        # 3 assets: 2 very close together (within 0.001 degree), 1 far away
        locations = [
            (40.7128, -74.0060),   # Location A
            (40.71285, -74.00605),  # Very close to A (rounds to same at 3 decimals)
            (40.7580, -73.9855),   # Location B (different)
        ]
        base_time = dt.datetime(2024, 6, 15, 10, 0, 0, tzinfo=dt.timezone.utc)
        for i, (lat, lon) in enumerate(locations, start=1):
            conn.execute(
                """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext,
                   captured_at, gps_lat, gps_lon, session_id, ingested_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?)""",
                (i, f"hash_{i}", f"/photos/img_{i}.jpg", f"img_{i}.jpg", ".jpg",
                 base_time.isoformat(), lat, lon, now),
            )
            conn.execute(
                "INSERT INTO faces(id, asset_id, bbox, cluster_id, detector_confidence) VALUES (?, ?, '[]', 1, 0.9)",
                (i, i),
            )

        conn.commit()
        conn.close()

        weights = compute_activity_weights(db_path, session_id=1, cluster_ids=[1])
        # 1 time bucket + 2 distinct locations (A rounds same, B different) = 3.0
        assert weights[1] == 3.0

    def test_time_bucket_grouping(self, tmp_path):
        """Assets within same 15-min bucket count as one time period."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        now = dt.datetime.now(dt.timezone.utc).isoformat()

        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, ?, ?, 4)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (1, 1, 'Time Test', 4, ?)",
            (now,),
        )

        # 4 assets: 2 in bucket 10:00-10:14, 2 in bucket 10:15-10:29
        times = [
            dt.datetime(2024, 6, 15, 10, 5, 0, tzinfo=dt.timezone.utc),   # Bucket 10:00
            dt.datetime(2024, 6, 15, 10, 12, 0, tzinfo=dt.timezone.utc),  # Bucket 10:00
            dt.datetime(2024, 6, 15, 10, 18, 0, tzinfo=dt.timezone.utc),  # Bucket 10:15
            dt.datetime(2024, 6, 15, 10, 25, 0, tzinfo=dt.timezone.utc),  # Bucket 10:15
        ]
        for i, ts in enumerate(times, start=1):
            conn.execute(
                """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext,
                   captured_at, gps_lat, gps_lon, session_id, ingested_at)
                   VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, 1, ?)""",
                (i, f"hash_{i}", f"/photos/img_{i}.jpg", f"img_{i}.jpg", ".jpg",
                 ts.isoformat(), now),
            )
            conn.execute(
                "INSERT INTO faces(id, asset_id, bbox, cluster_id, detector_confidence) VALUES (?, ?, '[]', 1, 0.9)",
                (i, i),
            )

        conn.commit()
        conn.close()

        weights = compute_activity_weights(db_path, session_id=1, cluster_ids=[1])
        # 2 distinct time buckets + 0 locations = 2.0
        assert weights[1] == 2.0


# ---------------------------------------------------------------------------
# Activity Mode Integration Tests
# ---------------------------------------------------------------------------


class TestActivityModeAllocation:
    """Tests for Activity mode in compute_cluster_allocations()."""

    def test_activity_weights_affect_allocation(self):
        """Clusters with higher activity_weight get more picks."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=50, activity_weight=2.0),
            ClusterInfo(cluster_id=2, asset_count=50, activity_weight=8.0),
        ]
        result = compute_cluster_allocations(
            clusters, target_total=10, strategy=BalanceStrategy.ACTIVITY
        )

        # Cluster 2 has 4x the activity weight, so should get more picks
        assert result[2] > result[1]
        assert sum(result.values()) == 10

    def test_equal_activity_weights_equal_allocation(self):
        """Equal activity weights produce equal allocation (like EQUAL mode)."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=50, activity_weight=3.0),
            ClusterInfo(cluster_id=2, asset_count=50, activity_weight=3.0),
        ]
        result = compute_cluster_allocations(
            clusters, target_total=10, strategy=BalanceStrategy.ACTIVITY
        )

        assert result[1] == 5
        assert result[2] == 5

    def test_activity_mode_respects_asset_cap(self):
        """Activity mode still caps at cluster asset_count."""
        clusters = [
            ClusterInfo(cluster_id=1, asset_count=2, activity_weight=10.0),
            ClusterInfo(cluster_id=2, asset_count=50, activity_weight=1.0),
        ]
        result = compute_cluster_allocations(
            clusters, target_total=10, strategy=BalanceStrategy.ACTIVITY
        )

        assert result[1] <= 2
        assert sum(result.values()) == 10


class TestActivityModeEndToEnd:
    """End-to-end tests for Activity mode in generate_balanced_suggestions()."""

    def test_activity_mode_generates_suggestions(self, tmp_path):
        """Activity mode produces valid suggestions with weighted allocation."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_activity_session(db_path)

        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=6,
            strategy=BalanceStrategy.ACTIVITY,
        )

        assert result["status"] == "ok"
        assert result["total_suggested"] == 6
        assert sum(result["per_cluster_counts"].values()) == 6

        # Cluster 2 (more activity) should get more picks than cluster 1
        assert result["per_cluster_counts"][2] > result["per_cluster_counts"][1]

    def test_activity_mode_with_single_cluster(self, tmp_path):
        """Activity mode works with a single cluster."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        now = dt.datetime.now(dt.timezone.utc).isoformat()

        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, ?, ?, 5)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (1, 1, 'Solo', 5, ?)",
            (now,),
        )

        base_time = dt.datetime(2024, 6, 15, 10, 0, 0, tzinfo=dt.timezone.utc)
        for i in range(1, 6):
            captured = (base_time + dt.timedelta(minutes=i * 20)).isoformat()
            conn.execute(
                """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext,
                   captured_at, gps_lat, gps_lon, session_id, ingested_at)
                   VALUES (?, ?, ?, ?, ?, ?, 40.7128, -74.0060, 1, ?)""",
                (i, f"hash_{i}", f"/photos/img_{i}.jpg", f"img_{i}.jpg", ".jpg",
                 captured, now),
            )
            conn.execute(
                "INSERT INTO faces(id, asset_id, bbox, embedding_id, cluster_id, detector_confidence) VALUES (?, ?, '[]', ?, 1, 0.9)",
                (i, i, f"emb_{i}"),
            )
            conn.execute(
                "INSERT INTO asset_quality(asset_id, overall_score, scored_at) VALUES (?, ?, ?)",
                (i, 0.7, now),
            )

        conn.commit()
        conn.close()

        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=3,
            strategy=BalanceStrategy.ACTIVITY,
        )

        assert result["status"] == "ok"
        assert result["total_suggested"] == 3
