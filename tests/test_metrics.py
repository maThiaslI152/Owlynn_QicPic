"""Unit tests for core/metrics.py — record_metric, compute_balance_variance, compute_duplicate_rate, get_session_metrics."""

import sqlite3
from pathlib import Path

import pytest

from core.metrics import (
    compute_balance_variance,
    compute_duplicate_rate,
    compute_quality_false_positive_rate,
    get_session_metrics,
    record_metric,
)


# ---------------------------------------------------------------------------
# Database fixture helpers
# ---------------------------------------------------------------------------


def _init_test_db(db_path: Path) -> sqlite3.Connection:
    """Create a test database with the required schema for metrics tests."""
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
            asset_id_a INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
            asset_id_b INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
            session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            hamming_distance INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(asset_id_a, asset_id_b)
        );

        CREATE TABLE IF NOT EXISTS pipeline_metrics (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            metric_name TEXT NOT NULL,
            metric_value REAL NOT NULL,
            recorded_at TEXT NOT NULL
        );
        """
    )
    conn.commit()
    return conn


def _insert_session(conn: sqlite3.Connection, session_id: int = 1) -> None:
    """Insert a test session."""
    conn.execute(
        "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (?, ?, ?, ?)",
        (session_id, "2024-01-01T10:00:00", "2024-01-01T12:00:00", 0),
    )
    conn.commit()


def _insert_asset(conn: sqlite3.Connection, asset_id: int, session_id: int = 1) -> None:
    """Insert a minimal test asset."""
    conn.execute(
        """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext, session_id, ingested_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (asset_id, f"hash_{asset_id}", f"/tmp/img_{asset_id}.jpg", f"img_{asset_id}.jpg", ".jpg", session_id, "2024-01-01T00:00:00"),
    )
    conn.commit()


def _insert_cluster(conn: sqlite3.Connection, cluster_id: int, session_id: int = 1) -> None:
    """Insert a test face cluster."""
    conn.execute(
        "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (?, ?, ?, ?, ?)",
        (cluster_id, session_id, f"cluster_{cluster_id}", 0, "2024-01-01T00:00:00"),
    )
    conn.commit()


def _insert_face(conn: sqlite3.Connection, face_id: int, asset_id: int, cluster_id: int) -> None:
    """Insert a test face linking an asset to a cluster."""
    conn.execute(
        "INSERT INTO faces(id, asset_id, bbox, cluster_id) VALUES (?, ?, ?, ?)",
        (face_id, asset_id, "0,0,100,100", cluster_id),
    )
    conn.commit()


def _insert_quick_pick(conn: sqlite3.Connection, asset_id: int, session_id: int = 1, suggested: int = 1, picked: int = 0) -> None:
    """Insert a test quick pick."""
    conn.execute(
        "INSERT INTO quick_picks(asset_id, session_id, suggested, picked, updated_at) VALUES (?, ?, ?, ?, ?)",
        (asset_id, session_id, suggested, picked, "2024-01-01T00:00:00"),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# record_metric() Tests
# ---------------------------------------------------------------------------


class TestRecordMetric:
    """Tests for record_metric()."""

    def test_inserts_metric_into_table(self, tmp_path):
        """record_metric inserts a row into pipeline_metrics."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        record_metric(db_path, session_id=1, name="balance_variance", value=0.25)

        conn = sqlite3.connect(str(db_path))
        rows = conn.execute("SELECT session_id, metric_name, metric_value FROM pipeline_metrics").fetchall()
        conn.close()

        assert len(rows) == 1
        assert rows[0] == (1, "balance_variance", 0.25)

    def test_records_timestamp(self, tmp_path):
        """record_metric stores a non-empty recorded_at timestamp."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        record_metric(db_path, session_id=1, name="test_metric", value=1.5)

        conn = sqlite3.connect(str(db_path))
        row = conn.execute("SELECT recorded_at FROM pipeline_metrics").fetchone()
        conn.close()

        assert row[0] is not None
        assert len(row[0]) > 0

    def test_multiple_metrics_same_session(self, tmp_path):
        """Multiple metrics can be recorded for the same session."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        record_metric(db_path, session_id=1, name="balance_variance", value=0.1)
        record_metric(db_path, session_id=1, name="duplicate_rate", value=0.02)
        record_metric(db_path, session_id=1, name="execution_time", value=45.3)

        conn = sqlite3.connect(str(db_path))
        count = conn.execute("SELECT COUNT(*) FROM pipeline_metrics WHERE session_id = 1").fetchone()[0]
        conn.close()

        assert count == 3

    def test_same_metric_recorded_multiple_times(self, tmp_path):
        """Same metric name can be recorded multiple times (history)."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        record_metric(db_path, session_id=1, name="balance_variance", value=0.5)
        record_metric(db_path, session_id=1, name="balance_variance", value=0.3)

        conn = sqlite3.connect(str(db_path))
        count = conn.execute("SELECT COUNT(*) FROM pipeline_metrics WHERE metric_name = 'balance_variance'").fetchone()[0]
        conn.close()

        assert count == 2


# ---------------------------------------------------------------------------
# compute_balance_variance() Tests
# ---------------------------------------------------------------------------


class TestComputeBalanceVariance:
    """Tests for compute_balance_variance()."""

    def test_no_clusters_returns_zero(self, tmp_path):
        """No face clusters → returns 0.0."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        result = compute_balance_variance(db_path, session_id=1)
        assert result == 0.0

    def test_no_picks_returns_zero(self, tmp_path):
        """Clusters exist but no picks → returns 0.0."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        _insert_cluster(conn, 1)
        _insert_cluster(conn, 2)
        conn.close()

        result = compute_balance_variance(db_path, session_id=1)
        assert result == 0.0

    def test_perfectly_balanced_returns_zero(self, tmp_path):
        """Equal picks per cluster → variance is 0.0."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Two clusters, each with 2 picks
        _insert_cluster(conn, 1)
        _insert_cluster(conn, 2)

        # Cluster 1: assets 1, 2
        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_face(conn, 1, 1, 1)
        _insert_face(conn, 2, 2, 1)
        _insert_quick_pick(conn, 1, session_id=1, suggested=1)
        _insert_quick_pick(conn, 2, session_id=1, suggested=1)

        # Cluster 2: assets 3, 4
        _insert_asset(conn, 3)
        _insert_asset(conn, 4)
        _insert_face(conn, 3, 3, 2)
        _insert_face(conn, 4, 4, 2)
        _insert_quick_pick(conn, 3, session_id=1, suggested=1)
        _insert_quick_pick(conn, 4, session_id=1, suggested=1)
        conn.close()

        result = compute_balance_variance(db_path, session_id=1)
        assert result == 0.0

    def test_imbalanced_returns_positive(self, tmp_path):
        """Unequal picks per cluster → positive variance."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Cluster 1: 3 picks, Cluster 2: 1 pick
        _insert_cluster(conn, 1)
        _insert_cluster(conn, 2)

        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_asset(conn, 3)
        _insert_asset(conn, 4)

        _insert_face(conn, 1, 1, 1)
        _insert_face(conn, 2, 2, 1)
        _insert_face(conn, 3, 3, 1)
        _insert_face(conn, 4, 4, 2)

        _insert_quick_pick(conn, 1, session_id=1, suggested=1)
        _insert_quick_pick(conn, 2, session_id=1, suggested=1)
        _insert_quick_pick(conn, 3, session_id=1, suggested=1)
        _insert_quick_pick(conn, 4, session_id=1, suggested=1)
        conn.close()

        result = compute_balance_variance(db_path, session_id=1)
        assert result > 0.0

    def test_single_cluster_returns_zero(self, tmp_path):
        """Only one cluster with picks → returns 0.0 (can't compute std with 1 value)."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        _insert_cluster(conn, 1)
        _insert_asset(conn, 1)
        _insert_face(conn, 1, 1, 1)
        _insert_quick_pick(conn, 1, session_id=1, suggested=1)
        conn.close()

        result = compute_balance_variance(db_path, session_id=1)
        assert result == 0.0


# ---------------------------------------------------------------------------
# compute_duplicate_rate() Tests
# ---------------------------------------------------------------------------


class TestComputeDuplicateRate:
    """Tests for compute_duplicate_rate()."""

    def test_no_picks_returns_zero(self, tmp_path):
        """No picks → returns 0.0."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        result = compute_duplicate_rate(db_path, session_id=1)
        assert result == 0.0

    def test_no_duplicates_returns_zero(self, tmp_path):
        """Picks exist but no similarity pairs → returns 0.0."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_quick_pick(conn, 1, session_id=1, suggested=1)
        _insert_quick_pick(conn, 2, session_id=1, suggested=1)
        conn.close()

        result = compute_duplicate_rate(db_path, session_id=1)
        assert result == 0.0

    def test_all_picks_are_duplicates(self, tmp_path):
        """All picked assets are in duplicate pairs → rate is 1.0."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_quick_pick(conn, 1, session_id=1, suggested=1)
        _insert_quick_pick(conn, 2, session_id=1, suggested=1)

        # Both assets are in a similarity pair
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (1, 2, 1, 5, "2024-01-01T10:00:00"),
        )
        conn.commit()
        conn.close()

        result = compute_duplicate_rate(db_path, session_id=1)
        assert result == 1.0

    def test_partial_duplicates(self, tmp_path):
        """Some picks are duplicates, some are not → rate between 0 and 1."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_asset(conn, 3)
        _insert_asset(conn, 4)
        _insert_quick_pick(conn, 1, session_id=1, suggested=1)
        _insert_quick_pick(conn, 2, session_id=1, suggested=1)
        _insert_quick_pick(conn, 3, session_id=1, suggested=1)
        _insert_quick_pick(conn, 4, session_id=1, suggested=1)

        # Only assets 1 and 2 are duplicates
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (1, 2, 1, 5, "2024-01-01T10:00:00"),
        )
        conn.commit()
        conn.close()

        result = compute_duplicate_rate(db_path, session_id=1)
        # 2 out of 4 picks are in duplicate pairs
        assert result == 0.5

    def test_picked_flag_counted(self, tmp_path):
        """Assets with picked=1 are counted even if suggested=0."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_quick_pick(conn, 1, session_id=1, suggested=0, picked=1)
        _insert_quick_pick(conn, 2, session_id=1, suggested=0, picked=1)

        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (1, 2, 1, 5, "2024-01-01T10:00:00"),
        )
        conn.commit()
        conn.close()

        result = compute_duplicate_rate(db_path, session_id=1)
        assert result == 1.0


# ---------------------------------------------------------------------------
# get_session_metrics() Tests
# ---------------------------------------------------------------------------


class TestGetSessionMetrics:
    """Tests for get_session_metrics()."""

    def test_empty_session_returns_empty_dict(self, tmp_path):
        """No metrics recorded → empty dict."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        result = get_session_metrics(db_path, session_id=1)
        assert result == {}

    def test_returns_recorded_metrics(self, tmp_path):
        """Returns all recorded metrics as a dict."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        record_metric(db_path, session_id=1, name="balance_variance", value=0.15)
        record_metric(db_path, session_id=1, name="duplicate_rate", value=0.02)

        result = get_session_metrics(db_path, session_id=1)
        assert result == {"balance_variance": 0.15, "duplicate_rate": 0.02}

    def test_most_recent_value_wins(self, tmp_path):
        """When same metric recorded multiple times, most recent value is returned."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        record_metric(db_path, session_id=1, name="balance_variance", value=0.5)
        record_metric(db_path, session_id=1, name="balance_variance", value=0.2)

        result = get_session_metrics(db_path, session_id=1)
        assert result["balance_variance"] == 0.2

    def test_different_sessions_isolated(self, tmp_path):
        """Metrics from different sessions are isolated."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn, session_id=1)
        _insert_session(conn, session_id=2)
        conn.close()

        record_metric(db_path, session_id=1, name="balance_variance", value=0.1)
        record_metric(db_path, session_id=2, name="balance_variance", value=0.9)

        result_1 = get_session_metrics(db_path, session_id=1)
        result_2 = get_session_metrics(db_path, session_id=2)

        assert result_1 == {"balance_variance": 0.1}
        assert result_2 == {"balance_variance": 0.9}


# ---------------------------------------------------------------------------
# compute_quality_false_positive_rate() Tests
# ---------------------------------------------------------------------------


class TestComputeQualityFalsePositiveRate:
    """Tests for compute_quality_false_positive_rate()."""

    def test_no_suggestions_returns_zero(self, tmp_path):
        """No suggested assets → returns 0.0."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        result = compute_quality_false_positive_rate(db_path, session_id=1)
        assert result == 0.0

    def test_all_suggestions_unpicked_returns_one(self, tmp_path):
        """All suggested assets unpicked → rate is 1.0."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_asset(conn, 3)
        # All suggested but none picked
        _insert_quick_pick(conn, 1, session_id=1, suggested=1, picked=0)
        _insert_quick_pick(conn, 2, session_id=1, suggested=1, picked=0)
        _insert_quick_pick(conn, 3, session_id=1, suggested=1, picked=0)
        conn.close()

        result = compute_quality_false_positive_rate(db_path, session_id=1)
        assert result == 1.0

    def test_all_suggestions_picked_returns_zero(self, tmp_path):
        """All suggested assets also picked → rate is 0.0."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_quick_pick(conn, 1, session_id=1, suggested=1, picked=1)
        _insert_quick_pick(conn, 2, session_id=1, suggested=1, picked=1)
        conn.close()

        result = compute_quality_false_positive_rate(db_path, session_id=1)
        assert result == 0.0

    def test_partial_overrides(self, tmp_path):
        """Some suggestions unpicked → rate between 0 and 1."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_asset(conn, 3)
        _insert_asset(conn, 4)
        # 4 suggested, 1 unpicked (false positive)
        _insert_quick_pick(conn, 1, session_id=1, suggested=1, picked=1)
        _insert_quick_pick(conn, 2, session_id=1, suggested=1, picked=1)
        _insert_quick_pick(conn, 3, session_id=1, suggested=1, picked=1)
        _insert_quick_pick(conn, 4, session_id=1, suggested=1, picked=0)
        conn.close()

        result = compute_quality_false_positive_rate(db_path, session_id=1)
        assert result == 0.25

    def test_non_suggested_assets_ignored(self, tmp_path):
        """Assets with suggested=0 are not counted in the rate."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_asset(conn, 3)
        # 2 suggested (1 unpicked), 1 not suggested
        _insert_quick_pick(conn, 1, session_id=1, suggested=1, picked=1)
        _insert_quick_pick(conn, 2, session_id=1, suggested=1, picked=0)
        _insert_quick_pick(conn, 3, session_id=1, suggested=0, picked=0)
        conn.close()

        result = compute_quality_false_positive_rate(db_path, session_id=1)
        # 1 false positive out of 2 suggestions
        assert result == 0.5

    def test_different_sessions_isolated(self, tmp_path):
        """Metrics are scoped to the given session_id."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn, session_id=1)
        _insert_session(conn, session_id=2)

        _insert_asset(conn, 1)
        _insert_asset(conn, 2)
        _insert_asset(conn, 3)
        # Session 1: 1 suggestion, unpicked
        _insert_quick_pick(conn, 1, session_id=1, suggested=1, picked=0)
        # Session 2: 2 suggestions, both picked
        conn.execute(
            "INSERT INTO quick_picks(asset_id, session_id, suggested, picked, updated_at) VALUES (?, ?, ?, ?, ?)",
            (2, 2, 1, 1, "2024-01-01T00:00:00"),
        )
        conn.execute(
            "INSERT INTO quick_picks(asset_id, session_id, suggested, picked, updated_at) VALUES (?, ?, ?, ?, ?)",
            (3, 2, 1, 1, "2024-01-01T00:00:00"),
        )
        conn.commit()
        conn.close()

        result_1 = compute_quality_false_positive_rate(db_path, session_id=1)
        result_2 = compute_quality_false_positive_rate(db_path, session_id=2)

        assert result_1 == 1.0
        assert result_2 == 0.0
