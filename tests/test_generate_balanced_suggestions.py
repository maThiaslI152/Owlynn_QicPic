"""Unit tests for generate_balanced_suggestions() in core/balance.py."""

from __future__ import annotations

import datetime as dt
import sqlite3
import tempfile
from pathlib import Path

import pytest

from core.balance import (
    BalanceStrategy,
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


def _populate_basic_session(db_path: Path) -> None:
    """Populate a basic session with 2 clusters, 5 assets each."""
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

    # Create 10 assets with timestamps spread over 10 minutes
    base_time = dt.datetime(2024, 6, 15, 10, 0, 0, tzinfo=dt.timezone.utc)
    for i in range(1, 11):
        captured = (base_time + dt.timedelta(minutes=i)).isoformat()
        conn.execute(
            """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext,
               captured_at, session_id, ingested_at)
               VALUES (?, ?, ?, ?, ?, ?, 1, ?)""",
            (i, f"hash_{i}", f"/photos/img_{i}.jpg", f"img_{i}.jpg", ".jpg", captured, now),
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
        score = 0.5 + (i % 5) * 0.1  # Scores: 0.5, 0.6, 0.7, 0.8, 0.9
        conn.execute(
            "INSERT INTO asset_quality(asset_id, overall_score, scored_at) VALUES (?, ?, ?)",
            (i, score, now),
        )

    conn.commit()
    conn.close()


class TestGenerateBalancedSuggestions:
    """Tests for generate_balanced_suggestions()."""

    def test_basic_proportional_suggestions(self, tmp_path):
        """Basic proportional allocation produces correct total."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_basic_session(db_path)

        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=6,
            strategy=BalanceStrategy.PROPORTIONAL,
        )

        assert result["status"] == "ok"
        assert result["total_suggested"] == 6
        assert sum(result["per_cluster_counts"].values()) == 6
        assert result["warnings"] == []

    def test_equal_strategy_distributes_evenly(self, tmp_path):
        """Equal strategy gives same count to each cluster."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_basic_session(db_path)

        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=4,
            strategy=BalanceStrategy.EQUAL,
        )

        assert result["status"] == "ok"
        assert result["total_suggested"] == 4
        # Equal strategy with 2 clusters and target 4 → 2 each
        assert result["per_cluster_counts"][1] == 2
        assert result["per_cluster_counts"][2] == 2

    def test_target_exceeds_available(self, tmp_path):
        """When target exceeds available assets, selects all and warns."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_basic_session(db_path)

        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=20,
            strategy=BalanceStrategy.PROPORTIONAL,
        )

        assert result["status"] == "ok"
        assert result["total_suggested"] == 10  # Only 10 assets available
        assert len(result["warnings"]) > 0
        assert "could not be fully met" in result["warnings"][0]

    def test_no_clusters_returns_empty(self, tmp_path):
        """Session with no clusters returns empty result."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        conn = sqlite3.connect(str(db_path))
        now = dt.datetime.now(dt.timezone.utc).isoformat()
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, ?, ?, 0)",
            (now, now),
        )
        conn.commit()
        conn.close()

        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=5,
        )

        assert result["status"] == "ok"
        assert result["total_suggested"] == 0
        assert "No face clusters found" in result["warnings"][0]

    def test_clears_previous_suggestions(self, tmp_path):
        """Running twice clears previous non-picked suggestions."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_basic_session(db_path)

        # First run
        generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=4,
            strategy=BalanceStrategy.PROPORTIONAL,
        )

        # Verify suggestions exist
        conn = sqlite3.connect(str(db_path))
        count1 = conn.execute(
            "SELECT COUNT(*) FROM quick_picks WHERE session_id = 1 AND suggested = 1"
        ).fetchone()[0]
        assert count1 == 4

        # Mark one as picked
        conn.execute(
            "UPDATE quick_picks SET picked = 1 WHERE asset_id = (SELECT asset_id FROM quick_picks LIMIT 1)"
        )
        conn.commit()
        conn.close()

        # Second run
        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=6,
            strategy=BalanceStrategy.PROPORTIONAL,
        )

        # Should have 6 new suggestions + 1 picked (which was preserved)
        conn = sqlite3.connect(str(db_path))
        suggested_count = conn.execute(
            "SELECT COUNT(*) FROM quick_picks WHERE session_id = 1 AND suggested = 1"
        ).fetchone()[0]
        picked_count = conn.execute(
            "SELECT COUNT(*) FROM quick_picks WHERE session_id = 1 AND picked = 1"
        ).fetchone()[0]
        conn.close()

        assert result["total_suggested"] == 6
        assert picked_count == 1  # Picked row preserved

    def test_balance_variance_computed(self, tmp_path):
        """Balance variance is computed and returned."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_basic_session(db_path)

        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=6,
            strategy=BalanceStrategy.PROPORTIONAL,
        )

        assert "balance_variance" in result
        assert isinstance(result["balance_variance"], float)
        assert result["balance_variance"] >= 0.0

    def test_duplicate_group_exclusion(self, tmp_path):
        """Assets in same duplicate group are not both selected."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_basic_session(db_path)

        # Add a duplicate pair: assets 1 and 2 are near-duplicates
        conn = sqlite3.connect(str(db_path))
        now = dt.datetime.now(dt.timezone.utc).isoformat()
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (1, 2, 1, 5, ?)",
            (now,),
        )
        conn.commit()
        conn.close()

        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=4,
            strategy=BalanceStrategy.PROPORTIONAL,
        )

        # Check that both asset 1 and 2 are not both selected
        conn = sqlite3.connect(str(db_path))
        selected = conn.execute(
            "SELECT asset_id FROM quick_picks WHERE session_id = 1 AND suggested = 1"
        ).fetchall()
        selected_ids = {row[0] for row in selected}
        conn.close()

        # At most one of the duplicate pair should be selected
        assert not (1 in selected_ids and 2 in selected_ids)

    def test_suggestions_stored_in_quick_picks(self, tmp_path):
        """Suggestions are properly stored in quick_picks table."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_basic_session(db_path)

        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=4,
            strategy=BalanceStrategy.PROPORTIONAL,
        )

        conn = sqlite3.connect(str(db_path))
        rows = conn.execute(
            "SELECT asset_id, session_id, suggested, picked, reason FROM quick_picks WHERE session_id = 1"
        ).fetchall()
        conn.close()

        assert len(rows) == 4
        for row in rows:
            assert row[1] == 1  # session_id
            assert row[2] == 1  # suggested
            assert row[3] == 0  # picked
            assert "balanced_pick" in row[4]  # reason contains strategy info

    def test_per_cluster_counts_in_result(self, tmp_path):
        """Result includes per_cluster_counts dict."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_basic_session(db_path)

        result = generate_balanced_suggestions(
            db_path=db_path,
            session_id=1,
            target_total=6,
            strategy=BalanceStrategy.PROPORTIONAL,
        )

        assert 1 in result["per_cluster_counts"]
        assert 2 in result["per_cluster_counts"]
        assert sum(result["per_cluster_counts"].values()) == result["total_suggested"]
