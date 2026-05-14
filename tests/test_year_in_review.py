"""Unit tests for year-in-review compilation generator."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from core.identity import generate_year_in_review, get_identity_registry


def _create_test_db(db_path: Path) -> None:
    """Create a minimal test database with required tables."""
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS sessions (
            id INTEGER PRIMARY KEY,
            label TEXT,
            started_at TEXT,
            ended_at TEXT,
            asset_count INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS assets (
            id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            file_path TEXT NOT NULL,
            file_name TEXT,
            captured_at TEXT,
            media_type TEXT DEFAULT 'photo',
            video_duration_seconds REAL,
            file_ext TEXT,
            gps_lat REAL,
            gps_lon REAL,
            captured_at_source TEXT DEFAULT 'exif'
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
            cluster_id INTEGER,
            detector_confidence REAL DEFAULT 0.9
        );

        CREATE TABLE IF NOT EXISTS asset_quality (
            id INTEGER PRIMARY KEY,
            asset_id INTEGER NOT NULL,
            overall_score REAL DEFAULT 0.0
        );

        CREATE TABLE IF NOT EXISTS identities (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            display_name TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS identity_links (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            identity_id INTEGER NOT NULL REFERENCES identities(id) ON DELETE CASCADE,
            cluster_id INTEGER NOT NULL REFERENCES face_clusters(id) ON DELETE CASCADE,
            confirmed_at TEXT NOT NULL,
            UNIQUE(cluster_id)
        );
        """
    )
    conn.commit()
    conn.close()


class TestGenerateYearInReview:
    """Tests for generate_year_in_review function."""

    def test_returns_empty_for_nonexistent_db(self, tmp_path):
        """Returns empty list when database doesn't exist."""
        db_path = tmp_path / "nonexistent.db"
        result = generate_year_in_review(db_path, [1, 2])
        assert result == []

    def test_returns_empty_when_no_identities(self, tmp_path):
        """Returns empty list when no identities are registered."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        result = generate_year_in_review(db_path, [1, 2])
        assert result == []

    def test_selects_best_pick_per_person_per_session(self, tmp_path):
        """Selects the highest quality asset for each person in each session."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        # Create sessions
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (1, '2024-01-01 10:00:00', 5)")
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (2, '2024-06-15 14:00:00', 3)")

        # Create clusters
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (10, 1, 'Alice_S1', 3, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (20, 2, 'Alice_S2', 2, '2024-06-15')"
        )

        # Create assets in session 1 for Alice's cluster
        conn.execute(
            "INSERT INTO assets(id, session_id, file_path, file_name, captured_at) "
            "VALUES (100, 1, '/photos/img1.jpg', 'img1.jpg', '2024-01-01 10:01:00')"
        )
        conn.execute(
            "INSERT INTO assets(id, session_id, file_path, file_name, captured_at) "
            "VALUES (101, 1, '/photos/img2.jpg', 'img2.jpg', '2024-01-01 10:02:00')"
        )
        conn.execute(
            "INSERT INTO assets(id, session_id, file_path, file_name, captured_at) "
            "VALUES (102, 1, '/photos/img3.jpg', 'img3.jpg', '2024-01-01 10:03:00')"
        )

        # Create assets in session 2 for Alice's cluster
        conn.execute(
            "INSERT INTO assets(id, session_id, file_path, file_name, captured_at) "
            "VALUES (200, 2, '/photos/img4.jpg', 'img4.jpg', '2024-06-15 14:01:00')"
        )
        conn.execute(
            "INSERT INTO assets(id, session_id, file_path, file_name, captured_at) "
            "VALUES (201, 2, '/photos/img5.jpg', 'img5.jpg', '2024-06-15 14:02:00')"
        )

        # Link faces to clusters
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (1, 100, 10)")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (2, 101, 10)")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (3, 102, 10)")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (4, 200, 20)")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (5, 201, 20)")

        # Quality scores: img2 is best in session 1, img5 is best in session 2
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (100, 0.5)")
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (101, 0.9)")
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (102, 0.7)")
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (200, 0.6)")
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (201, 0.85)")

        # Create identity and link clusters
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Alice', '2024-01-01', '2024-06-15')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 10, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 20, '2024-06-15')"
        )
        conn.commit()
        conn.close()

        result = generate_year_in_review(db_path, [1, 2])

        assert len(result) == 2
        # First result should be from session 1 (chronological order)
        assert result[0]["identity_id"] == 1
        assert result[0]["display_name"] == "Alice"
        assert result[0]["session_id"] == 1
        assert result[0]["asset_id"] == 101  # highest quality in session 1
        assert result[0]["quality_score"] == 0.9

        # Second result should be from session 2
        assert result[1]["identity_id"] == 1
        assert result[1]["display_name"] == "Alice"
        assert result[1]["session_id"] == 2
        assert result[1]["asset_id"] == 201  # highest quality in session 2
        assert result[1]["quality_score"] == 0.85

    def test_multiple_people_across_sessions(self, tmp_path):
        """Multiple people each get their best pick per session."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (1, '2024-03-01 09:00:00', 10)")
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (2, '2024-07-01 10:00:00', 8)")

        # Alice cluster in session 1
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (10, 1, 'Alice_S1', 2, '2024-03-01')"
        )
        # Bob cluster in session 1
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (11, 1, 'Bob_S1', 2, '2024-03-01')"
        )
        # Alice cluster in session 2
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (20, 2, 'Alice_S2', 2, '2024-07-01')"
        )

        # Assets
        conn.execute("INSERT INTO assets(id, session_id, file_path, file_name, captured_at) VALUES (1, 1, '/a1.jpg', 'a1.jpg', '2024-03-01 09:01:00')")
        conn.execute("INSERT INTO assets(id, session_id, file_path, file_name, captured_at) VALUES (2, 1, '/a2.jpg', 'a2.jpg', '2024-03-01 09:02:00')")
        conn.execute("INSERT INTO assets(id, session_id, file_path, file_name, captured_at) VALUES (3, 1, '/b1.jpg', 'b1.jpg', '2024-03-01 09:03:00')")
        conn.execute("INSERT INTO assets(id, session_id, file_path, file_name, captured_at) VALUES (4, 2, '/a3.jpg', 'a3.jpg', '2024-07-01 10:01:00')")

        # Faces
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (1, 1, 10)")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (2, 2, 10)")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (3, 3, 11)")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (4, 4, 20)")

        # Quality
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (1, 0.8)")
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (2, 0.6)")
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (3, 0.75)")
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (4, 0.9)")

        # Identities
        conn.execute("INSERT INTO identities(id, display_name, created_at, updated_at) VALUES (1, 'Alice', '2024-03-01', '2024-07-01')")
        conn.execute("INSERT INTO identities(id, display_name, created_at, updated_at) VALUES (2, 'Bob', '2024-03-01', '2024-03-01')")
        conn.execute("INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) VALUES (1, 10, '2024-03-01')")
        conn.execute("INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) VALUES (1, 20, '2024-07-01')")
        conn.execute("INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) VALUES (2, 11, '2024-03-01')")
        conn.commit()
        conn.close()

        result = generate_year_in_review(db_path, [1, 2])

        # Session 1: Alice (asset 1, score 0.8) and Bob (asset 3, score 0.75)
        # Session 2: Alice (asset 4, score 0.9)
        # Ordered by session start time, then by person
        assert len(result) == 3

        # Session 1 results first
        session_1_results = [r for r in result if r["session_id"] == 1]
        session_2_results = [r for r in result if r["session_id"] == 2]

        assert len(session_1_results) == 2
        assert len(session_2_results) == 1

        # Alice's best in session 1 is asset 1 (score 0.8)
        alice_s1 = next(r for r in session_1_results if r["display_name"] == "Alice")
        assert alice_s1["asset_id"] == 1
        assert alice_s1["quality_score"] == 0.8

        # Bob's best in session 1 is asset 3 (score 0.75)
        bob_s1 = next(r for r in session_1_results if r["display_name"] == "Bob")
        assert bob_s1["asset_id"] == 3
        assert bob_s1["quality_score"] == 0.75

        # Alice's best in session 2 is asset 4 (score 0.9)
        alice_s2 = session_2_results[0]
        assert alice_s2["display_name"] == "Alice"
        assert alice_s2["asset_id"] == 4
        assert alice_s2["quality_score"] == 0.9

    def test_person_not_in_session_is_skipped(self, tmp_path):
        """A person not present in a selected session produces no entry for that session."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (1, '2024-01-01 10:00:00', 5)")
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (2, '2024-02-01 10:00:00', 5)")

        # Alice only in session 1
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (10, 1, 'Alice_S1', 2, '2024-01-01')"
        )
        conn.execute("INSERT INTO assets(id, session_id, file_path, file_name, captured_at) VALUES (1, 1, '/a.jpg', 'a.jpg', '2024-01-01 10:01:00')")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (1, 1, 10)")
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (1, 0.7)")

        conn.execute("INSERT INTO identities(id, display_name, created_at, updated_at) VALUES (1, 'Alice', '2024-01-01', '2024-01-01')")
        conn.execute("INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) VALUES (1, 10, '2024-01-01')")
        conn.commit()
        conn.close()

        result = generate_year_in_review(db_path, [1, 2])

        # Alice only appears in session 1
        assert len(result) == 1
        assert result[0]["session_id"] == 1
        assert result[0]["display_name"] == "Alice"

    def test_chronological_ordering_by_session_start(self, tmp_path):
        """Results are ordered by session start time, not session ID."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        # Session 2 starts before session 1 (reversed IDs)
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (1, '2024-12-01 10:00:00', 5)")
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (2, '2024-01-01 10:00:00', 5)")

        conn.execute("INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (10, 1, 'C1', 1, '2024-12-01')")
        conn.execute("INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (20, 2, 'C2', 1, '2024-01-01')")

        conn.execute("INSERT INTO assets(id, session_id, file_path, file_name, captured_at) VALUES (1, 1, '/dec.jpg', 'dec.jpg', '2024-12-01 10:01:00')")
        conn.execute("INSERT INTO assets(id, session_id, file_path, file_name, captured_at) VALUES (2, 2, '/jan.jpg', 'jan.jpg', '2024-01-01 10:01:00')")

        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (1, 1, 10)")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (2, 2, 20)")

        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (1, 0.8)")
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (2, 0.7)")

        conn.execute("INSERT INTO identities(id, display_name, created_at, updated_at) VALUES (1, 'Alice', '2024-01-01', '2024-12-01')")
        conn.execute("INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) VALUES (1, 10, '2024-12-01')")
        conn.execute("INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) VALUES (1, 20, '2024-01-01')")
        conn.commit()
        conn.close()

        result = generate_year_in_review(db_path, [1, 2])

        assert len(result) == 2
        # Session 2 (Jan) should come first chronologically
        assert result[0]["session_id"] == 2
        assert result[1]["session_id"] == 1

    def test_no_quality_scores_defaults_to_zero(self, tmp_path):
        """Assets without quality scores default to 0.0 and are still selected."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (1, '2024-01-01 10:00:00', 2)")
        conn.execute("INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (10, 1, 'C1', 2, '2024-01-01')")

        conn.execute("INSERT INTO assets(id, session_id, file_path, file_name, captured_at) VALUES (1, 1, '/a.jpg', 'a.jpg', '2024-01-01 10:01:00')")
        conn.execute("INSERT INTO assets(id, session_id, file_path, file_name, captured_at) VALUES (2, 1, '/b.jpg', 'b.jpg', '2024-01-01 10:02:00')")

        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (1, 1, 10)")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (2, 2, 10)")
        # No asset_quality rows — should default to 0.0

        conn.execute("INSERT INTO identities(id, display_name, created_at, updated_at) VALUES (1, 'Alice', '2024-01-01', '2024-01-01')")
        conn.execute("INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) VALUES (1, 10, '2024-01-01')")
        conn.commit()
        conn.close()

        result = generate_year_in_review(db_path, [1])

        assert len(result) == 1
        assert result[0]["quality_score"] == 0.0

    def test_empty_session_ids_returns_empty(self, tmp_path):
        """Passing empty session_ids list returns empty result."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (1, '2024-01-01 10:00:00', 5)")
        conn.execute("INSERT INTO identities(id, display_name, created_at, updated_at) VALUES (1, 'Alice', '2024-01-01', '2024-01-01')")
        conn.commit()
        conn.close()

        result = generate_year_in_review(db_path, [])
        assert result == []

    def test_result_dict_has_all_required_keys(self, tmp_path):
        """Each result dict contains all required keys."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute("INSERT INTO sessions(id, started_at, asset_count) VALUES (1, '2024-01-01 10:00:00', 2)")
        conn.execute("INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) VALUES (10, 1, 'C1', 1, '2024-01-01')")
        conn.execute("INSERT INTO assets(id, session_id, file_path, file_name, captured_at) VALUES (1, 1, '/a.jpg', 'a.jpg', '2024-01-01 10:01:00')")
        conn.execute("INSERT INTO faces(id, asset_id, cluster_id) VALUES (1, 1, 10)")
        conn.execute("INSERT INTO asset_quality(asset_id, overall_score) VALUES (1, 0.85)")
        conn.execute("INSERT INTO identities(id, display_name, created_at, updated_at) VALUES (1, 'Alice', '2024-01-01', '2024-01-01')")
        conn.execute("INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) VALUES (1, 10, '2024-01-01')")
        conn.commit()
        conn.close()

        result = generate_year_in_review(db_path, [1])

        assert len(result) == 1
        item = result[0]
        required_keys = {"identity_id", "display_name", "session_id", "asset_id", "file_path", "quality_score", "captured_at"}
        assert set(item.keys()) == required_keys
