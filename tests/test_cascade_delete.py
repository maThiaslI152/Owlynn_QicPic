"""Tests for cascade_delete_removed_assets in core/indexer.py."""

import sqlite3
import tempfile
from pathlib import Path

import pytest

from core.indexer import cascade_delete_removed_assets, init_db


@pytest.fixture
def db_conn(tmp_path):
    """Create an in-memory database with schema initialized."""
    db_path = tmp_path / "test.db"
    conn = sqlite3.connect(db_path)
    init_db(conn)
    return conn


@pytest.fixture
def source_dir(tmp_path):
    """Create a temporary source directory."""
    src = tmp_path / "photos"
    src.mkdir()
    return src


def _insert_asset(conn, asset_id, file_path):
    """Helper to insert a minimal asset row."""
    conn.execute(
        """
        INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
                            captured_at, ingested_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (asset_id, f"hash_{asset_id}", file_path, f"photo_{asset_id}.jpg", ".jpg",
         1000, "2024-01-01T00:00:00+00:00", "2024-01-01T00:00:00+00:00"),
    )
    conn.commit()


def _insert_face(conn, asset_id, face_id):
    """Helper to insert a face row for an asset."""
    conn.execute(
        "INSERT INTO faces (id, asset_id, bbox) VALUES (?, ?, ?)",
        (face_id, asset_id, "[0,0,100,100]"),
    )
    conn.commit()


def _insert_asset_quality(conn, asset_id):
    """Helper to insert an asset_quality row."""
    conn.execute(
        "INSERT INTO asset_quality (asset_id, blur_score, overall_score, scored_at) VALUES (?, ?, ?, ?)",
        (asset_id, 0.5, 0.7, "2024-01-01T00:00:00+00:00"),
    )
    conn.commit()


def _insert_quick_pick(conn, asset_id, session_id=1):
    """Helper to insert a quick_picks row."""
    conn.execute(
        "INSERT INTO quick_picks (asset_id, session_id, suggested, picked, updated_at) VALUES (?, ?, ?, ?, ?)",
        (asset_id, session_id, 1, 0, "2024-01-01T00:00:00+00:00"),
    )
    conn.commit()


def _insert_asset_similarity(conn, asset_id_a, asset_id_b, session_id=1):
    """Helper to insert an asset_similarities row."""
    conn.execute(
        """
        INSERT INTO asset_similarities (asset_id_a, asset_id_b, session_id, hamming_distance, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (asset_id_a, asset_id_b, session_id, 5, "2024-01-01T00:00:00+00:00"),
    )
    conn.commit()


def _insert_asset_instance(conn, asset_id, file_path):
    """Helper to insert an asset_instances row."""
    conn.execute(
        "INSERT INTO asset_instances (asset_id, file_path, parent_dir, first_seen_at) VALUES (?, ?, ?, ?)",
        (asset_id, file_path, "photos", "2024-01-01T00:00:00+00:00"),
    )
    conn.commit()


class TestCascadeDeleteRemovedAssets:
    """Tests for cascade_delete_removed_assets function."""

    def test_no_assets_returns_zero(self, db_conn, source_dir):
        """When no assets exist, returns 0."""
        result = cascade_delete_removed_assets(db_conn, source_dir)
        assert result == 0

    def test_existing_file_not_deleted(self, db_conn, source_dir):
        """Assets whose files still exist on disk are not deleted."""
        # Create a real file
        photo = source_dir / "photo_1.jpg"
        photo.write_bytes(b"fake image data")

        _insert_asset(db_conn, 1, str(photo))
        _insert_face(db_conn, 1, 1)
        _insert_asset_quality(db_conn, 1)

        result = cascade_delete_removed_assets(db_conn, source_dir)

        assert result == 0
        # Asset and related rows should still exist
        assert db_conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0] == 1
        assert db_conn.execute("SELECT COUNT(*) FROM faces").fetchone()[0] == 1
        assert db_conn.execute("SELECT COUNT(*) FROM asset_quality").fetchone()[0] == 1

    def test_missing_file_cascade_deletes_all_related_rows(self, db_conn, source_dir):
        """Assets whose files no longer exist are cascade-deleted with all related rows."""
        missing_path = str(source_dir / "deleted_photo.jpg")

        _insert_asset(db_conn, 1, missing_path)
        _insert_face(db_conn, 1, 1)
        _insert_face(db_conn, 1, 2)
        _insert_asset_quality(db_conn, 1)
        _insert_quick_pick(db_conn, 1)
        _insert_asset_instance(db_conn, 1, missing_path)

        result = cascade_delete_removed_assets(db_conn, source_dir)

        assert result == 1
        assert db_conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0] == 0
        assert db_conn.execute("SELECT COUNT(*) FROM faces").fetchone()[0] == 0
        assert db_conn.execute("SELECT COUNT(*) FROM asset_quality").fetchone()[0] == 0
        assert db_conn.execute("SELECT COUNT(*) FROM quick_picks").fetchone()[0] == 0
        assert db_conn.execute("SELECT COUNT(*) FROM asset_instances").fetchone()[0] == 0

    def test_asset_similarities_deleted_for_both_columns(self, db_conn, source_dir):
        """Asset similarities are deleted whether the removed asset is in asset_id_a or asset_id_b."""
        # Create a session for the similarity FK
        db_conn.execute(
            "INSERT INTO sessions (id, started_at, ended_at, asset_count) VALUES (1, '2024-01-01', '2024-01-01', 2)"
        )
        db_conn.commit()

        existing_photo = source_dir / "existing.jpg"
        existing_photo.write_bytes(b"data")
        missing_path = str(source_dir / "missing.jpg")

        _insert_asset(db_conn, 1, missing_path)
        _insert_asset(db_conn, 2, str(existing_photo))

        # Similarity where removed asset is asset_id_a
        _insert_asset_similarity(db_conn, 1, 2)

        result = cascade_delete_removed_assets(db_conn, source_dir)

        assert result == 1
        assert db_conn.execute("SELECT COUNT(*) FROM asset_similarities").fetchone()[0] == 0
        # The existing asset should remain
        assert db_conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0] == 1

    def test_mixed_existing_and_missing(self, db_conn, source_dir):
        """Only missing assets are deleted; existing ones remain intact."""
        existing_photo = source_dir / "keep.jpg"
        existing_photo.write_bytes(b"data")
        missing_path = str(source_dir / "gone.jpg")

        _insert_asset(db_conn, 1, str(existing_photo))
        _insert_asset(db_conn, 2, missing_path)
        _insert_face(db_conn, 1, 1)
        _insert_face(db_conn, 2, 2)
        _insert_asset_quality(db_conn, 1)
        _insert_asset_quality(db_conn, 2)

        result = cascade_delete_removed_assets(db_conn, source_dir)

        assert result == 1
        assert db_conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0] == 1
        assert db_conn.execute("SELECT id FROM assets").fetchone()[0] == 1
        assert db_conn.execute("SELECT COUNT(*) FROM faces").fetchone()[0] == 1
        assert db_conn.execute("SELECT COUNT(*) FROM asset_quality").fetchone()[0] == 1

    def test_empty_file_path_not_deleted(self, db_conn, source_dir):
        """Assets with empty file_path are not deleted (edge case)."""
        db_conn.execute(
            """
            INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
                                captured_at, ingested_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (1, "hash_1", "", "photo.jpg", ".jpg", 1000,
             "2024-01-01T00:00:00+00:00", "2024-01-01T00:00:00+00:00"),
        )
        db_conn.commit()

        result = cascade_delete_removed_assets(db_conn, source_dir)

        assert result == 0
        assert db_conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0] == 1
