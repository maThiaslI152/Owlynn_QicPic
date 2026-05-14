"""Unit tests for verify_asset_paths pre-export path validation."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from core.exporter import verify_asset_paths


@pytest.fixture
def verify_db(tmp_path: Path) -> Path:
    """Create a temporary database with test assets and quick_picks."""
    db_path = tmp_path / "test_verify.db"
    conn = sqlite3.connect(db_path)

    conn.executescript("""
        CREATE TABLE sessions (
            id INTEGER PRIMARY KEY,
            started_at TEXT NOT NULL,
            ended_at TEXT NOT NULL,
            asset_count INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE assets (
            id INTEGER PRIMARY KEY,
            file_hash TEXT UNIQUE NOT NULL,
            file_path TEXT NOT NULL,
            file_name TEXT NOT NULL,
            file_ext TEXT,
            file_size INTEGER,
            captured_at TEXT,
            captured_at_source TEXT,
            session_id INTEGER,
            ingested_at TEXT NOT NULL,
            media_type TEXT NOT NULL DEFAULT 'photo',
            video_duration_seconds REAL,
            FOREIGN KEY(session_id) REFERENCES sessions(id)
        );

        CREATE TABLE quick_picks (
            asset_id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            suggested INTEGER NOT NULL DEFAULT 0,
            picked INTEGER NOT NULL DEFAULT 0,
            reason TEXT,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );
    """)

    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) "
        "VALUES (1, '2024-01-01T10:00:00', '2024-01-01T18:00:00', 5)"
    )
    conn.commit()
    conn.close()
    return db_path


def _insert_asset(db_path: Path, asset_id: int, file_path: str, picked: bool = True) -> None:
    """Helper to insert an asset and optionally mark it as picked."""
    conn = sqlite3.connect(db_path)
    conn.execute(
        """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
           captured_at, captured_at_source, session_id, ingested_at)
           VALUES (?, ?, ?, ?, '.jpg', 1000, '2024-01-01T12:00:00', 'exif', 1, '2024-01-01T10:00:00')""",
        (asset_id, f"hash_{asset_id}", file_path, f"img_{asset_id:03d}.jpg"),
    )
    conn.execute(
        "INSERT INTO quick_picks (asset_id, session_id, suggested, picked, updated_at) "
        "VALUES (?, 1, 1, ?, '2024-01-01T10:00:00')",
        (asset_id, 1 if picked else 0),
    )
    conn.commit()
    conn.close()


class TestVerifyAssetPaths:
    """Tests for verify_asset_paths."""

    def test_all_paths_valid(self, tmp_path: Path, verify_db: Path):
        """When all file paths exist, valid_count matches total and missing is empty."""
        # Create real files
        for i in range(1, 4):
            img = tmp_path / f"img_{i:03d}.jpg"
            img.write_text("fake image data")
            _insert_asset(verify_db, i, str(img))

        result = verify_asset_paths(db_path=verify_db, session_id=1)

        assert result["valid_count"] == 3
        assert result["missing_count"] == 0
        assert result["missing_paths"] == []
        assert result["suggest_reindex"] is False

    def test_all_paths_missing(self, tmp_path: Path, verify_db: Path):
        """When all file paths are missing, missing_count matches total."""
        for i in range(1, 4):
            _insert_asset(verify_db, i, f"/nonexistent/img_{i:03d}.jpg")

        result = verify_asset_paths(db_path=verify_db, session_id=1)

        assert result["valid_count"] == 0
        assert result["missing_count"] == 3
        assert len(result["missing_paths"]) == 3
        assert result["suggest_reindex"] is True

    def test_mixed_valid_and_missing(self, tmp_path: Path, verify_db: Path):
        """When some paths exist and some don't, counts are correct."""
        # 2 valid files
        for i in range(1, 3):
            img = tmp_path / f"img_{i:03d}.jpg"
            img.write_text("fake image data")
            _insert_asset(verify_db, i, str(img))
        # 1 missing file
        _insert_asset(verify_db, 3, "/nonexistent/img_003.jpg")

        result = verify_asset_paths(db_path=verify_db, session_id=1)

        assert result["valid_count"] == 2
        assert result["missing_count"] == 1
        assert result["missing_paths"] == ["/nonexistent/img_003.jpg"]

    def test_suggest_reindex_above_10_percent(self, tmp_path: Path, verify_db: Path):
        """suggest_reindex is True when missing > 10% of total."""
        # 8 valid files
        for i in range(1, 9):
            img = tmp_path / f"img_{i:03d}.jpg"
            img.write_text("fake image data")
            _insert_asset(verify_db, i, str(img))
        # 2 missing files (2/10 = 20% > 10%)
        _insert_asset(verify_db, 9, "/nonexistent/img_009.jpg")
        _insert_asset(verify_db, 10, "/nonexistent/img_010.jpg")

        result = verify_asset_paths(db_path=verify_db, session_id=1)

        assert result["missing_count"] == 2
        assert result["valid_count"] == 8
        assert result["suggest_reindex"] is True

    def test_suggest_reindex_at_10_percent_boundary(self, tmp_path: Path, verify_db: Path):
        """suggest_reindex is False when missing is exactly 10% (not > 10%)."""
        # 9 valid files
        for i in range(1, 10):
            img = tmp_path / f"img_{i:03d}.jpg"
            img.write_text("fake image data")
            _insert_asset(verify_db, i, str(img))
        # 1 missing file (1/10 = 10%, not > 10%)
        _insert_asset(verify_db, 10, "/nonexistent/img_010.jpg")

        result = verify_asset_paths(db_path=verify_db, session_id=1)

        assert result["missing_count"] == 1
        assert result["valid_count"] == 9
        assert result["suggest_reindex"] is False

    def test_picked_only_true_filters_unpicked(self, tmp_path: Path, verify_db: Path):
        """When picked_only=True, only picked assets are validated."""
        # 2 picked assets with valid paths
        for i in range(1, 3):
            img = tmp_path / f"img_{i:03d}.jpg"
            img.write_text("fake image data")
            _insert_asset(verify_db, i, str(img), picked=True)
        # 1 unpicked asset with missing path (should be ignored)
        _insert_asset(verify_db, 3, "/nonexistent/img_003.jpg", picked=False)

        result = verify_asset_paths(db_path=verify_db, session_id=1, picked_only=True)

        assert result["valid_count"] == 2
        assert result["missing_count"] == 0
        assert result["missing_paths"] == []

    def test_picked_only_false_includes_all(self, tmp_path: Path, verify_db: Path):
        """When picked_only=False, all assets are validated including unpicked."""
        # 1 picked asset with valid path
        img = tmp_path / "img_001.jpg"
        img.write_text("fake image data")
        _insert_asset(verify_db, 1, str(img), picked=True)
        # 1 unpicked asset with missing path
        _insert_asset(verify_db, 2, "/nonexistent/img_002.jpg", picked=False)

        result = verify_asset_paths(db_path=verify_db, session_id=1, picked_only=False)

        assert result["valid_count"] == 1
        assert result["missing_count"] == 1
        assert result["missing_paths"] == ["/nonexistent/img_002.jpg"]

    def test_empty_session_returns_zeros(self, tmp_path: Path, verify_db: Path):
        """When session has no assets, returns zero counts and no reindex suggestion."""
        result = verify_asset_paths(db_path=verify_db, session_id=1)

        assert result["valid_count"] == 0
        assert result["missing_count"] == 0
        assert result["missing_paths"] == []
        assert result["suggest_reindex"] is False
