"""Tests for upsert_asset file_path update behavior (Requirement 19)."""

import sqlite3
from pathlib import Path

import pytest

from core.indexer import IndexedAsset, init_db, upsert_asset


@pytest.fixture
def db_conn(tmp_path):
    """Create an in-memory database with schema initialized."""
    db_path = tmp_path / "test.db"
    conn = sqlite3.connect(db_path)
    init_db(conn)
    return conn


def _make_asset(file_hash="abc123", file_path="/photos/original.jpg", **overrides):
    """Helper to create an IndexedAsset with sensible defaults."""
    defaults = dict(
        file_hash=file_hash,
        file_path=file_path,
        file_name="original.jpg",
        file_ext=".jpg",
        file_size=1000,
        captured_at_utc="2024-01-01T00:00:00+00:00",
        captured_at_local="2024-01-01T08:00:00+08:00",
        captured_at_source="exif",
        gps_lat=13.7,
        gps_lon=100.5,
        timezone_name="Asia/Bangkok",
        location_source="exif",
        parent_dir="photos",
        source_group="photos",
        ingested_at="2024-01-01T00:00:00+00:00",
    )
    defaults.update(overrides)
    return IndexedAsset(**defaults)


class TestUpsertAssetPathUpdate:
    """Tests that upsert_asset updates file_path when hash matches at new location."""

    def test_initial_insert(self, db_conn):
        """First insert stores the file_path correctly."""
        asset = _make_asset(file_path="/photos/day1/img001.jpg")
        upsert_asset(db_conn, asset)
        db_conn.commit()

        row = db_conn.execute(
            "SELECT file_path FROM assets WHERE file_hash = ?", (asset.file_hash,)
        ).fetchone()
        assert row[0] == "/photos/day1/img001.jpg"

    def test_path_updated_on_conflict(self, db_conn):
        """When same hash is inserted with a new path, file_path is updated."""
        # Insert original
        asset_v1 = _make_asset(file_path="/photos/day1/img001.jpg")
        upsert_asset(db_conn, asset_v1)
        db_conn.commit()

        # Re-index with new path (file was moved/renamed)
        asset_v2 = _make_asset(file_path="/photos/renamed/img001_final.jpg",
                               file_name="img001_final.jpg")
        upsert_asset(db_conn, asset_v2)
        db_conn.commit()

        row = db_conn.execute(
            "SELECT file_path FROM assets WHERE file_hash = ?", (asset_v2.file_hash,)
        ).fetchone()
        assert row[0] == "/photos/renamed/img001_final.jpg"

    def test_only_one_row_after_conflict(self, db_conn):
        """Upserting same hash twice results in exactly one row."""
        asset_v1 = _make_asset(file_path="/old/path.jpg")
        asset_v2 = _make_asset(file_path="/new/path.jpg")
        upsert_asset(db_conn, asset_v1)
        upsert_asset(db_conn, asset_v2)
        db_conn.commit()

        count = db_conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0]
        assert count == 1

    def test_other_fields_also_updated(self, db_conn):
        """On conflict, metadata fields like file_name and parent_dir are also updated."""
        asset_v1 = _make_asset(
            file_path="/old/photo.jpg",
            file_name="photo.jpg",
            parent_dir="old",
        )
        upsert_asset(db_conn, asset_v1)
        db_conn.commit()

        asset_v2 = _make_asset(
            file_path="/new_folder/renamed.jpg",
            file_name="renamed.jpg",
            parent_dir="new_folder",
        )
        upsert_asset(db_conn, asset_v2)
        db_conn.commit()

        row = db_conn.execute(
            "SELECT file_path, file_name, parent_dir FROM assets WHERE file_hash = ?",
            (asset_v2.file_hash,),
        ).fetchone()
        assert row[0] == "/new_folder/renamed.jpg"
        assert row[1] == "renamed.jpg"
        assert row[2] == "new_folder"
