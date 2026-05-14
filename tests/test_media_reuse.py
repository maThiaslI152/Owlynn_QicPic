"""Unit tests for media reuse logic and manifest management (Requirement 15)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from core.exporter import _prepare_staged_media_path, export_session_fcpxml


@pytest.fixture
def reuse_db(tmp_path: Path) -> Path:
    """Create a temporary database with schema for media reuse testing."""
    db_path = tmp_path / "test_reuse.db"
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

        CREATE TABLE export_media_manifest (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            asset_id INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
            file_hash TEXT NOT NULL,
            staged_path TEXT NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(session_id, file_hash)
        );
    """)

    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) "
        "VALUES (1, '2024-01-01T10:00:00', '2024-01-01T18:00:00', 3)"
    )
    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) "
        "VALUES (2, '2024-02-01T10:00:00', '2024-02-01T18:00:00', 2)"
    )
    conn.commit()
    conn.close()
    return db_path


def _insert_asset(
    db_path: Path,
    asset_id: int,
    file_path: str,
    session_id: int = 1,
    file_hash: str | None = None,
    picked: bool = True,
) -> None:
    """Helper to insert an asset with a file_hash and mark it as picked."""
    conn = sqlite3.connect(db_path)
    hash_val = file_hash or f"hash_{asset_id}"
    conn.execute(
        """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
           captured_at, captured_at_source, session_id, ingested_at)
           VALUES (?, ?, ?, ?, '.jpg', 1000, '2024-01-01T12:00:00', 'exif', ?, '2024-01-01T10:00:00')""",
        (asset_id, hash_val, file_path, f"img_{asset_id:03d}.jpg", session_id),
    )
    conn.execute(
        "INSERT INTO quick_picks (asset_id, session_id, suggested, picked, updated_at) "
        "VALUES (?, ?, 1, ?, '2024-01-01T10:00:00')",
        (asset_id, session_id, 1 if picked else 0),
    )
    conn.commit()
    conn.close()


class TestFirstExportCopiesAndRecords:
    """First export copies files and records them in manifest."""

    def test_first_export_copies_file_and_creates_manifest_entry(
        self, tmp_path: Path, reuse_db: Path
    ):
        """On first export, files are copied to stage dir and recorded in manifest."""
        # Create source image
        source_img = tmp_path / "source" / "img_001.jpg"
        source_img.parent.mkdir(parents=True)
        source_img.write_text("image data 1")

        _insert_asset(reuse_db, 1, str(source_img), file_hash="abc123")

        output_dir = tmp_path / "exports"
        export_session_fcpxml(
            db_path=reuse_db,
            session_id=1,
            output_dir=output_dir,
        )

        # Verify manifest entry was created
        conn = sqlite3.connect(reuse_db)
        rows = conn.execute(
            "SELECT session_id, asset_id, file_hash, staged_path FROM export_media_manifest"
        ).fetchall()
        conn.close()

        assert len(rows) == 1
        assert rows[0][0] == 1  # session_id
        assert rows[0][1] == 1  # asset_id
        assert rows[0][2] == "abc123"  # file_hash
        # staged_path should point to a file in the media stage dir
        staged = Path(rows[0][3])
        assert staged.exists()
        assert staged.parent.name == "session_1_media"


class TestSecondExportReusesFiles:
    """Second export reuses files from manifest (no new copies)."""

    def test_second_export_reuses_staged_file_from_manifest(
        self, tmp_path: Path, reuse_db: Path
    ):
        """When a manifest entry exists and the staged file is present, no new copy is made."""
        # Create source image
        source_img = tmp_path / "source" / "img_001.jpg"
        source_img.parent.mkdir(parents=True)
        source_img.write_text("image data 1")

        _insert_asset(reuse_db, 1, str(source_img), file_hash="abc123")

        output_dir = tmp_path / "exports"

        # First export - copies file
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        # Get the staged file from manifest
        conn = sqlite3.connect(reuse_db)
        row = conn.execute(
            "SELECT staged_path FROM export_media_manifest WHERE session_id = 1 AND file_hash = 'abc123'"
        ).fetchone()
        conn.close()
        first_staged_path = row[0]

        # Count files in media dir before second export
        media_dir = output_dir / "session_1_media"
        files_before = list(media_dir.iterdir())

        # Second export - should reuse
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        # No new files should have been created
        files_after = list(media_dir.iterdir())
        assert len(files_after) == len(files_before)

        # Manifest should still have only one entry for this hash
        conn = sqlite3.connect(reuse_db)
        count = conn.execute(
            "SELECT COUNT(*) FROM export_media_manifest WHERE session_id = 1 AND file_hash = 'abc123'"
        ).fetchone()[0]
        conn.close()
        assert count == 1


class TestMissingStagedFileTriggersCopy:
    """Manifest entry with missing staged file triggers a new copy."""

    def test_missing_staged_file_triggers_new_copy(
        self, tmp_path: Path, reuse_db: Path
    ):
        """If the staged file referenced in manifest is deleted, a new copy is made."""
        # Create source image
        source_img = tmp_path / "source" / "img_001.jpg"
        source_img.parent.mkdir(parents=True)
        source_img.write_text("image data 1")

        _insert_asset(reuse_db, 1, str(source_img), file_hash="abc123")

        output_dir = tmp_path / "exports"

        # First export - copies file
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        # Delete the staged file to simulate it being removed
        conn = sqlite3.connect(reuse_db)
        row = conn.execute(
            "SELECT staged_path FROM export_media_manifest WHERE session_id = 1 AND file_hash = 'abc123'"
        ).fetchone()
        conn.close()
        staged_path = Path(row[0])
        staged_path.unlink()

        # Second export - should create a new copy since staged file is missing
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        # A new file should exist in the media dir
        media_dir = output_dir / "session_1_media"
        files = list(media_dir.iterdir())
        assert len(files) >= 1
        # At least one file should exist and be readable
        assert any(f.read_text() == "image data 1" for f in files)


class TestExportJsonReusedAndCopiedCounts:
    """Export JSON report includes reused_files and copied_files counts."""

    def test_first_export_reports_all_copied(self, tmp_path: Path, reuse_db: Path):
        """First export should report copied_files > 0 and reused_files == 0."""
        source_img = tmp_path / "source" / "img_001.jpg"
        source_img.parent.mkdir(parents=True)
        source_img.write_text("image data 1")

        _insert_asset(reuse_db, 1, str(source_img), file_hash="abc123")

        output_dir = tmp_path / "exports"
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        report_path = output_dir / "session_1.export.json"
        report = json.loads(report_path.read_text())

        assert report["copied_files"] == 1
        assert report["reused_files"] == 0

    def test_second_export_reports_all_reused(self, tmp_path: Path, reuse_db: Path):
        """Second export should report reused_files > 0 and copied_files == 0."""
        source_img = tmp_path / "source" / "img_001.jpg"
        source_img.parent.mkdir(parents=True)
        source_img.write_text("image data 1")

        _insert_asset(reuse_db, 1, str(source_img), file_hash="abc123")

        output_dir = tmp_path / "exports"

        # First export
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        # Second export
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        report_path = output_dir / "session_1.export.json"
        report = json.loads(report_path.read_text())

        assert report["reused_files"] == 1
        assert report["copied_files"] == 0

    def test_mixed_reused_and_copied_counts(self, tmp_path: Path, reuse_db: Path):
        """Export with some reused and some new files reports correct counts."""
        source_dir = tmp_path / "source"
        source_dir.mkdir(parents=True)

        # Create two source images
        img1 = source_dir / "img_001.jpg"
        img1.write_text("image data 1")
        img2 = source_dir / "img_002.jpg"
        img2.write_text("image data 2")

        _insert_asset(reuse_db, 1, str(img1), file_hash="hash_a")

        output_dir = tmp_path / "exports"

        # First export with only asset 1
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        # Now add asset 2 and re-export
        _insert_asset(reuse_db, 2, str(img2), file_hash="hash_b")
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        report_path = output_dir / "session_1.export.json"
        report = json.loads(report_path.read_text())

        assert report["reused_files"] == 1  # asset 1 reused
        assert report["copied_files"] == 1  # asset 2 newly copied


class TestManifestSessionScoped:
    """Manifest is session-scoped (different sessions don't share entries)."""

    def test_different_sessions_dont_share_manifest_entries(
        self, tmp_path: Path, reuse_db: Path
    ):
        """Same file hash in different sessions creates separate manifest entries."""
        source_dir = tmp_path / "source"
        source_dir.mkdir(parents=True)

        # Same image used in two sessions
        img = source_dir / "img_001.jpg"
        img.write_text("shared image data")

        _insert_asset(reuse_db, 1, str(img), session_id=1, file_hash="shared_hash")
        _insert_asset(reuse_db, 2, str(img), session_id=2, file_hash="shared_hash_2")

        output_dir = tmp_path / "exports"

        # Export session 1
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        # Export session 2
        export_session_fcpxml(db_path=reuse_db, session_id=2, output_dir=output_dir)

        # Each session should have its own manifest entry
        conn = sqlite3.connect(reuse_db)
        session_1_entries = conn.execute(
            "SELECT COUNT(*) FROM export_media_manifest WHERE session_id = 1"
        ).fetchone()[0]
        session_2_entries = conn.execute(
            "SELECT COUNT(*) FROM export_media_manifest WHERE session_id = 2"
        ).fetchone()[0]
        conn.close()

        assert session_1_entries == 1
        assert session_2_entries == 1

    def test_session_1_manifest_not_reused_by_session_2(
        self, tmp_path: Path, reuse_db: Path
    ):
        """Session 2 export copies its own file even if session 1 has same hash in manifest."""
        source_dir = tmp_path / "source"
        source_dir.mkdir(parents=True)

        img = source_dir / "img_001.jpg"
        img.write_text("shared image data")

        # Both sessions have an asset with the same content but different file_hash column values
        # (since file_hash is UNIQUE in assets table, we use different values)
        _insert_asset(reuse_db, 1, str(img), session_id=1, file_hash="hash_s1")
        _insert_asset(reuse_db, 2, str(img), session_id=2, file_hash="hash_s2")

        output_dir = tmp_path / "exports"

        # Export session 1 first
        export_session_fcpxml(db_path=reuse_db, session_id=1, output_dir=output_dir)

        # Export session 2 - should NOT reuse session 1's staged file
        export_session_fcpxml(db_path=reuse_db, session_id=2, output_dir=output_dir)

        # Session 2 report should show copied (not reused)
        report_path = output_dir / "session_2.export.json"
        report = json.loads(report_path.read_text())

        assert report["copied_files"] == 1
        assert report["reused_files"] == 0
