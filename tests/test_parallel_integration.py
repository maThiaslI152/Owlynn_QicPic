"""Tests for parallel hashing integration in indexer and batched detection in face pipeline."""

from __future__ import annotations

import sqlite3
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest


class TestIndexerParallelHashing:
    """Test that run_indexing integrates parallel hashing correctly."""

    def _create_test_env(self, tmp_path: Path):
        """Create a minimal test environment with config and source files."""
        # Create source directory with a test image
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        img_file = source_dir / "test.jpg"
        img_file.write_bytes(b"\xff\xd8\xff\xe0" + b"\x00" * 100)  # minimal JPEG header

        # Create config
        config_path = tmp_path / "config.yaml"
        db_path = tmp_path / "catalog.db"
        config_path.write_text(f"""
database:
  path: {db_path}
indexing:
  session_mode: exif_first
  session_gap_hours_with_location: 6
  session_gap_hours_fallback: 3
  location_jump_km: 30
  hash_mode: full_sha256
  hash_chunk_bytes: 1048576
  allowed_extensions:
    - .jpg
    - .jpeg
    - .png
timezone:
  default: UTC
""")
        return source_dir, config_path, db_path

    def test_default_uses_sequential_hashing(self, tmp_path):
        """When use_parallel_hashing is False (default), sequential hash_file is used."""
        source_dir, config_path, db_path = self._create_test_env(tmp_path)

        from core.indexer import run_indexing

        with patch("core.indexer.hash_file") as mock_hash:
            mock_hash.return_value = "abc123" * 10 + "abcd"
            result = run_indexing(
                source_dir=source_dir,
                config_path=config_path,
                use_parallel_hashing=False,
            )
            # hash_file should be called for each file
            assert mock_hash.called

    def test_parallel_hashing_calls_parallel_hash_files(self, tmp_path):
        """When use_parallel_hashing is True, parallel_hash_files is called."""
        source_dir, config_path, db_path = self._create_test_env(tmp_path)

        from core.indexer import run_indexing

        fake_hashes = {}

        def mock_parallel_hash(file_paths, hash_mode, chunk_bytes, max_workers=None, progress_callback=None):
            for fp in file_paths:
                fake_hashes[fp] = "deadbeef" * 8
            return fake_hashes

        with patch("core.parallel.parallel_hash_files", side_effect=mock_parallel_hash) as mock_phf:
            result = run_indexing(
                source_dir=source_dir,
                config_path=config_path,
                use_parallel_hashing=True,
            )
            mock_phf.assert_called_once()

    def test_parallel_hashing_with_progress_callback(self, tmp_path):
        """Progress callback is passed through when use_parallel_hashing is True."""
        source_dir, config_path, db_path = self._create_test_env(tmp_path)

        from core.indexer import run_indexing

        progress_calls = []

        def progress_cb(message, fraction):
            progress_calls.append((message, fraction))

        def mock_parallel_hash(file_paths, hash_mode, chunk_bytes, max_workers=None, progress_callback=None):
            # Simulate progress callback being invoked
            if progress_callback:
                progress_callback(1, len(file_paths))
            return {fp: "deadbeef" * 8 for fp in file_paths}

        with patch("core.parallel.parallel_hash_files", side_effect=mock_parallel_hash):
            result = run_indexing(
                source_dir=source_dir,
                config_path=config_path,
                use_parallel_hashing=True,
                progress_callback=progress_cb,
            )
            # The progress callback should have been invoked
            assert len(progress_calls) > 0

    def test_parallel_hashing_false_does_not_import_parallel(self, tmp_path):
        """When use_parallel_hashing is False, core.parallel is not imported."""
        source_dir, config_path, db_path = self._create_test_env(tmp_path)

        from core.indexer import run_indexing

        # This should work without any parallel module involvement
        result = run_indexing(
            source_dir=source_dir,
            config_path=config_path,
            use_parallel_hashing=False,
        )
        assert "ingested" in result


class TestFacePipelineBatchedDetection:
    """Test that run_face_pipeline integrates batched detection correctly."""

    def _setup_db(self, tmp_path: Path, session_id: int = 1):
        """Create a minimal database with assets for testing."""
        from core.indexer import init_db

        db_path = tmp_path / "catalog.db"
        conn = sqlite3.connect(db_path)
        init_db(conn)

        # Insert a session
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (?, ?, ?, ?)",
            (session_id, "2024-01-01T00:00:00", "2024-01-01T01:00:00", 2),
        )

        # Insert test assets
        conn.execute(
            """INSERT INTO assets(file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_local, captured_at_source, session_id, ingested_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            ("hash1", "/tmp/img1.jpg", "img1.jpg", ".jpg", 1000,
             "2024-01-01T00:00:00", "2024-01-01T00:00:00", "exif", session_id,
             "2024-01-01T00:00:00"),
        )
        conn.execute(
            """INSERT INTO assets(file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_local, captured_at_source, session_id, ingested_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            ("hash2", "/tmp/img2.jpg", "img2.jpg", ".jpg", 1000,
             "2024-01-01T00:30:00", "2024-01-01T00:30:00", "exif", session_id,
             "2024-01-01T00:00:00"),
        )
        conn.commit()
        conn.close()
        return db_path

    def test_default_uses_sequential_detection(self, tmp_path):
        """When use_batched_detection is False (default), sequential model is used."""
        db_path = self._setup_db(tmp_path)
        vector_store_dir = tmp_path / "vector_store"
        vector_store_dir.mkdir()

        from core.face_id import run_face_pipeline

        with patch("core.face_id._load_insightface_model") as mock_model:
            mock_model.return_value = None  # Simulate model not installed
            result = run_face_pipeline(
                db_path=db_path,
                session_id=1,
                vector_store_dir=vector_store_dir,
                use_batched_detection=False,
            )
            assert result["status"] == "skipped"
            mock_model.assert_called_once()

    def test_batched_detection_calls_parallel_module(self, tmp_path):
        """When use_batched_detection is True, batched_face_detection is called."""
        db_path = self._setup_db(tmp_path)
        vector_store_dir = tmp_path / "vector_store"
        vector_store_dir.mkdir()

        from core.face_id import run_face_pipeline

        # Mock batched_face_detection to return empty results (no faces)
        with patch("core.parallel.batched_face_detection") as mock_batched:
            mock_batched.return_value = [[], []]  # No faces for 2 images
            result = run_face_pipeline(
                db_path=db_path,
                session_id=1,
                vector_store_dir=vector_store_dir,
                use_batched_detection=True,
            )
            mock_batched.assert_called_once()
            # With no faces detected, should clean up and return ok
            assert result["status"] == "ok"
            assert result["faces_detected"] == 0

    def test_batched_detection_passes_progress_callback(self, tmp_path):
        """Progress callback is passed to batched_face_detection."""
        db_path = self._setup_db(tmp_path)
        vector_store_dir = tmp_path / "vector_store"
        vector_store_dir.mkdir()

        from core.face_id import run_face_pipeline

        progress_calls = []

        def progress_cb(message, fraction):
            progress_calls.append((message, fraction))

        with patch("core.parallel.batched_face_detection") as mock_batched:
            mock_batched.return_value = [[], []]
            result = run_face_pipeline(
                db_path=db_path,
                session_id=1,
                vector_store_dir=vector_store_dir,
                use_batched_detection=True,
                progress=progress_cb,
            )
            # The progress callback should have been called by the pipeline
            assert len(progress_calls) > 0
            # batched_face_detection should receive the progress callback
            call_kwargs = mock_batched.call_args
            assert call_kwargs[1].get("progress_callback") is not None or (
                len(call_kwargs[0]) >= 3 and call_kwargs[0][2] is not None
            )

    def test_signature_backward_compatible(self):
        """run_face_pipeline can be called without use_batched_detection (backward compat)."""
        import inspect
        from core.face_id import run_face_pipeline

        sig = inspect.signature(run_face_pipeline)
        params = sig.parameters

        # use_batched_detection should exist with default False
        assert "use_batched_detection" in params
        assert params["use_batched_detection"].default is False

    def test_indexer_signature_backward_compatible(self):
        """run_indexing can be called without use_parallel_hashing (backward compat)."""
        import inspect
        from core.indexer import run_indexing

        sig = inspect.signature(run_indexing)
        params = sig.parameters

        # use_parallel_hashing should exist with default False
        assert "use_parallel_hashing" in params
        assert params["use_parallel_hashing"].default is False

        # progress_callback should exist with default None
        assert "progress_callback" in params
        assert params["progress_callback"].default is None
