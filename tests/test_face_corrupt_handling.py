"""Tests for corrupt image handling in the face pipeline (Requirement 17)."""

import logging
import sqlite3
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pytest


@pytest.fixture
def face_db(tmp_path):
    """Create a minimal SQLite database with session and assets."""
    db_path = tmp_path / "test.db"
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE sessions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT
        );
        CREATE TABLE assets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id INTEGER,
            file_path TEXT,
            captured_at TEXT
        );
        CREATE TABLE faces (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            asset_id INTEGER,
            bbox TEXT,
            embedding_id TEXT,
            cluster_id INTEGER,
            detector_confidence REAL
        );
        CREATE TABLE face_clusters (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id INTEGER,
            label TEXT,
            display_name TEXT,
            asset_count INTEGER,
            created_at TEXT
        );
        INSERT INTO sessions(id, name) VALUES (1, 'test_session');
        INSERT INTO assets(id, session_id, file_path, captured_at)
            VALUES (1, 1, '/fake/good.jpg', '2024-01-01T10:00:00');
        INSERT INTO assets(id, session_id, file_path, captured_at)
            VALUES (2, 1, '/fake/corrupt.jpg', '2024-01-01T10:01:00');
        INSERT INTO assets(id, session_id, file_path, captured_at)
            VALUES (3, 1, '/fake/also_good.jpg', '2024-01-01T10:02:00');
    """)
    conn.close()
    return db_path


def _make_fake_face():
    """Create a mock face object returned by InsightFace."""
    face = MagicMock()
    face.embedding = np.random.randn(512).astype(np.float32)
    face.bbox = np.array([10.0, 20.0, 100.0, 120.0], dtype=np.float32)
    face.det_score = 0.95
    return face


@patch("core.face_id._load_insightface_model")
@patch("core.face_id._load_image_bgr")
@patch("core.face_id.upsert_face_embeddings")
def test_insightface_exception_logs_file_path_and_skips(
    mock_upsert, mock_load_img, mock_load_model, face_db, tmp_path, caplog
):
    """When InsightFace raises an exception, the pipeline logs the file path and continues."""
    from core.face_id import run_face_pipeline

    # Set up mock model that raises on the second image
    mock_model = MagicMock()
    fake_face = _make_fake_face()

    call_count = {"n": 0}

    def model_get_side_effect(img):
        call_count["n"] += 1
        # Raise for the second call (the corrupt image)
        if call_count["n"] == 2:
            raise RuntimeError("ONNX inference failed: corrupt data")
        return [fake_face]

    mock_model.get = MagicMock(side_effect=model_get_side_effect)
    mock_load_model.return_value = mock_model

    # _load_image_bgr returns a valid image for all (the exception comes from model.get)
    mock_load_img.return_value = np.zeros((100, 100, 3), dtype=np.uint8)

    vector_store_dir = tmp_path / "vectors"
    vector_store_dir.mkdir()

    with caplog.at_level(logging.WARNING, logger="core.face_id"):
        result = run_face_pipeline(
            db_path=face_db,
            session_id=1,
            vector_store_dir=vector_store_dir,
        )

    # Verify the file path was logged
    assert any("/fake/corrupt.jpg" in record.message for record in caplog.records)
    assert any("ONNX inference failed" in record.message for record in caplog.records)

    # Verify the pipeline continued and detected faces in the other images
    assert result["status"] == "ok"
    assert result["faces_detected"] == 2  # good.jpg and also_good.jpg
    assert result["skipped_assets"] == 1


@patch("core.face_id._load_insightface_model")
@patch("core.face_id._load_image_bgr")
@patch("core.face_id.upsert_face_embeddings")
def test_skipped_assets_count_in_result(
    mock_upsert, mock_load_img, mock_load_model, face_db, tmp_path, caplog
):
    """The skipped_assets count is included in the return dict."""
    from core.face_id import run_face_pipeline

    mock_model = MagicMock()
    # All calls raise exceptions
    mock_model.get = MagicMock(side_effect=RuntimeError("model crash"))
    mock_load_model.return_value = mock_model
    mock_load_img.return_value = np.zeros((100, 100, 3), dtype=np.uint8)

    vector_store_dir = tmp_path / "vectors"
    vector_store_dir.mkdir()

    with caplog.at_level(logging.WARNING, logger="core.face_id"):
        result = run_face_pipeline(
            db_path=face_db,
            session_id=1,
            vector_store_dir=vector_store_dir,
        )

    # All 3 assets should be skipped
    assert result["skipped_assets"] == 3
    assert result["faces_detected"] == 0
