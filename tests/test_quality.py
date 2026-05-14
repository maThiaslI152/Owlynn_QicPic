"""Unit tests for AestheticModel, _face_sharpness_score(), and run_quality_pipeline()."""

import json
import sqlite3
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from core.quality import AestheticModel, _face_sharpness_score, run_quality_pipeline


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_sharp_image(height: int = 200, width: int = 300) -> np.ndarray:
    """Create a synthetic sharp image with high-frequency edges."""
    img = np.zeros((height, width, 3), dtype=np.uint8)
    for col in range(0, width, 2):
        img[:, col, :] = 255
    return img


def _make_blurry_image(height: int = 200, width: int = 300) -> np.ndarray:
    """Create a uniform gray image (zero Laplacian variance)."""
    return np.full((height, width, 3), 128, dtype=np.uint8)


def _create_test_db(db_path: Path, session_id: int = 1) -> sqlite3.Connection:
    """Create a minimal test database with required tables."""
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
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
            FOREIGN KEY(session_id) REFERENCES sessions(id)
        );

        CREATE TABLE IF NOT EXISTS asset_quality (
            asset_id INTEGER PRIMARY KEY,
            blur_score REAL,
            aesthetic_score REAL,
            overall_score REAL,
            face_sharpness_score REAL,
            scored_at TEXT NOT NULL,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );

        CREATE TABLE IF NOT EXISTS faces (
            id INTEGER PRIMARY KEY,
            asset_id INTEGER NOT NULL,
            session_id INTEGER,
            cluster_id INTEGER,
            bbox TEXT NOT NULL,
            embedding_id TEXT,
            detected_at TEXT,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );
        """
    )
    conn.execute(
        "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (?, ?, ?, ?)",
        (session_id, "2024-01-01T00:00:00", "2024-01-01T01:00:00", 0),
    )
    conn.commit()
    return conn


def _insert_asset(conn: sqlite3.Connection, asset_id: int, file_path: str, session_id: int = 1) -> None:
    """Insert a test asset row."""
    conn.execute(
        "INSERT INTO assets(id, file_hash, file_path, file_name, session_id, captured_at) VALUES (?, ?, ?, ?, ?, ?)",
        (asset_id, f"hash_{asset_id}", file_path, Path(file_path).name, session_id, "2024-01-01T00:00:00"),
    )
    conn.commit()


def _insert_face(conn: sqlite3.Connection, asset_id: int, bbox: list, session_id: int = 1) -> None:
    """Insert a face row with bbox as JSON array [x1, y1, x2, y2]."""
    conn.execute(
        "INSERT INTO faces(asset_id, session_id, bbox) VALUES (?, ?, ?)",
        (asset_id, session_id, json.dumps(bbox)),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# AestheticModel Tests
# ---------------------------------------------------------------------------


class TestAestheticModelInit:
    """Tests for AestheticModel initialization."""

    def test_raises_file_not_found_when_model_missing(self, tmp_path: Path):
        """FileNotFoundError raised with descriptive message when model file doesn't exist."""
        fake_model_path = tmp_path / "nonexistent_model.onnx"
        with pytest.raises(FileNotFoundError, match="Aesthetic model ONNX file not found"):
            AestheticModel(fake_model_path, providers=["CPUExecutionProvider"])

    @patch("core.quality.ort.InferenceSession")
    def test_loads_model_successfully(self, mock_session_cls, tmp_path: Path):
        """Model loads when file exists and ONNX session is created."""
        model_path = tmp_path / "model.onnx"
        model_path.write_bytes(b"fake onnx data")

        mock_session = MagicMock()
        mock_input = MagicMock()
        mock_input.name = "input"
        mock_session.get_inputs.return_value = [mock_input]
        mock_session_cls.return_value = mock_session

        model = AestheticModel(model_path, providers=["CPUExecutionProvider"])
        assert model._input_name == "input"
        mock_session_cls.assert_called_once_with(str(model_path), providers=["CPUExecutionProvider"])


class TestAestheticModelPredict:
    """Tests for AestheticModel.predict() and predict_normalized()."""

    @patch("core.quality.ort.InferenceSession")
    def test_predict_returns_expected_value(self, mock_session_cls, tmp_path: Path):
        """predict() computes expected value from probability distribution."""
        model_path = tmp_path / "model.onnx"
        model_path.write_bytes(b"fake onnx data")

        # Simulate NIMA output: probability distribution over scores 1-10
        # Peaked at score 7 → expected value ~7.0
        probs = np.zeros(10, dtype=np.float32)
        probs[6] = 1.0  # All probability on score 7

        mock_session = MagicMock()
        mock_input = MagicMock()
        mock_input.name = "input"
        mock_session.get_inputs.return_value = [mock_input]
        mock_session.run.return_value = [np.array([probs])]
        mock_session_cls.return_value = mock_session

        model = AestheticModel(model_path, providers=["CPUExecutionProvider"])
        img = _make_sharp_image()
        score = model.predict(img)

        assert score == pytest.approx(7.0, abs=0.01)

    @patch("core.quality.ort.InferenceSession")
    def test_predict_normalized_maps_to_0_1(self, mock_session_cls, tmp_path: Path):
        """predict_normalized() maps raw 1-10 score to 0.0-1.0."""
        model_path = tmp_path / "model.onnx"
        model_path.write_bytes(b"fake onnx data")

        # Raw score = 5.5 → normalized = (5.5 - 1.0) / 9.0 = 0.5
        probs = np.zeros(10, dtype=np.float32)
        probs[4] = 0.5  # score 5
        probs[5] = 0.5  # score 6
        # Expected value = 5*0.5 + 6*0.5 = 5.5

        mock_session = MagicMock()
        mock_input = MagicMock()
        mock_input.name = "input"
        mock_session.get_inputs.return_value = [mock_input]
        mock_session.run.return_value = [np.array([probs])]
        mock_session_cls.return_value = mock_session

        model = AestheticModel(model_path, providers=["CPUExecutionProvider"])
        img = _make_sharp_image()
        score = model.predict_normalized(img)

        assert score == pytest.approx(0.5, abs=0.01)

    @patch("core.quality.ort.InferenceSession")
    def test_predict_clamps_to_valid_range(self, mock_session_cls, tmp_path: Path):
        """predict() clamps output to [1.0, 10.0]."""
        model_path = tmp_path / "model.onnx"
        model_path.write_bytes(b"fake onnx data")

        # All probability on score 1 → expected value = 1.0
        probs = np.zeros(10, dtype=np.float32)
        probs[0] = 1.0

        mock_session = MagicMock()
        mock_input = MagicMock()
        mock_input.name = "input"
        mock_session.get_inputs.return_value = [mock_input]
        mock_session.run.return_value = [np.array([probs])]
        mock_session_cls.return_value = mock_session

        model = AestheticModel(model_path, providers=["CPUExecutionProvider"])
        img = _make_sharp_image()
        score = model.predict(img)

        assert 1.0 <= score <= 10.0

    @patch("core.quality.ort.InferenceSession")
    def test_predict_normalized_clamps_to_0_1(self, mock_session_cls, tmp_path: Path):
        """predict_normalized() always returns value in [0.0, 1.0]."""
        model_path = tmp_path / "model.onnx"
        model_path.write_bytes(b"fake onnx data")

        # All probability on score 10 → normalized = (10-1)/9 = 1.0
        probs = np.zeros(10, dtype=np.float32)
        probs[9] = 1.0

        mock_session = MagicMock()
        mock_input = MagicMock()
        mock_input.name = "input"
        mock_session.get_inputs.return_value = [mock_input]
        mock_session.run.return_value = [np.array([probs])]
        mock_session_cls.return_value = mock_session

        model = AestheticModel(model_path, providers=["CPUExecutionProvider"])
        img = _make_sharp_image()
        score = model.predict_normalized(img)

        assert score == pytest.approx(1.0, abs=0.01)


# ---------------------------------------------------------------------------
# run_quality_pipeline() Tests
# ---------------------------------------------------------------------------


class TestRunQualityPipeline:
    """Tests for the full quality pipeline."""

    @patch("core.quality.ort.InferenceSession")
    def test_pipeline_with_mocked_model(self, mock_session_cls, tmp_path: Path):
        """Pipeline scores assets using the ONNX model and stores results."""
        # Set up mock ONNX model
        model_path = tmp_path / "model.onnx"
        model_path.write_bytes(b"fake onnx data")

        probs = np.zeros(10, dtype=np.float32)
        probs[6] = 1.0  # score 7 → normalized = (7-1)/9 ≈ 0.667

        mock_session = MagicMock()
        mock_input = MagicMock()
        mock_input.name = "input"
        mock_session.get_inputs.return_value = [mock_input]
        mock_session.run.return_value = [np.array([probs])]
        mock_session_cls.return_value = mock_session

        # Create a real image file
        import cv2

        img = _make_sharp_image()
        img_path = tmp_path / "test_image.jpg"
        cv2.imwrite(str(img_path), img)

        # Set up database
        db_path = tmp_path / "test.db"
        conn = _create_test_db(db_path)
        _insert_asset(conn, 1, str(img_path))
        conn.close()

        result = run_quality_pipeline(
            db_path=db_path,
            session_id=1,
            model_path=model_path,
            blur_threshold=100.0,
        )

        assert result["status"] == "ok"
        assert result["scored_assets"] == 1
        assert result["skipped_assets"] == 0

        # Verify stored scores
        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT aesthetic_score, overall_score, face_sharpness_score FROM asset_quality WHERE asset_id = 1"
        ).fetchone()
        conn.close()

        assert row is not None
        aesthetic_score = row[0]
        overall_score = row[1]
        face_sharpness_score = row[2]

        # Aesthetic should be normalized NIMA score
        assert aesthetic_score == pytest.approx((7.0 - 1.0) / 9.0, abs=0.01)
        # Face sharpness and overall should be valid
        assert 0.0 <= face_sharpness_score <= 1.0
        assert 0.0 <= overall_score <= 1.0

    def test_pipeline_unreadable_image_scores_zero(self, tmp_path: Path):
        """Unreadable images get score 0.0 for all components."""
        # Create a file that cv2.imread cannot read
        bad_img_path = tmp_path / "corrupt.jpg"
        bad_img_path.write_bytes(b"not a valid image")

        db_path = tmp_path / "test.db"
        conn = _create_test_db(db_path)
        _insert_asset(conn, 1, str(bad_img_path))
        conn.close()

        result = run_quality_pipeline(
            db_path=db_path,
            session_id=1,
            model_path=None,
            blur_threshold=100.0,
        )

        assert result["status"] == "ok"
        assert result["scored_assets"] == 0
        assert result["skipped_assets"] == 1

        # Verify 0.0 scores stored
        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT blur_score, aesthetic_score, overall_score, face_sharpness_score FROM asset_quality WHERE asset_id = 1"
        ).fetchone()
        conn.close()

        assert row is not None
        assert row[0] == 0.0  # blur_score
        assert row[1] == 0.0  # aesthetic_score
        assert row[2] == 0.0  # overall_score
        assert row[3] == 0.0  # face_sharpness_score

    def test_pipeline_face_bbox_lookup_integration(self, tmp_path: Path):
        """Pipeline looks up face bbox from faces table and uses it for sharpness scoring."""
        import cv2

        # Create image with sharp face region and blurry background
        img = _make_blurry_image(200, 300)
        # Insert sharp pattern in face region (50,50)-(150,150)
        for col in range(50, 150, 2):
            img[50:150, col, :] = 255
        for col in range(51, 150, 2):
            img[50:150, col, :] = 0

        img_path = tmp_path / "face_image.jpg"
        cv2.imwrite(str(img_path), img)

        db_path = tmp_path / "test.db"
        conn = _create_test_db(db_path)
        _insert_asset(conn, 1, str(img_path))
        # Insert face bbox as JSON array [x1, y1, x2, y2]
        _insert_face(conn, asset_id=1, bbox=[50, 50, 150, 150])
        conn.close()

        result = run_quality_pipeline(
            db_path=db_path,
            session_id=1,
            model_path=None,
            blur_threshold=100.0,
        )

        assert result["status"] == "ok"
        assert result["scored_assets"] == 1

        # Verify face_sharpness_score is stored and > 0 (sharp face region)
        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT face_sharpness_score FROM asset_quality WHERE asset_id = 1"
        ).fetchone()
        conn.close()

        assert row is not None
        assert row[0] > 0.0  # Face region is sharp

    @patch("core.quality.ort.InferenceSession")
    def test_pipeline_new_formula(self, mock_session_cls, tmp_path: Path):
        """Pipeline uses formula: overall = 0.4 * aesthetic + 0.3 * face_sharpness + 0.3 * blur_norm."""
        model_path = tmp_path / "model.onnx"
        model_path.write_bytes(b"fake onnx data")

        # Score 5.5 → normalized = (5.5-1)/9 = 0.5
        probs = np.zeros(10, dtype=np.float32)
        probs[4] = 0.5
        probs[5] = 0.5

        mock_session = MagicMock()
        mock_input = MagicMock()
        mock_input.name = "input"
        mock_session.get_inputs.return_value = [mock_input]
        mock_session.run.return_value = [np.array([probs])]
        mock_session_cls.return_value = mock_session

        import cv2

        img = _make_sharp_image()
        img_path = tmp_path / "test_image.jpg"
        cv2.imwrite(str(img_path), img)

        db_path = tmp_path / "test.db"
        conn = _create_test_db(db_path)
        _insert_asset(conn, 1, str(img_path))
        conn.close()

        run_quality_pipeline(
            db_path=db_path,
            session_id=1,
            model_path=model_path,
            blur_threshold=100.0,
        )

        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT aesthetic_score, overall_score, face_sharpness_score, blur_score FROM asset_quality WHERE asset_id = 1"
        ).fetchone()
        conn.close()

        aesthetic = row[0]
        overall = row[1]
        face_sharpness = row[2]
        blur_raw = row[3]

        # Verify formula: overall = 0.4 * aesthetic + 0.3 * face_sharpness + 0.3 * blur_norm
        blur_norm = min(1.0, blur_raw / 100.0)
        expected_overall = 0.4 * aesthetic + 0.3 * face_sharpness + 0.3 * blur_norm
        assert overall == pytest.approx(expected_overall, abs=0.001)

    def test_pipeline_without_model_uses_proxy(self, tmp_path: Path):
        """Pipeline falls back to proxy scorer when no model path provided."""
        import cv2

        img = _make_sharp_image()
        img_path = tmp_path / "test_image.jpg"
        cv2.imwrite(str(img_path), img)

        db_path = tmp_path / "test.db"
        conn = _create_test_db(db_path)
        _insert_asset(conn, 1, str(img_path))
        conn.close()

        result = run_quality_pipeline(
            db_path=db_path,
            session_id=1,
            model_path=None,
            blur_threshold=100.0,
        )

        assert result["status"] == "ok"
        assert result["scored_assets"] == 1

        # Verify scores are stored and valid
        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT aesthetic_score, overall_score FROM asset_quality WHERE asset_id = 1"
        ).fetchone()
        conn.close()

        assert row is not None
        assert 0.0 <= row[0] <= 1.0
        assert 0.0 <= row[1] <= 1.0
