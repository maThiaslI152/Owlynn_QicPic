"""Technical/aesthetic quality scoring pipeline."""

from __future__ import annotations

import datetime as dt
import logging
import sqlite3
from pathlib import Path
from typing import Any

import cv2
import numpy as np
import onnxruntime as ort

logger = logging.getLogger(__name__)


class AestheticModel:
    """Wraps ONNX aesthetic model (NIMA/MUSIQ) inference."""

    # NIMA MobileNet expects 224x224 input
    _INPUT_SIZE = (224, 224)
    # NIMA raw score range: 1.0 to 10.0
    _SCORE_MIN = 1.0
    _SCORE_MAX = 10.0

    def __init__(self, model_path: Path, providers: list[str]) -> None:
        """Load ONNX model with configured providers.

        Args:
            model_path: Path to the ONNX model file.
            providers: Ordered list of ONNX Runtime execution providers.

        Raises:
            FileNotFoundError: If the model file does not exist at model_path.
        """
        model_path = Path(model_path)
        if not model_path.exists():
            raise FileNotFoundError(
                f"Aesthetic model ONNX file not found at: {model_path.resolve()}. "
                f"Please download the model and place it at the configured path "
                f"(quality.aesthetic_model_path in config.yaml)."
            )
        self._session = ort.InferenceSession(
            str(model_path), providers=providers or ["CPUExecutionProvider"]
        )
        self._input_name = self._session.get_inputs()[0].name

    def predict(self, img_bgr: np.ndarray) -> float:
        """Return raw aesthetic score (1.0–10.0 for NIMA).

        Resizes image to model input dimensions, normalizes pixel values
        to [0, 1], and runs inference. The output is interpreted as a
        probability distribution over scores 1–10, returning the expected value.
        """
        # Resize to expected input dimensions
        img_resized = cv2.resize(img_bgr, self._INPUT_SIZE)
        # Convert BGR to RGB
        img_rgb = cv2.cvtColor(img_resized, cv2.COLOR_BGR2RGB)
        # Normalize to [0, 1] float32
        img_norm = img_rgb.astype(np.float32) / 255.0
        # Add batch dimension: (1, H, W, C)
        img_batch = np.expand_dims(img_norm, axis=0)

        outputs = self._session.run(None, {self._input_name: img_batch})
        # NIMA outputs a probability distribution over scores 1-10
        probs = outputs[0][0]
        # Compute expected value: sum(p_i * i) for i in 1..10
        scores = np.arange(1, len(probs) + 1, dtype=np.float64)
        raw_score = float(np.dot(probs, scores))
        # Clamp to valid range
        return max(self._SCORE_MIN, min(self._SCORE_MAX, raw_score))

    def predict_normalized(self, img_bgr: np.ndarray) -> float:
        """Return score normalized to 0.0–1.0.

        Normalization formula: (raw - 1.0) / 9.0 for NIMA (maps 1–10 to 0–1).
        """
        raw = self.predict(img_bgr)
        normalized = (raw - self._SCORE_MIN) / (self._SCORE_MAX - self._SCORE_MIN)
        return max(0.0, min(1.0, normalized))


def _blur_score(img_bgr: np.ndarray) -> float:
    gray = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2GRAY)
    return float(cv2.Laplacian(gray, cv2.CV_64F).var())


def _face_sharpness_score(
    img_bgr: np.ndarray,
    bbox: tuple[int, int, int, int] | None,
    blur_threshold: float,
) -> float:
    """Compute Laplacian variance on cropped face region.

    Returns normalized 0.0-1.0 score.
    Falls back to whole-image blur if bbox is None or too small (<20px in
    either dimension).

    Args:
        img_bgr: Input image in BGR format (numpy array).
        bbox: Face bounding box as (x1, y1, x2, y2) or None.
        blur_threshold: Threshold used for normalization. A Laplacian variance
            equal to this value maps to 1.0.

    Returns:
        Normalized sharpness score clamped to [0.0, 1.0].
    """
    # Determine the region to evaluate
    region = img_bgr
    if bbox is not None:
        x1, y1, x2, y2 = bbox
        width = x2 - x1
        height = y2 - y1
        if width >= 20 and height >= 20:
            # Clamp coordinates to image bounds
            h, w = img_bgr.shape[:2]
            x1 = max(0, x1)
            y1 = max(0, y1)
            x2 = min(w, x2)
            y2 = min(h, y2)
            region = img_bgr[y1:y2, x1:x2]

    # Compute Laplacian variance on the selected region
    gray = cv2.cvtColor(region, cv2.COLOR_BGR2GRAY)
    laplacian_var = float(cv2.Laplacian(gray, cv2.CV_64F).var())

    # Normalize to 0.0-1.0
    threshold = max(blur_threshold, 1.0)
    return min(1.0, laplacian_var / threshold)


def _aesthetic_proxy_score(img_bgr: np.ndarray) -> float:
    # Lightweight heuristic proxy:
    # weighted blend of contrast + brightness central tendency.
    gray = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2GRAY)
    contrast = float(gray.std())
    mean = float(gray.mean())
    brightness_centered = max(0.0, 255.0 - abs(mean - 127.5) * 2.0)
    return 0.6 * contrast + 0.4 * brightness_centered


def run_quality_pipeline(
    db_path: Path,
    session_id: int,
    model_path: Path | None = None,
    blur_threshold: float = 100.0,
    providers: list[str] | None = None,
) -> dict[str, Any]:
    """Score all assets in session.

    New formula: overall = 0.4 * aesthetic + 0.3 * face_sharpness + 0.3 * blur_norm
    Records 0.0 for unreadable images (logs path).
    Stores face_sharpness_score in asset_quality table.
    """
    import json as _json

    # Load aesthetic model if path provided
    aesthetic_model: AestheticModel | None = None
    if model_path is not None:
        model_p = Path(model_path)
        if model_p.exists():
            aesthetic_model = AestheticModel(model_p, providers or ["CPUExecutionProvider"])
        else:
            logger.warning("Aesthetic model not found at %s, using proxy scorer", model_p)

    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        "SELECT id, file_path FROM assets WHERE session_id = ? ORDER BY captured_at ASC, file_path ASC",
        (session_id,),
    ).fetchall()

    scored = 0
    skipped = 0
    now = dt.datetime.now(dt.timezone.utc).isoformat()

    for asset_id, path in rows:
        img = cv2.imread(path)
        if img is None:
            # Record 0.0 for unreadable images and log the file path
            logger.warning("Unreadable image, recording score 0.0: %s", path)
            conn.execute(
                """
                INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, face_sharpness_score, scored_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(asset_id) DO UPDATE SET
                    blur_score=excluded.blur_score,
                    aesthetic_score=excluded.aesthetic_score,
                    overall_score=excluded.overall_score,
                    face_sharpness_score=excluded.face_sharpness_score,
                    scored_at=excluded.scored_at
                """,
                (asset_id, 0.0, 0.0, 0.0, 0.0, now),
            )
            skipped += 1
            continue

        # Compute aesthetic score
        if aesthetic_model is not None:
            aesthetic = aesthetic_model.predict_normalized(img)
        else:
            # Fallback to proxy scorer
            raw_proxy = _aesthetic_proxy_score(img)
            aesthetic = min(1.0, raw_proxy / 100.0)

        # Look up face bounding box from the faces table for this asset
        face_row = conn.execute(
            "SELECT bbox FROM faces WHERE asset_id = ? LIMIT 1",
            (asset_id,),
        ).fetchone()
        bbox: tuple[int, int, int, int] | None = None
        if face_row is not None:
            try:
                bbox_data = _json.loads(face_row[0])
                bbox = (
                    int(bbox_data[0]),
                    int(bbox_data[1]),
                    int(bbox_data[2]),
                    int(bbox_data[3]),
                )
            except (ValueError, IndexError, TypeError, KeyError):
                bbox = None

        # Compute face sharpness score
        face_sharpness = _face_sharpness_score(img, bbox, blur_threshold)

        # Compute blur_norm
        blur_raw = _blur_score(img)
        blur_norm = min(1.0, blur_raw / max(blur_threshold, 1.0))

        # New formula: overall = 0.4 * aesthetic + 0.3 * face_sharpness + 0.3 * blur_norm
        overall = 0.4 * aesthetic + 0.3 * face_sharpness + 0.3 * blur_norm

        conn.execute(
            """
            INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, face_sharpness_score, scored_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(asset_id) DO UPDATE SET
                blur_score=excluded.blur_score,
                aesthetic_score=excluded.aesthetic_score,
                overall_score=excluded.overall_score,
                face_sharpness_score=excluded.face_sharpness_score,
                scored_at=excluded.scored_at
            """,
            (asset_id, blur_raw, aesthetic, overall, face_sharpness, now),
        )
        scored += 1

    conn.commit()
    conn.close()
    return {
        "status": "ok",
        "session_id": session_id,
        "scored_assets": scored,
        "skipped_assets": skipped,
    }

