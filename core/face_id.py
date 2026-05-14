"""Face detection, embedding, and clustering pipeline."""

from __future__ import annotations

import datetime as dt
import json
import logging
import sqlite3
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import cv2
import numpy as np

logger = logging.getLogger(__name__)

try:
    from sklearn.cluster import DBSCAN
except Exception:  # pragma: no cover - optional dependency in some envs
    DBSCAN = None

from core.vector_store import upsert_face_embeddings

# (message, fraction 0..1 or None if unknown)
FaceProgressCallback = Callable[[str, Optional[float]], None]


def _face_progress(cb: Optional[FaceProgressCallback], message: str, fraction: Optional[float] = None) -> None:
    if cb is None:
        return
    try:
        cb(message, fraction)
    except Exception:
        pass


@dataclass
class FaceDetection:
    asset_id: int
    session_id: int
    bbox: list[float]
    embedding: list[float]
    confidence: float
    embedding_id: str


def _load_image_bgr(file_path: str) -> np.ndarray | None:
    """OpenCV first; HEIC/EXR fall back to Pillow + pillow-heif."""
    img = cv2.imread(file_path)
    if img is not None:
        return img
    try:
        from PIL import Image

        try:
            import pillow_heif

            pillow_heif.register_heif_opener()
        except Exception:
            pass
        with Image.open(file_path) as pil_img:
            rgb = np.array(pil_img.convert("RGB"))
        return cv2.cvtColor(rgb, cv2.COLOR_RGB2BGR)
    except Exception:
        return None


def _load_insightface_model():
    try:
        from insightface.app import FaceAnalysis
    except Exception:
        return None
    app = FaceAnalysis(name="buffalo_l", providers=["CPUExecutionProvider"])
    app.prepare(ctx_id=0, det_size=(640, 640))
    return app


def _iter_session_assets(conn: sqlite3.Connection, session_id: int) -> list[tuple[int, str]]:
    return conn.execute(
        "SELECT id, file_path FROM assets WHERE session_id = ? ORDER BY captured_at ASC, file_path ASC",
        (session_id,),
    ).fetchall()


def _ensure_noise_cluster_row(conn: sqlite3.Connection, session_id: int, unique_asset_count: int) -> int:
    """Persistent row for DBSCAN noise (-1) so foreign keys and UI labels stay consistent."""
    now = dt.datetime.now(dt.timezone.utc).isoformat()
    label = "Unclustered"
    row = conn.execute(
        "SELECT id FROM face_clusters WHERE session_id = ? AND label = ?",
        (session_id, label),
    ).fetchone()
    if row:
        conn.execute(
            "UPDATE face_clusters SET asset_count = ?, created_at = ? WHERE id = ?",
            (unique_asset_count, now, row[0]),
        )
        return int(row[0])
    cur = conn.execute(
        "INSERT INTO face_clusters(session_id, label, display_name, asset_count, created_at) VALUES (?, ?, ?, ?, ?)",
        (session_id, label, "Unclustered", unique_asset_count, now),
    )
    return int(cur.lastrowid)


def _ensure_cluster_row(conn: sqlite3.Connection, session_id: int, cluster_idx: int, asset_count: int) -> int:
    now = dt.datetime.now(dt.timezone.utc).isoformat()
    label = f"Cluster_{cluster_idx + 1:02d}"
    row = conn.execute(
        "SELECT id FROM face_clusters WHERE session_id = ? AND label = ?",
        (session_id, label),
    ).fetchone()
    if row:
        conn.execute(
            "UPDATE face_clusters SET asset_count = ?, created_at = ? WHERE id = ?",
            (asset_count, now, row[0]),
        )
        return int(row[0])
    cur = conn.execute(
        "INSERT INTO face_clusters(session_id, label, display_name, asset_count, created_at) VALUES (?, ?, ?, ?, ?)",
        (session_id, label, None, asset_count, now),
    )
    return int(cur.lastrowid)


def _bbox_area(bbox: list[float]) -> float:
    if len(bbox) < 4:
        return 0.0
    w = float(bbox[2]) - float(bbox[0])
    h = float(bbox[3]) - float(bbox[1])
    return max(w * h, 0.0)


def _primary_face_index_by_asset(detections: list[FaceDetection]) -> dict[int, int]:
    """One detection index per asset: best confidence × face area (stable tie-break by index)."""
    from collections import defaultdict

    by_asset: dict[int, list[int]] = defaultdict(list)
    for idx, det in enumerate(detections):
        by_asset[det.asset_id].append(idx)
    primary: dict[int, int] = {}
    for aid, idxs in by_asset.items():
        best = max(
            idxs,
            key=lambda i: (detections[i].confidence * _bbox_area(detections[i].bbox), -i),
        )
        primary[aid] = best
    return primary


def _l2_normalize_rows(emb: np.ndarray) -> np.ndarray:
    norms = np.linalg.norm(emb, axis=1, keepdims=True)
    norms = np.where(norms == 0, 1.0, norms)
    return (emb / norms).astype(np.float32)


def _dbscan_primary_labels(
    primary_embeddings: np.ndarray,
    eps: float,
    min_samples: int,
    eps_max: float,
) -> np.ndarray:
    """Cosine DBSCAN on normalized rows; retry with larger eps if everything is noise."""
    if DBSCAN is None:
        return np.full(len(primary_embeddings), -1, dtype=np.int32)
    emb = _l2_normalize_rows(primary_embeddings)
    tried: list[float] = []
    e = float(eps)
    cap = float(eps_max)
    while e <= cap + 1e-9:
        tried.append(round(e, 6))
        labels = DBSCAN(eps=e, min_samples=min_samples, metric="cosine").fit_predict(emb)
        if np.any(labels >= 0):
            return labels.astype(np.int32)
        e *= 1.35
    # Last attempt at cap
    if tried and tried[-1] < cap - 1e-9:
        labels = DBSCAN(eps=cap, min_samples=min_samples, metric="cosine").fit_predict(emb)
        if np.any(labels >= 0):
            return labels.astype(np.int32)
    # Single cluster fallback so labels/UI always have a group when faces exist
    return np.zeros(len(primary_embeddings), dtype=np.int32)


def _labels_for_all_detections(
    detections: list[FaceDetection],
    primary_by_asset: dict[int, int],
    primary_indices_ordered: list[int],
    primary_labels: np.ndarray,
) -> dict[int, int]:
    """Map each detection index to a DBSCAN label (same label for all faces on an asset)."""
    det_to_label: dict[int, int] = {}
    for i, det_idx in enumerate(primary_indices_ordered):
        det_to_label[det_idx] = int(primary_labels[i])
    from collections import defaultdict

    by_asset: dict[int, list[int]] = defaultdict(list)
    for idx, det in enumerate(detections):
        by_asset[det.asset_id].append(idx)
    out: dict[int, int] = {}
    for _aid, idxs in by_asset.items():
        primary_idx = primary_by_asset[_aid]
        lbl = det_to_label[primary_idx]
        for j in idxs:
            out[j] = lbl
    return out


def run_face_pipeline(
    db_path: Path,
    session_id: int,
    vector_store_dir: Path,
    dbscan_eps: float = 0.42,
    dbscan_min_samples: int = 2,
    dbscan_eps_max: float = 0.85,
    progress: Optional[FaceProgressCallback] = None,
    use_batched_detection: bool = False,
) -> dict[str, Any]:
    conn = sqlite3.connect(db_path)
    assets = _iter_session_assets(conn, session_id)
    n_assets = len(assets)
    _face_progress(progress, f"Session has {n_assets} cataloged photo(s).", 0.05)
    if not assets:
        conn.close()
        return {
            "status": "ok",
            "faces_detected": 0,
            "clusters": 0,
            "primary_faces": 0,
            "noise_assets": 0,
            "metric": "cosine",
            "note": "No assets in this session. Index photos first.",
        }

    # Load model before any destructive SQL so a skip/failure does not wipe existing face rows.
    _face_progress(
        progress,
        "Loading InsightFace model (first run may download model weights; can take several minutes)…",
        0.08,
    )

    if use_batched_detection:
        # Use batched detection from core.parallel for GPU efficiency
        from core.parallel import batched_face_detection as _batched_detect

        image_paths = [fp for _, fp in assets]
        asset_ids = [aid for aid, _ in assets]
        skipped_assets = 0

        _face_progress(progress, f"Running batched face detection on {n_assets} image(s)…", 0.10)
        batch_results = _batched_detect(
            image_paths=image_paths,
            batch_size=8,
            progress_callback=progress,
        )

        detections: list[FaceDetection] = []
        for idx, (asset_id, batch_faces) in enumerate(zip(asset_ids, batch_results)):
            for f in batch_faces:
                embedding = f.embedding.tolist() if hasattr(f.embedding, 'tolist') else list(f.embedding)
                bbox = list(f.bbox)
                detections.append(
                    FaceDetection(
                        asset_id=int(asset_id),
                        session_id=int(session_id),
                        bbox=[float(b) for b in bbox],
                        embedding=embedding,
                        confidence=f.confidence,
                        embedding_id=uuid.uuid4().hex,
                    )
                )
    else:
        # Sequential detection (original behavior)
        face_model = _load_insightface_model()
        if face_model is None:
            conn.close()
            _face_progress(progress, "Skipped: InsightFace is not installed in this environment.", 1.0)
            return {"status": "skipped", "reason": "insightface not installed", "faces_detected": 0}

        detections: list[FaceDetection] = []
        skipped_assets = 0
        # Throttle UI updates: ~up to 150 steps over the scan phase (fraction 0.08–0.72)
        scan_steps = max(1, min(n_assets, 150))
        report_every = max(1, n_assets // scan_steps)

        for idx, (asset_id, file_path) in enumerate(assets):
            if idx % report_every == 0 or idx == n_assets - 1:
                short = Path(file_path).name
                frac = 0.08 + 0.64 * (idx + 1) / n_assets
                _face_progress(
                    progress,
                    f"Detecting faces: image {idx + 1} of {n_assets} — {short}",
                    frac,
                )
            img = _load_image_bgr(file_path)
            if img is None:
                continue
            try:
                faces = face_model.get(img)
            except Exception as exc:
                logger.warning("InsightFace exception for %s: %s", file_path, exc)
                skipped_assets += 1
                continue
            for f in faces:
                embedding = np.array(f.embedding, dtype=np.float32).tolist()
                bbox = np.array(f.bbox, dtype=np.float32).tolist()
                conf = float(getattr(f, "det_score", 0.0))
                detections.append(
                    FaceDetection(
                        asset_id=int(asset_id),
                        session_id=int(session_id),
                        bbox=bbox,
                        embedding=embedding,
                        confidence=conf,
                        embedding_id=uuid.uuid4().hex,
                    )
                )

    if not detections:
        try:
            conn.execute("BEGIN")
            conn.execute(
                "DELETE FROM faces WHERE asset_id IN (SELECT id FROM assets WHERE session_id = ?)",
                (session_id,),
            )
            conn.execute("DELETE FROM face_clusters WHERE session_id = ?", (session_id,))
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        _face_progress(progress, "No faces found in any image (previous face rows cleared).", 1.0)
        return {
            "status": "ok",
            "faces_detected": 0,
            "clusters": 0,
            "primary_faces": 0,
            "noise_assets": 0,
            "skipped_assets": skipped_assets,
            "metric": "cosine",
            "note": "No faces detected in session assets.",
        }

    primary_by_asset = _primary_face_index_by_asset(detections)
    _face_progress(
        progress,
        f"Clustering {len(detections)} face(s) from {len(primary_by_asset)} photo(s)…",
        0.76,
    )
    primary_indices_ordered = [primary_by_asset[aid] for aid in sorted(primary_by_asset.keys())]
    primary_embeddings = np.array([detections[i].embedding for i in primary_indices_ordered], dtype=np.float32)

    primary_labels = _dbscan_primary_labels(
        primary_embeddings,
        eps=dbscan_eps,
        min_samples=dbscan_min_samples,
        eps_max=dbscan_eps_max,
    )
    _face_progress(progress, "Assigning cluster labels to each face…", 0.82)
    label_map = _labels_for_all_detections(
        detections, primary_by_asset, primary_indices_ordered, primary_labels
    )

    from collections import defaultdict

    assets_per_label: dict[int, set[int]] = defaultdict(set)
    for i, det in enumerate(detections):
        assets_per_label[label_map[i]].add(det.asset_id)

    noise_assets = len(assets_per_label.get(-1, set()))
    n_det = len(detections)
    save_every = max(1, n_det // 100)
    chroma_records: list[dict] = []

    _face_progress(progress, "Replacing stored face data for this session…", 0.74)
    try:
        conn.execute("BEGIN")
        conn.execute(
            "DELETE FROM faces WHERE asset_id IN (SELECT id FROM assets WHERE session_id = ?)",
            (session_id,),
        )
        conn.execute("DELETE FROM face_clusters WHERE session_id = ?", (session_id,))

        db_label_to_cluster_id: dict[int, int] = {}
        for db_label in sorted(assets_per_label.keys()):
            n_assets_ct = len(assets_per_label[db_label])
            if db_label < 0:
                db_label_to_cluster_id[db_label] = _ensure_noise_cluster_row(conn, session_id, n_assets_ct)
            else:
                db_label_to_cluster_id[db_label] = _ensure_cluster_row(conn, session_id, db_label, n_assets_ct)

        _face_progress(progress, f"Saving {n_det} face record(s) to the database…", 0.86)
        for i, det in enumerate(detections):
            if i % save_every == 0 or i == n_det - 1:
                _face_progress(
                    progress,
                    f"Writing face rows: {i + 1} / {n_det}",
                    0.86 + 0.10 * (i + 1) / n_det,
                )
            db_label = label_map.get(i, -1)
            cluster_id = db_label_to_cluster_id.get(db_label)
            conn.execute(
                """
                INSERT INTO faces(asset_id, bbox, embedding_id, cluster_id, detector_confidence)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    det.asset_id,
                    json.dumps(det.bbox),
                    det.embedding_id,
                    cluster_id,
                    det.confidence,
                ),
            )
            chroma_records.append(
                {
                    "embedding_id": det.embedding_id,
                    "embedding": det.embedding,
                    "asset_id": det.asset_id,
                    "session_id": det.session_id,
                    "cluster_id": cluster_id,
                    "document": "face_embedding",
                }
            )
        conn.commit()
    except Exception:
        conn.rollback()
        _face_progress(progress, "Database update failed; previous face data was restored.", 1.0)
        raise
    finally:
        conn.close()

    _face_progress(progress, f"Syncing {len(chroma_records)} embedding(s) to the vector store…", 0.97)
    upsert_face_embeddings(vector_store_dir, chroma_records)
    _face_progress(progress, "Face pipeline finished.", 1.0)
    return {
        "status": "ok",
        "faces_detected": len(detections),
        "primary_faces": len(primary_indices_ordered),
        "clusters": len(db_label_to_cluster_id),
        "noise_assets": noise_assets,
        "skipped_assets": skipped_assets,
        "metric": "cosine",
    }

