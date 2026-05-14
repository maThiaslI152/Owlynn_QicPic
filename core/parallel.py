"""Parallel processing utilities for file hashing and batched inference."""

from __future__ import annotations

import hashlib
import logging
import platform
import subprocess
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from multiprocessing import cpu_count
from pathlib import Path
from typing import Any, Callable, Optional

import numpy as np

logger = logging.getLogger(__name__)


def send_macos_notification(title: str, message: str) -> None:
    """Send a macOS system notification using osascript.

    On non-macOS systems or if osascript is unavailable, logs a debug message
    and returns without error.

    Args:
        title: The notification title.
        message: The notification body text.
    """
    if platform.system() != "Darwin":
        logger.debug("System notifications only supported on macOS; skipping.")
        return

    # Escape double quotes in title and message for AppleScript
    escaped_title = title.replace('"', '\\"')
    escaped_message = message.replace('"', '\\"')

    script = f'display notification "{escaped_message}" with title "{escaped_title}"'
    try:
        subprocess.run(
            ["osascript", "-e", script],
            capture_output=True,
            timeout=5,
        )
    except FileNotFoundError:
        logger.debug("osascript not found; macOS notification skipped.")
    except subprocess.TimeoutExpired:
        logger.debug("osascript timed out; macOS notification skipped.")
    except Exception as exc:
        logger.debug("Failed to send macOS notification: %s", exc)


def notify_pipeline_complete(result: dict[str, Any]) -> None:
    """Send a macOS notification summarizing pipeline completion or failure.

    Args:
        result: The result dict returned by run_full_pipeline, containing
            "status", "elapsed_seconds", and optionally "error_step".
    """
    status = result.get("status", "unknown")
    elapsed = result.get("elapsed_seconds", 0)

    if status == "ok":
        title = "QicPic Pipeline Complete"
        message = f"Pipeline finished successfully in {elapsed:.1f}s."
    else:
        error_step = result.get("error_step", "unknown")
        title = "QicPic Pipeline Failed"
        message = f"Pipeline failed at step '{error_step}' after {elapsed:.1f}s."

    send_macos_notification(title, message)


@dataclass
class FaceDetection:
    """A single face detection result from batched inference."""

    bbox: tuple[int, int, int, int]
    embedding: np.ndarray
    confidence: float


def _hash_single_file(path: Path, hash_mode: str, chunk_bytes: int) -> tuple[Path, str]:
    """Hash a single file using the specified mode.

    Must be a top-level function for pickling by ProcessPoolExecutor.

    Supports:
    - "chunked_sha256": reads first and last chunk_bytes of the file
    - "full_sha256" (or any other mode): reads the entire file

    Returns a tuple of (path, hex_digest).
    """
    hasher = hashlib.sha256()
    try:
        with path.open("rb") as handle:
            if hash_mode == "chunked_sha256":
                first = handle.read(chunk_bytes)
                hasher.update(first)
                try:
                    handle.seek(max(path.stat().st_size - chunk_bytes, 0))
                except OSError:
                    pass
                last = handle.read(chunk_bytes)
                hasher.update(last)
            else:
                # full_sha256 — read entire file in 1 MB chunks
                for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                    hasher.update(chunk)
    except OSError as exc:
        logger.warning("Failed to hash file %s: %s", path, exc)
        return (path, "")
    return (path, hasher.hexdigest())


def parallel_hash_files(
    file_paths: list[Path],
    hash_mode: str,
    chunk_bytes: int,
    max_workers: int | None = None,
    progress_callback: Optional[Callable[[int, int], None]] = None,
) -> dict[Path, str]:
    """Hash files in parallel using ProcessPoolExecutor.

    Args:
        file_paths: List of file paths to hash.
        hash_mode: Hashing strategy — "full_sha256" or "chunked_sha256".
        chunk_bytes: Number of bytes for chunk-based hashing.
        max_workers: Maximum number of worker processes.
            Default: min(cpu_count() - 1, 16), minimum 1.
        progress_callback: Optional callback invoked after each file completes.
            Receives (completed_count, total_count).

    Returns:
        Dictionary mapping Path → hash hex string.
        Files that failed to hash will have an empty string as their value.
    """
    if not file_paths:
        return {}

    if max_workers is None:
        max_workers = max(min(cpu_count() - 1, 16), 1)

    total = len(file_paths)
    results: dict[Path, str] = {}
    completed = 0

    # For very small batches, avoid multiprocessing overhead
    if total <= 2 or max_workers == 1:
        for fp in file_paths:
            path, digest = _hash_single_file(fp, hash_mode, chunk_bytes)
            results[path] = digest
            completed += 1
            if progress_callback is not None:
                progress_callback(completed, total)
        return results

    with ProcessPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(_hash_single_file, fp, hash_mode, chunk_bytes): fp
            for fp in file_paths
        }
        for future in futures:
            path, digest = future.result()
            results[path] = digest
            completed += 1
            if progress_callback is not None:
                progress_callback(completed, total)

    return results


def _load_face_model_with_coreml():
    """Attempt to load InsightFace with CoreML provider for Apple Silicon GPU.

    Returns (model, used_coreml: bool) or (None, False) if InsightFace unavailable.
    """
    try:
        from insightface.app import FaceAnalysis
    except ImportError:
        logger.warning("InsightFace not installed; batched face detection unavailable.")
        return None, False

    # Try CoreML first for Apple Silicon GPU acceleration
    try:
        app = FaceAnalysis(
            name="buffalo_l",
            providers=["CoreMLExecutionProvider", "CPUExecutionProvider"],
        )
        app.prepare(ctx_id=0, det_size=(640, 640))
        logger.info("InsightFace loaded with CoreMLExecutionProvider (Apple Silicon GPU).")
        return app, True
    except Exception as exc:
        logger.debug("CoreML provider unavailable (%s), falling back to CPU.", exc)

    # Fall back to CPU-only
    try:
        app = FaceAnalysis(name="buffalo_l", providers=["CPUExecutionProvider"])
        app.prepare(ctx_id=0, det_size=(640, 640))
        logger.info("InsightFace loaded with CPUExecutionProvider (sequential fallback).")
        return app, False
    except Exception as exc:
        logger.error("Failed to load InsightFace model: %s", exc)
        return None, False


def _load_image_bgr(file_path: str) -> np.ndarray | None:
    """Load an image as BGR numpy array using OpenCV, with Pillow fallback for HEIC."""
    import cv2

    img = cv2.imread(file_path)
    if img is not None:
        return img
    # Fallback for HEIC and other formats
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


def batched_face_detection(
    image_paths: list[str],
    batch_size: int = 8,
    progress_callback: Callable[[str, Optional[float]], None] | None = None,
) -> list[list[FaceDetection]]:
    """Run face detection in batches for GPU efficiency.

    Splits image_paths into batches of batch_size, loads images, and runs
    InsightFace detection on each. Tries CoreML provider for Apple Silicon
    GPU acceleration; falls back to sequential CPU processing if unavailable.

    Args:
        image_paths: List of file paths to images.
        batch_size: Number of images to process per batch (default 8).
        progress_callback: Optional callback compatible with FaceProgressCallback
            interface — receives (message: str, fraction: float | None).

    Returns:
        A list of lists, one inner list of FaceDetection per input image.
        Images that cannot be read return an empty list at their index.
    """
    if not image_paths:
        return []

    def _report(message: str, fraction: float | None = None) -> None:
        if progress_callback is not None:
            try:
                progress_callback(message, fraction)
            except Exception:
                pass

    total = len(image_paths)
    _report(f"Starting batched face detection on {total} image(s).", 0.0)

    # Load model (tries CoreML first, then CPU fallback)
    model, used_coreml = _load_face_model_with_coreml()
    if model is None:
        _report("Face detection skipped: InsightFace model unavailable.", 1.0)
        return [[] for _ in image_paths]

    provider_name = "CoreML" if used_coreml else "CPU"
    _report(f"Using {provider_name} provider for face detection.", 0.05)

    # Process in batches
    results: list[list[FaceDetection]] = []
    processed = 0

    for batch_start in range(0, total, batch_size):
        batch_end = min(batch_start + batch_size, total)
        batch_paths = image_paths[batch_start:batch_end]

        # Load images for this batch
        batch_images: list[tuple[int, np.ndarray | None]] = []
        for i, path in enumerate(batch_paths):
            img = _load_image_bgr(path)
            batch_images.append((batch_start + i, img))

        # Run detection on each image in the batch
        for global_idx, img in batch_images:
            if img is None:
                logger.warning("Could not read image: %s", image_paths[global_idx])
                results.append([])
                continue

            try:
                faces = model.get(img)
            except Exception as exc:
                logger.warning(
                    "Face detection failed for %s: %s",
                    image_paths[global_idx],
                    exc,
                )
                results.append([])
                continue

            detections: list[FaceDetection] = []
            for face in faces:
                bbox_raw = face.bbox
                bbox = (
                    int(bbox_raw[0]),
                    int(bbox_raw[1]),
                    int(bbox_raw[2]),
                    int(bbox_raw[3]),
                )
                embedding = np.array(face.embedding, dtype=np.float32)
                confidence = float(getattr(face, "det_score", 0.0))
                detections.append(
                    FaceDetection(bbox=bbox, embedding=embedding, confidence=confidence)
                )
            results.append(detections)

        # Report progress after each batch
        processed = batch_end
        fraction = processed / total
        _report(
            f"Batch complete: {processed}/{total} images processed.",
            fraction,
        )

    _report(f"Batched face detection finished: {total} image(s) processed.", 1.0)
    return results
