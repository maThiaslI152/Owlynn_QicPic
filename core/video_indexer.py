"""Video file indexing and keyframe extraction.

Supports MP4 and MOV files. Uses ffprobe (subprocess) for metadata extraction
with cv2.VideoCapture as fallback. Extracts keyframes at fixed intervals for
face detection and quality scoring.
"""

from __future__ import annotations

import json
import logging
import subprocess
import shutil
from pathlib import Path
from typing import Optional

import cv2
import numpy as np

logger = logging.getLogger(__name__)

VIDEO_EXTENSIONS = {'.mp4', '.mov'}


def extract_video_metadata(path: Path) -> dict | None:
    """Extract duration, resolution, and capture time from a video file.

    Tries ffprobe first (subprocess call to get duration, resolution,
    creation_time). Falls back to cv2.VideoCapture if ffprobe is not available.

    Returns:
        dict with keys:
            - duration_seconds (float)
            - width (int)
            - height (int)
            - captured_at (str or None) — ISO-like creation timestamp if available
        None if the file is corrupt or unreadable.
    """
    metadata = _extract_metadata_ffprobe(path)
    if metadata is not None:
        return metadata

    # Fallback to cv2
    return _extract_metadata_cv2(path)


def _extract_metadata_ffprobe(path: Path) -> dict | None:
    """Try extracting metadata using ffprobe subprocess."""
    ffprobe_bin = shutil.which("ffprobe")
    if ffprobe_bin is None:
        return None

    try:
        result = subprocess.run(
            [
                ffprobe_bin,
                "-v", "quiet",
                "-print_format", "json",
                "-show_format",
                "-show_streams",
                str(path),
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        if result.returncode != 0:
            logger.error(
                "ffprobe failed for %s: %s", path, result.stderr.strip()
            )
            return None

        data = json.loads(result.stdout)
    except (subprocess.TimeoutExpired, json.JSONDecodeError, OSError) as exc:
        logger.error("ffprobe error for %s: %s", path, exc)
        return None

    # Parse duration from format section
    fmt = data.get("format", {})
    duration_str = fmt.get("duration")
    if duration_str is None:
        logger.error("ffprobe returned no duration for %s", path)
        return None

    try:
        duration_seconds = float(duration_str)
    except (ValueError, TypeError):
        logger.error("Invalid duration value from ffprobe for %s: %s", path, duration_str)
        return None

    # Find video stream for resolution
    width: Optional[int] = None
    height: Optional[int] = None
    for stream in data.get("streams", []):
        if stream.get("codec_type") == "video":
            width = stream.get("width")
            height = stream.get("height")
            break

    if width is None or height is None:
        logger.error("ffprobe found no video stream with resolution for %s", path)
        return None

    # Parse creation_time from format tags
    captured_at: Optional[str] = None
    tags = fmt.get("tags", {})
    # Try common tag names (case-insensitive keys in ffprobe output)
    for key in ("creation_time", "Creation_Time", "date"):
        if key in tags:
            captured_at = tags[key]
            break

    return {
        "duration_seconds": duration_seconds,
        "width": int(width),
        "height": int(height),
        "captured_at": captured_at,
    }


def _extract_metadata_cv2(path: Path) -> dict | None:
    """Fallback metadata extraction using cv2.VideoCapture."""
    cap = cv2.VideoCapture(str(path))
    try:
        if not cap.isOpened():
            logger.error("cv2.VideoCapture could not open video: %s", path)
            return None

        width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
        height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
        fps = cap.get(cv2.CAP_PROP_FPS)
        frame_count = int(cap.get(cv2.CAP_PROP_FRAME_COUNT))

        if width == 0 or height == 0:
            logger.error("cv2 returned zero resolution for %s", path)
            return None

        # Compute duration from frame count and fps
        if fps > 0 and frame_count > 0:
            duration_seconds = frame_count / fps
        else:
            logger.error(
                "cv2 returned invalid fps=%s or frame_count=%s for %s",
                fps, frame_count, path,
            )
            return None

        return {
            "duration_seconds": duration_seconds,
            "width": width,
            "height": height,
            "captured_at": None,  # cv2 doesn't expose creation_time
        }
    finally:
        cap.release()


def extract_keyframes(
    path: Path,
    interval_seconds: float = 2.0,
    max_frames: int = 50,
) -> list[np.ndarray]:
    """Extract keyframes from a video at fixed intervals.

    Opens the video with cv2.VideoCapture and extracts frames every
    `interval_seconds`. Caps the total number of extracted frames at
    `max_frames`.

    Args:
        path: Path to the video file.
        interval_seconds: Time between extracted frames (default 2.0s).
        max_frames: Maximum number of frames to extract (default 50).

    Returns:
        List of BGR numpy arrays (one per keyframe).
        Empty list if the file is corrupt or unreadable.
    """
    cap = cv2.VideoCapture(str(path))
    frames: list[np.ndarray] = []

    try:
        if not cap.isOpened():
            logger.error("Cannot open video for keyframe extraction: %s", path)
            return frames

        fps = cap.get(cv2.CAP_PROP_FPS)
        total_frames = int(cap.get(cv2.CAP_PROP_FRAME_COUNT))

        if fps <= 0 or total_frames <= 0:
            logger.error(
                "Invalid video properties (fps=%s, frames=%s) for %s",
                fps, total_frames, path,
            )
            return frames

        # Calculate frame interval
        frame_interval = int(fps * interval_seconds)
        if frame_interval < 1:
            frame_interval = 1

        frame_index = 0
        while frame_index < total_frames and len(frames) < max_frames:
            cap.set(cv2.CAP_PROP_POS_FRAMES, frame_index)
            ret, frame = cap.read()
            if not ret:
                # Reached unreadable portion; stop extraction
                break
            frames.append(frame)
            frame_index += frame_interval

    except Exception as exc:
        logger.error("Error extracting keyframes from %s: %s", path, exc)
        return []
    finally:
        cap.release()

    return frames
