"""Directory indexer for EXIF metadata and session assignment."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import logging
import math
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple
from zoneinfo import ZoneInfo

import exifread
import yaml
from timezonefinder import TimezoneFinder

from core.video_indexer import VIDEO_EXTENSIONS, extract_video_metadata

logger = logging.getLogger(__name__)


def register_heif_support() -> None:
    """Best-effort HEIF plugin registration without crashing startup."""
    try:
        import pillow_heif

        pillow_heif.register_heif_opener()
    except Exception:
        # HEIC parsing becomes unavailable, but indexing should continue.
        pass


@dataclass
class IndexedAsset:
    file_hash: str
    file_path: str
    file_name: str
    file_ext: str
    file_size: int
    captured_at_utc: str
    captured_at_local: str
    captured_at_source: str
    gps_lat: Optional[float]
    gps_lon: Optional[float]
    timezone_name: Optional[str]
    location_source: str
    parent_dir: str
    source_group: str
    ingested_at: str


def load_config(config_path: Path) -> Dict[str, Any]:
    with config_path.open("r", encoding="utf-8") as handle:
        config = yaml.safe_load(handle)
    # Ensure quality section has defaults for aesthetic model path
    quality = config.setdefault("quality", {})
    quality.setdefault("blur_threshold", 100.0)
    quality.setdefault("aesthetic_model_path", "models/nima_mobilenet.onnx")
    # Ensure quick_pick section has defaults for balance config
    quick_pick = config.setdefault("quick_pick", {})
    quick_pick.setdefault("max_per_cluster", 3)
    quick_pick.setdefault("target_total", None)
    quick_pick.setdefault("balance_strategy", "proportional")
    quick_pick.setdefault("min_time_gap_seconds", 60)
    quick_pick.setdefault("diversity_threshold", 0.3)
    quick_pick.setdefault("highlight_multiplier", 2.0)
    # Ensure indexing section has defaults for allowed_extensions including video
    indexing = config.setdefault("indexing", {})
    indexing.setdefault("allowed_extensions", [
        ".jpg", ".jpeg", ".png", ".heic", ".tif", ".tiff", ".mp4", ".mov"
    ])
    return config


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        PRAGMA journal_mode=WAL;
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
            captured_at_local TEXT,
            captured_at_source TEXT,
            gps_lat REAL,
            gps_lon REAL,
            timezone_name TEXT,
            location_source TEXT,
            parent_dir TEXT,
            source_group TEXT,
            session_id INTEGER,
            ingested_at TEXT NOT NULL,
            FOREIGN KEY(session_id) REFERENCES sessions(id)
        );

        CREATE INDEX IF NOT EXISTS idx_assets_captured_at ON assets(captured_at);
        CREATE INDEX IF NOT EXISTS idx_assets_session_id ON assets(session_id);
        CREATE INDEX IF NOT EXISTS idx_assets_file_path ON assets(file_path);

        CREATE TABLE IF NOT EXISTS asset_instances (
            id INTEGER PRIMARY KEY,
            asset_id INTEGER NOT NULL,
            file_path TEXT UNIQUE NOT NULL,
            parent_dir TEXT,
            first_seen_at TEXT NOT NULL,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );
        CREATE INDEX IF NOT EXISTS idx_asset_instances_asset_id ON asset_instances(asset_id);

        CREATE TABLE IF NOT EXISTS face_clusters (
            id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            label TEXT NOT NULL,
            display_name TEXT,
            asset_count INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_face_clusters_session_id ON face_clusters(session_id);

        CREATE TABLE IF NOT EXISTS faces (
            id INTEGER PRIMARY KEY,
            asset_id INTEGER NOT NULL,
            bbox TEXT NOT NULL,
            embedding_id TEXT,
            cluster_id INTEGER,
            detector_confidence REAL,
            FOREIGN KEY(asset_id) REFERENCES assets(id),
            FOREIGN KEY(cluster_id) REFERENCES face_clusters(id)
        );
        CREATE INDEX IF NOT EXISTS idx_faces_asset_id ON faces(asset_id);
        CREATE INDEX IF NOT EXISTS idx_faces_cluster_id ON faces(cluster_id);

        CREATE TABLE IF NOT EXISTS asset_quality (
            asset_id INTEGER PRIMARY KEY,
            blur_score REAL,
            aesthetic_score REAL,
            overall_score REAL,
            scored_at TEXT NOT NULL,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );
        CREATE INDEX IF NOT EXISTS idx_asset_quality_asset_id ON asset_quality(asset_id);

        CREATE TABLE IF NOT EXISTS quick_picks (
            asset_id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            suggested INTEGER NOT NULL DEFAULT 0,
            picked INTEGER NOT NULL DEFAULT 0,
            reason TEXT,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );
        CREATE INDEX IF NOT EXISTS idx_quick_picks_session_id ON quick_picks(session_id);

        CREATE TABLE IF NOT EXISTS asset_similarities (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            asset_id_a INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
            asset_id_b INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
            session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            hamming_distance INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(asset_id_a, asset_id_b)
        );

        CREATE TABLE IF NOT EXISTS identities (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            display_name TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS identity_links (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            identity_id INTEGER NOT NULL REFERENCES identities(id) ON DELETE CASCADE,
            cluster_id INTEGER NOT NULL REFERENCES face_clusters(id) ON DELETE CASCADE,
            confirmed_at TEXT NOT NULL,
            UNIQUE(cluster_id)
        );

        CREATE TABLE IF NOT EXISTS identity_dismissals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cluster_id_a INTEGER NOT NULL,
            cluster_id_b INTEGER NOT NULL,
            dismissed_at TEXT NOT NULL,
            UNIQUE(cluster_id_a, cluster_id_b)
        );

        CREATE TABLE IF NOT EXISTS pipeline_metrics (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            metric_name TEXT NOT NULL,
            metric_value REAL NOT NULL,
            recorded_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS export_media_manifest (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            asset_id INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
            file_hash TEXT NOT NULL,
            staged_path TEXT NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(session_id, file_hash)
        );
        """
    )
    _ensure_assets_columns(conn)
    _ensure_asset_quality_columns(conn)
    _ensure_face_clusters_columns(conn)
    conn.commit()


def _ensure_assets_columns(conn: sqlite3.Connection) -> None:
    """Best-effort lightweight migration for new columns."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(assets)").fetchall()}
    if "parent_dir" not in columns:
        conn.execute("ALTER TABLE assets ADD COLUMN parent_dir TEXT")
    if "source_group" not in columns:
        conn.execute("ALTER TABLE assets ADD COLUMN source_group TEXT")
    if "media_type" not in columns:
        conn.execute("ALTER TABLE assets ADD COLUMN media_type TEXT NOT NULL DEFAULT 'photo'")
    if "video_duration_seconds" not in columns:
        conn.execute("ALTER TABLE assets ADD COLUMN video_duration_seconds REAL")


def _ensure_asset_quality_columns(conn: sqlite3.Connection) -> None:
    """Best-effort migration for new columns on asset_quality table."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(asset_quality)").fetchall()}
    if "face_sharpness_score" not in columns:
        conn.execute("ALTER TABLE asset_quality ADD COLUMN face_sharpness_score REAL")
    if "perceptual_hash" not in columns:
        conn.execute("ALTER TABLE asset_quality ADD COLUMN perceptual_hash TEXT")


def _ensure_face_clusters_columns(conn: sqlite3.Connection) -> None:
    """Best-effort migration for new columns on face_clusters table."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(face_clusters)").fetchall()}
    if "is_vip" not in columns:
        conn.execute(
            "ALTER TABLE face_clusters ADD COLUMN is_vip INTEGER NOT NULL DEFAULT 0"
        )


def hash_file(path: Path, mode: str, chunk_bytes: int) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        if mode == "chunked_sha256":
            first = handle.read(chunk_bytes)
            hasher.update(first)
            try:
                handle.seek(max(path.stat().st_size - chunk_bytes, 0))
            except OSError:
                pass
            last = handle.read(chunk_bytes)
            hasher.update(last)
        else:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                hasher.update(chunk)
    return hasher.hexdigest()


def _ratio_to_float(value: Any) -> float:
    if hasattr(value, "num") and hasattr(value, "den"):
        return float(value.num) / float(value.den)
    return float(value)


def _gps_values_to_decimal(values: Any, ref: str) -> Optional[float]:
    try:
        d = _ratio_to_float(values.values[0])
        m = _ratio_to_float(values.values[1])
        s = _ratio_to_float(values.values[2])
        decimal = d + (m / 60.0) + (s / 3600.0)
        if ref in ("S", "W"):
            decimal = -decimal
        return decimal
    except Exception:
        return None


def read_exif(path: Path) -> Tuple[Optional[dt.datetime], str, Optional[float], Optional[float], str]:
    with path.open("rb") as handle:
        tags = exifread.process_file(handle, details=False)

    timestamp = (
        tags.get("EXIF DateTimeOriginal")
        or tags.get("EXIF DateTimeDigitized")
        or tags.get("Image DateTime")
    )
    dt_value: Optional[dt.datetime] = None
    source = "filesystem"
    if timestamp:
        raw = str(timestamp).strip()
        try:
            dt_value = dt.datetime.strptime(raw, "%Y:%m:%d %H:%M:%S")
            source = "exif"
        except ValueError:
            dt_value = None

    lat_tag = tags.get("GPS GPSLatitude")
    lat_ref = tags.get("GPS GPSLatitudeRef")
    lon_tag = tags.get("GPS GPSLongitude")
    lon_ref = tags.get("GPS GPSLongitudeRef")
    lat = _gps_values_to_decimal(lat_tag, str(lat_ref)) if lat_tag and lat_ref else None
    lon = _gps_values_to_decimal(lon_tag, str(lon_ref)) if lon_tag and lon_ref else None
    location_source = "exif" if lat is not None and lon is not None else "none"

    return dt_value, source, lat, lon, location_source


def resolve_timezone_name(
    gps_lat: Optional[float], gps_lon: Optional[float], tf: TimezoneFinder, default_tz: str
) -> str:
    if gps_lat is not None and gps_lon is not None:
        found = tf.timezone_at(lat=gps_lat, lng=gps_lon)
        if found:
            return found
    return default_tz


def normalize_timestamp(
    exif_dt: Optional[dt.datetime], path: Path, timezone_name: str
) -> Tuple[str, str, str]:
    if exif_dt is not None:
        local = exif_dt.replace(tzinfo=ZoneInfo(timezone_name))
        utc = local.astimezone(dt.timezone.utc)
        return utc.isoformat(), local.isoformat(), "exif"

    mtime = dt.datetime.fromtimestamp(path.stat().st_mtime, tz=dt.timezone.utc)
    return mtime.isoformat(), mtime.isoformat(), "filesystem"


def upsert_asset(conn: sqlite3.Connection, asset: IndexedAsset) -> None:
    conn.execute(
        """
        INSERT INTO assets(
            file_hash, file_path, file_name, file_ext, file_size,
            captured_at, captured_at_local, captured_at_source,
            gps_lat, gps_lon, timezone_name, location_source, parent_dir, source_group, ingested_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(file_hash) DO UPDATE SET
            -- Always update file_path to the current valid path so that
            -- moved/renamed files are tracked correctly (Requirement 19).
            file_path=excluded.file_path,
            file_name=excluded.file_name,
            file_ext=excluded.file_ext,
            file_size=excluded.file_size,
            captured_at=excluded.captured_at,
            captured_at_local=excluded.captured_at_local,
            captured_at_source=excluded.captured_at_source,
            gps_lat=excluded.gps_lat,
            gps_lon=excluded.gps_lon,
            timezone_name=excluded.timezone_name,
            location_source=excluded.location_source,
            parent_dir=excluded.parent_dir,
            source_group=excluded.source_group,
            ingested_at=excluded.ingested_at
        """,
        (
            asset.file_hash,
            asset.file_path,
            asset.file_name,
            asset.file_ext,
            asset.file_size,
            asset.captured_at_utc,
            asset.captured_at_local,
            asset.captured_at_source,
            asset.gps_lat,
            asset.gps_lon,
            asset.timezone_name,
            asset.location_source,
            asset.parent_dir,
            asset.source_group,
            asset.ingested_at,
        ),
    )


def record_asset_instance(
    conn: sqlite3.Connection, file_hash: str, file_path: str, parent_dir: str, first_seen_at: str
) -> None:
    asset_row = conn.execute("SELECT id FROM assets WHERE file_hash = ?", (file_hash,)).fetchone()
    if not asset_row:
        return
    conn.execute(
        """
        INSERT OR IGNORE INTO asset_instances(asset_id, file_path, parent_dir, first_seen_at)
        VALUES (?, ?, ?, ?)
        """,
        (asset_row[0], file_path, parent_dir, first_seen_at),
    )


def iter_media_files(root: Path, allowed_extensions: Iterable[str]) -> Iterable[Path]:
    suffixes = {ext.lower() for ext in allowed_extensions}
    for path in root.rglob("*"):
        if path.is_file() and path.suffix.lower() in suffixes:
            yield path


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    radius = 6371.0
    d_lat = math.radians(lat2 - lat1)
    d_lon = math.radians(lon2 - lon1)
    a = (
        math.sin(d_lat / 2) ** 2
        + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(d_lon / 2) ** 2
    )
    return 2 * radius * math.asin(math.sqrt(a))


def assign_sessions(conn: sqlite3.Connection, config: Dict[str, Any]) -> int:
    session_mode = str(config["indexing"].get("session_mode", "exif_first")).lower()
    session_gap_with_location = float(config["indexing"]["session_gap_hours_with_location"])
    session_gap_fallback = float(config["indexing"]["session_gap_hours_fallback"])
    location_jump_km = float(config["indexing"]["location_jump_km"])
    tz_transition_tolerance_hours = float(
        config["indexing"].get("tz_transition_tolerance_hours", 2)
    )
    order_clause = "captured_at ASC, file_path ASC"
    if session_mode == "folder_first":
        order_clause = "COALESCE(source_group, parent_dir) ASC, captured_at ASC, file_path ASC"

    rows = conn.execute(
        f"""
        SELECT id, captured_at, gps_lat, gps_lon, parent_dir,
               COALESCE(source_group, parent_dir) AS source_group,
               captured_at_source
        FROM assets
        WHERE captured_at IS NOT NULL
        ORDER BY {order_clause}
        """
    ).fetchall()
    if not rows:
        return 0

    conn.execute("UPDATE assets SET session_id = NULL")
    conn.execute("DELETE FROM sessions")

    # TimezoneFinder instance for detecting timezone transitions via GPS
    tf = TimezoneFinder()

    session_id = 1
    prev_time = dt.datetime.fromisoformat(rows[0][1])
    prev_lat, prev_lon = rows[0][2], rows[0][3]
    prev_parent_dir = rows[0][4] or ""
    prev_source_group = rows[0][5] or prev_parent_dir
    prev_ts_source = rows[0][6] or "filesystem"
    conn.execute("INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (?, ?, ?, 0)", (session_id, rows[0][1], rows[0][1]))
    conn.execute("UPDATE assets SET session_id=? WHERE id=?", (session_id, rows[0][0]))
    conn.execute("UPDATE sessions SET asset_count = asset_count + 1, ended_at=? WHERE id=?", (rows[0][1], session_id))

    for row in rows[1:]:
        asset_id, captured_at, lat, lon, parent_dir, source_group, ts_source = row
        current_time = dt.datetime.fromisoformat(captured_at)
        hours_gap = (current_time - prev_time).total_seconds() / 3600.0

        start_new_session = False
        current_group = source_group or (parent_dir or "")
        if session_mode == "folder_first" and current_group != prev_source_group:
            start_new_session = True

        # If timestamps are low confidence (filesystem-based), treat folder changes
        # as explicit day/session boundaries for trip folder structures.
        if (
            session_mode != "folder_first"
            and (prev_ts_source != "exif" or ts_source != "exif")
            and current_group != prev_source_group
        ):
            start_new_session = True

        if prev_lat is not None and prev_lon is not None and lat is not None and lon is not None:
            distance = haversine_km(prev_lat, prev_lon, lat, lon)

            # Detect timezone transition via GPS coordinates
            tz_tolerance = 0.0
            prev_tz = tf.timezone_at(lat=prev_lat, lng=prev_lon)
            curr_tz = tf.timezone_at(lat=lat, lng=lon)
            if prev_tz and curr_tz and prev_tz != curr_tz:
                tz_tolerance = tz_transition_tolerance_hours
                logger.debug(
                    "Timezone transition detected between consecutive assets: "
                    "%s → %s (asset_id=%d). Applying %.1fh tolerance to gap threshold.",
                    prev_tz,
                    curr_tz,
                    asset_id,
                    tz_tolerance,
                )

            effective_gap_threshold = session_gap_with_location + tz_tolerance
            if hours_gap > effective_gap_threshold or distance > location_jump_km:
                start_new_session = True
        elif hours_gap > session_gap_fallback:
            start_new_session = True

        if start_new_session:
            session_id += 1
            conn.execute(
                "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (?, ?, ?, 0)",
                (session_id, captured_at, captured_at),
            )

        conn.execute("UPDATE assets SET session_id=? WHERE id=?", (session_id, asset_id))
        conn.execute(
            "UPDATE sessions SET asset_count = asset_count + 1, ended_at=? WHERE id=?",
            (captured_at, session_id),
        )
        prev_time = current_time
        prev_lat, prev_lon = lat, lon
        prev_parent_dir = parent_dir or ""
        prev_source_group = current_group
        prev_ts_source = ts_source or "filesystem"

    # Update face_clusters.session_id to match the new session assignments.
    # Each cluster's session_id is set to the session that the majority of its
    # linked assets belong to (via faces → assets). display_name is preserved.
    conn.execute(
        """
        UPDATE face_clusters SET session_id = (
            SELECT a.session_id
            FROM faces f
            JOIN assets a ON a.id = f.asset_id
            WHERE f.cluster_id = face_clusters.id
            GROUP BY a.session_id
            ORDER BY COUNT(*) DESC
            LIMIT 1
        )
        WHERE EXISTS (
            SELECT 1 FROM faces f
            JOIN assets a ON a.id = f.asset_id
            WHERE f.cluster_id = face_clusters.id
        )
        """
    )

    conn.commit()
    return session_id


def cascade_delete_removed_assets(conn: sqlite3.Connection, source_dir: Path) -> int:
    """Delete assets no longer found on disk and cascade-delete associated rows.

    Queries all assets in the database, checks which ones no longer exist on disk,
    and removes them along with their associated rows in faces, asset_quality,
    quick_picks, asset_similarities, and asset_instances tables.

    Args:
        conn: Active SQLite connection.
        source_dir: The source directory being indexed (used for context logging).

    Returns:
        Count of removed assets.
    """
    rows = conn.execute("SELECT id, file_path FROM assets").fetchall()
    removed_count = 0

    for asset_id, file_path in rows:
        if file_path and not Path(file_path).exists():
            logger.info(
                "Asset removed (file no longer on disk): id=%d path=%s",
                asset_id,
                file_path,
            )
            # Cascade delete in order respecting foreign key constraints
            conn.execute("DELETE FROM faces WHERE asset_id = ?", (asset_id,))
            conn.execute("DELETE FROM asset_quality WHERE asset_id = ?", (asset_id,))
            conn.execute("DELETE FROM quick_picks WHERE asset_id = ?", (asset_id,))
            conn.execute(
                "DELETE FROM asset_similarities WHERE asset_id_a = ? OR asset_id_b = ?",
                (asset_id, asset_id),
            )
            conn.execute("DELETE FROM asset_instances WHERE asset_id = ?", (asset_id,))
            conn.execute("DELETE FROM assets WHERE id = ?", (asset_id,))
            removed_count += 1

    if removed_count > 0:
        conn.commit()
        logger.info(
            "Cascade-deleted %d removed assets from source_dir=%s",
            removed_count,
            source_dir,
        )

    return removed_count


def run_indexing(
    source_dir: Path,
    config_path: Path = Path("config.yaml"),
    session_mode_override: Optional[str] = None,
    reset_catalog: bool = False,
    use_parallel_hashing: bool = False,
    progress_callback: Optional[Any] = None,
) -> Dict[str, int]:
    register_heif_support()
    config = load_config(config_path)
    if session_mode_override:
        config.setdefault("indexing", {})
        config["indexing"]["session_mode"] = session_mode_override
    db_path = Path(config["database"]["path"])
    db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(db_path)
    init_db(conn)
    if reset_catalog:
        conn.execute("DELETE FROM faces")
        conn.execute("DELETE FROM face_clusters")
        conn.execute("DELETE FROM asset_quality")
        conn.execute("DELETE FROM quick_picks")
        conn.execute("DELETE FROM asset_instances")
        conn.execute("DELETE FROM assets")
        conn.execute("DELETE FROM sessions")
        conn.commit()

    tf = TimezoneFinder()
    allowed_extensions = config["indexing"]["allowed_extensions"]
    hash_mode = config["indexing"]["hash_mode"]
    hash_chunk_bytes = int(config["indexing"]["hash_chunk_bytes"])
    default_tz = config["timezone"]["default"]

    ingested_count = 0
    duplicate_instances = 0
    skipped_videos = 0
    now_iso = dt.datetime.now(dt.timezone.utc).isoformat()

    # Collect all file paths for iteration
    all_file_paths = list(iter_media_files(source_dir, allowed_extensions))

    # Pre-compute hashes in parallel if requested
    precomputed_hashes: Optional[Dict[Path, str]] = None
    if use_parallel_hashing and all_file_paths:
        from core.parallel import parallel_hash_files

        def _hash_progress(completed: int, total: int) -> None:
            if progress_callback is not None:
                try:
                    progress_callback(f"Hashing files: {completed}/{total}", completed / total if total else None)
                except Exception:
                    pass

        precomputed_hashes = parallel_hash_files(
            file_paths=all_file_paths,
            hash_mode=hash_mode,
            chunk_bytes=hash_chunk_bytes,
            progress_callback=_hash_progress if progress_callback else None,
        )

    for file_path in all_file_paths:
        try:
            relative_parts = file_path.resolve().relative_to(source_dir.resolve()).parts
            source_group = relative_parts[0] if len(relative_parts) > 1 else file_path.parent.name
        except Exception:
            source_group = file_path.parent.name

        is_video = file_path.suffix.lower() in VIDEO_EXTENSIONS

        # For video files, extract video metadata first; skip if extraction fails
        video_meta: Optional[dict] = None
        if is_video:
            video_meta = extract_video_metadata(file_path)
            if video_meta is None:
                logger.warning("Skipping unreadable video file: %s", file_path)
                skipped_videos += 1
                continue

        file_hash = (
            precomputed_hashes[file_path]
            if precomputed_hashes is not None and file_path in precomputed_hashes
            else hash_file(file_path, hash_mode, hash_chunk_bytes)
        )
        existing = conn.execute("SELECT id, file_path FROM assets WHERE file_hash = ?", (file_hash,)).fetchone()
        current_abs_path = str(file_path.resolve())
        if existing and existing[1] != current_abs_path:
            duplicate_instances += 1

        if is_video and video_meta is not None:
            # Use video creation_time as captured_at if available
            video_captured_at = video_meta.get("captured_at")
            if video_captured_at:
                try:
                    # Parse ISO-like timestamp from ffprobe (e.g. "2023-06-15T10:30:00.000000Z")
                    parsed_dt = dt.datetime.fromisoformat(
                        video_captured_at.replace("Z", "+00:00")
                    )
                    captured_at_utc = parsed_dt.astimezone(dt.timezone.utc).isoformat()
                    captured_at_local = parsed_dt.isoformat()
                    source = "video_metadata"
                except (ValueError, TypeError):
                    # Fallback to filesystem timestamp
                    mtime = dt.datetime.fromtimestamp(
                        file_path.stat().st_mtime, tz=dt.timezone.utc
                    )
                    captured_at_utc = mtime.isoformat()
                    captured_at_local = mtime.isoformat()
                    source = "filesystem"
            else:
                mtime = dt.datetime.fromtimestamp(
                    file_path.stat().st_mtime, tz=dt.timezone.utc
                )
                captured_at_utc = mtime.isoformat()
                captured_at_local = mtime.isoformat()
                source = "filesystem"
            # Videos don't have EXIF GPS data
            gps_lat, gps_lon, location_source = None, None, "none"
            tz_name = default_tz
        else:
            exif_dt, exif_source, gps_lat, gps_lon, location_source = read_exif(file_path)
            tz_name = resolve_timezone_name(gps_lat, gps_lon, tf, default_tz)
            captured_at_utc, captured_at_local, normalized_source = normalize_timestamp(exif_dt, file_path, tz_name)
            source = exif_source if normalized_source == "exif" else "filesystem"

        asset = IndexedAsset(
            file_hash=file_hash,
            file_path=current_abs_path,
            file_name=file_path.name,
            file_ext=file_path.suffix.lower(),
            file_size=file_path.stat().st_size,
            captured_at_utc=captured_at_utc,
            captured_at_local=captured_at_local,
            captured_at_source=source,
            gps_lat=gps_lat,
            gps_lon=gps_lon,
            timezone_name=tz_name,
            location_source=location_source,
            parent_dir=file_path.parent.name,
            source_group=source_group,
            ingested_at=now_iso,
        )
        upsert_asset(conn, asset)

        # Set media_type and video_duration_seconds for video assets
        if is_video and video_meta is not None:
            conn.execute(
                """
                UPDATE assets
                SET media_type = 'video', video_duration_seconds = ?
                WHERE file_hash = ?
                """,
                (video_meta["duration_seconds"], file_hash),
            )

        record_asset_instance(
            conn=conn,
            file_hash=file_hash,
            file_path=current_abs_path,
            parent_dir=file_path.parent.name,
            first_seen_at=now_iso,
        )
        ingested_count += 1

    conn.commit()

    # Cascade-delete assets that no longer exist on disk
    removed_count = cascade_delete_removed_assets(conn, source_dir)

    session_count = assign_sessions(conn, config)
    total_assets = conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0]
    conn.close()

    return {
        "ingested": ingested_count,
        "assets_total": total_assets,
        "sessions_total": session_count,
        "duplicate_instances": duplicate_instances,
        "skipped_videos": skipped_videos,
        "removed_assets": removed_count,
        "session_mode": config["indexing"].get("session_mode", "exif_first"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Index photos into SQLite catalog.")
    parser.add_argument("source_dir", type=Path, help="Directory with media files to scan.")
    parser.add_argument("--config", type=Path, default=Path("config.yaml"), help="Config file path.")
    parser.add_argument(
        "--session-mode",
        choices=["exif_first", "folder_first"],
        default=None,
        help="Override sessioning strategy for this run.",
    )
    parser.add_argument(
        "--reset-catalog",
        action="store_true",
        help="Clear existing catalog rows before indexing.",
    )
    args = parser.parse_args()

    result = run_indexing(
        args.source_dir,
        args.config,
        session_mode_override=args.session_mode,
        reset_catalog=args.reset_catalog,
    )
    print(result)


if __name__ == "__main__":
    main()
