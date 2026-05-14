"""FCPXML, JSON, and CSV export helpers for Resolve/Premiere photo sequence import."""

from __future__ import annotations

import argparse
import csv
import json
import shutil
import sqlite3
import uuid
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from typing import List


@dataclass
class SessionInfo:
    id: int
    started_at: str
    ended_at: str
    asset_count: int


@dataclass
class AssetInfo:
    id: int
    file_path: str
    file_name: str
    captured_at: str
    media_type: str = "photo"
    video_duration_seconds: float | None = None
    file_hash: str | None = None


def verify_asset_paths(db_path: Path, session_id: int, picked_only: bool = True) -> dict:
    """Pre-export path validation.

    Checks whether each asset's file_path exists on disk before export.
    Returns a dict with validation results so the UI can warn the user
    prominently about missing files and suggest re-indexing if needed.

    Args:
        db_path: Path to the SQLite catalog database.
        session_id: The session to validate.
        picked_only: If True, only check picked assets; otherwise check all.

    Returns:
        dict with keys:
            valid_count (int): Number of assets whose file_path exists.
            missing_count (int): Number of assets whose file_path is missing.
            missing_paths (list[str]): List of file paths that do not exist.
            suggest_reindex (bool): True when missing > 10% of total assets.
    """
    conn = sqlite3.connect(db_path)
    if picked_only:
        assets = _get_picked_assets_for_session(conn, session_id)
    else:
        assets = _get_assets_for_session(conn, session_id)
    conn.close()

    valid_count = 0
    missing_count = 0
    missing_paths: list[str] = []

    for asset in assets:
        if Path(asset.file_path).exists():
            valid_count += 1
        else:
            missing_count += 1
            missing_paths.append(asset.file_path)

    total = valid_count + missing_count
    suggest_reindex = total > 0 and (missing_count / total) > 0.10

    return {
        "valid_count": valid_count,
        "missing_count": missing_count,
        "missing_paths": missing_paths,
        "suggest_reindex": suggest_reindex,
    }


def list_sessions(db_path: Path) -> List[SessionInfo]:
    if not db_path.exists():
        return []
    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        "SELECT id, started_at, ended_at, asset_count FROM sessions ORDER BY id ASC"
    ).fetchall()
    conn.close()
    return [SessionInfo(*row) for row in rows]


def _get_assets_for_session(conn: sqlite3.Connection, session_id: int) -> List[AssetInfo]:
    rows = conn.execute(
        """
        SELECT id, file_path, file_name, captured_at, media_type, video_duration_seconds, file_hash
        FROM assets
        WHERE session_id = ?
        ORDER BY captured_at ASC, file_path ASC
        """,
        (session_id,),
    ).fetchall()
    return [
        AssetInfo(
            id=row[0],
            file_path=row[1],
            file_name=row[2],
            captured_at=row[3],
            media_type=row[4] or "photo",
            video_duration_seconds=row[5],
            file_hash=row[6],
        )
        for row in rows
    ]


def _get_picked_assets_for_session(conn: sqlite3.Connection, session_id: int) -> List[AssetInfo]:
    rows = conn.execute(
        """
        SELECT a.id, a.file_path, a.file_name, a.captured_at, a.media_type, a.video_duration_seconds, a.file_hash
        FROM assets a
        JOIN quick_picks qp ON qp.asset_id = a.id
        WHERE a.session_id = ? AND qp.picked = 1
        ORDER BY a.captured_at ASC, a.file_path ASC
        """,
        (session_id,),
    ).fetchall()
    return [
        AssetInfo(
            id=row[0],
            file_path=row[1],
            file_name=row[2],
            captured_at=row[3],
            media_type=row[4] or "photo",
            video_duration_seconds=row[5],
            file_hash=row[6],
        )
        for row in rows
    ]


def _prepare_staged_media_path(
    stage_dir: Path,
    source_path: Path,
    path_cache: dict[Path, Path] | None = None,
    db_path: Path | None = None,
    session_id: int | None = None,
    file_hash: str | None = None,
) -> Path:
    """
    Create a sequence-safe media alias path for NLE imports.

    Messaging/camera names like IMG_0001.JPG can trigger sequence detection
    in NLEs. UUID filenames avoid accidental frame-sequence interpretation.

    When a path_cache dict is provided, reuses the same staged path for the
    same source_path on subsequent exports (skipping the copy if the file
    already exists).

    When db_path, session_id, and file_hash are all provided, checks the
    export_media_manifest table for an existing staged file with the same
    content hash. If found and the file still exists on disk, returns that
    path without copying again (media reuse).
    """
    if path_cache is not None and source_path in path_cache:
        existing = path_cache[source_path]
        if existing.exists():
            return existing

    # Check export_media_manifest for existing staged file by content hash
    if db_path is not None and session_id is not None and file_hash is not None:
        try:
            conn = sqlite3.connect(db_path)
            row = conn.execute(
                "SELECT staged_path FROM export_media_manifest WHERE session_id = ? AND file_hash = ?",
                (session_id, file_hash),
            ).fetchone()
            conn.close()
            if row is not None:
                manifest_path = Path(row[0])
                if manifest_path.exists():
                    if path_cache is not None:
                        path_cache[source_path] = manifest_path
                    return manifest_path
        except (sqlite3.Error, OSError):
            # If manifest lookup fails, fall through to normal copy logic
            pass

    ext = source_path.suffix.lower() or ".jpg"
    staged_name = f"{uuid.uuid4().hex}{ext}"
    staged_path = stage_dir / staged_name
    # Copy media for maximum NLE compatibility (avoids symlink/offline issues).
    shutil.copy2(source_path, staged_path)
    if path_cache is not None:
        path_cache[source_path] = staged_path
    return staged_path


def export_session_fcpxml(
    db_path: Path,
    session_id: int,
    output_dir: Path,
    still_duration_seconds: int = 2,
    fps: int = 25,
    picked_only: bool = True,
    fallback_to_all_if_empty: bool = True,
    custom_order: list[int] | None = None,
) -> Path:
    if still_duration_seconds <= 0:
        raise ValueError("still_duration_seconds must be > 0")
    if fps <= 0:
        raise ValueError("fps must be > 0")

    conn = sqlite3.connect(db_path)
    assets = _get_picked_assets_for_session(conn, session_id) if picked_only else _get_assets_for_session(conn, session_id)
    if picked_only and not assets and fallback_to_all_if_empty:
        assets = _get_assets_for_session(conn, session_id)
    conn.close()

    # Apply custom ordering when provided
    if custom_order:
        asset_by_id = {asset.id: asset for asset in assets}
        ordered_assets = [asset_by_id[aid] for aid in custom_order if aid in asset_by_id]
        # Append any assets not in custom_order at the end (preserving original order)
        ordered_ids = set(custom_order)
        for asset in assets:
            if asset.id not in ordered_ids:
                ordered_assets.append(asset)
        assets = ordered_assets

    if not assets:
        raise ValueError(f"No assets found for session {session_id}")

    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"session_{session_id}.fcpxml"
    stage_dir = output_dir / f"session_{session_id}_media"
    stage_dir.mkdir(parents=True, exist_ok=True)
    still_clip_frames = still_duration_seconds * fps
    still_clip_duration = f"{still_clip_frames}/{fps}s"

    fcpxml = ET.Element("fcpxml", {"version": "1.10"})
    resources = ET.SubElement(fcpxml, "resources")

    format_id = "r1"
    ET.SubElement(
        resources,
        "format",
        {
            "id": format_id,
            "name": "FFVideoFormat4K",
            "frameDuration": f"1/{fps}s",
            "width": "3840",
            "height": "2160",
            "colorSpace": "1-1-1 (Rec. 709)",
        },
    )

    asset_ref_ids = []
    valid_assets: list[AssetInfo] = []
    skipped_missing = 0
    reused_count = 0
    copied_count = 0
    path_cache: dict[Path, Path] = {}
    for idx, asset in enumerate(assets, start=2):
        source_path = Path(asset.file_path).resolve()
        if not source_path.exists():
            skipped_missing += 1
            continue
        ref_id = f"r{idx}"
        asset_ref_ids.append(ref_id)

        # Check manifest to determine if this will be a reuse or a copy
        was_reused = False
        if asset.file_hash:
            try:
                check_conn = sqlite3.connect(db_path)
                row = check_conn.execute(
                    "SELECT staged_path FROM export_media_manifest WHERE session_id = ? AND file_hash = ?",
                    (session_id, asset.file_hash),
                ).fetchone()
                check_conn.close()
                if row is not None and Path(row[0]).exists():
                    was_reused = True
            except (sqlite3.Error, OSError):
                pass

        staged_path = _prepare_staged_media_path(
            stage_dir, source_path, path_cache,
            db_path=db_path, session_id=session_id, file_hash=asset.file_hash,
        )

        if was_reused:
            reused_count += 1
        else:
            copied_count += 1
            # Record newly staged file in manifest
            if asset.file_hash:
                try:
                    manifest_conn = sqlite3.connect(db_path)
                    manifest_conn.execute(
                        """INSERT OR IGNORE INTO export_media_manifest
                           (session_id, asset_id, file_hash, staged_path, created_at)
                           VALUES (?, ?, ?, ?, datetime('now'))""",
                        (session_id, asset.id, asset.file_hash, str(staged_path)),
                    )
                    manifest_conn.commit()
                    manifest_conn.close()
                except sqlite3.Error:
                    pass

        src_uri = staged_path.resolve().as_uri()
        valid_assets.append(asset)

        # Determine clip duration based on media type
        if asset.media_type == "video" and asset.video_duration_seconds:
            clip_frames = int(asset.video_duration_seconds * fps)
            clip_duration = f"{clip_frames}/{fps}s"
        else:
            clip_duration = still_clip_duration

        ET.SubElement(
            resources,
            "asset",
            {
                "id": ref_id,
                "name": asset.file_name,
                "src": src_uri,
                "start": "0s",
                "duration": clip_duration,
                "hasVideo": "1",
                "hasAudio": "1" if asset.media_type == "video" else "0",
                "format": format_id,
            },
        )

    library = ET.SubElement(fcpxml, "library")
    event = ET.SubElement(library, "event", {"name": "Owlynn_QicPic Exports"})
    project = ET.SubElement(event, "project", {"name": f"Session_{session_id}"})

    if not valid_assets:
        raise ValueError("No valid source media files found for export.")

    # Compute total duration as sum of all clip durations
    total_frames = 0
    for asset in valid_assets:
        if asset.media_type == "video" and asset.video_duration_seconds:
            total_frames += int(asset.video_duration_seconds * fps)
        else:
            total_frames += still_clip_frames

    total_duration = f"{total_frames}/{fps}s"
    sequence = ET.SubElement(
        project,
        "sequence",
        {
            "format": format_id,
            "tcStart": "0s",
            "tcFormat": "NDF",
            "duration": total_duration,
        },
    )
    spine = ET.SubElement(sequence, "spine")

    cumulative_frames = 0
    for idx, asset in enumerate(valid_assets):
        offset = f"{cumulative_frames}/{fps}s"

        # Determine clip duration based on media type
        if asset.media_type == "video" and asset.video_duration_seconds:
            clip_frames = int(asset.video_duration_seconds * fps)
            clip_duration = f"{clip_frames}/{fps}s"
        else:
            clip_frames = still_clip_frames
            clip_duration = still_clip_duration

        ET.SubElement(
            spine,
            "asset-clip",
            {
                "name": asset.file_name,
                "ref": asset_ref_ids[idx],
                "offset": offset,
                "start": "0s",
                "duration": clip_duration,
            },
        )
        cumulative_frames += clip_frames

    tree = ET.ElementTree(fcpxml)
    ET.indent(tree, space="  ")
    tree.write(output_path, encoding="utf-8", xml_declaration=True)
    report_path = output_dir / f"session_{session_id}.export.json"
    report_path.write_text(
        json.dumps(
            {
                "session_id": session_id,
                "picked_only": picked_only,
                "fallback_to_all_if_empty": fallback_to_all_if_empty,
                "exported_assets": len(valid_assets),
                "skipped_missing_assets": skipped_missing,
                "reused_files": reused_count,
                "copied_files": copied_count,
                "fps": fps,
                "still_duration_seconds": still_duration_seconds,
                "media_stage_dir": str(stage_dir),
                "fcpxml": str(output_path),
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return output_path


def _get_assets_by_ids(conn: sqlite3.Connection, asset_ids: list[int]) -> List[AssetInfo]:
    """Query assets by a list of IDs, preserving the order of asset_ids."""
    if not asset_ids:
        return []
    placeholders = ",".join("?" for _ in asset_ids)
    rows = conn.execute(
        f"""
        SELECT id, file_path, file_name, captured_at, media_type, video_duration_seconds
        FROM assets
        WHERE id IN ({placeholders})
        """,
        asset_ids,
    ).fetchall()
    # Build lookup and return in the order of asset_ids
    lookup = {
        row[0]: AssetInfo(
            id=row[0],
            file_path=row[1],
            file_name=row[2],
            captured_at=row[3],
            media_type=row[4] or "photo",
            video_duration_seconds=row[5],
        )
        for row in rows
    }
    return [lookup[aid] for aid in asset_ids if aid in lookup]


def export_compilation_fcpxml(
    db_path: Path,
    asset_ids: list[int],
    output_dir: Path,
    still_duration_seconds: int = 2,
    fps: int = 25,
) -> Path:
    """Export a cross-session compilation as a single FCPXML timeline.

    Takes a list of asset_ids (e.g. from year-in-review compilation) that may
    span multiple sessions, queries those assets from the database, and generates
    a single FCPXML timeline with those assets in the provided order.

    Returns the output file path.
    """
    if still_duration_seconds <= 0:
        raise ValueError("still_duration_seconds must be > 0")
    if fps <= 0:
        raise ValueError("fps must be > 0")
    if not asset_ids:
        raise ValueError("asset_ids list must not be empty")

    conn = sqlite3.connect(db_path)
    assets = _get_assets_by_ids(conn, asset_ids)
    conn.close()

    if not assets:
        raise ValueError("No assets found for the provided asset_ids")

    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "compilation.fcpxml"
    stage_dir = output_dir / "compilation_media"
    stage_dir.mkdir(parents=True, exist_ok=True)
    still_clip_frames = still_duration_seconds * fps
    still_clip_duration = f"{still_clip_frames}/{fps}s"

    fcpxml = ET.Element("fcpxml", {"version": "1.10"})
    resources = ET.SubElement(fcpxml, "resources")

    format_id = "r1"
    ET.SubElement(
        resources,
        "format",
        {
            "id": format_id,
            "name": "FFVideoFormat4K",
            "frameDuration": f"1/{fps}s",
            "width": "3840",
            "height": "2160",
            "colorSpace": "1-1-1 (Rec. 709)",
        },
    )

    asset_ref_ids = []
    valid_assets: list[AssetInfo] = []
    skipped_missing = 0
    path_cache: dict[Path, Path] = {}
    for idx, asset in enumerate(assets, start=2):
        source_path = Path(asset.file_path).resolve()
        if not source_path.exists():
            skipped_missing += 1
            continue
        ref_id = f"r{idx}"
        asset_ref_ids.append(ref_id)
        staged_path = _prepare_staged_media_path(stage_dir, source_path, path_cache)
        src_uri = staged_path.resolve().as_uri()
        valid_assets.append(asset)

        # Determine clip duration based on media type
        if asset.media_type == "video" and asset.video_duration_seconds:
            clip_frames = int(asset.video_duration_seconds * fps)
            clip_duration = f"{clip_frames}/{fps}s"
        else:
            clip_duration = still_clip_duration

        ET.SubElement(
            resources,
            "asset",
            {
                "id": ref_id,
                "name": asset.file_name,
                "src": src_uri,
                "start": "0s",
                "duration": clip_duration,
                "hasVideo": "1",
                "hasAudio": "1" if asset.media_type == "video" else "0",
                "format": format_id,
            },
        )

    if not valid_assets:
        raise ValueError("No valid source media files found for compilation export.")

    library = ET.SubElement(fcpxml, "library")
    event = ET.SubElement(library, "event", {"name": "Owlynn_QicPic Exports"})
    project = ET.SubElement(event, "project", {"name": "Compilation"})

    # Compute total duration as sum of all clip durations
    total_frames = 0
    for asset in valid_assets:
        if asset.media_type == "video" and asset.video_duration_seconds:
            total_frames += int(asset.video_duration_seconds * fps)
        else:
            total_frames += still_clip_frames

    total_duration = f"{total_frames}/{fps}s"
    sequence = ET.SubElement(
        project,
        "sequence",
        {
            "format": format_id,
            "tcStart": "0s",
            "tcFormat": "NDF",
            "duration": total_duration,
        },
    )
    spine = ET.SubElement(sequence, "spine")

    cumulative_frames = 0
    for idx, asset in enumerate(valid_assets):
        offset = f"{cumulative_frames}/{fps}s"

        # Determine clip duration based on media type
        if asset.media_type == "video" and asset.video_duration_seconds:
            clip_frames = int(asset.video_duration_seconds * fps)
            clip_duration = f"{clip_frames}/{fps}s"
        else:
            clip_frames = still_clip_frames
            clip_duration = still_clip_duration

        ET.SubElement(
            spine,
            "asset-clip",
            {
                "name": asset.file_name,
                "ref": asset_ref_ids[idx],
                "offset": offset,
                "start": "0s",
                "duration": clip_duration,
            },
        )
        cumulative_frames += clip_frames

    tree = ET.ElementTree(fcpxml)
    ET.indent(tree, space="  ")
    tree.write(output_path, encoding="utf-8", xml_declaration=True)

    report_path = output_dir / "compilation.export.json"
    report_path.write_text(
        json.dumps(
            {
                "compilation": True,
                "asset_ids": asset_ids,
                "exported_assets": len(valid_assets),
                "skipped_missing_assets": skipped_missing,
                "fps": fps,
                "still_duration_seconds": still_duration_seconds,
                "media_stage_dir": str(stage_dir),
                "fcpxml": str(output_path),
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return output_path


def _get_picked_assets_with_details(
    conn: sqlite3.Connection, session_id: int, picked_only: bool = True
) -> list[dict]:
    """Query assets with quality scores and cluster info for JSON/CSV export.

    Returns a list of dicts with keys: id, file_path, file_name, captured_at,
    quality_score, cluster_id.
    """
    if picked_only:
        rows = conn.execute(
            """
            SELECT a.id, a.file_path, a.file_name, a.captured_at,
                   COALESCE(aq.overall_score, 0.0) AS quality_score,
                   (SELECT f.cluster_id FROM faces f WHERE f.asset_id = a.id
                    ORDER BY f.detector_confidence DESC LIMIT 1) AS cluster_id
            FROM assets a
            JOIN quick_picks qp ON qp.asset_id = a.id
            LEFT JOIN asset_quality aq ON aq.asset_id = a.id
            WHERE a.session_id = ? AND qp.picked = 1
            ORDER BY a.captured_at ASC, a.file_path ASC
            """,
            (session_id,),
        ).fetchall()
    else:
        rows = conn.execute(
            """
            SELECT a.id, a.file_path, a.file_name, a.captured_at,
                   COALESCE(aq.overall_score, 0.0) AS quality_score,
                   (SELECT f.cluster_id FROM faces f WHERE f.asset_id = a.id
                    ORDER BY f.detector_confidence DESC LIMIT 1) AS cluster_id
            FROM assets a
            LEFT JOIN asset_quality aq ON aq.asset_id = a.id
            WHERE a.session_id = ?
            ORDER BY a.captured_at ASC, a.file_path ASC
            """,
            (session_id,),
        ).fetchall()

    return [
        {
            "id": row[0],
            "file_path": row[1],
            "file_name": row[2],
            "captured_at": row[3],
            "quality_score": row[4],
            "cluster_id": row[5],
        }
        for row in rows
    ]


def export_session_json(
    db_path: Path,
    session_id: int,
    output_dir: Path,
    picked_only: bool = True,
) -> Path:
    """Export picked assets (or all) as a JSON file with asset details.

    Returns the output file path.
    """
    conn = sqlite3.connect(db_path)
    assets = _get_picked_assets_with_details(conn, session_id, picked_only)
    conn.close()

    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"session_{session_id}.json"

    output_path.write_text(
        json.dumps(assets, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    return output_path


def export_session_csv(
    db_path: Path,
    session_id: int,
    output_dir: Path,
    picked_only: bool = True,
) -> Path:
    """Export picked assets (or all) as a CSV file with asset details.

    Returns the output file path.
    """
    conn = sqlite3.connect(db_path)
    assets = _get_picked_assets_with_details(conn, session_id, picked_only)
    conn.close()

    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"session_{session_id}.csv"

    fieldnames = ["id", "file_path", "file_name", "captured_at", "quality_score", "cluster_id"]
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(assets)

    return output_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Export a session as FCPXML.")
    parser.add_argument("--db", type=Path, required=True, help="Path to SQLite catalog.")
    parser.add_argument("--session-id", type=int, required=True, help="Session ID to export.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("exports"),
        help="Folder where FCPXML file will be written.",
    )
    parser.add_argument("--still-seconds", type=int, default=2, help="Duration per photo in seconds.")
    parser.add_argument("--fps", type=int, default=25, help="Timeline frame rate.")
    parser.add_argument("--picked-only", action="store_true", help="Export only picked quick-pick assets.")
    parser.add_argument(
        "--no-fallback",
        action="store_true",
        help="Do not fallback to all assets when picked-only has no rows.",
    )
    args = parser.parse_args()

    exported = export_session_fcpxml(
        db_path=args.db,
        session_id=args.session_id,
        output_dir=args.output_dir,
        still_duration_seconds=args.still_seconds,
        fps=args.fps,
        picked_only=args.picked_only,
        fallback_to_all_if_empty=not args.no_fallback,
    )
    print(str(exported))


if __name__ == "__main__":
    main()
