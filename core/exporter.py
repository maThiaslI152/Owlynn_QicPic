"""FCPXML export helpers for Resolve/Premiere photo sequence import."""

from __future__ import annotations

import argparse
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
        SELECT id, file_path, file_name, captured_at
        FROM assets
        WHERE session_id = ?
        ORDER BY captured_at ASC, file_path ASC
        """,
        (session_id,),
    ).fetchall()
    return [AssetInfo(*row) for row in rows]


def _prepare_staged_media_path(stage_dir: Path, source_path: Path) -> Path:
    """
    Create a sequence-safe media alias path for NLE imports.

    Messaging/camera names like IMG_0001.JPG can trigger sequence detection
    in NLEs. UUID filenames avoid accidental frame-sequence interpretation.
    """
    ext = source_path.suffix.lower() or ".jpg"
    staged_name = f"{uuid.uuid4().hex}{ext}"
    staged_path = stage_dir / staged_name
    try:
        staged_path.symlink_to(source_path)
    except Exception:
        # Fallback for filesystems that do not support symlinks.
        shutil.copy2(source_path, staged_path)
    return staged_path


def export_session_fcpxml(
    db_path: Path,
    session_id: int,
    output_dir: Path,
    still_duration_seconds: int = 2,
    fps: int = 25,
) -> Path:
    if still_duration_seconds <= 0:
        raise ValueError("still_duration_seconds must be > 0")
    if fps <= 0:
        raise ValueError("fps must be > 0")

    conn = sqlite3.connect(db_path)
    assets = _get_assets_for_session(conn, session_id)
    conn.close()
    if not assets:
        raise ValueError(f"No assets found for session {session_id}")

    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"session_{session_id}.fcpxml"
    stage_dir = output_dir / f"session_{session_id}_media"
    stage_dir.mkdir(parents=True, exist_ok=True)
    clip_frames = still_duration_seconds * fps
    clip_duration = f"{clip_frames}/{fps}s"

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
    for idx, asset in enumerate(assets, start=2):
        ref_id = f"r{idx}"
        asset_ref_ids.append(ref_id)
        source_path = Path(asset.file_path).resolve()
        staged_path = _prepare_staged_media_path(stage_dir, source_path)
        src_uri = staged_path.resolve().as_uri()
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
                "hasAudio": "0",
                "format": format_id,
            },
        )

    library = ET.SubElement(fcpxml, "library")
    event = ET.SubElement(library, "event", {"name": "Owlynn_QicPic Exports"})
    project = ET.SubElement(event, "project", {"name": f"Session_{session_id}"})

    total_duration_seconds = len(assets) * still_duration_seconds
    total_duration = f"{len(assets) * clip_frames}/{fps}s"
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

    for idx, asset in enumerate(assets):
        offset = f"{idx * clip_frames}/{fps}s"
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

    tree = ET.ElementTree(fcpxml)
    ET.indent(tree, space="  ")
    tree.write(output_path, encoding="utf-8", xml_declaration=True)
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
    args = parser.parse_args()

    exported = export_session_fcpxml(
        db_path=args.db,
        session_id=args.session_id,
        output_dir=args.output_dir,
        still_duration_seconds=args.still_seconds,
        fps=args.fps,
    )
    print(str(exported))


if __name__ == "__main__":
    main()
