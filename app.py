from __future__ import annotations

import ast
import datetime as dt
import logging
import statistics
import subprocess
import sys
import sqlite3
from pathlib import Path
from typing import Any

import streamlit as st
import pandas as pd
import yaml
from PIL import Image

from streamlit_sortables import sort_items

from core.balance import BalanceStrategy, generate_balanced_suggestions
from core.exporter import export_compilation_fcpxml, export_session_fcpxml, list_sessions
from core.face_id import run_face_pipeline
from core.gallery import PAGE_SIZE, query_gallery_page
from core.identity import confirm_merge, dismiss_merge, find_identity_matches, generate_year_in_review, get_identity_registry
from core.metrics import compute_quality_false_positive_rate, get_session_metrics
from core.pipeline import PipelineProgress, run_full_pipeline
from core.quality import run_quality_pipeline
from core.quick_pick import generate_quick_pick_suggestions, set_pick_state
from core.vector_store import delete_session_embeddings

logger = logging.getLogger(__name__)

def load_config() -> dict:
    with Path("config.yaml").open("r", encoding="utf-8") as handle:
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
    return config


def read_catalog_counts(db_path: Path) -> dict:
    if not db_path.exists():
        return {"assets": 0, "sessions": 0}
    conn = sqlite3.connect(db_path)
    assets = conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0]
    sessions = conn.execute("SELECT COUNT(*) FROM sessions").fetchone()[0]
    conn.close()
    return {"assets": assets, "sessions": sessions}


def ensure_ui_schema(db_path: Path) -> None:
    """Create lightweight tables used by UI analytics if they are missing."""
    if not db_path.exists():
        return
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS asset_instances (
            id INTEGER PRIMARY KEY,
            asset_id INTEGER NOT NULL,
            file_path TEXT UNIQUE NOT NULL,
            parent_dir TEXT,
            first_seen_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_asset_instances_asset_id ON asset_instances(asset_id)"
    )
    conn.commit()
    conn.close()


def get_session_detail(db_path: Path, session_id: int) -> dict[str, Any]:
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        """
        SELECT id, started_at, ended_at, asset_count
        FROM sessions
        WHERE id = ?
        """,
        (session_id,),
    ).fetchone()
    if not row:
        conn.close()
        return {}

    metrics = conn.execute(
        """
        SELECT
            COUNT(*) AS total_assets,
            SUM(CASE WHEN gps_lat IS NOT NULL AND gps_lon IS NOT NULL THEN 1 ELSE 0 END) AS geotagged_assets,
            SUM(CASE WHEN captured_at_source = 'exif' THEN 1 ELSE 0 END) AS exif_timestamp_assets,
            COUNT(DISTINCT substr(captured_at, 1, 10)) AS unique_days,
            SUM(CASE WHEN captured_at_source != 'exif' THEN 1 ELSE 0 END) AS fallback_timestamp_assets
        FROM assets
        WHERE session_id = ?
        """,
        (session_id,),
    ).fetchone()
    ext_rows = conn.execute(
        """
        SELECT COALESCE(file_ext, '') AS ext, COUNT(*) AS c
        FROM assets
        WHERE session_id = ?
        GROUP BY file_ext
        ORDER BY c DESC, ext ASC
        """,
        (session_id,),
    ).fetchall()
    dup_row = conn.execute(
        """
        SELECT COUNT(*) 
        FROM asset_instances ai
        JOIN assets a ON a.id = ai.asset_id
        WHERE a.session_id = ?
        """,
        (session_id,),
    ).fetchone()
    conn.close()

    ext_breakdown = {((ext or "").lower() or "(none)"): count for ext, count in ext_rows}
    return {
        "id": row[0],
        "started_at": row[1],
        "ended_at": row[2],
        "asset_count": row[3],
        "geotagged_assets": metrics[1] or 0,
        "exif_timestamp_assets": metrics[2] or 0,
        "unique_days": metrics[3] or 0,
        "fallback_timestamp_assets": metrics[4] or 0,
        "instance_count": int((dup_row[0] if dup_row else 0) or 0),
        "file_extensions": ext_breakdown,
        "face_count_note": "Face data not available yet (face pipeline not implemented).",
    }


def count_session_face_rows(db_path: Path, session_id: int) -> int:
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        """
        SELECT COUNT(*) FROM faces f
        JOIN assets a ON a.id = f.asset_id
        WHERE a.session_id = ?
        """,
        (session_id,),
    ).fetchone()
    conn.close()
    return int(row[0] if row else 0)


def list_face_clusters(db_path: Path, session_id: int) -> list[dict[str, Any]]:
    conn = sqlite3.connect(db_path)
    # Check if is_vip column exists (added in task 3.4, may not exist yet)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(face_clusters)").fetchall()}
    has_is_vip = "is_vip" in columns
    if has_is_vip:
        rows = conn.execute(
            """
            SELECT id, label, COALESCE(display_name, ''), asset_count, COALESCE(is_vip, 0)
            FROM face_clusters
            WHERE session_id = ?
            ORDER BY id ASC
            """,
            (session_id,),
        ).fetchall()
        result = [
            {"cluster_id": r[0], "label": r[1], "display_name": r[2], "asset_count": r[3], "is_vip": bool(r[4])}
            for r in rows
        ]
    else:
        rows = conn.execute(
            """
            SELECT id, label, COALESCE(display_name, ''), asset_count
            FROM face_clusters
            WHERE session_id = ?
            ORDER BY id ASC
            """,
            (session_id,),
        ).fetchall()
        result = [
            {"cluster_id": r[0], "label": r[1], "display_name": r[2], "asset_count": r[3], "is_vip": False}
            for r in rows
        ]
    conn.close()
    return result


def rename_cluster(db_path: Path, cluster_id: int, display_name: str) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute(
        "UPDATE face_clusters SET display_name = ? WHERE id = ?",
        (display_name.strip() or None, cluster_id),
    )
    conn.commit()
    conn.close()


def set_cluster_vip(db_path: Path, cluster_id: int, is_vip: bool) -> None:
    """Update the VIP designation for a face cluster."""
    conn = sqlite3.connect(db_path)
    # Ensure is_vip column exists (migration from task 3.4)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(face_clusters)").fetchall()}
    if "is_vip" not in columns:
        conn.execute("ALTER TABLE face_clusters ADD COLUMN is_vip INTEGER NOT NULL DEFAULT 0")
    conn.execute(
        "UPDATE face_clusters SET is_vip = ? WHERE id = ?",
        (1 if is_vip else 0, cluster_id),
    )
    conn.commit()
    conn.close()


def get_session_assets_review(db_path: Path, session_id: int) -> list[dict[str, Any]]:
    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        """
        SELECT
            a.id,
            a.file_name,
            a.file_path,
            COALESCE(aq.overall_score, 0.0) AS quality_score,
            COALESCE(qp.suggested, 0) AS suggested,
            COALESCE(qp.picked, 0) AS picked,
            COALESCE(
                (
                    SELECT COALESCE(fc.display_name, fc.label, '')
                    FROM faces f
                    JOIN face_clusters fc ON fc.id = f.cluster_id AND fc.session_id = ?
                    WHERE f.asset_id = a.id
                    ORDER BY f.detector_confidence DESC, f.id ASC
                    LIMIT 1
                ),
                ''
            ) AS cluster_name
        FROM assets a
        LEFT JOIN asset_quality aq ON aq.asset_id = a.id
        LEFT JOIN quick_picks qp ON qp.asset_id = a.id
        WHERE a.session_id = ?
        ORDER BY quality_score DESC, a.file_name ASC
        """,
        (session_id, session_id),
    ).fetchall()
    conn.close()
    return [
        {
            "asset_id": r[0],
            "file_name": r[1],
            "file_path": r[2],
            "quality_score": round(float(r[3] or 0.0), 4),
            "suggested": bool(r[4]),
            "picked": bool(r[5]),
            "cluster": r[6] or "(unclustered)",
        }
        for r in rows
    ]


def _register_heif_opener() -> None:
    try:
        import pillow_heif

        pillow_heif.register_heif_opener()
    except Exception:
        pass


def _session_review_thumbnail(path_str: str, max_side: int = 420) -> None:
    p = Path(path_str)
    if not p.exists():
        st.caption("File missing on disk")
        return
    _register_heif_opener()
    try:
        with Image.open(p) as im:
            im.thumbnail((max_side, max_side), Image.Resampling.LANCZOS)
            st.image(im, use_container_width=True)
    except Exception:
        st.caption("Could not load image preview")


def bulk_set_picks(db_path: Path, session_id: int, mode: str) -> int:
    conn = sqlite3.connect(db_path)
    updated = 0
    if mode == "pick_suggested":
        rows = conn.execute(
            "SELECT asset_id FROM quick_picks WHERE session_id = ? AND suggested = 1",
            (session_id,),
        ).fetchall()
        conn.close()
        for (asset_id,) in rows:
            set_pick_state(db_path, int(asset_id), True)
            updated += 1
        return updated
    if mode == "clear_all":
        updated = conn.execute(
            "UPDATE quick_picks SET picked = 0 WHERE session_id = ?", (session_id,)
        ).rowcount
        conn.commit()
        conn.close()
        return updated
    if mode == "invert":
        rows = conn.execute(
            "SELECT asset_id, COALESCE(picked,0) FROM quick_picks WHERE session_id = ?",
            (session_id,),
        ).fetchall()
        conn.close()
        for asset_id, picked in rows:
            set_pick_state(db_path, int(asset_id), not bool(picked))
            updated += 1
        return updated
    conn.close()
    return 0


def count_picked_assets(db_path: Path, session_id: int) -> int:
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        "SELECT COUNT(*) FROM quick_picks WHERE session_id = ? AND picked = 1",
        (session_id,),
    ).fetchone()
    conn.close()
    return int(row[0] if row else 0)


def get_cluster_representative_embedding(
    vector_store_dir: Path, cluster_id: int, session_id: int
) -> "np.ndarray | None":
    """Get the representative (mean) embedding for a face cluster from ChromaDB."""
    try:
        import chromadb
        import numpy as np
    except ImportError:
        return None

    if not vector_store_dir.exists():
        return None

    try:
        client = chromadb.PersistentClient(path=str(vector_store_dir))
        collection = client.get_or_create_collection(
            name="face_embeddings",
            metadata={"hnsw:space": "cosine"},
        )
        # Get all embeddings for this cluster in this session
        results = collection.get(
            where={"$and": [{"cluster_id": cluster_id}, {"session_id": session_id}]},
            include=["embeddings"],
        )
        if not results or not results.get("embeddings") or not results["embeddings"]:
            return None
        # Compute mean embedding as representative
        embeddings = np.array(results["embeddings"])
        return embeddings.mean(axis=0)
    except Exception:
        return None


def render_identity_merge_suggestions(
    db_path: Path, session_id: int, vector_store_dir: Path
) -> None:
    """Render identity merge suggestion UI showing thumbnails and similarity scores."""
    clusters = list_face_clusters(db_path, session_id)
    if not clusters:
        st.info("No face clusters found. Run the Face Pipeline first.")
        return

    all_suggestions: list[tuple[dict, "Any"]] = []

    for cluster in clusters:
        cluster_id = cluster["cluster_id"]
        embedding = get_cluster_representative_embedding(
            vector_store_dir, cluster_id, session_id
        )
        if embedding is None:
            continue

        matches = find_identity_matches(
            store_dir=vector_store_dir,
            cluster_embedding=embedding,
            session_id=session_id,
            threshold=0.40,
            max_results=5,
            db_path=db_path,
        )
        for match in matches:
            all_suggestions.append((cluster, match))

    if not all_suggestions:
        st.info("No cross-session identity matches found.")
        return

    st.caption(f"Found {len(all_suggestions)} potential match(es) across sessions.")

    for idx, (cluster, suggestion) in enumerate(all_suggestions):
        cluster_name = cluster["display_name"] or cluster["label"]
        similarity_score = (1.0 - suggestion.cosine_distance) * 100

        st.markdown(f"**Match {idx + 1}:** {cluster_name} → Cluster {suggestion.target_cluster_id}")

        col_src, col_arrow, col_tgt, col_actions = st.columns([3, 1, 3, 2])

        with col_src:
            st.caption(f"Source: {cluster_name}")
            src_path = suggestion.source_thumbnail_path
            if src_path and Path(src_path).exists():
                _register_heif_opener()
                try:
                    with Image.open(Path(src_path)) as im:
                        im.thumbnail((150, 150), Image.Resampling.LANCZOS)
                        st.image(im, use_container_width=True)
                except Exception:
                    st.caption("⚠️ Preview unavailable")
            else:
                st.caption("📷 No thumbnail available")

        with col_arrow:
            st.markdown("")
            st.markdown("")
            st.markdown("**→**")

        with col_tgt:
            st.caption(f"Target: Cluster {suggestion.target_cluster_id}")
            tgt_path = suggestion.target_thumbnail_path
            if tgt_path and Path(tgt_path).exists():
                _register_heif_opener()
                try:
                    with Image.open(Path(tgt_path)) as im:
                        im.thumbnail((150, 150), Image.Resampling.LANCZOS)
                        st.image(im, use_container_width=True)
                except Exception:
                    st.caption("⚠️ Preview unavailable")
            else:
                st.caption("📷 No thumbnail available")

        with col_actions:
            st.caption(f"Similarity: **{similarity_score:.1f}%**")
            if st.button(
                "✅ Confirm Merge",
                key=f"merge_confirm_{idx}_{cluster['cluster_id']}_{suggestion.target_cluster_id}",
            ):
                try:
                    confirm_merge(
                        db_path=db_path,
                        store_dir=vector_store_dir,
                        source_cluster_id=cluster["cluster_id"],
                        target_identity_id=suggestion.target_identity_id,
                    )
                    st.success("Merge confirmed!")
                    st.rerun()
                except Exception as exc:
                    st.error(f"Merge failed: {exc}")

            if st.button(
                "❌ Dismiss",
                key=f"merge_dismiss_{idx}_{cluster['cluster_id']}_{suggestion.target_cluster_id}",
            ):
                try:
                    dismiss_merge(
                        db_path=db_path,
                        cluster_id_a=cluster["cluster_id"],
                        cluster_id_b=suggestion.target_cluster_id,
                    )
                    st.success("Suggestion dismissed.")
                    st.rerun()
                except Exception as exc:
                    st.error(f"Dismiss failed: {exc}")

        st.divider()


def delete_session_from_catalog(db_path: Path, session_id: int,
                                vector_store_dir: Path = Path("database/vector_store")) -> int:
    """
    Delete one session and its cataloged assets from SQLite, with ChromaDB cleanup.

    Original media files on disk are never touched.
    ChromaDB embeddings are removed first; if that fails, a warning is logged
    but the SQLite deletion still proceeds.
    Returns number of deleted asset rows.
    """
    # Step 1: Attempt ChromaDB cleanup before SQLite deletion
    try:
        delete_session_embeddings(vector_store_dir, session_id)
    except Exception as exc:
        logger.warning(
            "ChromaDB cleanup failed for session %d (orphaned embeddings may remain): %s",
            session_id,
            exc,
        )

    # Step 2: Delete SQLite rows as before
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("BEGIN")
        conn.execute(
            "DELETE FROM faces WHERE asset_id IN (SELECT id FROM assets WHERE session_id = ?)",
            (session_id,),
        )
        conn.execute("DELETE FROM face_clusters WHERE session_id = ?", (session_id,))
        conn.execute(
            "DELETE FROM quick_picks WHERE session_id = ?",
            (session_id,),
        )
        conn.execute(
            "DELETE FROM asset_quality WHERE asset_id IN (SELECT id FROM assets WHERE session_id = ?)",
            (session_id,),
        )
        deleted_assets = conn.execute(
            "DELETE FROM assets WHERE session_id = ?",
            (session_id,),
        ).rowcount
        conn.execute("DELETE FROM sessions WHERE id = ?", (session_id,))
        conn.commit()
        return int(deleted_assets or 0)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def run_indexer_subprocess(
    source_dir: Path, config_path: Path, session_mode: str, reset_catalog: bool
) -> tuple[bool, dict, str]:
    """
    Run indexing out-of-process so native extension crashes
    do not terminate the Streamlit UI process.
    """
    cmd = [
        sys.executable,
        "core/indexer.py",
        str(source_dir),
        "--config",
        str(config_path),
        "--session-mode",
        session_mode,
    ]
    if reset_catalog:
        cmd.append("--reset-catalog")
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    stdout = (proc.stdout or "").strip()
    stderr = (proc.stderr or "").strip()

    if proc.returncode == 0:
        try:
            parsed = ast.literal_eval(stdout.splitlines()[-1]) if stdout else {}
            if isinstance(parsed, dict):
                return True, parsed, stderr
        except Exception:
            pass
        return True, {"raw_output": stdout}, stderr

    result = {"error": f"indexer exited with code {proc.returncode}"}
    if stdout:
        result["stdout"] = stdout
    if stderr:
        result["stderr"] = stderr
    return False, result, ""


def get_picked_assets_for_preview(db_path: Path, session_id: int) -> list[dict[str, Any]]:
    """Query picked photos for a session ordered by captured_at for export preview."""
    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        """
        SELECT a.id, a.file_name, a.file_path, a.captured_at
        FROM assets a
        JOIN quick_picks qp ON qp.asset_id = a.id
        WHERE a.session_id = ? AND qp.picked = 1
        ORDER BY a.captured_at ASC, a.file_path ASC
        """,
        (session_id,),
    ).fetchall()
    conn.close()
    return [
        {
            "asset_id": r[0],
            "file_name": r[1],
            "file_path": r[2],
            "captured_at": r[3],
        }
        for r in rows
    ]


def get_per_person_pick_counts(db_path: Path, session_id: int) -> list[dict[str, Any]]:
    """Query per-person count summary for picked assets in a session.

    Returns a list of dicts with 'name' and 'count' keys, ordered by count descending.
    Assets with no face cluster are grouped as "No face detected".
    """
    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        """
        SELECT fc.display_name, fc.label, COUNT(DISTINCT a.id) as pick_count
        FROM assets a
        JOIN quick_picks qp ON qp.asset_id = a.id
        LEFT JOIN faces f ON f.asset_id = a.id
        LEFT JOIN face_clusters fc ON fc.id = f.cluster_id
        WHERE a.session_id = ? AND qp.picked = 1
        GROUP BY COALESCE(fc.id, -1)
        ORDER BY pick_count DESC
        """,
        (session_id,),
    ).fetchall()
    conn.close()

    results = []
    for display_name, label, count in rows:
        if display_name:
            name = display_name
        elif label:
            name = label
        else:
            name = "No face detected"
        results.append({"name": name, "count": count})
    return results


def render_export_preview(db_path: Path, session_id: int) -> None:
    """Timeline preview showing picked photos with drag-to-reorder support.

    Displays each picked photo in a sortable list using streamlit-sortables.
    Shows total timeline duration at the top and per-person count summary.
    Stores custom order in session_state and provides a Confirm & Export button
    that passes the final ordered list to the exporter.
    """
    # Get still duration from session state or default
    still_duration = st.session_state.get("export_still_duration", 2)

    picked_assets = get_picked_assets_for_preview(db_path, session_id)

    if not picked_assets:
        st.info("No picked photos for this session. Pick some photos above to see the export preview.")
        return

    total_duration = len(picked_assets) * still_duration
    total_minutes = total_duration // 60
    total_remaining_seconds = total_duration % 60

    st.caption(
        f"**Timeline:** {len(picked_assets)} photos · "
        f"{still_duration}s each · "
        f"Total duration: {total_minutes}m {total_remaining_seconds:02d}s"
        if total_minutes > 0
        else f"**Timeline:** {len(picked_assets)} photos · "
        f"{still_duration}s each · "
        f"Total duration: {total_duration}s"
    )

    # Per-person count summary
    person_counts = get_per_person_pick_counts(db_path, session_id)
    if person_counts:
        summary_parts = [f"**{p['name']}:** {p['count']}" for p in person_counts]
        st.markdown("👤 " + " · ".join(summary_parts))

    # Build sortable labels and mapping to asset_ids
    # Label format: "1. filename.jpg (HH:MM:SS)" for readability
    label_to_asset_id: dict[str, int] = {}
    sortable_labels: list[str] = []
    for idx, asset in enumerate(picked_assets):
        captured_time = ""
        if asset["captured_at"]:
            # Extract time portion if datetime string
            try:
                time_part = asset["captured_at"].split(" ")[-1] if " " in asset["captured_at"] else asset["captured_at"].split("T")[-1]
                captured_time = time_part[:8]  # HH:MM:SS
            except (IndexError, AttributeError):
                captured_time = ""
        time_display = f" ({captured_time})" if captured_time else ""
        label = f"{idx + 1}. {asset['file_name']}{time_display}"
        sortable_labels.append(label)
        label_to_asset_id[label] = asset["asset_id"]

    # Use streamlit-sortables for drag-to-reorder
    st.caption("↕️ Drag items to reorder the export timeline:")
    sorted_labels = sort_items(sortable_labels, key="export_preview_sort")

    # Map sorted labels back to asset_ids in the new order
    ordered_ids = [label_to_asset_id[label] for label in sorted_labels]

    # Persist custom order in session_state
    st.session_state["export_preview_order"] = ordered_ids

    # Display the reordered timeline with duration markers
    for idx, label in enumerate(sorted_labels):
        asset_id = label_to_asset_id[label]
        asset = next(a for a in picked_assets if a["asset_id"] == asset_id)

        timeline_offset = idx * still_duration
        offset_min = timeline_offset // 60
        offset_sec = timeline_offset % 60
        if offset_min > 0:
            time_marker = f"{offset_min}:{offset_sec:02d}"
        else:
            time_marker = f"{offset_sec}s"

        col_marker, col_thumb, col_info = st.columns([1, 2, 5])

        with col_marker:
            st.markdown(f"**{time_marker}**")
            st.caption(f"{still_duration}s")

        with col_thumb:
            p = Path(asset["file_path"])
            if p.exists():
                _register_heif_opener()
                try:
                    with Image.open(p) as im:
                        im.thumbnail((120, 120), Image.Resampling.LANCZOS)
                        st.image(im, use_container_width=True)
                except Exception:
                    st.caption("⚠️ Preview unavailable")
            else:
                st.caption("⚠️ File missing")

        with col_info:
            st.markdown(f"**{asset['file_name']}**")
            captured_display = asset["captured_at"] or "Unknown time"
            st.caption(f"📷 {captured_display}")

    # Confirm & Export button
    st.divider()
    if st.button("✅ Confirm & Export", key="confirm_export_preview"):
        custom_order = st.session_state.get("export_preview_order", [])
        if not custom_order:
            st.error("No photos in the export order.")
            return
        try:
            output_dir = Path(st.session_state.get("export_output_dir", "exports"))
            still_dur = st.session_state.get("export_still_duration", 2)
            export_fps = st.session_state.get("export_fps", 25)
            exported_path = export_session_fcpxml(
                db_path=db_path,
                session_id=session_id,
                output_dir=output_dir,
                still_duration_seconds=int(still_dur),
                fps=int(export_fps),
                picked_only=True,
                fallback_to_all_if_empty=False,
                custom_order=custom_order,
            )
            st.success(f"✅ Exported with custom order: {exported_path}")
        except TypeError:
            # Fallback: exporter doesn't yet support custom_order (task 6.4)
            exported_path = export_session_fcpxml(
                db_path=db_path,
                session_id=session_id,
                output_dir=Path(st.session_state.get("export_output_dir", "exports")),
                still_duration_seconds=int(st.session_state.get("export_still_duration", 2)),
                fps=int(st.session_state.get("export_fps", 25)),
                picked_only=True,
                fallback_to_all_if_empty=False,
            )
            st.success(f"✅ Exported (default order): {exported_path}")
            st.caption("Note: Custom order support requires exporter update (task 6.4).")
        except Exception as exc:
            st.error(f"Export failed: {exc}")


def render_multi_event_dashboard(db_path: Path) -> None:
    """Dashboard comparing balance across sessions.

    - Session selector (multi-select)
    - Balance variance comparison chart
    """
    st.subheader("Multi-Event Dashboard")
    st.caption("Compare person balance variance across selected sessions.")

    if not db_path.exists():
        st.info("No database found. Run indexing first.")
        return

    conn = sqlite3.connect(db_path)
    sessions = conn.execute(
        "SELECT id, started_at, ended_at, asset_count FROM sessions ORDER BY started_at ASC"
    ).fetchall()
    conn.close()

    if not sessions:
        st.info("No sessions available. Index some photos first.")
        return

    # Build session labels for multi-select
    session_options: list[str] = []
    session_id_map: dict[str, int] = {}
    for row in sessions:
        sid, started_at, ended_at, asset_count = row
        label = f"Session {sid} ({asset_count} photos, {started_at or 'unknown'})"
        session_options.append(label)
        session_id_map[label] = sid

    selected_labels = st.multiselect(
        "Select sessions to compare",
        options=session_options,
        default=session_options[:2] if len(session_options) >= 2 else session_options,
        key="multi_event_session_select",
    )

    if not selected_labels:
        st.info("Select at least one session to view balance variance.")
        return

    selected_ids = [session_id_map[label] for label in selected_labels]

    # Compute balance variance for each selected session
    variance_data: list[dict[str, Any]] = []
    conn = sqlite3.connect(db_path)
    for sid in selected_ids:
        rows = conn.execute(
            """
            SELECT fc.id, COUNT(qp.asset_id) as pick_count
            FROM face_clusters fc
            LEFT JOIN faces f ON f.cluster_id = fc.id
            LEFT JOIN quick_picks qp ON qp.asset_id = f.asset_id AND qp.picked = 1
            WHERE fc.session_id = ?
            GROUP BY fc.id
            """,
            (sid,),
        ).fetchall()

        pick_counts = [r[1] for r in rows]
        if pick_counts and len(pick_counts) > 1:
            mean_val = statistics.mean(pick_counts)
            std_val = statistics.stdev(pick_counts)
            variance = std_val / mean_val if mean_val > 0 else 0.0
        elif pick_counts and len(pick_counts) == 1:
            variance = 0.0
            mean_val = pick_counts[0]
        else:
            variance = 0.0
            mean_val = 0.0

        total_picks = sum(pick_counts)
        num_clusters = len(pick_counts)
        variance_data.append(
            {
                "Session": f"Session {sid}",
                "Balance Variance": round(variance, 4),
                "Total Picks": total_picks,
                "Clusters": num_clusters,
                "Mean Picks/Cluster": round(mean_val, 2),
            }
        )
    conn.close()

    if not variance_data:
        st.info("No cluster data found for the selected sessions.")
        return

    # Display comparison table
    df = pd.DataFrame(variance_data)
    st.dataframe(df, use_container_width=True, hide_index=True)

    # Display bar chart of balance variance
    chart_df = df.set_index("Session")[["Balance Variance"]]
    st.bar_chart(chart_df)

    st.caption(
        "Balance Variance = std(pick counts per cluster) / mean(pick counts per cluster). "
        "Lower values indicate more even distribution across people."
    )

    # --- Person-by-session presence matrix using Identity Registry ---
    st.divider()
    st.subheader("Person-by-Session Presence Matrix")
    st.caption("Shows which identified people appear across selected sessions (via Identity Registry).")

    registry = get_identity_registry(db_path)
    if not registry:
        st.info("No identities registered yet. Use the Identity Merge feature to link people across sessions.")
        return

    # Build the presence matrix:
    # Rows = identified people, Columns = selected sessions
    # A person is "present" in a session if they have a linked cluster in that session
    matrix_rows: list[dict[str, str]] = []
    for identity in registry:
        display_name = identity["display_name"] or f"Identity {identity['identity_id']}"
        # Determine which selected sessions this identity appears in
        identity_session_ids = {
            link["session_id"] for link in identity["linked_clusters"]
        }
        row: dict[str, str] = {"Person": display_name}
        for sid in selected_ids:
            row[f"Session {sid}"] = "✓" if sid in identity_session_ids else ""
        matrix_rows.append(row)

    # Filter out identities that don't appear in any selected session
    matrix_rows = [
        row for row in matrix_rows
        if any(row.get(f"Session {sid}") == "✓" for sid in selected_ids)
    ]

    if not matrix_rows:
        st.info("No identified people found in the selected sessions.")
    else:
        presence_df = pd.DataFrame(matrix_rows)
        presence_df = presence_df.set_index("Person")
        st.dataframe(presence_df, use_container_width=True)

    # --- Year-in-Review Compilation Generator ---
    st.divider()
    st.subheader("Year-in-Review Compilation")
    st.caption("Generate a compilation selecting the best photo per person per session.")

    if st.button("🎬 Generate Year-in-Review", key="generate_year_in_review"):
        compilation = generate_year_in_review(db_path, selected_ids)
        st.session_state["year_in_review_compilation"] = compilation

    # Display compilation if it exists in session state
    compilation = st.session_state.get("year_in_review_compilation")
    if compilation:
        st.success(f"Compilation generated: {len(compilation)} photo(s) selected.")

        # Store asset_ids for export (task 12.4)
        st.session_state["year_in_review_asset_ids"] = [
            item["asset_id"] for item in compilation
        ]

        # Display as a structured list grouped by person
        for item in compilation:
            col_thumb, col_info = st.columns([2, 5])
            with col_thumb:
                p = Path(item["file_path"])
                if p.exists():
                    _register_heif_opener()
                    try:
                        with Image.open(p) as im:
                            im.thumbnail((150, 150), Image.Resampling.LANCZOS)
                            st.image(im, use_container_width=True)
                    except Exception:
                        st.caption("⚠️ Preview unavailable")
                else:
                    st.caption("⚠️ File missing")
            with col_info:
                st.markdown(
                    f"**{item['display_name']}** — Session {item['session_id']}"
                )
                st.caption(
                    f"Quality: {item['quality_score']:.3f} · "
                    f"Captured: {item['captured_at'] or 'Unknown'}"
                )
    elif st.session_state.get("year_in_review_compilation") is not None:
        # compilation was generated but is empty
        st.info("No compilation results. Ensure identities are linked to clusters in the selected sessions.")

    # --- Export Compilation as FCPXML ---
    compilation_asset_ids = st.session_state.get("year_in_review_asset_ids")
    if compilation_asset_ids:
        if st.button("📦 Export Compilation as FCPXML", key="export_compilation_fcpxml"):
            try:
                output_dir = Path("exports")
                exported_path = export_compilation_fcpxml(
                    db_path=db_path,
                    asset_ids=compilation_asset_ids,
                    output_dir=output_dir,
                    still_duration_seconds=2,
                    fps=25,
                )
                st.success(f"✅ Compilation exported: {exported_path}")
            except Exception as exc:
                st.error(f"Compilation export failed: {exc}")


def main() -> None:
    st.set_page_config(page_title="Owlynn_QicPic", layout="wide")
    st.title("Owlynn_QicPic Indexer")
    st.caption("Database-first photo catalog for local-first trip culling.")

    config = load_config()
    db_path = Path(config["database"]["path"])
    ensure_ui_schema(db_path)

    st.subheader("Runtime Providers (Native Worker Check)")
    st.caption("Provider probing is disabled in the UI process for crash safety.")
    st.write({"available": [], "selected_priority": []})
    st.warning("CoreMLExecutionProvider check moved out of Streamlit process.")
    st.info("Use native macOS worker env (`requirements-mac.txt`) for face/quality acceleration.")

    st.subheader("Index Source Directory")
    source_dir_input = st.text_input("Source directory", value=str(Path.cwd()))
    mode_options = {
        "EXIF-first (best when metadata is intact)": "exif_first",
        "Folder-first (best for messaging-app photos)": "folder_first",
    }
    selected_mode_label = st.selectbox("Session mode", list(mode_options.keys()), index=0)
    selected_mode = mode_options[selected_mode_label]
    st.caption(
        "Use Folder-first when photos came from messaging apps or mixed cameras where EXIF/GPS is missing or altered."
    )
    reset_catalog = st.checkbox(
        "Reset catalog before indexing",
        value=False,
        help="Recommended when changing session mode to avoid old rows affecting grouping.",
    )
    if st.button("Run Indexer"):
        source = Path(source_dir_input)
        if not source.exists() or not source.is_dir():
            st.error("Invalid source directory.")
        else:
            with st.spinner("Indexing files..."):
                ok, result, stderr = run_indexer_subprocess(
                    source, Path("config.yaml"), selected_mode, reset_catalog
                )
            if ok:
                st.success("Indexing completed.")
                st.json(result)
                if stderr:
                    st.caption("Indexer warnings:")
                    st.code(stderr)
            else:
                st.error("Indexing failed.")
                st.json(result)

    st.subheader("Catalog Summary")
    counts = read_catalog_counts(db_path)
    col1, col2 = st.columns(2)
    col1.metric("Assets", counts["assets"])
    col2.metric("Sessions", counts["sessions"])

    st.subheader("Export for Resolve / Premiere")
    session_rows = list_sessions(db_path)
    if not session_rows:
        st.info("No sessions found yet. Run indexing first.")
    else:
        st.caption("Step 1: Choose a session. Step 2: Set export options. Step 3: Export.")

        session_table = [
            {
                "Session ID": s.id,
                "Assets": s.asset_count,
                "Start": s.started_at,
                "End": s.ended_at,
            }
            for s in session_rows
        ]
        st.dataframe(session_table, use_container_width=True, hide_index=True)

        default_idx = len(session_rows) - 1
        session_ids = [s.id for s in session_rows]
        selected_session_id = st.selectbox(
            "Session ID to export",
            options=session_ids,
            index=default_idx,
            help="Pick one session from the table above.",
        )

        selected_session = next(s for s in session_rows if s.id == selected_session_id)
        col_a, col_b, col_c = st.columns(3)
        col_a.metric("Selected Session", selected_session.id)
        col_b.metric("Photos", selected_session.asset_count)
        col_c.metric("Estimated Length", f"{selected_session.asset_count * 2}s")

        detail = get_session_detail(db_path, selected_session_id)
        if detail:
            col_d, col_e, col_f = st.columns(3)
            col_d.metric("Geo-tagged", detail["geotagged_assets"])
            col_e.metric("EXIF timestamps", detail["exif_timestamp_assets"])
            col_f.metric("Unique days", detail["unique_days"])
            st.metric("Source instances", detail["instance_count"])
            if detail["fallback_timestamp_assets"] > 0:
                st.warning(
                    f"{detail['fallback_timestamp_assets']} photos in this session use filesystem timestamps. "
                    "Session boundaries may be less accurate; folder boundaries are now used as fallback."
                )
            st.caption(detail["face_count_note"])
            st.caption(f"File types: {detail['file_extensions']}")

        # --- Pipeline Metrics ---
        with st.expander("📊 Pipeline Metrics", expanded=False):
            session_metrics = get_session_metrics(db_path, selected_session_id)
            if session_metrics:
                fp_rate = compute_quality_false_positive_rate(db_path, selected_session_id)
                m_col1, m_col2, m_col3, m_col4 = st.columns(4)
                m_col1.metric(
                    "Execution Time",
                    f"{session_metrics.get('execution_time', 0.0):.1f}s",
                )
                m_col2.metric(
                    "Balance Variance",
                    f"{session_metrics.get('balance_variance', 0.0):.4f}",
                )
                m_col3.metric(
                    "Duplicate Rate",
                    f"{session_metrics.get('duplicate_rate', 0.0) * 100:.1f}%",
                )
                m_col4.metric(
                    "Quality FP Rate",
                    f"{fp_rate * 100:.1f}%",
                )
            else:
                st.info("No metrics recorded. Run the full pipeline to generate metrics.")

        st.divider()
        st.subheader("Face / Quality / Quick-Pick Pipeline")

        # --- Run Full Pipeline button (prominent, before individual steps) ---
        if st.button("▶ Run Full Pipeline", type="primary", key="run_full_pipeline"):
            source = Path(source_dir_input)
            progress_bar = st.progress(0.0)
            status_text = st.empty()
            step_status_container = st.empty()

            # Track step statuses for display
            step_statuses: dict[str, str] = {}

            def _pipeline_progress_callback(progress: PipelineProgress) -> None:
                # Update progress bar
                pct = min(1.0, max(0.0, progress.overall_percent / 100.0))
                progress_bar.progress(pct)
                # Update status text
                status_text.caption(
                    f"**{progress.current_step}** — {progress.step_detail} "
                    f"({progress.step_index}/{progress.total_steps})"
                )
                # Update step statuses for display
                step_statuses[progress.current_step] = progress.step_detail
                # Render step status list
                lines = []
                for name, detail in step_statuses.items():
                    if "complete, skipping" in detail.lower() or "already complete" in detail.lower():
                        lines.append(f"⏭️ **{name}** — skipped (already complete)")
                    elif "completed" in detail.lower():
                        lines.append(f"✅ **{name}** — completed")
                    elif "executing" in detail.lower():
                        lines.append(f"🔄 **{name}** — running...")
                    elif "checking" in detail.lower():
                        lines.append(f"🔍 **{name}** — checking...")
                    else:
                        lines.append(f"ℹ️ **{name}** — {detail}")
                step_status_container.markdown("\n\n".join(lines))

            status_text.caption("Starting full pipeline...")
            result = run_full_pipeline(
                db_path=db_path,
                session_id=selected_session_id,
                source_dir=source,
                config=config,
                progress_callback=_pipeline_progress_callback,
            )

            # Display results
            if result["status"] == "ok":
                elapsed = result["elapsed_seconds"]
                skipped = result["skipped_count"]
                failed = result["failed_count"]
                completed_steps = sum(
                    1 for s in result["steps"] if s["status"] == "completed"
                )
                st.success(
                    f"Pipeline completed in {elapsed:.1f}s — "
                    f"{completed_steps} step(s) executed, {skipped} skipped, "
                    f"{failed} asset(s) with issues."
                )
            else:
                st.error(
                    f"Pipeline failed at step **{result['error_step']}**: "
                    f"{result['error_message']}"
                )
                # Show which steps completed before the failure
                completed_before = [
                    s["name"] for s in result["steps"] if s["status"] in ("completed", "skipped")
                ]
                if completed_before:
                    st.info(
                        f"Results preserved from prior steps: {', '.join(completed_before)}"
                    )

            st.json(result)

        st.caption("Or run individual steps:")
        c1, c2, c3 = st.columns(3)
        if c1.button("Run Face Pipeline"):
            face_cfg = config.get("face", {}) or {}
            status_slot = st.empty()
            bar_slot = st.progress(0.0)

            def _face_pipeline_status(message: str, fraction: float | None = None) -> None:
                status_slot.caption(message)
                if fraction is not None:
                    bar_slot.progress(min(1.0, max(0.0, fraction)))

            _face_pipeline_status("Starting…", 0.0)
            face_result = run_face_pipeline(
                db_path=db_path,
                session_id=selected_session_id,
                vector_store_dir=Path("database/vector_store"),
                dbscan_eps=float(face_cfg.get("dbscan_eps", 0.42)),
                dbscan_min_samples=int(face_cfg.get("dbscan_min_samples", 2)),
                dbscan_eps_max=float(face_cfg.get("dbscan_eps_max", 0.85)),
                progress=_face_pipeline_status,
            )
            st.json(face_result)
            if isinstance(face_result, dict) and face_result.get("status") == "skipped":
                st.warning(
                    "Face pipeline did not run: InsightFace is missing in this Python environment. "
                    "Clusters were not changed. Use the native macOS worker (see README / requirements-mac.txt) "
                    "or install `insightface` where Streamlit runs."
                )
        if c2.button("Run Quality Scoring"):
            with st.spinner("Scoring photo quality..."):
                quality_result = run_quality_pipeline(
                    db_path=db_path,
                    session_id=selected_session_id,
                    blur_threshold=float(config.get("quality", {}).get("blur_threshold", 100.0)),
                )
            st.json(quality_result)
        # --- Balance Strategy Controls ---
        st.caption("Balance settings for Quick-Pick:")
        bal_col1, bal_col2 = st.columns(2)
        with bal_col1:
            balance_strategy_options = ["Equal", "Proportional", "Highlight", "Activity"]
            # Determine default from config
            config_strategy = config.get("quick_pick", {}).get("balance_strategy", "proportional").capitalize()
            if config_strategy not in balance_strategy_options:
                config_strategy = "Proportional"
            default_strategy_idx = balance_strategy_options.index(config_strategy)
            selected_balance_strategy = st.selectbox(
                "Balance Strategy",
                options=balance_strategy_options,
                index=default_strategy_idx,
                key="balance_strategy_select",
                help="Equal: same picks per person. Proportional: picks proportional to photos. "
                     "Highlight: boost VIP clusters. Activity: weight by time/location variety.",
            )
            st.session_state["balance_strategy"] = selected_balance_strategy

        with bal_col2:
            # Default target_total from config or session asset count
            config_target = config.get("quick_pick", {}).get("target_total")
            default_target = int(config_target) if config_target else selected_session.asset_count
            selected_target_total = st.number_input(
                "Target Total Picks",
                min_value=1,
                value=default_target,
                step=1,
                key="balance_target_total",
                help="Desired total number of photos in the final selection.",
            )
            st.session_state["balance_target_total"] = int(selected_target_total)

        if c3.button("Generate Quick-Pick Suggestions"):
            with st.spinner("Generating balanced suggestions..."):
                # Map UI string to BalanceStrategy enum
                strategy_str = st.session_state.get("balance_strategy", "Proportional")
                strategy_map = {
                    "Equal": BalanceStrategy.EQUAL,
                    "Proportional": BalanceStrategy.PROPORTIONAL,
                    "Highlight": BalanceStrategy.HIGHLIGHT,
                    "Activity": BalanceStrategy.ACTIVITY,
                }
                strategy = strategy_map.get(strategy_str, BalanceStrategy.PROPORTIONAL)

                target_total = int(st.session_state.get("balance_target_total", selected_session.asset_count))
                min_time_gap = int(config.get("quick_pick", {}).get("min_time_gap_seconds", 60))
                diversity_thresh = float(config.get("quick_pick", {}).get("diversity_threshold", 0.3))
                highlight_mult = float(config.get("quick_pick", {}).get("highlight_multiplier", 2.0))
                vector_store_path = Path("database/vector_store")

                try:
                    pick_result = generate_balanced_suggestions(
                        db_path=db_path,
                        session_id=selected_session_id,
                        target_total=target_total,
                        strategy=strategy,
                        min_time_gap_seconds=min_time_gap,
                        diversity_threshold=diversity_thresh,
                        highlight_multiplier=highlight_mult,
                        vector_store_dir=vector_store_path,
                    )
                except Exception as e:
                    # Fallback to old generate_quick_pick_suggestions if new function fails
                    st.warning(f"Balanced suggestions failed ({e}), falling back to legacy mode.")
                    pick_result = generate_quick_pick_suggestions(
                        db_path=db_path,
                        session_id=selected_session_id,
                        max_per_cluster=int(config.get("quick_pick", {}).get("max_per_cluster", 3)),
                    )

            # Display results
            if pick_result.get("status") == "ok":
                res_col1, res_col2 = st.columns(2)
                res_col1.metric("Total Suggested", pick_result.get("total_suggested", 0))
                res_col2.metric("Balance Variance", f"{pick_result.get('balance_variance', 0.0):.4f}")

                per_cluster = pick_result.get("per_cluster_counts", {})
                if per_cluster:
                    st.caption("Per-cluster pick counts:")
                    st.json(per_cluster)

                warnings = pick_result.get("warnings", [])
                if warnings:
                    for w in warnings:
                        st.warning(w)
            else:
                st.error("Suggestion generation failed.")
                st.json(pick_result)

        # --- Identity Merge Suggestions ---
        with st.expander("Identity Merge Suggestions", expanded=False):
            render_identity_merge_suggestions(
                db_path=db_path,
                session_id=selected_session_id,
                vector_store_dir=Path("database/vector_store"),
            )

        st.subheader("Cluster Labels")
        clusters = list_face_clusters(db_path, selected_session_id)
        face_row_count = count_session_face_rows(db_path, selected_session_id)
        if not clusters:
            if face_row_count > 0:
                st.warning(
                    f"This session has **{face_row_count}** face row(s) in the database, but **no `face_clusters` "
                    "rows for this session ID.** That usually happens after **re-indexing** (sessions are rebuilt): "
                    "cluster metadata stayed tied to an old session while your photos moved. "
                    "**Run Face Pipeline again** on this session to recreate clusters."
                )
            else:
                st.caption("No clusters yet. Run Face Pipeline on this session (needs InsightFace on the same machine as the UI).")
        else:
            cluster_options = [f"{'⭐ ' if c['is_vip'] else ''}{c['cluster_id']}: {c['label']} ({c['asset_count']})" for c in clusters]
            selected_cluster_key = st.selectbox("Cluster", cluster_options)
            cluster_id = int(selected_cluster_key.replace("⭐ ", "").split(":")[0])
            current_cluster = next((c for c in clusters if c["cluster_id"] == cluster_id), None)
            current_name = current_cluster["display_name"] if current_cluster else ""
            current_vip = current_cluster["is_vip"] if current_cluster else False
            new_name = st.text_input("Display name", value=current_name, key=f"cluster_name_{cluster_id}")
            vip_toggle = st.checkbox(
                "⭐ VIP Cluster",
                value=current_vip,
                key=f"cluster_vip_{cluster_id}",
                help="VIP clusters receive additional picks in Highlight balance mode.",
            )
            if st.button("Save Cluster Name"):
                rename_cluster(db_path, cluster_id, new_name)
                st.success("Cluster name updated.")
                st.rerun()
            if vip_toggle != current_vip:
                set_cluster_vip(db_path, cluster_id, vip_toggle)
                st.success(f"{'⭐ VIP enabled' if vip_toggle else 'VIP removed'} for cluster {cluster_id}.")
                st.rerun()

        st.subheader("Quick-Pick Review")

        # --- Gallery Filter Controls ---
        # Initialize filter state
        if "gallery_page" not in st.session_state:
            st.session_state.gallery_page = 0
        if "gallery_filter_cluster" not in st.session_state:
            st.session_state.gallery_filter_cluster = None
        if "gallery_filter_quality_min" not in st.session_state:
            st.session_state.gallery_filter_quality_min = 0.0
        if "gallery_filter_quality_max" not in st.session_state:
            st.session_state.gallery_filter_quality_max = 1.0
        if "gallery_filter_pick_state" not in st.session_state:
            st.session_state.gallery_filter_pick_state = "All"

        # Build cluster options for dropdown
        filter_clusters = list_face_clusters(db_path, selected_session_id)
        cluster_options = ["All"]
        cluster_id_map: dict[str, int | None] = {"All": None}
        for fc in filter_clusters:
            label = fc["display_name"] or fc["label"]
            option_text = f"{label} ({fc['asset_count']})"
            cluster_options.append(option_text)
            cluster_id_map[option_text] = fc["cluster_id"]

        # Render filter controls in a compact row
        filter_col1, filter_col2, filter_col3 = st.columns(3)

        with filter_col1:
            # Determine current index for cluster dropdown
            current_cluster_id = st.session_state.gallery_filter_cluster
            current_cluster_idx = 0
            if current_cluster_id is not None:
                for i, opt in enumerate(cluster_options):
                    if cluster_id_map.get(opt) == current_cluster_id:
                        current_cluster_idx = i
                        break

            selected_cluster_option = st.selectbox(
                "Face Cluster",
                options=cluster_options,
                index=current_cluster_idx,
                key="gallery_cluster_select",
            )
            new_cluster_id = cluster_id_map.get(selected_cluster_option)

        with filter_col2:
            current_quality_range = (
                st.session_state.gallery_filter_quality_min,
                st.session_state.gallery_filter_quality_max,
            )
            quality_range = st.slider(
                "Quality Score Range",
                min_value=0.0,
                max_value=1.0,
                value=current_quality_range,
                step=0.01,
                key="gallery_quality_slider",
            )

        with filter_col3:
            pick_options = ["All", "Suggested", "Picked", "Unpicked"]
            current_pick_idx = pick_options.index(st.session_state.gallery_filter_pick_state) if st.session_state.gallery_filter_pick_state in pick_options else 0
            selected_pick_state = st.selectbox(
                "Pick State",
                options=pick_options,
                index=current_pick_idx,
                key="gallery_pick_state_select",
            )

        # Detect filter changes and reset page to 0
        filter_changed = False
        if new_cluster_id != st.session_state.gallery_filter_cluster:
            st.session_state.gallery_filter_cluster = new_cluster_id
            filter_changed = True
        if quality_range[0] != st.session_state.gallery_filter_quality_min:
            st.session_state.gallery_filter_quality_min = quality_range[0]
            filter_changed = True
        if quality_range[1] != st.session_state.gallery_filter_quality_max:
            st.session_state.gallery_filter_quality_max = quality_range[1]
            filter_changed = True
        if selected_pick_state != st.session_state.gallery_filter_pick_state:
            st.session_state.gallery_filter_pick_state = selected_pick_state
            filter_changed = True

        if filter_changed:
            st.session_state.gallery_page = 0

        # --- Paginated Gallery ---
        current_page = st.session_state.gallery_page

        # Map pick state for query
        pick_state_query = selected_pick_state.lower() if selected_pick_state != "All" else "all"

        # Query current page of assets with filters
        page_assets, total_count = query_gallery_page(
            db_path=db_path,
            session_id=selected_session_id,
            page=current_page,
            page_size=PAGE_SIZE,
            cluster_id=st.session_state.gallery_filter_cluster,
            quality_min=st.session_state.gallery_filter_quality_min if st.session_state.gallery_filter_quality_min > 0.0 else None,
            quality_max=st.session_state.gallery_filter_quality_max if st.session_state.gallery_filter_quality_max < 1.0 else None,
            pick_state=pick_state_query,
        )

        total_pages = max(1, (total_count + PAGE_SIZE - 1) // PAGE_SIZE)

        # Clamp page to valid range (in case session changed)
        if current_page >= total_pages:
            st.session_state.gallery_page = 0
            current_page = 0
            page_assets, total_count = query_gallery_page(
                db_path=db_path,
                session_id=selected_session_id,
                page=0,
                page_size=PAGE_SIZE,
                cluster_id=st.session_state.gallery_filter_cluster,
                quality_min=st.session_state.gallery_filter_quality_min if st.session_state.gallery_filter_quality_min > 0.0 else None,
                quality_max=st.session_state.gallery_filter_quality_max if st.session_state.gallery_filter_quality_max < 1.0 else None,
                pick_state=pick_state_query,
            )

        if total_count == 0:
            st.info("No assets match the current filters. Try adjusting the filter controls above.")
        else:
            # Show count indicator with filtered count
            start_idx = current_page * PAGE_SIZE + 1
            end_idx = min((current_page + 1) * PAGE_SIZE, total_count)
            filter_note = ""
            if st.session_state.gallery_filter_cluster is not None or st.session_state.gallery_filter_quality_min > 0.0 or st.session_state.gallery_filter_quality_max < 1.0 or selected_pick_state != "All":
                filter_note = " (filtered)"
            st.caption(f"Showing {start_idx}–{end_idx} of {total_count} photos{filter_note}")

            # Render gallery grid (4 columns)
            cols_per = 4
            for batch_start in range(0, len(page_assets), cols_per):
                cols = st.columns(cols_per)
                for j, col in enumerate(cols):
                    idx = batch_start + j
                    if idx >= len(page_assets):
                        break
                    asset = page_assets[idx]
                    with col:
                        _session_review_thumbnail(str(asset["file_path"]))
                        # Quality score and pick state indicators
                        indicators = []
                        if asset["suggested"]:
                            indicators.append("⭐ Suggested")
                        if asset["picked"]:
                            indicators.append("✅ Picked")
                        indicator_str = " · ".join(indicators) if indicators else ""
                        st.caption(
                            f"{asset['file_name']}\n"
                            f"Q={asset['overall_score']:.2f}"
                            + (f" · {indicator_str}" if indicator_str else "")
                        )

            # Page navigation
            nav_col1, nav_col2, nav_col3 = st.columns([1, 2, 1])
            with nav_col1:
                if st.button("← Previous", disabled=(current_page == 0), key="gallery_prev"):
                    st.session_state.gallery_page = max(0, current_page - 1)
                    st.rerun()
            with nav_col2:
                st.markdown(
                    f"<div style='text-align: center;'>Page {current_page + 1} of {total_pages}</div>",
                    unsafe_allow_html=True,
                )
            with nav_col3:
                if st.button("Next →", disabled=(current_page >= total_pages - 1), key="gallery_next"):
                    st.session_state.gallery_page = min(total_pages - 1, current_page + 1)
                    st.rerun()

        # --- Bulk pick actions (use existing get_session_assets_review for pick operations) ---
        review_rows = get_session_assets_review(db_path, selected_session_id)
        if review_rows:
            st.divider()
            st.caption("Bulk pick actions")
            b1, b2, b3 = st.columns(3)
            if b1.button("Pick All Suggested"):
                updated = bulk_set_picks(db_path, selected_session_id, "pick_suggested")
                st.success(f"Updated {updated} assets.")
                st.rerun()
            if b2.button("Clear Picks"):
                updated = bulk_set_picks(db_path, selected_session_id, "clear_all")
                st.success(f"Updated {updated} assets.")
                st.rerun()
            if b3.button("Invert Picks"):
                updated = bulk_set_picks(db_path, selected_session_id, "invert")
                st.success(f"Updated {updated} assets.")
                st.rerun()
            pick_asset_ids = [r["asset_id"] for r in review_rows]
            selected_asset_id = st.selectbox("Single asset pick toggle (asset_id)", pick_asset_ids, index=0)
            selected_current = next(r["picked"] for r in review_rows if r["asset_id"] == selected_asset_id)
            if st.button("Toggle Selected Asset Pick"):
                set_pick_state(db_path, selected_asset_id, not selected_current)
                st.success("Pick updated.")
                st.rerun()

        # --- Export Preview ---
        st.divider()
        st.subheader("Export Preview")
        render_export_preview(db_path, selected_session_id)

        output_dir_str = st.text_input(
            "Export folder",
            value=str(Path("exports").resolve()),
            help="Folder where the .fcpxml file will be written.",
        )
        # Store in session_state for Confirm & Export button in preview
        st.session_state["export_output_dir"] = output_dir_str
        picked_only = st.checkbox("Export picked only", value=True)
        fallback_to_all = st.checkbox(
            "Fallback to all assets when no picks exist",
            value=True,
            help="If off, export will fail when picked-only has zero assets.",
        )
        picked_count = count_picked_assets(db_path, selected_session_id)
        st.caption(f"Picked assets in this session: {picked_count}")
        still_seconds = st.number_input(
            "Duration per photo (seconds)",
            min_value=1,
            max_value=30,
            value=2,
            step=1,
        )
        # Store in session_state for Confirm & Export button in preview
        st.session_state["export_still_duration"] = int(still_seconds)
        fps = st.number_input("Timeline FPS", min_value=1, max_value=120, value=25, step=1)
        # Store in session_state for Confirm & Export button in preview
        st.session_state["export_fps"] = int(fps)

        export_filename = f"session_{selected_session_id}.fcpxml"
        preview_path = Path(output_dir_str) / export_filename
        st.code(f"Will export: {preview_path}")

        if st.button("Export Session as FCPXML", type="primary"):
            try:
                start = dt.datetime.now()
                exported_path = export_session_fcpxml(
                    db_path=db_path,
                    session_id=selected_session_id,
                    output_dir=Path(output_dir_str),
                    still_duration_seconds=int(still_seconds),
                    fps=int(fps),
                    picked_only=picked_only,
                    fallback_to_all_if_empty=fallback_to_all,
                )
                elapsed_ms = int((dt.datetime.now() - start).total_seconds() * 1000)
                st.success(f"Exported: {exported_path}")
                st.caption(f"Completed in {elapsed_ms} ms.")
                st.caption("Import this .fcpxml file into DaVinci Resolve or Adobe Premiere Pro.")
            except Exception as exc:
                st.error(f"Export failed: {exc}")

        st.divider()
        st.subheader("Session Management")
        st.warning("Delete removes session rows from the SQLite catalog only. Original files remain untouched.")
        confirm_delete = st.checkbox("I understand deleting a session cannot be undone from this app.")
        if st.button("Delete Selected Session", type="secondary", disabled=not confirm_delete):
            try:
                deleted_count = delete_session_from_catalog(db_path, selected_session_id)
                st.success(f"Deleted session {selected_session_id} and {deleted_count} cataloged assets.")
                st.rerun()
            except Exception as exc:
                st.error(f"Delete failed: {exc}")

    # --- Multi-Event Dashboard (accessible via sidebar) ---
    with st.sidebar:
        st.divider()
        if st.checkbox("Show Multi-Event Dashboard", key="show_multi_event_dashboard"):
            render_multi_event_dashboard(db_path)


if __name__ == "__main__":
    main()
