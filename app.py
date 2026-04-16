from __future__ import annotations

import ast
import datetime as dt
import subprocess
import sys
import sqlite3
from pathlib import Path
from typing import Any

import streamlit as st
import yaml

from core.exporter import export_session_fcpxml, list_sessions

def load_config() -> dict:
    with Path("config.yaml").open("r", encoding="utf-8") as handle:
        return yaml.safe_load(handle)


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


def delete_session_from_catalog(db_path: Path, session_id: int) -> int:
    """
    Delete one session and its cataloged assets from SQLite only.

    Original media files on disk are never touched.
    Returns number of deleted asset rows.
    """
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("BEGIN")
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
    source_dir: Path, config_path: Path, session_mode: str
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
    if st.button("Run Indexer"):
        source = Path(source_dir_input)
        if not source.exists() or not source.is_dir():
            st.error("Invalid source directory.")
        else:
            with st.spinner("Indexing files..."):
                ok, result, stderr = run_indexer_subprocess(source, Path("config.yaml"), selected_mode)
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

        output_dir_str = st.text_input(
            "Export folder",
            value=str(Path("exports").resolve()),
            help="Folder where the .fcpxml file will be written.",
        )
        still_seconds = st.number_input(
            "Duration per photo (seconds)",
            min_value=1,
            max_value=30,
            value=2,
            step=1,
        )
        fps = st.number_input("Timeline FPS", min_value=1, max_value=120, value=25, step=1)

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


if __name__ == "__main__":
    main()
