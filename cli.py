"""QicPic CLI - run full pipeline without Streamlit.

Usage:
    qicpic run <source_dir> --target <N> --balance <mode> --export <format>

Options:
    --target N          Number of photos to select (required)
    --balance MODE      Balance strategy: equal|proportional|highlight|activity
    --export FORMAT     Export format: fcpxml|json|csv
    --config PATH       Config file path (default: config.yaml)
    --output-dir PATH   Export output directory (default: exports/)
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

VALID_BALANCE_MODES = ("equal", "proportional", "highlight", "activity")
VALID_EXPORT_FORMATS = ("fcpxml", "json", "csv")


def _build_parser() -> argparse.ArgumentParser:
    """Build the argparse parser with the 'run' subcommand."""
    parser = argparse.ArgumentParser(
        prog="qicpic",
        description="QicPic CLI - run full pipeline without Streamlit.",
    )

    subparsers = parser.add_subparsers(dest="command")

    run_parser = subparsers.add_parser(
        "run",
        help="Run the full pipeline on a source directory.",
    )

    run_parser.add_argument(
        "source_dir",
        type=str,
        help="Path to the source directory containing photos/videos.",
    )
    run_parser.add_argument(
        "--target",
        type=int,
        required=True,
        help="Number of photos to select (required).",
    )
    run_parser.add_argument(
        "--balance",
        type=str,
        default="proportional",
        choices=VALID_BALANCE_MODES,
        help="Balance strategy: equal|proportional|highlight|activity (default: proportional).",
    )
    run_parser.add_argument(
        "--export",
        type=str,
        default="fcpxml",
        choices=VALID_EXPORT_FORMATS,
        help="Export format: fcpxml|json|csv (default: fcpxml).",
    )
    run_parser.add_argument(
        "--config",
        type=str,
        default="config.yaml",
        help="Config file path (default: config.yaml).",
    )
    run_parser.add_argument(
        "--output-dir",
        type=str,
        default="exports/",
        help="Export output directory (default: exports/).",
    )

    return parser


def _run_pipeline(args: argparse.Namespace) -> None:
    """Execute the full pipeline and output JSON progress lines to stdout.

    Exits 0 on success, 1 on pipeline failure.
    """
    import sqlite3

    from core.exporter import export_session_csv, export_session_fcpxml, export_session_json
    from core.indexer import load_config, run_indexing
    from core.pipeline import PipelineProgress, run_full_pipeline

    source_dir = Path(args.source_dir).resolve()
    config_path = Path(args.config)

    # Load configuration
    if not config_path.exists():
        print(
            json.dumps({"status": "error", "message": f"Config file not found: {config_path}"}),
            flush=True,
        )
        sys.exit(1)

    config = load_config(config_path)

    # Override config with CLI arguments
    config.setdefault("quick_pick", {})
    config["quick_pick"]["target_total"] = args.target
    config["quick_pick"]["balance_strategy"] = args.balance

    # Determine database path from config
    db_path = Path(config["database"]["path"])
    db_path.parent.mkdir(parents=True, exist_ok=True)

    # We need a session_id for the pipeline. Strategy:
    # 1. Run indexing first (creates sessions from source_dir)
    # 2. Use the most recent session for the remaining pipeline steps
    index_start = time.time()
    try:
        index_result = run_indexing(source_dir, config_path)
    except Exception as exc:
        print(
            json.dumps({
                "step": "index",
                "status": "error",
                "elapsed_seconds": round(time.time() - index_start, 1),
            }),
            flush=True,
        )
        print(
            json.dumps({"status": "error", "message": f"Indexing failed: {exc}"}),
            flush=True,
        )
        sys.exit(1)

    index_elapsed = time.time() - index_start
    print(
        json.dumps({
            "step": "index",
            "status": "completed",
            "elapsed_seconds": round(index_elapsed, 1),
        }),
        flush=True,
    )

    # Get the most recent session
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        "SELECT id FROM sessions ORDER BY id DESC LIMIT 1"
    ).fetchone()
    conn.close()

    if row is None:
        print(
            json.dumps({"status": "error", "message": "No sessions created after indexing."}),
            flush=True,
        )
        sys.exit(1)

    session_id: int = row[0]

    # Run the remaining pipeline steps (faces, quality, duplicates, quick_pick).
    # The pipeline will skip the index step since it's already complete.
    # We use a simple progress callback that tracks step transitions.
    step_start_times: dict[str, float] = {}
    completed_steps: list[str] = []

    def progress_callback(progress: PipelineProgress) -> None:
        """Track step timing for JSON output."""
        step_name = progress.current_step
        if step_name != "done" and step_name not in step_start_times:
            step_start_times[step_name] = time.time()

    result = run_full_pipeline(
        db_path=db_path,
        session_id=session_id,
        source_dir=source_dir,
        config=config,
        progress_callback=progress_callback,
    )

    # Output one JSON line per pipeline step (excluding index which we already output)
    for step_info in result["steps"]:
        step_name = step_info["name"]
        if step_name == "index":
            # Already reported above; if pipeline skipped it, report as skipped
            if step_info["status"] == "skipped":
                # We already reported it as completed from our manual run
                pass
            continue

        elapsed = 0.0
        if step_name in step_start_times:
            # Find the next step's start time or use total elapsed
            step_names_order = [s["name"] for s in result["steps"]]
            step_idx = step_names_order.index(step_name)
            if step_idx + 1 < len(step_names_order):
                next_step = step_names_order[step_idx + 1]
                if next_step in step_start_times:
                    elapsed = step_start_times[next_step] - step_start_times[step_name]
                else:
                    elapsed = time.time() - step_start_times[step_name]
            else:
                elapsed = time.time() - step_start_times[step_name]

        print(
            json.dumps({
                "step": step_name,
                "status": step_info["status"],
                "elapsed_seconds": round(elapsed, 1),
            }),
            flush=True,
        )

    # Check pipeline result
    if result["status"] != "ok":
        print(
            json.dumps({
                "status": "error",
                "error_step": result["error_step"],
                "message": result["error_message"],
            }),
            flush=True,
        )
        sys.exit(1)

    # Run export step
    output_dir = Path(args.output_dir)
    export_format = args.export
    exported_path: str | None = None

    export_start = time.time()
    try:
        if export_format == "fcpxml":
            export_path = export_session_fcpxml(
                db_path=db_path,
                session_id=session_id,
                output_dir=output_dir,
                picked_only=True,
                fallback_to_all_if_empty=True,
            )
            exported_path = str(export_path)
        elif export_format == "json":
            export_path = export_session_json(
                db_path=db_path,
                session_id=session_id,
                output_dir=output_dir,
                picked_only=True,
            )
            exported_path = str(export_path)
        elif export_format == "csv":
            export_path = export_session_csv(
                db_path=db_path,
                session_id=session_id,
                output_dir=output_dir,
                picked_only=True,
            )
            exported_path = str(export_path)
    except Exception as exc:
        export_elapsed = time.time() - export_start
        print(
            json.dumps({
                "step": "export",
                "status": "error",
                "elapsed_seconds": round(export_elapsed, 1),
            }),
            flush=True,
        )
        print(
            json.dumps({"status": "error", "message": f"Export failed: {exc}"}),
            flush=True,
        )
        sys.exit(1)

    export_elapsed = time.time() - export_start
    print(
        json.dumps({
            "step": "export",
            "status": "completed",
            "elapsed_seconds": round(export_elapsed, 1),
        }),
        flush=True,
    )

    # Count total suggested picks
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        "SELECT COUNT(*) FROM quick_picks WHERE session_id = ? AND picked = 1",
        (session_id,),
    ).fetchone()
    total_suggested = row[0] if row else 0
    conn.close()

    # Final summary line
    summary: dict[str, object] = {
        "status": "ok",
        "total_suggested": total_suggested,
    }
    if exported_path:
        summary["exported"] = exported_path
    else:
        summary["exported"] = None

    print(json.dumps(summary), flush=True)


def main() -> None:
    """Entry point for CLI. Uses argparse.

    Outputs one JSON line per completed step to stdout.
    Exits 0 on success, 1 on pipeline failure, 2 on argument error.
    """
    parser = _build_parser()
    args = parser.parse_args()

    # No subcommand provided
    if args.command is None:
        parser.print_usage(sys.stderr)
        sys.exit(2)

    # Validate source_dir exists
    source_dir = Path(args.source_dir)
    if not source_dir.exists():
        print(
            f"Error: source_dir '{args.source_dir}' does not exist.",
            file=sys.stderr,
        )
        parser.print_usage(sys.stderr)
        sys.exit(2)

    if not source_dir.is_dir():
        print(
            f"Error: source_dir '{args.source_dir}' is not a directory.",
            file=sys.stderr,
        )
        parser.print_usage(sys.stderr)
        sys.exit(2)

    # Execute the pipeline
    _run_pipeline(args)


if __name__ == "__main__":
    main()
