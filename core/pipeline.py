"""Pipeline orchestrator for one-click full pipeline execution."""

from __future__ import annotations

import logging
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Optional

logger = logging.getLogger(__name__)


@dataclass
class PipelineStep:
    """A single step in the pipeline with completion check and execution logic."""

    name: str
    check_complete: Callable[[Path, int], bool]
    execute: Callable[[Path, int, Dict[str, Any]], Dict[str, Any]]


@dataclass
class PipelineProgress:
    """Progress information for the currently executing pipeline."""

    current_step: str
    step_index: int
    total_steps: int
    overall_percent: float
    step_detail: str


def is_step_complete(db_path: Path, session_id: int, step_name: str) -> bool:
    """Check if a pipeline step has already been completed for a session.

    Args:
        db_path: Path to the SQLite database.
        session_id: The session ID to check.
        step_name: One of "index", "faces", "quality", "duplicates", "quick_pick".

    Returns:
        True if the step has already been completed, False otherwise.
    """
    conn = sqlite3.connect(db_path)
    try:
        if step_name == "index":
            row = conn.execute(
                "SELECT COUNT(*) FROM assets WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            return row is not None and row[0] > 0

        elif step_name == "faces":
            row = conn.execute(
                "SELECT COUNT(*) FROM faces WHERE asset_id IN "
                "(SELECT id FROM assets WHERE session_id = ?)",
                (session_id,),
            ).fetchone()
            return row is not None and row[0] > 0

        elif step_name == "quality":
            row = conn.execute(
                "SELECT COUNT(*) FROM asset_quality WHERE asset_id IN "
                "(SELECT id FROM assets WHERE session_id = ?)",
                (session_id,),
            ).fetchone()
            return row is not None and row[0] > 0

        elif step_name == "duplicates":
            row = conn.execute(
                "SELECT COUNT(*) FROM asset_quality "
                "WHERE perceptual_hash IS NOT NULL AND asset_id IN "
                "(SELECT id FROM assets WHERE session_id = ?)",
                (session_id,),
            ).fetchone()
            return row is not None and row[0] > 0

        elif step_name == "quick_pick":
            row = conn.execute(
                "SELECT COUNT(*) FROM quick_picks WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            return row is not None and row[0] > 0

        else:
            return False
    finally:
        conn.close()


def run_full_pipeline(
    db_path: Path,
    session_id: int,
    source_dir: Path,
    config: dict,
    progress_callback: Optional[Callable[[PipelineProgress], None]] = None,
) -> Dict[str, Any]:
    """Execute full pipeline: Index → Faces → Quality → Duplicates → Quick-Pick.

    Skips completed steps. Stops on failure.
    Returns summary with step statuses, elapsed time, skipped/failed counts.

    Args:
        db_path: Path to the SQLite database.
        session_id: The session to process.
        source_dir: Directory containing media files (used by indexing step).
        config: Full application config dict (from load_config).
        progress_callback: Optional callback receiving PipelineProgress updates.

    Returns:
        Dict with:
            - status: "ok" or "error"
            - steps: list of {name, status, result}
            - elapsed_seconds: float
            - error_step: str | None
            - error_message: str | None
            - skipped_count: int (number of steps skipped)
            - failed_count: int (number of assets that failed/were skipped across steps)
    """
    from core.balance import BalanceStrategy, generate_balanced_suggestions
    from core.duplicate import detect_near_duplicates
    from core.face_id import run_face_pipeline
    from core.indexer import run_indexing
    from core.quality import run_quality_pipeline

    step_names = ["index", "faces", "quality", "duplicates", "quick_pick"]
    total_steps = len(step_names)
    steps_results: list[Dict[str, Any]] = []
    error_step: str | None = None
    error_message: str | None = None
    skipped_count = 0
    failed_count = 0

    start_time = time.time()

    def _report_progress(step_name: str, step_index: int, detail: str) -> None:
        if progress_callback is not None:
            overall_percent = (step_index / total_steps) * 100.0
            progress_callback(
                PipelineProgress(
                    current_step=step_name,
                    step_index=step_index,
                    total_steps=total_steps,
                    overall_percent=overall_percent,
                    step_detail=detail,
                )
            )

    for step_index, step_name in enumerate(step_names):
        _report_progress(step_name, step_index, f"Checking if '{step_name}' is complete...")

        # Check if step is already complete
        if is_step_complete(db_path, session_id, step_name):
            logger.info("Pipeline step '%s' already complete, skipping.", step_name)
            _report_progress(step_name, step_index, f"Step '{step_name}' already complete, skipping.")
            steps_results.append({
                "name": step_name,
                "status": "skipped",
                "result": {},
            })
            skipped_count += 1
            continue

        # Execute the step
        _report_progress(step_name, step_index, f"Executing step '{step_name}'...")
        logger.info("Pipeline executing step '%s'.", step_name)

        try:
            result = _execute_step(
                step_name=step_name,
                db_path=db_path,
                session_id=session_id,
                source_dir=source_dir,
                config=config,
                run_indexing_fn=run_indexing,
                run_face_pipeline_fn=run_face_pipeline,
                run_quality_pipeline_fn=run_quality_pipeline,
                detect_near_duplicates_fn=detect_near_duplicates,
                generate_balanced_suggestions_fn=generate_balanced_suggestions,
            )
        except Exception as exc:
            error_step = step_name
            error_message = str(exc)
            logger.error("Pipeline step '%s' raised exception: %s", step_name, exc)
            steps_results.append({
                "name": step_name,
                "status": "error",
                "result": {"error": error_message},
            })
            break

        # Check if the step returned an error status
        step_status = result.get("status", "ok")
        if step_status == "error":
            error_step = step_name
            error_message = result.get("error") or result.get("reason") or "Step returned error status"
            logger.error("Pipeline step '%s' returned error: %s", step_name, error_message)
            steps_results.append({
                "name": step_name,
                "status": "error",
                "result": result,
            })
            break

        # Accumulate failed/skipped asset counts from step results
        failed_count += result.get("skipped_assets", 0)
        failed_count += result.get("hash_errors", 0)

        steps_results.append({
            "name": step_name,
            "status": "completed",
            "result": result,
        })
        _report_progress(step_name, step_index + 1, f"Step '{step_name}' completed.")

    elapsed_seconds = time.time() - start_time

    # Final progress report
    if progress_callback is not None:
        final_detail = "Pipeline completed." if error_step is None else f"Pipeline stopped at '{error_step}'."
        progress_callback(
            PipelineProgress(
                current_step="done" if error_step is None else error_step,
                step_index=total_steps if error_step is None else len(steps_results),
                total_steps=total_steps,
                overall_percent=100.0 if error_step is None else (len(steps_results) / total_steps) * 100.0,
                step_detail=final_detail,
            )
        )

    result = {
        "status": "ok" if error_step is None else "error",
        "steps": steps_results,
        "elapsed_seconds": round(elapsed_seconds, 2),
        "error_step": error_step,
        "error_message": error_message,
        "skipped_count": skipped_count,
        "failed_count": failed_count,
    }

    # Record pipeline metrics on successful completion
    if result["status"] == "ok":
        try:
            from core.metrics import (
                compute_balance_variance,
                compute_duplicate_rate,
                record_metric,
            )

            record_metric(db_path, session_id, "execution_time", elapsed_seconds)
            balance_variance = compute_balance_variance(db_path, session_id)
            record_metric(db_path, session_id, "balance_variance", balance_variance)
            duplicate_rate = compute_duplicate_rate(db_path, session_id)
            record_metric(db_path, session_id, "duplicate_rate", duplicate_rate)
            logger.info(
                "Pipeline metrics recorded: execution_time=%.2f, balance_variance=%.4f, duplicate_rate=%.4f",
                elapsed_seconds,
                balance_variance,
                duplicate_rate,
            )
        except Exception as exc:
            logger.warning("Failed to record pipeline metrics: %s", exc)

    # Send macOS system notification on pipeline completion or failure
    try:
        from core.parallel import notify_pipeline_complete

        notify_pipeline_complete(result)
    except Exception as exc:
        logger.debug("Failed to send pipeline notification: %s", exc)

    return result


def _execute_step(
    step_name: str,
    db_path: Path,
    session_id: int,
    source_dir: Path,
    config: dict,
    run_indexing_fn: Callable,
    run_face_pipeline_fn: Callable,
    run_quality_pipeline_fn: Callable,
    detect_near_duplicates_fn: Callable,
    generate_balanced_suggestions_fn: Callable,
) -> Dict[str, Any]:
    """Execute a single pipeline step by name.

    Args:
        step_name: The step to execute.
        db_path: Path to the SQLite database.
        session_id: The session to process.
        source_dir: Directory containing media files.
        config: Full application config dict.
        run_indexing_fn: The indexing function.
        run_face_pipeline_fn: The face pipeline function.
        run_quality_pipeline_fn: The quality pipeline function.
        detect_near_duplicates_fn: The duplicate detection function.
        generate_balanced_suggestions_fn: The balance suggestions function.

    Returns:
        Result dict from the step execution.
    """
    if step_name == "index":
        # run_indexing takes source_dir and config_path (or we can pass config directly)
        # The existing signature is: run_indexing(source_dir, config_path, session_mode_override, reset_catalog)
        # We need to write a config file path or use the config dict directly.
        # Since run_indexing loads config from a file, we pass the config_path from config.
        # However, the pipeline receives a pre-loaded config dict. We'll use the standard config path.
        config_path = Path("config.yaml")
        return run_indexing_fn(source_dir, config_path)

    elif step_name == "faces":
        face_cfg = config.get("face", {})
        vector_store_dir = Path("database/vector_store")
        return run_face_pipeline_fn(
            db_path=db_path,
            session_id=session_id,
            vector_store_dir=vector_store_dir,
            dbscan_eps=float(face_cfg.get("dbscan_eps", 0.42)),
            dbscan_min_samples=int(face_cfg.get("dbscan_min_samples", 2)),
            dbscan_eps_max=float(face_cfg.get("dbscan_eps_max", 0.85)),
        )

    elif step_name == "quality":
        quality_cfg = config.get("quality", {})
        runtime_cfg = config.get("runtime", {})
        model_path = quality_cfg.get("aesthetic_model_path")
        blur_threshold = float(quality_cfg.get("blur_threshold", 100.0))
        providers = runtime_cfg.get("onnx_provider_priority")
        return run_quality_pipeline_fn(
            db_path=db_path,
            session_id=session_id,
            model_path=Path(model_path) if model_path else None,
            blur_threshold=blur_threshold,
            providers=providers,
        )

    elif step_name == "duplicates":
        dup_cfg = config.get("duplicate", {})
        time_window = float(dup_cfg.get("time_window_seconds", 5.0))
        hamming_threshold = int(dup_cfg.get("hamming_threshold", 10))
        return detect_near_duplicates_fn(
            db_path=db_path,
            session_id=session_id,
            time_window_seconds=time_window,
            hamming_threshold=hamming_threshold,
        )

    elif step_name == "quick_pick":
        from core.balance import BalanceStrategy

        qp_cfg = config.get("quick_pick", {})
        target_total = qp_cfg.get("target_total")

        # If target_total is None, default to session asset count
        if target_total is None:
            conn = sqlite3.connect(db_path)
            try:
                row = conn.execute(
                    "SELECT COUNT(*) FROM assets WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                target_total = row[0] if row else 0
            finally:
                conn.close()

        strategy_str = qp_cfg.get("balance_strategy", "proportional")
        try:
            strategy = BalanceStrategy(strategy_str)
        except ValueError:
            strategy = BalanceStrategy.PROPORTIONAL

        vector_store_dir = Path("database/vector_store")
        return generate_balanced_suggestions_fn(
            db_path=db_path,
            session_id=session_id,
            target_total=int(target_total),
            strategy=strategy,
            min_time_gap_seconds=int(qp_cfg.get("min_time_gap_seconds", 60)),
            diversity_threshold=float(qp_cfg.get("diversity_threshold", 0.3)),
            highlight_multiplier=float(qp_cfg.get("highlight_multiplier", 2.0)),
            vector_store_dir=vector_store_dir,
        )

    else:
        return {"status": "error", "error": f"Unknown step: {step_name}"}
