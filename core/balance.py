"""Target-based balance algorithm for distributing picks across face clusters."""

from __future__ import annotations

import datetime as dt
import logging
import math
import sqlite3
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

import numpy as np

from core.duplicate import get_duplicate_groups

logger = logging.getLogger(__name__)


class BalanceStrategy(Enum):
    """Balance strategy modes for pick allocation."""

    EQUAL = "equal"
    PROPORTIONAL = "proportional"
    HIGHLIGHT = "highlight"
    ACTIVITY = "activity"


@dataclass
class ClusterInfo:
    """Information about a face cluster for allocation purposes."""

    cluster_id: int
    asset_count: int
    is_vip: bool = False
    activity_weight: float = 1.0


@dataclass
class AssetCandidate:
    """A candidate asset for pick selection within a cluster."""

    asset_id: int
    quality_score: float
    captured_at: dt.datetime
    embedding: np.ndarray | None = field(default=None, repr=False)


def compute_activity_weights(
    db_path: Path,
    session_id: int,
    cluster_ids: list[int],
    time_bucket_minutes: int = 15,
    gps_precision_decimals: int = 3,
) -> dict[int, float]:
    """Compute activity weights for clusters based on temporal and spatial variety.

    For each cluster, queries the assets (via faces table) to get captured_at
    timestamps and GPS coordinates (gps_lat, gps_lon from assets table).

    Activity weight = distinct_time_periods + distinct_locations

    - Distinct time periods: group timestamps into 15-minute buckets, count unique buckets
    - Distinct locations: round GPS coordinates to 3 decimal places (~111m precision),
      count unique (lat, lon) pairs (excluding NULL GPS)

    Args:
        db_path: Path to the SQLite database.
        session_id: The session to compute weights for.
        cluster_ids: List of cluster IDs to compute weights for.
        time_bucket_minutes: Size of time buckets in minutes (default 15).
        gps_precision_decimals: Decimal places to round GPS coords (default 3).

    Returns:
        Dictionary mapping cluster_id → activity_weight (float).
    """
    if not cluster_ids:
        return {}

    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")

    weights: dict[int, float] = {}

    try:
        for cluster_id in cluster_ids:
            # Query assets belonging to this cluster via faces table
            rows = conn.execute(
                """
                SELECT DISTINCT a.captured_at, a.gps_lat, a.gps_lon
                FROM assets a
                INNER JOIN faces f ON f.asset_id = a.id
                WHERE f.cluster_id = ? AND a.session_id = ?
                """,
                (cluster_id, session_id),
            ).fetchall()

            if not rows:
                weights[cluster_id] = 1.0
                continue

            # Count distinct time periods (15-minute buckets)
            time_buckets: set[str] = set()
            for captured_at, _, _ in rows:
                if captured_at:
                    try:
                        ts = dt.datetime.fromisoformat(captured_at)
                        # Create bucket key: date + hour + (minute // bucket_size)
                        bucket_minute = (ts.minute // time_bucket_minutes) * time_bucket_minutes
                        bucket_key = f"{ts.date()}_{ts.hour:02d}_{bucket_minute:02d}"
                        time_buckets.add(bucket_key)
                    except (ValueError, TypeError):
                        pass

            # Count distinct locations (rounded GPS)
            location_set: set[tuple[float, float]] = set()
            for _, gps_lat, gps_lon in rows:
                if gps_lat is not None and gps_lon is not None:
                    rounded_lat = round(gps_lat, gps_precision_decimals)
                    rounded_lon = round(gps_lon, gps_precision_decimals)
                    location_set.add((rounded_lat, rounded_lon))

            distinct_time_periods = len(time_buckets)
            distinct_locations = len(location_set)

            # Activity weight = distinct_time_periods + distinct_locations
            # Minimum weight of 1.0 to avoid zero-weight clusters
            activity_weight = max(1.0, float(distinct_time_periods + distinct_locations))
            weights[cluster_id] = activity_weight

    finally:
        conn.close()

    return weights


def _largest_remainder_allocate(
    raw_allocations: list[float],
) -> list[int]:
    """Distribute integer allocations using the largest-remainder method.

    1. Floor each raw allocation to get initial integers.
    2. Compute the remainder (fractional part) for each.
    3. Distribute remaining units to entries with the largest remainders.

    Args:
        raw_allocations: List of float allocations that sum to an integer target.

    Returns:
        List of integer allocations summing to round(sum(raw_allocations)).
    """
    target = round(sum(raw_allocations))
    floors = [math.floor(a) for a in raw_allocations]
    remainders = [a - f for a, f in zip(raw_allocations, floors)]

    deficit = target - sum(floors)

    # Sort indices by remainder descending, break ties by index for stability
    indices_by_remainder = sorted(
        range(len(remainders)), key=lambda i: (-remainders[i], i)
    )

    for i in range(deficit):
        floors[indices_by_remainder[i]] += 1

    return floors


def compute_cluster_allocations(
    clusters: list[ClusterInfo],
    target_total: int,
    strategy: BalanceStrategy,
    highlight_multiplier: float = 2.0,
) -> dict[int, int]:
    """Compute per-cluster pick allocations.

    Uses largest-remainder method for rounding.
    Ensures minimum 1 pick per cluster when target >= num_clusters.
    Caps at cluster asset count, redistributes surplus.

    Args:
        clusters: List of ClusterInfo objects describing each cluster.
        target_total: Desired total number of picks.
        strategy: The balance strategy to use for allocation.
        highlight_multiplier: Multiplier for VIP clusters in Highlight mode.

    Returns:
        Dictionary mapping cluster_id to allocated pick count.
    """
    if not clusters:
        return {}

    num_clusters = len(clusters)
    total_assets = sum(c.asset_count for c in clusters)

    # If target exceeds available assets, allocate all
    if target_total >= total_assets:
        return {c.cluster_id: c.asset_count for c in clusters}

    # Compute raw weights based on strategy
    if strategy == BalanceStrategy.EQUAL:
        weights = [1.0 for _ in clusters]
    elif strategy == BalanceStrategy.PROPORTIONAL:
        weights = [float(c.asset_count) for c in clusters]
    elif strategy == BalanceStrategy.HIGHLIGHT:
        weights = [
            float(c.asset_count) * (highlight_multiplier if c.is_vip else 1.0)
            for c in clusters
        ]
    elif strategy == BalanceStrategy.ACTIVITY:
        weights = [c.activity_weight for c in clusters]
    else:
        weights = [float(c.asset_count) for c in clusters]

    total_weight = sum(weights)
    if total_weight == 0:
        return {c.cluster_id: 0 for c in clusters}

    # Compute raw proportional allocations
    raw_allocations = [(w / total_weight) * target_total for w in weights]

    # Apply largest-remainder method
    allocations = _largest_remainder_allocate(raw_allocations)

    # Ensure minimum 1 pick per cluster when target >= num_clusters
    if target_total >= num_clusters:
        # Give minimum 1 to any cluster that got 0
        for i, alloc in enumerate(allocations):
            if alloc == 0 and clusters[i].asset_count > 0:
                allocations[i] = 1

        # If we over-allocated by giving minimums, reduce from largest allocations
        current_total = sum(allocations)
        if current_total > target_total:
            surplus = current_total - target_total
            # Reduce from clusters with largest allocations (that have more than 1)
            indices_by_alloc = sorted(
                range(len(allocations)),
                key=lambda i: -allocations[i],
            )
            for idx in indices_by_alloc:
                if surplus <= 0:
                    break
                reducible = allocations[idx] - 1  # keep at least 1
                reduction = min(reducible, surplus)
                allocations[idx] -= reduction
                surplus -= reduction

    # Cap at cluster asset_count and redistribute surplus
    capped = [False] * len(clusters)
    for _ in range(len(clusters)):  # iterate until stable
        surplus = 0
        for i, c in enumerate(clusters):
            if allocations[i] > c.asset_count:
                surplus += allocations[i] - c.asset_count
                allocations[i] = c.asset_count
                capped[i] = True

        if surplus == 0:
            break

        # Redistribute surplus to uncapped clusters using largest-remainder
        uncapped_indices = [i for i in range(len(clusters)) if not capped[i]]
        if not uncapped_indices:
            break  # all clusters capped, nothing more to distribute

        uncapped_weights = [weights[i] for i in uncapped_indices]
        total_uncapped_weight = sum(uncapped_weights)
        if total_uncapped_weight == 0:
            break

        raw_redistribution = [
            (w / total_uncapped_weight) * surplus for w in uncapped_weights
        ]
        redistribution = _largest_remainder_allocate(raw_redistribution)

        for j, idx in enumerate(uncapped_indices):
            allocations[idx] += redistribution[j]

    return {clusters[i].cluster_id: allocations[i] for i in range(len(clusters))}


def _cosine_distance(a: np.ndarray, b: np.ndarray) -> float:
    """Compute cosine distance between two vectors.

    Returns a value in [0, 2] where 0 means identical direction.
    """
    norm_a = np.linalg.norm(a)
    norm_b = np.linalg.norm(b)
    if norm_a == 0 or norm_b == 0:
        return 1.0  # undefined, treat as maximally different
    similarity = np.dot(a, b) / (norm_a * norm_b)
    # Clamp to [-1, 1] to handle floating point errors
    similarity = max(-1.0, min(1.0, float(similarity)))
    return 1.0 - similarity


def select_picks_for_cluster(
    candidates: list[AssetCandidate],
    allocation: int,
    min_time_gap_seconds: int = 60,
    diversity_threshold: float = 0.3,
    selected_embeddings: list[np.ndarray] | None = None,
    duplicate_groups: dict[int, int] | None = None,
) -> list[int]:
    """Select best picks from a cluster respecting constraints.

    1. Exclude assets in same duplicate group as already-selected
    2. Sort by quality score descending
    3. Greedily select, enforcing min_time_gap
    4. Apply diversity penalty for embedding similarity
    5. Fall back to best-remaining if constraints prevent filling allocation

    Args:
        candidates: List of AssetCandidate objects from this cluster.
        allocation: Number of picks to select.
        min_time_gap_seconds: Minimum seconds between consecutive picks.
        diversity_threshold: Cosine distance threshold below which a diversity
            penalty is applied. Lower distance = more similar.
        selected_embeddings: Embeddings of already-selected picks (from other
            clusters or prior selections) to check diversity against.
        duplicate_groups: Mapping of asset_id → group_id. Assets sharing a
            group_id with an already-selected asset are excluded.

    Returns:
        List of selected asset_ids.
    """
    if allocation <= 0 or not candidates:
        return []

    if selected_embeddings is None:
        selected_embeddings = []
    if duplicate_groups is None:
        duplicate_groups = {}

    # Track which duplicate groups are already claimed by selected assets
    # (We'll update this as we select picks within this function)
    selected_group_ids: set[int] = set()

    # Step 1: Filter out candidates in same duplicate group as already-selected
    # "Already-selected" here means from prior clusters. We track the groups
    # of assets we select within this call as well.
    eligible = list(candidates)

    # Step 2: Compute effective quality scores with diversity penalty
    def _effective_score(candidate: AssetCandidate, current_embeddings: list[np.ndarray]) -> float:
        score = candidate.quality_score
        if candidate.embedding is not None and current_embeddings:
            for emb in current_embeddings:
                dist = _cosine_distance(candidate.embedding, emb)
                if dist < diversity_threshold:
                    # Apply 50% penalty
                    score *= 0.5
                    break
        return score

    # Step 3: Greedy selection with time gap constraint
    selected_ids: list[int] = []
    selected_times: list[dt.datetime] = []
    local_embeddings: list[np.ndarray] = list(selected_embeddings)

    def _passes_time_gap(captured_at: dt.datetime) -> bool:
        """Check if candidate is at least min_time_gap_seconds from all selected."""
        for t in selected_times:
            gap = abs((captured_at - t).total_seconds())
            if gap < min_time_gap_seconds:
                return False
        return True

    def _is_duplicate_excluded(asset_id: int) -> bool:
        """Check if asset is in a duplicate group that's already selected."""
        group_id = duplicate_groups.get(asset_id)
        if group_id is not None and group_id in selected_group_ids:
            return True
        return False

    # We need to iteratively select because effective scores change as we add
    # embeddings. Use a greedy loop: each iteration, find the best eligible
    # candidate considering current state.
    remaining_indices = set(range(len(eligible)))

    for _ in range(allocation):
        if not remaining_indices:
            break

        best_idx = None
        best_score = -1.0

        for idx in remaining_indices:
            candidate = eligible[idx]

            # Skip if in excluded duplicate group
            if _is_duplicate_excluded(candidate.asset_id):
                continue

            # Check time gap constraint
            if not _passes_time_gap(candidate.captured_at):
                continue

            # Compute effective score with diversity penalty
            eff_score = _effective_score(candidate, local_embeddings)

            if eff_score > best_score:
                best_score = eff_score
                best_idx = idx

        if best_idx is None:
            # No candidate passes constraints in this iteration
            break

        # Select this candidate
        candidate = eligible[best_idx]
        selected_ids.append(candidate.asset_id)
        selected_times.append(candidate.captured_at)
        if candidate.embedding is not None:
            local_embeddings.append(candidate.embedding)
        remaining_indices.discard(best_idx)

        # Mark duplicate group as claimed
        group_id = duplicate_groups.get(candidate.asset_id)
        if group_id is not None:
            selected_group_ids.add(group_id)

    # Step 5: Fallback — if allocation not filled, do second pass ignoring time gap
    if len(selected_ids) < allocation:
        logger.warning(
            "Temporal spread constraint prevented filling allocation "
            "(%d/%d selected). Selecting best remaining candidates.",
            len(selected_ids),
            allocation,
        )
        # Second pass: select best remaining regardless of time gap
        for _ in range(allocation - len(selected_ids)):
            if not remaining_indices:
                break

            best_idx = None
            best_score = -1.0

            for idx in remaining_indices:
                candidate = eligible[idx]

                # Still respect duplicate group exclusion
                if _is_duplicate_excluded(candidate.asset_id):
                    continue

                # Compute effective score (still apply diversity penalty)
                eff_score = _effective_score(candidate, local_embeddings)

                if eff_score > best_score:
                    best_score = eff_score
                    best_idx = idx

            if best_idx is None:
                break

            candidate = eligible[best_idx]
            selected_ids.append(candidate.asset_id)
            selected_times.append(candidate.captured_at)
            if candidate.embedding is not None:
                local_embeddings.append(candidate.embedding)
            remaining_indices.discard(best_idx)

            group_id = duplicate_groups.get(candidate.asset_id)
            if group_id is not None:
                selected_group_ids.add(group_id)

    return selected_ids


def _get_chromadb_embeddings(
    vector_store_dir: Path,
    embedding_ids: list[str],
) -> dict[str, np.ndarray]:
    """Retrieve face embeddings from ChromaDB by embedding_id.

    Returns a mapping of embedding_id → numpy array.
    Returns empty dict if ChromaDB is unavailable.
    """
    try:
        import chromadb
    except ImportError:
        return {}

    store_path = vector_store_dir
    if not store_path.exists():
        return {}

    try:
        client = chromadb.PersistentClient(path=str(store_path))
        collection = client.get_or_create_collection(name="face_embeddings")
        if not embedding_ids:
            return {}
        results = collection.get(ids=embedding_ids, include=["embeddings"])
        result_map: dict[str, np.ndarray] = {}
        if results and results["ids"] and results["embeddings"]:
            for eid, emb in zip(results["ids"], results["embeddings"]):
                result_map[eid] = np.array(emb, dtype=np.float32)
        return result_map
    except Exception as e:
        logger.warning("ChromaDB embedding retrieval failed: %s", e)
        return {}


def generate_balanced_suggestions(
    db_path: Path,
    session_id: int,
    target_total: int,
    strategy: BalanceStrategy = BalanceStrategy.PROPORTIONAL,
    min_time_gap_seconds: int = 60,
    diversity_threshold: float = 0.3,
    highlight_multiplier: float = 2.0,
    vector_store_dir: Path | None = None,
) -> dict[str, Any]:
    """Main entry point replacing generate_quick_pick_suggestions.

    Integrates cluster allocations, temporal spread, diversity penalties,
    and duplicate group exclusion to produce balanced pick suggestions.

    Args:
        db_path: Path to the SQLite database.
        session_id: The session to generate suggestions for.
        target_total: Desired total number of picks.
        strategy: The balance strategy to use for allocation.
        min_time_gap_seconds: Minimum seconds between consecutive picks in a cluster.
        diversity_threshold: Cosine distance threshold below which diversity penalty applies.
        highlight_multiplier: Multiplier for VIP clusters in Highlight mode.
        vector_store_dir: Path to ChromaDB vector store directory for embedding retrieval.

    Returns:
        Dict with status, total_suggested, balance_variance, warnings, per_cluster_counts.
    """
    warnings: list[str] = []
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")

    try:
        # Step 1: Query face_clusters for the session to build ClusterInfo list
        cluster_rows = conn.execute(
            """
            SELECT id, asset_count
            FROM face_clusters
            WHERE session_id = ?
            """,
            (session_id,),
        ).fetchall()

        if not cluster_rows:
            return {
                "status": "ok",
                "total_suggested": 0,
                "balance_variance": 0.0,
                "warnings": ["No face clusters found for session."],
                "per_cluster_counts": {},
            }

        # Check for is_vip column (added in task 3.4, may not exist yet)
        cluster_columns = {
            row[1] for row in conn.execute("PRAGMA table_info(face_clusters)").fetchall()
        }
        has_is_vip = "is_vip" in cluster_columns

        if has_is_vip:
            cluster_rows = conn.execute(
                """
                SELECT id, asset_count, is_vip
                FROM face_clusters
                WHERE session_id = ?
                """,
                (session_id,),
            ).fetchall()
            clusters = [
                ClusterInfo(
                    cluster_id=row[0],
                    asset_count=row[1],
                    is_vip=bool(row[2]),
                )
                for row in cluster_rows
            ]
        else:
            clusters = [
                ClusterInfo(
                    cluster_id=row[0],
                    asset_count=row[1],
                    is_vip=False,
                )
                for row in cluster_rows
            ]

        # Step 2: Compute activity weights if strategy is ACTIVITY
        if strategy == BalanceStrategy.ACTIVITY:
            cluster_ids = [c.cluster_id for c in clusters]
            activity_weights = compute_activity_weights(
                db_path, session_id, cluster_ids
            )
            for cluster_info in clusters:
                cluster_info.activity_weight = activity_weights.get(
                    cluster_info.cluster_id, 1.0
                )

        # Step 2b: Compute per-cluster allocations
        allocations = compute_cluster_allocations(
            clusters, target_total, strategy, highlight_multiplier
        )

        # Step 3: Get duplicate groups
        duplicate_groups = get_duplicate_groups(db_path, session_id)

        # Step 4: For each cluster, build candidates and select picks
        all_selected_ids: list[int] = []
        all_selected_embeddings: list[np.ndarray] = []
        per_cluster_counts: dict[int, int] = {}
        now = dt.datetime.now(dt.timezone.utc).isoformat()

        for cluster_info in clusters:
            cluster_id = cluster_info.cluster_id
            allocation = allocations.get(cluster_id, 0)
            if allocation <= 0:
                per_cluster_counts[cluster_id] = 0
                continue

            # 4a: Query assets belonging to this cluster (via faces table)
            asset_rows = conn.execute(
                """
                SELECT DISTINCT a.id, a.file_path, a.captured_at
                FROM assets a
                INNER JOIN faces f ON f.asset_id = a.id
                WHERE f.cluster_id = ? AND a.session_id = ?
                """,
                (cluster_id, session_id),
            ).fetchall()

            if not asset_rows:
                per_cluster_counts[cluster_id] = 0
                continue

            # 4b: Query quality scores from asset_quality table
            asset_ids_in_cluster = [row[0] for row in asset_rows]
            placeholders = ",".join("?" * len(asset_ids_in_cluster))
            quality_rows = conn.execute(
                f"""
                SELECT asset_id, overall_score
                FROM asset_quality
                WHERE asset_id IN ({placeholders})
                """,
                asset_ids_in_cluster,
            ).fetchall()
            quality_map: dict[int, float] = {row[0]: row[1] for row in quality_rows}

            # 4c: Query face embedding_ids from faces table for ChromaDB lookup
            embedding_rows = conn.execute(
                f"""
                SELECT asset_id, embedding_id
                FROM faces
                WHERE cluster_id = ? AND asset_id IN ({placeholders})
                """,
                [cluster_id] + asset_ids_in_cluster,
            ).fetchall()

            # Build mapping: asset_id → embedding_id (use first face per asset)
            asset_embedding_id_map: dict[int, str] = {}
            for asset_id, embedding_id in embedding_rows:
                if asset_id not in asset_embedding_id_map and embedding_id:
                    asset_embedding_id_map[asset_id] = embedding_id

            # Retrieve embeddings from ChromaDB if available
            embedding_map: dict[str, np.ndarray] = {}
            if vector_store_dir and asset_embedding_id_map:
                embedding_ids_to_fetch = list(asset_embedding_id_map.values())
                embedding_map = _get_chromadb_embeddings(
                    vector_store_dir, embedding_ids_to_fetch
                )

            # 4d: Build AssetCandidate list
            candidates: list[AssetCandidate] = []
            for asset_id, file_path, captured_at in asset_rows:
                # Parse captured_at timestamp
                try:
                    if captured_at:
                        ts = dt.datetime.fromisoformat(captured_at)
                    else:
                        ts = dt.datetime.now(dt.timezone.utc)
                except (ValueError, TypeError):
                    ts = dt.datetime.now(dt.timezone.utc)

                quality_score = quality_map.get(asset_id, 0.0)

                # Get embedding if available
                embedding: np.ndarray | None = None
                emb_id = asset_embedding_id_map.get(asset_id)
                if emb_id and emb_id in embedding_map:
                    embedding = embedding_map[emb_id]

                candidates.append(
                    AssetCandidate(
                        asset_id=asset_id,
                        quality_score=quality_score,
                        captured_at=ts,
                        embedding=embedding,
                    )
                )

            # 4e: Call select_picks_for_cluster
            selected_ids = select_picks_for_cluster(
                candidates=candidates,
                allocation=allocation,
                min_time_gap_seconds=min_time_gap_seconds,
                diversity_threshold=diversity_threshold,
                selected_embeddings=all_selected_embeddings,
                duplicate_groups=duplicate_groups,
            )

            # Track selected embeddings for cross-cluster diversity
            for aid in selected_ids:
                for c in candidates:
                    if c.asset_id == aid and c.embedding is not None:
                        all_selected_embeddings.append(c.embedding)
                        break

            all_selected_ids.extend(selected_ids)
            per_cluster_counts[cluster_id] = len(selected_ids)

        # Step 5: Store suggestions in quick_picks table
        # Clear existing non-picked suggestions for the session
        conn.execute(
            "DELETE FROM quick_picks WHERE session_id = ? AND picked = 0",
            (session_id,),
        )

        for asset_id in all_selected_ids:
            cluster_id_for_reason = None
            for cid, count in per_cluster_counts.items():
                # Find which cluster this asset belongs to
                check = conn.execute(
                    "SELECT 1 FROM faces WHERE asset_id = ? AND cluster_id = ?",
                    (asset_id, cid),
                ).fetchone()
                if check:
                    cluster_id_for_reason = cid
                    break

            reason = f"balanced_pick: strategy={strategy.value}, cluster={cluster_id_for_reason}"
            conn.execute(
                """
                INSERT INTO quick_picks(asset_id, session_id, suggested, picked, reason, updated_at)
                VALUES (?, ?, 1, 0, ?, ?)
                ON CONFLICT(asset_id) DO UPDATE SET
                    suggested=1,
                    reason=excluded.reason,
                    updated_at=excluded.updated_at
                """,
                (asset_id, session_id, reason, now),
            )

        conn.commit()

        # Step 6: Compute balance variance
        pick_counts = [c for c in per_cluster_counts.values() if c > 0]
        if pick_counts and len(pick_counts) > 1:
            mean_picks = sum(pick_counts) / len(pick_counts)
            if mean_picks > 0:
                variance = (
                    sum((c - mean_picks) ** 2 for c in pick_counts) / len(pick_counts)
                ) ** 0.5
                balance_variance = variance / mean_picks
            else:
                balance_variance = 0.0
        else:
            balance_variance = 0.0

        # Check if target was fully met
        total_suggested = len(all_selected_ids)
        if total_suggested < target_total:
            warnings.append(
                f"Target of {target_total} could not be fully met. "
                f"Only {total_suggested} assets selected from available pool."
            )

        return {
            "status": "ok",
            "total_suggested": total_suggested,
            "balance_variance": round(balance_variance, 4),
            "warnings": warnings,
            "per_cluster_counts": per_cluster_counts,
        }

    except Exception as e:
        logger.error("generate_balanced_suggestions failed: %s", e)
        return {
            "status": "error",
            "total_suggested": 0,
            "balance_variance": 0.0,
            "warnings": [f"Error: {str(e)}"],
            "per_cluster_counts": {},
        }
    finally:
        conn.close()
