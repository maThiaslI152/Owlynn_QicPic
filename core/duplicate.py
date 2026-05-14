"""Near-duplicate detection using perceptual hashing."""

from __future__ import annotations

import datetime as dt
import logging
import sqlite3
from pathlib import Path
from typing import Any

import cv2
import numpy as np

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Union-Find (Disjoint Set) helper for transitive closure
# ---------------------------------------------------------------------------


class _UnionFind:
    """Simple Union-Find with path compression and union by rank."""

    def __init__(self) -> None:
        self._parent: dict[int, int] = {}
        self._rank: dict[int, int] = {}

    def find(self, x: int) -> int:
        if x not in self._parent:
            self._parent[x] = x
            self._rank[x] = 0
        while self._parent[x] != x:
            self._parent[x] = self._parent[self._parent[x]]  # path compression
            x = self._parent[x]
        return x

    def union(self, a: int, b: int) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return
        # Union by rank
        if self._rank[ra] < self._rank[rb]:
            ra, rb = rb, ra
        self._parent[rb] = ra
        if self._rank[ra] == self._rank[rb]:
            self._rank[ra] += 1


def compute_perceptual_hash(img_bgr: np.ndarray) -> int:
    """Compute 64-bit pHash using DCT method.

    Algorithm:
        1. Convert to grayscale
        2. Resize to 32x32
        3. Apply DCT
        4. Take top-left 8x8 block (low-frequency components)
        5. Compute the median of those 64 values
        6. Create a 64-bit hash where each bit is 1 if the DCT value > median, else 0

    Args:
        img_bgr: Input image in BGR format (numpy array).

    Returns:
        64-bit perceptual hash as a Python int.
    """
    # 1. Convert to grayscale
    gray = cv2.cvtColor(img_bgr, cv2.COLOR_BGR2GRAY)

    # 2. Resize to 32x32
    resized = cv2.resize(gray, (32, 32), interpolation=cv2.INTER_AREA)

    # 3. Apply DCT (requires float32 input)
    dct_result = cv2.dct(resized.astype(np.float32))

    # 4. Take top-left 8x8 block (low-frequency components)
    dct_low = dct_result[:8, :8]

    # 5. Compute the median of those 64 values
    median_val = float(np.median(dct_low))

    # 6. Create a 64-bit hash where each bit is 1 if the DCT value > median, else 0
    hash_value = 0
    for i in range(8):
        for j in range(8):
            hash_value <<= 1
            if dct_low[i, j] > median_val:
                hash_value |= 1

    return hash_value


def hamming_distance(hash_a: int, hash_b: int) -> int:
    """Count differing bits between two 64-bit hashes.

    Args:
        hash_a: First 64-bit perceptual hash.
        hash_b: Second 64-bit perceptual hash.

    Returns:
        Number of bits that differ between the two hashes (0–64).
    """
    return bin(hash_a ^ hash_b).count("1")


def detect_near_duplicates(
    db_path: Path,
    session_id: int,
    time_window_seconds: float = 5.0,
    hamming_threshold: int = 10,
) -> dict[str, Any]:
    """Run near-duplicate detection for a session.

    Steps:
        1. Load assets with captured_at timestamps for the session
        2. Compute pHash for each asset (store in asset_quality.perceptual_hash)
        3. Group assets into time windows (±time_window_seconds)
        4. Compare all pairs within each window
        5. Store pairs with hamming_distance < hamming_threshold in asset_similarities
        6. Return summary dict

    Args:
        db_path: Path to the SQLite database.
        session_id: The session to process.
        time_window_seconds: Maximum time difference (seconds) for grouping assets.
        hamming_threshold: Maximum Hamming distance to consider a pair as near-duplicate.

    Returns:
        Dict with status, total_assets, pairs_found, hash_errors count, etc.
    """
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")

    # 1. Load assets for the session ordered by captured_at
    rows = conn.execute(
        """
        SELECT id, file_path, captured_at
        FROM assets
        WHERE session_id = ? AND captured_at IS NOT NULL
        ORDER BY captured_at ASC
        """,
        (session_id,),
    ).fetchall()

    if not rows:
        conn.close()
        return {
            "status": "ok",
            "total_assets": 0,
            "pairs_found": 0,
            "hash_errors": 0,
        }

    # 2. Compute perceptual hash for each asset
    asset_hashes: list[tuple[int, int, dt.datetime]] = []  # (asset_id, hash, timestamp)
    hash_errors = 0

    for asset_id, file_path, captured_at in rows:
        img = cv2.imread(file_path)
        if img is None:
            logger.warning("Cannot read image for pHash: %s", file_path)
            hash_errors += 1
            continue

        phash = compute_perceptual_hash(img)
        hex_hash = format(phash, "016x")

        # Store hash in asset_quality.perceptual_hash
        conn.execute(
            """
            INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, scored_at, perceptual_hash)
            VALUES (?, 0.0, 0.0, 0.0, ?, ?)
            ON CONFLICT(asset_id) DO UPDATE SET perceptual_hash = excluded.perceptual_hash
            """,
            (asset_id, dt.datetime.now(dt.timezone.utc).isoformat(), hex_hash),
        )

        # Parse timestamp for time-window grouping
        try:
            timestamp = dt.datetime.fromisoformat(captured_at)
        except (ValueError, TypeError):
            logger.warning("Invalid captured_at for asset %d: %s", asset_id, captured_at)
            hash_errors += 1
            continue

        asset_hashes.append((asset_id, phash, timestamp))

    conn.commit()

    # 3. Group assets into time windows and compare pairs
    # For each pair of assets, check if they are within ±time_window_seconds
    # and if their hamming distance is below the threshold.
    pairs_found = 0
    now_iso = dt.datetime.now(dt.timezone.utc).isoformat()

    # Sort by timestamp (should already be sorted from query)
    asset_hashes.sort(key=lambda x: x[2])

    # Use a sliding window approach: for each asset, compare with subsequent
    # assets that are within the time window
    for i in range(len(asset_hashes)):
        asset_id_a, hash_a, ts_a = asset_hashes[i]

        for j in range(i + 1, len(asset_hashes)):
            asset_id_b, hash_b, ts_b = asset_hashes[j]

            # Check time window - if ts_b is beyond the window, stop inner loop
            time_diff = abs((ts_b - ts_a).total_seconds())
            if time_diff > time_window_seconds:
                break

            # Compare hashes
            dist = hamming_distance(hash_a, hash_b)
            if dist < hamming_threshold:
                # Ensure asset_id_a < asset_id_b for consistent UNIQUE constraint
                id_a, id_b = min(asset_id_a, asset_id_b), max(asset_id_a, asset_id_b)

                try:
                    conn.execute(
                        """
                        INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(asset_id_a, asset_id_b) DO UPDATE SET
                            hamming_distance = excluded.hamming_distance,
                            created_at = excluded.created_at
                        """,
                        (id_a, id_b, session_id, dist, now_iso),
                    )
                    pairs_found += 1
                except sqlite3.Error as e:
                    logger.warning(
                        "Failed to insert similarity pair (%d, %d): %s",
                        id_a,
                        id_b,
                        e,
                    )

    conn.commit()
    conn.close()

    return {
        "status": "ok",
        "total_assets": len(rows),
        "hashed_assets": len(asset_hashes),
        "pairs_found": pairs_found,
        "hash_errors": hash_errors,
    }


def get_duplicate_groups(db_path: Path, session_id: int) -> dict[int, int]:
    """Return mapping of asset_id → group_id for duplicate groups.

    Uses transitive closure on asset_similarities pairs via Union-Find.
    The group_id for each connected component is the smallest asset_id
    in that component.

    Assets that have no similarity pairs are NOT included in the result.

    Args:
        db_path: Path to the SQLite database.
        session_id: The session to query similarity pairs for.

    Returns:
        Dict mapping each asset_id (that belongs to a duplicate group) to
        its group_id (the smallest asset_id in the connected component).
    """
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")

    # 1. Query all similarity pairs for the session
    rows = conn.execute(
        """
        SELECT asset_id_a, asset_id_b
        FROM asset_similarities
        WHERE session_id = ?
        """,
        (session_id,),
    ).fetchall()
    conn.close()

    if not rows:
        return {}

    # 2. Build connected components using Union-Find
    uf = _UnionFind()
    all_asset_ids: set[int] = set()

    for asset_id_a, asset_id_b in rows:
        uf.union(asset_id_a, asset_id_b)
        all_asset_ids.add(asset_id_a)
        all_asset_ids.add(asset_id_b)

    # 3. Group assets by their root and determine group_id (smallest in component)
    components: dict[int, list[int]] = {}
    for asset_id in all_asset_ids:
        root = uf.find(asset_id)
        components.setdefault(root, []).append(asset_id)

    # 4. Build the result mapping: asset_id → group_id (min asset_id in group)
    result: dict[int, int] = {}
    for members in components.values():
        group_id = min(members)
        for asset_id in members:
            result[asset_id] = group_id

    return result
