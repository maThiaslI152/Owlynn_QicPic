# Known Bugs & Issues

## Critical

### 1. Face clusters orphaned after re-indexing
**Symptom:** After re-indexing (which rebuilds sessions), face_clusters rows reference old session IDs. The UI shows "no clusters" even though face rows exist.

**Root cause:** `assign_sessions()` deletes and recreates all session rows with new IDs, but doesn't cascade to `face_clusters.session_id` or `faces.cluster_id`.

**Workaround:** Run Face Pipeline again after re-indexing.

**Fix needed:** Either cascade session reassignment to face data, or warn users before re-indexing that face data will be invalidated.

---

### 2. Exporter copies all media on every export
**Symptom:** Each export run copies all picked photos into `session_X_media/` even if they were already staged from a previous export.

**Root cause:** `_prepare_staged_media_path()` uses a `path_cache` dict that only lives for the duration of a single export call. Previous exports' staged files are not reused.

**Impact:** Disk space waste and slow exports for large sessions.

---

## Moderate

### 3. Quality scoring aesthetic proxy is simplistic
**Symptom:** Photos with good composition but low contrast score poorly; high-contrast noise scores well.

**Root cause:** The aesthetic score is a basic heuristic (contrast + brightness centrality) without any learned model.

**Impact:** Quick-pick suggestions may not align with actual photo quality.

---

### 4. No error handling for corrupt/truncated images in face pipeline
**Symptom:** If `cv2.imread()` returns None for a corrupt file, it's silently skipped. But if InsightFace's `get()` throws on a partially-decoded image, the entire pipeline could fail.

**Root cause:** The `try/except` around `face_model.get(img)` catches exceptions but doesn't log which file caused the issue.

---

### 5. Session gap logic doesn't handle timezone transitions
**Symptom:** Photos taken across timezone boundaries (e.g., crossing a border) may be incorrectly split into separate sessions even if the trip is continuous.

**Root cause:** `assign_sessions()` compares UTC timestamps, but the gap threshold doesn't account for timezone-induced apparent gaps when EXIF times are interpreted with different local zones.

---

### 6. `file_path` preservation on re-index may cause stale references
**Symptom:** If a file is moved/renamed and then re-indexed, the `assets.file_path` keeps the original (first-seen) path. Export will fail to find the file.

**Root cause:** The upsert intentionally preserves first-seen path (`CASE WHEN assets.file_path IS NULL OR assets.file_path = '' THEN excluded.file_path ELSE assets.file_path END`).

**Impact:** Exports reference non-existent paths. The exporter counts these as `skipped_missing` but doesn't alert the user prominently.

---

## Minor

### 7. Streamlit `use_container_width` deprecation warning
**Symptom:** `st.image()` with `use_container_width=True` may trigger deprecation warnings in newer Streamlit versions.

### 8. No pagination in gallery view
**Symptom:** Sessions with hundreds of photos render all thumbnails at once, causing slow page loads and high memory usage in the browser.

### 9. ChromaDB version pinned at 0.5.5
**Symptom:** Potential compatibility issues with newer ChromaDB APIs or security patches.

### 10. `delete_session_from_catalog` doesn't clean ChromaDB
**Symptom:** Deleting a session removes SQLite rows but leaves orphaned embeddings in the vector store.

**Root cause:** `delete_session_embeddings()` exists in `vector_store.py` but is never called from the delete flow.

### 11. Race condition with concurrent Streamlit sessions
**Symptom:** Multiple browser tabs running pipelines simultaneously could corrupt SQLite state (no connection pooling or locking beyond WAL mode).
