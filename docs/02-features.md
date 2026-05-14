# Features

## 1. Photo Indexing (`core/indexer.py`)

Recursively scans a source directory and builds a metadata catalog.

**Capabilities:**
- Extracts EXIF DateTimeOriginal, DateTimeDigitized, and GPS coordinates
- Computes SHA-256 content hash (full or chunked mode) for deduplication
- Normalizes timestamps to UTC using GPS-derived timezone or configurable fallback
- Tracks multiple file instances (same content at different paths)
- Supports HEIC/HEIF via pillow-heif registration

**Session Assignment:**
- Groups photos into logical sessions (trips/days) using time gaps and location jumps
- Two modes:
  - `exif_first` — Primary sort by capture time; splits on time gap or GPS distance
  - `folder_first` — Primary sort by source folder; useful for messaging-app photos without reliable EXIF
- Fallback: When timestamps are filesystem-based (not EXIF), folder boundaries act as session separators

**Deduplication:**
- `ON CONFLICT(file_hash)` upsert preserves the first-seen file path
- Additional instances are tracked in `asset_instances` table

## 2. Face Detection & Clustering (`core/face_id.py`)

Detects faces in session photos and groups them by identity.

**Pipeline:**
1. Load InsightFace `buffalo_l` model (downloads weights on first run)
2. Detect faces in each image → bounding box, confidence, 512-d embedding
3. Select primary face per asset (highest confidence × bbox area)
4. L2-normalize embeddings
5. DBSCAN clustering with cosine distance on primary faces
6. Assign cluster labels to all detections (secondary faces inherit asset's cluster)
7. Store results in `faces` and `face_clusters` tables
8. Upsert embeddings into ChromaDB vector store

**Adaptive Clustering:**
- Starts at configured `dbscan_eps` (default 0.42)
- If all faces are noise, retries with eps × 1.35 up to `dbscan_eps_max` (0.85)
- Final fallback: single-cluster assignment so UI always has a group

**UI Integration:**
- Progress callback for real-time status in Streamlit
- Cluster renaming (display_name) for labeling people
- Graceful skip when InsightFace is not installed

## 3. Quality Scoring (`core/quality.py`)

Assigns a technical quality score to each photo.

**Metrics:**
- **Blur score**: Laplacian variance (higher = sharper)
- **Aesthetic proxy**: Weighted blend of contrast (gray std) and brightness centrality

**Scoring formula:**
```
blur_norm = min(1.0, blur / blur_threshold)
aesthetic_norm = min(1.0, aesthetic / 100.0)
overall = 0.55 * aesthetic_norm + 0.45 * blur_norm
```

Results stored in `asset_quality` table with `ON CONFLICT` upsert for re-scoring.

## 4. Quick-Pick Suggestions (`core/quick_pick.py`)

Automatically suggests the best N photos per face cluster.

**Logic:**
- For each cluster, rank assets by quality score (descending)
- Mark top `max_per_cluster` (default 3) as `suggested`
- Preserve user's manual `picked` state across re-suggestions
- Assets without face clusters get a synthetic cluster key (negative asset ID)

**User Workflow:**
- "Pick All Suggested" — bulk-accept suggestions
- "Clear Picks" — reset all picks
- "Invert Picks" — toggle all
- Single asset toggle for fine-grained control

## 5. FCPXML Export (`core/exporter.py`)

Generates NLE-compatible timelines from picked photos.

**Features:**
- FCPXML 1.10 format (DaVinci Resolve, Premiere Pro, Final Cut Pro)
- Configurable still duration per photo and timeline FPS
- UUID-renamed media copies to avoid NLE sequence detection
- Picked-only export with fallback to all assets
- JSON export report with metadata
- Skips missing files gracefully (reports count)

**Output structure:**
```
exports/
├── session_1.fcpxml          # Timeline file
├── session_1.export.json     # Export metadata
└── session_1_media/          # Staged media copies
    ├── <uuid>.jpg
    └── ...
```

## 6. Vector Store (`core/vector_store.py`)

ChromaDB-backed persistent storage for face embeddings.

- Enables future similarity search (find similar faces across sessions)
- Upsert with metadata (asset_id, session_id, cluster_id)
- Session-level deletion for cleanup

## 7. Streamlit UI (`app.py`)

Single-page dashboard with sections:
- Runtime provider check
- Indexer controls (source dir, session mode, reset option)
- Catalog summary metrics
- Session detail view (geo-tagged count, EXIF stats, file types)
- Face/Quality/Quick-Pick pipeline buttons
- Cluster label management
- Gallery view with tabs (All / Suggested / Picked)
- FCPXML export controls
- Session deletion (non-destructive to files)
