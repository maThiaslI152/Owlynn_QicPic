# Architecture

## System Diagram

```
┌─────────────────────────────────────────────────────────┐
│                    Streamlit UI (app.py)                 │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌────────┐ │
│  │ Indexer   │  │ Face ID  │  │ Quality  │  │ Export │ │
│  │ Controls  │  │ Controls │  │ Controls │  │Controls│ │
│  └─────┬────┘  └─────┬────┘  └─────┬────┘  └───┬────┘ │
└────────┼──────────────┼─────────────┼───────────┼───────┘
         │              │             │           │
         ▼              ▼             ▼           ▼
┌─────────────┐  ┌───────────┐  ┌──────────┐  ┌──────────┐
│core/indexer │  │core/face_id│  │core/     │  │core/     │
│   .py       │  │   .py      │  │quality.py│  │exporter  │
└──────┬──────┘  └─────┬──────┘  └────┬─────┘  └────┬─────┘
       │                │              │              │
       ▼                ▼              ▼              ▼
┌──────────────────────────────────────────────────────────┐
│                  SQLite (catalog.db)                      │
│  sessions │ assets │ faces │ face_clusters │ asset_quality│
│  quick_picks │ asset_instances                           │
└──────────────────────────────────────────────────────────┘
       │
       ▼
┌──────────────────────┐
│  ChromaDB Vector Store│
│  (face_embeddings)    │
└──────────────────────┘
```

## Split Runtime Model

The project uses a **split runtime** architecture:

| Scope | Runs Where | Purpose |
|-------|-----------|---------|
| UI + Indexer | Podman container (Linux) OR native macOS | Streamlit dashboard, SQLite access, EXIF parsing |
| ML Workers | Native macOS only | Face detection (InsightFace), quality scoring with CoreML acceleration |

**Why split?**
- CoreMLExecutionProvider is only available on native macOS (Apple Silicon)
- Container environments are limited to CPU-only ONNX providers
- Streamlit UI is crash-isolated from native extension segfaults via subprocess execution

## Data Flow

### Indexing Flow
```
Source Directory → iter_media_files() → read_exif() → hash_file()
    → normalize_timestamp() → upsert_asset() → record_asset_instance()
    → assign_sessions()
```

### Face Pipeline Flow
```
Session assets → InsightFace detect → FaceDetection list
    → primary_face_index_by_asset() → L2 normalize
    → DBSCAN cluster → label assignment
    → SQLite faces/face_clusters → ChromaDB upsert
```

### Export Flow
```
Session → get_picked_assets (or all) → stage media (UUID copy)
    → build FCPXML DOM → write .fcpxml + .export.json
```

## Database Schema

### Core Tables

| Table | Purpose |
|-------|---------|
| `sessions` | Trip/day groupings with time range and asset count |
| `assets` | One row per unique photo (by content hash) |
| `asset_instances` | Tracks duplicate file paths for same content |
| `faces` | Individual face detections with bbox and embedding reference |
| `face_clusters` | DBSCAN cluster metadata with display names |
| `asset_quality` | Blur and aesthetic scores per asset |
| `quick_picks` | Suggestion and user pick state per asset |

### Key Relationships
- `assets.session_id` → `sessions.id`
- `faces.asset_id` → `assets.id`
- `faces.cluster_id` → `face_clusters.id`
- `asset_quality.asset_id` → `assets.id`
- `quick_picks.asset_id` → `assets.id`

## Crash Isolation

The indexer runs as a **subprocess** (`run_indexer_subprocess()`) so that:
- Native extension crashes (segfaults in ONNX/InsightFace) don't kill Streamlit
- Output is captured and parsed safely
- The UI remains responsive even if a pipeline fails

Similarly, ONNX provider probing (`core/runtime.py`) runs in a subprocess to avoid importing onnxruntime in the UI process.
