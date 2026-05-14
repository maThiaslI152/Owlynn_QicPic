# Owlynn_QicPic

Local-first Python app to index, identify, and quick-pick photos from multi-day trips.

Owlynn_QicPic builds a database-first photo catalog (no file moves), groups images into sessions using EXIF time and location, runs AI-powered face clustering and quality scoring, and generates balanced photo selections for video editing workflows.

## What it does now

### Core Pipeline
- Recursively scans a source directory for image and video files (.jpg, .png, .heic, .mp4, .mov)
- Extracts EXIF date/time and GPS metadata when available
- Normalizes timestamps to UTC with timezone-transition tolerance for cross-border trips
- Stores metadata in SQLite (`database/catalog.db`) with ChromaDB vector store for face embeddings
- Deduplicates by `file_hash` and updates path on rename/move
- Assigns `session_id` using time-gap and location-jump rules

### Quality Scoring
- ONNX-based aesthetic model (NIMA/MUSIQ) for perceptual quality scoring
- Face-sharpness scoring using Laplacian variance on cropped face regions
- Combined formula: `0.4 × aesthetic + 0.3 × face_sharpness + 0.3 × blur_norm`

### Near-Duplicate Detection
- 64-bit perceptual hashing (pHash via DCT)
- Time-window grouping (±5 seconds) with configurable Hamming distance threshold
- Transitive closure for duplicate group formation

### Balance Algorithm
- Target-based pick distribution with 4 strategies: Equal, Proportional, Highlight (VIP), Activity
- Temporal spread constraint (configurable min time gap between picks)
- Diversity penalty for visually similar picks (embedding cosine distance)
- Largest-remainder method for fair rounding

### Cross-Session Identity
- ChromaDB-based identity matching across sessions
- Merge suggestion UI with thumbnails and similarity scores
- Persistent identity registry surviving session deletion

### Video Support
- MP4/MOV indexing with ffprobe/cv2 metadata extraction
- Keyframe extraction at configurable intervals
- FCPXML export with actual video durations

### Export
- FCPXML timeline export for DaVinci Resolve / Premiere Pro
- JSON and CSV export formats
- Export preview with drag-to-reorder (streamlit-sortables)
- Media reuse via manifest (skip re-copying unchanged files)
- Cross-session compilation export (year-in-review)

### UI & Workflow
- One-click pipeline (Index → Faces → Quality → Duplicates → Quick-Pick)
- Paginated gallery with cluster/quality/pick-state filters
- Configurable balance strategy selector and target total
- VIP cluster designation for Highlight mode
- Identity merge suggestion UI
- Multi-event dashboard with balance variance comparison
- Person-by-session presence matrix
- Pipeline metrics display (execution time, balance variance, duplicate rate, FP rate)
- macOS system notifications on pipeline completion/failure

### CLI Mode
- `qicpic run <source_dir> --target N --balance <mode> --export <format>`
- JSON progress output (one line per step)
- All balance modes and export formats supported
- Installable via `pip install -e .`

### Parallel Processing
- Multi-process file hashing via ProcessPoolExecutor
- Batched face detection with CoreML GPU acceleration (Apple Silicon)
- Progress callbacks for UI integration

## Architecture (Split Runtime)

- **Podman/Linux scope**: Streamlit UI and SQLite file access
- **Native macOS scope**: heavy ML workers (`core/face_id.py`, `core/quality.py`) for Apple Silicon acceleration

This split keeps container workflows stable while preserving native CoreML execution provider access for future ML pipelines.

## Project layout

```text
Owlynn_QicPic/
├── app.py                  # Streamlit UI
├── cli.py                  # CLI runner (qicpic command)
├── pyproject.toml          # Package config with entry point
├── core/
│   ├── indexer.py          # File indexing, session assignment, schema migrations
│   ├── face_id.py          # Face detection, embedding, clustering
│   ├── quality.py          # ONNX aesthetic model + face sharpness scoring
│   ├── balance.py          # Target-based balance algorithm (4 strategies)
│   ├── duplicate.py        # Perceptual hashing + near-duplicate detection
│   ├── pipeline.py         # One-click pipeline orchestrator
│   ├── identity.py         # Cross-session identity registry
│   ├── video_indexer.py    # Video metadata + keyframe extraction
│   ├── parallel.py         # Multi-process hashing + batched detection
│   ├── metrics.py          # Pipeline success metrics tracking
│   ├── gallery.py          # Paginated gallery queries
│   ├── exporter.py         # FCPXML/JSON/CSV export + media reuse
│   ├── vector_store.py     # ChromaDB face embedding store
│   ├── quick_pick.py       # Legacy quick-pick (fallback)
│   └── runtime.py          # Runtime utilities
├── tests/                  # ~450+ unit and integration tests
├── database/
│   └── vector_store/       # ChromaDB persistent storage
├── config.yaml             # All configuration
├── requirements-base.txt   # Python dependencies
├── compose.yaml            # Podman compose
└── Containerfile           # Container build
```

## Requirements

- Python 3.11+
- macOS Apple Silicon (recommended for native ML worker path)
- Podman + podman-compose (optional, for UI container flow)

## Setup

### One-click scripts (recommended)

```bash
./setup.sh
./start.sh
```

Podman mode:

```bash
./start.sh podman
```

### 1) Native macOS environment (recommended for workers)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-mac.txt
```

### 2) Run Streamlit natively

```bash
streamlit run app.py
```

### 3) Run indexer from CLI

```bash
python core/indexer.py /absolute/path/to/photos --config config.yaml
```

## Podman UI flow (optional)

Build and run:

```bash
podman compose up --build
```

Streamlit will be available at `http://localhost:8501`.

Optional media mount:

```bash
MEDIA_SOURCE_DIR=/absolute/path/to/photos podman compose up --build
```

## Configuration

Key settings in `config.yaml`:

### Indexing
- `indexing.session_gap_hours_with_location` (default `6`)
- `indexing.session_gap_hours_fallback` (default `3`)
- `indexing.location_jump_km` (default `30`)
- `indexing.hash_mode` (`full_sha256` or `chunked_sha256`)
- `indexing.hash_chunk_bytes` (default `1048576`)
- `indexing.tz_transition_tolerance_hours` (default `2`) — extra tolerance at timezone boundaries
- `indexing.allowed_extensions` — includes `.mp4`, `.mov` for video support

### Quality
- `quality.blur_threshold` (default `100.0`)
- `quality.aesthetic_model_path` — path to ONNX aesthetic model (e.g. `models/nima_mobilenet.onnx`)

### Quick-Pick / Balance
- `quick_pick.target_total` — desired total picks (null = use session asset count)
- `quick_pick.balance_strategy` — `equal`, `proportional`, `highlight`, or `activity`
- `quick_pick.min_time_gap_seconds` (default `60`)
- `quick_pick.diversity_threshold` (default `0.3`)
- `quick_pick.highlight_multiplier` (default `2.0`)

### Runtime
- `runtime.onnx_provider_priority` — `CoreMLExecutionProvider`, `CPUExecutionProvider`
- `timezone.default` (default `Asia/Bangkok`)

## Notes

- Original files are never moved or modified.
- In containers, ONNX providers are typically CPU-only.
- On native Apple Silicon, ONNX may expose `CoreMLExecutionProvider` depending on runtime/version.
- The ONNX aesthetic model must be downloaded separately and placed at the configured path.
- Video support is opt-in via `allowed_extensions` in config.

## Testing

```bash
pytest tests/ -v
```

The test suite includes ~450+ tests covering all modules. Tests use mocked dependencies (InsightFace, ChromaDB) so they run without GPU or model files.
