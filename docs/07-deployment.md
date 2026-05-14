# Deployment

## Option 1: Native macOS (Recommended)

Best for full functionality including face detection with Apple Silicon acceleration.

### Prerequisites
- macOS with Apple Silicon (M1/M2/M3/M4)
- Python 3.11 or 3.12
- ~2 GB disk for InsightFace model weights (downloaded on first face pipeline run)

### Setup
```bash
./setup.sh        # Creates .venv, installs requirements-mac.txt
./start.sh        # Starts Streamlit on port 8501
```

### Manual Setup
```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements-mac.txt
streamlit run app.py
```

### What's included (native only)
- InsightFace face detection and embedding
- ONNX Runtime with CoreMLExecutionProvider
- Full pipeline: index → faces → quality → pick → export

---

## Option 2: Podman Container (UI Only)

Best for stable UI access without native dependency management. ML pipelines are CPU-only.

### Prerequisites
- Podman + podman-compose
- Docker-compatible environment

### Run
```bash
./start.sh podman
# or directly:
podman compose up --build
```

### Mount media
```bash
MEDIA_SOURCE_DIR=/path/to/photos podman compose up --build
```

### Limitations in container mode
- No CoreMLExecutionProvider (CPU-only ONNX)
- InsightFace not included in `requirements-linux.txt` (face pipeline will skip)
- Slower quality scoring without hardware acceleration

---

## Option 3: Hybrid (Recommended for Teams)

Run the UI in a container for stability, but execute ML pipelines natively.

### Workflow
1. Start container UI: `./start.sh podman`
2. In a separate native terminal:
   ```bash
   source .venv/bin/activate
   python core/indexer.py /path/to/photos --config config.yaml
   ```
3. Face/quality pipelines can be triggered from the UI (if InsightFace is available in the container) or run via future CLI commands natively.

### Shared state
- SQLite database is volume-mounted (`./database:/app/database`)
- Both container and native processes read/write the same `catalog.db`
- WAL mode allows concurrent readers

---

## CLI Usage

### Index from command line
```bash
python core/indexer.py /absolute/path/to/photos --config config.yaml
```

### Options
```
--session-mode {exif_first,folder_first}   Override session strategy
--reset-catalog                             Clear all data before indexing
```

### Export from command line
```bash
python core/exporter.py \
  --db database/catalog.db \
  --session-id 1 \
  --output-dir exports \
  --still-seconds 2 \
  --fps 25 \
  --picked-only
```

---

## Environment Variables

| Variable | Used In | Description |
|----------|---------|-------------|
| `MEDIA_SOURCE_DIR` | compose.yaml | Host path mounted as `/media` in container |
| `STREAMLIT_SERVER_PORT` | Containerfile | Streamlit listen port (default 8501) |
| `STREAMLIT_SERVER_ADDRESS` | Containerfile | Streamlit bind address (default 0.0.0.0) |
| `QICPIC_MEDIA_SOURCE` | compose.yaml | Container-internal media path |

---

## Directory Structure (Runtime)

```
Owlynn_QicPic/
├── database/
│   ├── catalog.db              # SQLite database (auto-created)
│   └── vector_store/           # ChromaDB persistent storage
│       └── chroma.sqlite3
├── exports/
│   ├── session_1.fcpxml        # Generated timeline
│   ├── session_1.export.json   # Export metadata
│   └── session_1_media/        # Staged media copies
└── .venv/                      # Python virtual environment
```

---

## Troubleshooting

| Issue | Solution |
|-------|----------|
| "InsightFace not installed" | Use native macOS env with `requirements-mac.txt` |
| Segfault on import onnxruntime | Known issue with some ONNX builds; the app isolates this in subprocesses |
| "No sessions found" | Run indexer first with a valid source directory |
| Slow exports | Large sessions copy all media; consider reducing picks |
| Port 8501 in use | Change port in `start.sh` or compose.yaml |
| Python version error | Requires 3.11 or 3.12 specifically |
