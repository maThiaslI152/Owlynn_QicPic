"""ONNX Runtime provider selection helpers for Apple Silicon workers."""

from __future__ import annotations

import json
import subprocess
import sys
from typing import Iterable, List

def get_available_providers() -> List[str]:
    """
    Return providers discovered in the current runtime environment.

    Run provider probing in a subprocess so a native extension crash
    (segfault while importing onnxruntime) does not crash Streamlit.
    """
    probe = (
        "import json\n"
        "import onnxruntime as ort\n"
        "print(json.dumps(list(ort.get_available_providers())))\n"
    )
    try:
        result = subprocess.run(
            [sys.executable, "-c", probe],
            capture_output=True,
            text=True,
            timeout=8,
            check=False,
        )
    except Exception:
        return []

    if result.returncode != 0:
        return []

    try:
        return list(json.loads(result.stdout.strip()))
    except Exception:
        return []


def resolve_provider_priority(preferred: Iterable[str]) -> List[str]:
    """
    Return preferred providers filtered by current availability.

    Falls back to CPUExecutionProvider if no preferred provider is available.
    """
    available = set(get_available_providers())
    selected = [provider for provider in preferred if provider in available]
    if not selected and "CPUExecutionProvider" in available:
        selected = ["CPUExecutionProvider"]
    return selected

