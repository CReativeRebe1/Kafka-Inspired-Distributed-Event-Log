"""Small JSON state files written atomically (temp file, fsync, rename)."""
from __future__ import annotations

import json
import os
from pathlib import Path


class Checkpoint:
    """A tiny JSON file written atomically (write temp file, fsync, rename)."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    def read(self, default: dict | None = None) -> dict:
        try:
            return json.loads(self.path.read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            return dict(default or {})

    def write(self, data: dict) -> None:
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        with open(tmp, "w") as f:
            json.dump(data, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)
