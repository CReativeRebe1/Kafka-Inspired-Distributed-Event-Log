"""Extract every ```mermaid block from docs/HLD.md and docs/LLD.md and render it.

    python scripts/export_diagrams.py            # -> docs/diagrams/<doc>-<nn>-<section>.{mmd,png}

Uses mermaid-cli (mmdc). It is looked up on PATH, then in .tools/mmdc. Chromium is not
downloaded: puppeteer is pointed at an installed Edge/Chrome (override with BROWSER=...).
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = [ROOT / "docs" / "HLD.md", ROOT / "docs" / "LLD.md"]
OUT = ROOT / "docs" / "diagrams"
BROWSERS = [
    os.environ.get("BROWSER", ""),
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    "/usr/bin/chromium", "/usr/bin/google-chrome",
]


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")[:50]


def extract(doc: Path) -> list[tuple[str, str]]:
    """Return (name, mermaid source) pairs; name = doc prefix + index + nearest heading."""
    out, heading, idx = [], "diagram", 0
    lines = doc.read_text(encoding="utf-8").splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        if line.startswith("#"):
            heading = line.lstrip("#").strip()
        if line.strip() == "```mermaid":
            j = i + 1
            while lines[j].strip() != "```":
                j += 1
            idx += 1
            out.append((f"{doc.stem.lower()}-{idx:02d}-{slug(heading)}", "\n".join(lines[i + 1:j])))
            i = j
        i += 1
    return out


def find_mmdc() -> str:
    exe = shutil.which("mmdc")
    if exe:
        return exe
    local = ROOT / ".tools" / "mmdc" / "node_modules" / ".bin" / ("mmdc.cmd" if os.name == "nt" else "mmdc")
    if local.exists():
        return str(local)
    sys.exit("mermaid-cli not found: npm install -g @mermaid-js/mermaid-cli")


def main() -> None:
    mmdc = find_mmdc()
    browser = next((b for b in BROWSERS if b and Path(b).exists()), None)
    OUT.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp())
    pcfg = tmp / "puppeteer.json"
    pcfg.write_text(json.dumps({"executablePath": browser, "args": ["--no-sandbox"]} if browser else {}))
    mcfg = tmp / "mermaid.json"
    mcfg.write_text(json.dumps({"theme": "default", "themeVariables": {"fontSize": "15px"}}))
    env = dict(os.environ)
    node_dir = ROOT / ".tools" / "node"
    if node_dir.exists():
        env["PATH"] = str(node_dir) + os.pathsep + env["PATH"]
    total = failed = 0
    for doc in DOCS:
        for name, src in extract(doc):
            total += 1
            mmd = OUT / f"{name}.mmd"
            mmd.write_text(src + "\n", encoding="utf-8")
            for ext, extra in (("svg", []), ("png", ["-s", "2"])):
                r = subprocess.run([mmdc, "-i", str(mmd), "-o", str(OUT / f"{name}.{ext}"), "-b", "white",
                                    "-p", str(pcfg), "-c", str(mcfg), *extra],
                                   capture_output=True, text=True, env=env, shell=os.name == "nt")
                if r.returncode != 0:
                    failed += 1
                    print(f"FAILED {name}.{ext}: {(r.stderr or r.stdout).strip()[-400:]}")
                    break
            else:
                print(f"ok  {name}")
    print(f"{total - failed}/{total} diagrams rendered into {OUT}")


if __name__ == "__main__":
    main()
