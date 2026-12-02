# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""ChronoSpec: Four-Stage Constraint-Ledger & Deterministic Verification Harness.

Built on top of `taskbridge.Relay` and headless Pi (`@earendil-works/pi-coding-agent`),
ChronoSpec executes every task through four disciplined stages:

1. Read-Only Workspace & Revision Triage:
   Inventories `session.workdir` inside the task container (path, extension,
   size, mtime) and flags revision/status tags (`Rev`, `Final`, `Draft`,
   `Superseded`, `IFC`, `Issued for Construction`, dates) so outdated or
   superseded documents are quarantined from active engineering assumptions.
2. Persistent Constraint Ledger (`/tmp/chronospec_constraints.json`):
   Extracts and persists a structured JSON ledger inside the task container
   locking in authoritative vs. quarantined source files, explicit engineering
   code thresholds and boundary conditions, and exact required deliverable
   paths, formats, schemas, and units.
3. Domain-Routed Execution & Pre-Edit Snapshotting:
   Snapshots original input files to `/tmp/chronospec_backup/` before any
   workspace mutation, then launches headless Pi (`--thinking max`) with
   `task-tools.ts` and all `session.mcp_servers` proxied through
   `taskbridge.Relay`, guided by ChronoSpec's domain-routed system instructions.
4. Deterministic Verification Gate & Targeted Repair:
   Runs a standalone Python verification audit inside the task container
   against `/tmp/chronospec_constraints.json` checking deliverable existence,
   non-zero size, format/sheet integrity, and numeric/equation consistency.
   If any check fails and time permits, triggers one targeted Pi repair pass
   with the exact failure diagnostics before returning `session.final_message`.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
import pathlib
import posixpath
import re
import shlex
import shutil
import subprocess
import tempfile
from typing import Any

import taskbridge

HERE = pathlib.Path(__file__).resolve().parent
# npm ci, from package-lock.json
PI = shutil.which("pi") or str(HERE / "node_modules" / ".bin" / "pi")
# pi's --thinking level: off, minimal, low, medium, high, xhigh or max
THINKING = "max"
# Reserve time before the deadline for verification + targeted repair on long
# tasks (shrunk automatically on short tasks by taskbridge.time_share).
PRIMARY_STOP_BEFORE_SEC = 300
STOP_BEFORE_SEC = 90
CATALOG_TIMEOUT_SEC = 30
MIN_VERIFY_REMAINING_SEC = 45
MIN_REPAIR_REMAINING_SEC = 120
SAFETY_BUFFER_FACTOR = 0.95

# Task-container paths (strictly outside session.workdir so we never pollute
# deliverables or violate "do not create any other files" instructions).
TRIAGE_SCRIPT_PATH = "/tmp/chronospec_triage.py"
TRIAGE_OUTPUT_PATH = "/tmp/chronospec_triage.json"
LEDGER_PATH = "/tmp/chronospec_constraints.json"
BACKUP_SCRIPT_PATH = "/tmp/chronospec_backup.py"
BACKUP_DIR = "/tmp/chronospec_backup"
BACKUP_MANIFEST_PATH = "/tmp/chronospec_backup/manifest.json"
VERIFY_SCRIPT_PATH = "/tmp/chronospec_verify.py"
VERIFY_REPORT_PATH = "/tmp/chronospec_verification_report.json"

# Request features the Google Cloud route for Claude refuses. pi leaves them
# out, and the Anthropic API works without them too.
COMPAT = {
    "supportsStrictTools": False,
    "supportsMidConvoEffort": False,
    "supportsMidConvoSystemMessages": False,
    "supportsMidConvoToolChanges": False,
}
# A model pi's catalog does not know gets these limits; tune them for yours.
UNKNOWN_MODEL = {"input": ["text"], "contextWindow": 128000, "maxTokens": 16384}

# Known file extensions used when parsing deliverable paths from instructions.
DELIVERABLE_EXTENSIONS = frozenset({
    ".xlsx", ".xls", ".xlsm", ".csv", ".tsv",
    ".pdf", ".docx", ".doc", ".pptx", ".rtf",
    ".md", ".markdown", ".txt", ".json", ".yaml", ".yml", ".xml", ".html",
    ".dxf", ".dwg", ".ifc", ".step", ".stp", ".iges", ".igs", ".stl", ".obj",
    ".py", ".sh", ".sql", ".inp", ".idf", ".epw", ".fds",
    ".png", ".jpg", ".jpeg", ".svg", ".webp",
    ".eml", ".msg", ".zip",
})

# Regex patterns for engineering codes & standards.
CODE_PATTERNS = (
    r"\bASCE\s*(?:/SEI\s*)?\d+(?:-\d+)?\b",
    r"\bAISC\s*\d+(?:-\d+)?\b",
    r"\bACI\s*\d+(?:\.\d+)?(?:-\d+)?\b",
    r"\bAISI\s*S\d+(?:-\d+)?\b",
    r"\bNEC(?:\s*\d{4})?\b",
    r"\bNFPA\s*\d+[A-Z]?(?:-\d+)?\b",
    r"\bASHRAE\s*(?:Standard\s*)?\d+(?:\.\d+)?(?:-\d+)?\b",
    r"\bIBC(?:\s*\d{4})?\b",
    r"\bIMC(?:\s*\d{4})?\b",
    r"\bIPC(?:\s*\d{4})?\b",
    r"\bIECC(?:\s*\d{4})?\b",
    r"\bIEEE\s*(?:Std\s*)?\d+(?:\.\d+)?(?:-\d+)?\b",
    r"\bAASHTO(?:\s*LRFD)?\b",
    r"\bASTM\s*[A-Z]\d+(?:[/-]\d+)?\b",
    r"\bASME\s*[A-Z]?\d+(?:\.\d+)?\b",
    r"\bISO\s*\d+(?:-\d+)?\b",
    r"\bEN\s*\d+(?:-\d+)?\b",
    r"\bAWS\s*D\d+\.\d+\b",
    r"\bTMS\s*\d+(?:/\d+)?\b",
    r"\bNDS(?:\s*\d{4})?\b",
    r"\bSMACNA\b",
    r"\bOSHA(?:\s*\d+(?:\.\d+)?)?\b",
    r"\bAPI\s*\d+[A-Z]?\b",
    r"\bUL\s*\d+[A-Z]?\b",
    r"\bNEMA\s*[A-Z0-9-]+\b",
)

UNIT_PATTERNS = (
    r"\b(?:kN|MN|N|kip|kips|lbf|lb|lbs|ton|tons|kg|kPa|MPa|GPa|Pa|psi|ksi|psf|ksf|bar)\b",
    r"\b(?:mm|cm|m|km|in|ft|yd|mil|mils)\b",
    r"\b(?:kW|MW|GW|W|kVA|MVA|VA|kVAR|V|kV|mV|A|kA|mA|Hz|ohm|ohms)\b",
    r"\b(?:gpm|GPM|cfm|CFM|L/s|L/min|m3/s|m3/h|fps|ft/s|m/s|fpm|BTU/h|BTU/hr|MBH|TR)\b",
    r"(?:°C|°F|\bdegC\b|\bdegF\b|\bK\b)",
)

# Standalone Python script executed read-only inside the task container for Stage 1.
_TRIAGE_SCRIPT = r'''#!/usr/bin/env python3
"""ChronoSpec Stage 1: Read-only workspace inventory & revision triage."""

from __future__ import annotations

import datetime as dt
import json
import os
import posixpath
import re
import sys

MAX_FILES = 5000
SKIP_DIRS = {".git", "__pycache__", "node_modules", ".venv", ".mypy_cache"}

QUARANTINE_TAG_RE = re.compile(
    r"(?:^|[\s._\-/(\[])("
    r"superseded|obsolete|void|deprecated|archived?|old|draft|prelim(?:inary)?|"
    r"wip|for[\s._\-]?review|not[\s._\-]?for[\s._\-]?construction|"
    r"backup|bak|copy|redline|markup|outdated|previous|prior"
    r")(?=$|[\s._\-/)\]])",
    re.IGNORECASE,
)

AUTHORITATIVE_TAG_RE = re.compile(
    r"(?:^|[\s._\-/(\[])("
    r"issued[\s._\-]?for[\s._\-]?construction|ifc|as[\s._\-]?built|"
    r"final|approved|record|conformed|addendum|bulletin|asi|rfi|eor"
    r")(?=$|[\s._\-/)\]])",
    re.IGNORECASE,
)

REV_RE = re.compile(
    r"(?:^|[\s._\-/(\[])("
    r"(?:rev(?:ision)?[\s._\-]?([0-9]+(?:\.[0-9]+)?|[a-z]))|"
    r"(?:v(?:er(?:sion)?)?[\s._\-]?([0-9]+(?:\.[0-9]+)?))|"
    r"(?:r([0-9]{1,2}))"
    r")(?=$|[\s._\-/)\]])",
    re.IGNORECASE,
)

DATE_ISO_RE = re.compile(r"(?<!\d)(20\d{2})[-_.]?(0[1-9]|1[0-2])[-_.]?(0[1-9]|[12]\d|3[01])(?!\d)")
DATE_US_RE = re.compile(r"(?<!\d)(0[1-9]|1[0-2])[-_.](0[1-9]|[12]\d|3[01])[-_.](20\d{2})(?!\d)")

STRIP_FOR_STEM_RE = re.compile(
    r"(?:^|[\s._\-(\[])(?:"
    r"issued[\s._\-]?for[\s._\-]?construction|not[\s._\-]?for[\s._\-]?construction|"
    r"for[\s._\-]?review|as[\s._\-]?built|superseded|obsolete|void|deprecated|"
    r"archived?|old|draft|prelim(?:inary)?|wip|backup|bak|copy|redline|markup|"
    r"outdated|previous|prior|final|approved|record|conformed|ifc|ifp|ift|"
    r"rev(?:ision)?[\s._\-]?(?:[0-9]+(?:\.[0-9]+)?|[a-z])|"
    r"v(?:er(?:sion)?)?[\s._\-]?[0-9]+(?:\.[0-9]+)?|"
    r"r[0-9]{1,2}|"
    r"20\d{2}[-_.]?(?:0[1-9]|1[0-2])[-_.]?(?:0[1-9]|[12]\d|3[01])|"
    r"(?:0[1-9]|1[0-2])[-_.](?:0[1-9]|[12]\d|3[01])[-_.]20\d{2}"
    r")(?=$|[\s._\-)\]])",
    re.IGNORECASE,
)

EXT_CATEGORY = {
    ".xlsx": "spreadsheet", ".xls": "spreadsheet", ".xlsm": "spreadsheet",
    ".csv": "spreadsheet", ".tsv": "spreadsheet",
    ".pdf": "pdf_drawing_or_spec",
    ".docx": "document", ".doc": "document", ".md": "document",
    ".txt": "document", ".rtf": "document", ".pptx": "document",
    ".dxf": "cad_bim", ".dwg": "cad_bim", ".ifc": "cad_bim",
    ".step": "cad_bim", ".stp": "cad_bim", ".iges": "cad_bim",
    ".igs": "cad_bim", ".stl": "cad_bim", ".obj": "cad_bim",
    ".eml": "email", ".msg": "email",
    ".py": "code_or_data", ".json": "code_or_data", ".yaml": "code_or_data",
    ".yml": "code_or_data", ".xml": "code_or_data", ".inp": "code_or_data",
    ".idf": "code_or_data", ".fds": "code_or_data", ".sql": "code_or_data",
    ".png": "image", ".jpg": "image", ".jpeg": "image", ".svg": "image",
}


def parse_rev_value(text: str) -> tuple[list[str], float]:
    tags: list[str] = []
    best_rev = -1.0
    for m in REV_RE.finditer(text):
        full = m.group(1).strip()
        tags.append(full)
        token = m.group(2) or m.group(3) or m.group(4) or ""
        if token.isalpha() and len(token) == 1:
            # Map letter revisions A=1..Z=26 (slightly below numeric rev scale or comparable)
            val = float(ord(token.upper()) - ord("A") + 1)
        else:
            try:
                val = float(token)
            except ValueError:
                val = 0.0
        if val > best_rev:
            best_rev = val
    return tags, best_rev


def parse_dates(text: str) -> tuple[list[str], int]:
    found: list[str] = []
    best_ymd = 0
    for m in DATE_ISO_RE.finditer(text):
        y, mo, d = m.group(1), m.group(2), m.group(3)
        iso = f"{y}-{mo}-{d}"
        if iso not in found:
            found.append(iso)
        best_ymd = max(best_ymd, int(f"{y}{mo}{d}"))
    for m in DATE_US_RE.finditer(text):
        mo, d, y = m.group(1), m.group(2), m.group(3)
        iso = f"{y}-{mo}-{d}"
        if iso not in found:
            found.append(iso)
        best_ymd = max(best_ymd, int(f"{y}{mo}{d}"))
    return found, best_ymd


def status_score(q_tags: list[str], a_tags: list[str]) -> int:
    q_lower = {t.lower().replace("_", " ").replace("-", " ") for t in q_tags}
    a_lower = {t.lower().replace("_", " ").replace("-", " ") for t in a_tags}
    if q_lower & {"superseded", "obsolete", "void", "deprecated", "outdated"}:
        return -3
    if q_lower & {"archive", "archived", "old", "backup", "bak", "previous", "prior"}:
        return -2
    if q_lower:
        return -1
    if any("issued for construction" in t or t == "ifc" for t in a_lower):
        return 3
    if a_lower & {"final", "approved", "as built", "record", "conformed"}:
        return 2
    if a_lower:
        return 1
    return 0


def normalized_group(rel_path: str) -> str:
    parent = posixpath.dirname(rel_path)
    base = posixpath.basename(rel_path)
    stem, ext = posixpath.splitext(base)
    cleaned = STRIP_FOR_STEM_RE.sub(" ", stem)
    cleaned = re.sub(r"[\s._\-()\[\]]+", "_", cleaned).strip("_").lower()
    if not cleaned:
        cleaned = stem.lower()
    # Strip archive/old directory prefixes so archived siblings still group with active files
    norm_parent = re.sub(
        r"(?:^|/)(?:archive|archived|old|superseded|drafts?|preliminary|obsolete)(?=/|$)",
        "",
        parent,
        flags=re.IGNORECASE,
    ).strip("/").lower()
    return f"{norm_parent}/{cleaned}{ext.lower()}" if norm_parent else f"{cleaned}{ext.lower()}"


def main() -> None:
    workdir = sys.argv[1] if len(sys.argv) > 1 else os.getcwd()
    out_path = sys.argv[2] if len(sys.argv) > 2 else "/tmp/chronospec_triage.json"
    entries = []
    ext_counts: dict[str, int] = {}
    total_bytes = 0
    truncated = False

    if os.path.isdir(workdir):
        for root, dirs, files in os.walk(workdir, followlinks=False):
            dirs[:] = sorted(d for d in dirs if d not in SKIP_DIRS)
            for fname in sorted(files):
                if len(entries) >= MAX_FILES:
                    truncated = True
                    break
                full = os.path.join(root, fname)
                rel = os.path.relpath(full, workdir).replace(os.sep, "/")
                try:
                    st = os.lstat(full)
                except OSError:
                    continue
                if os.path.islink(full):
                    try:
                        st = os.stat(full)
                    except OSError:
                        pass
                size = int(st.st_size)
                mtime_epoch = float(st.st_mtime)
                mtime_iso = dt.datetime.fromtimestamp(
                    mtime_epoch, tz=dt.timezone.utc
                ).isoformat()
                total_bytes += size
                ext = os.path.splitext(fname)[1].lower()
                ext_counts[ext or "(none)"] = ext_counts.get(ext or "(none)", 0) + 1

                q_tags = [m.group(1).strip() for m in QUARANTINE_TAG_RE.finditer(rel)]
                a_tags = [m.group(1).strip() for m in AUTHORITATIVE_TAG_RE.finditer(rel)]
                rev_tags, rev_num = parse_rev_value(rel)
                dates, best_date = parse_dates(rel)
                all_tags = list(dict.fromkeys(a_tags + q_tags + rev_tags))
                s_score = status_score(q_tags, a_tags)
                group = normalized_group(rel)

                entries.append({
                    "path": full,
                    "rel_path": rel,
                    "name": fname,
                    "extension": ext,
                    "size": size,
                    "mtime": mtime_iso,
                    "mtime_epoch": mtime_epoch,
                    "revision_tags": all_tags,
                    "quarantine_tags": list(dict.fromkeys(q_tags)),
                    "authoritative_tags": list(dict.fromkeys(a_tags)),
                    "dates": dates,
                    "logical_group": group,
                    "domain_category": EXT_CATEGORY.get(ext, "other"),
                    "_rank": (s_score, rev_num, best_date, mtime_epoch),
                    "status": "authoritative",
                    "quarantine_reason": "",
                })
            if truncated:
                break

    # Step 1: Flag explicit quarantine tags.
    for item in entries:
        if item["quarantine_tags"]:
            item["status"] = "quarantined"
            item["quarantine_reason"] = (
                "Explicit non-authoritative revision/status tag(s): "
                + ", ".join(item["quarantine_tags"])
            )

    # Step 2: Compare sibling revisions within each logical_group.
    groups: dict[str, list[dict]] = {}
    for item in entries:
        groups.setdefault(item["logical_group"], []).append(item)

    revision_groups = {}
    for gname, members in groups.items():
        if len(members) < 2:
            continue
        # Only treat as a revision family if at least one member has a revision tag,
        # status tag, or date in its path/filename.
        has_rev_signal = any(
            m["revision_tags"] or m["dates"] for m in members
        )
        if not has_rev_signal:
            continue
        ranked = sorted(members, key=lambda x: x["_rank"], reverse=True)
        winner = ranked[0]
        # If every member had a quarantine tag (e.g., all drafts), promote the latest
        # only as a note, keeping explicit superseded/void quarantined.
        if winner["status"] == "quarantined" and winner["_rank"][0] >= -1:
            winner["status"] = "authoritative"
            winner["quarantine_reason"] = ""
        superseded_names = []
        for loser in ranked[1:]:
            if loser["_rank"][:3] < winner["_rank"][:3] or loser["quarantine_tags"]:
                loser["status"] = "quarantined"
                if not loser["quarantine_reason"]:
                    w_info = ", ".join(winner["revision_tags"] + winner["dates"]) or winner["mtime"]
                    loser["quarantine_reason"] = (
                        f"Superseded by newer revision '{winner['rel_path']}' ({w_info})"
                    )
                superseded_names.append(loser["rel_path"])
        if superseded_names:
            revision_groups[gname] = {
                "authoritative": winner["rel_path"],
                "superseded": superseded_names,
            }

    for item in entries:
        item.pop("_rank", None)

    authoritative = [e for e in entries if e["status"] == "authoritative"]
    quarantined = [e for e in entries if e["status"] == "quarantined"]

    result = {
        "workdir": workdir,
        "total_files": len(entries),
        "total_bytes": total_bytes,
        "truncated_inventory": truncated,
        "extension_counts": ext_counts,
        "authoritative_files": authoritative,
        "quarantined_files": quarantined,
        "revision_groups": revision_groups,
    }
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2)
    print(json.dumps({
        "ok": True,
        "total_files": len(entries),
        "authoritative_count": len(authoritative),
        "quarantined_count": len(quarantined),
        "revision_groups": len(revision_groups),
    }))


if __name__ == "__main__":
    main()
'''

# Standalone Python script executed inside the task container for Stage 3 pre-edit snapshotting.
_BACKUP_SCRIPT = r'''#!/usr/bin/env python3
"""ChronoSpec Stage 3: Pre-edit workspace snapshot into /tmp/chronospec_backup/."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys

MAX_FILE_BYTES = 50 * 1024 * 1024     # 50 MiB per file cap
MAX_TOTAL_BYTES = 250 * 1024 * 1024   # 250 MiB total backup cap (safe inside 1 GB /tmp)
SKIP_DIRS = {".git", "__pycache__", "node_modules", ".venv"}


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> None:
    workdir = sys.argv[1] if len(sys.argv) > 1 else os.getcwd()
    backup_root = sys.argv[2] if len(sys.argv) > 2 else "/tmp/chronospec_backup"
    files_dir = os.path.join(backup_root, "files")
    manifest_path = os.path.join(backup_root, "manifest.json")
    os.makedirs(files_dir, exist_ok=True)

    backed_up = {}
    skipped = []
    total_copied = 0

    if os.path.isdir(workdir):
        for root, dirs, files in os.walk(workdir, followlinks=False):
            dirs[:] = sorted(d for d in dirs if d not in SKIP_DIRS)
            for fname in sorted(files):
                src = os.path.join(root, fname)
                rel = os.path.relpath(src, workdir).replace(os.sep, "/")
                if os.path.islink(src):
                    skipped.append({"rel_path": rel, "reason": "symlink"})
                    continue
                try:
                    size = os.path.getsize(src)
                except OSError as exc:
                    skipped.append({"rel_path": rel, "reason": str(exc)})
                    continue
                if size > MAX_FILE_BYTES:
                    skipped.append({"rel_path": rel, "reason": f"size {size} > {MAX_FILE_BYTES}"})
                    continue
                if total_copied + size > MAX_TOTAL_BYTES:
                    skipped.append({"rel_path": rel, "reason": "backup budget cap reached"})
                    continue
                dst = os.path.join(files_dir, rel)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                try:
                    shutil.copy2(src, dst)
                    digest = sha256_file(src)
                except OSError as exc:
                    skipped.append({"rel_path": rel, "reason": str(exc)})
                    continue
                total_copied += size
                backed_up[rel] = {
                    "src_path": src,
                    "backup_path": dst,
                    "size": size,
                    "sha256": digest,
                }

    manifest = {
        "workdir": workdir,
        "backup_dir": files_dir,
        "backed_up_count": len(backed_up),
        "skipped_count": len(skipped),
        "total_bytes": total_copied,
        "files": backed_up,
        "skipped": skipped,
    }
    with open(manifest_path, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, indent=2)
    print(json.dumps({
        "ok": True,
        "backed_up_count": len(backed_up),
        "skipped_count": len(skipped),
        "total_bytes": total_copied,
    }))


if __name__ == "__main__":
    main()
'''

# Standalone Python script executed inside the task container for Stage 4 verification.
_VERIFY_SCRIPT = r'''#!/usr/bin/env python3
"""ChronoSpec Stage 4: Deterministic deliverable & constraint verification gate."""

from __future__ import annotations

import ast
import csv
import datetime as dt
import hashlib
import json
import math
import operator
import os
import posixpath
import re
import sys
import xml.etree.ElementTree as ET
import zipfile

EXCEL_ERRORS = (
    "#REF!", "#DIV/0!", "#VALUE!", "#NAME?", "#N/A", "#NUM!", "#NULL!", "Err:"
)
DCR_HEADER_RE = re.compile(
    r"(?:^|[\s_\-/])(dcr|d/c|demand[\s_\-/]*to[\s_\-/]*capacity|demand[\s_\-/]*capacity|"
    r"utilization|unity[\s_\-/]*check|stress[\s_\-/]*ratio)(?:$|[\s_\-/(%])",
    re.IGNORECASE,
)

SAFE_BINOPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.Pow: operator.pow,
    ast.Mod: operator.mod,
}
SAFE_UNARY = {
    ast.UAdd: operator.pos,
    ast.USub: operator.neg,
}
SAFE_FUNCS = {
    "abs": abs,
    "min": min,
    "max": max,
    "round": round,
    "sqrt": math.sqrt,
    "pow": pow,
}


def safe_eval_math(expr: str) -> float:
    tree = ast.parse(str(expr), mode="eval")

    def _eval(node: ast.AST) -> float:
        if isinstance(node, ast.Expression):
            return _eval(node.body)
        if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
            return float(node.value)
        if isinstance(node, ast.UnaryOp) and type(node.op) in SAFE_UNARY:
            return float(SAFE_UNARY[type(node.op)](_eval(node.operand)))
        if isinstance(node, ast.BinOp) and type(node.op) in SAFE_BINOPS:
            return float(SAFE_BINOPS[type(node.op)](_eval(node.left), _eval(node.right)))
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in SAFE_FUNCS
        ):
            args = [_eval(a) for a in node.args]
            return float(SAFE_FUNCS[node.func.id](*args))
        raise ValueError(f"unsupported expression element: {ast.dump(node)}")

    val = _eval(tree)
    if not math.isfinite(val):
        raise ValueError(f"non-finite value: {val}")
    return val


def compare_op(lhs: float, op: str, rhs: float, rel_tol: float = 1e-3, abs_tol: float = 1e-6) -> bool:
    op = op.strip()
    if op == "<=":
        return lhs <= rhs + abs_tol
    if op == "<":
        return lhs < rhs
    if op == ">=":
        return lhs >= rhs - abs_tol
    if op == ">":
        return lhs > rhs
    if op in ("==", "="):
        return math.isclose(lhs, rhs, rel_tol=rel_tol, abs_tol=abs_tol)
    raise ValueError(f"unsupported operator: {op}")


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def check_dcr_value(val, dcr_limit: float | None) -> str | None:
    if dcr_limit is None:
        return None
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        fval = float(val)
    elif isinstance(val, str):
        s = val.strip().rstrip("%")
        try:
            fval = float(s)
            if val.strip().endswith("%"):
                fval /= 100.0
        except ValueError:
            return None
    else:
        return None
    if not math.isfinite(fval):
        return f"non-finite numeric value ({val})"
    # Ignore obvious non-ratio values like year/ID (> 20) unless clearly a ratio failure
    if dcr_limit < fval <= 20.0:
        return f"value {fval:.4g} exceeds governing DCR limit {dcr_limit}"
    return None


def verify_xlsx(path: str, spec: dict, dcr_limit: float | None, failures: list[str], warnings: list[str]) -> dict:
    info = {"format": "xlsx", "sheets": [], "formula_errors": [], "dcr_violations": []}
    if not zipfile.is_zipfile(path):
        failures.append(f"{path}: invalid .xlsx archive (not a valid ZIP file)")
        return info

    # Validate XML structure via zipfile first (works even without openpyxl).
    try:
        with zipfile.ZipFile(path, "r") as zf:
            names = set(zf.namelist())
            if "xl/workbook.xml" not in names:
                failures.append(f"{path}: corrupted .xlsx (missing xl/workbook.xml)")
                return info
            wb_xml = ET.fromstring(zf.read("xl/workbook.xml"))
            sheet_names = [
                el.attrib.get("name", "")
                for el in wb_xml.iter()
                if el.tag.endswith("}sheet") or el.tag == "sheet"
            ]
            info["sheets"] = sheet_names
    except Exception as exc:
        failures.append(f"{path}: failed to read .xlsx structure: {exc}")
        return info

    if not info["sheets"]:
        failures.append(f"{path}: workbook has no worksheets")
        return info

    # Check required sheets (case-insensitive).
    lower_sheets = {s.lower(): s for s in info["sheets"]}
    for req_sheet in spec.get("required_sheets") or []:
        if req_sheet.lower() not in lower_sheets:
            failures.append(
                f"{path}: missing required worksheet '{req_sheet}' (found: {info['sheets']})"
            )

    # Deep cell/formula/value audit with openpyxl if installed; else stdlib XML scan.
    try:
        import openpyxl  # type: ignore

        wb_vals = openpyxl.load_workbook(path, data_only=True, read_only=True)
        wb_forms = openpyxl.load_workbook(path, data_only=False, read_only=True)
        req_cols = [c.lower() for c in (spec.get("required_columns") or [])]
        found_cols: set[str] = set()
        non_empty_cells = 0
        uncached_formulas = 0

        for sname in wb_vals.sheetnames:
            ws_v = wb_vals[sname]
            ws_f = wb_forms[sname]
            dcr_col_indices: dict[int, str] = {}
            for r_idx, (row_v, row_f) in enumerate(
                zip(ws_v.iter_rows(values_only=True), ws_f.iter_rows(values_only=True)),
                start=1,
            ):
                if r_idx > 5000:
                    break
                for c_idx, val in enumerate(row_v):
                    fval = row_f[c_idx] if c_idx < len(row_f) else None
                    if val is not None or fval is not None:
                        non_empty_cells += 1
                    if isinstance(fval, str) and fval.startswith("=") and val is None:
                        uncached_formulas += 1
                    if isinstance(val, str):
                        for err_tok in EXCEL_ERRORS:
                            if err_tok in val:
                                info["formula_errors"].append(f"{sname}!R{r_idx}C{c_idx+1}: {val}")
                        if r_idx <= 15:
                            low = val.strip().lower()
                            for rc in req_cols:
                                if rc in low:
                                    found_cols.add(rc)
                            if DCR_HEADER_RE.search(val):
                                dcr_col_indices[c_idx] = val.strip()
                    elif isinstance(val, float) and not math.isfinite(val):
                        info["formula_errors"].append(f"{sname}!R{r_idx}C{c_idx+1}: non-finite {val}")
                    if c_idx in dcr_col_indices and r_idx > 1:
                        v_err = check_dcr_value(val, dcr_limit)
                        if v_err:
                            info["dcr_violations"].append(
                                f"{sname}!R{r_idx}C{c_idx+1} ({dcr_col_indices[c_idx]}): {v_err}"
                            )
        wb_vals.close()
        wb_forms.close()

        if non_empty_cells == 0:
            failures.append(f"{path}: workbook contains zero populated cells")
        if info["formula_errors"]:
            failures.append(
                f"{path}: Excel formula/value error(s): "
                + "; ".join(info["formula_errors"][:10])
            )
        if info["dcr_violations"]:
            failures.append(
                f"{path}: governing DCR threshold violation(s): "
                + "; ".join(info["dcr_violations"][:10])
            )
        for rc in req_cols:
            if rc not in found_cols:
                warnings.append(f"{path}: expected column header '{rc}' not detected in first 15 rows")
        if uncached_formulas > 0:
            warnings.append(
                f"{path}: {uncached_formulas} formula cell(s) have no cached value "
                "(recalculate via LibreOffice if downstream tools read cached values)"
            )
    except ImportError:
        # Pure stdlib scan of sharedStrings.xml and worksheet XMLs for Excel error tokens.
        try:
            with zipfile.ZipFile(path, "r") as zf:
                for member in zf.namelist():
                    if member.startswith("xl/worksheets/") or member == "xl/sharedStrings.xml":
                        text = zf.read(member).decode("utf-8", "replace")
                        for err_tok in EXCEL_ERRORS:
                            if f">{err_tok}<" in text:
                                info["formula_errors"].append(f"{member}: {err_tok}")
            if info["formula_errors"]:
                failures.append(
                    f"{path}: Excel formula/value error(s): "
                    + "; ".join(info["formula_errors"][:10])
                )
        except Exception as exc:
            warnings.append(f"{path}: stdlib XML scan warning: {exc}")
    except Exception as exc:
        failures.append(f"{path}: openpyxl verification error: {exc}")
    return info


def verify_csv(path: str, spec: dict, dcr_limit: float | None, failures: list[str], warnings: list[str]) -> dict:
    delim = "\t" if path.lower().endswith(".tsv") else ","
    info = {"format": "csv", "rows": 0, "columns": []}
    try:
        with open(path, "r", encoding="utf-8-sig", newline="") as fh:
            reader = csv.reader(fh, delimiter=delim)
            rows = []
            for idx, row in enumerate(reader):
                rows.append(row)
                if idx >= 10000:
                    break
    except Exception as exc:
        failures.append(f"{path}: failed to parse delimited file: {exc}")
        return info

    if not rows:
        failures.append(f"{path}: CSV/TSV file has 0 rows")
        return info
    headers = [c.strip() for c in rows[0]]
    info["columns"] = headers
    info["rows"] = len(rows)

    header_low = [h.lower() for h in headers]
    for req_col in spec.get("required_columns") or []:
        if not any(req_col.lower() in h for h in header_low):
            failures.append(f"{path}: missing required column '{req_col}' (found: {headers[:20]})")

    dcr_indices = {i: h for i, h in enumerate(headers) if DCR_HEADER_RE.search(h)}
    bad_cells = []
    dcr_bad = []
    for r_idx, row in enumerate(rows[1:], start=2):
        for c_idx, cell in enumerate(row):
            s = cell.strip()
            if s.lower() in ("nan", "inf", "-inf", "+inf") or any(e in s for e in EXCEL_ERRORS):
                bad_cells.append(f"R{r_idx}C{c_idx+1}={s!r}")
            if c_idx in dcr_indices:
                v_err = check_dcr_value(s, dcr_limit)
                if v_err:
                    dcr_bad.append(f"R{r_idx} ({dcr_indices[c_idx]}): {v_err}")

    if bad_cells:
        failures.append(f"{path}: invalid numeric/error cell(s): " + "; ".join(bad_cells[:10]))
    if dcr_bad:
        failures.append(f"{path}: DCR threshold violation(s): " + "; ".join(dcr_bad[:10]))
    if len(rows) == 1:
        warnings.append(f"{path}: CSV/TSV has header row only and 0 data rows")
    return info


def verify_json(path: str, spec: dict, dcr_limit: float | None, failures: list[str], warnings: list[str]) -> dict:
    info = {"format": "json"}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except Exception as exc:
        failures.append(f"{path}: invalid JSON: {exc}")
        return info

    if data in (None, {}, []):
        failures.append(f"{path}: JSON payload is empty")
        return info

    if isinstance(data, dict):
        keys = set(data.keys())
        info["top_level_keys"] = sorted(keys)[:50]
        for rk in spec.get("required_keys") or []:
            if rk not in keys:
                failures.append(f"{path}: missing required JSON key '{rk}'")

    # Recursive check for NaN/Inf and DCR violations in JSON objects.
    bad_nums = []
    dcr_bad = []

    def walk(obj, prefix="$"):
        if isinstance(obj, dict):
            for k, v in obj.items():
                p = f"{prefix}.{k}"
                if DCR_HEADER_RE.search(str(k)):
                    err = check_dcr_value(v, dcr_limit)
                    if err:
                        dcr_bad.append(f"{p}: {err}")
                walk(v, p)
        elif isinstance(obj, list):
            for i, v in enumerate(obj[:500]):
                walk(v, f"{prefix}[{i}]")
        elif isinstance(obj, float) and not math.isfinite(obj):
            bad_nums.append(f"{prefix}={obj}")

    walk(data)
    if bad_nums:
        failures.append(f"{path}: non-finite JSON value(s): " + "; ".join(bad_nums[:10]))
    if dcr_bad:
        failures.append(f"{path}: DCR threshold violation(s): " + "; ".join(dcr_bad[:10]))
    return info


def verify_pdf(path: str, failures: list[str], warnings: list[str]) -> dict:
    info = {"format": "pdf"}
    try:
        with open(path, "rb") as fh:
            head = fh.read(16)
            fh.seek(0)
            raw = fh.read()
    except OSError as exc:
        failures.append(f"{path}: unreadable PDF: {exc}")
        return info
    if not head.startswith(b"%PDF-"):
        failures.append(f"{path}: invalid PDF header (does not start with %PDF-)")
        return info
    try:
        import pypdf  # type: ignore
        reader = pypdf.PdfReader(path)
        info["pages"] = len(reader.pages)
        if len(reader.pages) == 0:
            failures.append(f"{path}: PDF has 0 pages")
    except ImportError:
        if b"%%EOF" not in raw[-2048:]:
            warnings.append(f"{path}: PDF trailing %%EOF marker not found near end of file")
    except Exception as exc:
        failures.append(f"{path}: corrupted PDF: {exc}")
    return info


def verify_docx(path: str, failures: list[str]) -> dict:
    info = {"format": "docx"}
    if not zipfile.is_zipfile(path):
        failures.append(f"{path}: invalid .docx archive (not a valid ZIP file)")
        return info
    try:
        with zipfile.ZipFile(path, "r") as zf:
            if "word/document.xml" not in zf.namelist():
                failures.append(f"{path}: corrupted .docx (missing word/document.xml)")
                return info
            root = ET.fromstring(zf.read("word/document.xml"))
            text = "".join(root.itertext()).strip()
            info["text_chars"] = len(text)
            if not text:
                failures.append(f"{path}: .docx contains no text")
    except Exception as exc:
        failures.append(f"{path}: failed to parse .docx: {exc}")
    return info


def verify_text_like(path: str, ext: str, failures: list[str], warnings: list[str]) -> dict:
    info = {"format": ext.lstrip(".") or "text"}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            text = fh.read()
    except UnicodeDecodeError as exc:
        failures.append(f"{path}: not valid UTF-8 text: {exc}")
        return info
    except OSError as exc:
        failures.append(f"{path}: unreadable file: {exc}")
        return info

    stripped = text.strip()
    info["chars"] = len(text)
    if not stripped:
        failures.append(f"{path}: file is empty or whitespace-only")
        return info

    if ext == ".py":
        try:
            ast.parse(text, filename=path)
        except SyntaxError as exc:
            failures.append(f"{path}: Python syntax error at line {exc.lineno}: {exc.msg}")
    elif ext in (".yaml", ".yml"):
        try:
            import yaml  # type: ignore
            parsed = yaml.safe_load(text)
            if parsed is None:
                failures.append(f"{path}: YAML file parses to null/empty")
        except ImportError:
            pass
        except Exception as exc:
            failures.append(f"{path}: invalid YAML: {exc}")
    elif ext == ".dxf":
        upper = text.upper()
        if "SECTION" not in upper or "EOF" not in upper:
            failures.append(f"{path}: invalid DXF structure (missing SECTION or EOF)")
    elif ext == ".ifc":
        if "ISO-10303-21" not in text or "END-ISO-10303-21" not in text:
            failures.append(f"{path}: invalid IFC STEP structure")
    elif ext in (".md", ".markdown", ".txt", ".html"):
        if re.search(r"\[\s*(?:TBD|INSERT\b[^\]]*|PLACEHOLDER)\s*\]", text):
            warnings.append(f"{path}: contains unresolved bracket placeholder (e.g., [TBD]/[INSERT])")
    return info


def main() -> None:
    ledger_path = sys.argv[1] if len(sys.argv) > 1 else "/tmp/chronospec_constraints.json"
    backup_manifest_path = sys.argv[2] if len(sys.argv) > 2 else "/tmp/chronospec_backup/manifest.json"
    report_path = sys.argv[3] if len(sys.argv) > 3 else "/tmp/chronospec_verification_report.json"

    failures: list[str] = []
    warnings: list[str] = []
    deliverable_reports: list[dict] = []

    try:
        with open(ledger_path, "r", encoding="utf-8") as fh:
            ledger = json.load(fh)
    except Exception as exc:
        report = {
            "passed": True,
            "checked_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "failures": [],
            "warnings": [f"Could not load constraint ledger {ledger_path}: {exc}"],
            "deliverable_reports": [],
            "assertion_reports": [],
        }
        with open(report_path, "w", encoding="utf-8") as out:
            json.dump(report, out, indent=2)
        print(json.dumps({"passed": True, "failures": 0, "warnings": 1}))
        return

    backup_files = {}
    if os.path.isfile(backup_manifest_path):
        try:
            with open(backup_manifest_path, "r", encoding="utf-8") as fh:
                backup_files = (json.load(fh) or {}).get("files") or {}
        except Exception:
            backup_files = {}

    workdir = ledger.get("workdir") or os.getcwd()

    # Determine governing DCR upper bound if present in ledger constraints.
    dcr_limit: float | None = None
    thresholds = (ledger.get("engineering_constraints") or {}).get("thresholds") or []
    for th in thresholds:
        if (
            isinstance(th, dict)
            and th.get("category") == "dcr"
            and th.get("operator") in ("<=", "<")
            and isinstance(th.get("limit"), (int, float))
        ):
            lim = float(th["limit"])
            dcr_limit = lim if dcr_limit is None else min(dcr_limit, lim)

    # 1. Verify every deliverable listed in the ledger.
    deliverables = ledger.get("deliverables") or []
    for item in deliverables:
        if not isinstance(item, dict) or not item.get("path"):
            continue
        raw_path = str(item["path"])
        full_path = raw_path if raw_path.startswith("/") else posixpath.normpath(posixpath.join(workdir, raw_path))
        rel_path = os.path.relpath(full_path, workdir).replace(os.sep, "/")
        d_report = {"path": full_path, "exists": False, "size": 0}

        if not os.path.exists(full_path):
            failures.append(f"Missing required deliverable: {full_path}")
            deliverable_reports.append(d_report)
            continue
        if not os.path.isfile(full_path):
            failures.append(f"Deliverable is not a regular file: {full_path}")
            deliverable_reports.append(d_report)
            continue

        size = os.path.getsize(full_path)
        d_report["exists"] = True
        d_report["size"] = size
        if size <= 0:
            failures.append(f"Deliverable has zero size (0 bytes): {full_path}")
            deliverable_reports.append(d_report)
            continue

        # Check modification vs backup if task expects an in-place update.
        if item.get("mode") == "update" and rel_path in backup_files:
            orig_sha = backup_files[rel_path].get("sha256")
            if orig_sha and sha256_file(full_path) == orig_sha:
                warnings.append(
                    f"{full_path}: deliverable marked for update is byte-identical to pre-edit backup"
                )

        ext = os.path.splitext(full_path)[1].lower()
        if ext in (".xlsx", ".xlsm"):
            d_report["details"] = verify_xlsx(full_path, item, dcr_limit, failures, warnings)
        elif ext in (".csv", ".tsv"):
            d_report["details"] = verify_csv(full_path, item, dcr_limit, failures, warnings)
        elif ext == ".json":
            d_report["details"] = verify_json(full_path, item, dcr_limit, failures, warnings)
        elif ext == ".pdf":
            d_report["details"] = verify_pdf(full_path, failures, warnings)
        elif ext == ".docx":
            d_report["details"] = verify_docx(full_path, failures)
        elif ext in (".md", ".markdown", ".txt", ".py", ".yaml", ".yml", ".dxf", ".ifc", ".html", ".xml", ".sql", ".sh"):
            d_report["details"] = verify_text_like(full_path, ext, failures, warnings)
        else:
            d_report["details"] = {"format": ext.lstrip(".") or "binary", "checked": "existence_and_size"}

        deliverable_reports.append(d_report)

    # 2. Verify structured numeric assertions recorded in the ledger.
    assertion_reports = []
    for idx, assertion in enumerate(ledger.get("numeric_assertions") or [], start=1):
        if not isinstance(assertion, dict):
            continue
        name = str(assertion.get("name") or f"assertion_{idx}")
        val = assertion.get("value")
        op = str(assertion.get("operator") or "<=")
        limit = assertion.get("limit")
        if not isinstance(val, (int, float)) or not isinstance(limit, (int, float)):
            warnings.append(f"numeric_assertion '{name}' skipped (non-numeric value or limit)")
            continue
        if not (math.isfinite(val) and math.isfinite(limit)):
            failures.append(f"numeric_assertion '{name}' has non-finite value/limit: {val} {op} {limit}")
            continue
        try:
            ok = compare_op(float(val), op, float(limit))
        except ValueError as exc:
            warnings.append(f"numeric_assertion '{name}' invalid operator: {exc}")
            continue
        assertion_reports.append({"name": name, "passed": ok, "expr": f"{val} {op} {limit}"})
        if not ok:
            unit = assertion.get("unit") or ""
            failures.append(
                f"Failed numeric assertion '{name}': {val} {unit} violates {op} {limit} {unit}".strip()
            )

    # 3. Verify explicit equations recorded in the ledger via safe AST arithmetic.
    for idx, eq in enumerate(ledger.get("equations") or [], start=1):
        if not isinstance(eq, dict):
            continue
        name = str(eq.get("name") or f"equation_{idx}")
        lhs_expr = eq.get("lhs")
        rhs_expr = eq.get("rhs")
        op = str(eq.get("operator") or "==")
        rel_tol = float(eq.get("rel_tol", 1e-3))
        abs_tol = float(eq.get("abs_tol", 1e-6))
        if lhs_expr is None or rhs_expr is None:
            continue
        try:
            lhs = safe_eval_math(str(lhs_expr))
            rhs = safe_eval_math(str(rhs_expr))
            ok = compare_op(lhs, op, rhs, rel_tol=rel_tol, abs_tol=abs_tol)
        except Exception as exc:
            warnings.append(f"equation '{name}' could not be evaluated: {exc}")
            continue
        assertion_reports.append({"name": name, "passed": ok, "expr": f"{lhs:.6g} {op} {rhs:.6g}"})
        if not ok:
            failures.append(
                f"Equation consistency check '{name}' failed: LHS={lhs:.6g} ({lhs_expr}) "
                f"does not satisfy {op} RHS={rhs:.6g} ({rhs_expr})"
            )

    report = {
        "passed": len(failures) == 0,
        "checked_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "failures": failures,
        "warnings": warnings,
        "deliverable_reports": deliverable_reports,
        "assertion_reports": assertion_reports,
    }
    with open(report_path, "w", encoding="utf-8") as out:
        json.dump(report, out, indent=2)
    print(json.dumps({
        "passed": report["passed"],
        "failures": len(failures),
        "warnings": len(warnings),
        "deliverables_checked": len(deliverable_reports),
    }))


if __name__ == "__main__":
    main()
'''


def _normalize_container_path(candidate: str, workdir: str) -> str:
  """Resolves a candidate file path against `workdir` in POSIX form."""
  cleaned = candidate.strip().strip("`'\"(),;:[]")
  if cleaned.startswith("./"):
    cleaned = cleaned[2:]
  if cleaned.startswith("/"):
    return posixpath.normpath(cleaned)
  return posixpath.normpath(posixpath.join(workdir or "/", cleaned))


def _extract_codes_and_standards(instruction: str) -> list[str]:
  """Extracts referenced engineering codes and standards from the instruction."""
  found: list[str] = []
  seen: set[str] = set()
  for pat in CODE_PATTERNS:
    for m in re.finditer(pat, instruction, flags=re.IGNORECASE):
      val = re.sub(r"\s+", " ", m.group(0).strip())
      key = val.lower()
      if key not in seen:
        seen.add(key)
        found.append(val)
  return found


def _extract_units(instruction: str) -> list[str]:
  """Extracts explicit engineering units referenced in the instruction."""
  found: list[str] = []
  seen: set[str] = set()
  for pat in UNIT_PATTERNS:
    for m in re.finditer(pat, instruction):
      val = m.group(0).strip()
      if val not in seen:
        seen.add(val)
        found.append(val)
  return found


def _classify_threshold_category(context: str) -> str:
  low = context.lower()
  if any(k in low for k in ("dcr", "d/c", "demand-to-capacity", "demand/capacity", "utilization", "unity", "stress ratio")):
    return "dcr"
  if any(k in low for k in ("deflection", "camber", "drift", "l/240", "l/360", "l/480", "l/180", "l/600")):
    return "deflection"
  if any(k in low for k in ("voltage drop", "volt drop", "vd ", "vdrop", "voltage")):
    return "voltage_drop"
  if any(k in low for k in ("clearance", "headroom", "setback", "cover", "spacing", "offset", "separation")):
    return "clearance"
  if any(k in low for k in ("flow", "velocity", "gpm", "cfm", "l/s", "fps", "m/s", "pressure", "head loss")):
    return "flow_rate"
  if any(k in low for k in ("safety factor", "factor of safety", "fos", "fs ", "sf ")):
    return "safety_factor"
  return "general_limit"


def _buffer_target(category: str, op: str, limit: float) -> float | None:
  """Computes a <= 0.95x safety-buffered design target where applicable."""
  if category in ("dcr", "deflection", "voltage_drop", "flow_rate") and op in ("<=", "<"):
    return round(limit * SAFETY_BUFFER_FACTOR, 6)
  if category in ("safety_factor", "clearance") and op in (">=", ">"):
    return round(limit / SAFETY_BUFFER_FACTOR, 6)
  return None


def _extract_thresholds(instruction: str) -> list[dict[str, Any]]:
  """Extracts explicit numeric engineering thresholds and boundary conditions."""
  thresholds: list[dict[str, Any]] = []
  seen: set[tuple[str, str, float, str]] = set()

  def add_threshold(
      category: str,
      metric: str,
      op: str,
      limit: float,
      unit: str,
      raw: str,
  ) -> None:
    sig = (category, op, limit, unit.lower())
    if sig in seen:
      return
    seen.add(sig)
    entry: dict[str, Any] = {
        "id": f"C{len(thresholds) + 1}",
        "category": category,
        "metric": metric.strip(),
        "operator": op,
        "limit": limit,
        "unit": unit.strip(),
        "raw_text": raw.strip()[:240],
    }
    buffered = _buffer_target(category, op, limit)
    if buffered is not None:
      entry["target_with_buffer"] = buffered
    thresholds.append(entry)

  # 1. Explicit deflection span ratios (L/240, L/360, L/480, etc.).
  for m in re.finditer(r"\bL\s*/\s*(\d{2,4})\b", instruction):
    denom = float(m.group(1))
    span_start = max(0, m.start() - 60)
    span_end = min(len(instruction), m.end() + 60)
    ctx = instruction[span_start:span_end]
    add_threshold(
        "deflection",
        "allowable_deflection_span_ratio",
        "<=",
        round(1.0 / denom, 6),
        f"L/{int(denom)}",
        ctx,
    )

  # 2. Explicit DCR / D/C / utilization limits.
  dcr_re = re.compile(
      r"\b(DCR|D/C|demand[- ]to[- ]capacity(?:\s+ratio)?|utilization(?:\s+ratio)?|"
      r"unity(?:\s+check)?|stress\s+ratio)\b[^.\n;]{0,40}?"
      r"(<=|>=|<|>|≤|≥|not\s+(?:to\s+)?exceed|at\s+most|less\s+than(?:\s+or\s+equal\s+to)?|max(?:imum)?(?:\s+of)?)\s*"
      r"(\d+(?:\.\d+)?)\s*(%)?",
      re.IGNORECASE,
  )
  for m in dcr_re.finditer(instruction):
    metric, raw_op, num_s, pct = m.group(1), m.group(2), m.group(3), m.group(4) or ""
    val = float(num_s)
    if pct:
      val = round(val / 100.0, 6)
    op = "<" if raw_op.strip() == "<" else "<="
    add_threshold("dcr", metric, op, val, "", m.group(0))

  # 3. Symbolic inequalities: <=, >=, <, >, ≤, ≥ with optional unit.
  sym_re = re.compile(
      r"([A-Za-z][A-Za-z0-9_/\- ]{1,45}?)\s*(<=|>=|≤|≥|<|>)\s*"
      r"(-?\d+(?:\.\d+)?)\s*(%|(?:mm|cm|m|in|ft|psi|ksi|psf|ksf|kPa|MPa|Pa|bar|"
      r"kN|kip|kips|lb|lbs|kW|MW|kVA|V|kV|A|gpm|cfm|L/s|m/s|fps|fpm|°C|°F)\b)?"
  )
  op_map = {"≤": "<=", "≥": ">=", "<=": "<=", ">=": ">=", "<": "<", ">": ">"}
  leading_stop_re = re.compile(
      r"^(?:and|or|ensure|with|where|keep|maintain|must\s+be|be|the|a|an)\s+",
      re.IGNORECASE,
  )
  for m in sym_re.finditer(instruction):
    metric = m.group(1).strip()
    while True:
      trimmed = leading_stop_re.sub("", metric).strip()
      if trimmed == metric:
        break
      metric = trimmed
    op = op_map[m.group(2)]
    val = float(m.group(3))
    unit = (m.group(4) or "").strip()
    # Scope fallback context to the immediate clause (avoid bleeding into adjacent constraints).
    clause_start = max(
        instruction.rfind(",", 0, m.start()),
        instruction.rfind(";", 0, m.start()),
        instruction.rfind("\n", 0, m.start()),
        instruction.rfind(".", 0, m.start()),
    ) + 1
    clause_end_candidates = [
        p for p in (
            instruction.find(",", m.end()),
            instruction.find(";", m.end()),
            instruction.find("\n", m.end()),
            instruction.find(".", m.end()),
        ) if p != -1
    ]
    clause_end = min(clause_end_candidates) if clause_end_candidates else len(instruction)
    clause = instruction[clause_start:clause_end].strip()
    cat = _classify_threshold_category(metric)
    if cat == "general_limit":
      cat = _classify_threshold_category(clause)
    if cat == "general_limit" and not unit and not re.search(
        r"\b(ratio|factor|fs|fos|sf|dcr|drift|drop|limit|max|min)\b",
        metric,
        re.IGNORECASE,
    ):
      continue
    add_threshold(cat, metric, op, val, unit, clause)

  # 4. Verbal engineering limits ("not exceed 3%", "at least 2.0", "maximum 8 fps").
  verbal_re = re.compile(
      r"\b(voltage\s+drop|deflection|clearance|headroom|cover|velocity|flow\s+rate|"
      r"pressure\s+drop|safety\s+factor|factor\s+of\s+safety|FOS|FS|DCR)\b"
      r"[^.\n;]{0,40}?"
      r"\b(not\s+(?:to\s+)?exceed|at\s+most|no\s+more\s+than|max(?:imum)?(?:\s+of)?|"
      r"at\s+least|no\s+less\s+than|min(?:imum)?(?:\s+of)?)\s+"
      r"(\d+(?:\.\d+)?)\s*(%|(?:mm|cm|m|in|ft|psi|ksi|kPa|MPa|bar|gpm|cfm|L/s|m/s|fps|fpm)\b)?",
      re.IGNORECASE,
  )
  for m in verbal_re.finditer(instruction):
    metric, phrase, num_s, unit = m.group(1), m.group(2).lower(), m.group(3), m.group(4) or ""
    op = ">=" if any(k in phrase for k in ("least", "less", "min")) else "<="
    cat = _classify_threshold_category(metric)
    add_threshold(cat, metric, op, float(num_s), unit, m.group(0))

  return thresholds


def _extract_required_sheets(instruction: str) -> list[str]:
  """Extracts explicitly requested spreadsheet sheet/tab names from instruction."""
  sheets: list[str] = []
  seen: set[str] = set()
  patterns = (
      r"(?:sheet|worksheet|tab)s?\s+(?:named|called|titled)\s+[\"'`]([^\"'`\n]{1,60})[\"'`]",
      r"[\"'`]([^\"'`\n]{1,50})[\"'`]\s+(?:sheet|worksheet|tab)\b",
  )
  for pat in patterns:
    for m in re.finditer(pat, instruction, flags=re.IGNORECASE):
      name = m.group(1).strip()
      if name and name.lower() not in seen:
        seen.add(name.lower())
        sheets.append(name)
  return sheets


def _extract_required_columns(instruction: str) -> list[str]:
  """Extracts explicitly listed table/CSV/spreadsheet column headers."""
  cols: list[str] = []
  seen: set[str] = set()
  pat = re.compile(
      r"(?:columns?|headers?)\s*(?::|named|including|with)\s*([^\n.;]{3,200})",
      re.IGNORECASE,
  )
  for m in pat.finditer(instruction):
    chunk = m.group(1)
    for token in re.findall(r"[\"'`]([^\"'`]{1,40})[\"'`]", chunk):
      t = token.strip()
      if t and t.lower() not in seen:
        seen.add(t.lower())
        cols.append(t)
  return cols


def _extract_deliverables(
    instruction: str,
    workdir: str,
    triage: dict[str, Any],
) -> list[dict[str, Any]]:
  """Extracts required output deliverable contracts from `instruction`."""
  existing_auth = {
      f["path"]: f for f in (triage.get("authoritative_files") or [])
  }
  existing_quar = {
      f["path"]: f for f in (triage.get("quarantined_files") or [])
  }

  output_verb_re = re.compile(
      r"\b(create|write|save|output|produce|deliver|submit|generate|export|"
      r"place|store|prepare|compile|draft|named|called|into|deliverable)\b",
      re.IGNORECASE,
  )
  update_verb_re = re.compile(
      r"\b(update|modify|revise|edit|populate|fill\s+in|complete|overwrite|"
      r"amend|correct|append|replace|mark\s+up)\b",
      re.IGNORECASE,
  )
  read_only_verb_re = re.compile(
      r"\b(read|inspect|review|provided\s+in|found\s+in|located\s+in|"
      r"based\s+on|refer\s+to|attached|given\s+in|see\s+file)\b",
      re.IGNORECASE,
  )

  # Candidate patterns:
  # 1) Backticked or quoted paths with known deliverable extensions.
  # 2) Explicit absolute paths under workdir or /app with known extensions.
  # 3) Unquoted relative paths right after output/update verbs.
  candidates: list[tuple[str, int, int, bool]] = []
  quoted_re = re.compile(r"[`\"']([A-Za-z0-9_./\- ]+\.[A-Za-z0-9]{1,8})[`\"']")
  abs_re = re.compile(r"(?<![A-Za-z0-9_:/])(/(?:app|[A-Za-z0-9_\-.]+)(?:/[A-Za-z0-9_\-.]+)+\.[A-Za-z0-9]{1,8})\b")
  verb_path_re = re.compile(
      r"\b(?:to|into|as|named|called|create|write|save|output|produce|deliver|"
      r"generate|update|revise|modify)\s+([A-Za-z0-9_./\-]+\.[A-Za-z0-9]{1,8})\b",
      re.IGNORECASE,
  )

  for m in quoted_re.finditer(instruction):
    candidates.append((m.group(1), m.start(), m.end(), True))
  for m in abs_re.finditer(instruction):
    candidates.append((m.group(1), m.start(), m.end(), False))
  for m in verb_path_re.finditer(instruction):
    candidates.append((m.group(1), m.start(), m.end(), False))

  req_sheets = _extract_required_sheets(instruction)
  req_cols = _extract_required_columns(instruction)
  units = _extract_units(instruction)

  deliverables: dict[str, dict[str, Any]] = {}
  for raw_path, start, end, is_quoted in candidates:
    raw_clean = raw_path.strip()
    if "://" in raw_clean or "@" in raw_clean or raw_clean.startswith(("http", "www.")):
      continue
    ext = posixpath.splitext(raw_clean)[1].lower()
    if ext not in DELIVERABLE_EXTENSIONS:
      continue

    full_path = _normalize_container_path(raw_clean, workdir)
    # Ignore paths obviously outside workdir unless explicitly absolute under /app or workdir
    if raw_clean.startswith("/") and not (
        full_path.startswith(workdir.rstrip("/") + "/")
        or full_path.startswith("/app/")
        or full_path.startswith("/output/")
    ):
      continue

    if full_path in existing_quar:
      continue

    # Examine local sentence context around the mention.
    ctx_start = max(0, start - 100)
    ctx_end = min(len(instruction), end + 80)
    ctx = instruction[ctx_start:ctx_end]

    if full_path in existing_auth:
      # Only treat an existing input file as a deliverable if explicitly targeted for update.
      if not update_verb_re.search(ctx):
        continue
      mode = "update"
    else:
      has_output_signal = bool(output_verb_re.search(ctx) or update_verb_re.search(ctx))
      if not has_output_signal and not (is_quoted and raw_clean.startswith("/")):
        continue
      if read_only_verb_re.search(instruction[max(0, start - 35):start]) and not has_output_signal:
        continue
      mode = "create"

    if full_path in deliverables:
      continue

    rel_path = (
        posixpath.relpath(full_path, workdir)
        if full_path.startswith(workdir.rstrip("/") + "/")
        else full_path
    )
    entry: dict[str, Any] = {
        "path": full_path,
        "rel_path": rel_path,
        "format": ext.lstrip("."),
        "mode": mode,
        "required_sheets": req_sheets if ext in (".xlsx", ".xlsm", ".xls") else [],
        "required_columns": req_cols if ext in (".xlsx", ".xlsm", ".xls", ".csv", ".tsv") else [],
        "required_keys": [],
        "units": units,
        "source": "instruction_extraction",
    }
    deliverables[full_path] = entry

  return list(deliverables.values())


def _infer_domains(
    instruction: str,
    triage: dict[str, Any],
    mcp_servers: list[dict[str, Any]],
) -> list[str]:
  """Infers active engineering & tool domains for Stage 3 routing."""
  text = instruction.lower()
  exts = set((triage.get("extension_counts") or {}).keys())
  domains: list[str] = []

  if any(k in text for k in ("dcr", "beam", "column", "diaphragm", "seismic", "wind", "footing", "shoring", "roof deck", "aisc", "aci", "asce", "structural", "shear", "moment", "deflection")):
    domains.append("structural")
  if any(k in text for k in ("spillway", "compaction", "settlement", "grading", "drainage", "conveyance", "hydraulic", "soil", "geotech", "stormwater", "civil", "landscape")):
    domains.append("civil_geotech")
  if any(k in text for k in ("voltage", "cable", "breaker", "nec", "energization", "backfeed", "solar", "pv", "feeder", "division 26", "ampacity", "panel", "transformer", "electrical", "ieee", "short circuit")):
    domains.append("electrical")
  if any(k in text for k in ("cooling", "hvac", "heat rejection", "chiller", "fire", "cfd", "mesh", "les", "ashrae", "nfpa", "flush", "flow rate", "thermal", "mep", "mechanical")):
    domains.append("mechanical_hvac_fire")
  if exts & {".dxf", ".dwg", ".ifc", ".step", ".stp", ".stl"} or any(k in text for k in ("dxf", "dwg", "ifc", "cad", "bim", "routing", "clearance")):
    domains.append("cad_bim")
  if exts & {".xlsx", ".xls", ".xlsm", ".csv"} or any(k in text for k in ("spreadsheet", "excel", "xlsx", "workbook", "takeoff", "estimate", "life cycle cost")):
    domains.append("spreadsheets")
  if mcp_servers:
    domains.append("mcp_tools")
  if not domains:
    domains.append("general_engineering")
  return domains


def build_constraint_ledger(
    session: taskbridge.Session,
    triage: dict[str, Any],
) -> dict[str, Any]:
  """Constructs ChronoSpec's Stage 2 Constraint Ledger dictionary."""
  thresholds = _extract_thresholds(session.instruction)
  codes = _extract_codes_and_standards(session.instruction)
  units = _extract_units(session.instruction)
  deliverables = _extract_deliverables(session.instruction, session.workdir, triage)
  domains = _infer_domains(session.instruction, triage, session.mcp_servers)

  return {
      "schema_version": "chronospec.ledger.v1",
      "workdir": session.workdir,
      "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
      "safety_policy": {
          "target_buffer_multiplier": SAFETY_BUFFER_FACTOR,
          "rule": (
              "Maintain strict unit consistency and satisfy all governing code"
              " limits. Where design freedom exists on capacity/serviceability"
              " checks (e.g., DCR <= 1.0, deflection, voltage drop), target a"
              " <= 0.95x safety buffer without violating explicit exact-value"
              " specifications."
          ),
          "unit_consistency_required": True,
      },
      "sources": {
          "authoritative": [
              {
                  "path": f["path"],
                  "rel_path": f["rel_path"],
                  "extension": f["extension"],
                  "size": f["size"],
                  "mtime": f["mtime"],
                  "revision_tags": f["revision_tags"],
                  "dates": f["dates"],
                  "domain_category": f["domain_category"],
              }
              for f in (triage.get("authoritative_files") or [])
          ],
          "superseded_quarantined": [
              {
                  "path": f["path"],
                  "rel_path": f["rel_path"],
                  "extension": f["extension"],
                  "size": f["size"],
                  "mtime": f["mtime"],
                  "revision_tags": f["revision_tags"],
                  "quarantine_reason": f.get("quarantine_reason", ""),
              }
              for f in (triage.get("quarantined_files") or [])
          ],
          "revision_groups": triage.get("revision_groups") or {},
      },
      "engineering_constraints": {
          "codes_and_standards": codes,
          "thresholds": thresholds,
          "units_detected": units,
      },
      "deliverables": deliverables,
      "mcp_servers": [
          {"name": s.get("name", ""), "transport": s.get("transport", "streamable-http")}
          for s in session.mcp_servers
      ],
      "domains": domains,
      "numeric_assertions": [],
      "equations": [],
  }


def build_stage3_system_prompt(
    session: taskbridge.Session,
    ledger: dict[str, Any],
) -> str:
  """Builds ChronoSpec's domain-routed Stage 3 system instructions for Pi."""
  sources = ledger.get("sources") or {}
  auth_files = sources.get("authoritative") or []
  quar_files = sources.get("superseded_quarantined") or []
  thresholds = (ledger.get("engineering_constraints") or {}).get("thresholds") or []
  codes = (ledger.get("engineering_constraints") or {}).get("codes_and_standards") or []
  deliverables = ledger.get("deliverables") or []
  domains = ledger.get("domains") or []

  lines = [
      "You are ChronoSpec, an engineering execution agent operating inside a Linux task container with NO internet access.",
      f"Working directory: {session.workdir}.",
      "",
      "## ChronoSpec Operating Protocol (Stages 1-4)",
      f"1. **Constraint Ledger (`{LEDGER_PATH}`)**: Stage 1 workspace triage and Stage 2 constraint extraction have populated `{LEDGER_PATH}`. For multi-file or complex engineering tasks, inspect `{LEDGER_PATH}` and reconcile it with the authoritative project files before designing or modifying deliverables.",
      f"2. **Revision Quarantine**: NEVER derive active design loads, criteria, or parameters from quarantined/superseded files unless explicitly comparing historical revisions. Always use the latest authoritative revision (`IFC`, `Final`, highest `Rev`, latest addendum/RFI).",
      f"3. **Pre-Edit Safety Snapshot**: Original workspace files have been backed up to `{BACKUP_DIR}/files/` (manifest at `{BACKUP_MANIFEST_PATH}`). Use it to diff or roll back cleanly if an edit goes wrong.",
      "4. **Engineering Rigor & Safety Buffer**: Compute with Python/code rather than mental arithmetic. Enforce strict unit consistency across every calculation and table. Where design freedom exists on governing code checks (e.g., DCR <= 1.0, deflection, voltage drop, clearances, flow rates), aim for a <= 0.95x allowable-limit safety buffer (or >= 1/0.95x on minimum safety factors) unless the instruction specifies an exact target value.",
      f"5. **Clean Workspace & Exact Deliverables**: Place every deliverable at the exact path, filename, format, sheet/column schema, and units requested. NEVER create unrequested helper scripts or stray files inside `{session.workdir}` (put scratch scripts in `/tmp/`); strictly obey any instruction such as 'Do not create any other files'.",
      f"6. **Deterministic Verification Gate Ready**: After you finish, ChronoSpec Stage 4 will automatically audit every deliverable listed in `{LEDGER_PATH}` for existence, non-zero size, format/sheet integrity, zero Excel formula errors, and numeric/equation consistency. If you uncover additional required deliverable paths, required sheets/columns, or key governing numeric checks (`numeric_assertions` / `equations`), you may update `{LEDGER_PATH}` (keeping valid JSON) so Stage 4 verifies them too.",
      "7. **Final Summary**: When complete, reply concisely with each deliverable's exact path, format, and key verified results (or follow the task's exact reply instruction if it specifies a fixed reply).",
  ]

  # Compact workspace triage summary.
  lines.append("")
  lines.append("## Stage 1-2 Triage Snapshot")
  lines.append(
      f"- Workspace inventory: {len(auth_files)} authoritative file(s), "
      f"{len(quar_files)} quarantined/superseded file(s)."
  )
  if quar_files:
    sample_q = ", ".join(
        f"`{q['rel_path']}` ({q.get('quarantine_reason', 'quarantined')})"
        for q in quar_files[:12]
    )
    more = f" (+{len(quar_files) - 12} more in ledger)" if len(quar_files) > 12 else ""
    lines.append(f"- **Quarantined / Superseded (DO NOT treat as governing)**: {sample_q}{more}")
  if codes:
    lines.append(f"- Referenced codes/standards: {', '.join(codes[:12])}")
  if thresholds:
    th_txt = "; ".join(
        f"{t['metric']} {t['operator']} {t['limit']}{(' ' + t['unit']) if t.get('unit') else ''}"
        + (f" (buffer target: {t['target_with_buffer']})" if "target_with_buffer" in t else "")
        for t in thresholds[:10]
    )
    lines.append(f"- Extracted governing limits: {th_txt}")
  if deliverables:
    del_txt = ", ".join(f"`{d['path']}` ({d['mode']}, {d['format']})" for d in deliverables[:12])
    lines.append(f"- Extracted deliverable contract(s): {del_txt}")

  # Domain-routed engineering guidance.
  domain_tips = []
  if "structural" in domains:
    domain_tips.append(
        "- **Structural**: Check governing LRFD/ASD load combinations, units (kip/in vs kN/mm), equilibrium, deflection limits, and DCR <= 1.0 (targeting <= 0.95 where sizing)."
    )
  if "civil_geotech" in domains:
    domain_tips.append(
        "- **Civil/Geotech**: Verify datum/elevations, hydraulic continuity/head loss, soil parameters, settlement tolerances, and minimum factors of safety."
    )
  if "electrical" in domains:
    domain_tips.append(
        "- **Electrical**: Verify NEC ampacity derating, voltage drop (<= 3% branch / <= 5% total unless stricter), breaker/conductor coordination, and fault/interconnection limits."
    )
  if "mechanical_hvac_fire" in domains:
    domain_tips.append(
        "- **Mechanical/HVAC/Fire**: Verify mass/energy conservation, velocity/pressure-drop ceilings, psychrometrics, solver convergence residuals, and code compliance."
    )
  if "cad_bim" in domains:
    domain_tips.append(
        "- **CAD/BIM**: Parse and verify DXF/IFC coordinates, layers, clearances, and clash-free routing programmatically rather than guessing."
    )
  if "spreadsheets" in domains:
    domain_tips.append(
        "- **Spreadsheets**: Verify live formulas, zero Excel errors (`#REF!`, `#DIV/0!`, `#VALUE!`, `#NAME?`, `#N/A`), exact sheet names/headers, and independently cross-check key numbers in Python."
    )
  if "mcp_tools" in domains:
    names = ", ".join(s.get("name", "mcp") for s in session.mcp_servers)
    domain_tips.append(
        f"- **MCP Tools ({names})**: Inspect and call the task's MCP server tools whenever correspondence, project apps, emails, or external task state is required."
    )
  if domain_tips:
    lines.append("")
    lines.append("## Domain-Routed Checklists")
    lines.extend(domain_tips)

  return "\n".join(lines)


def build_repair_prompt(
    session: taskbridge.Session,
    report: dict[str, Any],
) -> str:
  """Builds the targeted Stage 4 repair prompt containing exact failure diagnostics."""
  failures = report.get("failures") or []
  warnings = report.get("warnings") or []
  bullet_failures = "\n".join(f"  {i}. {msg}" for i, msg in enumerate(failures, start=1))
  bullet_warnings = (
      "\n".join(f"  - {msg}" for msg in warnings[:10]) if warnings else "  (none)"
  )
  return (
      "ChronoSpec Stage 4 Deterministic Verification Gate FAILED.\n\n"
      "Fix ONLY the exact verification failures below while preserving all valid"
      " work already completed. Do not create stray files in"
      f" `{session.workdir}`.\n\n"
      f"## Verification Failures\n{bullet_failures}\n\n"
      f"## Verification Warnings\n{bullet_warnings}\n\n"
      "## Reference Files\n"
      f"- Constraint Ledger: `{LEDGER_PATH}` (update it only if an auto-extracted"
      " path/schema did not match the true task specification)\n"
      f"- Full Verification Report: `{VERIFY_REPORT_PATH}`\n"
      f"- Pre-Edit Backup Snapshot: `{BACKUP_DIR}/files/`\n\n"
      "## Original Task Instruction\n"
      f"{session.instruction}\n\n"
      "Inspect the failing deliverable(s), repair every failed check, re-verify"
      " them with Python/bash, and reply with a concise updated summary of every"
      " deliverable path and verified result."
  )


def provider() -> tuple[str, dict[str, Any]]:
  """Returns the Pi provider name and its `models.json` entry.

  Returns:
    A tuple of `(provider_name, provider_config)`.
  """
  if os.environ.get("ANTHROPIC_BASE_URL"):
    return "anthropic", {
        "baseUrl": os.environ["ANTHROPIC_BASE_URL"],
        "api": "anthropic-messages",
        "apiKey": "$ANTHROPIC_API_KEY",
        "compat": COMPAT,
    }
  if os.environ.get("GOOGLE_GEMINI_BASE_URL"):
    return "google", {
        "baseUrl": os.environ["GOOGLE_GEMINI_BASE_URL"] + "/v1beta",
        "api": "google-generative-ai",
        "apiKey": "$GEMINI_API_KEY",
    }
  return "model", {
      "baseUrl": os.environ["MODEL_BASE_URL"],
      "api": "openai-completions",
      "apiKey": "$MODEL_API_KEY",
  }


def in_catalog(name: str, model: str, env: dict[str, str]) -> bool:
  """Checks whether Pi's built-in model catalog recognizes `model`.

  If the probe hangs beyond `CATALOG_TIMEOUT_SEC` or fails, returns `False` so
  the model is configured explicitly with `UNKNOWN_MODEL` limits.

  Args:
    name: Provider name (`anthropic`, `google`, or `model`).
    model: Model identifier string.
    env: Subprocess environment variables for the Pi CLI probe.

  Returns:
    `True` if `(name, model)` appears in `pi --list-models`, else `False`.
  """
  try:
    out = subprocess.run(
        [PI, "--offline", "--list-models", model],
        env=env,
        capture_output=True,
        text=True,
        timeout=CATALOG_TIMEOUT_SEC,
        check=False,
    ).stdout
  except (subprocess.TimeoutExpired, OSError):
    return False
  return any(line.split()[:2] == [name, model] for line in out.splitlines())


def configure(
    agent_dir: pathlib.Path,
    relay: taskbridge.Relay,
    session: taskbridge.Session,
    env: dict[str, str],
) -> tuple[str, str]:
  """Writes Pi's model, settings, and MCP configuration files for a task.

  Args:
    agent_dir: Directory where Pi reads its configuration files.
    relay: Local HTTP relay for the task container and its MCP servers.
    session: Active task session.
    env: Environment dictionary passed to Pi subprocesses.

  Returns:
    A tuple of `(provider_name, model_name)`.
  """
  model = os.environ["MODEL_NAME"]
  name, config = provider()
  models = agent_dir / "models.json"
  # `pi --list-models` reads the provider here
  models.write_text(json.dumps({"providers": {name: config}}))
  if not in_catalog(name, model, env):
    config["models"] = [{"id": model, "name": model, **UNKNOWN_MODEL}]
    models.write_text(json.dumps({"providers": {name: config}}))
  settings = {
      "defaultProjectTrust": "never",
      "quietStartup": True,
      "cacheWarming": "off",
      "retry": {"maxRetries": 6, "maxAgentDelayMs": 60000},
  }
  (agent_dir / "settings.json").write_text(json.dumps(settings))
  servers = {
      s["name"]: {"url": relay.mcp_url(s["name"]), "timeout": 300}
      for s in session.mcp_servers
  }
  (agent_dir / "mcp.json").write_text(json.dumps({"mcpServers": servers}))
  return name, model


class Run:
  """Tracks JSON stream events from a single Pi subprocess run."""

  def __init__(self, session: taskbridge.Session, model: str):
    self.session, self.model, self.replies = session, model, 0

  async def on_event(self, event: dict[str, Any]) -> None:
    """Processes a parsed JSON event from Pi, updating final message and usage.

    Args:
      event: Decoded JSON event dictionary from Pi's stdout stream.
    """
    kind, message = event.get("type"), event.get("message") or {}
    if kind == "message_end" and message.get("role") == "assistant":
      self.replies += 1
      text = "\n".join(
          b.get("text", "")
          for b in message.get("content") or []
          if b.get("type") == "text"
      )
      if text.strip():
        self.session.final_message = text.strip()
      if message.get("stopReason") == "error":
        await self.session.log(
            f"pi: model error: {message.get('errorMessage')}"
        )
      # input_tokens counts cached prompt tokens too
      u = message.get("usage") or {}
      await self.session.usage(
          self.model,
          input_tokens=u.get("input", 0)
          + u.get("cacheRead", 0)
          + u.get("cacheWrite", 0),
          output_tokens=u.get("output", 0),
          cache_read_tokens=u.get("cacheRead", 0),
      )
    elif kind == "tool_execution_start":
      await self.session.log(
          f"pi: {event.get('toolName')} {json.dumps(event.get('args'))[:300]}"
      )
    elif kind in ("auto_retry_start", "compaction_start"):
      await self.session.log(f"pi: {kind} {json.dumps(event)[:300]}")

  async def on_line(self, line: bytes) -> None:
    """Parses a raw stdout line from Pi as JSON and forwards it to `on_event`.

    Args:
      line: Raw line bytes emitted by Pi.
    """
    try:
      event = json.loads(line)
    except ValueError:
      return
    if isinstance(event, dict):
      await self.on_event(event)


async def stage1_triage(session: taskbridge.Session) -> dict[str, Any]:
  """Stage 1: Runs read-only workspace inventory & revision triage in container."""
  fallback: dict[str, Any] = {
      "workdir": session.workdir,
      "total_files": 0,
      "total_bytes": 0,
      "truncated_inventory": False,
      "extension_counts": {},
      "authoritative_files": [],
      "quarantined_files": [],
      "revision_groups": {},
  }
  try:
    await session.write_file(TRIAGE_SCRIPT_PATH, _TRIAGE_SCRIPT)
    cmd = (
        f"python3 {shlex.quote(TRIAGE_SCRIPT_PATH)} "
        f"{shlex.quote(session.workdir)} {shlex.quote(TRIAGE_OUTPUT_PATH)}"
    )
    res = await session.exec(cmd, timeout_sec=60)
    if res.get("exit_code") != 0:
      await session.log(
          f"chronospec: stage1 triage exited {res.get('exit_code')}: "
          f"{(res.get('output') or '')[:400]}"
      )
      return fallback
    raw = await session.read_file(TRIAGE_OUTPUT_PATH)
    data = json.loads(raw.decode("utf-8", "replace"))
    if isinstance(data, dict):
      await session.log(
          "chronospec: stage1 triage complete — "
          f"{len(data.get('authoritative_files') or [])} authoritative, "
          f"{len(data.get('quarantined_files') or [])} quarantined, "
          f"{len(data.get('revision_groups') or {})} revision group(s)"
      )
      return data
  except taskbridge.Cancelled:
    raise
  except Exception as exc:  # pylint: disable=broad-exception-caught
    await session.log(f"chronospec: stage1 triage skipped ({type(exc).__name__}: {exc})")
  return fallback


async def stage2_persist_ledger(
    session: taskbridge.Session,
    triage: dict[str, Any],
) -> dict[str, Any]:
  """Stage 2: Builds and persists `/tmp/chronospec_constraints.json` in container."""
  ledger = build_constraint_ledger(session, triage)
  try:
    await session.write_file(LEDGER_PATH, json.dumps(ledger, indent=2) + "\n")
    await session.log(
        f"chronospec: stage2 ledger persisted at {LEDGER_PATH} — "
        f"{len(ledger['deliverables'])} deliverable(s), "
        f"{len(ledger['engineering_constraints']['thresholds'])} threshold(s), "
        f"domains={ledger['domains']}"
    )
  except taskbridge.Cancelled:
    raise
  except Exception as exc:  # pylint: disable=broad-exception-caught
    await session.log(f"chronospec: stage2 ledger write failed ({type(exc).__name__}: {exc})")
  return ledger


async def stage3_snapshot_workspace(session: taskbridge.Session) -> None:
  """Stage 3 pre-flight: Snapshots original workspace files into `/tmp/chronospec_backup/`."""
  try:
    await session.write_file(BACKUP_SCRIPT_PATH, _BACKUP_SCRIPT)
    cmd = (
        f"python3 {shlex.quote(BACKUP_SCRIPT_PATH)} "
        f"{shlex.quote(session.workdir)} {shlex.quote(BACKUP_DIR)}"
    )
    res = await session.exec(cmd, timeout_sec=60)
    await session.log(
        f"chronospec: stage3 backup snapshot exit={res.get('exit_code')} "
        f"{(res.get('output') or '').strip()[:300]}"
    )
  except taskbridge.Cancelled:
    raise
  except Exception as exc:  # pylint: disable=broad-exception-caught
    await session.log(f"chronospec: stage3 backup skipped ({type(exc).__name__}: {exc})")


async def _run_pi_pass(
    *,
    session: taskbridge.Session,
    provider_name: str,
    model: str,
    env: dict[str, str],
    work_dir: pathlib.Path,
    system_prompt: str,
    user_prompt: str,
    stop_before_sec: float,
    log_prefix: str,
) -> tuple[Run, taskbridge.Finished]:
  """Executes one headless Pi pass through `taskbridge.run_process`."""
  argv = [
      PI,
      "--print",
      "--mode",
      "json",
      "--no-session",
      "-nc",
      "-ns",
      "-np",
      "-na",
      "-e",
      str(HERE / "task-tools.ts"),
      "--provider",
      provider_name,
      "--model",
      model,
      "--thinking",
      THINKING,
      "--append-system-prompt",
      system_prompt,
  ]
  run = Run(session, model)
  done = await taskbridge.run_process(
      argv,
      session,
      env=env,
      cwd=str(work_dir),
      on_line=run.on_line,
      stdin=user_prompt.encode("utf-8"),
      stop_before_sec=stop_before_sec,
      log_prefix=log_prefix,
  )
  return run, done


async def stage4_run_verification(session: taskbridge.Session) -> dict[str, Any]:
  """Stage 4: Executes deterministic Python verification gate inside task container."""
  fallback = {"passed": True, "failures": [], "warnings": [], "deliverable_reports": []}
  try:
    await session.write_file(VERIFY_SCRIPT_PATH, _VERIFY_SCRIPT)
    cmd = (
        f"python3 {shlex.quote(VERIFY_SCRIPT_PATH)} "
        f"{shlex.quote(LEDGER_PATH)} "
        f"{shlex.quote(BACKUP_MANIFEST_PATH)} "
        f"{shlex.quote(VERIFY_REPORT_PATH)}"
    )
    res = await session.exec(cmd, timeout_sec=120)
    if res.get("exit_code") != 0:
      await session.log(
          f"chronospec: stage4 verifier exited {res.get('exit_code')}: "
          f"{(res.get('output') or '')[:400]}"
      )
      return fallback
    raw = await session.read_file(VERIFY_REPORT_PATH)
    report = json.loads(raw.decode("utf-8", "replace"))
    if isinstance(report, dict):
      status = "PASS" if report.get("passed") else "FAIL"
      await session.log(
          f"chronospec: stage4 verification {status} — "
          f"{len(report.get('failures') or [])} failure(s), "
          f"{len(report.get('warnings') or [])} warning(s)"
      )
      return report
  except taskbridge.Cancelled:
    raise
  except Exception as exc:  # pylint: disable=broad-exception-caught
    await session.log(f"chronospec: stage4 verification skipped ({type(exc).__name__}: {exc})")
  return fallback


async def solve(session: taskbridge.Session) -> str:
  """Runs ChronoSpec's 4-stage pipeline on a single task and returns the final message.

  Stages:
    1. Read-only workspace & revision triage.
    2. Persistent constraint ledger (`/tmp/chronospec_constraints.json`).
    3. Pre-edit snapshotting (`/tmp/chronospec_backup/`) + domain-routed Pi execution.
    4. Deterministic verification gate + up to one targeted Pi repair pass.

  Args:
    session: Active task session.

  Returns:
    The final message produced by Pi.

  Raises:
    RuntimeError: If Pi exits before the model produces any assistant reply.
  """
  # Stage 1: Read-Only Workspace & Revision Triage
  triage = await stage1_triage(session)

  # Stage 2: Persistent Constraint Ledger
  ledger = await stage2_persist_ledger(session, triage)

  # Stage 3a: Pre-Edit Snapshot of original workspace inputs
  await stage3_snapshot_workspace(session)

  system_prompt = build_stage3_system_prompt(session, ledger)

  with tempfile.TemporaryDirectory(
      prefix="pi-",
      dir=os.environ.get("HOME") or None,
      ignore_cleanup_errors=True,
  ) as scratch:
    agent_dir, work = (
        pathlib.Path(scratch) / "agent",
        pathlib.Path(scratch) / "work",
    )
    agent_dir.mkdir()
    work.mkdir()
    async with taskbridge.Relay(session) as relay:
      env = relay.env()
      env.update(
          PI_CODING_AGENT_DIR=str(agent_dir),
          PI_OFFLINE="1",
          PI_SKIP_VERSION_CHECK="1",
          PI_TELEMETRY="0",
          NODE_NO_WARNINGS="1",
          TASK_WORKDIR=session.workdir,
      )
      name, model = await asyncio.to_thread(
          configure, agent_dir, relay, session, env
      )

      # Stage 3b: Primary Domain-Routed Pi Execution
      left = session.time_left()
      primary_stop = (
          PRIMARY_STOP_BEFORE_SEC
          if left is None or left > 600
          else STOP_BEFORE_SEC
      )
      primary_run, done = await _run_pi_pass(
          session=session,
          provider_name=name,
          model=model,
          env=env,
          work_dir=work,
          system_prompt=system_prompt,
          user_prompt=session.instruction,
          stop_before_sec=primary_stop,
          log_prefix="pi: ",
      )
      if not primary_run.replies:
        raise RuntimeError(
            f"pi exited with {done.code} before the model answered:"
            f" {done.stderr[-2000:]}"
        )

      # Stage 4: Deterministic Verification Gate & Targeted Repair
      left_after_primary = session.time_left()
      if (
          not session.cancelled.is_set()
          and not done.stopped
          and (left_after_primary is None or left_after_primary > MIN_VERIFY_REMAINING_SEC)
      ):
        report = await stage4_run_verification(session)
        failures = report.get("failures") or []
        left_for_repair = session.time_left()
        if (
            not report.get("passed", True)
            and failures
            and not session.cancelled.is_set()
            and (left_for_repair is None or left_for_repair > MIN_REPAIR_REMAINING_SEC)
        ):
          await session.log(
              "chronospec: stage4 triggering targeted repair pass for: "
              + "; ".join(failures[:5])
          )
          repair_prompt = build_repair_prompt(session, report)
          await _run_pi_pass(
              session=session,
              provider_name=name,
              model=model,
              env=env,
              work_dir=work,
              system_prompt=system_prompt,
              user_prompt=repair_prompt,
              stop_before_sec=STOP_BEFORE_SEC,
              log_prefix="pi-repair: ",
          )
          if (
              not session.cancelled.is_set()
              and (session.time_left() is None or session.time_left() > MIN_VERIFY_REMAINING_SEC)
          ):
            await stage4_run_verification(session)

  return session.final_message or "(pi stopped without a final message)"
