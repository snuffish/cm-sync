#!/usr/bin/env python3
"""cm-sync: sync claude-mem memory between devices through a git repo.

Each device publishes only the rows it created to <repo>/claude-mem/devices/<id>/,
plus tombstones for rows it deleted. Other devices import them through the
claude-mem worker (POST /api/import, DELETE routes), never into SQLite directly.

The one exception is work state (claude-mem's "My Work"): no worker route keeps
its timestamps, so it is inserted the way claude-mem's own cloud sync does,
with origin_device_id / origin_local_id.
"""

import argparse
import contextlib
import hashlib
import json
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

# Format 3 splits each log into `<name>.NNNN.jsonl` segments of at most SEGMENT_BYTES; format 2 files stay as
# segment 0 and are never written again. GitHub rejects files over 100 MB, so a segment stays far below that.
FORMAT_READ = 3
FORMAT_WRITE = 3
SEGMENT_BYTES = 25 * 1024 * 1024
WORK_VIEW_LOG = "work-view.jsonl"
BATCH_BYTES = 4 * 1024 * 1024
DEVICES_DIR = Path("claude-mem") / "devices"
LEGACY_EXPORT_DIR = Path("claude-mem") / "macbook-pro"
DEFAULT_REMOTE = "git@github.com:your-username/claude-memory.git"
KINDS = ("sessions", "observations", "summaries", "prompts", "work_state")
# Kinds that go through POST /api/import
IMPORT_KINDS = ("sessions", "observations", "summaries", "prompts")

# Columns /api/import reads per table
COLUMNS = {
    "sessions": (
        "content_session_id", "memory_session_id", "project", "platform_source", "user_prompt",
        "custom_title", "started_at", "started_at_epoch", "completed_at", "completed_at_epoch", "status",
    ),
    "observations": (
        "memory_session_id", "project", "text", "type", "title", "subtitle", "facts", "narrative",
        "concepts", "files_read", "files_modified", "prompt_number", "discovery_tokens",
        "agent_type", "agent_id", "created_at", "created_at_epoch",
    ),
    "summaries": (
        "memory_session_id", "project", "request", "investigated", "learned", "completed",
        "next_steps", "files_read", "files_edited", "notes", "prompt_number", "discovery_tokens",
        "created_at", "created_at_epoch",
    ),
    "prompts": (
        "content_session_id", "platform_source", "prompt_number", "prompt_text", "created_at", "created_at_epoch",
    ),
    "work_state": ("local_id", "project", "list_name", "fields", "created_at", "created_at_epoch"),
}

# Same columns the worker dedups on in importSdkSession / importObservation / importSessionSummary / importUserPrompt
KEY_COLUMNS = {
    "sessions": ("platform_source", "content_session_id"),
    "observations": (
        "memory_session_id", "text", "type", "title", "subtitle", "facts", "narrative", "concepts",
        "files_read", "files_modified", "prompt_number", "agent_type", "agent_id", "created_at_epoch",
    ),
    "summaries": (
        "memory_session_id", "request", "investigated", "learned", "completed", "next_steps",
        "files_read", "files_edited", "notes", "prompt_number", "created_at_epoch",
    ),
    "prompts": ("content_session_id", "prompt_number"),
    "work_state": ("local_id", "project", "list_name", "fields", "created_at_epoch"),
}

SCAN_COLUMNS = {
    "sessions": ("user_prompt", "custom_title"),
    "observations": ("text", "title", "subtitle", "facts", "narrative", "concepts", "files_read", "files_modified"),
    "summaries": ("request", "investigated", "learned", "completed", "next_steps", "notes"),
    "prompts": ("prompt_text",),
    "work_state": ("list_name", "fields"),
}

SECRET_PATTERNS = {
    "private-key": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "aws-access-key": re.compile(r"\b(AKIA|ASIA)[0-9A-Z]{16}\b"),
    "github-token": re.compile(r"\b(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{30,}\b|\bgithub_pat_[A-Za-z0-9_]{40,}\b"),
    "slack-token": re.compile(r"\bxox[abpr]-[A-Za-z0-9-]{10,}\b"),
    "anthropic-key": re.compile(r"\bsk-ant-[A-Za-z0-9_-]{20,}\b"),
    "api-key": re.compile(r"\bsk-[A-Za-z0-9_-]{32,}\b"),
    "jwt": re.compile(r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b"),
    "azure-key": re.compile(r"(AccountKey|SharedAccessKey)=[A-Za-z0-9+/=]{20,}"),
    "connection-string-password": re.compile(r"(?i)\b(password|pwd)=[^;\s\"']{6,}"),
    "assigned-secret": re.compile(r"(?i)\b(password|passwd|secret|token|api[_-]?key)\b\s*[:=]\s*[\"']?[^\s\"'<>]{8,}"),
}

# Rows derived from Markdown memory files; those files sync on their own
DERIVED_SOURCES = ('"source":"memory-file"', '"source":"memory-import"')

# work_state_entries columns the direct insert writes; claude-mem before v15 lacks the origin ones
WORK_STATE_COLUMNS = {
    "project", "list_name", "fields", "created_at", "created_at_epoch",
    "synced_at", "origin_device_id", "origin_local_id", "sync_rev",
}

# claude-mem's My Rules: rules are work-state tasks in this list; MY-RULES.md holds the "on" ones these set
RULES_LIST = "my-rules"
RULES_ACTIVE_BY = ("owner", "approved")

# Commands that write the repo or the state dir run one at a time; two sessions' hooks often fire together
LOCKED_COMMANDS = ("export", "import", "sync")
LOCK_FILE = "cm-sync.lock"
# Hooks run cm-sync with `|| true`, so a failed or killed run would go unseen; the next run reports it
LAST_RUN_FILE = "last-run.json"
LOCK_WAIT_SECONDS = 30
# Waits before retrying a git command that lost the race for .git/index.lock to another git process
GIT_LOCK_RETRY_DELAYS = (0.1, 0.2, 0.4, 0.8, 1.5, 2)
# Every device commit stores a full new copy of each grown jsonl file. git's own auto gc counts loose objects,
# not bytes, so a few huge ones a sync never trigger it; cm-sync packs by size under its run lock instead.
# A fetch of fewer objects than unpackLimit is exploded into loose ones; 1 keeps every fetch a pack.
REPO_GIT_CONFIG = (("fetch.unpackLimit", "1"), ("transfer.unpackLimit", "1"), ("gc.auto", "0"))
LOOSE_PACK_BYTES = 256 * 1024 * 1024
# Loose bytes gc left behind (unreachable objects inside gc.pruneExpire); growth is measured from here
LOOSE_FLOOR_KEY = "cm-sync.looseFloor"
# Set to 1 to publish without a gitleaks scan on a device that cannot install it
NO_GITLEAKS_ENV = "CM_SYNC_NO_GITLEAKS"

QUIET = False
WINDOWS = os.name == "nt"


class CmSyncError(Exception):
    pass


STYLES = {"bold": 1, "dim": 2, "red": 31, "green": 32, "yellow": 33, "blue": 34, "magenta": 35, "cyan": 36}
STEPS = {
    "Pulled": ("↓", "cyan"),
    "Imported": ("↓", "blue"),
    "Deleted": ("✗", "yellow"),
    "Exported": ("↑", "magenta"),
    "Published": ("↑", "green"),
    "Rules": ("↻", "green"),
    "Notes": ("✎", "yellow"),
    "Packed": ("▣", "dim"),
}


def colored(stream):
    """ANSI colours only on a terminal and never with NO_COLOR; on Windows only where the terminal announces itself."""
    if "NO_COLOR" in os.environ or os.environ.get("TERM") == "dumb" or not stream.isatty():
        return False
    return not WINDOWS or bool(os.environ.get("WT_SESSION") or os.environ.get("TERM"))


def paint(text, *styles, stream=None):
    if not styles or not text or not colored(stream or sys.stdout):
        return str(text)
    return f"\033[{';'.join(str(STYLES[s]) for s in styles)}m{text}\033[0m"


def info(msg):
    if not QUIET:
        print(msg)


def warn(msg, style="yellow"):
    print(paint(msg, style, stream=sys.stderr), file=sys.stderr)


def step(label, text):
    """One line of sync progress: a coloured arrow and label, padded to one column."""
    glyph, color = STEPS[label]
    info(paint(f"{glyph} {label + ':':<12}", color, "bold") + text)


def counted(*parts):
    """`(n, noun)` pairs as `n noun · n noun`, leaving out the zero counts."""
    shown = [f"{paint(n, 'bold')} {noun}" for n, noun in parts if n]
    return paint(" · ", "dim").join(shown) or paint("nothing", "dim")


# ------------------------------------------------------------------ config


class Config:
    def __init__(self, repo=None, state_dir=None):
        home = Path.home()
        default_data = home / ".claude-mem"
        data_dir = os.environ.get("CLAUDE_MEM_DATA_DIR")
        if not data_dir:
            data_dir = read_json(default_data / "settings.json", {}).get("CLAUDE_MEM_DATA_DIR") or str(default_data)
        self.data_dir = Path(data_dir).expanduser()
        self.settings_path = self.data_dir / "settings.json"
        self.settings = read_json(self.settings_path, {})
        self.db_path = self.data_dir / "claude-mem.db"
        self.rules_path = self.data_dir / "MY-RULES.md"
        self.work_view_dir = self.data_dir / "work-view"
        self.claude_md = Path(os.environ.get("CLAUDE_CONFIG_DIR") or home / ".claude") / "CLAUDE.md"

        host = self.setting("CLAUDE_MEM_WORKER_HOST") or "127.0.0.1"
        if host == "localhost":
            host = "127.0.0.1"
        # claude-mem uses uid 77 where there is none (Windows)
        getuid = getattr(os, "getuid", None)
        uid = getuid() if getuid else 77
        port = self.setting("CLAUDE_MEM_WORKER_PORT") or str(37700 + uid % 100)
        self.worker_url = f"http://{host}:{port}"

        self.repo = Path(repo or os.environ.get("CM_SYNC_REPO") or home / ".claude-memory").expanduser()
        self.remote = os.environ.get("CM_SYNC_REMOTE") or DEFAULT_REMOTE
        xdg_state = os.environ.get("XDG_STATE_HOME") or str(home / ".local" / "state")
        self.state_dir = Path(state_dir or os.environ.get("CM_SYNC_STATE_DIR") or Path(xdg_state) / "cm-sync").expanduser()

    def setting(self, name):
        return os.environ.get(name) or self.settings.get(name)

    @property
    def redaction_enabled(self):
        return str(self.setting("CLAUDE_MEM_REDACT_ENABLED")).lower() == "true"

    @property
    def devices_root(self):
        return self.repo / DEVICES_DIR


def read_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def tilde(path):
    """`path` with the home directory shown as `~`, in forward slashes so it reads the same on Windows."""
    path, home = Path(path), Path.home()
    try:
        return "~/" + path.relative_to(home).as_posix()
    except ValueError:
        return path.as_posix()


def write_text_atomic(path, text, mode=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp{os.getpid()}")
    # LF on every platform, so files in the memory repo are byte-identical across devices
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    if mode is not None:
        os.chmod(tmp, mode)
    os.replace(tmp, path)


# ------------------------------------------------------------------ local state


class State:
    def __init__(self, cfg):
        self.dir = cfg.state_dir
        self.device = read_json(self.dir / "device.json", None)
        self.imported = set(self._lines("imported.keys"))
        self.tombstoned = set(self._lines("tombstoned.keys"))
        # key -> kind for every row this device has published, so deletions become tombstones
        self.exported = dict(line.split(" ", 1) for line in self._lines("exported.keys") if " " in line)

    def _lines(self, name):
        try:
            return (self.dir / name).read_text(encoding="utf-8").splitlines()
        except OSError:
            return []

    def save(self):
        write_text_atomic(self.dir / "imported.keys", "".join(f"{k}\n" for k in sorted(self.imported)))
        write_text_atomic(self.dir / "tombstoned.keys", "".join(f"{k}\n" for k in sorted(self.tombstoned)))
        write_text_atomic(self.dir / "exported.keys", "".join(f"{k} {v}\n" for k, v in sorted(self.exported.items())))

    def create_device(self, name):
        self.device = {"id": str(uuid.uuid4()), "name": name}
        write_text_atomic(self.dir / "device.json", json.dumps(self.device, indent=2) + "\n")

    def require_device(self):
        if not self.device:
            raise CmSyncError("no device id yet: run `cm-sync setup` first")
        return self.device


# ------------------------------------------------------------------ worker


class Worker:
    def __init__(self, url, timeout=60):
        self.url = url
        self.timeout = timeout

    def _request(self, method, route, body=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        req = urllib.request.Request(self.url + route, data=data, method=method)
        if data is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode("utf-8", errors="replace")
        except (urllib.error.URLError, OSError) as e:
            raise CmSyncError(f"claude-mem worker not reachable at {self.url} ({e})") from e

    def health(self):
        try:
            status, body = self._request("GET", "/api/health")
        except CmSyncError:
            return None
        return body if status == 200 and isinstance(body, dict) else None

    def require_health(self):
        health = self.health()
        if not health:
            raise CmSyncError(f"claude-mem worker not running at {self.url}: start a Claude Code session first")
        return health

    def sync_status(self):
        try:
            status, body = self._request("GET", "/api/sync/status")
        except CmSyncError:
            return None
        return body if status == 200 else None

    def import_batch(self, payload):
        status, body = self._request("POST", "/api/import", payload)
        if status != 200:
            raise CmSyncError(f"POST /api/import failed ({status}): {body}")
        return body

    def delete(self, kind, row):
        if kind == "sessions":
            route = f"/api/sessions/{quote(row['platform_source'])}/{quote(row['content_session_id'])}"
        else:
            route = f"/api/{DELETE_ROUTES[kind]}/{row['id']}"
        status, body = self._request("DELETE", route)
        if status in (200, 204, 404):
            return status != 404
        raise CmSyncError(f"DELETE {route} failed ({status}): {body}")

    def restart(self):
        self._request("POST", "/api/admin/restart", {})

    def load_rules(self):
        """Have the worker rewrite MY-RULES.md and load it in CLAUDE.md; None when claude-mem predates 15.1."""
        route = "/api/work-view/rules/load-in-claude-code"
        status, body = self._request("POST", route, {})
        if status == 404:
            return None
        if status != 200:
            raise CmSyncError(f"POST {route} failed ({status}): {body}")
        return True


DELETE_ROUTES = {"observations": "observation", "summaries": "summary", "prompts": "prompt"}


def quote(value):
    return urllib.request.quote(str(value), safe="")


# ------------------------------------------------------------------ rows and keys


def row_key(kind, row):
    values = [kind] + [row.get(c) for c in KEY_COLUMNS[kind]]
    blob = json.dumps(values, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:32]


def connect_ro(db_path):
    if not db_path.exists():
        raise CmSyncError(f"claude-mem database not found: {db_path}")
    con = sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    return con


def read_local(db_path):
    """All local rows per kind, with `id` and filter fields kept for internal use."""
    con = connect_ro(db_path)
    try:
        def select(sql):
            return [dict(r) for r in con.execute(sql)]

        sessions = select(
            "SELECT id, " + ", ".join(COLUMNS["sessions"]) + " FROM sdk_sessions"
        )
        observations = select(
            "SELECT id, metadata, "
            + ", ".join("COALESCE(NULLIF(merged_into_project, ''), project) AS project" if c == "project" else c for c in COLUMNS["observations"])
            + " FROM observations"
        )
        summaries = select(
            "SELECT id, "
            + ", ".join("COALESCE(NULLIF(merged_into_project, ''), project) AS project" if c == "project" else c for c in COLUMNS["summaries"])
            + " FROM session_summaries"
        )
        prompts = select(
            "SELECT p.id, p.content_session_id, COALESCE(NULLIF(s.platform_source, ''), 'claude') AS platform_source, "
            "p.prompt_number, p.prompt_text, p.created_at, p.created_at_epoch "
            "FROM user_prompts p LEFT JOIN sdk_sessions s ON s.id = p.session_db_id"
        )
        # local_id is the row's id on the device that created it, so its key matches that device's tombstones
        work_state = select(
            "SELECT id, COALESCE(CAST(origin_local_id AS INTEGER), id) AS local_id, origin_device_id, origin_local_id, "
            "project, list_name, fields, created_at, created_at_epoch FROM work_state_entries"
        ) if has_work_state(con) else []
    finally:
        con.close()
    return {"sessions": sessions, "observations": observations, "summaries": summaries, "prompts": prompts,
            "work_state": work_state}


def has_work_state(con):
    """True when work_state_entries exists with every column the direct insert writes."""
    columns = {r[1] for r in con.execute("PRAGMA table_info(work_state_entries)")}
    return WORK_STATE_COLUMNS <= columns


def is_derived(row):
    metadata = (row.get("metadata") or "").replace(" ", "")
    return any(s in metadata for s in DERIVED_SOURCES)


ROW_LABELS = {"sessions": "session", "observations": "observation", "summaries": "summary", "prompts": "prompt",
              "work_state": "work-state entry"}


def public(kind, row):
    return {c: row.get(c) for c in COLUMNS[kind]}


def scan_secrets(kind, row):
    hits = []
    for column in SCAN_COLUMNS[kind]:
        value = row.get(column)
        if not isinstance(value, str):
            continue
        for name, pattern in SECRET_PATTERNS.items():
            if pattern.search(value):
                hits.append((column, name))
    return hits


# ------------------------------------------------------------------ export


def device_dir(cfg, device_id):
    return cfg.devices_root / device_id


def read_jsonl(path):
    try:
        with open(path, encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]
    except OSError:
        return []


def segments(path):
    """A published log in reading order: `<name>.jsonl` (format 2 and older, never written again in format 3),
    then `<name>.0001.jsonl`, `<name>.0002.jsonl`, … by number, so "last line wins" holds across files."""
    path = Path(path)
    stem = path.name.removesuffix(".jsonl")
    numbered = re.compile(rf"{re.escape(stem)}\.(\d+)\.jsonl")
    found = []
    try:
        for p in path.parent.iterdir():
            m = numbered.fullmatch(p.name)
            if m and p.is_file():
                found.append((int(m.group(1)), p))
    except OSError:
        pass
    return ([path] if path.is_file() else []) + [p for _, p in sorted(found)]


def read_segments(path):
    """Every row of a published log across its segments, oldest first."""
    return [row for p in segments(path) for row in read_jsonl(p)]


def jsonl(rows):
    return "".join(json.dumps(r, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n" for r in rows)


def append_text(path, text):
    """Add lines to the end of a published file; published lines are never rewritten."""
    if not text:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    needs_newline = False
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            if f.tell():
                f.seek(-1, os.SEEK_END)
                needs_newline = f.read(1) != b"\n"
    except OSError:
        pass
    with open(path, "a", encoding="utf-8", newline="") as f:
        f.write(("\n" if needs_newline else "") + text)


def segment_path(path, number):
    path = Path(path)
    return path.with_name(f"{path.name.removesuffix('.jsonl')}.{number:04d}.jsonl")


def split_segments(last_number, last_size, text, cap=None):
    """Lines of `text` as (segment number, text) chunks: fill the open segment to `cap`, then open the next.

    `last_number` is 0 when only the legacy `<name>.jsonl` exists (or nothing does); that file is never written,
    so the first chunk then goes to segment 1. A line longer than `cap` raises before anything is split."""
    cap = SEGMENT_BYTES if cap is None else cap
    number, size = max(last_number, 1), last_size if last_number else 0
    chunks, current = [], []
    for line in text.splitlines(keepends=True):
        length = len(line.encode("utf-8"))
        if length > cap:
            raise CmSyncError(f"one published line is {length} bytes, over the {cap}-byte segment cap: {line[:80]!r}…")
        if size + length > cap and (current or size):
            if current:
                chunks.append((number, "".join(current)))
                current = []
            number, size = number + 1, 0
        current.append(line)
        size += length
    if current:
        chunks.append((number, "".join(current)))
    return chunks


def append_segmented(path, text):
    """Append lines to the newest numbered segment of the log `path` names, opening the next at SEGMENT_BYTES."""
    if not text:
        return
    numbered = segments(path)[1 if Path(path).is_file() else 0:]
    last = numbered[-1] if numbered else None
    last_number = int(last.name.removesuffix(".jsonl").rsplit(".", 1)[1]) if last else 0
    last_size = last.stat().st_size if last else 0
    for number, chunk in split_segments(last_number, last_size, text):
        append_text(segment_path(path, number), chunk)


def fold_jsonl(path, kind, dead=frozenset()):
    """Published files keep every version of a row: the last line per key wins and tombstoned keys drop out."""
    rows = {}
    for row in read_segments(path):
        rows[row_key(kind, row)] = row
    return {k: r for k, r in rows.items() if k not in dead}


def tombstone_keys(device_path):
    return {t["key"] for t in read_segments(device_path / "tombstones.jsonl")}


def live_rows(device_path, kind):
    return fold_jsonl(device_path / f"{kind}.jsonl", kind, tombstone_keys(device_path))


def pref_rule_id(preference):
    return "pref_" + hashlib.sha256(str(preference).encode("utf-8")).hexdigest()[:12]


def resolved_rule_ids(db_path):
    """Set of rule IDs whose latest status in work_state_entries is on, off, dismissed, or replaced."""
    if not db_path or not Path(db_path).exists():
        return set()
    con = connect_ro(Path(db_path))
    try:
        rows = con.execute(
            "SELECT fields FROM work_state_entries WHERE list_name = ? ORDER BY created_at_epoch, "
            "COALESCE(origin_device_id, ''), COALESCE(CAST(origin_local_id AS INTEGER), id)", (RULES_LIST,)).fetchall()
    except sqlite3.OperationalError:
        return set()
    finally:
        con.close()
    rules = {}
    for row in rows:
        fields = json.loads(row["fields"])
        task = str(fields.get("task") or "")
        rule_id = fields.get("rule_id")
        if not rule_id and task.startswith("Rule: "):
            rule_id = task[len("Rule: "):].strip()
        if not rule_id:
            continue
        rule = rules.setdefault(rule_id, {})
        for key, value in fields.items():
            if value is None:
                rule.pop(key, None)
            else:
                rule[key] = value
    return {rule_id for rule_id, fields in rules.items() if fields.get("status") in ("on", "off", "dismissed", "replaced")}


def work_view_entities(wv_dir, resolved=frozenset()):
    """Flatten claude-mem's work-view ledger into {(kind, id): data}: one entity per line of the append log."""
    out = {}
    wv_dir = Path(wv_dir)
    if (wv_dir / "story.json").is_file():
        story = dict(read_json(wv_dir / "story.json", {}))
        prefs = story.get("preferences")
        if isinstance(prefs, list):
            del story["preferences"]
            for p in prefs:
                rule_id = pref_rule_id(p.get("preference", ""))
                if rule_id not in resolved:
                    out[("preference", rule_id)] = p
        out[("story", "story")] = story
    if (wv_dir / "request-groups.json").is_file():
        rg = read_json(wv_dir / "request-groups.json", {})
        out[("rg", "meta")] = {k: v for k, v in rg.items() if k not in ("groups", "conversations", "ignored")}
        for gid, g in (rg.get("groups") or {}).items():
            out[("group", gid)] = g
        for cid, c in (rg.get("conversations") or {}).items():
            out[("conversation", cid)] = c
        if "ignored" in rg:
            out[("ignored", "ignored")] = rg["ignored"]
    if (wv_dir / "alignment.json").is_file():
        out[("alignment", "alignment")] = read_json(wv_dir / "alignment.json", {})
    if (wv_dir / "progress").is_dir():
        for p in sorted((wv_dir / "progress").glob("g_*.json")):
            if p.is_file():
                out[("progress", p.name)] = read_json(p, {})
    return out


def fold_entities(path):
    """Latest data per (kind, id) of a work-view log; a null data line removes the entity."""
    ents = {}
    for row in read_segments(path):
        key = (row["kind"], row["id"])
        if row.get("data") is None:
            ents.pop(key, None)
        else:
            ents[key] = row["data"]
    return ents


def work_view_from_entities(ents):
    view = {"progress": {i: d for (k, i), d in ents.items() if k == "progress"}}
    if ("rg", "meta") in ents:
        rg = dict(ents[("rg", "meta")])
        rg["groups"] = {i: d for (k, i), d in ents.items() if k == "group"}
        rg["conversations"] = {i: d for (k, i), d in ents.items() if k == "conversation"}
        if ("ignored", "ignored") in ents:
            rg["ignored"] = ents[("ignored", "ignored")]
        view["request_groups"] = rg
    if ("alignment", "alignment") in ents:
        view["alignment"] = ents[("alignment", "alignment")]
    if ("story", "story") in ents:
        story = dict(ents[("story", "story")])
        story["preferences"] = [d for (k, _), d in ents.items() if k == "preference"]
        view["story"] = story
    return view


def device_work_view(device_path):
    """Another device's work-view: its append log, else the snapshot folder older cm-sync versions wrote."""
    if segments(device_path / WORK_VIEW_LOG):
        return work_view_from_entities(fold_entities(device_path / WORK_VIEW_LOG))
    if (device_path / "work-view").is_dir():
        return work_view_from_entities(work_view_entities(device_path / "work-view"))
    return None


def export_work_view(cfg, out_dir, db_path):
    """Append the entities that changed since the last export; returns the number of lines added."""
    wv_dir = cfg.work_view_dir
    if not wv_dir or not wv_dir.is_dir():
        return 0
    current = work_view_entities(wv_dir, resolved_rule_ids(db_path))
    path = out_dir / WORK_VIEW_LOG
    have = fold_entities(path)
    now = int(time.time())
    rows = [{"at": now, "data": data, "id": i, "kind": k} for (k, i), data in sorted(current.items()) if have.get((k, i)) != data]
    rows += [{"at": now, "data": None, "id": i, "kind": k} for (k, i) in sorted(have) if (k, i) not in current]
    append_segmented(path, jsonl(rows))
    return len(rows)


def export(cfg, state, worker=None, with_prompts=False, allow_unredacted=False, exclude_flagged=False):
    device = state.require_device()
    own_format = read_json(device_dir(cfg, device["id"]) / "manifest.json", {}).get("format", 1)
    if own_format > FORMAT_READ:
        raise CmSyncError(f"this device's folder is format {own_format}, newer than this cm-sync ({FORMAT_READ}): update cm-sync")
    if not cfg.redaction_enabled and not allow_unredacted:
        raise CmSyncError(
            "claude-mem redaction is off (CLAUDE_MEM_REDACT_ENABLED), so secrets may be in your memory.\n"
            "Turn it on with `cm-sync setup`, or pass --allow-unredacted to export anyway (the secret scan still runs)."
        )

    local = read_local(cfg.db_path)
    present = {kind: {row_key(kind, r) for r in rows} for kind, rows in local.items()}
    all_present = set().union(*present.values())
    blocked = state.imported | state.tombstoned

    own = {kind: [] for kind in KINDS}
    for kind in ("observations", "summaries", "prompts"):
        if kind == "prompts" and not with_prompts:
            continue
        for row in local[kind]:
            if kind == "observations" and (row.get("type") == "sensitive" or is_derived(row)):
                continue
            if row_key(kind, row) not in blocked:
                own[kind].append(row)
    # Rows with an origin came from another device (cm-sync or claude-mem cloud sync)
    own["work_state"] = [r for r in local["work_state"]
                         if not r.get("origin_device_id") and row_key("work_state", r) not in blocked]

    by_memory_id = {s["memory_session_id"]: s for s in local["sessions"] if s.get("memory_session_id")}
    by_content_id = {(s["platform_source"], s["content_session_id"]): s for s in local["sessions"]}
    needed = {}
    for kind in ("observations", "summaries"):
        for row in own[kind]:
            session = by_memory_id.get(row["memory_session_id"])
            if session:
                needed[session["id"]] = session
    for row in own["prompts"]:
        session = by_content_id.get((row["platform_source"], row["content_session_id"]))
        if session:
            needed[session["id"]] = session
    own["sessions"] = [dict(s, user_prompt=s["user_prompt"] if with_prompts else None) for s in needed.values()]

    flagged = {}
    for kind in KINDS:
        for row in own[kind]:
            for column, pattern in scan_secrets(kind, row):
                flagged.setdefault((kind, row["id"]), (row, []))[1].append(f"{column} matches {pattern}")
    if flagged:
        lines = [f"  {ROW_LABELS[kind]} #{row_id} ({(row.get('title') or row.get('custom_title') or row.get('request') or row.get('list_name') or '')[:60]}): {', '.join(hits)}"
                 for (kind, row_id), (row, hits) in flagged.items()]
        listing = "possible secrets found:\n" + "\n".join(lines)
        # No worker route deletes sessions or work state
        deletable = {k: v for k, v in flagged.items() if k[0] not in ("sessions", "work_state")}
        if not exclude_flagged and worker and deletable and ask_tty(
                listing + f"\nDelete these {len(deletable)} rows from claude-mem now?", default=True):
            for (kind, _), (row, _) in deletable.items():
                worker.delete(kind, row)
                all_present.discard(row_key(kind, row))
            info(f"Deleted {len(deletable)} rows")
            kept = [k for k in flagged if k not in deletable]
            if kept:
                warn("Kept local only (sessions and work state are never deleted here): "
                     + ", ".join(f"{ROW_LABELS[kind]} #{i}" for kind, i in kept))
        elif not exclude_flagged:
            raise CmSyncError(
                listing.replace("found:", "found, nothing was written:", 1) +
                f"\nDelete those rows in the claude-mem viewer ({cfg.worker_url}), or pass --exclude-flagged to keep them local only."
            )
        else:
            warn("Kept local only " + listing)
        own = {kind: [r for r in rows if (kind, r["id"]) not in flagged] for kind, rows in own.items()}

    published = {kind: sorted(((row_key(kind, r), public(kind, r)) for r in own[kind]),
                              key=lambda kr: (kr[1].get("created_at_epoch") or kr[1].get("started_at_epoch") or 0, kr[0]))
                 for kind in KINDS}

    out = device_dir(cfg, device["id"])
    old_tombstones = read_segments(out / "tombstones.jsonl")
    known = {t["key"] for t in old_tombstones}
    now = int(time.time())
    new_tombstones = [{"kind": kind, "key": key, "at": now}
                      for key, kind in sorted(state.exported.items())
                      if key not in all_present and key not in known]

    dead = known | {t["key"] for t in new_tombstones}
    appended, live = {}, {}
    for kind in KINDS:
        path = out / f"{kind}.jsonl"
        have = fold_jsonl(path, kind)
        fresh = [] if kind == "prompts" and not with_prompts else [(k, r) for k, r in published[kind] if have.get(k) != r]
        append_segmented(path, jsonl(r for _, r in fresh))
        appended[kind] = len(fresh)
        live[kind] = len({k for k in have.keys() | {k for k, _ in fresh} if k not in dead})
    append_segmented(out / "tombstones.jsonl", jsonl(new_tombstones))
    appended["work_view"] = export_work_view(cfg, out, cfg.db_path)

    version = (worker.health() or {}).get("version") if worker else None
    manifest = {
        "format": FORMAT_WRITE,
        "device_id": device["id"],
        "device_name": device["name"],
        "claude_mem_version": version or read_json(out / "manifest.json", {}).get("claude_mem_version"),
        "counts": live,
    }
    write_if_changed(out / "manifest.json", json.dumps(manifest, indent=2, sort_keys=True) + "\n")

    for t in new_tombstones:
        state.exported.pop(t["key"], None)
    for kind in KINDS:
        for key, _ in published[kind]:
            state.exported[key] = kind
    state.save()

    step("Exported", counted(*((appended[k], f"new {k}".replace("_", " ")) for k in appended if k != "prompts" or with_prompts), (len(new_tombstones), "new tombstones")))
    info(" " * 14 + paint(f"→ {tilde(out.parent)}/{device['id'][:8]}…", "dim"))
    return {"published": appended, "tombstones": len(new_tombstones)}


def write_if_changed(path, text):
    try:
        if path.read_text(encoding="utf-8") == text:
            return False
    except OSError:
        pass
    write_text_atomic(path, text)
    return True


# ------------------------------------------------------------------ import


def other_devices(cfg, own_id):
    if not cfg.devices_root.is_dir():
        return []
    return sorted(p for p in cfg.devices_root.iterdir() if p.is_dir() and p.name != own_id and not p.name.startswith("."))


def batches(rows_by_kind, sessions, limit=BATCH_BYTES):
    """Yield (payload, keys_by_kind) batches under `limit` bytes, each carrying the sessions its rows need."""
    by_memory_id = {s["memory_session_id"]: s for _, s in sessions if s.get("memory_session_id")}
    by_content_id = {(s["platform_source"], s["content_session_id"]): s for _, s in sessions}
    session_keys = {id(s): k for k, s in sessions}

    def empty():
        return {kind: [] for kind in IMPORT_KINDS}, {kind: [] for kind in IMPORT_KINDS}, set(), 2

    payload, keys, included, size = empty()
    for kind in ("observations", "summaries", "prompts"):
        for key, row in rows_by_kind.get(kind, []):
            if kind == "prompts":
                session = by_content_id.get((row.get("platform_source"), row["content_session_id"]))
            else:
                session = by_memory_id.get(row["memory_session_id"])
            def cost():
                extra = [session] if session is not None and id(session) not in included else []
                return extra, len(json.dumps(row)) + sum(len(json.dumps(s)) for s in extra) + 2

            extra, row_size = cost()
            if size + row_size > limit and any(payload[k] for k in IMPORT_KINDS):
                yield payload, keys
                payload, keys, included, size = empty()
                extra, row_size = cost()
            for s in extra:
                payload["sessions"].append(s)
                keys["sessions"].append(session_keys[id(s)])
                included.add(id(s))
            payload[kind].append(row)
            keys[kind].append(key)
            size += row_size
    if any(payload[k] for k in IMPORT_KINDS):
        yield payload, keys


def import_work_view(cfg, state, db_path, other_device_dirs):
    wv_dir = cfg.work_view_dir
    if not wv_dir:
        return
    views = [v for v in (device_work_view(d) for d in other_device_dirs) if v]
    if not views:
        return

    # 1. progress/
    local_prog_dir = wv_dir / "progress"
    prog_names = {p.name for p in local_prog_dir.glob("g_*.json")} if local_prog_dir.is_dir() else set()
    for v in views:
        prog_names |= set(v["progress"])
    for name in sorted(prog_names):
        candidates = []
        if (local_prog_dir / name).is_file():
            candidates.append(read_json(local_prog_dir / name, {}))
        candidates += [v["progress"][name] for v in views if name in v["progress"]]
        best = max(candidates, key=lambda x: str(x.get("checkedAt") or x.get("changedAt") or x.get("lastActivityAt") or ""))
        write_if_changed(local_prog_dir / name, json.dumps(best, indent=2, sort_keys=True) + "\n")

    # 2. request-groups.json
    rg_candidates = []
    if (wv_dir / "request-groups.json").is_file():
        rg_candidates.append(read_json(wv_dir / "request-groups.json", {}))
    rg_candidates += [v["request_groups"] for v in views if "request_groups" in v]
    if rg_candidates:
        best_rg = max(rg_candidates, key=lambda r: str(r.get("updatedAt") or ""))
        merged_rg = dict(best_rg)
        merged_groups = {}
        merged_convs = {}
        merged_ignored = dict(best_rg.get("ignored", {})) if isinstance(best_rg.get("ignored"), dict) else []
        for cand in rg_candidates:
            for gid, g in (cand.get("groups") or {}).items():
                if gid not in merged_groups:
                    merged_groups[gid] = g
                else:
                    t1 = str(merged_groups[gid].get("decidedAt") or merged_groups[gid].get("updatedAt") or "")
                    t2 = str(g.get("decidedAt") or g.get("updatedAt") or "")
                    if t2 > t1:
                        merged_groups[gid] = g
            for cid, c in (cand.get("conversations") or {}).items():
                merged_convs[cid] = c
            if isinstance(merged_ignored, dict) and isinstance(cand.get("ignored"), dict):
                merged_ignored.update(cand["ignored"])
            elif isinstance(merged_ignored, list) and isinstance(cand.get("ignored"), list):
                for x in cand["ignored"]:
                    if x not in merged_ignored:
                        merged_ignored.append(x)
        merged_rg["groups"] = merged_groups
        merged_rg["conversations"] = merged_convs
        merged_rg["ignored"] = merged_ignored
        max_up = max((str(c.get("updatedAt") or "") for c in rg_candidates), default="")
        if max_up:
            merged_rg["updatedAt"] = max_up
        write_if_changed(wv_dir / "request-groups.json", json.dumps(merged_rg, indent=2, sort_keys=True) + "\n")

    # 3. alignment.json
    al_candidates = []
    if (wv_dir / "alignment.json").is_file():
        al_candidates.append(read_json(wv_dir / "alignment.json", {}))
    al_candidates += [v["alignment"] for v in views if "alignment" in v]
    if al_candidates:
        best_al = max(al_candidates, key=lambda a: str(a.get("alignedAt") or ""))
        write_if_changed(wv_dir / "alignment.json", json.dumps(best_al, indent=2, sort_keys=True) + "\n")

    # 4. story.json
    story_candidates = []
    if (wv_dir / "story.json").is_file():
        story_candidates.append(read_json(wv_dir / "story.json", {}))
    story_candidates += [v["story"] for v in views if "story" in v]
    if story_candidates:
        best_story = dict(max(story_candidates, key=lambda s: str(s.get("writtenAt") or "")))
        seen_prefs = {}
        for cand in story_candidates:
            for p in (cand.get("preferences") or []):
                text = p.get("preference")
                if not text:
                    continue
                if text not in seen_prefs or (p.get("timesSeen") or 0) > (seen_prefs[text].get("timesSeen") or 0):
                    seen_prefs[text] = p
        resolved = resolved_rule_ids(db_path)
        filtered = [p for text, p in seen_prefs.items() if pref_rule_id(text) not in resolved]
        filtered.sort(key=lambda p: (-(p.get("timesSeen") or 0), p.get("preference", "")))
        best_story["preferences"] = filtered
        write_if_changed(wv_dir / "story.json", json.dumps(best_story, indent=2, sort_keys=True) + "\n")


def _readable(device_path):
    """Skip a device written by a newer cm-sync: its files may mean something this version doesn't know."""
    version = read_json(device_path / "manifest.json", {}).get("format", 1)
    if version > FORMAT_READ:
        warn(f"skipping {device_path.name}: format {version} is newer than this cm-sync ({FORMAT_READ}); update cm-sync")
        return False
    return True


def import_all(cfg, state, worker, full=False):
    device = state.require_device()
    worker.require_health()
    devices = other_devices(cfg, device["id"])
    if not devices:
        step("Imported", paint("nothing, no other devices in " + tilde(cfg.devices_root), "dim"))
        return {"imported": 0, "skipped": 0, "rejected": 0, "deleted": 0}

    # A skipped device's tombstones may sit in files this version does not read; apply none of them
    devices = [d for d in devices if _readable(d)]
    tombstones = {}
    for d in devices:
        for t in read_segments(d / "tombstones.jsonl"):
            tombstones[t["key"]] = t.get("kind", "observations")
    blocked = set(tombstones) | state.tombstoned
    known = set() if full else state.imported

    totals = {"imported": 0, "skipped": 0, "rejected": 0, "deleted": 0}
    for d in devices:
        manifest = read_json(d / "manifest.json", {})
        name = manifest.get("device_name") or d.name
        sessions = list(fold_jsonl(d / "sessions.jsonl", "sessions").items())
        rows = {}
        for kind in ("observations", "summaries", "prompts", "work_state"):
            rows[kind] = [(key, row) for key, row in fold_jsonl(d / f"{kind}.jsonl", kind).items()
                          if key not in blocked and key not in known]
        if not any(rows.values()):
            step("Imported", f"{name}: " + paint("up to date", "dim"))
            continue

        imported = skipped = rejected = 0
        for payload, keys in batches(rows, sessions):
            result = worker.import_batch(payload)
            stats = result.get("stats", {})
            imported += sum(stats.get(f"{k}Imported", 0) for k in ("observations", "summaries", "prompts"))
            skipped += sum(stats.get(f"{k}Skipped", 0) for k in ("observations", "summaries", "prompts"))
            bad = result.get("rejected") or {}
            for kind in IMPORT_KINDS:
                bad_idx = {r.get("index") for r in bad.get(kind, [])}
                rejected += len(bad_idx) if kind != "sessions" else 0
                for i, key in enumerate(keys[kind]):
                    if i not in bad_idx:
                        state.imported.add(key)
                for r in bad.get(kind, [])[:5]:
                    warn(f"  {name}: {kind}[{r.get('index')}] rejected: {r.get('reason')}")
        if rows["work_state"]:
            added = insert_work_state(cfg, d.name, [row for _, row in rows["work_state"]])
            if added is not None:
                imported += added
                skipped += len(rows["work_state"]) - added
                state.imported.update(key for key, _ in rows["work_state"])
        step("Imported", f"{name}: " + counted((imported, "new"), (skipped, "already present"), (rejected, "rejected")))
        totals["imported"] += imported
        totals["skipped"] += skipped
        totals["rejected"] += rejected

    pending = {k: v for k, v in tombstones.items() if k not in state.tombstoned}
    if pending:
        local = read_local(cfg.db_path)
        order = ("observations", "summaries", "prompts", "sessions", "work_state")
        index = {kind: {row_key(kind, r): r for r in local[kind]} for kind in order}
        for kind in order:
            for key, t_kind in pending.items():
                if t_kind != kind:
                    continue
                row = index[kind].get(key)
                if row is not None and (delete_work_state(cfg, row) if kind == "work_state" else worker.delete(kind, row)):
                    totals["deleted"] += 1
                state.tombstoned.add(key)
        if totals["deleted"]:
            step("Deleted", f"{totals['deleted']} rows deleted on other devices")

    state.save()
    import_work_view(cfg, state, cfg.db_path, devices)
    # Every import, not only when rule rows arrive: rows imported before cm-sync rebuilt rules never arrive again
    rebuild_rules(cfg, worker)
    return totals


def rules_loaded(cfg):
    """True when CLAUDE.md imports MY-RULES.md, written the way claude-mem writes the line."""
    try:
        lines = cfg.claude_md.read_text(encoding="utf-8").splitlines()
    except OSError:
        return False
    return bool({line.strip() for line in lines} & {"@" + tilde(cfg.rules_path), "@" + str(cfg.rules_path)})


def rule_counts(db_path):
    """(active, total) My Rules, folded like claude-mem: each rule's fields from its entries, oldest first."""
    con = connect_ro(db_path)
    try:
        rows = con.execute(
            "SELECT fields FROM work_state_entries WHERE list_name = ? ORDER BY created_at_epoch, "
            "COALESCE(origin_device_id, ''), COALESCE(CAST(origin_local_id AS INTEGER), id)", (RULES_LIST,)).fetchall()
    except sqlite3.OperationalError:
        return None
    finally:
        con.close()
    rules = {}
    for row in rows:
        fields = json.loads(row["fields"])
        task = str(fields.get("task") or "")
        if not task.startswith("Rule: "):
            continue
        rule = rules.setdefault(task, {})
        for key, value in fields.items():
            if value is None:
                rule.pop(key, None)
            else:
                rule[key] = value
    active = sum(r.get("status") == "on" and r.get("set_by") in RULES_ACTIVE_BY for r in rules.values())
    return active, len(rules)


def rebuild_rules(cfg, worker):
    """Rewrite MY-RULES.md through the worker: it rebuilds the file only for rules its own cloud sync applies."""
    if not rules_loaded(cfg):
        counts = rule_counts(cfg.db_path) if cfg.db_path.exists() else None
        if counts and counts[0]:
            info(paint(f"  My Rules aren't loaded in {tilde(cfg.claude_md)}, run `cm-sync setup`", "dim"))
        return
    try:
        rebuilt = worker.load_rules()
    except CmSyncError as e:
        warn(f"cm-sync: My Rules not rebuilt ({e})")
        return
    if rebuilt is None:
        warn("cm-sync: My Rules not rebuilt, the worker needs claude-mem 15.1+")
        return
    step("Rules", "rebuilt " + tilde(cfg.rules_path))


def connect_rw(db_path):
    # timeout waits out the worker's write locks; the database is in WAL mode, so its reads go on
    return sqlite3.connect(db_path.resolve().as_uri() + "?mode=rw", uri=True, timeout=5)


def insert_work_state(cfg, origin_device, rows):
    """Insert another device's work-state rows the way claude-mem's cloud sync applies them.

    Keeps created_at_epoch, which decides the latest value of every field. The unique
    (origin_device_id, origin_local_id) index makes re-imports no-ops. Returns how many rows
    were new, or None when this claude-mem has no origin columns.
    """
    con = connect_rw(cfg.db_path)
    try:
        if not has_work_state(con):
            warn("cm-sync: claude-mem has no work-state origin columns (needs v15+), work state not imported")
            return None
        now = int(time.time() * 1000)
        with con:
            before = con.total_changes
            con.executemany(
                "INSERT OR IGNORE INTO work_state_entries (project, list_name, fields, created_at, created_at_epoch, "
                "synced_at, origin_device_id, origin_local_id, sync_rev) VALUES (?, ?, ?, ?, ?, ?, ?, ?, '1')",
                [(r["project"], r["list_name"], r["fields"], r["created_at"], r["created_at_epoch"],
                  now, origin_device, str(r["local_id"])) for r in rows],
            )
            return con.total_changes - before
    except sqlite3.Error as e:
        raise CmSyncError(f"work-state import failed, nothing was written ({e})") from e
    finally:
        con.close()


def delete_work_state(cfg, row):
    """Delete a work-state row that came from another device; this device's own rows are never deleted."""
    if not row.get("origin_device_id"):
        return False
    con = connect_rw(cfg.db_path)
    try:
        with con:
            cur = con.execute("DELETE FROM work_state_entries WHERE origin_device_id = ? AND origin_local_id = ?",
                              (row["origin_device_id"], row["origin_local_id"]))
            return cur.rowcount > 0
    finally:
        con.close()


# ------------------------------------------------------------------ refile


def refile(cfg, worker, session_id, project):
    """Move a session's observations and summaries to another project: import copies, then delete the originals."""
    worker.require_health()
    con = connect_ro(cfg.db_path)
    try:
        con_rows = con.execute("SELECT id, " + ", ".join(COLUMNS["sessions"]) + " FROM sdk_sessions WHERE content_session_id = ?", (session_id,))
        sessions = [dict(r) for r in con_rows]
    finally:
        con.close()
    if not sessions:
        raise CmSyncError(f"no claude-mem session with id {session_id}")
    source = sessions[0]
    if source["project"] == project:
        raise CmSyncError(f"session {session_id} already belongs to {project}")

    local = read_local(cfg.db_path)
    originals = {kind: [r for r in local[kind] if r.get("memory_session_id") == source["memory_session_id"]]
                 for kind in ("observations", "summaries")}
    total = sum(len(v) for v in originals.values())
    if not total:
        info(f"Nothing to move: session {session_id} has no observations or summaries left")
        return

    target = dict(public("sessions", source),
                  content_session_id=f"{session_id}@{project}",
                  memory_session_id=f"{source['memory_session_id']}@{project}",
                  project=project)
    rows = {kind: [] for kind in originals}
    for kind, items in originals.items():
        for row in items:
            copy = dict(public(kind, row), memory_session_id=target["memory_session_id"], project=project)
            rows[kind].append((row_key(kind, copy), copy))

    accepted = 0
    for payload, _ in batches(rows, [(row_key("sessions", target), target)]):
        result = worker.import_batch(payload)
        if any(result.get("rejected", {}).get(k) for k in ("sessions", "observations", "summaries")):
            raise CmSyncError(f"import rejected rows, originals kept: {result['rejected']}")
        stats = result.get("stats", {})
        accepted += sum(stats.get(f"{k}{s}", 0) for k in ("observations", "summaries") for s in ("Imported", "Skipped"))
    if accepted != total:
        raise CmSyncError(f"only {accepted} of {total} rows were accepted, originals kept")

    for kind, items in originals.items():
        for row in items:
            worker.delete(kind, row)
    info(f"Moved {len(originals['observations'])} observations and {len(originals['summaries'])} summaries to {project}")


# ------------------------------------------------------------------ git


def try_lock(handle):
    """Take an exclusive OS lock without waiting. The OS drops it when the process ends, so a crash leaves nothing stale."""
    try:
        if WINDOWS:
            import msvcrt
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


@contextlib.contextmanager
def single_instance(cfg, wait=None):
    """Hold the state dir's lock, waiting up to `wait` seconds for another cm-sync to finish."""
    wait = LOCK_WAIT_SECONDS if wait is None else wait
    cfg.state_dir.mkdir(parents=True, exist_ok=True)
    path = cfg.state_dir / LOCK_FILE
    with open(path, "a+") as handle:
        deadline = time.monotonic() + wait
        announced = False
        while not try_lock(handle):
            if time.monotonic() >= deadline:
                raise CmSyncError(f"another cm-sync is still running after {wait:g}s (lock: {tilde(path)}); nothing was changed")
            if not announced:
                info("Waiting for another cm-sync to finish…")
                announced = True
            time.sleep(0.1)
        yield


def git(cfg, *args, check=True):
    command = ["git", "-C", str(cfg.repo), *args]
    result = subprocess.run(command, capture_output=True, encoding="utf-8", errors="replace")
    for delay in GIT_LOCK_RETRY_DELAYS:
        if result.returncode == 0 or "index.lock" not in result.stderr:
            break
        time.sleep(delay)
        result = subprocess.run(command, capture_output=True, encoding="utf-8", errors="replace")
    if check and result.returncode != 0:
        raise CmSyncError(f"git {' '.join(args)} failed:\n{result.stderr.strip() or result.stdout.strip()}")
    return result


def require_repo(cfg):
    if git(cfg, "rev-parse", "--is-inside-work-tree", check=False).returncode != 0:
        raise CmSyncError(f"{cfg.repo} is not a git repo: run `cm-sync setup`")


def has_upstream(cfg):
    return git(cfg, "rev-parse", "--abbrev-ref", "@{upstream}", check=False).returncode == 0


def require_no_conflicts(cfg):
    unmerged = git(cfg, "diff", "--name-only", "--diff-filter=U").stdout.split()
    if not unmerged:
        return
    stashed = "; your local edits are also kept in `git stash list`" if git(cfg, "stash", "list").stdout.strip() else ""
    raise CmSyncError(
        f"unmerged files in {cfg.repo}: {', '.join(unmerged)}\n"
        f"Resolve them, `git add` them{stashed}, then run cm-sync again"
    )


def recover_interrupted_rebase(cfg):
    """A pull killed mid-rebase (a hook timeout) leaves rebase state holding only its autostash; every later pull fails on it."""
    for name in ("rebase-merge", "rebase-apply"):
        path = Path(git(cfg, "rev-parse", "--git-path", name).stdout.strip())
        if not path.is_absolute():
            path = cfg.repo / path
        if not path.is_dir():
            continue
        if (path / "head-name").exists():
            raise CmSyncError(f"a rebase is in progress in {cfg.repo}: finish it (`git rebase --continue` or `--abort`), then run cm-sync again")
        # --quit keeps the autostash as a stash entry and leaves HEAD, index and files alone
        git(cfg, "rebase", "--quit")
        warn(f"Recovered from an interrupted pull in {tilde(cfg.repo)}; its uncommitted changes are kept in `git stash list`")


def pull(cfg):
    require_repo(cfg)
    recover_interrupted_rebase(cfg)
    if not has_upstream(cfg):
        return
    require_no_conflicts(cfg)
    branch = git(cfg, "symbolic-ref", "--short", "HEAD").stdout.strip()
    remote = git(cfg, "config", f"branch.{branch}.remote").stdout.strip()
    merge = git(cfg, "config", f"branch.{branch}.merge").stdout.strip().removeprefix("refs/heads/")
    # Naming the branch keeps FETCH_HEAD to one entry even when an editor fetches at the same time
    args = ("pull", "--rebase", "--autostash", "--quiet", remote, merge)
    if git(cfg, *args, check=False).returncode != 0:
        time.sleep(1)
        git(cfg, *args)
    # A conflicting autostash pop still exits 0, leaving the conflict for the next pull to trip over
    require_no_conflicts(cfg)
    sha, _, subject = git(cfg, "log", "-1", "--format=%h %s").stdout.strip().partition(" ")
    step("Pulled", f"{paint(sha, 'yellow')} {subject}")


TOMBSTONE_KEY = re.compile(r"[0-9a-f]{32}")
TOMBSTONE_FILE = re.compile(r"tombstones(\.\d+)?\.jsonl")
GITLEAKS_ALLOWED = "gitleaks-allowed.keys"


def gitleaks_key(finding):
    """Identify a finding by rule and secret hash, so it survives line shifts and keeps the secret off disk."""
    digest = hashlib.sha256(finding.get("Secret", "").encode("utf-8")).hexdigest()
    return f"{finding.get('RuleID', '')} {digest}"


def gitleaks_findings(path):
    config = Path(__file__).resolve().parent / "gitleaks.toml"
    with tempfile.TemporaryDirectory(prefix="cm-sync-gitleaks-") as tmp:
        report = Path(tmp) / "report.json"
        result = subprocess.run(["gitleaks", "dir", str(path), "--config", str(config), "--no-banner", "--report-format", "json", "--report-path", str(report)],
                                capture_output=True, encoding="utf-8", errors="replace")
        if result.returncode == 0:
            return []
        try:
            return json.loads(report.read_text(encoding="utf-8")) or []
        except (OSError, ValueError):
            raise CmSyncError(f"gitleaks failed on {path}, nothing was committed:\n{result.stderr.strip()}")


HUNK = re.compile(r"@@ -\S+ \+(\d+)")


def staged_additions(cfg, rel, dest):
    """Write the lines the index adds under rel to dest, one file per path; return {file: (path, [real line numbers])}."""
    out = git(cfg, "diff", "--cached", "-U0", "--text", "--no-ext-diff", "--no-renames", "--no-color", "--", rel).stdout
    lines_of, current, number = {}, None, 0
    for line in out.splitlines():
        if line.startswith("Binary files"):
            raise CmSyncError(f"git sees binary data under {rel}, so it cannot be scanned and nothing was committed:\n{line}")
        if line.startswith("+++ "):
            current = None if line == "+++ /dev/null" else line[6:]
            if current is not None:
                lines_of.setdefault(current, [])
        elif current is not None and line.startswith("@@"):
            m = HUNK.match(line)
            if m:
                number = int(m.group(1))
        elif current is not None and line.startswith("+"):
            lines_of[current].append((number, line[1:]))
            number += 1
    numbers = {}
    for name, rows in lines_of.items():
        target = Path(dest) / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("".join(text + "\n" for _, text in rows), encoding="utf-8")
        numbers[str(target)] = (name, [n for n, _ in rows])
    return numbers


def staged_findings(cfg, rel):
    """gitleaks over only the lines this commit adds, reported against the real files and line numbers."""
    with tempfile.TemporaryDirectory(prefix="cm-sync-added-") as tmp:
        numbers = staged_additions(cfg, rel, tmp)
        found = []
        for f in gitleaks_findings(tmp):
            name, rows = numbers.get(f.get("File", ""), (Path(f.get("File", "")).name, []))
            line = f.get("StartLine") or 0
            found.append(dict(f, File=str(cfg.repo / name), StartLine=rows[line - 1] if 0 < line <= len(rows) else line))
        return found


def run_gitleaks(path, state_dir, scan=None):
    if not shutil.which("gitleaks"):
        if os.environ.get(NO_GITLEAKS_ENV) == "1":
            warn(f"gitleaks is not installed; publishing {tilde(path)} unscanned ({NO_GITLEAKS_ENV}=1)")
            return
        raise CmSyncError(
            f"gitleaks is not installed, so {tilde(path)} was not scanned and nothing was committed.\n"
            f"Install gitleaks, or set {NO_GITLEAKS_ENV}=1 to publish without the scan."
        )
    allowed_file = Path(state_dir) / GITLEAKS_ALLOWED
    try:
        allowed = set(allowed_file.read_text(encoding="utf-8").splitlines())
    except OSError:
        allowed = set()
    # Tombstone keys are row_key() hashes that cm-sync writes itself; generic-api-key mistakes them for keys
    findings = [f for f in (scan() if scan else gitleaks_findings(path))
                if not (TOMBSTONE_FILE.fullmatch(Path(f.get("File", "")).name) and TOMBSTONE_KEY.fullmatch(f.get("Secret", "")))
                and gitleaks_key(f) not in allowed]
    if not findings:
        return

    def shown(f):
        secret = f.get("Secret", "")
        match = (f.get("Match") or "").replace(secret, "REDACTED") if secret else f.get("Match", "")
        return f"  {Path(f.get('File', '')).name}:{f.get('StartLine')} {f.get('RuleID')}: {match[:80]}"

    listing = f"gitleaks found possible secrets in {path}:\n" + "\n".join(shown(f) for f in findings)
    if ask_tty(listing + f"\nThese are false positives: allow them on this device and publish?"):
        keys = sorted(allowed | {gitleaks_key(f) for f in findings})
        write_text_atomic(allowed_file, "".join(f"{k}\n" for k in keys))
        info(f"Allowed {len(findings)} gitleaks findings ({tilde(allowed_file)})")
        return
    raise CmSyncError(
        listing.replace(":\n", ", nothing was committed:\n", 1) +
        "\nDelete real secrets in the claude-mem viewer. If these are false positives, run `cm-sync sync` in a terminal and allow them."
    )


# Memory notes written by Claude Code live beside claude-mem/ in the repo; sync commits them on their own
NOTE_PATHSPEC = (":(glob)*.md", "unslop-voice", ".gitattributes")
INDEX = "MEMORY.md"
INDEX_LINE = re.compile(r"^- \[([^\]]*)\]\(([^)]+\.md)\)")
NOTE_TYPES = ("user", "feedback", "project", "reference")


def note_meta(path):
    """name, description and type from a note's frontmatter; empty when it has none."""
    try:
        lines = path.read_text(encoding="utf-8").split("\n")
    except OSError:
        return {}
    if not lines or lines[0].strip() != "---":
        return {}
    meta = {}
    for line in lines[1:]:
        if line.strip() == "---":
            break
        m = re.match(r"\s*(name|description|type):\s*(.*)$", line)
        if m:
            meta[m.group(1)] = m.group(2).strip().strip("\"'")
    return meta


def organize_notes(cfg, write=True):
    """Keep MEMORY.md pointing at the notes that exist. Adds a line for an unindexed note, drops one whose file is gone
    and never rewrites a line that stays. Returns (added, dropped, problems)."""
    index_path = cfg.repo / INDEX
    if not index_path.is_file():
        return [], [], []
    text = index_path.read_text(encoding="utf-8")
    notes = sorted(p.name for p in cfg.repo.glob("*.md") if p.name != INDEX)
    kept, dropped, seen = [], [], {}
    for line in text.split("\n"):
        m = INDEX_LINE.match(line)
        if m and "://" not in m.group(2):
            if not (cfg.repo / m.group(2)).is_file():
                dropped.append(m.group(2))
                continue
            seen[m.group(2)] = seen.get(m.group(2), 0) + 1
        kept.append(line)
    added = [n for n in notes if n not in seen]
    if added or dropped:
        while kept and not kept[-1].strip():
            kept.pop()
        for name in added:
            title = name.removesuffix(".md").replace("-", " ")
            description = note_meta(cfg.repo / name).get("description")
            kept.append(f"- [{title[:1].upper() + title[1:]}]({name})" + (f" — {description}" if description else ""))
        kept.append("")
        if write:
            write_text_atomic(index_path, "\n".join(kept))

    problems = [f"{INDEX} lists {name} {n} times" for name, n in sorted(seen.items()) if n > 1]
    for name in notes:
        if name == "README.md":
            continue
        meta = note_meta(cfg.repo / name)
        missing = [k for k in ("name", "description", "type") if not meta.get(k)]
        if missing:
            problems.append(f"{name}: frontmatter lacks {', '.join(missing)}")
            continue
        if meta["name"] != name.removesuffix(".md"):
            problems.append(f"{name}: name is {meta['name']}, expected {name.removesuffix('.md')}")
        if meta["type"] not in NOTE_TYPES:
            problems.append(f"{name}: type {meta['type']} is not one of {', '.join(NOTE_TYPES)}")
    return added, dropped, problems


def changed_notes(cfg):
    out = git(cfg, "ls-files", "-z", "-m", "-o", "-d", "--exclude-standard", "--", *NOTE_PATHSPEC).stdout
    return sorted({f for f in out.split("\0") if f})


def commit_notes(cfg, device):
    """Commit changed notes in their own commit before the pull, so the pull has nothing of theirs to stash."""
    require_repo(cfg)
    require_no_conflicts(cfg)
    added, dropped, problems = organize_notes(cfg)
    if added or dropped:
        step("Notes", f"index: {len(added)} added, {len(dropped)} dropped")
    for problem in problems:
        warn(f"note: {problem}")
    files = changed_notes(cfg)
    if not files:
        return False
    git(cfg, "add", "-A", "--", *files)
    try:
        for f in files:
            if (cfg.repo / f).is_file():
                run_gitleaks(cfg.repo / f, cfg.state_dir)
    except CmSyncError:
        git(cfg, "reset", "--quiet", "--", *files)
        raise
    status = [line.partition("\t")[0][:1] for line in git(cfg, "diff", "--cached", "--name-status", "--", *files).stdout.splitlines()]
    message = f"memory: {device['name']} +{status.count('A')} ~{sum(s in 'MRTC' for s in status)} -{status.count('D')}"
    git(cfg, "commit", "--quiet", "--no-verify", "-m", message, "--", *files)
    step("Notes", message.removeprefix("memory: "))
    return True


def configure_repo(cfg):
    for key, value in REPO_GIT_CONFIG:
        if git(cfg, "config", "--local", "--get", key, check=False).stdout.strip() != value:
            git(cfg, "config", "--local", key, value)


def loose_bytes(cfg):
    out = git(cfg, "count-objects", "-v").stdout
    fields = dict(line.split(": ", 1) for line in out.splitlines() if ": " in line)
    return int(fields.get("size", 0)) * 1024


def maintain(cfg):
    """Run gc once loose objects grow LOOSE_PACK_BYTES past what the last gc left; runs under the run lock."""
    loose = loose_bytes(cfg)
    floor = int(git(cfg, "config", "--local", "--get", LOOSE_FLOOR_KEY, check=False).stdout.strip() or 0)
    if loose < floor:
        # Something else packed or pruned since; measure from the lower point
        git(cfg, "config", "--local", LOOSE_FLOOR_KEY, str(loose))
        return
    if loose - floor < LOOSE_PACK_BYTES:
        return
    started = time.monotonic()
    git(cfg, "gc", "--quiet")
    left = loose_bytes(cfg)
    git(cfg, "config", "--local", LOOSE_FLOOR_KEY, str(left))
    step("Packed", f"{(loose - left) // (1024 * 1024)} MB of loose objects in {time.monotonic() - started:.0f}s")


def sync(cfg, state, worker, **export_args):
    device = state.require_device()
    require_repo(cfg)
    configure_repo(cfg)
    publish(cfg, state, worker, device, export_args)
    maintain(cfg)


def publish(cfg, state, worker, device, export_args):
    notes_committed = commit_notes(cfg, device)
    pull(cfg)
    import_all(cfg, state, worker)
    result = export(cfg, state, worker, **export_args)

    rel = (DEVICES_DIR / device["id"]).as_posix()
    git(cfg, "add", "--", rel)
    try:
        run_gitleaks(cfg.repo / rel, cfg.state_dir, scan=lambda: staged_findings(cfg, rel))
    except BaseException:
        # Leave nothing staged: an aborted run must not be committed unscanned by the next one
        git(cfg, "reset", "--quiet", "--", rel, check=False)
        raise
    committed = bool(git(cfg, "status", "--porcelain", "--", rel).stdout.strip())
    if committed:
        rows = sum(result["published"].values())
        tombstones = f", {result['tombstones']} tombstones" if result["tombstones"] else ""
        git(cfg, "commit", "--quiet", "--no-verify", "-m", f"cm-sync: {device['name']} +{rows} rows{tombstones}", "--", rel)
    if not has_upstream(cfg):
        step("Published", "committed locally (no upstream branch to push to)" if committed or notes_committed else paint("nothing new", "dim"))
        return
    if not int(git(cfg, "rev-list", "--count", "@{upstream}..HEAD").stdout.strip() or 0):
        step("Published", paint("nothing new", "dim"))
        return
    if git(cfg, "push", "--quiet", check=False).returncode != 0:
        pull(cfg)
        git(cfg, "push", "--quiet")
    step("Published", "pushed")


# ------------------------------------------------------------------ setup / status / hooks


def ask(question, default=False, assume_yes=False):
    if assume_yes:
        return True
    return ask_tty(question, default)


def ask_tty(question, default=False):
    """Prompt only on an interactive terminal; otherwise answer no."""
    if not sys.stdin.isatty():
        return False
    suffix = " [Y/n] " if default else " [y/N] "
    answer = input(question + suffix).strip().lower()
    return default if not answer else answer in ("y", "yes")


def setup(cfg, state, worker, assume_yes=False):
    ok, problems = "✅", 0

    def report(passed, label, fix=None, level="❌"):
        nonlocal problems
        print(f"{ok if passed else level} {label}")
        if not passed:
            problems += level == "❌"
            if fix:
                print(f"   → {fix}")

    pythons = ("py", "python") if WINDOWS else ("python3",)
    report(any(shutil.which(p) for p in pythons), f"{' or '.join(pythons)} on PATH (runs cm-sync)", "install Python 3.9+")
    for tool, why in (("git", "syncs the memory repo"), ("gitleaks", f"sync scans before publishing; {NO_GITLEAKS_ENV}=1 skips it"),
                      ("bun", "claude-mem's worker needs it"), ("node", "claude-mem's hooks need it")):
        report(bool(shutil.which(tool)), f"{tool} on PATH ({why})", f"install {tool}")

    claude_settings = read_json(Path.home() / ".claude" / "settings.json", {})
    enabled = (claude_settings.get("enabledPlugins") or {}).get("claude-mem@thedotmack") is True
    report(enabled, "claude-mem plugin enabled in ~/.claude/settings.json", "run `npx claude-mem install`")

    health = worker.health()
    report(bool(health), f"claude-mem worker running at {cfg.worker_url}" + (f" (v{health.get('version')})" if health else ""),
           "start a Claude Code session; the plugin's SessionStart hook starts the worker")

    is_repo = git(cfg, "rev-parse", "--is-inside-work-tree", check=False).returncode == 0 if cfg.repo.exists() else False
    remote = None if cfg.remote == DEFAULT_REMOTE else cfg.remote
    if not is_repo and not cfg.repo.exists():
        if sys.stdin.isatty() and not assume_yes:
            hint = f" [{remote}]" if remote else " (blank to skip)"
            remote = input(f"Git URL of your memory repo to clone into {cfg.repo}{hint}: ").strip() or remote
        if remote:
            subprocess.run(["git", "clone", remote, str(cfg.repo)], check=False)
            is_repo = git(cfg, "rev-parse", "--is-inside-work-tree", check=False).returncode == 0
    clone_fix = (f"git clone {remote} {cfg.repo}" if remote
                 else "rerun `cm-sync setup` and enter your memory repo URL, or set CM_SYNC_REMOTE")
    report(is_repo, f"memory repo at {cfg.repo}", clone_fix)

    auto_memory = claude_settings.get("autoMemoryDirectory")
    expected = tilde(cfg.repo)
    matches = bool(auto_memory) and Path(auto_memory).expanduser() == cfg.repo
    actual = "not set" if not auto_memory else f"is {auto_memory}"
    report(matches, f"Claude Code autoMemoryDirectory is {expected}" if matches
           else f"Claude Code autoMemoryDirectory {actual}, expected {expected}",
           f'set "autoMemoryDirectory": "{expected}" in ~/.claude/settings.json', level="⚠️")

    if not cfg.redaction_enabled and cfg.settings_path.exists() and ask(
            "Turn on claude-mem secret redaction (CLAUDE_MEM_REDACT_ENABLED) and restart the worker?", default=True, assume_yes=assume_yes):
        settings = read_json(cfg.settings_path, None)
        if settings is not None:
            settings["CLAUDE_MEM_REDACT_ENABLED"] = "true"
            write_text_atomic(cfg.settings_path, json.dumps(settings, indent=2, ensure_ascii=False) + "\n", mode=0o600)
            cfg.settings = settings
            if health:
                worker.restart()
                print("   restarted the worker")
    report(cfg.redaction_enabled, "claude-mem secret redaction on", "rerun `cm-sync setup` and accept, or export with --allow-unredacted")

    if health and not rules_loaded(cfg) and ask(
            f"Load My Rules ({tilde(cfg.rules_path)}) in {tilde(cfg.claude_md)}?", default=True, assume_yes=assume_yes):
        if worker.load_rules() is None:
            print("   the worker needs claude-mem 15.1+")
    report(rules_loaded(cfg), f"My Rules loaded in {tilde(cfg.claude_md)}",
           "rerun `cm-sync setup` and accept (needs claude-mem 15.1+)", level="⚠️")

    cloud = worker.sync_status() if health else None
    report(not (cloud or {}).get("configured"), "cmem.ai cloud sync not configured (don't combine it with cm-sync)",
           "disconnect cloud sync, or don't use cm-sync on this machine", level="⚠️")

    legacy = cfg.repo / LEGACY_EXPORT_DIR
    report(not legacy.exists(), "no legacy Markdown export in the memory repo", f"delete {legacy} once you no longer need it", level="⚠️")
    roots = cfg.setting("CLAUDE_MEM_MEMORY_WATCH_ROOTS") or ""
    report((cfg.repo / "claude-mem").as_posix() not in roots.replace("\\", "/").replace("~", Path.home().as_posix()),
           "CLAUDE_MEM_MEMORY_WATCH_ROOTS doesn't watch the claude-mem export", "remove those roots from ~/.claude-mem/settings.json", level="⚠️")

    if not state.device:
        default_name = socket.gethostname().split(".")[0]
        name = default_name
        if sys.stdin.isatty() and not assume_yes:
            name = input(f"Name for this device [{default_name}]: ").strip() or default_name
        state.create_device(name)
    report(True, f"device {state.device['name']} ({state.device['id']})")

    print("\nReady: run `cm-sync sync`" if problems == 0 else f"\n{problems} problem(s) to fix first")
    return problems


def status(cfg, state, worker):
    def row(label, value):
        print(f"  {label + ':':<12}{value}")

    health = worker.health()
    print(paint("claude-mem", "bold"))
    if health:
        row("Worker", paint("●", "green") + f" v{health.get('version')} at {cfg.worker_url}")
    else:
        row("Worker", paint("● not running", "red") + f" at {cfg.worker_url}")
    row("Database", tilde(cfg.db_path))
    row("Redaction", paint("on", "green") if cfg.redaction_enabled else paint("OFF", "red", "bold"))
    cloud = worker.sync_status() if health else None
    row("Cloud sync", "configured" if (cloud or {}).get("configured") else paint("not configured", "dim"))
    if cfg.db_path.exists():
        local = read_local(cfg.db_path)
        row("Local", counted(*((len(local[k]), k) for k in KINDS)))
        rules = rule_counts(cfg.db_path)
        if rules is not None:
            loaded = "" if rules_loaded(cfg) else "  " + paint("not loaded in Claude Code", "yellow")
            row("Rules", f"{paint(rules[0], 'bold')} active ({rules[1]} total) → {tilde(cfg.rules_path)}{loaded}")
        wv_dir = cfg.work_view_dir
        if wv_dir and wv_dir.is_dir():
            story_file = wv_dir / "story.json"
            pending_rules = 0
            if story_file.is_file():
                resolved = resolved_rule_ids(cfg.db_path)
                story_data = read_json(story_file, {})
                prefs = story_data.get("preferences") or []
                pending_rules = sum(1 for p in prefs if pref_rule_id(p.get("preference", "")) not in resolved)
            prog_dir = wv_dir / "progress"
            prog_count = len(list(prog_dir.glob("g_*.json"))) if prog_dir.is_dir() else 0
            row("Work-view", f"{paint(pending_rules, 'bold')} pending rule decisions, {paint(prog_count, 'bold')} progress groups")

    device = state.device
    print()
    if device:
        print(paint(f"This device: {device['name']}", "bold") + " " + paint(device["id"][:8] + "…", "dim"))
    else:
        print(paint("This device: ", "bold") + paint("none, run `cm-sync setup`", "yellow"))
    row("State", counted((len(state.exported), "published"), (len(state.imported), "imported"),
                         (len(state.tombstoned), "tombstones applied")))
    in_git = cfg.devices_root.is_dir() and git(cfg, "rev-parse", "--is-inside-work-tree", check=False).returncode == 0
    if in_git:
        added, dropped, problems = organize_notes(cfg, write=False)
        pending = len(changed_notes(cfg))
        row("Notes", counted((pending, "uncommitted"), (len(added) + len(dropped), "index fixes pending"), (len(problems), "problems")))
        for problem in problems:
            print("  " + " " * 12 + paint(problem, "yellow"))
    if device and in_git:
        last = git(cfg, "log", "-1", "--format=%h %cr", "--", str(DEVICES_DIR / device["id"]), check=False).stdout.strip()
        sha, _, when = last.partition(" ")
        row("Last push", f"{paint(sha, 'yellow')} {when}" if last else paint("never", "dim"))
    problem = last_run_problem(cfg)
    row("Last run", paint(problem, "red") if problem else paint("ok", "green"))
    error = (read_json(cfg.state_dir / LAST_RUN_FILE, {}) or {}).get("error") or ""
    for line in error.splitlines()[1:12]:
        info(" " * 14 + line)

    print()
    print(paint("Repo: ", "bold") + tilde(cfg.repo))
    if cfg.devices_root.is_dir():
        devices = []
        for d in sorted(p for p in cfg.devices_root.iterdir() if p.is_dir()):
            manifest = read_json(d / "manifest.json", {})
            mine = " (this device)" if device and d.name == device["id"] else ""
            devices.append((manifest.get("device_name", d.name), mine, f"v{manifest.get('claude_mem_version') or '?'}", manifest, d))
        name_width = max((len(name + mine) for name, mine, *_ in devices), default=0)
        version_width = max((len(version) for _, _, version, *_ in devices), default=0)
        for name, mine, version, manifest, d in devices:
            counts = manifest.get("counts", {})
            tomb = len(read_segments(d / "tombstones.jsonl"))
            print("  " + paint(name, "green" if mine else "bold") + paint(mine, "dim")
                  + " " * (name_width - len(name + mine) + 2)
                  + paint(f"{version:<{version_width}}", "dim") + "  "
                  + counted(*((counts.get(k, 0), k) for k in KINDS), (tomb, "tombstones")))
        if not devices:
            print("  " + paint("no devices yet", "dim"))
    if (cfg.repo / LEGACY_EXPORT_DIR).exists():
        warn(f"⚠️  legacy Markdown export still in {tilde(cfg.repo / LEGACY_EXPORT_DIR)}")


def hooks():
    path = Path(__file__).resolve()
    if WINDOWS:
        # Claude Code runs hooks through Git Bash on Windows, which has no python3: name this interpreter, quoted
        script = f'"{Path(sys.executable).as_posix()}" -I "{path.as_posix()}"'
    else:
        script = f"python3 -I {tilde(path)}"
    snippet = {
        "hooks": {
            "SessionStart": [{"hooks": [{"type": "command", "command": f"{script} import --quiet || true", "timeout": 60}]}],
            "SessionEnd": [{"hooks": [{"type": "command", "command": f"{script} sync --quiet || true", "timeout": 120}]}],
        }
    }
    print("Add to ~/.claude/settings.json (or ask Claude: /update-config):\n")
    print(json.dumps(snippet, indent=2))


# ------------------------------------------------------------------ cli

GLOBAL_OPTIONS_WITH_VALUE = ("--repo", "--state-dir")


def with_default_command(argv, commands, default="sync"):
    """Insert `default` after the global options when no command is given: `cm-sync` means `cm-sync sync`."""
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in commands or arg in ("-h", "--help"):
            return argv
        if arg in GLOBAL_OPTIONS_WITH_VALUE:
            i += 2
        elif arg.split("=", 1)[0] in GLOBAL_OPTIONS_WITH_VALUE:
            i += 1
        else:
            break
    return argv[:i] + [default] + argv[i:]


def main(argv=None):
    global QUIET
    if WINDOWS:
        # Piped output (hooks) would otherwise use the ANSI code page and fail on ✅ and non-ASCII titles
        for stream in (sys.stdout, sys.stderr):
            stream.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(prog="cm-sync", description="Sync claude-mem memory between devices through a git repo.")
    parser.add_argument("--repo", help="memory repo (default: $CM_SYNC_REPO or ~/.claude-memory)")
    parser.add_argument("--state-dir", help="local state (default: $CM_SYNC_STATE_DIR or ~/.local/state/cm-sync)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_setup = sub.add_parser("setup", help="check and fix this machine's setup")
    p_setup.add_argument("-y", "--yes", action="store_true", help="accept every fix without asking")

    export_flags = argparse.ArgumentParser(add_help=False)
    export_flags.add_argument("--with-prompts", action="store_true", help="also publish your raw prompts")
    export_flags.add_argument("--allow-unredacted", action="store_true", help="export even though claude-mem redaction is off")
    export_flags.add_argument("--exclude-flagged", action="store_true", help="keep rows that look like secrets local instead of aborting")
    quiet_flag = argparse.ArgumentParser(add_help=False)
    quiet_flag.add_argument("-q", "--quiet", action="store_true", help="print only warnings and errors")

    sub.add_parser("export", parents=[export_flags, quiet_flag], help="publish this device's rows to the repo")
    p_import = sub.add_parser("import", parents=[quiet_flag], help="import other devices' rows")
    p_import.add_argument("--full", action="store_true", help="re-send rows already imported (after a database reset)")
    p_import.add_argument("--no-pull", action="store_true", help="import what is checked out without pulling the repo first")
    sub.add_parser("sync", parents=[export_flags, quiet_flag], help="pull, import, export, commit and push")
    sub.add_parser("status", help="show sync state")
    sub.add_parser("hooks", help="print the Claude Code hooks for automatic sync")
    sub.add_parser("url", help="print the claude-mem worker URL")
    p_refile = sub.add_parser("refile", parents=[quiet_flag], help="move a session's observations and summaries to another project")
    p_refile.add_argument("session", help="Claude Code session id (the transcript file name)")
    p_refile.add_argument("project", help="target claude-mem project, e.g. my-project")

    args = parser.parse_args(with_default_command(sys.argv[1:] if argv is None else list(argv), set(sub.choices)))
    QUIET = getattr(args, "quiet", False)
    cfg = Config(args.repo, args.state_dir)
    worker = Worker(cfg.worker_url)
    export_args = {k: getattr(args, k, False) for k in ("with_prompts", "allow_unredacted", "exclude_flagged")}

    locked = args.command in LOCKED_COMMANDS
    try:
        with single_instance(cfg) if locked else contextlib.nullcontext():
            if locked:
                report_last_run(cfg)
                record_run(cfg, {"command": args.command, "started": now_iso()})
            # Read under the lock: a run that waited must see the keys the earlier run saved
            state = State(cfg)
            if args.command == "setup":
                return 1 if setup(cfg, state, worker, args.yes) else 0
            if args.command == "export":
                export(cfg, state, worker, **export_args)
            elif args.command == "import":
                if not args.no_pull:
                    pull(cfg)
                import_all(cfg, state, worker, full=args.full)
            elif args.command == "sync":
                sync(cfg, state, worker, **export_args)
            elif args.command == "status":
                status(cfg, state, worker)
            elif args.command == "hooks":
                hooks()
            elif args.command == "url":
                print(cfg.worker_url)
            elif args.command == "refile":
                refile(cfg, worker, args.session, args.project)
            if locked:
                record_run(cfg, None)
    except CmSyncError as e:
        warn(f"cm-sync: {e}", "red")
        if locked and "another cm-sync is still running" not in str(e):
            finish_run(cfg, args.command, str(e))
        return 2
    except Exception as e:
        if locked:
            finish_run(cfg, args.command, f"{type(e).__name__}: {e}")
        raise
    return 0


def now_iso():
    return time.strftime("%Y-%m-%d %H:%M:%S")


def record_run(cfg, run):
    """Write the in-flight or failed run to the state dir; None clears it after a run that finished cleanly."""
    path = cfg.state_dir / LAST_RUN_FILE
    if run is None:
        with contextlib.suppress(FileNotFoundError):
            path.unlink()
        return
    write_text_atomic(path, json.dumps(run, indent=2) + "\n")


def finish_run(cfg, command, error):
    started = read_json(cfg.state_dir / LAST_RUN_FILE, {}).get("started") or now_iso()
    record_run(cfg, {"command": command, "started": started, "finished": now_iso(), "error": error[:2000]})


def last_run_problem(cfg):
    """One line about the previous run when it failed or was cut off, else None."""
    run = read_json(cfg.state_dir / LAST_RUN_FILE, None)
    if not run:
        return None
    if run.get("error"):
        return f"the {run.get('command')} run at {run.get('started')} failed: {run['error'].splitlines()[0]}"
    return f"the {run.get('command')} run at {run.get('started')} was cut off before it finished (a hook timeout?)"


def report_last_run(cfg):
    problem = last_run_problem(cfg)
    if problem:
        # stdout, even with --quiet: a SessionStart hook's stdout reaches the session, its stderr does not
        print(f"⚠ cm-sync: {problem}. Details: `cm-sync status`.")


if __name__ == "__main__":
    sys.exit(main())
