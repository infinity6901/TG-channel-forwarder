#!/usr/bin/env python3
"""
channel_forwarder.py — Lightweight Telethon Channel -> Bot Auto-Forwarder
=========================================================================

Listens to one or more Telegram channels your account is subscribed to and
automatically forwards new (and optionally past) posts—preserving multi-image
albums and filtering out ads/promos—to a target bot or chat.

Setup
-----
1. Install Telethon:
     pip install telethon

2. Get API_ID and API_HASH from https://my.telegram.org/apps

3. Create a `.env` file next to this script:
     TG_API_ID=12345678
     TG_API_HASH=0123456789abcdef0123456789abcdef
     SOURCE_CHANNELS=@channel1, -1001234567890
     TARGET_BOT=@YourBotUsername

   Optional — Forwarding & Backfill:
     TG_SESSION=forwarder_session    # session file name (or paste a Telethon StringSession)
     MEDIA_ONLY=1                    # 1 = only forward photos/videos/files; 0 = include text posts
     PHOTOS_ONLY=0                   # 1 = only forward photos (and image documents)
     DROP_AUTHOR=0                   # 1 = forward without "Forwarded from" header (clean copy)
     FORWARD_DELAY=2.0               # seconds between live forwards
     BACKFILL_DELAY=3.5              # seconds between backfill forwards (safer for bulk history)
     STATE_FILE=forwarder_state.json # checkpoint file so --backfill resumes cleanly

   Optional — Ad & Promo Filtering:
     SKIP_FORWARDS=1                 # 1 = skip cross-promo posts forwarded from other channels
     SKIP_LINKS=1                    # 1 = skip external URLs, hidden text links, and other @mentions
     SKIP_BUTTONS=1                  # 1 = skip posts with external inline URL buttons
     MAX_CAPTION_LEN=140             # 0 = off; skip posts with long promo copy (> N chars)
     ALLOW_LINKS=                    # comma list of allowed domains/@handles (e.g. pixiv.net,x.com)
                                     # (links to the source channel itself & its boost link are auto-allowed)
     SKIP_WORDS=sponsor,promo,vip,stars,реклама,купить

Run
---
  python channel_forwarder.py --list-chats                         # list joined channels & IDs
  python channel_forwarder.py --backfill 30 --backfill-only --dry-run  # preview ad filter on last 30 posts
  python channel_forwarder.py                                      # listen & forward new posts
  python channel_forwarder.py --backfill 50                        # backfill last 50, then listen live
  python channel_forwarder.py --backfill all --backfill-only       # backfill full history, then exit
  python channel_forwarder.py --from-date 2026-11-01 --to-date 2026-12-01 --backfill-only
"""

from __future__ import annotations

import argparse
import asyncio
import html
import json
import logging
import os
import re
import sys
import time
from dataclasses import dataclass, field
import urllib.parse
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

from telethon import TelegramClient, events
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession
from telethon.utils import resolve_id

try:  # older Telethon releases do not define this error class
    from telethon.errors import ChatForwardsRestrictedError
except ImportError:  # pragma: no cover
    class ChatForwardsRestrictedError(Exception):  # type: ignore[no-redef]
        pass

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("channel_forwarder")

_URL_RE = re.compile(r"(?:https?://|t\.me/|telegram\.me/)[^\s<>\"']+", re.I)
_MENTION_RE = re.compile(r"(?<![\w.])@([a-zA-Z0-9_]{4,})")


def load_env_file(path: Path) -> None:
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key, val = key.strip(), val.strip()
        if val[:1] in ("'", '"') and val.find(val[0], 1) > 0:
            val = val[1 : val.find(val[0], 1)]
        else:
            val = re.split(r"(?:^|\s)#", val, maxsplit=1)[0].strip()
        if key and key not in os.environ:
            os.environ[key] = val


def env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name, "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


def env_int(name: str, default: int, lo: int = 0) -> int:
    try:
        return max(lo, int(os.environ.get(name, "").strip() or default))
    except ValueError:
        return default


def env_float(name: str, default: float, lo: float = 0.0) -> float:
    try:
        return max(lo, float(os.environ.get(name, "").strip() or default))
    except ValueError:
        return default


def parse_chat_ref(raw: str) -> Union[int, str]:
    s = raw.strip()
    if re.fullmatch(r"-?\d+", s):
        return int(s)
    return s


def parse_list(raw: str) -> List[str]:
    return [x.strip() for x in re.split(r"[,;\n]+", raw or "") if x.strip()]


def parse_date_bound(raw: str, end_of_day: bool = False) -> Optional[datetime]:
    """Parse YYYY-MM-DD or YYYY-MM-DD[T ]HH:MM in local timezone -> aware UTC datetime."""
    s = (raw or "").strip()
    if not s:
        return None
    local_tz = datetime.now().astimezone().tzinfo or timezone.utc
    for fmt, has_time in (("%Y-%m-%d %H:%M", True), ("%Y-%m-%dT%H:%M", True), ("%Y-%m-%d", False)):
        try:
            dt = datetime.strptime(s, fmt).replace(tzinfo=local_tz)
            if not has_time and end_of_day:
                dt = dt + timedelta(days=1) - timedelta(seconds=1)
            return dt.astimezone(timezone.utc)
        except ValueError:
            continue
    raise ValueError(f"Invalid date '{raw}'. Use YYYY-MM-DD or YYYY-MM-DD HH:MM.")


@dataclass
class FilterConfig:
    media_only: bool = True
    photos_only: bool = False
    skip_forwards: bool = True
    skip_links: bool = True
    skip_buttons: bool = True
    max_caption_len: int = 140
    skip_words: List[str] = field(default_factory=list)
    allow_links: List[str] = field(default_factory=list)


def is_photo_message(msg: Any) -> bool:
    if getattr(msg, "photo", None):
        return True
    doc = getattr(msg, "document", None)
    if doc and str(getattr(doc, "mime_type", "") or "").startswith("image/"):
        return True
    return False


def _bare_channel_id(chat_id: int) -> int:
    """-1001234567890 (event/dialog id) and 1234567890 (entity id) both become 1234567890."""
    try:
        return int(resolve_id(int(chat_id))[0])
    except Exception:
        return abs(int(chat_id))


def _host_of(url_or_host: str) -> str:
    raw = (url_or_host or "").strip().lower()
    try:
        return (urllib.parse.urlsplit(raw if "://" in raw else "//" + raw).hostname or "").strip(".")
    except ValueError:
        return ""


def _is_allowed_link(url_or_handle: str, self_username: str, self_id: int, allow_links: List[str]) -> bool:
    low = (url_or_handle or "").strip().lower()
    if not low:
        return True
    bare_id = str(_bare_channel_id(self_id)) if self_id else ""
    if self_username:
        u = self_username.lower().lstrip("@")
        if low in (f"@{u}", u):
            return True
        if f"t.me/{u}" in low or f"t.me/boost/{u}" in low or f"t.me/{u}?boost" in low:
            return True
    if bare_id and (f"t.me/c/{bare_id}" in low or f"t.me/boost?c={bare_id}" in low):
        return True
    host = _host_of(low) if not low.startswith("@") else ""
    for pat in allow_links:
        p = pat.strip().lower()
        if not p:
            continue
        if p.startswith("@"):
            if low == p:                                   # an allowed @handle
                return True
        elif "/" in p:
            if p in low:                                   # an allowed path like t.me/mychannel
                return True
        elif host and (host == p or host.endswith("." + p)):
            return True                                    # allowed domain: pixiv.net also allows www.pixiv.net, not evilpixiv.net
        elif low == f"@{p}":
            return True                                    # bare handle in the allow list
    return False


def _extract_links_and_buttons(messages: List[Any]) -> Tuple[List[str], List[str], List[str]]:
    """Return (text_or_entity_links, button_urls, button_labels) across all messages in a batch."""
    links: List[str] = []
    btn_urls: List[str] = []
    btn_labels: List[str] = []
    for m in messages:
        txt = getattr(m, "raw_text", None) or ""
        links.extend(_URL_RE.findall(txt))
        links.extend(f"@{h}" for h in _MENTION_RE.findall(txt))
        for ent in getattr(m, "entities", None) or []:
            ent_url = getattr(ent, "url", None)
            if ent_url:
                links.append(str(ent_url))
        rm = getattr(m, "reply_markup", None)
        for row in getattr(rm, "rows", None) or []:
            for btn in getattr(row, "buttons", None) or []:
                b_txt = getattr(btn, "text", None)
                if b_txt:
                    btn_labels.append(str(b_txt))
                b_url = getattr(btn, "url", None)
                if b_url:
                    btn_urls.append(str(b_url))
    return links, btn_urls, btn_labels


def evaluate_post(
    messages: List[Any],
    fcfg: FilterConfig,
    self_username: str = "",
    self_id: int = 0,
) -> Tuple[bool, str]:
    """Return (keep, reason). Checks media, forwards, links/hidden URLs, buttons, caption length, keywords."""
    if not messages:
        return False, "empty"
    if fcfg.photos_only and not any(is_photo_message(m) for m in messages):
        return False, "not_photo"
    if fcfg.media_only and not any(getattr(m, "media", None) is not None for m in messages):
        return False, "no_media"
    if fcfg.skip_forwards and any(getattr(m, "fwd_from", None) is not None for m in messages):
        return False, "forwarded_promo"

    caption = " ".join((getattr(m, "raw_text", None) or "").strip() for m in messages).strip()
    if fcfg.max_caption_len > 0 and len(caption) > fcfg.max_caption_len:
        return False, f"caption_too_long({len(caption)}>{fcfg.max_caption_len})"

    links, btn_urls, btn_labels = _extract_links_and_buttons(messages)

    if fcfg.skip_words:
        haystack = (caption + " " + " ".join(btn_labels)).lower()
        for w in fcfg.skip_words:
            if w and w in haystack:
                return False, f"skip_word({w})"

    if fcfg.skip_buttons and btn_urls:
        bad_btns = [u for u in btn_urls if not _is_allowed_link(u, self_username, self_id, fcfg.allow_links)]
        if bad_btns:
            return False, f"inline_button_link({bad_btns[0][:40]})"

    if fcfg.skip_links and links:
        bad_links = [u for u in links if not _is_allowed_link(u, self_username, self_id, fcfg.allow_links)]
        if bad_links:
            return False, f"external_link({bad_links[0][:40]})"

    return True, "ok"


def group_messages_chronologically(messages: List[Any]) -> List[List[Any]]:
    """Group consecutive messages sharing a grouped_id into album batches (expects oldest->newest)."""
    batches: List[List[Any]] = []
    cur_gid: Optional[int] = None
    cur_buf: List[Any] = []
    for msg in messages:
        gid = getattr(msg, "grouped_id", None)
        if gid is not None:
            if cur_gid == gid:
                cur_buf.append(msg)
            else:
                if cur_buf:
                    batches.append(cur_buf)
                cur_gid = gid
                cur_buf = [msg]
        else:
            if cur_buf:
                batches.append(cur_buf)
                cur_gid = None
                cur_buf = []
            batches.append([msg])
    if cur_buf:
        batches.append(cur_buf)
    return batches


class ProgressStore:
    """Per source channel: a resume checkpoint (highest message id of a full, in-order run) and the id ranges
    already processed by any backfill or live forward, so a later run never repeats finished work.

    State file: {"<source id>": <checkpoint>, ..., "ranges": {"<source id>": [[lo, hi], ...]}}.
    A file from an older version has no "ranges"; each checkpoint then counts as one done range 1..checkpoint."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.last_ids: Dict[str, int] = {}
        self.ranges: Dict[str, List[List[int]]] = {}
        self._dirty = 0
        if path.is_file():
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    self.last_ids = {str(k): int(v) for k, v in data.items() if k != "ranges"}
                    raw = data.get("ranges")
                    if isinstance(raw, dict):
                        for k, rs in raw.items():
                            good = [[int(r[0]), int(r[1])] for r in rs if len(r) == 2 and int(r[0]) <= int(r[1])]
                            if good:
                                self.ranges[str(k)] = self._merge(good)
                    else:
                        self.ranges = {k: [[1, v]] for k, v in self.last_ids.items() if v > 0}
            except Exception as exc:
                log.warning("Could not read state file %s (%s); starting fresh.", path.name, exc)

    @staticmethod
    def _merge(rs: List[List[int]]) -> List[List[int]]:
        out: List[List[int]] = []
        for lo, hi in sorted(rs):
            if out and lo <= out[-1][1] + 1:
                out[-1][1] = max(out[-1][1], hi)
            else:
                out.append([lo, hi])
        return out

    def _save(self) -> None:
        data: Dict[str, Any] = dict(self.last_ids)
        data["ranges"] = self.ranges
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, self.path)
        self._dirty = 0

    def get(self, source_id: int) -> int:
        return self.last_ids.get(str(source_id), 0)

    def advance(self, source_id: int, msg_id: int) -> None:
        key = str(source_id)
        if msg_id <= self.last_ids.get(key, 0):
            return
        self.last_ids[key] = msg_id
        self._save()

    def cover(self, source_id: int, lo: int, hi: int, save: bool = True) -> None:
        """Mark message ids lo..hi of a source as processed."""
        if hi < lo or hi <= 0:
            return
        key = str(source_id)
        self.ranges[key] = self._merge(self.ranges.get(key, []) + [[max(1, lo), hi]])
        self._dirty += 1
        if save:
            self._save()

    def covered(self, source_id: int, msg_id: int) -> bool:
        for lo, hi in self.ranges.get(str(source_id), ()):
            if lo <= msg_id <= hi:
                return True
            if lo > msg_id:
                break
        return False

    def flush(self) -> None:
        if self._dirty:
            self._save()

    def reset(self, source_ids: Optional[List[int]] = None) -> int:
        """Forget the checkpoint and done ranges of the given sources (all when None). Returns how many sources were cleared."""
        keys = [str(i) for i in source_ids] if source_ids is not None else sorted(set(self.last_ids) | set(self.ranges))
        n = 0
        for k in keys:
            a = self.last_ids.pop(k, None)
            b = self.ranges.pop(k, None)
            if a is not None or b is not None:
                n += 1
        self._save()
        return n


def build_client(api_id: int, api_hash: str, session_val: str) -> TelegramClient:
    if len(session_val) > 100 and " " not in session_val and not Path(session_val).exists():
        return TelegramClient(StringSession(session_val), api_id, api_hash)
    return TelegramClient(session_val, api_id, api_hash)


async def list_channels(client: TelegramClient) -> None:
    print("\nJoined Channels & Groups:")
    print("-" * 60)
    async for dialog in client.iter_dialogs():
        if dialog.is_channel:
            uname = getattr(dialog.entity, "username", None)
            u_txt = f" (@{uname})" if uname else ""
            print(f"  {dialog.id:<16} | {dialog.name}{u_txt}")
    print("-" * 60)


def _is_forward_restricted(exc: Exception) -> bool:
    return isinstance(exc, ChatForwardsRestrictedError) or "FORWARDS_RESTRICTED" in str(exc).upper()


# ---------------------------------------------------------------------------
# Runtime settings and the control channel (driven from the queue poster's admin DM)
# ---------------------------------------------------------------------------
# The queue poster (queue_poster_bot.py, same folder) drops small JSON files into CONTROL_DIR:
#   cmd-*.json   commands for this program   {"cmd": ..., "args": {...}, "chat_id": <admin chat>}
# and this program writes back:
#   out-*.json   messages for the admin      {"chat_id": ..., "text": "<html>"}
#   status.json  a status snapshot, refreshed every few seconds

RESTART_EXIT_CODE = 76                                      # run_both.py restarts only the forwarder on this code
RESTART_REQUESTED = False
CONTROL_POLL = 2.0
STOP_STATES = ("restricted", "cancelled")

BOOL_KEYS = ("media_only", "photos_only", "skip_forwards", "skip_links", "skip_buttons", "drop_author", "dry_run")
INT_KEYS = {"max_caption_len": 0}
FLOAT_KEYS = {"forward_delay": 0.5, "backfill_delay": 1.0, "joins_delay": 0.5}
LIST_KEYS = ("skip_words", "allow_links", "sources")
STR_KEYS = ("target", "joins_channel")
RESTART_KEYS = ("sources", "target")                         # these only take effect after a restart
SETTING_KEYS = BOOL_KEYS + tuple(INT_KEYS) + tuple(FLOAT_KEYS) + LIST_KEYS + STR_KEYS
_FILTER_KEYS = ("media_only", "photos_only", "skip_forwards", "skip_links", "skip_buttons",
                "max_caption_len", "skip_words", "allow_links")


def control_dir(base_dir: Path) -> Path:
    return Path(os.environ.get("CONTROL_DIR", "").strip() or (base_dir / "control"))


def _write_json_atomic(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def post_reply(cdir: Path, chat_id: int, text: str) -> None:
    if chat_id:
        _write_json_atomic(cdir / f"out-{time.time_ns()}.json", {"chat_id": int(chat_id), "text": text})


def read_commands(cdir: Path) -> List[Tuple[Path, Optional[dict]]]:
    out: List[Tuple[Path, Optional[dict]]] = []
    for p in sorted(cdir.glob("cmd-*.json")):
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            data = None
        out.append((p, data if isinstance(data, dict) else None))
    return out


def env_defaults() -> Dict[str, Any]:
    """Every runtime-changeable setting, as configured in the environment."""
    delay = env_float("FORWARD_DELAY", 2.0, lo=0.5)
    return {
        "media_only": env_bool("MEDIA_ONLY", True),
        "photos_only": env_bool("PHOTOS_ONLY", False),
        "skip_forwards": env_bool("SKIP_FORWARDS", True),
        "skip_links": env_bool("SKIP_LINKS", True),
        "skip_buttons": env_bool("SKIP_BUTTONS", True),
        "drop_author": env_bool("DROP_AUTHOR", False),
        "dry_run": False,
        "max_caption_len": env_int("MAX_CAPTION_LEN", 140, lo=0),
        "forward_delay": delay,
        "backfill_delay": env_float("BACKFILL_DELAY", max(delay, 3.5), lo=1.0),
        "skip_words": [w.lower() for w in parse_list(os.environ.get("SKIP_WORDS", ""))],
        "allow_links": [a.lower() for a in parse_list(os.environ.get("ALLOW_LINKS", ""))],
        "sources": parse_list(os.environ.get("SOURCE_CHANNELS", "")),
        "target": os.environ.get("TARGET_BOT", "").strip(),
        "joins_channel": os.environ.get("JOINS_CHANNEL", "").strip(),
        "joins_delay": env_float("JOINS_DELAY", 1.5, lo=0.5),
    }


def _is_list_op(tok: str) -> bool:
    """+x adds, -x removes. A bare negative number (a channel id like -1001234) is a value, not a removal."""
    return len(tok) > 1 and (tok[0] == "+" or (tok[0] == "-" and not re.fullmatch(r"-\d+", tok)))


def parse_setting(key: str, raw: str, current: Any = None) -> Any:
    """Turn the text an admin typed into the setting's value. Raises ValueError with a readable reason."""
    raw = (raw or "").strip()
    if key in BOOL_KEYS:
        low = raw.lower()
        if low in ("1", "true", "yes", "on", "y"):
            return True
        if low in ("0", "false", "no", "off", "n"):
            return False
        raise ValueError("use on or off")
    if key in INT_KEYS:
        try:
            n = int(raw)
        except ValueError:
            raise ValueError("use a whole number") from None
        if n < INT_KEYS[key]:
            raise ValueError(f"must be at least {INT_KEYS[key]}")
        return n
    if key in FLOAT_KEYS:
        try:
            x = float(raw)
        except ValueError:
            raise ValueError("use a number of seconds") from None
        if x < FLOAT_KEYS[key]:
            raise ValueError(f"must be at least {FLOAT_KEYS[key]:g} seconds")
        return x
    if key in STR_KEYS:
        if not raw:
            raise ValueError("give a value")
        return raw
    if key in LIST_KEYS:
        lowercase = key != "sources"
        items = [t for t in re.split(r"[,;\s]+", raw) if t]
        if not items:
            raise ValueError("give a value, or 'none' to clear")
        if len(items) == 1 and items[0].lower() == "none":
            return []
        if all(_is_list_op(t) for t in items):
            cur = list(current or [])
            for t in items:
                v = t[1:].lower() if lowercase else t[1:]
                if t[0] == "+":
                    if v.lower() not in [c.lower() for c in cur]:
                        cur.append(v)
                else:
                    cur = [c for c in cur if c.lower() != v.lower()]
            return cur
        return [t.lower() if lowercase else t for t in items]
    raise ValueError("unknown setting")


def fmt_value(v: Any) -> str:
    if isinstance(v, bool):
        return "on" if v else "off"
    if isinstance(v, list):
        return ", ".join(str(x) for x in v) or "(none)"
    return str(v) if v != "" else "(none)"


def load_overrides(path: Path, defaults: Dict[str, Any]) -> Dict[str, Any]:
    """Saved admin changes, kept only if the key is known and the type matches the default."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    out: Dict[str, Any] = {}
    for k, v in (data.items() if isinstance(data, dict) else []):
        if k in defaults and k != "dry_run" and isinstance(v, type(defaults[k])):
            out[k] = v
        elif k in FLOAT_KEYS and isinstance(v, int) and not isinstance(v, bool):
            out[k] = float(v)
    return out


class Runtime:
    """Settings an admin can change while the forwarder runs, plus live counters for the status view."""

    def __init__(self, fcfg: FilterConfig, defaults: Dict[str, Any], overrides: Dict[str, Any],
                 settings_path: Path, dry_run: bool = False) -> None:
        self.fcfg = fcfg
        self.defaults = defaults
        self.overrides = dict(overrides)
        self.settings_path = settings_path
        self.values: Dict[str, Any] = {**defaults, **self.overrides}
        if dry_run:
            self.values["dry_run"] = True
        self.paused = False
        self.cancel = False
        self.lock = asyncio.Lock()                          # one forward at a time, live or backfill
        self.job: Optional[dict] = None
        self.job_stats: Dict[str, int] = {}
        self.live_forwarded = 0
        self.live_skipped = 0
        self.last_forward = 0.0
        self.problems: List[str] = []                       # why the forwarder is idle / partly configured
        self.ready = False
        self.joins: Dict[str, Any] = {}                      # live state of the join-request approver
        self.joins_stop = False
        self.sync()

    def v(self, key: str) -> Any:
        return self.values[key]

    def sync(self) -> None:
        for k in _FILTER_KEYS:
            setattr(self.fcfg, k, self.values[k])

    def _save(self) -> None:
        _write_json_atomic(self.settings_path, self.overrides)

    def set(self, key: str, raw: str) -> Any:
        if key not in SETTING_KEYS:
            raise ValueError("unknown setting")
        new = parse_setting(key, raw, self.values.get(key))
        if key == "sources" and not new:
            raise ValueError("at least one source is needed")
        self.values[key] = new
        if key != "dry_run":                                # dry-run lasts until restart, so it is never left on by accident
            self.overrides[key] = new
            self._save()
        self.sync()
        return new

    def clear(self, key: str) -> Any:
        if key not in SETTING_KEYS:
            raise ValueError("unknown setting")
        self.overrides.pop(key, None)
        self.values[key] = self.defaults[key]
        self._save()
        self.sync()
        return self.values[key]

    def status(self, progress: "ProgressStore", source_titles: List[str], queued_jobs: int) -> dict:
        return {
            "ts": time.time(),
            "pid": os.getpid(),
            "paused": self.paused,
            "settings": {k: self.values[k] for k in SETTING_KEYS},
            "overridden": sorted(self.overrides),
            "sources": source_titles,
            "job": self.job,
            "job_stats": self.job_stats,
            "joins": self.joins,
            "ready": self.ready,
            "problems": self.problems,
            "queued_jobs": queued_jobs,
            "live_forwarded": self.live_forwarded,
            "live_skipped": self.live_skipped,
            "last_forward": self.last_forward,
            "checkpoints": dict(progress.last_ids),
        }


JOINS_PAGE = 100


async def joins_count(client: Any, peer: Any) -> int:
    """How many join requests are waiting (needs an account that is an admin with the invite-users right)."""
    from telethon.tl.functions.messages import GetChatInviteImportersRequest
    from telethon.tl.types import InputUserEmpty
    res = await client(GetChatInviteImportersRequest(peer=peer, offset_date=None, offset_user=InputUserEmpty(),
                                                     limit=1, requested=True))
    return int(getattr(res, "count", 0) or 0)


async def run_joins(client: Any, peer: Any, limit: int, delay: float, rt: "Runtime",
                    notify: Any = None, notify_every: int = 100) -> Dict[str, int]:
    """Approve pending join requests one by one (oldest-first as Telegram lists them), up to `limit` (0 = all).

    Requests are approved slowly on purpose: a burst of thousands of joins looks like a bot raid. Honours
    FloodWait, stops on rt.joins_stop, and never retries a user it already failed on."""
    from telethon.tl.functions.messages import GetChatInviteImportersRequest, HideChatJoinRequestRequest
    from telethon.tl.types import InputUserEmpty, InputUser
    total = await joins_count(client, peer)
    want = total if not limit else min(limit, total)
    st = {"approved": 0, "failed": 0, "total": total, "target": want}
    rt.joins = {"running": True, **st}
    failed_ids: set = set()
    stopped = False
    try:
        while st["approved"] < want and not rt.joins_stop:
            res = await client(GetChatInviteImportersRequest(peer=peer, offset_date=None, offset_user=InputUserEmpty(),
                                                             limit=JOINS_PAGE, requested=True))
            users = {u.id: u for u in getattr(res, "users", [])}
            batch = [i for i in res.importers if i.user_id not in failed_ids]
            if not batch:
                break
            for imp in batch:
                if st["approved"] >= want or rt.joins_stop:
                    break
                u = users.get(imp.user_id)
                inp = InputUser(user_id=imp.user_id, access_hash=getattr(u, "access_hash", 0) or 0)
                while True:
                    try:
                        await client(HideChatJoinRequestRequest(peer=peer, user_id=inp, approved=True))
                        st["approved"] += 1
                        break
                    except FloodWaitError as exc:
                        wait_s = int(exc.seconds) + 2
                        log.warning("FloodWait while approving joins: sleeping %ds", wait_s)
                        await asyncio.sleep(wait_s)
                    except Exception as exc:
                        log.warning("Could not approve user %s: %s", imp.user_id, exc)
                        failed_ids.add(imp.user_id)
                        st["failed"] += 1
                        break
                rt.joins = {"running": True, **st}
                if notify and st["approved"] and st["approved"] % notify_every == 0:
                    notify(st["approved"], want)
                await asyncio.sleep(delay)
        stopped = rt.joins_stop
    finally:
        rt.joins = {"running": False, "stopped": stopped, **st}
    st["stopped"] = int(stopped)
    return st


def match_sources(resolved: List[Tuple[Any, int, str, str]], wanted: str) -> List[Tuple[Any, int, str, str]]:
    """All sources when `wanted` is empty, otherwise those matching an @username, id or part of the title."""
    w = (wanted or "").strip().lower()
    if not w:
        return list(resolved)
    out = []
    for item in resolved:
        _ent, sid, title, uname = item
        if w.lstrip("@") == uname.lower() or w in title.lower():
            out.append(item)
        elif re.fullmatch(r"-?\d+", w) and _bare_channel_id(int(w)) == _bare_channel_id(sid):
            out.append(item)
    return out


def describe_job(job: dict) -> str:
    spec = str(job.get("spec") or "")
    bits = ["all history" if spec in ("", "all") else f"last {spec}"]
    if job.get("from") or job.get("to"):
        bits = [f"dates {job.get('from') or '…'} → {job.get('to') or '…'}"]
    if job.get("from_id"):
        bits.append(f"after id {job['from_id']}")
    if job.get("to_id"):
        bits.append(f"before id {job['to_id']}")
    if job.get("source"):
        bits.append(f"source {job['source']}")
    if job.get("reset"):
        bits.append("ignoring checkpoint")
    if job.get("dry_run"):
        bits.append("DRY-RUN")
    return ", ".join(bits)


async def wait_if_paused(rt: "Runtime") -> None:
    while rt.paused and not rt.cancel:
        await asyncio.sleep(1)


async def forward_batch(
    client: TelegramClient,
    target_entity: Any,
    target_name: str,
    from_peer: Any,
    source_id: int,
    msg_ids: List[int],
    drop_author: bool,
    progress: ProgressStore,
    dry_run: bool = False,
    track: bool = True,
) -> str:
    """Forward 1..10 message IDs (single post or album). Returns 'ok', 'restricted', or 'failed'.

    track=False forwards without moving the saved checkpoint (used after an earlier failure so a later success
    cannot make the resume point skip the post that failed).
    """
    if dry_run:
        log.info("[DRY-RUN KEEP] %d message(s) (id %s) from %s -> %s", len(msg_ids), msg_ids[-1], source_id, target_name)
        return "ok"
    for attempt in range(3):
        try:
            await client.forward_messages(
                entity=target_entity,
                messages=msg_ids,
                from_peer=from_peer,
                drop_author=drop_author,
            )
            if track:
                progress.advance(source_id, max(msg_ids))
                progress.cover(source_id, min(msg_ids), max(msg_ids))
            log.info("Forwarded %d message(s) (id %s) from %s -> %s", len(msg_ids), msg_ids[-1], source_id, target_name)
            return "ok"
        except FloodWaitError as exc:
            wait_s = int(exc.seconds) + 2
            log.warning("FloodWait: sleeping %ds before retry...", wait_s)
            await asyncio.sleep(wait_s)
        except Exception as exc:
            if _is_forward_restricted(exc):
                log.warning("Source %s has Content Protection enabled; forwarding is blocked.", source_id)
                return "restricted"
            log.error("Forward failed for id %s (attempt %d): %s", msg_ids[-1], attempt + 1, exc)
            if attempt < 2:
                await asyncio.sleep(3 * (attempt + 1))
    return "failed"


async def run_backfill(
    client: TelegramClient,
    sources: List[Tuple[Any, int, str, str]],
    target_entity: Any,
    target_name: str,
    backfill_spec: str,
    from_id: int,
    to_id: int,
    from_dt: Optional[datetime],
    to_dt: Optional[datetime],
    reset_progress: bool,
    rt: Runtime,
    progress: ProgressStore,
    dry_run: bool = False,
) -> Dict[str, int]:
    """Forward past posts. Returns {'sent', 'skipped', 'failed', 'cancelled'} totals.

    A backfill limited by dates is a one-off window: it never moves the saved checkpoint, so testing a week of
    history cannot make a later full backfill skip older posts.
    """
    is_all = backfill_spec.strip().lower() == "all"
    limit_n = 0 if is_all else max(1, int(backfill_spec))
    dated = from_dt is not None or to_dt is not None
    dry_run = dry_run or bool(rt.v("dry_run"))
    totals = {"sent": 0, "skipped": 0, "failed": 0, "cancelled": 0, "covered": 0}
    rt.job_stats = totals
    advance_checkpoint = is_all and not dated                  # only a full in-order run may move the resume checkpoint

    for ent, src_id, src_title, src_uname in sources:
        if rt.cancel:
            break
        saved_id = 0 if (reset_progress or dry_run or dated) else progress.get(src_id)
        min_id = from_id if from_id > 0 else saved_id
        date_note = ""
        if from_dt or to_dt:
            date_note = f" dates=[{from_dt.strftime('%Y-%m-%d %H:%M UTC') if from_dt else '*'} .. {to_dt.strftime('%Y-%m-%d %H:%M UTC') if to_dt else '*'}]"
        log.info(
            "Backfill [%s]: mode=%s min_id=%d%s%s%s",
            src_title,
            "all" if is_all else f"last {limit_n}",
            min_id,
            f" max_id={to_id}" if to_id > 0 else "",
            date_note,
            " (DRY-RUN)" if dry_run else "",
        )
        sent_batches = 0
        skipped_batches = 0
        failed_batches = 0
        run_lo = 0                                              # first id this run handled; done range = run_lo..last good batch

        def mark_done(batch: List[Any]) -> None:
            nonlocal run_lo
            if dry_run or failed_batches:
                return
            if not run_lo:
                run_lo = min(m.id for m in batch)
            progress.cover(src_id, run_lo, max(m.id for m in batch), save=False)
            if progress._dirty >= 25:
                progress.flush()

        def already_done(msg: Any) -> bool:
            if reset_progress or not progress.covered(src_id, msg.id):
                return False
            totals["covered"] += 1
            return True

        async def handle_batch(batch: List[Any]) -> str:
            nonlocal sent_batches, skipped_batches, failed_batches
            if rt.cancel:
                return "cancelled"
            keep, reason = evaluate_post(batch, rt.fcfg, self_username=src_uname, self_id=src_id)
            if not keep:
                skipped_batches += 1
                totals["skipped"] += 1
                preview = " ".join(" ".join((getattr(m, "raw_text", None) or "") for m in batch).split())[:50]
                log.info("[SKIP:%s] id=%s (%d msg)%s", reason, batch[-1].id, len(batch), f" '{preview}'" if preview else "")
                if not dry_run and not failed_batches and advance_checkpoint:
                    progress.advance(src_id, max(m.id for m in batch))
                mark_done(batch)
                return "ok"
            await wait_if_paused(rt)
            if rt.cancel:
                return "cancelled"
            async with rt.lock:
                status = await forward_batch(
                    client, target_entity, target_name, ent, src_id,
                    [m.id for m in batch], rt.v("drop_author"), progress, dry_run=dry_run,
                    track=not failed_batches and advance_checkpoint,
                )
                if status == "ok" and not dry_run:
                    rt.last_forward = time.time()
                    await asyncio.sleep(rt.v("backfill_delay"))
            if status == "ok":
                sent_batches += 1
                totals["sent"] += 1
                mark_done(batch)
            elif status == "failed":
                failed_batches += 1
                totals["failed"] += 1
                log.warning("Backfill [%s]: id %s failed; the checkpoint stays before it so the next run retries it.", src_title, batch[-1].id)
            return status

        if is_all:
            kwargs: Dict[str, Any] = {"reverse": True, "min_id": min_id}
            if to_id > 0:
                kwargs["max_id"] = to_id
            if from_dt is not None:
                kwargs["offset_date"] = from_dt
            cur_gid: Optional[int] = None
            cur_buf: List[Any] = []

            async def flush_buf() -> str:
                if not cur_buf:
                    return "ok"
                batch = list(cur_buf)
                cur_buf.clear()
                return await handle_batch(batch)

            async for msg in client.iter_messages(ent, **kwargs):
                msg_dt = getattr(msg, "date", None)
                if msg_dt is not None:
                    if from_dt is not None and msg_dt < from_dt:
                        continue
                    if to_dt is not None and msg_dt > to_dt:
                        await flush_buf()
                        break
                if already_done(msg):
                    if await flush_buf() in STOP_STATES:
                        break
                    cur_gid = None
                    continue
                gid = getattr(msg, "grouped_id", None)
                if gid is not None:
                    if cur_gid == gid:
                        cur_buf.append(msg)
                    else:
                        if await flush_buf() in STOP_STATES:
                            break
                        cur_gid = gid
                        cur_buf = [msg]
                else:
                    if await flush_buf() in STOP_STATES:
                        break
                    cur_gid = None
                    cur_buf = [msg]
                    if await flush_buf() in STOP_STATES:
                        break
            else:
                await flush_buf()
        else:
            kwargs = {"limit": limit_n, "min_id": min_id}
            if to_id > 0:
                kwargs["max_id"] = to_id
            if to_dt is not None:
                kwargs["offset_date"] = to_dt
            recent: List[Any] = []
            async for msg in client.iter_messages(ent, **kwargs):
                msg_dt = getattr(msg, "date", None)
                if msg_dt is not None:
                    if to_dt is not None and msg_dt > to_dt:
                        continue
                    if from_dt is not None and msg_dt < from_dt:
                        break
                if already_done(msg):
                    continue
                recent.append(msg)
            recent.reverse()
            for batch in group_messages_chronologically(recent):
                if await handle_batch(batch) in STOP_STATES:
                    break

        progress.flush()
        log.info(
            "Backfill [%s] done: %s %d post/album(s), skipped %d, failed %d.",
            src_title, "would forward" if dry_run else "forwarded", sent_batches, skipped_batches, failed_batches,
        )
    totals["cancelled"] = 1 if rt.cancel else 0
    return totals


async def run_forwarder(args: argparse.Namespace) -> None:
    base_dir = Path(__file__).resolve().parent
    load_env_file(base_dir / ".env")

    api_id_raw = os.environ.get("TG_API_ID", "").strip()
    api_hash = os.environ.get("TG_API_HASH", "").strip()
    if not api_id_raw.isdigit() or not api_hash:
        sys.exit("Set TG_API_ID and TG_API_HASH in .env (from https://my.telegram.org/apps).")

    session_val = os.environ.get("TG_SESSION", "forwarder_session").strip() or "forwarder_session"
    client = build_client(int(api_id_raw), api_hash, session_val)

    await client.start()
    me = await client.get_me()
    log.info("Signed in as %s (@%s)", getattr(me, "first_name", "user"), getattr(me, "username", ""))

    if args.list_chats:
        await list_channels(client)
        await client.disconnect()
        return

    state_file = Path(os.environ.get("STATE_FILE", "").strip() or (base_dir / "forwarder_state.json"))
    progress = ProgressStore(state_file)
    defaults = env_defaults()
    settings_path = state_file.with_name("forwarder_settings.json")
    fcfg = FilterConfig()
    rt = Runtime(fcfg, defaults, load_overrides(settings_path, defaults), settings_path, dry_run=args.dry_run)
    if rt.overrides:
        log.info("Admin-changed settings in effect: %s", ", ".join(sorted(rt.overrides)))
    cdir = control_dir(base_dir)
    cdir.mkdir(parents=True, exist_ok=True)

    # Sources and target can be set from the admin DM (/fwd source ..., /fwd target ...), so a missing or
    # wrong value must not crash the program: it stays connected, idle, and says what is wrong in /fwd.
    raw_sources = rt.v("sources")
    raw_target = rt.v("target")
    problems: List[str] = []
    target_entity: Any = None
    target_name = ""
    if not raw_target:
        problems.append("no target set (/fwd target @bot)")
    else:
        try:
            target_entity = await client.get_entity(parse_chat_ref(raw_target))
            target_name = getattr(target_entity, "username", None) or getattr(target_entity, "title", None) or str(raw_target)
        except Exception as exc:
            problems.append(f"target '{raw_target}' not found: {str(exc)[:120]}")

    resolved_sources: List[Tuple[Any, int, str, str]] = []
    source_meta: Dict[int, str] = {}
    if not raw_sources:
        problems.append("no sources set (/fwd source add @channel)")
    for src_raw in raw_sources:
        try:
            ent = await client.get_entity(parse_chat_ref(src_raw))
            title = str(getattr(ent, "title", None) or getattr(ent, "username", None) or src_raw)
            uname = str(getattr(ent, "username", None) or "")
            resolved_sources.append((ent, ent.id, title, uname))
            source_meta[_bare_channel_id(ent.id)] = uname
            log.info("Watching source: %s (id=%s%s)", title, ent.id, f", @{uname}" if uname else "")
        except Exception as exc:
            log.error("Could not resolve source '%s': %s", src_raw, exc)
            problems.append(f"source '{src_raw}' not found: {str(exc)[:120]}")
    rt.problems = problems
    rt.ready = target_entity is not None and bool(resolved_sources)
    if not rt.ready:
        log.warning("Forwarder is idle until it is configured: %s", "; ".join(problems))

    try:
        from_dt = parse_date_bound(args.from_date, end_of_day=False)
        to_dt = parse_date_bound(args.to_date, end_of_day=True)
    except ValueError as exc:
        await client.disconnect()
        sys.exit(str(exc))
    if from_dt and to_dt and from_dt > to_dt:
        await client.disconnect()
        sys.exit("--from-date must be earlier than or equal to --to-date.")

    bf_spec = args.backfill or ("all" if (from_dt or to_dt) else "")
    if bf_spec and not rt.ready:
        log.warning("Skipping --backfill: the forwarder is not configured yet.")
        bf_spec = ""
    if bf_spec:
        if bf_spec.lower() != "all" and not bf_spec.isdigit():
            await client.disconnect()
            sys.exit("--backfill must be a positive number (e.g. --backfill 50) or 'all'.")
        await run_backfill(
            client, resolved_sources, target_entity, target_name,
            bf_spec, args.from_id, args.to_id, from_dt, to_dt, args.reset_progress,
            rt, progress, dry_run=args.dry_run,
        )
        if args.backfill_only:
            await client.disconnect()
            return

    source_ents = [ent for ent, _, _, _ in resolved_sources]
    ent_by_bare = {_bare_channel_id(sid): ent for ent, sid, _, _ in resolved_sources}
    log.info(
        "Listening live -> %s | skip_forwards=%s skip_links=%s skip_buttons=%s max_cap=%d%s | control dir: %s",
        target_name, fcfg.skip_forwards, fcfg.skip_links, fcfg.skip_buttons, fcfg.max_caption_len,
        " (DRY-RUN)" if rt.v("dry_run") else "", cdir,
    )

    fwd_queue: asyncio.Queue[Tuple[int, List[int]]] = asyncio.Queue()
    jobs_q: asyncio.Queue[dict] = asyncio.Queue()

    async def worker() -> None:
        while True:
            bare_id, msg_ids = await fwd_queue.get()
            try:
                await wait_if_paused(rt)
                async with rt.lock:
                    dry = bool(rt.v("dry_run"))
                    status = await forward_batch(
                        client, target_entity, target_name, ent_by_bare[bare_id], bare_id,
                        msg_ids, rt.v("drop_author"), progress, dry_run=dry,
                    )
                    if status == "failed":
                        log.error("Live forward of %s from %s failed after retries; it was not forwarded.", msg_ids, bare_id)
                    elif status == "ok" and not dry:
                        rt.live_forwarded += 1
                        rt.last_forward = time.time()
                    if not dry:
                        await asyncio.sleep(rt.v("forward_delay"))
            except asyncio.CancelledError:
                raise
            except Exception as exc:                                   # one bad post must not stop the worker
                log.error("Forward worker error: %s", exc)
            finally:
                fwd_queue.task_done()

    def _uname_for(chat_id: int) -> str:
        return source_meta.get(_bare_channel_id(chat_id), "")

    async def on_album(event: events.Album.Event) -> None:
        msgs = list(event.messages)
        keep, reason = evaluate_post(msgs, fcfg, self_username=_uname_for(event.chat_id), self_id=event.chat_id)
        if not keep:
            rt.live_skipped += 1
            log.info("[SKIP:%s] album id=%s (%d msg)", reason, msgs[-1].id, len(msgs))
            return
        await fwd_queue.put((_bare_channel_id(event.chat_id), [m.id for m in msgs]))

    async def on_single(event: events.NewMessage.Event) -> None:
        msg = event.message
        if msg.grouped_id is not None:
            return
        keep, reason = evaluate_post([msg], fcfg, self_username=_uname_for(event.chat_id), self_id=event.chat_id)
        if not keep:
            rt.live_skipped += 1
            log.info("[SKIP:%s] post id=%s", reason, msg.id)
            return
        await fwd_queue.put((_bare_channel_id(event.chat_id), [msg.id]))

    if source_ents:                                      # with no sources, listen to nothing (chats=[] would mean everything)
        client.add_event_handler(on_album, events.Album(chats=source_ents))
        client.add_event_handler(on_single, events.NewMessage(chats=source_ents))

    async def job_runner() -> None:
        """Runs backfill jobs the admin queued, one at a time, alongside live forwarding."""
        while True:
            job = await jobs_q.get()
            chat = int(job.get("chat_id") or 0)
            rt.cancel = False
            try:
                if not rt.ready:
                    post_reply(cdir, chat, "⚠️ The forwarder isn't configured yet: " + html.escape("; ".join(rt.problems) or "sources/target missing"))
                    continue
                chosen = match_sources(resolved_sources, str(job.get("source") or ""))
                if not chosen:
                    post_reply(cdir, chat, f"⚠️ No source matches <code>{html.escape(str(job.get('source')))}</code>.")
                    continue
                spec = str(job.get("spec") or "") or "all"
                jf = parse_date_bound(str(job.get("from") or ""), end_of_day=False)
                jt = parse_date_bound(str(job.get("to") or ""), end_of_day=True)
                dry = bool(job.get("dry_run"))
                rt.job = {"text": describe_job(job), "started": time.time()}
                post_reply(cdir, chat, f"▶️ Backfill started: {html.escape(describe_job(job))}")
                totals = await run_backfill(
                    client, chosen, target_entity, target_name, spec,
                    int(job.get("from_id") or 0), int(job.get("to_id") or 0), jf, jt,
                    bool(job.get("reset")), rt, progress, dry_run=dry,
                )
                verb = "would forward" if (dry or rt.v("dry_run")) else "forwarded"
                head = "⏹ Backfill cancelled" if totals["cancelled"] else "✅ Backfill finished"
                done_note = (f" {totals['covered']} message(s) were skipped because an earlier run already handled them "
                             "(add <code>reset</code> to redo them).") if totals.get("covered") else ""
                post_reply(cdir, chat, f"{head}: {verb} <b>{totals['sent']}</b>, skipped {totals['skipped']}, failed {totals['failed']}.{done_note}")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Backfill job failed: %s", exc)
                post_reply(cdir, chat, f"⚠️ Backfill failed: {html.escape(str(exc)[:300])}")
            finally:
                rt.job = None
                rt.job_stats = {}
                rt.cancel = False

    async def request_restart() -> None:
        global RESTART_REQUESTED
        RESTART_REQUESTED = True
        await client.disconnect()

    joins_task: List[Any] = []

    async def handle_joins(a: dict, reply: Any) -> None:
        action = str(a.get("action") or "count").lower()
        if action == "stop":
            if joins_task and not joins_task[0].done():
                rt.joins_stop = True
                reply("⏹ Stopping the join approver after the current request.")
            else:
                reply("No join approval is running.")
            return
        ref = rt.v("joins_channel")
        if not ref:
            reply("⚠️ Set the channel first: <code>/fwd set joins_channel @yourchannel</code> (the account running the forwarder must be an admin there).")
            return
        if joins_task and not joins_task[0].done():
            reply("⚠️ Join approval is already running (see /fwd). Use <code>/fwd joins stop</code> first.")
            return
        try:
            peer = await client.get_input_entity(parse_chat_ref(ref))
            if action == "count":
                n = await joins_count(client, peer)
                reply(f"📥 <b>{n}</b> pending join request(s) in <code>{html.escape(ref)}</code>.")
                return
            if action != "approve":
                reply("⚠️ Use count, approve &lt;N|all&gt; or stop.")
                return
            spec = str(a.get("amount") or "")
            if spec.lower() == "all":
                limit = 0
            elif spec.isdigit() and int(spec) > 0:
                limit = int(spec)
            else:
                reply("⚠️ Give an amount: <code>/fwd joins approve 50</code> or <code>approve all</code>.")
                return
        except Exception as exc:
            reply(f"⚠️ Could not read the join requests: {html.escape(str(exc)[:300])}")
            return

        async def go() -> None:
            rt.joins_stop = False
            delay = float(rt.v("joins_delay"))
            try:
                reply(f"▶️ Approving join requests in <code>{html.escape(ref)}</code>, one every {delay:g}s…")
                st = await run_joins(client, peer, limit, delay, rt,
                                     notify=lambda d, w: reply(f"…approved {d} of {w}"))
                head = "⏹ Stopped" if st.get("stopped") else "✅ Done"
                reply(f"{head}: approved <b>{st['approved']}</b> of {st['target']}, failed {st['failed']}.")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Join approval failed: %s", exc)
                reply(f"⚠️ Join approval failed: {html.escape(str(exc)[:300])}")

        joins_task[:] = [asyncio.create_task(go())]

    async def handle_command(data: dict) -> None:
        cmd = str(data.get("cmd") or "")
        chat = int(data.get("chat_id") or 0)
        a = data.get("args") or {}

        def reply(text: str) -> None:
            post_reply(cdir, chat, text)

        if cmd == "set":
            key = str(a.get("key") or "").lower().replace("-", "_")
            val = str(a.get("value") or "")
            if key not in SETTING_KEYS:
                reply("⚠️ Unknown setting. Known: <code>" + ", ".join(SETTING_KEYS) + "</code>")
                return
            found: List[str] = []
            if key in ("sources", "target") and val.lower() not in ("reset", "default"):
                try:
                    wanted = parse_setting(key, val, rt.values.get(key))
                    cur = [c.lower() for c in (rt.values.get(key) or [])] if key == "sources" else []
                    refs = [wanted] if key == "target" else [r for r in wanted if r.lower() not in cur]
                    for ref in refs:
                        try:
                            ent = await client.get_entity(parse_chat_ref(ref))
                        except Exception as exc:
                            reply(f"⚠️ Can't find <code>{html.escape(ref)}</code> ({html.escape(str(exc)[:150])}). "
                                  "The account running the forwarder must have joined it (or use its numeric id). Nothing was changed.")
                            return
                        found.append(str(getattr(ent, "title", None) or getattr(ent, "username", None) or ref))
                except ValueError as exc:
                    reply(f"⚠️ <code>{key}</code>: {html.escape(str(exc))}")
                    return
            try:
                new = rt.clear(key) if val.lower() in ("reset", "default") else rt.set(key, val)
            except ValueError as exc:
                reply(f"⚠️ <code>{key}</code>: {html.escape(str(exc))}")
                return
            reply(f"✅ <code>{key}</code> = <code>{html.escape(fmt_value(new))}</code>"
                  + (f" (found: {html.escape(', '.join(found))})" if found else ""))
            if key in RESTART_KEYS:
                reply("♻️ Restarting the forwarder to apply this…")
                await request_restart()
        elif cmd == "backfill":
            spec = str(a.get("spec") or "")
            if not rt.ready:
                reply("⚠️ The forwarder isn't configured yet: " + html.escape("; ".join(rt.problems) or "sources/target missing"))
                return
            try:
                if spec and spec.lower() != "all" and not (spec.isdigit() and int(spec) > 0):
                    raise ValueError("the amount must be a positive number or 'all'")
                if not spec and not (a.get("from") or a.get("to")):
                    raise ValueError("give an amount (e.g. 50 or all) or a from/to date")
                jf = parse_date_bound(str(a.get("from") or ""), end_of_day=False)
                jt = parse_date_bound(str(a.get("to") or ""), end_of_day=True)
                if jf and jt and jf > jt:
                    raise ValueError("'from' must not be later than 'to'")
                if a.get("source") and not match_sources(resolved_sources, str(a["source"])):
                    raise ValueError(f"no source matches '{a['source']}'")
            except ValueError as exc:
                reply(f"⚠️ {html.escape(str(exc))}")
                return
            await jobs_q.put({**a, "chat_id": chat})
            ahead = jobs_q.qsize() - 1 + (1 if rt.job else 0)
            if ahead:
                reply(f"🗂 Queued: {html.escape(describe_job(a))} ({ahead} job(s) ahead).")
        elif cmd == "pause":
            rt.paused = True
            reply("⏸ Forwarding <b>paused</b> (live posts wait and are forwarded after /fwd resume).")
        elif cmd == "resume":
            rt.paused = False
            reply("▶️ Forwarding <b>resumed</b>.")
        elif cmd == "cancel":
            dropped = 0
            while not jobs_q.empty():
                jobs_q.get_nowait()
                dropped += 1
            if rt.job:
                rt.cancel = True
            reply("⏹ Cancelling the running backfill" + (f" and dropping {dropped} queued job(s)" if dropped else "") + "." if (rt.job or dropped) else "No backfill is running.")
        elif cmd == "reset":
            chosen = match_sources(resolved_sources, str(a.get("source") or ""))
            if not chosen:
                reply("⚠️ No source matches.")
                return
            n = progress.reset([_bare_channel_id(sid) for _e, sid, _t, _u in chosen])
            reply(f"🔄 Cleared the saved checkpoint for {n} of {len(chosen)} source(s).")
        elif cmd == "joins":
            await handle_joins(a, reply)
        elif cmd == "restart":
            reply("♻️ Restarting the forwarder…")
            await request_restart()
        else:
            reply(f"⚠️ Unknown forwarder command '{html.escape(cmd)}'.")

    async def control_loop() -> None:
        last_status = 0.0
        titles = [t for _e, _i, t, _u in resolved_sources]
        while True:
            try:
                for path, data in read_commands(cdir):
                    path.unlink(missing_ok=True)
                    if data is not None:
                        await handle_command(data)
                if time.time() - last_status >= 5:
                    _write_json_atomic(cdir / "status.json", rt.status(progress, titles, jobs_q.qsize()))
                    last_status = time.time()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Control error: %s", exc)
            await asyncio.sleep(CONTROL_POLL)

    tasks = [asyncio.create_task(worker()), asyncio.create_task(job_runner()), asyncio.create_task(control_loop())]
    try:
        await client.run_until_disconnected()
    finally:
        for t in tasks:
            t.cancel()


def main() -> None:
    ap = argparse.ArgumentParser(description="Auto-forward Telegram channel posts & albums to a bot")
    ap.add_argument("--list-chats", action="store_true", help="List joined channels and their numeric IDs")
    ap.add_argument("--backfill", metavar="N|all", default="", help="Forward past messages first (e.g. 50 or all)")
    ap.add_argument("--backfill-only", action="store_true", help="Exit after --backfill finishes instead of listening live")
    ap.add_argument("--from-id", type=int, default=0, help="Start backfill after this message ID")
    ap.add_argument("--to-id", type=int, default=0, help="Stop backfill before this message ID")
    ap.add_argument("--from-date", default="", help="Start date in local time (YYYY-MM-DD or YYYY-MM-DD HH:MM)")
    ap.add_argument("--to-date", default="", help="End date in local time, inclusive (YYYY-MM-DD or YYYY-MM-DD HH:MM)")
    ap.add_argument("--reset-progress", action="store_true", help="Ignore saved forwarder_state.json checkpoint")
    ap.add_argument("--dry-run", action="store_true", help="Log KEEP/SKIP decisions without forwarding or saving progress")
    args = ap.parse_args()
    try:
        asyncio.run(run_forwarder(args))
    except KeyboardInterrupt:
        log.info("Stopped.")
        return
    if RESTART_REQUESTED:
        if os.environ.get("RUN_BOTH"):
            sys.exit(RESTART_EXIT_CODE)                                # run_both.py restarts just the forwarder
        log.info("Restarting...")
        os.execv(sys.executable, [sys.executable, str(Path(__file__).resolve())] + sys.argv[1:])


if __name__ == "__main__":
    main()