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
import json
import logging
import os
import re
import sys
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
    """Tracks the highest forwarded message ID per source channel for clean resumable backfills."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.last_ids: Dict[str, int] = {}
        if path.is_file():
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    self.last_ids = {str(k): int(v) for k, v in data.items()}
            except Exception as exc:
                log.warning("Could not read state file %s (%s); starting fresh.", path.name, exc)

    def get(self, source_id: int) -> int:
        return self.last_ids.get(str(source_id), 0)

    def advance(self, source_id: int, msg_id: int) -> None:
        key = str(source_id)
        if msg_id <= self.last_ids.get(key, 0):
            return
        self.last_ids[key] = msg_id
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(self.last_ids, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, self.path)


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
    fcfg: FilterConfig,
    drop_author: bool,
    backfill_delay: float,
    progress: ProgressStore,
    dry_run: bool = False,
) -> None:
    is_all = backfill_spec.strip().lower() == "all"
    limit_n = 0 if is_all else max(1, int(backfill_spec))

    for ent, src_id, src_title, src_uname in sources:
        saved_id = 0 if (reset_progress or dry_run or from_dt is not None) else progress.get(src_id)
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

        async def handle_batch(batch: List[Any]) -> str:
            nonlocal sent_batches, skipped_batches, failed_batches
            keep, reason = evaluate_post(batch, fcfg, self_username=src_uname, self_id=src_id)
            if not keep:
                skipped_batches += 1
                preview = " ".join(" ".join((getattr(m, "raw_text", None) or "") for m in batch).split())[:50]
                log.info("[SKIP:%s] id=%s (%d msg)%s", reason, batch[-1].id, len(batch), f" '{preview}'" if preview else "")
                if not dry_run and not failed_batches:
                    progress.advance(src_id, max(m.id for m in batch))
                return "ok"
            status = await forward_batch(
                client, target_entity, target_name, ent, src_id,
                [m.id for m in batch], drop_author, progress, dry_run=dry_run,
                track=not failed_batches,
            )
            if status == "ok":
                sent_batches += 1
                if not dry_run:
                    await asyncio.sleep(backfill_delay)
            elif status == "failed":
                failed_batches += 1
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
                gid = getattr(msg, "grouped_id", None)
                if gid is not None:
                    if cur_gid == gid:
                        cur_buf.append(msg)
                    else:
                        if await flush_buf() == "restricted":
                            break
                        cur_gid = gid
                        cur_buf = [msg]
                else:
                    if await flush_buf() == "restricted":
                        break
                    cur_gid = None
                    cur_buf = [msg]
                    if await flush_buf() == "restricted":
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
                recent.append(msg)
            recent.reverse()
            for batch in group_messages_chronologically(recent):
                if await handle_batch(batch) == "restricted":
                    break

        log.info(
            "Backfill [%s] done: %s %d post/album(s), skipped %d, failed %d.",
            src_title, "would forward" if dry_run else "forwarded", sent_batches, skipped_batches, failed_batches,
        )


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

    raw_sources = parse_list(os.environ.get("SOURCE_CHANNELS", ""))
    raw_target = os.environ.get("TARGET_BOT", "").strip()
    if not raw_sources or not raw_target:
        await client.disconnect()
        sys.exit("Set SOURCE_CHANNELS and TARGET_BOT in .env (run --list-chats to find channel IDs).")

    fcfg = FilterConfig(
        media_only=env_bool("MEDIA_ONLY", True),
        photos_only=env_bool("PHOTOS_ONLY", False),
        skip_forwards=env_bool("SKIP_FORWARDS", True),
        skip_links=env_bool("SKIP_LINKS", True),
        skip_buttons=env_bool("SKIP_BUTTONS", True),
        max_caption_len=env_int("MAX_CAPTION_LEN", 140, lo=0),
        skip_words=[w.lower() for w in parse_list(os.environ.get("SKIP_WORDS", ""))],
        allow_links=[a.lower() for a in parse_list(os.environ.get("ALLOW_LINKS", ""))],
    )
    drop_author = env_bool("DROP_AUTHOR", False)
    delay_sec = env_float("FORWARD_DELAY", 2.0, lo=0.5)
    backfill_delay = env_float("BACKFILL_DELAY", max(delay_sec, 3.5), lo=1.0)
    state_file = Path(os.environ.get("STATE_FILE", "").strip() or (base_dir / "forwarder_state.json"))
    progress = ProgressStore(state_file)

    sources = [parse_chat_ref(s) for s in raw_sources]
    target_ref = parse_chat_ref(raw_target)
    target_entity = await client.get_entity(target_ref)
    target_name = getattr(target_entity, "username", None) or getattr(target_entity, "title", None) or str(target_ref)

    resolved_sources: List[Tuple[Any, int, str, str]] = []
    source_meta: Dict[int, str] = {}
    for src in sources:
        try:
            ent = await client.get_entity(src)
            title = str(getattr(ent, "title", None) or getattr(ent, "username", None) or src)
            uname = str(getattr(ent, "username", None) or "")
            resolved_sources.append((ent, ent.id, title, uname))
            source_meta[_bare_channel_id(ent.id)] = uname
            log.info("Watching source: %s (id=%s%s)", title, ent.id, f", @{uname}" if uname else "")
        except Exception as exc:
            log.error("Could not resolve source '%s': %s", src, exc)
    if not resolved_sources:
        await client.disconnect()
        sys.exit("No valid SOURCE_CHANNELS could be resolved.")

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
    if bf_spec:
        if bf_spec.lower() != "all" and not bf_spec.isdigit():
            await client.disconnect()
            sys.exit("--backfill must be a positive number (e.g. --backfill 50) or 'all'.")
        await run_backfill(
            client, resolved_sources, target_entity, target_name,
            bf_spec, args.from_id, args.to_id, from_dt, to_dt, args.reset_progress,
            fcfg, drop_author, backfill_delay, progress, dry_run=args.dry_run,
        )
        if args.backfill_only:
            await client.disconnect()
            return

    source_ents = [ent for ent, _, _, _ in resolved_sources]
    ent_by_bare = {_bare_channel_id(sid): ent for ent, sid, _, _ in resolved_sources}
    log.info(
        "Listening live -> %s | skip_forwards=%s skip_links=%s skip_buttons=%s max_cap=%d%s",
        target_name, fcfg.skip_forwards, fcfg.skip_links, fcfg.skip_buttons, fcfg.max_caption_len,
        " (DRY-RUN)" if args.dry_run else "",
    )

    fwd_queue: asyncio.Queue[Tuple[int, List[int]]] = asyncio.Queue()

    async def worker() -> None:
        while True:
            bare_id, msg_ids = await fwd_queue.get()
            try:
                status = await forward_batch(
                    client, target_entity, target_name, ent_by_bare[bare_id], bare_id,
                    msg_ids, drop_author, progress, dry_run=args.dry_run,
                )
                if status == "failed":
                    log.error("Live forward of %s from %s failed after retries; it was not forwarded.", msg_ids, bare_id)
                if not args.dry_run:
                    await asyncio.sleep(delay_sec)
            except asyncio.CancelledError:
                raise
            except Exception as exc:                                   # one bad post must not stop the worker
                log.error("Forward worker error: %s", exc)
            finally:
                fwd_queue.task_done()

    def _uname_for(chat_id: int) -> str:
        return source_meta.get(_bare_channel_id(chat_id), "")

    @client.on(events.Album(chats=source_ents))
    async def on_album(event: events.Album.Event) -> None:
        msgs = list(event.messages)
        keep, reason = evaluate_post(msgs, fcfg, self_username=_uname_for(event.chat_id), self_id=event.chat_id)
        if not keep:
            log.info("[SKIP:%s] album id=%s (%d msg)", reason, msgs[-1].id, len(msgs))
            return
        await fwd_queue.put((_bare_channel_id(event.chat_id), [m.id for m in msgs]))

    @client.on(events.NewMessage(chats=source_ents))
    async def on_single(event: events.NewMessage.Event) -> None:
        msg = event.message
        if msg.grouped_id is not None:
            return
        keep, reason = evaluate_post([msg], fcfg, self_username=_uname_for(event.chat_id), self_id=event.chat_id)
        if not keep:
            log.info("[SKIP:%s] post id=%s", reason, msg.id)
            return
        await fwd_queue.put((_bare_channel_id(event.chat_id), [msg.id]))

    worker_task = asyncio.create_task(worker())
    try:
        await client.run_until_disconnected()
    finally:
        worker_task.cancel()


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


if __name__ == "__main__":
    main()