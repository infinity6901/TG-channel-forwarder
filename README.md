# TG-channel-forwarder

Two stdlib/Telethon tools for reposting channel content cleanly.

- `channel_forwarder.py` — Telethon userbot that backfills and live-forwards photo posts from source channels to a bot or chat, filtering promos (links, buttons, forwards, long captions, skip words). Resumable per-channel progress.
- `queue_poster_bot.py` — stdlib-only bot: feed it media (DM or forward), it queues it in SQLite and reposts on a schedule without a forward header. Requires `ADMIN_USER_ID`. Commands: `/post`, `/pause`, `/resume`, `/set`, `/retry`, `/clear`.

Configuration is via environment variables / `.env`; see the docstring at the top of each script.

Tests: `python3 -m unittest discover -s tests` (the forwarder tests need `pip install telethon`).
