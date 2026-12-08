# TG-channel-forwarder

A small Telethon userbot that watches Telegram channels your account has joined and forwards their posts to a bot or chat. It keeps multi-photo albums together and drops ads and promos, so what reaches the target is clean media. Pair it with [tg-queue-poster](https://github.com/infinity6901/tg-queue-poster) to repost that media on a schedule.

## Features

- **Live forwarding** of new posts from one or more source channels (`@name` or numeric id).
- **Backfill** of past posts: the last N, the full history, an id range or a date range.
- **Albums stay albums**: grouped posts are forwarded together, in order.
- **Promo filtering**: skips posts forwarded from other channels, external links and hidden text links, other `@mentions`, inline URL buttons, long promo captions and posts containing skip words. Links to the source channel itself are always allowed, and `ALLOW_LINKS` whitelists extra domains or handles.
- **Resumable**: progress is saved per channel in a state file, so an interrupted backfill continues where it stopped. A failed forward does not advance the checkpoint, so that post is retried on the next run.
- **Flood-safe**: FloodWait waits are honoured, forwards are retried, and channels that forbid forwarding are detected.
- **Dry run**: preview every KEEP/SKIP decision without forwarding anything.

## Setup

1. Python 3.9+ and Telethon: `pip install telethon`
2. Get `API_ID` and `API_HASH` from <https://my.telegram.org/apps>.
3. Copy `.env.example` to `.env` and fill it in.
4. First run asks for your phone number and login code, then saves the session. To run on a host without a terminal, put a Telethon `StringSession` in `TG_SESSION` instead.

Treat the session like a password: anyone holding it can act as your account. `.env` and `*.session` are in `.gitignore`.

## Configuration

Required:

| Variable | Meaning |
|---|---|
| `TG_API_ID`, `TG_API_HASH` | Telegram API credentials |
| `SOURCE_CHANNELS` | Comma-separated channels, e.g. `@channel1, -1001234567890` |
| `TARGET_BOT` | Where posts are forwarded, e.g. `@YourBotUsername` |

Forwarding:

| Variable | Default | Meaning |
|---|---|---|
| `TG_SESSION` | `forwarder_session` | Session file name, or a pasted StringSession |
| `MEDIA_ONLY` | `1` | Only forward posts that have media |
| `PHOTOS_ONLY` | `0` | Only photos and image documents |
| `DROP_AUTHOR` | `0` | Forward without the "Forwarded from" header |
| `FORWARD_DELAY` | `2.0` | Seconds between live forwards |
| `BACKFILL_DELAY` | `3.5` | Seconds between backfill forwards (be gentle on big histories) |
| `STATE_FILE` | `forwarder_state.json` | Checkpoint file |

Filtering:

| Variable | Default | Meaning |
|---|---|---|
| `SKIP_FORWARDS` | `1` | Skip posts forwarded from other channels |
| `SKIP_LINKS` | `1` | Skip external URLs, hidden links and other `@mentions` |
| `SKIP_BUTTONS` | `1` | Skip posts with external inline URL buttons |
| `MAX_CAPTION_LEN` | `140` | Skip captions longer than this (`0` = off) |
| `ALLOW_LINKS` | empty | Allowed domains, `@handles` or paths, e.g. `pixiv.net,x.com,t.me/mychannel`. A domain also allows its subdomains (`pixiv.net` allows `www.pixiv.net`, not `evilpixiv.net`) |
| `SKIP_WORDS` | empty | Skip posts containing any of these words (case-insensitive) |

## Usage

```bash
python channel_forwarder.py --list-chats                              # joined channels and their ids
python channel_forwarder.py --backfill 30 --backfill-only --dry-run   # preview the filter on the last 30 posts
python channel_forwarder.py                                           # listen and forward new posts
python channel_forwarder.py --backfill 50                             # backfill 50, then keep listening
python channel_forwarder.py --backfill all --backfill-only            # whole history, then exit
python channel_forwarder.py --from-date 2026-11-01 --to-date 2026-12-01 --backfill-only
```

Other flags: `--from-id`, `--to-id` (message id range), `--reset-progress` (ignore the saved checkpoint).

Always do a `--dry-run` first on a new channel to tune the filters.

## Controlling it while it runs

Most settings and backfills can be driven at runtime from the queue poster's admin DM (`/fwd`, `/backfill`, `/fwd set …`), without touching the host. The forwarder watches a `control/` folder (override with `CONTROL_DIR`) for commands, answers through it, and keeps a `status.json` there. Changes are saved in `forwarder_settings.json` next to the state file, and take priority over `.env` until you `/fwd set <key> reset`. A backfill limited by dates (`--from-date` / `--to-date`, or `/backfill from=… to=…`) is a one-off window: it never moves the saved checkpoint. See the [tg-queue-poster README](https://github.com/infinity6901/tg-queue-poster#controlling-the-forwarder-from-the-dm) for the full command list.

### What counts as "already done"

For every source the forwarder keeps the message-id ranges it has handled (forwarded, or skipped by your filters), whichever way it got there: `--backfill all`, a last-N backfill, a date window, or live forwarding. Any later run skips those ranges, so adding a second channel and running a date-window backfill does not touch the first, finished channel again. The skipped count is shown when the run finishes. Add `reset` (`/backfill … reset`) to redo posts regardless, `source=@chan` to limit a run to one channel, and `/fwd reset [@chan]` to forget a channel's history completely. The resume checkpoint (where `all` continues from) still only moves on full, in-order runs, and a failed post is never marked done, so the next run retries it. Dry runs record nothing.

An existing `forwarder_state.json` keeps working: each old checkpoint counts as "everything up to here is done".

### Changing sources and target from the DM

`/fwd source add @chan`, `/fwd source remove @chan`, `/fwd source set @a @b` and `/fwd target @bot` (or `/fwd target here` for the poster bot) change `SOURCE_CHANNELS` and `TARGET_BOT` without touching the host. Every name is looked up first; one that can't be found is refused and nothing changes. A valid change is saved and the forwarder restarts itself. With no sources or target configured (or a bad one in `.env`) the forwarder no longer exits: it stays connected and idle, `/fwd` lists the problem, and it starts forwarding as soon as you fix it.

### Approving a join-request backlog

If your channel uses "Approve new members", Telegram bots cannot see requests that are already pending; this forwarder can, because it runs as your user account. Set `JOINS_CHANNEL` (or `/fwd set joins_channel @yourchannel`); the account must be an admin of that channel with the invite-users right. Then:

- `/fwd joins` shows how many requests are pending.
- `/fwd joins approve 50` approves 50, `/fwd joins approve all` approves everything, `/fwd joins stop` stops after the current request.
- `JOINS_DELAY` (default 1.5 s, `/fwd set joins_delay 3`) is the pause between approvals. Large bursts of joins can look like a raid and thousands of accounts you have not looked at may include spam, so approve in chunks (say 50 to 100 a day) if you can. Telegram's FloodWait is honoured automatically.

Progress appears in `/fwd`. Approving runs alongside live forwarding and does not touch the forwarding checkpoint.

## Running together with the queue poster

[tg-queue-poster](https://github.com/infinity6901/tg-queue-poster) includes `run_both.py`, a launcher that runs this forwarder and the poster from one startup command, restores data from a GitHub gist after a disk wipe, and updates both with `/update`. See its README.

## Tests

```bash
python3 -m unittest discover -s tests
```

## Notes

- Forwarding from a channel that has "restrict saving content" turned on is not possible; those channels are detected and skipped with a log message.
- Automating a user account can break Telegram's terms if abused. Keep the delays conservative and don't forward at scale.
