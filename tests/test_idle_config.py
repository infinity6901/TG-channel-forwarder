import argparse, asyncio, json, os, sys, tempfile, unittest
import unittest.mock as um
from pathlib import Path
from types import SimpleNamespace as NS
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import channel_forwarder as f

KNOWN = {"@bot": NS(id=11, username="mybot", title=None), "@src": NS(id=-1001, username="src", title="Source One")}


class FakeClient:
    def __init__(self):
        self.done = asyncio.Event()
        self.handlers = []

    async def start(self): pass
    async def get_me(self): return NS(first_name="me", username="me")

    async def get_entity(self, ref):
        if ref in KNOWN:
            return KNOWN[ref]
        raise ValueError(f"Cannot find any entity corresponding to {ref}")

    def add_event_handler(self, cb, ev): self.handlers.append(cb)
    async def run_until_disconnected(self): await self.done.wait()
    async def disconnect(self): self.done.set()


def args():
    return argparse.Namespace(list_chats=False, backfill="", backfill_only=False, from_id=0, to_id=0,
                              from_date="", to_date="", reset_progress=False, dry_run=False)


class Idle(unittest.TestCase):
    def run_cmds(self, cmds, env=None):
        with tempfile.TemporaryDirectory() as d:
            e = {"TG_API_ID": "1", "TG_API_HASH": "x", "CONTROL_DIR": d, "STATE_FILE": str(Path(d) / "st.json"),
                 "SOURCE_CHANNELS": "", "TARGET_BOT": "", **(env or {})}
            client = FakeClient()

            async def go():
                with um.patch.dict(os.environ, e), um.patch.object(f, "build_client", lambda *a: client), \
                        um.patch.object(f, "CONTROL_POLL", 0.05), um.patch.object(f, "load_env_file", lambda p: None):
                    f.RESTART_REQUESTED = False
                    t = asyncio.create_task(f.run_forwarder(args()))
                    await asyncio.sleep(0.3)
                    status = json.loads((Path(d) / "status.json").read_text())
                    for i, (cmd, a) in enumerate(cmds):
                        (Path(d) / f"cmd-{i}.json").write_text(json.dumps({"cmd": cmd, "args": a, "chat_id": 5}))
                    await asyncio.sleep(0.5)
                    if not client.done.is_set():
                        client.done.set()
                    await asyncio.wait_for(t, 3)
                    return status
            status = asyncio.run(go())
            outs = [json.loads(p.read_text())["text"] for p in sorted(Path(d).glob("out-*.json"))]
            sp = Path(d) / "forwarder_settings.json" if False else Path(d) / "st.json"
            saved = Path(d) / "forwarder_settings.json"
            return status, outs, (json.loads(saved.read_text()) if saved.exists() else {}), client

    def test_starts_idle_when_unconfigured(self):
        status, outs, saved, client = self.run_cmds([])
        self.assertFalse(status["ready"])
        self.assertTrue(any("no target" in p for p in status["problems"]))
        self.assertTrue(any("no sources" in p for p in status["problems"]))
        self.assertEqual(client.handlers, [])                       # listens to nothing

    def test_set_target_validated_and_saved(self):
        _, outs, saved, _ = self.run_cmds([("set", {"key": "target", "value": "@bot"})])
        self.assertEqual(saved.get("target"), "@bot")
        self.assertTrue(any("found: mybot" in o for o in outs), outs)

    def test_unknown_source_rejected_nothing_saved(self):
        _, outs, saved, _ = self.run_cmds([("set", {"key": "sources", "value": "+@nope"})],
                                          env={"SOURCE_CHANNELS": "@src", "TARGET_BOT": "@bot"})
        self.assertNotIn("sources", saved)
        self.assertTrue(any("Can't find" in o for o in outs), outs)

    def test_known_source_added(self):
        KNOWN["@src2"] = NS(id=-1002, username="src2", title="Two")
        try:
            _, outs, saved, _ = self.run_cmds([("set", {"key": "sources", "value": "+@src2"})],
                                              env={"SOURCE_CHANNELS": "@src", "TARGET_BOT": "@bot"})
        finally:
            KNOWN.pop("@src2")
        self.assertEqual(saved["sources"], ["@src", "@src2"])

    def test_backfill_refused_when_idle(self):
        _, outs, _, _ = self.run_cmds([("backfill", {"spec": "5"})])
        self.assertTrue(any("isn't configured" in o for o in outs), outs)

    def test_ready_when_configured(self):
        status, _, _, client = self.run_cmds([], env={"SOURCE_CHANNELS": "@src", "TARGET_BOT": "@bot"})
        self.assertTrue(status["ready"])
        self.assertEqual(len(client.handlers), 2)


if __name__ == "__main__":
    unittest.main()
