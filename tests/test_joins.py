import asyncio, sys, tempfile, unittest
from pathlib import Path
from types import SimpleNamespace as NS
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import channel_forwarder as f
from telethon.tl.functions.messages import GetChatInviteImportersRequest, HideChatJoinRequestRequest


class FakeClient:
    def __init__(self, ids, fail=(), flood_once=None):
        self.pending = list(ids)
        self.fail = set(fail)
        self.flood_once = flood_once
        self.approved = []

    async def __call__(self, req):
        if isinstance(req, GetChatInviteImportersRequest):
            assert req.requested is True
            page = self.pending[:req.limit]
            return NS(count=len(self.pending), importers=[NS(user_id=i) for i in page],
                      users=[NS(id=i, access_hash=i * 7) for i in page])
        assert isinstance(req, HideChatJoinRequestRequest) and req.approved is True
        uid = req.user_id.user_id
        if self.flood_once == uid:
            self.flood_once = None
            raise f.FloodWaitError(request=None, capture=0)
        if uid in self.fail:
            raise RuntimeError("USER_ID_INVALID")
        self.pending.remove(uid)
        self.approved.append(uid)


def make_rt(d):
    defaults = f.env_defaults()
    defaults.update(sources=["@a"], target="@bot")
    return f.Runtime(f.FilterConfig(), defaults, {}, Path(d) / "s.json")


class Joins(unittest.TestCase):
    def run_it(self, client, limit, **kw):
        with tempfile.TemporaryDirectory() as d:
            rt = make_rt(d)
            msgs = []
            st = asyncio.run(f.run_joins(client, object(), limit, 0.0, rt, notify=lambda a, b: msgs.append((a, b)), **kw))
            return st, rt, msgs

    def test_settings_exist(self):
        self.assertEqual(f.parse_setting("joins_channel", "@x"), "@x")
        self.assertEqual(f.parse_setting("joins_delay", "2"), 2.0)
        with self.assertRaises(ValueError):
            f.parse_setting("joins_delay", "0.1")
        self.assertEqual(f.env_defaults()["joins_delay"], 1.5)

    def test_count(self):
        n = asyncio.run(f.joins_count(FakeClient(range(1, 8)), object()))
        self.assertEqual(n, 7)

    def test_approve_limited(self):
        c = FakeClient(range(1, 251))
        st, rt, msgs = self.run_it(c, 120, notify_every=50)
        self.assertEqual((st["approved"], st["failed"], st["target"]), (120, 0, 120))
        self.assertEqual(len(c.pending), 130)
        self.assertEqual([m[0] for m in msgs], [50, 100])
        self.assertFalse(rt.joins["running"])

    def test_approve_all_across_pages(self):
        c = FakeClient(range(1, 251))
        st, rt, _ = self.run_it(c, 0)
        self.assertEqual(st["approved"], 250)
        self.assertEqual(c.pending, [])

    def test_failures_are_skipped_not_looped(self):
        c = FakeClient(range(1, 6), fail={2, 3})
        st, rt, _ = self.run_it(c, 0)
        self.assertEqual((st["approved"], st["failed"]), (3, 2))
        self.assertEqual(sorted(c.pending), [2, 3])

    def test_floodwait_retries_same_user(self):
        async def fake_sleep(_): pass
        c = FakeClient(range(1, 4), flood_once=2)
        orig = f.asyncio.sleep
        f.asyncio.sleep = fake_sleep
        try:
            st, rt, _ = self.run_it(c, 0)
        finally:
            f.asyncio.sleep = orig
        self.assertEqual(st["approved"], 3)
        self.assertEqual(c.approved, [1, 2, 3])

    def test_stop(self):
        c = FakeClient(range(1, 100))
        with tempfile.TemporaryDirectory() as d:
            rt = make_rt(d)
            async def go():
                def notify(a, b):
                    rt.joins_stop = True
                return await f.run_joins(c, object(), 0, 0.0, rt, notify=notify, notify_every=10)
            st = asyncio.run(go())
        self.assertEqual(st["approved"], 10)
        self.assertTrue(st["stopped"])
        self.assertTrue(rt.joins["stopped"])


if __name__ == "__main__":
    unittest.main()
