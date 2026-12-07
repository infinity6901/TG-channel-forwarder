import asyncio, json, sys, tempfile, unittest
import unittest.mock as um
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace as NS
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import channel_forwarder as f


class Parse(unittest.TestCase):
    def test_bool_int_float(self):
        self.assertTrue(f.parse_setting("skip_links", "ON"))
        self.assertFalse(f.parse_setting("skip_links", "off"))
        self.assertEqual(f.parse_setting("max_caption_len", "0"), 0)
        self.assertEqual(f.parse_setting("backfill_delay", "5"), 5.0)
        for key, bad in (("skip_links", "maybe"), ("max_caption_len", "-1"), ("max_caption_len", "x"),
                         ("forward_delay", "0.1"), ("backfill_delay", "abc")):
            with self.assertRaises(ValueError, msg=(key, bad)):
                f.parse_setting(key, bad)

    def test_lists(self):
        self.assertEqual(f.parse_setting("skip_words", "VIP, promo"), ["vip", "promo"])
        self.assertEqual(f.parse_setting("skip_words", "+ads -vip", ["vip", "x"]), ["x", "ads"])
        self.assertEqual(f.parse_setting("skip_words", "none", ["a"]), [])
        # a channel id with a minus sign is a value, not a removal
        self.assertEqual(f.parse_setting("sources", "@a -1001234567890"), ["@a", "-1001234567890"])
        self.assertEqual(f.parse_setting("sources", "+@b", ["@a"]), ["@a", "@b"])
        self.assertEqual(f.parse_setting("sources", "-@a", ["@a", "@b"]), ["@b"])


class RuntimeTests(unittest.TestCase):
    def make(self, d, overrides=None):
        defaults = f.env_defaults()
        defaults.update(sources=["@a"], target="@bot")
        rt = f.Runtime(f.FilterConfig(), defaults, overrides or {}, Path(d) / "forwarder_settings.json")
        return rt

    def test_set_persist_reload_and_reset(self):
        with tempfile.TemporaryDirectory() as d:
            async def go():
                rt = self.make(d)
                rt.set("max_caption_len", "500")
                rt.set("skip_words", "spam")
                rt.set("dry_run", "on")
                self.assertEqual(rt.fcfg.max_caption_len, 500)
                self.assertEqual(rt.fcfg.skip_words, ["spam"])
                saved = json.loads((Path(d) / "forwarder_settings.json").read_text())
                self.assertEqual(saved, {"max_caption_len": 500, "skip_words": ["spam"]})   # dry_run is never saved
                rt2 = self.make(d, f.load_overrides(Path(d) / "forwarder_settings.json", rt.defaults))
                self.assertEqual(rt2.v("max_caption_len"), 500)
                self.assertFalse(rt2.v("dry_run"))
                rt2.clear("max_caption_len")
                self.assertEqual(rt2.v("max_caption_len"), 140)
                with self.assertRaises(ValueError):
                    rt2.set("sources", "none")
                with self.assertRaises(ValueError):
                    rt2.set("nope", "1")
            asyncio.run(go())

    def test_bad_saved_values_ignored(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "s.json"
            p.write_text(json.dumps({"max_caption_len": "lots", "bogus": 1, "backfill_delay": 7, "dry_run": True}))
            out = f.load_overrides(p, f.env_defaults())
            self.assertEqual(out, {"backfill_delay": 7.0})


class Misc(unittest.TestCase):
    def test_match_sources(self):
        res = [(None, 1234567890, "Cool Art", "coolart"), (None, 55, "Other", "")]
        self.assertEqual(len(f.match_sources(res, "")), 2)
        self.assertEqual(f.match_sources(res, "@CoolArt")[0][1], 1234567890)
        self.assertEqual(f.match_sources(res, "other")[0][1], 55)
        self.assertEqual(f.match_sources(res, "-1001234567890")[0][1], 1234567890)
        self.assertEqual(f.match_sources(res, "zzz"), [])

    def test_progress_reset_and_control_files(self):
        with tempfile.TemporaryDirectory() as d:
            ps = f.ProgressStore(Path(d) / "s.json")
            ps.advance(1, 10); ps.advance(2, 20)
            self.assertEqual(ps.reset([1]), 1)
            self.assertEqual((f.ProgressStore(Path(d) / "s.json").get(1), f.ProgressStore(Path(d) / "s.json").get(2)), (0, 20))
            self.assertEqual(ps.reset(), 1)
            c = Path(d) / "control"
            f.post_reply(c, 42, "hi")
            f.post_reply(c, 0, "ignored")
            outs = list(c.glob("out-*.json"))
            self.assertEqual(len(outs), 1)
            self.assertEqual(json.loads(outs[0].read_text()), {"chat_id": 42, "text": "hi"})
            (c / "cmd-1.json").write_text('{"cmd": "pause"}')
            (c / "cmd-2.json").write_text("not json")
            got = f.read_commands(c)
            self.assertEqual([bool(x[1]) for x in got], [True, False])


class FakeClient:
    def __init__(self, msgs):
        self.msgs = msgs
        self.forwarded = []

    async def iter_messages(self, ent, **kw):
        order = list(reversed(self.msgs)) if not kw.get("reverse") else list(self.msgs)
        if kw.get("limit"):
            order = order[: kw["limit"]]
        for m in order:
            yield m

    async def forward_messages(self, entity, messages, from_peer, drop_author):
        self.forwarded.append(list(messages))


def msg(i, days_ago, text="ok"):
    return NS(id=i, date=datetime.now(timezone.utc) - timedelta(days=days_ago), raw_text=text, media=object(),
              grouped_id=None, fwd_from=None, entities=[], reply_markup=None, photo=None, document=None)


class Backfill(unittest.TestCase):
    def run_it(self, spec, from_dt=None, to_dt=None, dry=False, cancel_after=None, msgs=None, state=None):
        async def go():
            with tempfile.TemporaryDirectory() as d:
                defaults = f.env_defaults()
                defaults.update(backfill_delay=0.0, forward_delay=0.0)
                rt = f.Runtime(f.FilterConfig(), defaults, {}, Path(d) / "set.json")
                ps = f.ProgressStore(Path(d) / "s.json")
                for k, v in (state or {}).items():
                    ps.advance(k, v)
                client = FakeClient(msgs or [msg(1, 10), msg(2, 5), msg(3, 3, "x" * 500), msg(4, 2), msg(5, 1)])
                orig_forward = client.forward_messages

                async def counted(*a, **k):
                    await orig_forward(*a, **k)
                    if cancel_after and len(client.forwarded) >= cancel_after:
                        rt.cancel = True
                client.forward_messages = counted
                with um.patch.object(f.asyncio, "sleep", side_effect=lambda *_a, **_k: _noop()):
                    totals = await f.run_backfill(client, [(object(), 7, "Src", "src")], object(), "bot", spec, 0, 0,
                                                  from_dt, to_dt, False, rt, ps, dry_run=dry)
                return totals, client.forwarded, ps.get(7)
        return asyncio.run(go())

    def test_all_filters_long_caption(self):
        totals, fwd, ck = self.run_it("all")
        self.assertEqual(fwd, [[1], [2], [4], [5]])
        self.assertEqual((totals["sent"], totals["skipped"]), (4, 1))
        self.assertEqual(ck, 5)                                   # normal backfill moves the checkpoint

    def test_date_window_is_one_off(self):
        now = datetime.now(timezone.utc)
        totals, fwd, ck = self.run_it("all", from_dt=now - timedelta(days=6), to_dt=now - timedelta(days=1, hours=12))
        self.assertEqual(fwd, [[2], [4]])
        self.assertEqual(ck, 0)                                   # checkpoint untouched

    def test_dry_run_forwards_nothing(self):
        totals, fwd, ck = self.run_it("all", dry=True)
        self.assertEqual(fwd, [])
        self.assertEqual(totals["sent"], 4)
        self.assertEqual(ck, 0)

    def test_last_n(self):
        totals, fwd, _ = self.run_it("2")
        self.assertEqual(fwd, [[4], [5]])

    def test_cancel_stops_job(self):
        totals, fwd, _ = self.run_it("all", cancel_after=2)
        self.assertEqual(len(fwd), 2)
        self.assertEqual(totals["cancelled"], 1)


async def _noop():
    return None


if __name__ == "__main__":
    unittest.main()
