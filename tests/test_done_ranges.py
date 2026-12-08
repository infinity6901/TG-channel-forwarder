import asyncio, json, sys, tempfile, unittest
import unittest.mock as um
from datetime import datetime, timedelta, timezone
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import channel_forwarder as f
from test_control import FakeClient, msg, _noop


def run(ps, msgs, spec="all", from_dt=None, to_dt=None, reset=False, dry=False, src=7):
    async def go():
        defaults = f.env_defaults()
        defaults.update(backfill_delay=0.0, forward_delay=0.0)
        rt = f.Runtime(f.FilterConfig(), defaults, {}, ps.path.with_name("set.json"))
        client = FakeClient(msgs)
        with um.patch.object(f.asyncio, "sleep", side_effect=lambda *_a, **_k: _noop()):
            totals = await f.run_backfill(client, [(object(), src, "Src", "src")], object(), "bot", spec, 0, 0,
                                          from_dt, to_dt, reset, rt, ps, dry_run=dry)
        return totals, client.forwarded
    return asyncio.run(go())


def window():
    now = datetime.now(timezone.utc)
    return now - timedelta(days=30), now


class Ranges(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.ps = f.ProgressStore(Path(self.tmp.name) / "s.json")
        self.old = [msg(1, 10), msg(2, 5), msg(4, 2), msg(5, 1)]

    def tearDown(self):
        self.tmp.cleanup()

    def test_finished_channel_is_not_redone_by_a_date_window(self):
        run(self.ps, self.old)                                   # /backfill all, finished
        self.assertTrue(all(self.ps.covered(7, i) for i in range(1, 6)))
        totals, fwd = run(self.ps, self.old, from_dt=window()[0], to_dt=window()[1])
        self.assertEqual(fwd, [])
        self.assertEqual(totals["covered"], 4)

    def test_only_new_posts_go_out_in_a_later_window(self):
        run(self.ps, self.old)
        totals, fwd = run(self.ps, self.old + [msg(6, 1), msg(7, 1)], from_dt=window()[0], to_dt=window()[1])
        self.assertEqual(fwd, [[6], [7]])

    def test_a_window_is_remembered_but_does_not_move_the_checkpoint(self):
        run(self.ps, self.old, from_dt=window()[0], to_dt=window()[1])
        self.assertEqual(self.ps.get(7), 0)
        self.assertTrue(self.ps.covered(7, 4))
        _, fwd = run(self.ps, self.old, from_dt=window()[0], to_dt=window()[1])
        self.assertEqual(fwd, [])                                 # same window twice: nothing repeated

    def test_reset_option_redoes_everything(self):
        run(self.ps, self.old)
        _, fwd = run(self.ps, self.old, reset=True)
        self.assertEqual(len(fwd), 4)

    def test_dry_run_records_nothing(self):
        run(self.ps, self.old, dry=True)
        self.assertFalse(self.ps.covered(7, 1))

    def test_last_n_records_range_but_not_checkpoint(self):
        run(self.ps, self.old, spec="2")
        self.assertEqual(self.ps.get(7), 0)
        self.assertTrue(self.ps.covered(7, 5) and self.ps.covered(7, 4))
        self.assertFalse(self.ps.covered(7, 1))
        _, fwd = run(self.ps, self.old)                           # a later "all" still reaches the older posts
        self.assertEqual(fwd, [[1], [2]])

    def test_other_sources_are_independent(self):
        run(self.ps, self.old, src=7)
        _, fwd = run(self.ps, self.old, from_dt=window()[0], to_dt=window()[1], src=8)
        self.assertEqual(len(fwd), 4)

    def test_persistence_legacy_file_and_reset(self):
        run(self.ps, self.old)
        again = f.ProgressStore(self.ps.path)
        self.assertTrue(again.covered(7, 3) and not again.covered(7, 6))
        legacy = Path(self.tmp.name) / "old.json"
        legacy.write_text(json.dumps({"7": 5}))
        lp = f.ProgressStore(legacy)
        self.assertTrue(lp.covered(7, 3) and not lp.covered(7, 6))
        self.assertEqual(lp.get(7), 5)
        self.assertEqual(lp.reset([7]), 1)
        self.assertFalse(lp.covered(7, 3))
        self.assertEqual(json.loads(legacy.read_text()).get("ranges"), {})

    def test_merge_and_adjacent(self):
        self.ps.cover(1, 1, 5); self.ps.cover(1, 6, 9); self.ps.cover(1, 20, 25); self.ps.cover(1, 8, 21)
        self.assertEqual(self.ps.ranges["1"], [[1, 25]])


if __name__ == "__main__":
    unittest.main()
