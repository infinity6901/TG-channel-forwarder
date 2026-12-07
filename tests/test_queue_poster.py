import sys, tempfile, unittest
from pathlib import Path
from unittest import mock
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import queue_poster_bot as q


def media(n, t="photo"):
    return {"type": t, "file_id": f"f{n}", "file_unique_id": f"u{n}"}


class Helpers(unittest.TestCase):
    def test_quiet_hours(self):
        self.assertEqual(q.parse_quiet_hours("23:30-07:00"), (1410, 420))
        for bad in ("", "abc", "25:00-07:00", "10:00-10:00", "10-11"):
            self.assertIsNone(q.parse_quiet_hours(bad), bad)

    def test_caption(self):
        self.assertEqual(q.build_caption("hi #a #A", ["#a"], "tags", "b"), "#a #b")
        self.assertEqual(q.build_caption("hello", [], "full", "#x"), "hello\n#x")
        self.assertEqual(q.build_caption("hello", [], "none", ""), "")

    def test_extract(self):
        self.assertEqual(q.extract_media_item({"photo": [{"file_id": "a", "file_unique_id": "ua"}, {"file_id": "b", "file_unique_id": "ub"}]})["file_id"], "b")
        self.assertIsNone(q.extract_media_item({"text": "x"}))
        self.assertEqual(q.extract_origin_key({"forward_origin": {"type": "channel", "chat": {"id": -1}, "message_id": 5}}), "orig:-1:5")

    def test_plan_sends_splits_documents(self):
        groups = q.plan_sends([media(1), media(2, "document"), media(3, "video")])
        self.assertEqual([[m["type"] for m in g] for g in groups], [["photo", "video"], ["document"]])
        self.assertTrue(all(len(g) <= 10 for g in q.plan_sends([media(i) for i in range(25)])))


class DB(unittest.TestCase):
    def setUp(self):
        self.db = q.QueueDB(Path(":memory:"))

    def test_dedupe_and_clear_frees_keys(self):
        self.assertTrue(self.db.enqueue([media(1)], [1], "c")[0])
        self.assertFalse(self.db.enqueue([media(1)], [2], "c")[0])
        self.assertEqual(self.db.clear_queued(), 1)
        self.assertTrue(self.db.enqueue([media(1)], [3], "c")[0])

    def test_claim_is_exclusive_and_retry(self):
        self.db.enqueue([media(1)], [1])
        a = self.db.claim_random(1)
        self.assertEqual(len(a), 1)
        self.assertEqual(self.db.claim_random(1), [])
        self.db.mark_failed(a[0]["id"])
        self.assertEqual(self.db.requeue_failed(), 1)
        self.assertEqual(len(self.db.claim_random(1)), 1)

    def test_posting_reset_on_restart(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "q.db"
            db = q.QueueDB(p)
            db.enqueue([media(1)], [1])
            db.claim_random(1)
            db.close()
            db2 = q.QueueDB(p)
            self.assertEqual(len(db2.claim_random(1)), 1)


class Publish(unittest.TestCase):
    def setUp(self):
        self.db = q.QueueDB(Path(":memory:"))
        with mock.patch.dict("os.environ", {"TELEGRAM_BOT_TOKEN": "t", "TELEGRAM_CHAT_ID": "1", "ADMIN_USER_ID": "9"}):
            self.cfg = q.Config()
        self.db.enqueue([media(1), media(2)], [1], "#x")

    def test_success(self):
        row = self.db.claim_random(1)[0]
        with mock.patch.object(q, "tg_call") as t:
            self.assertTrue(q.publish_item(self.cfg, self.db, row))
        self.assertEqual(t.call_args[0][1], "sendMediaGroup")
        self.assertEqual(self.db.stats()["posted"], 1)

    def test_transient_error_keeps_queued(self):
        row = self.db.claim_random(1)[0]
        with mock.patch.object(q, "tg_call", side_effect=q.TelegramError(0, "m", "net")):
            self.assertFalse(q.publish_item(self.cfg, self.db, row))
        self.assertEqual(self.db.stats()["queued"], 1)

    def test_permanent_error_fails(self):
        row = self.db.claim_random(1)[0]
        with mock.patch.object(q, "tg_call", side_effect=q.TelegramError(400, "m", "bad file_id")):
            self.assertFalse(q.publish_item(self.cfg, self.db, row))
        self.assertEqual(self.db.stats()["failed"], 1)


if __name__ == "__main__":
    unittest.main()
