import sys, tempfile, unittest
from pathlib import Path
from types import SimpleNamespace as NS
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import channel_forwarder as f


def msg(text="", media=True, gid=None, fwd=None, buttons=()):
    rm = NS(rows=[NS(buttons=[NS(text=t, url=u) for t, u in buttons])]) if buttons else None
    return NS(raw_text=text, media=object() if media else None, grouped_id=gid, fwd_from=fwd, entities=[], reply_markup=rm, photo=None, document=None)


class Links(unittest.TestCase):
    def test_domain_matching(self):
        al = ["pixiv.net", "@friend", "t.me/mychan"]
        ok = lambda u: f._is_allowed_link(u, "me", 1234567890, al)
        self.assertTrue(ok("https://www.pixiv.net/artworks/1"))
        self.assertFalse(ok("https://evilpixiv.net/x"))
        self.assertFalse(ok("https://pixiv.net.evil.com/x"))
        self.assertTrue(ok("@friend"))
        self.assertTrue(ok("https://t.me/mychan/5"))
        self.assertTrue(ok("@me"))
        self.assertFalse(ok("https://spam.com"))

    def test_own_channel_id_forms(self):
        self.assertTrue(f._is_allowed_link("https://t.me/c/1234567890/5", "", -1001234567890, []))
        self.assertEqual(f._bare_channel_id(-1001234567890), f._bare_channel_id(1234567890))


class Evaluate(unittest.TestCase):
    def test_rules(self):
        c = f.FilterConfig()
        self.assertEqual(f.evaluate_post([msg("nice")], c)[0], True)
        self.assertEqual(f.evaluate_post([msg("x", media=False)], c)[1], "no_media")
        self.assertEqual(f.evaluate_post([msg("x", fwd=object())], c)[1], "forwarded_promo")
        self.assertTrue(f.evaluate_post([msg("join https://spam.com")], c)[1].startswith("external_link"))
        self.assertTrue(f.evaluate_post([msg("x" * 200)], c)[1].startswith("caption_too_long"))
        self.assertTrue(f.evaluate_post([msg("ok", buttons=[("go", "https://spam.com")])], c)[1].startswith("inline_button_link"))
        self.assertEqual(f.evaluate_post([], c), (False, "empty"))

    def test_grouping(self):
        a, b, c, d = msg(gid=1), msg(gid=1), msg(), msg(gid=2)
        self.assertEqual([len(x) for x in f.group_messages_chronologically([a, b, c, d])], [2, 1, 1])


class Progress(unittest.TestCase):
    def test_persist_and_monotonic(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "s.json"
            s = f.ProgressStore(p)
            s.advance(5, 10); s.advance(5, 7)
            self.assertEqual(f.ProgressStore(p).get(5), 10)


if __name__ == "__main__":
    unittest.main()
