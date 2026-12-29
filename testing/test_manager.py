import tempfile
import unittest
import mongomock
from manager import Index, report, parse_info, utcnow


class Tests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.c = mongomock.MongoClient(tz_aware=True).db.uploads
        self.i = Index(self.c, self.temp.name+"/test.db")
        self.addCleanup(self.i.db.close)
        self.info = dict(id="abc123", size=33, hash_sha256="a"*64, downloads=7)
        for uid in ["uid1", "uid2"]:
            self.c.insert_one(dict(_id=uid, provider="pixeldrain", pixeldrain_id="abc123",
                                   available=True, size=33, sha256="a"*64, verified_at=utcnow()))
        self.i.sync()

    def apply(self, row):
        self.i.apply(["abc123"], {"abc123":row} if row else {}, 86400)

    def test_aliases(self):
        self.apply(self.info)
        self.assertIn("Downloads 7 ", report(self.i.db, "/stats"))
        for uid in ("uid1","uid2"):
            self.assertIn("/u/abc123", report(self.i.db, "/lookup "+uid))
        self.assertFalse(self.i.batch())

    def test_missing(self):
        self.apply(None)
        self.assertTrue(self.c.find_one()["available"])
        self.apply(None)
        self.assertTrue(self.c.find_one()["available"])
        self.c.update_many({}, {"$set":{"pixel_health.due":0}})
        self.apply(None)
        self.assertFalse(self.c.find_one()["available"])
        self.apply(self.info)
        self.assertTrue(self.c.find_one()["available"])

    def test_invalid(self):
        self.apply(dict(self.info, size=44))
        self.assertNotIn("https", report(self.i.db, "/lookup uid1"))
        self.assertIn("mismatch", report(self.i.db, "/issues"))

    def test_restriction(self):
        self.apply(dict(self.info, can_download=False))
        self.assertTrue(self.c.find_one()["available"])
        self.apply(dict(self.info, abuse_type="blocked"))
        self.assertFalse(self.c.find_one()["available"])

    def test_refresh(self):
        self.c.delete_one({"_id":"uid1"})
        self.i.sync(True)
        self.assertIn("not found", report(self.i.db, "/lookup uid1"))

    def test_bad_api(self):
        for status, body in [(429,{}),(500,{}),(200,[]),(200,{"id":"wrong"}),(404,{})]:
            with self.assertRaises(ValueError):
                parse_info(["abc123"],status,body)
        self.assertEqual(parse_info(["abc123"],404,{"value":"not_found"}),{})
        self.assertEqual(parse_info(["abc123"],200,[self.info]),{"abc123":self.info})

    def test_new_file(self):
        self.c.insert_one(dict(_id="new", provider="pixeldrain", pixeldrain_id="new123",
                               available=True, size=33, sha256="b"*64, verified_at=utcnow()))
        self.i.sync()
        self.assertIn("/u/new123", report(self.i.db, "/lookup new"))


class Access(unittest.IsolatedAsyncioTestCase):
    async def test_private_admin_only(self):
        import asyncio
        from bot import telegram
        from unittest.mock import MagicMock, AsyncMock
        session = MagicMock()
        responses = []
        for result in [{"username":"test"}, [
            dict(update_id=i, message={"chat":{"id":uid,"type":kind},
                 "from":{"id":uid},"text":"/check"})
            for i,(uid,kind) in enumerate([(2,"private"),(1,"group"),(1,"private")])
        ], True]:
            obj = MagicMock()
            obj.__aenter__.return_value.json = AsyncMock(return_value={"ok":True,"result":result})
            responses.append(obj)
        session.post.side_effect = responses + [asyncio.CancelledError()]
        state = {}
        with self.assertRaises(asyncio.CancelledError):
            await telegram(session,"test",{1},None,asyncio.Event(),state)
        self.assertTrue(state["check"])
        calls = [c for c in session.post.call_args_list if c.args[0].endswith("sendMessage")]
        self.assertEqual(len(calls),1)
        self.assertEqual(calls[0].kwargs["json"]["chat_id"],1)
