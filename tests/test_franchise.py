import json
import os
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from aiogram import Bot
from aiogram.types import User

import index
from franchise import HEADER, MY_BOTS


class MemoryStore:
    """Redis adapter for isolated registry and real serialized SQLite snapshots."""

    def __init__(self):
        self.data = {}
        self.groups = {}

    async def __call__(self, cmd, *args, **kwargs):
        if cmd == "PING":
            return "PONG"
        if cmd == "GET":
            return self.data.get(args[0])
        if cmd == "SET":
            self.data[args[0]] = args[1]
            return "OK"
        if cmd == "ZADD":
            self.groups.setdefault(args[0], set()).add(args[2])
            return 1
        if cmd == "ZREVRANGE":
            return sorted(self.groups.get(args[0], ()), reverse=True)[
                args[1] : args[2] + 1
            ]
        if cmd == "EVAL" and args[0] == index._LOAD_LUA:
            return self.data.get(args[2])
        if cmd == "EVAL" and args[0] == index._SAVE_LUA:
            _, _, lock, db, token, blob = args
            if self.data.pop(lock) != token:
                return 0
            if blob:
                self.data[db] = blob
            return 1
        if cmd == "EVAL" and args[0] == index._SPAM_LUA:
            return 0
        raise AssertionError(cmd)


def user(uid, bot=False):
    return {
        "id": uid,
        "first_name": "Test",
        "is_bot": bot,
        "username": f"example{uid}bot",
    }


class FranchiseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.service = f = index.franchise
        self.store = MemoryStore()
        self.enterContext(
            patch.multiple(
                f,
                manager_token="200:test",
                manager_id="200",
                primary_id="100",
                origin="https://example.test",
                operator="10",
                secret="x" * 40,
                shared={
                    "UPSTASH_REDIS_REST_URL": "https://redis.test",
                    "UPSTASH_REDIS_REST_TOKEN": "test",
                    "CRON_SECRET": "test",
                },
                base="test:200",
                redis=self.store,
            )
        )
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "MGRAM_KEY": "primary-only",
                    "ADMIN_IDS": "10",
                    "OWN_BOT_1_TOKEN": "primary-only",
                    "FRANCHISE_301_TGRASS_KEY": "first-only",
                },
            )
        )
        real_load = f.load

        def load(record, token):
            module = real_load(record, token)
            module.redis_cmd = self.store
            return module

        self.enterContext(patch.object(f, "load", side_effect=load))
        self.api = self.enterContext(
            patch.object(Bot, "__call__", autospec=True, side_effect=self.telegram)
        )
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=index.app), base_url=f.origin
        )
        self.addAsyncCleanup(self.client.aclose)
        self.sent = []
        self.webhooks = {}

    async def telegram(self, bot, method, **kwargs):
        op = method.__api_method__
        if op == "getManagedBotToken":
            self.assertEqual(bot.id, 200)
            return f"{method.user_id}:managed"
        if op == "getMe":
            return SimpleNamespace(**user(bot.id, True), can_manage_bots=True)
        if op == "setWebhook":
            self.webhooks[bot.id] = method
            return True
        if op == "sendMessage":
            self.sent.append((bot.id, method))
            return True
        if op == "answerCallbackQuery":
            return True
        raise AssertionError(op)

    async def manager(self, data, update_id=1):
        res = await self.client.post(
            "/api/index?route=franchise/manager",
            headers={HEADER: self.service.secret},
            json={"update_id": update_id, **data},
        )
        self.assertEqual(res.status_code, 200, res.text)

    async def provision(self, bid, uid, event=2):
        await self.manager(
            {"managed_bot": {"user": user(uid), "bot": user(bid, True)}}, event
        )
        return await self.service.find(bid)

    def message(self, uid, text):
        return {
            "message_id": 1,
            "date": 1700000000,
            "from": user(uid),
            "text": text,
            "chat": {"type": "private", "id": uid},
        }

    async def click(self, uid, data):
        await self.manager(
            {
                "callback_query": {
                    "id": "a",
                    "from": user(uid),
                    "chat_instance": "test",
                    "message": self.message(uid, "Menu"),
                    "data": data,
                }
            }
        )

    async def test_setup_and_creation(self):
        res = await self.client.post(
            "/api/franchise/setup",
            headers={"Authorization": "Bearer " + self.service.secret},
        )
        self.assertTrue(res.json()["ok"])
        self.assertIn("managed_bot", self.webhooks[200].allowed_updates)
        await self.manager({"message": self.message(21, "/start")})
        self.assertIsNotNone(
            self.sent[-1][1].reply_markup.keyboard[0][0].request_managed_bot
        )
        record = await self.provision(301, 21)
        self.assertTrue(record["active"])
        self.assertEqual(
            self.webhooks[301].url, "https://example.test/api/franchise/301/updates"
        )
        self.assertEqual(self.webhooks[301].secret_token, record["secret"])
        self.assertNotIn("301:managed", json.dumps(record))
        self.assertIn("TGrass", self.sent[-1][1].text)
        self.assertNotIn("first-only", self.sent[-1][1].text)
        calls = self.api.call_count
        await self.provision(301, 21)
        self.assertEqual(self.api.call_count, calls)

    async def test_independent_databases_and_admins(self):
        r1 = await self.provision(301, 21)
        r2 = await self.provision(302, 22)
        async with (
            self.service.runtime(r1) as first,
            self.service.runtime(r2) as second,
        ):
            self.assertIsNot(first.dp, second.dp)
            self.assertEqual(first.ADMIN_IDS, {21})
            self.assertEqual(second.ADMIN_IDS, {22})
            self.assertEqual(first.TGRASS_KEY, "first-only")
            self.assertFalse(second.TGRASS_KEY or second.MGRAM_KEY or second.RESET_IDS)
            self.assertEqual(first.WD_REQUEST_CHANNEL, "21")
            self.assertNotEqual(first.DB_KEY, second.DB_KEY)
            self.assertNotEqual(first.DB_KEY, index.DB_KEY)
            self.assertFalse(first.RESERVE_SPONSORS)
            self.assertNotIn("a:imp", first.admin_menu()[1].model_dump_json())
            self.assertIn("example301bot", first.ref_link("abc"))
            async with first.db.session(), second.db.session():
                await first.get_or_create_user(User(**user(55)))
                await first.credit(55, 3)
                self.assertIsNone(await second.get_user(55))
        async with self.service.runtime(r1) as fresh:
            async with fresh.db.session():
                self.assertEqual((await fresh.get_user(55))["balance"], 3)
        await self.manager({"message": self.message(21, MY_BOTS)})
        self.assertNotIn("302", self.sent[-1][1].reply_markup.model_dump_json())

    async def test_webhook_and_pause(self):
        record = await self.provision(301, 21)
        route = "/api/index?route=franchise/301/updates"
        self.assertEqual((await self.client.post(route)).status_code, 403)
        payload = {"update_id": 33, "message": self.message(21, "/admin")}
        headers = {HEADER: record["secret"]}
        res = await self.client.post(route, json=payload, headers=headers)
        self.assertEqual(res.status_code, 200)
        self.assertEqual(self.sent[-1][0], 301)
        self.assertIn("Админ-панель", self.sent[-1][1].text)
        await self.click(22, "pause:301")
        self.assertTrue((await self.service.find(301))["active"])
        await self.click(21, "pause:301")
        n = len(self.sent)
        await self.client.post(route, json=payload, headers=headers)
        self.assertEqual(len(self.sent), n)
        await self.click(21, "run:301")
        self.assertTrue((await self.service.find(301))["active"])
        await self.click(10, "pause:301")
        await self.click(21, "run:301")
        self.assertFalse((await self.service.find(301))["active"])

    async def test_owner_change_requires_review(self):
        await self.provision(301, 21)
        record = await self.provision(301, 22, 3)
        self.assertTrue(record["locked"])
        self.assertIsNone(await self.service.active(301))

    async def test_mgram_registration(self):
        with patch.dict(os.environ, {"FRANCHISE_301_MGRAM_KEY": "partner-only"}):
            load = self.service.load.side_effect
            register = AsyncMock(
                return_value=(200, {"ok": True, "data": {"secret": "signature"}})
            )

            def configure(record, token):
                app = load(record, token)
                app.ext_post = register
                return app

            self.service.load.side_effect = configure
            record = await self.provision(301, 21)
            self.assertTrue(record["mgram"])
            self.assertEqual(
                register.await_args.args[2]["url"],
                "https://example.test/api/franchise/301/events/mgram",
            )
            self.assertEqual(
                self.store.data["test:200:db:301:mgram:signature"], "signature"
            )

    async def test_manager_disabled(self):
        with (
            patch.object(self.service, "manager_token", ""),
            patch.object(self.service, "manager_id", ""),
        ):
            res = await self.client.post("/api/franchise/manager", json={})
            self.assertEqual(res.status_code, 503)
            self.assertTrue((await self.client.get("/api/version")).json()["ok"])

    async def test_setup_command_owner_only(self):
        m = AsyncMock()
        m.chat.type = "private"
        m.from_user.id = 21
        await index.franchise_setup(m, AsyncMock())
        self.assertNotIn(200, self.webhooks)
        m.from_user.id = 10
        await index.franchise_setup(m, AsyncMock())
        self.assertIn("https://t.me/example200bot", m.answer.await_args.args[0])
        self.assertEqual(
            self.webhooks[200].url, "https://example.test/api/franchise/manager"
        )

    async def test_main_and_manager_must_differ(self):
        with patch.object(self.service, "primary_id", "200"):
            res = await self.client.post(
                "/api/franchise/setup",
                headers={"Authorization": "Bearer " + self.service.secret},
            )
            self.assertEqual(res.status_code, 503)
            self.assertEqual(self.webhooks, {})

    async def test_initial_failure_recoverable(self):
        with patch.object(self.service, "connect", side_effect=RuntimeError("busy")):
            record = await self.provision(301, 21)
            self.assertFalse(record["active"])
        await self.click(21, "run:301")
        self.assertTrue((await self.service.find(301))["active"])
