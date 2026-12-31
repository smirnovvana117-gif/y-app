import sqlite3
import unittest
from unittest.mock import AsyncMock

from aiogram.types import User
from httpx import ASGITransport, AsyncClient

import index
from api.index import app


class BotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        conn = sqlite3.connect(":memory:", isolation_level=None)
        conn.row_factory = sqlite3.Row
        index.db.conn = conn
        self.addCleanup(conn.close)
        self.addCleanup(setattr, index.db, "conn", None)
        self.addCleanup(index._SET_CACHE.clear)
        await index.init_db()
        self.bot = AsyncMock()
        parent, _ = await index.get_or_create_user(User(id=1, first_name="A", is_bot=False))
        await index.get_or_create_user(User(id=2, first_name="B", is_bot=False), parent["ref_code"])
        await index.run("UPDATE users SET gate_target=5 WHERE id=2")

    async def subscribe(self, count):
        for i in range(count):
            await index.gate_mark("own", {"kind": "channel", "id": i+1}, "done", 2)

    async def test_full_gate_once(self):
        await self.subscribe(5)
        self.assertTrue(await index.finish_gate(self.bot, 2))
        await index.try_pay_referrer(self.bot, 2)
        parent = await index.get_user(1)
        self.assertEqual((parent["balance"], parent["earned"]), (1, 1))
        self.assertEqual((await index.get_user(2))["ref_paid"], 1)
        self.bot.send_message.assert_awaited_once()
        self.assertEqual(self.bot.send_message.await_args.args[0], 1)

    async def test_incomplete(self):
        await self.subscribe(4)
        self.assertFalse(await index.finish_gate(self.bot, 2))
        self.assertEqual((await index.get_user(1))["balance"], 0)

    async def test_routes_and_profile(self):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/api/index?route=version")
            self.assertEqual(response.json(), {"ok": True, "version": index.BUILD_TAG})
            self.assertEqual((await client.get("/missing")).status_code, 404)
        self.assertEqual((await index.profile_text(1)).count("Ваш профиль"), 1)

    async def test_old_waiting_referral(self):
        await self.subscribe(5)
        await index.run("UPDATE users SET gate_ok=1, ref_wait=1, ref_due=0 WHERE id=2")
        await index.run("UPDATE settings SET value='29' WHERE key='schema_v'")
        await index.init_db()
        await index.pay_pending_refs(self.bot)
        await index.pay_pending_refs(self.bot)
        self.assertEqual((await index.get_user(1))["balance"], 1)

    async def test_penalty_blocks_payment(self):
        await self.subscribe(5)
        await index.run("UPDATE users SET ref_penalized=1 WHERE id=2")
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 0)

    async def test_profitable_gate_respects_custom_cap(self):
        await index.run("UPDATE users SET ref_reward_custom=1.5 WHERE id=1")
        for i in range(5):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                            "VALUES(2,?,'done',1,10400)", (i,))
        await index.finish_gate(self.bot, 2, background=True)
        self.assertEqual((await index.get_user(1))["balance"], 1.5)

    async def test_unknown_rewrite(self):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/api/index?route=missing")
            self.assertEqual(response.status_code, 404)

    async def test_seven_required(self):
        await index.run("UPDATE users SET gate_target=7 WHERE id=2")
        await self.subscribe(5)
        self.assertFalse(await index.finish_gate(self.bot, 2))
        await self.subscribe(7)
        self.assertTrue(await index.finish_gate(self.bot, 2))
        self.assertEqual((await index.get_user(1))["balance"], 1)

    async def test_failed_notification_does_not_repeat_credit(self):
        self.bot.send_message.side_effect = TimeoutError
        await self.subscribe(5)
        await index.finish_gate(self.bot, 2)
        await index.try_pay_referrer(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 1)
        notice = await index.fetchone("SELECT * FROM notices WHERE recipient=1")
        self.assertEqual(notice["attempts"], 1)

    async def test_low_revenue(self):
        await self.subscribe(4)
        await index.run("INSERT INTO ext_tasks(user_id,provider,ext_id,status,from_gate,net_units) "
                        "VALUES(2,'mgram','1','done',1,800)")
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 1)

    async def test_maximum_reward(self):
        for i in range(5):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                            "VALUES(2,?,'done',1,10400)", (i,))
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 3)
