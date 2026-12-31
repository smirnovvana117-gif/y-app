import sqlite3
import unittest
from unittest.mock import AsyncMock, patch

import index


class WithdrawalTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        conn = sqlite3.connect(":memory:", isolation_level=None)
        conn.row_factory = sqlite3.Row
        self.addCleanup(conn.close)
        self.enterContext(patch.object(index.db, "conn", conn))
        self.addCleanup(index._SET_CACHE.clear)
        await index.init_db()
        self.admin = next(iter(index.ADMIN_IDS))
        self.bot = AsyncMock()
        await index.run("INSERT INTO users(id,full_name,referrer_id,balance,earned,ref_paid,ref_paid_amount,ref_new_cents) "
                        "VALUES(1,'Owner',NULL,30,30,0,0,0),(2,'Ref',1,20,20,1,3,300),"
                        "(3,'Unpaid',1,0,0,0,0,0),(4,'Other',NULL,0,0,0,0,0)")
        for uid in range(1, 5):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,day,link,task_cents) "
                            "VALUES(?,?,'done',?,?,?,?)", (uid, uid, int(uid != 1), index.today(),
                                                         f"https://t.me/channel{uid}", 25 if uid == 1 else 0))

    def callback(self, data, actor=None):
        c = AsyncMock(data=data, bot=self.bot)
        c.from_user.id = actor or self.admin
        c.message.chat.type = "private"
        return c

    async def open_order(self):
        state = AsyncMock()
        state.get_data.return_value = {"gift": 0, "recipient": "@Owner"}
        with patch.object(index, "send_request") as send:
            await index.wd_yes(self.callback("wd_yes", 1), state)
            send.assert_awaited_once()
        return await index.fetchone("SELECT * FROM withdrawals ORDER BY id DESC LIMIT 1")

    async def leave(self, uid):
        await index.apply_unsub_penalty(self.bot, uid, "link", "tgrass_tasks", "offer_id=?", (uid,))

    async def confirm(self, mode, wid=1):
        preview = self.callback(f"wcancel:{mode}:{wid}")
        await index.wd_cancel_preview(preview)
        button = preview.message.edit_text.await_args.kwargs["reply_markup"].inline_keyboard[0][0]
        return self.callback(button.callback_data)

    async def test_refresh_targets_direct_referrals_and_keeps_order_pending(self):
        await self.open_order()
        await index.run("UPDATE withdrawals SET created_at=datetime('now','-25 hours') WHERE id=1")
        calls = []

        async def service(method, data):
            calls.append(data["tg_user_id"])
            return {"status": "not_subscribed"}

        with patch.object(index, "TGRASS_KEY", "mock"), patch.object(index, "tgrass_call", service):
            refresh = self.callback("wrefresh:1")
            await index.a_wd_view(refresh)
            await index.a_wd_view(refresh)
        self.assertCountEqual(calls, [1, 2, 3])
        order = await index.fetchone("SELECT * FROM withdrawals WHERE id=1")
        self.assertEqual(order["status"], "pending")
        summary = index.withdrawal_stats(index.db.conn, order)
        self.assertEqual((summary["lost"], summary["personal"], summary["fines"], summary["active"]), (2, 1, 2, 3.5))
        self.assertIn("3.5 ⭐", refresh.message.edit_text.await_args.args[0])
        self.assertEqual((await index.get_user(1))["balance"], 11.5)
        self.assertEqual((await index.get_user(4))["balance"], 0)

    async def test_keep_fees_once_and_no_payout_after_refund(self):
        await self.open_order()
        await self.leave(2)
        await self.leave(2)
        c = await self.confirm("keep")
        await index.wd_cancel_confirm(c)
        await index.wd_cancel_confirm(c)
        await index.wd_paid(self.callback("wp:1"))
        owner = await index.get_user(1)
        self.assertEqual((owner["balance"], owner["earned"], owner["withdrawn"]), (27, 27, 0))
        self.assertEqual((await index.get_user(2))["ref_recovered_cents"], 300)
        await self.leave(1)
        order = await index.fetchone("SELECT * FROM withdrawals WHERE id=1")
        self.assertEqual(order["status"], "refunded")
        self.assertEqual(index.withdrawal_stats(index.db.conn, order)["gross"], 3)

    async def test_waive_only_owner_since_opening(self):
        await index.run("INSERT INTO penalty_log(user_id,reason,amount,created_at) VALUES(1,'task',8,?)", (index.now(),))
        await self.open_order()
        await self.leave(2)
        await self.leave(1)
        await index.wd_cancel_confirm(await self.confirm("waive"))
        owner = await index.get_user(1)
        self.assertEqual((owner["balance"], owner["earned"]), (30, 30))
        ref = await index.get_user(2)
        self.assertEqual((ref["balance"], ref["ref_recovered_cents"], ref["ref_penalized"]), (17, 0, 1))
        self.assertEqual((await index.fetchone("SELECT recovered_cents FROM tgrass_tasks WHERE user_id=1"))[0], 0)
        self.assertEqual((await index.fetchone("SELECT COUNT(*) FROM penalty_log WHERE waived_wid=1"))[0], 2)
        self.assertEqual((await index.fetchone("SELECT waived_amount FROM withdrawals"))[0], 3.5)

    async def test_stale_preview_and_overlapping_orders(self):
        await self.open_order()
        await self.open_order()
        old = await self.confirm("waive")
        await self.leave(2)
        await index.wd_cancel_confirm(old)
        self.assertEqual((await index.get_user(1))["balance"], -3)
        first = await self.confirm("waive")
        second = await self.confirm("waive", 2)
        other = self.callback(first.data, 4)
        await index.wd_cancel_confirm(other)
        self.assertEqual((await index.get_user(1))["balance"], -3)
        await index.wd_cancel_confirm(first)
        await index.wd_cancel_confirm(second)
        self.assertEqual((await index.get_user(1))["balance"], 15)
        await index.wd_cancel_confirm(await self.confirm("waive", 2))
        self.assertEqual((await index.get_user(1))["balance"], 30)

    async def test_paid_order_cannot_be_cancelled(self):
        await self.open_order()
        cancel = await self.confirm("keep")
        await index.wd_paid(self.callback("wp:1"))
        await index.wd_cancel_confirm(cancel)
        owner = await index.get_user(1)
        self.assertEqual((owner["balance"], owner["withdrawn"]), (15, 15))

    async def test_mgram_refresh_ignores_next_scheduled_time(self):
        await self.open_order()
        for uid in (2, 4):
            await index.run("INSERT INTO ext_tasks(user_id,provider,ext_id,day,status,mg_payout,from_gate,mg_due) "
                            "VALUES(?,'mgram','1',?,'done','paid',1,9999999999)", (uid, index.today()))
        with patch.object(index, "MGRAM_KEY", "mock"), \
                patch.object(index, "mg_check_batch", return_value={"1": {"status": "refunded"}}) as api:
            await index.check_unsubs(self.bot, budget=1, owner_id=1)
        api.assert_awaited_once()
        self.assertEqual(api.await_args.args[0], 2)
        self.assertEqual((await index.get_user(1))["balance"], 12)
