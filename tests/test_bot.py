import sqlite3
import unittest
from unittest.mock import AsyncMock, patch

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

    async def test_one_integration_four_own(self):
        await self.subscribe(4)
        await index.run("INSERT INTO ext_tasks(user_id,provider,ext_id,status,from_gate,net_units) "
                        "VALUES(2,'mgram','1','done',1,800)")
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 1.5)

    async def test_maximum_reward(self):
        for i in range(5):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                            "VALUES(2,?,'done',1,10400)", (i,))
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 3)

    async def test_captcha_before_menu_and_task(self):
        tg = User(id=2, first_name="B", is_bot=False)
        self.assertTrue(await index.gate_show(self.bot, tg, 2))
        self.assertIn("Проверка", self.bot.send_message.await_args.args[1])
        message = AsyncMock()
        await index.enter_bot(message, tg)
        message.answer.assert_not_awaited()
        await index.run("UPDATE users SET cap_ok=1,gate_ok=1 WHERE id=2")
        with patch.object(index, "send_task") as task:
            await index.enter_bot(message, tg)
            task.assert_awaited_once()
        self.assertIsInstance(message.answer.await_args_list[0].kwargs["reply_markup"], index.ReplyKeyboardMarkup)

    async def test_seven_sponsors_reduced_notice(self):
        await index.run("UPDATE users SET gate_target=7,username='Example' WHERE id=2")
        await self.subscribe(7)
        await index.finish_gate(self.bot, 2)
        text = self.bot.send_message.await_args.args[1]
        self.assertIn("Реферал попал под подозрение", text)
        self.assertIn("@Example", text)
        self.assertIn("<b>1</b> ⭐", text)
        self.assertIn(index.HELP_LINK, text)

    async def test_seven_mixed_subscriptions(self):
        await index.run("UPDATE users SET gate_target=7 WHERE id=2")
        for i in range(5):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                            "VALUES(2,?,'done',1,6000)", (i,))
        # Два ещё не проверенных внешних предложения остаются обязательными.
        for i in (6, 7):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,link) VALUES(2,?,?)",
                            (i, f"https://t.me/extra{i}"))
            await index.run("INSERT INTO gate_items VALUES(2,'tgrass',?)", (i,))
        self.assertFalse(await index.finish_gate(self.bot, 2))
        await index.run("UPDATE tgrass_tasks SET status='skip' WHERE offer_id IN (6,7)")
        await self.subscribe(2)
        self.assertTrue(await index.finish_gate(self.bot, 2))
        self.assertIn("+3 ⭐", self.bot.send_message.await_args.args[1])
        self.assertEqual((await index.get_user(1))["balance"], 3)

    async def test_exhausted_verified(self):
        await index.run("UPDATE users SET gate_target=7 WHERE id=2")
        await self.subscribe(6)
        await index.finish_gate(self.bot, 2, exhausted=True)
        self.assertEqual((await index.get_user(1))["balance"], 1)

    async def test_empty_gate(self):
        await index.finish_gate(self.bot, 2, exhausted=True)
        self.assertEqual((await index.get_user(1))["balance"], 0)

    async def test_only_shown_tasks_pay(self):
        await index.run("UPDATE users SET gate_target=5,cap_ok=1 WHERE id=2")
        await self.subscribe(4)
        for i, url in enumerate(("sponsor", "sponsor?start=test", "newtask")):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,link,kind) VALUES(2,?,?,'bot')",
                            (i, "https://t.me/" + url))
        gate, duplicate, job = await index.fetchall("SELECT * FROM tgrass_tasks ORDER BY id")
        await index.gate_mark("tgrass", gate, "done", 2)
        await index.finish_gate(self.bot, 2)
        self.assertIn("подписался на спонсоров!", self.bot.send_message.await_args.args[1])
        self.assertIn("+1.5 ⭐", self.bot.send_message.await_args.args[1])
        self.assertIsNone(await index.record_action("tgrass_tasks", duplicate, 2, False))
        async def check():
            return await index._auto_complete(self.bot, 2, "tgrass", "tgrass_tasks", job, "")
        self.assertEqual(await check(), 0)
        self.assertEqual((await index.get_user(2))["balance"], 0)
        with patch.object(index, "next_section_task", return_value=("tgrass", job)):
            await index.send_task(AsyncMock(), 2)
        self.assertEqual(await check(), 1)
        self.assertEqual(await check(), 0)
        self.assertEqual((await index.get_user(2))["balance"], 0.25)

    async def test_old_short_gate_rechecked_once(self):
        await self.subscribe(6)
        await index.run("UPDATE users SET gate_target=7,gate_ok=1,gate_job_goal=2,ref_wait=1,ref_due=0 WHERE id=2")
        await index.run("UPDATE settings SET value='30' WHERE key='schema_v'")
        for _ in range(2):
            await index.init_db()
            await index.pay_pending_refs(self.bot)
        self.assertEqual((await index.get_user(1))["balance"], 1)
        self.bot.send_message.assert_awaited_once()

    async def test_three_integrations_three_own(self):
        await index.run("UPDATE users SET gate_target=7 WHERE id=2")
        await self.subscribe(3)
        for i in range(3):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                            "VALUES(2,?,'done',1,10400)", (i,))
        await index.finish_gate(self.bot, 2, exhausted=True)
        self.assertEqual((await index.get_user(1))["balance"], 1.5)
        self.assertIn("<b>1.5</b> ⭐", self.bot.send_message.await_args.args[1])

    async def test_five_integrations_before_settlement(self):
        for i in range(5):
            await index.run("INSERT INTO ext_tasks(user_id,provider,ext_id,status,from_gate,net_units,mg_payout) "
                            "VALUES(2,'mgram',?,'done',1,0,'verifying')", (str(i),))
        await index.finish_gate(self.bot, 2)
        await index.try_pay_referrer(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 3)
        self.bot.send_message.assert_awaited_once()

    def test_sponsor_break_even(self):
        # 3 × 104 + 3 × 30 = 402 копейки.
        for cost, expected in ((133, 300), (134, 300), (135, 150)):
            with self.subTest(cost=cost):
                self.assertEqual(index.sponsor_bonus_cents(3, 3, cost), expected)
        self.assertEqual(index.sponsor_bonus_cents(4, 1, 155), 150)
        self.assertEqual(index.sponsor_bonus_cents(5, 0, 155), 300)
        self.assertEqual(index.sponsor_bonus_cents(0, 7, 50), 100)

    async def test_configured_star_cost(self):
        await index.run("UPDATE settings SET value='1.48' WHERE key='star_cost'")
        await self.subscribe(1)
        for i in range(4):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate) "
                            "VALUES(2,?,'done',1)", (i,))
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 3)

    async def test_first_menu_then_start_and_earn(self):
        tg = User(id=2, first_name="B", is_bot=False)
        await index.run("UPDATE users SET cap_ok=1 WHERE id=2")
        await self.subscribe(5)
        callback = AsyncMock()
        callback.from_user = tg
        callback.message.reply_markup = None
        message = callback.message
        message.from_user = tg
        job = dict(id=45, provider="mgram", kind="channel", link="https://t.me/example", mg_quote=130)
        with patch.object(index, "next_section_task", return_value=("ext", job)):
            await index.gate_check(callback)
            first = [call.args[0] for call in message.answer.await_args_list]
            self.assertEqual(len(first), 4)
            self.assertIn("Спасибо за подписку!", first[0])
            self.assertIn("3 дней", first[0])
            self.assertEqual(first[1], "⭐")
            self.assertIn("Твоя реферальная ссылка", first[2])
            self.assertIn("Вознаграждение: +0.25", first[3])
            self.assertEqual((await index.get_user(2))["balance"], 0)
            message.answer.reset_mock()
            await index.cmd_start(message, index.CommandObject(command="start"), AsyncMock())
            self.assertEqual([x.args[0] for x in message.answer.await_args_list], first[1:])
            message.answer.reset_mock()
            await index.earn(message, AsyncMock())
            self.assertEqual([x.args[0] for x in message.answer.await_args_list], first[2:])

    async def test_no_tasks_earn(self):
        message = AsyncMock()
        message.from_user = User(id=2, first_name="B", is_bot=False)
        await index.run("UPDATE users SET gate_ok=1 WHERE id=2")
        with patch.object(index, "next_section_task", return_value=(None, None)):
            await index.earn(message, AsyncMock())
        texts = [x.args[0] for x in message.answer.await_args_list]
        self.assertEqual(len(texts), 2)
        self.assertIn("Твоя реферальная ссылка", texts[0])
        self.assertIn("доступных заданий нет", texts[1])

    async def test_referral_layout(self):
        text = await index.ref_text(await index.get_user(1))
        self.assertIn("друзей, отправляй\nеё во все чаты", text)
        self.assertTrue(text.endswith(f"╚ После проверки подписок ты получаешь 3 {index.STAR}"))
        self.assertIn("Приглашено тобой:</b> 1", text)

    async def test_prompt_replaced_and_deleted_after_confirmation(self):
        self.bot.send_message.return_value.message_id = 90
        await index.show_gate_prompt(self.bot, 2, 2, [])
        self.bot.send_message.return_value.message_id = 91
        await index.show_gate_prompt(self.bot, 2, 2, [])
        self.bot.delete_message.assert_awaited_once_with(chat_id=2, message_id=90)
        await index.run("UPDATE users SET cap_ok=1 WHERE id=2")
        c = AsyncMock()
        c.bot = self.bot
        c.from_user = User(id=2, first_name="B", is_bot=False)
        c.message.chat.id = 2
        c.message.message_id = 91
        with patch.object(index, "limited_pending", return_value=[("own", {"url":"https://t.me/channel"})]), \
                patch.object(index, "inspect_gate", return_value=True):
            await index.gate_check(c)
        self.assertEqual(self.bot.delete_message.await_count, 1)
        c.message.edit_text.assert_awaited_once()
        await self.subscribe(5)
        with patch.object(index, "send_task"):
            await index.gate_check(c)
        self.bot.delete_message.assert_awaited_with(chat_id=2, message_id=91)
        self.assertEqual(self.bot.delete_message.await_count, 2)
        self.assertIsNone(await index.fetchone("SELECT * FROM gate_prompt WHERE user_id=2"))

    async def test_background_removes_prompt_and_opens_menu(self):
        await index.run("INSERT INTO gate_prompt VALUES(2,2,31)")
        await self.subscribe(5)
        sent = self.bot.send_message.return_value
        sent.bot = self.bot
        with patch.object(index, "send_task") as task:
            await index.finish_gate(self.bot, 2, background=True)
            task.assert_awaited_once()
        self.bot.delete_message.assert_awaited_once_with(chat_id=2, message_id=31)
        self.assertEqual(sent.answer.await_args_list[0].args[0], "⭐")

    async def test_prompt_delete_fallback(self):
        await index.run("INSERT INTO gate_prompt VALUES(2,2,31)")
        self.bot.delete_message.side_effect = index.TelegramBadRequest(method=None, message="too old")
        await index.clear_gate_prompt(self.bot, 2)
        self.bot.edit_message_text.assert_awaited_once_with(
            "Проверка завершена.", chat_id=2, message_id=31, reply_markup=None)

    async def run_mixed_gate(self, delayed=False, unavailable=False):
        await index.run("UPDATE users SET gate_target=7,cap_ok=1 WHERE id=2")
        tg = User(id=2, first_name="B", is_bot=False)
        self.bot.send_message.return_value.message_id = 70
        missing = (200, {"ok": True, "data": {"user_id": 2, "reason": "no_list"}})
        completed = (200, {"ok": True, "data": {"user_id": 2, "tasks": [
            {"id": i, "type": "channel", "link": f"https://t.me/mgram{i}",
             "status": "completed", "payout": "verifying"} for i in range(1, 4)]}})
        offers = {"offers": [{"offer_id": i, "link": f"https://t.me/tgrass{i}", "type": "channel"}
                             for i in range(1, 5)]}
        calls = 0

        async def check_mgram(*args):
            nonlocal calls
            calls += 1
            return missing if unavailable or (delayed and calls <= 2) else completed

        with patch.object(index, "MGRAM_KEY", "test"), patch.object(index, "TGRASS_KEY", "test"), \
                patch.object(index, "ext_post", side_effect=check_mgram), \
                patch.object(index, "tgrass_offers", return_value=offers), \
                patch.object(index, "tgrass_call", return_value={"status": "subscribed"}), \
                patch.object(index, "gate_own_items", return_value=[]) as own, \
                patch.object(index, "gate_reserve_items", return_value=[]) as reserve, \
                patch.object(index, "send_task"):
            self.assertTrue(await index.gate_show(self.bot, tg, 2))
            own.assert_not_awaited()
            self.assertEqual([src for src, _ in await index.gate_pending(2)], ["tgrass"] * 4)
            c = AsyncMock()
            c.bot, c.from_user = self.bot, tg
            c.message.chat.id, c.message.message_id = 2, 70
            await index.gate_check(c)
            own.assert_not_awaited()
            reserve.assert_not_awaited()
            self.assertEqual((await index.get_user(2))["gate_ok"], 1)
            self.assertEqual((await index.activity(2))["ext"], 4 if unavailable else 7)
            self.assertEqual((await index.get_user(1))["balance"], 1.5 if unavailable else 3)
            self.assertEqual((await index.get_user(2))["balance"], 0)

    async def test_mgram_three_tgrass_four(self):
        await self.run_mixed_gate()

    async def test_delayed_mgram_three_tgrass_four(self):
        await self.run_mixed_gate(delayed=True)

    async def test_unavailable_mgram_four_confirmed(self):
        await self.run_mixed_gate(unavailable=True)

    async def test_old_own_prompts_after_four_integrations(self):
        await index.run("UPDATE users SET gate_target=7,cap_ok=1,op_read=1 WHERE id=2")
        for i in range(4):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate) "
                            "VALUES(2,?,'done',1)", (i,))
        for i in range(1, 4):
            await index.run("INSERT INTO tasks(id,kind,url,chat_id,gate) VALUES(?,'channel',?,?,1)",
                            (i, f"https://t.me/extra{i}", f"@extra{i}"))
            await index.run("INSERT INTO gate_items VALUES(2,'own',?)", (i,))
        self.assertEqual(len(await index.gate_pending(2)), 3)
        await index.check_background_gate(self.bot, 2)
        self.assertEqual((await index.get_user(2))["gate_ok"], 1)
        self.assertEqual(await index.gate_pending(2), [])
        self.assertEqual((await index.activity(2))["own"], 0)

    async def test_three_integrations_still_need_pending_sponsor(self):
        await index.run("UPDATE users SET gate_target=7,cap_ok=1,op_read=1 WHERE id=2")
        for i in range(3):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate) "
                            "VALUES(2,?,'done',1)", (i,))
        await index.run("INSERT INTO tasks(id,kind,url,chat_id,gate) "
                        "VALUES(1,'channel','https://t.me/extra1','@extra1',1)")
        await index.run("INSERT INTO gate_items VALUES(2,'own',1)")
        self.assertEqual(len(await index.limited_pending(2, 7)), 1)
        self.assertFalse(await index.finish_gate(self.bot, 2))
