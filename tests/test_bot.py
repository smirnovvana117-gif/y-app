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
        self.enterContext(patch.object(index, "BOT_TOKEN", ""))
        self.bot = AsyncMock()
        parent, _ = await index.get_or_create_user(User(id=1, first_name="A", is_bot=False))
        await index.get_or_create_user(User(id=2, first_name="B", is_bot=False), parent["ref_code"])
        await index.run("UPDATE users SET gate_target=5 WHERE id=2")

    async def subscribe(self, count):
        for i in range(count):
            await index.gate_mark("own", {"kind": "channel", "id": i+1}, "done", 2)

    async def test_full_gate_once(self):
        await index.run("UPDATE users SET premium=1 WHERE id=2")
        await self.subscribe(5)
        self.assertTrue(await index.finish_gate(self.bot, 2))
        await index.try_pay_referrer(self.bot, 2)
        parent = await index.get_user(1)
        self.assertEqual((parent["balance"], parent["earned"]), (3, 3))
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
        await index.run("UPDATE users SET premium=1, gate_ok=1, ref_wait=1, ref_due=0 WHERE id=2")
        await index.run("UPDATE settings SET value='29' WHERE key='schema_v'")
        await index.init_db()
        await index.pay_pending_refs(self.bot)
        await index.pay_pending_refs(self.bot)
        self.assertEqual((await index.get_user(1))["balance"], 3)

    async def test_upgrade_v31_preserves_balances_and_old_payout(self):
        await index.run("UPDATE users SET balance=1.5,earned=1.5 WHERE id=1")
        await index.run("UPDATE users SET gate_ok=1,ref_paid=1,ref_paid_amount=1.5,ref_new_cents=150 WHERE id=2")
        await index.run("UPDATE settings SET value='31' WHERE key='schema_v'")
        for column in ("profile_bonus", "policy_at", "policy_prompt"):
            await index.run(f"ALTER TABLE users DROP COLUMN {column}")
        await index.init_db()
        await index.init_db()
        await index.try_pay_referrer(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 1.5)
        user = await index.get_user(2)
        self.assertEqual(user["ref_new_cents"], 150)
        self.assertIsNone(user["policy_at"])
        self.assertIsNone(user["policy_prompt"])
        self.assertIsNone(user["profile_bonus"])
        self.bot.send_message.assert_not_awaited()

    async def test_admin_reports(self):
        for view in (index.book_view, index.simple_economy):
            text, _ = await view("all")
            self.assertNotIn("прогноз", text.lower())
        text, _ = await index.user_card(2)
        self.assertIn(index.BONUS_RULE, text)
        text, _ = await index.settings_view()
        self.assertIn(index.BONUS_RULE, text)
        c = AsyncMock(data="a:uref:1:0")
        with patch.object(index, "edit") as edit:
            await index.a_user_refs(c)
            self.assertIn("Доход от обязательных подписок", edit.await_args.args[1])

    async def test_penalty_blocks_payment(self):
        await self.subscribe(5)
        await index.run("UPDATE users SET premium=1, ref_penalized=1 WHERE id=2")
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 0)

    async def test_fixed_bonus_ignores_legacy_cap(self):
        await index.run("UPDATE users SET ref_reward_custom=1.5 WHERE id=1")
        for i in range(5):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                            "VALUES(2,?,'done',1,10400)", (i,))
        await index.finish_gate(self.bot, 2, background=True)
        self.assertEqual((await index.get_user(1))["balance"], 3)

    async def test_unknown_rewrite(self):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/api/index?route=missing")
            self.assertEqual(response.status_code, 404)

    async def test_old_seven_slot_gate_finishes_at_five(self):
        await index.run("UPDATE users SET gate_target=7 WHERE id=2")
        await self.subscribe(5)
        self.assertTrue(await index.finish_gate(self.bot, 2))
        self.assertEqual((await index.get_user(2))["gate_target"], 5)
        self.assertEqual((await index.get_user(1))["balance"], 0)

    async def test_upgrade_v33_caps_unfinished_gate_and_updates_default_cost(self):
        await index.run("UPDATE settings SET value='33' WHERE key='schema_v'")
        await index.run("UPDATE settings SET value='1.55' WHERE key='star_cost'")
        await index.run("UPDATE users SET gate_target=7,gate_ok=(id=1)")
        await index.init_db()
        self.assertEqual((await index.get_user(1))["gate_target"], 7)
        self.assertEqual((await index.get_user(2))["gate_target"], 5)
        self.assertEqual((await index.pricing())[0] * index.REF_BONUS_CENTS, 45000)
        await index.run("UPDATE settings SET value='1.48' WHERE key='star_cost'")
        await index.init_db()
        self.assertEqual((await index.pricing())[0], 148)

    async def test_trim_pending_to_five_total(self):
        await self.subscribe(3)
        for i in range(1, 5):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,link) VALUES(2,?,?)",
                            (i, f"https://t.me/extra{i}"))
            await index.run("INSERT INTO gate_items VALUES(2,'tgrass',?)", (i,))
        self.assertEqual(len(await index.limited_pending(2, 7)), 2)
        self.assertEqual(len(await index.gate_pending(2)), 2)

    async def test_failed_notification_does_not_repeat_credit(self):
        await index.run("UPDATE users SET premium=1 WHERE id=2")
        self.bot.send_message.side_effect = TimeoutError
        await self.subscribe(5)
        await index.finish_gate(self.bot, 2)
        await index.try_pay_referrer(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 3)
        notice = await index.fetchone("SELECT * FROM notices WHERE recipient=1")
        self.assertEqual(notice["attempts"], 1)

    async def test_one_integration_four_own(self):
        await index.run("UPDATE users SET username='Example' WHERE id=2")
        await self.subscribe(4)
        await index.run("INSERT INTO ext_tasks(user_id,provider,ext_id,status,from_gate,net_units,mg_payout) "
                        "VALUES(2,'mgram','1','done',1,800,'paid')")
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 0)
        await index.try_pay_referrer(self.bot, 2)
        self.bot.send_message.assert_awaited_once()
        recipient, message = self.bot.send_message.await_args.args
        self.assertEqual(recipient, 1)
        self.assertIn("Ваш реферал попал под подозрение", message)
        self.assertIn("@Example", message)
        self.assertIn(f'<a href="{index.HELP_LINK}">напишите в поддержку</a>', message)

    async def test_four_issued_including_unavailable_no_warning(self):
        for i in range(4):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                            "VALUES(2,?,?,1,0)", (i, "done" if i < 3 else "skip"))
        await self.subscribe(2)
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(2))["gate_ext_issued"], 4)
        self.assertEqual((await index.get_user(1))["balance"], 0)
        self.bot.send_message.assert_not_awaited()

    async def test_no_warning_during_verification_or_after_qualifying_payment(self):
        await self.subscribe(4)
        await index.run("INSERT INTO ext_tasks(user_id,provider,ext_id,status,from_gate,net_units,mg_payout) "
                        "VALUES(2,'mgram','1','done',1,0,'verifying')")
        await index.finish_gate(self.bot, 2)
        self.bot.send_message.assert_not_awaited()
        rows = await index.fetchall("SELECT * FROM ext_tasks")
        with patch.object(index, "mg_check_batch", return_value={
            "1": {"status": "completed", "payout": "paid", "earned": "1.30"}
        }):
            await index.mg_settle(self.bot, 2, rows)
        self.bot.send_message.assert_awaited_once()
        self.assertIn("+3 ⭐", self.bot.send_message.await_args.args[1])
        self.assertNotIn("подозрение", self.bot.send_message.await_args.args[1])

    async def test_warning_after_three_integrations_declined_and_two_own(self):
        await self.subscribe(2)
        for i in range(3):
            await index.run("INSERT INTO ext_tasks(user_id,provider,ext_id,status,from_gate,net_units,mg_payout) "
                            "VALUES(2,'mgram',?,'done',1,0,'verifying')", (str(i),))
        await index.finish_gate(self.bot, 2)
        self.bot.send_message.assert_not_awaited()
        rows = await index.fetchall("SELECT * FROM ext_tasks")
        answers = {str(i): {"status": "completed", "payout": "none"} for i in range(3)}
        with patch.object(index, "mg_check_batch", return_value=answers):
            await index.mg_settle(self.bot, 2, rows)
            await index.mg_settle(self.bot, 2, rows)
        self.bot.send_message.assert_awaited_once()
        self.assertIn("попал под подозрение", self.bot.send_message.await_args.args[1])
        self.assertEqual((await index.get_user(1))["balance"], 0)

    async def test_failed_warning_is_cancelled_if_bonus_arrives(self):
        self.bot.send_message.side_effect = TimeoutError
        await self.subscribe(5)
        await index.finish_gate(self.bot, 2)
        await index.try_pay_referrer(self.bot, 2)
        self.assertEqual((await index.fetchone("SELECT COUNT(*) FROM notices WHERE ref=2"))[0], 1)
        self.bot.send_message.side_effect = None
        await index.run("UPDATE users SET premium=1 WHERE id=2")
        await index.try_pay_referrer(self.bot, 2)
        await index.run("UPDATE notices SET due=0")
        await index.retry_notices(self.bot)
        self.assertEqual(self.bot.send_message.await_count, 2)
        self.assertIn("+3 ⭐", self.bot.send_message.await_args.args[1])
        self.assertIsNone(await index.fetchone("SELECT * FROM notices"))

    async def test_five_offers_economics(self):
        for i in range(5):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,link) VALUES(2,?,?)",
                            (i, f"https://t.me/offer{i}"))
        for row in await index.fetchall("SELECT * FROM tgrass_tasks"):
            await index.gate_mark("tgrass", row, "done", 2)
        await index.finish_gate(self.bot, 2)
        d = await index.book_data("all")
        self.assertEqual((d["gross"], d["net"], d["expense"], d["result"]), (65000, 52000, 45000, 7000))
        self.assertEqual((await index.get_user(1))["balance"], 3)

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
        await index.run("UPDATE users SET cap_ok=1,gate_ok=1,policy_at=CURRENT_TIMESTAMP WHERE id=2")
        with patch.object(index, "send_task") as task:
            await index.enter_bot(message, tg)
            task.assert_awaited_once()
        self.assertIsInstance(message.answer.await_args_list[0].kwargs["reply_markup"], index.ReplyKeyboardMarkup)

    async def test_five_sponsors_single_notice(self):
        await index.run("UPDATE users SET gate_target=5,username='Example' WHERE id=2")
        await self.subscribe(4)
        await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                        "VALUES(2,1,'done',1,10000)")
        await index.finish_gate(self.bot, 2)
        self.bot.send_message.assert_awaited_once_with(
            1, "✅ Пользователь @Example подписался на спонсоров!\n\nНачислено: <b>+3 ⭐</b>")

    async def test_no_sixth_or_seventh_after_five_confirmations(self):
        await index.run("UPDATE users SET gate_target=7 WHERE id=2")
        for i in range(5):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                            "VALUES(2,?,'done',1,6000)", (i,))
        for i in (6, 7):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,link) VALUES(2,?,?)",
                            (i, f"https://t.me/extra{i}"))
            await index.run("INSERT INTO gate_items VALUES(2,'tgrass',?)", (i,))
        self.assertTrue(await index.finish_gate(self.bot, 2))
        self.assertEqual(await index.gate_pending(2), [])
        self.assertIn("+3 ⭐", self.bot.send_message.await_args.args[1])
        self.assertEqual((await index.get_user(1))["balance"], 3)

    async def test_exhausted_verified(self):
        await index.run("UPDATE users SET gate_target=7 WHERE id=2")
        await self.subscribe(3)
        await index.finish_gate(self.bot, 2, exhausted=True)
        self.assertEqual((await index.get_user(1))["balance"], 0)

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
        self.assertIn("+3 ⭐", self.bot.send_message.await_args.args[1])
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
        await index.run("UPDATE users SET gate_target=7,gate_ok=1,premium=1,gate_job_goal=2,ref_wait=1,ref_due=0 WHERE id=2")
        await index.run("UPDATE settings SET value='30' WHERE key='schema_v'")
        for _ in range(2):
            await index.init_db()
            await index.pay_pending_refs(self.bot)
        self.assertEqual((await index.get_user(1))["balance"], 3)
        self.bot.send_message.assert_awaited_once()

    async def test_three_integrations_two_own(self):
        await index.run("UPDATE users SET gate_target=7 WHERE id=2")
        await self.subscribe(2)
        for i in range(3):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                            "VALUES(2,?,'done',1,10400)", (i,))
        await index.finish_gate(self.bot, 2, exhausted=True)
        self.assertEqual((await index.get_user(1))["balance"], 3)
        self.assertIn("<b>+3 ⭐</b>", self.bot.send_message.await_args.args[1])

    async def test_mgram_paid_after_verification(self):
        for i in range(5):
            await index.run("INSERT INTO ext_tasks(user_id,provider,ext_id,status,from_gate,net_units,mg_payout) "
                            "VALUES(2,'mgram',?,'done',1,0,'verifying')", (str(i),))
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 0)
        self.bot.send_message.assert_not_awaited()
        rows = await index.fetchall("SELECT * FROM ext_tasks")
        answers = {"0": {"status": "completed", "payout": "paid", "earned": "1.25"}}
        with patch.object(index, "mg_check_batch", return_value=answers):
            await index.mg_settle(self.bot, 2, rows)
            await index.mg_settle(self.bot, 2, rows)
        self.assertEqual(await index.gate_revenue(2), 10000)
        self.assertEqual((await index.get_user(1))["balance"], 3)
        self.bot.send_message.assert_awaited_once()

    async def test_threshold_ignores_own_tasks_refunds_and_unpaid(self):
        await index.run("INSERT INTO tasks(id,kind,url,gate) VALUES(1,'bot','https://t.me/own',1)")
        await index.run("INSERT INTO user_tasks(user_id,task_id,status,from_gate,own_check) "
                        "VALUES(2,1,'done',1,1)")
        await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units,penalized) "
                        "VALUES(2,1,'done',1,9999,0),(2,2,'done',1,11000,1),(2,3,'done',0,12000,0)")
        for i, flag in enumerate(("none", "refunded", "verifying")):
            await index.run("INSERT INTO ext_tasks(user_id,provider,ext_id,status,from_gate,net_units,mg_payout) "
                            "VALUES(2,'mgram',?,'done',1,15000,?)", (str(i), flag))
        await index.finish_gate(self.bot, 2, exhausted=True)
        self.assertEqual(await index.gate_revenue(2), 9999)
        self.assertEqual((await index.book_data("all"))["net"], 21999)
        self.assertEqual((await index.get_user(1))["balance"], 0)
        self.bot.send_message.assert_not_awaited()
        await index.run("UPDATE tgrass_tasks SET net_units=10000 WHERE offer_id=1")
        await index.try_pay_referrer(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 3)

    async def test_empty_gate_premium(self):
        await index.run("UPDATE users SET premium=1 WHERE id=2")
        await index.try_pay_referrer(self.bot, 2)
        self.bot.send_message.assert_not_awaited()
        await index.finish_gate(self.bot, 2, exhausted=True)
        self.assertEqual((await index.get_user(1))["balance"], 3)

    async def test_telegram_profiles_without_subscriptions(self):
        for uid, (chat, gifts, expected, target) in enumerate((
            ({"rating": {"level": 2}}, [], 3, 5),
            ({}, [{"type": "unique"}], 3, 5),
            ({"unique_gift_colors": {"model_custom_emoji_id": "1"}}, [], 3, 5),
            ({"rating": {"level": 1}}, [{"type": "regular"}], 0, 5),
            (None, [], 0, 5),
        ), start=3):
            tg = User(id=uid, first_name="User", is_bot=False)
            parent = await index.get_user(1)
            await index.get_or_create_user(tg, parent["ref_code"])

            async def telegram(url, headers, data, chat=chat, gifts=gifts):
                result = chat if url.endswith("/getChat") else {"gifts": gifts}
                return 200, {"ok": True, "result": result}

            with patch.object(index, "BOT_TOKEN", "mock"), patch.object(index, "ext_post", side_effect=telegram):
                self.assertEqual(await index.gate_limit(uid), target)
                self.assertTrue(await index.finish_gate(self.bot, uid, exhausted=True))
            self.assertEqual((await index.get_user(1))["balance"] - parent["balance"], expected)

    async def test_no_projected_income_for_unknown_rates(self):
        await index.run("UPDATE settings SET value='1.48' WHERE key='star_cost'")
        await self.subscribe(1)
        for i in range(4):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate) "
                            "VALUES(2,?,'done',1)", (i,))
        await index.finish_gate(self.bot, 2)
        self.assertEqual((await index.get_user(1))["balance"], 0)

    async def test_first_menu_then_start_and_earn(self):
        tg = User(id=2, first_name="B", is_bot=False)
        await index.run("UPDATE users SET cap_ok=1 WHERE id=2")
        await self.subscribe(5)
        callback = AsyncMock()
        callback.from_user = tg
        callback.message.reply_markup = None
        message = callback.message
        message.from_user = tg
        message.chat.id = 2
        message.answer.return_value.message_id = 88
        job = dict(id=45, provider="mgram", kind="channel", link="https://t.me/example", mg_quote=130)
        with patch.object(index, "next_section_task", return_value=("ext", job)):
            await index.gate_check(callback)
            initial = message.answer.await_args_list
            self.assertEqual(len(initial), 2)
            self.assertEqual(initial[1].args[0], index.POLICY_TEXT)
            self.assertIn(index.POLICY_URL, initial[1].args[0])
            button = initial[1].kwargs["reply_markup"].inline_keyboard[0][0]
            self.assertEqual(button.text, "✅ Принимаю и согласен")
            self.assertEqual(button.callback_data, "gate:accept")
            message.message_id = 88
            await index.accept_policy(callback, AsyncMock())
            await index.accept_policy(callback, AsyncMock())
            self.assertTrue((await index.get_user(2))["policy_at"])
            first = [call.args[0] for call in message.answer.await_args_list if call.args[0] != index.POLICY_TEXT]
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
        c.message.answer.return_value.message_id = 92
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

    async def test_background_removes_prompt_and_waits_for_policy(self):
        await index.run("INSERT INTO gate_prompt VALUES(2,2,31)")
        await self.subscribe(5)
        sent = self.bot.send_message.return_value
        sent.bot = self.bot
        sent.chat.id = 2
        sent.answer.return_value.message_id = 32
        with patch.object(index, "send_task") as task:
            await index.finish_gate(self.bot, 2, background=True)
            task.assert_not_awaited()
        self.bot.delete_message.assert_awaited_once_with(chat_id=2, message_id=31)
        self.assertEqual(sent.answer.await_args_list[0].args[0], index.POLICY_TEXT)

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
                patch.object(index, "gate_reserve_items", return_value=[]) as reserve, \
                patch.object(index, "check_task", return_value=True) as own, \
                patch.object(index, "send_task"):
            await index.run("INSERT INTO tasks(id,kind,url,chat_id,gate) "
                            "VALUES(1,'channel','https://t.me/extra1','@extra1',1)")
            self.assertTrue(await index.gate_show(self.bot, tg, 2))
            expected = ["tgrass"] * 4 + ["own"] if delayed or unavailable else ["tgrass"] * 2
            self.assertEqual([src for src, _ in await index.gate_pending(2)], expected)
            c = AsyncMock()
            c.bot, c.from_user = self.bot, tg
            c.message.chat.id, c.message.message_id = 2, 70
            c.message.answer.return_value.message_id = 71
            await index.gate_check(c)
            self.assertEqual(own.await_count, int(unavailable))
            reserve.assert_not_awaited()
            self.assertEqual((await index.get_user(2))["gate_ok"], 1)
            activity = await index.activity(2)
            self.assertEqual(activity["ext"], 4 if unavailable else 5)
            self.assertEqual(activity["own"], int(unavailable))
            self.assertEqual((await index.get_user(1))["balance"], 3)
            self.assertEqual((await index.get_user(2))["balance"], 0)

    async def test_mgram_three_tgrass_four(self):
        await self.run_mixed_gate()

    async def test_late_mgram_only_fills_remaining_slot(self):
        for i in range(4):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate,net_units) "
                            "VALUES(2,?,'done',1,10400)", (i,))
        tasks = [dict(id=i, type="channel", link=f"https://t.me/offer{i}",
                      status="completed", payout="paid", earned="1.30") for i in range(1, 4)]
        result = (200, {"ok": True, "data": {"user_id": 2, "tasks": tasks}})
        with patch.object(index, "MGRAM_KEY", "test"), patch.object(index, "ext_post", return_value=result):
            self.assertTrue(await index.finish_gate(self.bot, 2))
        self.assertEqual((await index.activity(2))["ext"], 5)
        self.assertEqual(await index.gate_revenue(2), 52000)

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
        with patch.object(index, "check_task", return_value=False):
            await index.check_background_gate(self.bot, 2)
        self.assertEqual(len(await index.gate_pending(2)), 1)
        self.assertEqual((await index.get_user(2))["gate_ok"], 0)
        with patch.object(index, "check_task", return_value=True):
            await index.check_background_gate(self.bot, 2)
        self.assertEqual((await index.get_user(2))["gate_ok"], 1)
        self.assertEqual(await index.gate_pending(2), [])
        self.assertEqual((await index.activity(2))["own"], 1)

    async def test_four_integrations_select_channel_before_bot(self):
        await index.run("UPDATE users SET cap_ok=1,op_read=1 WHERE id=2")
        tg = User(id=2, first_name="B", is_bot=False)
        for i in range(4):
            await index.run("INSERT INTO tgrass_tasks(user_id,offer_id,status,from_gate) "
                            "VALUES(2,?,'done',1)", (i,))
        choices = [dict(id=1, kind="bot", url="https://t.me/testbot"),
                   dict(id=2, kind="channel", url="https://t.me/channel")]
        self.bot.send_message.return_value.message_id = 123
        with patch.object(index, "gate_own_items", return_value=choices):
            self.assertTrue(await index.gate_show(self.bot, tg, 2))
        button = self.bot.send_message.await_args.kwargs["reply_markup"].inline_keyboard[0][0]
        self.assertEqual(button.url, choices[1]["url"])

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
