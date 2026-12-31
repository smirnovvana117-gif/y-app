import sqlite3
import unittest
from unittest.mock import AsyncMock, patch

from aiogram import Bot
from aiogram.types import Update, User

import index


class SupportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        conn = sqlite3.connect(":memory:", isolation_level=None)
        conn.row_factory = sqlite3.Row
        index.db.conn = conn
        self.addCleanup(conn.close)
        self.addCleanup(setattr, index.db, "conn", None)
        await index.init_db()
        self.bot = Bot(token="123:test")
        self.addAsyncCleanup(self.bot.session.close)
        self.api = AsyncMock(return_value=True)
        self.enterContext(patch.object(self.bot.session, "make_request", self.api))
        self.admin = next(iter(index.ADMIN_IDS))
        self.seq = 0

    async def send(self, uid, text=None, click=None, **extra):
        self.api.reset_mock()
        self.seq += 1
        actor = dict(id=uid, first_name="Test", is_bot=False)
        msg = {"chat": {"type": "private", "id": uid}, "from": actor,
               "message_id": self.seq, "date": 1700000000, "text": text, **extra}
        data = {"message": msg}
        if click:
            data = {"callback_query": {"id": str(self.seq), "from": actor,
                    "message": msg, "chat_instance": "test", "data": click}}
        update = Update.model_validate({"update_id": self.seq, **data}, context={"bot": self.bot})
        await index.dp.feed_update(self.bot, update)
        return [call.args[1] for call in self.api.await_args_list]

    async def test_keyboard(self):
        rows = [[b.text for b in r] for r in index.main_kb(2).keyboard]
        self.assertEqual(rows, [[index.B_EARN, index.B_TASK], [index.B_PROFILE, index.B_TOP],
                                [index.B_WD, index.B_PROMO], [index.HELP_MENU]])
        self.assertEqual(index.main_kb(2).keyboard[3][0].style, "danger")
        calls = await self.send(2, index.HELP_MENU)
        buttons = calls[-1].reply_markup.inline_keyboard
        self.assertEqual(len(buttons), 3)
        self.assertEqual([row[0].icon_custom_emoji_id for row in buttons],
                         ["5992430854909989581", "5884479287171485878", "5994297722574737553"])
        for emoji_id in ("5789724345752358924", "5983150113483134607", "5884428842780594914"):
            self.assertIn(emoji_id, calls[-1].text)
        self.assertIn("12:00", calls[-1].text)
        self.assertIn("сразу покажем статус заказа", calls[-1].text)
        self.assertNotIn("/tickets", calls[-1].text)

    async def test_support_payment_status(self):
        await index.run("INSERT INTO withdrawals(user_id,status) VALUES(2,'paid'),(3,'pending')")
        calls = await self.send(2, click="sup:topic:payment")
        self.assertEqual(calls[-2].text, "Заявка на вывод #1 — выполнена.")
        self.assertIn("Опишите вопрос", calls[-1].text)

    async def test_admin_withdrawal_callbacks(self):
        await index.get_or_create_user(User(id=2, first_name="Owner", is_bot=False))
        await index.run("UPDATE users SET gate_ok=1,policy_at=CURRENT_TIMESTAMP WHERE id=2")
        await index.run("INSERT INTO withdrawals(user_id,recipient,gift,amount,created_at) "
                        "VALUES(2,'@Owner','15 ⭐',15,?)", (index.now(),))
        calls = await self.send(self.admin, click="a:wdv:1")
        actions = {b.callback_data for row in calls[-1].reply_markup.inline_keyboard for b in row}
        self.assertTrue({"wrefresh:1", "wcancel:keep:1", "wcancel:waive:1", "wp:1"} <= actions)
        with patch.object(index, "check_unsubs") as probe:
            await self.send(2, click="wrefresh:1")
            probe.assert_not_awaited()
            await self.send(self.admin, click="wrefresh:1")
            self.assertEqual(probe.await_args.kwargs["owner_id"], 2)
        preview = await self.send(self.admin, click="wcancel:keep:1")
        token = preview[0].reply_markup.inline_keyboard[0][0].callback_data
        await self.send(2, click=token)
        self.assertEqual((await index.get_user(2))["balance"], 0)
        await self.send(self.admin, click=token)
        self.assertEqual((await index.get_user(2))["balance"], 15)

    async def test_support_conversation(self):
        for tid, topic in enumerate(index.SUPPORT_TOPICS, 1):
            calls = await self.send(2, click="sup:topic:" + topic)
            self.assertIn("Опишите вопрос", calls[-1].text)
            calls = await self.send(2, caption="Первый <текст>", photo=[
                dict(file_id="screen", file_unique_id="unique", width=20, height=20)])
            self.assertIn("подробнее", calls[-1].text)
            calls = await self.send(2, "Подробности & детали")
            self.assertIn(f"#{tid} принято", calls[-1].text)
            staff = [m for m in calls if m.chat_id == self.admin]
            self.assertEqual(len(staff), 1)
            self.assertIn(index.SUPPORT_TOPICS[topic][0], staff[0].caption)
            self.assertIn("Первый &lt;текст&gt;", staff[0].caption)
            self.assertEqual(staff[0].photo, "screen")
            self.assertIn("Подробности &amp; детали", staff[0].caption)
            self.assertEqual(staff[0].reply_markup.inline_keyboard[0][0].callback_data, f"sup:reply:{tid}")
        self.assertEqual((await index.fetchone("SELECT count(*) n FROM tickets"))["n"], 0)
        calls = await self.send(3, click="sup:view:1")
        self.assertIn("недоступно", calls[-1].text)
        await self.send(self.admin, click="sup:reply:1")
        calls = await self.send(self.admin, "Ответ")
        self.assertTrue(any(m.chat_id == 2 and "Оператор: Ответ" in m.text for m in calls))
        await self.send(2, click="sup:reply:1")
        calls = await self.send(2, "Спасибо")
        self.assertTrue(any(m.chat_id == self.admin and "Спасибо" in m.text for m in calls))
        await self.send(self.admin, click="sup:close:1")
        calls = await self.send(2, click="sup:reply:1")
        self.assertIn("закрыто", calls[-1].text)

    async def test_menu_cancels_input(self):
        await index.get_or_create_user(User(id=2, first_name="Test", is_bot=False))
        await index.run("UPDATE users SET gate_ok=1,policy_at=CURRENT_TIMESTAMP WHERE id=2")
        await self.send(2, click="sup:topic:idea")
        await self.send(2, "Первое")
        calls = await self.send(2, index.B_PROFILE)
        self.assertIn("Ваш профиль", calls[-1].text)
        button = calls[-1].reply_markup.inline_keyboard[0][0]
        self.assertEqual(button.text, "📄 Полит.конф")
        self.assertEqual(button.url, index.POLICY_URL)
        self.assertIsNone(await index.fetchone("SELECT * FROM support_cases"))

    async def test_admin_reset_previews_policy_then_requires_acceptance(self):
        uid = self.admin
        await index.get_or_create_user(User(id=uid, first_name="Admin", is_bot=False))
        await index.run("UPDATE users SET gate_ok=1,policy_at=CURRENT_TIMESTAMP WHERE id=?", (uid,))
        reset = await self.send(uid, "/e")
        preview = reset[-1].reply_markup.inline_keyboard[0][0]
        self.assertEqual(preview.text, "📄 Посмотреть правила")
        calls = await self.send(uid, click=preview.callback_data)
        self.assertIn(index.POLICY_TEXT, calls[-1].text)
        self.assertEqual(calls[-1].reply_markup.inline_keyboard[0][0].url, index.POLICY_URL)
        await self.send(uid, click="gate:accept")
        row = await index.get_user(uid)
        self.assertEqual(row["gate_ok"], 0)
        self.assertIsNone(row["policy_at"])
        self.api.return_value = AsyncMock(message_id=55)
        with patch.object(index, "check_profile_bonus", return_value=False), \
                patch.object(index, "import_mgram_list", return_value=[]), \
                patch.object(index, "gate_collect", return_value=[]), \
                patch.object(index, "gate_own_items", return_value=[]), \
                patch.object(index, "gate_reserve_items", return_value=[]):
            start = await self.send(uid, "/start")
        self.assertEqual(start[-1].text, index.POLICY_TEXT)
        button = start[-1].reply_markup.inline_keyboard[0][0]
        self.assertEqual(button.text, "✅ Принимаю и согласен")
        with patch.object(index, "send_task") as task:
            await self.send(uid, click=button.callback_data, message_id=55)
            task.assert_awaited_once()
        profile = await self.send(uid, index.B_PROFILE)
        self.assertIn("Ваш профиль", profile[-1].text)
        link = profile[-1].reply_markup.inline_keyboard[0][0]
        self.assertEqual((link.text, link.url), ("📄 Полит.конф", index.POLICY_URL))

    async def test_policy_blocks_old_keyboard_and_stale_buttons(self):
        await index.get_or_create_user(User(id=2, first_name="Test", is_bot=False))
        await self.send(2, click="gate:accept")
        self.assertIsNone((await index.get_user(2))["policy_at"])
        await index.run("UPDATE users SET gate_ok=1 WHERE id=2")
        self.api.return_value = AsyncMock(message_id=93)
        calls = await self.send(2, index.B_PROFILE)
        self.assertEqual([m.text for m in calls], [index.POLICY_TEXT])
        self.api.return_value = AsyncMock(message_id=94)
        calls = await self.send(2, "/start")
        self.assertEqual(calls[0].text, index.POLICY_TEXT)
        self.assertEqual(calls[1].message_id, 93)
        self.api.return_value = True
        await self.send(2, click="gate:accept", message_id=93)
        await self.send(2, click="gate:accept", message_id=94, chat={"id": -20, "type": "group"})
        self.assertIsNone((await index.get_user(2))["policy_at"])
        with patch.object(index, "send_task") as task:
            await self.send(2, click="gate:accept", message_id=94)
            await self.send(2, click="gate:accept", message_id=94)
            task.assert_awaited_once()
        self.assertTrue((await index.get_user(2))["policy_at"])
        calls = await self.send(2, index.B_PROFILE)
        self.assertIn("Ваш профиль", calls[-1].text)
        with patch.object(index, "can_reset", return_value=True):
            await self.send(2, "/e")
        self.assertIsNone((await index.get_user(2))["policy_at"])

    async def test_support_text_in_one_message(self):
        calls = await self.send(2, click="sup:topic:idea")
        self.assertIn("6039779802741739617", calls[-1].text)
        await self.send(2, "Идея")
        calls = await self.send(2, "Уточнение")
        staff = [m for m in calls if m.chat_id == self.admin]
        self.assertEqual(len(staff), 1)
        for text in ("#1", "Что добавить", "Идея", "Уточнение"):
            self.assertIn(text, staff[0].text)
        self.assertEqual(staff[0].reply_markup.inline_keyboard[0][0].callback_data, "sup:reply:1")

    async def test_support_long_caption_keeps_text_and_file(self):
        await self.send(2, click="sup:topic:other")
        await self.send(2, "Вопрос")
        details = "Я" * 1000
        calls = await self.send(2, caption=details, document=dict(
            file_id="screenshot", file_unique_id="ss", mime_type="image/png"))
        staff = [m for m in calls if m.chat_id == self.admin]
        self.assertIn("Вопрос", staff[1].text)
        self.assertIn(details, staff[2].text)
        self.assertEqual(staff[3].document, "screenshot")

    async def test_support_plain_emoji_fallback(self):
        self.api.side_effect = [index.TelegramBadRequest(method=None, message="emoji unavailable"), True]
        calls = await self.send(2, index.HELP_MENU)
        self.assertNotIn("tg-emoji", calls[-1].text)
        buttons = calls[-1].reply_markup.inline_keyboard
        self.assertEqual([row[0].text for row in buttons],
                         ["$ Оплата и возврат", "🎁 Что добавить", "💬 Другой вопрос"])
