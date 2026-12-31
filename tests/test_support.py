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
        calls = await self.send(2, index.HELP_MENU)
        buttons = calls[-1].reply_markup.inline_keyboard
        self.assertEqual(len(buttons), 3)
        self.assertTrue(all(row[0].icon_custom_emoji_id for row in buttons))
        self.assertIn("12:00", calls[-1].text)
        self.assertIn("сразу покажем статус заказа", calls[-1].text)
        self.assertNotIn("/tickets", calls[-1].text)

    async def test_support_payment_status(self):
        await index.run("INSERT INTO withdrawals(user_id,status) VALUES(2,'paid'),(3,'pending')")
        calls = await self.send(2, click="sup:topic:payment")
        self.assertEqual(calls[-2].text, "Заявка на вывод #1 — выполнена.")
        self.assertIn("Опишите вопрос", calls[-1].text)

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
            self.assertIn(index.SUPPORT_TOPICS[topic][0], staff[0].text)
            self.assertIn("Первый <текст>", staff[1].text)
            self.assertEqual(staff[2].photo, "screen")
            self.assertIn("Подробности & детали", staff[3].text)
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
        await index.run("UPDATE users SET gate_ok=1 WHERE id=2")
        await self.send(2, click="sup:topic:idea")
        await self.send(2, "Первое")
        calls = await self.send(2, index.B_PROFILE)
        self.assertIn("Ваш профиль", calls[-1].text)
        self.assertIsNone(await index.fetchone("SELECT * FROM support_cases"))
