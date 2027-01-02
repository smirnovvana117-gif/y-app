import sqlite3
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import index


class TopTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        conn = sqlite3.connect(":memory:", isolation_level=None)
        conn.row_factory = sqlite3.Row
        self.addCleanup(conn.close)
        self.enterContext(patch.object(index.db, "conn", conn))
        self.enterContext(patch.object(index, "today", return_value="2027-01-03"))
        await index.init_db()
        conn.executemany("INSERT INTO users(id, full_name) VALUES(?, ?)",
                         [(i, f"User {i}") for i in range(1, 8)])

    def invite(self, owner, date, n=1):
        index.db.conn.executemany("INSERT INTO users(referrer_id,created_at) VALUES(?,?)",
                                  [(owner, date)] * n)

    async def test_switch_edits_same_message_and_recalculates_place(self):
        self.invite(1, "2026-12-27 23:59:59", 4)
        self.invite(2, "2026-12-28 00:00:00")
        self.invite(2, "2027-01-03 23:59:59")
        self.invite(2, "2027-01-04 00:00:00")
        self.invite(1, "2027-01-01 10:00:00")
        c = SimpleNamespace(from_user=SimpleNamespace(id=2), data="top:week",
                            message=AsyncMock(), answer=AsyncMock())
        await index.top_period(c)
        call = c.message.edit_text.await_args
        text = call.args[0]
        self.assertIn("28.12.2026 – 03.01.2027", text)
        self.assertLess(text.index("User 2"), text.index("User 1"))
        self.assertIn("Ты на 1 месте! Рефералов: 2", text)
        buttons = call.kwargs["reply_markup"].inline_keyboard[0]
        self.assertEqual([b.callback_data for b in buttons], ["top:week", "top:all"])
        self.assertEqual(buttons[0].style, "primary")
        c.data = "top:all"
        await index.top_period(c)
        call = c.message.edit_text.await_args
        self.assertIn("Ты на 2 месте! Рефералов: 3", call.args[0])
        self.assertEqual(call.args[0], (await index.top_view(2))[0])
        self.assertEqual(call.kwargs["reply_markup"].inline_keyboard[0][1].style, "primary")
        c.message.answer.assert_not_awaited()
        self.assertEqual(c.answer.await_count, 2)

    async def test_no_weekly_invites(self):
        self.invite(1, "2026-12-27")
        text, _ = await index.top_view(1, weekly=True)
        self.assertIn("пока нет приглашений", text)
        self.assertIn("Рефералов: 0", text)
        self.assertNotIn("User 1", text)

    async def test_outside_top_five_and_ties(self):
        for owner in range(1, 8):
            self.invite(owner, "2027-01-03", 2 if owner <= 5 else 1)
        text, _ = await index.top_view(7, weekly=True)
        self.assertEqual(text.count("User "), 5)
        self.assertNotIn("User 7", text)
        self.assertIn("Ты на 6 месте! Рефералов: 1", text)
