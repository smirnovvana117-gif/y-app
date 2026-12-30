# -*- coding: utf-8 -*-
"""
Реферальный бот со звёздами — версия для Vercel (webhook + хранение базы в Redis/Upstash).
Работает через api/index.py (FastAPI). Локально не запускается (нет polling).

ОКНО ПОДПИСКИ (/start): спонсоры от интеграций (по одному от Flowly → TGrass → PiarFlow,
сколько — настраивается: Админ-панель → 📌 Каналы в окне подписки, по умолчанию 3)
+ ТВОИ КАНАЛЫ (сколько угодно, добавляются и удаляются через админ-панель).
Твои каналы проверяются через get_chat_member и входят в систему штрафов за отписку
(бот должен быть АДМИНОМ каждого канала).
Для аккаунтов из SPONSOR_PICK_IDS при /start (и по команде /n) можно выбрать, сколько
спонсоров (1–5) показывать в окне подписки; выбор запоминается, и показывается РОВНО столько,
сколько выбрано (если сервисы дали меньше — добавляются тестовые спонсоры).
Раздел «💎 Задание» (и задания после окна подписки): 1 Flyer, 2 Flowly, 3 Traffy, 4 TGrass,
5 PiarFlow, 6 Trafsly (+ свои задания админа в последнюю очередь).

НАГРАДА ЗА РЕФЕРАЛА: платится ОДИН раз, когда реферал прошёл окно подписки целиком
(включая твои каналы) и выполнил не меньше N спонсоров с сервисов (настройка ref_tasks, по умолчанию 2).
Твои каналы в этот счёт не входят. Если спонсоров меньше порога — награды нет.

ИНДИВИДУАЛЬНЫЕ НАСТРОЙКИ ПОЛЬЗОВАТЕЛЯ (Админ-панель → 👥 Пользователи → карточка):
 • 🎁 Награда за реферала — сколько ⭐ получает ЭТОТ пользователь за каждого приглашённого;
 • 🎯 Порог спонсоров — сколько спонсоров с сервисов должен выполнить КАЖДЫЙ его реферал,
   чтобы пригласивший получил награду (0 = сразу после окна подписки);
 • 🔢 Спонсоров в окне подписки — сколько спонсоров от интеграций видит ЭТОТ пользователь при /start.
 Если индивидуальное значение не задано — действует общая настройка (⚙️ Настройки).

ШТРАФ ЗА ОТПИСКУ: штраф получает сам пользователь. Пригласивший штрафуется ТОЛЬКО если ему
уже была выдана награда за этого реферала (теряет ровно столько, сколько получил). Если награду
не выдавали — пригласивший не штрафуется, но награда за этого реферала больше не выдаётся.
Отписка от канала Flyer в заданиях тоже штрафуется (проверка по cron).
Размер награды можно задать индивидуально (админ-панель → Пользователи).

КАК ДОБАВИТЬ СВОЙ КАНАЛ В ОКНО ПОДПИСКИ:
 Админ-панель → 📌 Каналы в окне подписки → ➕ Добавить канал.
 Публичный канал — достаточно ссылки; приватный — перешли пост из канала или отправь ID (-100…).
 Бот должен быть АДМИНОМ канала.
После деплоя ОБЯЗАТЕЛЬНО открой заново /api/set_webhook?key=... (чтобы пришли события chat_member).
"""
import asyncio
import base64
import hashlib
import time
import html
import json
import logging
import os
import random
import re
import sqlite3
import string
import uuid
import zlib
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from urllib.parse import quote

import aiohttp
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command, CommandObject, CommandStart, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.base import BaseStorage
from aiogram.types import (
    CallbackQuery, ChatMemberUpdated, CopyTextButton, InlineKeyboardButton, InlineKeyboardMarkup,
    KeyboardButton, Message, ReplyKeyboardMarkup,
)

# ============================== КОНФИГ ==============================
# =====================================================================
#  КЛЮЧЕЙ В КОДЕ НЕТ: все берутся из Environment Variables в Vercel.
# =====================================================================
ADMIN_IDS = {619112100}  # ID админов через запятую, например {619112100, 123456789}

# ---- СТАРЫЙ способ задания своего канала (необязательно) ----
# Теперь свои каналы добавляются через Админ-панель → 📌 Каналы в окне подписки.
# Если OWN_CHANNEL_URL указан и такой канал уже есть в базе — он станет каналом окна подписки.
# Сам бот этот канал больше НЕ создаёт (удалил в админке — не вернётся).
OWN_CHANNEL_URL = "https://t.me/+w9k9vVbVOgc0ZWVl"
OWN_CHANNEL_ID = ""
# False — админы ТОЖЕ проходят окно подписки (нужно, чтобы тестировать штрафы на себе).
# True — админов окно подписки не трогает.
ADMIN_SKIP_GATE = False
# True — штраф можно списать «в минус» (если баланс меньше штрафа, баланс уйдёт в долг).
# False — баланс не опускается ниже 0 (тогда при нулевом балансе штраф незаметен).
PENALTY_ALLOW_NEGATIVE = True
# Аккаунты, которые при /start (и по команде /n) выбирают, сколько спонсоров (1–5) показывать
# в окне подписки. Твои каналы добавляются к ним отдельно. Выбор запоминается в базе.
# Для этих аккаунтов показывается РОВНО выбранное число спонсоров (недостающие — тестовые).
SPONSOR_PICK_IDS = {8956779618}
SPONSOR_PICK_MAX = 5
# Максимум для индивидуальной настройки «спонсоров в окне подписки» из админ-панели
GATE_CUSTOM_MAX = 10
# =====================================================================


def key(name: str) -> str:
    return os.getenv(name, "").strip()


def norm_chat_id(v) -> str:
    """Приводит ID канала к виду -100XXXXXXXXXX. @username и уже правильные ID не трогает."""
    s = str(v or "").strip()
    if re.fullmatch(r"\d{6,}", s):
        return "-100" + s
    if re.fullmatch(r"-\d{6,}", s) and not s.startswith("-100"):
        return "-100" + s[1:]
    return s


# остальные секреты — из переменных окружения Vercel
BOT_TOKEN = key("BOT_TOKEN")
WEBHOOK_SECRET = key("WEBHOOK_SECRET")
CRON_SECRET = key("CRON_SECRET")
FLOWLY_WEBHOOK_SECRET = key("FLOWLY_WEBHOOK_SECRET")  # ключ подписи вебхуков Flowly (необязательно)

# Старая база Turso (нужна только для импорта старых пользователей: Админ-панель → Импорт пользователей)
TURSO_URL = key("TURSO_URL") or key("TURSO_DATABASE_URL")      # libsql://имя-базы.turso.io
TURSO_TOKEN = key("TURSO_TOKEN") or key("TURSO_AUTH_TOKEN")    # токен доступа к базе

# ключи интеграций
FLYER_KEY = key("FLYER_KEY")
FLOWLY_KEY = key("FLOWLY_KEY")
TGRASS_KEY = key("TGRASS_KEY")
PIARFLOW_KEY = key("PIARFLOW_KEY")
TRAFSLY_KEY = key("TRAFSLY_KEY")
TRAFFY_KEY = key("TRAFFY_KEY")
MGRAM_KEY = key("MGRAM_KEY")
MGRAM_URL = "https://api.mgram.biz"
OWN_CHANNEL_URL = OWN_CHANNEL_URL.strip() or key("OWN_CHANNEL_URL")
OWN_CHANNEL_ID = norm_chat_id(OWN_CHANNEL_ID.strip() or key("OWN_CHANNEL_ID"))
ADMIN_IDS = set(ADMIN_IDS) | {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()}

WITHDRAW_CHANNEL = "@srarsReputation"
# Сюда приходят заявки на вывод с кнопками (бот должен быть админом канала).
# Для приватного канала задай в Vercel переменную WD_CHANNEL_ID (вида -100...).
WD_REQUEST_CHANNEL = os.getenv("WD_CHANNEL_ID", "").strip() or "@kjhdfbgkhdf"
FLYER_URL = "https://api.flyerhubs.com"
FLYER_LIMIT = 10  # сколько заданий Flyer закрепляет за пользователем (макс. 10)
FLOWLY_URL = "https://flowly.guru/api/v1"
TGRASS_URL = "https://tgrass.space"
TGRASS_ENDPOINT = os.getenv("TGRASS_ENDPOINT", "tasks")  # "tasks" — для ботов с заданиями, "offers" — для обязательных офферов
TGRASS_VERIFY_SSL = os.getenv("TGRASS_VERIFY_SSL", "1") != "0"
TRAFSLY_URL = "https://api.trafsly.com/api/v1"
PIARFLOW_URL = "https://piarflow.com/v1"
PIARFLOW_NO_TOKEN = os.getenv("PIARFLOW_NO_TOKEN", "0") == "1"  # 1 — если бот подключён в PiarFlow БЕЗ токена бота
TRAFFY_URL = "https://api.traffy.ai/publisher"
# Кому доступна команда /e (сброс аккаунта для тестов рефералки) «навсегда», из кода.
# Дополнительно доступ можно выдавать/забирать в админ-панели (Пользователи → карточка → «Выдать /e»).
RESET_IDS = {792875116, 8789146386, 8956779618}
POST_PAYOUTS_TO_CHANNEL = False  # True -> после выплаты бот пишет в канал (бот должен быть админом)

# Настройки по умолчанию (потом меняются в админке: ⚙️ Настройки)
DEFAULT_SETTINGS = {
    "ref_reward": "5",        # награда за реферала
    "ref_tasks": "3",         # столько спонсоров в окне /start = награда сразу; меньше — после 1 задания реферала
    "ref_min": "2",           # (не используется, оставлено для совместимости)
    "flyer_reward": "0.25",   # награда пользователю за одно задание от Flyer
    "flowly_reward": "0.25",  # награда за одно задание Flowly
    "tgrass_reward": "0.25",  # награда пользователю за одно задание от TGrass
    "trafsly_reward": "0.25",  # награда за одно задание Trafsly
    "piarflow_reward": "0.25",  # награда за одно задание PiarFlow
    "mgram_reward": "0.25",   # награда за одно задание MGRAM
    "traffy_reward": "0.25",  # награда за одно задание Traffy
    "unsub_penalty": "3",     # штраф за отписку от спонсора из окна /start
    "unsub_penalty_task": "0.5",  # штраф за отписку от канала из заданий
    "unsub_days": "3",        # сколько дней после выполнения задания следим за отпиской
    "gate_max": "5",          # сколько спонсоров от интеграций показывать в окне подписки
}
# Принудительно перезаписываются при смене SCHEMA_V. Пусто — чтобы не сбрасывать настройки, выставленные в админке.
FORCE_SETTINGS = {}
UNSUB_CHECK_INTERVAL = 5 * 60  # как часто проверять отписки (сек)
DEFAULT_TASK_REWARD = 0.25

# True — штрафовать за отписку ВСЕХ пользователей; False — только тех, кто пришёл по реферальной ссылке
UNSUB_ALL = True
REFC = "" if UNSUB_ALL else "AND u.referrer_id IS NOT NULL"

# (цена, название, эмодзи)
GIFTS = [
    (15, "сердце", "💖"), (15, "Мишка", "🧸"),
    (25, "Подарок", "🎁"), (25, "Роза", "🌹"),
    (50, "ТОРТ", "🎂"), (50, "Букет", "💐"),
    (50, "Ракета", "🚀"), (50, "Шампанское", "🍾"),
    (100, "Кубок", "🏆"), (100, "Кольцо", "💍"),
    (100, "Алмаз", "💎"),
]

# ============================ ПРЕМИУМ ЭМОДЗИ ============================
def pe(emoji_id: str, fallback: str) -> str:
    return f'<tg-emoji emoji-id="{emoji_id}">{fallback}</tg-emoji>'

STAR = pe("5954135079662916434", "⭐")
HEART = pe("5204044811220295470", "❤")
PARTY = pe("4996755833950831347", "🎉")
USER_E = pe("5373012449597335010", "👤")
LINK_E = pe("5271604874419647061", "🔗")
BULB = pe("5422439311196834318", "💡")
GREEN = pe("5416081784641168838", "🟢")
BLUE = pe("5201802752392447916", "🟦")
HAT = pe("5778145208411624388", "👤")
BOLT = pe("5456140674028019486", "⚡️")
CHECK_E = pe("5021905410089550576", "✅")
WARN_E = pe("5274099962655816924", "❗️")
TROPHY = pe("5409008750893734809", "🏆")
MEDALS = [
    pe("5794164805065514131", "1⃣"), pe("5794085322400733645", "2⃣"),
    pe("5794280000383358988", "3⃣"), pe("5794241397217304511", "4⃣"),
    pe("5793985348446984682", "5⃣"),
]

# ============================== КНОПКИ ==============================
B_EARN = "⭐ Заработать звёзды"
B_TASK = "💎 Задание"
B_WD = "🎁 Вывести звёзды"
B_PROFILE = "👤 Профиль"
B_TOP = "🏆 Топ"
B_PROMO = "🎁 Промокод"
B_ADMIN = "⚙️ Админ-панель"


def btn(text, cb=None, url=None, copy=None, style=None) -> InlineKeyboardButton:
    """style: primary (синяя) / success (зелёная) / danger (красная) — Bot API 9.4+"""
    kw = {}
    if cb:
        kw["callback_data"] = cb
    if url:
        kw["url"] = url
    if copy:
        kw["copy_text"] = CopyTextButton(text=copy)
    if style:
        kw["style"] = style
    return InlineKeyboardButton(text=text, **kw)


def kb(*rows) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[list(r) for r in rows])


async def set_menu(m: Message):
    """Ставит нижнюю клавиатуру. Сообщение НЕ удаляем (иначе клавиатура пропадает) —
    отправляем почти пустое: невидимый символ U+2800."""
    try:
        await m.answer("\u2800", reply_markup=main_kb(m.from_user.id))
    except TelegramBadRequest:
        await m.answer("⭐", reply_markup=main_kb(m.from_user.id))


def main_kb(uid: int) -> ReplyKeyboardMarkup:
    rows = [
        [KeyboardButton(text=B_EARN), KeyboardButton(text=B_TASK)],
        [KeyboardButton(text=B_WD)],
        [KeyboardButton(text=B_PROFILE), KeyboardButton(text=B_TOP)],
        [KeyboardButton(text=B_PROMO)],
    ]
    if uid in ADMIN_IDS:
        rows.append([KeyboardButton(text=B_ADMIN)])
    return ReplyKeyboardMarkup(
        keyboard=rows,
        resize_keyboard=True,
        is_persistent=False,       # меню можно свернуть (кнопка «назад», свайп, иконка ▦)
        one_time_keyboard=False,   # после нажатия кнопки меню остаётся доступным
    )


# ============================== БАЗА ДАННЫХ ==============================
BOT_USERNAME = ""


class _Http:
    """Ленивая aiohttp-сессия: на serverless event loop может меняться между вызовами."""

    def __init__(self):
        self._s = None
        self._loop = None

    def _sess(self):
        loop = asyncio.get_running_loop()
        if self._s is None or self._s.closed or self._loop is not loop:
            self._s = aiohttp.ClientSession()
            self._loop = loop
        return self._s

    def post(self, *a, **k):
        return self._sess().post(*a, **k)

    async def close(self):
        if self._s is not None and not self._s.closed:
            await self._s.close()


http = _Http()


# ---- SQLite в памяти; снимок базы хранится в Redis (Upstash REST) ----


class Cursor:
    def __init__(self, rows, rowcount, lastrowid):
        self._rows, self.rowcount, self.lastrowid = rows, rowcount, lastrowid

    async def fetchone(self):
        return self._rows[0] if self._rows else None

    async def fetchall(self):
        return self._rows


class _Exec:
    """Результат db.execute(): можно и await, и async with."""

    def __init__(self, coro):
        self._coro = coro

    def __await__(self):
        return self._coro.__await__()

    async def __aenter__(self):
        return await self._coro

    async def __aexit__(self, *a):
        return False


REDIS_URL = (key("UPSTASH_REDIS_REST_URL") or key("KV_REST_API_URL")).rstrip("/")
REDIS_TOKEN = key("UPSTASH_REDIS_REST_TOKEN") or key("KV_REST_API_TOKEN")
DB_KEY = os.getenv("DB_KEY", "bot:db")  # ключ в Redis, где лежит вся база
LOCK_KEY = DB_KEY + ":lock"
LOCK_TTL_MS = int(os.getenv("DB_LOCK_TTL", "55")) * 1000  # блокировка живёт не дольше лимита функции Vercel
LOCK_WAIT = float(os.getenv("DB_LOCK_WAIT", "25"))        # сколько ждать, пока другой апдейт освободит базу

# Сохранить снимок и снять блокировку одним атомарным действием — только если блокировка всё ещё наша.
_SAVE_LUA = (
    "if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end "
    "if ARGV[2] ~= '' then redis.call('SET', KEYS[2], ARGV[2]) end "
    "redis.call('DEL', KEYS[1]) return 1"
)


# Копия базы в памяти «тёплого» инстанса: если в Redis лежит то же самое, заново не скачиваем (экономия трафика).
_CACHE = {"sha": "", "raw": None}
# Вернуть 1, если у нас уже актуальная копия, иначе саму базу.
_LOAD_LUA = (
    "local v = redis.call('GET', KEYS[1]) "
    "if v and redis.sha1hex(v) == ARGV[1] then return 1 end "
    "return v"
)


def _remember(raw: str):
    _CACHE["raw"] = raw
    _CACHE["sha"] = hashlib.sha1(raw.encode()).hexdigest()


class DBBusy(RuntimeError):
    """База занята другим апдейтом дольше LOCK_WAIT секунд."""


async def redis_cmd(*cmd, retries: int = 1):
    if not REDIS_URL or not REDIS_TOKEN:
        raise RuntimeError("UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN не заданы")
    last = None
    for attempt in range(retries):
        try:
            async with http.post(REDIS_URL, json=[str(c) for c in cmd],
                                 headers={"Authorization": f"Bearer {REDIS_TOKEN}"},
                                 timeout=aiohttp.ClientTimeout(total=20)) as r:
                data = await r.json(content_type=None)
                if r.status != 200 or (isinstance(data, dict) and data.get("error")):
                    raise RuntimeError(f"Redis HTTP {r.status}: {data}")
                return data.get("result")
        except (aiohttp.ClientError, asyncio.TimeoutError) as ex:
            last = ex
            await asyncio.sleep(0.3 * (attempt + 1))
    raise RuntimeError(f"Redis недоступен: {last!r}")


_LOCAL = {"loop": None, "lock": None}


def _local_lock() -> asyncio.Lock:
    """Один апдейт за раз внутри процесса (event loop на serverless может меняться — пересоздаём)."""
    loop = asyncio.get_running_loop()
    if _LOCAL["loop"] is not loop:
        _LOCAL["loop"], _LOCAL["lock"] = loop, asyncio.Lock()
    return _LOCAL["lock"]


def _arg(v):
    if v is None or isinstance(v, (int, float, str, bytes)):
        return v  # bool — это int
    if isinstance(v, bytearray):
        return bytes(v)
    return str(v)


class RedisSQLite:
    """Тот же интерфейс, что был у TursoDB (execute / batch / executescript / commit),
    но SQL выполняется в SQLite в памяти. Базу целиком грузим из Redis в начале апдейта
    и кладём обратно в конце (если что-то изменилось). Пока апдейт идёт, в Redis держится
    блокировка, поэтому параллельные апдейты не затирают друг друга."""

    def __init__(self):
        self.conn = None

    def _need(self):
        if self.conn is None:
            raise RuntimeError("Обращение к базе вне db.session()")
        return self.conn

    @asynccontextmanager
    async def session(self):
        async with _local_lock():
            token = uuid.uuid4().hex
            deadline = time.monotonic() + LOCK_WAIT
            delay = 0.05
            while await redis_cmd("SET", LOCK_KEY, token, "NX", "PX", LOCK_TTL_MS) != "OK":
                if time.monotonic() > deadline:
                    raise DBBusy("база занята другим апдейтом")
                await asyncio.sleep(delay + random.random() * 0.05)
                delay = min(delay * 1.5, 0.4)
            conn = None
            try:
                raw = await redis_cmd("EVAL", _LOAD_LUA, 1, DB_KEY, _CACHE["sha"], retries=3)
                if raw == 1:
                    raw = _CACHE["raw"]
                elif raw:
                    _remember(raw)
                conn = sqlite3.connect(":memory:", isolation_level=None)  # автокоммит, как было в Turso
                conn.row_factory = sqlite3.Row
                if raw:
                    conn.deserialize(zlib.decompress(base64.b64decode(raw)))
                c0 = conn.total_changes
                s0 = conn.execute("PRAGMA schema_version").fetchone()[0]
                self.conn = conn
                try:
                    yield self
                finally:
                    self.conn = None
                    # сохраняем и при ошибке в обработчике: раньше каждый запрос применялся сразу
                    changed = (conn.total_changes != c0
                               or conn.execute("PRAGMA schema_version").fetchone()[0] != s0)
                    payload = base64.b64encode(zlib.compress(conn.serialize(), 6)).decode() if changed else ""
                    conn.close()
                    conn = None
                    ok = await redis_cmd("EVAL", _SAVE_LUA, 2, LOCK_KEY, DB_KEY, token, payload)
                    token = None
                    if changed and ok == 1:
                        _remember(payload)
                    if changed and ok != 1:
                        raise RuntimeError("Блокировка базы потеряна (апдейт шёл дольше DB_LOCK_TTL) — изменения не сохранены")
            finally:
                if conn is not None:
                    conn.close()
                if token is not None:  # ошибка до сохранения — просто снимаем блокировку
                    try:
                        await redis_cmd("EVAL", _SAVE_LUA, 2, LOCK_KEY, DB_KEY, token, "")
                    except Exception:
                        logging.exception("не удалось снять блокировку базы")

    def _run(self, sql, args):
        conn = self._need()
        cur = conn.execute(sql, tuple(_arg(a) for a in args))
        rows = cur.fetchall() if cur.description else []
        is_insert = sql.lstrip().upper().startswith("INSERT")
        return Cursor(rows, max(cur.rowcount, 0), cur.lastrowid if is_insert else None)

    async def _one(self, sql, args):
        return self._run(sql, args)

    def execute(self, sql, args=()):
        return _Exec(self._one(sql, args))

    async def batch(self, stmts):
        """Несколько запросов одной транзакцией."""
        conn = self._need()
        conn.execute("BEGIN")
        try:
            out = [self._run(sql, tuple(a)) for sql, a in stmts]
        except Exception:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")
        return out

    async def executescript(self, script: str):
        self._need().executescript(script)

    async def commit(self):
        return None


db = RedisSQLite()


async def fetchone(sql, args=()):
    async with db.execute(sql, args) as cur:
        return await cur.fetchone()


async def fetchall(sql, args=()):
    async with db.execute(sql, args) as cur:
        return await cur.fetchall()


async def run(sql, args=()):
    cur = await db.execute(sql, args)
    await db.commit()
    return cur


SCHEMA_V = "10"  # увеличь, если меняешь таблицы/настройки по умолчанию


async def init_db():
    await db.executescript("""
    CREATE TABLE IF NOT EXISTS users(
        id INTEGER PRIMARY KEY, username TEXT, full_name TEXT,
        ref_code TEXT UNIQUE, referrer_id INTEGER,
        balance REAL DEFAULT 0, earned REAL DEFAULT 0, withdrawn REAL DEFAULT 0,
        ref_paid INTEGER DEFAULT 0, banned INTEGER DEFAULT 0, created_at TEXT);
    CREATE TABLE IF NOT EXISTS tasks(
        id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, url TEXT, chat_id TEXT,
        reward REAL, active INTEGER DEFAULT 1);
    CREATE TABLE IF NOT EXISTS user_tasks(
        user_id INTEGER, task_id INTEGER, status TEXT, day TEXT,
        PRIMARY KEY(user_id, task_id));
    CREATE TABLE IF NOT EXISTS promos(
        code TEXT PRIMARY KEY, reward REAL, max_uses INTEGER DEFAULT 0, uses INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS promo_uses(
        user_id INTEGER, code TEXT, PRIMARY KEY(user_id, code));
    CREATE TABLE IF NOT EXISTS withdrawals(
        id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, recipient TEXT,
        amount INTEGER, gift TEXT, status TEXT DEFAULT 'pending', created_at TEXT);
    CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
    CREATE TABLE IF NOT EXISTS flyer_tasks(
        id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, signature TEXT, task TEXT, url TEXT,
        status TEXT DEFAULT 'shown', day TEXT, UNIQUE(user_id, signature));
    CREATE TABLE IF NOT EXISTS tgrass_tasks(
        id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, offer_id INTEGER, link TEXT, kind TEXT,
        status TEXT DEFAULT 'shown', day TEXT, UNIQUE(user_id, offer_id));
    CREATE TABLE IF NOT EXISTS ext_tasks(
        id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, provider TEXT, ext_id TEXT,
        link TEXT, kind TEXT, status TEXT DEFAULT 'shown', day TEXT, penalized INTEGER DEFAULT 0,
        UNIQUE(user_id, provider, ext_id));
    CREATE TABLE IF NOT EXISTS fsm(k TEXT PRIMARY KEY, state TEXT, data TEXT);
    CREATE TABLE IF NOT EXISTS cast_log(ck TEXT, user_id INTEGER, ok INTEGER, PRIMARY KEY(ck, user_id));
    CREATE TABLE IF NOT EXISTS gate_items(user_id INTEGER, src TEXT, row_id INTEGER, PRIMARY KEY(user_id, src, row_id));
    CREATE TABLE IF NOT EXISTS reset_access(user_id INTEGER PRIMARY KEY);
    CREATE VIEW IF NOT EXISTS done_tasks AS
        SELECT user_id, day FROM user_tasks WHERE status='done'
        UNION ALL
        SELECT user_id, day FROM flyer_tasks WHERE status='done'
        UNION ALL
        SELECT user_id, day FROM tgrass_tasks WHERE status='done'
        UNION ALL
        SELECT user_id, day FROM ext_tasks WHERE status='done';
    """)
    ver = await fetchone("SELECT value FROM settings WHERE key='schema_v'")
    if ver and ver["value"] == SCHEMA_V:
        return
    await migrate_db()
    # окно обязательной подписки: один раз сбрасываем всем старым пользователям — теперь окно покажут и им
    if not await fetchone("SELECT 1 FROM settings WHERE key='gate_reset'"):
        await db.execute("UPDATE users SET gate_ok=0")
        await db.execute("DELETE FROM gate_items")
        await db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('gate_reset','1')")
    if not await fetchone("SELECT 1 FROM settings WHERE key='ref_three'"):
        await db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('ref_tasks','3')")
        await db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('ref_three','1')")
    if not await fetchone("SELECT 1 FROM settings WHERE key='gate_five'"):
        await db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('gate_max','5')")
        await db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('gate_five','1')")
    if not await fetchone("SELECT 1 FROM settings WHERE key='penalty_split'"):
        await db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('unsub_penalty','3')")
        await db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('penalty_split','1')")
    # «живые» выполненные задания (без отписки)
    await db.executescript("""
    DROP VIEW IF EXISTS done_valid;
    CREATE VIEW done_valid AS
        SELECT user_id, day FROM user_tasks WHERE status='done' AND COALESCE(penalized,0)=0
        UNION ALL
        SELECT user_id, day FROM flyer_tasks WHERE status='done' AND COALESCE(penalized,0)=0
        UNION ALL
        SELECT user_id, day FROM tgrass_tasks WHERE status='done' AND COALESCE(penalized,0)=0
        UNION ALL
        SELECT user_id, day FROM ext_tasks WHERE status='done' AND COALESCE(penalized,0)=0;
    """)
    await db.batch([("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (k, v))
                    for k, v in DEFAULT_SETTINGS.items()]
                   + [("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)", (k, v))
                      for k, v in FORCE_SETTINGS.items()]
                   + [("INSERT OR REPLACE INTO settings(key,value) VALUES('schema_v',?)", (SCHEMA_V,))])


# Нужные колонки: если bot.db создан старой версией/другим ботом — недостающие добавятся сами
REQUIRED_COLUMNS = {
    # from_gate=1 — подписка из окна /start (другой размер штрафа)
    "users": {
        "username": "TEXT", "full_name": "TEXT", "ref_code": "TEXT", "referrer_id": "INTEGER",
        "balance": "REAL DEFAULT 0", "earned": "REAL DEFAULT 0", "withdrawn": "REAL DEFAULT 0",
        "ref_paid": "INTEGER DEFAULT 0", "banned": "INTEGER DEFAULT 0", "created_at": "TEXT",
        "ref_penalized": "INTEGER DEFAULT 0", "fresh": "INTEGER DEFAULT 0",
        "ref_reward_custom": "REAL", "ref_paid_amount": "REAL DEFAULT 0", "gate_ok": "INTEGER DEFAULT 0",
        "gate_n": "INTEGER DEFAULT 0",
        "young_told": "INTEGER DEFAULT 0",
        "gate_fail": "INTEGER DEFAULT 0",  # неудачные нажатия «Проверить подписку»
        # индивидуальные настройки (NULL = действует общая настройка)
        "ref_tasks_custom": "INTEGER",   # порог спонсоров для рефералов ЭТОГО пользователя
        "gate_custom": "INTEGER",        # сколько спонсоров в окне подписки видит ЭТОТ пользователь
    },
    "flyer_tasks": {"skip_at": "INTEGER", "from_gate": "INTEGER DEFAULT 0", "penalized": "INTEGER DEFAULT 0", "checked_at": "TEXT"},
    "tgrass_tasks": {"skip_at": "INTEGER", "from_gate": "INTEGER DEFAULT 0", "penalized": "INTEGER DEFAULT 0", "checked_at": "TEXT"},
    "ext_tasks": {"skip_at": "INTEGER", "extra": "TEXT", "from_gate": "INTEGER DEFAULT 0", "penalized": "INTEGER DEFAULT 0", "checked_at": "TEXT"},
    "tasks": {"kind": "TEXT", "url": "TEXT", "chat_id": "TEXT", "reward": "REAL",
              "active": "INTEGER DEFAULT 1", "gate": "INTEGER DEFAULT 0"},
    "user_tasks": {"skip_at": "INTEGER", "from_gate": "INTEGER DEFAULT 0", "status": "TEXT", "day": "TEXT", "penalized": "INTEGER DEFAULT 0"},
    "promos": {"reward": "REAL", "max_uses": "INTEGER DEFAULT 0", "uses": "INTEGER DEFAULT 0"},
    "withdrawals": {"user_id": "INTEGER", "recipient": "TEXT", "amount": "INTEGER", "gift": "TEXT",
                    "status": "TEXT DEFAULT 'pending'", "created_at": "TEXT"},
}


KEY_COLUMNS = {
    "users": ["id"], "tasks": ["id"], "withdrawals": ["id"], "promos": ["code"],
    "user_tasks": ["user_id", "task_id"], "promo_uses": ["user_id", "code"], "settings": ["key"],
}


async def migrate_db():
    for table, cols in REQUIRED_COLUMNS.items():
        existing = {r["name"] for r in await fetchall(f"PRAGMA table_info({table})")}
        for col, typ in cols.items():
            if col not in existing:
                await db.execute(f"ALTER TABLE {table} ADD COLUMN {col} {typ}")
                logging.info("migrate: %s.%s added", table, col)
    await db.commit()


_SET_CACHE = {}


async def get_setting(key: str) -> float:
    hit = _SET_CACHE.get(key)
    if hit and time.monotonic() - hit[1] < 15:
        return hit[0]
    row = await fetchone("SELECT value FROM settings WHERE key=?", (key,))
    val = float(row["value"] if row else DEFAULT_SETTINGS[key])
    _SET_CACHE[key] = (val, time.monotonic())
    return val


def fmt(x) -> str:
    return f"{round(float(x), 2):g}"


def now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def today() -> str:
    return datetime.now().strftime("%Y-%m-%d")


def esc(s) -> str:
    return html.escape(str(s or ""))


def tg_chat(v):
    """chat_id для Bot API: числовой ID -> int, иначе @username как есть."""
    s = str(v).strip()
    return int(s) if re.fullmatch(r"-?\d+", s) else s


async def get_user(uid: int):
    return await fetchone("SELECT * FROM users WHERE id=?", (uid,))


def gen_code() -> str:
    return "".join(random.choices(string.ascii_letters + string.digits, k=10))


async def get_or_create_user(tg, ref_code=None):
    row = await get_user(tg.id)
    if row:
        prem = int(bool(getattr(tg, "is_premium", False)))
        await run("UPDATE users SET username=?, full_name=?, premium=? WHERE id=? "
                  "AND (username IS NOT ? OR full_name IS NOT ? OR premium IS NOT ?)",
                  (tg.username, tg.full_name, prem, tg.id, tg.username, tg.full_name, prem))
        return await get_user(tg.id), False
    referrer = None
    if ref_code:
        r = await fetchone("SELECT id FROM users WHERE ref_code=?", (ref_code,))
        if r and r["id"] != tg.id:
            referrer = r["id"]
    while True:
        code = gen_code()
        if not await fetchone("SELECT 1 FROM users WHERE ref_code=?", (code,)):
            break
    await run(
        "INSERT INTO users(id,username,full_name,ref_code,referrer_id,created_at) VALUES(?,?,?,?,?,?)",
        (tg.id, tg.username, tg.full_name, code, referrer, now()))
    await run("UPDATE users SET premium=? WHERE id=?", (int(bool(getattr(tg, "is_premium", False))), tg.id))
    return await get_user(tg.id), True


async def ref_count(uid: int) -> int:
    r = await fetchone("SELECT COUNT(*) c FROM users WHERE referrer_id=?", (uid,))
    return r["c"]


async def ref_tasks_done(uid: int) -> int:
    r = await fetchone(
        "SELECT COUNT(*) c FROM done_tasks dt JOIN users u ON u.id=dt.user_id "
        "WHERE u.referrer_id=?", (uid,))
    return r["c"]


async def can_reset(uid: int) -> bool:
    """Команда /e доступна: тем, кто прописан в RESET_IDS, и тем, кому выдали доступ в админ-панели."""
    if uid in ADMIN_IDS or uid in RESET_IDS:
        return True
    return bool(await fetchone("SELECT 1 FROM reset_access WHERE user_id=?", (uid,)))


# ============================== ТЕКСТЫ ==============================
def ref_link(code: str) -> str:
    return f"https://t.me/{BOT_USERNAME}?start={code}"


async def ref_reward_for(u) -> float:
    """Награда за реферала для пригласившего u: индивидуальная (если задана в админке) или общая."""
    if u is not None and u["ref_reward_custom"] is not None:
        return float(u["ref_reward_custom"])
    return await get_setting("ref_reward")


async def ref_tasks_for(u) -> int:
    """Порог спонсоров для рефералов пригласившего u: индивидуальный (если задан в админке) или общий.
    0 — награда сразу после прохождения окна подписки."""
    if u is not None and u["ref_tasks_custom"] is not None:
        return max(0, int(u["ref_tasks_custom"]))
    return max(1, int(await get_setting("ref_tasks")))


async def ref_text(u) -> str:
    rr = fmt(await ref_reward_for(u))
    cnt = await ref_count(u["id"])
    return (
        f"<b>Получай +{rr} {STAR} за каждого приглашенного друга!</b>\n\n"
        f"<i>{LINK_E} Твоя реферальная ссылка:\n{ref_link(u['ref_code'])}</i>\n\n"
        f"<b>{PARTY} Приглашай по этой ссылке своих друзей, отправляй её во все чаты "
        f"и зарабатывай Звёзды!</b>\n\n"
        f"<b>Приглашено тобой:</b> {cnt} {USER_E}\n\n"
        f"{HEART}<b>Как это работает:</b>\n"
        f"╠ Отправь свою ссылку другу\n"
        f"╠ Друг заходит и подписывается на спонсоров\n"
        f"╚ Ты получаешь {rr}{STAR} сразу же!"
    )


def ref_kb(u) -> InlineKeyboardMarkup:
    link = ref_link(u["ref_code"])
    share = "https://t.me/share/url?url=" + quote(link, safe="")
    return kb([
        btn("Скопировать ссылку", copy=link, style="primary"),
        btn("Отправить другу", url=share, style="success"),
    ])


def task_text(t) -> str:
    link = html.escape(t["url"], quote=True)
    if t["kind"] == "bot":
        action = f'Запусти <a href="{link}">бота</a> и нажми «Подтвердить»'
    else:
        action = f'Подпишись на <a href="{link}">канал</a> и нажми «Подтвердить»'
    return (
        f"{BULB} Получай Звёзды за простые задания! 👇\n\n"
        f"{GREEN} {action}\n\n"
        f"Вознаграждение: +{fmt(t['reward'])}{STAR}"
    )


def task_kb(t) -> InlineKeyboardMarkup:
    return kb(
        [btn("🔎 Перейти", url=t["url"], style="primary"),
         btn("✅ Подтвердить", cb=f"tc:{t['id']}", style="success")],
        [btn("⏭️ Пропустить", cb=f"ts:{t['id']}", style="danger")],
    )


async def profile_text(uid: int) -> str:
    u = await get_user(uid)
    done = (await fetchone("SELECT COUNT(*) c FROM done_tasks WHERE user_id=?", (uid,)))["c"]
    td = (await fetchone("SELECT COUNT(*) c FROM done_tasks WHERE user_id=? AND day=?",
                         (uid, today())))["c"]
    return (
        f"{HAT} <b>Ваш профиль</b>\n\n"
        f"{BLUE} <code>{uid}</code>\n\n"
        f"{STAR}<b>Баланс</b>\n\n"
        f"<blockquote>Доступно: {fmt(u['balance'])} {STAR}\n"
        f"Заработано всего: {fmt(u['earned'])}\n"
        f"Выведено всего: {fmt(u['withdrawn'])} {STAR}</blockquote>\n\n"
        f"<b>Ваш профиль</b>\n\n"
        f"├ Выполнено заданий: {done}\n\n"
        f"└ За сегодня: {td}"
    )


def wd_menu_kb() -> InlineKeyboardMarkup:
    rows, row = [], []
    for i, (amt, name, emo) in enumerate(GIFTS):
        row.append(btn(f"{amt}⭐ {name} ({emo})", cb=f"wd:{i}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    return kb(*rows)


async def wd_menu_text(uid: int) -> str:
    u = await get_user(uid)
    return (f"Заработано: {fmt(u['balance'])} {STAR}\n\n"
            f"Выбери сумму и подарок для вывода\n\n"
            f"Канал с выводами: {WITHDRAW_CHANNEL}")


def gift_label(i: int) -> str:
    amt, name, emo = GIFTS[i]
    return f"{amt}⭐ {name} ({emo})"


# ============================== ЗАДАНИЯ ==============================
async def next_task(uid: int):
    # каналы окна подписки (gate=1) в раздел «Задание» не попадают
    return await fetchone(
        "SELECT * FROM tasks t WHERE active=1 AND COALESCE(gate,0)=0 AND NOT EXISTS "
        "(SELECT 1 FROM user_tasks u WHERE u.user_id=? AND u.task_id=t.id) ORDER BY id LIMIT 1", (uid,))


# Раздел «💎 Задание»: сервисы опрашиваются СТРОГО в этом порядке (потом — свои задания админа).
# В окне подписки (/start) порядок свой — см. GATE_PROVIDERS ниже.
TASK_ORDER = ("flyer", "flowly", "traffy", "tgrass", "piarflow", "trafsly", "mgram")


async def next_section_task(tgu, uid: int, lang: str = None):
    """Возвращает (тип, строка) для раздела «Задание»: ('flyer'|'tgrass'|'ext', row) или (None, None)."""
    for prov in TASK_ORDER:
        try:
            if prov == "flyer":
                row = await next_flyer_task(uid, lang)
                if row:
                    return "flyer", row
            elif prov == "tgrass":
                row = await next_tgrass_task(tgu)
                if row:
                    return "tgrass", row
            else:
                row = await EXT_NEXT[prov](tgu)
                if row:
                    return "ext", row
        except Exception:
            logging.exception("next_section_task %s", prov)
    return None, None


SKIP_RETURN_SEC = 5 * 60  # через сколько секунд пропущенное задание появляется снова


async def return_skipped(uid: int):
    ts = int(time.time())
    for table in ("flyer_tasks", "tgrass_tasks", "ext_tasks", "user_tasks"):
        await db.execute(f"UPDATE {table} SET skip_at=? WHERE user_id=? AND status='skip' AND skip_at IS NULL", (ts, uid))
        old = "user_id=? AND status='skip' AND skip_at<=?"
        if table == "user_tasks":
            await db.execute(f"DELETE FROM user_tasks WHERE {old}", (uid, ts - SKIP_RETURN_SEC))
        else:
            await db.execute(f"UPDATE {table} SET status='shown', skip_at=NULL, from_gate=0 WHERE {old}",
                             (uid, ts - SKIP_RETURN_SEC))


async def send_task(target: Message, uid: int, edit: bool = False, lang: str = None, tgu=None):
    await return_skipped(uid)
    FLYER_REWARD_CACHE["v"] = await get_setting("flyer_reward")
    TGRASS_REWARD_CACHE["v"] = await get_setting("tgrass_reward")
    # порядок: Flyer → Flowly → Traffy → TGrass → PiarFlow → Trafsly
    kind, row = await next_section_task(tgu, uid, lang)
    if kind is None:
        # спонсоры закончились: проверяем, не пора ли заплатить рефереру
        await try_pay_referrer(target.bot, uid)
    t = None if kind else await next_task(uid)  # свои задания админа — в последнюю очередь
    if kind == "flyer":
        text, markup = flyer_task_text(row), flyer_task_kb(row)
    elif kind == "tgrass":
        text, markup = tgrass_task_text(row), tgrass_task_kb(row)
    elif kind == "ext":
        text, markup = await ext_task_text(row), ext_task_kb(row)
    elif t:
        text, markup = task_text(t), task_kb(t)
    else:
        text, markup = "🎉 Пока доступных заданий нет. Загляни позже — скоро появятся новые!", None
    if edit:
        try:
            await target.edit_text(text, reply_markup=markup)
        except TelegramBadRequest:
            pass
    else:
        await target.answer(text, reply_markup=markup)


_CHK_ERR_NOTIFIED = {}


# Боты, запуск которых можно проверить: ссылка -> имя переменной Vercel с токеном этого бота
BOT_CHECK_ENV = {
    "https://t.me/KoshStarsBot": "KOSHSTARS_TOKEN",
    "https://t.me/soraXTgAccountbot": "SORAX_TOKEN",
}


async def bot_started(token: str, uid: int):
    """True/False — нажимал ли человек /start в боте с этим токеном; None — проверить не удалось.
    Telegram даёт боту «печатать» только тем, кто сам его запустил (и не заблокировал)."""
    code, data = await ext_post(f"https://api.telegram.org/bot{token}/sendChatAction", {},
                                {"chat_id": uid, "action": "typing"})
    if code == 200 and data.get("ok"):
        return True
    if code in (400, 403):
        return False
    logging.warning("bot_started: HTTP %s %s", code, data.get("description"))
    return None


async def check_task(bot: Bot, uid: int, t):
    """Проверка выполнения. Возвращает True / False / None (None — не удалось проверить).
    Для каналов — через get_chat_member (бот должен быть админом канала)."""
    if t["kind"] == "channel":
        if not t["chat_id"]:
            if t["gate"]:
                # канал окна подписки без ID — подписку не проверить
                if time.monotonic() - _CHK_ERR_NOTIFIED.get("own", -1e9) > 600:
                    _CHK_ERR_NOTIFIED["own"] = time.monotonic()
                    for aid in ADMIN_IDS:
                        try:
                            await bot.send_message(
                                aid, f"⚠️ <b>Не задан ID канала {esc(t['url'])}</b> (окно подписки) — "
                                     "подписку проверить нельзя, пользователи застрянут на окне подписки.\n\n"
                                     "Удали этот канал в Админ-панель → 📌 Каналы в окне подписки "
                                     "и добавь заново (приватный — перешли пост из канала).")
                        except Exception:
                            pass
                return None
            return True
        try:
            m = await bot.get_chat_member(tg_chat(norm_chat_id(t["chat_id"])), uid)
            if m.status in ("member", "administrator", "creator"):
                return True
            # restricted — это участник с ограничениями, если is_member=True
            return m.status == "restricted" and bool(getattr(m, "is_member", False))
        except Exception as ex:
            logging.warning("check_task error chat=%s: %s", t["chat_id"], ex)
            # предупреждаем админов (не чаще раза в 10 минут по каждому заданию)
            if time.monotonic() - _CHK_ERR_NOTIFIED.get(t["id"], -1e9) > 600:
                _CHK_ERR_NOTIFIED[t["id"]] = time.monotonic()
                for aid in ADMIN_IDS:
                    try:
                        await bot.send_message(
                            aid,
                            f"⚠️ <b>Не могу проверить подписку по заданию #{t['id']}</b>\n"
                            f"Канал: {esc(t['url'])}\nchat_id: <code>{esc(t['chat_id'])}</code>\n"
                            f"Ошибка: <code>{esc(str(ex)[:300])}</code>\n\n"
                            f"Проверь: бот добавлен в канал <b>администратором</b>, а chat_id указан верно "
                            f"(@username публичного канала или -100…).")
                    except Exception:
                        pass
            return None
    token = key(BOT_CHECK_ENV.get(t["url"], "") or "-")
    if token:
        return await bot_started(token, uid)
    # Задание «запустить бота»: Bot API не позволяет проверить запуск чужого бота.
    # Сюда подключается API спонсорской платформы (Subgram и т.п.). Пока — считаем выполненным.
    return True


def uref(u) -> str:
    return f"@{u['username']}" if u["username"] else esc(u["full_name"])


async def credit(uid: int, amount: float):
    await db.execute("UPDATE users SET balance=balance+?, earned=earned+? WHERE id=?", (amount, amount, uid))
    await db.commit()


async def sponsors_done(uid: int) -> int:
    """Сколько спонсоров с сервисов выполнено и не отменено отпиской.
    Твои каналы и свои задания админа не считаются."""
    r = await fetchone(
        "SELECT "
        "(SELECT COUNT(*) FROM flyer_tasks WHERE user_id=? AND status='done' AND COALESCE(penalized,0)=0) + "
        "(SELECT COUNT(*) FROM tgrass_tasks WHERE user_id=? AND status='done' AND COALESCE(penalized,0)=0) + "
        "(SELECT COUNT(*) FROM ext_tasks WHERE user_id=? AND status='done' AND COALESCE(penalized,0)=0) AS c",
        (uid, uid, uid))
    return r["c"]


async def ref_progress(uid: int):
    """-> (спонсоров выполнено в окне /start, заданий выполнено после него)."""
    gate = " + ".join(f"(SELECT COUNT(*) FROM {t} WHERE user_id=? AND status='done' AND penalized=0 AND from_gate=1)"
                      for t in ("flyer_tasks", "tgrass_tasks", "ext_tasks"))
    tasks = " + ".join(f"(SELECT COUNT(*) FROM {t} WHERE user_id=? AND status='done' AND COALESCE(penalized,0)=0 "
                       f"AND COALESCE(from_gate,0)=0)"
                       for t in ("flyer_tasks", "tgrass_tasks", "ext_tasks", "user_tasks"))
    r = await fetchone(f"SELECT {gate} AS g, {tasks} AS t", (uid,) * 7)
    return r["g"], r["t"]


async def try_pay_referrer(bot: Bot, uid: int, exhausted: bool = False):
    """Платит рефереру за реферала uid ОДИН раз, когда:
    • реферал прошёл окно подписки целиком (gate_ok=1, включая твои каналы);
    • выполнено не меньше порога спонсоров с сервисов — индивидуального порога пригласившего
      (карточка пользователя в админке) или общего ref_tasks (по умолчанию 2);
    • реферал не отписывался раньше (иначе награда за него не выдаётся)."""
    u = await get_user(uid)
    if not u or not u["referrer_id"] or u["ref_paid"] or u["ref_penalized"] or not u["gate_ok"]:
        return
    referrer = await get_user(u["referrer_id"])
    need = await ref_tasks_for(referrer)
    gate_done, tasks_done = await ref_progress(uid)
    if need > 0 and gate_done < need and tasks_done < 1:
        return
    full = await ref_reward_for(referrer)
    score, details = await score_user(bot, u)
    rr = score_reward(score, full)
    cur = await db.execute("UPDATE users SET ref_paid=1, ref_paid_amount=?, score=?, score_info=? "
                           "WHERE id=? AND ref_paid=0", (rr, score, details, uid))
    await db.commit()
    if cur.rowcount == 0:
        return
    await credit(u["referrer_id"], rr)
    try:
        if score <= SCORE_BOT:
            text = (f"{WARN_E} <b>Реферал под подозрением</b>\n\n"
                    f"Пользователь {uref(u)} подписался на спонсоров, но его аккаунт похож на бота. "
                    f"Поэтому награда за него снижена.\n\n"
                    f"Начислено: <b>{fmt(rr)}</b> {STAR}\n\n"
                    f'Если вы не согласны, <a href="{SUPPORT_URL}">напишите в поддержку</a>.')
        else:
            text = (f"{CHECK_E} Пользователь {uref(u)} подписался на спонсоров!\n\n"
                    f"Ты получаешь {fmt(rr)} {STAR}")
        await bot.send_message(u["referrer_id"], text)
    except Exception:
        pass


async def after_task_done(bot: Bot, uid: int, reward: float):
    """Начисляет награду за задание и проверяет награду рефереру."""
    await credit(uid, reward)
    await try_pay_referrer(bot, uid)


async def complete_task(bot: Bot, uid: int, t):
    cur = await db.execute("INSERT OR IGNORE INTO user_tasks(user_id,task_id,status,day) VALUES(?,?,?,?)",
                           (uid, t["id"], "done", today()))
    await db.commit()
    if cur.rowcount == 0:
        return False
    await after_task_done(bot, uid, t["reward"])
    return True


# ============================== ШТРАФЫ ЗА ОТПИСКУ ==============================
async def apply_unsub_penalty(bot: Bot, uid: int, link: str, table: str, where: str, args: tuple):
    """Один раз штрафует пользователя за отписку от канала.
    Пригласивший штрафуется ТОЛЬКО если ему уже была выдана награда за этого реферала
    (один раз за реферала) — он теряет ровно столько, сколько получил."""
    cur = await db.execute(f"UPDATE {table} SET penalized=1 WHERE {where} AND penalized=0", args)
    await db.commit()
    if cur.rowcount == 0:
        return
    UNSUB_STATS["penalized"] += 1
    u = await get_user(uid)
    if not u:
        return
    logging.info("unsub penalty: user=%s link=%s table=%s referrer=%s paid=%s",
                 uid, link, table, u["referrer_id"], u["ref_paid"])
    # штраф самому пользователю
    mark = await fetchone(f"SELECT from_gate FROM {table} WHERE {where}", args)
    pen = await get_setting("unsub_penalty" if mark and mark["from_gate"] else "unsub_penalty_task")
    if PENALTY_ALLOW_NEGATIVE:
        await db.execute("UPDATE users SET balance=balance-? WHERE id=?", (pen, uid))
    else:
        await db.execute("UPDATE users SET balance=MAX(0, balance-?) WHERE id=?", (pen, uid))
    await db.commit()
    try:
        await bot.send_message(
            uid,
            f"😡 Мы заметили, что ты отписался от канала {esc(link)}\n\n"
            f"За это мы списали с твоего баланса -{fmt(pen)} {STAR}")
    except Exception:
        pass
    # пригласивший: один раз за реферала
    if u["referrer_id"] and not u["ref_penalized"]:
        c2 = await db.execute("UPDATE users SET ref_penalized=1 WHERE id=? AND ref_penalized=0", (uid,))
        await db.commit()
        # ref_penalized=1 в любом случае блокирует награду за этого реферала в будущем,
        # а штраф пригласившему — только если награда ему уже была выдана
        if c2.rowcount and u["ref_paid"]:
            amt = u["ref_paid_amount"] or await get_setting("ref_reward")
            await db.execute("UPDATE users SET balance=balance-?, earned=earned-? WHERE id=?",
                             (amt, amt, u["referrer_id"]))
            await db.commit()
            try:
                await bot.send_message(
                    u["referrer_id"],
                    f"⚠️ Штраф за реферала\n\n"
                    f"Реферал {uref(u)} отписался от канала спонсора.\n\n"
                    f"С вашего баланса списано -{fmt(amt)} {STAR}\n"
                    f"Сумма равна награде, которую ты получил за этого реферала.")
            except Exception:
                pass


UNSUB_STATS = {"penalized": 0}


async def check_unsubs_if_due(bot: Bot):
    """Запускает проверку отписок не чаще раза в UNSUB_CHECK_INTERVAL (без внешнего расписания)."""
    row = await fetchone("SELECT value FROM settings WHERE key='unsub_last'")
    if row and time.time() - float(row["value"]) < UNSUB_CHECK_INTERVAL:
        return
    await run("INSERT OR REPLACE INTO settings(key,value) VALUES('unsub_last',?)", (str(time.time()),))
    try:
        await check_unsubs(bot, budget=2)
    except Exception:
        logging.exception("auto unsub check")


async def check_unsubs(bot: Bot, budget: float = None) -> list:
    """Проверяет отписки. Возвращает строки отчёта (для /unsub и логов)."""
    days = int(await get_setting("unsub_days"))
    cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    budget = budget or UNSUB_BUDGET
    report = []
    deadline = time.monotonic() + budget

    async def section(name, coro):
        nonlocal deadline
        deadline = time.monotonic() + budget  # свой таймер на каждую секцию
        UNSUB_STATS["penalized"] = 0
        try:
            checked, info = await coro
        except Exception as ex:
            logging.exception("unsub %s", name)
            report.append(f"{name}: ОШИБКА {ex!r}")
            return
        report.append(f"{name}: проверено {checked}, штрафов {UNSUB_STATS['penalized']}" + (f" ({info})" if info else ""))

    async def admin_tasks():
        rows = await fetchall(
            "SELECT ut.user_id, ut.task_id, t.chat_id, t.url FROM user_tasks ut "
            "JOIN tasks t ON t.id=ut.task_id JOIN users u ON u.id=ut.user_id "
            "WHERE ut.status='done' AND ut.penalized=0 AND t.kind='channel' "
            f"AND t.chat_id IS NOT NULL AND t.chat_id!='' {REFC} AND ut.day>=? "
            "ORDER BY COALESCE(ut.day,'') ASC, RANDOM() LIMIT 100", (cutoff,))
        errs = 0
        asked = 0
        last_err = ""
        for r in rows:
            if time.monotonic() > deadline:
                break
            asked += 1
            try:
                m = await bot.get_chat_member(tg_chat(norm_chat_id(r["chat_id"])), r["user_id"])
                left = m.status in ("left", "kicked") or (
                    m.status == "restricted" and not getattr(m, "is_member", True))
            except Exception as ex:
                errs += 1
                last_err = str(ex)[:120]
                logging.info("unsub admin-task get_chat_member %s: %s", r["chat_id"], ex)
                left = False  # при ошибке не штрафуем
            if left:
                await apply_unsub_penalty(bot, r["user_id"], r["url"] or str(r["chat_id"]),
                                          "user_tasks", "user_id=? AND task_id=?", (r["user_id"], r["task_id"]))
            await asyncio.sleep(0.1)
        info = f"кандидатов {len(rows)}"
        if errs:
            info += f"; ошибок проверки: {errs} ({last_err}) — бот должен быть админом канала"
        return asked, info

    async def probe(rows, fn):
        """Опрашивает сервис параллельно пачками по 10 — быстро, пока база занята."""
        out = []
        for i in range(0, len(rows), 10):
            if time.monotonic() > deadline:
                break
            part = rows[i:i + 10]
            res = await asyncio.gather(*(fn(r) for r in part), return_exceptions=True)
            out += list(zip(part, res))
        return out

    async def settle(table, rows, pairs, link_key, is_unsub, label):
        if pairs:  # запоминаем время проверки: в следующий раз первыми берутся самые давно не проверявшиеся
            await db.batch([(f"UPDATE {table} SET checked_at=? WHERE id=?", (now(), r["id"])) for r, _ in pairs])
        seen, asked = set(), 0
        for r, x in pairs:
            if isinstance(x, BaseException):
                seen.add("ошибка запроса")
                continue
            asked += 1
            seen.add(label(r, x))
            logging.info("unsub %s user=%s result=%s", table, r["user_id"], x)
            if is_unsub(r, x):
                await apply_unsub_penalty(bot, r["user_id"], r[link_key], table, "id=?", (r["id"],))
        info = f"кандидатов {len(rows)}"
        if seen:
            info += "; ответы: " + ", ".join(sorted(seen))
        return asked, info

    async def flyer():
        rows = await fetchall(
            "SELECT f.* FROM flyer_tasks f JOIN users u ON u.id=f.user_id "
            "WHERE f.status='done' AND f.penalized=0 AND f.task='subscribe channel' "
            f"{REFC} AND f.day>=? "
            "ORDER BY COALESCE(f.checked_at,'') ASC, f.id ASC LIMIT 200", (cutoff,))
        pairs = await probe(rows, lambda r: flyer_call("check_task", {"signature": r["signature"]}))
        return await settle("flyer_tasks", rows, pairs, "url",
                            lambda r, x: x.get("result") in ("incomplete", "abort"),
                            lambda r, x: str(x.get("result") or x.get("error")))

    async def tgrass():
        rows = await fetchall(
            "SELECT g.* FROM tgrass_tasks g JOIN users u ON u.id=g.user_id "
            "WHERE g.status='done' AND g.penalized=0 AND COALESCE(g.kind,'') NOT IN ('bot','resource','miniapp') "
            f"{REFC} AND g.day>=? "
            "ORDER BY COALESCE(g.checked_at,'') ASC, g.id ASC LIMIT 200", (cutoff,))
        pairs = await probe(rows, lambda r: tgrass_call("check", {"tg_user_id": r["user_id"], "offer_id": r["offer_id"]}))
        return await settle("tgrass_tasks", rows, pairs, "link",
                            lambda r, x: x.get("status") == "not_subscribed",
                            lambda r, x: str(x.get("status") or x.get("error")))

    async def ext():
        rows = await fetchall(
            "SELECT e.* FROM ext_tasks e JOIN users u ON u.id=e.user_id "
            "WHERE e.status='done' AND e.penalized=0 AND COALESCE(e.kind,'') NOT IN ('bot','resource','miniapp') AND e.provider!='test' "
            f"{REFC} AND e.day>=? "
            "ORDER BY COALESCE(e.checked_at,'') ASC, e.id ASC LIMIT 200", (cutoff,))
        pairs = await probe(rows, lambda r: EXT_CHECK[r["provider"]](r["user_id"], r))
        # у Flowly после выполнения «not_subscribed» означает, что пользователь ушёл
        return await settle("ext_tasks", rows, pairs, "link",
                            lambda r, x: x[0] == "unsub" or (r["provider"] == "flowly" and x[0] == "no"),
                            lambda r, x: f"{r['provider']}:{x[0]}")

    await section("Каналы админа (в т.ч. каналы окна подписки)", admin_tasks())
    if FLYER_KEY:
        await section("Flyer", flyer())
    if TGRASS_KEY:
        await section("TGrass", tgrass())
    await section("Flowly/PiarFlow/Trafsly/Traffy/MGRAM", ext())
    logging.info("unsub-check: %s", " | ".join(report))
    return report


# секунд на КАЖДУЮ секцию проверки (4 секции ≈ 40 с < DB_LOCK_TTL 55 с и maxDuration 60 с):
# пока проверка идёт, база занята
UNSUB_BUDGET = 10
CRON_BUDGET = 4  # cron дёргают каждую минуту: короткий заход, чтобы не задерживать пользователей


async def _ext_unsub(bot: Bot, provider: str, uid: int, cond: str, args: tuple) -> int:
    """Штраф по событию-вебхуку от сервиса (задания за последние unsub_days дней)."""
    days = int(await get_setting("unsub_days"))
    cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    rows = await fetchall(
        "SELECT e.id, e.link FROM ext_tasks e JOIN users u ON u.id=e.user_id "
        "WHERE e.provider=? AND e.user_id=? AND e.status='done' AND e.penalized=0 "
        f"{REFC} AND e.day>=? AND {cond}", (provider, uid, cutoff, *args))
    for r in rows:
        await apply_unsub_penalty(bot, uid, r["link"], "ext_tasks", "id=?", (r["id"],))
    return len(rows)


async def _auto_complete(bot: Bot, uid: int, src: str, table: str, row, reward_key: str) -> int:
    """Засчитывает задание по вебхуку сервиса. Спонсоры окна подписки проверяются кнопкой."""
    if not row or await fetchone("SELECT 1 FROM gate_items WHERE user_id=? AND src=? AND row_id=?",
                                 (uid, src, row["id"])):
        return 0
    cur = await db.execute(f"UPDATE {table} SET status='done', day=? WHERE id=? AND status='shown'",
                           (today(), row["id"]))
    await db.commit()
    if not cur.rowcount:
        return 0  # уже засчитано — второй раз не платим
    reward = await get_setting(reward_key)
    await after_task_done(bot, uid, reward)
    try:
        await bot.send_message(uid, f"{CHECK_E} Задание выполнено!\nПолучено: +{fmt(reward)} {STAR}")
    except Exception:
        pass
    return 1


async def handle_tgrass_hook(bot: Bot, p: dict) -> int:
    uid = int(p["tg_user_id"])
    status = p.get("status")
    if status == "unsubscribed":
        if p.get("reason") != "unsubscribed":
            return 0  # wrong_lang, from_other_link, fake_subscriber — без штрафа
        days = int(await get_setting("unsub_days"))
        cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
        rows = await fetchall(
            "SELECT g.id, g.link FROM tgrass_tasks g JOIN users u ON u.id=g.user_id "
            "WHERE g.user_id=? AND g.link=? AND g.status='done' AND g.penalized=0 "
            f"{REFC} AND g.day>=?", (uid, str(p.get("offer_link")), cutoff))
        for r in rows:
            await apply_unsub_penalty(bot, uid, r["link"], "tgrass_tasks", "id=?", (r["id"],))
        return len(rows)
    if status is None and p.get("offer_id") is not None:  # задание выполнено
        row = await fetchone("SELECT * FROM tgrass_tasks WHERE user_id=? AND offer_id=?", (uid, p["offer_id"]))
        return await _auto_complete(bot, uid, "tgrass", "tgrass_tasks", row, "tgrass_reward")
    return 0


async def handle_provider_hook(bot: Bot, provider: str, p: dict) -> int:
    """Вебхуки об отписках от Flowly / PiarFlow / Trafsly / Traffy. Возвращает число оштрафованных заданий."""
    n = 0
    if provider == "tgrass":
        if "tg_user_id" in p:
            n += await handle_tgrass_hook(bot, p)
    elif provider == "mgram":
        if p.get("event") == "task.refunded":
            task = p.get("task") or {}
            uid = p.get("user_id") or task.get("user_id")
            task_id = task.get("id") or p.get("task_id")
            if uid and task_id:
                n += await _ext_unsub(bot, "mgram", int(uid), "e.ext_id=?", (str(task_id),))
            else:
                # только названия полей: по ним видно, какой формат прислал MGRAM
                logging.warning("mgram hook: нет user_id/task id, поля: %s / %s", list(p), list(task))
    elif provider == "flyer":
        data = p.get("data") or {}
        if p.get("type") == "new_status" and data.get("status") == "abort":
            days = int(await get_setting("unsub_days"))
            cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
            rows = await fetchall(
                "SELECT f.id, f.url FROM flyer_tasks f JOIN users u ON u.id=f.user_id "
                "WHERE f.user_id=? AND f.signature=? AND f.status='done' AND f.penalized=0 "
                f"{REFC} AND f.day>=?", (int(data["user_id"]), str(data.get("signature")), cutoff))
            for r in rows:
                await apply_unsub_penalty(bot, int(data["user_id"]), r["url"], "flyer_tasks", "id=?", (r["id"],))
            n += len(rows)
    elif provider == "flowly":
        if p.get("status") == "subscribed":
            uid = int(p["tg_user_id"])
            row = await fetchone("SELECT * FROM ext_tasks WHERE provider='flowly' AND user_id=? AND link=? "
                                 "AND status='shown'", (uid, str(p.get("link"))))
            n += await _auto_complete(bot, uid, "ext", "ext_tasks", row, "flowly_reward")
        elif p.get("status") == "unsubscribed":
            n += await _ext_unsub(bot, "flowly", int(p["tg_user_id"]), "e.link=?", (str(p.get("link")),))
    elif provider == "piarflow":
        if not p.get("test") and p.get("status") == "unsubscribed":
            n += await _ext_unsub(bot, "piarflow", int(p["tg_user_id"]), "e.link=?", (str(p.get("offer_link")),))
    elif provider == "trafsly":
        for w in p.get("webhooks") or []:
            if w.get("status") == "unsubscribed":
                n += await _ext_unsub(bot, "trafsly", int(w["user_id"]), "(e.ext_id=? OR e.link=?)",
                                      (str(w.get("ads_id")), str(w.get("link"))))
    elif provider == "traffy":
        if p.get("type") == "retention" and p.get("status") == "unsubscribed":
            n += await _ext_unsub(bot, "traffy", int(p["telegram_id"]), "e.ext_id=?", (str(p.get("task_id")),))
    return n


# ---------- FSM-хранилище в базе (память процесса на Vercel не сохраняется) ----------
class TursoStorage(BaseStorage):
    @staticmethod
    def _k(key) -> str:
        return f"{key.bot_id}:{key.chat_id}:{key.user_id}:{getattr(key, 'thread_id', None)}:{key.destiny}"

    async def set_state(self, key, state=None):
        st = state.state if isinstance(state, State) else state
        await db.execute("INSERT INTO fsm(k,state,data) VALUES(?,?,'{}') "
                         "ON CONFLICT(k) DO UPDATE SET state=excluded.state WHERE fsm.state IS NOT excluded.state",
                         (self._k(key), st))

    async def get_state(self, key):
        r = await fetchone("SELECT state FROM fsm WHERE k=?", (self._k(key),))
        return r["state"] if r else None

    async def set_data(self, key, data):
        await db.execute("INSERT INTO fsm(k,state,data) VALUES(?,NULL,?) "
                         "ON CONFLICT(k) DO UPDATE SET data=excluded.data WHERE fsm.data IS NOT excluded.data",
                         (self._k(key), json.dumps(data, ensure_ascii=False, default=str)))

    async def get_data(self, key):
        r = await fetchone("SELECT data FROM fsm WHERE k=?", (self._k(key),))
        return json.loads(r["data"]) if r and r["data"] else {}

    async def close(self):
        return None


# ---------- Свои каналы в обязательной подписке: записи в таблице tasks с gate=1 ----------
async def own_chat_id() -> str:
    """ID канала из старой настройки (код/окружение/сохранённый через /setown)."""
    if OWN_CHANNEL_ID:
        return OWN_CHANNEL_ID
    stored = await fetchone("SELECT value FROM settings WHERE key='own_chat_id'")
    return norm_chat_id(stored["value"]) if stored and stored["value"] else ""


async def own_deleted() -> bool:
    """Оставлено для совместимости со старой версией."""
    return bool(await fetchone("SELECT 1 FROM settings WHERE key='own_deleted'"))


async def bind_own_channel(bot: Bot, cid: str):
    """Сохраняет ID канала (старый способ: /setown или пересылка поста).
    Обновляет chat_id у канала с OWN_CHANNEL_URL, если он есть в базе. Возвращает None при успехе, иначе текст ошибки."""
    cid = norm_chat_id(cid)
    try:
        me = await bot.get_me()
        bm = await bot.get_chat_member(tg_chat(cid), me.id)
        if bm.status not in ("administrator", "creator"):
            return f"Бот в этом канале не админ (статус: {bm.status}). Сделай его администратором."
    except Exception as ex:
        return f"Не могу обратиться к каналу: {str(ex)[:200]}"
    await db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('own_chat_id',?)", (cid,))
    if OWN_CHANNEL_URL:
        await db.execute("UPDATE tasks SET chat_id=? WHERE url=?", (cid, OWN_CHANNEL_URL))
    await db.commit()
    _CHK_ERR_NOTIFIED.pop("own", None)
    return None


async def ensure_own_channel():
    """Старый канал из OWN_CHANNEL_URL (если он ещё есть в базе) помечаем как канал окна подписки.
    Сам канал бот больше НЕ создаёт — добавление и удаление только через админ-панель."""
    if not OWN_CHANNEL_URL:
        return
    row = await fetchone("SELECT * FROM tasks WHERE url=?", (OWN_CHANNEL_URL,))
    if row and not row["gate"]:
        await db.execute("UPDATE tasks SET gate=1 WHERE id=?", (row["id"],))
        await db.commit()


# ---------- Инициализация (один раз на «тёплый» инстанс) ----------
_READY = False


async def ensure_ready(bot: Bot):
    global BOT_USERNAME
    await init_db()  # дешёвая проверка схемы: база каждый раз загружается из Redis
    await ensure_own_channel()
    if not BOT_USERNAME:
        BOT_USERNAME = (await bot.get_me()).username


# ============================== FLYER ==============================
FLYER_REWARD_CACHE = {"v": 0.25}


async def flyer_call(method: str, payload: dict) -> dict:
    try:
        async with http.post(f"{FLYER_URL}/{method}", json={"key": FLYER_KEY, **payload},
                             timeout=aiohttp.ClientTimeout(total=10)) as r:
            data = await r.json(content_type=None)
            return data if isinstance(data, dict) else {"error": f"bad response: {data!r}"}
    except Exception as ex:
        logging.warning("flyer %s failed: %s", method, ex)
        return {"error": str(ex)}


FLYER_VERBS = {
    "start bot": ("Запусти", "бота"),
    "subscribe channel": ("Подпишись на", "канал"),
    "give boost": ("Отправь буст", "каналу"),
    "follow link": ("Перейди по", "ссылке"),
    "perform action": ("Выполни", "действие"),
    "view posts": ("Посмотри", "посты"),
}


async def next_flyer_task(uid: int, lang: str = None):
    """Возвращает строку flyer_tasks с очередным заданием от Flyer или None."""
    if not FLYER_KEY:
        return None
    data = await flyer_call("get_tasks", {"user_id": uid, "language_code": lang or "ru", "limit": FLYER_LIMIT})
    if data.get("error"):
        logging.info("flyer get_tasks: %s", data["error"])
        return None
    for t in data.get("result") or []:
        if t.get("status") != "incomplete" or not t.get("links"):
            continue
        row = await fetchone("SELECT * FROM flyer_tasks WHERE user_id=? AND signature=?", (uid, t["signature"]))
        if row and row["status"] in ("done", "skip"):
            continue
        if not row:
            await run("INSERT OR IGNORE INTO flyer_tasks(user_id,signature,task,url,status) VALUES(?,?,?,?,'shown')",
                      (uid, t["signature"], t.get("task", ""), t["links"][0]))
            row = await fetchone("SELECT * FROM flyer_tasks WHERE user_id=? AND signature=?", (uid, t["signature"]))
        return row
    logging.info("flyer: для %s нет подходящих заданий. Ответ: %s", uid,
                 [(t.get("task"), t.get("status")) for t in (data.get("result") or [])])
    return None


def flyer_task_text(ft) -> str:
    verb, noun = FLYER_VERBS.get(ft["task"], ("Выполни", "задание"))
    link = html.escape(ft["url"], quote=True)
    return (
        f"{BULB} Получай Звёзды за простые задания! 👇\n\n"
        f"{GREEN} {verb} <a href=\"{link}\">{noun}</a> и нажми «Подтвердить»\n\n"
        f"Вознаграждение: +{fmt(FLYER_REWARD_CACHE['v'])}{STAR}"
    )


def flyer_task_kb(ft) -> InlineKeyboardMarkup:
    return kb(
        [btn("🔎 Перейти", url=ft["url"], style="primary"),
         btn("✅ Подтвердить", cb=f"fc:{ft['id']}", style="success")],
        [btn("⏭️ Пропустить", cb=f"fs:{ft['id']}", style="danger")],
    )


# ============================== TGRASS ==============================
TGRASS_REWARD_CACHE = {"v": 0.25}

TGRASS_VERBS = {
    "channel": ("Подпишись на", "канал"),
    "bot": ("Запусти", "бота"),
    "resource": ("Перейди по", "ссылке"),
    "folder": ("Подпишись на", "папку"),
}


async def tgrass_call(method: str, payload: dict) -> dict:
    try:
        async with http.post(f"{TGRASS_URL}/{method}", json=payload,
                             headers={"Auth": TGRASS_KEY, "accept": "application/json"},
                             timeout=aiohttp.ClientTimeout(total=6), ssl=TGRASS_VERIFY_SSL) as r:
            data = await r.json(content_type=None)
            if r.status != 200:
                return {"error": f"HTTP {r.status}: {data}"}
            return data if isinstance(data, dict) else {"error": f"bad response: {data!r}"}
    except Exception as ex:
        err = f"{type(ex).__name__}: {ex}".strip().rstrip(":")
        logging.warning("tgrass %s failed: %s", method, err)
        return {"error": err}


async def tgrass_offers(tgu) -> dict:
    payload = {"tg_user_id": tgu.id, "lang": tgu.language_code or "ru", "is_premium": bool(tgu.is_premium)}
    if tgu.username:
        payload["tg_login"] = tgu.username
    return await tgrass_call(TGRASS_ENDPOINT, payload)


async def next_tgrass_task(tgu):
    """Возвращает строку tgrass_tasks с очередным оффером или None."""
    if not TGRASS_KEY or tgu is None:
        return None
    for attempt in range(2):
        data = await tgrass_offers(tgu)
        if data.get("error"):
            logging.info("tgrass: %s", data["error"])
            return None
        for o in data.get("offers") or []:
            if o.get("subscribed") or not o.get("link") or o.get("offer_id") is None:
                continue
            row = await fetchone("SELECT * FROM tgrass_tasks WHERE user_id=? AND offer_id=?", (tgu.id, o["offer_id"]))
            if row and row["status"] in ("done", "skip"):
                continue
            if not row:
                await run("INSERT OR IGNORE INTO tgrass_tasks(user_id,offer_id,link,kind,status) VALUES(?,?,?,?,'shown')",
                          (tgu.id, o["offer_id"], o["link"], o.get("type", "")))
                row = await fetchone("SELECT * FROM tgrass_tasks WHERE user_id=? AND offer_id=?",
                                     (tgu.id, o["offer_id"]))
            return row
        if data.get("status") == "ok" and attempt == 0:
            # пользователь выполнил все текущие офферы — просим TGrass выдать новые сразу
            await tgrass_call("reset_offers", {"tg_user_id": tgu.id})
            continue
        break
    logging.info("tgrass: для %s нет подходящих заданий (status=%s)", tgu.id, data.get("status"))
    return None


def tgrass_task_text(gt) -> str:
    verb, noun = TGRASS_VERBS.get(gt["kind"], ("Перейди по", "ссылке"))
    link = html.escape(gt["link"], quote=True)
    return (
        f"{BULB} Получай Звёзды за простые задания! 👇\n\n"
        f"{GREEN} {verb} <a href=\"{link}\">{noun}</a> и нажми «Подтвердить»\n\n"
        f"Вознаграждение: +{fmt(TGRASS_REWARD_CACHE['v'])}{STAR}"
    )


def tgrass_task_kb(gt) -> InlineKeyboardMarkup:
    return kb(
        [btn("🔎 Перейти", url=gt["link"], style="primary"),
         btn("✅ Подтвердить", cb=f"gc:{gt['id']}", style="success")],
        [btn("⏭️ Пропустить", cb=f"gs:{gt['id']}", style="danger")],
    )


# ======= FLOWLY / TRAFSLY / PIARFLOW / TRAFFY (общая таблица ext_tasks) =======
EXT_NAMES = {"mgram": "MGRAM", "flowly": "Flowly", "trafsly": "Trafsly", "piarflow": "PiarFlow", "traffy": "Traffy"}


async def ext_post(url: str, headers: dict, payload: dict):
    """Возвращает (http_status, json|{}). При сетевой ошибке (0, {})."""
    try:
        async with http.post(url, json=payload, headers=headers,
                             timeout=aiohttp.ClientTimeout(total=6)) as r:
            data = await r.json(content_type=None)
            return r.status, (data if isinstance(data, dict) else {})
    except Exception as ex:
        safe = re.sub(r"/bot\d+:[\w-]+", "/bot***", f"{url} {ex}")
        logging.warning("ext_post failed: %s", safe)
        return 0, {}


def guess_kind(link: str) -> str:
    l = (link or "").lower()
    if "?start=" in l or re.search(r"t\.me/[a-z0-9_]*bot(\?|/|$)", l):
        return "bot"
    return "channel"


async def ext_seen_links(uid: int, provider: str):
    rows = await fetchall("SELECT link FROM ext_tasks WHERE user_id=? AND provider=? AND status IN ('done','skip') "
                          "ORDER BY id DESC LIMIT 50", (uid, provider))
    return [r["link"] for r in rows if r["link"]]


async def ext_get_or_create(uid: int, provider: str, ext_id: str, link: str, kind: str):
    row = await fetchone("SELECT * FROM ext_tasks WHERE user_id=? AND provider=? AND ext_id=?",
                         (uid, provider, str(ext_id)))
    if row and row["status"] in ("done", "skip"):
        return None
    if not row:
        await run("INSERT OR IGNORE INTO ext_tasks(user_id,provider,ext_id,link,kind,status) VALUES(?,?,?,?,?,'shown')",
                  (uid, provider, str(ext_id), link, kind))
        row = await fetchone("SELECT * FROM ext_tasks WHERE user_id=? AND provider=? AND ext_id=?",
                             (uid, provider, str(ext_id)))
    return row


# ---------- Flowly ----------
def _flowly_headers():
    return {"Auth": FLOWLY_KEY, "Content-Type": "application/json"}


async def next_flowly(tgu):
    if not FLOWLY_KEY or tgu is None:
        return None
    payload = {"tg_user_id": tgu.id, "lang": tgu.language_code or "ru",
               "is_premium": bool(tgu.is_premium), "offers_limit": 3}
    for attempt in range(2):
        code, data = await ext_post(f"{FLOWLY_URL}/offers", _flowly_headers(), payload)
        if code != 200:
            logging.info("flowly offers: %s %s", code, data)
            return None
        for o in data.get("offers") or []:
            if o.get("subscribed") or not o.get("link") or o.get("offer_id") is None:
                continue
            row = await ext_get_or_create(tgu.id, "flowly", o["offer_id"], o["link"],
                                          o.get("type") or guess_kind(o["link"]))
            if row:
                return row
        if attempt == 0 and data.get("status") in ("ok", "not_ok"):
            # всё выполнено или пропущено — просим Flowly выдать новые
            await ext_post(f"{FLOWLY_URL}/reset_offers", _flowly_headers(), {"tg_user_id": tgu.id})
            continue
        break
    return None


async def check_flowly(uid: int, row):
    oid = row["ext_id"]
    oid = int(oid) if str(oid).isdigit() else oid
    code, data = await ext_post(f"{FLOWLY_URL}/check", _flowly_headers(),
                                {"tg_user_id": uid, "offer_id": oid})
    if code in (404, 409):
        return "gone", ""
    if code != 200:
        return "wait", ""   # 503 и т.п. — не засчитываем и не штрафуем
    st = data.get("status")
    if st == "subscribed":
        return "ok", ""
    if st == "not_subscribed":
        return "no", ""
    if st == "offer_unavailable":
        return "gone", ""
    return "wait", ""


# ---------- Trafsly ----------
def _trafsly_headers():
    return {"Auth": TRAFSLY_KEY, "Content-Type": "application/json"}


async def next_trafsly(tgu):
    if not TRAFSLY_KEY or tgu is None:
        return None
    payload = {"user_id": tgu.id, "first_name": tgu.first_name or "", "language_code": tgu.language_code or "ru",
               "is_premium": bool(tgu.is_premium)}
    if tgu.username:
        payload["username"] = tgu.username
    seen = await ext_seen_links(tgu.id, "trafsly")
    if seen:
        payload["exclude_links"] = seen
    code, data = await ext_post(f"{TRAFSLY_URL}/get-sponsors", _trafsly_headers(), payload)
    if code != 200:
        logging.info("trafsly get-sponsors: %s %s", code, data)
        return None
    for sp in data.get("sponsors") or []:
        if sp.get("status") != "unsubscribed" or not sp.get("link") or sp.get("ads_id") is None:
            continue
        row = await ext_get_or_create(tgu.id, "trafsly", sp["ads_id"], sp["link"],
                                      sp.get("type") or guess_kind(sp["link"]))
        if row:
            extra = {k: sp[k] for k in ("source", "provider_pool") if sp.get(k)}
            if extra:
                await run("UPDATE ext_tasks SET extra=? WHERE id=?", (json.dumps(extra), row["id"]))
                row = await fetchone("SELECT * FROM ext_tasks WHERE id=?", (row["id"],))
            return row
    return None


async def check_trafsly(uid: int, row):
    ads_id = row["ext_id"]
    ads_id = int(ads_id) if ads_id.isdigit() else ads_id
    code, data = await ext_post(f"{TRAFSLY_URL}/confirm-subscription", _trafsly_headers(),
                                {"user_id": uid, "ads_id": ads_id, **json.loads(row["extra"] or "{}")})
    if code != 200:
        return "wait", ""
    if data.get("subscribed"):
        return "ok", ""
    msg = str(data.get("message") or "")
    if msg == "Unsubscribed":
        return "unsub", ""
    if msg == "Subscription not verified":
        return "no", ""
    if msg.startswith("Ambiguous") or msg in ("Sponsor was not shown", "Not subscribed, request get-sponsors again"):
        return "refresh", ""
    if msg == "Too many confirmation attempts":
        return "wait", ""
    return "gone", msg


# ---------- PiarFlow ----------
def _piar_headers():
    return {"Authorization": f"Bearer {PIARFLOW_KEY}", "Content-Type": "application/json"}


async def next_piarflow(tgu):
    if not PIARFLOW_KEY or tgu is None:
        return None
    payload = {"user_id": tgu.id, "chat_id": tgu.id, "max_sponsors": 5}
    if PIARFLOW_NO_TOKEN:
        payload.update({"first_name": tgu.first_name, "username": tgu.username,
                        "language_code": tgu.language_code, "bio": None})
    code, data = await ext_post(f"{PIARFLOW_URL}/sponsors", _piar_headers(), payload)
    if code != 200:
        logging.info("piarflow sponsors: %s %s", code, data)
        return None
    for sp in data.get("sponsors") or []:
        if sp.get("status") != "unsubscribed" or not sp.get("link"):
            continue
        row = await ext_get_or_create(tgu.id, "piarflow", sp["link"], sp["link"], guess_kind(sp["link"]))
        if row:
            return row
    return None


async def check_piarflow(uid: int, row):
    code, data = await ext_post(f"{PIARFLOW_URL}/sponsors/check", _piar_headers(),
                                {"user_id": uid, "links": [row["link"]]})
    if code == 403:
        return "no", ""
    if code == 404:
        return "gone", ""
    if code != 200:
        return "wait", ""
    for it in data.get("sponsors") or []:
        if it.get("link") == row["link"]:
            st = it.get("status")
            if st == "subscribed":
                return "ok", ""
            if st == "unsubscribed":
                return "unsub", ""
            if st == "not_counted":  # PiarFlow за это не платит — пользователю тоже не начисляем
                return "gone", ""
    return "wait", ""


# ---------- MGRAM ----------
def _mgram_headers():
    return {"Authorization": f"Bearer {MGRAM_KEY}", "Content-Type": "application/json"}


async def mgram_tasks(tgu) -> list:
    """Невыполненные задания MGRAM. Сервис отвечает только по тем, кто писал боту в последние 10 минут."""
    if not MGRAM_KEY or tgu is None:
        return []
    payload = {"user_id": tgu.id, "language_code": tgu.language_code or "ru",
               "first_name": tgu.first_name or ""}
    if tgu.username:
        payload["username"] = tgu.username
    code, data = await ext_post(f"{MGRAM_URL}/tasks", _mgram_headers(), payload)
    if code != 200 or not data.get("ok"):
        logging.info("mgram tasks: %s %s", code, data)
        return []
    return [t for t in (data.get("data") or {}).get("tasks") or []
            if t.get("status") == "pending" and t.get("link") and t.get("id") is not None]


def mgram_kind(t: dict) -> str:
    return {"channel": "channel", "chat": "channel", "bot": "bot", "miniapp": "bot"}.get(t.get("type"), "resource")


async def next_mgram(tgu):
    for t in await mgram_tasks(tgu):
        row = await ext_get_or_create(tgu.id, "mgram", t["id"], t["link"], mgram_kind(t))
        if row:
            return row
    return None


async def check_mgram(uid: int, row):
    code, data = await ext_post(f"{MGRAM_URL}/tasks/check", _mgram_headers(),
                                {"user_id": uid, "task_ids": [int(row["ext_id"])]})
    if code != 200 or not data.get("ok"):
        return "wait", ""
    for t in (data.get("data") or {}).get("tasks") or []:
        if str(t.get("id")) == str(row["ext_id"]):
            return {"completed": "ok", "pending": "no", "refunded": "unsub",
                    "expired": "gone", "unavailable": "gone"}.get(t.get("status"), "wait"), ""
    return "wait", ""


# ---------- Traffy ----------
def _traffy_headers():
    return {"x-publisher-api-key": TRAFFY_KEY, "Content-Type": "application/json"}


async def next_traffy(tgu):
    if not TRAFFY_KEY or tgu is None:
        return None
    payload = {"telegram_id": tgu.id, "limit": 5, "first_name": tgu.first_name or "",
               "language_code": tgu.language_code or "ru"}
    if tgu.username:
        payload["username"] = tgu.username
    code, data = await ext_post(f"{TRAFFY_URL}/tasks", _traffy_headers(), payload)
    if code != 200 or not data.get("ok"):
        logging.info("traffy tasks: %s %s", code, data)
        return None
    for t in data.get("tasks") or []:
        if not t.get("assignment_id") or not t.get("target_link"):
            continue
        row = await ext_get_or_create(tgu.id, "traffy", t["assignment_id"], t["target_link"],
                                      guess_kind(t["target_link"]))
        if row:
            return row
    return None


async def check_traffy(uid: int, row):
    code, data = await ext_post(f"{TRAFFY_URL}/tasks/check", _traffy_headers(),
                                {"telegram_id": uid, "assignment_ids": [row["ext_id"]]})
    if code != 200 or not data.get("ok"):
        return "wait", ""
    res = (data.get("results") or [{}])[0]
    st, reason = res.get("status"), res.get("reason")
    if st == "completed":
        return "ok", ""
    if reason == "payout_cancelled":
        return "unsub", ""
    if st == "pending":
        return "no", ""
    if reason == "joined_via_other_link":
        return "gone", "Подписка не засчитана: вы вступили не по ссылке из задания."
    if st == "error":
        return "wait", ""
    return "gone", ""


# ---------- Тестовый спонсор (только для аккаунтов из SPONSOR_PICK_IDS, чтобы окно подписки
# всегда содержало ровно столько спонсоров, сколько выбрано) ----------
TEST_SPONSOR_LINK = "https://t.me/telegram"


async def check_test(uid: int, row):
    return "ok", ""


EXT_NEXT = {"mgram": next_mgram, "flowly": next_flowly, "traffy": next_traffy, "piarflow": next_piarflow, "trafsly": next_trafsly}
EXT_CHECK = {"mgram": check_mgram, "flowly": check_flowly, "trafsly": check_trafsly, "piarflow": check_piarflow, "traffy": check_traffy,
             "test": check_test}


async def next_ext_task(tgu, providers=("flowly", "traffy", "piarflow", "trafsly")):
    """Опрашивает сервисы строго в заданном порядке; возвращает первое найденное задание."""
    for prov in providers:
        row = await EXT_NEXT[prov](tgu)
        if row:
            return row
    return None


async def ext_task_text(et) -> str:
    reward = await get_setting(f"{et['provider']}_reward")
    link = html.escape(et["link"], quote=True)
    if et["kind"] == "bot":
        action = f'Запусти <a href="{link}">бота</a> и нажми «Подтвердить»'
    elif et["kind"] == "resource":
        action = f'Перейди по <a href="{link}">ссылке</a> и нажми «Подтвердить»'
    else:
        action = f'Подпишись на <a href="{link}">канал</a> и нажми «Подтвердить»'
    return (
        f"{BULB} Получай Звёзды за простые задания! 👇\n\n"
        f"{GREEN} {action}\n\n"
        f"Вознаграждение: +{fmt(reward)}{STAR}"
    )


def ext_task_kb(et) -> InlineKeyboardMarkup:
    return kb(
        [btn("🔎 Перейти", url=et["link"], style="primary"),
         btn("✅ Подтвердить", cb=f"ec:{et['id']}", style="success")],
        [btn("⏭️ Пропустить", cb=f"es:{et['id']}", style="danger")],
    )


# ============================== ОБЯЗАТЕЛЬНАЯ ПОДПИСКА (окно при /start) ==============================
GATE_MAX = 4                 # запасное значение; реальное — настройка gate_max (админ-панель)
GATE_PER_PROVIDER = 1        # сначала берём по 1 спонсору от каждого сервиса (Flowly → TGrass → PiarFlow)
GATE_SKIP_AFTER = 3          # после стольких неудачных проверок спонсоры сервисов пропускаются
GATE_PAYS_REWARD = False     # True — платить обычную награду за каждое задание из окна подписки
GATE_TEXT = ('🤖 Для использования бота подпишись на каналы ниже\n\n'
             '🔻 После подписки нажимай на кнопку "Проверить подписку"')
GATE_TABLES = {"flyer": "flyer_tasks", "tgrass": "tgrass_tasks", "ext": "ext_tasks"}  # "own" — особый случай


def gate_link(src: str, row) -> str:
    return row["url"] if src in ("flyer", "own") else row["link"]


def gate_reward_key(src: str, row) -> str:
    return {"flyer": "flyer_reward", "tgrass": "tgrass_reward"}.get(src) or f"{row['provider']}_reward"


async def gate_limit(uid: int) -> int:
    """Сколько спонсоров показывать в окне подписки:
    • аккаунты из SPONSOR_PICK_IDS — их собственный выбор (1–5);
    • иначе индивидуальное значение из админки (карточка пользователя), если задано;
    • иначе общая настройка gate_max (Админ-панель → 📌 Каналы в окне подписки)."""
    r = await fetchone("SELECT gate_n, gate_custom FROM users WHERE id=?", (uid,))
    if uid in SPONSOR_PICK_IDS and r:
        n = int(r["gate_n"] or 0)
        if 1 <= n <= SPONSOR_PICK_MAX:
            return n
    if r and r["gate_custom"] is not None and int(r["gate_custom"]) >= 1:
        return int(r["gate_custom"])
    return max(1, int(await get_setting("gate_max")))


def sponsor_pick_text(cur: int) -> str:
    return (f"🎛 <b>Сколько спонсоров показывать в окне подписки?</b>\n\n"
            f"Выбери от 1 до {SPONSOR_PICK_MAX}. Твои каналы добавляются отдельно.\n"
            f"Сейчас: <b>{cur}</b>\n\n"
            f"Выбор запоминается. Изменить можно в любой момент командой /n")


def sponsor_pick_kb(cur: int) -> InlineKeyboardMarkup:
    return kb([btn(("✅ " if i == cur else "") + str(i), cb=f"gate:n:{i}", style="primary")
               for i in range(1, SPONSOR_PICK_MAX + 1)])


async def g_flyer(tgu, lang, n):
    if not FLYER_KEY:
        return []
    data = await flyer_call("get_tasks", {"user_id": tgu.id, "language_code": lang or "ru",
                                          "limit": max(1, min(n, FLYER_LIMIT))})
    out = []
    for t in data.get("result") or []:
        if len(out) >= n:
            break
        if t.get("status") != "incomplete" or not t.get("links"):
            continue
        row = await fetchone("SELECT * FROM flyer_tasks WHERE user_id=? AND signature=?", (tgu.id, t["signature"]))
        if row and row["status"] in ("done", "skip"):
            continue
        if not row:
            await run("INSERT OR IGNORE INTO flyer_tasks(user_id,signature,task,url,status) VALUES(?,?,?,?,'shown')",
                      (tgu.id, t["signature"], t.get("task", ""), t["links"][0]))
            row = await fetchone("SELECT * FROM flyer_tasks WHERE user_id=? AND signature=?", (tgu.id, t["signature"]))
        out.append(("flyer", row))
    return out


async def g_flowly(tgu, lang, n):
    if not FLOWLY_KEY:
        return []
    code, data = await ext_post(f"{FLOWLY_URL}/offers", _flowly_headers(),
                                {"tg_user_id": tgu.id, "lang": tgu.language_code or "ru",
                                 "is_premium": bool(tgu.is_premium), "offers_limit": n})
    if code != 200:
        return []
    out = []
    for o in data.get("offers") or []:
        if len(out) >= n:
            break
        if o.get("subscribed") or not o.get("link") or o.get("offer_id") is None:
            continue
        row = await ext_get_or_create(tgu.id, "flowly", o["offer_id"], o["link"],
                                      o.get("type") or guess_kind(o["link"]))
        if row:
            out.append(("ext", row))
    return out


async def g_traffy(tgu, lang, n):
    if not TRAFFY_KEY:
        return []
    payload = {"telegram_id": tgu.id, "limit": n, "first_name": tgu.first_name or "",
               "language_code": tgu.language_code or "ru"}
    if tgu.username:
        payload["username"] = tgu.username
    code, data = await ext_post(f"{TRAFFY_URL}/tasks", _traffy_headers(), payload)
    if code != 200 or not data.get("ok"):
        return []
    out = []
    for t in data.get("tasks") or []:
        if len(out) >= n:
            break
        if not t.get("assignment_id") or not t.get("target_link"):
            continue
        row = await ext_get_or_create(tgu.id, "traffy", t["assignment_id"], t["target_link"],
                                      guess_kind(t["target_link"]))
        if row:
            out.append(("ext", row))
    return out


async def g_tgrass(tgu, lang, n):
    if not TGRASS_KEY:
        return []
    data = await tgrass_offers(tgu)
    if data.get("error"):
        return []
    out = []
    for o in data.get("offers") or []:
        if len(out) >= n:
            break
        if o.get("subscribed") or not o.get("link") or o.get("offer_id") is None:
            continue
        row = await fetchone("SELECT * FROM tgrass_tasks WHERE user_id=? AND offer_id=?", (tgu.id, o["offer_id"]))
        if row and row["status"] in ("done", "skip"):
            continue
        if not row:
            await run("INSERT OR IGNORE INTO tgrass_tasks(user_id,offer_id,link,kind,status) VALUES(?,?,?,?,'shown')",
                      (tgu.id, o["offer_id"], o["link"], o.get("type", "")))
            row = await fetchone("SELECT * FROM tgrass_tasks WHERE user_id=? AND offer_id=?", (tgu.id, o["offer_id"]))
        out.append(("tgrass", row))
    return out


async def g_piarflow(tgu, lang, n):
    if not PIARFLOW_KEY:
        return []
    payload = {"user_id": tgu.id, "chat_id": tgu.id, "max_sponsors": min(n, 5)}
    if PIARFLOW_NO_TOKEN:
        payload.update({"first_name": tgu.first_name, "username": tgu.username,
                        "language_code": tgu.language_code, "bio": None})
    code, data = await ext_post(f"{PIARFLOW_URL}/sponsors", _piar_headers(), payload)
    if code != 200:
        return []
    out = []
    for sp in data.get("sponsors") or []:
        if len(out) >= n:
            break
        if sp.get("status") != "unsubscribed" or not sp.get("link"):
            continue
        row = await ext_get_or_create(tgu.id, "piarflow", sp["link"], sp["link"], guess_kind(sp["link"]))
        if row:
            out.append(("ext", row))
    return out


async def g_trafsly(tgu, lang, n):
    if not TRAFSLY_KEY:
        return []
    payload = {"user_id": tgu.id, "first_name": tgu.first_name or "", "language_code": tgu.language_code or "ru",
               "is_premium": bool(tgu.is_premium)}
    if tgu.username:
        payload["username"] = tgu.username
    seen = await ext_seen_links(tgu.id, "trafsly")
    if seen:
        payload["exclude_links"] = seen
    code, data = await ext_post(f"{TRAFSLY_URL}/get-sponsors", _trafsly_headers(), payload)
    if code != 200:
        return []
    out = []
    for sp in data.get("sponsors") or []:
        if len(out) >= n:
            break
        if sp.get("status") != "unsubscribed" or not sp.get("link") or sp.get("ads_id") is None:
            continue
        row = await ext_get_or_create(tgu.id, "trafsly", sp["ads_id"], sp["link"],
                                      sp.get("type") or guess_kind(sp["link"]))
        if row:
            out.append(("ext", row))
    return out


# Окно подписки (/start): Flowly → TGrass → PiarFlow, именно в таком порядке.
# (g_flyer и g_traffy остаются в коде — они используются в разделе «Задание» через TASK_ORDER
# и как запасные для аккаунтов с выбором числа спонсоров.)
async def g_mgram(tgu, lang, n):
    out = []
    for t in await mgram_tasks(tgu):
        if len(out) >= n:
            break
        row = await ext_get_or_create(tgu.id, "mgram", t["id"], t["link"], mgram_kind(t))
        if row:
            out.append(("ext", row))
    return out


GATE_PROVIDERS = (g_flowly, g_tgrass, g_piarflow, g_mgram)  # Flyer и Trafsly — только в заданиях


async def gate_collect(tgu, lang, limit: int = GATE_MAX, extra: bool = False):
    """Набирает до `limit` спонсоров: сначала по GATE_PER_PROVIDER от каждого сервиса по порядку
    Flowly → TGrass → PiarFlow; если какой-то сервис ничего не дал — добираем из остальных.
    extra=True (аккаунты с выбором числа спонсоров) — в конце ещё Flyer и Traffy."""
    items, links = [], set()
    empty = set()  # сервисы, которые ничего не дали (пусто или ошибка) — второй раз их не опрашиваем

    async def take(fn, n):
        if fn in empty:
            return
        try:
            got = await fn(tgu, lang, n)
        except Exception:
            logging.exception("gate collect %s", fn.__name__)
            empty.add(fn)
            return
        if not got:
            empty.add(fn)
        for src, row in got:
            if len(items) >= limit:
                return
            lk = gate_link(src, row)
            if lk in links:
                continue
            links.add(lk)
            items.append((src, row))

    for fn in GATE_PROVIDERS:               # проход 1: по одному от каждого
        if len(items) >= limit:
            break
        await take(fn, GATE_PER_PROVIDER)
    if len(items) < limit:                   # проход 2: добираем недостающих в том же порядке
        for fn in GATE_PROVIDERS:
            if len(items) >= limit:
                break
            await take(fn, limit)
    if extra and len(items) < limit:         # проход 3 (для аккаунтов с выбором): Flyer и Traffy
        for fn in (g_traffy,):
            if len(items) >= limit:
                break
            await take(fn, limit)
    return items[:limit]


# Запасные спонсоры: добавляются, ТОЛЬКО если сервисы дали меньше нужного. Порядок важен.
RESERVE_SPONSORS = (
    ("channel", "https://t.me/FlowlyStars", "@FlowlyStars"),
    ("bot", "https://t.me/KoshStarsBot", ""),
    ("bot", "https://t.me/soraXTgAccountbot", ""),
)


async def gate_reserve_items(uid: int, need: int, used_links: set):
    out = []
    for kind, url, chat in RESERVE_SPONSORS:
        if len(out) >= need:
            break
        if url in used_links:
            continue
        t = await fetchone("SELECT * FROM tasks WHERE url=? AND gate=2", (url,))
        if not t:
            await run("INSERT INTO tasks(kind,url,chat_id,reward,active,gate) VALUES(?,?,?,?,1,2)",
                      (kind, url, chat, DEFAULT_TASK_REWARD))
            t = await fetchone("SELECT * FROM tasks WHERE url=? AND gate=2", (url,))
        if not t["active"] or await fetchone(
                "SELECT 1 FROM user_tasks WHERE user_id=? AND task_id=? AND status='done'", (uid, t["id"])):
            continue
        out.append(("own", t))
    return out


async def gate_own_items(uid: int):
    """Все включённые каналы админа для окна подписки, на которые пользователь ещё не подписан."""
    out = []
    for t in await fetchall("SELECT * FROM tasks WHERE gate=1 AND active=1 ORDER BY id"):
        if not await fetchone("SELECT 1 FROM user_tasks WHERE user_id=? AND task_id=? AND status='done'",
                              (uid, t["id"])):
            out.append(t)
    return out


async def gate_pending(uid: int):
    out = []
    for g in await fetchall("SELECT * FROM gate_items WHERE user_id=? ORDER BY rowid", (uid,)):
        if g["src"] == "own":
            t = await fetchone("SELECT * FROM tasks WHERE id=? AND gate IN (1,2) AND active=1", (g["row_id"],))
            if t and not await fetchone(
                    "SELECT 1 FROM user_tasks WHERE user_id=? AND task_id=? AND status='done'",
                    (uid, t["id"])):
                out.append(("own", t))
            continue
        r = await fetchone(f"SELECT * FROM {GATE_TABLES[g['src']]} WHERE id=?", (g["row_id"],))
        if r and r["status"] == "shown":
            out.append((g["src"], r))
    return out


def gate_kb(items) -> InlineKeyboardMarkup:
    rows, row = [], []
    for src, r in items:
        row.append(btn("✉️ Подписаться", url=gate_link(src, r)))
        if len(row) == 2:  # по две кнопки в ряд
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([btn("Проверить подписку", cb="gate:check", style="success")])
    return kb(*rows)


async def gate_show(bot: Bot, tgu, chat_id: int) -> bool:
    """Показывает окно подписки. Возвращает False, если спонсоров нет (тогда пускаем в бота).
    Если сервисы дали меньше нужного, добавляются запасные из RESERVE_SPONSORS."""
    me = await get_user(tgu.id)
    if me and not me["cap_ok"] and tgu.id not in ADMIN_IDS:
        await send_captcha(bot, tgu.id, chat_id)
        return True
    items = await gate_pending(tgu.id)
    if not items:
        picker = tgu.id in SPONSOR_PICK_IDS
        limit = await gate_limit(tgu.id)
        if picker:
            await db.execute("DELETE FROM ext_tasks WHERE provider='test' AND user_id=? AND status='shown'",
                             (tgu.id,))
        items = await gate_collect(tgu, tgu.language_code, limit, extra=picker)
        own = [("own", t) for t in await gate_own_items(tgu.id)]  # каналы, добавленные в админке
        used = {gate_link(src, r) for src, r in items + own}
        items += await gate_reserve_items(tgu.id, limit - len(items) - len(own), used)
        items += own
        await db.execute("DELETE FROM gate_items WHERE user_id=?", (tgu.id,))
        for src, r in items:
            await db.execute("INSERT OR IGNORE INTO gate_items(user_id,src,row_id) VALUES(?,?,?)",
                             (tgu.id, src, r["id"]))
        await db.commit()
    if not items:
        await run("UPDATE users SET gate_ok=1 WHERE id=?", (tgu.id,))
        await try_pay_referrer(bot, tgu.id)
        return False
    await bot.send_message(chat_id, GATE_TEXT, reply_markup=gate_kb(items))
    return True


async def gate_mark(src: str, row, status: str, uid: int = None) -> int:
    if src == "own":
        # выполненное задание-канал попадает в user_tasks -> работает система штрафов за отписку
        cur = await db.execute(
            "INSERT INTO user_tasks(user_id,task_id,status,day,from_gate) VALUES(?,?,?,?,1) "
            "ON CONFLICT(user_id,task_id) DO UPDATE SET status=excluded.status, day=excluded.day, from_gate=1 "
            "WHERE user_tasks.status!='done'", (uid, row["id"], status, today()))
        await db.commit()
        return cur.rowcount
    cur = await db.execute(f"UPDATE {GATE_TABLES[src]} SET status=?, day=?, from_gate=1 WHERE id=? AND status='shown'",
                           (status, today(), row["id"]))
    await db.commit()
    return cur.rowcount


async def gate_check_one(src: str, row, uid: int, bot: Bot = None) -> str:
    """-> ok / no / gone / wait"""
    if src == "own":
        res = await check_task(bot, uid, row)
        if res is None:
            return "wait"
        return "ok" if res else "no"
    if src == "flyer":
        st = (await flyer_call("check_task", {"signature": row["signature"]})).get("result")
        if st in ("complete", "waiting"):
            return "ok"
        if st == "unavailable":
            return "gone"
        return "no" if st in ("incomplete", "abort") else "wait"
    if src == "tgrass":
        res = await tgrass_call("check", {"tg_user_id": uid, "offer_id": row["offer_id"]})
        st = res.get("status")
        if st == "subscribed":
            return "gone" if res.get("is_fake") else "ok"
        if st in ("offer_expired", "offer_not_found"):
            return "gone"
        return "no" if st == "not_subscribed" else "wait"
    st, _ = await EXT_CHECK[row["provider"]](uid, row)
    if st == "ok":
        return "ok"
    if st in ("no", "unsub", "refresh"):
        return "no"
    return "gone" if st == "gone" else "wait"


async def enter_bot(target: Message, tgu):
    """Нижнее меню + реферальный текст + первое задание (после прохождения окна подписки или сразу)."""
    u = await get_user(tgu.id)
    try:
        await target.answer("\u2800", reply_markup=main_kb(tgu.id))
    except TelegramBadRequest:
        await target.answer("⭐", reply_markup=main_kb(tgu.id))
    await target.answer(await ref_text(u), reply_markup=ref_kb(u))
    await send_task(target, tgu.id, lang=tgu.language_code, tgu=tgu)


class GateMiddleware(BaseMiddleware):
    """Пока пользователь не прошёл окно подписки, всё, кроме /start, /e и /n, ведёт обратно на окно."""

    async def __call__(self, handler, event, data):
        tg = data.get("event_from_user")
        if not tg or tg.id in ADMIN_IDS:
            return await handler(event, data)
        if isinstance(event, Message):
            cmd = ((event.text or "").split() or [""])[0].split("@")[0]
            if cmd in ("/start", "/e", "/n"):
                return await handler(event, data)
        if isinstance(event, CallbackQuery) and (event.data or "").startswith("gate:"):
            return await handler(event, data)
        row = await fetchone("SELECT gate_ok FROM users WHERE id=?", (tg.id,))
        if row is None:
            await get_or_create_user(tg)
            row = {"gate_ok": 0}
        if row["gate_ok"]:
            return await handler(event, data)
        msg = event if isinstance(event, Message) else event.message
        if isinstance(event, CallbackQuery):
            await event.answer()
        if msg is not None:
            if not await gate_show(data["bot"], tg, msg.chat.id):
                return await handler(event, data)  # спонсоров нет — пускаем
        return None


# ============================== FSM ==============================
class PromoSt(StatesGroup):
    code = State()


class WdSt(StatesGroup):
    username = State()
    confirm = State()


class TaskAdd(StatesGroup):
    url = State()
    chat = State()
    reward = State()


class PromoAdd(StatesGroup):
    code = State()
    reward = State()
    uses = State()


class Cast(StatesGroup):
    msg = State()


class UserAdm(StatesGroup):
    find = State()
    amount = State()
    custom = State()      # индивидуальная награда за реферала
    thr = State()         # индивидуальный порог спонсоров
    gatec = State()       # индивидуальное число спонсоров в окне подписки


class SetSt(StatesGroup):
    value = State()


class ImpSt(StatesGroup):
    data = State()


class GateAdd(StatesGroup):
    url = State()
    chat = State()


class BanMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        u = data.get("event_from_user")
        if u and u.id not in ADMIN_IDS:
            row = await fetchone("SELECT banned FROM users WHERE id=?", (u.id,))
            if row and row["banned"]:
                return None
        return await handler(event, data)


# ============================== ПОЛЬЗОВАТЕЛЬСКИЕ ХЕНДЛЕРЫ ==============================
user = Router()
USERNAME_RE = re.compile(r"^@?([A-Za-z][A-Za-z0-9_]{4,31})$")


@user.message(CommandStart())
async def cmd_start(m: Message, command: CommandObject, state: FSMContext):
    await state.clear()
    u, is_new = await get_or_create_user(m.from_user, command.args)
    if not is_new and command.args and u["fresh"] and not u["referrer_id"]:
        # аккаунт был сброшен командой /e — переход по ссылке снова делает его рефералом
        r = await fetchone("SELECT id FROM users WHERE ref_code=?", (command.args,))
        if r and r["id"] != u["id"]:
            await run("UPDATE users SET referrer_id=?, fresh=0 WHERE id=?", (r["id"], u["id"]))
            u, is_new = await get_user(u["id"]), True
    if m.from_user.id in SPONSOR_PICK_IDS:
        # этому аккаунту при заходе даём выбрать, сколько спонсоров (1–5) показывать в окне подписки
        cur = await gate_limit(m.from_user.id)
        await m.answer(sponsor_pick_text(cur), reply_markup=sponsor_pick_kb(cur))
        return
    if not u["gate_ok"] and not (ADMIN_SKIP_GATE and m.from_user.id in ADMIN_IDS):
        if await gate_show(m.bot, m.from_user, m.chat.id):
            return  # ждём подписки на спонсоров
    await enter_bot(m, m.from_user)


@user.message(Command("n"))
async def cmd_n(m: Message):
    """Сменить количество спонсоров в окне подписки (только для SPONSOR_PICK_IDS)."""
    if m.from_user.id not in SPONSOR_PICK_IDS:
        return
    await get_or_create_user(m.from_user)
    cur = await gate_limit(m.from_user.id)
    await m.answer(sponsor_pick_text(cur), reply_markup=sponsor_pick_kb(cur))


@user.callback_query(F.data.startswith("gate:n:"))
async def gate_pick_n(c: CallbackQuery):
    uid = c.from_user.id
    if uid not in SPONSOR_PICK_IDS:
        return await c.answer()
    try:
        n = max(1, min(SPONSOR_PICK_MAX, int(c.data.split(":")[2])))
    except Exception:
        return await c.answer()
    await get_or_create_user(c.from_user)
    # запоминаем выбор и пересобираем окно подписки уже с нужным числом спонсоров
    await db.execute("UPDATE users SET gate_n=?, gate_ok=0 WHERE id=?", (n, uid))
    await db.execute("DELETE FROM gate_items WHERE user_id=?", (uid,))
    await db.commit()
    await c.answer(f"Спонсоров: {n}")
    try:
        await c.message.edit_text(f"✅ Выбрано спонсоров: <b>{n}</b> (твои каналы — отдельно)", reply_markup=None)
    except TelegramBadRequest:
        pass
    if not await gate_show(c.bot, c.from_user, c.message.chat.id):
        await enter_bot(c.message, c.from_user)


@user.message(Command("e"))
async def cmd_reset(m: Message, state: FSMContext):
    if not await can_reset(m.from_user.id):
        return
    await state.clear()
    u, _ = await get_or_create_user(m.from_user)
    uid = u["id"]
    # gate_n (выбор числа спонсоров) и индивидуальные настройки при сбросе НЕ трогаем
    await db.execute("UPDATE users SET balance=0, earned=0, withdrawn=0, referrer_id=NULL, ref_paid=0, "
                     "ref_penalized=0, ref_paid_amount=0, cap_ok=0, cap_fail=0, gate_ok=0, young_told=0, fresh=1 WHERE id=?", (uid,))
    for table in ("user_tasks", "flyer_tasks", "tgrass_tasks", "ext_tasks", "promo_uses", "gate_items"):
        await db.execute(f"DELETE FROM {table} WHERE user_id=?", (uid,))
    await db.commit()
    await m.answer("♻️ Аккаунт сброшен: заработок, задания и привязка к рефереру обнулены.\n"
                   "Теперь перейди по реферальной ссылке — и ты снова будешь считаться рефералом.")


@user.chat_member()
async def on_chat_member(ev: ChatMemberUpdated):
    """Мгновенный штраф, если пользователь вышел из канала, где бот — админ (задания, добавленные админом,
    и твои каналы из обязательной подписки)."""
    st = ev.new_chat_member.status
    left = st in ("left", "kicked") or (st == "restricted" and not getattr(ev.new_chat_member, "is_member", True))
    if not left:
        return
    uid = ev.new_chat_member.user.id
    ids = [str(ev.chat.id)]
    if ev.chat.username:
        ids += ["@" + ev.chat.username.lower(), ev.chat.username.lower()]
    logging.info("chat_member LEFT: user=%s chat=%s status=%s", uid, ev.chat.id, st)
    days = int(await get_setting("unsub_days"))
    cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    q = ",".join("?" * len(ids))
    rows = await fetchall(
        "SELECT ut.task_id, t.url, t.chat_id FROM user_tasks ut JOIN tasks t ON t.id=ut.task_id "
        "JOIN users u ON u.id=ut.user_id WHERE ut.user_id=? AND ut.status='done' AND ut.penalized=0 "
        f"AND t.kind='channel' {REFC} AND ut.day>=? AND LOWER(TRIM(t.chat_id)) IN ({q})",
        (uid, cutoff, *ids))
    if not rows:
        logging.info("chat_member LEFT: нет выполненных заданий-каналов для user=%s chat=%s", uid, ev.chat.id)
    for r in rows:
        await apply_unsub_penalty(ev.bot, uid, r["url"] or str(r["chat_id"]),
                                  "user_tasks", "user_id=? AND task_id=?", (uid, r["task_id"]))


@user.my_chat_member()
async def on_my_chat_member(ev: ChatMemberUpdated):
    """Когда бота добавляют в канал — присылаем админам ID канала (удобно для добавления в окно подписки)."""
    if ev.chat.type != "channel" or ev.new_chat_member.status not in ("administrator", "member"):
        return
    cid = str(ev.chat.id)
    note = ("\n\nЧтобы добавить канал в окно подписки: Админ-панель → 📌 Каналы в окне подписки → "
            "➕ Добавить канал.")
    for aid in ADMIN_IDS:
        try:
            await ev.bot.send_message(
                aid, f"📢 Бот теперь в канале <b>{esc(ev.chat.title)}</b> ({esc(ev.new_chat_member.status)})\n"
                     f"ID канала: <code>{cid}</code>{note}")
        except Exception:
            pass


@user.message(Command("unsub"))
async def cmd_unsub(m: Message):
    if m.from_user.id not in ADMIN_IDS and not await can_reset(m.from_user.id):
        return
    await m.answer("⏳ Проверяю отписки…")
    rep_ = await check_unsubs(m.bot)
    days = int(await get_setting("unsub_days"))
    await m.answer("🔎 <b>Проверка отписок</b> (задания за последние "
                   f"{days} дн.)\n\n" + "\n".join(esc(x) for x in rep_))


@user.message(F.text == B_EARN)
async def earn(m: Message, state: FSMContext):
    await state.clear()
    u, _ = await get_or_create_user(m.from_user)
    await m.answer(await ref_text(u), reply_markup=ref_kb(u))
    await send_task(m, u["id"], lang=m.from_user.language_code, tgu=m.from_user)


@user.message(F.text == B_TASK)
async def task_btn(m: Message, state: FSMContext):
    await state.clear()
    await get_or_create_user(m.from_user)
    await send_task(m, m.from_user.id, lang=m.from_user.language_code, tgu=m.from_user)


async def show_done(c: CallbackQuery, reward, is_channel: bool):
    """Заменяет сообщение с заданием на «Задание выполнено!» и присылает следующее задание новым сообщением."""
    text = f"{CHECK_E} Задание выполнено!\nПолучено: +{fmt(reward)} {STAR}"
    if is_channel:
        days = int(await get_setting("unsub_days"))
        text += (f"\n\n{WARN_E} Не отписывайся от канала в течение как минимум {days} дней. "
                 f"В противном случае, ты получишь штраф или блокировку аккаунта.")
    try:
        await c.message.edit_text(text, reply_markup=None)
    except TelegramBadRequest:
        await c.message.answer(text)
    await send_task(c.message, c.from_user.id, lang=c.from_user.language_code, tgu=c.from_user)


@user.callback_query(F.data.startswith("tc:"))
async def task_confirm(c: CallbackQuery):
    t = await fetchone("SELECT * FROM tasks WHERE id=?", (int(c.data[3:]),))
    if not t or not t["active"]:
        await c.answer("Это задание уже недоступно")
        return await send_task(c.message, c.from_user.id, edit=True, lang=c.from_user.language_code, tgu=c.from_user)
    if await fetchone("SELECT 1 FROM user_tasks WHERE user_id=? AND task_id=?", (c.from_user.id, t["id"])):
        await c.answer()
        return await send_task(c.message, c.from_user.id, edit=True, lang=c.from_user.language_code, tgu=c.from_user)
    ok = await check_task(c.bot, c.from_user.id, t)
    if ok is None:
        return await c.answer("⚠️ Не удалось проверить подписку, попробуй чуть позже. "
                              "Мы уже сообщили администратору.", show_alert=True)
    if not ok:
        txt = "❌ Ты не запустил бота, которого требует задание" if t["kind"] == "bot" \
            else "❌ Ты не подписался на канал, которого требует задание"
        return await c.answer(txt, show_alert=True)
    await complete_task(c.bot, c.from_user.id, t)
    await c.answer()
    await show_done(c, t["reward"], t["kind"] == "channel")


@user.callback_query(F.data.startswith("ts:"))
async def task_skip(c: CallbackQuery):
    await run("INSERT OR IGNORE INTO user_tasks(user_id,task_id,status,day) VALUES(?,?,?,?)",
              (c.from_user.id, int(c.data[3:]), "skip", today()))
    await c.answer("Задание пропущено")
    await send_task(c.message, c.from_user.id, edit=True, lang=c.from_user.language_code, tgu=c.from_user)


# ---------- Задания Flyer (в разделе «Задание» выдаются первыми) ----------
@user.callback_query(F.data.startswith("fc:"))
async def flyer_confirm(c: CallbackQuery):
    lang = c.from_user.language_code
    row = await fetchone("SELECT * FROM flyer_tasks WHERE id=? AND user_id=?", (int(c.data[3:]), c.from_user.id))
    if not row or row["status"] != "shown":
        await c.answer()
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    res = await flyer_call("check_task", {"signature": row["signature"]})
    status = res.get("result")
    if status in ("complete", "waiting"):
        cur = await db.execute("UPDATE flyer_tasks SET status='done', day=? WHERE id=? AND status='shown'",
                               (today(), row["id"]))
        await db.commit()
        if cur.rowcount:
            reward = await get_setting("flyer_reward")
            await after_task_done(c.bot, c.from_user.id, reward)
            await c.answer()
            return await show_done(c, reward, row["task"] == "subscribe channel")
        await c.answer()
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    if status == "unavailable":
        await run("UPDATE flyer_tasks SET status='skip', day=? WHERE id=?", (today(), row["id"]))
        await c.answer("Это задание больше не актуально")
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    if status in ("incomplete", "abort"):
        txt = {"start bot": "❌ Ты не запустил бота, которого требует задание",
               "subscribe channel": "❌ Ты не подписался на канал, которого требует задание"}.get(
            row["task"], "❌ Задание ещё не выполнено")
        return await c.answer(txt, show_alert=True)
    logging.warning("flyer check_task: %s", res)
    await c.answer("⚠️ Не удалось проверить задание, попробуй через минуту", show_alert=True)


@user.callback_query(F.data.startswith("fs:"))
async def flyer_skip(c: CallbackQuery):
    await run("UPDATE flyer_tasks SET status='skip', day=? WHERE id=? AND user_id=? AND status='shown'",
              (today(), int(c.data[3:]), c.from_user.id))
    await c.answer("Задание пропущено")
    await send_task(c.message, c.from_user.id, edit=True, lang=c.from_user.language_code, tgu=c.from_user)


# ---------- Задания TGrass ----------
@user.callback_query(F.data.startswith("gc:"))
async def tgrass_confirm(c: CallbackQuery):
    lang = c.from_user.language_code
    row = await fetchone("SELECT * FROM tgrass_tasks WHERE id=? AND user_id=?", (int(c.data[3:]), c.from_user.id))
    if not row or row["status"] != "shown":
        await c.answer()
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    res = await tgrass_call("check", {"tg_user_id": c.from_user.id, "offer_id": row["offer_id"]})
    status = res.get("status")
    if status == "subscribed":
        if res.get("is_fake"):
            await run("UPDATE tgrass_tasks SET status='skip', day=? WHERE id=?", (today(), row["id"]))
            return await c.answer("❌ Задание не засчитано", show_alert=True)
        cur = await db.execute("UPDATE tgrass_tasks SET status='done', day=? WHERE id=? AND status='shown'",
                               (today(), row["id"]))
        await db.commit()
        if cur.rowcount:
            reward = await get_setting("tgrass_reward")
            await after_task_done(c.bot, c.from_user.id, reward)
            await c.answer()
            return await show_done(c, reward, row["kind"] == "channel")
        await c.answer()
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    if status in ("offer_expired", "offer_not_found"):
        await run("UPDATE tgrass_tasks SET status='skip', day=? WHERE id=?", (today(), row["id"]))
        await c.answer("Это задание больше не актуально")
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    if status == "not_subscribed":
        txt = {"channel": "❌ Ты не подписался на канал, которого требует задание",
               "bot": "❌ Ты не запустил бота, которого требует задание"}.get(
            row["kind"], "❌ Задание ещё не выполнено")
        return await c.answer(txt, show_alert=True)
    logging.warning("tgrass check: %s", res)
    await c.answer("⚠️ Не удалось проверить задание, попробуй через минуту", show_alert=True)


@user.callback_query(F.data.startswith("gs:"))
async def tgrass_skip(c: CallbackQuery):
    await run("UPDATE tgrass_tasks SET status='skip', day=? WHERE id=? AND user_id=? AND status='shown'",
              (today(), int(c.data[3:]), c.from_user.id))
    await c.answer("Задание пропущено")
    await send_task(c.message, c.from_user.id, edit=True, lang=c.from_user.language_code, tgu=c.from_user)


# ---------- Задания Flowly / Trafsly / PiarFlow / Traffy ----------
@user.callback_query(F.data.startswith("ec:"))
async def ext_confirm(c: CallbackQuery):
    lang = c.from_user.language_code
    row = await fetchone("SELECT * FROM ext_tasks WHERE id=? AND user_id=?", (int(c.data[3:]), c.from_user.id))
    if not row or row["status"] != "shown":
        await c.answer()
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    state, msg = await EXT_CHECK[row["provider"]](c.from_user.id, row)
    if state == "ok":
        cur = await db.execute("UPDATE ext_tasks SET status='done', day=? WHERE id=? AND status='shown'",
                               (today(), row["id"]))
        await db.commit()
        if cur.rowcount:
            reward = await get_setting(f"{row['provider']}_reward")
            await after_task_done(c.bot, c.from_user.id, reward)
            await c.answer()
            return await show_done(c, reward, row["kind"] == "channel")
        await c.answer()
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    if state in ("no", "unsub"):
        if row["kind"] == "bot":
            txt = "❌ Ты не запустил бота, которого требует задание"
        elif row["kind"] == "resource":
            txt = "❌ Ты не выполнил задание — перейди по ссылке и повтори проверку"
        else:
            txt = "❌ Ты не подписался на канал, которого требует задание"
        return await c.answer(txt, show_alert=True)
    if state == "refresh":
        await c.answer("Обновляю задание…")
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    if state == "gone":
        await run("UPDATE ext_tasks SET status='skip', day=? WHERE id=?", (today(), row["id"]))
        await c.answer(msg or "Это задание больше не актуально", show_alert=bool(msg))
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    await c.answer("⚠️ Не удалось проверить задание, попробуй через минуту", show_alert=True)


@user.callback_query(F.data.startswith("es:"))
async def ext_skip(c: CallbackQuery):
    await run("UPDATE ext_tasks SET status='skip', day=? WHERE id=? AND user_id=? AND status='shown'",
              (today(), int(c.data[3:]), c.from_user.id))
    await c.answer("Задание пропущено")
    await send_task(c.message, c.from_user.id, edit=True, lang=c.from_user.language_code, tgu=c.from_user)


# ---------- Окно подписки: «Проверить подписку» ----------
@user.callback_query(F.data == "gate:check")
async def gate_check(c: CallbackQuery):
    uid = c.from_user.id
    u = await get_user(uid)
    if u and u["gate_ok"]:
        return await c.answer()
    items = await gate_pending(uid)
    results = await asyncio.gather(*(gate_check_one(src, r, uid, c.bot) for src, r in items),
                                   return_exceptions=True)
    no = 0
    for (src, r), st in zip(items, results):
        if isinstance(st, BaseException):
            st = "wait"
        if st == "ok":
            is_test = src == "ext" and r["provider"] == "test"
            if await gate_mark(src, r, "done", uid) and GATE_PAYS_REWARD and src != "own" and not is_test:
                await credit(uid, await get_setting(gate_reward_key(src, r)))
        elif st in ("gone", "wait"):
            # задание пропало или сервис не отвечает — пользователь не виноват, не держим его
            if src == "own":
                await db.execute("DELETE FROM gate_items WHERE user_id=? AND src='own' AND row_id=?", (uid, r["id"]))
            else:
                await gate_mark(src, r, "skip", uid)
        elif st == "no":
            no += 1
    remaining = await gate_pending(uid)
    if any(src != "own" for src, _ in remaining):
        await db.execute("UPDATE users SET gate_fail=COALESCE(gate_fail,0)+1 WHERE id=?", (uid,))
        if (await get_user(uid))["gate_fail"] >= GATE_SKIP_AFTER:
            # спонсор не засчитывается несколько раз подряд — пропускаем его (в счёт реферала он не идёт)
            for src, r in remaining:
                if src != "own":
                    await gate_mark(src, r, "skip", uid)
            remaining = await gate_pending(uid)
    if remaining:
        await c.answer("❌ Ты подписался не на все каналы. Подпишись и нажми «Проверить подписку» ещё раз"
                       if no else "⚠️ Не удалось проверить подписку, попробуй через минуту", show_alert=True)
        try:
            await c.message.edit_text(GATE_TEXT, reply_markup=gate_kb(remaining))
        except TelegramBadRequest:
            pass
        return
    await db.execute("UPDATE users SET gate_ok=1, gate_fail=0 WHERE id=?", (uid,))
    await db.execute("DELETE FROM gate_items WHERE user_id=?", (uid,))
    await db.commit()
    await try_pay_referrer(c.bot, uid)   # награда только после прохождения всего окна подписки
    days = int(await get_setting("unsub_days"))
    text = (f"{CHECK_E} Спасибо за подписку!\n\n{WARN_E} Не отписывайся от каналов в течение как минимум {days} дней. "
            f"В противном случае, ты получишь штраф или блокировку аккаунта.")
    try:
        await c.message.edit_text(text, reply_markup=None)
    except TelegramBadRequest:
        await c.message.answer(text)
    await c.answer()
    await enter_bot(c.message, c.from_user)


# ---------- Профиль / Топ ----------
@user.message(F.text == B_PROFILE)
async def profile(m: Message, state: FSMContext):
    await state.clear()
    await get_or_create_user(m.from_user)
    await m.answer(await profile_text(m.from_user.id))


@user.message(F.text == B_TOP)
async def top(m: Message, state: FSMContext):
    await state.clear()
    await get_or_create_user(m.from_user)
    rows = await fetchall(
        "SELECT r.referrer_id AS id, COUNT(*) AS cnt, u.full_name AS name FROM users r "
        "LEFT JOIN users u ON u.id=r.referrer_id WHERE r.referrer_id IS NOT NULL "
        "GROUP BY r.referrer_id ORDER BY cnt DESC, r.referrer_id ASC LIMIT 5")
    lines = [f"{TROPHY} <b>Топ 5 по приглашениям:</b>\n"]
    for i, r in enumerate(rows):
        lines.append(f"{MEDALS[i]} {esc(r['name'])} — рефералов: {r['cnt']}")
    mine = await ref_count(m.from_user.id)
    place = (await fetchone(
        "SELECT COUNT(*) c FROM (SELECT referrer_id FROM users WHERE referrer_id IS NOT NULL "
        "GROUP BY referrer_id HAVING COUNT(*) > ?)", (mine,)))["c"] + 1
    lines.append(f"\n{TROPHY} Ты на {place} месте! Рефералов: {mine}")
    await m.answer("\n".join(lines))


# ---------- Промокод ----------
PROMO_PROMPT = "🎟 Введите промокод:"
PROMO_BACK = kb([btn("◀️ Назад", cb="promo_back", style="primary")])


@user.message(F.text == B_PROMO)
async def promo_start(m: Message, state: FSMContext):
    await get_or_create_user(m.from_user)
    await state.set_state(PromoSt.code)
    await m.answer(PROMO_PROMPT)


@user.callback_query(F.data == "promo_back")
async def promo_back(c: CallbackQuery, state: FSMContext):
    await state.set_state(PromoSt.code)
    await c.message.edit_text(PROMO_PROMPT)
    await c.answer()


@user.message(PromoSt.code, F.text)
async def promo_enter(m: Message, state: FSMContext):
    code = m.text.strip().upper()
    p = await fetchone("SELECT * FROM promos WHERE code=?", (code,))
    if not p:
        return await m.answer("❌ Промокод использован или недействителен", reply_markup=PROMO_BACK)
    if await fetchone("SELECT 1 FROM promo_uses WHERE user_id=? AND code=?", (m.from_user.id, code)):
        return await m.answer("Промокод уже был вами использован ❗", reply_markup=PROMO_BACK)
    cur = await db.execute(
        "UPDATE promos SET uses=uses+1 WHERE code=? AND (max_uses=0 OR uses<max_uses)", (code,))
    if cur.rowcount == 0:
        await db.commit()
        return await m.answer("❌ Промокод использован или недействителен", reply_markup=PROMO_BACK)
    await db.execute("INSERT INTO promo_uses(user_id,code) VALUES(?,?)", (m.from_user.id, code))
    await db.execute("UPDATE users SET balance=balance+?, earned=earned+? WHERE id=?",
                     (p["reward"], p["reward"], m.from_user.id))
    await db.commit()
    await state.clear()
    await m.answer(f"✅ Промокод успешно активирован: ваш баланс пополнен на {fmt(p['reward'])} {STAR}")


# ---------- Вывод ----------
USERNAME_PROMPT = "Введите @username получателя:"
USERNAME_BACK = kb([btn("◀️ Назад", cb="wd_menu", style="primary")])


@user.message(F.text == B_WD)
async def wd_open(m: Message, state: FSMContext):
    await state.clear()
    await get_or_create_user(m.from_user)
    await m.answer(await wd_menu_text(m.from_user.id), reply_markup=wd_menu_kb())


@user.callback_query(F.data == "wd_menu")
async def wd_menu(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await c.message.edit_text(await wd_menu_text(c.from_user.id), reply_markup=wd_menu_kb())
    await c.answer()


@user.callback_query(F.data.startswith("wd:"))
async def wd_pick(c: CallbackQuery, state: FSMContext):
    idx = int(c.data[3:])
    amt = GIFTS[idx][0]
    u = await get_user(c.from_user.id)
    if u["balance"] + 1e-9 < amt:
        return await c.answer(f"❌ Недостаточно звёзд. Нужно {amt}, у тебя {fmt(u['balance'])}", show_alert=True)
    await state.set_state(WdSt.username)
    await state.update_data(gift=idx)
    await c.message.edit_text(USERNAME_PROMPT, reply_markup=USERNAME_BACK)
    await c.answer()


@user.callback_query(F.data == "wd_name")
async def wd_name(c: CallbackQuery, state: FSMContext):
    await state.set_state(WdSt.username)
    await c.message.edit_text(USERNAME_PROMPT, reply_markup=USERNAME_BACK)
    await c.answer()


@user.message(WdSt.username, F.text)
async def wd_username(m: Message, state: FSMContext):
    mt = USERNAME_RE.match(m.text.strip())
    if not mt:
        return await m.answer("❌ Неверный формат username.\n\n" + USERNAME_PROMPT, reply_markup=USERNAME_BACK)
    uname = "@" + mt.group(1)
    data = await state.get_data()
    await state.update_data(recipient=uname)
    await state.set_state(WdSt.confirm)
    await m.answer(
        f"Получатель: {uname}\n"
        f"Количество: {gift_label(data['gift'])}\n\n"
        f"Если данные верны нажми да 👇",
        reply_markup=kb([btn("✅ Да, верны", cb="wd_yes", style="success"),
                         btn("◀️ Назад", cb="wd_name", style="primary")]))


def wd_admin_kb(wid: int) -> InlineKeyboardMarkup:
    return kb([btn("Выплатил ✅", cb=f"wp:{wid}", style="success"),
               btn("Не одобрена ❌", cb=f"wr:{wid}", style="danger")])


async def wd_admin_text(w, status: str = "") -> str:
    u = await get_user(w["user_id"])
    invited = await ref_count(w["user_id"])
    done = await ref_tasks_done(w["user_id"])
    uname = f"@{u['username']}" if u["username"] else "—"
    text = (f"📥 <b>Заявка на вывод #{w['id']}</b>\n"
            f"Пользователь: {esc(u['full_name'])} ({esc(uname)})\n"
            f"Получатель: {esc(w['recipient'])}\n"
            f"Количество: {esc(w['gift'])}\n"
            f"Приглашено: {invited} · выполнено заданий: {done}")
    if status:
        text += f"\n\n<b>Статус:</b> {status}"
    return text


@user.callback_query(F.data == "wd_yes", WdSt.confirm)
async def wd_yes(c: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    idx, recipient = data.get("gift"), data.get("recipient")
    if idx is None or not recipient:
        await state.clear()
        return await c.answer("Сессия устарела, начни заново", show_alert=True)
    amt = GIFTS[idx][0]
    cur = await db.execute("UPDATE users SET balance=balance-? WHERE id=? AND balance>=?",
                           (amt, c.from_user.id, amt))
    if cur.rowcount == 0:
        await db.commit()
        await state.clear()
        return await c.answer("❌ Недостаточно звёзд", show_alert=True)
    cur = await db.execute(
        "INSERT INTO withdrawals(user_id,recipient,amount,gift,created_at) VALUES(?,?,?,?,?)",
        (c.from_user.id, recipient, amt, gift_label(idx), now()))
    await db.commit()
    wid = cur.lastrowid
    await state.clear()
    await c.message.edit_text(
        f"<b>Заявка на вывод #{wid}</b>\n{gift_label(idx)}\nуспешно создана",
        reply_markup=kb([btn("◀️ Назад", cb="wd_menu", style="primary")]))
    await c.answer()
    w = await fetchone("SELECT * FROM withdrawals WHERE id=?", (wid,))
    text = await wd_admin_text(w)
    try:
        await c.bot.send_message(tg_chat(WD_REQUEST_CHANNEL), text, reply_markup=wd_admin_kb(wid))
    except Exception as ex:
        # канал недоступен — чтобы заявка не потерялась, шлём админам
        logging.warning("withdraw channel failed: %s", ex)
        for aid in ADMIN_IDS:
            try:
                await c.bot.send_message(aid, f"⚠️ Не смог отправить в канал заявок: {esc(str(ex)[:200])}\n\n{text}",
                                         reply_markup=wd_admin_kb(wid))
            except Exception:
                logging.warning("admin notify failed")


# ============================== АДМИН-ПАНЕЛЬ ==============================
admin = Router()
admin.message.filter(F.from_user.id.in_(ADMIN_IDS))
admin.callback_query.filter(F.from_user.id.in_(ADMIN_IDS))

A_BACK = [btn("◀️ Назад", cb="a:menu", style="primary")]


async def edit(c: CallbackQuery, text: str, markup=None):
    try:
        await c.message.edit_text(text, reply_markup=markup)
    except TelegramBadRequest as ex:
        if "not modified" not in str(ex):
            await c.message.answer(text, reply_markup=markup)


def admin_menu():
    return ("⚙️ <b>Админ-панель</b>\n\nВыбери раздел 👇",
            kb([btn("📊 Статистика", cb="a:stats", style="primary"),
                btn("👥 Пользователи", cb="a:users", style="primary")],
               [btn("📋 Задания", cb="a:tasks", style="success"),
                btn("🎟 Промокоды", cb="a:promos", style="success")],
               [btn("📥 Заявки на вывод", cb="a:wd", style="primary"),
                btn("📨 Рассылка", cb="a:cast", style="danger")],
               [btn("📌 Каналы в окне подписки", cb="a:gch", style="success")],
               [btn("📥 Импорт пользователей", cb="a:imp", style="success")],
               [btn("⚙️ Настройки", cb="a:set")],
               [btn("✖️ Закрыть", cb="a:close")]))


@admin.message(Command("admin"))
@admin.message(F.text == B_ADMIN)
async def admin_open(m: Message, state: FSMContext):
    await state.clear()
    text, markup = admin_menu()
    await m.answer(text, reply_markup=markup)


@admin.callback_query(F.data == "a:menu")
async def a_menu(c: CallbackQuery, state: FSMContext):
    await state.clear()
    text, markup = admin_menu()
    await edit(c, text, markup)
    await c.answer()


@admin.callback_query(F.data == "a:close")
async def a_close(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await c.message.delete()
    await c.answer()


# ---------- Диагностика Flyer ----------
@admin.message(Command("flyer"))
async def a_flyer(m: Message):
    if not FLYER_KEY:
        return await m.answer("❌ <b>FLYER_KEY не задан.</b>\nДобавь FLYER_KEY в Vercel → Settings → Environment Variables и сделай Redeploy.")
    me = await flyer_call("get_me", {})
    tasks = await flyer_call("get_tasks", {"user_id": m.from_user.id,
                                           "language_code": m.from_user.language_code or "ru",
                                           "limit": FLYER_LIMIT})

    def dump(x):
        return html.escape(json.dumps(x, ensure_ascii=False, indent=1)[:1500])

    await m.answer(f"🛰 <b>Flyer get_me</b>\n<pre>{dump(me)}</pre>\n\n"
                   f"🛰 <b>Flyer get_tasks (для тебя)</b>\n<pre>{dump(tasks)}</pre>")


@admin.message(Command("flyerdbg"))
async def a_flyerdbg(m: Message):
    """Показывает сырой ответ Flyer check_task по твоим последним выполненным заданиям."""
    rows = await fetchall(
        "SELECT * FROM flyer_tasks WHERE user_id=? AND status='done' ORDER BY id DESC LIMIT 5",
        (m.from_user.id,))
    if not rows:
        return await m.answer("У тебя нет выполненных заданий Flyer")
    out = []
    for r in rows:
        res = await flyer_call("check_task", {"signature": r["signature"]})
        out.append(f"#{r['id']} {r['task']} day={r['day']} pen={r['penalized']}\n"
                   f"{json.dumps(res, ensure_ascii=False)[:300]}")
    await m.answer("<pre>" + html.escape("\n\n".join(out)) + "</pre>")


@admin.message(Command("flowly"))
async def a_flowly(m: Message):
    """Диагностика Flowly: сырой ответ /offers для тебя."""
    if not FLOWLY_KEY:
        return await m.answer("❌ <b>FLOWLY_KEY не задан.</b>\nДобавь FLOWLY_KEY в Vercel → Settings → Environment Variables и сделай Redeploy.")
    tgu = m.from_user
    code, data = await ext_post(f"{FLOWLY_URL}/offers", _flowly_headers(),
                                {"tg_user_id": tgu.id, "lang": tgu.language_code or "ru",
                                 "is_premium": bool(tgu.is_premium), "offers_limit": 3})
    text = html.escape(json.dumps(data, ensure_ascii=False, indent=1)[:2500])
    await m.answer(f"📡 <b>Flowly /offers (для тебя)</b> HTTP {code}\n<pre>{text}</pre>")


@admin.message(Command("tgrass"))
async def a_tgrass(m: Message):
    if not TGRASS_KEY:
        return await m.answer("❌ <b>TGRASS_KEY не задан.</b>\nДобавь TGRASS_KEY в Vercel → Settings → Environment Variables и сделай Redeploy.")
    data = await tgrass_offers(m.from_user)
    text = html.escape(json.dumps(data, ensure_ascii=False, indent=1)[:2500])
    await m.answer(f"🌿 <b>TGrass /{TGRASS_ENDPOINT} (для тебя)</b>\n<pre>{text}</pre>")


@admin.message(Command("setown"))
async def a_setown(m: Message, command: CommandObject):
    """/setown -1001234567890 — старый способ: задать ID канала OWN_CHANNEL_URL.
    Лучше добавлять каналы через Админ-панель → 📌 Каналы в окне подписки."""
    v = norm_chat_id(command.args or "")
    if not re.fullmatch(r"-100\d{5,}", v):
        cur = await own_chat_id()
        return await m.answer(
            f"Сейчас ID канала (старая настройка): <code>{esc(cur) or 'не задан'}</code>\n\n"
            "Каналы теперь добавляются в Админ-панель → 📌 Каналы в окне подписки.\n"
            "Старый способ: <code>/setown -1001234567890</code>")
    err = await bind_own_channel(m.bot, v)
    if err:
        return await m.answer(f"❌ {esc(err)}")
    await m.answer(f"✅ ID канала сохранён: <code>{v}</code>.")


@admin.message(StateFilter(None), F.forward_origin.chat.type == "channel")
async def a_forward_channel(m: Message):
    """Админ пересылает боту пост из канала -> бот показывает ID канала."""
    ch = m.forward_origin.chat
    cid = str(ch.id)
    await m.answer(f"📢 Канал <b>{esc(ch.title)}</b>\nID: <code>{cid}</code>\n\n"
                   f"Чтобы добавить его в окно подписки: Админ-панель → 📌 Каналы в окне подписки → ➕ Добавить канал.")


@admin.message(Command("chk"))
async def a_chk(m: Message):
    """Диагностика заданий-каналов админа (в т.ч. каналов окна подписки)."""
    rows = await fetchall("SELECT * FROM tasks WHERE kind='channel' AND chat_id IS NOT NULL AND chat_id!='' ORDER BY id")
    if not rows:
        return await m.answer("Нет заданий-каналов с проверкой подписки.")
    me = await m.bot.get_me()
    out = []
    for t in rows:
        try:
            cid = tg_chat(norm_chat_id(t["chat_id"]))
            mem = await m.bot.get_chat_member(cid, m.from_user.id)
            bot_mem = await m.bot.get_chat_member(cid, me.id)
            out.append(f"#{t['id']} {'[подписка] ' if t['gate'] else ''}{t['chat_id']}: "
                       f"ты — {mem.status}; бот — {bot_mem.status}")
        except Exception as ex:
            out.append(f"#{t['id']} {t['chat_id']}: ОШИБКА {str(ex)[:150]}")
    await m.answer("<pre>" + html.escape("\n".join(out)) + "</pre>")


# ---------- Статистика ----------
@admin.callback_query(F.data == "a:stats")
async def a_stats(c: CallbackQuery, state: FSMContext):
    await state.clear()

    async def one(sql, args=()):
        return (await fetchone(sql, args))[0] or 0

    d = today()
    total = await one("SELECT COUNT(*) FROM users")
    new_today = await one("SELECT COUNT(*) FROM users WHERE created_at LIKE ?", (d + "%",))
    refs = await one("SELECT COUNT(*) FROM users WHERE referrer_id IS NOT NULL")
    refs_paid = await one("SELECT COUNT(*) FROM users WHERE ref_paid=1")
    done = await one("SELECT COUNT(*) FROM done_tasks")
    done_today = await one("SELECT COUNT(*) FROM done_tasks WHERE day=?", (d,))
    fl = await one("SELECT COUNT(*) FROM flyer_tasks WHERE status='done'")
    tg = await one("SELECT COUNT(*) FROM tgrass_tasks WHERE status='done'")
    fw = await one("SELECT COUNT(*) FROM ext_tasks WHERE status='done' AND provider='flowly'")
    bal = await one("SELECT SUM(balance) FROM users")
    wd_p = await one("SELECT COUNT(*) FROM withdrawals WHERE status='pending'")
    wd_ok = await one("SELECT COUNT(*) FROM withdrawals WHERE status='paid'")
    wd_no = await one("SELECT COUNT(*) FROM withdrawals WHERE status='rejected'")
    wd_sum = await one("SELECT SUM(amount) FROM withdrawals WHERE status='paid'")
    tasks = await one("SELECT COUNT(*) FROM tasks WHERE active=1 AND COALESCE(gate,0)=0")
    gates = await one("SELECT COUNT(*) FROM tasks WHERE active=1 AND gate=1")
    promos = await one("SELECT COUNT(*) FROM promos")
    # после сброса показываем только то, что добавилось с того момента (данные не удаляются)
    row = await fetchone("SELECT value FROM settings WHERE key='stats_base'")
    base = json.loads(row["value"]) if row else {}

    def since(name, value):
        if name in ("new_today", "done_today") and base.get("at", "")[:10] != d:
            return value
        return max(0, value - base.get(name, 0))

    raw = dict(total=total, new_today=new_today, refs=refs, refs_paid=refs_paid, done=done,
               done_today=done_today, fl=fl, tg=tg, fw=fw, wd_ok=wd_ok, wd_no=wd_no, wd_sum=wd_sum)
    total, new_today, refs, refs_paid, done, done_today, fl, tg, fw, wd_ok, wd_no, wd_sum = (
        since(k, v) for k, v in raw.items())
    _STATS_RAW.update(raw)
    head = f"<i>Считается с {base['at'][:16]} · всего в базе: {raw['total']}</i>\n\n" if base else ""
    text = (
        "📊 <b>Статистика</b>\n\n" + head +
        f"👥 Пользователей: <b>{total}</b> (сегодня +{new_today})\n"
        f"🔗 Пришло по рефералкам: <b>{refs}</b> (награда выдана: {refs_paid})\n\n"
        f"📋 Активных заданий: <b>{tasks}</b> · 📌 каналов в окне подписки: <b>{gates}</b>\n"
        f"✅ Выполнено заданий: <b>{done}</b> (сегодня {done_today}), из них Flyer: {fl}, Flowly: {fw}, TGrass: {tg}\n"
        f"🎟 Промокодов: <b>{promos}</b>\n\n"
        f"💰 Сумма балансов: <b>{fmt(bal)}</b> ⭐\n"
        f"📥 Заявки: ожидают <b>{wd_p}</b> · выплачено <b>{wd_ok}</b> · отклонено <b>{wd_no}</b>\n"
        f"🎁 Выплачено всего: <b>{fmt(wd_sum)}</b> ⭐"
    )
    rows = [[btn("🔄 Обновить", cb="a:stats", style="success")],
            [btn("🧹 Сбросить статистику", cb="a:stats_ask", style="danger")]]
    if base:
        rows.append([btn("↩️ Показать за всё время", cb="a:stats_undo")])
    await edit(c, text, kb(*rows, A_BACK))
    try:
        await c.answer()
    except TelegramBadRequest:
        pass


_STATS_RAW = {}


@admin.callback_query(F.data == "a:stats_ask")
async def a_stats_ask(c: CallbackQuery):
    await edit(c, "🧹 <b>Сбросить статистику?</b>\n\nСчётчики начнутся с нуля. Пользователи, балансы, "
                  "рефералы и заявки останутся.",
               kb([btn("✅ Да, сбросить", cb="a:stats_reset", style="danger"),
                   btn("✖️ Нет", cb="a:stats", style="primary")]))
    await c.answer()


@admin.callback_query(F.data == "a:stats_reset")
async def a_stats_reset(c: CallbackQuery, state: FSMContext):
    await a_stats_save(c, state)


async def a_stats_save(c: CallbackQuery, state: FSMContext):
    # сначала пересчитываем текущие значения, затем запоминаем их как точку отсчёта
    await run("DELETE FROM settings WHERE key='stats_base'")
    await a_stats(c, state)
    await run("INSERT OR REPLACE INTO settings(key,value) VALUES('stats_base',?)",
              (json.dumps({**_STATS_RAW, "at": now()}),))
    await a_stats(c, state)


@admin.callback_query(F.data == "a:stats_undo")
async def a_stats_undo(c: CallbackQuery, state: FSMContext):
    await run("DELETE FROM settings WHERE key='stats_base'")
    await a_stats(c, state)


# ---------- Импорт пользователей (чтобы рассылка дошла до всех) ----------
IMPORT_COLS = ["id", "username", "full_name", "ref_code", "referrer_id", "balance", "earned",
               "withdrawn", "ref_paid", "banned", "created_at"]


def _turso_val(v):
    if not isinstance(v, dict):
        return v
    t, val = v.get("type"), v.get("value")
    if t == "null":
        return None
    if t == "integer":
        return int(val)
    if t == "float":
        return float(val)
    return val


async def turso_fetch_users() -> list:
    """Читает таблицу users из старой базы Turso через HTTP API. Возвращает список словарей."""
    if not TURSO_URL or not TURSO_TOKEN:
        raise RuntimeError("TURSO_URL / TURSO_TOKEN не заданы в Environment Variables Vercel")
    base = TURSO_URL.replace("libsql://", "https://").replace("wss://", "https://").rstrip("/")
    body = {"requests": [{"type": "execute", "stmt": {"sql": "SELECT * FROM users"}}, {"type": "close"}]}
    async with http.post(f"{base}/v2/pipeline", json=body,
                         headers={"Authorization": f"Bearer {TURSO_TOKEN}", "Content-Type": "application/json"},
                         timeout=aiohttp.ClientTimeout(total=40)) as r:
        data = await r.json(content_type=None)
        if r.status != 200:
            raise RuntimeError(f"Turso HTTP {r.status}: {str(data)[:200]}")
    res = data["results"][0]
    if res.get("type") == "error":
        raise RuntimeError(f"Turso: {res.get('error')}")
    result = res["response"]["result"]
    cols = [c["name"] for c in result["cols"]]
    return [dict(zip(cols, (_turso_val(v) for v in row))) for row in result["rows"]]


async def import_user_rows(rows: list) -> tuple:
    """Добавляет пользователей, которых ещё нет в базе. Существующих не трогает. -> (добавлено, уже были)."""
    have = {r["id"] for r in await fetchall("SELECT id FROM users")}
    codes = {r["ref_code"] for r in await fetchall("SELECT ref_code FROM users WHERE ref_code IS NOT NULL")}
    stmts, added, seen = [], 0, set()
    for row in rows:
        try:
            uid = int(row["id"])
        except Exception:
            continue
        if uid in have or uid in seen:
            continue
        seen.add(uid)
        data = {k: row.get(k) for k in IMPORT_COLS if k in row}
        data["id"] = uid
        code = data.get("ref_code")
        if not code or code in codes:
            while True:
                code = gen_code()
                if code not in codes:
                    break
        codes.add(code)
        data["ref_code"] = code
        data["created_at"] = data.get("created_at") or now()
        for k in ("balance", "earned", "withdrawn", "ref_paid", "banned"):
            if data.get(k) is None:
                data.pop(k, None)
        cols = list(data)
        stmts.append((f"INSERT OR IGNORE INTO users({','.join(cols)}) VALUES({','.join('?' * len(cols))})",
                      tuple(data[c] for c in cols)))
        added += 1
    for i in range(0, len(stmts), 500):
        await db.batch(stmts[i:i + 500])
    return added, len(rows) - added


# ---- импорт из старых ключей user:<ID> (HASH) в этом же Redis ----
async def redis_pipeline(cmds: list) -> list:
    async with http.post(f"{REDIS_URL}/pipeline", json=[[str(x) for x in c] for c in cmds],
                         headers={"Authorization": f"Bearer {REDIS_TOKEN}"},
                         timeout=aiohttp.ClientTimeout(total=30)) as r:
        data = await r.json(content_type=None)
        if r.status != 200:
            raise RuntimeError(f"Redis HTTP {r.status}: {str(data)[:200]}")
    return [x.get("result") if isinstance(x, dict) else x for x in data]


def _fl(v):
    try:
        return float(v)
    except Exception:
        return None


def _old_user_row(uid: int, h):
    if isinstance(h, list):
        h = dict(zip(h[0::2], h[1::2]))
    if not isinstance(h, dict) or not h:
        return None
    row = {"id": uid, "full_name": h.get("name") or None,
           "username": (h.get("username") or "").lstrip("@") or None}
    bal = _fl(h.get("balance"))
    if bal is not None:
        row["balance"] = bal
    ts = _fl(h.get("join_ts"))
    if ts:
        try:
            row["created_at"] = datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            pass
    return row


async def import_old_redis(budget: float = 40):
    """Переносит пользователей из ключей user:<ID> в базу бота. Повторный запуск безопасен."""
    deadline = time.monotonic() + budget
    keys, cursor = [], "0"
    while True:
        res = await redis_cmd("SCAN", cursor, "MATCH", "user:*", "COUNT", 1000, retries=3)
        cursor = str(res[0])
        keys += res[1]
        if cursor == "0":
            break
        if time.monotonic() > deadline:
            raise RuntimeError("перебор ключей занял слишком много времени")
    ids = sorted({int(m.group(1)) for k in keys if (m := re.fullmatch(r"user:(\d+)", k))})
    added = done = 0
    partial = False
    for i in range(0, len(ids), 500):
        if time.monotonic() > deadline:
            partial = True
            break
        part = ids[i:i + 500]
        res = await redis_pipeline([["HGETALL", f"user:{u}"] for u in part])
        rows = [r for r in (_old_user_row(u, h) for u, h in zip(part, res)) if r]
        a, _ = await import_user_rows(rows)
        added += a
        done += len(part)
    return len(ids), done, added, partial


@admin.callback_query(F.data == "a:imp_redis")
async def a_import_redis(c: CallbackQuery, state: FSMContext):
    await c.answer("Импортирую…")
    await edit(c, "⏳ Переношу старых пользователей из ключей <code>user:*</code>…")
    try:
        total, done, added, partial = await import_old_redis()
    except Exception as ex:
        logging.exception("import old redis")
        return await edit(c, f"❌ Ошибка импорта:\n<code>{esc(str(ex)[:500])}</code>", kb(A_BACK))
    n = (await fetchone("SELECT COUNT(*) c FROM users"))["c"]
    await state.clear()
    tail = "\n\n⏳ Не успел всё за один раз — нажми кнопку импорта ещё раз." if partial else ""
    await edit(c, f"✅ <b>Импорт из старых ключей</b>\n\nНайдено user:*: {total}\nОбработано: {done}\n"
                  f"Добавлено новых: <b>{added}</b>\nВсего в базе теперь: <b>{n}</b>{tail}",
               kb([btn("🔁 Ещё раз", cb="a:imp_redis", style="success")], A_BACK))


@admin.callback_query(F.data == "a:imp")
async def a_import(c: CallbackQuery, state: FSMContext):
    total = (await fetchone("SELECT COUNT(*) c FROM users"))["c"]
    await state.set_state(ImpSt.data)
    turso = "✅ настроена" if (TURSO_URL and TURSO_TOKEN) else "❌ не настроена (нужны TURSO_URL и TURSO_TOKEN в Vercel)"
    await edit(c,
               f"📥 <b>Импорт пользователей</b>\n\n"
               f"Сейчас в базе: <b>{total}</b>. Рассылка идёт только тем, кто есть в базе.\n\n"
               f"<b>Способ 0 (твой случай).</b> Из старых ключей <code>user:ID</code> в этом же Redis — кнопка ниже.\n\n"
               f"<b>Способ 1.</b> Из старой базы Turso (с балансами и рефералами): {turso}\n\n"
               f"<b>Способ 2.</b> Пришли сюда <b>файл .txt/.csv/.json</b> со списком Telegram ID "
               f"(или просто текстом, через пробел/запятую/с новой строки). Берутся все числа от 5 цифр, "
               f"поэтому в файле должны быть только ID.\n\n"
               f"Уже существующие пользователи не перезаписываются.",
               kb([btn("🗄 Импорт из старых ключей user:*", cb="a:imp_redis", style="success")],
                  [btn("📡 Импорт из Turso", cb="a:imp_turso", style="primary")], A_BACK))
    await c.answer()


@admin.callback_query(F.data == "a:imp_turso")
async def a_import_turso(c: CallbackQuery, state: FSMContext):
    await c.answer("Загружаю…")
    try:
        rows = await turso_fetch_users()
    except Exception as ex:
        return await edit(c, f"❌ Не удалось прочитать Turso:\n<code>{esc(str(ex)[:500])}</code>",
                          kb(A_BACK))
    added, _ = await import_user_rows(rows)
    total = (await fetchone("SELECT COUNT(*) c FROM users"))["c"]
    await state.clear()
    await edit(c, f"✅ <b>Импорт из Turso завершён</b>\n\nНайдено в Turso: {len(rows)}\n"
                  f"Добавлено новых: <b>{added}</b>\nВсего в базе теперь: <b>{total}</b>", kb(A_BACK))


@admin.message(ImpSt.data)
async def a_import_data(m: Message, state: FSMContext):
    text = ""
    if m.document:
        if (m.document.file_size or 0) > 15 * 1024 * 1024:
            return await m.answer("❌ Файл слишком большой (максимум 15 МБ)", reply_markup=kb(A_BACK))
        buf = await m.bot.download(m.document)
        text = buf.read().decode("utf-8", "ignore")
    elif m.text:
        text = m.text
    else:
        return await m.answer("Пришли файл или текст со списком ID", reply_markup=kb(A_BACK))
    ids = {int(x) for x in re.findall(r"\d{5,13}", text) if int(x) > 0}
    if not ids:
        return await m.answer("❌ Не нашёл ни одного ID. Пришли ещё раз:", reply_markup=kb(A_BACK))
    added, _ = await import_user_rows([{"id": i} for i in ids])
    total = (await fetchone("SELECT COUNT(*) c FROM users"))["c"]
    await state.clear()
    await m.answer(f"✅ <b>Импорт завершён</b>\n\nID в файле: {len(ids)}\nДобавлено новых: <b>{added}</b>\n"
                   f"Уже были в базе: {len(ids) - added}\nВсего в базе теперь: <b>{total}</b>",
                   reply_markup=kb(A_BACK))


# ---------- Заявки на вывод ----------
@admin.callback_query(F.data == "a:wd")
async def a_wd(c: CallbackQuery, state: FSMContext):
    await state.clear()
    rows = await fetchall("SELECT * FROM withdrawals WHERE status='pending' ORDER BY id DESC LIMIT 20")
    btns = [[btn(f"#{w['id']} · {w['recipient']} · {w['gift']}", cb=f"a:wdv:{w['id']}")] for w in rows]
    text = f"📥 <b>Заявки на вывод</b>\n\nОжидают: {len(rows)}" if rows else "📥 <b>Заявки на вывод</b>\n\nНет заявок в ожидании 🎉"
    await edit(c, text, kb(*btns, A_BACK))
    await c.answer()


@admin.callback_query(F.data.startswith("a:wdv:"))
async def a_wd_view(c: CallbackQuery):
    w = await fetchone("SELECT * FROM withdrawals WHERE id=?", (int(c.data.split(":")[2]),))
    if not w:
        return await c.answer("Не найдена")
    markup = wd_admin_kb(w["id"]).inline_keyboard
    await edit(c, await wd_admin_text(w), kb(*markup, [btn("◀️ К заявкам", cb="a:wd", style="primary")]))
    await c.answer()


@admin.callback_query(F.data.startswith("wp:"))
async def wd_paid(c: CallbackQuery):
    w = await fetchone("SELECT * FROM withdrawals WHERE id=?", (int(c.data[3:]),))
    if not w or w["status"] != "pending":
        return await c.answer("Заявка уже обработана", show_alert=True)
    await db.execute("UPDATE withdrawals SET status='paid' WHERE id=?", (w["id"],))
    await db.execute("UPDATE users SET withdrawn=withdrawn+? WHERE id=?", (w["amount"], w["user_id"]))
    await db.commit()
    await edit(c, await wd_admin_text(w, "✅ Выплата отмечена как выполненная."))
    await c.answer("Готово ✅")
    try:
        await c.bot.send_message(
            w["user_id"],
            f"📥 <b>Заявка на вывод #{w['id']}</b>\nПолучатель: {esc(w['recipient'])}\n"
            f"Количество: {esc(w['gift'])}\n\nСтатус: ✅ Выплата одобрена")
    except Exception:
        pass
    if POST_PAYOUTS_TO_CHANNEL:
        try:
            await c.bot.send_message(
                WITHDRAW_CHANNEL,
                f"✅ <b>Выплата #{w['id']}</b>\n{esc(w['gift'])}\nПолучатель: {esc(w['recipient'])}")
        except Exception as ex:
            logging.warning("channel post failed: %s", ex)


@admin.callback_query(F.data.startswith("wr:"))
async def wd_reject(c: CallbackQuery):
    w = await fetchone("SELECT * FROM withdrawals WHERE id=?", (int(c.data[3:]),))
    if not w or w["status"] != "pending":
        return await c.answer("Заявка уже обработана", show_alert=True)
    await db.execute("UPDATE withdrawals SET status='rejected' WHERE id=?", (w["id"],))
    await db.commit()
    await edit(c, await wd_admin_text(w, "❌ Заявка отклонена, звёзды списаны."))
    await c.answer("Отклонено ❌")
    try:
        await c.bot.send_message(
            w["user_id"],
            f"📥 <b>Заявка на вывод #{w['id']}</b>\nПолучатель: {esc(w['recipient'])}\n"
            f"Количество: {esc(w['gift'])}\n\nВаша заявка отклонена ❌\n"
            f"Списано: {fmt(w['amount'])} {STAR}. Звёзды на баланс не возвращаются.")
    except Exception:
        pass


# ---------- Задания ----------
async def tasks_view():
    rows = await fetchall("SELECT * FROM tasks WHERE COALESCE(gate,0)=0 ORDER BY id")
    btns = []
    for t in rows:
        done = (await fetchone("SELECT COUNT(*) c FROM user_tasks WHERE task_id=? AND status='done'", (t["id"],)))["c"]
        icon = "🟢" if t["active"] else "⚪"
        kind = "📢" if t["kind"] == "channel" else "🤖"
        btns.append([btn(f"{icon} #{t['id']} {kind} +{fmt(t['reward'])}⭐ · выполнили: {done}", cb=f"a:tv:{t['id']}")])
    n_gate = (await fetchone("SELECT COUNT(*) c FROM tasks WHERE gate=1"))["c"]
    own_state = f"{n_gate} шт. (управление: Админ-панель → 📌 Каналы в окне подписки)"
    text = "📋 <b>Задания</b>\n\n" + (f"Всего своих: {len(rows)}. Нажми на задание, чтобы управлять 👇" if rows else "Своих заданий пока нет.") + \
        "\n\n<b>Окно подписки (/start):</b> Flowly → TGrass → PiarFlow → MGRAM + твои каналы" + \
        f"\n📌 Твои каналы в окне подписки: {own_state}" + \
        "\n<b>Раздел «💎 Задание»:</b> Flyer → Flowly → Traffy → TGrass → PiarFlow → Trafsly → MGRAM → свои задания" + \
        f"\n🛰 Flyer: {'подключён ✅' if FLYER_KEY else 'не подключён (нет FLYER_KEY)'}" + \
        f"\n📡 Flowly: {'✅' if FLOWLY_KEY else '—'} · Traffy: {'✅' if TRAFFY_KEY else '—'}" + \
        f"\n🌿 TGrass: {'✅' if TGRASS_KEY else '—'} · PiarFlow: {'✅' if PIARFLOW_KEY else '—'} · Trafsly: {'✅' if TRAFSLY_KEY else '—'}" + \
        "\n\n<i>Диагностика проверки каналов: команда /chk</i>"
    btns.append([btn("➕ Добавить задание", cb="a:task_add", style="success")])
    btns.append(A_BACK)
    return text, kb(*btns)


@admin.callback_query(F.data == "a:tasks")
async def a_tasks(c: CallbackQuery, state: FSMContext):
    await state.clear()
    text, markup = await tasks_view()
    await edit(c, text, markup)
    await c.answer()


@admin.callback_query(F.data.startswith("a:tv:"))
async def a_task_view(c: CallbackQuery):
    t = await fetchone("SELECT * FROM tasks WHERE id=?", (int(c.data.split(":")[2]),))
    if not t:
        return await c.answer("Не найдено")
    skip = (await fetchone("SELECT COUNT(*) c FROM user_tasks WHERE task_id=? AND status='skip'", (t["id"],)))["c"]
    done = (await fetchone("SELECT COUNT(*) c FROM user_tasks WHERE task_id=? AND status='done'", (t["id"],)))["c"]
    text = (f"📋 <b>Задание #{t['id']}</b>\n\n"
            f"Тип: {'📢 Канал' if t['kind'] == 'channel' else '🤖 Бот'}\n"
            f"Ссылка: {esc(t['url'])}\n"
            f"Проверка: {esc(t['chat_id']) if t['chat_id'] else '— (без проверки)'}\n"
            f"Награда: +{fmt(t['reward'])} ⭐\n"
            f"Статус: {'🟢 включено' if t['active'] else '⚪ выключено'}\n\n"
            f"✅ Выполнили: {done} · ⏭ Пропустили: {skip}")
    await edit(c, text, kb(
        [btn("⚪ Выключить" if t["active"] else "🟢 Включить", cb=f"a:tt:{t['id']}", style="primary"),
         btn("🗑 Удалить", cb=f"a:td:{t['id']}", style="danger")],
        [btn("◀️ Назад", cb="a:tasks")]))
    await c.answer()


@admin.callback_query(F.data.startswith("a:tt:"))
async def a_task_toggle(c: CallbackQuery):
    await run("UPDATE tasks SET active=1-active WHERE id=?", (int(c.data.split(":")[2]),))
    await a_task_view(c)


@admin.callback_query(F.data.startswith("a:td:"))
async def a_task_delete(c: CallbackQuery):
    tid = int(c.data.split(":")[2])
    await db.execute("DELETE FROM tasks WHERE id=?", (tid,))
    await db.execute("DELETE FROM gate_items WHERE src='own' AND row_id=?", (tid,))
    await db.commit()
    await c.answer("Удалено 🗑")
    text, markup = await tasks_view()
    await edit(c, text, markup)


CANCEL_TASKS = kb([btn("✖️ Отмена", cb="a:tasks", style="danger")])


@admin.callback_query(F.data == "a:task_add")
async def a_task_add(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await edit(c, "➕ <b>Новое задание</b>\n\nВыбери тип:", kb(
        [btn("📢 Канал", cb="a:tk:channel", style="primary"), btn("🤖 Бот", cb="a:tk:bot", style="success")],
        [btn("◀️ Назад", cb="a:tasks")]))
    await c.answer()


@admin.callback_query(F.data.startswith("a:tk:"))
async def a_task_kind(c: CallbackQuery, state: FSMContext):
    await state.update_data(kind=c.data.split(":")[2])
    await state.set_state(TaskAdd.url)
    await edit(c, "🔗 Отправь <b>ссылку</b> (https://t.me/...) — сюда можно вставить ссылку интеграции спонсора.",
               CANCEL_TASKS)
    await c.answer()


@admin.message(TaskAdd.url, F.text)
async def a_task_url(m: Message, state: FSMContext):
    url = m.text.strip()
    if not url.startswith(("https://", "http://")):
        return await m.answer("❌ Ссылка должна начинаться с https://", reply_markup=CANCEL_TASKS)
    data = await state.get_data()
    await state.update_data(url=url)
    if data["kind"] == "channel":
        pub = re.match(r"https?://t\.me/([A-Za-z][A-Za-z0-9_]{3,})/?(?:\?.*)?$", url)
        if pub:
            await state.update_data(chat="@" + pub.group(1))
        else:
            await state.set_state(TaskAdd.chat)
            return await m.answer(
                "Ссылка приватная — отправь <b>ID канала</b> (вида <code>-100123456789</code>) для проверки подписки.\n"
                "Бот должен быть админом канала. Или отправь «-» чтобы без проверки.", reply_markup=CANCEL_TASKS)
    else:
        await state.update_data(chat="")
    await state.set_state(TaskAdd.reward)
    await m.answer(f"💰 Награда за задание в ⭐ (например <code>0.25</code>) или «-» = {DEFAULT_TASK_REWARD}:",
                   reply_markup=CANCEL_TASKS)


@admin.message(TaskAdd.chat, F.text)
async def a_task_chat(m: Message, state: FSMContext):
    v = m.text.strip()
    await state.update_data(chat="" if v == "-" else norm_chat_id(v))
    await state.set_state(TaskAdd.reward)
    await m.answer(f"💰 Награда за задание в ⭐ (например <code>0.25</code>) или «-» = {DEFAULT_TASK_REWARD}:",
                   reply_markup=CANCEL_TASKS)


@admin.message(TaskAdd.reward, F.text)
async def a_task_reward(m: Message, state: FSMContext):
    v = m.text.strip().replace(",", ".")
    try:
        reward = DEFAULT_TASK_REWARD if v == "-" else float(v)
        assert reward > 0
    except Exception:
        return await m.answer("❌ Введи число больше нуля, например 0.25", reply_markup=CANCEL_TASKS)
    d = await state.get_data()
    await db.execute("INSERT INTO tasks(kind,url,chat_id,reward,gate) VALUES(?,?,?,?,0)",
                     (d["kind"], d["url"], d.get("chat", ""), reward))
    await db.commit()
    await state.clear()
    text, markup = await tasks_view()
    await m.answer("✅ Задание добавлено!\n\n" + text, reply_markup=markup)


# ---------- Свои каналы в окне подписки ----------
CANCEL_GCH = kb([btn("✖️ Отмена", cb="a:gch", style="danger")])


async def gate_ch_view():
    rows = await fetchall("SELECT * FROM tasks WHERE gate=1 ORDER BY id")
    n = int(await get_setting("gate_max"))
    btns = []
    for t in rows:
        icon = "🟢" if t["active"] else "⚪"
        btns.append([btn(f"{icon} #{t['id']} {t['url'][:45]}", cb=f"a:gv:{t['id']}")])
    text = ("📌 <b>Каналы в окне подписки</b>\n\n"
            f"Твоих каналов: <b>{len(rows)}</b> (показываются все включённые)\n"
            f"Спонсоров от интеграций (по умолчанию): <b>{n}</b>\n"
            f"<i>Для отдельного пользователя можно задать своё число: Пользователи → карточка → 🔢</i>\n\n"
            "Бот должен быть <b>админом</b> в каждом канале — иначе подписку не проверить.")
    btns.append([btn("➕ Добавить канал", cb="a:gadd", style="success")])
    btns.append([btn(f"🔢 Спонсоров от интеграций: {n}", cb="a:set:gate_max", style="primary")])
    btns.append(A_BACK)
    return text, kb(*btns)


@admin.callback_query(F.data == "a:gch")
async def a_gate_ch(c: CallbackQuery, state: FSMContext):
    await state.clear()
    text, markup = await gate_ch_view()
    await edit(c, text, markup)
    await c.answer()


@admin.callback_query(F.data == "a:gadd")
async def a_gate_add(c: CallbackQuery, state: FSMContext):
    await state.set_state(GateAdd.url)
    await edit(c, "➕ <b>Новый канал в окне подписки</b>\n\nОтправь ссылку на канал "
                  "(https://t.me/... или ссылку-приглашение):", CANCEL_GCH)
    await c.answer()


async def gate_ch_finish(m: Message, state: FSMContext, cid: str):
    d = await state.get_data()
    try:
        me = await m.bot.get_me()
        bm = await m.bot.get_chat_member(tg_chat(cid), me.id)
        if bm.status not in ("administrator", "creator"):
            return await m.answer(f"❌ Бот в этом канале не админ (статус: {bm.status}). "
                                  f"Сделай его админом и отправь ещё раз.", reply_markup=CANCEL_GCH)
    except Exception as ex:
        return await m.answer(f"❌ Не могу обратиться к каналу: <code>{esc(str(ex)[:200])}</code>\n"
                              f"Проверь, что бот добавлен админом, и отправь ещё раз.", reply_markup=CANCEL_GCH)
    await db.execute("INSERT INTO tasks(kind,url,chat_id,reward,active,gate) VALUES('channel',?,?,?,1,1)",
                     (d["url"], cid, DEFAULT_TASK_REWARD))
    await db.commit()
    await state.clear()
    text, markup = await gate_ch_view()
    await m.answer("✅ Канал добавлен в окно подписки!\n\n" + text, reply_markup=markup)


@admin.message(GateAdd.url, F.text)
async def a_gate_url(m: Message, state: FSMContext):
    url = m.text.strip()
    if not url.startswith(("https://", "http://")):
        return await m.answer("❌ Ссылка должна начинаться с https://", reply_markup=CANCEL_GCH)
    await state.update_data(url=url)
    pub = re.match(r"https?://t\.me/([A-Za-z][A-Za-z0-9_]{3,})/?(?:\?.*)?$", url)
    if pub:
        return await gate_ch_finish(m, state, "@" + pub.group(1))
    await state.set_state(GateAdd.chat)
    await m.answer("Ссылка приватная. Перешли сюда <b>любой пост из этого канала</b> "
                   "или отправь ID канала (вида <code>-100123456789</code>).\n"
                   "Бот должен быть админом канала.", reply_markup=CANCEL_GCH)


@admin.message(GateAdd.chat, F.forward_origin.chat.type == "channel")
async def a_gate_chat_fwd(m: Message, state: FSMContext):
    await gate_ch_finish(m, state, str(m.forward_origin.chat.id))


@admin.message(GateAdd.chat, F.text)
async def a_gate_chat_txt(m: Message, state: FSMContext):
    cid = norm_chat_id(m.text.strip())
    if not (re.fullmatch(r"-100\d{5,}", cid) or cid.startswith("@")):
        return await m.answer("❌ Нужен ID вида <code>-100…</code> или пересланный пост из канала",
                              reply_markup=CANCEL_GCH)
    await gate_ch_finish(m, state, cid)


@admin.callback_query(F.data.startswith("a:gv:"))
async def a_gate_view(c: CallbackQuery):
    t = await fetchone("SELECT * FROM tasks WHERE id=? AND gate=1", (int(c.data.split(":")[2]),))
    if not t:
        return await c.answer("Не найден")
    done = (await fetchone("SELECT COUNT(*) c FROM user_tasks WHERE task_id=? AND status='done'", (t["id"],)))["c"]
    text = (f"📌 <b>Канал #{t['id']}</b>\n\nСсылка: {esc(t['url'])}\n"
            f"Проверка: <code>{esc(t['chat_id'])}</code>\n"
            f"Статус: {'🟢 включён' if t['active'] else '⚪ выключен'}\n"
            f"✅ Подписались: {done}")
    await edit(c, text, kb(
        [btn("⚪ Выключить" if t["active"] else "🟢 Включить", cb=f"a:gt:{t['id']}", style="primary"),
         btn("🗑 Удалить", cb=f"a:gd:{t['id']}", style="danger")],
        [btn("◀️ Назад", cb="a:gch")]))
    await c.answer()


@admin.callback_query(F.data.startswith("a:gt:"))
async def a_gate_toggle(c: CallbackQuery):
    await run("UPDATE tasks SET active=1-active WHERE id=? AND gate=1", (int(c.data.split(":")[2]),))
    await a_gate_view(c)


@admin.callback_query(F.data.startswith("a:gd:"))
async def a_gate_delete(c: CallbackQuery):
    tid = int(c.data.split(":")[2])
    await db.execute("DELETE FROM tasks WHERE id=? AND gate=1", (tid,))
    await db.execute("DELETE FROM gate_items WHERE src='own' AND row_id=?", (tid,))
    await db.commit()
    await c.answer("Удалено 🗑")
    text, markup = await gate_ch_view()
    await edit(c, text, markup)


# ---------- Промокоды ----------
async def promos_view():
    rows = await fetchall("SELECT * FROM promos ORDER BY rowid DESC LIMIT 30")
    btns = []
    for p in rows:
        lim = p["max_uses"] or "∞"
        btns.append([btn(f"🎟 {p['code']} · {fmt(p['reward'])}⭐ · {p['uses']}/{lim}", cb=f"a:pv:{p['code']}")])
    text = "🎟 <b>Промокоды</b>\n\n" + ("Нажми на промокод, чтобы управлять 👇" if rows else "Промокодов пока нет.")
    btns.append([btn("➕ Создать промокод", cb="a:promo_add", style="success")])
    btns.append(A_BACK)
    return text, kb(*btns)


@admin.callback_query(F.data == "a:promos")
async def a_promos(c: CallbackQuery, state: FSMContext):
    await state.clear()
    text, markup = await promos_view()
    await edit(c, text, markup)
    await c.answer()


@admin.callback_query(F.data.startswith("a:pv:"))
async def a_promo_view(c: CallbackQuery):
    p = await fetchone("SELECT * FROM promos WHERE code=?", (c.data.split(":", 2)[2],))
    if not p:
        return await c.answer("Не найден")
    text = (f"🎟 <b>Промокод</b> <code>{esc(p['code'])}</code>\n\n"
            f"Награда: {fmt(p['reward'])} ⭐\n"
            f"Активаций: {p['uses']} / {p['max_uses'] or '∞'}")
    await edit(c, text, kb([btn("🗑 Удалить", cb=f"a:pd:{p['code']}", style="danger")],
                           [btn("◀️ Назад", cb="a:promos", style="primary")]))
    await c.answer()


@admin.callback_query(F.data.startswith("a:pd:"))
async def a_promo_del(c: CallbackQuery):
    code = c.data.split(":", 2)[2]
    await run("DELETE FROM promos WHERE code=?", (code,))
    await c.answer("Удалено 🗑")
    text, markup = await promos_view()
    await edit(c, text, markup)


CANCEL_PROMOS = kb([btn("✖️ Отмена", cb="a:promos", style="danger")])


@admin.callback_query(F.data == "a:promo_add")
async def a_promo_add(c: CallbackQuery, state: FSMContext):
    await state.set_state(PromoAdd.code)
    await edit(c, "➕ <b>Новый промокод</b>\n\nОтправь текст промокода (латиница/цифры) или «-» для случайного:",
               CANCEL_PROMOS)
    await c.answer()


@admin.message(PromoAdd.code, F.text)
async def a_promo_code(m: Message, state: FSMContext):
    v = m.text.strip().upper()
    if v == "-":
        v = "".join(random.choices(string.ascii_uppercase + string.digits, k=8))
    if not re.fullmatch(r"[A-Z0-9_]{3,32}", v):
        return await m.answer("❌ Только латиница, цифры и _ (3–32 символа)", reply_markup=CANCEL_PROMOS)
    if await fetchone("SELECT 1 FROM promos WHERE code=?", (v,)):
        return await m.answer("❌ Такой промокод уже есть", reply_markup=CANCEL_PROMOS)
    await state.update_data(code=v)
    await state.set_state(PromoAdd.reward)
    await m.answer("💰 Сколько ⭐ даёт промокод? (например <code>1</code>)", reply_markup=CANCEL_PROMOS)


@admin.message(PromoAdd.reward, F.text)
async def a_promo_reward(m: Message, state: FSMContext):
    try:
        r = float(m.text.strip().replace(",", "."))
        assert r > 0
    except Exception:
        return await m.answer("❌ Введи число больше нуля", reply_markup=CANCEL_PROMOS)
    await state.update_data(reward=r)
    await state.set_state(PromoAdd.uses)
    await m.answer("👥 Сколько раз можно активировать? (<code>0</code> = без лимита)", reply_markup=CANCEL_PROMOS)


@admin.message(PromoAdd.uses, F.text)
async def a_promo_uses(m: Message, state: FSMContext):
    try:
        n = int(m.text.strip())
        assert n >= 0
    except Exception:
        return await m.answer("❌ Введи целое число (0 = без лимита)", reply_markup=CANCEL_PROMOS)
    d = await state.get_data()
    await run("INSERT INTO promos(code,reward,max_uses) VALUES(?,?,?)", (d["code"], d["reward"], n))
    await state.clear()
    text, markup = await promos_view()
    await m.answer(f"✅ Промокод <code>{d['code']}</code> создан: {fmt(d['reward'])} ⭐, лимит: {n or '∞'}\n\n" + text,
                   reply_markup=markup)


# ---------- Пользователи ----------
async def user_card(uid: int):
    u = await get_user(uid)
    if not u:
        return None, None
    invited = await ref_count(uid)
    done = (await fetchone("SELECT COUNT(*) c FROM done_tasks WHERE user_id=?", (uid,)))["c"]
    valid = (await fetchone("SELECT COUNT(*) c FROM done_valid WHERE user_id=?", (uid,)))["c"]
    in_code = uid in RESET_IDS
    has_e = in_code or bool(await fetchone("SELECT 1 FROM reset_access WHERE user_id=?", (uid,)))
    uname = f"@{u['username']}" if u["username"] else "—"

    # --- индивидуальные настройки пользователя ---
    custom = u["ref_reward_custom"]
    rr_line = (f"🎁 Награда за реферала: <b>{fmt(custom)} ⭐</b> (индивидуальная)" if custom is not None
               else f"🎁 Награда за реферала: {fmt(await get_setting('ref_reward'))} ⭐ (стандартная)")
    thr = u["ref_tasks_custom"]
    thr_line = (f"🎯 Порог спонсоров для его рефералов: <b>{int(thr)}</b> (индивидуальный)" if thr is not None
                else f"🎯 Порог спонсоров для его рефералов: {int(await get_setting('ref_tasks'))} (стандартный)")
    gc = u["gate_custom"]
    gc_line = (f"🔢 Спонсоров в его окне подписки: <b>{int(gc)}</b> (индивидуально)" if gc is not None
               else f"🔢 Спонсоров в его окне подписки: {int(await get_setting('gate_max'))} (стандартно)")
    if uid in SPONSOR_PICK_IDS:
        gc_line = f"🔢 Спонсоров в окне подписки: {await gate_limit(uid)} (выбор аккаунта через /n)"

    e_line = ("♻️ Команда /e: доступна ✅" + (" (прописана в коде)" if in_code else "")) if has_e \
        else "♻️ Команда /e: нет доступа"
    text = (f"👤 <b>{esc(u['full_name'])}</b> ({esc(uname)})\n"
            f"ID: <code>{uid}</code>\n"
            f"Регистрация: {u['created_at']}\n"
            f"Пригласил: {u['referrer_id'] or '—'}\n\n"
            f"💰 Баланс: {fmt(u['balance'])} ⭐\n"
            f"📈 Заработано: {fmt(u['earned'])} · 📤 Выведено: {fmt(u['withdrawn'])}\n"
            f"👥 Рефералов: {invited} · ✅ Заданий: {done} (живых: {valid})\n\n"
            f"<b>Индивидуальные настройки:</b>\n"
            f"{rr_line}\n"
            f"{thr_line}\n"
            f"{gc_line}\n\n"
            f"{e_line}\n"
            f"Статус: {'🚫 забанен' if u['banned'] else '✅ активен'}")
    if has_e:
        e_btn = btn("🚫 Забрать /e", cb=f"a:ure:{uid}", style="danger")
    else:
        e_btn = btn("♻️ Выдать /e", cb=f"a:ure:{uid}", style="success")
    markup = kb(
        [btn("➕ Начислить", cb=f"a:uadd:{uid}", style="success"),
         btn("➖ Списать", cb=f"a:usub:{uid}", style="danger")],
        [btn(f"👥 Рефералы ({invited})", cb=f"a:uref:{uid}:0", style="primary")],
        [btn("🎁 Награда за реферала", cb=f"a:ucr:{uid}", style="success")],
        [btn("🎯 Порог спонсоров", cb=f"a:uct:{uid}", style="success")],
        [btn("🔢 Спонсоров в окне подписки", cb=f"a:ugc:{uid}", style="success")],
        [e_btn],
        [btn("✅ Разбанить" if u["banned"] else "🚫 Забанить", cb=f"a:uban:{uid}", style="primary")],
        [btn("◀️ Назад", cb="a:users")])
    return text, markup


@admin.callback_query(F.data == "a:users")
async def a_users(c: CallbackQuery, state: FSMContext):
    await state.set_state(UserAdm.find)
    await edit(c, "👥 <b>Пользователи</b>\n\nОтправь <b>ID</b> или <b>@username</b> пользователя:",
               kb(A_BACK))
    await c.answer()


@admin.message(UserAdm.find, F.text)
async def a_user_find(m: Message, state: FSMContext):
    v = m.text.strip().lstrip("@")
    row = await get_user(int(v)) if v.isdigit() else await fetchone(
        "SELECT * FROM users WHERE LOWER(username)=LOWER(?)", (v,))
    if not row:
        return await m.answer("❌ Пользователь не найден. Попробуй ещё раз:", reply_markup=kb(A_BACK))
    await state.clear()
    text, markup = await user_card(row["id"])
    await m.answer(text, reply_markup=markup)


@admin.callback_query(F.data.startswith("a:uban:"))
async def a_user_ban(c: CallbackQuery):
    uid = int(c.data.split(":")[2])
    await run("UPDATE users SET banned=1-banned WHERE id=?", (uid,))
    text, markup = await user_card(uid)
    await edit(c, text, markup)
    await c.answer("Готово")


@admin.callback_query(F.data.startswith(("a:uadd:", "a:usub:")))
async def a_user_bal(c: CallbackQuery, state: FSMContext):
    _, kind, uid = c.data.split(":")
    await state.set_state(UserAdm.amount)
    await state.update_data(uid=int(uid), sign=1 if kind == "uadd" else -1)
    await edit(c, "Введи сумму в ⭐ (например <code>5</code>):", kb(A_BACK))
    await c.answer()


@admin.message(UserAdm.amount, F.text)
async def a_user_amount(m: Message, state: FSMContext):
    try:
        v = float(m.text.strip().replace(",", "."))
        assert v > 0
    except Exception:
        return await m.answer("❌ Введи число больше нуля", reply_markup=kb(A_BACK))
    d = await state.get_data()
    if d["sign"] > 0:
        await run("UPDATE users SET balance=balance+?, earned=earned+? WHERE id=?", (v, v, d["uid"]))
    else:
        await run("UPDATE users SET balance=MAX(0, balance-?) WHERE id=?", (v, d["uid"]))
    await state.clear()
    text, markup = await user_card(d["uid"])
    await m.answer("✅ Баланс обновлён\n\n" + text, reply_markup=markup)


# ---------- Доступ к команде /e ----------
@admin.callback_query(F.data.startswith("a:ure:"))
async def a_user_reset_toggle(c: CallbackQuery):
    uid = int(c.data.split(":")[2])
    if uid in RESET_IDS:
        return await c.answer("Этот ID прописан в RESET_IDS в коде — убрать можно только правкой кода", show_alert=True)
    if await fetchone("SELECT 1 FROM reset_access WHERE user_id=?", (uid,)):
        await run("DELETE FROM reset_access WHERE user_id=?", (uid,))
        await c.answer("Доступ к /e отозван")
    else:
        await run("INSERT OR IGNORE INTO reset_access(user_id) VALUES(?)", (uid,))
        await c.answer("Доступ к /e выдан ✅")
    text, markup = await user_card(uid)
    await edit(c, text, markup)


# ---------- Кого пригласил пользователь (с прогрессом по спонсорам) ----------
REF_PAGE = 20


@admin.callback_query(F.data.startswith("a:uref:"))
async def a_user_refs(c: CallbackQuery):
    _, _, uid, page = c.data.split(":")
    uid, page = int(uid), int(page)
    owner = await get_user(uid)
    if not owner:
        return await c.answer("Не найден")
    need = await ref_tasks_for(owner)   # индивидуальный порог этого пользователя (или общий)
    total = await ref_count(uid)
    rows = await fetchall(
        "SELECT u.id, u.username, u.full_name, u.ref_paid, u.ref_penalized, u.score, "
        "(SELECT COUNT(*) FROM done_valid d WHERE d.user_id=u.id) AS valid "
        "FROM users u WHERE u.referrer_id=? ORDER BY u.created_at, u.id LIMIT ? OFFSET ?",
        (uid, REF_PAGE, page * REF_PAGE))
    lines = [f"👥 <b>Рефералы {esc(owner['full_name'])}</b> — всего {total}\n"
             f"<i>№ · пользователь · спонсоров выполнено / нужно {need}</i>\n"]
    for i, r in enumerate(rows, start=page * REF_PAGE + 1):
        name = f"@{esc(r['username'])}" if r["username"] else esc(r["full_name"])
        mark = ("💰" if r["ref_paid"] else "") + ("⚠️" if r["ref_penalized"] else "")
        pts = "" if r["score"] is None else f" · баллы: {r['score']}"
        lines.append(f"{i}. {name} (<code>{r['id']}</code>) — <b>{r['valid']}</b>/{need}{pts} {mark}".rstrip())
    if not rows:
        lines.append("Пока никого.")
    lines.append("\n💰 — награда выдана · ⚠️ — был штраф за отписку")
    nav = []
    if page > 0:
        nav.append(btn("⬅️", cb=f"a:uref:{uid}:{page - 1}"))
    if (page + 1) * REF_PAGE < total:
        nav.append(btn("➡️", cb=f"a:uref:{uid}:{page + 1}"))
    markup = kb(*([nav] if nav else []),
                [btn("🔄 Обновить", cb=f"a:uref:{uid}:{page}", style="success")],
                [btn("◀️ К пользователю", cb=f"a:ucrc:{uid}", style="primary")])
    await edit(c, "\n".join(lines), markup)
    await c.answer()


# ---------- Индивидуальная награда за реферала ----------
@admin.callback_query(F.data.startswith("a:ucr:"))
async def a_user_custom(c: CallbackQuery, state: FSMContext):
    uid = int(c.data.split(":")[2])
    u = await get_user(uid)
    if not u:
        return await c.answer("Не найден")
    await state.set_state(UserAdm.custom)
    await state.update_data(uid=uid)
    cur = f"{fmt(u['ref_reward_custom'])} ⭐" if u["ref_reward_custom"] is not None \
        else f"стандартная ({fmt(await get_setting('ref_reward'))} ⭐)"
    await edit(c, f"🎁 <b>Награда за реферала для {esc(u['full_name'])}</b>\n\n"
                  f"Сейчас: {cur}\n\n"
                  f"Введи, сколько ⭐ он будет получать за каждого приглашённого "
                  f"(например <code>4</code> или <code>5</code>).\n"
                  f"Действует на новые начисления; уже выданные не меняются.",
               kb([btn("♻️ Вернуть стандартную", cb=f"a:ucrx:{uid}", style="danger")],
                  [btn("✖️ Отмена", cb=f"a:ucrc:{uid}", style="primary")]))
    await c.answer()


@admin.callback_query(F.data.startswith("a:ucrc:"))
async def a_user_custom_cancel(c: CallbackQuery, state: FSMContext):
    await state.clear()
    text, markup = await user_card(int(c.data.split(":")[2]))
    await edit(c, text, markup)
    await c.answer()


@admin.callback_query(F.data.startswith("a:ucrx:"))
async def a_user_custom_reset(c: CallbackQuery, state: FSMContext):
    uid = int(c.data.split(":")[2])
    await run("UPDATE users SET ref_reward_custom=NULL WHERE id=?", (uid,))
    await state.clear()
    text, markup = await user_card(uid)
    await edit(c, text, markup)
    await c.answer("Стандартная награда ♻️")


@admin.message(UserAdm.custom, F.text)
async def a_user_custom_value(m: Message, state: FSMContext):
    v = m.text.strip().replace(",", ".")
    d = await state.get_data()
    if v == "-":
        await run("UPDATE users SET ref_reward_custom=NULL WHERE id=?", (d["uid"],))
    else:
        try:
            r = float(v)
            assert r > 0
        except Exception:
            return await m.answer("❌ Введи число больше нуля (или «-» чтобы вернуть стандартную)")
        await run("UPDATE users SET ref_reward_custom=? WHERE id=?", (r, d["uid"]))
    await state.clear()
    text, markup = await user_card(d["uid"])
    await m.answer("✅ Сохранено\n\n" + text, reply_markup=markup)


# ---------- Индивидуальный порог спонсоров (сколько спонсоров должен выполнить его реферал) ----------
@admin.callback_query(F.data.startswith("a:uct:"))
async def a_user_thr(c: CallbackQuery, state: FSMContext):
    uid = int(c.data.split(":")[2])
    u = await get_user(uid)
    if not u:
        return await c.answer("Не найден")
    await state.set_state(UserAdm.thr)
    await state.update_data(uid=uid)
    gen = int(await get_setting("ref_tasks"))
    cur = f"{int(u['ref_tasks_custom'])}" if u["ref_tasks_custom"] is not None else f"стандартный ({gen})"
    await edit(c, f"🎯 <b>Порог спонсоров для рефералов {esc(u['full_name'])}</b>\n\n"
                  f"Сейчас: <b>{cur}</b>\n\n"
                  f"Введи, сколько спонсоров с сервисов должен выполнить <b>каждый приглашённый им</b> "
                  f"пользователь, чтобы {esc(u['full_name'])} получил награду за реферала.\n"
                  f"Например <code>1</code>, <code>3</code>, <code>5</code>. "
                  f"<code>0</code> — награда сразу после окна подписки.\n"
                  f"Применяется и к уже приглашённым, которым награда ещё не выдана.",
               kb([btn("♻️ Вернуть стандартный", cb=f"a:uctx:{uid}", style="danger")],
                  [btn("✖️ Отмена", cb=f"a:ucrc:{uid}", style="primary")]))
    await c.answer()


@admin.callback_query(F.data.startswith("a:uctx:"))
async def a_user_thr_reset(c: CallbackQuery, state: FSMContext):
    uid = int(c.data.split(":")[2])
    await run("UPDATE users SET ref_tasks_custom=NULL WHERE id=?", (uid,))
    await state.clear()
    text, markup = await user_card(uid)
    await edit(c, text, markup)
    await c.answer("Стандартный порог ♻️")


@admin.message(UserAdm.thr, F.text)
async def a_user_thr_value(m: Message, state: FSMContext):
    v = m.text.strip()
    d = await state.get_data()
    if v == "-":
        await run("UPDATE users SET ref_tasks_custom=NULL WHERE id=?", (d["uid"],))
    else:
        try:
            n = int(v)
            assert 0 <= n <= 100
        except Exception:
            return await m.answer("❌ Введи целое число от 0 до 100 (или «-» чтобы вернуть стандартный)")
        await run("UPDATE users SET ref_tasks_custom=? WHERE id=?", (n, d["uid"]))
    await state.clear()
    text, markup = await user_card(d["uid"])
    await m.answer("✅ Сохранено\n\n" + text, reply_markup=markup)


# ---------- Индивидуальное число спонсоров в окне подписки ----------
@admin.callback_query(F.data.startswith("a:ugc:"))
async def a_user_gate(c: CallbackQuery, state: FSMContext):
    uid = int(c.data.split(":")[2])
    u = await get_user(uid)
    if not u:
        return await c.answer("Не найден")
    if uid in SPONSOR_PICK_IDS:
        return await c.answer("У этого аккаунта число спонсоров выбирается самим через /n", show_alert=True)
    await state.set_state(UserAdm.gatec)
    await state.update_data(uid=uid)
    gen = int(await get_setting("gate_max"))
    cur = f"{int(u['gate_custom'])}" if u["gate_custom"] is not None else f"стандартно ({gen})"
    await edit(c, f"🔢 <b>Спонсоров в окне подписки для {esc(u['full_name'])}</b>\n\n"
                  f"Сейчас: <b>{cur}</b>\n\n"
                  f"Введи, сколько спонсоров от интеграций показывать этому пользователю при /start "
                  f"(от 1 до {GATE_CUSTOM_MAX}). Твои каналы добавляются отдельно.\n"
                  f"Действует, когда окно подписки собирается заново (новый пользователь или после сброса).",
               kb([btn("♻️ Вернуть стандартное", cb=f"a:ugcx:{uid}", style="danger")],
                  [btn("✖️ Отмена", cb=f"a:ucrc:{uid}", style="primary")]))
    await c.answer()


@admin.callback_query(F.data.startswith("a:ugcx:"))
async def a_user_gate_reset(c: CallbackQuery, state: FSMContext):
    uid = int(c.data.split(":")[2])
    await run("UPDATE users SET gate_custom=NULL WHERE id=?", (uid,))
    await state.clear()
    text, markup = await user_card(uid)
    await edit(c, text, markup)
    await c.answer("Стандартное число ♻️")


@admin.message(UserAdm.gatec, F.text)
async def a_user_gate_value(m: Message, state: FSMContext):
    v = m.text.strip()
    d = await state.get_data()
    if v == "-":
        await run("UPDATE users SET gate_custom=NULL WHERE id=?", (d["uid"],))
    else:
        try:
            n = int(v)
            assert 1 <= n <= GATE_CUSTOM_MAX
        except Exception:
            return await m.answer(f"❌ Введи целое число от 1 до {GATE_CUSTOM_MAX} (или «-» чтобы вернуть стандартное)")
        await run("UPDATE users SET gate_custom=? WHERE id=?", (n, d["uid"]))
    await state.clear()
    text, markup = await user_card(d["uid"])
    await m.answer("✅ Сохранено\n\n" + text, reply_markup=markup)


# ---------- Рассылка ----------
@admin.callback_query(F.data == "a:cast")
async def a_cast(c: CallbackQuery, state: FSMContext):
    await state.set_state(Cast.msg)
    total = (await fetchone("SELECT COUNT(*) c FROM users WHERE banned=0"))["c"]
    await edit(c, f"📨 <b>Рассылка</b>\n\nВ базе сейчас <b>{total}</b> пользователей. Если старые пользователи "
                  f"не видны — сначала «📥 Импорт пользователей» в главном меню админки.\n\n"
                  "Отправь сообщение для рассылки (текст, фото, видео — что угодно, "
                  "форматирование сохранится):", kb(A_BACK))
    await c.answer()


@admin.message(Cast.msg)
async def a_cast_msg(m: Message, state: FSMContext):
    await state.update_data(chat=m.chat.id, mid=m.message_id)
    n = (await fetchone("SELECT COUNT(*) c FROM users WHERE banned=0"))["c"]
    await m.answer(f"👆 Так выглядит сообщение.\n\nОтправить <b>{n}</b> пользователям?", reply_markup=kb(
        [btn("✅ Запустить", cb="a:cast_go", style="success"),
         btn("✖️ Отмена", cb="a:menu", style="danger")]))


async def _cast_one(bot: Bot, uid: int, d: dict) -> int:
    try:
        await bot.copy_message(uid, d["chat"], d["mid"])
        return 1
    except TelegramRetryAfter as ex:
        await asyncio.sleep(min(ex.retry_after, 5))
        try:
            await bot.copy_message(uid, d["chat"], d["mid"])
            return 1
        except Exception:
            return 0
    except Exception:
        return 0


@admin.callback_query(F.data == "a:cast_go")
async def a_cast_go(c: CallbackQuery, state: FSMContext):
    """Рассылка порциями: один вызов Vercel живёт ≤ 60 с, поэтому прогресс хранится в cast_log, а «Продолжить» дошлёт остальным."""
    d = await state.get_data()
    if not d:
        return await c.answer("Сессия устарела", show_alert=True)
    await c.answer()
    ck = f"{d['chat']}:{d['mid']}"
    ids = [r["id"] for r in await fetchall(
        "SELECT id FROM users WHERE banned=0 AND id NOT IN (SELECT user_id FROM cast_log WHERE ck=?) "
        "ORDER BY id", (ck,))]
    await edit(c, f"⏳ Рассылка идёт… осталось {len(ids)}")
    deadline = time.monotonic() + 40
    i = 0
    while i < len(ids) and time.monotonic() < deadline:
        batch = ids[i:i + 20]
        i += len(batch)
        res = await asyncio.gather(*(_cast_one(c.bot, uid, d) for uid in batch))
        await db.batch([("INSERT OR IGNORE INTO cast_log(ck,user_id,ok) VALUES(?,?,?)", (ck, uid, ok))
                        for uid, ok in zip(batch, res)])
        await asyncio.sleep(0.7)
    left = len(ids) - i
    if left > 0:
        try:
            await c.message.edit_text(
                f"⏳ Отправлено порцию, осталось <b>{left}</b>. Нажми «Продолжить».",
                reply_markup=kb([btn("▶️ Продолжить", cb="a:cast_go", style="success")], A_BACK))
        except TelegramBadRequest:
            pass
        return
    st = await fetchone("SELECT COALESCE(SUM(ok),0) AS ok, COUNT(*) AS n FROM cast_log WHERE ck=?", (ck,))
    await state.clear()
    await run("DELETE FROM cast_log WHERE ck=?", (ck,))
    try:
        await c.message.edit_text(
            f"✅ <b>Рассылка завершена</b>\n\nДоставлено: {st['ok']}\nНе доставлено: {st['n'] - st['ok']}",
            reply_markup=kb(A_BACK))
    except TelegramBadRequest:
        pass


# ---------- Настройки ----------
async def settings_view():
    rr, rt = await get_setting("ref_reward"), int(await get_setting("ref_tasks"))
    pen = await get_setting("unsub_penalty")
    pen_task = await get_setting("unsub_penalty_task")
    fr = await get_setting("flyer_reward")
    gr = await get_setting("tgrass_reward")
    gm = int(await get_setting("gate_max"))
    xr = {k: await get_setting(f"{k}_reward") for k in EXT_NAMES}
    text = (f"⚙️ <b>Настройки (общие, для всех)</b>\n\n"
            f"💰 Награда за реферала: <b>{fmt(rr)}</b> ⭐\n"
            f"🎯 Порог спонсоров для награды: <b>{rt}</b> (меньше — нужно 1 задание реферала)\n"
            f"🔢 Спонсоров от интеграций в окне подписки: <b>{gm}</b>\n"
            f"😡 Штраф за отписку: спонсор <b>{fmt(pen)}</b> ⭐ · задание <b>{fmt(pen_task)}</b> ⭐\n"
            f"🛰 Flyer: <b>{fmt(fr)}</b> ⭐ · 🌿 TGrass: <b>{fmt(gr)}</b> ⭐\n"
            f"📡 MGRAM: <b>{fmt(xr['mgram'])}</b> ⭐ · Flowly: <b>{fmt(xr['flowly'])}</b> ⭐ · Traffy: <b>{fmt(xr['traffy'])}</b> ⭐ · "
            f"PiarFlow: <b>{fmt(xr['piarflow'])}</b> ⭐ · Trafsly: <b>{fmt(xr['trafsly'])}</b> ⭐\n\n"
            f"<i>Для отдельного человека награда, порог и число спонсоров в окне задаются в "
            f"👥 Пользователи → карточка пользователя.</i>")
    return text, kb([btn("💰 Награда за реферала", cb="a:set:ref_reward", style="primary")],
                    [btn("🎯 Порог спонсоров для награды", cb="a:set:ref_tasks", style="primary")],
                    [btn("😡 Штраф: спонсор", cb="a:set:unsub_penalty", style="danger"),
                     btn("😡 Штраф: задание", cb="a:set:unsub_penalty_task", style="danger")],
                    [btn("🛰 Flyer", cb="a:set:flyer_reward", style="success"),
                     btn("🌿 TGrass", cb="a:set:tgrass_reward", style="success"),
                     btn("📡 Flowly", cb="a:set:flowly_reward", style="success")],
                    [btn("📡 MGRAM", cb="a:set:mgram_reward", style="success")],
                    [btn("📡 Traffy", cb="a:set:traffy_reward", style="success"),
                     btn("📡 PiarFlow", cb="a:set:piarflow_reward", style="success"),
                     btn("📡 Trafsly", cb="a:set:trafsly_reward", style="success")],
                    [btn("🔢 Спонсоров в окне подписки", cb="a:set:gate_max", style="primary")],
                    A_BACK)


@admin.callback_query(F.data == "a:set")
async def a_set(c: CallbackQuery, state: FSMContext):
    await state.clear()
    text, markup = await settings_view()
    await edit(c, text, markup)
    await c.answer()


@admin.callback_query(F.data.startswith("a:set:"))
async def a_set_key(c: CallbackQuery, state: FSMContext):
    key = c.data.split(":")[2]
    await state.set_state(SetSt.value)
    await state.update_data(key=key)
    label = {"ref_reward": "награду за реферала (⭐)",
             "ref_tasks": "порог: сколько спонсоров должен выполнить реферал (шт.)",
             "ref_min": "минимум спонсоров, при котором платим (шт.)",
             "unsub_penalty": "штраф за отписку от спонсора (⭐)",
             "unsub_penalty_task": "штраф за отписку от задания (⭐)",
             "flyer_reward": "награду за задание Flyer (⭐)",
             "flowly_reward": "награду за задание Flowly (⭐)",
             "tgrass_reward": "награду за задание TGrass (⭐)",
             "trafsly_reward": "награду за задание Trafsly (⭐)",
             "piarflow_reward": "награду за задание PiarFlow (⭐)",
             "traffy_reward": "награду за задание Traffy (⭐)",
             "mgram_reward": "награду за задание MGRAM (⭐)",
             "gate_max": "сколько спонсоров от интеграций показывать в окне подписки (шт.)"}.get(key, key)
    await edit(c, f"Введи новое значение: <b>{label}</b>", kb([btn("✖️ Отмена", cb="a:set", style="danger")]))
    await c.answer()


@admin.message(SetSt.value, F.text)
async def a_set_value(m: Message, state: FSMContext):
    d = await state.get_data()
    try:
        v = float(m.text.strip().replace(",", "."))
        assert v > 0
        if d["key"] in ("ref_tasks", "ref_min", "gate_max"):
            v = int(v)
            assert v > 0
    except Exception:
        return await m.answer("❌ Введи положительное число")
    await run("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)", (d["key"], str(v)))
    _SET_CACHE.clear()
    await state.clear()
    text, markup = await settings_view()
    await m.answer("✅ Сохранено\n\n" + text, reply_markup=markup)
 
# ============================== МОИ СПОНСОРЫ (с лимитом подписок) ==============================
# Вставить целиком ПЕРЕД заголовком «FASTAPI-ПРИЛОЖЕНИЕ». Остальной код не меняется.
REQUIRED_COLUMNS["tasks"]["max_subs"] = "INTEGER DEFAULT 0"   # 0 = без лимита
SCHEMA_V = "17"   # чтобы новые колонки добавились в существующую базу


class SpSt(StatesGroup):
    url = State()
    chat = State()
    limit = State()
    reward = State()
    edit = State()


SP_CANCEL = kb([btn("✖️ Отмена", cb="sp:list", style="danger")])


async def sp_count(tid: int) -> int:
    return (await fetchone("SELECT COUNT(*) c FROM user_tasks WHERE task_id=? AND status='done'", (tid,)))["c"]


async def sp_check_limit(bot, tid: int):
    """Выключает спонсора, когда набрано нужное число подписок."""
    t = await fetchone("SELECT * FROM tasks WHERE id=?", (tid,))
    if not t or not t["active"] or not t["max_subs"]:
        return
    done = await sp_count(tid)
    if done < t["max_subs"]:
        return
    await run("UPDATE tasks SET active=0 WHERE id=?", (tid,))
    if bot is None:
        return
    for aid in ADMIN_IDS:
        try:
            await bot.send_message(aid, f"🏁 Спонсор #{tid} набрал {done}/{t['max_subs']} подписок и выключен.\n"
                                        f"{esc(t['url'])}")
        except Exception:
            pass


# ---- подключаем лимит к уже существующим функциям ----
_sp_complete_task = complete_task
_sp_gate_check_one = gate_check_one
_sp_gate_mark = gate_mark
_sp_admin_menu = admin_menu
_SP_BOT = {"bot": None}


async def complete_task(bot, uid: int, t):
    ok = await _sp_complete_task(bot, uid, t)
    if ok:
        await sp_check_limit(bot, t["id"])
    return ok


async def gate_check_one(src: str, row, uid: int, bot=None) -> str:
    _SP_BOT["bot"] = bot
    return await _sp_gate_check_one(src, row, uid, bot)


async def gate_mark(src: str, row, status: str, uid: int = None) -> int:
    n = await _sp_gate_mark(src, row, status, uid)
    if n and src == "own" and status == "done":
        await sp_check_limit(_SP_BOT["bot"], row["id"])
    return n


def admin_menu():
    text, markup = _sp_admin_menu()
    rows = list(markup.inline_keyboard)
    rows.insert(-1, [btn("🤝 Мои спонсоры", cb="sp:list", style="success")])
    return text, kb(*rows)


# ---- список и карточка ----
async def sp_list_view(page: int = 0):
    total = (await fetchone("SELECT COUNT(*) c FROM tasks"))["c"]
    rows = await fetchall("SELECT * FROM tasks ORDER BY id DESC LIMIT 10 OFFSET ?", (page * 10,))
    btns = []
    for t in rows:
        place = "📌" if t["gate"] else "💎"
        kind = "📢" if t["kind"] == "channel" else "🤖"
        btns.append([btn(f"{'🟢' if t['active'] else '⚪'} #{t['id']} {place}{kind} "
                         f"{await sp_count(t['id'])}/{t['max_subs'] or '∞'} {t['url'][-25:]}",
                         cb=f"sp:v:{t['id']}")])
    nav = []
    if page > 0:
        nav.append(btn("⬅️", cb=f"sp:p:{page - 1}"))
    if (page + 1) * 10 < total:
        nav.append(btn("➡️", cb=f"sp:p:{page + 1}"))
    if nav:
        btns.append(nav)
    btns.append([btn("➕ Добавить спонсора", cb="sp:add", style="success")])
    btns.append(A_BACK)
    return (f"🤝 <b>Мои спонсоры</b>: {total}\n\n📌 окно /start · 💎 раздел «Задание»\n"
            f"Цифры: подписалось / лимит"), kb(*btns)


async def sp_card(tid: int):
    t = await fetchone("SELECT * FROM tasks WHERE id=?", (tid,))
    if not t:
        return await sp_list_view()
    unsub = (await fetchone("SELECT COUNT(*) c FROM user_tasks WHERE task_id=? AND penalized=1", (tid,)))["c"]
    text = (f"🤝 <b>Спонсор #{tid}</b>\n\n"
            f"Где: {'📌 окно /start' if t['gate'] else '💎 раздел «Задание»'}\n"
            f"Тип: {'📢 канал' if t['kind'] == 'channel' else '🤖 бот (запуск не проверяется)'}\n"
            f"Ссылка: {esc(t['url'])}\n"
            f"ID: <code>{esc(t['chat_id']) or '— без проверки'}</code>\n"
            f"Подписок: <b>{await sp_count(tid)}</b> из <b>{t['max_subs'] or '∞'}</b> · отписались: {unsub}\n"
            + ("" if t["gate"] else f"Награда: {fmt(t['reward'])} ⭐\n")
            + f"Статус: {'🟢 включён' if t['active'] else '⚪ выключен'}")
    rows = [[btn("🎯 Лимит подписок", cb=f"sp:e:max_subs:{tid}", style="primary"),
             btn("🔗 Ссылка", cb=f"sp:e:url:{tid}", style="primary")]]
    second = []
    if t["kind"] == "channel":
        second.append(btn("🆔 ID канала", cb=f"sp:e:chat_id:{tid}"))
    if not t["gate"]:
        second.append(btn("💰 Награда", cb=f"sp:e:reward:{tid}"))
    if second:
        rows.append(second)
    rows.append([btn("⚪ Выключить" if t["active"] else "🟢 Включить", cb=f"sp:t:{tid}", style="success"),
                 btn("🗑 Удалить", cb=f"sp:d:{tid}", style="danger")])
    rows.append([btn("◀️ Назад", cb="sp:list")])
    return text, kb(*rows)


@admin.callback_query(F.data == "sp:list")
@admin.callback_query(F.data.startswith("sp:p:"))
async def sp_list(c: CallbackQuery, state: FSMContext):
    await state.clear()
    page = int(c.data.split(":")[2]) if c.data.startswith("sp:p:") else 0
    await edit(c, *await sp_list_view(page))
    await c.answer()


@admin.callback_query(F.data.startswith("sp:v:"))
async def sp_view(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await edit(c, *await sp_card(int(c.data.split(":")[2])))
    await c.answer()


@admin.callback_query(F.data.startswith("sp:t:"))
async def sp_toggle(c: CallbackQuery):
    tid = int(c.data.split(":")[2])
    t = await fetchone("SELECT * FROM tasks WHERE id=?", (tid,))
    if not t:
        return await c.answer("Не найден")
    if not t["active"] and t["max_subs"] and await sp_count(tid) >= t["max_subs"]:
        return await c.answer("Лимит набран. Сначала увеличь лимит.", show_alert=True)
    await run("UPDATE tasks SET active=1-active WHERE id=?", (tid,))
    await edit(c, *await sp_card(tid))
    await c.answer()


@admin.callback_query(F.data.startswith("sp:d:"))
async def sp_delete_ask(c: CallbackQuery):
    tid = int(c.data.split(":")[2])
    await edit(c, f"Удалить спонсора #{tid}? Штрафы за отписку от него перестанут действовать.\n"
                  f"Чтобы сохранить штрафы, просто выключи его.",
               kb([btn("🗑 Да, удалить", cb=f"sp:dy:{tid}", style="danger"),
                   btn("◀️ Нет", cb=f"sp:v:{tid}")]))
    await c.answer()


@admin.callback_query(F.data.startswith("sp:dy:"))
async def sp_delete(c: CallbackQuery):
    tid = int(c.data.split(":")[2])
    await run("DELETE FROM tasks WHERE id=?", (tid,))
    await run("DELETE FROM gate_items WHERE src='own' AND row_id=?", (tid,))
    await edit(c, *await sp_list_view())
    await c.answer("Удалено")


# ---- добавление ----
@admin.callback_query(F.data == "sp:add")
async def sp_add(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await edit(c, "Где показывать спонсора?",
               kb([btn("📌 Окно /start", cb="sp:w:1", style="primary"),
                   btn("💎 Задание", cb="sp:w:0", style="success")],
                  [btn("✖️ Отмена", cb="sp:list", style="danger")]))
    await c.answer()


@admin.callback_query(F.data.startswith("sp:w:"))
async def sp_where(c: CallbackQuery, state: FSMContext):
    await state.update_data(gate=int(c.data.split(":")[2]))
    await edit(c, "Что это за спонсор?",
               kb([btn("📢 Канал", cb="sp:k:channel", style="primary"),
                   btn("🤖 Бот", cb="sp:k:bot", style="success")],
                  [btn("✖️ Отмена", cb="sp:list", style="danger")]))
    await c.answer()


@admin.callback_query(F.data.startswith("sp:k:"))
async def sp_kind(c: CallbackQuery, state: FSMContext):
    if "gate" not in await state.get_data():
        return await c.answer("Начни добавление заново", show_alert=True)
    await state.update_data(kind=c.data.split(":")[2], chat="")
    await state.set_state(SpSt.url)
    await edit(c, "🔗 Отправь ссылку (https://...)", SP_CANCEL)
    await c.answer()


async def sp_bot_error(bot, cid: str):
    """None, если бот админ канала, иначе текст ошибки."""
    try:
        me = await bot.get_me()
        bm = await bot.get_chat_member(tg_chat(cid), me.id)
    except Exception as ex:
        return f"❌ Не могу открыть канал: {esc(str(ex)[:200])}"
    if bm.status not in ("administrator", "creator"):
        return "❌ Бот не админ в этом канале. Сделай его админом и отправь ещё раз."
    return None


async def sp_ask_limit(m: Message, state: FSMContext):
    await state.set_state(SpSt.limit)
    await m.answer("🎯 Сколько подписок нужно этому спонсору? (<code>0</code> = без лимита)",
                   reply_markup=SP_CANCEL)


@admin.message(SpSt.url, F.text)
async def sp_url(m: Message, state: FSMContext):
    url = m.text.strip()
    if not url.startswith(("https://", "http://")):
        return await m.answer("❌ Ссылка должна начинаться с https://", reply_markup=SP_CANCEL)
    await state.update_data(url=url)
    d = await state.get_data()
    if d["kind"] == "bot":
        return await sp_ask_limit(m, state)
    pub = re.match(r"https?://t\.me/([A-Za-z][A-Za-z0-9_]{3,})/?(?:\?.*)?$", url)
    if pub:
        err = await sp_bot_error(m.bot, "@" + pub.group(1))
        if err:
            return await m.answer(err, reply_markup=SP_CANCEL)
        await state.update_data(chat="@" + pub.group(1))
        return await sp_ask_limit(m, state)
    await state.set_state(SpSt.chat)
    await m.answer("Перешли пост из канала или отправь его ID (-100…)."
                   + ("" if d["gate"] else "\nИли «-», чтобы не проверять подписку."), reply_markup=SP_CANCEL)


@admin.message(SpSt.chat)
async def sp_chat(m: Message, state: FSMContext):
    d = await state.get_data()
    origin = getattr(m.forward_origin, "chat", None)
    raw = str(origin.id) if origin else (m.text or "").strip()
    if raw == "-" and not d["gate"]:
        return await sp_ask_limit(m, state)
    cid = norm_chat_id(raw)
    if not (re.fullmatch(r"-100\d{5,}", cid) or cid.startswith("@")):
        return await m.answer("❌ Нужен ID вида -100… или пост из канала", reply_markup=SP_CANCEL)
    err = await sp_bot_error(m.bot, cid)
    if err:
        return await m.answer(err, reply_markup=SP_CANCEL)
    await state.update_data(chat=cid)
    await sp_ask_limit(m, state)


async def sp_save(m: Message, state: FSMContext, reward: float):
    d = await state.get_data()
    cur = await db.execute("INSERT INTO tasks(kind,url,chat_id,reward,active,gate,max_subs) VALUES(?,?,?,?,1,?,?)",
                           (d["kind"], d["url"], d["chat"], reward, d["gate"], d["limit"]))
    await state.clear()
    text, markup = await sp_card(cur.lastrowid)
    await m.answer("✅ Спонсор добавлен\n\n" + text, reply_markup=markup)


@admin.message(SpSt.limit, F.text)
async def sp_limit(m: Message, state: FSMContext):
    v = m.text.strip()
    if not re.fullmatch(r"\d{1,9}", v):
        return await m.answer("❌ Введи целое число (0 = без лимита)", reply_markup=SP_CANCEL)
    await state.update_data(limit=int(v))
    if (await state.get_data())["gate"]:
        return await sp_save(m, state, DEFAULT_TASK_REWARD)
    await state.set_state(SpSt.reward)
    await m.answer("💰 Награда за подписку в ⭐ (например <code>0.25</code>)", reply_markup=SP_CANCEL)


def sp_number(v: str):
    """Положительное число или None."""
    try:
        x = float(v.strip().replace(",", "."))
    except ValueError:
        return None
    return x if 0 < x < 1e9 else None


@admin.message(SpSt.reward, F.text)
async def sp_reward(m: Message, state: FSMContext):
    r = sp_number(m.text)
    if r is None:
        return await m.answer("❌ Введи число больше нуля", reply_markup=SP_CANCEL)
    await sp_save(m, state, r)


# ---- изменение ----
@admin.callback_query(F.data.startswith("sp:e:"))
async def sp_edit(c: CallbackQuery, state: FSMContext):
    _, _, field, tid = c.data.split(":")
    await state.set_state(SpSt.edit)
    await state.update_data(field=field, tid=int(tid))
    prompt = {"max_subs": "Новый лимит подписок (всего, 0 = без лимита):",
              "url": "Новая ссылка на этот же канал/бота:",
              "chat_id": "Новый ID канала (-100… или @username):",
              "reward": "Новая награда в ⭐:"}[field]
    await edit(c, prompt, kb([btn("✖️ Отмена", cb=f"sp:v:{tid}", style="danger")]))
    await c.answer()


@admin.message(SpSt.edit, F.text)
async def sp_edit_value(m: Message, state: FSMContext):
    d = await state.get_data()
    field, tid, v = d["field"], d["tid"], m.text.strip()
    t = await fetchone("SELECT * FROM tasks WHERE id=?", (tid,))
    if not t:
        await state.clear()
        return await m.answer("Спонсор уже удалён")
    if field == "max_subs":
        if not re.fullmatch(r"\d{1,9}", v):
            return await m.answer("❌ Введи целое число")
        value = int(v)
    elif field == "reward":
        value = sp_number(v)
        if value is None:
            return await m.answer("❌ Введи число больше нуля")
    elif field == "url":
        if not v.startswith(("https://", "http://")):
            return await m.answer("❌ Ссылка должна начинаться с https://")
        value = v
    else:
        value = norm_chat_id(v)
        err = await sp_bot_error(m.bot, value)
        if err:
            return await m.answer(err)
    # field берётся только из кнопок выше
    await run(f"UPDATE tasks SET {field}=? WHERE id=?", (value, tid))
    if field == "max_subs":
        done = await sp_count(tid)
        was_full = t["max_subs"] and done >= t["max_subs"]
        if was_full and (value == 0 or value > done):
            await run("UPDATE tasks SET active=1 WHERE id=?", (tid,))
        await sp_check_limit(m.bot, tid)
    await state.clear()
    text, markup = await sp_card(tid)
    await m.answer("✅ Сохранено\n\n" + text, reply_markup=markup)

# ============================== ПРОВЕРКА «БОТ ИЛИ ЧЕЛОВЕК» ==============================
REQUIRED_COLUMNS["users"].update({
    "premium": "INTEGER DEFAULT 0", "cap_ok": "INTEGER DEFAULT 0", "cap_fail": "INTEGER DEFAULT 0",
    "cap_answer": "INTEGER", "score": "INTEGER", "score_info": "TEXT",
})
SCHEMA_V = "18"

SUPPORT_URL = "https://t.me/FlowlyStars?direct"
SCORE_BOT = -6                      # столько и ниже — «бот», рефереру уходит предупреждение
SCORE_TIERS = ((-6, 0.5), (-4, 1.0), (-1, 1.5))   # (балл и ниже, награда); 0 и выше — обычная награда
NEW_ACCOUNT_ID = 5_700_000_000      # ID больше этого считаем «молодым» аккаунтом (оценка)
COMMON_NAMES = set((
    "иван ваня катя катерина поля полина костя костик мил мила милана аня анна настя маша мария саша "
    "дима даша лера вика никита артем артём максим миша егор кирилл илья андрей алина софия соня юля "
    "оля лиза ксюша влад денис паша женя таня ира рома сергей алексей леша лёша вова "
    "ivan vanya katya kate polina polya kostya kostik mil mila anya anna nastya masha maria sasha "
    "dima dasha lera vika nikita artem maxim max misha egor kirill ilya andrey alina sofia sonya "
    "yulia olya liza ksusha vlad denis pasha zhenya tanya ira roma sergey alex lesha vova"
).split())
EMOJI_RE = re.compile("[\U0001F000-\U0001FAFF\u2600-\u27BF\u2B00-\u2BFF]")


def score_reward(score: int, full: float) -> float:
    for limit, amount in SCORE_TIERS:
        if score <= limit:
            return min(amount, full)
    return full


def calc_score(uid: int, name: str, username, premium: bool, cap_ok: bool, cap_fail: int,
               chat, photos, gifts):
    """-> (балл, расшифровка). None вместо chat / photos / gifts = Telegram не ответил,
    такие пункты не учитываются ни в плюс, ни в минус."""
    parts = []

    def add(n, why):
        parts.append((n, why))

    add(10, "премиум") if premium else add(-1, "нет премиума")
    if photos is not None:
        add(2, "2+ аватарки") if photos >= 2 else add(-1, "0-1 аватарка")
    if chat is not None:
        add(2, "канал в профиле") if chat.get("personal_chat") else add(-1, "нет канала")
        if not (chat.get("birthdate") or chat.get("first_profile_audio") or chat.get("bio") or username):
            add(-2, "пустой профиль")
    if cap_ok:
        if cap_fail == 0:
            add(4, "капча с 1 раза")
        elif cap_fail == 1:
            add(2, "капча со 2 раза")
            add(-1, "ошибка в капче")
        else:
            add(-2 if cap_fail == 2 else -3, "ошибки в капче")
    if uid > NEW_ACCOUNT_ID:
        add(-10, "молодой аккаунт")
    words = (name or "").lower().split()
    if EMOJI_RE.search(name or "") or (words and words[0] in COMMON_NAMES):
        add(-1, "типовое имя или эмодзи")
    if gifts is not None and any(g.get("type") == "unique" for g in gifts):
        level = ((chat or {}).get("rating") or {}).get("level") or 0
        add(4 if level >= 2 else 2, "NFT")
    return sum(n for n, _ in parts), ", ".join(f"{why} {n:+d}" for n, why in parts)


async def tg_raw(method: str, payload: dict):
    """Прямой вызов Bot API (не зависит от версии aiogram). None — не получилось."""
    code, data = await ext_post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}", {}, payload)
    if code != 200 or not data.get("ok"):
        logging.info("%s: %s %s", method, code, data.get("description"))
        return None
    return data.get("result")


async def score_user(bot, u):
    uid = u["id"]
    chat, ph, gf = await asyncio.gather(
        tg_raw("getChat", {"chat_id": uid}),
        tg_raw("getUserProfilePhotos", {"user_id": uid, "limit": 1}),
        tg_raw("getUserGifts", {"user_id": uid, "limit": 100}))
    return calc_score(uid, u["full_name"], u["username"], bool(u["premium"]), bool(u["cap_ok"]),
                      int(u["cap_fail"] or 0), chat,
                      None if ph is None else ph.get("total_count", 0),
                      None if gf is None else gf.get("gifts") or [])


# ---------- Капча ----------
CAPTCHA = (("🍎", "яблоко"), ("🚗", "машину"), ("🐶", "собаку"), ("⚽", "мяч"),
           ("🌲", "дерево"), ("🔑", "ключ"), ("🍌", "банан"), ("🐟", "рыбу"))


async def make_captcha(uid: int):
    options = random.sample(range(len(CAPTCHA)), 6)
    answer = random.choice(options)
    await run("UPDATE users SET cap_answer=? WHERE id=?", (answer, uid))
    buttons = [btn(CAPTCHA[i][0], cb=f"gate:cap:{i}") for i in options]
    return (f"🤖 <b>Проверка: вы не робот?</b>\n\nНажмите на <b>{CAPTCHA[answer][1]}</b>",
            kb(buttons[:3], buttons[3:]))


async def send_captcha(bot, uid: int, chat_id: int):
    text, markup = await make_captcha(uid)
    await bot.send_message(chat_id, text, reply_markup=markup)


@user.callback_query(F.data.startswith("gate:cap:"))
async def captcha_press(c: CallbackQuery):
    uid = c.from_user.id
    u, _ = await get_or_create_user(c.from_user)
    if u["cap_ok"]:
        return await c.answer()
    if u["cap_answer"] is None or c.data != f"gate:cap:{u['cap_answer']}":
        await run("UPDATE users SET cap_fail=COALESCE(cap_fail,0)+1 WHERE id=?", (uid,))
        await c.answer("❌ Неверно, попробуйте ещё раз", show_alert=True)
        text, markup = await make_captcha(uid)
        try:
            await c.message.edit_text(text, reply_markup=markup)
        except TelegramBadRequest:
            pass
        return
    await run("UPDATE users SET cap_ok=1, cap_answer=NULL WHERE id=?", (uid,))
    await c.answer("✅ Проверка пройдена")
    try:
        await c.message.edit_text("✅ Проверка пройдена", reply_markup=None)
    except TelegramBadRequest:
        pass
    if u["gate_ok"] or not await gate_show(c.bot, c.from_user, c.message.chat.id):
        await enter_bot(c.message, c.from_user)


# ============================== АНТИСПАМ ==============================
SPAM_WINDOW = 2     # окно, сек
SPAM_LIMIT = 4      # столько запросов за окно можно; 5-й — бан
SPAM_BAN = 30       # бан, сек
_SPAM_LUA = (
    "if redis.call('EXISTS', KEYS[1]) == 1 then return 2 end "
    "local n = redis.call('INCR', KEYS[2]) "
    "if n == 1 then redis.call('EXPIRE', KEYS[2], ARGV[2]) end "
    "if n > tonumber(ARGV[1]) then redis.call('SET', KEYS[1], '1', 'EX', ARGV[3]) return 1 end "
    "return 0"
)


async def is_spam(bot, data: dict) -> bool:
    """Проверяется ДО загрузки базы, поэтому спам не тратит трафик на базу."""
    msg, cq = data.get("message"), data.get("callback_query")
    src = msg or cq
    if not src:
        return False
    uid = (src.get("from") or {}).get("id")
    if not uid or uid in ADMIN_IDS:
        return False
    if msg and (msg.get("chat") or {}).get("type") != "private":
        return False
    try:
        res = await redis_cmd("EVAL", _SPAM_LUA, 2, f"spam:ban:{uid}", f"spam:cnt:{uid}",
                              SPAM_LIMIT, SPAM_WINDOW, SPAM_BAN)
    except Exception:
        logging.exception("antispam")
        return False
    if not res:
        return False
    notice = f"⛔ Слишком много запросов. Подождите {SPAM_BAN} секунд и повторите."
    try:
        if cq:
            await bot.answer_callback_query(cq["id"], notice, show_alert=True)
        elif res == 1:
            await bot.send_message(uid, notice)
    except Exception:
        pass
    return True


# ============================== FASTAPI-ПРИЛОЖЕНИЕ (webhook / cron) ==============================
import hmac
from urllib.parse import parse_qs
from aiogram.types import Update
from fastapi import FastAPI, HTTPException, Request


logging.basicConfig(level=logging.INFO)

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)


_ENDPOINT = re.compile(r"(?:^|/)(set_webhook|webhook|cron|hook/[A-Za-z0-9_-]+)/?$")


class PathFix:
    """Vercel может отдать приложению путь /api/index; настоящий берём из ?route=... или хвоста пути."""

    def __init__(self, inner):
        self.inner = inner

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            qs = parse_qs(scope.get("query_string", b"").decode())
            route = (qs.get("route") or [""])[0]
            m = _ENDPOINT.search(route.strip("/") or scope["path"])
            if m:
                scope["path"] = "/api/" + m.group(1)
        await self.inner(scope, receive, send)


app.add_middleware(PathFix)

class ResetInputMiddleware(BaseMiddleware):
    """Кнопка меню или команда отменяет незаконченный ввод (иначе она принималась за введённое значение)."""

    async def __call__(self, handler, event, data):
        text = event.text or ""
        menu = (B_EARN, B_TASK, B_WD, B_PROFILE, B_TOP, B_PROMO, B_ADMIN)
        if data.get("raw_state") and (text in menu or text.startswith("/")):
            await data["state"].clear()
            data["raw_state"] = None
        return await handler(event, data)


dp = Dispatcher(storage=TursoStorage())
dp.message.outer_middleware(ResetInputMiddleware())
dp.message.middleware(BanMiddleware())
dp.callback_query.middleware(BanMiddleware())
dp.message.middleware(GateMiddleware())
dp.callback_query.middleware(GateMiddleware())
dp.include_router(admin)
dp.include_router(user)


def make_bot() -> Bot:
    if not BOT_TOKEN:
        raise HTTPException(500, "BOT_TOKEN не задан в Environment Variables")
    return Bot(
        BOT_TOKEN,
        default=DefaultBotProperties(
            parse_mode=ParseMode.HTML,
            link_preview_is_disabled=True,  # предпросмотр ссылок отключён во всех сообщениях бота
        ),
    )


def same(a: str, b: str) -> bool:
    return bool(a) and bool(b) and hmac.compare_digest(a.encode(), b.encode())


@app.get("/")
async def root():
    return {"ok": True}


@app.post("/api/webhook")
async def webhook(request: Request):
    """Сюда Telegram шлёт апдейты."""
    if WEBHOOK_SECRET and not same(request.headers.get("x-telegram-bot-api-secret-token", ""),
                                        WEBHOOK_SECRET):
        raise HTTPException(403, "bad secret")
    data = await request.json()
    bot = make_bot()
    try:
        if await is_spam(bot, data):
            return {"ok": True}
        update = Update.model_validate(data, context={"bot": bot})
        async with db.session():
            await ensure_ready(bot)
            await dp.feed_update(bot, update)
            await check_unsubs_if_due(bot)
    except DBBusy:
        raise HTTPException(503, "db busy")  # Telegram повторит этот апдейт позже
    except Exception:
        logging.exception("update failed")
    finally:
        await bot.session.close()
    return {"ok": True}  # всегда 200, иначе Telegram будет бесконечно слать апдейт повторно


@app.get("/api/set_webhook")
async def set_webhook(request: Request, key: str = ""):
    """Один раз открой в браузере: https://ТВОЙ-ДОМЕН.vercel.app/api/set_webhook?key=WEBHOOK_SECRET"""
    if not same(key, WEBHOOK_SECRET):
        raise HTTPException(403, "bad key")
    host = request.headers.get("x-forwarded-host") or request.url.netloc
    url = f"https://{host}/api/webhook"
    bot = make_bot()
    try:
        types = dp.resolve_used_update_types()  # включает chat_member и my_chat_member -> мгновенные штрафы за отписку
        ok = await bot.set_webhook(url, secret_token=WEBHOOK_SECRET or None, allowed_updates=types)
    finally:
        await bot.session.close()
    mgram_ok = False
    if MGRAM_KEY:
        hook = f"https://{host}/api/hook/mgram?key={quote(WEBHOOK_SECRET)}"
        code, data = await ext_post(f"{MGRAM_URL}/tasks/webhook", _mgram_headers(), {"url": hook})
        mgram_ok = code == 200 and bool(data.get("ok"))
    return {"ok": ok, "url": url, "allowed_updates": types, "mgram_webhook": mgram_ok}


@app.get("/api/cron")
async def cron(request: Request):
    """Проверка отписок. Vercel Cron сам шлёт заголовок Authorization: Bearer <CRON_SECRET>."""
    auth = request.headers.get("authorization", "")
    if not same(auth, f"Bearer {CRON_SECRET}"):
        raise HTTPException(403, "bad cron secret")
    bot = make_bot()
    try:
        async with db.session():
            await ensure_ready(bot)
            report = await check_unsubs(bot, budget=CRON_BUDGET)
    except DBBusy:
        raise HTTPException(503, "db busy")
    finally:
        await bot.session.close()
    return {"ok": True, "report": report}


@app.post("/api/hook/{provider}")
async def provider_hook(provider: str, request: Request, key: str = ""):
    """Вебхуки: /api/hook/flowly?key=WEBHOOK_SECRET (так же для tgrass, piarflow, trafsly и traffy)."""
    if not same(key, WEBHOOK_SECRET):
        raise HTTPException(403, "bad key")
    if provider not in ("piarflow", "trafsly", "traffy", "flowly", "tgrass", "flyer", "mgram"):
        raise HTTPException(404, "unknown provider")
    raw = await request.body()
    if provider == "flowly" and FLOWLY_WEBHOOK_SECRET:
        # подпись Flowly: sha256=HMAC-SHA256(тело запроса, ключ подписи) в заголовке X-Flowly-Signature
        exp = "sha256=" + hmac.new(FLOWLY_WEBHOOK_SECRET.encode(), raw, hashlib.sha256).hexdigest()
        if not same(request.headers.get("X-Flowly-Signature", ""), exp):
            raise HTTPException(403, "bad signature")
    try:
        payload = json.loads(raw or b"{}")
    except Exception:
        raise HTTPException(400, "bad json")
    bot = make_bot()
    try:
        async with db.session():
            await ensure_ready(bot)
            n = await handle_provider_hook(bot, provider, payload)
    except DBBusy:
        raise HTTPException(503, "db busy")
    finally:
        await bot.session.close()
    return {"ok": True, "status": True, "processed": n}  # "status" ждёт Flyer


@app.api_route("/{full_path:path}", methods=["GET", "POST"], include_in_schema=False)
async def fallback(request: Request, full_path: str):
    """Страховка: если Vercel отдал приложению не тот путь (rewrite), определяем запрос по содержимому."""
    if request.method == "POST":
        try:
            data = await request.json()
        except Exception:
            data = None
        if isinstance(data, dict) and "update_id" in data:
            return await webhook(request)  # апдейт от Telegram
    else:
        auth = request.headers.get("authorization", "")
        if CRON_SECRET and same(auth, f"Bearer {CRON_SECRET}"):
            return await cron(request)  # Vercel Cron
        qkey = request.query_params.get("key", "")
        if WEBHOOK_SECRET and same(qkey, WEBHOOK_SECRET):
            return await set_webhook(request, key=qkey)  # установка вебхука
    return {"error": "no route", "seen_path": request.scope["path"],
            "query_keys": list(request.query_params.keys())}
 # ============================== ИСПРАВЛЕНИЕ НАГРАДЫ ЗА РЕФЕРАЛА ==============================
# Вставить целиком ПЕРЕД заголовком «FASTAPI-ПРИЛОЖЕНИЕ» (после блока «АНТИСПАМ»).
SCHEMA_V = "19"       # заново проверит, что колонки для баллов есть в базе
PENDING_BATCH = 3     # сколько «зависших» наград выдавать за один апдейт


async def notify_referrer(bot, chat_id: int, text: str):
    """Отправляет уведомление; если Telegram не принял премиум-эмодзи, шлёт с обычными."""
    try:
        try:
            await bot.send_message(chat_id, text)
        except TelegramBadRequest:
            await bot.send_message(chat_id, re.sub(r"</?tg-emoji[^>]*>", "", text))
    except Exception:
        logging.exception("не удалось уведомить пригласившего %s", chat_id)


async def try_pay_referrer(bot, uid: int, exhausted: bool = False):
    """Награда выдаётся ОДИН раз за каждого реферала, сразу после окна подписки.
    Порога по количеству спонсоров больше нет. Сумма зависит от баллов проверки."""
    u = await get_user(uid)
    if not u or not u["referrer_id"] or u["ref_paid"] or not u["gate_ok"]:
        return
    referrer = await get_user(u["referrer_id"])
    if not referrer:
        return
    full = await ref_reward_for(referrer)
    try:
        score, details = await score_user(bot, u)
    except Exception:
        logging.exception("проверка на бота не удалась, user=%s", uid)
        score, details = 0, "проверка не удалась"
    amount = score_reward(score, full)
    cur = await db.execute(
        "UPDATE users SET ref_paid=1, ref_paid_amount=?, ref_penalized=0, score=?, score_info=? "
        "WHERE id=? AND ref_paid=0", (amount, score, details, uid))
    if cur.rowcount == 0:
        return
    await credit(referrer["id"], amount)

    if score <= SCORE_BOT:
        text = (f"{WARN_E} <b>Реферал попал под подозрение</b>\n\n"
                f"Аккаунт {uref(u)} похож на бота, поэтому награда за него снижена.\n\n"
                f"Начислено: <b>{fmt(amount)}</b> {STAR}\n\n"
                f'Не согласны? <a href="{SUPPORT_URL}">Напишите в поддержку</a>.')
    else:
        text = (f"{CHECK_E} Пользователь {uref(u)} подписался на спонсоров!\n\n"
                f"Ты получаешь {fmt(amount)} {STAR}")
    await notify_referrer(bot, referrer["id"], text)


async def pay_pending_refs(bot):
    """Довыдаёт награды тем, кто уже прошёл окно подписки, но застрял на старом пороге."""
    rows = await fetchall(
        "SELECT u.id FROM users u JOIN users r ON r.id=u.referrer_id "
        "WHERE u.gate_ok=1 AND COALESCE(u.ref_paid,0)=0 LIMIT ?", (PENDING_BATCH,))
    for row in rows:
        try:
            await try_pay_referrer(bot, row["id"])
        except Exception:
            logging.exception("довыдача награды, user=%s", row["id"])


_old_check_unsubs_if_due = check_unsubs_if_due


async def check_unsubs_if_due(bot):
    await pay_pending_refs(bot)
    await _old_check_unsubs_if_due(bot)
 # ============================== СПОНСОРЫ: ПОРЯДОК И ШТРАФ ЗА НЕХВАТКУ ==============================
# Вставить в самый конец кода, ПОСЛЕ блока «ИСПРАВЛЕНИЕ НАГРАДЫ ЗА РЕФЕРАЛА».
SCHEMA_V = "20"
REQUIRED_COLUMNS["users"]["gate_short"] = "INTEGER DEFAULT 0"

# В окне подписки только эти три. В разделе «Задание» остаются все интеграции.
GATE_PROVIDERS = (g_mgram, g_tgrass, g_piarflow)


async def g_traffy(tgu, lang, n):   # Traffy больше не попадает в окно подписки
    return []


_NEED_OWN = {}   # сколько спонсоров не хватило от интеграций
_old_gate_collect = gate_collect
_old_gate_own_items = gate_own_items
_old_score_user = score_user


async def gate_collect(tgu, lang, limit: int = GATE_MAX, extra: bool = False):
    items = await _old_gate_collect(tgu, lang, limit, extra)
    need = max(0, limit - len(items))
    _NEED_OWN[tgu.id] = need
    await run("UPDATE users SET gate_short=? WHERE id=?", (int(need > 0), tgu.id))
    return items


async def gate_own_items(uid: int):
    """Свои спонсоры показываются только вместо недостающих."""
    need = _NEED_OWN.pop(uid, 0)
    return (await _old_gate_own_items(uid))[:need]


async def score_user(bot, u):
    score, details = await _old_score_user(bot, u)
    if u["gate_short"]:
        score -= 2
        details += ", не набралось спонсоров -2"
    return score, details
 # ============================== НОВАЯ ПРОВЕРКА, НАГРАДЫ И ЗАЯВКИ ==============================
# Вставить в САМЫЙ КОНЕЦ кода (после блока «СПОНСОРЫ: ПОРЯДОК И ШТРАФ ЗА НЕХВАТКУ»).
SCHEMA_V = "21"
REQUIRED_COLUMNS["users"]["gate_shown_at"] = "INTEGER"

MY_SPONSORS = 3          # сколько «моих» спонсоров нужно для оплаты
INTEG_SPONSORS = 2       # сколько от интеграций для полной награды
REWARD_BASE = 1.0        # 3 моих, от интеграций меньше двух
BOT_SCORE = 3            # баллы «бота»: столько и выше — подозрительный, награда пополам
# Полная награда (3 моих + 2 интеграции) — настройка «Награда за реферала» в админке (станет 2).


# ---------- разовая смена настроек: награда 2, от интеграций 2 ----------
_prev_init_db = init_db


async def init_db():
    await _prev_init_db()
    if await fetchone("SELECT 1 FROM settings WHERE key='rules_v2'"):
        return
    for k, v in (("ref_reward", "2"), ("gate_max", str(INTEG_SPONSORS)), ("rules_v2", "1")):
        await run("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)", (k, v))
    _SET_CACHE.clear()


# ---------- окно подписки: 3 моих + 2 от интеграций ----------
async def gate_show(bot, tgu, chat_id: int) -> bool:
    me = await get_user(tgu.id)
    if me and not me["cap_ok"] and tgu.id not in ADMIN_IDS:
        await send_captcha(bot, tgu.id, chat_id)
        return True
    items = await gate_pending(tgu.id)
    if not items:
        limit = await gate_limit(tgu.id)
        integ = await gate_collect(tgu, tgu.language_code, limit, extra=tgu.id in SPONSOR_PICK_IDS)
        own = [("own", t) for t in await _old_gate_own_items(tgu.id)]   # твои каналы из админки
        used = {gate_link(s, r) for s, r in integ + own}
        done = (await fetchone(
            "SELECT COUNT(*) c FROM user_tasks ut JOIN tasks t ON t.id=ut.task_id "
            "WHERE ut.user_id=? AND ut.status='done' AND t.gate IN (1,2)", (tgu.id,)))["c"]
        # если своих каналов меньше трёх, добираем из RESERVE_SPONSORS
        own += await gate_reserve_items(tgu.id, MY_SPONSORS - len(own) - done, used)
        items = own + integ
        await run("DELETE FROM gate_items WHERE user_id=?", (tgu.id,))
        for src, r in items:
            await run("INSERT OR IGNORE INTO gate_items(user_id,src,row_id) VALUES(?,?,?)",
                      (tgu.id, src, r["id"]))
        await run("UPDATE users SET gate_shown_at=? WHERE id=?", (int(time.time()), tgu.id))
    if not items:
        await run("UPDATE users SET gate_ok=1 WHERE id=?", (tgu.id,))
        await try_pay_referrer(bot, tgu.id)
        return False
    await bot.send_message(chat_id, GATE_TEXT, reply_markup=gate_kb(items))
    return True


async def gate_counts(uid: int):
    """-> (подписок на моих спонсоров, подписок на спонсоров интеграций) в окне /start."""
    own = (await fetchone(
        "SELECT COUNT(*) c FROM user_tasks ut JOIN tasks t ON t.id=ut.task_id "
        "WHERE ut.user_id=? AND ut.status='done' AND ut.from_gate=1 "
        "AND COALESCE(ut.penalized,0)=0 AND t.gate IN (1,2)", (uid,)))["c"]
    integ = 0
    for table in ("flyer_tasks", "tgrass_tasks", "ext_tasks"):
        extra = " AND provider!='test'" if table == "ext_tasks" else ""
        integ += (await fetchone(
            f"SELECT COUNT(*) c FROM {table} WHERE user_id=? AND status='done' AND from_gate=1 "
            f"AND COALESCE(penalized,0)=0{extra}", (uid,)))["c"]
    return own, integ


# ============================== НОВАЯ ПРОВЕРКА, НАГРАДЫ И ЗАЯВКИ ==============================
# Вставить в САМЫЙ КОНЕЦ кода (после блока «СПОНСОРЫ: ПОРЯДОК И ШТРАФ ЗА НЕХВАТКУ»).
SCHEMA_V = "21"
REQUIRED_COLUMNS["users"]["gate_shown_at"] = "INTEGER"

MY_SPONSORS = 3          # сколько «моих» спонсоров нужно для оплаты
INTEG_SPONSORS = 2       # сколько от интеграций для полной награды
REWARD_BASE = 1.0        # 3 моих, от интеграций меньше двух
BOT_SCORE = 3            # баллы «бота»: столько и выше — подозрительный, награда пополам
# Полная награда (3 моих + 2 интеграции) — настройка «Награда за реферала» в админке (станет 2).


# ---------- разовая смена настроек: награда 2, от интеграций 2 ----------
_prev_init_db = init_db


async def init_db():
    await _prev_init_db()
    if await fetchone("SELECT 1 FROM settings WHERE key='rules_v2'"):
        return
    for k, v in (("ref_reward", "2"), ("gate_max", str(INTEG_SPONSORS)), ("rules_v2", "1")):
        await run("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)", (k, v))
    _SET_CACHE.clear()


# ---------- окно подписки: 3 моих + 2 от интеграций ----------
async def gate_show(bot, tgu, chat_id: int) -> bool:
    me = await get_user(tgu.id)
    if me and not me["cap_ok"] and tgu.id not in ADMIN_IDS:
        await send_captcha(bot, tgu.id, chat_id)
        return True
    items = await gate_pending(tgu.id)
    if not items:
        limit = await gate_limit(tgu.id)
        integ = await gate_collect(tgu, tgu.language_code, limit, extra=tgu.id in SPONSOR_PICK_IDS)
        own = [("own", t) for t in await _old_gate_own_items(tgu.id)]   # твои каналы из админки
        used = {gate_link(s, r) for s, r in integ + own}
        done = (await fetchone(
            "SELECT COUNT(*) c FROM user_tasks ut JOIN tasks t ON t.id=ut.task_id "
            "WHERE ut.user_id=? AND ut.status='done' AND t.gate IN (1,2)", (tgu.id,)))["c"]
        # если своих каналов меньше трёх, добираем из RESERVE_SPONSORS
        own += await gate_reserve_items(tgu.id, MY_SPONSORS - len(own) - done, used)
        items = own + integ
        await run("DELETE FROM gate_items WHERE user_id=?", (tgu.id,))
        for src, r in items:
            await run("INSERT OR IGNORE INTO gate_items(user_id,src,row_id) VALUES(?,?,?)",
                      (tgu.id, src, r["id"]))
        await run("UPDATE users SET gate_shown_at=? WHERE id=?", (int(time.time()), tgu.id))
    if not items:
        await run("UPDATE users SET gate_ok=1 WHERE id=?", (tgu.id,))
        await try_pay_referrer(bot, tgu.id)
        return False
    await bot.send_message(chat_id, GATE_TEXT, reply_markup=gate_kb(items))
    return True


async def gate_counts(uid: int):
    """-> (подписок на моих спонсоров, подписок на спонсоров интеграций) в окне /start."""
    own = (await fetchone(
        "SELECT COUNT(*) c FROM user_tasks ut JOIN tasks t ON t.id=ut.task_id "
        "WHERE ut.user_id=? AND ut.status='done' AND ut.from_gate=1 "
        "AND COALESCE(ut.penalized,0)=0 AND t.gate IN (1,2)", (uid,)))["c"]
    integ = 0
    for table in ("flyer_tasks", "tgrass_tasks", "ext_tasks"):
        extra = " AND provider!='test'" if table == "ext_tasks" else ""
        integ += (await fetchone(
            f"SELECT COUNT(*) c FROM {table} WHERE user_id=? AND status='done' AND from_gate=1 "
            f"AND COALESCE(penalized,0)=0{extra}", (uid,)))["c"]
    return own, integ


# ---------- новая проверка «бот или человек»: чем больше баллов, тем больше похож на бота ----------
async def bot_check(u, own: int):
    uid, parts = u["id"], []
    fails = int(u["cap_fail"] or 0)
    if fails:
        parts.append((min(fails * 2, 6), "ошибки в капче"))
    if not u["username"]:
        parts.append((2, "нет username"))
    photos = await tg_raw("getUserProfilePhotos", {"user_id": uid, "limit": 1})
    if photos is not None and not photos.get("total_count"):
        parts.append((3, "нет аватарки"))
    if not re.search(r"[^\W\d_]{2,}", u["full_name"] or ""):
        parts.append((2, "имя без букв"))
    if uid > NEW_ACCOUNT_ID:
        parts.append((2, "новый аккаунт"))
    if u["gate_shown_at"] and time.time() - u["gate_shown_at"] < 10:
        parts.append((3, "подписался быстрее 10 сек"))
    burst = (await fetchone(
        "SELECT COUNT(*) c FROM users WHERE referrer_id=? "
        "AND created_at BETWEEN datetime(?, '-10 minutes') AND ?",
        (u["referrer_id"], u["created_at"], u["created_at"])))["c"]
    if burst > 5:
        parts.append((3, "много рефералов за 10 минут"))
    if u["premium"]:
        parts.append((-5, "премиум"))
    if own >= MY_SPONSORS:
        parts.append((-5, "подписан на 3 моих спонсоров"))
    return sum(n for n, _ in parts), ", ".join(f"{why} {n:+d}" for n, why in parts)


# ---------- оплата за реферала ----------
async def try_pay_referrer(bot, uid: int, exhausted: bool = False):
    u = await get_user(uid)
    if not u or not u["referrer_id"] or u["ref_paid"] or not u["gate_ok"]:
        return
    referrer = await get_user(u["referrer_id"])
    if not referrer:
        return
    own, integ = await gate_counts(uid)
    if own < MY_SPONSORS:
        return
    full = await ref_reward_for(referrer)
    amount = full if integ >= INTEG_SPONSORS else min(REWARD_BASE, full)
    score, details = await bot_check(u, own)
    if score >= BOT_SCORE:
        amount = round(amount / 2, 2)
    cur = await db.execute(
        "UPDATE users SET ref_paid=1, ref_paid_amount=?, ref_penalized=0, score=?, score_info=? "
        "WHERE id=? AND ref_paid=0", (amount, score, details, uid))
    if cur.rowcount == 0:
        return
    await credit(referrer["id"], amount)
    if score >= BOT_SCORE:
        text = (f"{WARN_E} <b>Реферал попал под подозрение</b>\n\n"
                f"Аккаунт {uref(u)} похож на бота, поэтому награда за него снижена.\n\n"
                f"Начислено: <b>{fmt(amount)}</b> {STAR}\n\n"
                f'Не согласны? <a href="{SUPPORT_URL}">Напишите в поддержку</a>.')
    else:
        text = (f"{CHECK_E} Пользователь {uref(u)} подписался на спонсоров!\n\n"
                f"Ты получаешь {fmt(amount)} {STAR}")
    await notify_referrer(bot, referrer["id"], text)


async def pay_pending_refs(bot):
    """Старая довыдача не нужна: награда считается сразу после окна подписки."""
    return


# ---------- заявка: статистика рефералов ----------
_prev_wd_admin_text = wd_admin_text


async def wd_admin_text(w, status: str = "") -> str:
    uid = w["user_id"]
    refs = await fetchall("SELECT id, gate_ok, score FROM users WHERE referrer_id=?", (uid,))
    passed = sum(1 for r in refs if r["gate_ok"])
    suspects = sum(1 for r in refs if r["score"] is not None and r["score"] >= BOT_SCORE)
    mine = integ = tasks = unsub = 0
    for r in refs:
        a, b = await gate_counts(r["id"])
        mine, integ = mine + a, integ + b
        for table in ("user_tasks", "flyer_tasks", "tgrass_tasks", "ext_tasks"):
            x = await fetchone(
                f"SELECT SUM(status='done' AND COALESCE(from_gate,0)=0 AND COALESCE(penalized,0)=0) t, "
                f"SUM(COALESCE(penalized,0)=1) p FROM {table} WHERE user_id=?", (r["id"],))
            tasks, unsub = tasks + (x["t"] or 0), unsub + (x["p"] or 0)
    text = await _prev_wd_admin_text(w, status)
    return (f"{text}\n\n📊 <b>Его рефералы</b> (всего {len(refs)})\n"
            f"Прошли подписку на спонсоров: {passed}\n"
            f"Выполнили заданий: {tasks}\n"
            f"Подписок на спонсоров: {mine + integ} (моих {mine}, интеграции {integ})\n"
            f"Отписок: {unsub} · подозрительных: {suspects}")


class WithdrawNotice(BaseMiddleware):
    """После создания заявки: сообщение про 24 часа пользователю и копия заявки админам."""

    async def __call__(self, handler, event, data):
        if event.data != "wd_yes":
            return await handler(event, data)
        uid = event.from_user.id
        q = "SELECT * FROM withdrawals WHERE user_id=? ORDER BY id DESC LIMIT 1"
        before = await fetchone(q, (uid,))
        result = await handler(event, data)
        w = await fetchone(q, (uid,))
        if not w or (before and before["id"] == w["id"]):
            return result
        try:
            await event.bot.send_message(
                uid, f"⏳ Твоя заявка #{w['id']} будет обработана в течение 24 часов.")
        except Exception:
            logging.exception("24h notice")
        for aid in ADMIN_IDS:
            try:
                await event.bot.send_message(aid, await wd_admin_text(w), reply_markup=wd_admin_kb(w["id"]))
            except Exception:
                logging.exception("копия заявки админу")
        return result


user.callback_query.middleware(WithdrawNotice())


# ---------- автоотмена заявки, если после штрафа баланс ушёл в минус ----------
async def cancel_if_negative(bot, uid: int):
    for w in await fetchall("SELECT * FROM withdrawals WHERE user_id=? AND status='pending' "
                            "ORDER BY id DESC", (uid,)):
        if (await get_user(uid))["balance"] >= 0:
            return
        cur = await db.execute("UPDATE withdrawals SET status='cancelled' WHERE id=? AND status='pending'",
                               (w["id"],))
        if not cur.rowcount:
            continue
        await run("UPDATE users SET balance=balance+? WHERE id=?", (w["amount"], uid))
        balance = (await get_user(uid))["balance"]
        msgs = [(uid, f"❌ Заявка #{w['id']} отменена из-за отписки.\n"
                      f"Возвращено {fmt(w['amount'])} {STAR}, штраф уже списан.\n"
                      f"Баланс: {fmt(balance)} {STAR}")]
        note = f"⚠️ Заявка #{w['id']} ({esc(w['recipient'])}) отменена автоматически: отписка. Не выплачивать."
        msgs += [(chat, note) for chat in (tg_chat(WD_REQUEST_CHANNEL), *ADMIN_IDS)]
        for chat, text in msgs:
            try:
                await bot.send_message(chat, text)
            except Exception:
                logging.warning("cancel notice failed: %s", chat)


_prev_penalty = apply_unsub_penalty


async def apply_unsub_penalty(bot, uid: int, link: str, table: str, where: str, args: tuple):
    await _prev_penalty(bot, uid, link, table, where, args)
    u = await get_user(uid)
    if not u:
        return
    await cancel_if_negative(bot, uid)                     # сам отписался
    if u["referrer_id"]:
        await cancel_if_negative(bot, u["referrer_id"])    # отписался его реферал
