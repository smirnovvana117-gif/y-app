# -*- coding: utf-8 -*-
"""
Реферальный бот со звёздами — версия для Vercel (webhook + хранение базы в Redis/Upstash).
Работает через api/index.py (FastAPI). Локально не запускается (нет polling).

Flowly 48. Существующая база сохраняется. Окно MGram ОП (установи максимум 5 в самом MGram) → TGrass → свои.
MGRAM_KEY нужен и для сверки ОП, и для отдельных заданий. При входе не вызываем /tasks.
Без task_ids метод /tasks/check показывает последний список, если MGram его передал.
Последний список может не содержать автоматическую ОП. При no_list продолжаем без второго списка.
При первом входе после проверки подписок перед меню запрашиваем согласие с правилами. При недоборе засчитываем все доступные подтверждённые подписки.
Если MGRAM_KEY не задан, интеграция отключена, вход начинается с TGrass.
При входе максимум пять спонсоров для любого профиля, включая список MGram.
Комиссия 20% для трёх платформ. Проверь в «Экономике» цену звезды и тарифы.
Первый час после выдачи cron проверяет окно и показанные задания трёх интеграций.
Кнопки проверки работают и позднее. Собственных ботов проверяем по кнопке.
Проверенные задания дают 0,25 ⭐, даже если оплата MGram ещё не поступила.
Суммы MGram берём из earned при payout=paid. TGrass и PiarFlow — расчёт по настройкам.
Статусы партнёров дают оценку выручки, не банковское подтверждение.
Бухгалтерия в админке считает по дате регистрации приглашённых и текущей стоимости звезды.
Свои спонсоры дают 0 ₽. Бонус 3 ⭐ за Premium, видимый NFT, уровень от 2 или от 1 ₽ за подписки после комиссии.
Задай WD_CHANNEL_ID для закрытого канала заявок и CRON_SECRET для планировщика.
Планировщик вызывает GET /api/cron раз в 1–5 минут с Authorization: Bearer <CRON_SECRET>.
Поддержка доступна по /support. У админа есть кнопки «Тикеты» и «Бухгалтерия».
Для проверки собственных ботов нужны KOSHSTARS_TOKEN, SORAX_TOKEN, BUYSTARS_TOKEN
BUYVIRTUAL_TOKEN, STARDROP_TOKEN, NOMADCARD_TOKEN и GHOSTROUTE_TOKEN. Дополнительные боты задаются через
OWN_BOT_1_URL, OWN_BOT_1_TOKEN и аналогично до 7. Используй только собственных ботов.
Включить показ дополнительных заданий вне расчёта можно через EXTRA_TASKS=1.
ШТРАФ ЗА ОТПИСКУ: штраф получает сам пользователь. Пригласивший штрафуется ТОЛЬКО если ему
уже была выдана награда за этого реферала (теряет ровно столько, сколько получил). Если награду
не выдавали — пригласивший не штрафуется, но награда за этого реферала больше не выдаётся.
Отписка от обычного задания штрафует только исполнителя.
Заявки на вывод обрабатывает администратор. Штрафы списываются с текущего баланса один раз.

КАК ДОБАВИТЬ СВОЙ КАНАЛ В ОКНО ПОДПИСКИ:
 Админ-панель → 📌 Каналы в окне подписки → ➕ Добавить канал.
 Публичный канал — достаточно ссылки; приватный — перешли пост из канала или отправь ID (-100…).
 Бот должен быть АДМИНОМ канала.
После деплоя проверь /api/version. Для первичной регистрации вебхуков есть /api/set_webhook.
"""
from decimal import Decimal, ROUND_HALF_UP
import math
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
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest, TelegramRetryAfter
from aiogram.filters import Command, CommandObject, CommandStart, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.base import BaseStorage
from aiogram.types import (
    CallbackQuery, ChatMemberUpdated, CopyTextButton, InlineKeyboardButton, InlineKeyboardMarkup,
    KeyboardButton, Message, ReplyKeyboardMarkup, User,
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
SPONSOR_PICK_IDS = set()
SPONSOR_PICK_MAX = 5
GATE_MAX = 5
# =====================================================================


# Каждый экземпляр франшизы загружается со своей конфигурацией до создания роутеров.
PARTNER = globals().get("_partner_config")


def key(name: str) -> str:
    if PARTNER is not None:
        return PARTNER.get(name, "")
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
if PARTNER is not None:
    ADMIN_IDS = {int(key("OWNER_ID"))}
    ADMIN_SKIP_GATE = True
    OWN_CHANNEL_URL = key("OWN_CHANNEL_URL")
else:
    ADMIN_IDS |= {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()}

WITHDRAW_CHANNEL = "@srarsReputation" if PARTNER is None else key("WITHDRAW_CHANNEL")
# Сюда приходят заявки на вывод с кнопками (бот должен быть админом канала).
# Для приватного канала задай в Vercel переменную WD_CHANNEL_ID (вида -100...).
WD_REQUEST_CHANNEL = key("WD_CHANNEL_ID") or (key("OWNER_ID") if PARTNER is not None else "@kjhdfbgkhdf")
FLYER_URL = "https://api.flyerhubs.com"
FLYER_LIMIT = 10  # сколько заданий Flyer закрепляет за пользователем (макс. 10)
FLOWLY_URL = "https://flowly.guru/api/v1"
TGRASS_URL = "https://tgrass.space"
TGRASS_ENDPOINT = key("TGRASS_ENDPOINT") or "tasks"  # "tasks" — для ботов с заданиями, "offers" — для обязательных офферов
TGRASS_VERIFY_SSL = key("TGRASS_VERIFY_SSL") != "0"
TRAFSLY_URL = "https://api.trafsly.com/api/v1"
PIARFLOW_URL = "https://piarflow.com/v1"
PIARFLOW_NO_TOKEN = key("PIARFLOW_NO_TOKEN") == "1"  # 1 — если бот подключён в PiarFlow БЕЗ токена бота
TRAFFY_URL = "https://api.traffy.ai/publisher"
# Кому доступна команда /e (сброс аккаунта для тестов рефералки) «навсегда», из кода.
# Дополнительно доступ можно выдавать/забирать в админ-панели (Пользователи → карточка → «Выдать /e»).
RESET_IDS = set() if PARTNER is not None else {792875116, 8789146386, 8956779618}
POST_PAYOUTS_TO_CHANNEL = False  # True -> после выплаты бот пишет в канал (бот должен быть админом)

# Настройки по умолчанию (потом меняются в админке: ⚙️ Настройки)
DEFAULT_SETTINGS = {
    "mg_fee":"20", "ref_rub":"2.05",
    "star_cost": "1.50", "rate_tgrass": "1.30", "rate_piarflow": "1.00",
    "ref_reward": "3",        # награда за реферала
    "ref_tasks": "3",         # минимум подтверждённых действий партнёров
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
B_TASK = "💎 Задания"
HELP_MENU = "🆘 Поддержка"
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


def main_kb(uid: int) -> ReplyKeyboardMarkup:
    rows = [
        [KeyboardButton(text=B_EARN), KeyboardButton(text=B_TASK)],
        [KeyboardButton(text=B_PROFILE), KeyboardButton(text=B_TOP)],
        [KeyboardButton(text=B_WD), KeyboardButton(text=B_PROMO)],
        [KeyboardButton(text=HELP_MENU, style="danger")],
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
BOT_USERNAME = key("USERNAME") if PARTNER is not None else ""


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
DB_KEY = key("DB_KEY") or "bot:db"  # ключ в Redis, где лежит вся база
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
    CREATE TABLE IF NOT EXISTS penalty_log(
        id INTEGER PRIMARY KEY AUTOINCREMENT,user_id INTEGER,source_uid INTEGER,reason TEXT,
        amount REAL,refund REAL,before_balance REAL,after_balance REAL,recovered INTEGER,created_at TEXT);
    CREATE INDEX IF NOT EXISTS penalty_user_idx ON penalty_log(user_id,reason);
    CREATE TABLE IF NOT EXISTS withdrawal_posts(
        wid INTEGER,chat_id INTEGER,msg_id INTEGER,PRIMARY KEY(wid,chat_id,msg_id));
    CREATE TABLE IF NOT EXISTS support_cases(
        id INTEGER PRIMARY KEY AUTOINCREMENT, owner INTEGER NOT NULL, topic TEXT NOT NULL,
        created_at TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1);
    CREATE INDEX IF NOT EXISTS support_owner ON support_cases(owner,id);
    CREATE TABLE IF NOT EXISTS support_posts(
        id INTEGER PRIMARY KEY AUTOINCREMENT, ticket INTEGER NOT NULL, staff INTEGER NOT NULL, content TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS support_history ON support_posts(ticket,id);
    CREATE TABLE IF NOT EXISTS tickets(
        id INTEGER PRIMARY KEY AUTOINCREMENT, owner INTEGER NOT NULL, ref_id INTEGER NOT NULL,
        original REAL NOT NULL, created_at TEXT NOT NULL, status TEXT DEFAULT 'open',
        handled_by INTEGER, closed_at TEXT, UNIQUE(owner,ref_id));
    CREATE TABLE IF NOT EXISTS ticket_messages(
        id INTEGER PRIMARY KEY AUTOINCREMENT,ticket_id INTEGER,staff INTEGER,body TEXT);
    CREATE INDEX IF NOT EXISTS ticket_conversation ON ticket_messages(ticket_id,id);
    CREATE TABLE IF NOT EXISTS notices(
        id INTEGER PRIMARY KEY AUTOINCREMENT, recipient INTEGER NOT NULL, ref INTEGER,
        body TEXT, amount INTEGER, attempts INTEGER DEFAULT 0, due INTEGER DEFAULT 0);
    CREATE INDEX IF NOT EXISTS notices_due ON notices(due);
    CREATE TABLE IF NOT EXISTS registered_sponsors(url TEXT PRIMARY KEY);
    CREATE TABLE IF NOT EXISTS task_watch(user_id INTEGER,src TEXT,row_id INTEGER,due INTEGER,expires INTEGER,
        PRIMARY KEY(user_id,src,row_id));
    CREATE INDEX IF NOT EXISTS task_watch_due ON task_watch(due);
    CREATE TABLE IF NOT EXISTS fsm(k TEXT PRIMARY KEY, state TEXT, data TEXT);
    CREATE TABLE IF NOT EXISTS cast_log(ck TEXT, user_id INTEGER, ok INTEGER, PRIMARY KEY(ck, user_id));
    CREATE TABLE IF NOT EXISTS gate_prompt(user_id INTEGER PRIMARY KEY, chat_id INTEGER, message_id INTEGER);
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
    old_piar_rates=not any(col["name"]=="net_percent" for col in await fetchall("PRAGMA table_info(ext_tasks)"))
    await migrate_db()
    # Меняем только незавершённые окна. История пройденных проверок сохраняется.
    await db.execute("UPDATE users SET gate_target=? WHERE gate_ok=0 AND gate_target>?", (GATE_MAX, GATE_MAX))
    await db.execute("UPDATE settings SET value=? WHERE key='gate_max'", (str(GATE_MAX),))
    await db.execute("UPDATE settings SET value=? WHERE key='star_cost' AND CAST(value AS REAL)=1.55",
                     (DEFAULT_SETTINGS["star_cost"],))
    _SET_CACHE.clear()
    if ver and ver["value"] in ("29", "30", "31", "32", "33"):
        await db.batch([
            ("UPDATE users SET ref_due=1 WHERE gate_ok=1 AND ref_wait=1 "
             "AND ref_paid=0 AND ref_penalized=0 AND referrer_id IS NOT NULL AND banned=0", ()),
            ("UPDATE settings SET value=? WHERE key='schema_v'", (SCHEMA_V,)),
        ])
        return
    await db.execute("UPDATE settings SET value='2.05' WHERE key='ref_rub' AND value='2.40'")
    await db.execute("UPDATE ext_tasks SET net_units=mg_earned*80 WHERE provider='mgram' AND mg_payout='paid' "
                     "AND status='done' AND mg_earned>0 AND net_units IS NOT NULL")
    if old_piar_rates:
        await db.execute("UPDATE ext_tasks SET net_percent=97 WHERE provider='piarflow' AND status='done' AND net_percent IS NULL")
    await db.execute("UPDATE users SET op_read=1 WHERE mg_shown>0 OR gate_ok=1 OR id IN (SELECT user_id FROM gate_items "
                     "UNION SELECT user_id FROM ext_tasks WHERE from_gate=1 "
                     "UNION SELECT user_id FROM user_tasks WHERE from_gate=1 "
                     "UNION SELECT user_id FROM tgrass_tasks WHERE from_gate=1)")
    await db.execute("UPDATE users SET gate_target=5 WHERE (gate_ok=1 OR mg_shown=5) AND gate_target=0")
    await db.execute("CREATE INDEX IF NOT EXISTS idx_auto_gate ON users(gate_poll_at) WHERE gate_poll_at>0")
    await db.execute("UPDATE tasks SET reward=0.25 WHERE COALESCE(gate,0)=0")
    await db.execute("UPDATE settings SET value='0.25' WHERE key LIKE '%_reward' AND key!='ref_reward'")
    await db.execute("UPDATE settings SET value='20' WHERE key='mg_fee'")
    _SET_CACHE.clear()
    await db.execute("UPDATE users SET gate_custom=5 WHERE gate_custom<5")
    await db.execute("CREATE INDEX IF NOT EXISTS idx_books_group ON users(created_at DESC,id DESC)")
    await db.execute("CREATE INDEX IF NOT EXISTS idx_cases_status ON tickets(status,id)")
    await db.execute("CREATE INDEX IF NOT EXISTS idx_pending_time ON withdrawals(status,created_at)")

    await db.execute("CREATE INDEX IF NOT EXISTS wd_pending_idx ON withdrawals(user_id,status)")
    await db.execute("CREATE INDEX IF NOT EXISTS ref_parent_idx ON users(referrer_id)")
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
        "gate_n": "INTEGER DEFAULT 0", "ref_empty": "INTEGER DEFAULT 0",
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


REF_BONUS_CENTS = 300
MIN_GATE_NET = 10_000  # 1 ₽ после комиссии, в единицах net_units
BONUS_RULE = ("3 ⭐ за реферала с Premium, видимым NFT или уровнем Telegram от 2. "
              "Для остальных нужен доход от обязательных подписок от 1 ₽ после комиссии.")


async def mg_percent():
    return 80


async def pending_gate_mg(uid):
    return (await fetchone("SELECT COUNT(*) n FROM ext_tasks WHERE user_id=? AND from_gate=1 "
        "AND provider='mgram' AND status='done' AND mg_payout='verifying' AND penalized=0",(uid,)))["n"]


async def ref_text(u) -> str:
    rr = fmt(REF_BONUS_CENTS / 100)
    cnt = await ref_count(u["id"])
    link = html.escape(ref_link(u["ref_code"]), quote=True)
    return (
        f"<b>Получай до {rr} {STAR} за каждого приглашенного друга!</b>\n\n"
        f'<i>{LINK_E} Твоя реферальная ссылка:</i>\n\n<i><a href="{link}">{link}</a></i>\n\n'
        f"<b>{PARTY} Приглашай по этой ссылке своих друзей, отправляй\nеё во все чаты "
        f"и зарабатывай Звёзды!</b>\n\n"
        f"<b>Приглашено тобой:</b> {cnt} {USER_E}\n\n"
        f"{HEART}<b>Как это работает:</b>\n"
        f"╠ Отправь свою ссылку другу\n"
        f"╠ Друг заходит и подписывается на спонсоров\n"
        f"╚ После проверки подписок ты получаешь {rr} {STAR}"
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
        f"Вознаграждение: +{fmt(DEFAULT_TASK_REWARD)}{STAR}"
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
            + (f"Канал с выводами: {WITHDRAW_CHANNEL}" if WITHDRAW_CHANNEL else ""))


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
EXTRA_TASKS = key("EXTRA_TASKS") == "1"
TASK_ORDER = ("flyer", "flowly", "traffy", "trafsly") if EXTRA_TASKS else ()


async def next_section_task(tgu, uid: int, lang: str = None):
    """Возвращает (тип, строка) для раздела «Задание»: ('flyer'|'tgrass'|'ext', row) или (None, None)."""
    cost, rates = await pricing()
    if not cost:
        return None, None
    sponsors = await used_gate_links(uid)
    for prov in ("tgrass","piarflow","mgram",*TASK_ORDER):
        if prov in rates and prov!="mgram" and not await offer_reward(prov):
            continue
        try:
            if prov == "flyer":
                row = await next_flyer_task(uid, lang)
                if row and not row["from_gate"] and gate_key(gate_link("flyer", row)) not in sponsors:
                    return "flyer", row
            elif prov == "tgrass":
                row = await next_tgrass_task(tgu)
                if row and not row["from_gate"] and gate_key(gate_link("tgrass", row)) not in sponsors:
                    return "tgrass", row
            else:
                row = await EXT_NEXT[prov](tgu)
                if row and not row["from_gate"] and gate_key(gate_link("ext", row)) not in sponsors:
                    return "ext", row
        except Exception:
            logging.exception("next_section_task %s", prov)
    return None, None


SKIP_RETURN_SEC = 5 * 60  # через сколько секунд пропущенное задание появляется снова


async def return_skipped(uid: int):
    ts = int(time.time())
    for table in ("flyer_tasks", "tgrass_tasks", "ext_tasks", "user_tasks"):
        await db.execute(f"UPDATE {table} SET skip_at=? WHERE user_id=? AND status='skip' AND skip_at IS NULL", (ts, uid))
        old = "user_id=? AND status='skip' AND skip_at<=? AND COALESCE(from_gate,0)=0"
        if table == "user_tasks":
            await db.execute(f"DELETE FROM user_tasks WHERE {old}", (uid, ts - SKIP_RETURN_SEC))
        else:
            await db.execute(f"UPDATE {table} SET status='shown', skip_at=NULL, from_gate=0 WHERE {old}",
                             (uid, ts - SKIP_RETURN_SEC))


async def send_task(target: Message, uid: int, edit: bool = False, lang: str = None, tgu=None):
    await return_skipped(uid)

    # Приоритет в разделе заданий задаёт next_section_task.
    kind, row = await next_section_task(tgu, uid, lang)
    if kind is None:
        # спонсоры закончились: проверяем, не пора ли заплатить рефереру
        await try_pay_referrer(target.bot, uid)
    t = None if kind or not EXTRA_TASKS or not (await pricing())[0] else await next_task(uid)  # свои задания админа — в последнюю очередь
    if t and gate_key(t["url"]) in await used_gate_links(uid):
        t = None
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
    if not (await pricing())[0]:
        text = "⏳ Новые задания временно недоступны. Прогресс сохраняется."
    if edit:
        try:
            await target.edit_text(text, reply_markup=markup)
        except TelegramBadRequest as exc:
            if "not modified" not in str(exc):
                await target.answer(text,reply_markup=markup)
    else:
        await target.answer(text, reply_markup=markup)
    if kind=="tgrass" or (kind=="ext" and row["provider"] in ("mgram","piarflow","flowly")):
        ts=int(time.time())
        await run("INSERT OR REPLACE INTO task_watch(user_id,src,row_id,due,expires) VALUES(?,?,?,?,?)",
                  (uid,kind,row["id"],ts+20,ts+3600))


_CHK_ERR_NOTIFIED = {}


# Боты, запуск которых можно проверить: ссылка -> имя переменной Vercel с токеном этого бота
BOT_CHECK_ENV = {
    "https://t.me/KoshStarsBot": "KOSHSTARS_TOKEN",
    "https://t.me/soraXTgAccountbot": "SORAX_TOKEN",
    "https://t.me/buystarsssssrobot": "BUYSTARS_TOKEN",
    "https://t.me/buyvirtuuuualRobot": "BUYVIRTUAL_TOKEN",
    "https://t.me/stardrop_fast_Robot": "STARDROP_TOKEN",
    "https://t.me/nomadcar_pay_Robot": "NOMADCARD_TOKEN",
    "https://t.me/ghostrouts_vpn_Robot": "GHOSTROUTE_TOKEN",
}

def tg_handle(url):
    m=re.fullmatch(r"(?:@|(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/)([a-zA-Z0-9_]{5,32})/?(?:[?#].*)?",str(url or "").strip(),re.I)
    return m.group(1).lower() if m else None


def sponsor_env(url):
    name=tg_handle(url)
    if name:
        for link,env in BOT_CHECK_ENV.items():
            if tg_handle(link)==name:
                return env
    return BOT_CHECK_ENV.get(url)


def gate_key(url):
    name=tg_handle(url)
    if name:
        return "https://t.me/"+name
    return (url or "").strip().lower().rstrip("/")


def sponsor_enabled(url):
    env = sponsor_env(url)
    if not env:
        return True
    token = key(env)
    expected = {"BUYSTARS_TOKEN":"9097790658", "BUYVIRTUAL_TOKEN":"9161110925",
                "STARDROP_TOKEN":"9116808365", "NOMADCARD_TOKEN":"9072067463",
                "GHOSTROUTE_TOKEN":"9008908204"}.get(env)
    return bool(token) and not token.startswith("8868895603:") and (not expected or token.startswith(expected+":"))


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
    if not sponsor_enabled(t["url"]):
        return None
    token = key(sponsor_env(t["url"]) or "-")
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


async def integration_offers(uid):
    """Выданные при входе предложения, включая ставшие недоступными после показа."""
    row = await fetchone("""
        SELECT (SELECT COUNT(*) FROM tgrass_tasks WHERE user_id=? AND from_gate=1)
             + (SELECT COUNT(*) FROM flyer_tasks WHERE user_id=? AND from_gate=1)
             + (SELECT COUNT(*) FROM ext_tasks WHERE user_id=? AND from_gate=1 AND provider!='test') AS total
    """, (uid, uid, uid))
    return row["total"]


async def ref_progress(uid: int):
    """-> (спонсоров выполнено в окне /start, заданий выполнено после него)."""
    gate = " + ".join(f"(SELECT COUNT(*) FROM {t} WHERE user_id=? AND status='done' AND penalized=0 AND from_gate=1)"
                      for t in ("flyer_tasks", "tgrass_tasks", "ext_tasks"))
    tasks = " + ".join(f"(SELECT COUNT(*) FROM {t} WHERE user_id=? AND status='done' AND COALESCE(penalized,0)=0 "
                       f"AND COALESCE(from_gate,0)=0)"
                       for t in ("flyer_tasks", "tgrass_tasks", "ext_tasks", "user_tasks"))
    r = await fetchone(f"SELECT {gate} AS g, {tasks} AS t", (uid,) * 7)
    return r["g"], r["t"]



async def activity(uid, referrals=False):
    parts = []
    for table in ("user_tasks", "ext_tasks", "flyer_tasks", "tgrass_tasks"):
        extra = " AND COALESCE(provider,'')!='test' AND COALESCE(mg_payout,'')!='refunded'" if table == "ext_tasks" else ""
        parts.append(f"SELECT user_id, COALESCE(from_gate,0) gate, {int(table=='user_tasks')} local "
                     f"FROM {table} WHERE status='done' AND COALESCE(penalized,0)=0{extra}")
    target = "u.referrer_id" if referrals else "u.id"
    return await fetchone(f"""
        SELECT COUNT(DISTINCT CASE WHEN gate=1 THEN user_id END) people,
               COUNT(CASE WHEN gate=0 THEN 1 END) tasks,
               COUNT(CASE WHEN gate=1 AND local=1 THEN 1 END) own,
               COUNT(CASE WHEN gate=1 AND local=0 THEN 1 END) ext
        FROM ({" UNION ALL ".join(parts)}) a JOIN users u ON a.user_id=u.id
        WHERE {target}=?""", (uid,))


# Единицы учёта: цена звезды в копейках, награда в сотых долях звезды.
# Произведение — в 1/10000 рубля.
PARTNERS = {"tgrass": ("TGrass", 80), "piarflow": ("PiarFlow", 80), "mgram": ("MGram", 80)}


def cents(v):
    x = Decimal(str(v))
    return int(x * 100) if x.is_finite() and x > 0 else 0


async def pricing():
    # Новые настройки должны сразу действовать на всех инстансах.
    rows = await fetchall("SELECT key,value FROM settings WHERE key IN "
                          "('star_cost','rate_tgrass','rate_piarflow')")
    values = {r["key"]: r["value"] for r in rows}
    def read(k):
        return cents(values.get(k, DEFAULT_SETTINGS[k]))
    return read("star_cost"), {p: read("rate_"+p)*pct for p, (_,pct) in PARTNERS.items() if p!="mgram"}


async def offer_reward(provider):
    return DEFAULT_TASK_REWARD


async def record_action(table, row, uid, gate):
    """Фиксируем тариф и награду вместе со статусом. Повторный ответ не даёт денег."""
    provider = row["provider"] if table == "ext_tasks" else "tgrass"
    if not gate and (row["from_gate"] or not (await get_user(uid))["gate_ok"]
                     or gate_key(row["link"]) in await used_gate_links(uid)):
        return None
    if not gate and await fetchone("SELECT 1 FROM gate_items WHERE user_id=? AND src=? AND row_id=?",
                                  (uid, "ext" if table == "ext_tasks" else "tgrass", row["id"])):
        return None
    if provider=="mgram":
        return await mg_complete(uid,row,gate)
    _, rates = await pricing()
    net = rates.get(provider, 0)
    reward = 0 if gate else await offer_reward(provider)
    if not gate and provider in PARTNERS and not reward:
        return None
    cur, _ = await db.batch([
        (f"UPDATE {table} SET status='done', day=?, from_gate=?, net_units=?, task_cents=? "
         "WHERE id=? AND user_id=? AND status='shown'",
         (today(), int(gate), net, cents(reward), row["id"], uid)),
        ("UPDATE users SET balance=ROUND(balance+?,8), earned=ROUND(earned+?,8) "
         "WHERE id=? AND changes()=1 AND ?>0", (reward, reward, uid, reward))])
    if not cur.rowcount:
        return None
    if net:
        await run("UPDATE users SET ref_due=1 WHERE id=? AND referrer_id IS NOT NULL AND ref_paid=0", (uid,))
    return reward


# Строки старой версии не получают задним числом оценку выручки.
FINANCE_ROWS = """
    SELECT user_id, 'tgrass' AS provider, net_units, task_cents, penalized, from_gate, recovered_cents
    FROM tgrass_tasks WHERE status='done' AND net_units IS NOT NULL
    UNION ALL
    SELECT user_id, provider, CASE
             WHEN provider='mgram' AND COALESCE(mg_payout,'')!='paid' THEN 0
             WHEN provider='test' THEN 0
             WHEN provider='piarflow' AND net_percent=97 THEN net_units*80/97
             ELSE net_units END AS net_units, task_cents, penalized, from_gate, recovered_cents
    FROM ext_tasks WHERE status='done' AND net_units IS NOT NULL
    UNION ALL SELECT user_id,'own_task',0,task_cents,penalized,from_gate,recovered_cents
        FROM user_tasks WHERE status='done' AND task_cents>0
    UNION ALL SELECT user_id,'flyer',0,task_cents,penalized,from_gate,recovered_cents
        FROM flyer_tasks WHERE status='done' AND task_cents>0
"""


async def gate_revenue(uid):
    """Только подтверждённые обязательные действия, без заданий и своих спонсоров."""
    row = await fetchone(f"""
        SELECT COALESCE(SUM(net_units), 0) net FROM ({FINANCE_ROWS})
        WHERE user_id=? AND from_gate=1 AND COALESCE(penalized,0)=0
          AND provider IN ('mgram','tgrass','piarflow')""", (uid,))
    return row["net"]


async def try_pay_referrer(bot, uid):
    u = await get_user(uid)
    if not u or not u["referrer_id"] or u["ref_paid"] or u["ref_penalized"] or not u["gate_ok"]:
        return
    parent = await get_user(u["referrer_id"])
    if not parent or parent["id"] == uid:
        await run("UPDATE users SET ref_due=0 WHERE id=?", (uid,))
        return

    # Telegram не сообщает дату создания аккаунта. Число мест в окне
    # и дата первого запуска бота не подтверждают статус профиля.
    net = await gate_revenue(uid)
    qualifies = u["premium"] or u["profile_bonus"]
    if net < MIN_GATE_NET and not qualifies and u["profile_bonus"] is None:
        # Проверяем профиль только для бонуса, когда недостаточно выручки.
        qualifies = await check_profile_bonus(uid)
    details = f"Обязательные подписки после комиссии: {net/10000:.4f} ₽"
    if qualifies:
        details += " · Premium, NFT или уровень от 2"
    elif net < MIN_GATE_NET:
        waiting = bool(await pending_gate_mg(uid))
        await run("UPDATE users SET ref_wait=?, ref_due=0, score=NULL, score_info=? WHERE id=? AND ref_paid=0",
                  (int(waiting), details, uid))
        # У старых завершённых окон нет данных о выдаче. Не рассылаем им предупреждения.
        if not waiting and u["gate_ext_issued"] is not None and u["gate_ext_issued"] < EXTERNAL_GATE_MIN:
            _, notice = await db.batch([
                ("UPDATE users SET ref_warned=1 WHERE id=? AND referrer_id=? AND ref_paid=0 "
                 "AND ref_penalized=0 AND ref_warned=0 AND gate_ok=1 AND ref_wait=0",
                 (uid, parent["id"])),
                ("INSERT INTO notices(recipient,ref,amount) SELECT ?,?,0 WHERE changes()=1",
                 (parent["id"], uid))])
            if notice.rowcount:
                await deliver_notice(bot, notice.lastrowid)
        return
    award = REF_BONUS_CENTS
    amount = award / 100
    cur, _, receipt = await db.batch([
        ("UPDATE users SET ref_paid=1, ref_wait=0, ref_due=0, ref_paid_amount=?, ref_new_cents=?, score=NULL, score_info=? "
         "WHERE id=? AND ref_paid=0 AND ref_penalized=0 AND referrer_id=? AND gate_ok=1",
         (amount, award, details, uid, parent["id"])),
        ("UPDATE users SET balance=ROUND(balance+?,8), earned=ROUND(earned+?,8) WHERE id=? AND changes()=1",
         (amount, amount, parent["id"])),
        ("INSERT INTO notices(recipient,ref,amount) SELECT ?,?,? WHERE changes()=1",
         (parent["id"],uid,award))])
    if cur.rowcount and receipt.rowcount:
        await deliver_notice(bot,receipt.lastrowid)


async def deliver_notice(bot,nid):
    row=await fetchone("SELECT * FROM notices WHERE id=?",(nid,))
    if not row:
        return
    text=row["body"]
    opts={}
    if row["ref"] is not None:
        uid=row["ref"]
        u=await get_user(uid)
        warning = row["amount"] == 0
        if (not u or u["referrer_id"] != row["recipient"] or u["ref_penalized"]
                or (warning and (not u["ref_warned"] or u["ref_paid"] or u["ref_wait"]))
                or (not warning and (not u["ref_paid"] or u["ref_new_cents"] != row["amount"]))):
            await run("DELETE FROM notices WHERE id=?",(nid,))
            return
        name=uref(u) or str(uid)
        if warning:
            text = ("❗️ <b>Ваш реферал попал под подозрение</b>\n\n"
                    f"Бонус за приглашение {name} не начислен.\n\n"
                    f'Если вы считаете, что это ошибка, <a href="{HELP_LINK}">напишите в поддержку</a>.')
        else:
            amount = fmt(row["amount"]/100)
            text = (f"✅ Пользователь {name} подписался на спонсоров!\n\n"
                    f"Начислено: <b>+{amount} ⭐</b>")
    try:
        if row["attempts"] and row["ref"] is not None:
            opts={"parse_mode":None}
            text=text.replace(f'<a href="{HELP_LINK}">напишите в поддержку</a>', f"напишите в поддержку: {HELP_LINK}")
            text=html.unescape(text.replace("<b>","").replace("</b>",""))
        await asyncio.wait_for(bot.send_message(row["recipient"],text,**opts),5)
    except Exception as exc:
        delay=max(min(21600,60*2**min(9,row["attempts"])),int(getattr(exc,"retry_after",0) or 0))
        logging.warning("notice %s: %s",nid,type(exc).__name__)
        await run("UPDATE notices SET attempts=attempts+1,due=? WHERE id=?",
                  (int(time.time())+delay,nid))
        return
    await run("DELETE FROM notices WHERE id=?",(nid,))


async def task_notice(bot,uid,text):
    cur=await run("INSERT INTO notices(recipient,body) VALUES(?,?)",(uid,text))
    await deliver_notice(bot,cur.lastrowid)


async def retry_notices(bot,limit=5):
    end=time.monotonic()+3
    for row in await fetchall("SELECT id FROM notices WHERE due<=? ORDER BY due,id LIMIT ?",(int(time.time()),limit)):
        if time.monotonic()>=end:
            break
        await deliver_notice(bot,row["id"])


async def after_task_done(bot: Bot, uid: int, reward: float):
    """Начисляет награду за задание и проверяет награду рефереру."""
    await credit(uid, reward)
    await try_pay_referrer(bot, uid)


async def complete_task(bot: Bot, uid: int, t):
    if t["gate"] or not t["active"] or gate_key(t["url"]) in await used_gate_links(uid):
        return False
    cur,_=await db.batch([
        ("INSERT OR IGNORE INTO user_tasks(user_id,task_id,status,day,task_cents) VALUES(?,?,?,?,?)",
         (uid,t["id"],"done",today(),cents(DEFAULT_TASK_REWARD))),
        ("UPDATE users SET balance=ROUND(balance+?,8),earned=ROUND(earned+?,8) WHERE id=? AND changes()=1",
         (DEFAULT_TASK_REWARD,DEFAULT_TASK_REWARD,uid))])
    if not cur.rowcount:
        return False
    await try_pay_referrer(bot,uid)
    return True


# ============================== ШТРАФЫ ЗА ОТПИСКУ ==============================
def _charge_penalty(conn, uid, amount, reason, source_uid, tracked_cents):
    """Списываем один раз с текущего баланса. Резерв остаётся до решения администратора."""
    if amount <= 0 or not math.isfinite(amount):
        return None
    row = conn.execute("SELECT balance FROM users WHERE id=?", (uid,)).fetchone()
    if not row:
        raise RuntimeError("Не найден получатель штрафа")
    available = row["balance"]
    debit = amount if PENALTY_ALLOW_NEGATIVE else min(amount,max(0,available))
    balance = round(available-debit,8)
    # Долг и штраф сверх начисленной награды не являются прибылью.
    recovered = min(tracked_cents, cents(max(0,min(available,debit))))
    entry = conn.execute(
        "INSERT INTO penalty_log(user_id,source_uid,reason,amount,refund,before_balance,after_balance,recovered,created_at) "
        "VALUES(?,?,?,?,0,?,?,?,?)", (uid,source_uid,reason,debit,available,balance,recovered,now()))
    conn.execute("UPDATE users SET balance=?, earned=ROUND(earned-?,8) WHERE id=?",
                 (balance,debit if reason=="ref" else 0,uid))
    return dict(uid=uid, amount=debit, balance=balance, recovered=recovered, log_id=entry.lastrowid)


async def _report_penalty(bot, charge, description):
    text = (f"⚠️ {description}\nШтраф: −{fmt(charge['amount'])} ⭐\n"
            f"Баланс: <b>{fmt(charge['balance'])} ⭐</b>")
    await notify_referrer(bot,charge["uid"],text)


async def apply_unsub_penalty(bot: Bot, uid: int, link: str, table: str, where: str, args: tuple):
    """Одна отписка — одно списание за действие и не более одного возврата бонуса за реферала."""
    if table not in ("ext_tasks","tgrass_tasks","flyer_tasks","user_tasks"):
        raise ValueError("Неизвестный источник отписки")
    conn = db._need()
    gate_pen = await get_setting("unsub_penalty")
    task_pen = await get_setting("unsub_penalty_task")
    legacy = await get_setting("ref_reward")
    direct = parent = None
    # Внутри транзакции нет запросов к Telegram или другим сервисам.
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        user_row = conn.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone()
        if not user_row:
            return
        affected = conn.execute(f"SELECT * FROM {table} WHERE ({where}) AND user_id=? AND status='done' "
                                "AND COALESCE(penalized,0)=0", (*args,uid)).fetchall()
        if not affected:
            return
        if len(affected)!=1:
            raise RuntimeError("Ожидалось одно действие для штрафа")
        action = affected[0]
        mg = table=="ext_tasks" and action["provider"]=="mgram"
        if mg and action["mg_payout"] in ("verifying","none","refunded") and not action["task_cents"]:
            conn.execute("UPDATE ext_tasks SET mg_payout='refunded' WHERE id=?", (action["id"],))
            return
        extra = ",mg_payout='refunded'" if mg else ""
        conn.execute(f"UPDATE {table} SET penalized=1{extra} WHERE ({where}) AND user_id=? AND status='done' "
                     "AND COALESCE(penalized,0)=0", (*args,uid))
        tracked = action["task_cents"] or 0
        direct = _charge_penalty(conn,uid,gate_pen if action["from_gate"] else task_pen,
                                 "gate" if action["from_gate"] else "task",uid,tracked)
        if direct:
            key = action["task_id"] if table == "user_tasks" else action["id"]
            conn.execute("UPDATE penalty_log SET source_table=?,source_key=?,inviter_id=? WHERE id=?",
                         (table, key, user_row["referrer_id"], direct["log_id"]))
        if direct and direct["recovered"]:
            conn.execute(f"UPDATE {table} SET recovered_cents=? WHERE ({where}) AND user_id=?",
                         (direct["recovered"],*args,uid))
        rid = user_row["referrer_id"]
        if action["from_gate"] and rid and rid!=uid and not user_row["ref_penalized"]:
            conn.execute("UPDATE users SET ref_penalized=1, ref_wait=0, ref_due=0 WHERE id=?", (uid,))
            if user_row["ref_paid"] and conn.execute("SELECT 1 FROM users WHERE id=?", (rid,)).fetchone():
                amount = user_row["ref_paid_amount"] or legacy
                parent = _charge_penalty(conn,rid,amount,"ref",uid,user_row["ref_new_cents"] or 0)
                if parent:
                    conn.execute("UPDATE users SET ref_recovered_cents=? WHERE id=?", (parent["recovered"],uid))
    UNSUB_STATS["penalized"] += 1
    if direct:
        await _report_penalty(bot,direct,f"Отписка от спонсора {esc(str(link)[:500])}.")
    if parent:
        await _report_penalty(bot,parent,f"Реферал {uref(user_row)} отписался. Бонус за него списан.")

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


async def check_unsubs(bot: Bot, budget: float = None, *, owner_id=None) -> list:
    """Проверяет отписки. Возвращает строки отчёта (для /unsub и логов)."""
    days = int(await get_setting("unsub_days"))
    cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
    # Обновление одной заявки не должно запускать проверки посторонних пользователей.
    scope = " AND (u.id=? OR u.referrer_id=?)" if owner_id is not None else ""
    params = (cutoff, owner_id, owner_id) if scope else (cutoff,)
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
            f"AND t.chat_id IS NOT NULL AND t.chat_id!='' {REFC} AND ut.day>=?{scope} "
            "ORDER BY COALESCE(ut.day,'') ASC, RANDOM() LIMIT 100", params)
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
            f"{REFC} AND f.day>=?{scope} "
            "ORDER BY COALESCE(f.checked_at,'') ASC, f.id ASC LIMIT 200", params)
        pairs = await probe(rows, lambda r: flyer_call("check_task", {"signature": r["signature"]}))
        return await settle("flyer_tasks", rows, pairs, "url",
                            lambda r, x: x.get("result") in ("incomplete", "abort"),
                            lambda r, x: str(x.get("result") or x.get("error")))

    async def tgrass():
        rows = await fetchall(
            "SELECT g.* FROM tgrass_tasks g JOIN users u ON u.id=g.user_id "
            "WHERE g.status='done' AND g.penalized=0 AND COALESCE(g.kind,'') NOT IN ('bot','resource','miniapp') "
            f"{REFC} AND g.day>=?{scope} "
            "ORDER BY COALESCE(g.checked_at,'') ASC, g.id ASC LIMIT 200", params)
        pairs = await probe(rows, lambda r: tgrass_call("check", {"tg_user_id": r["user_id"], "offer_id": r["offer_id"]}))
        return await settle("tgrass_tasks", rows, pairs, "link",
                            lambda r, x: x.get("status") == "not_subscribed",
                            lambda r, x: str(x.get("status") or x.get("error")))

    async def ext():
        rows = await fetchall(
            "SELECT e.* FROM ext_tasks e JOIN users u ON u.id=e.user_id "
            "WHERE e.status='done' AND e.penalized=0 AND COALESCE(e.kind,'') NOT IN ('bot','resource','miniapp') AND e.provider!='test' AND (e.provider!='mgram' OR e.mg_payout IS NULL) "
            f"{REFC} AND e.day>=?{scope} "
            "ORDER BY COALESCE(e.checked_at,'') ASC, e.id ASC LIMIT 200", params)
        pairs = await probe(rows, lambda r: EXT_CHECK[r["provider"]](r["user_id"], r))
        # у Flowly после выполнения «not_subscribed» означает, что пользователь ушёл
        return await settle("ext_tasks", rows, pairs, "link",
                            lambda r, x: x[0] == "unsub" or (r["provider"] == "flowly" and x[0] == "no"),
                            lambda r, x: f"{r['provider']}:{x[0]}")

    if MGRAM_KEY:
        await section("MGram API", mg_recheck(bot, budget, owner_id=owner_id))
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
    """Обычное задание нельзя оплатить второй раз или спутать с обязательной подпиской."""
    if not row or not await fetchone(
            "SELECT 1 FROM task_watch WHERE user_id=? AND src=? AND row_id=? AND expires>=?",
            (uid,src,row["id"],int(time.time()))):
        return 0
    reward = await record_action(table, row, uid, False)
    if reward is None:
        return 0
    receipt=await run("INSERT INTO notices(recipient,body) VALUES(?,?)",
                      (uid,f"✅ Задание выполнено!\nНачислено: +{fmt(reward)} ⭐"))
    await try_pay_referrer(bot, uid)
    await deliver_notice(bot,receipt.lastrowid)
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
    if status in (None,"subscribed") and p.get("offer_id") is not None:  # вебхук — сигнал для проверки
        row = await fetchone("SELECT * FROM tgrass_tasks WHERE user_id=? AND offer_id=?", (uid, p["offer_id"]))
        if not row or row["status"] != "shown" or p.get("is_fake"):
            return 0
        check = await tgrass_call("check", {"tg_user_id": uid, "offer_id": row["offer_id"]})
        if check.get("status") != "subscribed" or check.get("is_fake"):
            return 0
        if await fetchone("SELECT 1 FROM gate_items WHERE user_id=? AND src='tgrass' AND row_id=?",(uid,row["id"])):
            if await captcha_required(uid,await gate_pending(uid)):
                return 0
            credited=await gate_mark("tgrass",row,"done",uid)
            await finish_gate(bot,uid,True)
            return credited
        return await _auto_complete(bot, uid, "tgrass", "tgrass_tasks", row, "tgrass_reward")
    return 0


async def handle_provider_hook(bot: Bot, provider: str, p: dict) -> int:
    """Вебхуки об отписках от Flowly / PiarFlow / Trafsly / Traffy. Возвращает число оштрафованных заданий."""
    n = 0
    if provider == "tgrass":
        if "tg_user_id" in p:
            n += await handle_tgrass_hook(bot, p)
    elif provider == "mgram":
        # Событие только запрашивает сверку. Итог и сумму читаем напрямую из /tasks/check.
        if p.get("event") in ("task.refunded","task.completed"):
            t = p.get("task") or {}
            uid,tid = p.get("user_id"), t.get("id")
            if uid and tid:
                if p.get("event")=="task.refunded":
                    legacy=await fetchone("SELECT id FROM ext_tasks WHERE provider='mgram' AND user_id=? "
                                          "AND ext_id=? AND mg_payout IS NULL AND status='done'",(uid,str(tid)))
                    if legacy:
                        return await _ext_unsub(bot,"mgram",int(uid),"e.ext_id=?",(str(tid),))
                if p.get("event")=="task.completed":
                    shown=await fetchone("SELECT id FROM ext_tasks WHERE user_id=? AND provider='mgram' "
                                         "AND ext_id=? AND status='shown'",(uid,str(tid)))
                    if shown:
                        if await fetchone("SELECT 1 FROM gate_items WHERE user_id=? AND src='ext' AND row_id=?",(uid,shown["id"])):
                            await check_background_gate(bot,int(uid))
                            return 1
                        return await watch_task(bot,int(uid),"ext",shown["id"])
                cur = await run("UPDATE ext_tasks SET mg_due=0 WHERE user_id=? AND provider='mgram' "
                                "AND ext_id=? AND status='done' AND penalized=0", (uid,str(tid)))
                if cur.rowcount:
                    rows=await fetchall("SELECT * FROM ext_tasks WHERE user_id=? AND provider='mgram' AND status='done' "
                         "AND penalized=0 AND (ext_id=? OR mg_payout IN ('none','verifying')) "
                         "ORDER BY (ext_id=?) DESC,id DESC LIMIT 50",(uid,str(tid),str(tid)))
                    await mg_settle(bot,int(uid),rows)
                n += cur.rowcount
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


async def initialize_generation(username):
    """Обновление на месте. Не сбрасывает существующих пользователей или балансы."""
    await init_db()
    await register_reserves()


async def ensure_ready(bot: Bot):
    global BOT_USERNAME
    if not BOT_USERNAME:
        BOT_USERNAME = (await bot.get_me()).username
    await initialize_generation(BOT_USERNAME)
    await ensure_own_channel()


# ============================== FLYER ==============================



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
        f"Вознаграждение: +{fmt(DEFAULT_TASK_REWARD)}{STAR}"
    )


def flyer_task_kb(ft) -> InlineKeyboardMarkup:
    return kb(
        [btn("🔎 Перейти", url=ft["url"], style="primary"),
         btn("✅ Подтвердить", cb=f"fc:{ft['id']}", style="success")],
        [btn("⏭️ Пропустить", cb=f"fs:{ft['id']}", style="danger")],
    )


# ============================== TGRASS ==============================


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
        f"Вознаграждение: +{fmt(DEFAULT_TASK_REWARD)}{STAR}"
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


def mg_money(task, field):
    """Только суммы в рублях из конкретного задания, не итоги списка."""
    if task.get("currency", "RUB") != "RUB":
        return 0
    try:
        v = Decimal(str(task.get(field, "0")))
        return int(v * 100) if v.is_finite() and 0 < v < 1000000 else 0
    except ArithmeticError:
        return 0


async def mgram_tasks(tgu, limit=5):
    if not MGRAM_KEY or tgu is None:
        return []
    payload = {"user_id":tgu.id, "language_code":tgu.language_code or "ru",
               "limit":max(1,min(5,limit)), "first_name":tgu.first_name or "",
               "types":["channel","chat","bot","miniapp","folder","boost"]}
    if tgu.username:
        payload["username"] = tgu.username
    code, res = await ext_post(f"{MGRAM_URL}/tasks", _mgram_headers(), payload)
    data = res.get("data") or {}
    if code != 200 or not res.get("ok") or data.get("skip") or data.get("user_id",tgu.id)!=tgu.id:
        return []
    return [t for t in data.get("tasks") or [] if t.get("status")=="pending"
            and t.get("type") in payload["types"] and t.get("link") and str(t.get("id","")).isdigit()]


async def mg_offer(uid, t):
    kind = {"chat":"channel","miniapp":"bot"}.get(t["type"],t["type"])
    row = await ext_get_or_create(uid, "mgram", t["id"], t["link"], kind)
    if not row:
        return None
    await run("UPDATE ext_tasks SET link=?, kind=?, mg_quote=? WHERE id=? AND status='shown'",
              (t["link"], kind, mg_money(t,"reward"), row["id"]))
    return await fetchone("SELECT * FROM ext_tasks WHERE id=?", (row["id"],))


async def next_mgram(tgu):
    if tgu and MGRAM_KEY:
        # После /tasks последний список уже может быть обычным заданием.
        await run("UPDATE users SET op_read=1 WHERE id=? AND op_read=-1",(tgu.id,))
    for t in await mgram_tasks(tgu):
        row = await mg_offer(tgu.id,t)
        if row and await mg_task_reward(row["mg_quote"]):
            return row
    return None


async def mg_task_reward(kopecks):
    return DEFAULT_TASK_REWARD


async def mg_check_batch(uid, rows):
    """Проверяем до 50 заданий одним запросом, сопоставляем строго по ID."""
    if not rows or not MGRAM_KEY:
        return {}
    ids = {int(r["ext_id"]) for r in rows if str(r["ext_id"]).isdigit()}
    if not ids:
        return {}
    code, res = await ext_post(f"{MGRAM_URL}/tasks/check", _mgram_headers(),
                                {"user_id":uid,"task_ids":sorted(ids)})
    data = res.get("data") or {}
    if code != 200 or not res.get("ok") or data.get("user_id") != uid:
        return {}
    return {str(t["id"]):t for t in data.get("tasks") or [] if isinstance(t,dict) and str(t.get("id","")).isdigit()
            and int(t["id"]) in ids}


async def mg_result(row, task):
    if not task:
        return "wait"
    status = task.get("status")
    if status != "completed":
        return {"pending":"no","expired":"gone","unavailable":"gone","refunded":"unsub"}.get(status,"wait")
    payout = task.get("payout")
    paid = mg_money(task,"earned") if payout=="paid" else 0
    flag = "paid" if paid else ("verifying" if payout=="verifying" else "none")
    await run("UPDATE ext_tasks SET mg_payout=?,mg_earned=?,mg_due=?,mg_quote=CASE "
              "WHEN mg_quote>0 THEN mg_quote ELSE ? END WHERE id=? AND status='shown'",
              (flag,paid,int(time.time())+600,mg_money(task,"reward") or paid,row["id"]))
    return "ok"


async def check_mgram(uid, row):
    tasks = await mg_check_batch(uid,[row])
    return await mg_result(row,tasks.get(str(row["ext_id"]))), ""


async def mg_complete(uid, row, gate):
    current = await fetchone("SELECT * FROM ext_tasks WHERE id=? AND user_id=? AND provider='mgram' AND status='shown'",
                             (row["id"],uid))
    if not current or current["mg_payout"] is None:
        return None
    flag = current["mg_payout"]
    net = current["mg_earned"] * (await mg_percent()) if flag=="paid" else 0
    reward = 0 if gate else await mg_task_reward(min(current["mg_quote"], current["mg_earned"]))
    cur,_ = await db.batch([
        ("UPDATE ext_tasks SET status='done',day=?,from_gate=?,net_units=?,task_cents=? "
         "WHERE id=? AND user_id=? AND status='shown'",
         (today(),int(gate),net,cents(reward),row["id"],uid)),
        ("UPDATE users SET balance=ROUND(balance+?,8),earned=ROUND(earned+?,8) "
         "WHERE id=? AND changes()=1 AND ?>0",(reward,reward,uid,reward))])
    if not cur.rowcount:
        return None
    if net:
        await run("UPDATE users SET ref_due=1 WHERE id=? AND referrer_id IS NOT NULL AND ref_paid=0",(uid,))
    return reward


async def mg_settle(bot, uid, rows):
    answers = await mg_check_batch(uid, rows)
    retry = int(time.time())+900
    for row in rows:
        t = answers.get(str(row["ext_id"])) or {}
        rid = row["id"]
        next_due = int(time.time())+21600 if row["mg_payout"]=="paid" else retry
        await run("UPDATE ext_tasks SET mg_due=? WHERE id=?", (next_due,rid))
        if t.get("status")=="refunded":
            await apply_unsub_penalty(bot,uid,row["link"],"ext_tasks","id=?",(rid,))
            continue
        if row["mg_payout"] not in ("verifying","none"):
            continue
        if t.get("status") in ("expired","unavailable") or (t.get("status")=="completed" and t.get("payout")=="none"):
            await run("UPDATE ext_tasks SET mg_payout='none' WHERE id=? AND mg_payout='verifying'",(rid,))
            continue
        earned = mg_money(t,"earned")
        if t.get("status")!="completed" or t.get("payout")!="paid" or not earned:
            continue
        award = 0 if row["from_gate"] or row["task_cents"] else DEFAULT_TASK_REWARD
        cur,_,_ = await db.batch([
            ("UPDATE ext_tasks SET mg_payout='paid',mg_earned=?,net_units=?,task_cents=COALESCE(task_cents,0)+? "
             "WHERE id=? AND user_id=? AND status='done' AND mg_payout IN ('verifying','none') AND penalized=0",
             (earned,earned*(await mg_percent()),cents(award),rid,uid)),
            ("UPDATE users SET balance=ROUND(balance+?,8),earned=ROUND(earned+?,8),ref_due=1 "
             "WHERE id=? AND changes()=1",(award,award,uid)),
            ("UPDATE ext_tasks SET mg_due=? WHERE id=? AND mg_payout='paid'",(retry,rid))])
        if cur.rowcount and award:
            await task_notice(bot,uid,f"✅ Задание подтверждено. Начислено {fmt(award)} ⭐.")
    await try_pay_referrer(bot,uid)


async def mg_recheck(bot, budget, *, owner_id=None):
    if not MGRAM_KEY:
        return 0,"нет ключа"
    until = time.monotonic()+budget
    # По кнопке проверяем и недавно опрошенные записи MGram, сохраняя
    # обычное расписание для остальных пользователей.
    eligible = ("provider='mgram' AND status='done' AND penalized=0 "
                "AND mg_payout IN ('verifying','none','paid') AND day>=date('now','-9 days')")
    if owner_id is None:
        eligible += " AND mg_due<=?"
        args = (int(time.time()),)
    else:
        eligible += " AND (user_id=? OR user_id IN (SELECT id FROM users WHERE referrer_id=?))"
        args = (owner_id, owner_id)
    users = await fetchall(f"SELECT user_id, MIN(mg_due) due FROM ext_tasks WHERE {eligible} "
                           "GROUP BY user_id ORDER BY due LIMIT 20", args)
    count=0
    for item in users:
        if time.monotonic() >= until:
            break
        uid=item["user_id"]
        rows=await fetchall(f"SELECT * FROM ext_tasks WHERE user_id=? AND {eligible} "
                            "ORDER BY mg_due LIMIT 50", (uid, *args))
        await mg_settle(bot,uid,rows)
        count+=len(rows)
    return count,"проверка начислений и возвратов"


async def mg_summary(uid=None, referrals=False):
    target = "" if uid is None else ("AND u.referrer_id=?" if referrals else "AND u.id=?")
    args = () if uid is None else (uid,)
    shown = await fetchone(f"SELECT COALESCE(SUM(mg_shown),0) n FROM users u WHERE 1=1 {target}",args)
    r = await fetchone(f"""SELECT COUNT(*) done,
              COUNT(CASE WHEN e.kind='folder' THEN 1 END) folders,
              COUNT(CASE WHEN e.mg_payout='verifying' THEN 1 END) waiting,
              COUNT(CASE WHEN e.mg_payout='paid' THEN 1 END) paid,
              COALESCE(SUM(CASE WHEN e.mg_payout='paid' THEN e.mg_earned ELSE 0 END),0) earned
        FROM ext_tasks e JOIN users u ON u.id=e.user_id WHERE e.provider='mgram'
          AND e.status='done' AND e.from_gate=1 AND e.penalized=0 AND e.mg_payout IS NOT NULL {target}""",args)
    return (f"MGram /start · выдано {shown['n']}, выполнено {r['done']} (папок {r['folders']}), "
            f"оплачено {r['paid']}, проверяется {r['waiting']}. Начислено {r['earned']/100:.2f} ₽ до вывода.")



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
    reward = (await mg_task_reward(et["mg_quote"]) if et["provider"]=="mgram"
              else await offer_reward(et["provider"]))
    link = html.escape(et["link"], quote=True)
    if et["kind"]=="folder":
        action = f'Добавь <a href="{link}">папку каналов</a> и нажми «Подтвердить»'
    elif et["kind"]=="boost":
        action = f'Отдай <a href="{link}">голос каналу</a> и нажми «Подтвердить»'
    elif et["kind"] == "bot":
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
GATE_MISSING = ('🤖 Для использования бота подпишись на каналы ниже\n\n'
                '<blockquote>Вы подписались не на все каналы</blockquote>\n\n'
                '🔻 После подписки нажимай на кнопку "Проверить подписку"')
GATE_TEXT = ('🤖 Для использования бота подпишись на каналы ниже\n\n'
             '🔻 После подписки нажимай на кнопку "Проверить подписку"')
GATE_TABLES = {"flyer": "flyer_tasks", "tgrass": "tgrass_tasks", "ext": "ext_tasks"}  # "own" — особый случай


def gate_link(src: str, row) -> str:
    return row["url"] if src in ("flyer", "own") else row["link"]


def gate_reward_key(src: str, row) -> str:
    return {"flyer": "flyer_reward", "tgrass": "tgrass_reward"}.get(src) or f"{row['provider']}_reward"


MGRAM_GATE_MAX = GATE_MAX
EXTERNAL_GATE_MIN = 4  # Меньше четырёх выданных интеграций — уведомление пригласившему.


async def check_profile_bonus(uid):
    """Сохраняем только результат проверки. Ошибка API не даёт льготу."""
    if not BOT_TOKEN:
        return None
    async def lookup(method, data):
        try:
            code,body=await asyncio.wait_for(ext_post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",{},data),3)
            result=body.get("result")
            if code==200 and body.get("ok") and isinstance(result,dict):
                return result
        except Exception:
            logging.warning("Не удалось получить %s для проверки реферального бонуса",method)
        return None
    chat,gifts=await asyncio.gather(
        lookup("getChat",{"chat_id":uid}),
        lookup("getUserGifts",{"user_id":uid,"exclude_unlimited":True,"exclude_limited_upgradable":True,
                              "exclude_limited_non_upgradable":True,"limit":1}))
    rating=(chat or {}).get("rating") or {}
    visible = (gifts or {}).get("gifts")
    high_level = isinstance(rating, dict) and isinstance(rating.get("level"), int) and rating["level"] >= 2
    unique = isinstance(visible, list) and any(
        isinstance(item, dict) and item.get("type") == "unique" for item in visible)
    qualified = high_level or bool((chat or {}).get("unique_gift_colors")) or unique
    if not qualified and (chat is None or not isinstance(visible, list)):
        return None
    await run("UPDATE users SET profile_bonus=? WHERE id=?", (int(qualified), uid))
    return qualified


async def gate_limit(uid: int) -> int:
    # Профиль влияет только на выплату. Для новых и старых окон лимит одинаковый.
    await run("UPDATE users SET gate_target=? WHERE id=? AND gate_ok=0 AND gate_target!=?",
              (GATE_MAX, uid, GATE_MAX))
    return GATE_MAX


def sponsor_pick_text(cur: int) -> str:
    return (f"🎛 <b>Сколько спонсоров показывать в окне подписки?</b>\n\n"
            f"Выбери от 1 до {SPONSOR_PICK_MAX}. При нехватке добавляются свои спонсоры.\n"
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


# Окно подписки: MGram → TGrass → собственный резерв.
# Отдельная ОП: не создаём вторую выдачу /tasks. /tasks/check показывает
# последний список человека, но не гарантирует, что это список автоматической ОП.
async def import_mgram_list(uid,target):
    user=await get_user(uid)
    if user["op_read"]==1 or (user["op_read"]==-1 and await used_gate_links(uid)):
        return []
    if not MGRAM_KEY:
        await run("UPDATE users SET op_read=1 WHERE id=?",(uid,))
        return []
    try:
        code,res=await ext_post(f"{MGRAM_URL}/tasks/check",_mgram_headers(),{"user_id":uid})
        data=res.get("data") or {}
        if code!=200 or not res.get("ok") or str(data.get("user_id"))!=str(uid):
            return None
        tasks=data.get("tasks")
        reason=data.get("reason")
        if reason in ("busy","no_list","user_not_seen"):
            logging.warning("MGram OP: %s",reason)
            return None
        if not tasks and reason=="no_offers" and not mg_money(data,"earned"):
            await run("UPDATE users SET op_read=1 WHERE id=?",(uid,))
            return []
        if not isinstance(tasks,list) or not tasks:
            return None
        selected=[]
        links=await used_gate_links(uid)
        ids=set()
        for t in tasks:
            state=t.get("status")
            if state in ("refunded","expired","unavailable"):
                continue
            url=gate_key(t.get("link"))
            tid=str(t.get("id",""))
            if (not tid.isdigit() or not url.startswith(("https://","tg://"))
                    or not t.get("type") or state not in ("pending","completed")):
                return None
            if tid in ids or url in links:
                continue
            ids.add(tid)
            links.add(url)
            selected.append(t)
    except Exception:
        logging.warning("MGram OP: нет данных для проверки")
        return None
    if len(selected)>MGRAM_GATE_MAX:
        logging.warning("MGram OP: получено больше 5 мест, проверьте настройки ОП")
    # Поздний ответ MGram дополняет уже зачтённые подписки только до общего лимита.
    done = await activity(uid)
    remaining = max(0, min(target, GATE_MAX) - done["ext"] - done["own"] - await link_slots(uid))
    if len(selected) > remaining:
        selected = sorted(selected, key=lambda t: t["status"] != "completed")[:remaining]
    pending=[]
    count=0
    for t in selected:
        row=await mg_offer(uid,t)
        if not row:
            continue
        if t["status"]=="completed":
            if await mg_result(row,t)=="ok":
                count+=await gate_mark("ext",row,"done",uid)
        else:
            pending.append(("ext",row))
            count+=1
    await db.batch([
        ("UPDATE users SET op_read=1,mg_shown=?,gate_target=? WHERE id=?",(count,target,uid)),
        *(("INSERT OR IGNORE INTO gate_items(user_id,src,row_id) VALUES(?,?,?)",(uid,src,r["id"])) for src,r in pending)])
    return pending


GATE_PROVIDERS = (g_tgrass,)


async def used_gate_links(uid):
    rows = await fetchall("""
        SELECT link FROM ext_tasks WHERE user_id=? AND from_gate=1 AND status='done'
        UNION SELECT link FROM tgrass_tasks WHERE user_id=? AND from_gate=1 AND status='done'
        UNION SELECT t.url FROM tasks t JOIN user_tasks a ON a.task_id=t.id
          WHERE a.user_id=? AND a.from_gate=1 AND a.status IN ('done','link_only')
        UNION SELECT url FROM flyer_tasks WHERE user_id=? AND from_gate=1 AND status='done'""",(uid,)*4)
    return {gate_key(r[0]) for r in rows}



async def gate_collect(tgu, lang, limit: int = GATE_MAX, existing=()):
    """Формируем одно окно. При недоборе gate_show добавит своих спонсоров."""
    limit = min(limit, GATE_MAX)
    items, links = list(existing)[:limit], await used_gate_links(tgu.id)
    links.update(gate_key(gate_link(src,r)) for src,r in items)
    for fn in GATE_PROVIDERS:
        if len(items) >= limit:
            break
        try:
            got = await fn(tgu, lang, limit-len(items))
        except Exception:
            logging.exception("gate collect %s", fn.__name__)
            continue
        for src, row in got:
            link = gate_key(gate_link(src, row))
            if link not in links:
                links.add(link)
                items.append((src, row))
            if len(items) >= limit:
                break
    return items


# Запасные спонсоры: добавляются, ТОЛЬКО если сервисы дали меньше нужного. Порядок важен.
RESERVE_SPONSORS = (
    ("bot", "https://t.me/buystarsssssrobot", ""),
    ("bot", "https://t.me/buyvirtuuuualRobot", ""),
    ("bot", "https://t.me/KoshStarsBot", ""),
    ("bot", "https://t.me/soraXTgAccountbot", ""),
    ("bot", "https://t.me/stardrop_fast_Robot", ""),
    ("bot", "https://t.me/nomadcar_pay_Robot", ""),
    ("bot", "https://t.me/ghostrouts_vpn_Robot", ""),
    ("channel", "https://t.me/FlowlyStars", "@FlowlyStars"),
)


if PARTNER is not None:
    BOT_CHECK_ENV = {}
    RESERVE_SPONSORS = ()

for _slot in range(1,8):
    _url = key(f"OWN_BOT_{_slot}_URL").rstrip("/")
    _env = f"OWN_BOT_{_slot}_TOKEN"
    if re.fullmatch(r"https://t[.]me/[A-Za-z0-9_]{5,32}", _url) and _url not in BOT_CHECK_ENV and key(_env):
        BOT_CHECK_ENV[_url] = _env
        RESERVE_SPONSORS = (("bot", _url, ""),) + RESERVE_SPONSORS


async def register_reserves():
    # Реестр не даёт повторно создать удалённого или выключенного админом спонсора.
    for kind,url,chat in RESERVE_SPONSORS:
        if not sponsor_enabled(url):
            continue
        tag=url.lower().rstrip("/")
        await db.batch([
            ("INSERT OR IGNORE INTO registered_sponsors(url) VALUES(?)",(tag,)),
            ("INSERT INTO tasks(kind,url,chat_id,reward,active,gate) SELECT ?,?,?,?,1,2 "
             "WHERE changes()=1 AND NOT EXISTS (SELECT 1 FROM tasks WHERE gate IN (1,2) AND lower(rtrim(url,'/'))=?)",
             (kind,url,chat,DEFAULT_TASK_REWARD,tag))])


async def gate_reserve_items(uid: int, need: int, used_links: set, *, channels_only=False):
    if need<=0:
        return []
    await register_reserves()
    available=await fetchall("SELECT * FROM tasks t WHERE gate=2 AND active=1 AND NOT EXISTS "
        "(SELECT 1 FROM user_tasks a WHERE a.task_id=t.id AND a.user_id=? AND a.status='done') ORDER BY id",(uid,))
    allowed={url for kind,url,chat in RESERVE_SPONSORS}
    available=[r for r in available if (r["url"] in allowed or
               (r["kind"]=="bot" and sponsor_env(r["url"]))) and sponsor_enabled(r["url"])]
    bots=[] if channels_only else [r for r in available if r["kind"]=="bot"]
    random.shuffle(bots)
    out=[]
    for t in bots+[r for r in available if r["kind"]!="bot"]:
        link=gate_key(t["url"])
        if link not in used_links:
            out.append(("own",t))
            used_links.add(link)
        if len(out)==need:
            break
    return out


def admin_link_only(t):
    # Ручная ссылка известного бота без подключённой проверки не подтверждает запуск.
    return (t["gate"]==1 and t["kind"]=="bot" and bool(sponsor_env(t["url"]))
            and not sponsor_enabled(t["url"]))


def eligible_sponsor(t):
    if t["kind"]=="bot":
        return bool(sponsor_env(t["url"])) and (sponsor_enabled(t["url"]) or admin_link_only(t))
    return bool(t["chat_id"])


async def gate_own_items(uid: int):
    """Все включённые каналы админа для окна подписки, на которые пользователь ещё не подписан."""
    out = []
    for t in await fetchall("SELECT * FROM tasks WHERE gate=1 AND active=1 ORDER BY id"):
        if not eligible_sponsor(t):
            continue
        if not await fetchone("SELECT 1 FROM user_tasks WHERE user_id=? AND task_id=? AND status IN ('done','link_only')",
                              (uid, t["id"])):
            out.append(t)
    random.shuffle(out)
    return out


async def gate_pending(uid: int):
    out = []
    for g in await fetchall("SELECT * FROM gate_items WHERE user_id=? ORDER BY rowid", (uid,)):
        if g["src"] == "own":
            t = await fetchone("SELECT * FROM tasks WHERE id=? AND gate IN (1,2) AND active=1", (g["row_id"],))
            if t and eligible_sponsor(t) and not await fetchone(
                    "SELECT 1 FROM user_tasks WHERE user_id=? AND task_id=? AND status IN ('done','link_only')", (uid, t["id"])):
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


async def link_slots(uid):
    return (await fetchone("SELECT COUNT(*) n FROM user_tasks WHERE user_id=? AND from_gate=1 AND status='link_only'",(uid,)))["n"]


async def limited_pending(uid,target):
    """Сокращаем незавершённые старые окна до оставшихся мест."""
    a=await activity(uid)
    remaining=max(0,min(target, GATE_MAX)-a["ext"]-a["own"]-await link_slots(uid))
    mg=(await fetchone("SELECT COUNT(*) n FROM ext_tasks WHERE user_id=? AND status='done' "
                       "AND provider='mgram' AND from_gate=1",(uid,)))["n"]
    selected=[]
    used=await used_gate_links(uid)
    for src,row in await gate_pending(uid):
        url=gate_key(gate_link(src,row))
        mgram=src=="ext" and row["provider"]=="mgram"
        if len(selected)>=remaining or url in used or (mgram and mg>=MGRAM_GATE_MAX):
            await run("DELETE FROM gate_items WHERE user_id=? AND src=? AND row_id=?",(uid,src,row["id"]))
            continue
        selected.append((src,row))
        used.add(url)
        mg+=int(mgram)
    return selected


async def clear_gate_prompt(bot, uid, clicked=None):
    """Убираем также старые сообщения с кнопкой, отправленные до обновления."""
    saved = await fetchone("SELECT * FROM gate_prompt WHERE user_id=?", (uid,))
    targets = set()
    if saved:
        targets.add((saved["chat_id"], saved["message_id"]))
    if clicked is not None:
        targets.add((clicked.chat.id, clicked.message_id))
    for chat_id, mid in targets:
        try:
            await bot.delete_message(chat_id=chat_id, message_id=mid)
        except TelegramAPIError:
            try:
                await bot.edit_message_text("Проверка завершена.", chat_id=chat_id,
                                            message_id=mid, reply_markup=None)
            except TelegramAPIError:
                logging.info("Не удалось убрать окно подписки %s", mid)
    if saved:
        await run("DELETE FROM gate_prompt WHERE user_id=?", (uid,))


async def show_gate_prompt(bot, uid, chat_id, items, text=GATE_TEXT):
    sent = await bot.send_message(chat_id, text, reply_markup=gate_kb(items))
    await clear_gate_prompt(bot, uid)
    # Считаем только реально показанные ссылки. Неиспользованные офферы API не входят.
    await db.batch([
        ("INSERT INTO gate_prompt(user_id,chat_id,message_id) VALUES(?,?,?)",
         (uid, chat_id, sent.message_id)),
        *((f"UPDATE {GATE_TABLES[src]} SET from_gate=1 WHERE user_id=? AND id=? AND status='shown'",
           (uid, row["id"])) for src, row in items if src in GATE_TABLES),
    ])


async def finish_gate(bot,uid,background=False,exhausted=False):
    a=await activity(uid)
    target=await gate_limit(uid)
    # При задержке списка ОП повторяем запрос после проверки TGrass.
    # До входа в меню /tasks ещё не вызывался, поэтому не смешиваем выдачи.
    if (not exhausted and MGRAM_KEY and a["ext"] and a["ext"] + a["own"] < target
            and not (await get_user(uid))["op_read"]):
        await import_mgram_list(uid, target)
        a = await activity(uid)
    short=a["own"]+a["ext"]<target
    if short and (not exhausted or await gate_pending(uid)):
        return False
    issued = await integration_offers(uid)
    welcome = bool(background or a["own"] or a["ext"])
    cur,_=await db.batch([
        ("UPDATE users SET gate_ok=1,gate_fail=0,gate_poll_at=0,gate_until=0,gate_welcome=?,gate_ext_issued=?,gate_job_goal=0,ref_due=1 "
         "WHERE id=? AND gate_ok=0",(int(welcome),issued,uid)),
        ("DELETE FROM gate_items WHERE user_id=?",(uid,))])
    if cur.rowcount:
        await try_pay_referrer(bot,uid)
        if background and await fetchone("SELECT 1 FROM gate_prompt WHERE user_id=? AND chat_id=?", (uid,uid)):
            u = await get_user(uid)
            tg = User(id=uid, is_bot=False, first_name=u["full_name"] or str(uid),
                      username=u["username"], is_premium=bool(u["premium"]))
            try:
                sent = await bot.send_message(uid, await subscription_thanks())
                await run("UPDATE users SET gate_welcome=0 WHERE id=?", (uid,))
                await enter_bot(sent, tg)
            except TelegramAPIError:
                logging.warning("Не удалось открыть меню после фоновой проверки %s", uid)
    return True


async def gate_show(bot: Bot, tgu, chat_id: int) -> bool:
    uid=tgu.id
    me=await get_user(uid)
    if not me:
        me,_=await get_or_create_user(tgu)
    if me["gate_ok"]:
        return False
    if await captcha_required(uid, ()):
        await send_captcha(bot,uid,chat_id)
        return True
    target=await gate_limit(uid)
    items=await limited_pending(uid,target)
    if not items:
        a=await activity(uid)
        if a["own"]+a["ext"]>=target:
            await finish_gate(bot,uid)
            return False
        op=await import_mgram_list(uid,target)
        if op is None:
            # Пока не выдано обычное задание, повторно читаем последний список ОП.
            await asyncio.sleep(.35)
            try:
                op=await asyncio.wait_for(import_mgram_list(uid,target),3.5)
            except asyncio.TimeoutError:
                op=None
        if op is None:
            # Не закрываем импорт при временной ошибке или no_list.
            op=[]
        a=await activity(uid)
        limit=max(0,target-a["own"]-a["ext"]-await link_slots(uid))
        if not limit:
            await finish_gate(bot,uid,exhausted=True)
            return False
        items = await gate_collect(tgu,tgu.language_code,limit,op)
        channels_only = a["ext"] + len(items) == GATE_MAX - 1
        used=await used_gate_links(uid)
        used.update(gate_key(gate_link(src,r)) for src,r in items)
        if len(items)<limit:
            for t in await gate_own_items(uid):
                if len(items)>=limit:
                    break
                if channels_only and t["kind"] != "channel":
                    continue
                link=gate_key(t["url"])
                if link not in used:
                    items.append(("own",t))
                    used.add(link)
        if len(items) < limit:
            items+=await gate_reserve_items(uid,limit-len(items),used,channels_only=channels_only)
        await db.batch([
            ("DELETE FROM gate_items WHERE user_id=?",(uid,)),
            ("UPDATE users SET mg_shown=(SELECT COUNT(*) FROM ext_tasks WHERE user_id=? AND "
             "provider='mgram' AND status='done' AND from_gate=1)+? WHERE id=?",
             (uid,sum(src=="ext" and r["provider"]=="mgram" for src,r in items),uid)),
            *(("INSERT OR IGNORE INTO gate_items(user_id,src,row_id) VALUES(?,?,?)",(uid,src,r["id"])) for src,r in items)])
    if not items:
        await finish_gate(bot,uid,exhausted=True)
        return False
    await show_gate_prompt(bot, uid, chat_id, items)
    ts=int(time.time())
    await run("UPDATE users SET gate_poll_at=?,gate_until=? WHERE id=?",(ts+20,ts+3600,uid))
    return True


async def gate_mark(src: str, row, status: str, uid: int = None) -> int:
    if src == "own":
        # выполненное задание-канал попадает в user_tasks -> работает система штрафов за отписку
        cur = await db.execute(
            "INSERT INTO user_tasks(user_id,task_id,status,day,from_gate,own_check) VALUES(?,?,?,?,1,?) "
            "ON CONFLICT(user_id,task_id) DO UPDATE SET status=excluded.status, day=excluded.day, from_gate=1, own_check=excluded.own_check "
            "WHERE user_tasks.status!='done'", (uid, row["id"], status, today(),
            int(row["kind"]=="bot" and sponsor_env(row["url"]) and sponsor_enabled(row["url"]) or False)))
        await db.commit()
        return cur.rowcount
    if status == "done" and src in ("tgrass", "ext"):
        return int(await record_action(GATE_TABLES[src], row, uid, True) is not None)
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


POLICY_URL = ("https://telegra.ph/Polzovatelskoe-soglashenie-i-Politika-konfidencialnosti-"
              "bota-StarsFlowlyBot-12-31-2")
POLICY_BUTTON = "✅ Принимаю и согласен"
POLICY_TEXT = (
    "Прежде чем начать пользоваться ботом, пожалуйста, внимательно ознакомьтесь "
    f'с нашими правилами и <a href="{POLICY_URL}">Полит.конф</a>:\n\n'
    f"Нажимая кнопку <b>«{POLICY_BUTTON}»</b>, вы подтверждаете, что полностью "
    "прочитали документ, понимаете все условия начисления и вывода наград "
    "(включая правила антифрода и гео-ограничения) и безоговорочно соглашаетесь с ними."
)


def policy_link_kb():
    return kb([btn("📄 Полит.конф", url=POLICY_URL)])


async def show_policy(target, u):
    if target.chat.id != u["id"]:
        return await target.answer("Чтобы принять правила, откройте бота в личных сообщениях.")
    sent = await target.answer(POLICY_TEXT, disable_web_page_preview=True,
                               reply_markup=kb([btn(POLICY_BUTTON, cb="gate:accept", style="success")]))
    cur = await run("UPDATE users SET policy_prompt=? WHERE id=? AND gate_ok=1 AND policy_at IS NULL "
                    "AND (policy_prompt IS NULL OR policy_prompt<?)", (sent.message_id, u["id"], sent.message_id))
    old = u["policy_prompt"] if cur.rowcount else sent.message_id
    if old:
        try:
            await target.bot.delete_message(chat_id=u["id"], message_id=old)
        except TelegramAPIError:
            logging.info("Не удалось удалить прежнее сообщение с правилами %s", old)


async def enter_bot(target: Message, tgu):
    """Показываем нижнюю клавиатуру только при входе в меню."""
    u = await get_user(tgu.id)
    if not u or not (u["gate_ok"] or (ADMIN_SKIP_GATE and tgu.id in ADMIN_IDS)):
        return
    await clear_gate_prompt(target.bot, tgu.id)
    if u["gate_welcome"]:
        a = await activity(tgu.id)
        if a["own"] or a["ext"]:
            await target.answer(await subscription_thanks())
        await run("UPDATE users SET gate_welcome=0 WHERE id=?", (tgu.id,))
    if not u["policy_at"] and not (ADMIN_SKIP_GATE and tgu.id in ADMIN_IDS):
        return await show_policy(target, u)
    await target.answer("⭐", reply_markup=main_kb(tgu.id))
    await show_earnings(target, tgu, u)


async def subscription_thanks():
    days=int(await get_setting("unsub_days"))
    text=(f"{CHECK_E} Спасибо за подписку!\n\n{WARN_E} Не отписывайся от каналов в течение как минимум {days} дней. "
          "В противном случае, ты получишь штраф или блокировку аккаунта.")
    return text


async def show_earnings(target, tgu, u):
    await target.answer(await ref_text(u), reply_markup=ref_kb(u))
    await send_task(target, tgu.id, lang=tgu.language_code, tgu=tgu)


class GateMiddleware(BaseMiddleware):
    """До открытия меню доступны проверка подписки, согласие, помощь и служебные команды."""

    async def __call__(self, handler, event, data):
        tg = data.get("event_from_user")
        if not tg or (tg.id in ADMIN_IDS and (ADMIN_SKIP_GATE or data.get("event_router") is admin)):
            return await handler(event, data)
        if isinstance(event, Message):
            cmd = ((event.text or "").split() or [""])[0].split("@")[0]
            if (cmd.lower() in ("/start", "/e", "/n", "/support", "/refhelp", "/tickets")
                    or event.text in (HELP_MENU, "💬 Поддержка")
                    or data.get("raw_state") in SupportSt.__all_states_names__):
                return await handler(event, data)
        if isinstance(event, CallbackQuery) and (event.data or "").startswith(("gate:","help:","sup:")):
            return await handler(event, data)
        row = await fetchone("SELECT gate_ok, policy_at FROM users WHERE id=?", (tg.id,))
        if row and row["gate_ok"] and row["policy_at"]:
            return await handler(event, data)
        msg = event if isinstance(event, Message) else event.message
        if isinstance(event, CallbackQuery):
            await event.answer()
        if isinstance(msg, Message) and not await gate_show(data["bot"], tg, msg.chat.id):
            await enter_bot(msg, tg)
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
    if PARTNER is not None and command.args == "support":
        return await help_open(m, state)
    u, is_new = await get_or_create_user(m.from_user, command.args)
    if (not is_new and command.args and not u["referrer_id"] and not u["ref_paid"]
            and not u["ref_penalized"] and (u["fresh"] or (not u["gate_ok"] and not u["gate_target"]
            and not u["earned"] and not await fetchone("SELECT 1 FROM done_tasks WHERE user_id=?",(u["id"],))))):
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
    if u["gate_ok"] and u["referrer_id"] and not u["ref_paid"] and not u["ref_penalized"]:
        await try_pay_referrer(m.bot,u["id"])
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


async def cmd_reset(m: Message, state: FSMContext):
    if m.chat.type != "private" or not m.from_user:
        return
    if not await can_reset(m.from_user.id):
        logging.info("flowly-48 reset denied uid=%s", m.from_user.id)
        return await m.answer("Нет доступа к /e. Попроси администратора выдать доступ этому аккаунту.")
    await state.clear()
    u, _ = await get_or_create_user(m.from_user)
    uid = u["id"]
    # gate_n (выбор числа спонсоров) и индивидуальные настройки при сбросе НЕ трогаем
    ops = [("UPDATE users SET balance=0, earned=0, withdrawn=0, referrer_id=NULL, ref_paid=0, "
                     "ref_penalized=0, ref_paid_amount=0, cap_ok=0, cap_fail=0, cap_answer=NULL, score=NULL, score_info=NULL, ref_empty=0, policy_at=NULL, policy_prompt=NULL, profile_bonus=NULL, gate_ext_issued=NULL, ref_warned=0, gate_job_goal=0, op_read=0, gate_target=0, gate_poll_at=0, gate_until=0, gate_welcome=0, mg_shown=0, ref_recovered_cents=0, ref_due=0, ref_new_cents=0, ref_wait=0, gate_ok=0, young_told=0, fresh=1 WHERE id=?", (uid,))]
    ops.append(("DELETE FROM notices WHERE ref=? OR recipient=?",(uid,uid)))
    for table in ("user_tasks", "flyer_tasks", "tgrass_tasks", "ext_tasks", "promo_uses", "gate_items", "task_watch"):
        ops.append((f"DELETE FROM {table} WHERE user_id=?", (uid,)))
    try:
        await db.batch(ops)
    except sqlite3.Error:
        logging.exception("flowly-48 reset failed uid=%s", uid)
        return await m.answer("Сброс не выполнен. Ошибка базы данных.")
    logging.info("flowly-48 reset completed uid=%s", uid)
    await clear_gate_prompt(m.bot, uid)
    if u["policy_prompt"]:
        try:
            await m.bot.delete_message(chat_id=uid, message_id=u["policy_prompt"])
        except TelegramAPIError:
            logging.info("Старое сообщение с правилами уже недоступно для %s", uid)
    await m.answer(
        "♻️ Аккаунт сброшен. Заработок и задания обнулены, привязка к рефереру и согласие с правилами удалены.\n\n"
        "Для повторного входа отправь /start или перейди по реферальной ссылке.",
        reply_markup=kb([btn("📄 Посмотреть правила", cb="gate:rules")]))


@user.callback_query(F.data == "gate:rules")
async def preview_policy(c: CallbackQuery):
    await c.answer()
    if not c.message or c.message.chat.id != c.from_user.id:
        return
    u = await get_user(c.from_user.id)
    if u and u["gate_ok"] and not u["policy_at"]:
        return await show_policy(c.message, u)
    text = POLICY_TEXT
    if not u or not u["policy_at"]:
        text += "\n\nКнопка согласия появится после проверки подписок. Для начала отправь /start."
    await c.message.answer(text, disable_web_page_preview=True, reply_markup=policy_link_kb())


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
    await show_earnings(m, m.from_user, u)


@user.message(F.text.in_({B_TASK, "💎 Задание"}))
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
    except Exception:
        await task_notice(c.bot,c.from_user.id,text)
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
    credited=await complete_task(c.bot, c.from_user.id, t)
    await c.answer()
    if credited:
        await show_done(c, DEFAULT_TASK_REWARD, t["kind"] == "channel")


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
    if row["from_gate"] or gate_key(row["url"]) in await used_gate_links(c.from_user.id):
        return await c.answer("Это обязательная подписка")
    res = await flyer_call("check_task", {"signature": row["signature"]})
    status = res.get("result")
    if status in ("complete", "waiting"):
        reward = DEFAULT_TASK_REWARD
        cur = await run("UPDATE flyer_tasks SET status='done', day=?, task_cents=? WHERE id=? AND status='shown'",
                        (today(),cents(reward),row["id"]))
        if cur.rowcount:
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
        reward = await record_action("tgrass_tasks", row, c.from_user.id, False)
        if reward is not None:
            await try_pay_referrer(c.bot, c.from_user.id)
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
        reward = await record_action("ext_tasks", row, c.from_user.id, False)
        if reward is not None:
            await try_pay_referrer(c.bot, c.from_user.id)
            await c.answer()
            return await show_done(c, reward, row["kind"] in ("channel","folder"))
        await c.answer()
        return await send_task(c.message, c.from_user.id, edit=True, lang=lang, tgu=c.from_user)
    if state in ("no", "unsub"):
        if row["kind"] == "bot":
            txt = "❌ Ты не запустил бота, которого требует задание"
        elif row["kind"] == "folder":
            txt = "❌ Добавление папки пока не подтверждено"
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
USE_GATE_CAPTCHA = True


async def captcha_required(uid,items):
    if not USE_GATE_CAPTCHA or uid in ADMIN_IDS:
        return False
    return not (await get_user(uid))["cap_ok"]


async def inspect_gate(bot,uid,items,background=False):
    def is_mg(src,r):
        return src=="ext" and r["provider"]=="mgram"
    mg_rows=[r for src,r in items if is_mg(src,r)]
    answers=await mg_check_batch(uid,mg_rows)
    async def verify(src,r):
        if is_mg(src,r):
            result=await mg_result(r,answers.get(str(r["ext_id"])))
            return "gone" if result=="unsub" else result
        # Не отправляем индикатор «печатает» от чужого имени в фоне.
        if src=="own" and r["kind"]=="bot":
            if background:
                return "wait"
            if admin_link_only(r):
                return "link_only"
        return await gate_check_one(src,r,uid,bot)
    checks=await asyncio.gather(*(verify(src,r) for src,r in items),return_exceptions=True)
    missing=False
    for (src,r),status in zip(items,checks):
        if status=="link_only" and src=="own":
            await gate_mark(src,r,"link_only",uid)
        elif status=="ok":
            await gate_mark(src,r,"done",uid)
        elif status=="gone":
            if src=="own":
                await run("DELETE FROM gate_items WHERE user_id=? AND src='own' AND row_id=?",(uid,r["id"]))
            else:
                await gate_mark(src,r,"skip",uid)
        elif status=="no":
            missing=True
    return missing


async def check_background_gate(bot,uid):
    u=await get_user(uid)
    if not u or u["gate_ok"] or u["banned"] or not u["gate_target"]:
        return
    if MGRAM_KEY and not u["op_read"] and u["cap_ok"]:
        await import_mgram_list(uid, GATE_MAX)
    items=await limited_pending(uid,GATE_MAX)
    if await captcha_required(uid,items):
        return
    if not items:
        await run("UPDATE users SET gate_poll_at=0 WHERE id=?",(uid,))
        await finish_gate(bot,uid,True)
        return
    await inspect_gate(bot,uid,items,True)
    await finish_gate(bot,uid,True)


async def watch_task(bot,uid,src,rid):
    if src not in ("ext","tgrass"):
        return 0
    table=GATE_TABLES[src]
    row=await fetchone(f"SELECT a.* FROM {table} a JOIN task_watch w ON w.user_id=a.user_id "
        "AND w.src=? AND w.row_id=a.id JOIN users u ON u.id=a.user_id "
        "WHERE a.id=? AND a.user_id=? AND a.status='shown' AND u.banned=0 AND u.gate_ok=1",
        (src,rid,uid))
    n=0
    if row:
        result=await gate_check_one(src,row,uid,bot)
        if result=="ok":
            n=await _auto_complete(bot,uid,src,table,row,"")
        elif result!="gone":
            return 0
    await run("DELETE FROM task_watch WHERE user_id=? AND src=? AND row_id=?",(uid,src,rid))
    return n


async def auto_tasks(bot,budget=3):
    now_ts=int(time.time())
    until=time.monotonic()+budget
    await run("DELETE FROM task_watch WHERE expires<?",(now_ts,))
    rows=await fetchall("SELECT * FROM task_watch WHERE due<=? ORDER BY due,rowid LIMIT 20",(now_ts,))
    for row in rows:
        if time.monotonic()>=until:
            break
        args=(row["user_id"],row["src"],row["row_id"])
        await run("UPDATE task_watch SET due=? WHERE user_id=? AND src=? AND row_id=?",(now_ts+60,*args))
        try:
            await asyncio.wait_for(watch_task(bot,*args),max(0.1,until-time.monotonic()))
        except asyncio.TimeoutError:
            break
        except Exception:
            logging.exception("Ошибка проверки задания %s",args[1])


async def auto_checks(bot,budget=4):
    ts=int(time.time())
    end=time.monotonic()+budget
    await run("UPDATE users SET gate_poll_at=0 WHERE gate_poll_at>0 AND gate_until<?",(ts,))
    users=await fetchall("SELECT id FROM users WHERE gate_poll_at>0 AND gate_poll_at<=? AND gate_ok=0 AND banned=0 "
                         "ORDER BY gate_poll_at,id LIMIT 20",(ts,))
    for row in users:
        if time.monotonic()>=end:
            break
        uid=row["id"]
        await run("UPDATE users SET gate_poll_at=? WHERE id=?",(ts+60,uid))
        try:
            await asyncio.wait_for(check_background_gate(bot,uid),max(0.1,end-time.monotonic()))
        except asyncio.TimeoutError:
            break
        except Exception:
            logging.exception("Ошибка фоновой проверки окна %s",uid)


@user.callback_query(F.data == "gate:accept")
async def accept_policy(c: CallbackQuery, state: FSMContext):
    uid = c.from_user.id
    if not c.message or c.message.chat.id != uid:
        return await c.answer()
    cur = await run("UPDATE users SET policy_at=?, policy_prompt=NULL WHERE id=? AND gate_ok=1 "
                    "AND policy_at IS NULL AND policy_prompt=?", (now(), uid, c.message.message_id))
    if not cur.rowcount:
        return await c.answer("Эта кнопка уже неактивна. Откройте /start.")
    await c.answer()
    await state.clear()
    try:
        await c.message.delete()
    except TelegramAPIError:
        logging.info("Не удалось удалить принятые правила %s", uid)
    await enter_bot(c.message, c.from_user)


@user.callback_query(F.data == "gate:check")
async def gate_check(c: CallbackQuery):
    uid=c.from_user.id
    u, _ = await get_or_create_user(c.from_user)
    await c.answer()
    if u["gate_ok"]:
        await clear_gate_prompt(c.bot, uid, c.message)
    if u["gate_ok"] and not u["gate_welcome"] and u["policy_at"]:
        if u["referrer_id"] and not u["ref_paid"] and not u["ref_penalized"]:
            await try_pay_referrer(c.bot,uid)
        return
    if not u["gate_ok"]:
        target=await gate_limit(uid)
        if await captcha_required(uid, ()):
            return await send_captcha(c.bot,uid,c.message.chat.id)
        if MGRAM_KEY and not u["op_read"]:
            await import_mgram_list(uid, target)
        items=await limited_pending(uid,target)
        missing=await inspect_gate(c.bot,uid,items) if items else False
        remaining=await limited_pending(uid,target)
        if remaining:
            text=GATE_MISSING if missing else GATE_TEXT
            try:
                await c.message.edit_text(text,reply_markup=gate_kb(remaining))
            except TelegramBadRequest as ex:
                if "not modified" not in str(ex):
                    await show_gate_prompt(c.bot, uid, c.message.chat.id, remaining, text)
            return
        finished = await finish_gate(c.bot,uid)
        await clear_gate_prompt(c.bot, uid, c.message)
        if not finished and await gate_show(c.bot,c.from_user,c.message.chat.id):
            return
    await enter_bot(c.message,c.from_user)


# ---------- Профиль / Топ ----------
@user.message(F.text == B_PROFILE)
async def profile(m: Message, state: FSMContext):
    await state.clear()
    await get_or_create_user(m.from_user)
    await m.answer(await profile_text(m.from_user.id), reply_markup=policy_link_kb())


async def top_view(uid: int, weekly: bool = False):
    period = "За всё время"
    date_filter = ""
    dates = ()
    if weekly:
        end = datetime.fromisoformat(today()).date()
        start = end - timedelta(days=6)
        period = f"За неделю · {start:%d.%m.%Y} – {end:%d.%m.%Y}"
        date_filter = "AND created_at >= ? AND created_at < ?"
        dates = (start.isoformat(), (end + timedelta(days=1)).isoformat())

    # Один и тот же набор регистраций для лидеров, личного счёта и места.
    rows = await fetchall(
        f"""
        WITH counts AS (
            SELECT referrer_id AS id, COUNT(*) AS cnt FROM users
            WHERE referrer_id IS NOT NULL {date_filter}
            GROUP BY referrer_id
        ), mine AS (
            SELECT COALESCE((SELECT cnt FROM counts WHERE id=?), 0) AS cnt
        ), leaders AS (
            SELECT * FROM counts ORDER BY cnt DESC, id LIMIT 5
        )
        SELECT l.cnt, u.full_name AS name, m.cnt AS personal,
               1 + (SELECT COUNT(*) FROM counts WHERE cnt > m.cnt) AS place
        FROM mine m LEFT JOIN leaders l ON 1 LEFT JOIN users u ON u.id=l.id
        ORDER BY l.cnt DESC, l.id
        """, (*dates, uid))
    lines = [f"{TROPHY} <b>Топ 5 по приглашениям:</b>", f"<i>{period}</i>\n"]
    for i, r in enumerate(rows):
        if r["cnt"] is None:
            lines.append("За этот период пока нет приглашений.")
            break
        lines.append(f"{MEDALS[i]} {esc(r['name'])} — рефералов: {r['cnt']}")
    mine = rows[0]["personal"]
    if mine:
        lines.append(f"\n{TROPHY} Ты на {rows[0]['place']} месте! Рефералов: {mine}")
    else:
        lines.append(f"\n{TROPHY} Ты пока вне рейтинга. Рефералов: 0")
    markup = kb([
        btn("📅 За неделю", cb="top:week", style="primary" if weekly else None),
        btn("🏆 За всё время", cb="top:all", style=None if weekly else "primary"),
    ])
    return "\n".join(lines), markup


@user.message(F.text == B_TOP)
async def top(m: Message, state: FSMContext):
    await state.clear()
    await get_or_create_user(m.from_user)
    text, markup = await top_view(m.from_user.id)
    await m.answer(text, reply_markup=markup)


@user.callback_query(F.data.in_({"top:week", "top:all"}))
async def top_period(c: CallbackQuery):
    await c.answer()
    await edit(c, *await top_view(c.from_user.id, weekly=c.data == "top:week"))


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
    return kb([btn("🔄 Обновить", cb=f"wrefresh:{wid}", style="primary"),
               btn("📊 Отчёт в личке", cb=f"winfo:{wid}")],
              [btn("Выплатил ✅", cb=f"wp:{wid}", style="success")],
              [btn("Отменить с вычетом штрафов", cb=f"wcancel:keep:{wid}", style="danger")],
              [btn("Отменить и снять штрафы", cb=f"wcancel:waive:{wid}", style="danger")])


# Все итоги группы относятся только к прямым приглашённым.
TEAM_ACTIONS = """
    SELECT user_id, 'own' AS src,from_gate,penalized FROM user_tasks WHERE status='done'
    UNION ALL SELECT user_id,'flyer',from_gate,penalized FROM flyer_tasks WHERE status='done'
    UNION ALL SELECT user_id,'tgrass',from_gate,penalized FROM tgrass_tasks WHERE status='done'
    UNION ALL SELECT user_id,provider,from_gate,
        CASE WHEN mg_payout='refunded' THEN 1 ELSE penalized END
        FROM ext_tasks WHERE status='done' AND provider!='test'
"""


async def team_totals(uid):
    return await fetchone(f"""
        WITH actions AS ({TEAM_ACTIONS})
        SELECT COUNT(DISTINCT u.id) invited,
          COUNT(DISTINCT CASE WHEN u.ref_paid=1 AND u.ref_penalized=0 THEN u.id END) credited,
          COUNT(DISTINCT CASE WHEN u.ref_wait=1 AND u.ref_penalized=0 AND u.ref_paid=0 THEN u.id END) waiting,
          COUNT(DISTINCT CASE WHEN a.from_gate=1 AND a.penalized=0 THEN u.id END) people,
          COUNT(DISTINCT CASE WHEN a.from_gate=0 AND a.penalized=0 THEN u.id END) workers,
          COUNT(a.user_id) completed,
          COUNT(CASE WHEN a.from_gate=0 THEN 1 END) all_jobs,
          COUNT(CASE WHEN a.from_gate=0 AND a.src!='own' THEN 1 END) all_external,
          COUNT(CASE WHEN a.penalized=1 THEN 1 END) lost,
          COUNT(CASE WHEN a.from_gate=1 AND a.penalized=0 THEN 1 END) gate,
          COUNT(CASE WHEN a.from_gate=1 AND a.penalized=0 AND a.src!='own' THEN 1 END) gate_ext,
          COUNT(CASE WHEN a.from_gate=0 AND a.penalized=0 THEN 1 END) jobs,
          COUNT(CASE WHEN a.from_gate=0 AND a.penalized=0 AND a.src!='own' THEN 1 END) jobs_ext
        FROM users u LEFT JOIN actions a ON a.user_id=u.id WHERE u.referrer_id=?""",(uid,))


async def team_report(uid, admin_view=False, include_costs=True):
    if not await fetchone("SELECT 1 FROM users WHERE referrer_id=? LIMIT 1",(uid,)):
        return "👥 Приглашено: 0 · заданий пока нет."
    a=await team_totals(uid)
    lines = [f"👥 <b>Приглашено: {a['invited']}</b> · бонусов: {a['credited']} · ожидают: {a['waiting']}",
             f"Всего действий: {a['completed']} · отменено: {a['lost']} · в зачёте: {a['completed']-a['lost']}",
             f"📌 При входе · {a['people']} чел. · зачтено {a['gate']} (интеграции {a['gate_ext']}, свои {a['gate']-a['gate_ext']})",
             f"💎 После входа выполнено заданий: {a['all_jobs']} · из них от интеграций {a['all_external']}",
             f"Зачтено {a['jobs']} у {a['workers']} чел. (интеграции {a['jobs_ext']}, свои {a['jobs']-a['jobs_ext']})"]
    if not admin_view:
        return "\n".join(lines)
    by_src = await fetchall(f"""
        SELECT a.src, SUM(a.from_gate=1) gates, SUM(a.from_gate=0) jobs
        FROM ({TEAM_ACTIONS}) a JOIN users u ON a.user_id=u.id
        WHERE u.referrer_id=? AND a.penalized=0 AND a.src!='own'
        GROUP BY a.src ORDER BY COUNT(*) DESC,a.src""",(uid,))
    lines.append(f"\n<b>Зачтено от интеграций: {a['gate_ext']+a['jobs_ext']}</b> · при входе / задания")
    names = {**EXT_NAMES, "flyer":"Flyer","tgrass":"TGrass","mgram":"MGram","piarflow":"PiarFlow"}
    lines.extend(f"{esc(names.get(r['src'],r['src']))}: {r['gates']} / {r['jobs']}" for r in by_src)
    if not include_costs:
        return "\n".join(lines)
    lines.append(await mg_summary(uid,referrals=True))
    money = await fetchone(f"""
        SELECT COALESCE(SUM(CASE WHEN d.penalized=0 THEN d.net_units ELSE 0 END),0) net,
               COALESCE(SUM(d.task_cents),0) jobs, COALESCE(SUM(d.recovered_cents),0) recovered
        FROM ({FINANCE_ROWS}) d JOIN users u ON u.id=d.user_id
        WHERE u.referrer_id=?""",(uid,))
    bonus = await fetchone("SELECT COALESCE(SUM(ref_new_cents),0) issued, "
                           "COALESCE(SUM(ref_recovered_cents),0) recovered FROM users WHERE referrer_id=?",(uid,))
    fines = await fetchone("SELECT COUNT(*) n,COALESCE(SUM(amount),0) amount FROM penalty_log "
                           "WHERE user_id=? AND reason='ref' AND waived_wid IS NULL",(uid,))
    cost,_=await pricing()
    recovered=money["recovered"]+bonus["recovered"]
    grants=500*(await fetchone("SELECT COUNT(*) n FROM tickets WHERE status='approved' AND owner=?",(uid,)))["n"]
    owed=money["jobs"]+bonus["issued"]+grants-recovered
    margin=money["net"]-cost*owed
    lines += ["\n<b>Оценка по учтённым действиям рефералов</b>",
              f"Оценка после комиссий: {money['net']/10000:.2f} ₽",
              f"Компенсации: {fmt(grants/100)} ⭐",
              f"Начислено за задания: {fmt(money['jobs']/100)} ⭐ · бонусы: {fmt(bonus['issued']/100)} ⭐",
              f"Штрафы пригласившего за рефералов: {fines['n']} на {fmt(fines['amount'])} ⭐",
              f"Возмещено из наград обеих сторон: {fmt(recovered/100)} ⭐",
              f"Расход: {cost*owed/10000:.2f} ₽ · <b>остаток: {margin/10000:+.2f} ₽</b>",
              "<i>Без промокодов, ручных начислений и прочих расходов. Долг не считается доходом.</i>"]
    return "\n".join(lines)


def penalty_start(conn, w):
    if w["penalty_start"] is not None:
        return w["penalty_start"]
    return conn.execute("SELECT COALESCE(MAX(id),0) FROM penalty_log WHERE created_at<? OR ? IS NULL",
                        (w["created_at"], w["created_at"])).fetchone()[0]


def withdrawal_stats(conn, w):
    """Границы по ID разделяют события даже в одну секунду. Старые заявки имеют только дату."""
    return conn.execute("""
        SELECT COUNT(DISTINCT CASE WHEN reason='ref' OR inviter_id=:uid AND reason='gate'
                                   THEN source_uid END) lost,
               COUNT(CASE WHEN user_id=:uid AND reason!='ref' THEN 1 END) personal,
               COUNT(CASE WHEN user_id=:uid THEN 1 END) fines,
               COALESCE(SUM(CASE WHEN user_id=:uid THEN amount END),0) gross,
               COALESCE(SUM(CASE WHEN user_id=:uid AND waived_wid IS NULL THEN amount END),0) active,
               COUNT(CASE WHEN user_id=:uid AND waived_wid IS NULL THEN 1 END) active_count,
               COALESCE(MAX(id),0) last_id
        FROM penalty_log
        WHERE (user_id=:uid OR (inviter_id=:uid AND reason='gate'))
          AND id>:start
          AND (:end IS NULL OR id<=:end)
        """, dict(uid=w["user_id"], start=penalty_start(conn, w), end=w["penalty_end"])).fetchone()


def withdrawal_summary(w, u):
    if w["status"] != "pending" and w["penalty_end"] is None:
        return ""
    s = withdrawal_stats(db._need(), w)
    lines = [f"🕒 Подана {w['created_at']} · {fmt(w['amount'])} ⭐"]
    if w["closed_at"]:
        lines.append(f"Решение принято {w['closed_at']}")
    elif w["created_at"]:
        due = datetime.fromisoformat(w["created_at"]) + timedelta(hours=24)
        lines.append(f"Срок обработки до {due:%Y-%m-%d %H:%M} (24 ч)")
    lines += ["<b>С момента подачи заявки</b>",
              f"Отписались от спонсоров: {s['lost']} реф. · своих отписок: {s['personal']}",
              f"Штрафы заявителя: {s['fines']} на {fmt(s['gross'])} ⭐"]
    if w["status"] == "pending":
        lines += [f"Из них в силе: {fmt(s['active'])} ⭐ · уже учтены в балансе",
                  f"Баланс сейчас: {fmt(u['balance'])} ⭐",
                  f"После отмены с вычетом: {fmt(u['balance']+w['amount'])} ⭐",
                  f"После отмены со снятием штрафов: {fmt(u['balance']+w['amount']+s['active'])} ⭐"]
    elif w["status"] == "refunded":
        lines.append(f"Возвращено за заявку: {fmt(w['amount'])} ⭐ · снято штрафов: {fmt(w['waived_amount'])} ⭐")
    return "\n".join(lines)


REMINDER_SECONDS = 5 * 3600


async def remove_withdrawal_posts(bot, wid, fallback, reminders_only=False):
    posts = await fetchall("SELECT chat_id,msg_id FROM withdrawal_posts WHERE wid=? "
                          "AND (?=0 OR is_reminder=1)", (wid,int(reminders_only)))
    for p in posts:
        addr = dict(chat_id=p["chat_id"],message_id=p["msg_id"])
        try:
            await bot.delete_message(**addr)
        except Exception:
            try:
                await bot.edit_message_text(**addr,text=fallback,reply_markup=None)
            except Exception:
                logging.warning("Не удалось убрать сообщение по заявке %s",wid)
                continue
        await run("DELETE FROM withdrawal_posts WHERE wid=? AND chat_id=? AND msg_id=?",
                  (wid,p["chat_id"],p["msg_id"]))


async def pending_reminders(bot, at=None, limit=12):
    """Отсчёт от создания. После простоя — только одно актуальное напоминание."""
    ts = int(time.time()) if at is None else int(at)
    items = await fetchall("""
        SELECT id,user_id,created_at,amount,reminder_slot FROM withdrawals
        WHERE status='pending' AND created_at IS NOT NULL
          AND CAST(strftime('%s',created_at,'utc') AS INTEGER)+(?*(1+reminder_slot))<=?
        ORDER BY reminder_slot,created_at,id LIMIT ?""",(REMINDER_SECONDS,ts,limit))
    sent=0
    deadline=time.monotonic()+3
    for w in items:
        if time.monotonic()>deadline:
            break
        wid=w["id"]
        try:
            elapsed=ts-int(datetime.strptime(w["created_at"],"%Y-%m-%d %H:%M:%S").timestamp())
            slot=elapsed//REMINDER_SECONDS
            if slot<=w["reminder_slot"]:
                continue
            text=(f"⏰ <b>Заявка #{wid} ещё не выплачена</b>\n"
                  f"Прошло {elapsed//3600} ч · сумма {fmt(w['amount'])} ⭐\n"
                  "Перед переводом проверьте текущий статус.")
            msg=await bot.send_message(tg_chat(WD_REQUEST_CHANNEL),text,
                     reply_markup=kb([btn("Проверить заявку",cb=f"winfo:{wid}")]))
            await db.batch([
                ("UPDATE withdrawals SET reminder_slot=? WHERE id=? AND status='pending' AND reminder_slot<?",
                 (slot,wid,slot)),
                ("INSERT OR IGNORE INTO withdrawal_posts(wid,chat_id,msg_id,is_reminder) VALUES(?,?,?,1)",
                 (wid,msg.chat.id,msg.message_id))])
            sent+=1
        except Exception:
            logging.exception("Ошибка напоминания по заявке %s",wid)
    return sent


async def update_post(bot, wid, text, skip=None):
    posts = await fetchall("SELECT chat_id,msg_id FROM withdrawal_posts WHERE wid=?", (wid,))
    for post in posts:
        if skip==(post["chat_id"],post["msg_id"]):
            continue
        try:
            await bot.edit_message_text(text=text,chat_id=post["chat_id"],message_id=post["msg_id"],reply_markup=None)
        except Exception:
            logging.warning("Не удалось обновить сообщение заявки %s",wid)


async def send_request(bot, chat, wid, text):
    sent = await bot.send_message(chat,text,reply_markup=wd_admin_kb(wid))
    await run("INSERT OR IGNORE INTO withdrawal_posts(wid,chat_id,msg_id) VALUES(?,?,?)",
              (wid,sent.chat.id,sent.message_id))


async def wd_admin_text(w, status: str = "", private=False) -> str:
    u = await get_user(w["user_id"])
    uname = f"@{u['username']}" if u["username"] else "—"
    if not status:
        status = {"refunded": "↩️ Отменена с возвратом. Не выплачивать.", "cancelled":"⛔️ Автоотмена из-за штрафа. Не выплачивать.",
                  "paid":"✅ Выплачено","rejected":"❌ Отклонена вручную"}.get(w["status"],"⏳ Ожидает решения")
    if w["status"]=="cancelled" and w["penalty_id"]:
        journal = await fetchone("SELECT * FROM penalty_log WHERE id=?",(w["penalty_id"],))
        if journal:
            status += (f"\nИз резерва за эту заявку: {fmt(w['amount'])} ⭐."
                       f"\nОбщий возврат: {fmt(journal['refund'])} ⭐ · штраф: {fmt(journal['amount'])} ⭐"
                       f" · баланс после операции: {fmt(journal['after_balance'])} ⭐")
    text = (f"📥 <b>Заявка на вывод #{w['id']}</b> · {esc(w['gift'])}\n"
            f"<b>{status}</b>\nПользователь: {esc(u['full_name'])} ({esc(uname)})\n"
            f"ID: <code>{u['id']}</code> · получатель: {esc(w['recipient'])}\n"
            f"{withdrawal_summary(w, u)}\n\n{await team_report(u['id'],True,private)}")
    return text



@user.callback_query(F.data == "wd_yes", WdSt.confirm)
async def wd_yes(c: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    idx, recipient = data.get("gift"), data.get("recipient")
    if idx is None or not recipient:
        await state.clear()
        return await c.answer("Сессия устарела, начни заново", show_alert=True)
    amt = GIFTS[idx][0]
    reserved,cur = await db.batch([
        ("UPDATE users SET balance=ROUND(balance-?,8) WHERE id=? AND ROUND(balance,8)>=?",
         (amt,c.from_user.id,amt)),
        ("INSERT INTO withdrawals(user_id,recipient,amount,gift,created_at,penalty_start) "
         "SELECT ?,?,?,?,?,(SELECT COALESCE(MAX(id),0) FROM penalty_log) WHERE changes()=1",
         (c.from_user.id,recipient,amt,gift_label(idx),now()))])
    if not reserved.rowcount:
        await state.clear()
        return await c.answer("❌ Недостаточно звёзд",show_alert=True)
    wid = cur.lastrowid
    await state.clear()
    receipt=f"<b>Заявка на вывод #{wid}</b>\n{gift_label(idx)}\nЗаявка будет обработана в течение 24 часов."
    try:
        await c.message.edit_text(receipt,reply_markup=kb([btn("◀️ Назад",cb="wd_menu",style="primary")]))
    except Exception:
        await notify_referrer(c.bot,c.from_user.id,receipt)
    try:
        await c.answer()
    except Exception:
        logging.warning("Не удалось закрыть уведомление заявки %s",wid)
    w = await fetchone("SELECT * FROM withdrawals WHERE id=?", (wid,))
    text = await wd_admin_text(w)
    try:
        await send_request(c.bot,tg_chat(WD_REQUEST_CHANNEL),wid,text)
    except Exception as ex:
        # канал недоступен — чтобы заявка не потерялась, шлём админам
        logging.warning("withdraw channel failed: %s", ex)
        for aid in ADMIN_IDS:
            try:
                await send_request(c.bot,aid,wid,text)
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


# Заявка на компенсацию — отдельное, явно подтверждаемое решение администратора.
class HelpSt(StatesGroup):
    ask = State()
    admin_reply = State()
    user_reply = State()


HELP_LINK = (f"https://t.me/{BOT_USERNAME}?start=support" if PARTNER is not None
             else "https://t.me/FlowlyStars?direct")



def help_button(rid):
    return kb([btn("Оспорить начисление",cb=f"help:new:{rid}",style="primary")],
              [btn("Написать в поддержку",url=HELP_LINK)])


async def help_list(uid,page=0):
    rows = await fetchall("SELECT r.id,r.username,r.full_name,r.ref_paid_amount,t.id tid,t.status FROM users r "
        "LEFT JOIN tickets t ON t.owner=? AND t.ref_id=r.id WHERE r.referrer_id=? AND r.gate_ok=1 "
        "ORDER BY r.id DESC LIMIT 9 OFFSET ?",(uid,uid,page*8))
    actions=[]
    for r in rows[:8]:
        label = ("@"+r["username"] if r["username"] else r["full_name"] or str(r["id"]))[:32]
        if r["tid"]:
            state={"open":"на рассмотрении","approved":"принято","rejected":"отклонено"}[r["status"]]
            actions.append([btn(f"#{r['tid']} · {label} · {state}",cb=f"help:view:{r['tid']}")])
        else:
            actions.append([btn(f"{label} · {fmt(r['ref_paid_amount'] or 0)} ⭐",cb=f"help:new:{r['id']}")])
    nav=[]
    if page: nav.append(btn("Назад",cb=f"help:list:{page-1}"))
    if len(rows)>8: nav.append(btn("Далее",cb=f"help:list:{page+1}"))
    if nav: actions.append(nav)
    actions.append([btn("Другой вопрос",url=HELP_LINK)])
    return ("💬 <b>Поддержка</b>\nВыбери реферала, чтобы проверить бонус или открыть переписку. "
            "Можно запросить компенсацию 5 ⭐. Её начисляет администратор после рассмотрения.",kb(*actions))


async def ticket_view(tid,staff=False):
    t=await fetchone("SELECT * FROM tickets WHERE id=?",(tid,))
    owner,ref=await get_user(t["owner"]),await get_user(t["ref_id"])
    status={"open":"на рассмотрении","approved":"принято · +5 ⭐","rejected":"отклонено"}[t["status"]]
    lines=[f"💬 <b>Тикет #{tid} · {status}</b>",f"Компенсация: 5 ⭐ · {t['created_at']}",
           f"Реферал: {uref(ref) if ref else t['ref_id']} · начислено при обращении {fmt(t['original'])} ⭐"]
    if staff:
        cost,_=await pricing()
        lines += [f"Заявитель: {uref(owner) if owner else '—'} · <code>{t['owner']}</code>",
                  f"ID реферала: <code>{t['ref_id']}</code>"]
        if ref:
            a = await activity(ref["id"])
            net = await gate_revenue(ref["id"])
            lines.append(f"При входе: {a['ext']} от интеграций, {a['own']} своих · заданий {a['tasks']}\n"
                         f"Бонус сейчас: {fmt(ref['ref_paid_amount'] or 0)} ⭐ · отписка: {'да' if ref['ref_penalized'] else 'нет'}\n"
                         f"Подписки после комиссии: {net/10000:.4f} ₽.")
        lines.append(await team_report(t["owner"],True))
        lines.append(f"Ручная компенсация стоит {5*cost/100:.2f} ₽ и может привести к убытку.")
    lines.append("<b>Переписка · последние сообщения</b>")
    history=await fetchall("SELECT * FROM ticket_messages WHERE ticket_id=? ORDER BY id DESC LIMIT 5",(tid,))
    room=3750-len("\n".join(lines))
    recent=[]
    for item in history:
        line=("Админ" if item["staff"] else "Автор")+": "+esc(item["body"])
        if len(line)>room: break
        room-=len(line)+1
        recent.insert(0,line)
    lines+=recent
    buttons=[]
    if t["status"]=="open":
        if staff:
            buttons += [[btn("Принять · +5 ⭐",cb=f"case:ask:{tid}",style="success"),
                         btn("Отклонить",cb=f"case:deny:{tid}",style="danger")],
                        [btn("Связаться",cb=f"case:reply:{tid}",style="primary")]]
        else:
            buttons.append([btn("Дополнить обращение",cb=f"help:reply:{tid}")])
    buttons.append([btn("К списку",cb="case:list:0" if staff else "help:list:0")])
    return "\n".join(lines),kb(*buttons)


async def send_case(bot,tid,staff):
    row=await fetchone("SELECT owner FROM tickets WHERE id=?",(tid,))
    text,markup=await ticket_view(tid,staff)
    for chat in ADMIN_IDS if staff else [row["owner"]]:
        try:
            await bot.send_message(chat,text,reply_markup=markup)
        except Exception:
            logging.warning("Не доставлено уведомление тикета %s",tid)


class SupportSt(StatesGroup):
    question = State()
    details = State()
    reply = State()


SUPPORT_TOPICS = {
    "payment": ("$ Оплата и возврат", "5992430854909989581"),
    "idea": ("Что добавить", "5884479287171485878"),
    "other": ("Другой вопрос", "5994297722574737553"),
}
SUPPORT_FALLBACK = {
    "5992430854909989581": "$ Оплата и возврат",
    "5884479287171485878": "🎁 Что добавить",
    "5994297722574737553": "💬 Другой вопрос",
}
SUP_CHAT = pe("5789724345752358924", "💬")
SUP_TIME = pe("5983150113483134607", "⏰")
SUP_PEN = pe("6039779802741739617", "✏️")
SUP_FAST = pe("5884428842780594914", "⚡")


async def support_answer(m, text, markup=None):
    try:
        await m.answer(text, reply_markup=markup)
    except TelegramBadRequest:
        # Telegram может ограничить премиум-эмодзи для бота.
        if markup:
            markup = kb(*[[b.model_copy(update={
                "icon_custom_emoji_id": None,
                "text": SUPPORT_FALLBACK.get(b.icon_custom_emoji_id, b.text),
            }) for b in row] for row in markup.inline_keyboard])
        await m.answer(re.sub(r"</?tg-emoji[^>]*>", "", text), reply_markup=markup)


@user.message(Command("support"))
@user.message(F.text.in_({HELP_MENU, "💬 Поддержка"}))
async def help_open(m: Message, state: FSMContext):
    await state.clear()
    if m.chat.type != "private":
        return await m.answer("Открой /support в личном чате с ботом.")
    rows = [[InlineKeyboardButton(text=label, icon_custom_emoji_id=icon,
                                  callback_data=f"sup:topic:{key}", style="primary")]
            for key, (label, icon) in SUPPORT_TOPICS.items()]
    await support_answer(m, f"{SUP_CHAT} <b>Поддержка</b>\n\n"
        f"{SUP_TIME} Операторы на связи: 12:00–22:00 МСК\n"
        f"{SUP_FAST} Отвечаем в среднем за 5–10 минут\n\n"
        "Выберите, с чем нужна помощь, — сразу покажем статус заказа или передадим вопрос оператору.", kb(*rows))


@user.message(Command("refhelp"))
async def referral_help(m: Message, state: FSMContext):
    await state.clear()
    if m.chat.type == "private":
        text, markup = await help_list(m.from_user.id)
        await m.answer(text, reply_markup=markup)


def support_part(m):
    body = (m.text or m.caption or "").strip()
    if m.photo:
        return [body, "photo", m.photo[-1].file_id]
    if m.document and (m.document.mime_type or "").startswith("image/"):
        return [body, "document", m.document.file_id]
    if m.text and body:
        return [body, None, None]
    return None


async def send_support_summary(bot, chat, title, markup, posts):
    """Отправляем вопрос, уточнение и кнопки вместе, если позволяет лимит Telegram."""
    lines = [title]
    files = []
    for label, post in zip(("Вопрос", "Подробности"), posts):
        body, kind, file_id = json.loads(post["content"])
        if kind:
            files.append((kind, file_id))
        lines.append(f"<b>{label}</b>\n{html.escape(body) if body else '📎 Скриншот'}")
    text = "\n\n".join(lines)
    if len(text.encode("utf-16-le")) // 2 > (1024 if files else 4096) or len(files) > 1:
        return False
    if files:
        kind, file_id = files[0]
        send = bot.send_photo if kind == "photo" else bot.send_document
        await send(chat, file_id, caption=text, reply_markup=markup)
    else:
        await bot.send_message(chat, text, reply_markup=markup)
    return True


async def deliver_support(bot, chat, ticket, staff, posts, *, initial=False):
    tid = ticket["id"]
    topic = SUPPORT_TOPICS[ticket["topic"]][0]
    label = "Связаться с автором" if staff else "Ответить оператору"
    rows = [[btn(label, cb=f"sup:reply:{tid}", style="primary")]]
    if staff:
        rows.append([btn("Закрыть обращение", cb=f"sup:close:{tid}", style="danger")])
    title = f"💬 <b>Обращение #{tid} · {topic}</b>\n{ticket['created_at']}"
    if staff:
        title += f"\nАвтор: <code>{ticket['owner']}</code>"
    markup = kb(*rows) if ticket["active"] else None
    if initial and staff and len(posts) == 2:
        try:
            if await send_support_summary(bot, chat, title, markup, posts):
                return
        except TelegramBadRequest:
            logging.warning("Не удалось объединить сообщения обращения %s", tid)
    await bot.send_message(chat, title, reply_markup=markup)
    for post in posts:
        body, kind, file_id = json.loads(post["content"])
        name = "Оператор" if post["staff"] else "Автор"
        if body:
            for start in range(0, len(body), 3500):
                await bot.send_message(chat, f"{name}: {body[start:start+3500]}", parse_mode=None)
        if kind == "photo":
            await bot.send_photo(chat, file_id)
        elif kind == "document":
            await bot.send_document(chat, file_id)


async def notify_support(bot, tid, staff, first_id, *, initial=False):
    ticket = await fetchone("SELECT * FROM support_cases WHERE id=?", (tid,))
    posts = await fetchall("SELECT * FROM support_posts WHERE ticket=? AND id>=? ORDER BY id", (tid, first_id))
    for chat in ADMIN_IDS if staff else [ticket["owner"]]:
        try:
            await deliver_support(bot, chat, ticket, staff, posts, initial=initial)
        except TelegramAPIError:
            logging.warning("Не доставлено обращение %s, доступно в списке", tid)


async def support_inbox(uid, staff, page):
    where = "active=1" if staff else "owner=?"
    args = () if staff else (uid,)
    cases = await fetchall(f"SELECT * FROM support_cases WHERE {where} ORDER BY id DESC LIMIT 9 OFFSET ?",
                           (*args, page * 8))
    rows = []
    for t in cases[:8]:
        status = "🟢" if t["active"] else "✅"
        rows.append([btn(f"{status} #{t['id']} · {SUPPORT_TOPICS[t['topic']][0]}", cb=f"sup:view:{t['id']}")])
    nav = []
    if page:
        nav.append(btn("Назад", cb=f"sup:list:{page-1}"))
    if len(cases) > 8:
        nav.append(btn("Далее", cb=f"sup:list:{page+1}"))
    if nav:
        rows.append(nav)
    if staff:
        rows.append(A_BACK)
    return ("💬 Обращения" if cases else "Обращений пока нет."), kb(*rows) if rows else None


@user.message(Command("tickets"))
async def support_history(m: Message, state: FSMContext):
    await state.clear()
    if m.chat.type == "private":
        uid = m.from_user.id
        text, markup = await support_inbox(uid, uid in ADMIN_IDS, 0)
        await m.answer(text, reply_markup=markup)


@user.callback_query(F.data.startswith("sup:"))
async def support_click(c: CallbackQuery, state: FSMContext):
    if c.message.chat.type != "private":
        return await c.answer("Откройте личный чат")
    uid = c.from_user.id
    staff = uid in ADMIN_IDS
    _, action, arg = c.data.split(":")
    await state.clear()
    if action == "topic" and arg in SUPPORT_TOPICS:
        await state.set_state(SupportSt.question)
        await state.update_data(topic=arg)
        await c.answer()
        if arg == "payment":
            order = await fetchone("SELECT id,status FROM withdrawals WHERE user_id=? ORDER BY id DESC LIMIT 1", (uid,))
            if order:
                statuses = {"pending": "на рассмотрении", "paid": "выполнена",
                            "rejected": "отклонена", "cancelled": "отменена", "refunded": "отменена с возвратом"}
                status = statuses.get(order["status"], "уточняется")
                await c.message.answer(f"Заявка на вывод #{order['id']} — {status}.")
        return await support_answer(c.message, f"{SUP_PEN} <b>Опишите вопрос</b>\n\n"
            "Напишите одним сообщением, что случилось. Можно сразу приложить скриншот — "
            "оператор увидит всё целиком и ответит без лишних уточнений.")
    if not arg.isdigit():
        return await c.answer("Недоступно")
    tid = int(arg)
    if action == "list":
        await c.answer()
        return await edit(c, *await support_inbox(uid, staff, tid))
    t = await fetchone("SELECT * FROM support_cases WHERE id=?", (tid,))
    if not t or (not staff and t["owner"] != uid):
        return await c.answer("Обращение недоступно")
    if action == "view":
        await c.answer()
        posts = await fetchall("SELECT * FROM support_posts WHERE ticket=? ORDER BY id DESC LIMIT 8", (tid,))
        return await deliver_support(c.bot, uid, t, staff, reversed(posts))
    if not t["active"]:
        return await c.answer("Обращение закрыто")
    if action == "close" and staff:
        await run("UPDATE support_cases SET active=0 WHERE id=?", (tid,))
        await c.answer("Обращение закрыто")
        await c.message.edit_reply_markup(reply_markup=None)
        return await c.bot.send_message(t["owner"], f"✅ Обращение #{tid} закрыто.")
    if action == "reply":
        await state.set_state(SupportSt.reply)
        await state.update_data(tid=tid)
        await c.answer()
        return await c.message.answer(f"Напишите ответ по обращению #{tid}. Можно приложить скриншот.")
    await c.answer("Недоступно")


@user.message(SupportSt.question)
@user.message(SupportSt.details)
@user.message(SupportSt.reply)
async def support_input(m: Message, state: FSMContext):
    if m.chat.type != "private":
        return
    part = support_part(m)
    if not part:
        return await m.answer("Отправьте текст или скриншот.")
    data = await state.get_data()
    phase = await state.get_state()
    uid = m.from_user.id
    content = json.dumps(part, ensure_ascii=False)
    if phase == SupportSt.question.state:
        await state.update_data(question=content)
        await state.set_state(SupportSt.details)
        return await support_answer(m, f"{SUP_PEN} Расскажите чуть подробнее — так оператор сможет ответить сразу, без уточнений.")
    if phase == SupportSt.details.state:
        ticket, first, _ = await db.batch([
            ("INSERT INTO support_cases(owner,topic,created_at) VALUES(?,?,?)", (uid, data["topic"], now())),
            ("INSERT INTO support_posts(ticket,staff,content) VALUES(last_insert_rowid(),0,?)", (data["question"],)),
            ("INSERT INTO support_posts(ticket,staff,content) SELECT ticket,0,? FROM support_posts "
             "WHERE id=last_insert_rowid()", (content,))])
        tid = ticket.lastrowid
        await state.clear()
        await notify_support(m.bot, tid, True, first.lastrowid, initial=True)
        await support_answer(m, f"{SUP_CHAT} <b>Обращение #{tid} принято</b>\n\n"
            f"{SUP_TIME} Сейчас очень много обращений, поэтому ответ займёт больше времени, чем обычно. "
            "Ваше уже сохранено и дойдёт до оператора.\n\nСоздавать новое не нужно.")
        return
    tid = data["tid"]
    staff = uid in ADMIN_IDS
    post = await run("INSERT INTO support_posts(ticket,staff,content) SELECT id,?,? FROM support_cases "
                     "WHERE id=? AND active=1 AND (owner=? OR ?=1)", (int(staff),content,tid,uid,int(staff)))
    await state.clear()
    if not post.rowcount:
        return await m.answer("Обращение закрыто или недоступно.")
    await notify_support(m.bot, tid, not staff, post.lastrowid)
    await m.answer(f"Ответ сохранён в обращении #{tid}.")


@user.callback_query(F.data.startswith("help:"))
async def help_click(c: CallbackQuery,state:FSMContext):
    if c.message.chat.type!="private": return await c.answer("Открой личный чат")
    _,cmd,value=c.data.split(":")
    uid,num=c.from_user.id,int(value)
    await state.clear()
    if cmd=="list":
        text,markup=await help_list(uid,max(0,num))
    elif cmd=="new":
        r=await get_user(num)
        if not r or r["referrer_id"]!=uid or not r["gate_ok"]:
            return await c.answer("Реферал не найден",show_alert=True)
        existing=await fetchone("SELECT id FROM tickets WHERE owner=? AND ref_id=?",(uid,num))
        if existing:
            text,markup=await ticket_view(existing["id"])
        else:
            await state.set_state(HelpSt.ask)
            await state.update_data(ref_id=num)
            await c.answer()
            return await c.message.answer(f"Реферал {uref(r)}. Опиши ошибку одним сообщением до 400 знаков. "
                "Сообщение создаст запрос на компенсацию 5 ⭐. Решение принимает администратор.",
                reply_markup=kb([btn("Отмена",cb="help:list:0")]))
    else:
        t=await fetchone("SELECT * FROM tickets WHERE id=? AND owner=?",(num,uid))
        if not t: return await c.answer("Обращение не найдено")
        if cmd=="reply" and t["status"]=="open":
            await state.set_state(HelpSt.user_reply)
            await state.update_data(tid=num)
            await c.answer()
            return await c.message.answer(f"Напиши ответ по тикету #{num} до 400 знаков.",
                                         reply_markup=kb([btn("Отмена",cb="help:list:0")]))
        text,markup=await ticket_view(num)
    await edit(c,text,markup)
    await c.answer()


def case_body(m):
    body=(m.text or "").strip()
    return body if 1<=len(body)<=400 and len(esc(body))<=800 else None


@user.message(HelpSt.ask,F.text)
async def ticket_create(m:Message,state:FSMContext):
    body=case_body(m)
    if not body: return await m.answer("Сократи сообщение до 400 знаков.")
    uid=m.from_user.id
    rid=(await state.get_data()).get("ref_id")
    cur,_=await db.batch([
        ("INSERT OR IGNORE INTO tickets(owner,ref_id,original,created_at) "
         "SELECT ?,id,COALESCE(ref_paid_amount,0),? FROM users WHERE id=? AND referrer_id=? AND gate_ok=1",
         (uid,now(),rid,uid)),
        ("INSERT INTO ticket_messages(ticket_id,staff,body) SELECT last_insert_rowid(),0,? WHERE changes()=1",(body,))])
    await state.clear()
    if not cur.rowcount: return await m.answer("Повторная заявка не создана. Проверь /refhelp.")
    await m.answer(f"✅ Тикет #{cur.lastrowid} принят на рассмотрение. Статус доступен в /refhelp.")
    await send_case(m.bot,cur.lastrowid,True)


async def ticket_message(m,state,staff):
    body=case_body(m)
    if not body: return await m.answer("Сократи сообщение до 400 знаков.")
    tid=(await state.get_data()).get("tid")
    cur=await run("INSERT INTO ticket_messages(ticket_id,staff,body) SELECT id,?,? FROM tickets "
                  "WHERE id=? AND status='open' AND (owner=? OR ?=1)",(int(staff),body,tid,m.from_user.id,int(staff)))
    await state.clear()
    if not cur.rowcount: return await m.answer("Тикет закрыт или недоступен.")
    await send_case(m.bot,tid,not staff)
    await m.answer(f"Ответ сохранён в тикете #{tid}.")


@user.message(HelpSt.user_reply,F.text)
async def user_case_reply(m:Message,state:FSMContext):
    await ticket_message(m,state,False)


@admin.message(HelpSt.admin_reply,F.text)
async def admin_case_reply(m:Message,state:FSMContext):
    await ticket_message(m,state,True)


async def decide_ticket(tid,aid,approve):
    if aid not in ADMIN_IDS:
        return False
    status="approved" if approve else "rejected"
    cur,_=await db.batch([
        ("UPDATE tickets SET status=?,handled_by=?,closed_at=? WHERE id=? AND status='open' "
         "AND EXISTS(SELECT 1 FROM users WHERE id=tickets.owner)",(status,aid,now(),tid)),
        ("UPDATE users SET balance=ROUND(balance+5,8),earned=ROUND(earned+5,8) "
         "WHERE id=(SELECT owner FROM tickets WHERE id=?) AND changes()=1 AND ?=1",(tid,int(approve)))])
    return bool(cur.rowcount)


@admin.callback_query(F.data.startswith("case:"))
async def case_admin(c:CallbackQuery,state:FSMContext):
    if c.message.chat.type!="private" or c.from_user.id not in ADMIN_IDS:
        return await c.answer("Только в личном чате администратора")
    _,cmd,value=c.data.split(":")
    num=int(value)
    await state.clear()
    if cmd=="list":
        tickets=await fetchall("SELECT t.id,u.username,t.owner FROM tickets t LEFT JOIN users u ON u.id=t.owner "
                               "WHERE t.status='open' ORDER BY t.id LIMIT 11 OFFSET ?",(num*10,))
        rows=[[btn(f"#{t['id']} · "+("@"+t["username"] if t["username"] else str(t["owner"])),cb=f"case:view:{t['id']}")] for t in tickets[:10]]
        nav=[]
        if num: nav.append(btn("Назад",cb=f"case:list:{num-1}"))
        if len(tickets)>10: nav.append(btn("Далее",cb=f"case:list:{num+1}"))
        if nav: rows.append(nav)
        await edit(c,"💬 Открытые тикеты" if tickets else "Открытых тикетов нет.",kb(*rows,A_BACK))
        return await c.answer()
    t=await fetchone("SELECT * FROM tickets WHERE id=?",(num,))
    if not t: return await c.answer("Не найден")
    if t["status"]=="open":
        if cmd in ("ask","deny"):
            yes=cmd=="ask"
            cost,_=await pricing()
            prompt=(f"Дополнительно начислить 5 ⭐ пользователю {t['owner']}? Расход {5*cost/100:.2f} ₽. "
                    "Это ручная компенсация сверх бонуса, без ограничения по остатку." if yes else "Отклонить обращение без начисления?")
            await edit(c,f"Тикет #{num}\n"+prompt,kb([btn("Подтверждаю",cb=f"case:{'approve' if yes else 'reject'}:{num}")],
                      [btn("Назад",cb=f"case:view:{num}")]))
            return await c.answer()
        if cmd=="reply":
            await state.set_state(HelpSt.admin_reply)
            await state.update_data(tid=num)
            await c.answer()
            return await c.message.answer(f"Ответ пользователю по тикету #{num} до 400 знаков.",
                                          reply_markup=kb([btn("Отмена",cb=f"case:view:{num}")]))
        if cmd in ("approve","reject") and await decide_ticket(num,c.from_user.id,cmd=="approve"):
            await send_case(c.bot,num,False)
    text,markup=await ticket_view(num,True)
    await edit(c,text,markup)
    await c.answer()

BOOK_FILTERS={"100":"Последние 100","500":"Последние 500","1000":"Последние 1000","all":"Все","1d":"За 24 ч","7d":"За 7 дней","30d":"За 30 дней"}


def rub(units):
    value=(Decimal(int(units))/10000).quantize(Decimal("0.01"),rounding=ROUND_HALF_UP)
    return f"{value:,.2f}".replace(","," ").replace(".",",")+" ₽"


async def book_data(group):
    """Отбор по дате регистрации. Все связанные действия за жизнь выбранных рефералов."""
    if group not in BOOK_FILTERS:
        raise ValueError("Нет такого периода")
    sql="SELECT * FROM users WHERE referrer_id IS NOT NULL AND referrer_id>0 AND referrer_id<>id"
    args=()
    if group.endswith("d"):
        sql+=" AND created_at>=?"
        args=((datetime.now()-timedelta(days=int(group[:-1]))).strftime("%Y-%m-%d %H:%M:%S"),)
    elif group!="all":
        sql+=" ORDER BY created_at DESC,id DESC LIMIT ?"
        args=(int(group),)
    cost,_=await pricing()
    query=f"""WITH cohort AS ({sql}),
        gaps AS (
            SELECT user_id FROM tgrass_tasks WHERE status='done' AND net_units IS NULL
            UNION SELECT user_id FROM ext_tasks WHERE status='done' AND provider!='test' AND net_units IS NULL
            UNION SELECT user_id FROM user_tasks WHERE status='done' AND from_gate=0 AND task_cents IS NULL
            UNION SELECT user_id FROM flyer_tasks WHERE status='done' AND from_gate=0 AND task_cents IS NULL
        ), actions AS (
            SELECT a.user_id, COUNT(CASE WHEN a.from_gate=1 AND a.penalized=0 THEN 1 END) gates,
                COUNT(CASE WHEN a.from_gate=0 AND a.penalized=0 THEN 1 END) jobs,
                COUNT(CASE WHEN a.penalized=1 THEN 1 END) lost
            FROM ({TEAM_ACTIONS}) a JOIN cohort c ON c.id=a.user_id GROUP BY a.user_id
        ), finance AS (
            SELECT f.user_id,
                SUM(CASE WHEN f.penalized=0 AND f.provider='mgram' THEN f.net_units ELSE 0 END) mg,
                SUM(CASE WHEN f.penalized=0 AND f.provider='tgrass' THEN f.net_units ELSE 0 END) tg,
                SUM(CASE WHEN f.penalized=0 AND f.provider='piarflow' THEN f.net_units ELSE 0 END) pf,
                SUM(f.task_cents) tasks, SUM(f.recovered_cents) recovered
            FROM ({FINANCE_ROWS}) f JOIN cohort c ON c.id=f.user_id GROUP BY f.user_id
        ), cases AS (
            SELECT ref_id,COUNT(*)*500 AS compensation FROM tickets WHERE status='approved' GROUP BY ref_id
        ), totals AS (
            SELECT c.id, COALESCE(NULLIF(c.gate_target,0),5) required_count, (c.id IN (SELECT user_id FROM gaps WHERE user_id IS NOT NULL)
                          OR (c.ref_paid=1 AND COALESCE(c.ref_new_cents,0)=0)) incomplete,
                COALESCE(a.gates,0) gates, COALESCE(a.jobs,0) jobs, COALESCE(a.lost,0) lost,
                COALESCE(f.mg,0) mg,COALESCE(f.tg,0) tg,COALESCE(f.pf,0) pf,
                COALESCE(f.tasks,0) tasks,COALESCE(t.compensation,0) grants,
                COALESCE(f.recovered,0)+COALESCE(c.ref_recovered_cents,0) recovered,
                CASE WHEN c.ref_new_cents>0 THEN c.ref_new_cents
                     WHEN c.ref_paid=1 THEN CAST(ROUND(COALESCE(c.ref_paid_amount,0)*100) AS INTEGER) ELSE 0 END bonus,
                CASE WHEN c.ref_wait=1 AND c.ref_paid=0 AND c.ref_penalized=0 THEN 1 ELSE 0 END waiting
            FROM cohort c LEFT JOIN actions a ON a.user_id=c.id LEFT JOIN finance f ON f.user_id=c.id
            LEFT JOIN cases t ON t.ref_id=c.id
        )
        SELECT COUNT(*) n, SUM(gates>=required_count) ready,SUM(gates) gates,SUM(jobs) jobs,SUM(lost) lost,
            SUM(mg) mg,SUM(tg) tg,SUM(pf) pf,SUM(tasks) tasks,SUM(grants) grants,
            SUM(recovered) recovered,SUM(bonus) bonus,SUM(bonus>0) credited,SUM(waiting) waiting,
            SUM(bonus=100) b1,SUM(bonus=150) b15,SUM(bonus=300) b3,
            SUM(incomplete) partial,
            SUM(incomplete=0 AND mg+tg+pf < ?*(tasks+grants+bonus-recovered)) negative,
            (SELECT COALESCE(SUM(e.mg_earned),0)*100 FROM ext_tasks e JOIN cohort c ON c.id=e.user_id
              WHERE e.provider='mgram' AND e.status='done' AND e.mg_payout='paid' AND e.penalized=0) gross_mg,
            (SELECT COUNT(*) FROM ext_tasks e JOIN cohort c ON c.id=e.user_id
              WHERE e.provider='mgram' AND e.status='done' AND e.mg_payout='verifying' AND e.penalized=0) holds
        FROM totals"""
    r={k:int(v or 0) for k,v in dict(await fetchone(query,(*args,cost))).items()}
    r["cost"]=cost
    r["net"]=r["mg"]+r["tg"]+r["pf"]
    # Ставки TGrass и PiarFlow записаны в момент выполнения, до вывода восстанавливаются по фиксированным долям.
    r["gross"]=max(r["mg"],r["gross_mg"])+r["tg"]*100//80+r["pf"]*100//80
    r["issued"]=r["bonus"]+r["tasks"]+r["grants"]
    r["expense"]=cost*(r["issued"]-r["recovered"])
    r["result"]=r["net"]-r["expense"]
    return r


async def book_view(group):
    d=await book_data(group)
    n,cost=d["n"],d["cost"]
    def stars(key):
        return f"{fmt(d[key]/100)} ⭐ · {rub(d[key]*cost)}"
    lines=[f"📒 <b>Бухгалтерия · {BOOK_FILTERS[group]}</b>",
           f"Рефералов {n} · прошли подписку {d['ready']} · ждут бонуса {d['waiting']}",
           f"Зачтено при входе {d['gates']} · заданий {d['jobs']} · отменено {d['lost']}",
           f"Бонусов {d['credited']} · 1 ⭐ × {d['b1']} · 1,5 ⭐ × {d['b15']} · 3 ⭐ × {d['b3']}",
           "", "<b>Доход от интеграций</b>",
           f"До комиссий ≈ {rub(d['gross'])} · комиссии ≈ {rub(d['gross']-d['net'])}",
           f"MGram {rub(d['mg'])} · TGrass {rub(d['tg'])} · PiarFlow {rub(d['pf'])}",
           f"После комиссий <b>{rub(d['net'])}</b> · на проверке MGram {d['holds']}",
           "",f"<b>Начисления по цене {rub(100*cost)} за 1 ⭐</b>",
           f"Пригласившим · {stars('bonus')}",f"За задания · {stars('tasks')}",
           f"По тикетам · {stars('grants')}",f"Всего · {stars('issued')}",
           f"Возвращено за отписки · {stars('recovered')}",
           f"Стоимость оставшихся начислений <b>{rub(d['expense'])}</b>","",
           f"Прибыль по интеграциям <b>{rub(d['result'])}</b>"]
    if n:
        lines += [f"На 1 реферала ≈ {rub(round(d['result']/n))} · убыточных по полным данным {d['negative']} из {n-d['partial']}"]
        if d["partial"]:
            lines.append(f"⚠️ Для {d['partial']} чел. старая версия не сохранила все ставки. Итог и среднее неполные.")
    else:
        lines.append("В выбранной группе нет рефералов.")
    lines += ["","<i>Отбор по регистрации, все действия этих рефералов до текущего момента. "
              "Ставки TGrass и PiarFlow расчётные. Старые операции без данных, промокоды, "
              "ручные правки и прочие расходы не учтены. Вывод повторно не вычитается.</i>"]
    buttons=[btn(("✓ " if k==group else "")+title,cb=f"books:{k}") for k,title in BOOK_FILTERS.items()]
    return "\n".join(lines),kb(buttons[:4],buttons[4:],
        [btn("💸 Выводы всего бота",cb="books:cash"),btn("⚙️ Ставки",cb="a:rates")],
        [btn("Обновить",cb=f"books:{group}")],A_BACK)


async def cash_view():
    cost,_=await pricing()
    rows=await fetchall("SELECT status,COUNT(*) n,SUM(amount) total FROM withdrawals GROUP BY status")
    w={r["status"]:r for r in rows}
    lines=["💸 <b>Выводы по всему боту за всё время</b>","Все пользователи, включая тех, кто пришёл без приглашения.",""]
    for k,title in [("paid","Отмечено выплаченными"),("pending","В резерве"),("cancelled","Автоотмена"),("refunded","Отменено с возвратом"),("rejected","Отклонено")]:
        r=w.get(k,{"n":0,"total":0})
        lines.append(f"{title} · {r['n']} шт. · {fmt(r['total'])} ⭐ ≈ {rub(cents(r['total'])*cost)}")
    balance=(await fetchone("SELECT COALESCE(SUM(MAX(0,balance)),0) amount FROM users"))["amount"]
    reserved=w["pending"]["total"] if "pending" in w else 0
    lines += ["",f"На положительных балансах {fmt(balance)} ⭐",
              f"Балансы вместе с резервом ≈ <b>{rub(cents(balance+reserved)*cost)}</b>",
              "Оценка по текущей цене. Статус оплаты выставляет администратор. Вывод гасит уже учтённое начисление."]
    return "\n".join(lines),kb([btn("Заявки",cb="a:wd"),btn("Обновить",cb="books:cash")],
                                 [btn("📒 Бухгалтерия",cb="books:100")],A_BACK)


@admin.callback_query(F.data.startswith("books:"))
async def books_callback(c:CallbackQuery,state:FSMContext):
    if c.from_user.id not in ADMIN_IDS or c.message.chat.type!="private":
        return await c.answer("Открой личный чат администратора")
    await state.clear()
    group=c.data.split(":")[-1]
    if group=="cash":
        text,markup=await cash_view()
    elif group in BOOK_FILTERS:
        text,markup=await book_view(group)
    else:
        return await c.answer("Неизвестный период")
    await edit(c,text,markup)
    await c.answer()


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


async def simple_economy(group):
    d=await book_data(group)
    rate=d["cost"]
    def payout(key):
        return f"{fmt(d[key]/100)} ⭐ = {rub(d[key]*rate)}"
    lines=[f"📊 <b>Экономика · {BOOK_FILTERS[group]}</b>",
           f"Рефералов {d['n']} · получили бонус за {d['credited']} · 1 ⭐ = {rub(rate*100)}",
           "",f"Выручка до комиссий   {rub(d['gross'])}",
           f"Комиссии   −{rub(d['gross']-d['net'])}",
           f"<b>После комиссий   {rub(d['net'])}</b>","",
           f"За приглашения   {payout('bonus')}",
           f"За задания   {payout('tasks')}"]
    if d["grants"]:
        lines.append(f"Тикеты   {payout('grants')}")
    if d["recovered"]:
        lines.append(f"Возвращено за отписки   {payout('recovered')}")
    lines += [f"<b>Расход на звёзды   {rub(d['expense'])}</b>","",
              f"<b>Прибыль по интеграциям   {rub(d['result'])}</b>"]
    if d["holds"]:
        lines.append(f"MGram ещё не подтвердил оплату {d['holds']} действий.")
    if d["partial"]:
        lines.append(f"⚠️ Неполные старые данные у {d['partial']} чел.")
    lines.append(f"\n<i>По дате приглашения. MGram {100-await mg_percent()}%, TGrass 20%, PiarFlow {100-PARTNERS['piarflow'][1]}%. "
                 "Расчёт по сохранённым ставкам и текущей цене звезды, без прочих расходов.</i>")
    buttons=[btn(("✓ " if k==group else "")+label,cb="econ:"+k)
             for k,label in (("100","100"),("500","500"),("1000","1000"),("all","Все"))]
    return "\n".join(lines),kb(buttons,[btn("Подробно",cb="books:"+group),btn("Ставки",cb="a:rates")],
                                  [btn("Обновить",cb="econ:"+group)],A_BACK)


@admin.callback_query(F.data == "a:economy")
@admin.callback_query(F.data.startswith("econ:"))
async def economy_panel(c: CallbackQuery,state: FSMContext):
    if c.message.chat.type!="private":
        return await c.answer("Открой личный чат администратора")
    await state.clear()
    group=c.data.split(":")[-1]
    if group not in ("100","500","1000","all"):
        group="100"
    await edit(c,*await simple_economy(group))
    await c.answer()

@admin.callback_query(F.data == "a:rates")
async def rates_panel(c: CallbackQuery, state: FSMContext):
    await state.clear()
    cost, rates = await pricing()
    totals = await fetchall(f"""
        SELECT provider, COUNT(*) n,
               SUM(CASE WHEN COALESCE(penalized,0)=0 THEN net_units ELSE 0 END) net,
               SUM(task_cents) paid, SUM(COALESCE(penalized,0)) lost, SUM(recovered_cents) recovered
        FROM ({FINANCE_ROWS}) WHERE net_units>0 OR task_cents>0 GROUP BY provider""")
    summary = {r["provider"]: r for r in totals}
    net = sum(r["net"] for r in totals)
    tasks = sum(r["paid"] for r in totals)
    stats = await fetchone("SELECT SUM(ref_new_cents) issued, SUM(ref_recovered_cents) recovered, "
                           "SUM(CASE WHEN ref_wait=1 AND ref_paid=0 AND ref_penalized=0 THEN 1 ELSE 0 END) waiting "
                           "FROM users")
    refs = stats["issued"] or 0
    own = await fetchone("""SELECT COUNT(*) people, COALESCE(SUM(n),0) launches,
                                  COUNT(CASE WHEN n>=5 THEN 1 END) sets
                            FROM (SELECT user_id,COUNT(DISTINCT LOWER(t.url)) AS n
                                  FROM user_tasks a JOIN tasks t ON t.id=a.task_id
                                  WHERE a.own_check=1 AND a.status='done' AND a.from_gate=1
                                  GROUP BY user_id)""")
    lines = ["📊 <b>Экономика с момента обновления</b>",
             f"Цена выплаты 1 ⭐: {cost/100:.2f} ₽" if cost else "⚠️ Введи полную стоимость выплаты 1 ⭐.",
             "Тариф после комиссии · выполнено / отменено · оценка выручки"]
    for p, (name, pct) in PARTNERS.items():
        row = summary.get(p)
        n, lost, rub = (row["n"], row["lost"], row["net"]/10000) if row else (0,0,0)
        if p=="mgram":
            lines.append(f"MGram · по начислениям API · {n}/{lost} · {rub:.2f} ₽")
            continue
        actual = await offer_reward(p)
        lines.append(f"{name} · {rates[p]/10000:g} ₽ · {n}/{lost} · {rub:.2f} ₽ · задание {actual:g} ⭐")
    lines += [f"\nОценка после комиссий: {net/10000:.2f} ₽",
              f"Задания: {fmt(tasks/100)} ⭐ · бонусы: {fmt(refs/100)} ⭐",
              f"Ожидают оплаты MGram: {stats['waiting'] or 0}"]
    recovered = (stats["recovered"] or 0)+sum(r["recovered"] or 0 for r in totals)
    journal = await fetchone("SELECT COUNT(*) n,COALESCE(SUM(amount),0) fees,COALESCE(SUM(refund),0) refunds FROM penalty_log WHERE waived_wid IS NULL")
    cancelled = await fetchone("SELECT COUNT(*) n FROM withdrawals WHERE status='cancelled' AND penalty_id IS NOT NULL")
    lines += [f"Штрафов в журнале: {journal['n']} на {fmt(journal['fees'])} ⭐",
              f"Автоотмен: {cancelled['n']} · возвращено из резерва {fmt(journal['refunds'])} ⭐",
              f"Возмещено из учтённых наград: {fmt(recovered/100)} ⭐"]
    if cost:
        grants=500*(await fetchone("SELECT COUNT(*) n FROM tickets WHERE status='approved'"))["n"]
        outlay = cost*(tasks+refs+grants-recovered)
        lines.append(f"Компенсации: {fmt(grants/100)} ⭐")
        lines.append(f"Расход на награды: {outlay/10000:.2f} ₽")
        lines.append(f"<b>Расчётный остаток: {(net-outlay)/10000:+.2f} ₽</b>")
    lines += [f"\nСвои боты: {own['launches']} проверок доступа у {own['people']} чел. "
              f"По 5 разных ботов: {own['sets']} чел.",
              "Свои спонсоры дают 0 ₽."]
    lines += ["\n" + BONUS_RULE, "За отдельное задание 0,25 ⭐. Тарифы вводи до комиссий.",
              "Это оценка по подтверждениям, без сверки с фактическими поступлениями. "
              "Штрафы не прибавляются к доходу. Промокоды, ручные начисления, прочие сервисы и расходы не учтены."]
    lines.append(await mg_summary())
    rows = [[btn("💰 Цена 1 ⭐ в ₽", cb="a:set:star_cost", style="primary")]]
    rows.extend([[btn(f"{name} · тариф {rates[p]/pct/100:g} ₽ · комиссия {100-pct}%",
                      cb=f"a:set:rate_{p}")] for p,(name,pct) in PARTNERS.items() if p!="mgram"])
    rows += [[btn("⚙️ Настройки", cb="a:set")], A_BACK]
    await edit(c, "\n".join(lines), kb(*rows))
    await c.answer()

if PARTNER is None:
    @admin.message(Command("franchise"))
    async def franchise_setup(m: Message, state: FSMContext):
        if m.chat.type != "private":
            return
        await state.clear()
        if not franchise.operator:
            return await m.answer("Франшиза не настроена. Добавьте FRANCHISE_OWNER_ID и параметры из FRANCHISE.md в Vercel.")
        if str(m.from_user.id) != franchise.operator:
            return await m.answer("Подключить управляющего бота может только владелец сети.")
        try:
            result = await franchise.register_manager()
        except HTTPException as error:
            if error.status_code == 409:
                return await m.answer("Включите управление ботами в @BotFather для управляющего бота.")
            return await m.answer("Проверьте параметры FRANCHISE_* и подключение Upstash.")
        except Exception as error:
            logging.warning("Franchise setup failed: %s", type(error).__name__)
            return await m.answer("Не удалось подключить управляющего бота. Проверьте Telegram и Upstash.")
        if not result["ok"]:
            return await m.answer("Telegram не подтвердил установку вебхука.")
        await m.answer("✅ Франшиза подключена. Отправьте партнёрам ссылку на управляющего бота.\n"
                       f"https://t.me/{result['manager']}")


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
    wd_returns = await one("SELECT COUNT(*) FROM withdrawals WHERE status='refunded'")
    wd_auto = await one("SELECT COUNT(*) FROM withdrawals WHERE status='cancelled'")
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
               done_today=done_today, fl=fl, tg=tg, fw=fw, wd_ok=wd_ok, wd_no=wd_no, wd_sum=wd_sum,wd_auto=wd_auto)
    total, new_today, refs, refs_paid, done, done_today, fl, tg, fw, wd_ok, wd_no, wd_sum, wd_auto = (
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
        f"📥 Заявки: ожидают <b>{wd_p}</b> · выплачено <b>{wd_ok}</b> · возвратов <b>{wd_returns}</b> · отклонено <b>{wd_no}</b> · автоотмена <b>{wd_auto}</b>\n"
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
    if PARTNER is not None:
        return await c.answer("Импорт отключён для партнёрских ботов.")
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
    if PARTNER is not None:
        return await c.answer("Импорт отключён для партнёрских ботов.")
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
    if PARTNER is not None:
        return await c.answer("Импорт отключён для партнёрских ботов.")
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
    if PARTNER is not None:
        return await m.answer("Импорт отключён для партнёрских ботов.")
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
@admin.callback_query(F.data.startswith("winfo:"))
async def wd_info(c: CallbackQuery):
    w=await fetchone("SELECT * FROM withdrawals WHERE id=?", (int(c.data.split(":")[1]),))
    if not w:
        return await c.answer("Заявка не найдена",show_alert=True)
    try:
        markup = withdrawal_controls(w, private=True)
        await c.bot.send_message(c.from_user.id,await wd_admin_text(w,private=True), reply_markup=markup)
    except Exception:
        return await c.answer("Не удалось отправить отчёт. Открой личный чат с ботом.",show_alert=True)
    await c.answer("Отчёт отправлен в личный чат")
@admin.callback_query(F.data == "a:wd")
async def a_wd(c: CallbackQuery, state: FSMContext):
    await state.clear()
    active = (await fetchone("SELECT COUNT(*) n FROM withdrawals WHERE status='pending'"))["n"]
    rows = await fetchall("SELECT * FROM withdrawals WHERE status='pending' ORDER BY id DESC LIMIT 20")
    btns = [[btn(f"#{w['id']} · {w['recipient']} · {w['gift']}", cb=f"a:wdv:{w['id']}")] for w in rows]
    text = f"📥 <b>Заявки на вывод</b>\n\nОжидают: {active} · показано: {len(rows)}" if rows else "📥 <b>Заявки на вывод</b>\n\nНет заявок в ожидании 🎉"
    btns.append([btn("История отмен",cb="a:cancelled")])
    await edit(c, text, kb(*btns, A_BACK))
    await c.answer()


@admin.callback_query(F.data == "a:cancelled")
async def wd_cancelled_list(c: CallbackQuery):
    rows = await fetchall("SELECT w.*,COALESCE(w.closed_at,l.created_at) cancelled_at FROM withdrawals w LEFT JOIN penalty_log l "
                          "ON w.penalty_id=l.id WHERE w.status IN ('cancelled','refunded') ORDER BY cancelled_at DESC,w.id DESC LIMIT 20")
    buttons=[[btn(f"#{r['id']} · {r['recipient']} · {fmt(r['amount'])} ⭐ · {(r['cancelled_at'] or '')[:16]}",
                  cb=f"a:wdv:{r['id']}")] for r in rows]
    await edit(c,"Последние отмены" if rows else "Отмен пока нет.",
               kb(*buttons,[btn("◀️ К заявкам",cb="a:wd")]))
    await c.answer()


def withdrawal_controls(w, private):
    rows = wd_admin_kb(w["id"]).inline_keyboard if w["status"]=="pending" else []
    if private:
        rows = [*rows, [btn("👥 По каждому рефералу", cb=f"a:uref:{w['user_id']}:0")],
                [btn("◀️ К заявкам",cb="a:wd",style="primary")]]
    return kb(*rows) if rows else None


@admin.callback_query(F.data.startswith(("a:wdv:", "wrefresh:", "wr:")))
async def a_wd_view(c: CallbackQuery):
    wid = int(c.data.split(":")[-1])
    w = await fetchone("SELECT * FROM withdrawals WHERE id=?", (wid,))
    if not w:
        return await c.answer("Не найдена")
    note = ""
    if c.data.startswith("wrefresh:") and w["status"] == "pending":
        await c.answer("Проверяю подписки…")
        try:
            await asyncio.wait_for(check_unsubs(c.bot, budget=2, owner_id=w["user_id"]), timeout=12)
            note = f"\n\n🔄 {now()} · показаны подтверждённые отписки. Проверка идёт партиями."
        except asyncio.TimeoutError:
            note = "\n\n⏳ Проверена часть подписок. Нажмите «Обновить» ещё раз."
        w = await fetchone("SELECT * FROM withdrawals WHERE id=?", (wid,))
    else:
        await c.answer()
    private = c.message.chat.type == "private"
    await edit(c, await wd_admin_text(w, private=private) + note, withdrawal_controls(w, private))


@admin.callback_query(F.data.startswith("wp:"))
async def wd_paid(c: CallbackQuery):
    w = await fetchone("SELECT * FROM withdrawals WHERE id=?", (int(c.data[3:]),))
    if w and w["status"]=="cancelled":
        return await c.answer("Автоотмена из-за штрафа. Не выплачивать!",show_alert=True)
    if not w or w["status"] != "pending":
        return await c.answer("Заявка уже обработана", show_alert=True)
    receipt=(f"📥 <b>Заявка на вывод #{w['id']}</b>\nПолучатель: {esc(w['recipient'])}\n"
             f"Количество: {esc(w['gift'])}\n\nСтатус: ✅ Выплата одобрена")
    cur,_,notice = await db.batch([
        ("UPDATE withdrawals SET status='paid',closed_at=?,closed_by=?,"
         "penalty_end=(SELECT COALESCE(MAX(id),0) FROM penalty_log) WHERE id=? AND status='pending'",
         (now(),c.from_user.id,w["id"])),
        ("UPDATE users SET withdrawn=withdrawn+? WHERE id=? AND changes()=1",(w["amount"],w["user_id"])),
        ("INSERT INTO notices(recipient,body) SELECT ?,? WHERE changes()=1",(w["user_id"],receipt))])
    if not cur.rowcount:
        return await c.answer("Заявка уже обработана", show_alert=True)
    w = await fetchone("SELECT * FROM withdrawals WHERE id=?", (w["id"],))
    text=await wd_admin_text(w,"✅ Выплата отмечена как выполненная.")
    await edit(c,text)
    await remove_withdrawal_posts(c.bot,w["id"],text,True)
    await update_post(c.bot,w["id"],text,skip=(c.message.chat.id,c.message.message_id))
    await c.answer("Готово ✅")
    if notice.rowcount:
        await deliver_notice(c.bot,notice.lastrowid)
    if POST_PAYOUTS_TO_CHANNEL:
        try:
            await c.bot.send_message(
                WITHDRAW_CHANNEL,
                f"✅ <b>Выплата #{w['id']}</b>\n{esc(w['gift'])}\nПолучатель: {esc(w['recipient'])}")
        except Exception as ex:
            logging.warning("channel post failed: %s", ex)


def undo_recovery(conn, fee):
    """Факт отписки остаётся. Убираем только возмещение в финансовом отчёте."""
    if not fee["recovered"]:
        return
    if fee["reason"] == "ref":
        conn.execute("UPDATE users SET ref_recovered_cents=0 WHERE id=? AND referrer_id=?",
                     (fee["source_uid"], fee["user_id"]))
    elif fee["source_table"] in ("user_tasks", "ext_tasks", "tgrass_tasks", "flyer_tasks"):
        table = fee["source_table"]
        key = "task_id" if table == "user_tasks" else "id"
        conn.execute(f"UPDATE {table} SET recovered_cents=0 WHERE user_id=? AND {key}=? AND penalized=1",
                     (fee["user_id"], fee["source_key"]))


def refund_withdrawal(wid, admin_id, mode, last_id, active_count):
    """Одна транзакция для закрытия, снятия штрафов, возврата и квитанции."""
    if admin_id not in ADMIN_IDS or mode not in ("keep", "waive"):
        return None
    conn = db._need()
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        w = conn.execute("SELECT * FROM withdrawals WHERE id=? AND status='pending'", (wid,)).fetchone()
        if not w:
            return None
        stats = withdrawal_stats(conn, w)
        if (stats["last_id"], stats["active_count"]) != (last_id, active_count):
            return None
        uid = w["user_id"]
        end = conn.execute("SELECT COALESCE(MAX(id),0) FROM penalty_log").fetchone()[0]
        waived = restored = 0
        if mode == "waive":
            # Пересекающиеся заявки не могут вернуть один и тот же штраф дважды.
            fees = conn.execute("SELECT * FROM penalty_log WHERE user_id=? AND id>? AND id<=? "
                                "AND waived_wid IS NULL", (uid, penalty_start(conn, w), end)).fetchall()
            for fee in fees:
                conn.execute("UPDATE penalty_log SET waived_wid=? WHERE id=?", (wid, fee["id"]))
                undo_recovery(conn, fee)
                waived += fee["amount"]
                if fee["reason"] == "ref":
                    restored += fee["amount"]
        conn.execute("UPDATE withdrawals SET status='refunded',closed_by=?,closed_at=?,penalty_end=?,waived_amount=? "
                     "WHERE id=? AND status='pending'", (admin_id, now(), end, round(waived,8), wid))
        # Штрафы уже вычтены при отписке, резерв возвращаем целиком в обоих режимах.
        changed = conn.execute("UPDATE users SET balance=ROUND(balance+?,8), earned=ROUND(earned+?,8) WHERE id=?",
                               (w["amount"]+waived, restored, uid))
        if not changed.rowcount:
            raise RuntimeError("Не найден владелец заявки")
        balance = conn.execute("SELECT balance FROM users WHERE id=?", (uid,)).fetchone()[0]
        detail = (f"Снято штрафов: +{fmt(waived)} ⭐" if mode == "waive"
                  else f"Ранее списанные штрафы остаются: {fmt(stats['active'])} ⭐")
        text = (f"↩️ Заявка на вывод #{wid} отменена.\nВозвращено из резерва: +{fmt(w['amount'])} ⭐\n"
                f"{detail}\nБаланс: <b>{fmt(balance)} ⭐</b>")
        return conn.execute("INSERT INTO notices(recipient,body) VALUES(?,?)", (uid, text)).lastrowid


@admin.callback_query(F.data.startswith("wcancel:"))
async def wd_cancel_preview(c: CallbackQuery):
    _, mode, raw_id = c.data.split(":")
    wid = int(raw_id)
    w = await fetchone("SELECT * FROM withdrawals WHERE id=? AND status='pending'", (wid,))
    if not w or mode not in ("keep", "waive"):
        return await c.answer("Заявка уже обработана", show_alert=True)
    stats = withdrawal_stats(db._need(), w)
    u = await get_user(w["user_id"])
    waive = mode == "waive"
    action = "Снять штрафы" if waive else "Оставить штрафы"
    balance = u["balance"] + w["amount"] + (stats["active"] if waive else 0)
    text = (f"<b>Отменить вывод #{wid}?</b>\nПользователь: <code>{u['id']}</code>\n"
            f"Возврат из резерва: {fmt(w['amount'])} ⭐\n{action}: {fmt(stats['active'])} ⭐\n"
            f"Итоговый баланс: <b>{fmt(balance)} ⭐</b>")
    token = f"wconfirm:{mode}:{wid}:{stats['last_id']}:{stats['active_count']}"
    await edit(c, text, kb([btn("Подтвердить отмену", cb=token, style="danger")],
                           [btn("◀️ К заявке", cb=f"a:wdv:{wid}")]))
    await c.answer()


@admin.callback_query(F.data.startswith("wconfirm:"))
async def wd_cancel_confirm(c: CallbackQuery):
    _, mode, raw_id, last_id, count = c.data.split(":")
    wid = int(raw_id)
    notice = refund_withdrawal(wid, c.from_user.id, mode, int(last_id), int(count))
    if notice is None:
        return await c.answer("Заявка или штрафы изменились. Откройте расчёт заново.", show_alert=True)
    await c.answer("Заявка отменена")
    w = await fetchone("SELECT * FROM withdrawals WHERE id=?", (wid,))
    text = await wd_admin_text(w)
    await edit(c, text)
    await remove_withdrawal_posts(c.bot, wid, text, True)
    await update_post(c.bot, wid, text, skip=(c.message.chat.id, c.message.message_id))
    await deliver_notice(c.bot, notice)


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
        "\n\n<b>Окно подписки (/start):</b> MGram → TGrass → свои спонсоры" + \
        f"\n📌 Твои каналы в окне подписки: {own_state}" + \
        "\n<b>Раздел «💎 Задание»:</b> TGrass → PiarFlow → MGram, затем дополнительные при EXTRA_TASKS=1" + \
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
    return await a_task_reward(m,state)


@admin.message(TaskAdd.chat, F.text)
async def a_task_chat(m: Message, state: FSMContext):
    v = m.text.strip()
    await state.update_data(chat="" if v == "-" else norm_chat_id(v))
    return await a_task_reward(m,state)


@admin.message(TaskAdd.reward, F.text)
async def a_task_reward(m: Message, state: FSMContext):
    reward=DEFAULT_TASK_REWARD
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
    btns = []
    for t in rows:
        icon = "🟢" if t["active"] else "⚪"
        btns.append([btn(f"{icon} #{t['id']} {t['url'][:45]}", cb=f"a:gv:{t['id']}")])
    text = ("📌 <b>Каналы в окне подписки</b>\n\n"
            f"Твоих каналов: <b>{len(rows)}</b> (резерв при нехватке)\n"
            "Окно подписки: до 5 мест. MGram → TGrass → свои.\n\n"
            "Бот должен быть <b>админом</b> в каждом канале — иначе подписку не проверить.")
    btns.append([btn("➕ Добавить канал", cb="a:gadd", style="success")])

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

    gc_line = f"🔢 Спонсоров при входе: {u['gate_target'] or GATE_MAX}"
    if u["referrer_id"]:
        a=await activity(uid)
        pending=await fetchone("SELECT attempts FROM notices WHERE ref=? AND recipient=?",(uid,u["referrer_id"]))
        if u["ref_penalized"]:
            reason="отписка от спонсора"
        elif u["ref_paid"]:
            reason=f"начислено {fmt(u['ref_paid_amount'])} ⭐"
            if pending:
                reason+=" · сообщение в очереди"
        elif not u["gate_ok"]:
            reason="вход не завершён"
        elif await pending_gate_mg(uid):
            reason="MGram проверяет оплату"
        else:
            reason=f"учтено за подписки {await gate_revenue(uid)/10000:.4f} ₽"
        gc_line+=f"\nИнтеграции: {a['ext']} · свои: {a['own']}\nБонус пригласившему: {reason}"

    e_line = ("♻️ Команда /e: доступна ✅" + (" (прописана в коде)" if in_code else "")) if has_e \
        else "♻️ Команда /e: нет доступа"
    text = (f"👤 <b>{esc(u['full_name'])}</b> ({esc(uname)})\n"
            f"ID: <code>{uid}</code>\n"
            f"Регистрация: {u['created_at']}\n"
            f"Пригласил: {u['referrer_id'] or '—'}\n\n"
            f"💰 Баланс: {fmt(u['balance'])} ⭐\n"
            f"📈 Заработано: {fmt(u['earned'])} · 📤 Выведено: {fmt(u['withdrawn'])}\n"
            f"👥 Рефералов: {invited} · ✅ Заданий: {done} (живых: {valid})\n\n"
            f"{await mg_summary(uid)}\n\n"
            f"🎁 {BONUS_RULE}\n"
            f"Правила приняты: {u['policy_at'] or '—'}\n"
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
        if not math.isfinite(v):
            return await m.answer("❌ Введи число больше нуля", reply_markup=kb(A_BACK))
        _,notice=await db.batch([
            ("UPDATE users SET balance=balance+?, earned=earned+? WHERE id=?", (v,v,d["uid"])),
            ("INSERT INTO notices(recipient,body) SELECT ?,? WHERE changes()=1",
             (d["uid"],f"✅ На твой баланс начислено +{fmt(v)} ⭐"))])
        if notice.rowcount:
            await deliver_notice(m.bot,notice.lastrowid)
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
REF_PAGE = 8


@admin.callback_query(F.data.startswith("a:uref:"))
async def a_user_refs(c: CallbackQuery):
    _, _, uid, page = c.data.split(":")
    uid, page = int(uid), int(page)
    owner = await get_user(uid)
    if not owner:
        return await c.answer("Не найден")
    total = await ref_count(uid)
    rows = await fetchall(f"""
        WITH page AS (SELECT * FROM users WHERE referrer_id=? ORDER BY created_at,id LIMIT ? OFFSET ?),
        acts AS (SELECT a.user_id, SUM(a.from_gate=1) gates, SUM(a.from_gate=0) jobs,
                       SUM(a.src!='own') remote
                 FROM ({TEAM_ACTIONS}) a JOIN page p ON p.id=a.user_id
                 WHERE a.penalized=0 GROUP BY a.user_id),
        rev AS (SELECT d.user_id, SUM(d.net_units) net FROM ({FINANCE_ROWS}) d
                JOIN page p ON p.id=d.user_id WHERE COALESCE(d.penalized,0)=0 AND d.from_gate=1
                  AND d.provider IN ('mgram','tgrass','piarflow') GROUP BY d.user_id)
        SELECT p.*,acts.gates,acts.jobs,acts.remote,rev.net FROM page p
        LEFT JOIN acts ON acts.user_id=p.id LEFT JOIN rev ON rev.user_id=p.id
        ORDER BY p.created_at,p.id""",(uid,REF_PAGE,page*REF_PAGE))
    lines = [f"👥 <b>Рефералы {esc(owner['full_name'])}</b>",await team_report(uid,True),
             "\n<b>Доход от обязательных подписок после комиссии</b>"]
    for i,r in enumerate(rows,start=page*REF_PAGE+1):
        name = f"@{esc(r['username'])}" if r["username"] else esc((r["full_name"] or "Без имени")[:36])
        mark = "⚠️ Отписка" if r["ref_penalized"] else (f"✅ +{fmt(r['ref_paid_amount'])} ⭐" if r["ref_paid"] else "⏳ Без бонуса")
        lines.append(f"{i}. {name} · <code>{r['id']}</code> · {mark}\n"
                     f"При входе {r['gates'] or 0} · заданий {r['jobs'] or 0} · интеграций всего {r['remote'] or 0} · {(r['net'] or 0)/10000:.4f} ₽")
    if not rows:
        lines.append("Пока никого.")
    lines.append("\nИнтеграции включают задания при входе и после него.")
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


@admin.callback_query(F.data.startswith(("a:ucr:", "a:ucrx:", "a:uct:", "a:uctx:")))
async def old_bonus_settings(c: CallbackQuery):
    await c.answer(BONUS_RULE, show_alert=True)


@admin.callback_query(F.data.startswith("a:ucrc:"))
async def a_user_custom_cancel(c: CallbackQuery, state: FSMContext):
    await state.clear()
    text, markup = await user_card(int(c.data.split(":")[2]))
    await edit(c, text, markup)
    await c.answer()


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
    pen = await get_setting("unsub_penalty")
    pen_task = await get_setting("unsub_penalty_task")

    text = (f"⚙️ <b>Настройки (общие, для всех)</b>\n\n"
            "Награда за задание: 0,25 ⭐\n"
            f"Дополнительные задания без расчёта дохода: {'вкл.' if EXTRA_TASKS else 'выкл.'}\n"
            f"🎁 {BONUS_RULE}\n"
            "Свои спонсоры и отдельные задания в порог не входят.\n"
            "🔢 Спонсоров при входе: до 5\n"
            f"😡 Штраф за отписку: спонсор <b>{fmt(pen)}</b> ⭐ · задание <b>{fmt(pen_task)}</b> ⭐\n"
            )
    return text, kb(
                    [btn("😡 Штраф: спонсор", cb="a:set:unsub_penalty", style="danger"),
                     btn("😡 Штраф: задание", cb="a:set:unsub_penalty_task", style="danger")],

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
    if key in ("ref_reward", "ref_rub"):
        return await c.answer(BONUS_RULE, show_alert=True)
    if key in ("gate_max","mg_fee") or key.endswith("_reward"):
        return await c.answer("до 5 мест, за задание 0,25 ⭐.",show_alert=True)
    await state.set_state(SetSt.value)
    await state.update_data(key=key)
    label = {"star_cost": "полную стоимость выплаты 1 ⭐ в рублях, включая комиссии",
             "rate_tgrass":"ставку TGrass до комиссии в ₽",
             "rate_piarflow":"ставку PiarFlow до комиссии в ₽",
             "mg_fee": "комиссию вывода MGram целым числом от 0 до 99 (%)",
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
        if d["key"]=="mg_fee":
            if not (0<=v<=99 and v.is_integer()):
                raise ValueError
        elif not math.isfinite(v) or v <= 0:
            raise ValueError
        if d["key"] in ("star_cost","rate_piarflow","rate_tgrass"):
            if v > 10000 or cents(v)/100 != v:
                return await m.answer("Введи цену от 0,01 до 10000 ₽, максимум два знака после запятой.")
        if d["key"] in ("ref_tasks", "ref_min", "gate_max"):
            v = int(v)
            if d["key"]=="gate_max" and v != GATE_MAX:
                return await m.answer(f"Укажи {GATE_MAX} спонсоров.")
            assert v > 0
    except Exception:
        return await m.answer("❌ Введи положительное число")
    await run("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)", (d["key"], str(v)))
    _SET_CACHE.clear()
    await state.clear()
    if d["key"]=="mg_fee":
        return await m.answer(f"Комиссия {v:g}% для будущих начислений",reply_markup=kb([btn("📊 Экономика",cb="a:economy")]))
    if d["key"] in ("star_cost","rate_piarflow","rate_tgrass"):
        return await m.answer(f"✅ Сохранено {v:g} ₽", reply_markup=kb([btn("📊 Экономика", cb="a:economy")]))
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
    if PARTNER is not None:
        rows = [row for row in rows if not any(b.callback_data == "a:imp" for b in row)]
    rows.insert(0,[btn("📒 Бухгалтерия",cb="books:100",style="primary"),btn("💬 Тикеты",cb="case:list:0")])
    rows.insert(0, [btn("📊 Экономика", cb="a:economy", style="primary"), btn("🆘 Обращения", cb="sup:list:0")])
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
    env=sponsor_env(t["url"])
    status="📢 канал"
    if t["kind"]=="bot":
        status=("🤖 бот · проверка подключена" if env and sponsor_enabled(t["url"]) else
                f"🤖 бот · нет действующего {env}" if env else "🤖 бот · проверка не подключена")
    text = (f"🤝 <b>Спонсор #{tid}</b>\n\n"
            f"Где: {'📌 окно /start' if t['gate'] else '💎 раздел «Задание»'}\n"
            f"Тип: {status}\n"
            + ("Ссылка показывается без проверки запуска и без учёта дохода.\n" if admin_link_only(t) else "")
            + f"Ссылка: {esc(t['url'])}\n"
            f"ID: <code>{esc(t['chat_id']) or '—'}</code>\n"
            f"Подписок: <b>{await sp_count(tid)}</b> из <b>{t['max_subs'] or '∞'}</b> · отписались: {unsub}\n"
            + ("" if t["gate"] else f"Награда: {fmt(t['reward'])} ⭐\n")
            + f"Статус: {'🟢 включён' if t['active'] else '⚪ выключен'}")
    rows = [[btn("🎯 Лимит подписок", cb=f"sp:e:max_subs:{tid}", style="primary"),
             btn("🔗 Ссылка", cb=f"sp:e:url:{tid}", style="primary")]]
    second = []
    if t["kind"] == "channel":
        second.append(btn("🆔 ID канала", cb=f"sp:e:chat_id:{tid}"))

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
    if tg_handle(url) and not url.startswith(("https://","http://")):
        url=gate_key(url)
    if not url.startswith(("https://", "http://")):
        return await m.answer("❌ Ссылка должна начинаться с https://", reply_markup=SP_CANCEL)
    await state.update_data(url=url)
    d = await state.get_data()
    if d["kind"] == "bot":
        if d["gate"] and not sponsor_env(url):
            return await m.answer("Для проверки этого бота нет подключения. Проверь имя бота и настройки спонсоров.",reply_markup=SP_CANCEL)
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
    return await sp_save(m,state,DEFAULT_TASK_REWARD)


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
    await sp_save(m, state, DEFAULT_TASK_REWARD)


# ---- изменение ----
@admin.callback_query(F.data.startswith("sp:e:"))
async def sp_edit(c: CallbackQuery, state: FSMContext):
    _, _, field, tid = c.data.split(":")
    if field=="reward":
        return await c.answer("Для всех заданий установлено 0,25 ⭐.")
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
        value = DEFAULT_TASK_REWARD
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
REQUIRED_COLUMNS["users"].update({
    "ref_wait": "INTEGER DEFAULT 0", "ref_new_cents": "INTEGER DEFAULT 0",
    "ref_due": "INTEGER DEFAULT 0",
})
for _table in ("tgrass_tasks", "ext_tasks"):
    REQUIRED_COLUMNS[_table].update({"net_units":"INTEGER", "task_cents":"INTEGER DEFAULT 0"})
REQUIRED_COLUMNS["user_tasks"]["own_check"] = "INTEGER DEFAULT 0"
REQUIRED_COLUMNS["users"].update({"mg_shown":"INTEGER DEFAULT 0","ref_rub_custom":"REAL"})
REQUIRED_COLUMNS["ext_tasks"].update({"mg_quote":"INTEGER DEFAULT 0","mg_payout":"TEXT",
    "mg_earned":"INTEGER DEFAULT 0","mg_due":"INTEGER DEFAULT 0"})
REQUIRED_COLUMNS["users"]["ref_recovered_cents"]="INTEGER DEFAULT 0"
REQUIRED_COLUMNS["withdrawals"]["penalty_id"]="INTEGER"
for _table in ("tgrass_tasks","ext_tasks"):
    REQUIRED_COLUMNS[_table]["recovered_cents"]="INTEGER DEFAULT 0"
REQUIRED_COLUMNS["withdrawals"]["reminder_slot"]="INTEGER DEFAULT 0"
REQUIRED_COLUMNS["withdrawal_posts"]={"is_reminder":"INTEGER DEFAULT 0"}
for _table in ("user_tasks","flyer_tasks"):
    REQUIRED_COLUMNS[_table].update({"task_cents":"INTEGER","recovered_cents":"INTEGER DEFAULT 0"})
REQUIRED_COLUMNS["ext_tasks"]["net_percent"]="INTEGER"
REQUIRED_COLUMNS["users"].update({"op_read":"INTEGER DEFAULT 0","gate_target":"INTEGER DEFAULT 0","gate_poll_at":"INTEGER DEFAULT 0",
                                  "gate_until":"INTEGER DEFAULT 0","gate_welcome":"INTEGER DEFAULT 0"})
REQUIRED_COLUMNS["users"]["gate_job_goal"]="INTEGER DEFAULT 0"
REQUIRED_COLUMNS["users"].update({"policy_at": "TEXT", "policy_prompt": "INTEGER", "profile_bonus": "INTEGER"})
REQUIRED_COLUMNS["penalty_log"] = {
    "waived_wid": "INTEGER", "source_table": "TEXT", "source_key": "INTEGER", "inviter_id": "INTEGER",
}
REQUIRED_COLUMNS["withdrawals"].update({
    "penalty_start": "INTEGER", "penalty_end": "INTEGER", "closed_at": "TEXT", "closed_by": "INTEGER",
    "waived_amount": "REAL DEFAULT 0",
})
REQUIRED_COLUMNS["users"].update({"gate_ext_issued": "INTEGER", "ref_warned": "INTEGER DEFAULT 0"})
SCHEMA_V="34"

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
        res = await redis_cmd("EVAL", _SPAM_LUA, 2, f"{DB_KEY}:29:ban:{uid}", f"{DB_KEY}:29:cnt:{uid}",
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
            if route.strip("/").startswith("franchise/") and scope["path"].rstrip("/") == "/api/index":
                scope["path"] = "/api/" + route.strip("/")
            m = _ENDPOINT.search(route.strip("/") or scope["path"])
            if m:
                scope["path"] = "/api/" + m.group(1)
        await self.inner(scope, receive, send)


app.add_middleware(PathFix)

class ResetInputMiddleware(BaseMiddleware):
    """Кнопка меню или команда отменяет незаконченный ввод (иначе она принималась за введённое значение)."""

    async def __call__(self, handler, event, data):
        text = event.text or ""
        menu = (B_EARN, B_TASK, B_WD, B_PROFILE, B_TOP, B_PROMO, B_ADMIN, HELP_MENU, "💬 Поддержка", "💎 Задание")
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
dp.message.register(cmd_reset, Command("e", ignore_case=True))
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


BUILD_TAG="flowly-48"


@app.get("/api/version")
@app.get("/")
async def root():
    return {"ok":True,"version":BUILD_TAG}


@app.post("/api/webhook")
async def webhook(request: Request):
    """Сюда Telegram шлёт апдейты."""
    if not WEBHOOK_SECRET or not same(request.headers.get("x-telegram-bot-api-secret-token", ""),
                                        WEBHOOK_SECRET):
        reason="missing_env" if not WEBHOOK_SECRET else ("missing_header" if not request.headers.get("x-telegram-bot-api-secret-token") else "mismatch")
        logging.warning("flowly-48 webhook rejected reason=%s",reason)
        raise HTTPException(403, "bad secret")
    data = await request.json()
    support_request=((data.get("message") or {}).get("text") or "").split("@")[0].strip()=="/support"
    if support_request:
        logging.warning("flowly-48 support received")
    bot = make_bot()
    try:
        if await is_spam(bot, data):
            if support_request: logging.warning("flowly-48 support rate limited")
            return {"ok": True}
        update = Update.model_validate(data, context={"bot": bot})
        async with db.session():
            await ensure_ready(bot)
            await dp.feed_update(bot, update)
            if support_request: logging.warning("flowly-48 support dispatch finished")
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
        hook = f"https://{host}/api/hook/mgram"
        code, data = await ext_post(f"{MGRAM_URL}/tasks/webhook", _mgram_headers(), {"url": hook})
        secret=(data.get("data") or {}).get("secret")
        if code==200 and data.get("ok") and secret:
            mgram_ok=await redis_cmd("SET",DB_KEY+":mgram:signature",secret)=="OK"
    return {"ok": ok, "url": url, "allowed_updates": types, "mgram_webhook": mgram_ok}


@app.get("/api/cron")
async def cron(request: Request):
    """Проверка отписок. Vercel Cron сам шлёт заголовок Authorization: Bearer <CRON_SECRET>."""
    auth = request.headers.get("authorization", "")
    if not CRON_SECRET or not same(auth, f"Bearer {CRON_SECRET}"):
        raise HTTPException(403, "bad cron secret")
    bot = make_bot()
    try:
        async with db.session():
            await ensure_ready(bot)
            await auto_checks(bot, budget=4)
            await auto_tasks(bot,budget=3)
            report = await check_unsubs(bot, budget=CRON_BUDGET)
            await pay_pending_refs(bot)
            reminders=await pending_reminders(bot)
            await retry_notices(bot)
    except DBBusy:
        raise HTTPException(503, "db busy")
    finally:
        await bot.session.close()
    return {"ok": True, "report": report, "reminders": reminders}


async def valid_mgram_signature(request, raw):
    stamp=request.headers.get("X-MGRAM-Timestamp","")
    if not re.fullmatch(r"[0-9]{1,12}",stamp) or abs(time.time()-int(stamp))>300:
        return False
    secret=await redis_cmd("GET",DB_KEY+":mgram:signature")
    if not secret:
        return False
    sig=hmac.new(secret.encode(),stamp.encode()+b"."+raw,hashlib.sha256).hexdigest()
    return same(request.headers.get("X-MGRAM-Signature",""),"sha256="+sig)


@app.post("/api/hook/{provider}")
async def provider_hook(provider: str, request: Request, key: str = ""):
    """Вебхуки: /api/hook/flowly?key=WEBHOOK_SECRET (так же для tgrass, piarflow, trafsly и traffy)."""
    if provider!="mgram" and not same(key, WEBHOOK_SECRET):
        raise HTTPException(403, "bad key")
    if provider not in ("piarflow", "trafsly", "traffy", "flowly", "tgrass", "flyer", "mgram"):
        raise HTTPException(404, "unknown provider")
    raw = await request.body()
    if provider=="mgram":
        # На регистрации тест приходит раньше секрета. Тест никогда не меняет счёт.
        if request.headers.get("X-MGRAM-Event","")=="test":
            return {"ok":True,"processed":0}
        if not await valid_mgram_signature(request,raw):
            raise HTTPException(403,"bad signature")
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


if PARTNER is None:
    from franchise import Franchise

    franchise = Franchise(redis_cmd, DB_KEY, __file__, REDIS_URL, REDIS_TOKEN, BOT_TOKEN, CRON_SECRET)
    app.include_router(franchise.router)


@app.api_route("/{full_path:path}", methods=["GET", "POST"], include_in_schema=False)
async def fallback(request: Request, full_path: str):
    """Страховка: если Vercel отдал приложению не тот путь (rewrite), определяем запрос по содержимому."""
    route = request.query_params.get("route", "").strip("/")
    if (request.method == "GET" and not request.headers.get("authorization")
            and not request.query_params.get("key")
            and (route == "version" or (not route and full_path.strip("/") in ("api/version", "api/index", "version")))):
        return await root()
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
    raise HTTPException(status_code=404, detail="Маршрут не найден")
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


async def pay_pending_refs(bot):
    """Довыдаёт награды тем, кто уже прошёл окно подписки, но застрял на старом пороге."""
    rows = await fetchall(
        "SELECT u.id FROM users u JOIN users r ON r.id=u.referrer_id "
        "WHERE u.gate_ok=1 AND u.ref_paid=0 AND u.ref_penalized=0 "
        "AND u.ref_due=1 ORDER BY u.id LIMIT ?", (PENDING_BATCH,))
    for row in rows:
        try:
            await try_pay_referrer(bot, row["id"])
        except Exception:
            logging.exception("довыдача награды, user=%s", row["id"])


_old_check_unsubs_if_due = check_unsubs_if_due


async def check_unsubs_if_due(bot):
    await pay_pending_refs(bot)
    await _old_check_unsubs_if_due(bot)
    await pending_reminders(bot,limit=1)
    await retry_notices(bot,1)

