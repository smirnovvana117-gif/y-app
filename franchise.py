"""Telegram Managed Bots controller. The main Flowly bot works without these settings."""

import hmac
import importlib.util
import json
import logging
import os
import re
import secrets
from contextlib import asynccontextmanager

from aiogram import Bot
from aiogram.exceptions import TelegramAPIError
from aiogram.types import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    KeyboardButtonRequestManagedBot,
    ReplyKeyboardMarkup,
    Update,
)
from fastapi import APIRouter, HTTPException, Request

PROVIDERS = {
    "mgram": "MGram",
    "tgrass": "TGrass",
    "piarflow": "PiarFlow",
    "flyer": "Flyer",
    "traffy": "Traffy",
    "trafsly": "Trafsly",
    "flowly": "Flowly",
}
OPTIONS = (
    "WD_CHANNEL_ID",
    "WITHDRAW_CHANNEL",
    "OWN_CHANNEL_ID",
    "OWN_CHANNEL_URL",
    "EXTRA_TASKS",
    "TGRASS_ENDPOINT",
    "PIARFLOW_NO_TOKEN",
    "FLOWLY_WEBHOOK_SECRET",
    "PROVIDER_SECRET",
    *(name.upper() + "_KEY" for name in PROVIDERS),
    *(f"OWN_BOT_{i}_{field}" for i in range(1, 8) for field in ("URL", "TOKEN")),
)
HEADER = "x-telegram-bot-api-secret-token"
MY_BOTS = "🤖 Мои боты"
ALL_BOTS = "📊 Все боты"


def setting(name):
    return os.getenv(name, "").strip()


def require(actual, expected):
    if not expected or not hmac.compare_digest(actual.encode(), expected.encode()):
        raise HTTPException(403, "Forbidden")


def button(label, action):
    return InlineKeyboardButton(text=label, callback_data=action)


def keyboard(*rows):
    return InlineKeyboardMarkup(inline_keyboard=list(rows))


class Franchise:
    def __init__(self, redis, namespace, source, redis_url, redis_token, primary, cron):
        self.redis = redis
        self.source = source
        self.manager_token = setting("FRANCHISE_BOT_TOKEN")
        self.secret = setting("FRANCHISE_SECRET")
        self.origin = setting("FRANCHISE_URL").rstrip("/")
        self.operator = setting("FRANCHISE_OWNER_ID")
        self.primary_id = primary.partition(":")[0]
        self.manager_id = self.manager_token.partition(":")[0]
        self.base = f"{namespace}:franchise:{self.manager_id}"
        self.shared = {
            "UPSTASH_REDIS_REST_URL": redis_url,
            "UPSTASH_REDIS_REST_TOKEN": redis_token,
            "CRON_SECRET": cron,
        }
        self.router = APIRouter(prefix="/api/franchise")
        self.router.post("/setup")(self.setup)
        self.router.post("/manager")(self.manager)
        self.router.post("/{bid}/updates")(self.updates)
        self.router.post("/{bid}/events/{provider}")(self.events)
        self.router.get("/{bid}/maintenance")(self.maintenance)

    def check_config(self):
        if not (
            self.manager_id.isdigit()
            and self.manager_id != self.primary_id
            and self.operator.isdigit()
            and int(self.operator) > 0
            and re.fullmatch(r"https://[A-Za-z0-9.-]+", self.origin)
            and re.fullmatch(r"[a-zA-Z0-9_-]{32,256}", self.secret)
            and self.shared["UPSTASH_REDIS_REST_URL"]
            and self.shared["UPSTASH_REDIS_REST_TOKEN"]
        ):
            raise HTTPException(503, "Franchise is not configured")

    async def setup(self, request: Request):
        self.check_config()
        require(request.headers.get("authorization", ""), "Bearer " + self.secret)
        return await self.register_manager()

    async def register_manager(self):
        self.check_config()
        if await self.redis("PING") != "PONG":
            raise HTTPException(503, "Redis unavailable")
        async with Bot(self.manager_token) as manager:
            me = await manager.get_me()
            if not getattr(me, "can_manage_bots", False):
                raise HTTPException(409, "Enable bot management in BotFather")
            ok = await manager.set_webhook(
                f"{self.origin}/api/franchise/manager",
                secret_token=self.secret,
                allowed_updates=["message", "callback_query", "managed_bot"],
                max_connections=1,
            )
            return {"ok": ok, "manager": me.username}

    def partner_config(self, record, token):
        bid = record["id"]
        options = {name: setting(f"FRANCHISE_{bid}_{name}") for name in OPTIONS}
        return dict(
            self.shared,
            **options,
            BOT_TOKEN=token,
            OWNER_ID=str(record["owner"]),
            USERNAME=record["username"],
            WEBHOOK_SECRET=record["secret"],
            DB_KEY=f"{self.base}:db:{bid}",
        )

    def load(self, record, token):
        # Routers, admin filters, SQLite connection and caches are module-local in Flowly.
        # Load the same trusted source with separate globals, never swap os.environ.
        spec = importlib.util.spec_from_file_location(
            f"flowly_{record['id']}", self.source
        )
        instance = importlib.util.module_from_spec(spec)
        instance._partner_config = self.partner_config(record, token)
        spec.loader.exec_module(instance)
        return instance

    async def find(self, bid):
        raw = await self.redis("GET", f"{self.base}:bot:{bid}")
        return json.loads(raw) if raw else None

    async def save(self, record):
        await self.redis("SET", f"{self.base}:bot:{record['id']}", json.dumps(record))

    @asynccontextmanager
    async def runtime(self, record):
        async with Bot(self.manager_token) as manager:
            token = await manager.get_managed_bot_token(user_id=record["id"])
        if token.partition(":")[0] != str(record["id"]):
            raise HTTPException(502, "Inconsistent bot identity")
        app = self.load(record, token)
        try:
            yield app
        finally:
            await app.http.close()

    async def connect(self, record):
        bid = record["id"]
        prefix = f"{self.origin}/api/franchise/{bid}"
        async with self.runtime(record) as app:
            async with app.make_bot() as child:
                profile = await child.get_me()
                if profile.id != bid or not profile.username:
                    raise HTTPException(502, "Bot profile unavailable")
                record["username"] = profile.username
                async with app.db.session():
                    await app.initialize_generation(profile.username)
                if not await child.set_webhook(
                    prefix + "/updates",
                    secret_token=record["secret"],
                    allowed_updates=app.dp.resolve_used_update_types(),
                    max_connections=1,
                ):
                    raise HTTPException(502, "Webhook unavailable")
            record["active"] = True
            record["mgram"] = False
            await self.save(record)
            if app.MGRAM_KEY:
                try:
                    code, response = await app.ext_post(
                        app.MGRAM_URL + "/tasks/webhook",
                        app._mgram_headers(),
                        {"url": prefix + "/events/mgram"},
                    )
                    signature = (response.get("data") or {}).get("secret")
                    if code == 200 and response.get("ok") and signature:
                        record["mgram"] = (
                            await self.redis(
                                "SET", app.DB_KEY + ":mgram:signature", signature
                            )
                            == "OK"
                        )
                        await self.save(record)
                except Exception:
                    logging.warning("MGram registration failed for partner %s", bid)

    async def card(self, manager, uid, record):
        bid = record["id"]
        config = self.partner_config(record, "")
        names = [
            name for key, name in PROVIDERS.items() if config[key.upper() + "_KEY"]
        ]
        status = "работает" if record["active"] else "на паузе"
        if record.get("suspended"):
            status = "приостановлен владельцем сети"
        if record.get("locked"):
            status = "остановлен после смены владельца"
        text = (
            f"🤖 @{record['username']} · {status}\nID бота — {bid}\n"
            f"Владелец — {record['owner']}\n\n"
            f"Настроенные ключи — {', '.join(names) or 'пока нет'}\n"
        )
        if config["MGRAM_KEY"]:
            text += (
                "Вебхук MGram — "
                + ("подключён" if record.get("mgram") else "требует проверки")
                + "\n"
            )
        rows = []
        if not record.get("locked") and (
            not record.get("suspended") or str(uid) == self.operator
        ):
            if record["active"]:
                text += (
                    "\nОткройте бота и нажмите /start. Управление доступно по /admin."
                )
                rows.append(
                    [
                        InlineKeyboardButton(
                            text="Открыть бота",
                            url=f"https://t.me/{record['username']}",
                        )
                    ]
                )
                rows.append([button("Пауза", f"pause:{bid}")])
            rows.append(
                [
                    button(
                        "Подключить заново" if record["active"] else "Запустить",
                        f"run:{bid}",
                    )
                ]
            )
        await manager.send_message(
            uid, text, reply_markup=keyboard(*rows) if rows else None
        )

    async def activate(self, manager, uid, record):
        try:
            await self.connect(record)
            return True
        except (TelegramAPIError, HTTPException, RuntimeError, TimeoutError):
            logging.warning("Activation failed for bot %s", record["id"])
            await manager.send_message(
                uid, "Не удалось завершить подключение. Повторите запуск в «Мои боты»."
            )
            await self.card(manager, uid, record)
            return False

    async def provision(self, manager, event, update_id):
        owner, child = event.user, event.bot_user
        bid = child.id
        if (
            not child.is_bot
            or owner.is_bot
            or str(bid) in (self.primary_id, self.manager_id)
        ):
            return
        record = await self.find(bid)
        if record and record.get("update") == update_id:
            return
        if record and record["owner"] != owner.id:
            # Never transfer existing users and balances to a different owner.
            record.update(active=False, locked=True, update=update_id)
            await self.save(record)
            await manager.send_message(
                int(self.operator), f"Смена владельца бота {bid}. Работа остановлена."
            )
            return
        if not record:
            record = {
                "id": bid,
                "username": child.username,
                "owner": owner.id,
                "active": False,
                "secret": secrets.token_urlsafe(32),
            }
            await self.save(record)
        for group in ("all", f"owner:{owner.id}"):
            await self.redis("ZADD", f"{self.base}:{group}", bid, bid)
        if not record.get("locked") and not record.get("paused"):
            if not await self.activate(manager, owner.id, record):
                return
        await self.card(manager, owner.id, record)
        record["update"] = update_id
        await self.save(record)

    async def listing(self, manager, uid, network, page):
        if network and str(uid) != self.operator:
            return
        group = "all" if network else f"owner:{uid}"
        ids = await self.redis(
            "ZREVRANGE", f"{self.base}:{group}", page * 8, page * 8 + 8
        )
        rows = []
        for bid in ids[:8]:
            record = await self.find(int(bid))
            if record and (network or record["owner"] == uid):
                icon = "🟢" if record["active"] else "⏸"
                rows.append([button(f"{icon} @{record['username']}", f"bot:{bid}")])
        nav = []
        cmd = "all" if network else "mine"
        if page:
            nav.append(button("Назад", f"{cmd}:{page - 1}"))
        if len(ids) > 8:
            nav.append(button("Далее", f"{cmd}:{page + 1}"))
        if nav:
            rows.append(nav)
        await manager.send_message(
            uid,
            "Выберите бота" if rows else "Ботов пока нет.",
            reply_markup=keyboard(*rows) if rows else None,
        )

    async def handle(self, manager, update):
        if update.managed_bot:
            return await self.provision(manager, update.managed_bot, update.update_id)
        c = update.callback_query
        m = c.message if c else update.message
        if not m or m.chat.type != "private":
            return
        uid = m.chat.id
        if c:
            await manager.answer_callback_query(c.id)
            if c.from_user.id != uid or not re.fullmatch(
                r"(bot|pause|run|mine|all):[0-9]{1,16}", c.data or ""
            ):
                return
            action, number = c.data.split(":")
            if action in ("mine", "all"):
                return await self.listing(manager, uid, action == "all", int(number))
            record = await self.find(int(number))
            if not record or (record["owner"] != uid and str(uid) != self.operator):
                return await manager.send_message(uid, "Бот недоступен.")
            if not record.get("locked") and (
                not record.get("suspended") or str(uid) == self.operator
            ):
                if action == "pause":
                    record.update(
                        active=False, paused=True, suspended=str(uid) == self.operator
                    )
                    await self.save(record)
                elif action == "run":
                    record.update(paused=False, suspended=False)
                    if not await self.activate(manager, uid, record):
                        return
            return await self.card(manager, uid, record)
        if m.managed_bot_created:
            return  # managed_bot carries authoritative owner information
        if m.text in (MY_BOTS, "/bots", ALL_BOTS):
            return await self.listing(manager, uid, m.text == ALL_BOTS, 0)
        rows = [
            [
                KeyboardButton(
                    text="➕ Создать бота",
                    request_managed_bot=KeyboardButtonRequestManagedBot(
                        request_id=1, suggested_name="Flowly"
                    ),
                )
            ],
            [KeyboardButton(text=MY_BOTS)],
        ]
        if str(uid) == self.operator:
            rows.append([KeyboardButton(text=ALL_BOTS)])
        await manager.send_message(
            uid,
            "🤖 Франшиза Flowly\n\nСоздайте своего бота с заданиями, приглашениями и поддержкой. "
            "Выберите имя в Telegram и подтвердите создание. Вы получите ссылку и доступ к админке.\n\n"
            "У каждого бота своя база. Интеграции подключает владелец сети. Не отправляйте токены в чат.",
            reply_markup=ReplyKeyboardMarkup(keyboard=rows, resize_keyboard=True),
        )

    async def manager(self, request: Request):
        self.check_config()
        require(request.headers.get(HEADER, ""), self.secret)
        update = Update.model_validate(await request.json())
        async with Bot(self.manager_token) as manager:
            await self.handle(manager, update)
        return {"ok": True}

    async def active(self, bid):
        self.check_config()
        record = await self.find(bid)
        if not record or not record["active"] or record.get("locked"):
            return None
        return record

    async def updates(self, bid: int, request: Request):
        record = await self.active(bid)
        if not record:
            return {"ok": True}
        require(request.headers.get(HEADER, ""), record["secret"])
        async with self.runtime(record) as app:
            return await app.webhook(request)

    async def events(self, bid: int, provider: str, request: Request):
        record = await self.active(bid)
        if not record or provider not in PROVIDERS:
            raise HTTPException(404)
        cfg = self.partner_config(record, "")
        if not cfg[provider.upper() + "_KEY"]:
            raise HTTPException(404)
        if provider != "mgram":
            require(request.query_params.get("key", ""), cfg["PROVIDER_SECRET"])
        async with self.runtime(record) as app:
            return await app.provider_hook(provider, request, key=record["secret"])

    async def maintenance(self, bid: int, request: Request):
        secret = self.shared["CRON_SECRET"]
        require(
            request.headers.get("authorization", ""),
            "Bearer " + secret if secret else "",
        )
        record = await self.active(bid)
        if not record:
            raise HTTPException(404)
        async with self.runtime(record) as app:
            return await app.cron(request)
