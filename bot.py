"""
Telegram AI-бот + Userbot. Полный контроль аккаунта строго по промту.
Провайдер: GigaChat (PROVOD_API_KEY).
TON-кошелёк: tonutils + pytoniq. Fragment: fragment-api-py (опционально).
"""
import asyncio
import contextlib
import json
import logging
import os
import re
import time

from aiohttp import ClientSession, ClientTimeout, ClientError
from aiogram import Bot, Dispatcher, Router, F
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (Message, CallbackQuery, InlineKeyboardMarkup,
                           InlineKeyboardButton, DefaultBotProperties)

from telethon import TelegramClient, events, functions, types as tl_types
from telethon.sessions import StringSession
from telethon.errors import (SessionPasswordNeededError, PhoneCodeInvalidError,
                             PhoneCodeExpiredError, PasswordHashInvalidError)
from telethon.tl.functions.channels import CreateChannelRequest, JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest, SendReactionRequest
from telethon.tl.functions.account import UpdateProfileRequest, UpdateUsernameRequest
from telethon.tl.functions.photos import UploadProfilePhotoRequest
from telethon.tl.functions.contacts import AddContactRequest

# TON
from tonutils.client import TonClient
from tonutils.wallet import WalletV4R2
from tonutils.wallet.messages import (
    TONTransferBuilder,
    NFTTransferBuilder,
    JettonTransferBuilder,
)
from tonutils.utils import to_nano

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")


# ───────────────────────── НАСТРОЙКИ ─────────────────────────

def env(name, default=""):
    return (os.getenv(name) or default).strip()


BOT_TOKEN = env("BOT_TOKEN")
PROVOD_API_KEY = env("PROVOD_API_KEY")
PROVOD_BASE_URL = env("PROVOD_BASE_URL", "https://api.provod.ai/v1")
TELEGRAM_API_ID = int(env("TELEGRAM_API_ID", "0") or "0")
TELEGRAM_API_HASH = env("TELEGRAM_API_HASH")
ADMIN_IDS = {int(x) for x in env("ADMIN_IDS", "").split(",")
             if x.strip().lstrip("-").isdigit()}
DATA_DIR = env("DATA_DIR", ".")

# TON
TON_MNEMONIC = env("TON_MNEMONIC")
TON_NETWORK = env("TON_NETWORK", "mainnet")

# Fragment (опционально)
FRAGMENT_COOKIES = env("FRAGMENT_COOKIES")  # JSON-строка или файл
FRAGMENT_SEED = env("FRAGMENT_SEED", TON_MNEMONIC)
TONCENTER_API_KEY = env("TONCENTER_API_KEY")

CHAT_MODELS = ["GigaChat-3-Ultra", "GigaChat-2-Max", "GigaChat-2-Pro", "GigaChat-2-Lite"]


# ───────────────────────── ХРАНИЛИЩЕ ─────────────────────────

class Store:
    SECTIONS = ("userbot_sessions", "userbot_prompts", "userbot_modes",
                "userbot_allowed", "userbot_denied", "stats")

    def __init__(self):
        self.data = {s: {} for s in self.SECTIONS}
        self.dirty = False
        self.path = os.path.join(DATA_DIR, "data.json")
        self._lock = asyncio.Lock()

    def __getitem__(self, section):
        return self.data[section]

    async def load(self):
        if os.path.exists(self.path):
            with open(self.path, encoding="utf-8") as f:
                loaded = json.load(f)
            self.data.update(loaded)
            for s in self.SECTIONS:
                self.data.setdefault(s, {})

    async def flush(self):
        async with self._lock:
            if not self.dirty:
                return
            self.dirty = False
            raw = json.dumps(self.data, ensure_ascii=False)
            try:
                os.makedirs(DATA_DIR, exist_ok=True)
                with open(self.path + ".tmp", "w", encoding="utf-8") as f:
                    f.write(raw)
                os.replace(self.path + ".tmp", self.path)
            except Exception:
                self.dirty = True
                log.exception("Не удалось сохранить data.json")

    async def autoflush(self):
        while True:
            await asyncio.sleep(3)
            await self.flush()


store = Store()


def put(section, key, value):
    if value is None:
        store[section].pop(str(key), None)
    else:
        store[section][str(key)] = value
    store.dirty = True


# ───────────────────────── AI (только GigaChat) ─────────────────────────

http: ClientSession = None


async def call_ai(system: str, user_content: str, max_tokens: int = 2048) -> tuple[str, str]:
    if not PROVOD_API_KEY:
        raise RuntimeError("PROVOD_API_KEY не задан")
    if http is None or http.closed:
        raise RuntimeError("HTTP-сессия закрыта")

    last_err = None
    for model in CHAT_MODELS:
        payload = {
            "model": model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user_content},
            ],
            "temperature": 0.6,
            "max_tokens": max_tokens,
        }
        try:
            async with http.post(
                f"{PROVOD_BASE_URL}/chat/completions",
                headers={"Authorization": f"Bearer {PROVOD_API_KEY}",
                         "Accept": "application/json",
                         "Content-Type": "application/json"},
                json=payload,
                timeout=ClientTimeout(total=120),
            ) as r:
                body = await r.text()
                if r.status >= 400:
                    last_err = f"HTTP {r.status}: {body[:200]}"
                    log.warning("GigaChat %s: %s", model, last_err)
                    continue
                result = json.loads(body)
                reply = (result.get("choices") or [{}])[0].get("message", {}).get("content", "")
                if reply:
                    return reply.strip(), model
        except (ClientError, asyncio.TimeoutError) as e:
            last_err = str(e)
            log.warning("GigaChat %s сеть: %s", model, e)
            continue
        except Exception as e:
            last_err = str(e)
            log.warning("GigaChat %s: %s", model, e)
            continue

    raise RuntimeError(f"GigaChat недоступен: {last_err}")


# ───────────────────────── USERBOT: СОСТОЯНИЕ ─────────────────────────

userbot_clients: dict[int, TelegramClient] = {}
userbot_pending: dict[int, dict] = {}


class UserbotStates(StatesGroup):
    waiting_phone = State()
    waiting_code = State()
    waiting_2fa = State()
    waiting_prompt = State()


# ───────────────────────── USERBOT: ЯДРО ─────────────────────────

async def process_userbot_event(client: TelegramClient, event, uid: int):
    sess = store["userbot_sessions"].get(str(uid))
    if not sess or not sess.get("logged_in"):
        return

    prompt = store["userbot_prompts"].get(str(uid), "") or (
        "Ты AI-ассистент, отвечающий от имени владельца аккаунта. "
        "Отвечай кратко и по делу, веди себя как обычный пользователь Telegram.")

    mode = store["userbot_modes"].get(str(uid), "all")
    allowed = [str(x) for x in store["userbot_allowed"].get(str(uid), [])]
    denied = [str(x) for x in store["userbot_denied"].get(str(uid), [])]
    chat_id = event.chat_id

    if str(chat_id) in denied:
        return
    if mode == "whitelist" and str(chat_id) not in allowed:
        return

    try:
        sender = await event.get_sender()
    except Exception:
        sender = None

    if sender:
        name = f"{getattr(sender, 'first_name', '') or ''} {getattr(sender, 'last_name', '') or ''}".strip()
        username = f"@{sender.username}" if getattr(sender, 'username', None) else f"id:{getattr(sender, 'id', '?')}"
        sender_info = f"{name or username} ({username})"
    else:
        sender_info = "неизвестно"

    try:
        chat = await event.get_chat()
        chat_name = getattr(chat, 'title', None) or getattr(chat, 'first_name', None) or str(chat_id)
    except Exception:
        chat_name = str(chat_id)

    text = event.message.text or event.message.message or ""

    history = []
    try:
        async for msg in client.iter_messages(chat_id, limit=8, offset_id=event.message.id):
            history.append({
                "from": "Владелец" if msg.out else "Собеседник",
                "text": (msg.message or "")[:300],
            })
    except Exception:
        pass

    is_admin = uid in ADMIN_IDS
    in_whitelist = str(chat_id) in allowed

    ctx = f"""Чат: {chat_name} (id: {chat_id})
От: {sender_info}
Сообщение: {text}

Последние сообщения в чате:
{json.dumps(history, ensure_ascii=False, indent=2)}

ТВОЙ ОТВЕТ — СТРОГО ВАЛИДНЫЙ JSON, БЕЗ MARKDOWN, БЕЗ ПОЯСНЕНИЙ:
{{
  "actions": [
    {{"action": "reply", "text": "текст ответа"}},
    {{"action": "send_message", "chat": "@username или id", "text": "текст"}},
    {{"action": "create_group", "title": "Название", "users": ["@user1", "@user2"]}},
    {{"action": "join_chat", "link": "https://t.me/+invite или @username"}},
    {{"action": "leave_chat", "chat": "@username или id"}},
    {{"action": "get_user_info", "user": "@username"}},
    {{"action": "get_history", "chat": "@username", "limit": 20}},
    {{"action": "add_contact", "phone": "+79...", "first_name": "Имя"}},
    {{"action": "update_profile", "first_name": "...", "last_name": "...", "bio": "..."}},
    {{"action": "set_avatar", "url": "https://example.com/avatar.jpg"}},
    {{"action": "update_username", "username": "new_username"}},
    {{"action": "react", "emoji": "👍"}},
    {{"action": "forward", "to": "@username"}},
    {{"action": "delete"}},
    {{"action": "pin"}},
    {{"action": "execute_code", "code": "await client.send_message('@user', 'hi')"}},
    {{"action": "noop"}}
  ]
}}

ПРАВИЛА:
1. Обычный ответ — {{"action": "reply", "text": "..."}}
2. Можно комбинировать несколько действий
3. execute_code разрешён: {in_whitelist} (только в whitelist-чатах)
4. Действуй СТРОГО по системному промту
5. Если делать нечего — {{"actions": [{{"action": "noop"}}]}}
6. В execute_code доступны объекты: client, event, asyncio, functions, log,
   а также TON-объекты: TonClient, WalletV4R2, TONTransferBuilder,
   NFTTransferBuilder, JettonTransferBuilder, to_nano, os, json.
7. TON-кошелёк: мнемоника в os.getenv('TON_MNEMONIC').
   Пример отправки TON:
   "from tonutils.client import TonClient\nfrom tonutils.wallet import WalletV4R2\nfrom tonutils.wallet.messages import TONTransferBuilder\nfrom tonutils.utils import to_nano\nclient = TonClient(network='mainnet')\nwallet, _, _, _ = await WalletV4R2.from_mnemonic(client, os.getenv('TON_MNEMONIC'))\nawait wallet.send(TONTransferBuilder(destination='EQ...', amount=to_nano(0.1)))\nawait client.close()"
8. Для покупки username-NFT на Fragment используй fragment-api-py (если установлен).
   Пример описан в промте — если увидишь команду «купи username @xxx», выполни код с FragmentClient.
9. Для казино: отправляй команды ботам казино через send_message (например, "/bet 100").
10. Для смены аватарки: используй действие set_avatar с URL картинки.
11. Для смены юзернейма: действие update_username.
"""

    try:
        reply, model = await call_ai(prompt, ctx, max_tokens=1024)
        log.info("🤖 AI (%s) uid=%s: %s", model, uid, reply[:200])

        actions = extract_actions(reply)
        for action in actions:
            try:
                await execute_action(client, event, action, uid, in_whitelist)
            except Exception as e:
                log.error("Действие %s упало: %s", action.get("action"), e)
    except Exception as e:
        log.error("AI ошибка: %s", e)


def extract_actions(reply: str) -> list[dict]:
    for candidate in (reply, _strip_codeblock(reply)):
        try:
            data = json.loads(candidate)
            return _normalize_actions(data)
        except Exception:
            pass

    m = re.search(r"\{.*\"actions\".*\}", reply, re.S)
    if m:
        try:
            return _normalize_actions(json.loads(m.group(0)))
        except Exception:
            pass

    text = reply.strip()[:4000]
    return [{"action": "reply", "text": text}] if text else []


def _strip_codeblock(s: str) -> str:
    m = re.search(r"```(?:json)?\s*(.*?)```", s, re.S)
    return m.group(1).strip() if m else s


def _normalize_actions(data) -> list[dict]:
    if isinstance(data, list):
        return [a for a in data if isinstance(a, dict)]
    if isinstance(data, dict):
        if "actions" in data and isinstance(data["actions"], list):
            return [a for a in data["actions"] if isinstance(a, dict)]
        if "action" in data:
            return [data]
    return []


async def execute_action(client, event, action: dict, uid: int, in_whitelist: bool):
    act = action.get("action")
    if not act or act == "noop":
        return

    if act == "reply":
        text = (action.get("text") or "").strip()
        if text:
            await event.reply(text[:4096])

    elif act == "send_message":
        chat = action.get("chat")
        text = (action.get("text") or "").strip()
        if chat and text:
            await client.send_message(chat, text[:4096])

    elif act == "create_group":
        title = (action.get("title") or "Группа")[:128]
        users = action.get("users") or []
        result = await client(CreateChannelRequest(title=title, about="", megagroup=True))
        channel = result.chats[0]
        for u in users:
            try:
                entity = await client.get_entity(u)
                await client(functions.channels.InviteToChannelRequest(
                    channel=channel, users=[entity]))
            except Exception as e:
                log.warning("add %s: %s", u, e)
        await event.reply(f"✅ Группа «{title}» создана")

    elif act == "join_chat":
        link = action.get("link") or action.get("chat") or ""
        if not link:
            return
        try:
            if "+" in link or "joinchat" in link:
                h = link.split("/")[-1].lstrip("+")
                await client(ImportChatInviteRequest(h))
            else:
                username = link.split("/")[-1].lstrip("@")
                await client(JoinChannelRequest(username))
            await event.reply(f"✅ Вступил: {link}")
        except Exception as e:
            await event.reply(f"❌ Не смог: {e}")

    elif act == "leave_chat":
        chat = action.get("chat") or action.get("chat_id")
        if chat:
            try:
                await client.delete_dialog(chat)
                await event.reply(f"✅ Вышел из {chat}")
            except Exception as e:
                await event.reply(f"❌ {e}")

    elif act == "get_user_info":
        user = action.get("user")
        if user:
            try:
                e = await client.get_entity(user)
                info = (
                    f"👤 <b>{e.first_name or ''} {e.last_name or ''}</b>\n"
                    f"ID: <code>{e.id}</code>\n"
                    f"Username: @{e.username or '-'}\n"
                    f"Телефон: {e.phone or 'скрыт'}\n"
                    f"Био: {getattr(e, 'about', '-') or '-'}"
                )
                await event.reply(info, parse_mode="html")
            except Exception as e:
                await event.reply(f"Не нашёл: {e}")

    elif act == "get_history":
        chat = action.get("chat")
        limit = int(action.get("limit", 20))
        if chat:
            try:
                msgs = []
                async for msg in client.iter_messages(chat, limit=limit):
                    msgs.append(f"[{msg.date:%H:%M}] {'Я' if msg.out else 'Он'}: {(msg.message or '')[:100]}")
                await event.reply("\n".join(msgs)[:4000])
            except Exception as e:
                await event.reply(f"Ошибка: {e}")

    elif act == "add_contact":
        phone = action.get("phone")
        first_name = (action.get("first_name") or phone or "Contact")[:64]
        if phone:
            try:
                await client(AddContactRequest(
                    id=0, first_name=first_name, last_name="",
                    phone=phone, add_phone_privacy_exception=False))
                await event.reply(f"✅ Контакт {phone} добавлен")
            except Exception as e:
                await event.reply(f"❌ {e}")

    elif act == "update_profile":
        kwargs = {}
        for k in ("first_name", "last_name", "about"):
            if action.get(k):
                kwargs[k] = str(action[k])[:70]
        if action.get("bio") and "about" not in kwargs:
            kwargs["about"] = str(action["bio"])[:70]
        if kwargs:
            try:
                await client(UpdateProfileRequest(**kwargs))
                await event.reply("✅ Профиль обновлён")
            except Exception as e:
                await event.reply(f"❌ {e}")

    elif act == "update_username":
        username = (action.get("username") or "").strip().lstrip("@")
        if username:
            try:
                await client(UpdateUsernameRequest(username))
                await event.reply(f"✅ Юзернейм изменён на @{username}")
            except Exception as e:
                await event.reply(f"❌ Не удалось сменить юзернейм: {e}")

    elif act == "set_avatar":
        url = action.get("url")
        if url:
            try:
                async with http.get(url, timeout=ClientTimeout(total=60)) as r:
                    if r.status != 200:
                        raise Exception(f"HTTP {r.status}")
                    photo_bytes = await r.read()
                photo = await client.upload_file(photo_bytes, file_name="avatar.jpg")
                await client(UploadProfilePhotoRequest(file=photo))
                await event.reply("✅ Аватарка обновлена")
            except Exception as e:
                await event.reply(f"❌ Не удалось сменить аватарку: {e}")

    elif act == "react":
        try:
            await client(SendReactionRequest(
                peer=event.chat_id,
                msg_id=event.message.id,
                reaction=action.get("emoji") or "👍",
            ))
        except Exception as e:
            log.warning("react: %s", e)

    elif act == "forward":
        to = action.get("to")
        if to:
            try:
                await client.forward_messages(to, event.message)
            except Exception as e:
                log.warning("forward: %s", e)

    elif act == "delete":
        try:
            await event.message.delete()
        except Exception as e:
            log.warning("delete: %s", e)

    elif act == "pin":
        try:
            await client.pin_message(event.chat_id, event.message.id)
        except Exception as e:
            log.warning("pin: %s", e)

    elif act == "execute_code":
        if uid not in ADMIN_IDS:
            return
        if not in_whitelist:
            await event.reply("⚠️ execute_code разрешён только в whitelist-чатах. "
                              "Добавь чат: /allow " + str(event.chat_id))
            return
        code = (action.get("code") or "").strip()
        if not code:
            return
        try:
            ns = {
                "client": client,
                "event": event,
                "asyncio": asyncio,
                "functions": functions,
                "types": tl_types,
                "log": log,
                # TON
                "TonClient": TonClient,
                "WalletV4R2": WalletV4R2,
                "TONTransferBuilder": TONTransferBuilder,
                "NFTTransferBuilder": NFTTransferBuilder,
                "JettonTransferBuilder": JettonTransferBuilder,
                "to_nano": to_nano,
                "os": os,
                "json": json,
            }
            if "await " in code:
                wrapped = "async def _user_code():\n" + "\n".join(
                    "    " + line for line in code.split("\n"))
                exec(wrapped, ns)
                await ns["_user_code"]()
            else:
                exec(code, ns)
            log.info("✅ execute_code выполнен uid=%s", uid)
        except Exception as e:
            log.error("execute_code: %s", e)
            try:
                await event.reply(f"❌ Ошибка кода: {e}")
            except Exception:
                pass


# ───────────────────────── USERBOT: ЖИЗНЕННЫЙ ЦИКЛ ─────────────────────────

async def start_userbot(uid: int, session_str: str):
    old = userbot_clients.get(uid)
    if old:
        with contextlib.suppress(Exception):
            await old.disconnect()

    client = TelegramClient(StringSession(session_str), TELEGRAM_API_ID, TELEGRAM_API_HASH)
    await client.connect()

    if not await client.is_user_authorized():
        await client.disconnect()
        log.warning("Сессия uid=%s не авторизована — удаляю", uid)
        put("userbot_sessions", uid, None)
        return

    @client.on(events.NewMessage())
    async def _handler(event):
        try:
            await process_userbot_event(client, event, uid)
        except Exception as e:
            log.exception("Userbot handler: %s", e)

    userbot_clients[uid] = client
    log.info("✅ Userbot запущен для uid=%s", uid)


async def activate_userbot(m: Message, phone: str, session_str: str):
    uid = m.from_user.id
    put("userbot_sessions", uid, {
        "phone": phone, "session": session_str, "logged_in": True,
    })
    await start_userbot(uid, session_str)
    await m.answer(
        "✅ <b>Аккаунт подключён!</b>\n\n"
        "Задай промт: /prompt\n\n"
        "Примеры промтов:\n"
        "• <i>Ты мой личный секретарь. Отвечай вежливо, записывай важное.</i>\n"
        "• <i>Веди себя как обычный пользователь: ставь реакции, иногда шути.</i>\n"
        "• <i>Играй в казино-ботах: если видишь /bet — ставь 10 TON.</i>\n"
        "• <i>Купи username @xxx на Fragment за 50 TON (через execute_code).</i>\n"
        "• <i>Смени аватарку на эту ссылку: https://example.com/pic.jpg</i>\n\n"
        "⚠️ execute_code доступен только в whitelist-чатах (/allow).",
        parse_mode="HTML")


# ───────────────────────── BOT: КЛАВИАТУРЫ ─────────────────────────

router = Router()
dp = Dispatcher(storage=MemoryStorage())


def kb(*rows):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=t, callback_data=d) for t, d in row]
        for row in rows])


def main_menu():
    return kb(
        [("🔐 Войти в аккаунт", "ub:login"), ("🚪 Выйти", "ub:logout")],
        [("🎯 Промт", "ub:prompt"), ("🎛 Режим", "ub:mode")],
        [("✅ Разрешить чат", "ub:allow"), ("🚫 Запретить чат", "ub:deny")],
        [("📋 Мои сессии", "ub:sessions"), ("❓ Помощь", "ub:help")],
    )


# ───────────────────────── BOT: КОМАНДЫ ─────────────────────────

@router.message(Command("start"))
async def cmd_start(m: Message):
    if m.from_user.id not in ADMIN_IDS:
        await m.answer("⛔ Бот только для администраторов.")
        return
    await m.answer(
        "🤖 <b>AI Userbot — полный контроль аккаунта</b>\n\n"
        "Подключи аккаунт и задай промт — AI будет управлять им строго по правилам.\n\n"
        "<b>Что умеет AI:</b>\n"
        "• отвечать на сообщения и вести диалог\n"
        "• писать в любые чаты, создавать группы\n"
        "• вступать/выходить из чатов, приглашать людей\n"
        "• читать историю и инфо о пользователях\n"
        "• менять профиль, аватарку, юзернейм\n"
        "• ставить реакции, пересылать, удалять, закреплять\n"
        "• играть в казино-ботах (отправлять команды)\n"
        "• управлять TON-кошельком (переводы, NFT, jettons)\n"
        "• покупать username-NFT на Fragment (через fragment-api-py)\n"
        "• выполнять Python-код через execute_code (только в whitelist-чатах)\n\n"
        "<b>Команды:</b>\n"
        "/login /logout /prompt /mode /allow /deny /sessions",
        reply_markup=main_menu(), parse_mode="HTML")


@router.message(Command("help"))
async def cmd_help(m: Message):
    await cmd_start(m)


@router.callback_query(F.data == "ub:help")
async def cb_help(c: CallbackQuery):
    await c.message.edit_text(
        "📖 <b>Как пользоваться</b>\n\n"
        "1. /login — вход по номеру и коду\n"
        "2. /prompt — задай поведение AI\n"
        "3. /mode whitelist — отвечать только в разрешённых чатах\n"
        "4. /allow @user или /allow -1001234567890 — добавить чат\n"
        "5. AI сам отвечает на сообщения\n\n"
        "⚙️ execute_code доступен только в whitelist-чатах. "
        "Пример: «создай группу и пригласи @alice» — AI выполнит через execute_code.",
        reply_markup=kb([("◀️ Назад", "ub:back")]), parse_mode="HTML")


@router.callback_query(F.data == "ub:back")
async def cb_back(c: CallbackQuery):
    await c.message.edit_text("Главное меню", reply_markup=main_menu())


@router.callback_query(F.data == "ub:login")
async def cb_login(c: CallbackQuery, state: FSMContext):
    await c.message.delete()
    await cmd_login(c.message, state)


@router.callback_query(F.data == "ub:logout")
async def cb_logout(c: CallbackQuery):
    await c.message.delete()
    await cmd_logout(c.message)


# ─── /login ───
@router.message(Command("login"))
async def cmd_login(m: Message, state: FSMContext):
    if m.from_user.id not in ADMIN_IDS:
        return
    if not TELEGRAM_API_ID or not TELEGRAM_API_HASH:
        await m.answer("❌ TELEGRAM_API_ID/HASH не заданы в env.")
        return
    await state.set_state(UserbotStates.waiting_phone)
    await m.answer("📱 Пришли номер телефона в формате <code>+79123456789</code>",
                   parse_mode="HTML")


@router.message(UserbotStates.waiting_phone)
async def process_phone(m: Message, state: FSMContext):
    phone = re.sub(r"[\s\-()]", "", m.text.strip())
    if not phone.startswith("+"):
        phone = "+" + phone
    if not re.fullmatch(r"\+\d{10,15}", phone):
        await m.answer("❌ Неверный формат. Пример: +79123456789")
        return
    await state.update_data(phone=phone)
    await state.set_state(UserbotStates.waiting_code)
    await m.answer("📨 Пришли код из Telegram (5-6 цифр)")


@router.message(UserbotStates.waiting_code)
async def process_code(m: Message, state: FSMContext):
    code = re.sub(r"\D", "", m.text.strip())
    data = await state.get_data()
    phone = data.get("phone")

    client = TelegramClient(StringSession(), TELEGRAM_API_ID, TELEGRAM_API_HASH)
    await client.connect()

    try:
        await client.sign_in(phone, code)
    except SessionPasswordNeededError:
        userbot_pending[m.from_user.id] = {"client": client, "phone": phone}
        await state.set_state(UserbotStates.waiting_2fa)
        await m.answer("🔒 Введи пароль двухфакторной аутентификации")
        return
    except (PhoneCodeInvalidError, PhoneCodeExpiredError):
        await client.disconnect()
        await state.clear()
        await m.answer("❌ Неверный или просроченный код. /login заново.")
        return
    except Exception as e:
        await client.disconnect()
        await state.clear()
        await m.answer(f"❌ Ошибка: {e}")
        return

    session_str = str(client.session)
    await client.disconnect()
    await state.clear()
    await activate_userbot(m, phone, session_str)


@router.message(UserbotStates.waiting_2fa)
async def process_2fa(m: Message, state: FSMContext):
    password = m.text.strip()
    pending = userbot_pending.pop(m.from_user.id, None)
    if not pending:
        await state.clear()
        await m.answer("Сессия истекла. /login заново.")
        return

    client = pending["client"]
    phone = pending["phone"]

    try:
        if not client.is_connected():
            await client.connect()
        await client.sign_in(password=password)
        session_str = str(client.session)
        await client.disconnect()
        await state.clear()
        await activate_userbot(m, phone, session_str)
    except PasswordHashInvalidError:
        await client.disconnect()
        await state.clear()
        await m.answer("❌ Неверный пароль 2FA")
    except Exception as e:
        await client.disconnect()
        await state.clear()
        await m.answer(f"❌ Ошибка: {e}")


# ─── /logout ───
@router.message(Command("logout"))
async def cmd_logout(m: Message):
    if m.from_user.id not in ADMIN_IDS:
        return
    uid = m.from_user.id
    client = userbot_clients.pop(uid, None)
    if client:
        with contextlib.suppress(Exception):
            await client.disconnect()
    put("userbot_sessions", uid, None)
    await m.answer("✅ Вышел из аккаунта")


# ─── /prompt ───
@router.message(Command("prompt"))
async def cmd_prompt(m: Message, state: FSMContext):
    if m.from_user.id not in ADMIN_IDS:
        return
    current = store["userbot_prompts"].get(str(m.from_user.id), "(не задан)")
    await state.set_state(UserbotStates.waiting_prompt)
    await m.answer(
        f"🎯 <b>Текущий промт:</b>\n<i>{current[:3000]}</i>\n\n"
        "Пришли новый промт. AI будет строго следовать ему.",
        parse_mode="HTML")


@router.message(UserbotStates.waiting_prompt)
async def process_prompt(m: Message, state: FSMContext):
    put("userbot_prompts", m.from_user.id, m.text)
    await state.clear()
    await m.answer("✅ Промт установлен!")


# ─── /mode ───
@router.message(Command("mode"))
async def cmd_mode(m: Message):
    if m.from_user.id not in ADMIN_IDS:
        return
    cur = store["userbot_modes"].get(str(m.from_user.id), "all")
    await m.answer(
        f"🎛 <b>Текущий режим:</b> {cur}\n\n"
        "<b>all</b> — отвечать везде\n"
        "<b>whitelist</b> — только в разрешённых чатах (безопаснее)",
        reply_markup=kb(
            [("Все чаты", "mode:all"), ("Только whitelist", "mode:whitelist")],
            [("◀️ Меню", "ub:back")]
        ), parse_mode="HTML")


@router.callback_query(F.data.startswith("mode:"))
async def cb_mode(c: CallbackQuery):
    mode = c.data.split(":", 1)[1]
    put("userbot_modes", c.from_user.id, mode)
    await c.message.edit_text(f"✅ Режим: <b>{mode}</b>", parse_mode="HTML")


# ─── /allow /deny ───
@router.message(Command("allow"))
async def cmd_allow(m: Message):
    if m.from_user.id not in ADMIN_IDS:
        return
    parts = m.text.split(maxsplit=1)
    if len(parts) < 2:
        await m.answer("Использование: <code>/allow @username</code> или "
                       "<code>/allow -1001234567890</code>", parse_mode="HTML")
        return
    chat = parts[1].strip()
    uid = str(m.from_user.id)
    allowed = list(store["userbot_allowed"].get(uid, []))
    if chat not in allowed:
        allowed.append(chat)
    put("userbot_allowed", uid, allowed)
    await m.answer(f"✅ Разрешён: {chat}")


@router.message(Command("deny"))
async def cmd_deny(m: Message):
    if m.from_user.id not in ADMIN_IDS:
        return
    parts = m.text.split(maxsplit=1)
    if len(parts) < 2:
        await m.answer("Использование: <code>/deny @username</code> или "
                       "<code>/deny -1001234567890</code>", parse_mode="HTML")
        return
    chat = parts[1].strip()
    uid = str(m.from_user.id)
    denied = list(store["userbot_denied"].get(uid, []))
    if chat not in denied:
        denied.append(chat)
    put("userbot_denied", uid, denied)
    await m.answer(f"✅ Запрещён: {chat}")


# ─── /sessions ───
@router.message(Command("sessions"))
async def cmd_sessions(m: Message):
    if m.from_user.id not in ADMIN_IDS:
        return
    if not store["userbot_sessions"]:
        await m.answer("Нет сессий.")
        return
    lines = []
    for uid_str, sess in store["userbot_sessions"].items():
        active = "🟢" if int(uid_str) in userbot_clients else "🔴"
        lines.append(f"{active} uid={uid_str} тел={sess.get('phone', '?')}")
    await m.answer("\n".join(lines))


# ───────────────────────── ЗАПУСК ─────────────────────────

async def main():
    global http
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN не задан")
    if not PROVOD_API_KEY:
        raise RuntimeError("PROVOD_API_KEY не задан")

    http = ClientSession()
    await store.load()
    asyncio.create_task(store.autoflush())

    bot = Bot(token=BOT_TOKEN,
              default=DefaultBotProperties(parse_mode="HTML"))
    dp.include_router(router)

    for uid_str, sess in list(store["userbot_sessions"].items()):
        if sess.get("logged_in") and sess.get("session"):
            try:
                await start_userbot(int(uid_str), sess["session"])
            except Exception as e:
                log.error("Восстановление сессии uid=%s: %s", uid_str, e)

    log.info("✅ Бот запущен. Админы: %s", ADMIN_IDS)
    try:
        await dp.start_polling(bot)
    finally:
        for c in userbot_clients.values():
            with contextlib.suppress(Exception):
                await c.disconnect()
        await http.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Остановлен")