# bot.py
import os
import logging
import asyncio
import aiosqlite
from datetime import datetime, timedelta
import json

import httpx
from aiohttp import web

from aiogram import Bot, Dispatcher, F, types
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import CommandStart, Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    Message, CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup,
    LabeledPrice, PreCheckoutQuery, SuccessfulPayment,
)
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from dotenv import load_dotenv

# --- 1. НАСТРОЙКА И КОНФИГУРАЦИЯ ---
load_dotenv()
logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
AGENT_OS_URL = os.getenv("AGENT_OS_URL")
AGENT_ID = os.getenv("AGENT_ID")
OS_SECURITY_KEY = os.getenv("OS_SECURITY_KEY")

# Пакеты токенов (stars : tokens) - загружаем из .env
def load_token_packages():
    packages_str = os.getenv("TOKEN_PACKAGES", "1:100000,100:250000,200:600000")
    packages = {}
    for pair in packages_str.split(","):
        stars, tokens = pair.strip().split(":")
        packages[int(stars)] = int(tokens)
    return packages

TOKEN_PACKAGES = load_token_packages()

TEST_USER_IDS = [int(uid) for uid in os.getenv("TEST_USER_IDS", "").split(",") if uid.strip()]

WEB_SERVER_HOST = os.getenv("WEB_SERVER_HOST", "127.0.0.1")
WEB_SERVER_PORT = int(os.getenv("WEB_SERVER_PORT", 8080))
BASE_WEBHOOK_URL = os.getenv("BASE_WEBHOOK_URL")
WEBHOOK_PATH = "/webhook"

# --- Инициализация ключевых объектов ---
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="Markdown"))
dp = Dispatcher()
# Создаем HTTP клиент в глобальной области видимости
http_client = httpx.AsyncClient(timeout=60.0)

# --- 2. УПРАВЛЕНИЕ БАЗОЙ ДАННЫХ ПОДПИСОК ---
DB_NAME = "subscriptions.db"

async def init_db():
    async with aiosqlite.connect(DB_NAME) as db:
        # Создаем новую таблицу с токенами
        await db.execute("""
            CREATE TABLE IF NOT EXISTS user_credits (
                user_id INTEGER PRIMARY KEY,
                tokens_balance INTEGER NOT NULL DEFAULT 0,
                tokens_used INTEGER NOT NULL DEFAULT 0,
                last_reset_date TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
        """)
        await db.commit()

async def check_and_reset_tokens(user_id: int):
    """Проверяет и обнуляет токены если прошел месяц"""
    async with aiosqlite.connect(DB_NAME) as db:
        async with db.execute("SELECT last_reset_date FROM user_credits WHERE user_id = ?", (user_id,)) as cursor:
            row = await cursor.fetchone()
            if row:
                last_reset = datetime.fromisoformat(row[0])
                now = datetime.now()
                # Проверяем прошел ли месяц
                if (now.year > last_reset.year) or (now.year == last_reset.year and now.month > last_reset.month):
                    # Обнуляем токены и обновляем дату
                    await db.execute(
                        "UPDATE user_credits SET tokens_balance = 0, tokens_used = 0, last_reset_date = ? WHERE user_id = ?",
                        (now.isoformat(), user_id)
                    )
                    await db.commit()
                    logging.info(f"Токены пользователя {user_id} обнулены (новый месяц)")

async def check_subscription(user_id: int) -> bool:
    """Проверяет есть ли у пользователя токены"""
    # Тестовые пользователи всегда имеют доступ
    if user_id in TEST_USER_IDS:
        return True

    await check_and_reset_tokens(user_id)

    async with aiosqlite.connect(DB_NAME) as db:
        async with db.execute("SELECT tokens_balance FROM user_credits WHERE user_id = ?", (user_id,)) as cursor:
            row = await cursor.fetchone()
            if row and row[0] > 0:
                return True
    return False

async def add_tokens(user_id: int, tokens: int):
    """Добавляет токены пользователю"""
    now = datetime.now()
    async with aiosqlite.connect(DB_NAME) as db:
        # Проверяем есть ли запись
        async with db.execute("SELECT tokens_balance FROM user_credits WHERE user_id = ?", (user_id,)) as cursor:
            row = await cursor.fetchone()
            if row:
                # Добавляем токены к существующему балансу
                await db.execute(
                    "UPDATE user_credits SET tokens_balance = tokens_balance + ? WHERE user_id = ?",
                    (tokens, user_id)
                )
            else:
                # Создаем новую запись
                await db.execute(
                    "INSERT INTO user_credits (user_id, tokens_balance, tokens_used, last_reset_date, created_at) VALUES (?, ?, 0, ?, ?)",
                    (user_id, tokens, now.isoformat(), now.isoformat())
                )
        await db.commit()
    logging.info(f"Пользователю {user_id} добавлено {tokens} токенов")

async def deduct_tokens(user_id: int, tokens: int) -> bool:
    """Списывает токены у пользователя. Возвращает True если успешно"""
    async with aiosqlite.connect(DB_NAME) as db:
        async with db.execute("SELECT tokens_balance FROM user_credits WHERE user_id = ?", (user_id,)) as cursor:
            row = await cursor.fetchone()
            if row and row[0] >= tokens:
                await db.execute(
                    "UPDATE user_credits SET tokens_balance = tokens_balance - ?, tokens_used = tokens_used + ? WHERE user_id = ?",
                    (tokens, tokens, user_id)
                )
                await db.commit()
                return True
    return False

async def get_subscription_info(user_id: int) -> dict | None:
    """Получает информацию о кредитах пользователя"""
    # Тестовые пользователи
    if user_id in TEST_USER_IDS:
        return {"is_test": True, "tokens_balance": None, "tokens_used": None}

    await check_and_reset_tokens(user_id)

    async with aiosqlite.connect(DB_NAME) as db:
        async with db.execute("SELECT tokens_balance, tokens_used, last_reset_date FROM user_credits WHERE user_id = ?", (user_id,)) as cursor:
            row = await cursor.fetchone()
            if row:
                return {
                    "is_test": False,
                    "tokens_balance": row[0],
                    "tokens_used": row[1],
                    "last_reset_date": datetime.fromisoformat(row[2]),
                    "is_active": row[0] > 0
                }
    return None

# --- 3. УПРАВЛЕНИЕ СОСТОЯНИЕМ (FSM) ---
class UserState(StatesGroup):
    session_id = State()

# --- 4. КЛИЕНТ ДЛЯ ВЗАИМОДЕЙСТВИЯ С AGENTOS API ---
async def get_agent_sessions(user_id: int, page: int = 1, limit: int = 5):
    try:
        response = await http_client.get(f"{AGENT_OS_URL}/sessions", params={
            "user_id": str(user_id),
            "limit": limit,
            "page": page,
            "sort_order": "desc"
        }, headers={"Authorization": f"Bearer {OS_SECURITY_KEY}"})
        response.raise_for_status()
        json_data = response.json()
        return json_data.get("data", []), json_data.get("total", 0)
    except httpx.HTTPError as e:
        logging.error(f"Ошибка при получении сессий AgentOS: {e}")
        return [], 0

async def delete_agent_session(session_id: str):
    try:
        response = await http_client.delete(f"{AGENT_OS_URL}/sessions/{session_id}", headers={"Authorization": f"Bearer {OS_SECURITY_KEY}"})
        response.raise_for_status()
        return True
    except httpx.HTTPError as e:
        logging.error(f"Ошибка при удалении сессии {session_id}: {e}")
        return False

async def agent_chat(user_id: int, message: str, session_id: str | None, bot_message: Message):
    data = {"user_id": str(user_id), "message": message, "stream": "true"}
    if session_id: data["session_id"] = session_id
    full_response = ""
    last_edit_time = asyncio.get_event_loop().time()
    total_tokens_used = 0

    try:
        async with http_client.stream("POST", f"{AGENT_OS_URL}/agents/{AGENT_ID}/runs", data=data, headers={"Authorization": f"Bearer {OS_SECURITY_KEY}"}) as response:
            response.raise_for_status()
            async for chunk in response.aiter_text():
                if not chunk.strip():
                    continue
                logging.debug(f"Chunk: {chunk[:100]}")

                # Обрабатываем SSE формат
                for line in chunk.split('\n'):
                    line = line.strip()
                    if line.startswith("data:"):
                        data_str = line[5:].strip()
                        if not data_str or data_str == "[DONE]":
                            continue
                        try:
                            data_json = json.loads(data_str)
                            event_type = data_json.get("event")

                            # Логируем все события для отладки
                            logging.info(f"Событие: {event_type}, данные: {str(data_json)[:200]}")

                            if event_type == "RunContent":
                                content_chunk = data_json.get("content", "")
                                if content_chunk:
                                    full_response += content_chunk
                                    current_time = asyncio.get_event_loop().time()
                                    if current_time - last_edit_time > 1.0:
                                        await bot_message.edit_text(full_response + "...")
                                        last_edit_time = current_time

                            # Извлекаем метрики токенов из разных возможных событий
                            elif event_type == "RunMetrics":
                                metrics = data_json.get("metrics", {})
                                total_tokens_used = metrics.get("total_tokens", 0)
                                logging.info(f"RunMetrics - Токены: {total_tokens_used}")

                            elif event_type == "RunResponse":
                                # Иногда метрики в RunResponse
                                metrics = data_json.get("metrics", {})
                                if metrics:
                                    total_tokens_used = metrics.get("total_tokens", 0)
                                    logging.info(f"RunResponse - Токены: {total_tokens_used}")

                            # Проверяем наличие метрик в любом событии
                            if "metrics" in data_json and total_tokens_used == 0:
                                metrics = data_json.get("metrics", {})
                                if "total_tokens" in metrics:
                                    total_tokens_used = metrics["total_tokens"]
                                    logging.info(f"Найдены метрики в {event_type}: {total_tokens_used}")

                        except json.JSONDecodeError as e:
                            logging.warning(f"JSON decode error: {e}, data: {data_str[:100]}")

        # Списываем токены у пользователя (только для не-тестовых)
        if user_id not in TEST_USER_IDS and total_tokens_used > 0:
            success = await deduct_tokens(user_id, total_tokens_used)
            if not success:
                logging.warning(f"Не удалось списать {total_tokens_used} токенов у пользователя {user_id}")

        logging.info(f"Финальный ответ длиной {len(full_response)} символов, токенов: {total_tokens_used}")
        await bot_message.edit_text(full_response or "Агент завершил работу, но не предоставил ответ.")
    except httpx.HTTPStatusError as e:
        await bot_message.edit_text(f"❌ *Ошибка сервера агента:* `{e.response.status_code}`. Попробуйте позже.")
    except httpx.RequestError as e:
        await bot_message.edit_text(f"❌ *Ошибка подключения к агенту.* Убедитесь, что сервер AgentOS запущен.\n`{e}`")

# --- 5. ОБРАБОТЧИКИ КОМАНД, СООБЩЕНИЙ И MIDDLEWARE ---
class SubscriptionMiddleware:
    async def __call__(self, handler, event: Message | CallbackQuery, data):
        if isinstance(event, Message) and event.text and event.text.startswith(("/start", "/subscribe")):
            return await handler(event, data)
        if isinstance(event, (CallbackQuery, PreCheckoutQuery)):
            return await handler(event, data)
        if isinstance(event, Message) and event.successful_payment:
            return await handler(event, data)
        user_id = event.from_user.id
        if not await check_subscription(user_id):
            keyboard = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="💰 Купить токены", callback_data="buy_tokens")]])
            if isinstance(event, Message):
                await event.answer("⚠️ *Недостаточно токенов.*\n\nДля использования AI-агента необходимо купить токены.", reply_markup=keyboard)
            elif isinstance(event, CallbackQuery):
                await event.message.answer("⚠️ *Недостаточно токенов.*\n\nДля использования AI-агента необходимо купить токены.", reply_markup=keyboard)
                await event.answer()
            return
        return await handler(event, data)

@dp.message(CommandStart())
async def handle_start(message: Message, state: FSMContext):
    await state.clear()
    user_id = message.from_user.id
    if await check_subscription(user_id):
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="💬 Новая сессия", callback_data="menu_new")],
            [InlineKeyboardButton(text="🗂 Мои сессии", callback_data="menu_sessions")],
            [InlineKeyboardButton(text="⭐️ Моя подписка", callback_data="menu_subscription")],
            [InlineKeyboardButton(text="ℹ️ О боте", callback_data="menu_about")]
        ])
        await message.answer(
            f"👋 Добро пожаловать, {message.from_user.first_name}!\n\n"
            f"Я — ваш личный *'Финансовый Алхимик'*.\n\n"
            f"Выберите действие из меню ниже:",
            reply_markup=keyboard
        )
    else:
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="💰 Купить токены", callback_data="buy_tokens")]])
        await message.answer(
            f"👋 Привет, {message.from_user.first_name}!\n\n"
            f"Я — *'Финансовый Алхимик'*, AI-эксперт по нестандартным способам достижения финансовой свободы.\n\n"
            f"Для начала работы купите токены.\n\n"
            f"💎 Доступные пакеты:\n"
            f"• 100K токенов - 1 ★\n"
            f"• 250K токенов - 100 ★\n"
            f"• 600K токенов - 200 ★\n\n"
            f"ℹ️ Токены обнуляются каждый месяц, если не использованы.",
            reply_markup=keyboard
        )

@dp.message(Command("menu"))
async def handle_menu(message: Message):
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="💬 Новая сессия", callback_data="menu_new")],
        [InlineKeyboardButton(text="🗂 Мои сессии", callback_data="menu_sessions")],
        [InlineKeyboardButton(text="⭐️ Моя подписка", callback_data="menu_subscription")],
        [InlineKeyboardButton(text="ℹ️ О боте", callback_data="menu_about")]
    ])
    await message.answer("📋 *Главное меню*\n\nВыберите действие:", reply_markup=keyboard)

@dp.callback_query(F.data == "menu_new")
async def handle_menu_new(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.message.edit_text("🔄 Начата новая сессия. Все предыдущие контексты сброшены. Задавайте ваш первый вопрос.")
    await callback.answer()

@dp.callback_query(F.data == "menu_sessions")
async def handle_menu_sessions(callback: CallbackQuery):
    await callback.message.delete()
    await show_sessions_page(callback.from_user.id, 1, callback.message)
    await callback.answer()

@dp.callback_query(F.data == "menu_about")
async def handle_menu_about(callback: CallbackQuery):
    about_text = (
        "ℹ️ *О боте 'Финансовый Алхимик'*\n\n"
        "Я — AI-ассистент, специализирующийся на нестандартных способах достижения финансовой свободы.\n\n"
        "*Доступные команды:*\n"
        "• /start - Главное меню\n"
        "• /menu - Показать меню\n"
        "• /new - Начать новую сессию\n"
        "• /sessions - Список ваших сессий\n"
        "• /subscribe - Оформить подписку"
    )
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="◀️ Назад в меню", callback_data="back_to_menu")]
    ])
    await callback.message.edit_text(about_text, reply_markup=keyboard)
    await callback.answer()

@dp.callback_query(F.data == "menu_subscription")
async def handle_menu_subscription(callback: CallbackQuery):
    sub_info = await get_subscription_info(callback.from_user.id)

    if sub_info and sub_info.get("is_test"):
        text = (
            "💳 *Ваш баланс*\n\n"
            "🧪 *Тестовый доступ* (без ограничений)\n\n"
            "Вы находитесь в списке тестовых пользователей и имеете неограниченный доступ."
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="◀️ Назад в меню", callback_data="back_to_menu")]
        ])
    elif sub_info and sub_info.get("is_active"):
        balance = sub_info["tokens_balance"]
        used = sub_info["tokens_used"]
        reset_date = sub_info["last_reset_date"]

        # Форматируем токены красиво
        def format_tokens(tokens):
            if tokens >= 1000:
                return f"{tokens // 1000}K"
            return str(tokens)

        text = (
            "💳 *Ваш баланс*\n\n"
            f"💎 *Токенов осталось:* {format_tokens(balance)} ({balance:,})\n"
            f"📊 *Использовано:* {format_tokens(used)} ({used:,})\n"
            f"📅 *Обнуление:* {reset_date.strftime('%d.%m.%Y')}\n\n"
        )

        if balance < 10000:
            text += "⚠️ Баланс заканчивается! Пополните токены."

        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="💰 Купить токены", callback_data="buy_tokens")],
            [InlineKeyboardButton(text="◀️ Назад в меню", callback_data="back_to_menu")]
        ])
    else:
        text = (
            "💳 *Ваш баланс*\n\n"
            "❌ *Токенов:* 0\n\n"
            "Купите токены для использования AI-агента."
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="💰 Купить токены", callback_data="buy_tokens")],
            [InlineKeyboardButton(text="◀️ Назад в меню", callback_data="back_to_menu")]
        ])

    await callback.message.edit_text(text, reply_markup=keyboard)
    await callback.answer()

@dp.message(Command("balance"))
async def handle_balance_command(message: Message):
    """Показывает баланс токенов"""
    sub_info = await get_subscription_info(message.from_user.id)

    if sub_info and sub_info.get("is_test"):
        text = (
            "💳 *Ваш баланс*\n\n"
            "🧪 *Тестовый доступ* (без ограничений)"
        )
        await message.answer(text)
    elif sub_info and sub_info.get("is_active"):
        balance = sub_info["tokens_balance"]
        used = sub_info["tokens_used"]

        # Форматируем токены красиво
        def format_tokens(tokens):
            if tokens >= 1000:
                return f"{tokens // 1000}K"
            return str(tokens)

        text = (
            "💳 *Ваш баланс*\n\n"
            f"💎 *Токенов осталось:* {format_tokens(balance)} ({balance:,})\n"
            f"📊 *Использовано:* {format_tokens(used)} ({used:,})"
        )

        if balance < 10000:
            text += "\n\n⚠️ Баланс заканчивается!"
            keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="💰 Купить токены", callback_data="buy_tokens")]
            ])
            await message.answer(text, reply_markup=keyboard)
        else:
            await message.answer(text)
    else:
        text = "💳 *Ваш баланс*\n\n❌ *Токенов:* 0"
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="💰 Купить токены", callback_data="buy_tokens")]
        ])
        await message.answer(text, reply_markup=keyboard)

@dp.callback_query(F.data == "back_to_menu")
async def handle_back_to_menu(callback: CallbackQuery):
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="💬 Новая сессия", callback_data="menu_new")],
        [InlineKeyboardButton(text="🗂 Мои сессии", callback_data="menu_sessions")],
        [InlineKeyboardButton(text="⭐️ Моя подписка", callback_data="menu_subscription")],
        [InlineKeyboardButton(text="ℹ️ О боте", callback_data="menu_about")]
    ])
    await callback.message.edit_text("📋 *Главное меню*\n\nВыберите действие:", reply_markup=keyboard)
    await callback.answer()

@dp.callback_query(F.data == "buy_tokens")
@dp.message(Command("buy"))
async def handle_buy_tokens(event: Message | CallbackQuery):
    """Показывает пакеты токенов для покупки"""
    buttons = []
    for stars, tokens in TOKEN_PACKAGES.items():
        tokens_k = tokens // 1000
        buttons.append([InlineKeyboardButton(
            text=f"💎 {tokens_k}K токенов - {stars} ★",
            callback_data=f"package_{stars}"
        )])

    keyboard = InlineKeyboardMarkup(inline_keyboard=buttons)
    text = (
        "💰 *Покупка токенов*\n\n"
        "Выберите пакет токенов:\n\n"
        "ℹ️ Токены сбрасываются каждый месяц, если вы их не использовали."
    )

    if isinstance(event, CallbackQuery):
        await event.message.edit_text(text, reply_markup=keyboard)
        await event.answer()
    else:
        await event.answer(text, reply_markup=keyboard)

@dp.callback_query(F.data.startswith("package_"))
async def handle_package_selection(callback: CallbackQuery):
    """Обрабатывает выбор пакета"""
    stars = int(callback.data.split("_")[1])
    tokens = TOKEN_PACKAGES[stars]
    tokens_k = tokens // 1000

    prices = [LabeledPrice(label=f"{tokens_k}K токенов", amount=stars)]
    chat_id = callback.message.chat.id

    await bot.send_invoice(
        chat_id=chat_id,
        title="Токены для Финансового Алхимика",
        description=f"Пакет {tokens_k}K токенов для использования AI-агента.",
        payload=f"tokens_{stars}_{tokens}",
        currency="XTR",
        prices=prices
    )
    await callback.answer()

@dp.pre_checkout_query()
async def pre_checkout_query_handler(pre_checkout_query: PreCheckoutQuery):
    await pre_checkout_query.answer(ok=True)

@dp.message(F.successful_payment)
async def successful_payment_handler(message: Message):
    """Обрабатывает успешную оплату"""
    payload = message.successful_payment.invoice_payload

    # Извлекаем количество токенов из payload
    if payload.startswith("tokens_"):
        parts = payload.split("_")
        tokens = int(parts[2])

        await add_tokens(message.from_user.id, tokens)

        tokens_k = tokens // 1000
        await message.answer(
            f"🎉 *Оплата прошла успешно!*\n\n"
            f"На ваш счет зачислено *{tokens_k}K токенов*.\n\n"
            f"Теперь вы можете задавать вопросы агенту!"
        )

@dp.message(Command("new"))
async def handle_new_session(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("🔄 Начата новая сессия. Все предыдущие контексты сброшены. Задавайте ваш первый вопрос.")

@dp.message(Command("sessions"))
async def handle_list_sessions(message: Message):
    await show_sessions_page(message.from_user.id, 1, message)

async def show_sessions_page(user_id: int, page: int, message: Message):
    sessions, total = await get_agent_sessions(user_id, page=page, limit=5)
    if not sessions and page == 1:
        await message.answer("🗂️ У вас пока нет сохраненных сессий. Просто начните диалог, и первая сессия будет создана автоматически.")
        return

    # Если API не вернул total, вычисляем на основе количества сессий
    if total == 0 and sessions:
        total = len(sessions) if len(sessions) < 5 else (page * 5 + 1)

    buttons = []
    for session in sessions:
        session_id = session.get('session_id')
        s_name = session.get('session_name', 'Без имени')
        # Укорачиваем название чтобы поместилось с кнопкой удаления
        s_name = (s_name[:35] + "...") if len(s_name) > 38 else s_name
        # Название и кнопка удаления в одном ряду
        buttons.append([
            InlineKeyboardButton(text=f"💬 {s_name}", callback_data=f"select_{session_id}"),
            InlineKeyboardButton(text="❌", callback_data=f"delete_{session_id}")
        ])

    # Кнопки пагинации
    total_pages = max(1, (total + 4) // 5) if total > 0 else 1
    nav_buttons = []
    if page > 1:
        nav_buttons.append(InlineKeyboardButton(text="◀️", callback_data=f"page_{page-1}"))
    # Показываем кнопку вперед только если есть еще сессии
    if len(sessions) >= 5:
        nav_buttons.append(InlineKeyboardButton(text="▶️", callback_data=f"page_{page+1}"))
    if nav_buttons:
        buttons.append(nav_buttons)

    keyboard = InlineKeyboardMarkup(inline_keyboard=buttons)
    page_info = f" (стр. {page})" if len(sessions) >= 5 or page > 1 else ""
    text = f"🗂️ *Ваши сессии*{page_info}\n\nВыберите сессию для продолжения:"
    await message.answer(text, reply_markup=keyboard)

@dp.callback_query(F.data.startswith("select_"))
async def handle_select_session(callback: CallbackQuery, state: FSMContext):
    session_id = callback.data.split("_", 1)[1]
    await state.update_data(session_id=session_id)
    await callback.message.edit_text(f"✅ Сессия *`{session_id[:8]}`* выбрана. Можете продолжать диалог.")
    await callback.answer()

@dp.callback_query(F.data.startswith("delete_"))
async def handle_delete_session(callback: CallbackQuery, state: FSMContext):
    session_id = callback.data.split("_", 1)[1]
    success = await delete_agent_session(session_id)
    if success:
        # Очищаем состояние если удалили активную сессию
        user_data = await state.get_data()
        if user_data.get("session_id") == session_id:
            await state.clear()
        await callback.answer("✅ Сессия удалена", show_alert=True)
        # Обновляем список
        await callback.message.delete()
        await show_sessions_page(callback.from_user.id, 1, callback.message)
    else:
        await callback.answer("❌ Ошибка при удалении сессии", show_alert=True)

@dp.callback_query(F.data.startswith("page_"))
async def handle_page_navigation(callback: CallbackQuery):
    page = int(callback.data.split("_")[1])
    await callback.message.delete()
    await show_sessions_page(callback.from_user.id, page, callback.message)
    await callback.answer()

@dp.message(F.text)
async def handle_text_message(message: Message, state: FSMContext):
    user_data = await state.get_data()
    session_id = user_data.get("session_id")
    bot_message = await message.answer("🤔 Алхимик размышляет...")
    await agent_chat(message.from_user.id, message.text, session_id, bot_message)

# --- 6. ЗАПУСК БОТА ЧЕРЕЗ ВЕБХУК ---
async def on_startup(bot: Bot):
    await init_db()
    webhook_url = f"{BASE_WEBHOOK_URL}{WEBHOOK_PATH}"
    await bot.set_webhook(webhook_url)
    logging.info(f"Вебхук установлен на {webhook_url}")

async def on_shutdown(bot: Bot):
    logging.info("Остановка...")
    await bot.delete_webhook()
    await http_client.aclose()
    logging.info("Вебхук удален и HTTP-клиент закрыт.")

async def main():
    dp.startup.register(on_startup)
    dp.shutdown.register(on_shutdown)

    dp.message.middleware(SubscriptionMiddleware())
    dp.callback_query.middleware(SubscriptionMiddleware())
    
    app = web.Application()
    webhook_requests_handler = SimpleRequestHandler(dispatcher=dp, bot=bot)
    webhook_requests_handler.register(app, path=WEBHOOK_PATH)
    setup_application(app, dp, bot=bot)
    
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host=WEB_SERVER_HOST, port=WEB_SERVER_PORT)
    await site.start()
    
    logging.info(f"Сервер БОТА запущен на http://{WEB_SERVER_HOST}:{WEB_SERVER_PORT}")
    await asyncio.Event().wait()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logging.info("Бот остановлен.")