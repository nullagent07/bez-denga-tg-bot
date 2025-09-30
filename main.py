# bot.py (или main.py в вашем случае)
import os
import logging
import asyncio
import aiosqlite
from datetime import datetime, timedelta
import json

import httpx
from aiohttp import web  # ### ИЗМЕНЕНИЕ 1: Импортируем aiohttp

from aiogram import Bot, Dispatcher, F, types
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import CommandStart, Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    Message,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LabeledPrice,
    PreCheckoutQuery,
    SuccessfulPayment,
)
# ### ИЗМЕНЕНИЕ 2: Импортируем обработчик для aiohttp
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from dotenv import load_dotenv

# --- 1. НАСТРОЙКА И КОНФИГУРАЦИЯ ---

load_dotenv()
logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
AGENT_OS_URL = os.getenv("AGENT_OS_URL")
AGENT_ID = os.getenv("AGENT_ID")
SUBSCRIPTION_PRICE = int(os.getenv("SUBSCRIPTION_PRICE_STARS", 10))
SUBSCRIPTION_DURATION = int(os.getenv("SUBSCRIPTION_DURATION_DAYS", 30))

# ### ИЗМЕНЕНИЕ 3: Загружаем настройки вебхука
WEB_SERVER_HOST = os.getenv("WEB_SERVER_HOST", "127.0.0.1")
WEB_SERVER_PORT = int(os.getenv("WEB_SERVER_PORT", 8080))
BASE_WEBHOOK_URL = os.getenv("BASE_WEBHOOK_URL")
WEBHOOK_PATH = "/webhook" # Путь, который будет слушать наш бот

# Инициализация бота и диспетчера
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="Markdown"))
dp = Dispatcher()
http_client = httpx.AsyncClient(timeout=60.0)

# --- 2. УПРАВЛЕНИЕ БАЗОЙ ДАННЫХ ПОДПИСОК ---

DB_NAME = "subscriptions.db"

async def init_db():
    """Инициализирует базу данных для хранения подписок."""
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS subscriptions (
                user_id INTEGER PRIMARY KEY,
                end_date TEXT NOT NULL
            )
            """
        )
        await db.commit()

async def check_subscription(user_id: int) -> bool:
    """Проверяет, активна ли подписка у пользователя."""
    async with aiosqlite.connect(DB_NAME) as db:
        async with db.execute(
            "SELECT end_date FROM subscriptions WHERE user_id = ?", (user_id,)
        ) as cursor:
            row = await cursor.fetchone()
            if row:
                end_date = datetime.fromisoformat(row[0])
                return end_date > datetime.now()
    return False

async def update_subscription(user_id: int, days: int):
    """Добавляет или продлевает подписку пользователя."""
    end_date = datetime.now() + timedelta(days=days)
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute(
            """
            INSERT INTO subscriptions (user_id, end_date) VALUES (?, ?)
            ON CONFLICT(user_id) DO UPDATE SET end_date = excluded.end_date
            """,
            (user_id, end_date.isoformat()),
        )
        await db.commit()
    logging.info(f"Подписка для пользователя {user_id} обновлена до {end_date}.")

# --- 3. УПРАВЛЕНИЕ СОСТОЯНИЕМ (FSM) ---

class UserState(StatesGroup):
    """Хранит ID текущей сессии для пользователя."""
    session_id = State()

# --- 4. КЛИЕНТ ДЛЯ ВЗАИМОДЕЙСТВИЯ С AGENTOS API ---

async def get_agent_sessions(user_id: int):
    """Получает список сессий для пользователя из AgentOS."""
    try:
        response = await http_client.get(
            f"{AGENT_OS_URL}/sessions", params={"user_id": str(user_id), "limit": 10}
        )
        response.raise_for_status()
        return response.json().get("data", [])
    except httpx.HTTPError as e:
        logging.error(f"Ошибка при получении сессий AgentOS: {e}")
        return []

async def agent_chat(user_id: int, message: str, session_id: str | None, bot_message: Message):
    """Отправляет сообщение агенту и стримит ответ."""
    data = {"user_id": str(user_id), "message": message, "stream": "true"}
    if session_id:
        data["session_id"] = session_id

    full_response = ""
    try:
        async with http_client.stream(
            "POST",
            f"{AGENT_OS_URL}/agents/{AGENT_ID}/runs",
            data=data,
        ) as response:
            response.raise_for_status()
            async for chunk in response.aiter_text():
                if chunk.strip().startswith("data:"):
                    line = chunk.strip()[5:].strip()
                    if '"event": "RunContent"' in line and '"content":' in line:
                        try:
                            data_json = json.loads(line)
                            content_chunk = data_json.get("content", "")
                            full_response += content_chunk
                            if len(full_response) % 20 == 0:
                                await bot_message.edit_text(full_response + "...")
                        except json.JSONDecodeError:
                            pass
        
        await bot_message.edit_text(full_response or "Агент завершил работу, но не предоставил ответ.")

    except httpx.HTTPStatusError as e:
        await bot_message.edit_text(f"❌ *Ошибка сервера агента:* `{e.response.status_code}`. Попробуйте позже.")
    except httpx.RequestError as e:
        await bot_message.edit_text(f"❌ *Ошибка подключения к агенту.* Убедитесь, что сервер AgentOS запущен.\n`{e}`")


# --- 5. ОБРАБОТЧИКИ КОМАНД И СООБЩЕНИЙ ---

class SubscriptionMiddleware:
    async def __call__(self, handler, event: Message | CallbackQuery, data):
        if isinstance(event, Message) and event.text and event.text.startswith(("/start", "/subscribe")):
            return await handler(event, data)
        if isinstance(event, (CallbackQuery, PreCheckoutQuery, SuccessfulPayment)):
             return await handler(event, data)

        user_id = event.from_user.id
        if not await check_subscription(user_id):
            keyboard = InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text=f"🚀 Оформить ({SUBSCRIPTION_PRICE} ★)", callback_data="subscribe")]]
            )
            if isinstance(event, Message):
                await event.answer("⚠️ *Доступ ограничен.*\n\nДля использования этого бота необходима активная подписка.", reply_markup=keyboard)
            elif isinstance(event, CallbackQuery):
                await event.message.answer("⚠️ *Доступ ограничен.*\n\nДля использования этого бота необходима активная подписка.", reply_markup=keyboard)
                await event.answer()
            return
        
        return await handler(event, data)

@dp.message(CommandStart())
async def handle_start(message: Message, state: FSMContext):
    await state.clear()
    user_id = message.from_user.id
    if await check_subscription(user_id):
        await message.answer(
            f"👋 Добро пожаловать, {message.from_user.first_name}!\n\n"
            "Вы снова с нами! Ваша подписка активна. "
            "Я — ваш личный 'Финансовый Алхимик'.\n\n"
            "Начните новый диалог или выберите существующий с помощью команды /sessions."
        )
    else:
        keyboard = InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text=f"🚀 Оформить подписку ({SUBSCRIPTION_PRICE} ★)", callback_data="subscribe")]]
        )
        await message.answer(
            f"👋 Привет, {message.from_user.first_name}!\n\n"
            "Я — 'Финансовый Алхимик', эксперт по нестандартным способам достижения финансовой свободы.\n\n"
            f"Для доступа к моим знаниям необходима подписка. Стоимость: *{SUBSCRIPTION_PRICE} Telegram Stars* на *{SUBSCRIPTION_DURATION} дней*.",
            reply_markup=keyboard,
        )

@dp.callback_query(F.data == "subscribe")
@dp.message(Command("subscribe"))
async def handle_subscribe(event: Message | CallbackQuery):
    prices = [LabeledPrice(label=f"Подписка на {SUBSCRIPTION_DURATION} дней", amount=SUBSCRIPTION_PRICE)]
    
    chat_id = event.chat.id if isinstance(event, Message) else event.message.chat.id
    
    await bot.send_invoice(
        chat_id=chat_id,
        title="Подписка на Финансового Алхимика",
        description=f"Доступ к агенту на {SUBSCRIPTION_DURATION} дней.",
        payload="monthly_subscription",
        currency="XTR",
        prices=prices,
    )
    if isinstance(event, CallbackQuery):
        await event.answer()

@dp.pre_checkout_query()
async def pre_checkout_query_handler(pre_checkout_query: PreCheckoutQuery):
    await pre_checkout_query.answer(ok=True)

@dp.message(F.successful_payment)
async def successful_payment_handler(message: Message):
    user_id = message.from_user.id
    await update_subscription(user_id, SUBSCRIPTION_DURATION)
    await message.answer(
        "🎉 *Оплата прошла успешно!*\n\n"
        f"Ваша подписка активна на {SUBSCRIPTION_DURATION} дней. Теперь вы можете задавать мне вопросы.\n\n"
        "Начните с ваших текущих ресурсов и целей, и я помогу вам найти скрытые возможности!"
    )

@dp.message(Command("new"))
async def handle_new_session(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("🔄 Начата новая сессия. Все предыдущие контексты сброшены. Задавайте ваш первый вопрос.")

@dp.message(Command("sessions"))
async def handle_list_sessions(message: Message, state: FSMContext):
    user_id = message.from_user.id
    sessions = await get_agent_sessions(user_id)

    if not sessions:
        await message.answer("🗂️ У вас пока нет сохраненных сессий. Просто начните диалог, и первая сессия будет создана автоматически.")
        return

    buttons = []
    for session in sessions:
        session_id = session.get('session_id')
        session_name = session.get('session_name', 'Без имени')
        if len(session_name) > 50:
            session_name = session_name[:47] + "..."
        buttons.append([InlineKeyboardButton(text=session_name, callback_data=f"session_{session_id}")])

    keyboard = InlineKeyboardMarkup(inline_keyboard=buttons)
    await message.answer("🗂️ *Выберите сессию для продолжения:*", reply_markup=keyboard)

@dp.callback_query(F.data.startswith("session_"))
async def handle_select_session(callback: CallbackQuery, state: FSMContext):
    session_id = callback.data.split("_")[1]
    await state.update_data(session_id=session_id)
    await callback.message.edit_text(f"✅ Сессия *`{session_id[:8]}`* выбрана. Можете продолжать диалог.")
    await callback.answer()

@dp.message(F.text)
async def handle_text_message(message: Message, state: FSMContext):
    user_data = await state.get_data()
    session_id = user_data.get("session_id")
    bot_message = await message.answer("🤔 Алхимик размышляет...")
    
    await agent_chat(
        user_id=message.from_user.id,
        message=message.text,
        session_id=session_id,
        bot_message=bot_message
    )


DB_NAME = "subscriptions.db"

async def init_db():
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS subscriptions (
                user_id INTEGER PRIMARY KEY,
                end_date TEXT NOT NULL
            )
            """
        )
        await db.commit()

async def check_subscription(user_id: int) -> bool:
    async with aiosqlite.connect(DB_NAME) as db:
        async with db.execute(
            "SELECT end_date FROM subscriptions WHERE user_id = ?", (user_id,)
        ) as cursor:
            row = await cursor.fetchone()
            if row:
                end_date = datetime.fromisoformat(row[0])
                return end_date > datetime.now()
    return False

async def update_subscription(user_id: int, days: int):
    end_date = datetime.now() + timedelta(days=days)
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute(
            """
            INSERT INTO subscriptions (user_id, end_date) VALUES (?, ?)
            ON CONFLICT(user_id) DO UPDATE SET end_date = excluded.end_date
            """,
            (user_id, end_date.isoformat()),
        )
        await db.commit()
    logging.info(f"Подписка для пользователя {user_id} обновлена до {end_date}.")

class UserState(StatesGroup):
    session_id = State()

async def get_agent_sessions(user_id: int):
    try:
        response = await http_client.get(
            f"{AGENT_OS_URL}/sessions", params={"user_id": str(user_id), "limit": 10}
        )
        response.raise_for_status()
        return response.json().get("data", [])
    except httpx.HTTPError as e:
        logging.error(f"Ошибка при получении сессий AgentOS: {e}")
        return []

async def agent_chat(user_id: int, message: str, session_id: str | None, bot_message: Message):
    data = {"user_id": str(user_id), "message": message, "stream": "true"}
    if session_id:
        data["session_id"] = session_id

    full_response = ""
    try:
        async with http_client.stream(
            "POST",
            f"{AGENT_OS_URL}/agents/{AGENT_ID}/runs",
            data=data,
        ) as response:
            response.raise_for_status()
            async for chunk in response.aiter_text():
                if chunk.strip().startswith("data:"):
                    line = chunk.strip()[5:].strip()
                    if '"event": "RunContent"' in line and '"content":' in line:
                        try:
                            data_json = json.loads(line)
                            content_chunk = data_json.get("content", "")
                            full_response += content_chunk
                            if len(full_response) % 20 == 0:
                                await bot_message.edit_text(full_response + "...")
                        except json.JSONDecodeError:
                            pass
        
        await bot_message.edit_text(full_response or "Агент завершил работу, но не предоставил ответ.")

    except httpx.HTTPStatusError as e:
        await bot_message.edit_text(f"❌ *Ошибка сервера агента:* `{e.response.status_code}`. Попробуйте позже.")
    except httpx.RequestError as e:
        await bot_message.edit_text(f"❌ *Ошибка подключения к агенту.* Убедитесь, что сервер AgentOS запущен.\n`{e}`")

class SubscriptionMiddleware:
    async def __call__(self, handler, event: Message | CallbackQuery, data):
        if isinstance(event, Message) and event.text and event.text.startswith(("/start", "/subscribe")):
            return await handler(event, data)
        # Разрешаем все события связанные с оплатой
        if isinstance(event, (CallbackQuery, PreCheckoutQuery)) or hasattr(event, 'successful_payment'):
             return await handler(event, data)

        user_id = event.from_user.id
        if not await check_subscription(user_id):
            keyboard = InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text=f"🚀 Оформить ({SUBSCRIPTION_PRICE} ★)", callback_data="subscribe")]]
            )
            if isinstance(event, Message):
                await event.answer("⚠️ *Доступ ограничен.*\n\nДля использования этого бота необходима активная подписка.", reply_markup=keyboard)
            elif isinstance(event, CallbackQuery):
                await event.message.answer("⚠️ *Доступ ограничен.*\n\nДля использования этого бота необходима активная подписка.", reply_markup=keyboard)
                await event.answer()
            return
        
        return await handler(event, data)

# ... (все ваши обработчики @dp.message и @dp.callback_query остаются здесь без изменений)
@dp.message(CommandStart())
async def handle_start(message: Message, state: FSMContext):
    await state.clear()
    user_id = message.from_user.id
    if await check_subscription(user_id):
        await message.answer(
            f"👋 Добро пожаловать, {message.from_user.first_name}!\n\n"
            "Вы снова с нами! Ваша подписка активна. "
            "Я — ваш личный 'Финансовый Алхимик'.\n\n"
            "Начните новый диалог или выберите существующий с помощью команды /sessions."
        )
    else:
        keyboard = InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text=f"🚀 Оформить подписку ({SUBSCRIPTION_PRICE} ★)", callback_data="subscribe")]]
        )
        await message.answer(
            f"👋 Привет, {message.from_user.first_name}!\n\n"
            "Я — 'Финансовый Алхимик', эксперт по нестандартным способам достижения финансовой свободы.\n\n"
            f"Для доступа к моим знаниям необходима подписка. Стоимость: *{SUBSCRIPTION_PRICE} Telegram Stars* на *{SUBSCRIPTION_DURATION} дней*.",
            reply_markup=keyboard,
        )

@dp.callback_query(F.data == "subscribe")
@dp.message(Command("subscribe"))
async def handle_subscribe(event: Message | CallbackQuery):
    prices = [LabeledPrice(label=f"Подписка на {SUBSCRIPTION_DURATION} дней", amount=SUBSCRIPTION_PRICE)]
    chat_id = event.chat.id if isinstance(event, Message) else event.message.chat.id
    await bot.send_invoice(
        chat_id=chat_id,
        title="Подписка на Финансового Алхимика",
        description=f"Доступ к агенту на {SUBSCRIPTION_DURATION} дней.",
        payload="monthly_subscription",
        currency="XTR",
        prices=prices,
    )
    if isinstance(event, CallbackQuery):
        await event.answer()

@dp.pre_checkout_query()
async def pre_checkout_query_handler(pre_checkout_query: PreCheckoutQuery):
    await pre_checkout_query.answer(ok=True)

@dp.message(F.successful_payment)
async def successful_payment_handler(message: Message):
    user_id = message.from_user.id
    await update_subscription(user_id, SUBSCRIPTION_DURATION)
    await message.answer(
        "🎉 *Оплата прошла успешно!*\n\n"
        f"Ваша подписка активна на {SUBSCRIPTION_DURATION} дней. Теперь вы можете задавать мне вопросы.\n\n"
        "Начните с ваших текущих ресурсов и целей, и я помогу вам найти скрытые возможности!"
    )

@dp.message(Command("new"))
async def handle_new_session(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("🔄 Начата новая сессия. Все предыдущие контексты сброшены. Задавайте ваш первый вопрос.")

@dp.message(Command("sessions"))
async def handle_list_sessions(message: Message, state: FSMContext):
    user_id = message.from_user.id
    sessions = await get_agent_sessions(user_id)
    if not sessions:
        await message.answer("🗂️ У вас пока нет сохраненных сессий. Просто начните диалог, и первая сессия будет создана автоматически.")
        return
    buttons = []
    for session in sessions:
        session_id = session.get('session_id')
        session_name = session.get('session_name', 'Без имени')
        if len(session_name) > 50:
            session_name = session_name[:47] + "..."
        buttons.append([InlineKeyboardButton(text=session_name, callback_data=f"session_{session_id}")])
    keyboard = InlineKeyboardMarkup(inline_keyboard=buttons)
    await message.answer("🗂️ *Выберите сессию для продолжения:*", reply_markup=keyboard)

@dp.callback_query(F.data.startswith("session_"))
async def handle_select_session(callback: CallbackQuery, state: FSMContext):
    session_id = callback.data.split("_")[1]
    await state.update_data(session_id=session_id)
    await callback.message.edit_text(f"✅ Сессия *`{session_id[:8]}`* выбрана. Можете продолжать диалог.")
    await callback.answer()

@dp.message(F.text)
async def handle_text_message(message: Message, state: FSMContext):
    user_data = await state.get_data()
    session_id = user_data.get("session_id")
    bot_message = await message.answer("🤔 Алхимик размышляет...")
    await agent_chat(
        user_id=message.from_user.id,
        message=message.text,
        session_id=session_id,
        bot_message=bot_message
    )

# --- 6. ЗАПУСК БОТА ЧЕРЕЗ ВЕБХУК ---

# ### ИЗМЕНЕНИЕ 4: Функции для жизненного цикла веб-сервера
async def on_startup(bot: Bot):
    """Действия при старте: установка вебхука."""
    await init_db()
    webhook_url = f"{BASE_WEBHOOK_URL}{WEBHOOK_PATH}"
    await bot.set_webhook(webhook_url)
    logging.info(f"Вебхук установлен на {webhook_url}")

async def on_shutdown(bot: Bot):
    """Действия при остановке: удаление вебхука."""
    await bot.delete_webhook()
    logging.info("Вебхук удален.")

async def main():
    """Главная функция для запуска бота в режиме вебхука."""
    # Регистрируем функции startup и shutdown
    dp.startup.register(on_startup)
    dp.shutdown.register(on_shutdown)

    # Применяем middleware
    dp.message.middleware(SubscriptionMiddleware())
    dp.callback_query.middleware(SubscriptionMiddleware())
    
    # Создаем экземпляр веб-приложения
    app = web.Application()
    # Создаем обработчик вебхуков
    webhook_requests_handler = SimpleRequestHandler(
        dispatcher=dp,
        bot=bot,
    )
    # Регистрируем его в приложении
    webhook_requests_handler.register(app, path=WEBHOOK_PATH)
    # Связываем диспетчер и веб-приложение
    setup_application(app, dp, bot=bot)
    
    # Запускаем веб-сервер
    runner = web.AppRunner(app)
    await runner.setup()
    
    
    # Бесконечный цикл, чтобы приложение не закрывалось
    await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logging.info("Бот остановлен.")