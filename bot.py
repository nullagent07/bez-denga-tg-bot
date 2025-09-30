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
SUBSCRIPTION_PRICE = int(os.getenv("SUBSCRIPTION_PRICE_STARS", 10))
SUBSCRIPTION_DURATION = int(os.getenv("SUBSCRIPTION_DURATION_DAYS", 30))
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
        await db.execute("CREATE TABLE IF NOT EXISTS subscriptions (user_id INTEGER PRIMARY KEY, end_date TEXT NOT NULL)")
        await db.commit()

async def check_subscription(user_id: int) -> bool:
    # Тестовые пользователи всегда имеют доступ
    if user_id in TEST_USER_IDS:
        return True
    async with aiosqlite.connect(DB_NAME) as db:
        async with db.execute("SELECT end_date FROM subscriptions WHERE user_id = ?", (user_id,)) as cursor:
            row = await cursor.fetchone()
            if row:
                return datetime.fromisoformat(row[0]) > datetime.now()
    return False

async def update_subscription(user_id: int, days: int):
    async with aiosqlite.connect(DB_NAME) as db:
        # Проверяем есть ли уже подписка
        async with db.execute("SELECT end_date FROM subscriptions WHERE user_id = ?", (user_id,)) as cursor:
            row = await cursor.fetchone()
            if row:
                # Если подписка есть и еще активна, добавляем дни к существующей дате
                existing_end = datetime.fromisoformat(row[0])
                if existing_end > datetime.now():
                    end_date = existing_end + timedelta(days=days)
                else:
                    # Если подписка истекла, начинаем с текущей даты
                    end_date = datetime.now() + timedelta(days=days)
            else:
                # Новая подписка
                end_date = datetime.now() + timedelta(days=days)

        await db.execute("INSERT INTO subscriptions (user_id, end_date) VALUES (?, ?) ON CONFLICT(user_id) DO UPDATE SET end_date = excluded.end_date", (user_id, end_date.isoformat()))
        await db.commit()
    logging.info(f"Подписка для пользователя {user_id} продлена до {end_date}.")

async def get_subscription_info(user_id: int) -> dict | None:
    # Тестовые пользователи
    if user_id in TEST_USER_IDS:
        return {"is_test": True, "end_date": None, "days_left": None}

    async with aiosqlite.connect(DB_NAME) as db:
        async with db.execute("SELECT end_date FROM subscriptions WHERE user_id = ?", (user_id,)) as cursor:
            row = await cursor.fetchone()
            if row:
                end_date = datetime.fromisoformat(row[0])
                now = datetime.now()
                is_active = end_date > now
                days_left = (end_date - now).days if is_active else 0
                return {
                    "is_test": False,
                    "end_date": end_date,
                    "days_left": days_left,
                    "is_active": is_active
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
        })
        response.raise_for_status()
        json_data = response.json()
        return json_data.get("data", []), json_data.get("total", 0)
    except httpx.HTTPError as e:
        logging.error(f"Ошибка при получении сессий AgentOS: {e}")
        return [], 0

async def delete_agent_session(session_id: str):
    try:
        response = await http_client.delete(f"{AGENT_OS_URL}/sessions/{session_id}")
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
    try:
        async with http_client.stream("POST", f"{AGENT_OS_URL}/agents/{AGENT_ID}/runs", data=data) as response:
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
                            if data_json.get("event") == "RunContent":
                                content_chunk = data_json.get("content", "")
                                if content_chunk:
                                    full_response += content_chunk
                                    current_time = asyncio.get_event_loop().time()
                                    if current_time - last_edit_time > 1.0:
                                        await bot_message.edit_text(full_response + "...")
                                        last_edit_time = current_time
                        except json.JSONDecodeError as e:
                            logging.warning(f"JSON decode error: {e}, data: {data_str[:100]}")

        logging.info(f"Финальный ответ длиной {len(full_response)} символов")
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
            keyboard = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text=f"🚀 Оформить ({SUBSCRIPTION_PRICE} ★)", callback_data="subscribe")]])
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
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text=f"🚀 Оформить подписку ({SUBSCRIPTION_PRICE} ★)", callback_data="subscribe")]])
        await message.answer(f"👋 Привет, {message.from_user.first_name}!\n\nЯ — 'Финансовый Алхимик', эксперт по нестандартным способам достижения финансовой свободы.\n\nДля доступа к моим знаниям необходима подписка. Стоимость: *{SUBSCRIPTION_PRICE} Telegram Stars* на *{SUBSCRIPTION_DURATION} дней*.", reply_markup=keyboard)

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
            "⭐️ *Ваша подписка*\n\n"
            "🧪 *Тестовый доступ* (без ограничений)\n\n"
            "Вы находитесь в списке тестовых пользователей и имеете неограниченный доступ ко всем функциям бота."
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="◀️ Назад в меню", callback_data="back_to_menu")]
        ])
    elif sub_info and sub_info.get("is_active"):
        end_date = sub_info["end_date"]
        days_left = sub_info["days_left"]

        text = (
            "⭐️ *Ваша подписка*\n\n"
            f"✅ *Статус:* Активна\n"
            f"📅 *Действует до:* {end_date.strftime('%d.%m.%Y %H:%M')}\n"
            f"⏳ *Осталось дней:* {days_left}\n\n"
        )

        if days_left <= 3:
            text += "⚠️ Подписка скоро истечёт. Не забудьте продлить!"

        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔄 Продлить подписку", callback_data="subscribe")],
            [InlineKeyboardButton(text="◀️ Назад в меню", callback_data="back_to_menu")]
        ])
    else:
        text = (
            "⭐️ *Ваша подписка*\n\n"
            "❌ *Статус:* Не активна\n\n"
            "Оформите подписку для доступа ко всем функциям бота."
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text=f"🚀 Оформить ({SUBSCRIPTION_PRICE} ★)", callback_data="subscribe")],
            [InlineKeyboardButton(text="◀️ Назад в меню", callback_data="back_to_menu")]
        ])

    await callback.message.edit_text(text, reply_markup=keyboard)
    await callback.answer()

@dp.message(Command("subscription"))
async def handle_subscription_command(message: Message):
    sub_info = await get_subscription_info(message.from_user.id)

    if sub_info and sub_info.get("is_test"):
        text = (
            "⭐️ *Ваша подписка*\n\n"
            "🧪 *Тестовый доступ* (без ограничений)\n\n"
            "Вы находитесь в списке тестовых пользователей."
        )
        await message.answer(text)
    elif sub_info and sub_info.get("is_active"):
        end_date = sub_info["end_date"]
        days_left = sub_info["days_left"]

        text = (
            "⭐️ *Ваша подписка*\n\n"
            f"✅ *Статус:* Активна\n"
            f"📅 *Действует до:* {end_date.strftime('%d.%m.%Y %H:%M')}\n"
            f"⏳ *Осталось дней:* {days_left}\n\n"
        )

        if days_left <= 3:
            text += "⚠️ Подписка скоро истечёт!"
            keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔄 Продлить подписку", callback_data="subscribe")]
            ])
            await message.answer(text, reply_markup=keyboard)
        else:
            await message.answer(text)
    else:
        text = (
            "⭐️ *Ваша подписка*\n\n"
            "❌ *Статус:* Не активна"
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text=f"🚀 Оформить ({SUBSCRIPTION_PRICE} ★)", callback_data="subscribe")]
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

@dp.callback_query(F.data == "subscribe")
@dp.message(Command("subscribe"))
async def handle_subscribe(event: Message | CallbackQuery):
    prices = [LabeledPrice(label=f"Подписка на {SUBSCRIPTION_DURATION} дней", amount=SUBSCRIPTION_PRICE)]
    chat_id = event.chat.id if isinstance(event, Message) else event.message.chat.id
    await bot.send_invoice(chat_id=chat_id, title="Подписка на Финансового Алхимика", description=f"Доступ к агенту на {SUBSCRIPTION_DURATION} дней.", payload="monthly_subscription", currency="XTR", prices=prices)
    if isinstance(event, CallbackQuery):
        await event.answer()

@dp.pre_checkout_query()
async def pre_checkout_query_handler(pre_checkout_query: PreCheckoutQuery):
    await pre_checkout_query.answer(ok=True)

@dp.message(F.successful_payment)
async def successful_payment_handler(message: Message):
    await update_subscription(message.from_user.id, SUBSCRIPTION_DURATION)
    await message.answer(f"🎉 *Оплата прошла успешно!*\n\nВаша подписка активна на {SUBSCRIPTION_DURATION} дней. Теперь вы можете задавать мне вопросы.")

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