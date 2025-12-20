# Установка Point Hedge Sniper на локальный компьютер

## Требования
- Python 3.10 или 3.11
- PostgreSQL (опционально, можно без БД)
- Windows / macOS / Linux

## Шаг 1: Скачать проект

**Вариант A - через Git:**
```bash
git clone https://github.com/YOUR_USERNAME/point-hedge-sniper.git
cd point-hedge-sniper
```

**Вариант B - скачать ZIP:**
1. Нажми кнопку "Download as zip" в Replit (три точки → Download as zip)
2. Распакуй архив
3. Открой папку в терминале

## Шаг 2: Создать виртуальное окружение

```bash
# Windows
python -m venv venv
venv\Scripts\activate

# macOS/Linux
python3 -m venv venv
source venv/bin/activate
```

## Шаг 3: Установить зависимости

```bash
pip install -r requirements.txt
```

Или вручную:
```bash
pip install aiohttp pybit pyyaml asyncpg numpy beautifulsoup4 aiogram aiogram-dialog python-dateutil python-dotenv
```

## Шаг 4: Настроить переменные окружения

Создай файл `.env` в папке проекта:

```env
# Bybit API (обязательно для реальной торговли)
BYBIT_API_KEY=твой_api_key
BYBIT_API_SECRET=твой_api_secret

# Telegram бот (опционально)
TELEGRAM_BOT_TOKEN=токен_от_BotFather
TELEGRAM_CHAT_ID=твой_chat_id

# PostgreSQL (опционально, для сохранения сделок)
DATABASE_URL=postgresql://user:password@localhost:5432/pointhedge
```

**Для Windows** можно задать переменные так:
```cmd
set BYBIT_API_KEY=твой_api_key
set BYBIT_API_SECRET=твой_api_secret
```

## Шаг 5: Настроить settings.yaml

Отредактируй `settings.yaml`:
- `mode.current: simulation` - для тестов
- `mode.current: trade` - для реальной торговли
- Настрой токены, стоп-лоссы и т.д.

## Шаг 6: Запустить бота

```bash
python main.py
```

## Без PostgreSQL

Если не хочешь ставить PostgreSQL:
1. Закомментируй или удали `DATABASE_URL` из переменных
2. Бот будет работать, но без сохранения истории сделок

## Проверка что Bybit API работает

После запуска в логах должно быть:
```
Bybit (Direct API): 500+ USDT токенов
```

А НЕ:
```
Direct API: заблокирован (403)
```

## Автозапуск (Windows)

Создай файл `start_bot.bat`:
```bat
@echo off
cd C:\путь\к\point-hedge-sniper
call venv\Scripts\activate
python main.py
pause
```

## Автозапуск (Linux/macOS)

Создай файл `start_bot.sh`:
```bash
#!/bin/bash
cd /путь/к/point-hedge-sniper
source venv/bin/activate
python main.py
```

Сделай исполняемым: `chmod +x start_bot.sh`

## Проблемы?

1. **ModuleNotFoundError** - убедись что активировал venv и установил зависимости
2. **Ошибка PostgreSQL** - удали DATABASE_URL если не нужна БД
3. **Bybit 403** - проверь VPN/прокси, возможно твой провайдер блокирует

## Telegram админка

После запуска бота:
1. Найди @pointhedgebot (или твой бот)
2. Напиши /start
3. Управляй через меню
