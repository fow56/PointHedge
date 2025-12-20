# Деплой Point Hedge Sniper на свой сервер

## Требования
- Ubuntu 22.04+ / Debian 12+
- Python 3.11+
- PostgreSQL 14+
- 1GB RAM минимум

## Быстрая установка

```bash
# 1. Скачать проект
git clone <your-repo> /opt/pointhedge
cd /opt/pointhedge

# 2. Создать .env
cp .env.example .env
nano .env  # заполнить свои ключи

# 3. Запустить установку
cd deploy
sudo bash setup.sh

# 4. Запустить бота
sudo systemctl start pointhedge
```

## Ручная установка

```bash
# Установить Python и PostgreSQL
apt update && apt install -y python3.11 python3.11-venv postgresql

# Создать базу данных
sudo -u postgres createuser pointhedge
sudo -u postgres createdb pointhedge -O pointhedge

# Настроить проект
cd /opt/pointhedge
python3.11 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Запустить
python main.py
```

## Управление

```bash
# Статус
sudo systemctl status pointhedge

# Логи в реальном времени
sudo journalctl -u pointhedge -f

# Перезапуск
sudo systemctl restart pointhedge

# Остановка
sudo systemctl stop pointhedge
```

## Переменные окружения (.env)

| Переменная | Описание | Обязательно |
|------------|----------|-------------|
| TELEGRAM_BOT_TOKEN | Токен бота от @BotFather | Да |
| TELEGRAM_CHAT_ID | ID чата для уведомлений | Да |
| BYBIT_API_KEY | API ключ Bybit | Да |
| BYBIT_API_SECRET | API секрет Bybit | Да |
| DATABASE_URL | PostgreSQL connection string | Да |
| PROXY_URL | HTTP прокси для Bybit | Нет |

## Прокси для Bybit (из России)

Если Bybit заблокирован, добавь в `.env`:
```
PROXY_URL=http://user:pass@proxy-host:port
```

Рекомендуемые прокси-провайдеры:
- Residential proxy (лучше)
- VPS в Нидерландах/Германии с squid
