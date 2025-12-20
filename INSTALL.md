# Point Hedge Sniper - Installation Guide

## Requirements

- Python 3.11+
- PostgreSQL database
- Telegram bot
- Bybit API keys

## Quick Start

### 1. Install dependencies

```bash
pip install -r requirements.txt
```

Or using uv:
```bash
uv pip install -r requirements.txt
```

### 2. Create configuration file

```bash
cp .env.example .env
```

### 3. Fill in your data in `.env`

Open `.env` file and fill in:

```env
# Telegram bot (get from @BotFather)
TELEGRAM_BOT_TOKEN=your_bot_token
TELEGRAM_CHAT_ID=your_user_id

# Optional: channels for public notifications
TELEGRAM_UPBIT_CHANNEL_ID=-100xxxxxxxxxx
TELEGRAM_BITHUMB_CHANNEL_ID=-100xxxxxxxxxx

# Bybit API (get from bybit.com -> API Management)
BYBIT_API_KEY=your_key
BYBIT_API_SECRET=your_secret

# PostgreSQL database
DATABASE_URL=postgresql://user:password@host:5432/dbname
```

### 4. Create database tables

Tables are created automatically on first run.

### 5. Run the bot

```bash
python main.py
```

## Getting API Keys

### Telegram Bot
1. Open @BotFather in Telegram
2. Send `/newbot`
3. Follow instructions
4. Copy the token

### Telegram Chat ID
1. Open @userinfobot in Telegram
2. It will show your ID

### Telegram Channel ID
1. Create a channel
2. Add your bot as admin
3. Forward any message from channel to @userinfobot
4. The ID starts with `-100`

### Bybit API
1. Go to bybit.com -> Account -> API Management
2. Create new API key
3. Enable: Contract Trading (read/write)
4. Copy Key and Secret

## Configuration

Edit `settings.yaml` to customize:
- Leverage and position size
- Stop-loss and trailing stop
- Token blacklist
- Detector settings

Or use the Telegram admin bot (send /start to your bot).

## Running as Service (Linux)

Create systemd service:

```bash
sudo nano /etc/systemd/system/pointhedge.service
```

```ini
[Unit]
Description=Point Hedge Sniper
After=network.target

[Service]
Type=simple
User=your_user
WorkingDirectory=/path/to/bot
ExecStart=/usr/bin/python3 main.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Start:
```bash
sudo systemctl enable pointhedge
sudo systemctl start pointhedge
```

Check logs:
```bash
journalctl -u pointhedge -f
```

## Support

Contact: [your contact info]
