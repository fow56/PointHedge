import asyncio
import aiohttp
import json
import os
from typing import Optional
from datetime import datetime
from utils.logger import get_logger


class TelegramNotifier:
    """
    Telegram нотификатор.
    
    КАНАЛЫ (Upbit/Bithumb): ТОЛЬКО простые уведомления о новых листингах
    АДМИН БОТ (chat_id): ВСЕ уведомления - листинги, сделки, PnL
    """
    
    def __init__(self, bot_token: str, chat_id: str, enabled: bool = True):
        self.bot_token = bot_token
        self.chat_id = chat_id  # ID админа - сюда идут ВСЕ уведомления
        self.enabled = enabled and bool(bot_token) and bool(chat_id)
        self.logger = get_logger('Telegram')
        
        self.queue: asyncio.Queue = asyncio.Queue()
        self._task: Optional[asyncio.Task] = None
        
        self.api_url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        self.current_position_symbol: Optional[str] = None
        
        # Каналы для ПУБЛИЧНЫХ уведомлений о листингах
        self.upbit_channel_id = os.getenv('TELEGRAM_UPBIT_CHANNEL_ID')
        self.bithumb_channel_id = os.getenv('TELEGRAM_BITHUMB_CHANNEL_ID')
        
        if self.upbit_channel_id:
            self.logger.info(f"Канал Upbit: {self.upbit_channel_id}")
        if self.bithumb_channel_id:
            self.logger.info(f"Канал Bithumb: {self.bithumb_channel_id}")
    
    async def start(self):
        """Запустить фоновую отправку сообщений"""
        if not self.enabled:
            self.logger.warning("Telegram отключен (нет токена или chat_id)")
            return
        
        self._task = asyncio.create_task(self._sender_loop())
        self.logger.info("Telegram нотификатор запущен")
    
    async def stop(self):
        """Остановить нотификатор"""
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
    
    async def _sender_loop(self):
        """Фоновый цикл отправки сообщений"""
        async with aiohttp.ClientSession() as session:
            while True:
                try:
                    message = await self.queue.get()
                    await self._send(session, message)
                    self.queue.task_done()
                    await asyncio.sleep(0.1)
                except asyncio.CancelledError:
                    break
                except Exception as e:
                    self.logger.error(f"Ошибка отправки: {e}")
    
    async def _send(self, session: aiohttp.ClientSession, message_data):
        """Отправить сообщение"""
        try:
            if isinstance(message_data, str):
                payload = {
                    'chat_id': self.chat_id,
                    'text': message_data,
                    'parse_mode': 'HTML'
                }
            else:
                payload = message_data.copy()
                is_direct = payload.pop('_direct_channel', False)
                if not is_direct:
                    payload['chat_id'] = self.chat_id
                payload['parse_mode'] = 'HTML'
            
            async with session.post(self.api_url, json=payload, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    self.logger.error(f"Telegram API error: {resp.status}")
        except Exception as e:
            self.logger.error(f"Ошибка Telegram: {e}")
    
    def send(self, text: str):
        """Добавить сообщение в очередь (неблокирующий)"""
        if self.enabled:
            self.queue.put_nowait(text)
    
    def send_with_button(self, text: str, button_text: str, callback_data: str):
        """Отправить сообщение с inline кнопкой"""
        if self.enabled:
            message_data = {
                'text': text,
                'reply_markup': json.dumps({
                    'inline_keyboard': [[
                        {'text': button_text, 'callback_data': callback_data}
                    ]]
                })
            }
            self.queue.put_nowait(message_data)
    
    def listing_detected(self, symbol: str, exchange: str, source: str):
        """Уведомление о новом листинге - deprecated, используй upbit_listing/bithumb_listing"""
        admin_msg = (
            f"<b>🚀 НОВЫЙ ЛИСТИНГ</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Токен: <b>{symbol}</b>\n"
            f"Биржа: {exchange}\n"
            f"Источник: {source}\n"
            f"Время: {datetime.now().strftime('%H:%M:%S')}"
        )
        self.send(admin_msg)
    
    def send_to_channel(self, channel_id: str, text: str):
        """Отправить сообщение в публичный канал"""
        if self.bot_token and channel_id:
            message_data = {
                'chat_id': channel_id,
                'text': text,
                'parse_mode': 'HTML',
                '_direct_channel': True
            }
            self.queue.put_nowait(message_data)
    
    def upbit_listing(self, symbol: str, source: str = "FAST", detection_ms: int = 0, on_bybit: bool = True):
        """
        Уведомление о листинге на Upbit
        КАНАЛ: простое уведомление (ВСЕГДА - даже если нет на Bybit)
        АДМИН: полное уведомление
        """
        now = datetime.now()
        
        # Простое сообщение для КАНАЛА (всегда отправляем)
        bybit_status = "" if on_bybit else "\n⚠️ Нет на Bybit"
        channel_msg = (
            f"🔔 <b>UPBIT ЛИСТИНГ</b>\n\n"
            f"<b>{symbol}</b>{bybit_status}\n\n"
            f"{now.strftime('%H:%M:%S')}"
        )
        
        # Полное сообщение для АДМИНА
        bybit_note = "✅ Есть на Bybit" if on_bybit else "❌ НЕТ на Bybit"
        admin_msg = (
            f"🚀 <b>ЛИСТИНГ UPBIT</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Токен: <b>{symbol}</b>\n"
            f"Bybit: {bybit_note}\n"
            f"Детектор: {source}\n"
            f"Скорость: {detection_ms}мс\n"
            f"Время: {now.strftime('%H:%M:%S.%f')[:-3]}"
        )
        
        # В канал - ВСЕГДА (даже если нет на Bybit)
        if self.upbit_channel_id:
            self.send_to_channel(self.upbit_channel_id, channel_msg)
        
        # Админу - полное
        self.send(admin_msg)
    
    def bithumb_listing(self, symbol: str, source: str = "FAST", detection_ms: int = 0, on_bybit: bool = True):
        """
        Уведомление о листинге на Bithumb
        КАНАЛ: простое уведомление (ВСЕГДА - даже если нет на Bybit)
        АДМИН: полное уведомление
        """
        now = datetime.now()
        
        # Простое сообщение для КАНАЛА (всегда отправляем)
        bybit_status = "" if on_bybit else "\n⚠️ Нет на Bybit"
        channel_msg = (
            f"🔔 <b>BITHUMB ЛИСТИНГ</b>\n\n"
            f"<b>{symbol}</b>{bybit_status}\n\n"
            f"{now.strftime('%H:%M:%S')}"
        )
        
        # Полное сообщение для АДМИНА
        bybit_note = "✅ Есть на Bybit" if on_bybit else "❌ НЕТ на Bybit"
        admin_msg = (
            f"🚀 <b>ЛИСТИНГ BITHUMB</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Токен: <b>{symbol}</b>\n"
            f"Bybit: {bybit_note}\n"
            f"Детектор: {source}\n"
            f"Скорость: {detection_ms}мс\n"
            f"Время: {now.strftime('%H:%M:%S.%f')[:-3]}"
        )
        
        # В канал - ВСЕГДА (даже если нет на Bybit)
        if self.bithumb_channel_id:
            self.send_to_channel(self.bithumb_channel_id, channel_msg)
        
        # Админу - полное
        self.send(admin_msg)
    
    def trade_opened(self, symbol: str, side: str, price: float, size: float, exchange: str, leverage: int = 1):
        """Уведомление об открытии сделки - ТОЛЬКО АДМИНУ"""
        self.current_position_symbol = symbol
        trade_type = "СПОТ" if leverage == 1 else f"ФЬЮЧЕРСЫ {leverage}x"
        msg = (
            f"🟢 <b>СДЕЛКА ОТКРЫТА</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Токен: <b>{symbol}</b>\n"
            f"Тип: {trade_type}\n"
            f"Цена входа: ${price:.6f}\n"
            f"Размер: ${size:.2f}\n"
            f"Биржа: {exchange}\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"⏱ {datetime.now().strftime('%H:%M:%S')}"
        )
        self.send(msg)
    
    def trade_closed(self, symbol: str, entry_price: float, exit_price: float, 
                     pnl_percent: float, reason: str, pnl_usdt: float = 0, balance: float = 0):
        """Уведомление о закрытии сделки - ТОЛЬКО АДМИНУ"""
        if pnl_percent > 0:
            emoji = "🟢"
            result = "ПРИБЫЛЬ"
        else:
            emoji = "🔴"
            result = "УБЫТОК"
        pnl_sign = "+" if pnl_percent > 0 else ""
        usdt_sign = "+" if pnl_usdt > 0 else ""
        msg = (
            f"{emoji} <b>СДЕЛКА ЗАКРЫТА - {result}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Токен: <b>{symbol}</b>\n"
            f"Вход: ${entry_price:.6f}\n"
            f"Выход: ${exit_price:.6f}\n"
            f"Причина: {reason}\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"P&L: <b>{pnl_sign}{pnl_percent:.2f}%</b>\n"
            f"USDT: <b>{usdt_sign}${pnl_usdt:.2f}</b>\n"
            f"💰 Баланс: <b>${balance:.2f}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"⏱ {datetime.now().strftime('%H:%M:%S')}"
        )
        self.send(msg)
    
    def stop_loss_triggered(self, symbol: str, entry_price: float, exit_price: float, 
                            loss_percent: float, loss_usdt: float = 0, balance: float = 0):
        """Уведомление о стоп-лоссе - ТОЛЬКО АДМИНУ"""
        msg = (
            f"🛑 <b>STOP-LOSS</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Токен: <b>{symbol}</b>\n"
            f"Вход: ${entry_price:.6f}\n"
            f"Выход: ${exit_price:.6f}\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Убыток: <b>-{abs(loss_percent):.2f}%</b>\n"
            f"USDT: <b>-${abs(loss_usdt):.2f}</b>\n"
            f"💰 Баланс: <b>${balance:.2f}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"⏱ {datetime.now().strftime('%H:%M:%S')}"
        )
        self.send(msg)
    
    def trailing_stop_triggered(self, symbol: str, peak_price: float, exit_price: float, 
                                 gain_percent: float, profit_usdt: float = 0, balance: float = 0):
        """Уведомление о трейлинг стопе - ТОЛЬКО АДМИНУ"""
        msg = (
            f"📈 <b>TRAILING STOP</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Токен: <b>{symbol}</b>\n"
            f"Пик: ${peak_price:.6f}\n"
            f"Выход: ${exit_price:.6f}\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Прибыль: <b>+{gain_percent:.2f}%</b>\n"
            f"USDT: <b>+${profit_usdt:.2f}</b>\n"
            f"💰 Баланс: <b>${balance:.2f}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"⏱ {datetime.now().strftime('%H:%M:%S')}"
        )
        self.send(msg)
    
    def cross_exchange_blocked(self, symbol: str, first_exchange: str, gain_percent: float, second_exchange: str):
        """Уведомление о блокировке из-за роста на другой бирже"""
        msg = (
            f"<b>ПОКУПКА ПРОПУЩЕНА</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Токен: <b>{symbol}</b>\n"
            f"Рост на {first_exchange}: +{gain_percent:.1f}%\n"
            f"Листинг на {second_exchange} пропущен\n"
            f"Время: {datetime.now().strftime('%H:%M:%S')}"
        )
        self.send(msg)
    
    def error(self, message: str, component: str = "", traceback: str = ""):
        """Уведомление об ошибке с подробностями"""
        msg = f"⚠️ <b>ОШИБКА</b>\n━━━━━━━━━━━━━━━━━━\n"
        if component:
            msg += f"<b>Компонент:</b> {component}\n"
        msg += f"<b>Сообщение:</b> {message}\n"
        if traceback:
            short_tb = traceback[-500:] if len(traceback) > 500 else traceback
            msg += f"\n<b>Трейсбек:</b>\n<code>{short_tb}</code>\n"
        msg += f"\n⏱ {datetime.now().strftime('%H:%M:%S')}"
        self.send(msg)
    
    def system_alert(self, component: str, status: str, details: str = "", action: str = ""):
        """Уведомление о сбое системы (прокси, API, детектор)"""
        emoji = "🔴" if "ошибк" in status.lower() or "fail" in status.lower() or "блок" in status.lower() or "недоступ" in status.lower() else "🟡"
        msg = (
            f"{emoji} <b>СИСТЕМНЫЙ СБОЙ</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"<b>Компонент:</b> {component}\n"
            f"<b>Статус:</b> {status}\n"
        )
        if details:
            msg += f"<b>Детали:</b> {details}\n"
        if action:
            msg += f"\n<b>Рекомендация:</b> {action}\n"
        msg += f"━━━━━━━━━━━━━━━━━━\n⏱ {datetime.now().strftime('%H:%M:%S')}"
        self.send(msg)
    
    def proxy_error(self, proxy_type: str, error: str, proxy_url: str = ""):
        """Уведомление об ошибке прокси"""
        msg = (
            f"🔴 <b>ПРОКСИ НЕДОСТУПЕН</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"<b>Биржа:</b> {proxy_type}\n"
            f"<b>Ошибка:</b> {error}\n"
        )
        if proxy_url:
            masked = proxy_url[:15] + "..." if len(proxy_url) > 15 else proxy_url
            msg += f"<b>Прокси:</b> <code>{masked}</code>\n"
        msg += (
            f"\n<b>Что делать:</b>\n"
            f"1. Проверьте прокси в разделе API\n"
            f"2. Убедитесь что прокси работает\n"
            f"3. Перезагрузите бота\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"⏱ {datetime.now().strftime('%H:%M:%S')}"
        )
        self.send(msg)
    
    def detector_stopped(self, detector_name: str, reason: str, suggestion: str = ""):
        """Уведомление об остановке детектора"""
        msg = (
            f"🔴 <b>ДЕТЕКТОР ОСТАНОВЛЕН</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"<b>Детектор:</b> {detector_name}\n"
            f"<b>Причина:</b> {reason}\n"
        )
        if not suggestion:
            if "прокси" in reason.lower() or "403" in reason:
                suggestion = "Настройте прокси в разделе API"
            elif "timeout" in reason.lower():
                suggestion = "Проверьте интернет-соединение"
            else:
                suggestion = "Перезагрузите бота"
        msg += (
            f"\n<b>Рекомендация:</b> {suggestion}\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"⏱ {datetime.now().strftime('%H:%M:%S')}"
        )
        self.send(msg)
