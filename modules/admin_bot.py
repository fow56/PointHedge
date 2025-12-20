import asyncio
import os
import yaml
from typing import Any, Optional, Dict, List
from datetime import datetime, timezone, timedelta

MSK = timezone(timedelta(hours=3))
from decimal import Decimal

from aiogram import Bot, Dispatcher, types
from aiogram.dispatcher.filters import Text
from aiogram.dispatcher import FSMContext
from aiogram.dispatcher.filters.state import State, StatesGroup
from aiogram.contrib.fsm_storage.memory import MemoryStorage
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton, ParseMode

from utils.logger import get_logger


ADMIN_USER_ID = 5087149698
SETTINGS_FILE = 'settings.yaml'


class AdminStates(StatesGroup):
    waiting_leverage = State()
    waiting_balance = State()
    waiting_stop_loss = State()
    waiting_trailing = State()
    waiting_take_profit = State()
    waiting_add_blacklist = State()
    waiting_add_whitelist = State()
    waiting_test_token = State()
    waiting_token_search = State()
    waiting_proxy = State()
    waiting_bybit_key = State()
    waiting_bybit_secret = State()
    waiting_tg_chat = State()


class AdminBot:
    def __init__(self, settings_manager=None, signal_coordinator=None, telegram_notifier=None, candidate_manager=None):
        self.logger = get_logger('AdminBot')
        self.bot_token = os.getenv('TELEGRAM_BOT_TOKEN', '')
        self.settings_manager = settings_manager
        self.signal_coordinator = signal_coordinator
        self.telegram_notifier = telegram_notifier
        self.candidate_manager = candidate_manager
        
        self.bot: Optional[Bot] = None
        self.dp: Optional[Dispatcher] = None
        self._task: Optional[asyncio.Task] = None
        
        self.active_trades: Dict[str, dict] = {}
        self.trade_messages: Dict[str, int] = {}
        self.manual_trades: Dict[str, dict] = {}
        
        self.sniper = None
        
    def load_settings(self) -> dict:
        try:
            with open(SETTINGS_FILE, 'r', encoding='utf-8') as f:
                return yaml.safe_load(f) or {}
        except:
            return {}
    
    def save_settings(self, settings: dict):
        try:
            with open(SETTINGS_FILE, 'w', encoding='utf-8') as f:
                yaml.dump(settings, f, allow_unicode=True, default_flow_style=False, sort_keys=True)
            self.logger.info("Настройки сохранены")
        except Exception as e:
            self.logger.error(f"Ошибка сохранения: {e}")
    
    async def _get_korean_markets_count(self) -> tuple:
        """Получить количество токенов на Upbit и Bithumb (ВСЕ пары)"""
        import aiohttp
        
        upbit_count = 0
        bithumb_count = 0
        
        headers = {"User-Agent": "Mozilla/5.0"}
        
        try:
            async with aiohttp.ClientSession(headers=headers) as session:
                async with session.get("https://api.upbit.com/v1/market/all", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        upbit_count = len(data)
        except:
            pass
        
        bithumb_proxy = os.getenv('BITHUMB_PROXY_URL', '')
        if bithumb_proxy and not bithumb_proxy.startswith('http'):
            bithumb_proxy = f"http://{bithumb_proxy}"
        
        bithumb_urls = [
            "https://api.bithumb.com/public/ticker/ALL_KRW",
            "https://api.bithumb.com/public/ticker/ALL_BTC",
            "https://api.bithumb.com/public/ticker/ALL_USDT",
        ]
        bithumb_symbols = set()
        
        for url in bithumb_urls:
            try:
                async with aiohttp.ClientSession(headers=headers) as session:
                    async with session.get(
                        url, 
                        proxy=bithumb_proxy if bithumb_proxy else None,
                        timeout=aiohttp.ClientTimeout(total=10)
                    ) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            if data.get('status') == '0000':
                                tickers = data.get('data', {})
                                for k in tickers.keys():
                                    if k != 'date' and isinstance(tickers[k], dict):
                                        bithumb_symbols.add(k.upper())
            except:
                pass
        
        bithumb_count = len(bithumb_symbols)
        return upbit_count, bithumb_count
    
    async def _get_bybit_tokens_count(self) -> tuple:
        """Получить количество токенов с Bybit API (прокси -> кэш)"""
        import aiohttp
        import json
        
        bybit_url = "https://api.bybit.com/v5/market/tickers"
        proxy_url = os.getenv('PROXY_URL', '')
        if proxy_url and not proxy_url.startswith('http'):
            proxy_url = f"http://{proxy_url}"
        
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/json"
        }
        
        if proxy_url:
            try:
                async with aiohttp.ClientSession(headers=headers) as session:
                    async with session.get(
                        bybit_url, 
                        params={"category": "spot"}, 
                        proxy=proxy_url,
                        timeout=aiohttp.ClientTimeout(total=10)
                    ) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            if data.get('retCode') == 0:
                                coins = [item['symbol'] for item in data['result']['list'] if item['symbol'].endswith('USDT')]
                                return len(coins), "live"
            except Exception as e:
                self.logger.warning(f"Bybit API через прокси недоступен: {e}")
        
        try:
            cache_file = 'data/bybit_tokens_cache.json'
            if os.path.exists(cache_file):
                with open(cache_file, 'r') as f:
                    cache = json.load(f)
                    coins = cache.get('coins', {})
                    return len(coins), "cache"
        except:
            pass
        
        return 0, "unavailable"
    
    async def _full_system_check(self) -> dict:
        """Полная проверка всех систем"""
        import aiohttp
        import os
        
        result = {
            'connections': '',
            'bybit': '',
            'detectors': '',
            'markets': ''
        }
        
        proxy_url = os.getenv('PROXY_URL', '')
        db_url = os.getenv('DATABASE_URL', '')
        bybit_key = os.getenv('BYBIT_API_KEY', '')
        bybit_secret = os.getenv('BYBIT_API_SECRET', '')
        
        conn_lines = []
        conn_lines.append(f"{'[OK]' if proxy_url else '[NO]'} Прокси: {'настроен' if proxy_url else 'не задан'}")
        conn_lines.append(f"{'[OK]' if db_url else '[NO]'} База данных: {'подключена' if db_url else 'не задана'}")
        conn_lines.append(f"{'[OK]' if bybit_key else '[NO]'} Bybit API Key: {'есть' if bybit_key else 'нет'}")
        conn_lines.append(f"{'[OK]' if bybit_secret else '[NO]'} Bybit API Secret: {'есть' if bybit_secret else 'нет'}")
        result['connections'] = '\n'.join(conn_lines)
        
        bybit_lines = []
        try:
            bybit_balance = await self._get_bybit_balance()
            if bybit_balance:
                usdt = bybit_balance.get('usdt', 0)
                bybit_lines.append(f"[OK] Подключение: успешно")
                bybit_lines.append(f"[OK] Баланс: ${usdt:.2f} USDT")
            else:
                bybit_lines.append(f"[NO] Подключение: ошибка")
                bybit_lines.append(f"[NO] Баланс: недоступен")
        except Exception as e:
            bybit_lines.append(f"[NO] Ошибка: {str(e)[:30]}")
        result['bybit'] = '\n'.join(bybit_lines)
        
        settings = self.load_settings()
        detectors = settings.get('detectors', {})
        
        det_lines = []
        det_config = [
            ('orderbook', 'upbit', 'Upbit Orderbook'),
            ('orderbook', 'bithumb', 'Bithumb Orderbook'),
            ('markets', 'bithumb', 'Bithumb Markets')
        ]
        for det_type, exchange, name in det_config:
            if exchange:
                enabled = detectors.get(det_type, {}).get(exchange, {}).get('enabled', False)
            else:
                enabled = detectors.get(det_type, {}).get('enabled', False)
            det_lines.append(f"{'[ON]' if enabled else '[OFF]'} {name}")
        result['detectors'] = '\n'.join(det_lines)
        
        upbit_count, bithumb_count = await self._get_korean_markets_count()
        
        candidates_count = 0
        try:
            candidates_file = 'candidates.txt'
            if os.path.exists(candidates_file):
                with open(candidates_file, 'r') as f:
                    content = f.read()
                    import re
                    match = re.search(r'Всего кандидатов:\s*(\d+)', content)
                    if match:
                        candidates_count = int(match.group(1))
        except:
            pass
        
        result['tracking'] = f"Upbit: {upbit_count} | Bithumb: {bithumb_count}\nКандидаты (ждем листинг): {candidates_count}"
        
        return result
    
    async def start(self):
        if not self.bot_token:
            self.logger.warning("TELEGRAM_BOT_TOKEN не задан, админ-бот отключен")
            return
        
        self.bot = Bot(token=self.bot_token, parse_mode=ParseMode.HTML)
        storage = MemoryStorage()
        self.dp = Dispatcher(self.bot, storage=storage)
        
        self._register_handlers()
        
        self._task = asyncio.create_task(self._run())
        self.logger.info("Telegram админ-панель запущена")
    
    async def send_startup_status(self):
        """Отправить статус при запуске"""
        if not self.bot:
            return
        
        try:
            checks = await self._full_system_check()
            
            settings = self.load_settings()
            mode = settings.get('mode', {}).get('current', 'simulation')
            mode_text = {"trade": "ТОРГОВЛЯ", "simulation": "СИМУЛЯЦИЯ"}.get(mode, mode.upper())
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>POINT HEDGE ЗАПУЩЕН</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

Режим: {mode_text}

<b>ПОДКЛЮЧЕНИЯ:</b>
{checks['connections']}

<b>BYBIT API:</b>
{checks['bybit']}

<b>ДЕТЕКТОРЫ:</b>
{checks['detectors']}

<b>МОНИТОРИНГ:</b>
{checks['tracking']}

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            await self.bot.send_message(ADMIN_USER_ID, text)
        except Exception as e:
            self.logger.error(f"Ошибка отправки статуса: {e}")
    
    async def stop(self):
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self.bot:
            session = await self.bot.get_session()
            await session.close()
    
    async def _run(self):
        try:
            await self.dp.start_polling()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            self.logger.error(f"Ошибка polling: {e}")
    
    def _is_admin(self, user_id: int) -> bool:
        return user_id == ADMIN_USER_ID
    
    def _get_main_keyboard(self) -> InlineKeyboardMarkup:
        kb = InlineKeyboardMarkup(row_width=2)
        kb.add(
            InlineKeyboardButton("Статус", callback_data="status"),
            InlineKeyboardButton("Настройки", callback_data="settings_menu")
        )
        kb.add(
            InlineKeyboardButton("Списки", callback_data="lists_menu"),
            InlineKeyboardButton("Детекторы", callback_data="detectors")
        )
        kb.add(
            InlineKeyboardButton("Режим", callback_data="mode_menu"),
            InlineKeyboardButton("История", callback_data="trade_history")
        )
        kb.add(
            InlineKeyboardButton("API", callback_data="api_menu"),
            InlineKeyboardButton("Тест", callback_data="test_signal")
        )
        kb.add(InlineKeyboardButton("Скачать логи", callback_data="download_logs"))
        kb.add(InlineKeyboardButton("Перезагрузка", callback_data="restart_bot"))
        return kb
    
    def _get_back_keyboard(self, callback: str = "main") -> InlineKeyboardMarkup:
        kb = InlineKeyboardMarkup()
        kb.add(InlineKeyboardButton("Назад", callback_data=callback))
        return kb
    
    def _get_trade_settings(self) -> dict:
        """Получить настройки ручной торговли"""
        try:
            import json
            with open('data/manual_trade_settings.json', 'r') as f:
                return json.load(f)
        except:
            return {
                'leverage': 5,
                'position_percent': 50,
                'stop_loss': {'enabled': True, 'percent': 5},
                'take_profit': {'enabled': True, 'percent': 10},
                'trailing_stop': {'enabled': False, 'activation': 3, 'callback': 2}
            }
    
    def _save_trade_settings(self, settings: dict):
        """Сохранить настройки ручной торговли"""
        try:
            import json
            os.makedirs('data', exist_ok=True)
            with open('data/manual_trade_settings.json', 'w') as f:
                json.dump(settings, f, indent=2)
        except Exception as e:
            print(f"Ошибка сохранения настроек: {e}")
    
    def _get_trade_stats(self) -> dict:
        """Получить статистику торговли"""
        try:
            import json
            with open('data/trade_stats.json', 'r') as f:
                return json.load(f)
        except:
            return {'total_volume': 0, 'total_trades': 0, 'total_pnl': 0}
    
    def _update_trade_stats(self, volume: float, pnl: float = 0, symbol: str = ""):
        """Обновить статистику торговли"""
        try:
            import json
            stats = self._get_trade_stats()
            stats['total_volume'] = stats.get('total_volume', 0) + volume
            stats['total_trades'] = stats.get('total_trades', 0) + 1
            stats['total_pnl'] = stats.get('total_pnl', 0) + pnl
            
            if 'history' not in stats:
                stats['history'] = []
            stats['history'].append({
                'symbol': symbol,
                'pnl': pnl,
                'volume': volume,
                'time': datetime.now(MSK).strftime('%d.%m %H:%M')
            })
            if len(stats['history']) > 50:
                stats['history'] = stats['history'][-50:]
            
            os.makedirs('data', exist_ok=True)
            with open('data/trade_stats.json', 'w') as f:
                json.dump(stats, f, indent=2)
        except Exception as e:
            print(f"Ошибка сохранения статистики: {e}")
    
    def _get_trade_history(self) -> list:
        """Получить историю сделок"""
        stats = self._get_trade_stats()
        return stats.get('history', [])
    
    def _reset_trade_stats(self):
        """Сбросить статистику"""
        try:
            import json
            os.makedirs('data', exist_ok=True)
            with open('data/trade_stats.json', 'w') as f:
                json.dump({'total_volume': 0, 'total_trades': 0, 'total_pnl': 0, 'history': []}, f, indent=2)
        except Exception as e:
            print(f"Ошибка сброса статистики: {e}")
    
    async def _get_trade_menu_text_async(self) -> str:
        ts = self._get_trade_settings()
        stats = self._get_trade_stats()
        
        bybit_balance = await self._get_bybit_balance()
        usdt = bybit_balance.get('usdt', 0) if bybit_balance else 0
        
        sl_text = f"-{ts['stop_loss']['percent']}%" if ts['stop_loss']['enabled'] else "Выкл"
        tp_text = f"+{ts['take_profit']['percent']}%" if ts['take_profit']['enabled'] else "Выкл"
        trail = ts['trailing_stop']
        trail_text = f"+{trail['activation']}%/-{trail['callback']}%" if trail['enabled'] else "Выкл"
        
        position_size = usdt * ts['position_percent'] / 100
        next_volume = position_size * ts['leverage']
        
        total_volume = stats.get('total_volume', 0)
        total_trades = stats.get('total_trades', 0)
        total_pnl = stats.get('total_pnl', 0)
        pnl_emoji = "[+]" if total_pnl >= 0 else "[-]"
        
        return f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>РУЧНАЯ ТОРГОВЛЯ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Баланс:</b> <code>${usdt:.2f}</code> USDT

<b>━━━ СТАТИСТИКА ━━━</b>
Сделок: <code>{total_trades}</code>
Объём: <code>${total_volume:.2f}</code>
{pnl_emoji} P&L: <code>{total_pnl:+.2f} USDT</code>

<b>━━━ СЛЕД. СДЕЛКА ━━━</b>
Плечо: <code>{ts['leverage']}x</code>
Маржа: <code>{ts['position_percent']}%</code> (${position_size:.2f})
Объём: <code>${next_volume:.2f}</code>
SL/TP/Trail: <code>{sl_text}</code> / <code>{tp_text}</code> / <code>{trail_text}</code>

<i>Выбери направление:</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
    
    def _get_trade_menu_text(self) -> str:
        ts = self._get_trade_settings()
        
        sl_text = f"-{ts['stop_loss']['percent']}%" if ts['stop_loss']['enabled'] else "Выкл"
        tp_text = f"+{ts['take_profit']['percent']}%" if ts['take_profit']['enabled'] else "Выкл"
        trail = ts['trailing_stop']
        trail_text = f"+{trail['activation']}%/-{trail['callback']}%" if trail['enabled'] else "Выкл"
        
        return f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>РУЧНАЯ ТОРГОВЛЯ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Текущие настройки:</b>
Плечо: <code>{ts['leverage']}x</code>
Размер: <code>{ts['position_percent']}%</code>
Stop-Loss: <code>{sl_text}</code>
Take-Profit: <code>{tp_text}</code>
Trailing: <code>{trail_text}</code>

<i>Выбери направление:</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
    
    def _get_trade_keyboard(self) -> InlineKeyboardMarkup:
        kb = InlineKeyboardMarkup(row_width=2)
        kb.add(
            InlineKeyboardButton("LONG", callback_data="mt_long"),
            InlineKeyboardButton("SHORT", callback_data="mt_short")
        )
        kb.add(InlineKeyboardButton("Настройки", callback_data="mt_settings"))
        kb.add(InlineKeyboardButton("Открытые позиции", callback_data="mt_positions"))
        return kb
    
    def _get_main_menu_text(self) -> str:
        settings = self.load_settings()
        mode = settings.get('mode', {}).get('current', 'simulation')
        
        mode_text = {"trade": "ТОРГОВЛЯ", "simulation": "СИМУЛЯЦИЯ"}.get(mode, mode.upper())
        
        execution = settings.get('execution', {})
        leverage = execution.get('leverage', 1)
        position_pct = execution.get('position_size_percent', 100)
        
        stop_loss = settings.get('stop_loss', {})
        sl_percent = stop_loss.get('percent', 3)
        
        trailing = settings.get('trailing_stop', {})
        trail_activation = trailing.get('activation_percent', 3)
        trail_callback = trailing.get('callback_percent', 2)
        
        blacklist = settings.get('tokens', {}).get('blacklist', [])
        custom_list = settings.get('tokens', {}).get('custom_list', {})
        
        trade_type = "СПОТ (1x)" if leverage == 1 else f"ФЬЮЧЕРСЫ {leverage}x"
        
        text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>POINT HEDGE</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Режим:</b> {mode_text}
<b>Торговля:</b> {trade_type}
<b>Позиция:</b> {position_pct}%

<b>Риск-менеджмент:</b>
• Stop-Loss: <code>-{sl_percent}%</code>
• Trailing: <code>+{trail_activation}%</code> / <code>-{trail_callback}%</code>

<b>Списки:</b>
• Чёрный: <code>{len(blacklist)}</code> (не покупаем)
• Кастом: <code>{len(custom_list)}</code> токенов

<i>{datetime.now(MSK).strftime('%H:%M:%S')}</i>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
        return text
    
    def _register_handlers(self):
        @self.dp.message_handler(commands=['start', 'menu', 'admin'])
        async def cmd_start(message: types.Message):
            if not self._is_admin(message.from_user.id):
                return
            
            await message.answer(
                self._get_main_menu_text(),
                reply_markup=self._get_main_keyboard()
            )
        
        @self.dp.message_handler(commands=['trade'])
        async def cmd_trade(message: types.Message):
            if not self._is_admin(message.from_user.id):
                return
            
            text = await self._get_trade_menu_text_async()
            await message.answer(text, reply_markup=self._get_trade_keyboard())
        
        @self.dp.callback_query_handler(lambda c: c.data == "main")
        async def cb_main(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                await callback.answer("Доступ запрещён", show_alert=True)
                return
            
            await callback.message.edit_text(
                self._get_main_menu_text(),
                reply_markup=self._get_main_keyboard()
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "status")
        async def cb_status(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                await callback.answer("Доступ запрещён", show_alert=True)
                return
            
            await callback.answer("Проверка систем...")
            
            checks = await self._full_system_check()
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>СТАТУС СИСТЕМ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>ПОДКЛЮЧЕНИЯ:</b>
{checks['connections']}

<b>BYBIT API:</b>
{checks['bybit']}

<b>ДЕТЕКТОРЫ:</b>
{checks['detectors']}

<b>МОНИТОРИНГ:</b>
{checks['tracking']}

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
Проверено: {datetime.now(MSK).strftime('%H:%M:%S')}
"""
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Обновить", callback_data="status"))
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            await callback.message.edit_text(text, reply_markup=kb)
        
        @self.dp.callback_query_handler(lambda c: c.data == "balance")
        async def cb_balance(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                await callback.answer("Доступ запрещён", show_alert=True)
                return
            
            await callback.answer("Загружаю баланс...")
            
            settings = self.load_settings()
            sim_balance = settings.get('mode', {}).get('simulation', {}).get('initial_balance', 1000)
            
            current_balance = sim_balance
            if self.signal_coordinator and hasattr(self.signal_coordinator, 'simulation'):
                sim = self.signal_coordinator.simulation
                if sim:
                    current_balance = sim.balance
            
            bybit_balance = await self._get_bybit_balance()
            
            bybit_text = ""
            if bybit_balance:
                usdt = bybit_balance.get('usdt', 0)
                
                bybit_text = f"""
<b>Bybit:</b> <code>${usdt:.2f}</code> USDT
"""
            else:
                bybit_text = """
<b>Bybit:</b>
<i>Не удалось получить (проверь API ключи)</i>
"""
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>БАЛАНС</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
{bybit_text}
<b>Симуляция:</b>
├ Начальный: <code>${sim_balance:.2f}</code>
├ Текущий: <code>${current_balance:.2f}</code>
└ P&L: <code>{((current_balance/sim_balance)-1)*100:+.2f}%</code>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Обновить", callback_data="balance"))
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            await callback.message.edit_text(text, reply_markup=kb)
        
        @self.dp.callback_query_handler(lambda c: c.data == "api_menu")
        async def cb_api_menu(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            await callback.answer("Загрузка...")
            
            bybit_key = os.getenv('BYBIT_API_KEY', '')
            bybit_secret = os.getenv('BYBIT_API_SECRET', '')
            tg_chat = os.getenv('TELEGRAM_CHAT_ID', '')
            
            settings = self.load_settings()
            api_cfg = settings.get('api', {})
            bithumb_proxy = api_cfg.get('bithumb_proxy', '') or os.getenv('BITHUMB_PROXY_URL', '')
            bybit_proxy = api_cfg.get('bybit_proxy', '') or os.getenv('PROXY_URL', '')
            upbit_proxy = api_cfg.get('upbit_proxy', '')
            
            ws_enabled = settings.get('websocket', {}).get('enabled', True)
            log_level = settings.get('logging', {}).get('level', 'INFO')
            
            def mask(s: str) -> str:
                if not s:
                    return "не задан"
                if len(s) <= 8:
                    return "***"
                return s[:4] + "..." + s[-4:]
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>API И ПОДКЛЮЧЕНИЯ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Bybit API:</b>
├ Key: <code>{mask(bybit_key)}</code>
└ Secret: <code>{mask(bybit_secret)}</code>

<b>Прокси по биржам:</b>
├ Bithumb: <code>{mask(bithumb_proxy)}</code>
├ Bybit: <code>{mask(bybit_proxy)}</code>
└ Upbit: <code>{mask(upbit_proxy)}</code>

<b>Telegram:</b>
└ Chat ID: <code>{tg_chat if tg_chat else 'не задан'}</code>

<b>WebSocket:</b> <code>{'ВКЛ' if ws_enabled else 'ВЫКЛ'}</code>
<i>(быстрее чем HTTP, ~100мс задержка)</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            kb = InlineKeyboardMarkup(row_width=2)
            kb.add(
                InlineKeyboardButton("Bybit Key", callback_data="edit_bybit_key"),
                InlineKeyboardButton("Bybit Secret", callback_data="edit_bybit_secret")
            )
            kb.add(
                InlineKeyboardButton("Bithumb прокси", callback_data="edit_proxy_bithumb"),
                InlineKeyboardButton("Bybit прокси", callback_data="edit_proxy_bybit")
            )
            kb.add(
                InlineKeyboardButton("Upbit прокси", callback_data="edit_proxy_upbit"),
                InlineKeyboardButton("Chat ID", callback_data="edit_tg_chat")
            )
            kb.add(
                InlineKeyboardButton(f"WS: {'ВКЛ' if ws_enabled else 'ВЫКЛ'}", callback_data="toggle_ws"),
                InlineKeyboardButton(f"Логи: {log_level}", callback_data="edit_loglevel")
            )
            kb.add(InlineKeyboardButton("Проверить Bybit", callback_data="test_bybit"))
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            await callback.message.edit_text(text, reply_markup=kb)
        
        @self.dp.callback_query_handler(lambda c: c.data.startswith("edit_proxy_"))
        async def cb_edit_proxy_exchange(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            exchange = callback.data.replace("edit_proxy_", "")
            settings = self.load_settings()
            api_cfg = settings.get('api', {})
            
            exchange_names = {'bithumb': 'Bithumb', 'bybit': 'Bybit', 'upbit': 'Upbit'}
            current = api_cfg.get(f'{exchange}_proxy', '')
            if not current and exchange == 'bithumb':
                current = os.getenv('BITHUMB_PROXY_URL', '')
            elif not current and exchange == 'bybit':
                current = os.getenv('PROXY_URL', '')
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>ПРОКСИ ДЛЯ {exchange_names.get(exchange, exchange).upper()}</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Текущий:</b>
<code>{current if current else 'не задан'}</code>

<b>Формат:</b>
<code>http://user:pass@host:port</code>

<i>Отправь новый прокси или 'clear' для удаления:</i>
"""
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Отмена", callback_data="api_menu"))
            
            await state.update_data(proxy_exchange=exchange)
            await callback.message.edit_text(text, reply_markup=kb)
            await AdminStates.waiting_proxy.set()
            await callback.answer()
        
        @self.dp.message_handler(state=AdminStates.waiting_proxy)
        async def handle_proxy_input(message: types.Message, state: FSMContext):
            if not self._is_admin(message.from_user.id):
                return
            
            new_proxy = message.text.strip()
            
            if new_proxy.startswith('/'):
                await state.finish()
                return
            
            data = await state.get_data()
            exchange = data.get('proxy_exchange', 'bybit')
            exchange_names = {'bithumb': 'Bithumb', 'bybit': 'Bybit', 'upbit': 'Upbit'}
            
            settings = self.load_settings()
            if 'api' not in settings:
                settings['api'] = {}
            
            if new_proxy.lower() == 'clear':
                settings['api'][f'{exchange}_proxy'] = ''
                if exchange == 'bithumb':
                    os.environ['BITHUMB_PROXY_URL'] = ''
                elif exchange == 'bybit':
                    os.environ['PROXY_URL'] = ''
                self.save_settings(settings)
                await message.answer(
                    f"Прокси для {exchange_names.get(exchange)} удалён",
                    reply_markup=InlineKeyboardMarkup().add(
                        InlineKeyboardButton("Назад", callback_data="api_menu")
                    )
                )
            else:
                settings['api'][f'{exchange}_proxy'] = new_proxy
                if exchange == 'bithumb':
                    os.environ['BITHUMB_PROXY_URL'] = new_proxy
                elif exchange == 'bybit':
                    os.environ['PROXY_URL'] = new_proxy
                self.save_settings(settings)
                await message.answer(
                    f"Прокси для {exchange_names.get(exchange)} установлен:\n<code>{new_proxy[:30]}...</code>",
                    reply_markup=InlineKeyboardMarkup().add(
                        InlineKeyboardButton("Назад", callback_data="api_menu")
                    )
                )
            
            await state.finish()
        
        @self.dp.callback_query_handler(lambda c: c.data == "api_menu", state="*")
        async def cb_api_menu_cancel(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            current_state = await state.get_state()
            if current_state:
                await state.finish()
            
            await cb_api_menu(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "download_logs")
        async def cb_download_logs(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            await callback.answer("Отправляю логи...")
            
            base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            logs_dir = os.path.join(base_dir, 'logs')
            
            log_files = [
                (os.path.join(logs_dir, 'point_hedge.log'), 'Основной лог'),
                (os.path.join(logs_dir, 'trades.log'), 'Лог сделок'),
                (os.path.join(logs_dir, 'errors.log'), 'Лог ошибок'),
            ]
            
            sent_count = 0
            for filepath, description in log_files:
                if os.path.exists(filepath):
                    try:
                        file_size = os.path.getsize(filepath)
                        if file_size > 0:
                            if file_size > 50 * 1024 * 1024:
                                await callback.message.answer(f"⚠️ {description} слишком большой ({file_size // 1024 // 1024}MB)")
                                continue
                            
                            filename = os.path.basename(filepath)
                            with open(filepath, 'rb') as f:
                                await self.bot.send_document(
                                    callback.from_user.id,
                                    (filename, f),
                                    caption=f"📄 {description}\nРазмер: {file_size // 1024}KB"
                                )
                            sent_count += 1
                        else:
                            await callback.message.answer(f"📄 {description}: пустой файл")
                    except Exception as e:
                        await callback.message.answer(f"❌ Ошибка {description}: {str(e)[:100]}")
                else:
                    await callback.message.answer(f"📄 {description}: файл не найден\n<code>{filepath}</code>", parse_mode="HTML")
            
            if sent_count > 0:
                kb = InlineKeyboardMarkup()
                kb.add(InlineKeyboardButton("Назад", callback_data="api_menu"))
                await callback.message.answer(f"✅ Отправлено {sent_count} лог-файл(ов)", reply_markup=kb)
            else:
                kb = InlineKeyboardMarkup()
                kb.add(InlineKeyboardButton("Назад", callback_data="api_menu"))
                await callback.message.answer("⚠️ Нет доступных логов", reply_markup=kb)
        
        @self.dp.callback_query_handler(lambda c: c.data == "restart_bot")
        async def cb_restart_bot(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            await callback.answer("Перезагрузка...")
            await callback.message.answer("🔄 Перезагрузка бота через 2 секунды...")
            
            import sys
            import asyncio
            
            await asyncio.sleep(2)
            
            python = sys.executable
            os.execv(python, [python] + sys.argv)
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_bybit_key")
        async def cb_edit_bybit_key(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            current = os.getenv('BYBIT_API_KEY', '')
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>BYBIT API KEY</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Текущий:</b>
<code>{current[:8] + '...' if current else 'не задан'}</code>

<i>Отправь новый API Key:</i>
"""
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Отмена", callback_data="api_menu"))
            
            await callback.message.edit_text(text, reply_markup=kb)
            await AdminStates.waiting_bybit_key.set()
            await callback.answer()
        
        @self.dp.message_handler(state=AdminStates.waiting_bybit_key)
        async def handle_bybit_key_input(message: types.Message, state: FSMContext):
            if not self._is_admin(message.from_user.id):
                return
            
            new_key = message.text.strip()
            
            if new_key.startswith('/'):
                await state.finish()
                return
            
            os.environ['BYBIT_API_KEY'] = new_key
            
            settings = self.load_settings()
            if 'credentials' not in settings:
                settings['credentials'] = {}
            settings['credentials']['bybit_api_key'] = new_key
            self.save_settings(settings)
            
            await message.delete()
            await message.answer(
                f"Bybit API Key установлен: <code>{new_key[:8]}...</code>",
                reply_markup=InlineKeyboardMarkup().add(
                    InlineKeyboardButton("Назад", callback_data="api_menu")
                )
            )
            await state.finish()
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_bybit_secret")
        async def cb_edit_bybit_secret(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            current = os.getenv('BYBIT_API_SECRET', '')
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>BYBIT API SECRET</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Текущий:</b>
<code>{current[:8] + '...' if current else 'не задан'}</code>

<i>Отправь новый API Secret:</i>
"""
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Отмена", callback_data="api_menu"))
            
            await callback.message.edit_text(text, reply_markup=kb)
            await AdminStates.waiting_bybit_secret.set()
            await callback.answer()
        
        @self.dp.message_handler(state=AdminStates.waiting_bybit_secret)
        async def handle_bybit_secret_input(message: types.Message, state: FSMContext):
            if not self._is_admin(message.from_user.id):
                return
            
            new_secret = message.text.strip()
            
            if new_secret.startswith('/'):
                await state.finish()
                return
            
            os.environ['BYBIT_API_SECRET'] = new_secret
            
            settings = self.load_settings()
            if 'credentials' not in settings:
                settings['credentials'] = {}
            settings['credentials']['bybit_api_secret'] = new_secret
            self.save_settings(settings)
            
            await message.delete()
            await message.answer(
                f"Bybit API Secret установлен: <code>{new_secret[:8]}...</code>",
                reply_markup=InlineKeyboardMarkup().add(
                    InlineKeyboardButton("Назад", callback_data="api_menu")
                )
            )
            await state.finish()
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_tg_chat")
        async def cb_edit_tg_chat(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            current = os.getenv('TELEGRAM_CHAT_ID', '')
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>TELEGRAM CHAT ID</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Текущий:</b>
<code>{current if current else 'не задан'}</code>

<i>Отправь Chat ID для уведомлений:</i>
<i>(можно узнать через @userinfobot)</i>
"""
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Отмена", callback_data="api_menu"))
            
            await callback.message.edit_text(text, reply_markup=kb)
            await AdminStates.waiting_tg_chat.set()
            await callback.answer()
        
        @self.dp.message_handler(state=AdminStates.waiting_tg_chat)
        async def handle_tg_chat_input(message: types.Message, state: FSMContext):
            if not self._is_admin(message.from_user.id):
                return
            
            new_chat = message.text.strip()
            
            if new_chat.startswith('/'):
                await state.finish()
                return
            
            os.environ['TELEGRAM_CHAT_ID'] = new_chat
            
            settings = self.load_settings()
            if 'credentials' not in settings:
                settings['credentials'] = {}
            settings['credentials']['telegram_chat_id'] = new_chat
            self.save_settings(settings)
            
            await message.answer(
                f"Telegram Chat ID установлен: <code>{new_chat}</code>",
                reply_markup=InlineKeyboardMarkup().add(
                    InlineKeyboardButton("Назад", callback_data="api_menu")
                )
            )
            await state.finish()
        
        @self.dp.callback_query_handler(lambda c: c.data == "toggle_ws")
        async def cb_toggle_ws(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            if 'websocket' not in settings:
                settings['websocket'] = {}
            
            current = settings['websocket'].get('enabled', True)
            settings['websocket']['enabled'] = not current
            self.save_settings(settings)
            
            await callback.answer(f"WebSocket: {'ВКЛ' if not current else 'ВЫКЛ'}")
            await cb_api_menu(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_loglevel")
        async def cb_edit_loglevel(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=2)
            for level in ['DEBUG', 'INFO', 'WARNING', 'ERROR']:
                kb.insert(InlineKeyboardButton(level, callback_data=f"set_log_{level}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="api_menu"))
            
            await callback.message.edit_text(
                "<b>Выбери уровень логирования:</b>\n\n"
                "DEBUG - всё подряд\n"
                "INFO - основные события\n"
                "WARNING - предупреждения\n"
                "ERROR - только ошибки",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("set_log_"))
        async def cb_set_loglevel(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            level = callback.data.replace("set_log_", "")
            settings = self.load_settings()
            if 'logging' not in settings:
                settings['logging'] = {}
            settings['logging']['level'] = level
            self.save_settings(settings)
            
            await callback.answer(f"Уровень логов: {level}")
            await cb_api_menu(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "test_bybit")
        async def cb_test_bybit(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            await callback.answer("Проверка Bybit API...")
            
            balance = await self._get_bybit_balance()
            
            if balance:
                usdt = balance.get('usdt', 0)
                text = f"Bybit API работает!\n\nБаланс: ${usdt:.2f} USDT"
            else:
                text = "Bybit API недоступен!\n\nПроверь ключи и прокси."
            
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Назад", callback_data="api_menu"))
            
            await callback.message.edit_text(text, reply_markup=kb)
        
        @self.dp.callback_query_handler(lambda c: c.data == "settings_menu")
        async def cb_settings_menu(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            execution = settings.get('execution', {})
            risk = settings.get('risk', {})
            
            leverage = execution.get('leverage', 1)
            position_pct = execution.get('position_size_percent', 90)
            
            sl = risk.get('stop_loss', {})
            tp = risk.get('take_profit', {})
            trail = risk.get('trailing_stop', {})
            
            lev_text = "1x" if leverage == 1 else f"{leverage}x"
            sl_text = f"-{sl.get('percent', 5)}%" if sl.get('enabled') else "Выкл"
            tp_text = f"+{tp.get('percent', 10)}%" if tp.get('enabled') else "Выкл"
            trail_text = f"+{trail.get('activation', 3)}%/-{trail.get('callback', 1)}%" if trail.get('enabled') else "Выкл"
            
            kb = InlineKeyboardMarkup(row_width=2)
            kb.add(
                InlineKeyboardButton(f"Плечо: {lev_text}", callback_data="edit_leverage"),
                InlineKeyboardButton(f"Размер: {position_pct}%", callback_data="edit_position")
            )
            kb.add(
                InlineKeyboardButton(f"SL: {sl_text}", callback_data="edit_stoploss"),
                InlineKeyboardButton(f"TP: {tp_text}", callback_data="edit_takeprofit")
            )
            kb.add(InlineKeyboardButton(f"Trailing: {trail_text}", callback_data="edit_trailing"))
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            await callback.message.edit_text(
                "<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n"
                "<b>НАСТРОЙКИ СНАЙПЕРА</b>\n"
                "<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n\n"
                f"<b>Торговля:</b>\n"
                f"├ Плечо: <code>{lev_text}</code>\n"
                f"└ Размер: <code>{position_pct}%</code>\n\n"
                f"<b>Риски:</b>\n"
                f"├ Stop-Loss: <code>{sl_text}</code>\n"
                f"├ Take-Profit: <code>{tp_text}</code>\n"
                f"└ Trailing: <code>{trail_text}</code>\n\n"
                "<b>━━━━━━━━━━━━━━━━━━━━━━━</b>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "lists_menu")
        async def cb_lists_menu(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            blacklist = settings.get('tokens', {}).get('blacklist', [])
            custom_list = settings.get('tokens', {}).get('custom_list', {})
            
            candidates_count = 0
            if self.candidate_manager:
                candidates_count = len(self.candidate_manager.candidates)
            
            kb = InlineKeyboardMarkup(row_width=1)
            kb.add(InlineKeyboardButton(f"Все токены ({candidates_count})", callback_data="tokens_0"))
            kb.add(InlineKeyboardButton(f"Чёрный список ({len(blacklist)})", callback_data="blacklist"))
            kb.add(InlineKeyboardButton(f"Кастом лист ({len(custom_list)})", callback_data="custom_list"))
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            await callback.message.edit_text(
                "<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n"
                "<b>СПИСКИ ТОКЕНОВ</b>\n"
                "<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n\n"
                f"<b>Все токены:</b> <code>{candidates_count}</code>\n"
                "<i>Список токенов для мониторинга</i>\n\n"
                f"<b>Чёрный список:</b> <code>{len(blacklist)}</code> токенов\n"
                "<i>Эти токены НЕ будут покупаться</i>\n\n"
                f"<b>Кастом лист:</b> <code>{len(custom_list)}</code> токенов\n"
                "<i>Индивидуальные настройки для токенов</i>\n\n"
                "<b>━━━━━━━━━━━━━━━━━━━━━━━</b>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tokens_"))
        async def cb_tokens_page(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            page = int(callback.data.replace("tokens_", ""))
            per_page = 10
            
            settings = self.load_settings()
            custom_list = settings.get('tokens', {}).get('custom_list', {})
            blacklist = settings.get('tokens', {}).get('blacklist', [])
            
            all_tokens = []
            if self.candidate_manager:
                all_tokens = list(self.candidate_manager.candidates)
            
            custom_tokens = [t for t in all_tokens if t in custom_list]
            normal_tokens = [t for t in all_tokens if t not in custom_list]
            sorted_tokens = custom_tokens + normal_tokens
            
            total = len(sorted_tokens)
            total_pages = max(1, (total + per_page - 1) // per_page)
            page = max(0, min(page, total_pages - 1))
            
            start = page * per_page
            end = min(start + per_page, total)
            page_tokens = sorted_tokens[start:end]
            
            kb = InlineKeyboardMarkup(row_width=2)
            for token in page_tokens:
                is_custom = token in custom_list
                emoji = "⚙️ " if is_custom else ""
                kb.insert(InlineKeyboardButton(f"{emoji}{token}", callback_data=f"tkn_{token}"))
            
            nav_buttons = []
            if page > 0:
                nav_buttons.append(InlineKeyboardButton("«", callback_data=f"tokens_{page-1}"))
            else:
                nav_buttons.append(InlineKeyboardButton(" ", callback_data="noop"))
            nav_buttons.append(InlineKeyboardButton(f"{page+1}/{total_pages}", callback_data="noop"))
            if page < total_pages - 1:
                nav_buttons.append(InlineKeyboardButton("»", callback_data=f"tokens_{page+1}"))
            else:
                nav_buttons.append(InlineKeyboardButton(" ", callback_data="noop"))
            kb.row(*nav_buttons)
            
            kb.add(InlineKeyboardButton("🔍 Поиск", callback_data="token_search"))
            kb.add(InlineKeyboardButton("« Назад", callback_data="lists_menu"))
            
            custom_count = len(custom_list)
            await callback.message.edit_text(
                f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n"
                f"<b>ВСЕ ТОКЕНЫ</b>\n"
                f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n\n"
                f"Всего: <code>{total}</code> токенов\n"
                f"⚙️ С настройками: <code>{custom_count}</code>\n\n"
                f"<i>Нажми на токен для настроек</i>\n\n"
                f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "token_search")
        async def cb_token_search(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("« Отмена", callback_data="tokens_0"))
            
            await callback.message.edit_text(
                "<b>🔍 ПОИСК ТОКЕНА</b>\n\n"
                "Введи название токена или его часть:\n\n"
                "<i>Например: BTC, ETH, DOGE...</i>",
                reply_markup=kb
            )
            await AdminStates.waiting_token_search.set()
            await callback.answer()
        
        @self.dp.message_handler(state=AdminStates.waiting_token_search)
        async def process_token_search(message: types.Message, state: FSMContext):
            if not self._is_admin(message.from_user.id):
                return
            
            query = message.text.strip().upper()
            await state.finish()
            
            all_tokens = []
            if self.candidate_manager:
                all_tokens = list(self.candidate_manager.candidates)
            
            found = [t for t in all_tokens if query in t]
            
            settings = self.load_settings()
            custom_list = settings.get('tokens', {}).get('custom_list', {})
            
            kb = InlineKeyboardMarkup(row_width=2)
            
            if found:
                for token in found[:20]:
                    is_custom = token in custom_list
                    emoji = "⚙️ " if is_custom else ""
                    kb.insert(InlineKeyboardButton(f"{emoji}{token}", callback_data=f"tkn_{token}"))
            
            kb.add(InlineKeyboardButton("🔍 Новый поиск", callback_data="token_search"))
            kb.add(InlineKeyboardButton("« Все токены", callback_data="tokens_0"))
            
            if found:
                text = f"<b>🔍 РЕЗУЛЬТАТЫ: {query}</b>\n\nНайдено: <code>{len(found)}</code> токенов"
                if len(found) > 20:
                    text += f"\n<i>(показаны первые 20)</i>"
            else:
                text = f"<b>🔍 РЕЗУЛЬТАТЫ: {query}</b>\n\n❌ Токены не найдены"
            
            await message.answer(text, reply_markup=kb)
        
        @self.dp.callback_query_handler(lambda c: c.data == "noop")
        async def cb_noop(callback: types.CallbackQuery):
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_") and not any(x in c.data for x in ["_lev_", "_size_", "_sl_", "_tp_", "_ts_", "_block_", "_unblock_", "_reset_", "_setlev_", "_setsize_", "_setsl_", "_settp_", "_setts_"]))
        async def cb_token_settings(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("tkn_", "")
            
            settings = self.load_settings()
            custom_list = settings.get('tokens', {}).get('custom_list', {})
            blacklist = settings.get('tokens', {}).get('blacklist', [])
            default_lev = settings.get('execution', {}).get('leverage', 1)
            default_size = settings.get('execution', {}).get('position_size_percent', 90)
            
            token_cfg = custom_list.get(token, {})
            lev = token_cfg.get('leverage', default_lev)
            size = token_cfg.get('position_size_percent', default_size)
            
            sl = token_cfg.get('stop_loss', settings.get('risk', {}).get('stop_loss', {}))
            tp = token_cfg.get('take_profit', settings.get('risk', {}).get('take_profit', {}))
            ts = token_cfg.get('trailing_stop', settings.get('risk', {}).get('trailing_stop', {}))
            
            is_custom = token in custom_list
            is_blacklisted = token in blacklist
            
            lev_text = f"{lev}x" if lev > 1 else "1x"
            sl_pct = abs(sl.get('percent', 3))
            sl_text = f"-{sl_pct}% PnL" if sl.get('enabled', True) else "Выкл"
            tp_text = f"+{tp.get('percent', 10)}%" if tp.get('enabled') else "Выкл"
            
            ts_enabled = ts.get('enabled', True)
            ts_act = ts.get('activation_percent', 3)
            ts_drop = ts.get('drop_percent', 2)
            ts_text = f"+{ts_act}%/-{ts_drop}%" if ts_enabled else "Выкл"
            
            kb = InlineKeyboardMarkup(row_width=2)
            kb.add(
                InlineKeyboardButton(f"Плечо: {lev_text}", callback_data=f"tkn_lev_{token}"),
                InlineKeyboardButton(f"Размер: {size}%", callback_data=f"tkn_size_{token}")
            )
            kb.add(
                InlineKeyboardButton(f"SL: {sl_text}", callback_data=f"tkn_sl_{token}"),
                InlineKeyboardButton(f"TS: {ts_text}", callback_data=f"tkn_ts_{token}")
            )
            kb.add(
                InlineKeyboardButton(f"TP: {tp_text}", callback_data=f"tkn_tp_{token}")
            )
            
            if is_blacklisted:
                kb.add(InlineKeyboardButton("✅ Убрать из ЧС", callback_data=f"tkn_unblock_{token}"))
            else:
                kb.add(InlineKeyboardButton("🚫 В чёрный список", callback_data=f"tkn_block_{token}"))
            
            if is_custom:
                kb.add(InlineKeyboardButton("🔄 Сбросить настройки", callback_data=f"tkn_reset_{token}"))
            
            kb.add(InlineKeyboardButton("Назад", callback_data="tokens_0"))
            
            status = "⚙️ Кастомные настройки" if is_custom else "📋 Глобальные настройки"
            if is_blacklisted:
                status = "🚫 В ЧЁРНОМ СПИСКЕ"
            
            sl_explain = f"При {lev}x плече: цена -{sl_pct/lev:.1f}% = PnL -{sl_pct}%"
            
            await callback.message.edit_text(
                f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n"
                f"<b>ТОКЕН: {token}</b>\n"
                f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n\n"
                f"<b>Статус:</b> {status}\n\n"
                f"<b>Настройки:</b>\n"
                f"├ Плечо: <code>{lev_text}</code>\n"
                f"├ Размер: <code>{size}%</code>\n"
                f"├ Stop-Loss: <code>{sl_text}</code>\n"
                f"├ Trailing: <code>{ts_text}</code>\n"
                f"└ Take-Profit: <code>{tp_text}</code>\n\n"
                f"<i>{sl_explain}</i>\n\n"
                f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_lev_"))
        async def cb_token_leverage(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("tkn_lev_", "")
            
            kb = InlineKeyboardMarkup(row_width=4)
            leverages = [1, 2, 3, 5, 10, 15, 20, 25]
            for lev in leverages:
                kb.insert(InlineKeyboardButton(f"{lev}x", callback_data=f"tkn_setlev_{token}_{lev}"))
            kb.add(InlineKeyboardButton("Назад", callback_data=f"tkn_{token}"))
            
            await callback.message.edit_text(
                f"<b>ПЛЕЧО ДЛЯ {token}</b>\n\n<i>Выбери плечо:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_setlev_"))
        async def cb_token_set_leverage(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("tkn_setlev_", "").rsplit("_", 1)
            token = parts[0]
            lev = int(parts[1])
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            if 'custom_list' not in settings['tokens']:
                settings['tokens']['custom_list'] = {}
            if token not in settings['tokens']['custom_list']:
                settings['tokens']['custom_list'][token] = {}
            
            settings['tokens']['custom_list'][token]['leverage'] = lev
            self.save_settings(settings)
            
            await callback.answer(f"Плечо {token}: {lev}x")
            
            callback.data = f"tkn_{token}"
            await cb_token_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_size_"))
        async def cb_token_size(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("tkn_size_", "")
            
            kb = InlineKeyboardMarkup(row_width=4)
            sizes = [10, 25, 50, 75, 90, 100]
            for size in sizes:
                kb.insert(InlineKeyboardButton(f"{size}%", callback_data=f"tkn_setsize_{token}_{size}"))
            kb.add(InlineKeyboardButton("Назад", callback_data=f"tkn_{token}"))
            
            await callback.message.edit_text(
                f"<b>РАЗМЕР ДЛЯ {token}</b>\n\n<i>Выбери % от баланса:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_setsize_"))
        async def cb_token_set_size(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("tkn_setsize_", "").rsplit("_", 1)
            token = parts[0]
            size = int(parts[1])
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            if 'custom_list' not in settings['tokens']:
                settings['tokens']['custom_list'] = {}
            if token not in settings['tokens']['custom_list']:
                settings['tokens']['custom_list'][token] = {}
            
            settings['tokens']['custom_list'][token]['position_size_percent'] = size
            self.save_settings(settings)
            
            await callback.answer(f"Размер {token}: {size}%")
            
            callback.data = f"tkn_{token}"
            await cb_token_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_sl_"))
        async def cb_token_sl(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("tkn_sl_", "")
            
            kb = InlineKeyboardMarkup(row_width=4)
            sls = [1, 2, 3, 5, 7, 10, 15]
            for sl in sls:
                kb.insert(InlineKeyboardButton(f"-{sl}%", callback_data=f"tkn_setsl_{token}_{sl}"))
            kb.add(InlineKeyboardButton("Выключить", callback_data=f"tkn_setsl_{token}_0"))
            kb.add(InlineKeyboardButton("Назад", callback_data=f"tkn_{token}"))
            
            await callback.message.edit_text(
                f"<b>STOP-LOSS ДЛЯ {token}</b>\n\n<i>Выбери % убытка:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_setsl_"))
        async def cb_token_set_sl(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("tkn_setsl_", "").rsplit("_", 1)
            token = parts[0]
            sl = int(parts[1])
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            if 'custom_list' not in settings['tokens']:
                settings['tokens']['custom_list'] = {}
            if token not in settings['tokens']['custom_list']:
                settings['tokens']['custom_list'][token] = {}
            
            settings['tokens']['custom_list'][token]['stop_loss'] = {
                'enabled': sl > 0,
                'percent': sl
            }
            self.save_settings(settings)
            
            text = f"SL {token}: -{sl}%" if sl > 0 else f"SL {token}: выключен"
            await callback.answer(text)
            
            callback.data = f"tkn_{token}"
            await cb_token_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_tp_"))
        async def cb_token_tp(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("tkn_tp_", "")
            
            kb = InlineKeyboardMarkup(row_width=4)
            tps = [5, 10, 15, 25, 50, 100]
            for tp in tps:
                kb.insert(InlineKeyboardButton(f"+{tp}%", callback_data=f"tkn_settp_{token}_{tp}"))
            kb.add(InlineKeyboardButton("Выключить", callback_data=f"tkn_settp_{token}_0"))
            kb.add(InlineKeyboardButton("Назад", callback_data=f"tkn_{token}"))
            
            await callback.message.edit_text(
                f"<b>TAKE-PROFIT ДЛЯ {token}</b>\n\n<i>Выбери % прибыли:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_settp_"))
        async def cb_token_set_tp(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("tkn_settp_", "").rsplit("_", 1)
            token = parts[0]
            tp = int(parts[1])
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            if 'custom_list' not in settings['tokens']:
                settings['tokens']['custom_list'] = {}
            if token not in settings['tokens']['custom_list']:
                settings['tokens']['custom_list'][token] = {}
            
            settings['tokens']['custom_list'][token]['take_profit'] = {
                'enabled': tp > 0,
                'percent': tp
            }
            self.save_settings(settings)
            
            text = f"TP {token}: +{tp}%" if tp > 0 else f"TP {token}: выключен"
            await callback.answer(text)
            
            callback.data = f"tkn_{token}"
            await cb_token_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_ts_"))
        async def cb_token_ts(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("tkn_ts_", "")
            
            settings = self.load_settings()
            token_cfg = settings.get('tokens', {}).get('custom_list', {}).get(token, {})
            ts = token_cfg.get('trailing_stop', settings.get('risk', {}).get('trailing_stop', {}))
            current_act = ts.get('activation_percent', 3)
            current_drop = ts.get('drop_percent', 2)
            
            kb = InlineKeyboardMarkup(row_width=3)
            kb.add(InlineKeyboardButton("─── Активация (рост) ───", callback_data="noop"))
            activations = [2, 3, 5, 7, 10, 15]
            for act in activations:
                marker = "✓ " if act == current_act else ""
                kb.insert(InlineKeyboardButton(f"{marker}+{act}%", callback_data=f"tkn_setts_act_{token}_{act}"))
            
            kb.add(InlineKeyboardButton("─── Откат (падение) ───", callback_data="noop"))
            drops = [1, 2, 3, 5, 7, 10]
            for drop in drops:
                marker = "✓ " if drop == current_drop else ""
                kb.insert(InlineKeyboardButton(f"{marker}-{drop}%", callback_data=f"tkn_setts_drop_{token}_{drop}"))
            
            kb.add(InlineKeyboardButton("Выключить", callback_data=f"tkn_setts_off_{token}"))
            kb.add(InlineKeyboardButton("Назад", callback_data=f"tkn_{token}"))
            
            await callback.message.edit_text(
                f"<b>TRAILING STOP ДЛЯ {token}</b>\n\n"
                f"<b>Текущие:</b> +{current_act}% / -{current_drop}%\n\n"
                f"<i>Активация:</i> при росте на +X%\n"
                f"<i>Откат:</i> закрыть если упало на -Y% от пика",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_setts_act_"))
        async def cb_token_set_ts_act(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("tkn_setts_act_", "").rsplit("_", 1)
            token = parts[0]
            act = int(parts[1])
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            if 'custom_list' not in settings['tokens']:
                settings['tokens']['custom_list'] = {}
            if token not in settings['tokens']['custom_list']:
                settings['tokens']['custom_list'][token] = {}
            if 'trailing_stop' not in settings['tokens']['custom_list'][token]:
                ts_default = settings.get('risk', {}).get('trailing_stop', {})
                settings['tokens']['custom_list'][token]['trailing_stop'] = {
                    'enabled': True,
                    'activation_percent': ts_default.get('activation_percent', 3),
                    'drop_percent': ts_default.get('drop_percent', 2)
                }
            
            settings['tokens']['custom_list'][token]['trailing_stop']['activation_percent'] = act
            settings['tokens']['custom_list'][token]['trailing_stop']['enabled'] = True
            self.save_settings(settings)
            
            await callback.answer(f"TS {token}: активация +{act}%")
            
            callback.data = f"tkn_ts_{token}"
            await cb_token_ts(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_setts_drop_"))
        async def cb_token_set_ts_drop(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("tkn_setts_drop_", "").rsplit("_", 1)
            token = parts[0]
            drop = int(parts[1])
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            if 'custom_list' not in settings['tokens']:
                settings['tokens']['custom_list'] = {}
            if token not in settings['tokens']['custom_list']:
                settings['tokens']['custom_list'][token] = {}
            if 'trailing_stop' not in settings['tokens']['custom_list'][token]:
                ts_default = settings.get('risk', {}).get('trailing_stop', {})
                settings['tokens']['custom_list'][token]['trailing_stop'] = {
                    'enabled': True,
                    'activation_percent': ts_default.get('activation_percent', 3),
                    'drop_percent': ts_default.get('drop_percent', 2)
                }
            
            settings['tokens']['custom_list'][token]['trailing_stop']['drop_percent'] = drop
            settings['tokens']['custom_list'][token]['trailing_stop']['enabled'] = True
            self.save_settings(settings)
            
            await callback.answer(f"TS {token}: откат -{drop}%")
            
            callback.data = f"tkn_ts_{token}"
            await cb_token_ts(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_setts_off_"))
        async def cb_token_set_ts_off(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("tkn_setts_off_", "")
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            if 'custom_list' not in settings['tokens']:
                settings['tokens']['custom_list'] = {}
            if token not in settings['tokens']['custom_list']:
                settings['tokens']['custom_list'][token] = {}
            
            settings['tokens']['custom_list'][token]['trailing_stop'] = {
                'enabled': False,
                'activation_percent': 3,
                'drop_percent': 2
            }
            self.save_settings(settings)
            
            await callback.answer(f"TS {token}: выключен")
            
            callback.data = f"tkn_{token}"
            await cb_token_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_block_"))
        async def cb_token_block(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("tkn_block_", "")
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            if 'blacklist' not in settings['tokens']:
                settings['tokens']['blacklist'] = []
            
            if token not in settings['tokens']['blacklist']:
                settings['tokens']['blacklist'].append(token)
                self.save_settings(settings)
            
            await callback.answer(f"{token} в чёрном списке")
            
            callback.data = f"tkn_{token}"
            await cb_token_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_unblock_"))
        async def cb_token_unblock(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("tkn_unblock_", "")
            
            settings = self.load_settings()
            if token in settings.get('tokens', {}).get('blacklist', []):
                settings['tokens']['blacklist'].remove(token)
                self.save_settings(settings)
            
            await callback.answer(f"{token} убран из ЧС")
            
            callback.data = f"tkn_{token}"
            await cb_token_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tkn_reset_"))
        async def cb_token_reset(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("tkn_reset_", "")
            
            settings = self.load_settings()
            if token in settings.get('tokens', {}).get('custom_list', {}):
                del settings['tokens']['custom_list'][token]
                self.save_settings(settings)
            
            await callback.answer(f"{token}: настройки сброшены")
            
            callback.data = f"tkn_{token}"
            await cb_token_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "trading")
        async def cb_trading(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                await callback.answer("Доступ запрещён", show_alert=True)
                return
            
            settings = self.load_settings()
            execution = settings.get('execution', {})
            leverage = execution.get('leverage', 1)
            position_pct = execution.get('position_size_percent', 100)
            
            bybit_balance = await self._get_bybit_balance()
            usdt = bybit_balance.get('usdt', 0) if bybit_balance else 0
            
            kb = InlineKeyboardMarkup(row_width=1)
            
            leverage_text = "1x (спот)" if leverage == 1 else f"{leverage}x"
            kb.add(
                InlineKeyboardButton(f"Плечо: {leverage_text}", callback_data="edit_leverage")
            )
            kb.add(
                InlineKeyboardButton(f"Позиция: {position_pct}%", callback_data="edit_position")
            )
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            position_usdt = usdt * position_pct / 100
            leveraged_position = position_usdt * leverage
            
            mode_text = "СПОТ (1x)" if leverage == 1 else f"ФЬЮЧЕРСЫ {leverage}x"
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>НАСТРОЙКИ ТОРГОВЛИ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Баланс Bybit:</b> <code>${usdt:.2f}</code>

<b>Режим:</b> {mode_text}
<b>Позиция:</b> <code>{position_pct}%</code> (≈${position_usdt:.2f})
<b>С плечом:</b> ${position_usdt:.2f} × {leverage} = <code>${leveraged_position:.2f}</code>

<i>ℹ️ Все сделки через фьючерсы Bybit</i>
<i>1x = как спот (SL/TP работают!)</i>
<i>2x+ = торговля с плечом</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_leverage")
        async def cb_edit_leverage(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=4)
            kb.insert(InlineKeyboardButton("1x (спот)", callback_data="leverage_1"))
            for lev in [2, 3, 5, 10, 20, 50]:
                kb.insert(InlineKeyboardButton(f"{lev}x", callback_data=f"leverage_{lev}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="settings_menu"))
            
            await callback.message.edit_text(
                "<b>ВЫБЕРИТЕ ПЛЕЧО</b>\n\n"
                "<b>1x</b> = как спот (без плеча)\n"
                "<b>2x+</b> = фьючерсы с плечом\n\n"
                "<i>Если плечо недоступно для токена,\n"
                "бот автоматически выберет максимальное.</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("leverage_"))
        async def cb_set_leverage(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            leverage = int(callback.data.replace("leverage_", ""))
            
            settings = self.load_settings()
            if 'execution' not in settings:
                settings['execution'] = {}
            settings['execution']['leverage'] = leverage
            self.save_settings(settings)
            
            await callback.answer(f"Плечо установлено: {leverage}x")
            await cb_trading(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_position")
        async def cb_edit_position(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            bybit_balance = await self._get_bybit_balance()
            usdt = bybit_balance.get('usdt', 0) if bybit_balance else 0
            
            kb = InlineKeyboardMarkup(row_width=3)
            for pct in [25, 50, 75, 90]:
                amount = usdt * pct / 100
                kb.insert(InlineKeyboardButton(f"{pct}% (${amount:.0f})", callback_data=f"position_{pct}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="settings_menu"))
            
            await callback.message.edit_text(
                f"<b>РАЗМЕР ПОЗИЦИИ</b>\n\n"
                f"<b>Баланс:</b> <code>${usdt:.2f}</code>\n\n"
                f"<i>Выберите % от баланса:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("position_"))
        async def cb_set_position(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            pct = int(callback.data.replace("position_", ""))
            
            settings = self.load_settings()
            if 'execution' not in settings:
                settings['execution'] = {}
            settings['execution']['position_size_percent'] = pct
            self.save_settings(settings)
            
            await callback.answer(f"Размер позиции: {pct}%")
            await cb_trading(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "risks")
        async def cb_risks(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            risk = settings.get('risk', {})
            
            sl = risk.get('stop_loss', {})
            ts = risk.get('trailing_stop', {})
            tp = risk.get('take_profit', {})
            te = risk.get('time_exit', {})
            ce = risk.get('cross_exchange', {})
            
            sl_mode = sl.get('mode', 'position')
            sl_mode_text = "PnL" if sl_mode == 'position' else "Цена"
            
            kb = InlineKeyboardMarkup(row_width=1)
            
            sl_status = "[ON]" if sl.get('enabled', True) else "[OFF]"
            kb.add(InlineKeyboardButton(
                f"{sl_status} Stop-Loss: {sl.get('percent', -5)}% ({sl_mode_text})",
                callback_data="edit_stop_loss"
            ))
            
            ts_status = "[ON]" if ts.get('enabled', True) else "[OFF]"
            kb.add(InlineKeyboardButton(
                f"{ts_status} Trailing: +{ts.get('activation_percent', 3)}% / -{ts.get('callback_percent', 2)}%",
                callback_data="edit_trailing"
            ))
            
            tp_status = "[ON]" if tp.get('enabled', False) else "[OFF]"
            kb.add(InlineKeyboardButton(
                f"{tp_status} Take-Profit: {tp.get('percent', 50)}%",
                callback_data="edit_take_profit"
            ))
            
            te_status = "[ON]" if te.get('enabled', True) else "[OFF]"
            te_secs = te.get('stagnant_seconds', 300)
            kb.add(InlineKeyboardButton(
                f"{te_status} Time Exit: {te_secs}с",
                callback_data="edit_time_exit"
            ))
            
            ce_status = "[ON]" if ce.get('enabled', True) else "[OFF]"
            ce_pct = ce.get('max_gain_after_first_listing_percent', 60)
            kb.add(InlineKeyboardButton(
                f"{ce_status} Cross-Exchange: макс. {ce_pct}%",
                callback_data="edit_cross_exchange"
            ))
            
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>РИСК-МЕНЕДЖМЕНТ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Stop-Loss:</b> {sl.get('percent', -5)}% ({sl_mode_text}) {'✅' if sl.get('enabled') else '❌'}
<b>Trailing:</b> +{ts.get('activation_percent', 3)}%/-{ts.get('callback_percent', 2)}% {'✅' if ts.get('enabled') else '❌'}
<b>Take-Profit:</b> {tp.get('percent', 50)}% {'✅' if tp.get('enabled') else '❌'}
<b>Time Exit:</b> {te_secs}с {'✅' if te.get('enabled') else '❌'}
<b>Cross-Exchange:</b> макс. {ce_pct}% {'✅' if ce.get('enabled') else '❌'}

<i>Нажмите для редактирования</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_stop_loss")
        async def cb_edit_stop_loss(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            sl = settings.get('risk', {}).get('stop_loss', {})
            sl_enabled = sl.get('enabled', True)
            sl_mode = sl.get('mode', 'position')
            sl_percent = sl.get('percent', -5)
            
            mode_text = "PnL позиции" if sl_mode == 'position' else "Изм. цены"
            mode_desc = "с учётом плеча" if sl_mode == 'position' else "без учёта плеча"
            
            kb = InlineKeyboardMarkup(row_width=3)
            for pct in [-3, -5, -7, -10, -15, -20]:
                marker = "✓ " if pct == sl_percent else ""
                kb.insert(InlineKeyboardButton(f"{marker}{pct}%", callback_data=f"sl_{pct}"))
            
            toggle_mode_text = "Цена" if sl_mode == 'position' else "PnL позиции"
            kb.add(InlineKeyboardButton(f"Режим: {mode_text} → {toggle_mode_text}", callback_data="toggle_sl_mode"))
            
            toggle_text = "Выключить" if sl_enabled else "Включить"
            kb.add(InlineKeyboardButton(toggle_text, callback_data="toggle_sl"))
            kb.add(InlineKeyboardButton("Назад", callback_data="risks"))
            
            await callback.message.edit_text(
                "<b>STOP-LOSS</b>\n\n"
                f"<b>Текущий:</b> <code>{sl_percent}%</code>\n"
                f"<b>Режим:</b> <code>{mode_text}</code> ({mode_desc})\n"
                f"<b>Статус:</b> {'Включён' if sl_enabled else 'Выключен'}\n\n"
                "<i>Режим 'PnL позиции':</i>\n"
                "<i>При плече 3x и SL -3% → закроем при -1% цены</i>\n\n"
                "<i>Режим 'Изм. цены':</i>\n"
                "<i>При плече 3x и SL -3% → закроем при -3% цены</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("sl_"))
        async def cb_set_stop_loss(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            pct = int(callback.data.replace("sl_", ""))
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'stop_loss' not in settings['risk']:
                settings['risk']['stop_loss'] = {}
            settings['risk']['stop_loss']['percent'] = pct
            settings['risk']['stop_loss']['enabled'] = True
            self.save_settings(settings)
            
            await callback.answer(f"Stop-Loss: {pct}%")
            await cb_risks(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "toggle_sl")
        async def cb_toggle_sl(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'stop_loss' not in settings['risk']:
                settings['risk']['stop_loss'] = {}
            
            current = settings['risk']['stop_loss'].get('enabled', True)
            settings['risk']['stop_loss']['enabled'] = not current
            self.save_settings(settings)
            
            status = "выключен" if current else "включён"
            await callback.answer(f"Stop-Loss {status}")
            await cb_risks(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "toggle_sl_mode")
        async def cb_toggle_sl_mode(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'stop_loss' not in settings['risk']:
                settings['risk']['stop_loss'] = {}
            
            current_mode = settings['risk']['stop_loss'].get('mode', 'position')
            new_mode = 'price' if current_mode == 'position' else 'position'
            settings['risk']['stop_loss']['mode'] = new_mode
            self.save_settings(settings)
            
            mode_text = "PnL позиции" if new_mode == 'position' else "Изменение цены"
            await callback.answer(f"Режим SL: {mode_text}")
            await cb_edit_stop_loss(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_trailing")
        async def cb_edit_trailing(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=2)
            presets = [
                ("+2% / -1%", "2_1"),
                ("+3% / -2%", "3_2"),
                ("+5% / -2%", "5_2"),
                ("+5% / -3%", "5_3"),
                ("+10% / -3%", "10_3"),
                ("+10% / -5%", "10_5"),
            ]
            for text, data in presets:
                kb.insert(InlineKeyboardButton(text, callback_data=f"ts_{data}"))
            
            settings = self.load_settings()
            ts_enabled = settings.get('risk', {}).get('trailing_stop', {}).get('enabled', True)
            toggle_text = "Выключить" if ts_enabled else "Включить"
            kb.add(InlineKeyboardButton(toggle_text, callback_data="toggle_ts"))
            kb.add(InlineKeyboardButton("Назад", callback_data="risks"))
            
            await callback.message.edit_text(
                "<b>TRAILING STOP</b>\n\n"
                "<i>Формат: Активация / Откат</i>\n"
                "<i>Выберите настройку:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("ts_"))
        async def cb_set_trailing(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("ts_", "").split("_")
            activation = int(parts[0])
            cb_pct = int(parts[1])
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'trailing_stop' not in settings['risk']:
                settings['risk']['trailing_stop'] = {}
            settings['risk']['trailing_stop']['activation_percent'] = activation
            settings['risk']['trailing_stop']['callback_percent'] = cb_pct
            settings['risk']['trailing_stop']['enabled'] = True
            self.save_settings(settings)
            
            await callback.answer(f"Trailing: +{activation}% / -{cb_pct}%")
            await cb_risks(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "toggle_ts")
        async def cb_toggle_ts(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'trailing_stop' not in settings['risk']:
                settings['risk']['trailing_stop'] = {}
            
            current = settings['risk']['trailing_stop'].get('enabled', True)
            settings['risk']['trailing_stop']['enabled'] = not current
            self.save_settings(settings)
            
            status = "выключен" if current else "включён"
            await callback.answer(f"Trailing Stop {status}")
            await cb_risks(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_take_profit")
        async def cb_edit_take_profit(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=3)
            for pct in [20, 30, 50, 75, 100, 150]:
                kb.insert(InlineKeyboardButton(f"+{pct}%", callback_data=f"tp_{pct}"))
            
            settings = self.load_settings()
            tp_enabled = settings.get('risk', {}).get('take_profit', {}).get('enabled', False)
            toggle_text = "Выключить" if tp_enabled else "Включить"
            kb.add(InlineKeyboardButton(toggle_text, callback_data="toggle_tp"))
            kb.add(InlineKeyboardButton("Назад", callback_data="risks"))
            
            await callback.message.edit_text(
                "<b>TAKE-PROFIT</b>\n\n"
                "<i>Выберите уровень Take-Profit:</i>\n\n"
                "<i>Рекомендуется использовать Trailing Stop\n"
                "вместо фиксированного Take-Profit</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tp_"))
        async def cb_set_take_profit(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            pct = int(callback.data.replace("tp_", ""))
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'take_profit' not in settings['risk']:
                settings['risk']['take_profit'] = {}
            settings['risk']['take_profit']['percent'] = pct
            settings['risk']['take_profit']['enabled'] = True
            self.save_settings(settings)
            
            await callback.answer(f"Take-Profit: +{pct}%")
            await cb_risks(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "toggle_tp")
        async def cb_toggle_tp(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'take_profit' not in settings['risk']:
                settings['risk']['take_profit'] = {}
            
            current = settings['risk']['take_profit'].get('enabled', False)
            settings['risk']['take_profit']['enabled'] = not current
            self.save_settings(settings)
            
            status = "выключен" if current else "включён"
            await callback.answer(f"Take-Profit {status}")
            await cb_risks(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_time_exit")
        async def cb_edit_time_exit(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            te = settings.get('risk', {}).get('time_exit', {})
            te_enabled = te.get('enabled', True)
            te_secs = te.get('stagnant_seconds', 300)
            te_threshold = te.get('stagnant_threshold_percent', 0.5)
            
            kb = InlineKeyboardMarkup(row_width=3)
            for secs in [60, 120, 180, 300, 600, 900]:
                marker = "✓ " if secs == te_secs else ""
                mins = secs // 60
                kb.insert(InlineKeyboardButton(f"{marker}{mins}м", callback_data=f"te_secs_{secs}"))
            
            toggle_text = "Выключить" if te_enabled else "Включить"
            kb.add(InlineKeyboardButton(toggle_text, callback_data="toggle_te"))
            kb.add(InlineKeyboardButton("Назад", callback_data="risks"))
            
            await callback.message.edit_text(
                "<b>TIME EXIT</b>\n\n"
                f"<b>Время:</b> <code>{te_secs}с</code> ({te_secs//60} мин)\n"
                f"<b>Порог движения:</b> <code>{te_threshold}%</code>\n"
                f"<b>Статус:</b> {'Включён' if te_enabled else 'Выключен'}\n\n"
                "<i>Закрыть позицию, если цена не двигалась\n"
                "больше порога за указанное время.</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("te_secs_"))
        async def cb_set_time_exit(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            secs = int(callback.data.replace("te_secs_", ""))
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'time_exit' not in settings['risk']:
                settings['risk']['time_exit'] = {}
            settings['risk']['time_exit']['stagnant_seconds'] = secs
            settings['risk']['time_exit']['enabled'] = True
            self.save_settings(settings)
            
            await callback.answer(f"Time Exit: {secs}с")
            await cb_risks(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "toggle_te")
        async def cb_toggle_te(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'time_exit' not in settings['risk']:
                settings['risk']['time_exit'] = {}
            
            current = settings['risk']['time_exit'].get('enabled', True)
            settings['risk']['time_exit']['enabled'] = not current
            self.save_settings(settings)
            
            status = "выключен" if current else "включён"
            await callback.answer(f"Time Exit {status}")
            await cb_risks(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "edit_cross_exchange")
        async def cb_edit_cross_exchange(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            ce = settings.get('risk', {}).get('cross_exchange', {})
            ce_enabled = ce.get('enabled', True)
            ce_pct = ce.get('max_gain_after_first_listing_percent', 60)
            ce_hours = ce.get('tracking_hours', 24)
            
            kb = InlineKeyboardMarkup(row_width=3)
            for pct in [30, 40, 50, 60, 80, 100]:
                marker = "✓ " if pct == ce_pct else ""
                kb.insert(InlineKeyboardButton(f"{marker}{pct}%", callback_data=f"ce_pct_{pct}"))
            
            toggle_text = "Выключить" if ce_enabled else "Включить"
            kb.add(InlineKeyboardButton(toggle_text, callback_data="toggle_ce"))
            kb.add(InlineKeyboardButton("Назад", callback_data="risks"))
            
            await callback.message.edit_text(
                "<b>CROSS-EXCHANGE ЗАЩИТА</b>\n\n"
                f"<b>Макс. рост:</b> <code>{ce_pct}%</code>\n"
                f"<b>Отслеживание:</b> <code>{ce_hours}ч</code>\n"
                f"<b>Статус:</b> {'Включён' if ce_enabled else 'Выключен'}\n\n"
                "<i>Если токен уже вырос на другой бирже\n"
                "больше указанного % — не покупаем.</i>\n\n"
                "<i>Пример: листинг на Bithumb, токен вырос 70%.\n"
                "При макс. 60% — не будем покупать на Bybit.</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("ce_pct_"))
        async def cb_set_cross_exchange(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            pct = int(callback.data.replace("ce_pct_", ""))
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'cross_exchange' not in settings['risk']:
                settings['risk']['cross_exchange'] = {}
            settings['risk']['cross_exchange']['max_gain_after_first_listing_percent'] = pct
            settings['risk']['cross_exchange']['enabled'] = True
            self.save_settings(settings)
            
            await callback.answer(f"Cross-Exchange: макс. {pct}%")
            await cb_risks(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "toggle_ce")
        async def cb_toggle_ce(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            if 'risk' not in settings:
                settings['risk'] = {}
            if 'cross_exchange' not in settings['risk']:
                settings['risk']['cross_exchange'] = {}
            
            current = settings['risk']['cross_exchange'].get('enabled', True)
            settings['risk']['cross_exchange']['enabled'] = not current
            self.save_settings(settings)
            
            status = "выключена" if current else "включена"
            await callback.answer(f"Cross-Exchange защита {status}")
            await cb_risks(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "blacklist")
        async def cb_blacklist(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            blacklist = settings.get('tokens', {}).get('blacklist', [])
            
            kb = InlineKeyboardMarkup(row_width=1)
            kb.add(InlineKeyboardButton("Добавить токен", callback_data="add_blacklist"))
            
            if blacklist:
                kb.add(InlineKeyboardButton("Очистить весь список", callback_data="clear_blacklist"))
                
                for token in blacklist[:10]:
                    kb.add(InlineKeyboardButton(f"{token}", callback_data=f"rm_bl_{token}"))
            
            kb.add(InlineKeyboardButton("Назад", callback_data="lists_menu"))
            
            tokens_text = "\n".join([f"• <code>{t}</code>" for t in blacklist[:15]])
            if len(blacklist) > 15:
                tokens_text += f"\n<i>... и ещё {len(blacklist) - 15}</i>"
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>ЧЁРНЫЙ СПИСОК</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Токены ({len(blacklist)}):</b>
{tokens_text if tokens_text else '<i>Список пуст</i>'}

<i>Токены из чёрного списка не будут
торговаться автоматически.</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "add_blacklist")
        async def cb_add_blacklist(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            await AdminStates.waiting_add_blacklist.set()
            
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Отмена", callback_data="cancel_input"))
            
            await callback.message.edit_text(
                "<b>ДОБАВИТЬ В ЧЁРНЫЙ СПИСОК</b>\n\n"
                "<i>Введите тикер токена (например: BTC, ETH, DOGE):</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.message_handler(state=AdminStates.waiting_add_blacklist)
        async def process_add_blacklist(message: types.Message, state: FSMContext):
            if not self._is_admin(message.from_user.id):
                return
            
            token = message.text.strip().upper()
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            if 'blacklist' not in settings['tokens']:
                settings['tokens']['blacklist'] = []
            
            if token in settings['tokens']['blacklist']:
                await message.answer(f"<code>{token}</code> уже в чёрном списке")
            else:
                settings['tokens']['blacklist'].append(token)
                self.save_settings(settings)
                await message.answer(f"<code>{token}</code> добавлен в чёрный список")
            
            await state.finish()
            
            await message.answer(
                self._get_main_menu_text(),
                reply_markup=self._get_main_keyboard()
            )
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("rm_bl_"))
        async def cb_remove_blacklist(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("rm_bl_", "")
            
            settings = self.load_settings()
            if token in settings.get('tokens', {}).get('blacklist', []):
                settings['tokens']['blacklist'].remove(token)
                self.save_settings(settings)
                await callback.answer(f"{token} удалён")
            
            await cb_blacklist(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "clear_blacklist")
        async def cb_clear_blacklist(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            settings['tokens']['blacklist'] = []
            self.save_settings(settings)
            
            await callback.answer("Чёрный список очищен")
            await cb_blacklist(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "custom_list")
        async def cb_custom_list(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            custom_list = settings.get('tokens', {}).get('custom_list', {})
            default_settings = settings.get('execution', {})
            default_lev = default_settings.get('leverage', 1)
            default_size = default_settings.get('position_size_percent', 90)
            
            kb = InlineKeyboardMarkup(row_width=1)
            kb.add(InlineKeyboardButton("Добавить токен", callback_data="add_custom_token"))
            
            if custom_list:
                kb.add(InlineKeyboardButton("Очистить всё", callback_data="clear_custom_list"))
                
                for token, cfg in list(custom_list.items())[:10]:
                    lev = cfg.get('leverage', default_lev)
                    size = cfg.get('position_size_percent', default_size)
                    kb.add(InlineKeyboardButton(f"{token} — {lev}x | {size}%", callback_data=f"cl_edit_{token}"))
            
            kb.add(InlineKeyboardButton("Назад", callback_data="lists_menu"))
            
            tokens_lines = []
            for token, cfg in list(custom_list.items())[:15]:
                lev = cfg.get('leverage', default_lev)
                size = cfg.get('position_size_percent', default_size)
                sl = cfg.get('stop_loss', {}).get('percent', 0)
                tp = cfg.get('take_profit', {}).get('percent', 0)
                sl_text = f"SL:{sl}%" if sl else ""
                tp_text = f"TP:{tp}%" if tp else ""
                risk_text = f" | {sl_text} {tp_text}".strip() if sl_text or tp_text else ""
                tokens_lines.append(f"• <code>{token}</code> — <b>{lev}x</b> | {size}%{risk_text}")
            tokens_text = "\n".join(tokens_lines)
            
            if len(custom_list) > 15:
                tokens_text += f"\n<i>... и ещё {len(custom_list) - 15}</i>"
            
            default_text = "1x (спот)" if default_lev == 1 else f"{default_lev}x"
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>КАСТОМ ЛИСТ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Глобальные настройки:</b>
• Плечо: <code>{default_text}</code>
• Размер: <code>{default_size}%</code>

<b>Токены с кастомными настройками ({len(custom_list)}):</b>
{tokens_text if tokens_text else '<i>Список пуст</i>'}

<i>Добавь токен для индивидуальных
настроек плеча, размера и рисков.</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "add_custom_token")
        async def cb_add_custom_token(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            await AdminStates.waiting_add_whitelist.set()
            
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Отмена", callback_data="cancel_input"))
            
            await callback.message.edit_text(
                "<b>ДОБАВИТЬ ТОКЕН В КАСТОМ ЛИСТ</b>\n\n"
                "<i>Введите тикер токена (например: BTC, ETH, DOGE):</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.message_handler(state=AdminStates.waiting_add_whitelist)
        async def process_add_custom_token(message: types.Message, state: FSMContext):
            if not self._is_admin(message.from_user.id):
                return
            
            token = message.text.strip().upper()
            await state.update_data(custom_token=token)
            
            settings = self.load_settings()
            custom_list = settings.get('tokens', {}).get('custom_list', {})
            
            if token in custom_list:
                await state.finish()
                await message.answer(f"<code>{token}</code> уже добавлен")
                return
            
            kb = InlineKeyboardMarkup(row_width=4)
            kb.insert(InlineKeyboardButton("1x", callback_data=f"cl_lev_{token}_1"))
            kb.insert(InlineKeyboardButton("2x", callback_data=f"cl_lev_{token}_2"))
            kb.insert(InlineKeyboardButton("3x", callback_data=f"cl_lev_{token}_3"))
            kb.insert(InlineKeyboardButton("5x", callback_data=f"cl_lev_{token}_5"))
            kb.insert(InlineKeyboardButton("10x", callback_data=f"cl_lev_{token}_10"))
            kb.insert(InlineKeyboardButton("20x", callback_data=f"cl_lev_{token}_20"))
            kb.insert(InlineKeyboardButton("50x", callback_data=f"cl_lev_{token}_50"))
            kb.add(InlineKeyboardButton("Отмена", callback_data="custom_list"))
            
            await state.finish()
            await message.answer(
                f"<b>НАСТРОЙКИ ДЛЯ {token}</b>\n\n"
                f"<b>Шаг 1/3:</b> Выбери плечо:",
                reply_markup=kb
            )
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_lev_"))
        async def cb_cl_set_leverage(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("cl_lev_", "").rsplit("_", 1)
            token = parts[0]
            leverage = int(parts[1])
            
            await state.update_data(custom_token=token, custom_leverage=leverage)
            
            kb = InlineKeyboardMarkup(row_width=3)
            kb.insert(InlineKeyboardButton("25%", callback_data=f"cl_size_{token}_25"))
            kb.insert(InlineKeyboardButton("50%", callback_data=f"cl_size_{token}_50"))
            kb.insert(InlineKeyboardButton("75%", callback_data=f"cl_size_{token}_75"))
            kb.insert(InlineKeyboardButton("90%", callback_data=f"cl_size_{token}_90"))
            kb.add(InlineKeyboardButton("Отмена", callback_data="custom_list"))
            
            await callback.message.edit_text(
                f"<b>НАСТРОЙКИ ДЛЯ {token}</b>\n\n"
                f"<b>Плечо:</b> <code>{leverage}x</code>\n\n"
                f"<b>Шаг 2/3:</b> Выбери размер позиции:",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_size_"))
        async def cb_cl_set_size(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("cl_size_", "").rsplit("_", 1)
            token = parts[0]
            size = int(parts[1])
            
            data = await state.get_data()
            leverage = data.get('custom_leverage', 1)
            
            await state.update_data(custom_size=size)
            
            kb = InlineKeyboardMarkup(row_width=2)
            kb.add(
                InlineKeyboardButton("Без SL/TP", callback_data=f"cl_risk_{token}_none"),
                InlineKeyboardButton("SL -5%", callback_data=f"cl_risk_{token}_sl5")
            )
            kb.add(
                InlineKeyboardButton("SL -3% / TP +10%", callback_data=f"cl_risk_{token}_sl3tp10"),
                InlineKeyboardButton("SL -5% / TP +20%", callback_data=f"cl_risk_{token}_sl5tp20")
            )
            kb.add(InlineKeyboardButton("Отмена", callback_data="custom_list"))
            
            await callback.message.edit_text(
                f"<b>НАСТРОЙКИ ДЛЯ {token}</b>\n\n"
                f"<b>Плечо:</b> <code>{leverage}x</code>\n"
                f"<b>Размер:</b> <code>{size}%</code>\n\n"
                f"<b>Шаг 3/3:</b> Выбери риски:",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_risk_"))
        async def cb_cl_set_risk(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("cl_risk_", "").rsplit("_", 1)
            token = parts[0]
            risk_type = parts[1]
            
            data = await state.get_data()
            leverage = data.get('custom_leverage', 1)
            size = data.get('custom_size', 90)
            
            sl_pct = 0
            tp_pct = 0
            if risk_type == "sl5":
                sl_pct = -5
            elif risk_type == "sl3tp10":
                sl_pct = -3
                tp_pct = 10
            elif risk_type == "sl5tp20":
                sl_pct = -5
                tp_pct = 20
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            if 'custom_list' not in settings['tokens']:
                settings['tokens']['custom_list'] = {}
            
            settings['tokens']['custom_list'][token] = {
                'leverage': leverage,
                'position_size_percent': size,
                'stop_loss': {'enabled': sl_pct != 0, 'percent': sl_pct},
                'take_profit': {'enabled': tp_pct != 0, 'percent': tp_pct}
            }
            self.save_settings(settings)
            
            await state.finish()
            
            risk_text = "без SL/TP"
            if sl_pct and tp_pct:
                risk_text = f"SL {sl_pct}% / TP +{tp_pct}%"
            elif sl_pct:
                risk_text = f"SL {sl_pct}%"
            
            await callback.answer(f"{token} добавлен: {leverage}x | {size}% | {risk_text}")
            await cb_custom_list(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_edit_"))
        async def cb_cl_edit_token(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("cl_edit_", "")
            
            settings = self.load_settings()
            cfg = settings.get('tokens', {}).get('custom_list', {}).get(token, {})
            
            lev = cfg.get('leverage', 1)
            size = cfg.get('position_size_percent', 90)
            sl = cfg.get('stop_loss', {}).get('percent', 0)
            tp = cfg.get('take_profit', {}).get('percent', 0)
            ts = cfg.get('trailing_stop', {})
            ts_enabled = ts.get('enabled', False)
            ts_act = ts.get('activation_percent', 3)
            ts_cb = ts.get('callback_percent', 2)
            
            kb = InlineKeyboardMarkup(row_width=1)
            kb.add(InlineKeyboardButton(f"Плечо: {lev}x", callback_data=f"cl_chg_lev_{token}"))
            kb.add(InlineKeyboardButton(f"Размер: {size}%", callback_data=f"cl_chg_size_{token}"))
            kb.add(InlineKeyboardButton(f"SL: {sl}%", callback_data=f"cl_chg_sl_{token}"))
            kb.add(InlineKeyboardButton(f"TP: +{tp}%", callback_data=f"cl_chg_tp_{token}"))
            ts_text = f"+{ts_act}% / -{ts_cb}%" if ts_enabled else "Выкл"
            kb.add(InlineKeyboardButton(f"Trailing: {ts_text}", callback_data=f"cl_chg_ts_{token}"))
            kb.add(InlineKeyboardButton("Удалить", callback_data=f"cl_rm_{token}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="custom_list"))
            
            ts_display = f"+{ts_act}% / -{ts_cb}%" if ts_enabled else "Выкл"
            
            await callback.message.edit_text(
                f"<b>НАСТРОЙКИ {token}</b>\n\n"
                f"<b>Плечо:</b> <code>{lev}x</code>\n"
                f"<b>Размер:</b> <code>{size}%</code>\n"
                f"<b>Stop-Loss:</b> <code>{sl}%</code>\n"
                f"<b>Take-Profit:</b> <code>+{tp}%</code>\n"
                f"<b>Trailing Stop:</b> <code>{ts_display}</code>\n\n"
                f"<i>Нажми чтобы изменить:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_chg_lev_"))
        async def cb_cl_change_leverage(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("cl_chg_lev_", "")
            
            kb = InlineKeyboardMarkup(row_width=4)
            for lev in [1, 2, 3, 5, 10, 20, 50]:
                kb.insert(InlineKeyboardButton(f"{lev}x", callback_data=f"cl_set_lev_{token}_{lev}"))
            kb.add(InlineKeyboardButton("Назад", callback_data=f"cl_edit_{token}"))
            
            await callback.message.edit_text(
                f"<b>ПЛЕЧО ДЛЯ {token}</b>\n\n"
                f"<i>Выбери новое плечо:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_set_lev_"))
        async def cb_cl_save_leverage(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("cl_set_lev_", "").rsplit("_", 1)
            token = parts[0]
            leverage = int(parts[1])
            
            settings = self.load_settings()
            if token in settings.get('tokens', {}).get('custom_list', {}):
                settings['tokens']['custom_list'][token]['leverage'] = leverage
                self.save_settings(settings)
            
            await callback.answer(f"Плечо: {leverage}x")
            await cb_cl_edit_token.__wrapped__(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_chg_size_"))
        async def cb_cl_change_size(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("cl_chg_size_", "")
            
            kb = InlineKeyboardMarkup(row_width=4)
            for size in [25, 50, 75, 90]:
                kb.insert(InlineKeyboardButton(f"{size}%", callback_data=f"cl_set_size_{token}_{size}"))
            kb.add(InlineKeyboardButton("Назад", callback_data=f"cl_edit_{token}"))
            
            await callback.message.edit_text(
                f"<b>РАЗМЕР ПОЗИЦИИ ДЛЯ {token}</b>\n\n"
                f"<i>Выбери размер (% от баланса):</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_set_size_"))
        async def cb_cl_save_size(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("cl_set_size_", "").rsplit("_", 1)
            token = parts[0]
            size = int(parts[1])
            
            settings = self.load_settings()
            if token in settings.get('tokens', {}).get('custom_list', {}):
                settings['tokens']['custom_list'][token]['position_size_percent'] = size
                self.save_settings(settings)
            
            await callback.answer(f"Размер: {size}%")
            await cb_cl_edit_token.__wrapped__(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_chg_sl_"))
        async def cb_cl_change_sl(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("cl_chg_sl_", "")
            
            kb = InlineKeyboardMarkup(row_width=3)
            for sl in [0, -3, -5, -7, -10, -15]:
                text = "Выкл" if sl == 0 else f"{sl}%"
                kb.insert(InlineKeyboardButton(text, callback_data=f"cl_set_sl_{token}_{sl}"))
            kb.add(InlineKeyboardButton("Назад", callback_data=f"cl_edit_{token}"))
            
            await callback.message.edit_text(
                f"<b>STOP-LOSS ДЛЯ {token}</b>\n\n"
                f"<i>Выбери уровень SL:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_set_sl_"))
        async def cb_cl_save_sl(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("cl_set_sl_", "").rsplit("_", 1)
            token = parts[0]
            sl = int(parts[1])
            
            settings = self.load_settings()
            if token in settings.get('tokens', {}).get('custom_list', {}):
                settings['tokens']['custom_list'][token]['stop_loss'] = {
                    'enabled': sl != 0,
                    'percent': sl
                }
                self.save_settings(settings)
            
            await callback.answer(f"SL: {sl}%")
            await cb_cl_edit_token.__wrapped__(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_chg_tp_"))
        async def cb_cl_change_tp(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("cl_chg_tp_", "")
            
            kb = InlineKeyboardMarkup(row_width=3)
            for tp in [0, 5, 10, 20, 30, 50]:
                text = "Выкл" if tp == 0 else f"+{tp}%"
                kb.insert(InlineKeyboardButton(text, callback_data=f"cl_set_tp_{token}_{tp}"))
            kb.add(InlineKeyboardButton("Назад", callback_data=f"cl_edit_{token}"))
            
            await callback.message.edit_text(
                f"<b>TAKE-PROFIT ДЛЯ {token}</b>\n\n"
                f"<i>Выбери уровень TP:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_set_tp_"))
        async def cb_cl_save_tp(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("cl_set_tp_", "").rsplit("_", 1)
            token = parts[0]
            tp = int(parts[1])
            
            settings = self.load_settings()
            if token in settings.get('tokens', {}).get('custom_list', {}):
                settings['tokens']['custom_list'][token]['take_profit'] = {
                    'enabled': tp != 0,
                    'percent': tp
                }
                self.save_settings(settings)
            
            await callback.answer(f"TP: +{tp}%")
            await cb_cl_edit_token.__wrapped__(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_chg_ts_"))
        async def cb_cl_change_ts(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("cl_chg_ts_", "")
            
            kb = InlineKeyboardMarkup(row_width=1)
            kb.add(InlineKeyboardButton("Выкл", callback_data=f"cl_set_ts_{token}_0_0"))
            kb.add(InlineKeyboardButton("+2% / -1%", callback_data=f"cl_set_ts_{token}_2_1"))
            kb.add(InlineKeyboardButton("+3% / -2%", callback_data=f"cl_set_ts_{token}_3_2"))
            kb.add(InlineKeyboardButton("+5% / -3%", callback_data=f"cl_set_ts_{token}_5_3"))
            kb.add(InlineKeyboardButton("+10% / -5%", callback_data=f"cl_set_ts_{token}_10_5"))
            kb.add(InlineKeyboardButton("Назад", callback_data=f"cl_edit_{token}"))
            
            await callback.message.edit_text(
                f"<b>TRAILING STOP ДЛЯ {token}</b>\n\n"
                f"<i>Формат: Активация / Откат</i>\n"
                f"<i>Например +3% / -2% значит:</i>\n"
                f"<i>• Активируется при росте +3%</i>\n"
                f"<i>• Закроет при откате -2% от максимума</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_set_ts_"))
        async def cb_cl_save_ts(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("cl_set_ts_", "").rsplit("_", 2)
            token = parts[0]
            activation = int(parts[1])
            callback_pct = int(parts[2])
            
            settings = self.load_settings()
            if token in settings.get('tokens', {}).get('custom_list', {}):
                settings['tokens']['custom_list'][token]['trailing_stop'] = {
                    'enabled': activation != 0,
                    'activation_percent': activation,
                    'callback_percent': callback_pct
                }
                self.save_settings(settings)
            
            text = f"+{activation}% / -{callback_pct}%" if activation else "Выкл"
            await callback.answer(f"Trailing: {text}")
            await cb_cl_edit_token.__wrapped__(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("cl_rm_"))
        async def cb_cl_remove_token(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("cl_rm_", "")
            
            settings = self.load_settings()
            custom_list = settings.get('tokens', {}).get('custom_list', {})
            
            if token in custom_list:
                del settings['tokens']['custom_list'][token]
                self.save_settings(settings)
                await callback.answer(f"{token} удалён")
            
            await cb_custom_list(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "clear_custom_list")
        async def cb_clear_custom_list(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            if 'tokens' not in settings:
                settings['tokens'] = {}
            settings['tokens']['custom_list'] = {}
            self.save_settings(settings)
            
            await callback.answer("Кастом лист очищен")
            await cb_custom_list(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "detectors")
        async def cb_detectors(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            detectors = settings.get('detectors', {})
            
            running_detectors = set()
            if self.sniper and hasattr(self.sniper, 'detectors'):
                for name, _ in self.sniper.detectors:
                    running_detectors.add(name.upper())
            
            def get_status(name_yaml: bool, running_name: str) -> str:
                is_running = running_name in running_detectors
                if is_running:
                    return "[RUN]"
                elif name_yaml:
                    return "[CFG]"
                else:
                    return "[OFF]"
            
            kb = InlineKeyboardMarkup(row_width=1)
            
            upbit_ob = detectors.get('orderbook', {}).get('upbit', {}).get('enabled', True)
            status = get_status(upbit_ob, "UPBIT-API")
            kb.add(InlineKeyboardButton(
                f"{status} Upbit Orderbook",
                callback_data="toggle_det_upbit_ob"
            ))
            
            bithumb_ob = detectors.get('orderbook', {}).get('bithumb', {}).get('enabled', True)
            status = get_status(bithumb_ob, "BITHUMB-API")
            kb.add(InlineKeyboardButton(
                f"{status} Bithumb Orderbook",
                callback_data="toggle_det_bithumb_ob"
            ))
            
            bithumb_mkt = detectors.get('markets', {}).get('bithumb', {}).get('enabled', True)
            status = get_status(bithumb_mkt, "BITHUMB-MARKETS")
            kb.add(InlineKeyboardButton(
                f"{status} Bithumb Markets",
                callback_data="toggle_det_bithumb_mkt"
            ))
            
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            running_count = len(running_detectors)
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>ДЕТЕКТОРЫ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Запущено: {running_count}</b>

<code>[RUN]</code> = Работает сейчас
<code>[CFG]</code> = Включён в настройках (не запущен)
<code>[OFF]</code> = Выключен

<i>Изменения применятся после рестарта!</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("toggle_det_"))
        async def cb_toggle_detector(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            det_key = callback.data.replace("toggle_det_", "")
            
            settings = self.load_settings()
            if 'detectors' not in settings:
                settings['detectors'] = {}
            
            if det_key == "upbit_ob":
                path = ['orderbook', 'upbit']
            elif det_key == "bithumb_ob":
                path = ['orderbook', 'bithumb']
            elif det_key == "bithumb_mkt":
                path = ['markets', 'bithumb']
            else:
                await callback.answer("Неизвестный детектор")
                return
            
            current = settings['detectors']
            for key in path[:-1]:
                if key not in current:
                    current[key] = {}
                current = current[key]
            
            if path[-1] not in current:
                current[path[-1]] = {}
            
            if isinstance(current[path[-1]], dict):
                old_val = current[path[-1]].get('enabled', True)
                current[path[-1]]['enabled'] = not old_val
            else:
                current[path[-1]] = {'enabled': True}
            
            self.save_settings(settings)
            
            new_val = current[path[-1]].get('enabled', True)
            await callback.answer(f"{'Включён' if new_val else 'Выключен'}")
            await cb_detectors(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "notifications")
        async def cb_notifications(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            notif = settings.get('telegram', {}).get('notifications', {})
            
            kb = InlineKeyboardMarkup(row_width=1)
            
            items = [
                ('listing_detected', 'Листинги'),
                ('trade_opened', 'Открытие сделок'),
                ('trade_closed', 'Закрытие сделок'),
                ('stop_loss_triggered', 'Stop-Loss'),
                ('trailing_stop_triggered', 'Trailing Stop'),
                ('cross_exchange_blocked', 'Блокировки'),
                ('errors', 'Ошибки'),
            ]
            
            for key, label in items:
                enabled = notif.get(key, True)
                kb.add(InlineKeyboardButton(
                    f"{'[ON]' if enabled else '[OFF]'} {label}",
                    callback_data=f"toggle_notif_{key}"
                ))
            
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            text = """
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>УВЕДОМЛЕНИЯ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<i>Настройте какие уведомления
отправлять в Telegram:</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("toggle_notif_"))
        async def cb_toggle_notification(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            key = callback.data.replace("toggle_notif_", "")
            
            settings = self.load_settings()
            if 'telegram' not in settings:
                settings['telegram'] = {}
            if 'notifications' not in settings['telegram']:
                settings['telegram']['notifications'] = {}
            
            current = settings['telegram']['notifications'].get(key, True)
            settings['telegram']['notifications'][key] = not current
            self.save_settings(settings)
            
            await callback.answer(f"{'Включено' if not current else 'Выключено'}")
            await cb_notifications(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "signal_logic")
        async def cb_signal_logic(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            logic = settings.get('signal_logic', {})
            
            min_time = logic.get('min_position_time_seconds', 120)
            max_gain = logic.get('max_gain_threshold', 60)
            tracking_hours = logic.get('tracking_hours', 24)
            
            kb = InlineKeyboardMarkup(row_width=1)
            kb.add(InlineKeyboardButton(f"Мин. время в позиции: {min_time}с", callback_data="set_min_time"))
            kb.add(InlineKeyboardButton(f"Макс. рост на другой бирже: {max_gain}%", callback_data="set_max_gain"))
            kb.add(InlineKeyboardButton(f"Отслеживание листингов: {tracking_hours}ч", callback_data="set_tracking_hours"))
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>ЛОГИКА СИГНАЛОВ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Мин. время в позиции:</b> <code>{min_time}с</code>
<i>Не продаём текущий токен ради нового
если в позиции меньше этого времени</i>

<b>Макс. рост на другой бирже:</b> <code>{max_gain}%</code>
<i>Не покупаем если токен уже вырос
больше чем на X% на другой бирже</i>

<b>Отслеживание листингов:</b> <code>{tracking_hours}ч</code>
<i>Сколько часов помнить о листинге
для проверки роста</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<i>Если тот же токен вышел на второй
бирже - держим (ликвидность!)</i>
"""
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "set_min_time")
        async def cb_set_min_time(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=3)
            times = [30, 60, 90, 120, 180, 300]
            for t in times:
                kb.insert(InlineKeyboardButton(f"{t}с", callback_data=f"min_time_{t}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="signal_logic"))
            
            await callback.message.edit_text(
                "<b>Мин. время в позиции</b>\n\n"
                "Выберите минимальное время (в секундах)\n"
                "которое нужно держать позицию перед\n"
                "переходом в новый токен:",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("min_time_"))
        async def cb_min_time_set(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            value = int(callback.data.replace("min_time_", ""))
            settings = self.load_settings()
            if 'signal_logic' not in settings:
                settings['signal_logic'] = {}
            settings['signal_logic']['min_position_time_seconds'] = value
            self.save_settings(settings)
            
            if self.signal_coordinator:
                self.signal_coordinator.min_position_time_seconds = value
            
            await callback.answer(f"Установлено: {value}с")
            await cb_signal_logic(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "set_max_gain")
        async def cb_set_max_gain(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=3)
            gains = [20, 40, 60, 80, 100, 150]
            for g in gains:
                kb.insert(InlineKeyboardButton(f"{g}%", callback_data=f"max_gain_{g}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="signal_logic"))
            
            await callback.message.edit_text(
                "<b>Макс. рост на другой бирже</b>\n\n"
                "Если токен уже вырос на другой бирже\n"
                "больше чем на X%, не покупаем:\n",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("max_gain_"))
        async def cb_max_gain_set(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            value = int(callback.data.replace("max_gain_", ""))
            settings = self.load_settings()
            if 'signal_logic' not in settings:
                settings['signal_logic'] = {}
            settings['signal_logic']['max_gain_threshold'] = value
            self.save_settings(settings)
            
            if self.signal_coordinator:
                self.signal_coordinator.max_gain_threshold = value
            
            await callback.answer(f"Установлено: {value}%")
            await cb_signal_logic(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "set_tracking_hours")
        async def cb_set_tracking_hours(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=3)
            hours = [6, 12, 24, 48, 72, 168]
            for h in hours:
                label = f"{h}ч" if h < 168 else "1 нед"
                kb.insert(InlineKeyboardButton(label, callback_data=f"tracking_hours_{h}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="signal_logic"))
            
            await callback.message.edit_text(
                "<b>Отслеживание листингов</b>\n\n"
                "Сколько часов помнить о листинге\n"
                "для проверки роста на другой бирже:",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("tracking_hours_"))
        async def cb_tracking_hours_set(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            value = int(callback.data.replace("tracking_hours_", ""))
            settings = self.load_settings()
            if 'signal_logic' not in settings:
                settings['signal_logic'] = {}
            settings['signal_logic']['tracking_hours'] = value
            self.save_settings(settings)
            
            if self.signal_coordinator:
                self.signal_coordinator.tracking_hours = value
            
            await callback.answer(f"Установлено: {value}ч")
            await cb_signal_logic(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "mode_menu")
        async def cb_mode_menu(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            current_mode = settings.get('mode', {}).get('current', 'simulation')
            
            kb = InlineKeyboardMarkup(row_width=1)
            
            modes = [
                ('simulation', 'СИМУЛЯЦИЯ', 'Виртуальная торговля'),
                ('trade', 'ТОРГОВЛЯ', 'Реальные сделки'),
            ]
            
            for mode_key, mode_name, mode_desc in modes:
                selected = "" if mode_key == current_mode else ""
                kb.add(InlineKeyboardButton(
                    f"{selected}{mode_name}",
                    callback_data=f"set_mode_{mode_key}"
                ))
            
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>РЕЖИМ РАБОТЫ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Текущий режим:</b> <code>{current_mode.upper()}</code>

<b>СИМУЛЯЦИЯ</b>
Виртуальная торговля без риска

<b>ТОРГОВЛЯ</b>
Реальные сделки на Bybit!

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("set_mode_"))
        async def cb_set_mode(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            mode = callback.data.replace("set_mode_", "")
            
            if mode == "trade":
                kb = InlineKeyboardMarkup()
                kb.add(
                    InlineKeyboardButton("Да, включить", callback_data="confirm_trade_mode"),
                    InlineKeyboardButton("Отмена", callback_data="mode_menu")
                )
                
                await callback.message.edit_text(
                    "<b>ВНИМАНИЕ!</b>\n\n"
                    "Вы собираетесь включить <b>РЕЖИМ ТОРГОВЛИ</b>.\n"
                    "Бот будет совершать <b>РЕАЛЬНЫЕ СДЕЛКИ</b> на Bybit!\n\n"
                    "Вы уверены?",
                    reply_markup=kb
                )
                await callback.answer()
                return
            
            settings = self.load_settings()
            if 'mode' not in settings:
                settings['mode'] = {}
            settings['mode']['current'] = mode
            self.save_settings(settings)
            
            if self.signal_coordinator:
                self.signal_coordinator.is_trade_mode = False
            
            mode_text = {"simulation": "СИМУЛЯЦИЯ"}.get(mode, mode)
            await callback.answer(f"Режим: {mode_text}")
            await cb_mode_menu(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "confirm_trade_mode")
        async def cb_confirm_trade_mode(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            if 'mode' not in settings:
                settings['mode'] = {}
            settings['mode']['current'] = 'trade'
            self.save_settings(settings)
            
            if self.signal_coordinator:
                self.signal_coordinator.is_trade_mode = True
            
            await callback.answer("РЕЖИМ ТОРГОВЛИ АКТИВИРОВАН!", show_alert=True)
            await cb_mode_menu(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "test_signal")
        async def cb_test_signal(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            settings = self.load_settings()
            mode = settings.get('mode', {}).get('current', 'simulation')
            execution = settings.get('execution', {})
            
            mode_text = {"trade": "ТОРГОВЛЯ", "simulation": "СИМУЛЯЦИЯ"}.get(mode, mode)
            leverage = execution.get('leverage', 1)
            trade_type = "СПОТ (1x)" if leverage == 1 else f"ФЬЮЧЕРСЫ {leverage}x"
            
            kb = InlineKeyboardMarkup(row_width=1)
            kb.add(InlineKeyboardButton("Ввести токен", callback_data="input_test_token"))
            
            random_tokens = await self._get_random_bybit_tokens(5)
            for token in random_tokens:
                kb.add(InlineKeyboardButton(f"{token}", callback_data=f"test_buy_{token}"))
            
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>ТЕСТОВЫЙ СИГНАЛ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Режим:</b> {mode_text}
<b>Тип:</b> {trade_type}
<b>Позиция:</b> {execution.get('position_size_percent', 100)}%

{'<b>ВНИМАНИЕ: Реальная покупка!</b>' if mode == 'trade' else '<i>Виртуальная покупка</i>'}

<i>Выберите токен для тестовой покупки:</i>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "input_test_token")
        async def cb_input_test_token(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            await AdminStates.waiting_test_token.set()
            
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Отмена", callback_data="cancel_input"))
            
            await callback.message.edit_text(
                "<b>ТЕСТОВЫЙ СИГНАЛ</b>\n\n"
                "<i>Введите тикер токена для покупки:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.message_handler(state=AdminStates.waiting_test_token)
        async def process_test_token(message: types.Message, state: FSMContext):
            if not self._is_admin(message.from_user.id):
                return
            
            token = message.text.strip().upper()
            await state.finish()
            
            await self._execute_test_buy(message.chat.id, token)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("test_buy_"))
        async def cb_test_buy(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            token = callback.data.replace("test_buy_", "")
            await callback.answer(f"Покупаю {token}...")
            
            await self._execute_test_buy(callback.message.chat.id, token)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("sell_"))
        async def cb_sell(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                await callback.answer("Доступ запрещён", show_alert=True)
                return
            
            symbol = callback.data.replace("sell_", "")
            await callback.answer(f"Продаю {symbol}...")
            
            await self._execute_sell(callback.message.chat.id, symbol, callback.message.message_id)
        
        @self.dp.callback_query_handler(lambda c: c.data == "trade_history")
        async def cb_trade_history(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            stats = self._get_trade_stats()
            total_volume = stats.get('total_volume', 0)
            total_pnl = stats.get('total_pnl', 0)
            total_trades = stats.get('total_trades', 0)
            
            pnl_emoji = "+" if total_pnl >= 0 else ""
            pnl_color = "🟢" if total_pnl >= 0 else "🔴"
            
            history = self._get_trade_history()
            history_text = ""
            if history:
                for trade in history[-10:]:
                    t_pnl = trade.get('pnl', 0)
                    t_emoji = "🟢" if t_pnl >= 0 else "🔴"
                    t_sign = "+" if t_pnl >= 0 else ""
                    t_time = trade.get('time', '')
                    history_text += f"{t_emoji} <b>{trade.get('symbol', '???')}</b> {t_sign}${t_pnl:.2f} <i>{t_time}</i>\n"
            else:
                history_text = "<i>Пока нет сделок</i>"
            
            text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>ИСТОРИЯ СДЕЛОК</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>ОБЩАЯ СТАТИСТИКА:</b>
Сделок: <code>{total_trades}</code>
Объём: <code>${total_volume:.2f}</code>
{pnl_color} P&L: <code>{pnl_emoji}${total_pnl:.2f}</code>

<b>ПОСЛЕДНИЕ СДЕЛКИ:</b>
{history_text}
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Сбросить статистику", callback_data="reset_stats"))
            kb.add(InlineKeyboardButton("Назад", callback_data="main"))
            
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "reset_stats")
        async def cb_reset_stats(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            self._reset_trade_stats()
            await callback.answer("Статистика сброшена!")
            await cb_trade_history(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "cancel_input", state="*")
        async def cb_cancel_input(callback: types.CallbackQuery, state: FSMContext):
            await state.finish()
            await callback.message.edit_text(
                self._get_main_menu_text(),
                reply_markup=self._get_main_keyboard()
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "mt_menu")
        async def cb_mt_menu(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            text = await self._get_trade_menu_text_async()
            await callback.message.edit_text(text, reply_markup=self._get_trade_keyboard())
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data in ["mt_long", "mt_short"])
        async def cb_mt_direction(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            direction = "LONG" if callback.data == "mt_long" else "SHORT"
            
            kb = InlineKeyboardMarkup(row_width=3)
            popular = ["BTC", "ETH", "SOL", "XRP", "DOGE", "PEPE", "WIF", "FLOKI", "SHIB"]
            for token in popular:
                kb.insert(InlineKeyboardButton(token, callback_data=f"mt_open_{direction}_{token}"))
            kb.add(InlineKeyboardButton("Ввести свой токен", callback_data=f"mt_custom_{direction}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="mt_menu"))
            
            await callback.message.edit_text(
                f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n"
                f"<b>{direction}</b>\n"
                f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n\n"
                f"<i>Выбери токен:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("mt_custom_"))
        async def cb_mt_custom_token(callback: types.CallbackQuery, state: FSMContext):
            if not self._is_admin(callback.from_user.id):
                return
            
            direction = callback.data.replace("mt_custom_", "")
            await state.update_data(mt_direction=direction)
            await state.set_state("mt_waiting_token")
            
            kb = InlineKeyboardMarkup()
            kb.add(InlineKeyboardButton("Отмена", callback_data="mt_menu"))
            
            await callback.message.edit_text(
                f"<b>РУЧНАЯ ТОРГОВЛЯ - {direction}</b>\n\n"
                f"<i>Введи символ токена (без USDT):</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.message_handler(state="mt_waiting_token")
        async def msg_mt_token(message: types.Message, state: FSMContext):
            if not self._is_admin(message.from_user.id):
                return
            
            token = message.text.upper().strip().replace("USDT", "")
            data = await state.get_data()
            direction = data.get('mt_direction', 'LONG')
            await state.finish()
            
            await self._execute_manual_trade(message.chat.id, token, direction)
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("mt_open_"))
        async def cb_mt_open(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("mt_open_", "").split("_", 1)
            direction = parts[0]
            token = parts[1]
            
            await callback.answer(f"Открываю {direction} {token}...")
            await self._execute_manual_trade(callback.message.chat.id, token, direction)
        
        @self.dp.callback_query_handler(lambda c: c.data == "mt_settings")
        async def cb_mt_settings(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            ts = self._get_trade_settings()
            
            sl_text = f"-{ts['stop_loss']['percent']}%" if ts['stop_loss']['enabled'] else "Выкл"
            tp_text = f"+{ts['take_profit']['percent']}%" if ts['take_profit']['enabled'] else "Выкл"
            trail = ts['trailing_stop']
            trail_text = f"+{trail['activation']}%/-{trail['callback']}%" if trail['enabled'] else "Выкл"
            
            kb = InlineKeyboardMarkup(row_width=1)
            kb.add(InlineKeyboardButton(f"Плечо: {ts['leverage']}x", callback_data="mts_leverage"))
            kb.add(InlineKeyboardButton(f"Размер: {ts['position_percent']}%", callback_data="mts_size"))
            kb.add(InlineKeyboardButton(f"Stop-Loss: {sl_text}", callback_data="mts_sl"))
            kb.add(InlineKeyboardButton(f"Take-Profit: {tp_text}", callback_data="mts_tp"))
            kb.add(InlineKeyboardButton(f"Trailing: {trail_text}", callback_data="mts_trail"))
            kb.add(InlineKeyboardButton("Назад", callback_data="mt_menu"))
            
            await callback.message.edit_text(
                "<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n"
                "<b>НАСТРОЙКИ ТОРГОВЛИ</b>\n"
                "<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n\n"
                "<i>Нажми чтобы изменить:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data == "mts_leverage")
        async def cb_mts_leverage(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=4)
            for lev in [1, 2, 3, 5, 10, 20, 50, 100]:
                kb.insert(InlineKeyboardButton(f"{lev}x", callback_data=f"mts_set_lev_{lev}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="mt_settings"))
            
            await callback.message.edit_text(
                "<b>ПЛЕЧО</b>\n\n<i>Выбери плечо:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("mts_set_lev_"))
        async def cb_mts_set_lev(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            lev = int(callback.data.replace("mts_set_lev_", ""))
            ts = self._get_trade_settings()
            ts['leverage'] = lev
            self._save_trade_settings(ts)
            
            await callback.answer(f"Плечо: {lev}x")
            await cb_mt_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "mts_size")
        async def cb_mts_size(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=4)
            for size in [10, 25, 50, 75, 90, 100]:
                kb.insert(InlineKeyboardButton(f"{size}%", callback_data=f"mts_set_size_{size}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="mt_settings"))
            
            await callback.message.edit_text(
                "<b>РАЗМЕР ПОЗИЦИИ</b>\n\n<i>% от депозита:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("mts_set_size_"))
        async def cb_mts_set_size(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            size = int(callback.data.replace("mts_set_size_", ""))
            ts = self._get_trade_settings()
            ts['position_percent'] = size
            self._save_trade_settings(ts)
            
            await callback.answer(f"Размер: {size}%")
            await cb_mt_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "mts_sl")
        async def cb_mts_sl(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=3)
            kb.add(InlineKeyboardButton("Выкл", callback_data="mts_set_sl_0"))
            for sl in [3, 5, 7, 10, 15, 20]:
                kb.insert(InlineKeyboardButton(f"-{sl}%", callback_data=f"mts_set_sl_{sl}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="mt_settings"))
            
            await callback.message.edit_text(
                "<b>STOP-LOSS</b>\n\n<i>Выбери уровень SL:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("mts_set_sl_"))
        async def cb_mts_set_sl(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            sl = int(callback.data.replace("mts_set_sl_", ""))
            ts = self._get_trade_settings()
            ts['stop_loss'] = {'enabled': sl > 0, 'percent': sl}
            self._save_trade_settings(ts)
            
            text = f"SL: -{sl}%" if sl > 0 else "SL: Выкл"
            await callback.answer(text)
            await cb_mt_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "mts_tp")
        async def cb_mts_tp(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=3)
            kb.add(InlineKeyboardButton("Выкл", callback_data="mts_set_tp_0"))
            for tp in [5, 10, 15, 20, 30, 50]:
                kb.insert(InlineKeyboardButton(f"+{tp}%", callback_data=f"mts_set_tp_{tp}"))
            kb.add(InlineKeyboardButton("Назад", callback_data="mt_settings"))
            
            await callback.message.edit_text(
                "<b>TAKE-PROFIT</b>\n\n<i>Выбери уровень TP:</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("mts_set_tp_"))
        async def cb_mts_set_tp(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            tp = int(callback.data.replace("mts_set_tp_", ""))
            ts = self._get_trade_settings()
            ts['take_profit'] = {'enabled': tp > 0, 'percent': tp}
            self._save_trade_settings(ts)
            
            text = f"TP: +{tp}%" if tp > 0 else "TP: Выкл"
            await callback.answer(text)
            await cb_mt_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "mts_trail")
        async def cb_mts_trail(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            kb = InlineKeyboardMarkup(row_width=1)
            kb.add(InlineKeyboardButton("Выкл", callback_data="mts_set_trail_0_0"))
            kb.add(InlineKeyboardButton("+2% / -1%", callback_data="mts_set_trail_2_1"))
            kb.add(InlineKeyboardButton("+3% / -2%", callback_data="mts_set_trail_3_2"))
            kb.add(InlineKeyboardButton("+5% / -3%", callback_data="mts_set_trail_5_3"))
            kb.add(InlineKeyboardButton("+10% / -5%", callback_data="mts_set_trail_10_5"))
            kb.add(InlineKeyboardButton("Назад", callback_data="mt_settings"))
            
            await callback.message.edit_text(
                "<b>TRAILING STOP</b>\n\n"
                "<i>Формат: Активация / Откат</i>\n"
                "<i>+3% / -2% значит:</i>\n"
                "<i>• Активируется при росте +3%</i>\n"
                "<i>• Закроет при откате -2% от максимума</i>",
                reply_markup=kb
            )
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("mts_set_trail_"))
        async def cb_mts_set_trail(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("mts_set_trail_", "").split("_")
            activation = int(parts[0])
            cb_pct = int(parts[1])
            
            ts = self._get_trade_settings()
            ts['trailing_stop'] = {'enabled': activation > 0, 'activation': activation, 'callback': cb_pct}
            self._save_trade_settings(ts)
            
            text = f"Trail: +{activation}%/-{cb_pct}%" if activation > 0 else "Trail: Выкл"
            await callback.answer(text)
            await cb_mt_settings(callback)
        
        @self.dp.callback_query_handler(lambda c: c.data == "mt_positions")
        async def cb_mt_positions(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            positions = await self._get_open_positions()
            
            if not positions:
                text = "<b>ОТКРЫТЫЕ ПОЗИЦИИ</b>\n\n<i>Нет открытых позиций</i>"
                kb = InlineKeyboardMarkup()
                kb.add(InlineKeyboardButton("Назад", callback_data="mt_menu"))
            else:
                lines = ["<b>ОТКРЫТЫЕ ПОЗИЦИИ</b>\n"]
                kb = InlineKeyboardMarkup(row_width=1)
                
                for pos in positions:
                    symbol = pos['symbol']
                    side = pos['side']
                    size = float(pos['size'])
                    entry = float(pos.get('avgPrice', 0))
                    pnl = float(pos.get('unrealisedPnl', 0))
                    pnl_pct = float(pos.get('unrealisedPnlRate', 0)) * 100
                    
                    emoji = "[L]" if side == "Buy" else "[S]"
                    pnl_emoji = "[+]" if pnl >= 0 else "[T]"
                    
                    lines.append(f"{emoji} <b>{symbol}</b>")
                    lines.append(f"   Вход: ${entry:.4f} | Кол-во: {size}")
                    lines.append(f"   {pnl_emoji} PnL: {pnl:+.2f} ({pnl_pct:+.2f}%)\n")
                    
                    kb.add(InlineKeyboardButton(f"Закрыть {symbol}", callback_data=f"mt_close_{symbol}_{side}_{size}"))
                
                kb.add(InlineKeyboardButton("Закрыть ВСЕ", callback_data="mt_close_all"))
                kb.add(InlineKeyboardButton("Назад", callback_data="mt_menu"))
                text = "\n".join(lines)
            
            await callback.message.edit_text(text, reply_markup=kb)
            await callback.answer()
        
        @self.dp.callback_query_handler(lambda c: c.data and c.data.startswith("mt_close_") and c.data != "mt_close_all")
        async def cb_mt_close_position(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            parts = callback.data.replace("mt_close_", "").split("_")
            symbol = parts[0]
            side = parts[1]
            size = parts[2]
            
            await callback.answer(f"Закрываю {symbol}...")
            
            ticker = await self._bybit_public("/v5/market/tickers", {"category": "linear", "symbol": symbol})
            exit_price = 0
            if ticker.get('result', {}).get('list'):
                exit_price = float(ticker['result']['list'][0]['lastPrice'])
            
            trade_info = self.manual_trades.get(symbol, {})
            entry_price = trade_info.get('entry_price', 0)
            leverage = trade_info.get('leverage', 1)
            margin = trade_info.get('margin', 0)
            volume = trade_info.get('volume', margin * leverage)
            balance_before = trade_info.get('balance_before', 0)
            direction = trade_info.get('direction', 'LONG' if side == 'Buy' else 'SHORT')
            entry_time = trade_info.get('entry_time', datetime.now())
            token = trade_info.get('token', symbol.replace('USDT', ''))
            
            success = await self._close_manual_position(symbol, side, float(size))
            
            if success:
                await self._unregister_bot_position(symbol)
                
                if symbol in self.manual_trades:
                    del self.manual_trades[symbol]
                
                new_balance = await self._get_bybit_balance()
                balance_after = new_balance.get('usdt', balance_before) if new_balance else balance_before
                
                pnl = balance_after - balance_before
                pnl_pct = (pnl / margin * 100) if margin > 0 else 0
                
                self._update_trade_stats(volume, pnl, token)
                
                duration = datetime.now() - entry_time
                duration_str = str(duration).split('.')[0]
                
                pnl_emoji = "[+]" if pnl >= 0 else "[-]"
                dir_emoji = "[L]" if direction == "LONG" else "[S]"
                
                kb = InlineKeyboardMarkup(row_width=1)
                kb.add(InlineKeyboardButton("К позициям", callback_data="mt_positions"))
                kb.add(InlineKeyboardButton("Меню /trade", callback_data="mt_menu"))
                
                await callback.message.edit_text(
                    f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n"
                    f"<b>{dir_emoji} СДЕЛКА ЗАКРЫТА</b>\n"
                    f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n\n"
                    f"<b>Токен:</b> <code>{token}</code>\n"
                    f"<b>Направление:</b> <code>{direction}</code>\n"
                    f"<b>Плечо:</b> <code>{leverage}x</code>\n"
                    f"<b>Маржа:</b> <code>${margin:.2f}</code>\n\n"
                    f"<b>━━━ РЕЗУЛЬТАТ ━━━</b>\n"
                    f"<b>{pnl_emoji} P&L:</b> <code>{pnl:+.2f} USDT ({pnl_pct:+.2f}%)</code>\n\n"
                    f"<b>━━━ ЦЕНЫ ━━━</b>\n"
                    f"<b>Вход:</b> <code>${entry_price:.6f}</code>\n"
                    f"<b>Выход:</b> <code>${exit_price:.6f}</code>\n\n"
                    f"<b>━━━ БАЛАНС ━━━</b>\n"
                    f"<b>До:</b> <code>${balance_before:.2f}</code>\n"
                    f"<b>После:</b> <code>${balance_after:.2f}</code>\n\n"
                    f"<b>Время в сделке:</b> <code>{duration_str}</code>\n\n"
                    f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>",
                    reply_markup=kb
                )
            else:
                await callback.message.edit_text(
                    f"<b>ОШИБКА</b>\n\nНе удалось закрыть {symbol}",
                    reply_markup=InlineKeyboardMarkup().add(InlineKeyboardButton("Назад", callback_data="mt_positions"))
                )
        
        @self.dp.callback_query_handler(lambda c: c.data == "mt_close_all")
        async def cb_mt_close_all(callback: types.CallbackQuery):
            if not self._is_admin(callback.from_user.id):
                return
            
            await callback.answer("Закрываю все позиции...")
            
            positions = await self._get_open_positions()
            closed = 0
            
            for pos in positions:
                symbol = pos['symbol']
                side = pos['side']
                size = float(pos['size'])
                
                success = await self._close_manual_position(symbol, side, size)
                if success:
                    await self._unregister_bot_position(symbol)
                    closed += 1
            
            await callback.message.edit_text(
                f"<b>ЗАКРЫТО ПОЗИЦИЙ: {closed}</b>",
                reply_markup=InlineKeyboardMarkup().add(InlineKeyboardButton("Меню", callback_data="mt_menu"))
            )
    
    async def _execute_test_buy(self, chat_id: int, token: str):
        settings = self.load_settings()
        mode = settings.get('mode', {}).get('current', 'simulation')
        execution = settings.get('execution', {})
        risk = settings.get('risk', {})
        
        default_leverage = execution.get('leverage', 1)
        position_pct = execution.get('position_size_percent', 90)
        
        custom_list = settings.get('tokens', {}).get('custom_list', {})
        if token in custom_list:
            cfg = custom_list[token]
            leverage = cfg.get('leverage', default_leverage)
            position_pct = cfg.get('position_size_percent', position_pct)
            print(f"Используем кастомные настройки для {token}: {leverage}x | {position_pct}%")
        else:
            leverage = default_leverage
        
        bybit_balance = await self._get_bybit_balance()
        bybit_usdt = bybit_balance.get('usdt', 0) if bybit_balance else 0
        position_size = bybit_usdt * position_pct / 100
        
        symbol = f"{token}USDT"
        trade_type = "СПОТ" if leverage == 1 else "ФЬЮЧЕРСЫ"
        display_leverage = f"{leverage}x"
        
        entry_time = datetime.now()
        balance_before = bybit_usdt if mode == 'trade' else 1000.0
        
        if mode == 'simulation' and self.signal_coordinator and hasattr(self.signal_coordinator, 'simulation'):
            sim = self.signal_coordinator.simulation
            if sim:
                balance_before = sim.balance
        
        print("\n" + "="*60)
        print(f"{'РЕАЛЬНАЯ ПОКУПКА' if mode == 'trade' else 'СИМУЛЯЦИЯ'}")
        print("="*60)
        print(f"Токен: {token}")
        print(f"Тип: {trade_type} {display_leverage}")
        print(f"Размер: ${position_size:.2f} ({position_pct}%)")
        print(f"Баланс до: ${balance_before:.2f}")
        print("="*60)
        
        trade_info = {
            'symbol': symbol,
            'token': token,
            'entry_price': 0.0,
            'entry_time': entry_time,
            'balance_before': balance_before,
            'leverage': leverage,
            'position_size': position_size,
            'position_pct': position_pct,
            'prefer_futures': True,
            'mode': mode,
        }
        
        if mode == 'trade':
            print(f"Отправка ордера на Bybit... (плечо: {leverage}x)")
            success, result = await self._real_buy(symbol, position_size, leverage, True)
            if success:
                trade_info['entry_price'] = result.get('price', 0)
                trade_info['order_id'] = result.get('order_id')
                trade_info['qty'] = result.get('qty', 0)
                trade_info['category'] = result.get('category', 'linear')
                
                print(f"ОРДЕР ИСПОЛНЕН!")
                print(f"Цена входа: ${trade_info['entry_price']:.8f}")
                print(f"Количество: {trade_info['qty']}")
                print(f"Order ID: {trade_info['order_id']}")
                print("="*60 + "\n")
                
                self.active_trades[symbol] = trade_info
                
                await self._register_bot_position(symbol)
                
                await self._set_trading_stops(symbol, trade_info['entry_price'], token, settings)
                
                if self.telegram_notifier:
                    self.telegram_notifier.trade_opened(
                        symbol=symbol,
                        side="BUY",
                        price=trade_info['entry_price'],
                        size=position_size,
                        exchange="Bybit",
                        leverage=leverage
                    )
                
                text = self._format_buy_notification(trade_info, is_real=True)
            else:
                error_msg = result.get('error', 'Неизвестная ошибка')
                print(f"ОШИБКА: {error_msg}")
                print("="*60 + "\n")
                
                text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>ОШИБКА ПОКУПКИ</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Токен:</b> <code>{token}</code>
<b>Ошибка:</b> <code>{error_msg}</code>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
                await self.bot.send_message(chat_id, text)
                return
        else:
            import random
            trade_info['entry_price'] = random.uniform(0.001, 1.0)
            
            print(f"СИМУЛЯЦИЯ ПОКУПКИ")
            print(f"Цена входа: ${trade_info['entry_price']:.8f}")
            print("="*60 + "\n")
            
            if self.signal_coordinator and hasattr(self.signal_coordinator, 'simulation'):
                sim = self.signal_coordinator.simulation
                if sim:
                    await sim.simulate_buy(token, "TEST_SIGNAL", trade_info['entry_price'])
            
            self.active_trades[symbol] = trade_info
            text = self._format_buy_notification(trade_info, is_real=False)
        
        kb = InlineKeyboardMarkup(row_width=1)
        kb.add(
            InlineKeyboardButton(f"ПРОДАТЬ {token}", callback_data=f"sell_{symbol}"),
            InlineKeyboardButton("В меню", callback_data="main")
        )
        
        msg = await self.bot.send_message(chat_id, text, reply_markup=kb)
        self.trade_messages[symbol] = msg.message_id
    
    async def _get_random_bybit_tokens(self, count: int = 5) -> list:
        import random
        import aiohttp
        import os
        
        try:
            proxy_url = os.getenv('PROXY_URL')
            proxy = f"http://{proxy_url}" if proxy_url else None
            
            async with aiohttp.ClientSession() as session:
                url = "https://api.bybit.com/v5/market/instruments-info?category=linear&limit=500"
                async with session.get(url, proxy=proxy, timeout=10) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        if data.get('retCode') == 0:
                            symbols = []
                            for item in data['result']['list']:
                                symbol = item['symbol']
                                if symbol.endswith('USDT') and not symbol.endswith('USDTUSDT'):
                                    base = symbol.replace('USDT', '')
                                    if len(base) <= 10:
                                        symbols.append(base)
                            
                            if symbols:
                                return random.sample(symbols, min(count, len(symbols)))
        except Exception as e:
            self.logger.warning(f"Ошибка получения токенов Bybit: {e}")
        
        return ["BTC", "ETH", "SOL", "DOGE", "XRP"]
    
    async def _get_bybit_balance(self) -> dict:
        try:
            import aiohttp
            import hmac
            import hashlib
            import time
            import os
            
            api_key = os.getenv('BYBIT_API_KEY')
            api_secret = os.getenv('BYBIT_API_SECRET')
            proxy_url = os.getenv('PROXY_URL')
            
            if not api_key or not api_secret:
                return None
            
            timestamp = str(int(time.time() * 1000))
            recv_window = "5000"
            
            params = "accountType=UNIFIED"
            
            param_str = f"{timestamp}{api_key}{recv_window}{params}"
            signature = hmac.new(
                api_secret.encode('utf-8'),
                param_str.encode('utf-8'),
                hashlib.sha256
            ).hexdigest()
            
            headers = {
                "X-BAPI-API-KEY": api_key,
                "X-BAPI-TIMESTAMP": timestamp,
                "X-BAPI-RECV-WINDOW": recv_window,
                "X-BAPI-SIGN": signature,
            }
            
            url = f"https://api.bybit.com/v5/account/wallet-balance?{params}"
            
            proxy = f"http://{proxy_url}" if proxy_url else None
            
            async with aiohttp.ClientSession() as session:
                async with session.get(url, headers=headers, proxy=proxy, timeout=10) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        
                        if data.get('retCode') == 0:
                            coins = data.get('result', {}).get('list', [{}])[0].get('coin', [])
                            
                            usdt_balance = 0.0
                            usdt_available = 0.0
                            usdc_balance = 0.0
                            usdc_available = 0.0
                            
                            for coin in coins:
                                coin_name = coin.get('coin')
                                if coin_name == 'USDT':
                                    wb = coin.get('walletBalance', 0)
                                    av = coin.get('availableToBorrow', 0) or coin.get('availableToWithdraw', 0) or coin.get('free', 0) or wb
                                    usdt_balance = float(wb) if wb else 0.0
                                    usdt_available = float(av) if av else usdt_balance
                            
                            te = data.get('result', {}).get('list', [{}])[0].get('totalEquity', 0)
                            total_equity = float(te) if te else 0.0
                            
                            return {
                                'usdt': usdt_balance,
                                'usdt_available': usdt_available,
                                'usdc': usdc_balance,
                                'usdc_available': usdc_available,
                                'total_equity': total_equity
                            }
                        else:
                            self.logger.error(f"Bybit API error: {data.get('retMsg')}")
                    else:
                        self.logger.error(f"Bybit HTTP error: {resp.status}")
            
            return None
            
        except Exception as e:
            self.logger.error(f"Ошибка получения баланса Bybit: {e}")
            return None
    
    async def _execute_manual_trade(self, chat_id: int, token: str, direction: str):
        """Исполнить ручную сделку LONG или SHORT"""
        ts = self._get_trade_settings()
        symbol = f"{token}USDT"
        side = "Buy" if direction == "LONG" else "Sell"
        
        try:
            await self._bybit_request("POST", "/v5/position/set-leverage", {
                "category": "linear",
                "symbol": symbol,
                "buyLeverage": str(ts['leverage']),
                "sellLeverage": str(ts['leverage'])
            })
            
            bybit_balance = await self._get_bybit_balance()
            if not bybit_balance:
                await self.bot.send_message(chat_id, "<b>Ошибка:</b> Не удалось получить баланс")
                return
            
            usdt = bybit_balance.get('usdt', 0)
            margin = usdt * ts['position_percent'] / 100
            leverage = ts['leverage']
            volume = margin * leverage
            
            ticker = await self._bybit_public("/v5/market/tickers", {"category": "linear", "symbol": symbol})
            if not ticker.get('result', {}).get('list'):
                await self.bot.send_message(chat_id, f"<b>Ошибка:</b> Токен {symbol} не найден на фьючерсах")
                return
            
            price = float(ticker['result']['list'][0]['lastPrice'])
            
            instrument = await self._bybit_public("/v5/market/instruments-info", {"category": "linear", "symbol": symbol})
            if not instrument.get('result', {}).get('list'):
                await self.bot.send_message(chat_id, f"<b>Ошибка:</b> Не удалось получить параметры {symbol}")
                return
            
            inst_info = instrument['result']['list'][0]
            lot_filter = inst_info.get('lotSizeFilter', {})
            qty_step = lot_filter.get('qtyStep', '0.001')
            min_qty = float(lot_filter.get('minOrderQty', '0.001'))
            
            decimals = len(qty_step.rstrip('0').split('.')[-1]) if '.' in qty_step else 0
            
            import math
            raw_qty = volume / price
            qty = math.floor(raw_qty * (10 ** decimals)) / (10 ** decimals)
            
            if qty < min_qty:
                min_usdt = min_qty * price
                min_margin = min_usdt / leverage
                await self.bot.send_message(
                    chat_id, 
                    f"<b>НЕДОСТАТОЧНО СРЕДСТВ</b>\n\n"
                    f"<b>Баланс:</b> <code>${usdt:.2f}</code>\n"
                    f"<b>Маржа:</b> <code>{ts['position_percent']}%</code> = ${margin:.2f}\n"
                    f"<b>Плечо:</b> <code>{leverage}x</code>\n"
                    f"<b>Объём:</b> <code>${volume:.2f}</code>\n"
                    f"<b>Цена {token}:</b> <code>${price:.2f}</code>\n\n"
                    f"<b>Минимум для {token}:</b>\n"
                    f"• {min_qty} {token} = <code>${min_usdt:.2f}</code>\n"
                    f"• Нужно маржи: <code>${min_margin:.2f}</code> при {leverage}x\n\n"
                    f"<i>Увеличьте баланс/плечо или выберите другой токен</i>"
                )
                return
            
            position_size = margin
            
            order_params = {
                "category": "linear",
                "symbol": symbol,
                "side": side,
                "orderType": "Market",
                "qty": str(qty)
            }
            
            order = await self._bybit_request("POST", "/v5/order/create", order_params)
            
            if order.get('retCode') == 0:
                await self._register_bot_position(symbol)
                
                await self._set_manual_trading_stops(symbol, price, direction, ts)
                
                new_balance = await self._get_bybit_balance()
                balance_after = new_balance.get('usdt', usdt) if new_balance else usdt
                
                dir_emoji = "[L]" if direction == "LONG" else "[S]"
                volume = position_size * ts['leverage']
                
                kb = InlineKeyboardMarkup(row_width=1)
                kb.add(InlineKeyboardButton(f"Закрыть {token}", callback_data=f"mt_close_{symbol}_{side}_{qty}"))
                kb.add(InlineKeyboardButton("К позициям", callback_data="mt_positions"))
                kb.add(InlineKeyboardButton("Меню /trade", callback_data="mt_menu"))
                
                sl_text = f"-{ts['stop_loss']['percent']}%" if ts['stop_loss']['enabled'] else "Выкл"
                tp_text = f"+{ts['take_profit']['percent']}%" if ts['take_profit']['enabled'] else "Выкл"
                trail = ts['trailing_stop']
                trail_text = f"+{trail['activation']}%/-{trail['callback']}%" if trail['enabled'] else "Выкл"
                
                sl_price = ""
                tp_price = ""
                if ts['stop_loss']['enabled']:
                    if direction == "LONG":
                        sl_p = price * (1 - ts['stop_loss']['percent'] / 100)
                    else:
                        sl_p = price * (1 + ts['stop_loss']['percent'] / 100)
                    sl_price = f" (${sl_p:.6f})"
                if ts['take_profit']['enabled']:
                    if direction == "LONG":
                        tp_p = price * (1 + ts['take_profit']['percent'] / 100)
                    else:
                        tp_p = price * (1 - ts['take_profit']['percent'] / 100)
                    tp_price = f" (${tp_p:.6f})"
                
                self.manual_trades[symbol] = {
                    'token': token,
                    'direction': direction,
                    'entry_price': price,
                    'qty': qty,
                    'leverage': ts['leverage'],
                    'margin': position_size,
                    'volume': volume,
                    'balance_before': usdt,
                    'side': side,
                    'entry_time': datetime.now()
                }
                
                await self.bot.send_message(
                    chat_id,
                    f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n"
                    f"<b>{dir_emoji} {direction} ОТКРЫТ</b>\n"
                    f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n\n"
                    f"<b>Токен:</b> <code>{token}</code>\n"
                    f"<b>Направление:</b> <code>{direction}</code>\n"
                    f"<b>Цена входа:</b> <code>${price:.6f}</code>\n"
                    f"<b>Количество:</b> <code>{qty}</code>\n"
                    f"<b>Плечо:</b> <code>{ts['leverage']}x</code>\n\n"
                    f"<b>━━━ ОБЪЁМ ━━━</b>\n"
                    f"<b>Маржа:</b> <code>${position_size:.2f}</code>\n"
                    f"<b>Объём позиции:</b> <code>${volume:.2f}</code>\n\n"
                    f"<b>━━━ ЗАЩИТА ━━━</b>\n"
                    f"<b>Stop-Loss:</b> <code>{sl_text}</code>{sl_price}\n"
                    f"<b>Take-Profit:</b> <code>{tp_text}</code>{tp_price}\n"
                    f"<b>Trailing:</b> <code>{trail_text}</code>\n\n"
                    f"<b>━━━ БАЛАНС ━━━</b>\n"
                    f"<b>До:</b> <code>${usdt:.2f}</code>\n"
                    f"<b>После:</b> <code>${balance_after:.2f}</code>\n\n"
                    f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>",
                    reply_markup=kb
                )
            else:
                error_msg = order.get('retMsg', 'Unknown error')
                await self.bot.send_message(chat_id, f"<b>Ошибка:</b> {error_msg}")
                
        except Exception as e:
            await self.bot.send_message(chat_id, f"<b>Ошибка:</b> {str(e)}")
    
    async def _set_manual_trading_stops(self, symbol: str, entry_price: float, direction: str, ts: dict):
        """Установить SL/TP/Trailing для ручной сделки"""
        try:
            params = {
                "category": "linear",
                "symbol": symbol,
                "positionIdx": 0
            }
            
            is_long = direction == "LONG"
            
            if ts['stop_loss']['enabled'] and ts['stop_loss']['percent'] > 0:
                sl_pct = ts['stop_loss']['percent']
                if is_long:
                    sl_price = entry_price * (1 - sl_pct / 100)
                else:
                    sl_price = entry_price * (1 + sl_pct / 100)
                params["stopLoss"] = str(round(sl_price, 8))
                params["slTriggerBy"] = "LastPrice"
            
            if ts['take_profit']['enabled'] and ts['take_profit']['percent'] > 0:
                tp_pct = ts['take_profit']['percent']
                if is_long:
                    tp_price = entry_price * (1 + tp_pct / 100)
                else:
                    tp_price = entry_price * (1 - tp_pct / 100)
                params["takeProfit"] = str(round(tp_price, 8))
                params["tpTriggerBy"] = "LastPrice"
            
            if ts['trailing_stop']['enabled'] and ts['trailing_stop']['callback'] > 0:
                trail_cb = ts['trailing_stop']['callback']
                trailing_distance = entry_price * (trail_cb / 100)
                params["trailingStop"] = str(round(trailing_distance, 8))
                
                if ts['trailing_stop']['activation'] > 0:
                    trail_act = ts['trailing_stop']['activation']
                    if is_long:
                        active_price = entry_price * (1 + trail_act / 100)
                    else:
                        active_price = entry_price * (1 - trail_act / 100)
                    params["activePrice"] = str(round(active_price, 8))
            
            if len(params) > 3:
                await self._bybit_request("POST", "/v5/position/trading-stop", params)
                
        except Exception as e:
            print(f"Ошибка установки SL/TP: {e}")
    
    async def _get_open_positions(self) -> list:
        """Получить список открытых позиций"""
        try:
            response = await self._bybit_request("GET", "/v5/position/list", {
                "category": "linear",
                "settleCoin": "USDT"
            })
            
            if response and response.get('retCode') == 0:
                positions = response['result'].get('list', [])
                return [p for p in positions if float(p.get('size', 0)) > 0]
            
            return []
        except Exception as e:
            print(f"Ошибка получения позиций: {e}")
            return []
    
    async def _close_manual_position(self, symbol: str, side: str, size: float) -> bool:
        """Закрыть позицию"""
        try:
            close_side = "Sell" if side == "Buy" else "Buy"
            
            order_params = {
                "category": "linear",
                "symbol": symbol,
                "side": close_side,
                "orderType": "Market",
                "qty": str(size),
                "reduceOnly": True
            }
            
            result = await self._bybit_request("POST", "/v5/order/create", order_params)
            return result and result.get('retCode') == 0
            
        except Exception as e:
            print(f"Ошибка закрытия позиции: {e}")
            return False
    
    async def _bybit_request(self, method: str, endpoint: str, params: dict = None) -> dict:
        import aiohttp
        import hmac
        import hashlib
        import time
        import json
        
        api_key = os.getenv('BYBIT_API_KEY')
        api_secret = os.getenv('BYBIT_API_SECRET')
        proxy_url = os.getenv('PROXY_URL')
        
        if not api_key or not api_secret:
            return {'retCode': -1, 'retMsg': 'API ключи не настроены'}
        
        base_url = "https://api.bybit.com"
        url = f"{base_url}{endpoint}"
        timestamp = str(int(time.time() * 1000))
        recv_window = "5000"
        
        proxy = f"http://{proxy_url}" if proxy_url else None
        
        try:
            async with aiohttp.ClientSession() as session:
                if method == "GET":
                    query_string = "&".join([f"{k}={v}" for k, v in (params or {}).items()])
                    param_str = f"{timestamp}{api_key}{recv_window}{query_string}"
                    signature = hmac.new(api_secret.encode(), param_str.encode(), hashlib.sha256).hexdigest()
                    
                    headers = {
                        "X-BAPI-API-KEY": api_key,
                        "X-BAPI-TIMESTAMP": timestamp,
                        "X-BAPI-RECV-WINDOW": recv_window,
                        "X-BAPI-SIGN": signature,
                    }
                    
                    full_url = f"{url}?{query_string}" if query_string else url
                    async with session.get(full_url, headers=headers, proxy=proxy, timeout=10) as resp:
                        return await resp.json()
                else:
                    body = json.dumps(params or {})
                    param_str = f"{timestamp}{api_key}{recv_window}{body}"
                    signature = hmac.new(api_secret.encode(), param_str.encode(), hashlib.sha256).hexdigest()
                    
                    headers = {
                        "X-BAPI-API-KEY": api_key,
                        "X-BAPI-TIMESTAMP": timestamp,
                        "X-BAPI-RECV-WINDOW": recv_window,
                        "X-BAPI-SIGN": signature,
                        "Content-Type": "application/json"
                    }
                    
                    async with session.post(url, headers=headers, data=body, proxy=proxy, timeout=10) as resp:
                        return await resp.json()
        except Exception as e:
            return {'retCode': -1, 'retMsg': str(e)}
    
    async def _bybit_public(self, endpoint: str, params: dict = None) -> dict:
        import aiohttp
        
        proxy_url = os.getenv('PROXY_URL')
        proxy = f"http://{proxy_url}" if proxy_url else None
        
        base_url = "https://api.bybit.com"
        query_string = "&".join([f"{k}={v}" for k, v in (params or {}).items()])
        url = f"{base_url}{endpoint}?{query_string}" if query_string else f"{base_url}{endpoint}"
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, proxy=proxy, timeout=10) as resp:
                    return await resp.json()
        except Exception as e:
            return {'retCode': -1, 'retMsg': str(e)}
    
    async def _real_buy(self, symbol: str, position_size: float, leverage: int, prefer_futures: bool) -> tuple:
        try:
            category = "linear" if prefer_futures else "spot"
            
            if prefer_futures:
                await self._bybit_request("POST", "/v5/position/set-leverage", {
                    "category": "linear",
                    "symbol": symbol,
                    "buyLeverage": str(leverage),
                    "sellLeverage": str(leverage)
                })
            
            instrument = await self._bybit_public("/v5/market/instruments-info", {"category": category, "symbol": symbol})
            if not instrument.get('result', {}).get('list'):
                return False, {'error': f'{symbol} не найден на Bybit'}
            
            inst_info = instrument['result']['list'][0]
            
            if category == "spot":
                lot_filter = inst_info.get('lotSizeFilter', {})
                base_precision = lot_filter.get('basePrecision', '0.000001')
                min_qty = float(lot_filter.get('minOrderQty', '0.000001'))
            else:
                lot_filter = inst_info.get('lotSizeFilter', {})
                qty_step = lot_filter.get('qtyStep', '0.001')
                min_qty = float(lot_filter.get('minOrderQty', '0.001'))
                base_precision = qty_step
            
            decimals = len(base_precision.rstrip('0').split('.')[-1]) if '.' in base_precision else 0
            
            ticker = await self._bybit_public("/v5/market/tickers", {"category": category, "symbol": symbol})
            if not ticker.get('result', {}).get('list'):
                return False, {'error': f'Не удалось получить цену {symbol}'}
            
            price = float(ticker['result']['list'][0]['lastPrice'])
            raw_qty = position_size / price
            
            import math
            qty = math.floor(raw_qty * (10 ** decimals)) / (10 ** decimals)
            
            if qty < min_qty:
                return False, {'error': f'Минимум: {min_qty}, получилось: {qty:.8f}'}
            
            print(f"Расчёт: ${position_size:.2f} / ${price:.8f} = {qty} (precision: {decimals})")
            
            order_params = {
                "category": category,
                "symbol": symbol,
                "side": "Buy",
                "orderType": "Market",
                "qty": str(qty)
            }
            
            order = await self._bybit_request("POST", "/v5/order/create", order_params)
            
            if order.get('retCode') == 0:
                return True, {
                    'price': price,
                    'qty': qty,
                    'order_id': order.get('result', {}).get('orderId'),
                    'category': category
                }
            else:
                return False, {'error': order.get('retMsg', 'Unknown error')}
                    
        except Exception as e:
            return False, {'error': str(e)}
    
    async def _register_bot_position(self, symbol: str):
        """Сохранить позицию как открытую ботом"""
        try:
            import json
            os.makedirs('data', exist_ok=True)
            
            try:
                with open('data/bot_positions.json', 'r') as f:
                    data = json.load(f)
                    positions = set(data.get('positions', []))
            except:
                positions = set()
            
            positions.add(symbol)
            
            with open('data/bot_positions.json', 'w') as f:
                json.dump({'positions': list(positions)}, f)
            
            print(f"Позиция {symbol} зарегистрирована как позиция бота")
        except Exception as e:
            print(f"Ошибка регистрации позиции: {e}")
    
    async def _unregister_bot_position(self, symbol: str):
        """Удалить позицию из списка бота"""
        try:
            import json
            
            try:
                with open('data/bot_positions.json', 'r') as f:
                    data = json.load(f)
                    positions = set(data.get('positions', []))
            except:
                positions = set()
            
            positions.discard(symbol)
            
            with open('data/bot_positions.json', 'w') as f:
                json.dump({'positions': list(positions)}, f)
            
            print(f"Позиция {symbol} удалена из списка бота")
        except Exception as e:
            print(f"Ошибка удаления позиции: {e}")
    
    async def _set_trading_stops(self, symbol: str, entry_price: float, token: str, settings: dict):
        """Установить SL/TP/Trailing через Bybit API"""
        try:
            risk = settings.get('risk', {})
            sl_cfg = risk.get('stop_loss', {})
            tp_cfg = risk.get('take_profit', {})
            ts_cfg = risk.get('trailing_stop', {})
            
            custom_list = settings.get('tokens', {}).get('custom_list', {})
            if token in custom_list:
                cfg = custom_list[token]
                if 'stop_loss' in cfg:
                    sl_cfg = cfg['stop_loss']
                if 'take_profit' in cfg:
                    tp_cfg = cfg['take_profit']
                if 'trailing_stop' in cfg:
                    ts_cfg = cfg['trailing_stop']
            
            params = {
                "category": "linear",
                "symbol": symbol,
                "positionIdx": 0
            }
            
            stops_set = []
            
            sl_enabled = sl_cfg.get('enabled', False)
            sl_percent = abs(sl_cfg.get('percent', 0))
            if sl_enabled and sl_percent > 0:
                sl_price = entry_price * (1 - sl_percent / 100)
                params["stopLoss"] = str(round(sl_price, 8))
                params["slTriggerBy"] = "LastPrice"
                stops_set.append(f"SL: -{sl_percent}%")
            
            tp_enabled = tp_cfg.get('enabled', False)
            tp_percent = tp_cfg.get('percent', 0)
            if tp_enabled and tp_percent > 0:
                tp_price = entry_price * (1 + tp_percent / 100)
                params["takeProfit"] = str(round(tp_price, 8))
                params["tpTriggerBy"] = "LastPrice"
                stops_set.append(f"TP: +{tp_percent}%")
            
            ts_enabled = ts_cfg.get('enabled', False)
            ts_activation = ts_cfg.get('activation_percent', 0)
            ts_callback = ts_cfg.get('callback_percent', 0)
            if ts_enabled and ts_callback > 0:
                trailing_distance = entry_price * (ts_callback / 100)
                params["trailingStop"] = str(round(trailing_distance, 8))
                
                if ts_activation > 0:
                    active_price = entry_price * (1 + ts_activation / 100)
                    params["activePrice"] = str(round(active_price, 8))
                    stops_set.append(f"Trail: +{ts_activation}%/-{ts_callback}%")
                else:
                    stops_set.append(f"Trail: -{ts_callback}%")
            
            if len(params) > 3:
                response = await self._bybit_request("POST", "/v5/position/trading-stop", params)
                
                if response and response.get('retCode') == 0:
                    print(f"Bybit защита установлена: {', '.join(stops_set)}")
                else:
                    error_msg = response.get('retMsg', 'Unknown') if response else 'No response'
                    print(f"Ошибка установки защиты: {error_msg}")
            else:
                print("Защита отключена в настройках")
                
        except Exception as e:
            print(f"Ошибка установки SL/TP/Trailing: {e}")
    
    async def _execute_sell(self, chat_id: int, symbol: str, message_id: int = None):
        trade = self.active_trades.get(symbol)
        
        if not trade:
            await self.bot.send_message(chat_id, f"Нет активной позиции {symbol}")
            return
        
        trade_type = "ФЬЮЧЕРСЫ" if trade['prefer_futures'] else "СПОТ"
        display_leverage = f"{trade['leverage']}x" if trade['prefer_futures'] else ""
        
        print("\n" + "="*60)
        print(f"{'РЕАЛЬНАЯ ПРОДАЖА' if trade['mode'] == 'trade' else 'СИМУЛЯЦИЯ ПРОДАЖИ'}")
        print("="*60)
        print(f"Токен: {trade['token']}")
        print(f"Тип: {trade_type} {display_leverage}")
        print("="*60)
        
        exit_time = datetime.now()
        exit_price = 0.0
        pnl = 0.0
        pnl_percent = 0.0
        balance_after = trade['balance_before']
        qty_sold = trade.get('qty', 0)
        
        if trade['mode'] == 'trade':
            print(f"Отправка ордера на продажу...")
            success, result = await self._real_sell(symbol, trade)
            if success:
                exit_price = result.get('price', trade['entry_price'])
                pnl = result.get('pnl', 0)
                qty_sold = result.get('qty', trade.get('qty', 0))
                pnl_percent = ((exit_price / trade['entry_price']) - 1) * 100 * trade['leverage']
                
                new_balance = await self._get_bybit_balance()
                balance_after = new_balance.get('usdt', trade['balance_before']) if new_balance else trade['balance_before'] + pnl
                
                print(f"ПРОДАЖА ИСПОЛНЕНА!")
                print(f"Цена выхода: ${exit_price:.8f}")
                print(f"Продано: {qty_sold}")
            else:
                error_msg = result.get('error', 'Unknown')
                print(f"ОШИБКА: {error_msg}")
                print("="*60 + "\n")
                
                await self.bot.send_message(
                    chat_id,
                    f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n"
                    f"<b>ОШИБКА ПРОДАЖИ</b>\n"
                    f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>\n\n"
                    f"<b>Токен:</b> <code>{trade['token']}</code>\n"
                    f"<b>Ошибка:</b> <code>{error_msg}</code>\n\n"
                    f"<b>━━━━━━━━━━━━━━━━━━━━━━━</b>"
                )
                return
        else:
            import random
            exit_price = trade['entry_price'] * (1 + random.uniform(-0.05, 0.15))
            pnl_percent = ((exit_price / trade['entry_price']) - 1) * 100 * trade['leverage']
            pnl = trade['position_size'] * (pnl_percent / 100)
            balance_after = trade['balance_before'] + pnl
            
            print(f"СИМУЛЯЦИЯ ПРОДАЖИ")
            print(f"Цена выхода: ${exit_price:.8f}")
            
            if self.signal_coordinator and hasattr(self.signal_coordinator, 'simulation'):
                sim = self.signal_coordinator.simulation
                if sim and trade['token'] in sim.open_trades:
                    await sim.simulate_sell(trade['token'], "MANUAL (кнопка)")
        
        del self.active_trades[symbol]
        
        if trade['mode'] == 'trade':
            await self._unregister_bot_position(symbol)
        
        duration = exit_time - trade['entry_time']
        duration_str = str(duration).split('.')[0]
        
        pnl_emoji = "[+]" if pnl >= 0 else "[T]"
        balance_change = ((balance_after / trade['balance_before']) - 1) * 100 if trade['balance_before'] > 0 else 0
        
        print(f"\n{pnl_emoji} P&L: {pnl:+.4f} USDT ({pnl_percent:+.2f}%)")
        print(f"Баланс до: ${trade['balance_before']:.2f}")
        print(f"Баланс после: ${balance_after:.2f}")
        print(f"Изменение: {balance_change:+.2f}%")
        print(f"Время в сделке: {duration_str}")
        print("="*60 + "\n")
        
        qty = trade.get('qty', 0)
        leverage = trade.get('leverage', 1)
        position_volume = trade['position_size'] * leverage
        
        text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>СДЕЛКА ЗАКРЫТА</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Токен:</b> <code>{trade['token']}</code>
<b>Тип:</b> {trade_type} {display_leverage}
<b>Маржа:</b> <code>${trade['position_size']:.2f}</code>
<b>Объём:</b> <code>${position_volume:.2f}</code>
<b>Количество:</b> <code>{qty:.6f}</code>

<b>━━━ РЕЗУЛЬТАТ ━━━</b>

{pnl_emoji} <b>P&L:</b> <code>{pnl:+.4f} USDT</code>
<b>Доходность:</b> <code>{pnl_percent:+.2f}%</code>

<b>━━━ ЦЕНЫ ━━━</b>

<b>Вход:</b> <code>${trade['entry_price']:.8f}</code>
<b>Выход:</b> <code>${exit_price:.8f}</code>
<b>Изменение цены:</b> <code>{((exit_price/trade['entry_price'])-1)*100:+.2f}%</code>

<b>━━━ БАЛАНС BYBIT ━━━</b>

<b>До:</b> <code>${trade['balance_before']:.2f}</code>
<b>После:</b> <code>${balance_after:.2f}</code>
<b>Изменение:</b> <code>{balance_change:+.2f}%</code>

<b>━━━ ВРЕМЯ ━━━</b>

<b>В сделке:</b> <code>{duration_str}</code>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>{'РЕАЛЬНАЯ СДЕЛКА' if trade['mode'] == 'trade' else 'СИМУЛЯЦИЯ'}</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
        
        kb = InlineKeyboardMarkup()
        kb.add(InlineKeyboardButton("В меню", callback_data="main"))
        
        if self.telegram_notifier and trade['mode'] == 'trade':
            self.telegram_notifier.trade_closed(
                symbol=symbol,
                entry_price=trade['entry_price'],
                exit_price=exit_price,
                pnl_percent=pnl_percent,
                reason="Ручная продажа",
                pnl_usdt=pnl,
                balance=balance_after
            )
        
        if message_id:
            try:
                await self.bot.edit_message_text(
                    text,
                    chat_id=chat_id,
                    message_id=message_id,
                    reply_markup=kb
                )
            except:
                await self.bot.send_message(chat_id, text, reply_markup=kb)
        else:
            await self.bot.send_message(chat_id, text, reply_markup=kb)
        
        self.logger.info(f"СДЕЛКА ЗАКРЫТА | {trade['token']} | P&L: {pnl:+.4f} ({pnl_percent:+.2f}%) | Баланс: ${balance_after:.2f}")
    
    async def _real_sell(self, symbol: str, trade: dict) -> tuple:
        try:
            category = "linear" if trade['prefer_futures'] else "spot"
            
            ticker = await self._bybit_public("/v5/market/tickers", {"category": category, "symbol": symbol})
            if not ticker.get('result', {}).get('list'):
                return False, {'error': 'Не удалось получить цену'}
            
            price = float(ticker['result']['list'][0]['lastPrice'])
            
            if trade['prefer_futures']:
                position = await self._bybit_request("GET", "/v5/position/list", {
                    "category": "linear",
                    "symbol": symbol
                })
                
                if position.get('result', {}).get('list'):
                    pos = position['result']['list'][0]
                    qty = pos.get('size', trade.get('qty', 0))
                    
                    if float(qty) > 0:
                        order = await self._bybit_request("POST", "/v5/order/create", {
                            "category": "linear",
                            "symbol": symbol,
                            "side": "Sell",
                            "orderType": "Market",
                            "qty": str(qty),
                            "reduceOnly": True
                        })
                        
                        if order.get('retCode') == 0:
                            pnl = (price - trade['entry_price']) * float(qty)
                            return True, {'price': price, 'pnl': pnl, 'qty': qty}
                        else:
                            return False, {'error': order.get('retMsg')}
                    else:
                        return False, {'error': 'Нет открытой позиции'}
                else:
                    return False, {'error': 'Позиция не найдена'}
            else:
                balance = await self._bybit_request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"})
                token = trade['token']
                qty = 0
                
                if balance.get('result', {}).get('list'):
                    for coin in balance['result']['list'][0].get('coin', []):
                        if coin.get('coin') == token:
                            qty = float(coin.get('walletBalance', 0))
                            break
                
                if qty > 0:
                    order = await self._bybit_request("POST", "/v5/order/create", {
                        "category": "spot",
                        "symbol": symbol,
                        "side": "Sell",
                        "orderType": "Market",
                        "qty": str(qty)
                    })
                    
                    if order.get('retCode') == 0:
                        pnl = (price - trade['entry_price']) * qty
                        return True, {'price': price, 'pnl': pnl, 'qty': qty}
                    else:
                        return False, {'error': order.get('retMsg')}
                else:
                    return False, {'error': 'Нет баланса для продажи'}
                    
        except Exception as e:
            return False, {'error': str(e)}
    
    def _format_buy_notification(self, trade: dict, is_real: bool = False) -> str:
        settings = self.load_settings()
        risk = settings.get('risk', {})
        
        sl = risk.get('stop_loss', {})
        ts = risk.get('trailing_stop', {})
        tp = risk.get('take_profit', {})
        
        mode_text = "РЕАЛЬНАЯ ПОКУПКА" if is_real else "СИМУЛЯЦИЯ"
        trade_type = "ФЬЮЧЕРСЫ" if trade['prefer_futures'] else "СПОТ"
        display_leverage = f"{trade['leverage']}x" if trade['prefer_futures'] else ""
        
        notional = trade['position_size'] * trade['leverage'] if trade['prefer_futures'] else trade['position_size']
        qty = trade.get('qty', notional / trade['entry_price'] if trade['entry_price'] > 0 else 0)
        
        text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>ПОЗИЦИЯ ОТКРЫТА</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Токен:</b> <code>{trade['token']}</code>
<b>Тип:</b> {trade_type} {display_leverage}

<b>━━━ ОРДЕР ━━━</b>

<b>Маржа:</b> <code>${trade['position_size']:.2f}</code> ({trade.get('position_pct', 100)}%)
<b>Позиция:</b> <code>${notional:.2f}</code>
<b>Количество:</b> <code>{qty:.6f}</code>
<b>Цена входа:</b> <code>${trade['entry_price']:.8f}</code>

<b>━━━ РИСК-МЕНЕДЖМЕНТ ━━━</b>

{'[ON]' if sl.get('enabled') else '[OFF]'} <b>Stop-Loss:</b> <code>{sl.get('percent', -5)}%</code>
{'[ON]' if ts.get('enabled') else '[OFF]'} <b>Trailing Stop:</b> <code>+{ts.get('activation_percent', 3)}% / -{ts.get('callback_percent', 2)}%</code>
{'[ON]' if tp.get('enabled') else '[OFF]'} <b>Take-Profit:</b> <code>+{tp.get('percent', 10)}%</code>

<b>━━━ БАЛАНС BYBIT ━━━</b>

<b>До сделки:</b> <code>${trade['balance_before']:.2f}</code>

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>{mode_text}</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
        return text
    
    async def send_listing_notification(self, token: str, exchange: str, detector: str, price: float = 0):
        if not self.bot:
            return
        
        chat_id = os.getenv('TELEGRAM_CHAT_ID')
        if not chat_id:
            return
        
        settings = self.load_settings()
        if not settings.get('telegram', {}).get('notifications', {}).get('listing_detected', True):
            return
        
        text = f"""
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
<b>НОВЫЙ ЛИСТИНГ!</b>
<b>━━━━━━━━━━━━━━━━━━━━━━━</b>

<b>Токен:</b> <code>{token}</code>
<b>Биржа:</b> <code>{exchange}</code>
<b>Детектор:</b> <code>{detector}</code>
<b>⏰ Время:</b> <code>{datetime.now(MSK).strftime('%H:%M:%S')}</code>
{f'<b>Цена:</b> <code>${price:.8f}</code>' if price else ''}

<b>━━━━━━━━━━━━━━━━━━━━━━━</b>
"""
        
        try:
            await self.bot.send_message(int(chat_id), text)
        except Exception as e:
            self.logger.error(f"Ошибка отправки уведомления: {e}")
