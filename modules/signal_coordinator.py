import asyncio
from typing import Dict, Set, Callable, Optional, Tuple
from datetime import datetime, timedelta
from utils.logger import get_logger


class ListingTracker:
    """Отслеживает листинги и рост цен после них"""
    
    def __init__(self):
        self.listings: Dict[str, Dict] = {}
    
    def add_listing(self, symbol: str, exchange: str, price: float):
        """Записать листинг токена на бирже"""
        key = f"{symbol}_{exchange}"
        self.listings[key] = {
            'symbol': symbol,
            'exchange': exchange,
            'time': datetime.now(),
            'entry_price': price,
            'peak_price': price,
            'current_price': price
        }
    
    def update_price(self, symbol: str, exchange: str, price: float):
        """Обновить текущую цену"""
        key = f"{symbol}_{exchange}"
        if key in self.listings:
            self.listings[key]['current_price'] = price
            if price > self.listings[key]['peak_price']:
                self.listings[key]['peak_price'] = price
    
    def get_gain_since_listing(self, symbol: str, exchange: str) -> Optional[float]:
        """Получить рост с момента листинга в %"""
        key = f"{symbol}_{exchange}"
        if key not in self.listings:
            return None
        
        entry = self.listings[key]['entry_price']
        current = self.listings[key]['current_price']
        
        if entry > 0:
            return ((current - entry) / entry) * 100
        return None
    
    def was_listed_on(self, symbol: str, exchange: str, within_hours: int = 24) -> bool:
        """Проверить был ли токен залистен на бирже в последние N часов"""
        key = f"{symbol}_{exchange}"
        if key not in self.listings:
            return False
        
        listing_time = self.listings[key]['time']
        return datetime.now() - listing_time < timedelta(hours=within_hours)
    
    def cleanup_old(self, max_age_hours: int = 48):
        """Удалить старые записи"""
        cutoff = datetime.now() - timedelta(hours=max_age_hours)
        self.listings = {k: v for k, v in self.listings.items() if v['time'] > cutoff}


class SignalCoordinator:
    """
    Координатор сигналов от всех детекторов.
    Управляет взаимодействием между биржами.
    
    ЛОГИКА: Когда в сделке - не ищем новые токены!
    """
    
    def __init__(
        self, 
        callback: Callable, 
        can_trade_check: Callable = None,
        telegram_notifier = None,
        cross_exchange_config: dict = None,
        signal_logic_config: dict = None
    ):
        self.logger = get_logger('SignalCoord')
        self.callback = callback
        self.can_trade_check = can_trade_check
        self.telegram = telegram_notifier
        self.simulation = None
        
        cross_cfg = cross_exchange_config or {}
        self.cross_exchange_enabled = cross_cfg.get('enabled', True)
        self.max_gain_threshold = cross_cfg.get('max_gain_after_first_listing_percent', 60.0)
        self.tracking_hours = cross_cfg.get('tracking_hours', 24)
        
        logic_cfg = signal_logic_config or {}
        if 'max_gain_threshold' in logic_cfg:
            self.max_gain_threshold = logic_cfg['max_gain_threshold']
        if 'tracking_hours' in logic_cfg:
            self.tracking_hours = logic_cfg['tracking_hours']
        
        self.cdn_hints: Dict[str, datetime] = {}
        self.upbit_signals: Dict[str, datetime] = {}
        self.bithumb_signals: Dict[str, datetime] = {}
        self.news_signals: Dict[str, datetime] = {}
        
        self.listing_tracker = ListingTracker()
        
        self.triggered_coins: Set[str] = set()
        
        self.in_position = False
        self.current_position_symbol: Optional[str] = None
        self.position_entry_time: Optional[datetime] = None
        self.min_position_time_seconds = logic_cfg.get('min_position_time_seconds', 120)
        
        self.signal_lock = asyncio.Lock()
        
        self.pending_signals = []
        self.signal_batch_window = 2.0
        
        self.is_trade_mode = False
    
    def set_position_status(self, in_position: bool, symbol: str = None):
        """Установить статус позиции - когда в сделке, не ищем новые токены"""
        self.in_position = in_position
        self.current_position_symbol = symbol if in_position else None
        self.position_entry_time = datetime.now() if in_position else None
        status = f"В ПОЗИЦИИ: {symbol}" if in_position else "ИЩЕМ ТОКЕНЫ"
        self.logger.info(f"[STATUS] {status}")
    
    async def on_cdn_signal(self, symbol: str):
        """CDN сигнал - возможная подготовка к листингу"""
        async with self.signal_lock:
            self.cdn_hints[symbol] = datetime.now()
            self.logger.info(f"[CDN] Логотип {symbol} - возможная подготовка")
    
    async def on_upbit_signal(self, symbol: str, price: float = 0):
        """Сигнал о листинге на Upbit - КРИТИЧЕСКИЙ ПУТЬ ОПТИМИЗИРОВАН"""
        async with self.signal_lock:
            if symbol in self.triggered_coins:
                return
            
            self.upbit_signals[symbol] = datetime.now()
            self.listing_tracker.add_listing(symbol, 'upbit', price)
            
            if not await self._can_trade(symbol):
                if self.telegram:
                    asyncio.create_task(asyncio.to_thread(self.telegram.upbit_listing, symbol, "FAST", 0, True))
                return
            
            if self.in_position:
                if self.telegram:
                    asyncio.create_task(asyncio.to_thread(self.telegram.upbit_listing, symbol, "FAST", 0, True))
                return
            
            should_buy, reason = await self._check_cross_exchange(symbol, 'upbit')
            
            if not should_buy:
                self.logger.warning(f"[UPBIT] {symbol} - НЕ ПОКУПАЕМ: {reason}")
                if self.telegram:
                    asyncio.create_task(asyncio.to_thread(self.telegram.cross_exchange_blocked, symbol, 'Bithumb', self.max_gain_threshold, 'Upbit'))
                return
            
            has_cdn = symbol in self.cdn_hints
            source = "UPBIT+CDN" if has_cdn else "UPBIT"
            
            self.logger.warning(f"[UPBIT] ЛИСТИНГ: {symbol}!")
            await self._trigger_buy(symbol, source, 'upbit')
    
    async def on_bithumb_signal(self, symbol: str, price: float = 0):
        """Сигнал о листинге на Bithumb - КРИТИЧЕСКИЙ ПУТЬ ОПТИМИЗИРОВАН"""
        async with self.signal_lock:
            if symbol in self.triggered_coins:
                return
            
            self.bithumb_signals[symbol] = datetime.now()
            self.listing_tracker.add_listing(symbol, 'bithumb', price)
            
            if not await self._can_trade(symbol):
                if self.telegram:
                    asyncio.create_task(asyncio.to_thread(self.telegram.bithumb_listing, symbol, "FAST", 0, True))
                return
            
            if self.in_position:
                if self.telegram:
                    asyncio.create_task(asyncio.to_thread(self.telegram.bithumb_listing, symbol, "FAST", 0, True))
                return
            
            should_buy, reason = await self._check_cross_exchange(symbol, 'bithumb')
            
            if not should_buy:
                self.logger.warning(f"[BITHUMB] {symbol} - НЕ ПОКУПАЕМ: {reason}")
                if self.telegram:
                    asyncio.create_task(asyncio.to_thread(self.telegram.cross_exchange_blocked, symbol, 'Upbit', self.max_gain_threshold, 'Bithumb'))
                return
            
            has_cdn = symbol in self.cdn_hints
            source = "BITHUMB+CDN" if has_cdn else "BITHUMB"
            
            self.logger.warning(f"[BITHUMB] ЛИСТИНГ: {symbol}!")
            await self._trigger_buy(symbol, source, 'bithumb')
    
    async def on_api_signal(self, symbol: str):
        """Сигнал от API детектора (стакан появился) - для совместимости"""
        await self.on_upbit_signal(symbol)
    
    async def on_news_signal(self, symbol: str):
        """Сигнал из новостей"""
        async with self.signal_lock:
            if self.in_position:
                return
            
            if symbol in self.triggered_coins:
                return
            
            if not await self._can_trade(symbol):
                return
            
            self.news_signals[symbol] = datetime.now()
            
            has_cdn = symbol in self.cdn_hints
            source = "NEWS+CDN" if has_cdn else "NEWS"
            
            self.logger.warning(f"[NEWS] ЛИСТИНГ В НОВОСТИ: {symbol}!")
            await self._trigger_buy(symbol, source, 'news')
    
    async def _check_cross_exchange(self, symbol: str, current_exchange: str) -> Tuple[bool, str]:
        """Проверить не вырос ли токен слишком сильно на другой бирже"""
        if not self.cross_exchange_enabled:
            return True, ""
        
        other_exchange = 'bithumb' if current_exchange == 'upbit' else 'upbit'
        
        if not self.listing_tracker.was_listed_on(symbol, other_exchange, self.tracking_hours):
            return True, ""
        
        gain = self.listing_tracker.get_gain_since_listing(symbol, other_exchange)
        
        if gain is None:
            return True, ""
        
        if gain >= self.max_gain_threshold:
            return False, f"Уже +{gain:.1f}% на {other_exchange.upper()} (порог: {self.max_gain_threshold}%)"
        
        return True, ""
    
    async def _can_trade(self, symbol: str) -> bool:
        """Проверка разрешена ли торговля"""
        if self.can_trade_check:
            can_trade, reason = self.can_trade_check(symbol)
            if not can_trade:
                self.logger.warning(f"[CHECK] {symbol}: {reason}")
                return False
        return True
    
    async def _notify_listing(self, symbol: str, exchange: str, source: str):
        """Асинхронное уведомление - не блокирует покупку"""
        try:
            if self.telegram:
                self.telegram.listing_detected(symbol, exchange.upper(), source)
        except:
            pass
    
    async def _trigger_buy(self, symbol: str, source: str, exchange: str):
        """МГНОВЕННЫЙ ТРИГГЕР ПОКУПКИ - БЕЗ ЗАДЕРЖЕК!"""
        if symbol in self.triggered_coins:
            return
        
        self.triggered_coins.add(symbol)
        
        self.logger.warning("=" * 50)
        self.logger.warning(f"INSTANT BUY: {symbol}")
        self.logger.warning(f"ИСТОЧНИК: {source}")
        self.logger.warning(f"БИРЖА: {exchange.upper()}")
        self.logger.warning("=" * 50)
        
        asyncio.create_task(self._notify_listing(symbol, exchange, source))
        
        await self.callback(symbol, source, 1)
    
    def update_price(self, symbol: str, exchange: str, price: float):
        """Обновить цену для отслеживания роста"""
        self.listing_tracker.update_price(symbol, exchange, price)
    
    def get_cdn_hints(self) -> Dict[str, datetime]:
        return self.cdn_hints.copy()
    
    def cleanup_old(self, max_age_minutes: int = 120):
        """Очистка старых данных"""
        cutoff = datetime.now() - timedelta(minutes=max_age_minutes)
        self.cdn_hints = {k: v for k, v in self.cdn_hints.items() if v > cutoff}
        self.upbit_signals = {k: v for k, v in self.upbit_signals.items() if v > cutoff}
        self.bithumb_signals = {k: v for k, v in self.bithumb_signals.items() if v > cutoff}
        self.news_signals = {k: v for k, v in self.news_signals.items() if v > cutoff}
        self.listing_tracker.cleanup_old(max_age_hours=48)
