import asyncio
import time
import os
import aiohttp
from typing import List, Callable, Set
from .base_detector import BaseDetector


class FastBithumbDetector(BaseDetector):
    """
    Быстрый детектор Bithumb: мониторит ВСЕ токены.
    Новый листинг = токен которого НЕ БЫЛО на бирже раньше.
    """
    
    def __init__(
        self,
        config: dict,
        candidates: List[str],
        callback: Callable,
        stop_event: asyncio.Event,
        non_tradeable_callback: Callable = None,
        executor = None,
        notifier = None
    ):
        super().__init__(config, candidates, callback, stop_event, "BITHUMB:FAST")
        
        self.non_tradeable_callback = non_tradeable_callback
        self.executor = executor
        self.notifier = notifier
        self.error_notified = False
        
        detector_config = config.get('detectors', {}).get('fast_bithumb', {})
        self.check_interval = detector_config.get('check_interval', 0.05)
        self.log_interval = detector_config.get('log_interval', 30)
        
        self.ticker_urls = [
            ("KRW", "https://api.bithumb.com/public/ticker/ALL_KRW"),
            ("BTC", "https://api.bithumb.com/public/ticker/ALL_BTC"),
            ("USDT", "https://api.bithumb.com/public/ticker/ALL_USDT"),
        ]
        
        self.baseline_tokens: Set[str] = set()
        self.known_tokens: Set[str] = set()
        self.candidates_set = set(candidates)
        
        self.connector = aiohttp.TCPConnector(
            limit=10,
            keepalive_timeout=60,
            enable_cleanup_closed=True,
            force_close=False
        )
        self.timeout = aiohttp.ClientTimeout(total=1.0, connect=0.5)
        
        self.stats = {
            'checks': 0,
            'checks_since_report': 0,
            'new_found': 0,
            'delisted': 0,
            'errors': 0
        }
    
    def _extract_symbols(self, data: dict) -> Set[str]:
        """Извлечь символы из ответа API Bithumb"""
        symbols = set()
        if data.get('status') == '0000':
            tickers = data.get('data', {})
            for key in tickers.keys():
                if key != 'date' and isinstance(tickers[key], dict):
                    symbols.add(key.upper())
        return symbols
    
    async def run(self):
        self.log(f"Запущен | ВСЕ токены | интервал {self.check_interval*1000:.0f}мс", "OK")
        
        async with aiohttp.ClientSession(connector=self.connector, timeout=self.timeout) as session:
            last_report = time.time()
            
            if not await self._init_known_tokens(session):
                self.log("Не удалось получить начальный список Bithumb!", "FAIL")
                if self.notifier and not self.error_notified:
                    self.notifier.detector_stopped("BITHUMB:FAST", "Не удалось получить список токенов. Проверьте прокси!")
                    self.error_notified = True
                return
            
            self.log(f"Baseline: {len(self.baseline_tokens)} токенов на Bithumb", "INFO")
            
            while not self.stop_event.is_set():
                cycle_start = time.time()
                
                try:
                    current_tokens = await self._fetch_all_markets(session)
                    
                    if current_tokens is not None:
                        self.stats['checks'] += 1
                        self.stats['checks_since_report'] += 1
                        
                        new_tokens = current_tokens - self.baseline_tokens
                        truly_new = new_tokens - self.known_tokens
                        
                        tradeable_new = truly_new & self.candidates_set
                        
                        for symbol in tradeable_new:
                            self.stats['new_found'] += 1
                            self.known_tokens.add(symbol)
                            detection_time = time.time() - cycle_start
                            self.log(f"ЛИСТИНГ: {symbol} (детекция за {detection_time*1000:.0f}мс)", "ALARM")
                            await self.trigger_signal(symbol)
                        
                        non_tradeable = truly_new - tradeable_new
                        for symbol in non_tradeable:
                            self.known_tokens.add(symbol)
                            detection_time = time.time() - cycle_start
                            self.log(f"ЛИСТИНГ (не на Bybit): {symbol} ({detection_time*1000:.0f}мс)", "WARN")
                            if self.non_tradeable_callback:
                                await self.non_tradeable_callback(symbol, int(detection_time * 1000))
                    
                except Exception as e:
                    self.stats['errors'] += 1
                    self.log(f"Ошибка: {e}", "FAIL")
                
                now = time.time()
                if now - last_report >= self.log_interval:
                    elapsed_min = (now - last_report) / 60
                    checks_per_min = self.stats['checks_since_report'] / elapsed_min if elapsed_min > 0 else 0
                    self.log(f"Проверок: {self.stats['checks']} ({checks_per_min:.0f}/мин) | новых: {self.stats['new_found']} | ошибок: {self.stats['errors']}", "INFO")
                    self.stats['checks_since_report'] = 0
                    last_report = now
                
                elapsed = time.time() - cycle_start
                sleep_time = max(0.01, self.check_interval - elapsed)
                await asyncio.sleep(sleep_time)
        
        self.log("Остановлен", "WARN")
    
    async def _init_known_tokens(self, session: aiohttp.ClientSession) -> bool:
        """Получить начальный список токенов (baseline) с увеличенным таймаутом"""
        for attempt in range(3):
            tokens = await self._fetch_all_markets(session, timeout_override=10.0)
            if tokens is not None and len(tokens) > 0:
                self.baseline_tokens = tokens.copy()
                self.known_tokens = set()
                if self.executor:
                    self.executor.bithumb_tokens = tokens.copy()
                return True
            await asyncio.sleep(1)
        return False
    
    async def _fetch_all_markets(self, session: aiohttp.ClientSession, timeout_override: float = None) -> Set[str]:
        """Получить токены со ВСЕХ рынков Bithumb (KRW, BTC)"""
        proxy = os.environ.get('BITHUMB_PROXY_URL') or os.environ.get('PROXY_URL')
        timeout = aiohttp.ClientTimeout(total=timeout_override) if timeout_override else None
        
        all_symbols = set()
        for quote, url in self.ticker_urls:
            try:
                async with session.get(url, proxy=proxy, timeout=timeout) as response:
                    if response.status == 200:
                        data = await response.json()
                        symbols = self._extract_symbols(data)
                        all_symbols.update(symbols)
                    elif response.status == 429:
                        self.log(f"Rate limit (429) для {quote}", "WARN")
            except asyncio.TimeoutError:
                pass
            except Exception as e:
                pass
        
        return all_symbols if all_symbols else None
