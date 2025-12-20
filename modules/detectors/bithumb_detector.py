import asyncio
import time
import os
import aiohttp
from typing import List, Callable, Set, Dict
from .base_detector import BaseDetector
from modules.database import db


class BithumbMarketsDetector(BaseDetector):
    """
    Мониторит список рынков Bithumb каждую секунду.
    Bithumb API: https://api.bithumb.com/public/ticker/ALL_KRW
    """
    
    def __init__(
        self,
        config: dict,
        candidates: List[str],
        callback: Callable,
        stop_event: asyncio.Event,
        universe_mode: str = 'all_krw',
        notifier=None
    ):
        super().__init__(config, candidates, callback, stop_event, "BITHUMB:MARKET")
        
        detector_config = config.get('detectors', {}).get('markets', {}).get('bithumb', {})
        self.check_interval = detector_config.get('interval_sec', 0.5)
        self.log_interval = detector_config.get('log_interval_sec', 10)
        
        self.universe_mode = universe_mode
        self.ticker_url = "https://api.bithumb.com/public/ticker/ALL_KRW"
        self.known_markets: Set[str] = set()
        self.notifier = notifier
        self.error_notified = False
        
        self.stats = {
            'checked': 0,
            'errors': 0,
            'rate_limited': 0
        }
        self.total_checked = 0
    
    async def get_krw_markets(self, session: aiohttp.ClientSession) -> tuple:
        """Получить все KRW рынки с Bithumb"""
        proxy = os.environ.get('BITHUMB_PROXY_URL') or os.environ.get('PROXY_URL')
        try:
            async with session.get(self.ticker_url, timeout=aiohttp.ClientTimeout(total=5.0), proxy=proxy) as resp:
                self.stats['checked'] += 1
                self.total_checked += 1
                
                if resp.status == 200:
                    data = await resp.json()
                    if data.get('status') == '0000':
                        tickers = data.get('data', {})
                        markets = set()
                        for key in tickers.keys():
                            if key != 'date' and isinstance(tickers[key], dict):
                                markets.add(key.upper())
                        return markets, 200
                    else:
                        self.stats['errors'] += 1
                        return set(), data.get('status')
                elif resp.status == 429:
                    self.stats['rate_limited'] += 1
                    return set(), 429
                else:
                    self.stats['errors'] += 1
                    return set(), resp.status
        except Exception as e:
            self.stats['errors'] += 1
            return set(), 'err'
    
    async def run(self):
        self.log(f"Запущен | интервал {self.check_interval*1000:.0f}мс | логи каждые {self.log_interval}с", "OK")
        
        async with aiohttp.ClientSession() as session:
            self.known_markets, status = await self.get_krw_markets(session)
            
            if not self.known_markets:
                self.log(f"Ошибка получения рынков Bithumb! Статус: {status}", "ERROR")
                await asyncio.sleep(5)
                self.known_markets, status = await self.get_krw_markets(session)
                if not self.known_markets:
                    self.log("Bithumb API недоступен, детектор остановлен", "ERROR")
                    if self.notifier and not self.error_notified:
                        if status == 403:
                            self.notifier.proxy_error("Bithumb", f"IP заблокирован (403). Требуется прокси!")
                        else:
                            self.notifier.detector_stopped("BITHUMB:MARKET", f"API недоступен. Статус: {status}")
                        self.error_notified = True
                    return
            
            for sym in self.known_markets:
                await db.add_known_token(sym, 'bithumb', has_orderbook=True)
            
            last_report = time.time()
            
            while not self.stop_event.is_set():
                cycle_start = time.time()
                
                current, status = await self.get_krw_markets(session)
                
                if current:
                    new_markets = current - self.known_markets
                    if new_markets:
                        for coin in new_markets:
                            self.log(f"НОВЫЙ РЫНОК BITHUMB: {coin}!", "ALARM")
                            await db.add_known_token(coin, 'bithumb', has_orderbook=True)
                            await db.add_listing(coin, 'BITHUMB', on_bybit=True)
                            
                            if self.universe_mode == 'all_krw':
                                self.log(f"{coin} - ПРОБУЕМ КУПИТЬ на Bybit!", "ALARM")
                                await self.trigger_signal(coin)
                            elif coin in self.candidates:
                                self.log(f"{coin} есть на Bybit!", "ALARM")
                                await self.trigger_signal(coin)
                            else:
                                self.log(f"{coin} нет в candidates - пропускаем", "WARN")
                        self.known_markets = current
                
                now = time.time()
                if now - last_report >= self.log_interval:
                    not_listed = [c for c in self.candidates if c not in self.known_markets][:5]
                    not_listed_str = ", ".join(not_listed) if not_listed else "все на Bithumb"
                    
                    self.log(f"Проверок: {self.total_checked:,} | рынков: {len(self.known_markets)} | ждем: {not_listed_str}", "INFO")
                    
                    await db.save_stats('BITHUMB', self.stats.copy())
                    last_report = now
                    self.stats = {'checked': 0, 'errors': 0, 'rate_limited': 0}
                
                elapsed = time.time() - cycle_start
                sleep_time = max(0.1, self.check_interval - elapsed)
                await asyncio.sleep(sleep_time)
        
        self.log("Остановлен", "WARN")


class BithumbOrderbookDetector(BaseDetector):
    """
    Проверяет стаканы Bithumb для кандидатов.
    Может обнаружить листинг раньше чем ticker API.
    """
    
    def __init__(
        self,
        config: dict,
        candidates: List[str],
        callback: Callable,
        stop_event: asyncio.Event,
        notifier=None
    ):
        super().__init__(config, candidates, callback, stop_event, "BITHUMB:API")
        
        detector_config = config.get('detectors', {}).get('orderbook_bithumb', {})
        self.requests_per_second = getattr(detector_config, 'requests_per_sec', 3) if hasattr(detector_config, 'requests_per_sec') else 3
        self.log_interval = getattr(detector_config, 'log_interval_sec', 10) if hasattr(detector_config, 'log_interval_sec') else 10
        
        self.orderbook_url = "https://api.bithumb.com/public/orderbook/{symbol}_KRW"
        self.found_orderbooks: Set[str] = set()
        self.notifier = notifier
        self.error_notified = False
        
        self.token_status: Dict[str, str] = {}
        
        self.stats: Dict[str, int] = {
            'checked': 0,
            'not_found': 0,
            'rate_limited': 0,
            'errors': 0,
            'found': 0
        }
        self.total_checked = 0
        self.current_index = 0
    
    async def check_candidate(self, session: aiohttp.ClientSession, symbol: str) -> tuple:
        if self.stop_event.is_set() or symbol in self.found_orderbooks:
            return None, symbol, None
        
        url = self.orderbook_url.format(symbol=symbol)
        proxy = os.environ.get('BITHUMB_PROXY_URL') or os.environ.get('PROXY_URL')
        
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=3.0), proxy=proxy) as response:
                self.stats['checked'] += 1
                self.total_checked += 1
                
                if response.status == 200:
                    data = await response.json()
                    if data.get('status') == '0000':
                        orderbook = data.get('data', {})
                        if orderbook.get('bids') or orderbook.get('asks'):
                            self.stats['found'] += 1
                            self.token_status[symbol] = "LISTED"
                            return True, symbol, 200
                    self.stats['not_found'] += 1
                    self.token_status[symbol] = "not_on_bithumb"
                    return False, symbol, 404
                elif response.status == 429:
                    self.stats['rate_limited'] += 1
                    self.token_status[symbol] = "rate_limited"
                    return False, symbol, 429
                else:
                    self.stats['not_found'] += 1
                    self.token_status[symbol] = f"err_{response.status}"
                    return False, symbol, response.status
        except Exception as e:
            self.stats['errors'] += 1
            self.token_status[symbol] = "timeout"
            return False, symbol, 'err'
    
    async def initial_scan(self, session: aiohttp.ClientSession):
        """Сканируем существующие стаканы при старте"""
        self.log("Сканирую существующие стаканы...", "INFO")
        
        for symbol in self.candidates:
            if self.stop_event.is_set():
                break
            found, sym, status = await self.check_candidate(session, symbol)
            if found:
                self.found_orderbooks.add(sym)
            await asyncio.sleep(0.3)
        
        self.stats = {'checked': 0, 'not_found': 0, 'rate_limited': 0, 'errors': 0, 'found': 0}
        self.total_checked = 0
    
    async def run(self):
        self.log(f"Запущен | {len(self.candidates)} токенов | {self.requests_per_second} req/sec", "OK")
        
        async with aiohttp.ClientSession() as session:
            await self.initial_scan(session)
            
            last_report = time.time()
            
            while not self.stop_event.is_set():
                cycle_start = time.time()
                
                tokens_to_check = []
                for _ in range(self.requests_per_second):
                    if self.current_index >= len(self.candidates):
                        self.current_index = 0
                    tokens_to_check.append(self.candidates[self.current_index])
                    self.current_index += 1
                
                tasks = [self.check_candidate(session, sym) for sym in tokens_to_check]
                results = await asyncio.gather(*tasks, return_exceptions=True)
                
                for result in results:
                    if isinstance(result, tuple):
                        found, sym, status = result
                        if found and sym not in self.found_orderbooks:
                            self.found_orderbooks.add(sym)
                            self.log(f"НОВЫЙ ЛИСТИНГ: {sym} стакан появился!", "ALARM")
                            await self.trigger_signal(sym)
                
                now = time.time()
                if now - last_report >= self.log_interval:
                    rl_pct = (self.stats['rate_limited'] / max(1, self.stats['checked'])) * 100
                    
                    not_found = [s for s, st in self.token_status.items() if st == "not_on_bithumb"][:5]
                    status_str = ", ".join(not_found) if not_found else "все проверены"
                    
                    self.log(f"Проверок: {self.total_checked:,} | 429: {rl_pct:.0f}% | нет: {status_str}", "INFO")
                    
                    await db.save_stats('BITHUMB-API', self.stats.copy())
                    last_report = now
                    self.stats = {'checked': 0, 'not_found': 0, 'rate_limited': 0, 'errors': 0, 'found': 0}
                
                elapsed = time.time() - cycle_start
                sleep_time = max(0.1, 1.0 - elapsed)
                await asyncio.sleep(sleep_time)
        
        self.log("Остановлен", "WARN")
