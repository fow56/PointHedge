import asyncio
import time
import aiohttp
from typing import List, Callable, Set, Dict
from .base_detector import BaseDetector
from modules.database import db


class OrderbookDetector(BaseDetector):
    """
    Проверяет стаканы Upbit каждую секунду.
    Rate limit: ~5 req/sec (оставляем место для других детекторов)
    """
    
    def __init__(
        self,
        config: dict,
        candidates: List[str],
        callback: Callable,
        stop_event: asyncio.Event
    ):
        super().__init__(config, candidates, callback, stop_event, "UPBIT:API")
        
        detector_config = config.get('detectors', {}).get('orderbook', {})
        self.requests_per_second = detector_config.get('requests_per_second', 5)
        self.log_interval = detector_config.get('log_interval', 10)
        
        self.orderbook_url = "https://api.upbit.com/v1/orderbook"
        self.found_orderbooks: Set[str] = set()
        self.quote_currencies = ["KRW", "USDT", "BTC"]
        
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
        
        markets = [f"{quote}-{symbol}" for quote in self.quote_currencies]
        url = f"{self.orderbook_url}?markets={','.join(markets)}"
        
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=2.0)) as response:
                self.stats['checked'] += 1
                self.total_checked += 1
                
                if response.status == 200:
                    data = await response.json()
                    if data and isinstance(data, list) and len(data) > 0:
                        for item in data:
                            if 'orderbook_units' in item and item['orderbook_units']:
                                self.stats['found'] += 1
                                self.token_status[symbol] = "LISTED"
                                return True, symbol, 200
                    self.stats['not_found'] += 1
                    self.token_status[symbol] = "not_on_upbit"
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
    
    async def _prescan_existing(self, session: aiohttp.ClientSession):
        """Просканировать существующие стаканы чтобы не считать их за новые листинги"""
        try:
            url = "https://api.upbit.com/v1/market/all"
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                if resp.status == 200:
                    markets = await resp.json()
                    for m in markets:
                        market = m['market']
                        for quote in self.quote_currencies:
                            if market.startswith(f'{quote}-'):
                                symbol = market.split('-')[1]
                                if symbol in self.candidates:
                                    self.found_orderbooks.add(symbol)
                                break
        except:
            pass
    
    async def run(self):
        self.log(f"Запущен | {len(self.candidates)} токенов | {self.requests_per_second} req/sec", "OK")
        
        async with aiohttp.ClientSession() as session:
            await self._prescan_existing(session)
            
            last_report = time.time()
            cycle = 0
            
            while not self.stop_event.is_set():
                cycle += 1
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
                        if found:
                            self.found_orderbooks.add(sym)
                            self.log(f"ЛИСТИНГ: {sym} стакан появился!", "ALARM")
                            await self.trigger_signal(sym)
                
                now = time.time()
                if now - last_report >= self.log_interval:
                    rl_pct = (self.stats['rate_limited'] / max(1, self.stats['checked'])) * 100
                    
                    not_found = [s for s, st in self.token_status.items() if st == "not_on_upbit"][:5]
                    status_str = ", ".join(not_found) if not_found else "все проверены"
                    
                    self.log(f"Проверок: {self.total_checked:,} | 429: {rl_pct:.0f}% | нет на Upbit: {status_str}", "INFO")
                    
                    await db.save_stats('API', self.stats.copy())
                    last_report = now
                    self.stats = {'checked': 0, 'not_found': 0, 'rate_limited': 0, 'errors': 0, 'found': 0}
                
                elapsed = time.time() - cycle_start
                sleep_time = max(0.1, 1.0 - elapsed)
                await asyncio.sleep(sleep_time)
        
        self.log("Остановлен", "WARN")
