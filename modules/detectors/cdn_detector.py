import asyncio
import time
import aiohttp
from typing import List, Callable, Set, Dict
from .base_detector import BaseDetector
from modules.database import db


class CDNDetector(BaseDetector):
    """
    Проверяет логотипы на CDN Upbit каждую секунду.
    Логотипы загружают за 30-60 мин до анонса листинга!
    """
    
    def __init__(
        self,
        config: dict,
        candidates: List[str],
        callback: Callable,
        stop_event: asyncio.Event
    ):
        super().__init__(config, candidates, callback, stop_event, "UPBIT:CDN")
        
        detector_config = config.get('detectors', {}).get('cdn', {})
        self.requests_per_second = detector_config.get('requests_per_second', 5)
        self.log_interval = detector_config.get('log_interval', 10)
        
        self.cdn_url = "https://static.upbit.com/logos/{symbol}.png"
        self.existing_logos: Set[str] = set()
        self.found_new: Set[str] = set()
        
        self.token_status: Dict[str, str] = {}
        
        self.stats: Dict[str, int] = {
            'checked': 0,
            'not_found': 0,
            'blocked': 0,
            'errors': 0,
            'new': 0
        }
        self.total_checked = 0
        self.current_index = 0
    
    async def check_logo(self, session: aiohttp.ClientSession, symbol: str) -> tuple:
        if self.stop_event.is_set():
            return None, symbol, None
        
        try:
            url = self.cdn_url.format(symbol=symbol)
            async with session.head(url, timeout=aiohttp.ClientTimeout(total=2.0)) as response:
                self.stats['checked'] += 1
                self.total_checked += 1
                if response.status == 200:
                    self.token_status[symbol] = "logo_exists"
                    return True, symbol, 200
                elif response.status == 403:
                    self.stats['blocked'] += 1
                    self.token_status[symbol] = "blocked_403"
                    return False, symbol, 403
                else:
                    self.stats['not_found'] += 1
                    self.token_status[symbol] = "no_logo"
                    return False, symbol, response.status
        except:
            self.stats['errors'] += 1
            self.token_status[symbol] = "timeout"
            return False, symbol, 'err'
    
    async def initial_scan(self, session: aiohttp.ClientSession):
        self.log("Сканирую существующие логотипы...", "INFO")
        
        for symbol in self.candidates:
            if self.stop_event.is_set():
                break
            exists, sym, status = await self.check_logo(session, symbol)
            if exists:
                self.existing_logos.add(sym)
                await db.add_known_token(sym, 'upbit', has_logo=True)
            await asyncio.sleep(0.2)
        
        blocked_pct = (self.stats['blocked'] / max(1, self.stats['checked'])) * 100
        self.log(f"Существует: {len(self.existing_logos)} | 403: {blocked_pct:.0f}%", "OK")
        self.stats = {'checked': 0, 'not_found': 0, 'blocked': 0, 'errors': 0, 'new': 0}
    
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
                
                tasks = [self.check_logo(session, sym) for sym in tokens_to_check]
                results = await asyncio.gather(*tasks, return_exceptions=True)
                
                for result in results:
                    if isinstance(result, tuple):
                        exists, sym, status = result
                        if exists and sym not in self.found_new and sym not in self.existing_logos:
                            self.found_new.add(sym)
                            self.stats['new'] += 1
                            self.log(f"НОВЫЙ ЛОГОТИП: {sym}! Возможен листинг!", "ALARM")
                            await db.add_known_token(sym, 'upbit', has_logo=True)
                            await self.trigger_signal(sym)
                
                now = time.time()
                if now - last_report >= self.log_interval:
                    blocked_pct = (self.stats['blocked'] / max(1, self.stats['checked'])) * 100
                    
                    no_logo = [s for s, st in self.token_status.items() if st == "no_logo"][:5]
                    no_logo_str = ", ".join(no_logo) if no_logo else "все проверены"
                    
                    self.log(f"Проверок: {self.total_checked:,} | 403: {blocked_pct:.0f}% | нет лого: {no_logo_str}", "INFO")
                    
                    await db.save_stats('CDN', self.stats.copy())
                    last_report = now
                    self.stats = {'checked': 0, 'not_found': 0, 'blocked': 0, 'errors': 0, 'new': 0}
                
                elapsed = time.time() - cycle_start
                sleep_time = max(0.1, 1.0 - elapsed)
                await asyncio.sleep(sleep_time)
        
        self.log("Остановлен", "WARN")
