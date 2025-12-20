import asyncio
import time
import aiohttp
from typing import List, Callable, Set
from .base_detector import BaseDetector
from modules.database import db


class NewsDetector(BaseDetector):
    """
    Мониторит список рынков Upbit каждую секунду.
    1 запрос = все 229+ рынков. Самый эффективный метод.
    """
    
    def __init__(
        self,
        config: dict,
        candidates: List[str],
        callback: Callable,
        stop_event: asyncio.Event,
        universe_mode: str = 'all_krw'
    ):
        super().__init__(config, candidates, callback, stop_event, "UPBIT:MARKET")
        
        detector_config = config.get('detectors', {}).get('markets', {}).get('upbit', {})
        self.check_interval = detector_config.get('interval_sec', 0.5)
        self.log_interval = detector_config.get('log_interval_sec', 10)
        
        self.universe_mode = universe_mode
        self.markets_url = "https://api.upbit.com/v1/market/all"
        self.known_markets: Set[str] = set()
        
        self.stats = {
            'checked': 0,
            'errors': 0,
            'rate_limited': 0
        }
        self.total_checked = 0
    
    async def get_krw_markets(self, session: aiohttp.ClientSession) -> tuple:
        try:
            async with session.get(self.markets_url, timeout=aiohttp.ClientTimeout(total=3.0)) as resp:
                self.stats['checked'] += 1
                self.total_checked += 1
                
                if resp.status == 200:
                    data = await resp.json()
                    markets = {item['market'].split('-')[1] for item in data if item.get('market', '').startswith('KRW-')}
                    return markets, 200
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
                self.log(f"Ошибка получения рынков! Статус: {status}", "ERROR")
                return
            
            for sym in self.known_markets:
                await db.add_known_token(sym, 'upbit', has_orderbook=True)
            
            
            last_report = time.time()
            
            while not self.stop_event.is_set():
                cycle_start = time.time()
                
                current, status = await self.get_krw_markets(session)
                
                if current:
                    new_markets = current - self.known_markets
                    if new_markets:
                        for coin in new_markets:
                            self.log(f"НОВЫЙ РЫНОК: KRW-{coin}!", "ALARM")
                            await db.add_known_token(coin, 'upbit', has_orderbook=True)
                            await db.add_listing(coin, 'MARKETS', on_bybit=True)
                            
                            if self.universe_mode == 'all_krw':
                                self.log(f"{coin} - ПРОБУЕМ КУПИТЬ на Bybit!", "ALARM")
                                await self.trigger_signal(coin)
                            elif coin in self.candidates:
                                self.log(f"{coin} есть на Bybit - ПОКУПАЕМ!", "ALARM")
                                await self.trigger_signal(coin)
                            else:
                                self.log(f"{coin} нет в candidates - пропускаем", "WARN")
                        self.known_markets = current
                
                now = time.time()
                if now - last_report >= self.log_interval:
                    rl_pct = (self.stats['rate_limited'] / max(1, self.stats['checked'])) * 100
                    
                    not_listed = [c for c in self.candidates if c not in self.known_markets][:5]
                    not_listed_str = ", ".join(not_listed) if not_listed else "все на Upbit"
                    
                    self.log(f"Проверок: {self.total_checked:,} | рынков: {len(self.known_markets)} | ждем: {not_listed_str}", "INFO")
                    
                    await db.save_stats('MARKETS', self.stats.copy())
                    last_report = now
                    self.stats = {'checked': 0, 'errors': 0, 'rate_limited': 0}
                
                elapsed = time.time() - cycle_start
                sleep_time = max(0.1, self.check_interval - elapsed)
                await asyncio.sleep(sleep_time)
        
        self.log("Остановлен", "WARN")
