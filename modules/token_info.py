import asyncio
import aiohttp
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from modules.database import db


class TokenInfoCollector:
    """
    Собирает информацию о токенах:
    - Дата листинга на Bybit
    - Объем торгов
    - Рыночная капитализация
    - Приоритет как кандидата
    """
    
    def __init__(self, config: dict):
        self.config = config
        self.bybit_api = "https://api.bybit.com/v5"
        self.coingecko_api = "https://api.coingecko.com/api/v3"
        
        self.token_cache: Dict[str, dict] = {}
    
    async def get_bybit_listing_date(self, session: aiohttp.ClientSession, symbol: str) -> Optional[datetime]:
        try:
            url = f"{self.bybit_api}/market/kline"
            params = {
                'category': 'spot',
                'symbol': f'{symbol}USDT',
                'interval': 'D',
                'limit': 1000
            }
            
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=10.0)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if data.get('retCode') == 0 and data.get('result', {}).get('list'):
                        candles = data['result']['list']
                        if candles:
                            oldest = candles[-1]
                            timestamp = int(oldest[0]) / 1000
                            return datetime.fromtimestamp(timestamp)
        except:
            pass
        return None
    
    async def get_token_volume(self, session: aiohttp.ClientSession, symbol: str) -> Optional[float]:
        try:
            url = f"{self.bybit_api}/market/tickers"
            params = {
                'category': 'spot',
                'symbol': f'{symbol}USDT'
            }
            
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=5.0)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if data.get('retCode') == 0 and data.get('result', {}).get('list'):
                        ticker = data['result']['list'][0]
                        return float(ticker.get('volume24h', 0))
        except:
            pass
        return None
    
    def calculate_priority(self, listing_date: Optional[datetime], volume: Optional[float]) -> int:
        """
        Рассчитывает приоритет токена как кандидата.
        Выше приоритет = лучший кандидат.
        
        Критерии:
        - Листинг на Bybit < 30 дней назад = +50 очков
        - Листинг на Bybit < 90 дней назад = +30 очков
        - Высокий объем (>$10M) = +20 очков
        - Средний объем ($1M-$10M) = +10 очков
        """
        priority = 0
        
        if listing_date:
            days_since_listing = (datetime.now() - listing_date).days
            
            if days_since_listing <= 30:
                priority += 50
            elif days_since_listing <= 90:
                priority += 30
            elif days_since_listing <= 180:
                priority += 15
        
        if volume:
            if volume >= 10_000_000:
                priority += 20
            elif volume >= 1_000_000:
                priority += 10
            elif volume >= 100_000:
                priority += 5
        
        return priority
    
    async def collect_token_info(self, symbol: str) -> dict:
        if symbol in self.token_cache:
            cache_time = self.token_cache[symbol].get('cached_at')
            if cache_time and (datetime.now() - cache_time).seconds < 3600:
                return self.token_cache[symbol]
        
        async with aiohttp.ClientSession() as session:
            listing_date = await self.get_bybit_listing_date(session, symbol)
            volume = await self.get_token_volume(session, symbol)
            priority = self.calculate_priority(listing_date, volume)
            
            info = {
                'symbol': symbol,
                'bybit_listing_date': listing_date,
                'volume_24h': volume,
                'priority': priority,
                'cached_at': datetime.now()
            }
            
            self.token_cache[symbol] = info
            
            return info
    
    async def collect_all_info(self, symbols: List[str]) -> List[dict]:
        results = []
        
        async with aiohttp.ClientSession() as session:
            for i in range(0, len(symbols), 5):
                chunk = symbols[i:i+5]
                tasks = [self.collect_token_info(sym) for sym in chunk]
                chunk_results = await asyncio.gather(*tasks, return_exceptions=True)
                
                for result in chunk_results:
                    if isinstance(result, dict):
                        results.append(result)
                
                await asyncio.sleep(0.5)
        
        results.sort(key=lambda x: x.get('priority', 0), reverse=True)
        
        return results
    
    def format_listing_age(self, listing_date: Optional[datetime]) -> str:
        if not listing_date:
            return "неизвестно"
        
        days = (datetime.now() - listing_date).days
        
        if days <= 7:
            return f"{days}д (СВЕЖИЙ!)"
        elif days <= 30:
            return f"{days}д (новый)"
        elif days <= 90:
            return f"{days}д"
        else:
            return f"{days}д (старый)"
