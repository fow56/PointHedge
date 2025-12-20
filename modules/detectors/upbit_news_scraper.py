import asyncio
import time
import re
import aiohttp
from typing import List, Callable, Set
from .base_detector import BaseDetector
from modules.database import db


class UpbitNewsScraper(BaseDetector):
    """
    Мониторит внешние источники новостей о листингах Upbit.
    
    Прямой доступ к новостям Upbit заблокирован Cloudflare.
    Используем альтернативные источники:
    - Crypto.news
    - Messari
    - Twitter API (если есть ключи)
    """
    
    def __init__(
        self,
        config: dict,
        candidates: List[str],
        callback: Callable,
        stop_event: asyncio.Event
    ):
        super().__init__(config, candidates, callback, stop_event, "NEWS")
        
        detector_config = config.get('detectors', {}).get('news_scraper', {})
        self.check_interval = detector_config.get('interval', 60.0)
        
        self.sources = [
            {
                'name': 'CryptoNews',
                'url': 'https://crypto.news/tag/upbit/feed/',
                'type': 'rss'
            },
            {
                'name': 'Messari',
                'url': 'https://messari.io/api/v1/exchanges/upbit/news',
                'type': 'api'
            }
        ]
        
        self.listing_keywords = [
            'upbit', 'listing', 'list', 'trade', 'trading', 'krw', 
            '상장', '거래', '신규', 'launch', 'support'
        ]
        
        self.seen_news: Set[str] = set()
        self.stats = {
            'checked': 0,
            'errors': 0,
            'listings_found': 0
        }
        self.total_checked = 0
    
    def extract_symbols(self, text: str) -> List[str]:
        patterns = [
            r'\(([A-Z]{2,10})\)',
            r'([A-Z]{2,10})/KRW',
            r'([A-Z]{2,10})USDT',
            r'\b([A-Z]{3,8})\b'
        ]
        
        exclude = {'KRW', 'USDT', 'BTC', 'ETH', 'THE', 'FOR', 'AND', 'NEW', 'API', 'USD', 'CEO', 'CFO'}
        symbols = set()
        
        for pattern in patterns:
            matches = re.findall(pattern, text.upper())
            for match in matches:
                if 2 <= len(match) <= 10 and match not in exclude:
                    symbols.add(match)
        
        return [s for s in symbols if s in self.candidates]
    
    def is_listing_news(self, text: str) -> bool:
        text_lower = text.lower()
        upbit_mentioned = 'upbit' in text_lower
        listing_keywords = any(kw in text_lower for kw in ['listing', 'list', 'trade', '상장', 'launch'])
        return upbit_mentioned and listing_keywords
    
    async def check_rss(self, session: aiohttp.ClientSession, url: str) -> List[dict]:
        news = []
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=15.0)) as resp:
                self.stats['checked'] += 1
                self.total_checked += 1
                
                if resp.status == 200:
                    text = await resp.text()
                    titles = re.findall(r'<title>([^<]+)</title>', text)
                    links = re.findall(r'<link>([^<]+)</link>', text)
                    
                    for i, title in enumerate(titles[:10]):
                        news_id = f"rss_{hash(title)}"
                        if links and i < len(links):
                            news_id = links[i]
                        news.append({
                            'id': news_id,
                            'title': title,
                            'source': 'RSS'
                        })
        except:
            self.stats['errors'] += 1
        
        return news
    
    async def check_api(self, session: aiohttp.ClientSession, url: str) -> List[dict]:
        news = []
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=15.0)) as resp:
                self.stats['checked'] += 1
                self.total_checked += 1
                
                if resp.status == 200:
                    data = await resp.json()
                    if isinstance(data, list):
                        for item in data[:10]:
                            title = item.get('title', '') or item.get('headline', '')
                            if title:
                                news.append({
                                    'id': str(item.get('id', hash(title))),
                                    'title': title,
                                    'source': 'API'
                                })
        except:
            self.stats['errors'] += 1
        
        return news
    
    async def run(self):
        self.log(f"Запущен | интервал {self.check_interval}с", "OK")
        self.log("Мониторим внешние источники новостей (Upbit API заблокирован)", "WARN")
        
        async with aiohttp.ClientSession() as session:
            for source in self.sources:
                if source['type'] == 'rss':
                    news = await self.check_rss(session, source['url'])
                else:
                    news = await self.check_api(session, source['url'])
                
                for item in news:
                    self.seen_news.add(item['id'])
            
            self.log(f"Загружено {len(self.seen_news)} новостей из внешних источников", "OK")
            
            cycle = 0
            last_report = time.time()
            
            while not self.stop_event.is_set():
                cycle += 1
                
                for source in self.sources:
                    if source['type'] == 'rss':
                        news = await self.check_rss(session, source['url'])
                    else:
                        news = await self.check_api(session, source['url'])
                    
                    for item in news:
                        if item['id'] not in self.seen_news:
                            self.seen_news.add(item['id'])
                            
                            if self.is_listing_news(item['title']):
                                symbols = self.extract_symbols(item['title'])
                                
                                self.log(f"НОВОСТЬ: {item['title'][:50]}...", "ALARM")
                                self.stats['listings_found'] += 1
                                
                                await db.save_news(item['id'], item['title'], True, symbols)
                                
                                for sym in symbols:
                                    self.log(f"КАНДИДАТ В НОВОСТИ: {sym}!", "ALARM")
                                    await db.add_listing(sym, 'NEWS', on_bybit=True)
                                    await self.trigger_signal(sym)
                
                if time.time() - last_report >= 120:
                    self.log(f"Проверок: {self.total_checked} | источников: {len(self.sources)} | листингов: {self.stats['listings_found']}", "INFO")
                    last_report = time.time()
                
                await asyncio.sleep(self.check_interval)
        
        self.log("Остановлен", "WARN")
