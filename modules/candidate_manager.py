import asyncio
import aiohttp
import json
import os
import re
from typing import List, Set, Dict, Tuple
from datetime import datetime
from utils.logger import get_logger

BYBIT_CACHE_FILE = "data/bybit_tokens_cache.json"


class CandidateManager:
    """
    Управление списком кандидатов для мониторинга.
    
    Логика:
    1. Получаем ВСЕ токены с Bybit (USDT пары)
    2. Получаем ВСЕ токены с Upbit (KRW пары)  
    3. Получаем ВСЕ токены с Bithumb (KRW пары)
    4. Применяем фильтры из настроек
    5. Кандидаты = Bybit - Upbit - Bithumb (с учетом фильтров)
    6. Приоритетные токены идут первыми
    7. Записываем результат в файл
    """
    
    def __init__(self, config: dict, settings=None):
        self.config = config
        self.settings = settings
        self.logger = get_logger('CandidateManager')
        
        self.bybit_url = "https://api.bybit.com/v5/market/instruments-info"
        self.bybit_tickers_url = "https://api.bybit.com/v5/market/tickers"
        self.upbit_url = "https://api.upbit.com/v1/market/all"
        self.bithumb_url = "https://api.bithumb.com/public/ticker/ALL_KRW"
        
        filters = config.get('filters', {})
        self.blacklist = filters.get('blacklist_coins', [])
        self.max_candidates = filters.get('max_candidates', 0)
        
        if settings:
            self.priority_list = settings.tokens.priority_list
            self.whitelist = settings.tokens.whitelist
            self.blacklist = settings.tokens.blacklist
            self.max_candidates = settings.tokens.max_candidates
            self.filters = settings.filters
            self.output = settings.output
        else:
            self.priority_list = []
            self.whitelist = []
            self.filters = None
            self.output = None
        
        self.upbit_coins: Set[str] = set()
        self.bithumb_coins: Set[str] = set()
        self.bybit_coins: Dict[str, float] = {}
        self.candidates: List[str] = []
        self.candidate_info: Dict[str, dict] = {}
        self.on_bybit_listing_callback = None
        
    async def get_bybit_coins(self) -> dict:
        """Получить ВСЕ USDT токены с Bybit (СПОТ + ФЬЮЧЕРСЫ) через instruments-info API"""
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/json"
        }
        
        proxy_url = os.environ.get('PROXY_URL')
        if proxy_url and not proxy_url.startswith('http'):
            proxy_url = f"http://{proxy_url}"
        
        all_coins = {}
        
        async def fetch_category(session, category: str) -> dict:
            """Получить все токены для категории (spot или linear)"""
            coins = {}
            cursor = None
            
            while True:
                params = {"category": category, "limit": "1000"}
                if cursor:
                    params["cursor"] = cursor
                
                try:
                    kwargs = {"params": params, "timeout": 15}
                    if proxy_url:
                        kwargs["proxy"] = proxy_url
                    
                    async with session.get(self.bybit_url, **kwargs) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            if data and data.get('retCode') == 0:
                                page_coins = self._parse_instruments_response(data)
                                coins.update(page_coins)
                                cursor = data.get('result', {}).get('nextPageCursor')
                                if not cursor:
                                    break
                            else:
                                break
                        else:
                            break
                except Exception as e:
                    self.logger.warning(f"Ошибка Bybit {category}: {e}")
                    break
            
            return coins
        
        try:
            async with aiohttp.ClientSession(headers=headers) as session:
                spot_coins = await fetch_category(session, "spot")
                futures_coins = await fetch_category(session, "linear")
                
                all_coins.update(spot_coins)
                all_coins.update(futures_coins)
                
                if all_coins:
                    self._save_cache(all_coins)
                    source = "прокси" if proxy_url else "прямое"
                    self.logger.info(f"Bybit ({source}): {len(all_coins)} токенов (спот: {len(spot_coins)}, фьючерсы: {len(futures_coins)})")
                    return all_coins
        except Exception as e:
            self.logger.warning(f"Ошибка получения токенов Bybit: {e}")
        
        cached = self._load_cache()
        if cached:
            self.logger.info(f"Bybit (кэш): {len(cached)} токенов")
            return cached
        
        self.logger.error("Bybit API недоступен и кэш пуст!")
        return {}
    
    def _parse_instruments_response(self, data: dict) -> dict:
        """Парсинг ответа instruments-info API (полный список торговых пар)"""
        coins = {}
        for item in data.get('result', {}).get('list', []):
            symbol = item.get('symbol', '')
            status = item.get('status', '')
            
            if status != 'Trading':
                continue
            
            if not symbol.endswith('USDT'):
                continue
            
            coin = symbol.replace('USDT', '')
            
            if coin in self.blacklist:
                continue
            
            coins[coin] = 0
        return coins
    
    def _parse_bybit_response(self, data: dict) -> dict:
        """Парсинг ответа Bybit tickers API (для объёмов)"""
        coins = {}
        for item in data['result']['list']:
            symbol = item['symbol']
            
            if not symbol.endswith('USDT'):
                continue
            
            coin = symbol.replace('USDT', '')
            
            if coin in self.blacklist:
                continue
            
            try:
                volume = float(item.get('turnover24h', 0))
            except:
                volume = 0
            
            coins[coin] = volume
        return coins
    
    def _save_cache(self, coins: dict):
        """Сохранить список токенов в кэш"""
        try:
            os.makedirs(os.path.dirname(BYBIT_CACHE_FILE), exist_ok=True)
            with open(BYBIT_CACHE_FILE, 'w') as f:
                json.dump({
                    'updated': datetime.now().isoformat(),
                    'coins': coins
                }, f)
        except Exception as e:
            self.logger.warning(f"Не удалось сохранить кэш: {e}")
    
    def _load_cache(self) -> dict:
        """Загрузить список токенов из кэша"""
        try:
            if os.path.exists(BYBIT_CACHE_FILE):
                with open(BYBIT_CACHE_FILE, 'r') as f:
                    data = json.load(f)
                    return data.get('coins', {})
        except:
            pass
        return {}
    
    async def get_upbit_coins(self) -> Set[str]:
        """Получить все KRW токены с Upbit"""
        async with aiohttp.ClientSession() as session:
            try:
                async with session.get(self.upbit_url, timeout=10) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        coins = set()
                        
                        for item in data:
                            market = item['market']
                            if market.startswith('KRW-'):
                                coin = market.split('-')[1]
                                coins.add(coin)
                        
                        self.logger.info(f"Upbit: {len(coins)} KRW токенов")
                        return coins
                        
            except Exception as e:
                self.logger.error(f"Ошибка Upbit: {e}")
                return set()
    
    async def get_bithumb_coins(self) -> Set[str]:
        """Получить все KRW токены с Bithumb"""
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        }
        
        proxy = os.environ.get('BITHUMB_PROXY_URL') or os.environ.get('PROXY_URL')
        
        async with aiohttp.ClientSession() as session:
            try:
                async with session.get(self.bithumb_url, timeout=10, headers=headers, proxy=proxy) as resp:
                    if resp.status != 200:
                        self.logger.warning(f"Bithumb HTTP {resp.status} - IP заблокирован или Cloudflare")
                        return set()
                    
                    data = await resp.json()
                    
                    if data.get('status') != '0000':
                        self.logger.error(f"Bithumb API ошибка: {data.get('status')}")
                        return set()
                    
                    coins = set()
                    tickers = data.get('data', {})
                    
                    for key in tickers.keys():
                        if key != 'date' and isinstance(tickers[key], dict):
                            coins.add(key.upper())
                    
                    self.logger.info(f"Bithumb: {len(coins)} KRW токенов")
                    return coins
                        
            except Exception as e:
                self.logger.error(f"Ошибка Bithumb: {e}")
                return set()
    
    def apply_filters(self, coin: str, volume: float) -> Tuple[bool, str]:
        """Применить фильтры к токену. Возвращает (прошел, причина)"""
        if not self.filters:
            return True, "OK"
        
        if self.filters.volume.enabled:
            if self.filters.volume.min_24h_usdt > 0 and volume < self.filters.volume.min_24h_usdt:
                return False, f"volume < {self.filters.volume.min_24h_usdt}"
            if self.filters.volume.max_24h_usdt > 0 and volume > self.filters.volume.max_24h_usdt:
                return False, f"volume > {self.filters.volume.max_24h_usdt}"
        
        if self.filters.name_patterns.enabled:
            if self.filters.name_patterns.include:
                matched = False
                for pattern in self.filters.name_patterns.include:
                    if re.match(pattern, coin):
                        matched = True
                        break
                if not matched:
                    return False, "name pattern not matched"
            
            for pattern in self.filters.name_patterns.exclude:
                if re.match(pattern, coin):
                    return False, f"excluded by pattern {pattern}"
        
        return True, "OK"
    
    def save_candidates_to_file(self):
        """Записать список кандидатов в файл"""
        if not self.output:
            return
        
        filename = self.output.candidates_file
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        lines = [
            "=" * 60,
            f"POINT HEDGE SNIPER - КАНДИДАТЫ",
            f"Обновлено: {now}",
            "=" * 60,
            "",
            f"Всего кандидатов: {len(self.candidates)}",
            f"Приоритетных: {len([c for c in self.candidates if c in self.priority_list])}",
            "",
            "-" * 60,
            "ПРИОРИТЕТНЫЕ ТОКЕНЫ (проверяются первыми):",
            "-" * 60,
        ]
        
        priority_found = [c for c in self.candidates if c in self.priority_list]
        if priority_found:
            for coin in priority_found:
                info = self.candidate_info.get(coin, {})
                status = info.get('status', 'BOTH')
                volume = info.get('volume', 0)
                lines.append(f"  * {coin:10} | {status:10} | vol: ${volume:,.0f}")
        else:
            lines.append("  (нет)")
        
        lines.extend([
            "",
            "-" * 60,
            "ОСТАЛЬНЫЕ КАНДИДАТЫ:",
            "-" * 60,
        ])
        
        regular = [c for c in self.candidates if c not in self.priority_list]
        for coin in regular:
            info = self.candidate_info.get(coin, {})
            status = info.get('status', 'BOTH')
            volume = info.get('volume', 0)
            lines.append(f"  {coin:10} | {status:10} | vol: ${volume:,.0f}")
        
        lines.extend([
            "",
            "-" * 60,
            "ЛЕГЕНДА:",
            "  BOTH    = нет ни на Upbit ни на Bithumb (ждем листинг на любой)",
            "  UPBIT   = есть на Bithumb, ждем листинг на Upbit",
            "  BITHUMB = есть на Upbit, ждем листинг на Bithumb",
            "-" * 60,
        ])
        
        with open(filename, 'w', encoding='utf-8') as f:
            f.write('\n'.join(lines))
        
        self.logger.info(f"Список кандидатов записан в {filename}")
    
    async def get_candidates(self) -> List[str]:
        """
        Получить список кандидатов для мониторинга.
        
        Кандидат = токен на Bybit, которого НЕТ на Upbit И/ИЛИ НЕТ на Bithumb
        """
        self.logger.info("=" * 50)
        self.logger.info("Получаем списки токенов со всех бирж...")
        
        self.bybit_coins, self.upbit_coins, self.bithumb_coins = await asyncio.gather(
            self.get_bybit_coins(),
            self.get_upbit_coins(),
            self.get_bithumb_coins()
        )
        
        if not self.bybit_coins:
            self.logger.error("Не удалось получить токены Bybit!")
            return []
        
        # Защита от None
        if self.upbit_coins is None:
            self.upbit_coins = set()
        if self.bithumb_coins is None:
            self.bithumb_coins = set()
        
        candidates_for_upbit = []
        candidates_for_bithumb = []
        candidates_both = []
        
        for coin, volume in self.bybit_coins.items():
            if coin in self.blacklist:
                continue
            
            if self.whitelist and coin not in self.whitelist:
                continue
            
            passed, reason = self.apply_filters(coin, volume)
            if not passed:
                continue
            
            on_upbit = coin in self.upbit_coins
            on_bithumb = coin in self.bithumb_coins
            
            info = {'volume': volume, 'on_upbit': on_upbit, 'on_bithumb': on_bithumb}
            
            if not on_upbit and not on_bithumb:
                info['status'] = 'BOTH'
                candidates_both.append((coin, volume, 'BOTH'))
            elif not on_upbit and on_bithumb:
                info['status'] = 'UPBIT'
                candidates_for_upbit.append((coin, volume, 'UPBIT'))
            elif on_upbit and not on_bithumb:
                info['status'] = 'BITHUMB'
                candidates_for_bithumb.append((coin, volume, 'BITHUMB'))
            
            if not on_upbit or not on_bithumb:
                self.candidate_info[coin] = info
        
        all_candidates = candidates_both + candidates_for_upbit + candidates_for_bithumb
        all_candidates.sort(key=lambda x: x[1], reverse=True)
        
        priority_candidates = []
        regular_candidates = []
        
        for coin, volume, status in all_candidates:
            if coin in self.priority_list:
                priority_candidates.append(coin)
            else:
                regular_candidates.append(coin)
        
        final_list = priority_candidates + regular_candidates
        
        if self.max_candidates > 0:
            self.candidates = final_list[:self.max_candidates]
        else:
            self.candidates = final_list
        
        self.logger.info("=" * 50)
        self.logger.info(f"BYBIT:   {len(self.bybit_coins)} токенов (всего)")
        self.logger.info(f"UPBIT:   {len(self.upbit_coins)} токенов (уже торгуются)")
        self.logger.info(f"BITHUMB: {len(self.bithumb_coins)} токенов (уже торгуются)")
        self.logger.info("-" * 50)
        self.logger.info(f"Нет ни на одной: {len(candidates_both)}")
        self.logger.info(f"Только на Bithumb (ждем Upbit): {len(candidates_for_upbit)}")
        self.logger.info(f"Только на Upbit (ждем Bithumb): {len(candidates_for_bithumb)}")
        self.logger.info("-" * 50)
        self.logger.info(f"Приоритетных: {len(priority_candidates)}")
        self.logger.info(f"ИТОГО КАНДИДАТОВ: {len(self.candidates)}")
        self.logger.info("=" * 50)
        
        if self.candidates:
            self.logger.info(f"ТОП-10: {', '.join(self.candidates[:10])}")
        
        self.save_candidates_to_file()
        
        return self.candidates
    
    def is_on_upbit(self, symbol: str) -> bool:
        return symbol.upper() in self.upbit_coins
    
    def is_on_bithumb(self, symbol: str) -> bool:
        return symbol.upper() in self.bithumb_coins
    
    def is_candidate(self, symbol: str) -> bool:
        return symbol.upper() in self.candidates
    
    def is_on_bybit(self, symbol: str) -> bool:
        return symbol.upper() in self.bybit_coins
    
    def can_trade(self, symbol: str) -> tuple:
        sym = symbol.upper()
        
        if sym not in self.bybit_coins:
            return False, "НЕТ на Bybit - нельзя торговать"
        
        return True, "OK"
    
    async def refresh_lists(self) -> tuple:
        """Обновить списки токенов и вернуть новые листинги"""
        new_upbit = await self.get_upbit_coins()
        new_bithumb = await self.get_bithumb_coins()
        
        new_upbit_listings = set()
        new_bithumb_listings = set()
        
        if new_upbit:
            new_upbit_listings = new_upbit - self.upbit_coins
            if new_upbit_listings:
                self.logger.warning(f"НОВЫЕ ЛИСТИНГИ UPBIT: {new_upbit_listings}")
            self.upbit_coins = new_upbit
        
        if new_bithumb:
            new_bithumb_listings = new_bithumb - self.bithumb_coins
            if new_bithumb_listings:
                self.logger.warning(f"НОВЫЕ ЛИСТИНГИ BITHUMB: {new_bithumb_listings}")
            self.bithumb_coins = new_bithumb
        
        return new_upbit_listings, new_bithumb_listings
    
    async def refresh_bybit_coins(self) -> set:
        """Обновить список токенов Bybit и вернуть новые"""
        old_coins = set(self.bybit_coins.keys())
        new_coins_dict = await self.get_bybit_coins()
        
        if new_coins_dict:
            new_coins = set(new_coins_dict.keys())
            new_listings = new_coins - old_coins
            
            self.bybit_coins = new_coins_dict
            return new_listings
        
        return set()
    
    async def periodic_bybit_refresh(self, interval_seconds: int = 30):
        """Периодически обновлять список Bybit токенов (параллельно с детекторами)"""
        self.logger.info(f"Обновление списка Bybit каждые {interval_seconds} сек")
        
        while True:
            await asyncio.sleep(interval_seconds)
            try:
                new_tokens = await self.refresh_bybit_coins()
                if new_tokens:
                    if self.on_bybit_listing_callback:
                        for token in new_tokens:
                            try:
                                await self.on_bybit_listing_callback(token)
                            except Exception as e:
                                self.logger.error(f"Ошибка колбэка: {e}")
            except Exception as e:
                self.logger.error(f"Ошибка обновления Bybit: {e}")
