import asyncio
import time
from collections import defaultdict, deque
from typing import Dict, List, Tuple, Optional
from pybit.unified_trading import HTTP
from utils.logger import get_logger
from utils.helpers import calculate_1min_pump


class MarketDataEngine:
    def __init__(self, config: dict):
        self.config = config
        self.logger = get_logger('MarketDataEngine')
        
        self.price_history_seconds = config['market_data']['price_history_minutes'] * 60
        self.update_interval = config['market_data']['update_interval']
        
        self.price_cache: Dict[str, deque] = defaultdict(
            lambda: deque(maxlen=1000)
        )
        
        self.volume_cache: Dict[str, float] = {}
        
        self.tracked_symbols = set(config['market_data']['symbols_to_track'])
        
        bybit_config = config['bybit']
        self.client = HTTP(
            testnet=bybit_config.get('testnet', True),
            api_key=bybit_config.get('api_key'),
            api_secret=bybit_config.get('api_secret')
        )
        
    async def start(self):
        self.logger.info("MarketDataEngine initialized")
        await self._initial_cache_load()
    
    async def stop(self):
        self.logger.info("MarketDataEngine stopped")
    
    async def add_symbol_with_history(self, symbol: str):
        if symbol not in self.tracked_symbols:
            self.tracked_symbols.add(symbol)
            self.logger.info(f"Added {symbol} to tracking list, fetching history...")
            await self._load_historical_data(symbol)
    
    def add_symbol(self, symbol: str):
        if symbol not in self.tracked_symbols:
            self.tracked_symbols.add(symbol)
            self.logger.info(f"Added {symbol} to tracking list")
    
    async def _load_historical_data(self, symbol: str):
        try:
            response = self.client.get_kline(
                category="spot",
                symbol=symbol,
                interval="1",
                limit=60
            )
            
            if response['retCode'] == 0 and response['result']['list']:
                klines = response['result']['list']
                
                current_time = time.time()
                
                for kline in reversed(klines):
                    timestamp = int(kline[0]) / 1000
                    close_price = float(kline[4])
                    
                    self.price_cache[symbol].append((timestamp, close_price))
                
                self.logger.info(f"Loaded {len(klines)} historical candles for {symbol}")
                
        except Exception as e:
            self.logger.error(f"Error loading historical data for {symbol}: {e}")
    
    async def _initial_cache_load(self):
        self.logger.info("Loading initial market data cache...")
        for symbol in list(self.tracked_symbols):
            await self._update_symbol_data(symbol)
    
    async def _update_symbol_data(self, symbol: str):
        try:
            response = self.client.get_tickers(category="spot", symbol=symbol)
            
            if response['retCode'] == 0 and response['result']['list']:
                ticker = response['result']['list'][0]
                price = float(ticker['lastPrice'])
                volume = float(ticker.get('volume24h', 0))
                
                timestamp = time.time()
                self.price_cache[symbol].append((timestamp, price))
                self.volume_cache[symbol] = volume
                
        except Exception as e:
            self.logger.error(f"Error updating {symbol}: {e}")
    
    async def run(self):
        self.logger.info("Starting continuous market data updates...")
        
        while True:
            try:
                for symbol in list(self.tracked_symbols):
                    await self._update_symbol_data(symbol)
                
                await asyncio.sleep(self.update_interval)
                
            except asyncio.CancelledError:
                self.logger.info("Market data engine task cancelled")
                break
            except Exception as e:
                self.logger.error(f"Error in market data loop: {e}")
                await asyncio.sleep(self.update_interval)
    
    def get_current_price(self, symbol: str) -> Optional[float]:
        if symbol in self.price_cache and self.price_cache[symbol]:
            return self.price_cache[symbol][-1][1]
        return None
    
    def get_24h_volume(self, symbol: str) -> float:
        return self.volume_cache.get(symbol, 0.0)
    
    def get_1min_pump(self, symbol: str) -> float:
        if symbol not in self.price_cache:
            return 0.0
        
        prices = list(self.price_cache[symbol])
        return calculate_1min_pump(prices)
    
    def get_price_history(self, symbol: str, seconds: int = None) -> List[Tuple[float, float]]:
        if symbol not in self.price_cache:
            return []
        
        if seconds is None:
            return list(self.price_cache[symbol])
        
        current_time = time.time()
        cutoff_time = current_time - seconds
        
        return [(t, p) for t, p in self.price_cache[symbol] if t >= cutoff_time]
    
    def check_volatility(self, symbol: str) -> Tuple[bool, float]:
        pump = self.get_1min_pump(symbol)
        max_threshold = self.config['risk']['max_pump_threshold']
        
        is_safe = pump <= max_threshold
        
        return is_safe, pump
    
    def check_volume(self, symbol: str) -> Tuple[bool, float]:
        volume = self.get_24h_volume(symbol)
        min_volume = self.config['risk']['min_volume_usdt']
        
        is_sufficient = volume >= min_volume
        
        return is_sufficient, volume
