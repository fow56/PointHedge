import asyncio
import aiohttp
from typing import Set, List, Optional
from utils.logger import get_logger
from utils.helpers import is_valid_listing


class UpbitScanner:
    def __init__(self, config: dict):
        self.config = config
        self.base_url = config['upbit']['base_url']
        self.polling_interval = config['upbit']['polling_interval']
        self.known_markets: Set[str] = set()
        self.blacklist = config['filters']['blacklist_coins']
        self.logger = get_logger('UpbitScanner')
        self.session: Optional[aiohttp.ClientSession] = None
        
    async def start(self):
        self.session = aiohttp.ClientSession()
        self.logger.info("UpbitScanner initialized")
        
        await self._initialize_known_markets()
        
    async def stop(self):
        if self.session:
            await self.session.close()
            self.logger.info("UpbitScanner stopped")
    
    async def _initialize_known_markets(self):
        try:
            markets = await self._fetch_all_markets()
            krw_markets = [m for m in markets if m.startswith('KRW-')]
            self.known_markets = set(krw_markets)
            self.logger.info(f"Initialized with {len(self.known_markets)} known KRW markets")
        except Exception as e:
            self.logger.error(f"Failed to initialize markets: {e}")
    
    async def _fetch_all_markets(self) -> List[str]:
        url = f"{self.base_url}/market/all"
        params = {'isDetails': 'false'}
        
        try:
            async with self.session.get(url, params=params) as response:
                if response.status == 200:
                    data = await response.json()
                    return [item['market'] for item in data]
                else:
                    self.logger.error(f"Failed to fetch markets: HTTP {response.status}")
                    return []
        except Exception as e:
            self.logger.error(f"Error fetching markets: {e}")
            return []
    
    async def scan_for_new_listings(self) -> List[str]:
        try:
            current_markets = await self._fetch_all_markets()
            krw_markets = set([m for m in current_markets if m.startswith('KRW-')])
            
            new_listings = krw_markets - self.known_markets
            
            if new_listings:
                valid_listings = []
                for listing in new_listings:
                    if is_valid_listing(listing, self.blacklist):
                        valid_listings.append(listing)
                        self.logger.info(f"🚨 NEW LISTING DETECTED: {listing}")
                    else:
                        self.logger.warning(f"Listing {listing} filtered out (blacklist)")
                
                self.known_markets = krw_markets
                return valid_listings
            
            return []
            
        except Exception as e:
            self.logger.error(f"Error scanning for new listings: {e}")
            return []
    
    async def run(self, signal_callback):
        self.logger.info("Starting continuous market scanning...")
        
        while True:
            try:
                new_listings = await self.scan_for_new_listings()
                
                for listing in new_listings:
                    asyncio.create_task(signal_callback(listing))
                
                await asyncio.sleep(self.polling_interval)
                
            except asyncio.CancelledError:
                self.logger.info("Scanner task cancelled")
                break
            except Exception as e:
                self.logger.error(f"Error in scanner loop: {e}")
                await asyncio.sleep(self.polling_interval)
