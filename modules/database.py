import os
from datetime import datetime
from typing import Optional, List, Dict
import asyncpg

class Database:
    def __init__(self):
        self.pool: Optional[asyncpg.Pool] = None
        self.db_url = os.environ.get('DATABASE_URL')
    
    async def connect(self):
        if not self.db_url:
            print("[DB] DATABASE_URL не найден!")
            return False
        
        try:
            self.pool = await asyncpg.create_pool(self.db_url, min_size=2, max_size=10)
            await self._create_tables()
            print("[DB] Подключено к PostgreSQL")
            return True
        except Exception as e:
            print(f"[DB] Ошибка подключения: {e}")
            return False
    
    async def _create_tables(self):
        async with self.pool.acquire() as conn:
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS listings (
                    id SERIAL PRIMARY KEY,
                    symbol VARCHAR(20) NOT NULL,
                    detected_at TIMESTAMP DEFAULT NOW(),
                    detector VARCHAR(20) NOT NULL,
                    on_bybit BOOLEAN DEFAULT FALSE,
                    bought BOOLEAN DEFAULT FALSE,
                    buy_price DECIMAL(20, 8),
                    sell_price DECIMAL(20, 8),
                    profit_pct DECIMAL(10, 4),
                    notes TEXT
                )
            ''')
            
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS scan_stats (
                    id SERIAL PRIMARY KEY,
                    timestamp TIMESTAMP DEFAULT NOW(),
                    detector VARCHAR(20) NOT NULL,
                    total_checked INTEGER DEFAULT 0,
                    rate_limited INTEGER DEFAULT 0,
                    blocked INTEGER DEFAULT 0,
                    errors INTEGER DEFAULT 0,
                    found INTEGER DEFAULT 0
                )
            ''')
            
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS known_tokens (
                    id SERIAL PRIMARY KEY,
                    symbol VARCHAR(20) UNIQUE NOT NULL,
                    exchange VARCHAR(20) NOT NULL,
                    first_seen TIMESTAMP DEFAULT NOW(),
                    has_logo BOOLEAN DEFAULT FALSE,
                    has_orderbook BOOLEAN DEFAULT FALSE
                )
            ''')
            
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS token_info (
                    id SERIAL PRIMARY KEY,
                    symbol VARCHAR(20) UNIQUE NOT NULL,
                    bybit_listing_date TIMESTAMP,
                    volume_24h DECIMAL(30, 2),
                    priority INTEGER DEFAULT 0,
                    is_candidate BOOLEAN DEFAULT FALSE,
                    updated_at TIMESTAMP DEFAULT NOW()
                )
            ''')
            
            await conn.execute('''
                CREATE TABLE IF NOT EXISTS news (
                    id SERIAL PRIMARY KEY,
                    news_id VARCHAR(100) UNIQUE NOT NULL,
                    title TEXT NOT NULL,
                    is_listing BOOLEAN DEFAULT FALSE,
                    symbols TEXT[],
                    detected_at TIMESTAMP DEFAULT NOW()
                )
            ''')
    
    async def add_listing(self, symbol: str, detector: str, on_bybit: bool = False) -> int:
        if not self.pool:
            return -1
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow('''
                INSERT INTO listings (symbol, detector, on_bybit)
                VALUES ($1, $2, $3)
                RETURNING id
            ''', symbol, detector, on_bybit)
            return row['id']
    
    async def save_stats(self, detector: str, stats: Dict):
        if not self.pool:
            return
        async with self.pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO scan_stats (detector, total_checked, rate_limited, blocked, errors, found)
                VALUES ($1, $2, $3, $4, $5, $6)
            ''', detector, 
                stats.get('checked', 0),
                stats.get('rate_limited', 0),
                stats.get('blocked', 0),
                stats.get('errors', 0),
                stats.get('found', 0)
            )
    
    async def add_known_token(self, symbol: str, exchange: str, has_logo: bool = False, has_orderbook: bool = False):
        if not self.pool:
            return
        async with self.pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO known_tokens (symbol, exchange, has_logo, has_orderbook)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (symbol) DO UPDATE SET
                    has_logo = COALESCE(EXCLUDED.has_logo, known_tokens.has_logo),
                    has_orderbook = COALESCE(EXCLUDED.has_orderbook, known_tokens.has_orderbook)
            ''', symbol, exchange, has_logo, has_orderbook)
    
    async def save_token_info(self, symbol: str, bybit_date: Optional[datetime], volume: Optional[float], priority: int, is_candidate: bool):
        if not self.pool:
            return
        async with self.pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO token_info (symbol, bybit_listing_date, volume_24h, priority, is_candidate, updated_at)
                VALUES ($1, $2, $3, $4, $5, NOW())
                ON CONFLICT (symbol) DO UPDATE SET
                    bybit_listing_date = COALESCE(EXCLUDED.bybit_listing_date, token_info.bybit_listing_date),
                    volume_24h = EXCLUDED.volume_24h,
                    priority = EXCLUDED.priority,
                    is_candidate = EXCLUDED.is_candidate,
                    updated_at = NOW()
            ''', symbol, bybit_date, volume, priority, is_candidate)
    
    async def get_top_candidates(self, limit: int = 50) -> List[Dict]:
        if not self.pool:
            return []
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('''
                SELECT symbol, bybit_listing_date, volume_24h, priority
                FROM token_info
                WHERE is_candidate = TRUE
                ORDER BY priority DESC
                LIMIT $1
            ''', limit)
            return [dict(row) for row in rows]
    
    async def save_news(self, news_id: str, title: str, is_listing: bool, symbols: List[str]):
        if not self.pool:
            return
        async with self.pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO news (news_id, title, is_listing, symbols)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (news_id) DO NOTHING
            ''', news_id, title, is_listing, symbols)
    
    async def get_known_upbit_tokens(self) -> set:
        if not self.pool:
            return set()
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('''
                SELECT symbol FROM known_tokens WHERE exchange = 'upbit'
            ''')
            return {row['symbol'] for row in rows}
    
    async def get_total_stats(self) -> Dict:
        if not self.pool:
            return {}
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow('''
                SELECT 
                    SUM(total_checked) as total_checked,
                    SUM(rate_limited) as rate_limited,
                    SUM(blocked) as blocked,
                    SUM(errors) as errors,
                    SUM(found) as found,
                    COUNT(*) as scan_count
                FROM scan_stats
            ''')
            return dict(row) if row else {}
    
    async def get_listings(self, limit: int = 10) -> List[Dict]:
        if not self.pool:
            return []
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('''
                SELECT * FROM listings ORDER BY detected_at DESC LIMIT $1
            ''', limit)
            return [dict(row) for row in rows]
    
    async def close(self):
        if self.pool:
            await self.pool.close()


db = Database()
