import asyncio
import aiohttp
import asyncpg
import os
from typing import Dict, List, Optional
from datetime import datetime
from dataclasses import dataclass, field
from utils.logger import get_logger


@dataclass
class SimulatedTrade:
    """Симулированная сделка"""
    id: Optional[int] = None
    symbol: str = ""
    entry_price: float = 0.0
    entry_time: Optional[datetime] = None
    quantity: float = 0.0
    position_size_usdt: float = 0.0
    source: str = ""
    exchange: str = "BYBIT"
    position_type: str = "SPOT"
    leverage: int = 1
    
    exit_price: Optional[float] = None
    exit_time: Optional[datetime] = None
    exit_reason: Optional[str] = None
    pnl_percent: float = 0.0
    pnl_usdt: float = 0.0
    peak_price: float = 0.0
    status: str = "OPEN"


class SimulationEngine:
    """
    Симулятор торговли с сохранением в PostgreSQL.
    
    - Баланс сохраняется между запусками
    - Вся история сделок в базе данных
    - Настройки берутся из settings.yaml
    """
    
    def __init__(self, config: dict, settings=None, telegram=None, signal_coordinator=None):
        self.config = config
        self.settings = settings
        self.telegram = telegram
        self.signal_coordinator = signal_coordinator
        self.logger = get_logger('Simulation')
        
        mode_config = config.get('mode', {})
        sim_config = mode_config.get('simulation', {})
        self.initial_balance = float(sim_config.get('initial_balance', 1000))
        self.log_file = sim_config.get('log_file', 'simulation_results.txt')
        self.telegram_notify = sim_config.get('telegram_notify', True)
        
        execution = config.get('execution', {})
        self.prefer_futures = execution.get('prefer_futures', True)
        self.leverage = int(execution.get('leverage', 2))
        
        risk = config.get('risk', {})
        
        stop_loss = risk.get('stop_loss', {})
        self.stop_loss_pct = float(stop_loss.get('percent', -5.0))
        self.stop_loss_enabled = stop_loss.get('enabled', True)
        
        trailing = risk.get('trailing_stop', {})
        self.trailing_activation = float(trailing.get('activation_percent', 3.0))
        self.trailing_callback = float(trailing.get('callback_percent', 2.0))
        self.trailing_enabled = trailing.get('enabled', True)
        
        
        self.balance = self.initial_balance
        self.total_pnl = 0.0
        self.winning_trades = 0
        self.losing_trades = 0
        self.total_trades = 0
        
        self.open_trades: Dict[str, SimulatedTrade] = {}
        self._price_cache: Dict[str, float] = {}
        self._monitor_task: Optional[asyncio.Task] = None
        
        self.db_pool: Optional[asyncpg.Pool] = None
        self.db_url = os.environ.get('DATABASE_URL')
    
    async def _init_db(self):
        """Инициализация подключения к БД"""
        if not self.db_url:
            self.logger.warning("DATABASE_URL не найден, работаем без БД")
            return False
        
        try:
            self.db_pool = await asyncpg.create_pool(self.db_url, min_size=1, max_size=5)
            self.logger.info("Подключение к PostgreSQL установлено")
            return True
        except Exception as e:
            self.logger.error(f"Ошибка подключения к БД: {e}")
            return False
    
    async def _load_state(self):
        """Загрузить состояние из БД"""
        if not self.db_pool:
            return
        
        try:
            async with self.db_pool.acquire() as conn:
                row = await conn.fetchrow("SELECT * FROM simulation_account LIMIT 1")
                
                if row:
                    self.initial_balance = float(row['initial_balance'])
                    self.balance = float(row['current_balance'])
                    self.total_pnl = float(row['total_pnl'])
                    self.total_trades = int(row['total_trades'])
                    self.winning_trades = int(row['winning_trades'])
                    self.losing_trades = int(row['losing_trades'])
                    
                    self.logger.info(f"Загружено из БД: баланс ${self.balance:.2f}, сделок {self.total_trades}")
                else:
                    await conn.execute("""
                        INSERT INTO simulation_account (initial_balance, current_balance)
                        VALUES ($1, $2)
                    """, self.initial_balance, self.initial_balance)
                    self.balance = self.initial_balance
                
                open_rows = await conn.fetch("""
                    SELECT * FROM simulation_trades WHERE status = 'OPEN'
                """)
                
                for row in open_rows:
                    trade = SimulatedTrade(
                        id=row['id'],
                        symbol=row['symbol'],
                        entry_price=float(row['entry_price']),
                        entry_time=row['entry_time'],
                        quantity=float(row['quantity']),
                        position_size_usdt=float(row['position_size_usdt']),
                        source=row['source'] or '',
                        exchange=row['exchange'] or 'BYBIT',
                        peak_price=float(row['peak_price'] or row['entry_price']),
                        status='OPEN'
                    )
                    self.open_trades[trade.symbol] = trade
                
                if self.open_trades:
                    self.logger.info(f"Загружено открытых позиций: {len(self.open_trades)}")
                    
        except Exception as e:
            self.logger.error(f"Ошибка загрузки из БД: {e}")
    
    async def _save_account(self):
        """Сохранить состояние аккаунта"""
        if not self.db_pool:
            return
        
        try:
            async with self.db_pool.acquire() as conn:
                await conn.execute("""
                    UPDATE simulation_account SET
                        current_balance = $1,
                        total_pnl = $2,
                        total_trades = $3,
                        winning_trades = $4,
                        losing_trades = $5,
                        updated_at = NOW()
                """, self.balance, self.total_pnl, self.total_trades,
                self.winning_trades, self.losing_trades)
        except Exception as e:
            self.logger.error(f"Ошибка сохранения аккаунта: {e}")
    
    async def start(self):
        """Запуск симулятора"""
        await self._init_db()
        await self._load_state()
        
        print("\n" + "=" * 70)
        print("          РЕЖИМ СИМУЛЯЦИИ - ВИРТУАЛЬНАЯ ТОРГОВЛЯ")
        print("=" * 70)
        print(f"\n НАСТРОЙКИ ИЗ settings.yaml:")
        print(f" ─────────────────────────────────────────")
        print(f" Начальный депозит:    ${self.initial_balance:.2f}")
        print(f" Текущий баланс:       ${self.balance:.2f}")
        print(f" Размер позиции:       ВЕСЬ БАЛАНС")
        
        if self.prefer_futures:
            print(f" Тип позиции:          FUTURES {self.leverage}x")
        else:
            print(f" Тип позиции:          SPOT")
        
        print(f" ─────────────────────────────────────────")
        print(f" Stop-Loss:            {self.stop_loss_pct}% {'✓' if self.stop_loss_enabled else '✗'}")
        print(f" Trailing Stop:        +{self.trailing_activation}% / -{self.trailing_callback}% {'✓' if self.trailing_enabled else '✗'}")
        print(f" ─────────────────────────────────────────")
        
        if self.total_trades > 0:
            wr = (self.winning_trades / self.total_trades) * 100
            print(f" Всего сделок:         {self.total_trades}")
            print(f" Win Rate:             {wr:.1f}%")
            print(f" Общий P&L:            ${self.total_pnl:+.2f}")
        
        if self.open_trades:
            print(f" Открытых позиций:     {len(self.open_trades)}")
            for sym in self.open_trades:
                print(f"   - {sym}")
        
        print("=" * 70)
        print(" Сделки сохраняются в PostgreSQL!")
        print(" Бот торгует на ВИРТУАЛЬНЫЕ деньги")
        print("=" * 70 + "\n")
        
        self._monitor_task = asyncio.create_task(self._monitor_loop())
    
    async def stop(self):
        """Остановка симулятора"""
        if self._monitor_task:
            self._monitor_task.cancel()
        
        await self._save_account()
        self._save_results()
        
        if self.db_pool:
            await self.db_pool.close()
        
        self.logger.info("Симулятор остановлен, данные сохранены")
    
    async def simulate_buy(self, symbol: str, source: str, exchange: str = "BYBIT") -> Optional[SimulatedTrade]:
        """Симулировать покупку на весь баланс с плечом"""
        if self.open_trades:
            self.logger.warning(f"[SIM] Уже есть открытая позиция, пропускаем {symbol}")
            return None
        
        if self.balance <= 0:
            self.logger.warning(f"[SIM] Нет средств для покупки")
            return None
        
        price = await self._get_price(symbol)
        if not price:
            self.logger.warning(f"[SIM] {symbol} НЕТ НА BYBIT - пропускаем")
            if self.telegram and self.telegram_notify:
                await self._send_telegram(
                    f"⚠️ <b>{symbol}</b> появился на бирже\n"
                    f"Но на Bybit его НЕТ - пропускаем"
                )
            return None
        
        margin = self.balance
        
        if self.prefer_futures:
            position_type = "FUTURES"
            leverage = self.leverage
            position_size = margin * leverage
        else:
            position_type = "SPOT"
            leverage = 1
            position_size = margin
        
        quantity = position_size / price
        
        trade = SimulatedTrade(
            symbol=symbol,
            entry_price=price,
            entry_time=datetime.now(),
            quantity=quantity,
            position_size_usdt=margin,
            source=source,
            exchange=exchange,
            position_type=position_type,
            leverage=leverage,
            peak_price=price
        )
        
        if self.db_pool:
            try:
                async with self.db_pool.acquire() as conn:
                    row = await conn.fetchrow("""
                        INSERT INTO simulation_trades 
                        (symbol, source, exchange, entry_price, quantity, position_size_usdt, peak_price, status)
                        VALUES ($1, $2, $3, $4, $5, $6, $7, 'OPEN')
                        RETURNING id
                    """, symbol, source, exchange, price, quantity, margin, price)
                    trade.id = row['id']
            except Exception as e:
                self.logger.error(f"Ошибка записи в БД: {e}")
        
        self.open_trades[symbol] = trade
        
        if self.signal_coordinator:
            self.signal_coordinator.set_position_status(True, symbol)
        
        self.logger.info("=" * 60)
        self.logger.info(f"[SIM] 🔵 ВИРТУАЛЬНАЯ ПОКУПКА: {symbol}")
        self.logger.info(f"[SIM] Тип: {position_type} {leverage}x")
        self.logger.info(f"[SIM] Цена входа: ${price:.6f}")
        self.logger.info(f"[SIM] Маржа: ${margin:.2f} → Позиция: ${position_size:.2f}")
        self.logger.info(f"[SIM] Количество: {quantity:.4f} {symbol}")
        self.logger.info(f"[SIM] Источник: {source}")
        self.logger.info("=" * 60)
        
        if self.telegram and self.telegram_notify:
            await self._send_telegram(
                f"🔵 <b>[СИМУЛЯЦИЯ] ПОКУПКА</b>\n\n"
                f"Токен: <b>{symbol}</b>\n"
                f"Тип: {position_type} {leverage}x\n"
                f"Цена: ${price:.6f}\n"
                f"Маржа: ${margin:.2f}\n"
                f"Позиция: ${position_size:.2f}\n"
                f"Источник: {source}\n"
                f"Время: {datetime.now().strftime('%H:%M:%S')}"
            )
        
        self._save_results()
        return trade
    
    async def simulate_sell(self, symbol: str, reason: str) -> bool:
        """Симулировать продажу"""
        if symbol not in self.open_trades:
            return False
        
        trade = self.open_trades[symbol]
        price = await self._get_price(symbol)
        
        if not price:
            price = trade.peak_price
        
        trade.exit_price = price
        trade.exit_time = datetime.now()
        trade.exit_reason = reason
        trade.status = "CLOSED"
        
        price_change_pct = ((price - trade.entry_price) / trade.entry_price) * 100
        trade.pnl_percent = price_change_pct * trade.leverage
        trade.pnl_usdt = trade.position_size_usdt * (trade.pnl_percent / 100)
        
        self.total_pnl += trade.pnl_usdt
        self.balance += trade.pnl_usdt
        self.total_trades += 1
        
        if trade.pnl_percent > 0:
            self.winning_trades += 1
        else:
            self.losing_trades += 1
        
        if self.db_pool and trade.id:
            try:
                async with self.db_pool.acquire() as conn:
                    await conn.execute("""
                        UPDATE simulation_trades SET
                            exit_price = $1,
                            exit_time = NOW(),
                            exit_reason = $2,
                            pnl_percent = $3,
                            pnl_usdt = $4,
                            peak_price = $5,
                            status = 'CLOSED'
                        WHERE id = $6
                    """, price, reason, trade.pnl_percent, trade.pnl_usdt, 
                    trade.peak_price, trade.id)
            except Exception as e:
                self.logger.error(f"Ошибка обновления БД: {e}")
        
        await self._save_account()
        
        del self.open_trades[symbol]
        
        if self.signal_coordinator:
            self.signal_coordinator.set_position_status(False)
        
        pnl_sign = "+" if trade.pnl_percent > 0 else ""
        emoji = "✅" if trade.pnl_percent > 0 else "❌"
        
        self.logger.info("=" * 60)
        self.logger.info(f"[SIM] {emoji} ВИРТУАЛЬНАЯ ПРОДАЖА: {symbol}")
        self.logger.info(f"[SIM] Вход: ${trade.entry_price:.6f} → Выход: ${price:.6f}")
        self.logger.info(f"[SIM] P&L: {pnl_sign}{trade.pnl_percent:.2f}% (${pnl_sign}{trade.pnl_usdt:.2f})")
        self.logger.info(f"[SIM] Причина: {reason}")
        self.logger.info(f"[SIM] Баланс: ${self.balance:.2f} (всего P&L: ${self.total_pnl:+.2f})")
        self.logger.info(f"[SIM] Сделок: {self.total_trades} | Win Rate: {(self.winning_trades/max(1,self.total_trades))*100:.1f}%")
        self.logger.info("=" * 60)
        
        if self.telegram and self.telegram_notify:
            wr = (self.winning_trades / max(1, self.total_trades)) * 100
            await self._send_telegram(
                f"{emoji} <b>[СИМУЛЯЦИЯ] ПРОДАЖА</b>\n\n"
                f"Токен: <b>{symbol}</b>\n"
                f"Вход: ${trade.entry_price:.6f}\n"
                f"Выход: ${price:.6f}\n"
                f"P&L: <b>{pnl_sign}{trade.pnl_percent:.2f}%</b> (${pnl_sign}{trade.pnl_usdt:.2f})\n"
                f"Причина: {reason}\n"
                f"─────────────────\n"
                f"Баланс: <b>${self.balance:.2f}</b>\n"
                f"Всего P&L: ${self.total_pnl:+.2f}\n"
                f"Сделок: {self.total_trades} | WR: {wr:.1f}%"
            )
        
        self._save_results()
        return True
    
    async def _send_telegram(self, message: str):
        """Отправка в Telegram"""
        try:
            if hasattr(self.telegram, 'send'):
                self.telegram.send(message)
            elif hasattr(self.telegram, 'send_message'):
                await self.telegram.send_message(message)
        except Exception as e:
            self.logger.error(f"Ошибка Telegram: {e}")
    
    async def _monitor_loop(self):
        """Мониторинг открытых позиций"""
        while True:
            try:
                await asyncio.sleep(5)
                
                for symbol, trade in list(self.open_trades.items()):
                    price = await self._get_price(symbol)
                    if not price:
                        continue
                    
                    if price > trade.peak_price:
                        trade.peak_price = price
                        if self.db_pool and trade.id:
                            try:
                                async with self.db_pool.acquire() as conn:
                                    await conn.execute(
                                        "UPDATE simulation_trades SET peak_price = $1 WHERE id = $2",
                                        price, trade.id
                                    )
                            except:
                                pass
                    
                    price_change_pct = ((price - trade.entry_price) / trade.entry_price) * 100
                    pnl_pct = price_change_pct * trade.leverage
                    
                    if self.stop_loss_enabled and pnl_pct <= self.stop_loss_pct:
                        await self.simulate_sell(symbol, f"STOP_LOSS ({pnl_pct:.1f}%)")
                        continue
                    
                    if self.trailing_enabled and pnl_pct >= self.trailing_activation:
                        drawdown = ((trade.peak_price - price) / trade.peak_price) * 100 * trade.leverage
                        if drawdown >= self.trailing_callback:
                            await self.simulate_sell(symbol, f"TRAILING (пик ${trade.peak_price:.4f})")
                            continue
                    
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.logger.error(f"Ошибка мониторинга: {e}")
    
    async def _get_price(self, symbol: str) -> Optional[float]:
        """Получить текущую цену с Bybit (через прокси если доступен)"""
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/json"
        }
        
        proxy_url = os.environ.get('PROXY_URL')
        if proxy_url and not proxy_url.startswith('http'):
            proxy_url = f"http://{proxy_url}"
        bybit_url = f"https://api.bybit.com/v5/market/tickers?category=spot&symbol={symbol}USDT"
        
        async with aiohttp.ClientSession(headers=headers) as session:
            if proxy_url:
                try:
                    async with session.get(bybit_url, proxy=proxy_url, timeout=5) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            if data.get('retCode') == 0 and data['result']['list']:
                                price = float(data['result']['list'][0]['lastPrice'])
                                self._price_cache[symbol] = price
                                return price
                except:
                    pass
            
            try:
                async with session.get(bybit_url, timeout=5) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        if data.get('retCode') == 0 and data['result']['list']:
                            price = float(data['result']['list'][0]['lastPrice'])
                            self._price_cache[symbol] = price
                            return price
            except:
                pass
            
            try:
                binance_url = f"https://api.binance.com/api/v3/ticker/price?symbol={symbol}USDT"
                async with session.get(binance_url, timeout=5) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        if 'price' in data:
                            price = float(data['price'])
                            self._price_cache[symbol] = price
                            return price
            except:
                pass
        
        return self._price_cache.get(symbol)
    
    async def reset_account(self, new_balance: float = 1000):
        """Сбросить аккаунт (новый депозит)"""
        self.initial_balance = new_balance
        self.balance = new_balance
        self.total_pnl = 0.0
        self.total_trades = 0
        self.winning_trades = 0
        self.losing_trades = 0
        self.open_trades.clear()
        
        if self.db_pool:
            try:
                async with self.db_pool.acquire() as conn:
                    await conn.execute("""
                        UPDATE simulation_account SET
                            initial_balance = $1,
                            current_balance = $1,
                            total_pnl = 0,
                            total_trades = 0,
                            winning_trades = 0,
                            losing_trades = 0,
                            updated_at = NOW()
                    """, new_balance)
                    
                    await conn.execute("UPDATE simulation_trades SET status = 'RESET' WHERE status = 'OPEN'")
            except Exception as e:
                self.logger.error(f"Ошибка сброса: {e}")
        
        self.logger.info(f"Аккаунт сброшен, новый баланс: ${new_balance}")
    
    def _save_results(self):
        """Сохранить результаты в файл"""
        lines = [
            "=" * 70,
            "POINT HEDGE SNIPER - СИМУЛЯЦИЯ",
            f"Обновлено: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            "=" * 70,
            "",
            "СТАТИСТИКА:",
            f"  Начальный депозит:  ${self.initial_balance:.2f}",
            f"  Текущий баланс:     ${self.balance:.2f}",
            f"  Общий P&L:          ${self.total_pnl:+.2f} ({(self.total_pnl/self.initial_balance)*100:+.2f}%)",
            f"  Всего сделок:       {self.total_trades}",
            f"  Прибыльных:         {self.winning_trades}",
            f"  Убыточных:          {self.losing_trades}",
            f"  Win Rate:           {(self.winning_trades/max(1,self.total_trades))*100:.1f}%",
            "",
            "-" * 70,
            "ОТКРЫТЫЕ ПОЗИЦИИ:",
            "-" * 70,
        ]
        
        if self.open_trades:
            for sym, trade in self.open_trades.items():
                current_pnl = ((trade.peak_price - trade.entry_price) / trade.entry_price) * 100
                lines.append(
                    f"  {sym:12} | вход: ${trade.entry_price:.6f} | "
                    f"пик: ${trade.peak_price:.6f} | P&L: {current_pnl:+.2f}%"
                )
        else:
            lines.append("  (нет открытых позиций)")
        
        lines.append("")
        lines.append("История сделок хранится в PostgreSQL")
        lines.append("=" * 70)
        
        with open(self.log_file, 'w', encoding='utf-8') as f:
            f.write('\n'.join(lines))
    
    def get_stats(self) -> dict:
        """Получить статистику"""
        return {
            'initial_balance': self.initial_balance,
            'current_balance': self.balance,
            'total_pnl': self.total_pnl,
            'total_pnl_percent': (self.total_pnl / self.initial_balance) * 100,
            'total_trades': self.total_trades,
            'winning_trades': self.winning_trades,
            'losing_trades': self.losing_trades,
            'win_rate': (self.winning_trades / max(1, self.total_trades)) * 100,
            'open_positions': len(self.open_trades)
        }
