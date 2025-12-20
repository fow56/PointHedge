import asyncio
import time
from typing import Dict, Optional
from utils.logger import get_logger, log_exit
from utils.helpers import calculate_price_change_percent, calculate_trailing_stop_price


class RiskManager:
    def __init__(self, config: dict, executor, telegram=None):
        self.config = config
        self.executor = executor
        self.telegram = telegram
        self.logger = get_logger('RiskManager')
        
        risk_config = config.get('risk', {})
        self.panic_threshold = risk_config.get('panic_sell_threshold', -5.0)
        self.stagnant_time = risk_config.get('stagnant_time_seconds', 300)
        self.stagnant_threshold = risk_config.get('stagnant_price_threshold', 0.5)
        
        sl_config = risk_config.get('stop_loss', {})
        self.sl_mode = sl_config.get('mode', 'position')
        
        trailing_config = risk_config.get('trailing_stop', {})
        self.trailing_activation = trailing_config.get('activation_percent', 3.0)
        self.trailing_callback = trailing_config.get('callback_rate', 2.0)
        
        execution = config.get('execution', {})
        self.leverage = execution.get('default_leverage', 2)
        
        self.position_monitors: Dict[str, asyncio.Task] = {}
        self.total_pnl = 0.0
        self.total_trades = 0
        self.winning_trades = 0
        
    async def start(self):
        self.logger.info("RiskManager инициализирован")
        mode_text = "PnL позиции" if self.sl_mode == 'position' else "изменение цены"
        self.logger.info(
            f"Параметры: SL={self.panic_threshold}% ({mode_text}), "
            f"Trailing={self.trailing_activation}%/{self.trailing_callback}%"
        )
    
    async def stop(self):
        for task in self.position_monitors.values():
            task.cancel()
        self.logger.info("RiskManager остановлен")
    
    def monitor_position(self, position: dict):
        symbol = position['symbol']
        
        if symbol in self.position_monitors:
            self.logger.warning(f"Уже мониторим {symbol}")
            return
        
        task = asyncio.create_task(self._monitor_loop(position))
        self.position_monitors[symbol] = task
        
        self.logger.info(f"🔍 Начат мониторинг: {symbol}")
    
    async def _monitor_loop(self, position: dict):
        symbol = position['symbol']
        entry_price = position['entry_price']
        entry_time = position['entry_time']
        highest_price = position['highest_price']
        
        trailing_active = False
        max_close_retries = 5
        close_retry_count = 0
        
        self.logger.info(
            f"Мониторинг {symbol} | Вход: ${entry_price:.6f} | "
            f"Panic: {self.panic_threshold}% | Trail: {self.trailing_activation}%"
        )
        
        try:
            while True:
                await asyncio.sleep(1)
                
                current_price = await self._get_current_price(symbol)
                if not current_price:
                    continue
                
                price_change = calculate_price_change_percent(entry_price, current_price)
                
                if self.sl_mode == 'position':
                    pnl_percent = price_change * self.leverage
                else:
                    pnl_percent = price_change
                
                if current_price > highest_price:
                    highest_price = current_price
                    position['highest_price'] = highest_price
                
                if pnl_percent <= self.panic_threshold:
                    self.logger.warning(
                        f"🚨 PANIC SELL {symbol} | "
                        f"PnL: {pnl_percent:.2f}% | Порог: {self.panic_threshold}%"
                    )
                    close_success = await self._close_position(position, "PANIC_SELL", current_price)
                    if close_success:
                        break
                    else:
                        close_retry_count += 1
                        if close_retry_count >= max_close_retries:
                            self.logger.error(
                                f"❌ КРИТИЧНО: Не удалось закрыть {symbol} после {max_close_retries} попыток!"
                            )
                            break
                        await asyncio.sleep(5)
                        continue
                
                time_elapsed = time.time() - entry_time
                if time_elapsed >= self.stagnant_time:
                    price_move = calculate_price_change_percent(entry_price, current_price)
                    if abs(price_move) < self.stagnant_threshold:
                        self.logger.warning(
                            f"⏱️ TIME EXIT {symbol} | "
                            f"Время: {time_elapsed:.0f}s | Движение: {price_move:.2f}%"
                        )
                        close_success = await self._close_position(position, "TIME_EXIT", current_price)
                        if close_success:
                            break
                        else:
                            close_retry_count += 1
                            if close_retry_count >= max_close_retries:
                                self.logger.error(f"❌ КРИТИЧНО: Не удалось закрыть {symbol}!")
                                break
                            await asyncio.sleep(5)
                            continue
                
                if not trailing_active and pnl_percent >= self.trailing_activation:
                    trailing_active = True
                    self.logger.info(
                        f"✅ TRAILING АКТИВИРОВАН {symbol} | "
                        f"Профит: {pnl_percent:.2f}% | Пик: ${highest_price:.6f}"
                    )
                
                if trailing_active:
                    stop_price = calculate_trailing_stop_price(
                        current_price,
                        highest_price,
                        self.trailing_callback
                    )
                    
                    if current_price <= stop_price:
                        self.logger.info(
                            f"📊 TRAILING STOP {symbol} | "
                            f"Цена: ${current_price:.6f} | Стоп: ${stop_price:.6f}"
                        )
                        close_success = await self._close_position(position, "TRAILING_STOP", current_price)
                        if close_success:
                            break
                        else:
                            close_retry_count += 1
                            if close_retry_count >= max_close_retries:
                                self.logger.error(f"❌ КРИТИЧНО: Не удалось закрыть {symbol}!")
                                break
                            await asyncio.sleep(5)
                            continue
                
        except asyncio.CancelledError:
            self.logger.info(f"Мониторинг отменен: {symbol}")
        except Exception as e:
            self.logger.error(f"Ошибка мониторинга {symbol}: {e}")
        finally:
            if symbol in self.position_monitors:
                del self.position_monitors[symbol]
    
    async def _close_position(self, position: dict, reason: str, exit_price: float) -> bool:
        symbol = position['symbol']
        entry_price = position['entry_price']
        position_size = position.get('notional_value', 0) or position.get('quantity', 0) * entry_price
        
        try:
            self.logger.info(
                f"Закрытие {symbol} | Причина: {reason} | "
                f"Вход: ${entry_price:.6f} | Выход: ${exit_price:.6f}"
            )
            
            success = await self.executor.close_position(position)
            
            if success:
                pnl_percent = calculate_price_change_percent(entry_price, exit_price) * self.leverage
                pnl_usdt = position_size * (pnl_percent / 100)
                
                self.total_pnl += pnl_usdt
                self.total_trades += 1
                if pnl_percent > 0:
                    self.winning_trades += 1
                
                log_exit(symbol, reason, entry_price, exit_price, pnl_percent)
                
                self.logger.info(
                    f"✅ Закрыто: {symbol} | PnL: {pnl_percent:+.2f}% (${pnl_usdt:+.2f})"
                )
                
                if self.telegram:
                    try:
                        balance = await self.executor._get_account_balance()
                        wr = (self.winning_trades / max(1, self.total_trades)) * 100
                        pnl_sign = "+" if pnl_percent > 0 else ""
                        emoji = "✅" if pnl_percent > 0 else "❌"
                        
                        reason_text = {
                            'TRAILING_STOP': 'Trailing Stop',
                            'PANIC_SELL': 'Stop-Loss',
                            'TIME_EXIT': 'Тайм-аут'
                        }.get(reason, reason)
                        
                        msg = (
                            f"{emoji} <b>СДЕЛКА ЗАКРЫТА</b>\n\n"
                            f"Токен: <b>{symbol}</b>\n"
                            f"Вход: ${entry_price:.6f}\n"
                            f"Выход: ${exit_price:.6f}\n"
                            f"P&L: <b>{pnl_sign}{pnl_percent:.2f}%</b> (${pnl_sign}{pnl_usdt:.2f})\n"
                            f"Причина: {reason_text}\n"
                            f"─────────────────\n"
                            f"Баланс: <b>${balance:.2f}</b>\n"
                            f"Всего P&L: ${self.total_pnl:+.2f}\n"
                            f"Сделок: {self.total_trades} | WR: {wr:.1f}%"
                        )
                        self.telegram.send(msg)
                    except Exception as e:
                        self.logger.error(f"Ошибка Telegram: {e}")
                
                return True
            else:
                self.logger.error(f"Не удалось закрыть {symbol}")
                return False
                
        except Exception as e:
            self.logger.error(f"Ошибка закрытия {symbol}: {e}")
            return False
    
    async def _get_current_price(self, symbol: str) -> Optional[float]:
        try:
            response = self.executor.client.get_tickers(category="spot", symbol=symbol)
            if response['retCode'] == 0 and response['result']['list']:
                return float(response['result']['list'][0]['lastPrice'])
        except Exception:
            pass
        return None
