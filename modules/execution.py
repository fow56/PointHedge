import asyncio
import time
import os
import hmac
import hashlib
import aiohttp
import yaml
from typing import Optional, Dict, Set
from utils.logger import get_logger, log_entry
from datetime import datetime
from modules.bybit_websocket import BybitWebSocketClient


class BybitExecutor:
    def __init__(self, config: dict, telegram=None, admin_bot=None, candidate_manager=None):
        self.config = config
        self.telegram = telegram
        self.admin_bot = admin_bot
        self.candidate_manager = candidate_manager
        
        bybit_config = config.get('bybit', {})
        self.api_key = bybit_config.get('api_key') or os.getenv('BYBIT_API_KEY')
        self.api_secret = bybit_config.get('api_secret') or os.getenv('BYBIT_API_SECRET')
        self.testnet = bybit_config.get('testnet', False)
        
        self.base_url = "https://api-testnet.bybit.com" if self.testnet else "https://api.bybit.com"
        
        proxy_url = os.getenv('PROXY_URL')
        self.proxy = f"http://{proxy_url}" if proxy_url else None
        
        execution_config = config.get('execution', {})
        self.leverage = execution_config.get('default_leverage', 3)
        self.position_size_percent = execution_config.get('position_size_percent', 90)
        
        risk_config = config.get('risk', {})
        sl_config = risk_config.get('stop_loss', {})
        self.sl_enabled = sl_config.get('enabled', True)
        self.sl_percent = abs(sl_config.get('percent', 5.0))
        
        tp_config = risk_config.get('take_profit', {})
        self.tp_enabled = tp_config.get('enabled', False)
        self.tp_percent = tp_config.get('percent', 50.0)
        
        trailing_config = risk_config.get('trailing_stop', {})
        self.trailing_enabled = trailing_config.get('enabled', True)
        self.trailing_activation = trailing_config.get('activation_percent', 3.0)
        self.trailing_callback = trailing_config.get('callback_percent', 2.0)
        
        self.active_positions = {}
        
        self.futures_symbols: Set[str] = set()
        self.spot_symbols: Set[str] = set()
        self.leverage_set: Set[str] = set()
        self.cached = False
        
        self.cached_balance = 0.0
        self.balance_cache_time = 0
        
        self.ws_client: Optional[BybitWebSocketClient] = None
        self.ws_enabled = config.get('websocket', {}).get('enabled', True)
        self.ws_positions: Dict[str, dict] = {}
        self.ws_prices: Dict[str, float] = {}
        
        self._http_session: Optional[aiohttp.ClientSession] = None
    
    def _log(self, msg: str, level: str = "INFO"):
        """Логирование в терминал и файл"""
        now = datetime.now().strftime("%H:%M:%S")
        full_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        prefix = {
            "WARN": "\033[93m",
            "ERROR": "\033[91m",
        }.get(level, "")
        end = "\033[0m" if prefix else ""
        print(f"[{now}] \033[1;33m[BYBIT]\033[0m {prefix}{msg}{end}", flush=True)
        
        try:
            from pathlib import Path
            log_dir = Path(__file__).parent.parent / 'logs'
            log_dir.mkdir(exist_ok=True)
            with open(log_dir / 'point_hedge.log', 'a', encoding='utf-8') as f:
                f.write(f"[{full_time}] [  BYBIT   ] [{level}] {msg}\n")
            if level in ("ERROR", "WARN"):
                with open(log_dir / 'errors.log', 'a', encoding='utf-8') as f:
                    f.write(f"[{full_time}] [BYBIT] [{level}] {msg}\n")
        except:
            pass
    
    def reload_settings(self):
        """Перезагрузить настройки из settings.yaml"""
        try:
            with open('settings.yaml', 'r') as f:
                config = yaml.safe_load(f)
            
            execution_config = config.get('execution', {})
            self.leverage = execution_config.get('leverage', 3)
            self.position_size_percent = execution_config.get('position_size_percent', 90)
            
            risk_config = config.get('risk', {})
            sl_config = risk_config.get('stop_loss', {})
            self.sl_enabled = sl_config.get('enabled', True)
            self.sl_percent = abs(sl_config.get('percent', 5.0))
            
            tp_config = risk_config.get('take_profit', {})
            self.tp_enabled = tp_config.get('enabled', False)
            self.tp_percent = tp_config.get('percent', 50.0)
            
            trailing_config = risk_config.get('trailing_stop', {})
            self.trailing_enabled = trailing_config.get('enabled', True)
            self.trailing_activation = trailing_config.get('activation_percent', 3.0)
            self.trailing_callback = trailing_config.get('callback_percent', 2.0)
            
            self.config = config
        except Exception as e:
            self._log(f"Ошибка загрузки настроек: {e}", "ERROR")
    
    def _generate_signature(self, timestamp: str, params: str) -> str:
        param_str = f"{timestamp}{self.api_key}{5000}{params}"
        return hmac.new(
            self.api_secret.encode('utf-8'),
            param_str.encode('utf-8'),
            hashlib.sha256
        ).hexdigest()
    
    def _get_headers(self, timestamp: str, signature: str) -> dict:
        return {
            'X-BAPI-API-KEY': self.api_key,
            'X-BAPI-TIMESTAMP': timestamp,
            'X-BAPI-SIGN': signature,
            'X-BAPI-RECV-WINDOW': '5000',
            'Content-Type': 'application/json'
        }
    
    async def _get_session(self) -> aiohttp.ClientSession:
        """Получить переиспользуемую HTTP сессию (connection pooling)"""
        if self._http_session is None or self._http_session.closed:
            connector = aiohttp.TCPConnector(
                limit=20,
                keepalive_timeout=30,
                enable_cleanup_closed=True
            )
            timeout = aiohttp.ClientTimeout(total=5, connect=2)
            self._http_session = aiohttp.ClientSession(connector=connector, timeout=timeout)
        return self._http_session
    
    async def _request(self, method: str, endpoint: str, params: dict = None) -> Optional[dict]:
        url = f"{self.base_url}{endpoint}"
        timestamp = str(int(time.time() * 1000))
        
        try:
            session = await self._get_session()
            
            if method == "GET":
                query_string = "&".join([f"{k}={v}" for k, v in (params or {}).items()])
                signature = self._generate_signature(timestamp, query_string)
                headers = self._get_headers(timestamp, signature)
                
                full_url = f"{url}?{query_string}" if query_string else url
                async with session.get(full_url, headers=headers, proxy=self.proxy) as resp:
                    return await resp.json()
            else:
                import json
                body = json.dumps(params or {})
                signature = self._generate_signature(timestamp, body)
                headers = self._get_headers(timestamp, signature)
                
                async with session.post(url, headers=headers, data=body, proxy=self.proxy) as resp:
                    return await resp.json()
        except Exception as e:
            self._log(f"API request error: {e}", "ERROR")
            return None
    
    async def _public_request(self, endpoint: str, params: dict = None) -> Optional[dict]:
        url = f"{self.base_url}{endpoint}"
        query_string = "&".join([f"{k}={v}" for k, v in (params or {}).items()])
        full_url = f"{url}?{query_string}" if query_string else url
        
        try:
            session = await self._get_session()
            async with session.get(full_url, proxy=self.proxy) as resp:
                return await resp.json()
        except Exception as e:
            self._log(f"Public API error: {e}", "ERROR")
            return None
        
    async def start(self):
        if self.proxy:
            self._log(f"BybitExecutor с прокси: {self.proxy[:30]}...")
        else:
            self._log("BybitExecutor БЕЗ ПРОКСИ!", "WARN")
        
        await self._cache_instruments()
        
        balance = await self._get_account_balance()
        self.cached_balance = balance
        self.balance_cache_time = time.time()
        self._log(f"Баланс аккаунта: ${balance:.2f}")
        
        if self.ws_enabled and self.api_key and self.api_secret:
            await self._start_websocket()
        
        asyncio.create_task(self._balance_updater())
        asyncio.create_task(self._symbols_updater())
    
    async def _start_websocket(self):
        """Запуск WebSocket клиента для мониторинга позиций И БЫСТРЫХ ОРДЕРОВ"""
        try:
            self.ws_client = BybitWebSocketClient(
                api_key=self.api_key,
                api_secret=self.api_secret,
                testnet=self.testnet,
                proxy=self.proxy
            )
            
            self.ws_client.on_position_update = self._on_ws_position_update
            self.ws_client.on_price_update = self._on_ws_price_update
            self.ws_client.on_wallet_update = self._on_ws_wallet_update
            self.ws_client.on_execution = self._on_ws_execution
            
            await self.ws_client.connect()
            await self.ws_client.connect_public()
            await self.ws_client.connect_trade()
            
            self._log("WebSocket мониторинг + БЫСТРЫЕ ОРДЕРА запущены")
        except Exception as e:
            self._log(f"Ошибка запуска WebSocket: {e}", "ERROR")
            self.ws_client = None
    
    async def _on_ws_position_update(self, symbol: str, position: Optional[dict]):
        """Обработка обновления позиции через WebSocket"""
        if position:
            self.ws_positions[symbol] = position
            if symbol in self.active_positions:
                self.active_positions[symbol]['mark_price'] = position.get('mark_price', 0)
                self.active_positions[symbol]['unrealised_pnl'] = position.get('unrealised_pnl', 0)
        elif symbol in self.ws_positions:
            del self.ws_positions[symbol]
    
    async def _on_ws_price_update(self, symbol: str, price: float):
        """Обработка обновления цены через WebSocket"""
        self.ws_prices[symbol] = price
        
        if symbol in self.active_positions:
            pos = self.active_positions[symbol]
            entry = pos.get('entry_price', 0)
            if entry > 0:
                pnl_pct = ((price - entry) / entry) * 100
                
                if price > pos.get('highest_price', 0):
                    pos['highest_price'] = price
                
                if self.trailing_enabled:
                    await self._check_trailing_stop_ws(symbol, price, pnl_pct)
    
    async def _on_ws_wallet_update(self, balance: float):
        """Обработка обновления баланса через WebSocket"""
        self.cached_balance = balance
        self.balance_cache_time = time.time()
    
    async def _on_ws_execution(self, exec_data: dict):
        """Обработка исполнения ордера через WebSocket"""
        symbol = exec_data.get('symbol')
        side = exec_data.get('side')
        self._log(f"WS Execution: {side} {symbol}")
    
    async def _check_trailing_stop_ws(self, symbol: str, current_price: float, pnl_pct: float):
        """Проверка trailing stop с данными WebSocket"""
        if not self.ws_client or not self.ws_client.is_connected:
            return
        
        pos = self.active_positions.get(symbol)
        if not pos:
            return
        
        entry_price = pos.get('entry_price', 0)
        highest_price = pos.get('highest_price', entry_price)
        
        if highest_price <= 0 or entry_price <= 0:
            return
        
        max_pnl_pct = ((highest_price - entry_price) / entry_price) * 100
        
        if max_pnl_pct >= self.trailing_activation:
            drop_from_high = ((highest_price - current_price) / highest_price) * 100
            
            if drop_from_high >= self.trailing_callback:
                self._log(f"WS Trailing Stop: {symbol} упал на {drop_from_high:.2f}% от максимума")
                await self.close_position(symbol, reason="trailing_stop_ws")
    
    def is_ws_connected(self) -> bool:
        """Проверка подключения WebSocket"""
        return self.ws_client is not None and self.ws_client.is_connected
    
    async def _cache_instruments(self):
        self._log("Кеширование инструментов Bybit...")
        start = time.time()
        
        try:
            response = await self._public_request("/v5/market/instruments-info", {"category": "linear", "limit": "1000"})
            if response and response.get('retCode') == 0:
                for item in response['result']['list']:
                    self.futures_symbols.add(item['symbol'])
                self._log(f"Futures: {len(self.futures_symbols)} пар")
        except Exception as e:
            self._log(f"Ошибка кеша futures: {e}", "WARN")
        
        try:
            response = await self._public_request("/v5/market/instruments-info", {"category": "spot", "limit": "1000"})
            if response and response.get('retCode') == 0:
                for item in response['result']['list']:
                    self.spot_symbols.add(item['symbol'])
                self._log(f"Spot: {len(self.spot_symbols)} пар")
        except Exception as e:
            self._log(f"Ошибка кеша spot: {e}", "WARN")
        
        elapsed = time.time() - start
        self._log(f"Кеш готов за {elapsed:.2f}с")
        self.cached = True
    
    async def _balance_updater(self):
        """Фоновое обновление баланса каждые 10 секунд"""
        while True:
            try:
                await asyncio.sleep(10)
                balance = await self._get_account_balance()
                if balance > 0:
                    self.cached_balance = balance
                    self.balance_cache_time = time.time()
            except:
                pass
    
    async def _symbols_updater(self):
        """Фоновое обновление списка токенов каждые 3 секунды (параллельные запросы)"""
        check_count = 0
        while True:
            try:
                await asyncio.sleep(3)
                check_count += 1
                
                async def fetch_futures():
                    try:
                        response = await self._public_request("/v5/market/instruments-info", {"category": "linear", "limit": "1000"})
                        if response and response.get('retCode') == 0:
                            return {item['symbol'] for item in response['result']['list']}
                    except:
                        pass
                    return set()
                
                async def fetch_spot():
                    try:
                        response = await self._public_request("/v5/market/instruments-info", {"category": "spot", "limit": "1000"})
                        if response and response.get('retCode') == 0:
                            return {item['symbol'] for item in response['result']['list']}
                    except:
                        pass
                    return set()
                
                new_futures, new_spot = await asyncio.gather(fetch_futures(), fetch_spot())
                
                if not new_futures and not new_spot:
                    continue
                
                added_futures = new_futures - self.futures_symbols if new_futures else set()
                added_spot = new_spot - self.spot_symbols if new_spot else set()
                
                if new_futures:
                    self.futures_symbols = new_futures
                if new_spot:
                    self.spot_symbols = new_spot
                
                if added_futures or added_spot:
                    self._log(f"BYBIT: +{len(added_futures)} futures, +{len(added_spot)} spot")
                    asyncio.create_task(self._notify_new_bybit_listings(added_futures, added_spot))
                else:
                    self._log(f"Проверок: {check_count} | futures: {len(self.futures_symbols)} | spot: {len(self.spot_symbols)}")
                    
            except Exception as e:
                self._log(f"Ошибка обновления токенов: {e}", "WARN")
    
    async def _notify_new_bybit_listings(self, added_futures: set, added_spot: set):
        """Уведомить о новых листингах на Bybit"""
        new_coins = set()
        
        for symbol in added_futures:
            if symbol.endswith('USDT'):
                coin = symbol[:-4]
                new_coins.add((coin, 'futures'))
        
        for symbol in added_spot:
            if symbol.endswith('USDT'):
                coin = symbol[:-4]
                if coin not in [c[0] for c in new_coins]:
                    new_coins.add((coin, 'spot'))
        
        for coin, market_type in new_coins:
            on_upbit = self.candidate_manager.is_on_upbit(coin) if self.candidate_manager else False
            on_bithumb = self.candidate_manager.is_on_bithumb(coin) if self.candidate_manager else False
            
            market_text = "futures" if market_type == "futures" else "spot"
            upbit_status = "+" if on_upbit else "-"
            bithumb_status = "+" if on_bithumb else "-"
            is_candidate = not on_upbit or not on_bithumb
            candidate_text = "CANDIDATE" if is_candidate else ""
            
            terminal_msg = f"BYBIT NEW: {coin} ({market_text}) | Upbit:{upbit_status} Bithumb:{bithumb_status} {candidate_text}"
            self._log(terminal_msg)
            
            if self.admin_bot:
                try:
                    telegram_msg = f"<b>Bybit listing:</b> {coin} ({market_text}) | Upbit:{upbit_status} Bithumb:{bithumb_status}"
                    if is_candidate:
                        telegram_msg += " | candidate"
                    
                    await self.admin_bot.bot.send_message(
                        5087149698,
                        telegram_msg,
                        parse_mode="HTML"
                    )
                except Exception as e:
                    self._log(f"Ошибка уведомления: {e}", "WARN")
    
    async def stop(self):
        if self.ws_client:
            await self.ws_client.close()
        if self._http_session and not self._http_session.closed:
            await self._http_session.close()
        self._log("BybitExecutor остановлен")
    
    async def fast_execute_buy(self, symbol: str, position_split: int = 1) -> Optional[dict]:
        """
        УЛЬТРА-БЫСТРОЕ ИСПОЛНЕНИЕ!
        1. Пробуем фьючерсы (WebSocket или REST)
        2. Если нет на фьючерсах - пробуем спот
        3. Если токен не в кэше - всё равно пробуем (вдруг новый листинг)
        """
        bybit_symbol = f"{symbol}USDT"
        start_time = time.time()
        
        futures_available = bybit_symbol in self.futures_symbols
        spot_available = bybit_symbol in self.spot_symbols
        
        if futures_available:
            result = await self._fast_buy_futures(symbol, bybit_symbol, position_split, start_time)
            if result:
                return result
        
        if spot_available or not futures_available:
            self._log(f"Пробуем СПОТ: {bybit_symbol}")
            result = await self._fast_buy_spot(symbol, bybit_symbol, position_split, start_time)
            if result:
                return result
        
        self._log(f"{bybit_symbol} - не удалось купить!", "WARN")
        if self.telegram:
            self.telegram.error(f"Не удалось купить {symbol} на Bybit!")
        return None
    
    async def _fast_buy_futures(self, symbol: str, bybit_symbol: str, position_split: int, start_time: float) -> Optional[dict]:
        """Быстрая покупка на фьючерсах"""
        try:
            use_balance = (self.cached_balance / position_split) * 0.90
            if use_balance < 5:
                use_balance = 100
            
            notional_value = use_balance * self.leverage
            qty_str = str(round(notional_value, 2))
            
            order = None
            method = "REST"
            
            if self.ws_client and self.ws_client.is_trade_connected:
                method = "WS"
                self._log(f"WS FUTURES BUY! {bybit_symbol}")
                order = await self.ws_client.place_order_fast(
                    symbol=bybit_symbol,
                    side="Buy",
                    qty=qty_str,
                    order_type="Market"
                )
            
            if not order:
                if method == "WS":
                    self._log("WS failed, fallback to REST", "WARN")
                method = "REST"
                self._log(f"REST FUTURES BUY! {bybit_symbol}")
                
                order_params = {
                    "category": "linear",
                    "symbol": bybit_symbol,
                    "side": "Buy",
                    "orderType": "Market",
                    "qty": qty_str,
                    "timeInForce": "GTC",
                    "marketUnit": "quoteCoin"
                }
                order = await self._request("POST", "/v5/order/create", order_params)
            
            elapsed = time.time() - start_time
            
            if order and order.get('retCode') == 0:
                self._log(f"FAST FUTURES BUY OK! [{method}] {elapsed*1000:.0f}ms")
                
                order_id = order.get('result', {}).get('orderId', 'ws-order')
                asyncio.create_task(self._post_buy_setup(bybit_symbol, symbol, notional_value, {'result': {'orderId': order_id}}, position_split, is_spot=False))
                
                return {'symbol': bybit_symbol, 'base_symbol': symbol, 'order_id': order_id, 'fast': True, 'method': method, 'category': 'linear'}
            else:
                error_msg = order.get('retMsg', 'No response') if order else 'No response'
                self._log(f"FAST FUTURES BUY FAIL [{method}] ({elapsed*1000:.0f}ms): {error_msg}", "WARN")
                return None
                
        except Exception as e:
            elapsed = time.time() - start_time
            self._log(f"FAST FUTURES BUY ERROR ({elapsed*1000:.0f}ms): {e}", "ERROR")
            return None
    
    async def _fast_buy_spot(self, symbol: str, bybit_symbol: str, position_split: int, start_time: float) -> Optional[dict]:
        """Быстрая покупка на споте (без плеча)"""
        try:
            use_balance = (self.cached_balance / position_split) * 0.90
            if use_balance < 5:
                use_balance = 100
            
            qty_str = str(round(use_balance, 2))
            
            self._log(f"REST SPOT BUY! {bybit_symbol} ${use_balance:.2f}")
            
            order_params = {
                "category": "spot",
                "symbol": bybit_symbol,
                "side": "Buy",
                "orderType": "Market",
                "qty": qty_str,
                "timeInForce": "GTC",
                "marketUnit": "quoteCoin"
            }
            order = await self._request("POST", "/v5/order/create", order_params)
            
            elapsed = time.time() - start_time
            
            if order and order.get('retCode') == 0:
                self._log(f"FAST SPOT BUY OK! {elapsed*1000:.0f}ms")
                
                order_id = order.get('result', {}).get('orderId', 'spot-order')
                asyncio.create_task(self._post_buy_setup_spot(bybit_symbol, symbol, use_balance, order_id, position_split))
                
                return {'symbol': bybit_symbol, 'base_symbol': symbol, 'order_id': order_id, 'fast': True, 'method': 'SPOT', 'category': 'spot'}
            else:
                error_msg = order.get('retMsg', 'No response') if order else 'No response'
                self._log(f"FAST SPOT BUY FAIL ({elapsed*1000:.0f}ms): {error_msg}", "WARN")
                if self.telegram:
                    self.telegram.error(f"Спот ордер {bybit_symbol}: {error_msg}")
                return None
                
        except Exception as e:
            elapsed = time.time() - start_time
            self._log(f"FAST SPOT BUY ERROR ({elapsed*1000:.0f}ms): {e}", "ERROR")
            return None
    
    async def _post_buy_setup_spot(self, bybit_symbol: str, symbol: str, use_balance: float, order_id: str, position_split: int):
        """Настройка после покупки на споте - запуск мониторинга trailing stop"""
        try:
            await asyncio.sleep(0.5)
            
            price = await self._get_current_price(bybit_symbol) or 0
            qty = use_balance / price if price > 0 else 0
            
            position_data = {
                'symbol': bybit_symbol,
                'base_symbol': symbol,
                'entry_price': price,
                'quantity': qty,
                'type': 'SPOT (1x)',
                'category': 'spot',
                'entry_time': time.time(),
                'highest_price': price,
                'order_id': order_id,
                'is_spot': True
            }
            
            self.active_positions[bybit_symbol] = position_data
            self._save_bot_positions()
            
            log_entry(bybit_symbol, "SPOT LONG", price, qty, "SPOT (1x)")
            
            balance = await self._get_account_balance()
            self.cached_balance = balance
            
            self._log(f"SPOT POST-BUY: позиция ${use_balance:.2f}, цена ${price:.6f}, qty {qty:.4f}")
            
            if self.telegram:
                self.telegram.success(f"СПОТ покупка {symbol}\nЦена: ${price:.6f}\nСумма: ${use_balance:.2f}")
            
            asyncio.create_task(self._spot_trailing_monitor(bybit_symbol))
            
        except Exception as e:
            self._log(f"SPOT POST-BUY ERROR: {e}", "ERROR")
    
    async def _spot_trailing_monitor(self, bybit_symbol: str):
        """Мониторинг trailing stop для спот позиции (поллинг цен с retry)"""
        self._log(f"SPOT Trailing Monitor запущен: {bybit_symbol}")
        
        pos = self.active_positions.get(bybit_symbol)
        if not pos:
            return
        
        entry_price = pos.get('entry_price', 0)
        highest_price = pos.get('highest_price', entry_price)
        quantity = pos.get('quantity', 0)
        
        if entry_price <= 0 or quantity <= 0:
            self._log(f"SPOT Trailing: неверные данные позиции {bybit_symbol}")
            return
        
        sl_price = entry_price * (1 - self.sl_percent / 100) if self.sl_enabled else 0
        consecutive_errors = 0
        max_errors = 10
        
        while bybit_symbol in self.active_positions:
            try:
                pos = self.active_positions.get(bybit_symbol)
                if not pos:
                    break
                
                quantity = pos.get('quantity', quantity)
                highest_price = pos.get('highest_price', highest_price)
                
                current_price = await self._get_current_price(bybit_symbol)
                if not current_price:
                    consecutive_errors += 1
                    if consecutive_errors >= max_errors:
                        self._log(f"SPOT Trailing: слишком много ошибок для {bybit_symbol}, продолжаем с увеличенным интервалом")
                        consecutive_errors = 0
                    await asyncio.sleep(2)
                    continue
                
                consecutive_errors = 0
                
                if current_price > highest_price:
                    highest_price = current_price
                    if bybit_symbol in self.active_positions:
                        self.active_positions[bybit_symbol]['highest_price'] = highest_price
                
                pnl_pct = ((current_price - entry_price) / entry_price) * 100
                max_pnl_pct = ((highest_price - entry_price) / entry_price) * 100
                
                if self.sl_enabled and sl_price > 0 and current_price <= sl_price:
                    self._log(f"SPOT STOP-LOSS: {bybit_symbol} @ ${current_price:.6f} (вход: ${entry_price:.6f}, SL: ${sl_price:.6f})")
                    await self._close_spot_position(bybit_symbol, quantity, "stop_loss")
                    break
                
                if self.trailing_enabled and max_pnl_pct >= self.trailing_activation:
                    drop_from_high = ((highest_price - current_price) / highest_price) * 100
                    
                    if drop_from_high >= self.trailing_callback:
                        self._log(f"SPOT TRAILING STOP: {bybit_symbol} упал на {drop_from_high:.2f}% от максимума ${highest_price:.6f}")
                        await self._close_spot_position(bybit_symbol, quantity, "trailing_stop")
                        break
                
                await asyncio.sleep(0.5)
                
            except Exception as e:
                self._log(f"SPOT Trailing error: {e}")
                consecutive_errors += 1
                await asyncio.sleep(2)
        
        self._log(f"SPOT Trailing Monitor остановлен: {bybit_symbol}")
    
    async def _close_spot_position(self, bybit_symbol: str, quantity: float, reason: str = "manual") -> bool:
        """Закрыть спот позицию (продажа)"""
        try:
            pos = self.active_positions.get(bybit_symbol, {})
            entry_price = pos.get('entry_price', 0)
            
            actual_qty = await self._get_spot_balance(bybit_symbol.replace('USDT', ''))
            if actual_qty and actual_qty > 0:
                quantity = actual_qty
            
            self._log(f"Закрываем СПОТ позицию: {bybit_symbol} qty={quantity:.8f} reason={reason}")
            
            order_params = {
                "category": "spot",
                "symbol": bybit_symbol,
                "side": "Sell",
                "orderType": "Market",
                "qty": f"{quantity:.8f}",
                "timeInForce": "IOC"
            }
            
            order = await self._request("POST", "/v5/order/create", order_params)
            
            if order and order.get('retCode') == 0:
                exit_price = await self._get_current_price(bybit_symbol) or 0
                
                if bybit_symbol in self.active_positions:
                    del self.active_positions[bybit_symbol]
                    self._save_bot_positions()
                
                pnl = (exit_price - entry_price) * quantity if entry_price > 0 else 0
                pnl_pct = ((exit_price - entry_price) / entry_price) * 100 if entry_price > 0 else 0
                
                reason_ru = {
                    "stop_loss": "СТОП-ЛОСС",
                    "trailing_stop": "ТРЕЙЛИНГ СТОП",
                    "manual": "ВРУЧНУЮ"
                }.get(reason, reason)
                
                self._log(f"СПОТ позиция закрыта: {bybit_symbol} | {reason_ru} | P&L: ${pnl:.2f} ({pnl_pct:+.2f}%)")
                
                if self.telegram:
                    emoji = "🟢" if pnl >= 0 else "🔴"
                    self.telegram.info(f"{emoji} СПОТ ЗАКРЫТ ({reason_ru})\n{bybit_symbol}\nP&L: ${pnl:.2f} ({pnl_pct:+.2f}%)")
                
                return True
            else:
                error_msg = order.get('retMsg', 'Unknown') if order else 'No response'
                self._log(f"Ошибка закрытия СПОТ: {error_msg}")
                return False
                
        except Exception as e:
            self._log(f"Ошибка закрытия СПОТ {bybit_symbol}: {e}")
            return False
    
    async def _post_buy_setup(self, bybit_symbol: str, symbol: str, notional_value: float, order: dict, position_split: int, is_spot: bool = False):
        """После успешного ордера - настройка плеча, SL/TP, логирование"""
        try:
            actual_leverage = self.leverage
            if bybit_symbol not in self.leverage_set:
                actual_leverage = await self._set_leverage(bybit_symbol, self.leverage)
                self.leverage_set.add(bybit_symbol)
            
            price = await self._get_current_price(bybit_symbol) or 0
            qty = notional_value / price if price > 0 else 0
            
            position_type = "SPOT (1x)" if actual_leverage == 1 else f"FUTURES {actual_leverage}x"
            
            position_data = {
                'symbol': bybit_symbol,
                'base_symbol': symbol,
                'entry_price': price,
                'quantity': qty,
                'type': position_type,
                'category': 'linear',
                'entry_time': time.time(),
                'highest_price': price,
                'order_id': order['result']['orderId']
            }
            
            self.active_positions[bybit_symbol] = position_data
            self._save_bot_positions()
            
            log_entry(bybit_symbol, "LONG", price, qty, position_type)
            
            await self._set_bybit_trading_stops(bybit_symbol, price)
            
            balance = await self._get_account_balance()
            self.cached_balance = balance
            
            self._log(f"POST-BUY: SL/TP set, balance updated: ${balance:.2f}")
            
        except Exception as e:
            self._log(f"POST-BUY ERROR: {e}", "ERROR")
    
    async def execute_buy(self, symbol: str, position_split: int = 1) -> Optional[dict]:
        self.reload_settings()
        
        bybit_symbol = f"{symbol}USDT"
        
        start_time = time.time()
        self._log(f"🚀 СИГНАЛ! Открываем {bybit_symbol}")
        
        try:
            futures_available = bybit_symbol in self.futures_symbols
            spot_available = bybit_symbol in self.spot_symbols
            
            if not futures_available:
                self._log(f"Фьючерсы недоступны для {bybit_symbol}, пробуем СПОТ")
                return await self._execute_spot_buy(symbol, bybit_symbol, position_split, start_time)
            
            category = "linear"
            
            actual_leverage = self.leverage
            if bybit_symbol not in self.leverage_set:
                actual_leverage = await self._set_leverage(bybit_symbol, self.leverage)
                self.leverage_set.add(bybit_symbol)
            
            position_type = "SPOT (1x)" if actual_leverage == 1 else f"FUTURES {actual_leverage}x"
            
            balance = await self._get_account_balance()
            if balance <= 0:
                self._log("Нет доступного баланса!")
                if self.telegram:
                    self.telegram.error("Нет доступного баланса на Bybit!")
                return None
            
            use_balance = (balance / position_split) * 0.90
            notional_value = use_balance * actual_leverage
            
            self._log(
                f"Исполнение {position_type} LONG на {bybit_symbol} | "
                f"Баланс: ${use_balance:.2f} | Плечо: {actual_leverage}x"
            )
            
            order_params = {
                "category": category,
                "symbol": bybit_symbol,
                "side": "Buy",
                "orderType": "Market",
                "qty": str(round(notional_value, 2)),
                "timeInForce": "GTC",
                "marketUnit": "quoteCoin"
            }
            
            order = await self._request("POST", "/v5/order/create", order_params)
            
            elapsed = time.time() - start_time
            
            if order and order.get('retCode') == 0:
                price = await self._get_current_price(bybit_symbol) or 0
                qty = notional_value / price if price > 0 else 0
                
                position_data = {
                    'symbol': bybit_symbol,
                    'base_symbol': symbol,
                    'entry_price': price,
                    'quantity': qty,
                    'type': position_type,
                    'category': category,
                    'entry_time': time.time(),
                    'highest_price': price,
                    'order_id': order['result']['orderId']
                }
                
                self.active_positions[bybit_symbol] = position_data
                self._save_bot_positions()
                
                log_entry(bybit_symbol, "LONG", price, qty, position_type)
                
                self._log(f"✅ ИСПОЛНЕНО за {elapsed*1000:.0f}мс! ID: {order['result']['orderId']}")
                
                await self._set_bybit_trading_stops(bybit_symbol, price)
                
                return position_data
            else:
                error_msg = order.get('retMsg', 'Unknown') if order else 'No response'
                self._log(f"Ошибка ордера ({elapsed*1000:.0f}мс): {error_msg}")
                if self.telegram:
                    self.telegram.error(f"Ошибка ордера {bybit_symbol}: {error_msg}")
                return None
                
        except Exception as e:
            elapsed = time.time() - start_time
            self._log(f"Ошибка исполнения {bybit_symbol} ({elapsed*1000:.0f}мс): {e}")
            if self.telegram:
                self.telegram.error(f"Ошибка исполнения {bybit_symbol}: {e}")
            return None
    
    async def _execute_spot_buy(self, symbol: str, bybit_symbol: str, position_split: int, start_time: float) -> Optional[dict]:
        """Покупка на споте (без плеча)"""
        try:
            balance = await self._get_account_balance()
            if balance <= 0:
                self._log("Нет доступного баланса!")
                if self.telegram:
                    self.telegram.error("Нет доступного баланса на Bybit!")
                return None
            
            use_balance = (balance / position_split) * 0.90
            
            self._log(f"Исполнение СПОТ LONG на {bybit_symbol} | Сумма: ${use_balance:.2f}")
            
            order_params = {
                "category": "spot",
                "symbol": bybit_symbol,
                "side": "Buy",
                "orderType": "Market",
                "qty": str(round(use_balance, 2)),
                "timeInForce": "GTC",
                "marketUnit": "quoteCoin"
            }
            
            order = await self._request("POST", "/v5/order/create", order_params)
            
            elapsed = time.time() - start_time
            
            if order and order.get('retCode') == 0:
                price = await self._get_current_price(bybit_symbol) or 0
                qty = use_balance / price if price > 0 else 0
                
                position_data = {
                    'symbol': bybit_symbol,
                    'base_symbol': symbol,
                    'entry_price': price,
                    'quantity': qty,
                    'type': 'SPOT (1x)',
                    'category': 'spot',
                    'entry_time': time.time(),
                    'highest_price': price,
                    'order_id': order['result']['orderId'],
                    'is_spot': True
                }
                
                self.active_positions[bybit_symbol] = position_data
                self._save_bot_positions()
                
                log_entry(bybit_symbol, "SPOT LONG", price, qty, "SPOT (1x)")
                
                self._log(f"✅ СПОТ ИСПОЛНЕНО за {elapsed*1000:.0f}мс! ID: {order['result']['orderId']}")
                
                if self.telegram:
                    self.telegram.success(f"СПОТ покупка {symbol}\nЦена: ${price:.6f}\nСумма: ${use_balance:.2f}")
                
                asyncio.create_task(self._spot_trailing_monitor(bybit_symbol))
                
                return position_data
            else:
                error_msg = order.get('retMsg', 'Unknown') if order else 'No response'
                self._log(f"Ошибка СПОТ ордера ({elapsed*1000:.0f}мс): {error_msg}")
                if self.telegram:
                    self.telegram.error(f"Ошибка СПОТ ордера {bybit_symbol}: {error_msg}")
                return None
                
        except Exception as e:
            elapsed = time.time() - start_time
            self._log(f"Ошибка СПОТ исполнения {bybit_symbol} ({elapsed*1000:.0f}мс): {e}")
            if self.telegram:
                self.telegram.error(f"Ошибка СПОТ исполнения {bybit_symbol}: {e}")
            return None
    
    async def close_position(self, position: dict) -> bool:
        symbol = position['symbol']
        quantity = position['quantity']
        category = position.get('category', 'linear')
        is_spot = position.get('is_spot', False) or category == 'spot'
        
        if is_spot:
            return await self._close_spot_position(symbol, quantity, "manual")
        
        try:
            self._log(f"Закрываем фьючерсную позицию: {symbol}")
            
            order_params = {
                "category": category,
                "symbol": symbol,
                "side": "Sell",
                "orderType": "Market",
                "qty": str(round(quantity, 4)),
                "timeInForce": "GTC",
                "reduceOnly": True
            }
            
            order = await self._request("POST", "/v5/order/create", order_params)
            
            if order and order.get('retCode') == 0:
                if symbol in self.active_positions:
                    del self.active_positions[symbol]
                    self._save_bot_positions()
                
                self._log(f"✅ Позиция закрыта: {symbol}")
                return True
            else:
                error_msg = order.get('retMsg', 'Unknown') if order else 'No response'
                self._log(f"Ошибка закрытия: {error_msg}")
                return False
                
        except Exception as e:
            self._log(f"Ошибка закрытия {symbol}: {e}")
            return False
    
    async def _get_current_price(self, symbol: str) -> Optional[float]:
        try:
            response = await self._public_request("/v5/market/tickers", {"category": "spot", "symbol": symbol})
            
            if response and response.get('retCode') == 0 and response['result']['list']:
                return float(response['result']['list'][0]['lastPrice'])
        except Exception as e:
            self._log(f"Ошибка получения цены {symbol}: {e}")
        
        return None
    
    async def _get_account_balance(self) -> float:
        try:
            response = await self._request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"})
            if response and response.get('retCode') == 0:
                return float(response['result']['list'][0]['totalEquity'])
        except Exception as e:
            self._log(f"Ошибка получения баланса: {e}")
        
        return 0.0
    
    async def _get_spot_balance(self, coin: str) -> Optional[float]:
        """Получить баланс конкретной монеты для спота"""
        try:
            response = await self._request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"})
            if response and response.get('retCode') == 0:
                for account in response['result']['list']:
                    for coin_data in account.get('coin', []):
                        if coin_data.get('coin') == coin:
                            free_balance = float(coin_data.get('availableToWithdraw', 0))
                            if free_balance > 0:
                                return free_balance
        except Exception as e:
            self._log(f"Ошибка получения баланса {coin}: {e}")
        return None
    
    async def _check_futures_available(self, symbol: str) -> bool:
        return symbol in self.futures_symbols
    
    async def _get_max_leverage(self, symbol: str) -> int:
        """Получить максимальное доступное плечо для символа"""
        try:
            response = await self._public_request("/v5/market/instruments-info", {
                "category": "linear",
                "symbol": symbol
            })
            if response and response.get('retCode') == 0:
                items = response.get('result', {}).get('list', [])
                if items:
                    leverage_filter = items[0].get('leverageFilter', {})
                    max_lev = leverage_filter.get('maxLeverage', '25')
                    return int(float(max_lev))
        except Exception as e:
            self._log(f"Ошибка получения макс плеча: {e}")
        return 25
    
    async def _set_leverage(self, symbol: str, leverage: int) -> int:
        """Установить плечо. Если запрошенное недоступно - использует максимальное.
        Возвращает фактически установленное плечо."""
        try:
            params = {
                "category": "linear",
                "symbol": symbol,
                "buyLeverage": str(leverage),
                "sellLeverage": str(leverage)
            }
            response = await self._request("POST", "/v5/position/set-leverage", params)
            
            if response:
                ret_code = response.get('retCode', 0)
                ret_msg = response.get('retMsg', '')
                
                if ret_code == 0 or 'not modified' in ret_msg.lower():
                    self._log(f"Плечо {leverage}x установлено для {symbol}")
                    return leverage
                
                if ret_code == 110043 or 'leverage' in ret_msg.lower():
                    max_lev = await self._get_max_leverage(symbol)
                    if max_lev < leverage:
                        self._log(f"{symbol}: запрошено {leverage}x, макс {max_lev}x - использую {max_lev}x")
                        
                        params['buyLeverage'] = str(max_lev)
                        params['sellLeverage'] = str(max_lev)
                        response2 = await self._request("POST", "/v5/position/set-leverage", params)
                        
                        if response2 and response2.get('retCode') == 0:
                            self._log(f"Плечо {max_lev}x установлено для {symbol}")
                            return max_lev
                        return max_lev
                
                self._log(f"Ошибка установки плеча для {symbol}: {ret_msg}")
            
            return leverage
        except Exception as e:
            self._log(f"Исключение при установке плеча: {e}")
            return leverage
    
    def get_position(self, symbol: str) -> Optional[dict]:
        return self.active_positions.get(symbol)
    
    def remove_position(self, symbol: str):
        if symbol in self.active_positions:
            del self.active_positions[symbol]
    
    def _load_bot_positions(self) -> set:
        """Загрузить список позиций открытых ботом"""
        try:
            import json
            with open('data/bot_positions.json', 'r') as f:
                data = json.load(f)
                return set(data.get('positions', []))
        except:
            return set()
    
    def _save_bot_positions(self):
        """Сохранить список позиций открытых ботом"""
        try:
            import json
            import os
            os.makedirs('data', exist_ok=True)
            
            positions = list(self.active_positions.keys())
            with open('data/bot_positions.json', 'w') as f:
                json.dump({'positions': positions}, f)
        except Exception as e:
            self._log(f"Ошибка сохранения позиций: {e}")
    
    def register_bot_position(self, symbol: str):
        """Зарегистрировать позицию как открытую ботом"""
        self._save_bot_positions()
    
    def unregister_bot_position(self, symbol: str):
        """Удалить позицию из списка бота"""
        if symbol in self.active_positions:
            del self.active_positions[symbol]
        self._save_bot_positions()
    
    async def close_foreign_positions(self) -> int:
        """Закрыть только позиции НЕ открытые ботом"""
        closed = 0
        bot_positions = self._load_bot_positions()
        
        try:
            response = await self._request("GET", "/v5/position/list", {
                "category": "linear",
                "settleCoin": "USDT"
            })
            
            if response and response.get('retCode') == 0:
                positions = response['result'].get('list', [])
                for pos in positions:
                    size = float(pos.get('size', 0))
                    if size > 0:
                        symbol = pos['symbol']
                        
                        if symbol in bot_positions:
                            self._log(f"Пропускаем позицию бота: {symbol}")
                            continue
                        
                        side = "Sell" if pos['side'] == "Buy" else "Buy"
                        
                        try:
                            close_params = {
                                "category": "linear",
                                "symbol": symbol,
                                "side": side,
                                "orderType": "Market",
                                "qty": str(size),
                                "reduceOnly": True
                            }
                            result = await self._request("POST", "/v5/order/create", close_params)
                            if result and result.get('retCode') == 0:
                                self._log(f"Закрыта ЧУЖАЯ позиция: {symbol} ({size})")
                                closed += 1
                        except Exception as e:
                            self._log(f"Ошибка закрытия {symbol}: {e}")
                
                if closed > 0:
                    self._log(f"Закрыто {closed} чужих позиций при старте")
                    
        except Exception as e:
            self._log(f"Ошибка получения позиций: {e}")
        
        return closed
    
    async def _set_bybit_trading_stops(self, symbol: str, entry_price: float):
        params = {
            "category": "linear",
            "symbol": symbol,
            "positionIdx": 0
        }
        
        stops_set = []
        leverage = max(1, self.leverage)
        
        if self.sl_enabled and self.sl_percent > 0:
            price_move_pct = self.sl_percent / leverage
            sl_price = entry_price * (1 - price_move_pct / 100)
            params["stopLoss"] = str(round(sl_price, 8))
            params["slTriggerBy"] = "LastPrice"
            stops_set.append(f"SL: -{self.sl_percent}% P&L (цена -{price_move_pct:.2f}%)")
        
        if self.tp_enabled and self.tp_percent > 0:
            price_move_pct = self.tp_percent / leverage
            tp_price = entry_price * (1 + price_move_pct / 100)
            params["takeProfit"] = str(round(tp_price, 8))
            params["tpTriggerBy"] = "LastPrice"
            stops_set.append(f"TP: +{self.tp_percent}% P&L (цена +{price_move_pct:.2f}%)")
        
        if self.trailing_enabled and self.trailing_callback > 0:
            trailing_distance = entry_price * (self.trailing_callback / 100)
            params["trailingStop"] = str(round(trailing_distance, 8))
            
            if self.trailing_activation > 0:
                active_price = entry_price * (1 + self.trailing_activation / 100)
                params["activePrice"] = str(round(active_price, 8))
                stops_set.append(f"Trail: +{self.trailing_activation}% цены актив, {self.trailing_callback}% цены callback")
            else:
                stops_set.append(f"Trail: {self.trailing_callback}% цены callback")
        
        if len(params) > 3:
            try:
                response = await self._request("POST", "/v5/position/trading-stop", params)
                
                if response and response.get('retCode') == 0:
                    self._log(f"🛡️ Bybit защита установлена: {', '.join(stops_set)}")
                else:
                    error_msg = response.get('retMsg', 'Unknown') if response else 'No response'
                    self._log(f"Ошибка установки защиты: {error_msg}")
            except Exception as e:
                self._log(f"Ошибка Bybit trading-stop: {e}")
        else:
            self._log("Защита отключена в настройках")
