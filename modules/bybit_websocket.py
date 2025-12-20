import asyncio
import json
import time
import hmac
import hashlib
import os
from typing import Optional, Dict, Callable, Set
import aiohttp
from utils.logger import get_logger


class BybitWebSocketClient:
    """WebSocket клиент для Bybit v5 API
    
    Подписки на приватные каналы:
    - position: обновления позиций
    - order: обновления ордеров
    - execution: исполнения сделок
    - wallet: баланс кошелька
    
    Trade WebSocket:
    - order.create: создание ордера через WebSocket (быстрее REST!)
    """
    
    def __init__(self, api_key: str, api_secret: str, testnet: bool = False, proxy: str = None):
        self.api_key = api_key
        self.api_secret = api_secret
        self.testnet = testnet
        self.proxy = proxy
        self.logger = get_logger('BybitWS')
        
        if testnet:
            self.ws_url = "wss://stream-testnet.bybit.com/v5/private"
            self.ws_public_url = "wss://stream-testnet.bybit.com/v5/public/linear"
            self.ws_trade_url = "wss://stream-testnet.bybit.com/v5/trade"
        else:
            self.ws_url = "wss://stream.bybit.com/v5/private"
            self.ws_public_url = "wss://stream.bybit.com/v5/public/linear"
            self.ws_trade_url = "wss://stream.bybit.com/v5/trade"
        
        self.ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self.ws_public: Optional[aiohttp.ClientWebSocketResponse] = None
        self.ws_trade: Optional[aiohttp.ClientWebSocketResponse] = None
        self.session: Optional[aiohttp.ClientSession] = None
        
        self.running = False
        self.authenticated = False
        self.trade_authenticated = False
        self.reconnect_attempts = 0
        self.max_reconnect_attempts = 10
        self.reconnect_delay = 1
        
        self.positions: Dict[str, dict] = {}
        self.prices: Dict[str, float] = {}
        self.wallet_balance: float = 0.0
        self.subscribed_tickers: Set[str] = set()
        
        self.pending_orders: Dict[str, asyncio.Future] = {}
        self.order_counter = 0
        
        self.on_position_update: Optional[Callable] = None
        self.on_order_update: Optional[Callable] = None
        self.on_execution: Optional[Callable] = None
        self.on_price_update: Optional[Callable] = None
        self.on_wallet_update: Optional[Callable] = None
        
        self._ping_task: Optional[asyncio.Task] = None
        self._receive_task: Optional[asyncio.Task] = None
        self._public_receive_task: Optional[asyncio.Task] = None
        self._trade_receive_task: Optional[asyncio.Task] = None
        self._trade_ping_task: Optional[asyncio.Task] = None
    
    def _generate_auth_signature(self) -> tuple:
        """Генерация подписи для WebSocket аутентификации"""
        expires = int((time.time() + 10) * 1000)
        signature = hmac.new(
            self.api_secret.encode('utf-8'),
            f"GET/realtime{expires}".encode('utf-8'),
            hashlib.sha256
        ).hexdigest()
        return expires, signature
    
    async def connect(self):
        """Подключение к WebSocket"""
        self.running = True
        
        try:
            connector = aiohttp.TCPConnector(ssl=True)
            self.session = aiohttp.ClientSession(connector=connector)
            
            self.logger.info(f"Подключение к Bybit WebSocket...")
            self.ws = await self.session.ws_connect(
                self.ws_url,
                proxy=self.proxy,
                heartbeat=20,
                receive_timeout=30
            )
            
            await self._authenticate()
            
            if self.authenticated:
                await self._subscribe_private_channels()
                
                self._ping_task = asyncio.create_task(self._ping_loop())
                self._receive_task = asyncio.create_task(self._receive_loop())
                
                self.reconnect_attempts = 0
                self.logger.info("WebSocket подключен и аутентифицирован")
                
        except Exception as e:
            self.logger.error(f"Ошибка подключения WebSocket: {e}")
            await self._handle_reconnect()
    
    async def connect_public(self):
        """Подключение к публичному WebSocket для тикеров"""
        try:
            if not self.session:
                self.session = aiohttp.ClientSession()
            
            self.logger.info("Подключение к публичному WebSocket...")
            self.ws_public = await self.session.ws_connect(
                self.ws_public_url,
                proxy=self.proxy,
                heartbeat=20,
                receive_timeout=30
            )
            
            self._public_receive_task = asyncio.create_task(self._public_receive_loop())
            self.logger.info("Публичный WebSocket подключен")
            
        except Exception as e:
            self.logger.error(f"Ошибка публичного WebSocket: {e}")
    
    async def _authenticate(self):
        """Аутентификация на WebSocket"""
        expires, signature = self._generate_auth_signature()
        
        auth_msg = {
            "op": "auth",
            "args": [self.api_key, expires, signature]
        }
        
        await self.ws.send_json(auth_msg)
        
        try:
            msg = await asyncio.wait_for(self.ws.receive(), timeout=5)
            if msg.type == aiohttp.WSMsgType.TEXT:
                data = json.loads(msg.data)
                if data.get("success"):
                    self.authenticated = True
                    self.logger.info("WebSocket аутентификация успешна")
                else:
                    self.logger.error(f"Ошибка аутентификации: {data}")
        except asyncio.TimeoutError:
            self.logger.error("Таймаут аутентификации")
    
    async def _subscribe_private_channels(self):
        """Подписка на приватные каналы"""
        channels = ["position", "order", "execution", "wallet"]
        
        subscribe_msg = {
            "op": "subscribe",
            "args": channels
        }
        
        await self.ws.send_json(subscribe_msg)
        self.logger.info(f"Подписка на каналы: {channels}")
    
    async def subscribe_ticker(self, symbol: str):
        """Подписка на тикер для получения цены в реальном времени"""
        if symbol in self.subscribed_tickers:
            return
        
        if self.ws_public and not self.ws_public.closed:
            subscribe_msg = {
                "op": "subscribe",
                "args": [f"tickers.{symbol}"]
            }
            await self.ws_public.send_json(subscribe_msg)
            self.subscribed_tickers.add(symbol)
            self.logger.debug(f"Подписка на тикер: {symbol}")
    
    async def unsubscribe_ticker(self, symbol: str):
        """Отписка от тикера"""
        if symbol not in self.subscribed_tickers:
            return
        
        if self.ws_public and not self.ws_public.closed:
            unsubscribe_msg = {
                "op": "unsubscribe",
                "args": [f"tickers.{symbol}"]
            }
            await self.ws_public.send_json(unsubscribe_msg)
            self.subscribed_tickers.discard(symbol)
    
    async def _ping_loop(self):
        """Отправка ping для поддержания соединения"""
        while self.running and self.ws and not self.ws.closed:
            try:
                await self.ws.send_json({"op": "ping"})
                await asyncio.sleep(20)
            except Exception as e:
                self.logger.warning(f"Ping error: {e}")
                break
    
    async def _receive_loop(self):
        """Получение сообщений с приватного WebSocket"""
        while self.running and self.ws and not self.ws.closed:
            try:
                msg = await self.ws.receive()
                
                if msg.type == aiohttp.WSMsgType.TEXT:
                    await self._handle_message(json.loads(msg.data))
                elif msg.type == aiohttp.WSMsgType.CLOSED:
                    self.logger.warning("WebSocket закрыт")
                    break
                elif msg.type == aiohttp.WSMsgType.ERROR:
                    self.logger.error(f"WebSocket error: {msg.data}")
                    break
                    
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                self.logger.error(f"Receive error: {e}")
                break
        
        if self.running:
            await self._handle_reconnect()
    
    async def _public_receive_loop(self):
        """Получение сообщений с публичного WebSocket (тикеры)"""
        while self.running and self.ws_public and not self.ws_public.closed:
            try:
                msg = await self.ws_public.receive()
                
                if msg.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(msg.data)
                    await self._handle_ticker_message(data)
                elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    break
                    
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                self.logger.error(f"Public receive error: {e}")
                break
        
        if self.running:
            self.logger.warning("Публичный WebSocket отключен, переподключение...")
            await self._reconnect_public()
    
    async def _handle_message(self, data: dict):
        """Обработка сообщений с приватного WebSocket"""
        topic = data.get("topic", "")
        
        if topic == "position":
            await self._handle_position(data.get("data", []))
        elif topic == "order":
            await self._handle_order(data.get("data", []))
        elif topic == "execution":
            await self._handle_execution(data.get("data", []))
        elif topic == "wallet":
            await self._handle_wallet(data.get("data", []))
        elif data.get("op") == "pong":
            pass
        elif data.get("op") == "subscribe":
            if data.get("success"):
                self.logger.debug(f"Подписка подтверждена: {data.get('conn_id')}")
    
    async def _handle_ticker_message(self, data: dict):
        """Обработка тикеров"""
        topic = data.get("topic", "")
        if topic.startswith("tickers."):
            ticker_data = data.get("data", {})
            symbol = ticker_data.get("symbol")
            last_price = ticker_data.get("lastPrice")
            
            if symbol and last_price:
                self.prices[symbol] = float(last_price)
                
                if self.on_price_update:
                    await self.on_price_update(symbol, float(last_price))
    
    async def _handle_position(self, positions: list):
        """Обработка обновлений позиций"""
        for pos in positions:
            symbol = pos.get("symbol")
            size = float(pos.get("size", 0))
            
            if size > 0:
                self.positions[symbol] = {
                    "symbol": symbol,
                    "side": pos.get("side"),
                    "size": size,
                    "entry_price": float(pos.get("avgPrice", 0)),
                    "mark_price": float(pos.get("markPrice", 0)),
                    "unrealised_pnl": float(pos.get("unrealisedPnl", 0)),
                    "leverage": pos.get("leverage"),
                    "liq_price": float(pos.get("liqPrice", 0)) if pos.get("liqPrice") else None,
                    "updated_at": time.time()
                }
                
                await self.subscribe_ticker(symbol)
            else:
                if symbol in self.positions:
                    del self.positions[symbol]
                    await self.unsubscribe_ticker(symbol)
            
            if self.on_position_update:
                await self.on_position_update(symbol, self.positions.get(symbol))
        
        self.logger.debug(f"Позиции обновлены: {len(self.positions)} активных")
    
    async def _handle_order(self, orders: list):
        """Обработка обновлений ордеров"""
        for order in orders:
            if self.on_order_update:
                await self.on_order_update(order)
            
            status = order.get("orderStatus")
            symbol = order.get("symbol")
            self.logger.debug(f"Ордер {symbol}: {status}")
    
    async def _handle_execution(self, executions: list):
        """Обработка исполнений"""
        for exec_data in executions:
            if self.on_execution:
                await self.on_execution(exec_data)
            
            symbol = exec_data.get("symbol")
            side = exec_data.get("side")
            qty = exec_data.get("execQty")
            price = exec_data.get("execPrice")
            self.logger.info(f"Исполнение: {side} {qty} {symbol} @ {price}")
    
    async def _handle_wallet(self, wallet_data: list):
        """Обработка баланса"""
        for wallet in wallet_data:
            coins = wallet.get("coin", [])
            for coin in coins:
                if coin.get("coin") == "USDT":
                    self.wallet_balance = float(coin.get("walletBalance", 0))
                    
                    if self.on_wallet_update:
                        await self.on_wallet_update(self.wallet_balance)
                    break
    
    async def _handle_reconnect(self):
        """Переподключение при разрыве приватного канала"""
        if not self.running:
            return
        
        self.reconnect_attempts += 1
        
        if self.reconnect_attempts > self.max_reconnect_attempts:
            self.logger.error("Превышено максимальное число попыток переподключения")
            return
        
        delay = min(self.reconnect_delay * (2 ** self.reconnect_attempts), 60)
        self.logger.warning(f"Переподключение через {delay}с (попытка {self.reconnect_attempts})")
        
        await asyncio.sleep(delay)
        
        await self._cleanup_connections()
        await self.connect()
        await self.connect_public()
    
    async def _reconnect_public(self):
        """Переподключение публичного WebSocket"""
        if not self.running:
            return
        
        try:
            if self.ws_public and not self.ws_public.closed:
                await self.ws_public.close()
            
            await asyncio.sleep(2)
            
            if not self.session or self.session.closed:
                self.session = aiohttp.ClientSession()
            
            self.ws_public = await self.session.ws_connect(
                self.ws_public_url,
                proxy=self.proxy,
                heartbeat=20,
                receive_timeout=30
            )
            
            for symbol in self.subscribed_tickers.copy():
                subscribe_msg = {
                    "op": "subscribe",
                    "args": [f"tickers.{symbol}"]
                }
                await self.ws_public.send_json(subscribe_msg)
            
            self._public_receive_task = asyncio.create_task(self._public_receive_loop())
            self.logger.info("Публичный WebSocket переподключен")
            
        except Exception as e:
            self.logger.error(f"Ошибка переподключения публичного WS: {e}")
            await asyncio.sleep(5)
            if self.running:
                asyncio.create_task(self._reconnect_public())
    
    async def connect_trade(self):
        """Подключение к Trade WebSocket для БЫСТРОЙ отправки ордеров"""
        try:
            if not self.session or self.session.closed:
                self.session = aiohttp.ClientSession()
            
            self.logger.info("Подключение к Trade WebSocket...")
            self.ws_trade = await self.session.ws_connect(
                self.ws_trade_url,
                proxy=self.proxy,
                heartbeat=20,
                receive_timeout=30
            )
            
            expires, signature = self._generate_auth_signature()
            auth_msg = {
                "op": "auth",
                "args": [self.api_key, expires, signature]
            }
            await self.ws_trade.send_json(auth_msg)
            
            try:
                msg = await asyncio.wait_for(self.ws_trade.receive(), timeout=5)
                if msg.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(msg.data)
                    if data.get("success") or data.get("retCode") == 0 or data.get("ret_code") == 0:
                        self.trade_authenticated = True
                        self._trade_receive_task = asyncio.create_task(self._trade_receive_loop())
                        self._trade_ping_task = asyncio.create_task(self._trade_ping_loop())
                        self.logger.info("Trade WebSocket подключен - БЫСТРЫЕ ОРДЕРА!")
                    else:
                        self.logger.error(f"Trade auth failed: {data}")
            except asyncio.TimeoutError:
                self.logger.error("Trade auth timeout")
                
        except Exception as e:
            self.logger.error(f"Ошибка Trade WebSocket: {e}")
    
    async def _trade_receive_loop(self):
        """Получение ответов от Trade WebSocket"""
        while self.running and self.ws_trade and not self.ws_trade.closed:
            try:
                msg = await self.ws_trade.receive()
                if msg.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(msg.data)
                    await self._handle_trade_response(data)
                elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    break
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                self.logger.error(f"Trade receive error: {e}")
                break
        
        if self.running:
            self.trade_authenticated = False
            await asyncio.sleep(2)
            await self.connect_trade()
    
    async def _trade_ping_loop(self):
        """Ping для Trade WebSocket"""
        while self.running and self.ws_trade and not self.ws_trade.closed:
            try:
                await self.ws_trade.send_json({"op": "ping"})
                await asyncio.sleep(20)
            except:
                break
    
    async def _handle_trade_response(self, data: dict):
        """Обработка ответа на ордер"""
        req_id = data.get("reqId") or data.get("req_id")
        if req_id and req_id in self.pending_orders:
            future = self.pending_orders.pop(req_id)
            if not future.done():
                future.set_result(data)
        elif data.get("op") == "pong":
            pass
        elif data.get("op") == "auth":
            pass
        else:
            self.logger.debug(f"Trade WS: {data}")
    
    async def place_order_fast(self, symbol: str, side: str, qty: str, 
                                order_type: str = "Market", price: str = None) -> Optional[dict]:
        """БЫСТРОЕ размещение ордера через Trade WebSocket (~10-20ms вместо 50-100ms REST)"""
        if not self.trade_authenticated or not self.ws_trade or self.ws_trade.closed:
            self.logger.warning("Trade WS не подключен, используйте REST")
            return None
        
        self.order_counter += 1
        req_id = f"ws-order-{self.order_counter}-{int(time.time()*1000)}"
        
        timestamp = str(int(time.time() * 1000))
        
        order_args = {
            "category": "linear",
            "symbol": symbol,
            "side": side,
            "orderType": order_type,
            "qty": qty,
            "timeInForce": "GTC",
            "marketUnit": "quoteCoin"
        }
        
        if price and order_type == "Limit":
            order_args["price"] = price
        
        order_msg = {
            "reqId": req_id,
            "header": {
                "X-BAPI-TIMESTAMP": timestamp,
                "X-BAPI-RECV-WINDOW": "5000"
            },
            "op": "order.create",
            "args": [order_args]
        }
        
        future = asyncio.get_event_loop().create_future()
        self.pending_orders[req_id] = future
        
        try:
            start = time.time()
            await self.ws_trade.send_json(order_msg)
            
            result = await asyncio.wait_for(future, timeout=3.0)
            elapsed = (time.time() - start) * 1000
            
            if result.get("retCode") == 0:
                self.logger.info(f"WS ORDER OK! {symbol} {side} {elapsed:.0f}ms")
                return result
            else:
                self.logger.warning(f"WS ORDER FAIL: {result.get('retMsg')}")
                return None
                
        except asyncio.TimeoutError:
            self.pending_orders.pop(req_id, None)
            self.logger.error("WS ORDER TIMEOUT")
            return None
        except Exception as e:
            self.pending_orders.pop(req_id, None)
            self.logger.error(f"WS ORDER ERROR: {e}")
            return None
    
    @property
    def is_trade_connected(self) -> bool:
        """Проверка подключения Trade WebSocket"""
        return self.ws_trade is not None and not self.ws_trade.closed and self.trade_authenticated
    
    async def _cleanup_connections(self):
        """Очистка соединений"""
        if self._ping_task:
            self._ping_task.cancel()
        if self._receive_task:
            self._receive_task.cancel()
        if self._public_receive_task:
            self._public_receive_task.cancel()
        if self._trade_receive_task:
            self._trade_receive_task.cancel()
        if self._trade_ping_task:
            self._trade_ping_task.cancel()
        
        if self.ws and not self.ws.closed:
            await self.ws.close()
        if self.ws_public and not self.ws_public.closed:
            await self.ws_public.close()
        if self.ws_trade and not self.ws_trade.closed:
            await self.ws_trade.close()
        
        if self.session and not self.session.closed:
            await self.session.close()
            self.session = None
        
        self.authenticated = False
        self.trade_authenticated = False
    
    async def close(self):
        """Закрытие WebSocket соединения"""
        self.running = False
        await self._cleanup_connections()
        
        if self.session:
            await self.session.close()
        
        self.logger.info("WebSocket соединение закрыто")
    
    def get_position(self, symbol: str) -> Optional[dict]:
        """Получить позицию по символу"""
        return self.positions.get(symbol)
    
    def get_price(self, symbol: str) -> Optional[float]:
        """Получить последнюю цену по символу"""
        return self.prices.get(symbol)
    
    def get_all_positions(self) -> Dict[str, dict]:
        """Получить все активные позиции"""
        return self.positions.copy()
    
    @property
    def is_connected(self) -> bool:
        """Проверка подключения"""
        return self.ws is not None and not self.ws.closed and self.authenticated
