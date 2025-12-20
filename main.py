import asyncio
import sys
import os
from datetime import datetime
from pathlib import Path

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

import yaml
def load_credentials_from_settings():
    """Load credentials from settings.yaml if not in environment"""
    try:
        with open('settings.yaml', 'r') as f:
            cfg = yaml.safe_load(f) or {}
        creds = cfg.get('credentials', {})
        api = cfg.get('api', {})
        
        if creds.get('bybit_api_key') and not os.getenv('BYBIT_API_KEY'):
            os.environ['BYBIT_API_KEY'] = creds['bybit_api_key']
        if creds.get('bybit_api_secret') and not os.getenv('BYBIT_API_SECRET'):
            os.environ['BYBIT_API_SECRET'] = creds['bybit_api_secret']
        if creds.get('telegram_chat_id') and not os.getenv('TELEGRAM_CHAT_ID'):
            os.environ['TELEGRAM_CHAT_ID'] = creds['telegram_chat_id']
        
        # Load proxy settings from api section
        if api.get('bithumb_proxy'):
            os.environ['BITHUMB_PROXY_URL'] = api['bithumb_proxy']
        if api.get('bybit_proxy') and not os.getenv('PROXY_URL'):
            os.environ['PROXY_URL'] = api['bybit_proxy']
        if api.get('upbit_proxy'):
            os.environ['UPBIT_PROXY_URL'] = api['upbit_proxy']
        
        # Fallback to old credentials.proxy_url
        if creds.get('proxy_url') and not os.getenv('PROXY_URL'):
            os.environ['PROXY_URL'] = creds['proxy_url']
    except Exception:
        pass

load_credentials_from_settings()

from modules.settings import settings
from modules.candidate_manager import CandidateManager
from modules.signal_coordinator import SignalCoordinator
from modules.detectors.orderbook_detector import OrderbookDetector
from modules.detectors.bithumb_detector import BithumbMarketsDetector, BithumbOrderbookDetector
from modules.detectors.fast_list_detector import FastListDetector
from modules.detectors.fast_bithumb_detector import FastBithumbDetector
from modules.telegram_notifier import TelegramNotifier
from modules.execution import BybitExecutor
from modules.risk_manager import RiskManager
from modules.simulation import SimulationEngine
from modules.backtest import BacktestEngine
from modules.database import db
from modules.token_info import TokenInfoCollector
from modules.admin_bot import AdminBot
from utils.logger import get_logger, TradingLogger
from utils.display import Colors as C, print_banner, clear_screen

trading_logger = TradingLogger({'save_to_file': True, 'log_file': 'point_hedge.log', 'log_trades': True, 'level': 'DEBUG'})

class PointHedgeSniper:
    def __init__(self):
        self.settings = settings
        self.logger = get_logger('PointHedge')
        
        self.mode = self.settings.mode.current.lower()
        
        self._build_legacy_config()
        
        self.candidate_manager = CandidateManager(self.config, self.settings)
        self.token_info = TokenInfoCollector(self.config)
        
        self.telegram = TelegramNotifier(
            bot_token=self.settings.telegram.bot_token,
            chat_id=self.settings.telegram.chat_id,
            enabled=self.settings.telegram.enabled
        )
        
        self.executor = BybitExecutor(self.config, telegram=self.telegram, candidate_manager=self.candidate_manager)
        self.risk_manager = RiskManager(self.config, self.executor, telegram=self.telegram)
        
        self.simulation = None
        self.backtest = None
        
        cross_exchange_cfg = {
            'enabled': self.settings.cross_exchange.enabled,
            'max_gain_after_first_listing_percent': self.settings.cross_exchange.max_gain_after_first_listing_percent,
            'tracking_hours': self.settings.cross_exchange.tracking_hours
        }
        
        signal_logic_cfg = self._load_signal_logic_settings()
        
        self.signal_coordinator = SignalCoordinator(
            self.on_buy_signal,
            can_trade_check=self._can_trade_wrapper,
            telegram_notifier=self.telegram,
            cross_exchange_config=cross_exchange_cfg,
            signal_logic_config=signal_logic_cfg
        )
        self.signal_coordinator.is_trade_mode = (self.mode == 'trade')
        
        self.admin_bot = AdminBot(
            settings_manager=self.settings,
            signal_coordinator=self.signal_coordinator,
            telegram_notifier=self.telegram,
            candidate_manager=self.candidate_manager
        )
        self.admin_bot.sniper = self
        self.executor.admin_bot = self.admin_bot
        
        self.detectors = []
        
        self.stop_event = asyncio.Event()
        self.active_positions = []
        
        self.total_checks = 0
        self.start_time = None
    
    def _load_signal_logic_settings(self) -> dict:
        """Загрузить настройки логики сигналов из settings.yaml"""
        try:
            import yaml
            with open('settings.yaml', 'r', encoding='utf-8') as f:
                raw = yaml.safe_load(f) or {}
            logic = raw.get('signal_logic', {})
            return {
                'min_position_time_seconds': logic.get('min_position_time_seconds', 120),
                'max_gain_threshold': logic.get('max_gain_threshold', 60),
                'tracking_hours': logic.get('tracking_hours', 24)
            }
        except:
            return {'min_position_time_seconds': 120, 'max_gain_threshold': 60, 'tracking_hours': 24}
    
    def _build_legacy_config(self):
        """Создание legacy config для обратной совместимости"""
        self.config = {
            'bybit': {
                'api_key': os.getenv('BYBIT_API_KEY', ''),
                'api_secret': os.getenv('BYBIT_API_SECRET', ''),
                'testnet': self.settings.bybit.testnet,
                'account_type': self.settings.bybit.account_type
            },
            'execution': {
                'position_size_usdt': self.settings.execution['position_size_usdt'],
                'prefer_futures': self.settings.execution['prefer_futures'],
                'default_leverage': self.settings.execution['leverage']
            },
            'detectors': {
                'orderbook': {
                    'enabled': self.settings.detectors['orderbook_upbit'].enabled,
                    'requests_per_second': self.settings.detectors['orderbook_upbit'].requests_per_sec,
                    'log_interval': self.settings.logging['detector_log_interval']
                },
                'cdn': {
                    'enabled': self.settings.detectors['cdn_upbit'].enabled,
                    'requests_per_second': self.settings.detectors['cdn_upbit'].requests_per_sec,
                    'log_interval': self.settings.logging['detector_log_interval']
                },
                'news': {
                    'enabled': self.settings.detectors['markets_upbit'].enabled,
                    'interval': self.settings.detectors['markets_upbit'].interval_sec,
                    'log_interval': self.settings.logging['detector_log_interval']
                },
                'news_scraper': {
                    'enabled': self.settings.detectors['news'].enabled,
                    'interval': self.settings.detectors['news'].interval_sec
                },
                'markets_bithumb': self.settings.detectors['markets_bithumb'],
                'orderbook_bithumb': self.settings.detectors['orderbook_bithumb']
            },
            'filters': {
                'blacklist_coins': self.settings.tokens.blacklist,
                'max_candidates': self.settings.tokens.max_candidates
            },
            'risk': {
                'panic_sell_threshold': self.settings.stop_loss.percent,
                'stagnant_time_seconds': self.settings.time_exit.stagnant_seconds,
                'stagnant_price_threshold': self.settings.time_exit.stagnant_threshold_percent,
                'stop_loss': {
                    'enabled': self.settings.stop_loss.enabled,
                    'percent': self.settings.stop_loss.percent,
                    'mode': getattr(self.settings.stop_loss, 'mode', 'position')
                },
                'trailing_stop': {
                    'activation_percent': self.settings.trailing_stop.activation_percent,
                    'callback_rate': self.settings.trailing_stop.callback_percent
                }
            }
        }
    
    def _can_trade_wrapper(self, symbol: str):
        """Обертка для проверки возможности торговли"""
        if not self.settings.is_token_allowed(symbol):
            return False, "В черном списке или не в белом"
        
        if self.settings.universe_mode == 'all_krw':
            return True, "all_krw режим - пробуем купить любой токен"
        
        return self.candidate_manager.can_trade(symbol)
    
    def log(self, module: str, message: str, status: str = "INFO"):
        now = datetime.now().strftime("%H:%M:%S")
        full_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        if status == "INFO": color = C.BLUE
        elif status == "OK": color = C.GREEN
        elif status == "WARN": color = C.YELLOW
        elif status == "ALARM": color = C.RED + C.BOLD
        elif status == "ERROR": color = C.RED
        else: color = C.END
        
        print(f"{C.DIM}[{now}]{C.END} {C.BOLD}[{module:^10}]{C.END} {color}{message}{C.END}", flush=True)
        
        try:
            log_dir = Path(__file__).parent / 'logs'
            log_dir.mkdir(exist_ok=True)
            with open(log_dir / 'point_hedge.log', 'a', encoding='utf-8') as f:
                f.write(f"[{full_time}] [{module:^10}] [{status}] {message}\n")
        except:
            pass
    
    async def on_cdn_detected(self, symbol: str):
        await self.signal_coordinator.on_cdn_signal(symbol)
    
    async def on_upbit_detected(self, symbol: str):
        await self.signal_coordinator.on_upbit_signal(symbol)
    
    async def on_bithumb_detected(self, symbol: str):
        await self.signal_coordinator.on_bithumb_signal(symbol)
    
    async def on_news_detected(self, symbol: str):
        await self.signal_coordinator.on_news_signal(symbol)
    
    async def on_upbit_non_tradeable(self, symbol: str, detection_ms: int = 0):
        """Листинг на Upbit но токена нет на Bybit - только уведомление"""
        asyncio.create_task(db.add_listing(symbol, "FAST", on_bybit=False))
        if self.telegram:
            self.telegram.upbit_listing(symbol, source="FAST", detection_ms=detection_ms, on_bybit=False)
    
    async def on_bithumb_non_tradeable(self, symbol: str, detection_ms: int = 0):
        """Листинг на Bithumb но токена нет на Bybit - только уведомление"""
        asyncio.create_task(db.add_listing(symbol, "FAST", on_bybit=False))
        if self.telegram:
            self.telegram.bithumb_listing(symbol, source="FAST", detection_ms=detection_ms, on_bybit=False)
    
    async def on_buy_signal(self, symbol: str, source: str, position_split: int = 1):
        is_trade = self.signal_coordinator.is_trade_mode
        
        print("\n")
        self.log("ALARM", f"!!! ЛИСТИНГ ОБНАРУЖЕН: {symbol} !!!", "ALARM")
        self.log("ALARM", f"!!! ИСТОЧНИК: {source} !!!", "ALARM")
        if position_split > 1:
            self.log("ALARM", f"!!! ОДНОВРЕМЕННО {position_split} ЛИСТИНГОВ - ДЕЛИМ ДЕПОЗИТ !!!", "ALARM")
        
        asyncio.create_task(db.add_listing(symbol, source, on_bybit=True))
        
        print(C.RED + "=" * 60 + C.END)
        
        if not is_trade:
            print(f"{C.CYAN}>>> [СИМУЛЯЦИЯ] ВИРТУАЛЬНАЯ ПОКУПКА: {symbol}USDT <<<{C.END}")
            print(f"{C.YELLOW}>>> ИСТОЧНИК: {source} <<<{C.END}")
            print(f"{C.CYAN}>>> ВРЕМЯ: {datetime.now()} <<<{C.END}")
            print(C.RED + "=" * 60 + C.END)
            
            if self.simulation:
                await self.simulation.simulate_buy(symbol, source)
            return
        
        split_info = f" (1/{position_split} депозита)" if position_split > 1 else ""
        print(f"{C.GREEN}>>> ОТКРЫВАЕМ ПОЗИЦИЮ: {symbol}USDT{split_info} <<<{C.END}")
        print(f"{C.YELLOW}>>> ИСТОЧНИК: {source} <<<{C.END}")
        print(f"{C.CYAN}>>> ВРЕМЯ: {datetime.now()} <<<{C.END}")
        print(C.RED + "=" * 60 + C.END)
        
        position = await self.executor.fast_execute_buy(symbol, position_split)
        
        if position:
            self.log("TRADE", f"ПОЗИЦИЯ ОТКРЫТА: {symbol}USDT{split_info}", "OK")
            self.active_positions.append(position)
            self.risk_manager.monitor_position(position)
            
            if self.telegram:
                self.telegram.trade_opened(
                    symbol, "BUY",
                    position.get('entry_price', 0),
                    self.settings.execution['position_size_usdt'],
                    "Bybit"
                )
        else:
            self.log("TRADE", f"Не удалось открыть позицию: {symbol}", "ERROR")
            if self.telegram:
                self.telegram.error(f"Не удалось открыть позицию: {symbol}")
    
    async def collect_token_info(self, candidates: list):
        self.log("INFO", "Собираем информацию о токенах...", "INFO")
        
        fresh_candidates = []
        
        for sym in candidates[:20]:
            info = await self.token_info.collect_token_info(sym)
            
            if info.get('bybit_listing_date'):
                age = self.token_info.format_listing_age(info['bybit_listing_date'])
                priority = info.get('priority', 0)
                
                if priority >= 30:
                    fresh_candidates.append(sym)
                    self.log("TOKEN", f"{sym}: листинг Bybit {age} | приоритет: {priority}", "OK")
                
                await db.save_token_info(
                    sym,
                    info.get('bybit_listing_date'),
                    info.get('volume_24h'),
                    info.get('priority', 0),
                    is_candidate=True
                )
            
            await asyncio.sleep(0.3)
        
        if fresh_candidates:
            self.log("INFO", f"Свежие кандидаты (<90д на Bybit): {', '.join(fresh_candidates[:5])}", "OK")
        
        return fresh_candidates
    
    async def initialize_detectors(self, candidates: list):
        fast_list = FastListDetector(
            self.config,
            candidates,
            self.on_upbit_detected,
            self.stop_event,
            non_tradeable_callback=self.on_upbit_non_tradeable,
            executor=self.executor
        )
        self.detectors.append(('UPBIT-FAST', fast_list))
        self.log("INIT", "БЫСТРЫЙ детектор Upbit (список токенов) включен", "OK")
        
        if self.settings.detectors['orderbook_upbit'].enabled:
            orderbook = OrderbookDetector(
                self.config,
                candidates,
                self.on_upbit_detected,
                self.stop_event
            )
            self.detectors.append(('UPBIT-API', orderbook))
            self.log("INIT", "Детектор стаканов Upbit включен", "OK")
        
        
        if self.settings.exchanges['bithumb'].enabled:
            fast_bithumb = FastBithumbDetector(
                self.config,
                candidates,
                self.on_bithumb_detected,
                self.stop_event,
                non_tradeable_callback=self.on_bithumb_non_tradeable,
                executor=self.executor,
                notifier=self.telegram
            )
            self.detectors.append(('BITHUMB-FAST', fast_bithumb))
            self.log("INIT", "БЫСТРЫЙ детектор Bithumb (список токенов) включен", "OK")
            
            if self.settings.detectors['markets_bithumb'].enabled:
                bithumb_markets = BithumbMarketsDetector(
                    self.config,
                    candidates,
                    self.on_bithumb_detected,
                    self.stop_event,
                    universe_mode=self.settings.universe_mode,
                    notifier=self.telegram
                )
                self.detectors.append(('BITHUMB-MARKETS', bithumb_markets))
                self.log("INIT", "Монитор рынков Bithumb включен", "OK")
            
            if self.settings.detectors['orderbook_bithumb'].enabled:
                bithumb_api = BithumbOrderbookDetector(
                    self.config,
                    candidates,
                    self.on_bithumb_detected,
                    self.stop_event,
                    notifier=self.telegram
                )
                self.detectors.append(('BITHUMB-API', bithumb_api))
                self.log("INIT", "Детектор стаканов Bithumb включен", "OK")
    
    async def run_detectors(self):
        tasks = []
        for name, detector in self.detectors:
            task = asyncio.create_task(detector.run(), name=name)
            tasks.append(task)
        
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        except asyncio.CancelledError:
            pass
    
    async def stats_reporter(self):
        while not self.stop_event.is_set():
            await asyncio.sleep(300)
            
            if not self.start_time:
                continue
            
            uptime = int((datetime.now() - self.start_time).total_seconds())
            hours = uptime // 3600
            mins = (uptime % 3600) // 60
            
            stats = await db.get_total_stats()
            total = stats.get('total_checked', 0) or 0
            listings = await db.get_listings(limit=5)
            
            self.log("STATS", f"Аптайм: {hours}ч {mins}м | Проверок: {total:,} | Листингов: {len(listings)}", "INFO")
    
    async def start(self):
        clear_screen()
        print_banner()
        
        self.log("INIT", "Point Hedge Sniper запускается...", "INFO")
        
        mode_display = {
            'trade': f"{C.RED}ТОРГОВЛЯ (РЕАЛЬНАЯ){C.END}",
            'simulation': f"{C.CYAN}СИМУЛЯЦИЯ (виртуальные сделки){C.END}",
            'backtest': f"{C.MAGENTA}БЭКТЕСТ (тестирование){C.END}"
        }
        print(f">>> РЕЖИМ: {mode_display.get(self.mode, self.mode)}")
        print("-" * 60)
        
        if self.mode == 'backtest':
            self.backtest = BacktestEngine(self.config, self.settings)
            await self.backtest.start()
            return
        
        db_ok = await db.connect()
        if db_ok:
            self.log("INIT", "База данных подключена", "OK")
        else:
            self.log("INIT", "БД недоступна, работаю без сохранения", "WARN")
        
        if self.settings.telegram.enabled:
            await self.telegram.start()
            self.log("INIT", "Telegram уведомления включены", "OK")
        
        await self.admin_bot.start()
        self.log("INIT", "Telegram админ-панель запущена", "OK")
        
        if self.mode == 'simulation':
            self.simulation = SimulationEngine(
                self.config, self.settings, self.telegram, self.signal_coordinator
            )
            self.signal_coordinator.simulation = self.simulation
            await self.simulation.start()
            self.log("INIT", "Движок симуляции запущен", "OK")
        
        candidates = await self.candidate_manager.get_candidates()
        
        if self.settings.tokens.whitelist:
            candidates = [c for c in candidates if c in self.settings.tokens.whitelist]
            self.log("INIT", f"Белый список: {len(self.settings.tokens.whitelist)} токенов", "INFO")
        
        if not candidates:
            self.log("ERROR", "Нет кандидатов для мониторинга!", "ERROR")
            self.log("INFO", "Проверьте интернет или API биржи", "WARN")
            return
        
        self.log("CORE", f"Кандидатов: {len(candidates)}", "WARN")
        
        if len(candidates) >= 5:
            top = candidates[:5]
            self.log("CORE", f"ТОП-5: {', '.join(top)}", "INFO")
        
        print("-" * 60)
        
        await self.collect_token_info(candidates)
        
        print("-" * 60)
        
        await self.initialize_detectors(candidates)
        
        if self.mode == 'trade':
            await self.executor.start()
            closed = await self.executor.close_foreign_positions()
            if closed > 0:
                self.log("INIT", f"Закрыто {closed} ЧУЖИХ позиций (ручных)", "WARN")
            await self.risk_manager.start()
        
        self.start_time = datetime.now()
        
        print("-" * 60)
        self.log("CORE", "МОНИТОРИНГ ЗАПУЩЕН!", "OK")
        self.log("CORE", "Ждем листинг на Upbit/Bithumb...", "INFO")
        
        if self.settings.cross_exchange.enabled:
            self.log("CORE", f"Защита: блок покупки если рост >{self.settings.cross_exchange.max_gain_after_first_listing_percent}%", "INFO")
        
        print("-" * 60)
        
        await self.admin_bot.send_startup_status()
        
        asyncio.create_task(self.stats_reporter())
        
        await self.run_detectors()
    
    async def stop(self):
        self.log("CORE", "Остановка...", "WARN")
        self.stop_event.set()
        
        if self.simulation:
            await self.simulation.stop()
        
        await self.admin_bot.stop()
        await self.telegram.stop()
        
        if self.mode == 'trade':
            await self.risk_manager.stop()
            await self.executor.stop()
        
        await db.close()
        
        self.log("CORE", "Остановлено", "OK")


async def main():
    mode = settings.mode.current.lower()
    print(f"\n>>> Режим из settings.yaml: {mode.upper()}")
    print(">>> Для смены режима используй Telegram админку или settings.yaml\n")
    
    sniper = PointHedgeSniper()
    sniper.mode = mode
    
    try:
        await sniper.start()
        
        while not sniper.stop_event.is_set():
            await asyncio.sleep(1)
            
    except KeyboardInterrupt:
        print(f"\n{C.RED}[SHUTDOWN] Выход...{C.END}")
    finally:
        await sniper.stop()


if __name__ == "__main__":
    if sys.platform == 'win32':
        import os
        os.system('color')
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    
    asyncio.run(main())
