import os
import yaml
from typing import Dict, List, Any, Optional
from dataclasses import dataclass, field


@dataclass
class TokensConfig:
    priority_list: List[str] = field(default_factory=list)
    whitelist: List[str] = field(default_factory=list)
    blacklist: List[str] = field(default_factory=list)
    max_candidates: int = 0


@dataclass
class VolumeFilter:
    enabled: bool = False
    min_24h_usdt: float = 0
    max_24h_usdt: float = 0


@dataclass
class ListingAgeFilter:
    enabled: bool = False
    max_days_on_bybit: int = 0


@dataclass
class CategoriesFilter:
    enabled: bool = False
    include: List[str] = field(default_factory=list)
    exclude: List[str] = field(default_factory=list)


@dataclass
class NamePatternsFilter:
    enabled: bool = False
    include: List[str] = field(default_factory=list)
    exclude: List[str] = field(default_factory=list)


@dataclass
class FiltersConfig:
    volume: VolumeFilter = field(default_factory=VolumeFilter)
    listing_age: ListingAgeFilter = field(default_factory=ListingAgeFilter)
    categories: CategoriesFilter = field(default_factory=CategoriesFilter)
    name_patterns: NamePatternsFilter = field(default_factory=NamePatternsFilter)


@dataclass
class OutputConfig:
    candidates_file: str = "candidates.txt"
    listings_file: str = "listings.txt"
    detailed_info: bool = True


@dataclass
class ModeConfig:
    current: str = "simulation"
    simulation: dict = field(default_factory=dict)
    backtest: dict = field(default_factory=dict)


@dataclass
class BybitConfig:
    testnet: bool = False
    account_type: str = "unified"


@dataclass
class ApiConfig:
    """Настройки прокси для API"""
    bithumb_proxy: str = ""
    bybit_proxy: str = ""
    upbit_proxy: str = ""


@dataclass
class ExchangeConfig:
    enabled: bool = True
    testnet: bool = True
    rate_limit_per_min: int = 600


@dataclass
class DetectorConfig:
    enabled: bool = True
    interval_sec: float = 1.0
    requests_per_sec: int = 5
    log_interval_sec: int = 10


@dataclass
class CrossExchangeConfig:
    enabled: bool = True
    max_gain_after_first_listing_percent: float = 60.0
    tracking_hours: int = 24


@dataclass
class StopLossConfig:
    enabled: bool = True
    percent: float = -5.0
    mode: str = "position"


@dataclass
class TrailingStopConfig:
    enabled: bool = True
    activation_percent: float = 3.0
    callback_percent: float = 2.0


@dataclass
class TakeProfitConfig:
    enabled: bool = False
    percent: float = 50.0


@dataclass
class TimeExitConfig:
    enabled: bool = True
    stagnant_seconds: int = 300
    stagnant_threshold_percent: float = 0.5
    max_position_time: int = 0


@dataclass
class TelegramNotifications:
    listing_detected: bool = True
    trade_opened: bool = True
    trade_closed: bool = True
    stop_loss_triggered: bool = True
    trailing_stop_triggered: bool = True
    errors: bool = True
    hourly_stats: bool = False


@dataclass
class TelegramConfig:
    enabled: bool = False
    bot_token: str = ""
    chat_id: str = ""
    notifications: TelegramNotifications = field(default_factory=TelegramNotifications)


class Settings:
    """Загрузчик и валидатор настроек из settings.yaml"""
    
    def __init__(self, path: str = "settings.yaml"):
        self.path = path
        self._raw: Dict[str, Any] = {}
        self.load()
    
    def load(self):
        """Загрузить настройки из файла"""
        if os.path.exists(self.path):
            with open(self.path, 'r', encoding='utf-8') as f:
                self._raw = yaml.safe_load(f) or {}
        else:
            self._raw = {}
        
        self._parse()
    
    def _parse(self):
        """Парсинг настроек в типизированные объекты"""
        tokens = self._raw.get('tokens', {})
        self.tokens = TokensConfig(
            priority_list=tokens.get('priority_list', []) or [],
            whitelist=tokens.get('whitelist', []) or [],
            blacklist=tokens.get('blacklist', []) or [],
            max_candidates=tokens.get('max_candidates', 0)
        )
        
        filters_raw = self._raw.get('filters', {})
        vol = filters_raw.get('volume', {})
        age = filters_raw.get('listing_age', {})
        cats = filters_raw.get('categories', {})
        patterns = filters_raw.get('name_patterns', {})
        
        self.filters = FiltersConfig(
            volume=VolumeFilter(
                enabled=vol.get('enabled', False),
                min_24h_usdt=vol.get('min_24h_usdt', 0),
                max_24h_usdt=vol.get('max_24h_usdt', 0)
            ),
            listing_age=ListingAgeFilter(
                enabled=age.get('enabled', False),
                max_days_on_bybit=age.get('max_days_on_bybit', 0)
            ),
            categories=CategoriesFilter(
                enabled=cats.get('enabled', False),
                include=cats.get('include', []) or [],
                exclude=cats.get('exclude', []) or []
            ),
            name_patterns=NamePatternsFilter(
                enabled=patterns.get('enabled', False),
                include=patterns.get('include', []) or [],
                exclude=patterns.get('exclude', []) or []
            )
        )
        
        output = self._raw.get('output', {})
        self.output = OutputConfig(
            candidates_file=output.get('candidates_file', 'candidates.txt'),
            listings_file=output.get('listings_file', 'listings.txt'),
            detailed_info=output.get('detailed_info', True)
        )
        
        mode_raw = self._raw.get('mode', {})
        self.mode = ModeConfig(
            current=mode_raw.get('current', 'simulation'),
            simulation=mode_raw.get('simulation', {}),
            backtest=mode_raw.get('backtest', {})
        )
        
        bybit_raw = self._raw.get('bybit', {})
        self.bybit = BybitConfig(
            testnet=bybit_raw.get('testnet', False),
            account_type=bybit_raw.get('account_type', 'unified')
        )
        
        api_raw = self._raw.get('api', {})
        self.api = ApiConfig(
            bithumb_proxy=api_raw.get('bithumb_proxy', '') or os.getenv('BITHUMB_PROXY_URL', ''),
            bybit_proxy=api_raw.get('bybit_proxy', '') or os.getenv('PROXY_URL', ''),
            upbit_proxy=api_raw.get('upbit_proxy', '')
        )
        
        exchanges = self._raw.get('exchanges', {})
        self.exchanges = {
            'bybit': ExchangeConfig(
                enabled=exchanges.get('bybit', {}).get('enabled', True),
                testnet=exchanges.get('bybit', {}).get('testnet', True),
                rate_limit_per_min=600
            ),
            'upbit': ExchangeConfig(
                enabled=exchanges.get('upbit', {}).get('enabled', True),
                rate_limit_per_min=exchanges.get('upbit', {}).get('rate_limit_per_min', 600)
            ),
            'bithumb': ExchangeConfig(
                enabled=exchanges.get('bithumb', {}).get('enabled', True),
                rate_limit_per_min=exchanges.get('bithumb', {}).get('rate_limit_per_min', 300)
            )
        }
        
        detectors = self._raw.get('detectors', {})
        self.universe_mode = detectors.get('universe_mode', 'all_krw')
        self.detectors = {
            'markets_upbit': self._parse_detector(detectors.get('markets', {}).get('upbit', {})),
            'markets_bithumb': self._parse_detector(detectors.get('markets', {}).get('bithumb', {})),
            'orderbook_upbit': self._parse_detector(detectors.get('orderbook', {}).get('upbit', {})),
            'orderbook_bithumb': self._parse_detector(detectors.get('orderbook', {}).get('bithumb', {})),
            'cdn_upbit': self._parse_detector(detectors.get('cdn', {}).get('upbit', {})),
            'news': DetectorConfig(
                enabled=detectors.get('news', {}).get('enabled', True),
                interval_sec=detectors.get('news', {}).get('interval_sec', 30)
            )
        }
        
        execution = self._raw.get('execution', {})
        self.execution = {
            'position_size_usdt': execution.get('position_size_usdt', 100),
            'prefer_futures': execution.get('prefer_futures', True),
            'leverage': execution.get('leverage', 3),
            'order_type': execution.get('order_type', 'market'),
            'slippage_percent': execution.get('slippage_percent', 0.5)
        }
        
        risk = self._raw.get('risk', {})
        cross = risk.get('cross_exchange', {})
        self.cross_exchange = CrossExchangeConfig(
            enabled=cross.get('enabled', True),
            max_gain_after_first_listing_percent=cross.get('max_gain_after_first_listing_percent', 60.0),
            tracking_hours=cross.get('tracking_hours', 24)
        )
        
        sl = risk.get('stop_loss', {})
        self.stop_loss = StopLossConfig(
            enabled=sl.get('enabled', True),
            percent=sl.get('percent', -5.0),
            mode=sl.get('mode', 'position')
        )
        
        ts = risk.get('trailing_stop', {})
        self.trailing_stop = TrailingStopConfig(
            enabled=ts.get('enabled', True),
            activation_percent=ts.get('activation_percent', 3.0),
            callback_percent=ts.get('callback_percent', 2.0)
        )
        
        tp = risk.get('take_profit', {})
        self.take_profit = TakeProfitConfig(
            enabled=tp.get('enabled', False),
            percent=tp.get('percent', 50.0)
        )
        
        te = risk.get('time_exit', {})
        self.time_exit = TimeExitConfig(
            enabled=te.get('enabled', True),
            stagnant_seconds=te.get('stagnant_seconds', 300),
            stagnant_threshold_percent=te.get('stagnant_threshold_percent', 0.5),
            max_position_time=te.get('max_position_time', 0)
        )
        
        tg = self._raw.get('telegram', {})
        notif = tg.get('notifications', {})
        self.telegram = TelegramConfig(
            enabled=tg.get('enabled', False),
            bot_token=os.getenv('TELEGRAM_BOT_TOKEN', ''),
            chat_id=os.getenv('TELEGRAM_CHAT_ID', ''),
            notifications=TelegramNotifications(
                listing_detected=notif.get('listing_detected', True),
                trade_opened=notif.get('trade_opened', True),
                trade_closed=notif.get('trade_closed', True),
                stop_loss_triggered=notif.get('stop_loss_triggered', True),
                trailing_stop_triggered=notif.get('trailing_stop_triggered', True),
                errors=notif.get('errors', True),
                hourly_stats=notif.get('hourly_stats', False)
            )
        )
        
        logging_cfg = self._raw.get('logging', {})
        self.logging = {
            'level': logging_cfg.get('level', 'INFO'),
            'detector_log_interval': logging_cfg.get('detector_log_interval', 10),
            'save_to_file': logging_cfg.get('save_to_file', True),
            'log_file': logging_cfg.get('log_file', 'point_hedge.log'),
            'trades_log_file': logging_cfg.get('trades_log_file', 'trades.log')
        }
    
    def _parse_detector(self, cfg: dict) -> DetectorConfig:
        return DetectorConfig(
            enabled=cfg.get('enabled', True),
            interval_sec=cfg.get('interval_sec', 1.0),
            requests_per_sec=cfg.get('requests_per_sec', 5),
            log_interval_sec=cfg.get('log_interval_sec', 10)
        )
    
    def is_token_allowed(self, symbol: str) -> bool:
        """Проверить разрешен ли токен для торговли"""
        if symbol in self.tokens.blacklist:
            return False
        if self.tokens.whitelist and symbol not in self.tokens.whitelist:
            return False
        return True
    
    def reload(self):
        """Перезагрузить настройки из файла"""
        self.load()


settings = Settings()
