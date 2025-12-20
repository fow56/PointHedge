import logging
import sys
from datetime import datetime
from pathlib import Path
from logging.handlers import RotatingFileHandler


class TradingLogger:
    def __init__(self, config: dict):
        self.config = config.get('logging', {})
        self.setup_logger()
        
    def setup_logger(self):
        log_level = getattr(logging, self.config.get('level', 'INFO'))
        
        log_format = '%(asctime)s | %(levelname)-8s | %(name)s | %(message)s'
        date_format = '%Y-%m-%d %H:%M:%S'
        
        formatter = logging.Formatter(log_format, date_format)
        
        logger = logging.getLogger()
        logger.setLevel(log_level)
        logger.handlers.clear()
        
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(log_level)
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)
        
        if self.config.get('log_to_file', False) or self.config.get('save_to_file', False):
            base_dir = Path(__file__).parent.parent
            log_dir = base_dir / 'logs'
            log_dir.mkdir(exist_ok=True)
            
            file_handler = RotatingFileHandler(
                log_dir / self.config.get('log_file', 'trading_bot.log'),
                maxBytes=10*1024*1024,
                backupCount=3
            )
            file_handler.setLevel(log_level)
            file_handler.setFormatter(formatter)
            logger.addHandler(file_handler)
        
        if self.config.get('log_trades', True):
            trade_logger = logging.getLogger('trades')
            trade_logger.setLevel(logging.INFO)
            
            base_dir = Path(__file__).parent.parent
            log_dir = base_dir / 'logs'
            log_dir.mkdir(exist_ok=True)
            
            trade_handler = RotatingFileHandler(
                log_dir / self.config.get('trade_log_file', 'trades.log'),
                maxBytes=5*1024*1024,
                backupCount=5
            )
            trade_handler.setLevel(logging.INFO)
            trade_formatter = logging.Formatter(
                '%(asctime)s | %(message)s',
                date_format
            )
            trade_handler.setFormatter(trade_formatter)
            trade_logger.addHandler(trade_handler)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def log_trade_decision(symbol: str, decision: str, reason: str, details: dict = None):
    trade_logger = logging.getLogger('trades')
    message = f"DECISION | {symbol} | {decision} | {reason}"
    if details:
        message += f" | {details}"
    trade_logger.info(message)


def log_entry(symbol: str, side: str, price: float, size: float, position_type: str):
    trade_logger = logging.getLogger('trades')
    message = f"ENTRY | {symbol} | {side} | Price: {price} | Size: {size} | Type: {position_type}"
    trade_logger.info(message)


def log_exit(symbol: str, exit_reason: str, entry_price: float, exit_price: float, pnl_percent: float):
    trade_logger = logging.getLogger('trades')
    message = f"EXIT | {symbol} | {exit_reason} | Entry: {entry_price} | Exit: {exit_price} | PnL: {pnl_percent:.2f}%"
    trade_logger.info(message)
