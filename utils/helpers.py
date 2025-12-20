import numpy as np
from typing import List, Tuple


def calculate_position_size(
    capital: float,
    risk_percent: float,
    entry_price: float,
    stop_loss_percent: float
) -> float:
    risk_amount = capital * (risk_percent / 100)
    
    price_risk = entry_price * (stop_loss_percent / 100)
    
    position_size = risk_amount / price_risk if price_risk > 0 else 0
    
    return position_size


def calculate_volatility(prices: List[float], window: int = None) -> float:
    if not prices or len(prices) < 2:
        return 0.0
    
    if window and len(prices) > window:
        prices = prices[-window:]
    
    returns = np.diff(prices) / prices[:-1]
    
    volatility = np.std(returns) * 100 if len(returns) > 0 else 0.0
    
    return volatility


def calculate_price_change_percent(old_price: float, new_price: float) -> float:
    if old_price == 0:
        return 0.0
    return ((new_price - old_price) / old_price) * 100


def calculate_1min_pump(prices: List[Tuple[float, float]]) -> float:
    if not prices or len(prices) < 2:
        return 0.0
    
    current_time = prices[-1][0]
    current_price = prices[-1][1]
    
    one_minute_ago = current_time - 60
    
    older_prices = [p for t, p in prices if t <= one_minute_ago]
    
    if not older_prices:
        return 0.0
    
    old_price = older_prices[-1]
    
    return calculate_price_change_percent(old_price, current_price)


def format_symbol_for_bybit(upbit_symbol: str) -> str:
    if upbit_symbol.startswith('KRW-'):
        coin = upbit_symbol.replace('KRW-', '')
        return f"{coin}USDT"
    return upbit_symbol


def is_valid_listing(symbol: str, blacklist: List[str]) -> bool:
    coin = symbol.replace('KRW-', '')
    
    for blacklisted in blacklist:
        if blacklisted.upper() in coin.upper():
            return False
    
    return True


def calculate_trailing_stop_price(
    current_price: float,
    highest_price: float,
    callback_rate: float
) -> float:
    return highest_price * (1 - callback_rate / 100)
