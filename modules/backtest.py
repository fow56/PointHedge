import asyncio
import random
import numpy as np
from typing import Dict, List, Optional
from datetime import datetime
from dataclasses import dataclass, field
from utils.logger import get_logger


@dataclass
class BacktestTrade:
    """Сделка в бэктесте"""
    symbol: str
    entry_price: float
    entry_time: float
    size_usdt: float
    source: str
    
    exit_price: Optional[float] = None
    exit_time: Optional[float] = None
    exit_reason: Optional[str] = None
    pnl_percent: float = 0.0
    pnl_usdt: float = 0.0
    peak_price: float = 0.0
    status: str = "OPEN"


@dataclass
class ScenarioResult:
    """Результат сценария"""
    name: str
    token: str
    scenario_type: str
    trades: List[BacktestTrade] = field(default_factory=list)
    total_pnl_usdt: float = 0.0
    actions: List[str] = field(default_factory=list)


class BacktestEngine:
    """
    Генератор стресс-тестов для Point Hedge Sniper.
    
    Автоматически генерирует 50+ разных сценариев:
    - Пампы разной силы
    - Мгновенные дампы после покупки
    - Высокая волатильность
    - Кросс-биржевые ситуации
    """
    
    TOKEN_PREFIXES = [
        'MOON', 'DOGE', 'SHIB', 'PEPE', 'FLOKI', 'BONK', 'WIF', 'MEME',
        'TURBO', 'WOJAK', 'CHAD', 'FROG', 'CAT', 'PUMP', 'BULL', 'APE',
        'ROCKET', 'MARS', 'ELON', 'SAFE', 'BABY', 'MINI', 'SUPER', 'MEGA',
        'NEIRO', 'POPCAT', 'BRETT', 'MOG', 'MYRO', 'SLERF', 'BOME', 'RATS',
        'ONDO', 'JUP', 'STRK', 'PIXEL', 'PORTAL', 'AEVO', 'ETHFI', 'ALT'
    ]
    
    TOKEN_SUFFIXES = ['INU', 'COIN', 'TOKEN', 'X', '2.0', 'AI', 'FI', 'SWAP', 'DAO', '', '', '', '']
    
    def __init__(self, config: dict, settings=None):
        self.config = config
        self.settings = settings
        self.logger = get_logger('Backtest')
        
        mode_config = config.get('mode', {})
        sim_config = mode_config.get('simulation', {})
        self.initial_balance = float(sim_config.get('initial_balance', 1000))
        self.balance = self.initial_balance
        
        execution = config.get('execution', {})
        self.position_size = float(execution.get('position_size_usdt', 100))
        self.prefer_futures = execution.get('prefer_futures', True)
        self.leverage = int(execution.get('leverage', 2))
        
        risk = config.get('risk', {})
        
        stop_loss = risk.get('stop_loss', {})
        self.stop_loss_pct = float(stop_loss.get('percent', -5.0))
        
        trailing = risk.get('trailing_stop', {})
        self.trailing_activation = float(trailing.get('activation_percent', 3.0))
        self.trailing_callback = float(trailing.get('callback_percent', 2.0))
        
        cross_exchange = risk.get('cross_exchange', {})
        self.cross_exchange_max_gain = float(cross_exchange.get('max_gain_after_first_listing_percent', 60.0))
        
        
        self.results: List[ScenarioResult] = []
        self.all_trades: List[BacktestTrade] = []
        
        self.upbit_listed: Dict[str, dict] = {}
        self.bithumb_listed: Dict[str, dict] = {}
        self.triggered_coins: set = set()
        
        self.used_tokens: set = set()
    
    def _generate_token_name(self) -> str:
        """Генерация уникального названия токена"""
        for _ in range(100):
            name = random.choice(self.TOKEN_PREFIXES) + random.choice(self.TOKEN_SUFFIXES)
            name = name[:10]
            if name not in self.used_tokens:
                self.used_tokens.add(name)
                return name
        return f"TOKEN{random.randint(1000, 9999)}"
    
    def _generate_price_path(self, scenario_type: str, initial_price: float) -> List[dict]:
        """Генерация пути цены с реалистичным шумом"""
        events = []
        price = initial_price
        time = 0
        
        if scenario_type == 'pump_small':
            target = random.uniform(1.15, 1.35)
            steps = random.randint(8, 15)
            for i in range(steps):
                time += 1
                progress = (i + 1) / steps
                target_price = initial_price * (1 + (target - 1) * progress)
                noise = random.uniform(-0.02, 0.03)
                price = target_price * (1 + noise)
                events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.96, 0.98)
            events.append({'time': time, 'price': price})
            
        elif scenario_type == 'pump_medium':
            target = random.uniform(1.40, 1.80)
            steps = random.randint(12, 20)
            for i in range(steps):
                time += 1
                progress = (i + 1) / steps
                target_price = initial_price * (1 + (target - 1) * progress)
                noise = random.uniform(-0.03, 0.05)
                price = target_price * (1 + noise)
                events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.94, 0.97)
            events.append({'time': time, 'price': price})
            
        elif scenario_type == 'pump_mega':
            target = random.uniform(2.0, 4.0)
            steps = random.randint(15, 25)
            for i in range(steps):
                time += 1
                progress = (i + 1) / steps
                exp_progress = progress ** 0.7
                target_price = initial_price * (1 + (target - 1) * exp_progress)
                noise = random.uniform(-0.05, 0.08)
                price = target_price * (1 + noise)
                events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.92, 0.96)
            events.append({'time': time, 'price': price})
        
        elif scenario_type == 'dump_instant':
            time += 1
            price *= random.uniform(0.88, 0.93)
            events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.90, 0.95)
            events.append({'time': time, 'price': price})
            
        elif scenario_type == 'dump_after_buy':
            time += 1
            price *= random.uniform(0.92, 0.96)
            events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.91, 0.95)
            events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.90, 0.94)
            events.append({'time': time, 'price': price})
            
        elif scenario_type == 'dump_gradual':
            for i in range(15):
                time += 1
                price *= random.uniform(0.97, 1.00)
                events.append({'time': time, 'price': price})
            
        elif scenario_type == 'dump_flash_crash':
            time += 1
            price *= random.uniform(0.70, 0.80)
            events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(1.05, 1.15)
            events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.95, 1.02)
            events.append({'time': time, 'price': price})
            
        elif scenario_type == 'volatile_up':
            for i in range(20):
                time += 1
                if random.random() > 0.35:
                    price *= random.uniform(1.02, 1.10)
                else:
                    price *= random.uniform(0.92, 0.98)
                events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.94, 0.97)
            events.append({'time': time, 'price': price})
            
        elif scenario_type == 'volatile_down':
            for i in range(20):
                time += 1
                if random.random() > 0.65:
                    price *= random.uniform(1.02, 1.08)
                else:
                    price *= random.uniform(0.94, 0.99)
                events.append({'time': time, 'price': price})
                
        elif scenario_type == 'volatile_extreme':
            for i in range(25):
                time += 1
                change = random.uniform(-0.12, 0.15)
                price *= (1 + change)
                events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.93, 0.97)
            events.append({'time': time, 'price': price})
            
        elif scenario_type == 'flat':
            for i in range(12):
                time += random.randint(2, 5)
                price *= random.uniform(0.99, 1.01)
                events.append({'time': time, 'price': price})
                
        elif scenario_type == 'flat_then_pump':
            for i in range(8):
                time += 2
                price *= random.uniform(0.99, 1.01)
                events.append({'time': time, 'price': price})
            for i in range(10):
                time += 1
                price *= random.uniform(1.05, 1.12)
                events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.94, 0.97)
            events.append({'time': time, 'price': price})
            
        elif scenario_type == 'flat_then_dump':
            for i in range(8):
                time += 2
                price *= random.uniform(0.99, 1.01)
                events.append({'time': time, 'price': price})
            for i in range(5):
                time += 1
                price *= random.uniform(0.90, 0.96)
                events.append({'time': time, 'price': price})
                
        elif scenario_type == 'pump_then_dump':
            for i in range(8):
                time += 1
                price *= random.uniform(1.06, 1.14)
                events.append({'time': time, 'price': price})
            for i in range(8):
                time += 1
                price *= random.uniform(0.88, 0.95)
                events.append({'time': time, 'price': price})
                
        elif scenario_type == 'mini_pump_dump':
            for i in range(3):
                time += 1
                price *= random.uniform(1.02, 1.04)
                events.append({'time': time, 'price': price})
            for i in range(5):
                time += 1
                price *= random.uniform(0.94, 0.98)
                events.append({'time': time, 'price': price})
                
        elif scenario_type == 'stairs_up':
            for step in range(5):
                for i in range(3):
                    time += 1
                    price *= random.uniform(1.04, 1.08)
                    events.append({'time': time, 'price': price})
                for i in range(2):
                    time += 1
                    price *= random.uniform(0.97, 0.99)
                    events.append({'time': time, 'price': price})
            time += 1
            price *= random.uniform(0.94, 0.97)
            events.append({'time': time, 'price': price})
            
        elif scenario_type == 'stairs_down':
            for step in range(5):
                for i in range(2):
                    time += 1
                    price *= random.uniform(1.01, 1.03)
                    events.append({'time': time, 'price': price})
                for i in range(3):
                    time += 1
                    price *= random.uniform(0.94, 0.98)
                    events.append({'time': time, 'price': price})
        
        return events
    
    def _generate_scenario(self, scenario_type: str) -> dict:
        """Генерация одного сценария"""
        token = self._generate_token_name()
        
        if random.random() < 0.3:
            initial_price = random.uniform(0.0001, 0.001)
        elif random.random() < 0.5:
            initial_price = random.uniform(0.001, 0.1)
        else:
            initial_price = random.uniform(0.1, 10.0)
        
        exchange = random.choice(['upbit', 'bithumb'])
        
        events = [{'time': 0, 'type': f'{exchange}_listing'}]
        
        price_events = self._generate_price_path(scenario_type, initial_price)
        for pe in price_events:
            events.append({'time': pe['time'], 'type': 'price', 'value': pe['price']})
        
        type_names = {
            'pump_small': 'Малый памп +15-35%',
            'pump_medium': 'Средний памп +40-80%',
            'pump_mega': 'МЕГА памп +100-300%',
            'dump_instant': 'ДАМП сразу после покупки!',
            'dump_after_buy': 'Дамп через секунду',
            'dump_gradual': 'Медленный слив',
            'dump_flash_crash': 'Flash Crash -30%',
            'volatile_up': 'Волатильность вверх',
            'volatile_down': 'Волатильность вниз',
            'volatile_extreme': 'ЭКСТРЕМАЛЬНАЯ волатильность',
            'flat': 'Флэт (боковик)',
            'flat_then_pump': 'Флэт потом памп',
            'flat_then_dump': 'Флэт потом дамп',
            'pump_then_dump': 'Памп и дамп',
            'mini_pump_dump': 'Мини памп и дамп',
            'stairs_up': 'Ступеньки вверх',
            'stairs_down': 'Ступеньки вниз',
        }
        
        return {
            'name': f"{token}: {type_names.get(scenario_type, scenario_type)}",
            'token': token,
            'type': scenario_type,
            'initial_price': initial_price,
            'exchange': exchange,
            'events': events
        }
    
    def _generate_cross_exchange_scenario(self, blocked: bool) -> dict:
        """Генерация кросс-биржевого сценария"""
        token = self._generate_token_name()
        initial_price = random.uniform(0.001, 5.0)
        
        events = [{'time': 0, 'type': 'upbit_listing'}]
        
        price = initial_price
        time = 0
        
        if blocked:
            for i in range(6):
                time += 2
                price *= random.uniform(1.12, 1.18)
                events.append({'time': time, 'type': 'price', 'value': price})
            
            time += 10
            events.append({'time': time, 'type': 'bithumb_listing'})
            
            for i in range(4):
                time += 2
                price *= random.uniform(1.02, 1.06)
                events.append({'time': time, 'type': 'price', 'value': price})
                
            name = f"{token}: Кросс [БЛОК +60%]"
        else:
            for i in range(3):
                time += 2
                price *= random.uniform(1.08, 1.15)
                events.append({'time': time, 'type': 'price', 'value': price})
            
            time += 5
            events.append({'time': time, 'type': 'bithumb_listing'})
            
            for i in range(6):
                time += 2
                price *= random.uniform(1.04, 1.10)
                events.append({'time': time, 'type': 'price', 'value': price})
            
            time += 1
            price *= random.uniform(0.94, 0.97)
            events.append({'time': time, 'type': 'price', 'value': price})
            
            name = f"{token}: Двойной листинг"
        
        return {
            'name': name,
            'token': token,
            'type': 'cross_exchange',
            'initial_price': initial_price,
            'exchange': 'upbit',
            'events': events
        }
    
    async def start(self):
        """Запуск стресс-теста"""
        print("\n" + "=" * 70)
        print("        СТРЕСС-ТЕСТ POINT HEDGE SNIPER")
        print("=" * 70)
        print(f"\n НАСТРОЙКИ ИЗ settings.yaml:")
        print(f" ─────────────────────────────────────────")
        print(f" Начальный баланс:     ${self.initial_balance:.2f}")
        print(f" Размер позиции:       ${self.initial_balance:.2f} (весь баланс)")
        
        if self.prefer_futures:
            print(f" Тип позиции:          FUTURES {self.leverage}x")
        else:
            print(f" Тип позиции:          SPOT")
        
        print(f" ─────────────────────────────────────────")
        print(f" Stop-Loss:            {self.stop_loss_pct}%")
        print(f" Trailing Stop:        активация +{self.trailing_activation}%, откат -{self.trailing_callback}%")
        print(f" Кросс-биржа защита:   блок если >{self.cross_exchange_max_gain}%")
        print("=" * 70)
        
        scenarios = []
        
        scenario_distribution = [
            ('pump_small', 6),
            ('pump_medium', 5),
            ('pump_mega', 3),
            ('dump_instant', 6),
            ('dump_after_buy', 5),
            ('dump_gradual', 3),
            ('dump_flash_crash', 3),
            ('volatile_up', 4),
            ('volatile_down', 3),
            ('volatile_extreme', 3),
            ('flat', 2),
            ('flat_then_pump', 3),
            ('flat_then_dump', 3),
            ('pump_then_dump', 5),
            ('mini_pump_dump', 4),
            ('stairs_up', 3),
            ('stairs_down', 2),
        ]
        
        for stype, count in scenario_distribution:
            for _ in range(count):
                scenarios.append(self._generate_scenario(stype))
        
        for _ in range(4):
            scenarios.append(self._generate_cross_exchange_scenario(blocked=True))
        for _ in range(4):
            scenarios.append(self._generate_cross_exchange_scenario(blocked=False))
        
        random.shuffle(scenarios)
        
        total = len(scenarios)
        print(f"\n Сгенерировано: {total} сценариев")
        
        dump_count = sum(1 for s in scenarios if 'dump' in s['type'])
        pump_count = sum(1 for s in scenarios if 'pump' in s['type'] and 'dump' not in s['type'])
        volatile_count = sum(1 for s in scenarios if 'volatile' in s['type'])
        
        print(f" - Пампы: {pump_count}")
        print(f" - Дампы: {dump_count}")
        print(f" - Волатильность: {volatile_count}")
        print(f" - Остальные: {total - pump_count - dump_count - volatile_count}")
        print("-" * 70)
        
        for i, scenario in enumerate(scenarios, 1):
            stype = scenario['type']
            emoji = "🚀" if 'pump' in stype and 'dump' not in stype else "📉" if 'dump' in stype else "📊"
            
            print(f"\n[{i:02d}/{total}] {emoji} {scenario['name']}")
            print(f"        {scenario['exchange'].upper()} @ ${scenario['initial_price']:.6f}")
            
            result = await self._run_scenario(scenario)
            self.results.append(result)
            
            if result.trades:
                t = result.trades[0]
                if t.pnl_usdt > 0:
                    print(f"        \033[92m✓ P&L: ${t.pnl_usdt:+.2f} ({t.pnl_percent:+.1f}%) [{t.exit_reason}]\033[0m")
                else:
                    print(f"        \033[91m✗ P&L: ${t.pnl_usdt:+.2f} ({t.pnl_percent:+.1f}%) [{t.exit_reason}]\033[0m")
            else:
                if result.actions and 'BLOCK' in result.actions[0]:
                    print(f"        \033[93m⊘ Заблокировано\033[0m")
                else:
                    print(f"        - Нет сделки")
        
        self._print_final_summary()
        self._save_results()
    
    async def _run_scenario(self, scenario: dict) -> ScenarioResult:
        """Выполнить один сценарий"""
        token = scenario['token']
        initial_price = scenario['initial_price']
        events = scenario['events']
        
        result = ScenarioResult(
            name=scenario['name'],
            token=token,
            scenario_type=scenario['type']
        )
        
        self.upbit_listed = {}
        self.bithumb_listed = {}
        
        current_price = initial_price
        trade: Optional[BacktestTrade] = None
        
        for event in events:
            event_time = event.get('time', 0)
            event_type = event.get('type')
            
            if event_type == 'upbit_listing':
                can_buy, reason = self._can_buy(token, 'upbit', current_price)
                
                if can_buy and token not in self.triggered_coins:
                    trade = self._open_trade(token, current_price, event_time, 'UPBIT')
                    result.trades.append(trade)
                    result.actions.append(f"BUY @ ${current_price:.6f}")
                else:
                    result.actions.append(f"BLOCK: {reason}")
                
                self.upbit_listed[token] = {'price': current_price, 'time': event_time}
                
            elif event_type == 'bithumb_listing':
                can_buy, reason = self._can_buy(token, 'bithumb', current_price)
                
                if can_buy and token not in self.triggered_coins:
                    trade = self._open_trade(token, current_price, event_time, 'BITHUMB')
                    result.trades.append(trade)
                    result.actions.append(f"BUY @ ${current_price:.6f}")
                else:
                    result.actions.append(f"BLOCK: {reason}")
                
                self.bithumb_listed[token] = {'price': current_price, 'time': event_time}
                
            elif event_type == 'price':
                current_price = event.get('value', current_price)
                
                if trade and trade.status == "OPEN":
                    if current_price > trade.peak_price:
                        trade.peak_price = current_price
                    
                    price_change_pct = ((current_price - trade.entry_price) / trade.entry_price) * 100
                    leverage = self.leverage if self.prefer_futures else 1
                    pnl_pct = price_change_pct * leverage
                    
                    if pnl_pct <= self.stop_loss_pct:
                        self._close_trade(trade, current_price, event_time, "STOP_LOSS")
                        result.actions.append(f"STOP_LOSS @ ${current_price:.6f} ({pnl_pct:+.1f}%)")
                        trade = None
                        
                    elif pnl_pct >= self.trailing_activation:
                        drawdown = ((trade.peak_price - current_price) / trade.peak_price) * 100 * leverage
                        if drawdown >= self.trailing_callback:
                            self._close_trade(trade, current_price, event_time, "TRAILING")
                            final_pnl = price_change_pct * leverage
                            result.actions.append(f"TRAILING @ ${current_price:.6f} ({final_pnl:+.1f}%)")
                            trade = None
        
        if trade and trade.status == "OPEN":
            self._close_trade(trade, current_price, events[-1].get('time', 0), "END")
            leverage = self.leverage if self.prefer_futures else 1
            final_pnl = ((current_price - trade.entry_price) / trade.entry_price) * 100 * leverage
            result.actions.append(f"END @ ${current_price:.6f} ({final_pnl:+.1f}%)")
        
        for t in result.trades:
            result.total_pnl_usdt += t.pnl_usdt
            self.all_trades.append(t)
        
        self.triggered_coins.discard(token)
        
        return result
    
    def _can_buy(self, token: str, exchange: str, current_price: float) -> tuple:
        """Проверка возможности покупки"""
        if exchange == 'bithumb' and token in self.upbit_listed:
            listing_price = self.upbit_listed[token]['price']
            gain = ((current_price - listing_price) / listing_price) * 100
            if gain >= self.cross_exchange_max_gain:
                return False, f"Upbit +{gain:.0f}%"
        
        if exchange == 'upbit' and token in self.bithumb_listed:
            listing_price = self.bithumb_listed[token]['price']
            gain = ((current_price - listing_price) / listing_price) * 100
            if gain >= self.cross_exchange_max_gain:
                return False, f"Bithumb +{gain:.0f}%"
        
        return True, "OK"
    
    def _open_trade(self, token: str, price: float, time: float, source: str) -> BacktestTrade:
        """Открыть сделку на весь баланс"""
        trade = BacktestTrade(
            symbol=token,
            entry_price=price,
            entry_time=time,
            size_usdt=self.initial_balance,
            source=source,
            peak_price=price
        )
        self.triggered_coins.add(token)
        return trade
    
    def _close_trade(self, trade: BacktestTrade, price: float, time: float, reason: str):
        """Закрыть сделку с учетом плеча"""
        trade.exit_price = price
        trade.exit_time = time
        trade.exit_reason = reason
        trade.status = "CLOSED"
        
        price_change_pct = ((price - trade.entry_price) / trade.entry_price) * 100
        leverage = self.leverage if self.prefer_futures else 1
        trade.pnl_percent = price_change_pct * leverage
        trade.pnl_usdt = trade.size_usdt * (trade.pnl_percent / 100)
        
        self.balance += trade.pnl_usdt
    
    def _print_final_summary(self):
        """Итоговая статистика"""
        print("\n" + "=" * 70)
        print("                    ИТОГИ СТРЕСС-ТЕСТА")
        print("=" * 70)
        
        total_trades = len(self.all_trades)
        winning = [t for t in self.all_trades if t.pnl_usdt > 0]
        losing = [t for t in self.all_trades if t.pnl_usdt <= 0]
        
        total_pnl = self.balance - self.initial_balance
        pnl_pct = (total_pnl / self.initial_balance) * 100
        
        print(f"\n{'─'*30} БАЛАНС {'─'*30}")
        print(f"  Начальный:     ${self.initial_balance:>10.2f}")
        print(f"  Итоговый:      ${self.balance:>10.2f}")
        
        if total_pnl >= 0:
            print(f"  \033[92mP&L:             ${total_pnl:>+10.2f} ({pnl_pct:+.2f}%)\033[0m")
        else:
            print(f"  \033[91mP&L:             ${total_pnl:>+10.2f} ({pnl_pct:+.2f}%)\033[0m")
        
        print(f"\n{'─'*30} СДЕЛКИ {'─'*30}")
        print(f"  Всего сделок:  {total_trades:>10}")
        
        if total_trades > 0:
            wr = (len(winning) / total_trades) * 100
            print(f"  Прибыльных:    {len(winning):>10} ({wr:.1f}%)")
            print(f"  Убыточных:     {len(losing):>10} ({100-wr:.1f}%)")
            
            if winning:
                best = max(winning, key=lambda t: t.pnl_usdt)
                avg_win = sum(t.pnl_usdt for t in winning) / len(winning)
                total_win = sum(t.pnl_usdt for t in winning)
                print(f"\n  Лучшая сделка: ${best.pnl_usdt:>+10.2f} ({best.symbol})")
                print(f"  Средняя прибыль: ${avg_win:>+8.2f}")
                print(f"  Всего прибыль:   ${total_win:>+8.2f}")
            
            if losing:
                worst = min(losing, key=lambda t: t.pnl_usdt)
                avg_loss = sum(t.pnl_usdt for t in losing) / len(losing)
                total_loss = sum(t.pnl_usdt for t in losing)
                print(f"\n  Худшая сделка: ${worst.pnl_usdt:>+10.2f} ({worst.symbol})")
                print(f"  Средний убыток:  ${avg_loss:>+8.2f}")
                print(f"  Всего убыток:    ${total_loss:>+8.2f}")
        
        print(f"\n{'─'*30} ПО ТИПАМ {'─'*29}")
        
        type_stats = {}
        for r in self.results:
            stype = r.scenario_type
            if stype not in type_stats:
                type_stats[stype] = {'count': 0, 'pnl': 0, 'trades': 0, 'wins': 0}
            type_stats[stype]['count'] += 1
            type_stats[stype]['pnl'] += r.total_pnl_usdt
            type_stats[stype]['trades'] += len(r.trades)
            type_stats[stype]['wins'] += sum(1 for t in r.trades if t.pnl_usdt > 0)
        
        sorted_types = sorted(type_stats.items(), key=lambda x: x[1]['pnl'], reverse=True)
        
        for stype, stats in sorted_types:
            wr = (stats['wins'] / max(1, stats['trades'])) * 100
            if stats['pnl'] >= 0:
                color = "\033[92m"
            else:
                color = "\033[91m"
            print(f"  {stype:22} {stats['count']:2} сценариев  WR:{wr:5.1f}%  {color}${stats['pnl']:+8.2f}\033[0m")
        
        print(f"\n{'─'*30} ВЫХОДЫ {'─'*30}")
        
        stop_losses = len([t for t in self.all_trades if t.exit_reason == "STOP_LOSS"])
        trailings = len([t for t in self.all_trades if t.exit_reason == "TRAILING"])
        ends = len([t for t in self.all_trades if t.exit_reason == "END"])
        
        sl_pnl = sum(t.pnl_usdt for t in self.all_trades if t.exit_reason == "STOP_LOSS")
        tr_pnl = sum(t.pnl_usdt for t in self.all_trades if t.exit_reason == "TRAILING")
        
        print(f"  Stop-Loss:     {stop_losses:>10}  (P&L: ${sl_pnl:+.2f})")
        print(f"  Trailing:      {trailings:>10}  (P&L: ${tr_pnl:+.2f})")
        print(f"  End of test:   {ends:>10}")
        
        print("\n" + "=" * 70)
    
    def _save_results(self):
        """Сохранить результаты"""
        lines = [
            "=" * 70,
            "POINT HEDGE SNIPER - РЕЗУЛЬТАТЫ СТРЕСС-ТЕСТА",
            f"Дата: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            "=" * 70,
            "",
            f"Начальный баланс: ${self.initial_balance:.2f}",
            f"Итоговый баланс:  ${self.balance:.2f}",
            f"P&L: ${self.balance - self.initial_balance:+.2f} ({((self.balance - self.initial_balance) / self.initial_balance) * 100:+.2f}%)",
            "",
            f"Всего сделок: {len(self.all_trades)}",
            f"Прибыльных: {len([t for t in self.all_trades if t.pnl_usdt > 0])}",
            f"Убыточных: {len([t for t in self.all_trades if t.pnl_usdt <= 0])}",
            "",
            "-" * 70,
            "ВСЕ СДЕЛКИ:",
            "-" * 70,
        ]
        
        for t in sorted(self.all_trades, key=lambda x: x.pnl_usdt, reverse=True):
            lines.append(
                f"{t.symbol:12} | {t.source:8} | "
                f"${t.entry_price:.6f} -> ${t.exit_price:.6f} | "
                f"{t.exit_reason:10} | ${t.pnl_usdt:+8.2f} ({t.pnl_percent:+.1f}%)"
            )
        
        with open('backtest_results.txt', 'w', encoding='utf-8') as f:
            f.write('\n'.join(lines))
        
        print(f"\nРезультаты сохранены: backtest_results.txt")
