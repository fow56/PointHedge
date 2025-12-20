import asyncio
from abc import ABC, abstractmethod
from typing import List, Callable
from datetime import datetime
from utils.display import Colors as C


class BaseDetector(ABC):
    def __init__(
        self,
        config: dict,
        candidates: List[str],
        callback: Callable,
        stop_event: asyncio.Event,
        name: str = "DETECTOR"
    ):
        self.config = config
        self.candidates = candidates
        self.callback = callback
        self.stop_event = stop_event
        self.name = name
        
        self.proxies = config.get('proxies', [])
        self.proxy_iter = 0
    
    def log(self, message: str, status: str = "INFO"):
        now = datetime.now().strftime("%H:%M:%S")
        if status == "INFO": color = C.BLUE
        elif status == "OK": color = C.GREEN
        elif status == "WARN": color = C.YELLOW
        elif status == "ALARM": color = C.RED + C.BOLD
        elif status == "ERROR": color = C.RED
        else: color = C.END
        
        print(f"{C.DIM}[{now}]{C.END} {C.BOLD}[{self.name:^10}]{C.END} {color}{message}{C.END}", flush=True)
    
    def get_proxy(self):
        if not self.proxies:
            return None
        proxy = self.proxies[self.proxy_iter % len(self.proxies)]
        self.proxy_iter += 1
        return proxy
    
    async def trigger_signal(self, symbol: str):
        await self.callback(symbol, self.name)
    
    @abstractmethod
    async def run(self):
        pass
