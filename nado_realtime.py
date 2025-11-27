"""
Real-time price monitoring for Nado using polling.

Since subscriptions may require a different endpoint, this implements
real-time monitoring using efficient polling with asyncio.
"""

import asyncio
import json
from datetime import datetime
from typing import Callable, Dict, List, Optional

from nado_client import NadoClient

# Note: Uses mainnet by default (gateway.prod.nado.xyz)
# To use testnet, set environment variables:
# NADO_GATEWAY_REST_URL=https://gateway.test.nado.xyz/v1


class NadoRealtimeMonitor:
    """
    Real-time price monitor using polling.
    
    Efficiently polls market prices at regular intervals and calls
    callbacks when prices change.
    """
    
    def __init__(
        self,
        poll_interval: float = 0.5,
        price_change_threshold: float = 0.01
    ):
        """
        Initialize real-time monitor.
        
        Args:
            poll_interval: Seconds between polls (default: 0.5)
            price_change_threshold: Minimum price change % to trigger callback (default: 0.01%)
        """
        self.poll_interval = poll_interval
        self.price_change_threshold = price_change_threshold
        self.client: Optional[NadoClient] = None
        self.monitoring: Dict[int, Dict] = {}
        self.callbacks: Dict[int, List[Callable]] = {}
        self.running = False
        self._monitor_task: Optional[asyncio.Task] = None
    
    async def start(self):
        """Start the monitor."""
        self.client = NadoClient(use_websocket=False)
        await self.client.__aenter__()
        self.running = True
        self._monitor_task = asyncio.create_task(self._monitor_loop())
    
    async def stop(self):
        """Stop the monitor."""
        self.running = False
        if self._monitor_task:
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass
        
        if self.client:
            await self.client.__aexit__(None, None, None)
    
    def add_product(
        self,
        product_id: int,
        symbol: str,
        callback: Optional[Callable] = None
    ):
        """
        Add a product to monitor.
        
        Args:
            product_id: Product ID to monitor
            symbol: Symbol name for display
            callback: Optional callback function(data) called on price updates
        """
        self.monitoring[product_id] = {
            "symbol": symbol,
            "last_bid": None,
            "last_ask": None,
            "last_mid": None,
            "last_update": None
        }
        
        if callback:
            if product_id not in self.callbacks:
                self.callbacks[product_id] = []
            self.callbacks[product_id].append(callback)
    
    def remove_product(self, product_id: int):
        """Remove a product from monitoring."""
        if product_id in self.monitoring:
            del self.monitoring[product_id]
        if product_id in self.callbacks:
            del self.callbacks[product_id]
    
    async def _monitor_loop(self):
        """Main monitoring loop."""
        while self.running:
            try:
                for product_id, info in self.monitoring.items():
                    await self._check_price(product_id, info)
                
                await asyncio.sleep(self.poll_interval)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"Error in monitor loop: {e}")
                await asyncio.sleep(1)
    
    async def _check_price(self, product_id: int, info: Dict):
        """Check and update price for a product."""
        try:
            result = await self.client.get_market_price(product_id)
            
            if result.get("status") == "success":
                data = result.get("data", {})
                bid_x18 = data.get("bid_x18", "0")
                ask_x18 = data.get("ask_x18", "0")
                
                if bid_x18 and ask_x18:
                    bid = self.client.normalize_price(int(bid_x18))
                    ask = self.client.normalize_price(int(ask_x18))
                    mid = (bid + ask) / 2
                    
                    # Check if price changed significantly
                    price_changed = False
                    if info["last_mid"] is not None:
                        change_pct = abs((mid - info["last_mid"]) / info["last_mid"] * 100)
                        if change_pct >= self.price_change_threshold:
                            price_changed = True
                    else:
                        price_changed = True  # First update
                    
                    # Update stored values
                    info["last_bid"] = bid
                    info["last_ask"] = ask
                    info["last_mid"] = mid
                    info["last_update"] = datetime.now()
                    
                    # Call callbacks if price changed
                    if price_changed and product_id in self.callbacks:
                        update_data = {
                            "product_id": product_id,
                            "symbol": info["symbol"],
                            "bid": bid,
                            "ask": ask,
                            "mid": mid,
                            "spread": ask - bid,
                            "spread_pct": ((ask - bid) / mid * 100) if mid > 0 else 0,
                            "timestamp": info["last_update"]
                        }
                        
                        for callback in self.callbacks[product_id]:
                            try:
                                if asyncio.iscoroutinefunction(callback):
                                    await callback(update_data)
                                else:
                                    callback(update_data)
                            except Exception as e:
                                print(f"Callback error: {e}")
        
        except Exception as e:
            print(f"Error checking price for product {product_id}: {e}")
    
    def get_current_price(self, product_id: int) -> Optional[Dict]:
        """Get current price data for a product."""
        if product_id in self.monitoring:
            info = self.monitoring[product_id]
            if info["last_mid"] is not None:
                return {
                    "product_id": product_id,
                    "symbol": info["symbol"],
                    "bid": info["last_bid"],
                    "ask": info["last_ask"],
                    "mid": info["last_mid"],
                    "spread": info["last_ask"] - info["last_bid"],
                    "timestamp": info["last_update"]
                }
        return None
    
    def get_all_prices(self) -> Dict[int, Dict]:
        """Get current prices for all monitored products."""
        prices = {}
        for product_id in self.monitoring.keys():
            price_data = self.get_current_price(product_id)
            if price_data:
                prices[product_id] = price_data
        return prices

