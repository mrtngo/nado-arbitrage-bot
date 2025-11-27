"""
Nado Subscription Client for real-time price monitoring.

Subscribes to live market data via WebSocket for real-time updates.
"""

import asyncio
import json
import logging
import os
from typing import Any, Callable, Dict, List, Optional

import websockets
from dotenv import load_dotenv

load_dotenv()

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class NadoSubscriptionClient:
    """
    Client for subscribing to real-time Nado market data.
    
    Handles WebSocket connections, subscriptions, and automatic reconnection.
    """
    
    def __init__(
        self,
        ws_url: Optional[str] = None,
        ping_interval: int = 30,
        reconnect_delay: int = 5,
        max_reconnect_attempts: int = 10
    ):
        """
        Initialize subscription client.
        
        Args:
            ws_url: WebSocket endpoint URL
            ping_interval: Seconds between ping messages
            reconnect_delay: Seconds to wait before reconnecting
            max_reconnect_attempts: Maximum reconnection attempts (0 = infinite)
        """
        # Default to mainnet subscriptions endpoint
        # From: https://docs.nado.xyz/developer-resources/api/endpoints
        self.ws_url = ws_url or os.getenv(
            "NADO_SUBSCRIPTION_WS_URL",
            "wss://gateway.prod.nado.xyz/v1/subscribe"  # Mainnet subscriptions
        )
        self.ping_interval = ping_interval
        self.reconnect_delay = reconnect_delay
        self.max_reconnect_attempts = max_reconnect_attempts
        
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self.subscriptions: Dict[str, Dict[str, Any]] = {}
        self.callbacks: Dict[str, List[Callable]] = {}
        self.running = False
        self.reconnect_attempts = 0
        self._receive_task: Optional[asyncio.Task] = None
        self._ping_task: Optional[asyncio.Task] = None
    
    async def connect(self):
        """Connect to WebSocket endpoint."""
        try:
            logger.info(f"Connecting to {self.ws_url}...")
            self.ws = await websockets.connect(
                self.ws_url,
                ping_interval=self.ping_interval
            )
            logger.info("Connected successfully")
            self.reconnect_attempts = 0
            return True
        except Exception as e:
            logger.error(f"Connection failed: {e}")
            return False
    
    async def disconnect(self):
        """Disconnect from WebSocket."""
        self.running = False
        if self._receive_task:
            self._receive_task.cancel()
        if self._ping_task:
            self._ping_task.cancel()
        if self.ws:
            await self.ws.close()
            self.ws = None
        logger.info("Disconnected")
    
    async def subscribe_best_bid_offer(
        self,
        product_id: int,
        callback: Optional[Callable] = None,
        request_id: Optional[int] = None
    ):
        """
        Subscribe to best bid/offer (price) updates for a product.
        
        Uses the 'best_bid_offer' stream which provides real-time bid/ask prices.
        Documentation: https://docs.nado.xyz/developer-resources/api/subscriptions/streams
        
        Args:
            product_id: The product ID to subscribe to
            callback: Optional callback function to handle price updates
            request_id: Optional request ID (auto-incremented if not provided)
        """
        subscription_key = f"best_bid_offer_{product_id}"
        
        if request_id is None:
            request_id = len(self.subscriptions) + 1
        
        message = {
            "method": "subscribe",
            "stream": {
                "type": "best_bid_offer",
                "product_id": product_id
            },
            "id": request_id
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "best_bid_offer",
            "product_id": product_id,
            "request_id": request_id
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to best_bid_offer for product {product_id}")
    
    async def subscribe_market_price(
        self,
        product_id: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to market price updates (alias for subscribe_best_bid_offer).
        
        Args:
            product_id: The product ID to subscribe to
            callback: Optional callback function to handle price updates
        """
        return await self.subscribe_best_bid_offer(product_id, callback)
    
    async def subscribe_book_depth(
        self,
        product_id: int,
        callback: Optional[Callable] = None,
        request_id: Optional[int] = None
    ):
        """
        Subscribe to orderbook depth updates for a product.
        
        Documentation: https://docs.nado.xyz/developer-resources/api/subscriptions/streams
        
        Args:
            product_id: The product ID to subscribe to
            callback: Optional callback function to handle orderbook updates
            request_id: Optional request ID (auto-incremented if not provided)
        """
        subscription_key = f"book_depth_{product_id}"
        
        if request_id is None:
            request_id = len(self.subscriptions) + 1
        
        message = {
            "method": "subscribe",
            "stream": {
                "type": "book_depth",
                "product_id": product_id
            },
            "id": request_id
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "book_depth",
            "product_id": product_id,
            "request_id": request_id
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to book_depth for product {product_id}")
    
    async def subscribe_orderbook(
        self,
        product_id: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to orderbook updates (alias for subscribe_book_depth).
        
        Args:
            product_id: The product ID to subscribe to
            callback: Optional callback function to handle orderbook updates
        """
        return await self.subscribe_book_depth(product_id, callback)
    
    async def unsubscribe(self, subscription_key: str, request_id: Optional[int] = None):
        """Unsubscribe from a stream."""
        if subscription_key in self.subscriptions:
            subscription = self.subscriptions[subscription_key]
            
            if request_id is None:
                request_id = subscription.get("request_id", len(self.subscriptions) + 1)
            
            stream_type = subscription["type"]
            product_id = subscription["product_id"]
            
            message = {
                "method": "unsubscribe",
                "stream": {
                    "type": stream_type,
                    "product_id": product_id
                },
                "id": request_id
            }
            
            await self._send_message(message)
            del self.subscriptions[subscription_key]
            if subscription_key in self.callbacks:
                del self.callbacks[subscription_key]
            logger.info(f"Unsubscribed from {subscription_key}")
    
    async def _send_message(self, message: Dict[str, Any]):
        """Send a message through the WebSocket."""
        if not self.ws:
            raise RuntimeError("WebSocket not connected")
        
        await self.ws.send(json.dumps(message))
    
    async def _handle_message(self, message: Dict[str, Any]):
        """Handle incoming WebSocket messages."""
        # Check if it's a subscription response
        if "result" in message and "id" in message:
            # This is a subscription confirmation, ignore
            return
        
        # Check if it's an event/update
        stream_type = message.get("type")
        product_id = message.get("product_id")
        
        if stream_type == "best_bid_offer" and product_id is not None:
            subscription_key = f"best_bid_offer_{product_id}"
            if subscription_key in self.callbacks:
                for callback in self.callbacks[subscription_key]:
                    try:
                        if asyncio.iscoroutinefunction(callback):
                            await callback(message)
                        else:
                            callback(message)
                    except Exception as e:
                        logger.error(f"Callback error: {e}")
        
        elif stream_type == "book_depth" and product_id is not None:
            subscription_key = f"book_depth_{product_id}"
            if subscription_key in self.callbacks:
                for callback in self.callbacks[subscription_key]:
                    try:
                        if asyncio.iscoroutinefunction(callback):
                            await callback(message)
                        else:
                            callback(message)
                    except Exception as e:
                        logger.error(f"Callback error: {e}")
        
        # Log unhandled messages for debugging
        elif stream_type:
            logger.debug(f"Unhandled message type: {stream_type}")
    
    async def _receive_loop(self):
        """Main receive loop for WebSocket messages."""
        while self.running:
            try:
                if not self.ws:
                    break
                
                message = await self.ws.recv()
                data = json.loads(message)
                await self._handle_message(data)
                
            except websockets.exceptions.ConnectionClosed:
                logger.warning("WebSocket connection closed")
                if self.running:
                    await self._reconnect()
                break
            except asyncio.CancelledError:
                logger.info("Receive loop cancelled")
                break
            except RuntimeError as e:
                if "Event loop is closed" in str(e) or "no running event loop" in str(e):
                    logger.info("Event loop closed, stopping receive loop")
                    break
                logger.error(f"Error receiving message: {e}")
                await asyncio.sleep(1)
            except Exception as e:
                logger.error(f"Error receiving message: {e}")
                try:
                    await asyncio.sleep(1)
                except (RuntimeError, asyncio.CancelledError):
                    break
    
    async def _reconnect(self):
        """Attempt to reconnect to WebSocket."""
        if self.max_reconnect_attempts > 0 and self.reconnect_attempts >= self.max_reconnect_attempts:
            logger.error("Max reconnection attempts reached")
            self.running = False
            return
        
        self.reconnect_attempts += 1
        logger.info(f"Reconnecting... (attempt {self.reconnect_attempts})")
        
        await asyncio.sleep(self.reconnect_delay)
        
        if await self.connect():
            # Resubscribe to all channels
            for subscription_key, subscription in self.subscriptions.items():
                if subscription["type"] == "market_price":
                    await self.subscribe_market_price(
                        subscription["product_id"]
                    )
                elif subscription["type"] == "orderbook":
                    await self.subscribe_orderbook(
                        subscription["product_id"]
                    )
            
            # Restart receive loop
            if self.running:
                self._receive_task = asyncio.create_task(self._receive_loop())
    
    async def start(self):
        """Start the subscription client."""
        if not await self.connect():
            raise RuntimeError("Failed to connect")
        
        self.running = True
        self._receive_task = asyncio.create_task(self._receive_loop())
        logger.info("Subscription client started")
    
    async def stop(self):
        """Stop the subscription client."""
        self.running = False
        if self._receive_task:
            self._receive_task.cancel()
            try:
                await self._receive_task
            except asyncio.CancelledError:
                pass
        if self._ping_task:
            self._ping_task.cancel()
            try:
                await self._ping_task
            except asyncio.CancelledError:
                pass
        if self.ws:
            try:
                await self.ws.close()
            except:
                pass
            self.ws = None
        logger.info("Disconnected")
    
    def normalize_price(self, price: int) -> float:
        """Convert x18 price to human-readable format."""
        return price / 1e18
    
    def normalize_amount(self, amount: int) -> float:
        """Convert 18-decimal amount to human-readable format."""
        return amount / 1e18

