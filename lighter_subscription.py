"""
Lighter WebSocket Subscription Client for real-time market data.

Subscribes to live market data via WebSocket for real-time updates.
Documentation: https://apidocs.lighter.xyz/docs/websocket-reference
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


class LighterSubscriptionClient:
    """
    Client for subscribing to real-time Lighter market data.
    
    Handles WebSocket connections, subscriptions, and automatic reconnection.
    Documentation: https://apidocs.lighter.xyz/docs/websocket-reference
    """
    
    def __init__(
        self,
        ws_url: Optional[str] = None,
        auth_token: Optional[str] = None,
        ping_interval: int = 30,
        reconnect_delay: int = 5,
        max_reconnect_attempts: int = 10
    ):
        """
        Initialize subscription client.
        
        Args:
            ws_url: WebSocket endpoint URL
            auth_token: Authentication token for account-related channels
            ping_interval: Seconds between ping messages
            reconnect_delay: Seconds to wait before reconnecting
            max_reconnect_attempts: Maximum reconnection attempts (0 = infinite)
        """
        # Default to mainnet WebSocket endpoint
        # From: https://apidocs.lighter.xyz/docs/websocket-reference
        self.ws_url = ws_url or os.getenv(
            "LIGHTER_WS_URL",
            "wss://mainnet.zklighter.elliot.ai/stream"
        )
        self.auth_token = auth_token or os.getenv("LIGHTER_AUTH_TOKEN")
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
    
    async def subscribe_order_book(
        self,
        market_index: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to order book updates for a market.
        
        Args:
            market_index: The market index to subscribe to
            callback: Optional callback function to handle order book updates
        """
        channel = f"order_book/{market_index}"
        subscription_key = f"order_book_{market_index}"
        
        message = {
            "type": "subscribe",
            "channel": channel
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "order_book",
            "market_index": market_index,
            "channel": channel
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to order_book for market {market_index}")
    
    async def subscribe_height(
        self,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to blockchain height updates.
        
        Args:
            callback: Optional callback function to handle height updates
        """
        channel = "height"
        subscription_key = "height"
        
        message = {
            "type": "subscribe",
            "channel": channel
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "height",
            "channel": channel
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info("Subscribed to height updates")
    
    async def subscribe_account_tx(
        self,
        account_id: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to account transactions.
        
        Requires authentication token.
        
        Args:
            account_id: The account ID to subscribe to
            callback: Optional callback function to handle transaction updates
        """
        if not self.auth_token:
            raise ValueError("Authentication token required for account_tx subscription")
        
        channel = f"account_tx/{account_id}"
        subscription_key = f"account_tx_{account_id}"
        
        message = {
            "type": "subscribe",
            "channel": channel,
            "auth": self.auth_token
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "account_tx",
            "account_id": account_id,
            "channel": channel
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to account_tx for account {account_id}")
    
    async def subscribe_account_all_orders(
        self,
        account_id: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to all orders for an account.
        
        Requires authentication token.
        
        Args:
            account_id: The account ID to subscribe to
            callback: Optional callback function to handle order updates
        """
        if not self.auth_token:
            raise ValueError("Authentication token required for account_all_orders subscription")
        
        channel = f"account_all_orders/{account_id}"
        subscription_key = f"account_all_orders_{account_id}"
        
        message = {
            "type": "subscribe",
            "channel": channel,
            "auth": self.auth_token
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "account_all_orders",
            "account_id": account_id,
            "channel": channel
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to account_all_orders for account {account_id}")
    
    async def subscribe_account_orders(
        self,
        market_index: int,
        account_id: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to orders for an account on a specific market.
        
        Requires authentication token.
        
        Args:
            market_index: The market index
            account_id: The account ID to subscribe to
            callback: Optional callback function to handle order updates
        """
        if not self.auth_token:
            raise ValueError("Authentication token required for account_orders subscription")
        
        channel = f"account_orders/{market_index}/{account_id}"
        subscription_key = f"account_orders_{market_index}_{account_id}"
        
        message = {
            "type": "subscribe",
            "channel": channel,
            "auth": self.auth_token
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "account_orders",
            "market_index": market_index,
            "account_id": account_id,
            "channel": channel
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to account_orders for market {market_index}, account {account_id}")
    
    async def subscribe_account_all_trades(
        self,
        account_id: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to all trades for an account.
        
        Requires authentication token.
        
        Args:
            account_id: The account ID to subscribe to
            callback: Optional callback function to handle trade updates
        """
        if not self.auth_token:
            raise ValueError("Authentication token required for account_all_trades subscription")
        
        channel = f"account_all_trades/{account_id}"
        subscription_key = f"account_all_trades_{account_id}"
        
        message = {
            "type": "subscribe",
            "channel": channel,
            "auth": self.auth_token
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "account_all_trades",
            "account_id": account_id,
            "channel": channel
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to account_all_trades for account {account_id}")
    
    async def subscribe_account_all_positions(
        self,
        account_id: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to all positions for an account.
        
        Requires authentication token.
        
        Args:
            account_id: The account ID to subscribe to
            callback: Optional callback function to handle position updates
        """
        if not self.auth_token:
            raise ValueError("Authentication token required for account_all_positions subscription")
        
        channel = f"account_all_positions/{account_id}"
        subscription_key = f"account_all_positions_{account_id}"
        
        message = {
            "type": "subscribe",
            "channel": channel,
            "auth": self.auth_token
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "account_all_positions",
            "account_id": account_id,
            "channel": channel
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to account_all_positions for account {account_id}")
    
    async def subscribe_pool_data(
        self,
        account_id: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to pool data for an account.
        
        Requires authentication token.
        
        Args:
            account_id: The account ID to subscribe to
            callback: Optional callback function to handle pool data updates
        """
        if not self.auth_token:
            raise ValueError("Authentication token required for pool_data subscription")
        
        channel = f"pool_data/{account_id}"
        subscription_key = f"pool_data_{account_id}"
        
        message = {
            "type": "subscribe",
            "channel": channel,
            "auth": self.auth_token
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "pool_data",
            "account_id": account_id,
            "channel": channel
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to pool_data for account {account_id}")
    
    async def subscribe_pool_info(
        self,
        account_id: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to pool info for an account.
        
        Requires authentication token.
        
        Args:
            account_id: The account ID to subscribe to
            callback: Optional callback function to handle pool info updates
        """
        if not self.auth_token:
            raise ValueError("Authentication token required for pool_info subscription")
        
        channel = f"pool_info/{account_id}"
        subscription_key = f"pool_info_{account_id}"
        
        message = {
            "type": "subscribe",
            "channel": channel,
            "auth": self.auth_token
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "pool_info",
            "account_id": account_id,
            "channel": channel
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to pool_info for account {account_id}")
    
    async def subscribe_notification(
        self,
        account_id: int,
        callback: Optional[Callable] = None
    ):
        """
        Subscribe to notifications for an account.
        
        Requires authentication token.
        
        Args:
            account_id: The account ID to subscribe to
            callback: Optional callback function to handle notification updates
        """
        if not self.auth_token:
            raise ValueError("Authentication token required for notification subscription")
        
        channel = f"notification/{account_id}"
        subscription_key = f"notification_{account_id}"
        
        message = {
            "type": "subscribe",
            "channel": channel,
            "auth": self.auth_token
        }
        
        await self._send_message(message)
        self.subscriptions[subscription_key] = {
            "type": "notification",
            "account_id": account_id,
            "channel": channel
        }
        
        if callback:
            if subscription_key not in self.callbacks:
                self.callbacks[subscription_key] = []
            self.callbacks[subscription_key].append(callback)
        
        logger.info(f"Subscribed to notification for account {account_id}")
    
    async def unsubscribe(self, subscription_key: str):
        """Unsubscribe from a channel."""
        if subscription_key in self.subscriptions:
            subscription = self.subscriptions[subscription_key]
            channel = subscription["channel"]
            
            message = {
                "type": "unsubscribe",
                "channel": channel
            }
            
            if self.auth_token and ("account" in channel or "pool" in channel or "notification" in channel):
                message["auth"] = self.auth_token
            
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
        msg_type = message.get("type", "")
        channel = message.get("channel", "")
        
        # Debug: log all messages for market 0
        if "0" in str(channel) or "0" in str(message):
            logger.info(f"[Market 0 Debug] Type: {msg_type}, Channel: {channel}, Message keys: {list(message.keys())}")
        
        # Handle subscription confirmations
        if msg_type.startswith("subscribed/"):
            logger.info(f"Subscription confirmed: {channel}")
            return
        
        # Handle updates
        if msg_type.startswith("update/"):
            # Extract channel type from channel name
            # Channel format can be "order_book:1" or "order_book/1"
            if ":" in channel:
                channel_type = channel.split(":")[0]
                channel_id = channel.split(":")[1] if ":" in channel else None
            elif "/" in channel:
                channel_type = channel.split("/")[0]
                channel_id = channel.split("/")[1] if "/" in channel else None
            else:
                channel_type = channel
                channel_id = None
            
            # Find matching subscription
            subscription_key = None
            for key, sub in self.subscriptions.items():
                sub_channel = sub.get("channel", "")
                # Match by exact channel or by channel type + market_index
                if sub_channel == channel:
                    subscription_key = key
                    break
                elif channel_type == "order_book" and channel_id:
                    # For order_book, match by market_index (handle 0 correctly - can't use 'if market_idx' as 0 is falsy)
                    market_idx = sub.get("market_index")
                    if market_idx is not None and (str(market_idx) == channel_id or int(market_idx) == int(channel_id)):
                        subscription_key = key
                        break
                elif channel_type == "market_stats" and channel_id:
                    # For market_stats, match by market_index (handle both string and int comparison)
                    market_idx = sub.get("market_index")
                    if market_idx is not None:
                        # Try both string and int comparison
                        if str(market_idx) == channel_id or int(market_idx) == int(channel_id):
                            subscription_key = key
                            break
                elif channel_type in key:
                    subscription_key = key
                    break
            
            if subscription_key and subscription_key in self.callbacks:
                for callback in self.callbacks[subscription_key]:
                    try:
                        if asyncio.iscoroutinefunction(callback):
                            await callback(message)
                        else:
                            callback(message)
                    except Exception as e:
                        logger.error(f"Callback error: {e}")
            elif subscription_key:
                # Found subscription but no callbacks registered
                logger.warning(f"Subscription {subscription_key} found but no callbacks registered for channel {channel}")
            elif "0" in channel:
                # Debug: log unmatched messages for market 0
                logger.debug(f"Unmatched message for market 0: type={msg_type}, channel={channel}, available subscriptions: {list(self.subscriptions.keys())}")
        else:
            logger.debug(f"Unhandled message type: {msg_type}, channel: {channel}")
    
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
                channel = subscription["channel"]
                message = {
                    "type": "subscribe",
                    "channel": channel
                }
                
                if self.auth_token and ("account" in channel or "pool" in channel or "notification" in channel):
                    message["auth"] = self.auth_token
                
                await self._send_message(message)
            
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

