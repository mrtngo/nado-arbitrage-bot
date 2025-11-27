"""
Nado API Client for interacting with Nado Gateway API.

Supports both WebSocket and REST queries as documented at:
https://docs.nado.xyz/developer-resources/api/gateway/queries
"""

import asyncio
import json
import os
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

import aiohttp
import websockets
from dotenv import load_dotenv

load_dotenv()


class NadoClient:
    """
    Client for interacting with Nado Gateway API.
    
    All amounts are normalized to 18 decimal places.
    Prices are in x18 format (e.g., $20,000 = 20,000 * 1e18).
    """
    
    def __init__(
        self,
        ws_url: Optional[str] = None,
        rest_url: Optional[str] = None,
        use_websocket: bool = True
    ):
        """
        Initialize Nado client.
        
        Args:
            ws_url: WebSocket endpoint URL
            rest_url: REST endpoint URL
            use_websocket: Whether to use WebSocket (default) or REST
        """
        # Default endpoints - can be overridden via env vars or parameters
        # Mainnet: https://docs.nado.xyz/developer-resources/api/endpoints
        default_ws = os.getenv(
            "NADO_GATEWAY_WS_URL",
            "wss://gateway.prod.nado.xyz/v1/ws"  # Mainnet (Ink Mainnet)
        )
        default_rest = os.getenv(
            "NADO_GATEWAY_REST_URL",
            "https://gateway.prod.nado.xyz/v1"  # Mainnet (Ink Mainnet)
        )
        
        self.ws_url = ws_url or default_ws
        self.rest_url = rest_url or default_rest
        self.use_websocket = use_websocket
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self.session: Optional[aiohttp.ClientSession] = None
    
    async def __aenter__(self):
        """Async context manager entry."""
        if self.use_websocket:
            self.ws = await websockets.connect(self.ws_url)
        else:
            self.session = aiohttp.ClientSession()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        if self.ws:
            await self.ws.close()
        if self.session:
            await self.session.close()
    
    async def query(
        self,
        query_type: str,
        params: Optional[Dict[str, Any]] = None,
        request_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Execute a query via WebSocket or REST.
        
        Args:
            query_type: Type of query (e.g., 'get_market_price', 'get_symbols')
            params: Query parameters
            request_id: Optional request ID for tracking
        
        Returns:
            Response in format:
            {
                "status": "success" | "failure",
                "data"?: {...},
                "error"?: "...",
                "error_code"?: ...,
                "request_type": "..."
            }
        """
        if self.use_websocket and self.ws:
            return await self._query_websocket(query_type, params, request_id)
        else:
            return await self._query_rest(query_type, params)
    
    async def _query_websocket(
        self,
        query_type: str,
        params: Optional[Dict[str, Any]],
        request_id: Optional[str]
    ) -> Dict[str, Any]:
        """Execute query via WebSocket."""
        if not self.ws:
            raise RuntimeError("WebSocket not connected")
        
        message = {
            "type": "query",
            "query": query_type,
        }
        
        if params:
            message["params"] = params
        
        if request_id:
            message["request_id"] = request_id
        
        await self.ws.send(json.dumps(message))
        response = await self.ws.recv()
        return json.loads(response)
    
    async def _query_rest(
        self,
        query_type: str,
        params: Optional[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Execute query via REST API."""
        if not self.session:
            self.session = aiohttp.ClientSession()
        
        # REST API uses the query name directly as "type" field
        # Map our method names to actual API query types
        query_type_map = {
            "get_status": "status",
            "get_symbols": "symbols",
            "get_market_price": "market_price",
            "get_market_prices": "market_prices",
            "get_orderbook": "orderbook",
            "get_market_liquidity": "market_liquidity",
            "get_all_products": "all_products",
        }
        
        # Use mapped type or original if not in map
        api_type = query_type_map.get(query_type, query_type.replace("get_", ""))
        
        # Build request body for POST
        payload = {
            "type": api_type
        }
        
        # Special handling for market_prices - it might need product_ids array
        if query_type == "get_market_prices":
            # Try without params first, or with product_ids if provided
            if params and "product_ids" in params:
                payload["product_ids"] = params["product_ids"]
        elif params:
            # For other queries, merge params into payload
            payload.update(params)
        
        # Use POST for REST queries
        async with self.session.post(
            f"{self.rest_url}/query",
            json=payload
        ) as response:
            # Check if response is JSON
            content_type = response.headers.get('Content-Type', '')
            if 'application/json' in content_type:
                return await response.json()
            else:
                # Try to get text response for debugging
                text = await response.text()
                # Try to parse as JSON anyway
                try:
                    return json.loads(text)
                except json.JSONDecodeError:
                    # Return error format
                    return {
                        "status": "failure",
                        "error": f"API returned non-JSON: {text[:200]}",
                        "error_code": response.status,
                        "request_type": query_type
                    }
    
    # Convenience methods for common queries
    
    async def get_status(self) -> Dict[str, Any]:
        """Get gateway status."""
        return await self.query("get_status")
    
    async def get_symbols(self) -> Dict[str, Any]:
        """Get all available symbols."""
        return await self.query("get_symbols")
    
    async def get_market_price(self, product_id: int) -> Dict[str, Any]:
        """
        Get current market price for a product.
        
        Args:
            product_id: The product ID
        """
        return await self.query("get_market_price", {"product_id": product_id})
    
    async def get_market_prices(self, product_ids: Optional[List[int]] = None) -> Dict[str, Any]:
        """
        Get market prices for products.
        
        Args:
            product_ids: Optional list of product IDs. If None, gets prices for all products.
        
        Returns:
            Response with market_prices array containing bid_x18 and ask_x18 for each product
        """
        params = {}
        if product_ids:
            params["product_ids"] = product_ids
        return await self.query("get_market_prices", params if params else None)
    
    async def get_orderbook(self, product_id: int) -> Dict[str, Any]:
        """
        Get orderbook for a product.
        
        Args:
            product_id: The product ID
        """
        return await self.query("get_orderbook", {"product_id": product_id})
    
    async def get_market_liquidity(self, product_id: int) -> Dict[str, Any]:
        """
        Get market liquidity information.
        
        Args:
            product_id: The product ID
        """
        return await self.query("get_market_liquidity", {"product_id": product_id})
    
    async def get_all_products(self) -> Dict[str, Any]:
        """Get all products information."""
        return await self.query("get_all_products")
    
    async def get_max_order_size(
        self,
        product_id: int,
        subaccount: str,
        side: str  # "bid" or "ask"
    ) -> Dict[str, Any]:
        """
        Get maximum order size for a subaccount.
        
        Args:
            product_id: The product ID
            subaccount: Subaccount address
            side: "bid" or "ask"
        """
        return await self.query(
            "get_max_order_size",
            {
                "product_id": product_id,
                "subaccount": subaccount,
                "side": side
            }
        )
    
    def normalize_amount(self, amount: int) -> float:
        """
        Convert normalized 18-decimal amount to human-readable format.
        
        Args:
            amount: Amount in 18-decimal format (e.g., 1e18 = 1.0)
        
        Returns:
            Human-readable amount
        """
        return amount / 1e18
    
    def normalize_price(self, price: int) -> float:
        """
        Convert x18 price to human-readable format.
        
        Args:
            price: Price in x18 format (e.g., 20000 * 1e18 = $20,000)
        
        Returns:
            Human-readable price
        """
        return price / 1e18
    
    def to_x18(self, value: float) -> int:
        """
        Convert human-readable value to x18 format.
        
        Args:
            value: Human-readable value (e.g., 20000.0)
        
        Returns:
            Value in x18 format (e.g., 20000 * 1e18)
        """
        return int(value * 1e18)
    
    def to_pow_10(self, value: float, decimals: int = 18) -> int:
        """
        Convert human-readable value to power of 10 format.
        
        Args:
            value: Human-readable value
            decimals: Number of decimal places (default 18)
        
        Returns:
            Value in power of 10 format
        """
        return int(value * (10 ** decimals))
    
    async def place_order(
        self,
        product_id: int,
        side: str,  # "bid" or "ask"
        price: float,  # Human-readable price
        amount: float,  # Human-readable amount
        order_type: str = "limit",  # "limit" or "market"
        subaccount: Optional[str] = None,
        expiration_seconds: int = 40
    ) -> Dict[str, Any]:
        """
        Place an order on Nado.
        
        Note: This requires authentication and may need to use the Nado Protocol SDK
        for full functionality. This is a basic implementation.
        
        Args:
            product_id: The product ID to trade
            side: "bid" (buy) or "ask" (sell)
            price: Price in human-readable format (e.g., 20000.0)
            amount: Amount in human-readable format (e.g., 0.1)
            order_type: "limit" or "market"
            subaccount: Optional subaccount address
            expiration_seconds: Order expiration time in seconds
        
        Returns:
            Order response
        """
        # Convert to x18 format
        price_x18 = self.to_x18(price)
        amount_x18 = self.to_pow_10(amount, 18)
        
        # For now, return a placeholder response
        # In production, this would need to integrate with Nado's order API
        # which may require the nado-protocol SDK or authenticated endpoints
        return {
            "status": "error",
            "error": "Order placement requires authentication. Please use the Nado Protocol SDK or authenticated endpoints.",
            "note": "See https://docs.nado.xyz/developer-resources/typescript-sdk for order placement"
        }

