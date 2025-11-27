"""
Real-time price monitoring using WebSocket subscriptions.

This uses the Nado subscriptions API for true real-time updates via WebSocket.
More efficient than polling - receives updates as they happen!
"""

import asyncio
from datetime import datetime
from nado_subscription import NadoSubscriptionClient


def normalize_price(price: str) -> float:
    """Convert x18 price to human-readable format."""
    return int(price) / 1e18


def normalize_amount(amount: str) -> float:
    """Convert 18-decimal amount to human-readable format."""
    return int(amount) / 1e18


def create_price_callback(product_id: int, symbol: str):
    """Create a callback function for price updates."""
    def callback(data: dict):
        """Handle price update from WebSocket."""
        bid_price = normalize_price(data.get("bid_price", "0"))
        ask_price = normalize_price(data.get("ask_price", "0"))
        bid_qty = normalize_amount(data.get("bid_qty", "0"))
        ask_qty = normalize_amount(data.get("ask_qty", "0"))
        mid = (bid_price + ask_price) / 2
        spread = ask_price - bid_price
        spread_pct = (spread / mid) * 100 if mid > 0 else 0
        
        timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        
        print(f"[{timestamp}] {symbol:12} | "
              f"Bid: ${bid_price:>10,.2f} ({bid_qty:>8.4f}) | "
              f"Ask: ${ask_price:>10,.2f} ({ask_qty:>8.4f}) | "
              f"Mid: ${mid:>10,.2f} | "
              f"Spread: {spread_pct:>6.4f}%")
    
    return callback


async def monitor_prices_websocket(product_ids: list, symbols: dict):
    """
    Monitor prices using WebSocket subscriptions.
    
    Args:
        product_ids: List of product IDs to monitor
        symbols: Dict mapping product_id to symbol name
    """
    client = NadoSubscriptionClient()
    
    try:
        # Start the client
        await client.start()
        
        print("Subscribing to real-time price updates via WebSocket...")
        print("=" * 100)
        
        # Subscribe to best_bid_offer for each product
        for product_id in product_ids:
            symbol = symbols.get(product_id, f"Product-{product_id}")
            callback = create_price_callback(product_id, symbol)
            await client.subscribe_best_bid_offer(product_id, callback)
        
        print(f"\n{'='*100}")
        print(f"Real-time Price Monitoring via WebSocket - {len(product_ids)} products")
        print(f"{'='*100}")
        print(f"{'Symbol':<12} | {'Bid Price':>12} | {'Bid Qty':>10} | {'Ask Price':>12} | {'Ask Qty':>10} | {'Mid':>12} | {'Spread %':>10}")
        print(f"{'-'*100}")
        print("\nReceiving real-time updates... (Press Ctrl+C to stop)\n")
        
        # Keep running - updates come via callbacks
        while True:
            await asyncio.sleep(1)
    
    except KeyboardInterrupt:
        print("\n\nStopping WebSocket monitoring...")
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
    finally:
        await client.stop()
        print("Disconnected from WebSocket")


async def main():
    """Main function."""
    # Common perpetual products to monitor
    product_ids = [2, 4, 8]  # BTC-PERP, ETH-PERP, SOL-PERP
    symbols = {
        2: "BTC-PERP",
        4: "ETH-PERP",
        8: "SOL-PERP"
    }
    
    print("Nado Real-time Price Monitor (WebSocket)")
    print("=" * 100)
    print(f"Monitoring {len(product_ids)} products: {', '.join(symbols.values())}")
    print("Using WebSocket subscriptions for true real-time updates")
    print("=" * 100)
    
    await monitor_prices_websocket(product_ids, symbols)


if __name__ == "__main__":
    asyncio.run(main())

