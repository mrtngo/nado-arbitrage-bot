"""
Real-time price monitoring example for Nado.

This script demonstrates how to monitor prices in real-time using efficient polling.
"""

import asyncio
from datetime import datetime
from nado_realtime import NadoRealtimeMonitor


# Track price history for display
price_history = {}


def price_callback(product_id: int, symbol: str):
    """
    Create a callback function for price updates.
    
    Args:
        product_id: Product ID
        symbol: Symbol name for display
    """
    def callback(data: dict):
        """Handle price update."""
        timestamp = data["timestamp"].strftime("%H:%M:%S") if data.get("timestamp") else datetime.now().strftime("%H:%M:%S")
        
        # Store in history
        price_history[product_id] = data.copy()
        price_history[product_id]["timestamp_str"] = timestamp
        
        # Display update
        print(f"\r[{timestamp}] {symbol:12} | "
              f"Bid: ${data['bid']:>10,.2f} | "
              f"Ask: ${data['ask']:>10,.2f} | "
              f"Mid: ${data['mid']:>10,.2f} | "
              f"Spread: ${data['spread']:>6,.2f} ({data['spread_pct']:>6.4f}%)", end="", flush=True)
    
    return callback


async def monitor_prices(product_ids: list, symbols: dict):
    """
    Monitor prices for multiple products in real-time.
    
    Args:
        product_ids: List of product IDs to monitor
        symbols: Dict mapping product_id to symbol name
    """
    monitor = NadoRealtimeMonitor(poll_interval=0.5, price_change_threshold=0.01)
    
    try:
        # Start the monitor
        await monitor.start()
        
        # Add products to monitor
        print("Starting price monitoring...")
        for product_id in product_ids:
            symbol = symbols.get(product_id, f"Product-{product_id}")
            callback = price_callback(product_id, symbol)
            monitor.add_product(product_id, symbol, callback)
        
        print(f"\n{'='*100}")
        print(f"Real-time Price Monitoring - {len(product_ids)} products")
        print(f"Polling interval: {monitor.poll_interval}s")
        print(f"{'='*100}")
        print(f"{'Symbol':<12} | {'Bid':>12} | {'Ask':>12} | {'Mid':>12} | {'Spread':>12} | {'Spread %':>10}")
        print(f"{'-'*100}")
        
        # Keep running and periodically print summary
        summary_counter = 0
        while True:
            await asyncio.sleep(1)
            summary_counter += 1
            
            # Print summary every 10 seconds
            if summary_counter >= 10 and price_history:
                print("\n" + "="*100)
                print("Current Prices Summary:")
                print("="*100)
                for pid, data in sorted(price_history.items()):
                    print(f"{data['symbol']:12} | "
                          f"${data['bid']:>10,.2f} | "
                          f"${data['ask']:>10,.2f} | "
                          f"${data['mid']:>10,.2f} | "
                          f"${data['spread']:>10,.2f} | "
                          f"{data['spread_pct']:>8.4f}%")
                print("="*100)
                summary_counter = 0
    
    except KeyboardInterrupt:
        print("\n\nStopping price monitoring...")
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
    finally:
        await monitor.stop()
        print("Disconnected")


async def main():
    """Main function."""
    # Common perpetual products to monitor
    # Product IDs: BTC-PERP=2, ETH-PERP=4, SOL-PERP=8
    product_ids = [2, 4, 8]  # BTC-PERP, ETH-PERP, SOL-PERP
    symbols = {
        2: "BTC-PERP",
        4: "ETH-PERP",
        8: "SOL-PERP"
    }
    
    print("Nado Real-time Price Monitor")
    print("=" * 100)
    print(f"Monitoring {len(product_ids)} products: {', '.join(symbols.values())}")
    print("Press Ctrl+C to stop")
    print("=" * 100)
    
    await monitor_prices(product_ids, symbols)


if __name__ == "__main__":
    asyncio.run(main())

