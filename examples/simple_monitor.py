"""
Simple real-time price monitor example.

Monitors a single product with minimal output.
"""

import asyncio
from nado_realtime import NadoRealtimeMonitor


async def main():
    """Monitor BTC-PERP price."""
    monitor = NadoRealtimeMonitor(poll_interval=1.0)
    
    def price_update(data):
        """Handle price updates."""
        print(f"[{data['timestamp_str']}] {data['symbol']}: "
              f"${data['mid']:,.2f} "
              f"(Bid: ${data['bid']:,.2f}, Ask: ${data['ask']:,.2f}, "
              f"Spread: {data['spread_pct']:.4f}%)")
    
    try:
        await monitor.start()
        monitor.add_product(2, "BTC-PERP", callback=price_update)
        
        print("Monitoring BTC-PERP prices... (Press Ctrl+C to stop)")
        await asyncio.sleep(60)  # Monitor for 60 seconds
    
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        await monitor.stop()


if __name__ == "__main__":
    asyncio.run(main())

