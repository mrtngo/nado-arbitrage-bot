"""
Script to help find ETH market index on Lighter.

This script will:
1. Subscribe to market_stats for markets 1-20
2. Display which markets have ETH-like prices (~$3000)
3. Show funding rates and other market data
"""

import asyncio
import json
from lighter_subscription import LighterSubscriptionClient


def print_market_stats(data: dict):
    """Callback for market stats updates."""
    channel = data.get("channel", "")
    market_stats = data.get("market_stats", {})
    
    if not market_stats:
        return
    
    market_id = market_stats.get("market_id", "?")
    index_price = float(market_stats.get("index_price", 0))
    mark_price = float(market_stats.get("mark_price", 0))
    funding_rate = market_stats.get("current_funding_rate", "0")
    
    # Extract market index from channel (e.g., "market_stats:5" -> 5)
    market_index = None
    if ":" in channel:
        try:
            market_index = int(channel.split(":")[1])
        except:
            pass
    
    # Check if this looks like ETH (price around $2000-$4000)
    if 2000 <= index_price <= 4000:
        print(f"\n{'='*60}")
        print(f"🎯 POTENTIAL ETH FOUND!")
        print(f"{'='*60}")
        print(f"Market Index: {market_index}")
        print(f"Market ID: {market_id}")
        print(f"Index Price: ${index_price:,.2f}")
        print(f"Mark Price: ${mark_price:,.2f}")
        print(f"Funding Rate: {funding_rate}")
        print(f"Full Data: {json.dumps(market_stats, indent=2)}")
        print(f"{'='*60}\n")
    elif index_price > 0:
        # Show other markets for reference
        print(f"Market {market_index}: ${index_price:,.2f} (ID: {market_id})")


async def find_eth():
    """Find ETH market index by subscribing to market_stats."""
    client = LighterSubscriptionClient()
    
    try:
        print("=" * 60)
        print("Finding ETH on Lighter Exchange")
        print("=" * 60)
        print("\nConnecting to Lighter WebSocket...")
        
        await client.start()
        print("Connected!\n")
        
        print("Subscribing to market_stats for markets 1-20...")
        print("Looking for markets with ETH-like prices (~$2000-$4000)\n")
        
        # Subscribe to market_stats for markets 1-20
        for market_idx in range(1, 21):
            try:
                # Use the subscribe method - check if market_stats subscription exists
                # If not, we'll need to add it to the client
                channel = f"market_stats/{market_idx}"
                message = {
                    "type": "subscribe",
                    "channel": channel
                }
                await client._send_message(message)
                print(f"  Subscribed to market_stats/{market_idx}")
            except Exception as e:
                print(f"  Failed to subscribe to market {market_idx}: {e}")
        
        print("\n" + "=" * 60)
        print("Waiting for market_stats updates...")
        print("(Press Ctrl+C to stop after seeing results)")
        print("=" * 60 + "\n")
        
        # Keep running and handle messages
        # We need to manually handle market_stats messages since they might not be in callbacks
        await asyncio.sleep(30)  # Wait 30 seconds for data
        
    except KeyboardInterrupt:
        print("\n\nStopping...")
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
    finally:
        await client.stop()
        print("\nDisconnected")


async def find_eth_via_orderbook():
    """Alternative: Find ETH by checking orderbook prices for markets 1-50."""
    client = LighterSubscriptionClient()
    results = {}
    
    def create_callback(market_idx):
        def callback(data):
            orderbook = data.get('order_book', {})
            bids = orderbook.get('bids', [])
            if bids:
                price = float(bids[0].get('price', 0))
                if market_idx not in results or results[market_idx] != price:
                    results[market_idx] = price
                    if 2000 <= price <= 4000:
                        print(f"\n🎯 ETH FOUND! Market {market_idx}: ${price:,.2f}")
                    elif price > 0:
                        print(f"Market {market_idx}: ${price:,.2f}")
        return callback
    
    try:
        print("=" * 60)
        print("Finding ETH on Lighter via Orderbook (Markets 1-50)")
        print("=" * 60)
        print("\nConnecting...")
        
        await client.start()
        print("Connected!\n")
        
        print("Subscribing to orderbooks for markets 1-50...")
        for i in range(1, 51):
            await client.subscribe_order_book(i, callback=create_callback(i))
        
        print("Waiting 10 seconds for data...\n")
        await asyncio.sleep(10)
        
        print("\n" + "=" * 60)
        print("Results:")
        print("=" * 60)
        eth_markets = []
        for market_idx in sorted(results.keys()):
            price = results[market_idx]
            if 2000 <= price <= 4000:
                eth_markets.append(market_idx)
                print(f"  ✅ Market {market_idx}: ${price:,.2f} (LIKELY ETH)")
            elif 80000 <= price <= 100000:
                print(f"  Market {market_idx}: ${price:,.2f} (BTC)")
            elif 100 <= price <= 200:
                print(f"  Market {market_idx}: ${price:,.2f} (SOL)")
        
        if eth_markets:
            print(f"\n🎯 ETH Market Indexes Found: {eth_markets}")
        else:
            print("\n⚠️  No ETH markets found in range 1-50")
            print("   Try checking markets 51-100 or check Lighter's documentation")
        
        await client.stop()
    except Exception as e:
        print(f"Error: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "orderbook":
        asyncio.run(find_eth_via_orderbook())
    else:
        print("\nUsage:")
        print("  python find_eth_on_lighter.py          # Try market_stats (may need auth)")
        print("  python find_eth_on_lighter.py orderbook # Use orderbook method (recommended)")
        print("\nRunning orderbook method...\n")
        asyncio.run(find_eth_via_orderbook())

