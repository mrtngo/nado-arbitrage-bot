"""
Test script for Lighter WebSocket subscriptions.

This demonstrates how to use the Lighter WebSocket client to subscribe to
real-time market data. You can test public channels (order_book, height) without
authentication, or account-related channels with an auth token.

Documentation: https://apidocs.lighter.xyz/docs/websocket-reference
"""

import asyncio
import json
import sys
from datetime import datetime
from pathlib import Path

# Add parent directory to path to import lighter_subscription
sys.path.insert(0, str(Path(__file__).parent.parent))
from lighter_subscription import LighterSubscriptionClient


def print_order_book_update(data: dict):
    """Callback for order book updates."""
    channel = data.get("channel", "")
    msg_type = data.get("type", "")
    
    print(f"\n[{datetime.now().strftime('%H:%M:%S.%f')[:-3]}] Order Book Update")
    print(f"  Channel: {channel}")
    print(f"  Type: {msg_type}")
    
    # Order book updates contain asks and bids
    if "asks" in data:
        print(f"  Asks: {len(data['asks'])} levels")
        if data["asks"]:
            print(f"    Best Ask: {data['asks'][0]}")
    
    if "bids" in data:
        print(f"  Bids: {len(data['bids'])} levels")
        if data["bids"]:
            print(f"    Best Bid: {data['bids'][0]}")
    
    # Print full data for debugging (truncated)
    data_str = json.dumps(data, indent=2)
    if len(data_str) > 500:
        print(f"  Data (truncated): {data_str[:500]}...")
    else:
        print(f"  Data: {data_str}")


def print_height_update(data: dict):
    """Callback for height updates."""
    height = data.get("height", "N/A")
    channel = data.get("channel", "")
    msg_type = data.get("type", "")
    
    print(f"[{datetime.now().strftime('%H:%M:%S.%f')[:-3]}] Height Update: {height} (channel: {channel}, type: {msg_type})")


def print_account_update(data: dict):
    """Callback for account-related updates."""
    channel = data.get("channel", "")
    msg_type = data.get("type", "")
    
    print(f"\n[{datetime.now().strftime('%H:%M:%S.%f')[:-3]}] Account Update")
    print(f"  Channel: {channel}")
    print(f"  Type: {msg_type}")
    
    # Print relevant data based on type
    if "txs" in data:
        print(f"  Transactions: {len(data['txs'])}")
        if data["txs"]:
            print(f"    Latest: {data['txs'][0]}")
    
    if "orders" in data:
        print(f"  Orders: {json.dumps(data['orders'], indent=4)[:300]}...")
    
    if "trades" in data:
        print(f"  Trades: {json.dumps(data['trades'], indent=4)[:300]}...")
    
    if "positions" in data:
        print(f"  Positions: {json.dumps(data['positions'], indent=4)[:300]}...")
    
    # Print full data for debugging (truncated)
    data_str = json.dumps(data, indent=2)
    if len(data_str) > 500:
        print(f"  Data (truncated): {data_str[:500]}...")
    else:
        print(f"  Data: {data_str}")


async def test_public_channels():
    """Test public channels that don't require authentication."""
    client = LighterSubscriptionClient()
    
    try:
        print("=" * 80)
        print("Testing Lighter WebSocket - Public Channels")
        print("=" * 80)
        print("\nConnecting to Lighter WebSocket...")
        
        await client.start()
        print("Connected!\n")
        
        # Subscribe to height updates (public, no auth required)
        print("Subscribing to height updates...")
        await client.subscribe_height(callback=print_height_update)
        
        # Subscribe to order book for market 1 (public, no auth required)
        # Note: You may need to adjust the market_index based on available markets
        print("Subscribing to order book for market 1...")
        await client.subscribe_order_book(market_index=1, callback=print_order_book_update)
        
        print("\n" + "=" * 80)
        print("Listening for updates... (Press Ctrl+C to stop)")
        print("=" * 80 + "\n")
        
        # Keep running - updates come via callbacks
        while True:
            await asyncio.sleep(1)
    
    except KeyboardInterrupt:
        print("\n\nStopping...")
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
    finally:
        await client.stop()
        print("Disconnected")


async def test_account_channels():
    """Test account-related channels (requires authentication token)."""
    import os
    from dotenv import load_dotenv
    
    load_dotenv()
    
    auth_token = os.getenv("LIGHTER_AUTH_TOKEN")
    if not auth_token:
        print("=" * 80)
        print("Account Channels Test - Authentication Required")
        print("=" * 80)
        print("\nTo test account channels, set LIGHTER_AUTH_TOKEN in your .env file")
        print("or pass it directly to LighterSubscriptionClient.")
        print("\nExample:")
        print("  LIGHTER_AUTH_TOKEN=your_token_here")
        return
    
    # You'll need to know your account ID
    account_id = int(os.getenv("LIGHTER_ACCOUNT_ID", "0"))
    if account_id == 0:
        print("=" * 80)
        print("Account Channels Test - Account ID Required")
        print("=" * 80)
        print("\nTo test account channels, set LIGHTER_ACCOUNT_ID in your .env file")
        print("Example:")
        print("  LIGHTER_ACCOUNT_ID=12345")
        return
    
    client = LighterSubscriptionClient(auth_token=auth_token)
    
    try:
        print("=" * 80)
        print("Testing Lighter WebSocket - Account Channels")
        print("=" * 80)
        print(f"\nConnecting to Lighter WebSocket (Account ID: {account_id})...")
        
        await client.start()
        print("Connected!\n")
        
        # Subscribe to account transactions
        print(f"Subscribing to account transactions for account {account_id}...")
        await client.subscribe_account_tx(account_id, callback=print_account_update)
        
        # Subscribe to account orders
        print(f"Subscribing to all orders for account {account_id}...")
        await client.subscribe_account_all_orders(account_id, callback=print_account_update)
        
        # Subscribe to account positions
        print(f"Subscribing to all positions for account {account_id}...")
        await client.subscribe_account_all_positions(account_id, callback=print_account_update)
        
        print("\n" + "=" * 80)
        print("Listening for account updates... (Press Ctrl+C to stop)")
        print("=" * 80 + "\n")
        
        # Keep running - updates come via callbacks
        while True:
            await asyncio.sleep(1)
    
    except KeyboardInterrupt:
        print("\n\nStopping...")
    except Exception as e:
        print(f"\nError: {e}")
        import traceback
        traceback.print_exc()
    finally:
        await client.stop()
        print("Disconnected")


async def main():
    """Main function - choose which test to run."""
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "account":
        # Test account channels (requires auth token and account ID)
        await test_account_channels()
    else:
        # Test public channels (no auth required)
        await test_public_channels()


if __name__ == "__main__":
    print("\nLighter WebSocket Test")
    print("=" * 80)
    print("Usage:")
    print("  python lighter_websocket_test.py          # Test public channels")
    print("  python lighter_websocket_test.py account  # Test account channels (requires auth)")
    print("=" * 80 + "\n")
    
    asyncio.run(main())

