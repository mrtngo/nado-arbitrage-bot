"""
Test script to discover the correct subscription format for Nado.
"""

import asyncio
import json
import websockets


async def test_subscription():
    """Test different subscription message formats."""
    ws_url = "wss://gateway.test.nado.xyz/v1/ws"
    
    try:
        print(f"Connecting to {ws_url}...")
        async with websockets.connect(ws_url) as ws:
            print("Connected!")
            
            # Test different subscription formats
            test_formats = [
                # Format 1: Similar to query format
                {
                    "type": "subscribe",
                    "subscription": "market_price",
                    "product_id": 2
                },
                # Format 2: With channels array
                {
                    "type": "subscribe",
                    "channels": ["market_price"],
                    "product_id": 2
                },
                # Format 3: Different structure
                {
                    "subscription": {
                        "type": "market_price",
                        "product_id": 2
                    }
                },
            ]
            
            for i, test_message in enumerate(test_formats, 1):
                print(f"\n--- Test {i}: {json.dumps(test_message)} ---")
                await ws.send(json.dumps(test_message))
                
                try:
                    response = await asyncio.wait_for(ws.recv(), timeout=3.0)
                    print(f"Response: {response}")
                    if response and response.strip():
                        try:
                            data = json.loads(response)
                            print(f"Parsed: {json.dumps(data, indent=2)}")
                        except:
                            print(f"Could not parse as JSON: {response[:200]}")
                except asyncio.TimeoutError:
                    print("No response received (timeout)")
                except Exception as e:
                    print(f"Error: {e}")
                
                await asyncio.sleep(1)
            
            # Keep listening for a few seconds
            print("\nListening for messages (5 seconds)...")
            try:
                while True:
                    msg = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    print(f"Received: {msg}")
            except asyncio.TimeoutError:
                print("No more messages")
    
    except Exception as e:
        print(f"Error: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    asyncio.run(test_subscription())

