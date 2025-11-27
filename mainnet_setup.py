"""
Helper script to configure and test mainnet connection.

Nado mainnet endpoints may require special access or authentication.
Update the URLs below once you have the correct mainnet endpoints.
"""

import asyncio
from nado_client import NadoClient


# Mainnet endpoints from: https://docs.nado.xyz/developer-resources/api/endpoints
MAINNET_REST_URL = "https://gateway.prod.nado.xyz/v1"
MAINNET_WS_URL = "wss://gateway.prod.nado.xyz/v1/ws"


async def test_mainnet():
    """Test connection to mainnet endpoints."""
    print("Testing mainnet connection...")
    print(f"REST: {MAINNET_REST_URL}")
    print(f"WS: {MAINNET_WS_URL}")
    print("=" * 70)
    
    client = NadoClient(
        rest_url=MAINNET_REST_URL,
        ws_url=MAINNET_WS_URL,
        use_websocket=False
    )
    
    try:
        async with client:
            # Test status
            status = await client.get_status()
            print(f"Status: {status}")
            
            if status.get("status") == "success":
                print("\n✓ Mainnet connection successful!")
                
                # Get real market prices
                print("\nFetching mainnet prices...")
                result = await client.get_market_price(2)  # BTC-PERP
                
                if result.get("status") == "success":
                    data = result.get("data", {})
                    bid = client.normalize_price(int(data.get("bid_x18", "0")))
                    ask = client.normalize_price(int(data.get("ask_x18", "0")))
                    mid = (bid + ask) / 2
                    
                    print(f"\nBTC-PERP Mainnet Price:")
                    print(f"  Bid: ${bid:,.2f}")
                    print(f"  Ask: ${ask:,.2f}")
                    print(f"  Mid: ${mid:,.2f}")
                    print(f"\n✓ Real market prices retrieved!")
                else:
                    print(f"Error getting prices: {result}")
            else:
                print(f"\n✗ Connection failed: {status.get('error')}")
                print("\nPossible reasons:")
                print("  1. Mainnet endpoint URL is incorrect")
                print("  2. Mainnet requires authentication/API keys")
                print("  3. Mainnet access requires special permission")
                print("\nNext steps:")
                print("  1. Check Nado documentation for mainnet endpoints")
                print("  2. Contact Nado support for mainnet access")
                print("  3. Verify if API keys are required")
    
    except Exception as e:
        print(f"\n✗ Error: {e}")
        print("\nUpdate MAINNET_REST_URL and MAINNET_WS_URL in this file")
        print("with the correct endpoints from Nado documentation.")


if __name__ == "__main__":
    asyncio.run(test_mainnet())

