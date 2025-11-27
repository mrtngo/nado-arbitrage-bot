"""
Simple example to test a basic Nado query.

This is a minimal example to verify the API connection works.
"""

import asyncio
import json
from nado_client import NadoClient


async def main():
    """Run a simple query test."""
    
    # Use REST API for simplicity
    async with NadoClient(use_websocket=False) as client:
        print("Testing Nado API connection...")
        
        # Simple status check
        result = await client.get_status()
        print("\nStatus Response:")
        print(json.dumps(result, indent=2))
        
        if result.get("status") == "success":
            print("\n✓ API connection successful!")
        else:
            print(f"\n✗ API connection failed: {result.get('error')}")


if __name__ == "__main__":
    asyncio.run(main())

