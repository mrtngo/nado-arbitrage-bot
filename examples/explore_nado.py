"""
Example script to explore Nado API and understand its data structure.

This script demonstrates various queries to understand:
- Available symbols/products
- Market prices
- Orderbook structure
- Liquidity information
"""

import asyncio
import json
from nado_client import NadoClient


async def explore_nado():
    """Explore Nado API to understand available data."""
    
    async with NadoClient(use_websocket=False) as client:
        print("=" * 60)
        print("NADO API EXPLORATION")
        print("=" * 60)
        
        # 1. Check status
        print("\n1. Gateway Status:")
        print("-" * 60)
        status = await client.get_status()
        print(json.dumps(status, indent=2))
        
        # 2. Get all symbols
        print("\n2. Available Symbols:")
        print("-" * 60)
        symbols = await client.get_symbols()
        if symbols.get("status") == "success":
            print(json.dumps(symbols.get("data", {}), indent=2))
        else:
            print(f"Error: {symbols.get('error')}")
        
        # 3. Get all products
        print("\n3. All Products:")
        print("-" * 60)
        products = await client.get_all_products()
        if products.get("status") == "success":
            products_data = products.get("data", {})
            print(f"Found {len(products_data)} products")
            for product_id, product_info in list(products_data.items())[:5]:  # Show first 5
                print(f"\nProduct ID: {product_id}")
                print(json.dumps(product_info, indent=2))
        else:
            print(f"Error: {products.get('error')}")
        
        # 4. Get market prices for specific products
        print("\n4. Market Prices:")
        print("-" * 60)
        # Get prices for BTC-PERP and ETH-PERP (product IDs 2 and 4)
        prices = await client.get_market_price(2)  # BTC-PERP
        if prices.get("status") == "success":
            price_data = prices.get("data", {})
            print(f"\nBTC-PERP (Product ID: 2):")
            bid_x18 = price_data.get("bid_x18", "0")
            ask_x18 = price_data.get("ask_x18", "0")
            if bid_x18 and ask_x18:
                bid_price = client.normalize_price(int(bid_x18))
                ask_price = client.normalize_price(int(ask_x18))
                mid_price = (bid_price + ask_price) / 2
                spread = ask_price - bid_price
                spread_pct = (spread / mid_price) * 100
                print(f"  Bid: ${bid_price:,.2f}")
                print(f"  Ask: ${ask_price:,.2f}")
                print(f"  Mid: ${mid_price:,.2f}")
                print(f"  Spread: ${spread:,.2f} ({spread_pct:.4f}%)")
            print(json.dumps(price_data, indent=2))
        else:
            print(f"Error getting BTC-PERP price: {prices.get('error')}")
        
        prices = await client.get_market_price(4)  # ETH-PERP
        if prices.get("status") == "success":
            price_data = prices.get("data", {})
            print(f"\nETH-PERP (Product ID: 4):")
            bid_x18 = price_data.get("bid_x18", "0")
            ask_x18 = price_data.get("ask_x18", "0")
            if bid_x18 and ask_x18:
                bid_price = client.normalize_price(int(bid_x18))
                ask_price = client.normalize_price(int(ask_x18))
                mid_price = (bid_price + ask_price) / 2
                spread = ask_price - bid_price
                spread_pct = (spread / mid_price) * 100
                print(f"  Bid: ${bid_price:,.2f}")
                print(f"  Ask: ${ask_price:,.2f}")
                print(f"  Mid: ${mid_price:,.2f}")
                print(f"  Spread: ${spread:,.2f} ({spread_pct:.4f}%)")
            print(json.dumps(price_data, indent=2))
        else:
            print(f"Error getting ETH-PERP price: {prices.get('error')}")
        
        # 5. Note about orderbook
        print("\n5. Orderbook:")
        print("-" * 60)
        print("Note: Orderbook query may require different API endpoint or parameters.")
        print("Market prices (bid/ask) are available via get_market_price()")
        print("For full orderbook, check Nado documentation for the correct query type.")
        
        # 6. Market liquidity info from products
        print("\n6. Market Liquidity (from Products):")
        print("-" * 60)
        if products.get("status") == "success":
            products_data = products.get("data", {})
            perp_products = products_data.get("perp_products", [])
            if perp_products:
                print("Open Interest for Perp Products:")
                for product in perp_products[:3]:  # Show first 3
                    product_id = product.get("product_id")
                    symbol = next((s["symbol"] for s in symbols.get("data", {}).get("symbols", {}).values() 
                                 if s.get("product_id") == product_id), f"Product {product_id}")
                    open_interest = product.get("state", {}).get("open_interest", "0")
                    if open_interest:
                        oi_normalized = client.normalize_amount(int(open_interest))
                        print(f"  {symbol} (ID: {product_id}): {oi_normalized:,.2f}")
                    else:
                        print(f"  {symbol} (ID: {product_id}): No open interest")
        
        print("\n" + "=" * 60)
        print("Exploration complete!")
        print("=" * 60)


if __name__ == "__main__":
    asyncio.run(explore_nado())

