"""
Flask web app for real-time Nado price monitoring.

Run with: python flask_app.py
"""

import asyncio
import json
import threading
from datetime import datetime
from typing import Dict

import aiohttp
from flask import Flask, jsonify, render_template_string
from flask_cors import CORS

from nado_subscription import NadoSubscriptionClient
from lighter_subscription import LighterSubscriptionClient

app = Flask(__name__)
CORS(app)

# Global state
prices_cache: Dict[int, Dict] = {}  # Nado prices: product_id -> price data
lighter_prices_cache: Dict[int, Dict] = {}  # Lighter prices: market_index -> price data
lighter_orderbook_cache: Dict[int, Dict] = {}  # Lighter orderbooks: market_index -> orderbook
orderbook_cache: Dict[str, Dict] = {}  # Nado orderbooks: key: ticker_id
nado_funding_cache: Dict[int, Dict] = {}  # Nado funding rates: product_id -> funding data
lighter_funding_cache: Dict[int, Dict] = {}  # Lighter funding rates: market_index -> funding data
monitoring_active = False
monitoring_thread = None
client = None
lighter_client = None

# Ticker ID mapping (product_id -> ticker_id)
TICKER_IDS = {
    2: "BTC-PERP_USDT0",
    4: "ETH-PERP_USDT0",
    8: "SOL-PERP_USDT0",
    10: "XRP-PERP_USDT0",
    14: "BNB-PERP_USDT0"
}

# Lighter market index mapping (symbol -> market_index)
# Common market indexes: 1=BTC, 2=ETH, 3=SOL (may need adjustment)
LIGHTER_MARKETS = {
    "BTC": 1,
    "SOL": 2,
    "ETH": 0  # ETH market index is 0
}

# Symbol mapping for comparison
SYMBOL_MAP = {
    "BTC": {"nado_product_id": 2, "nado_symbol": "BTC-PERP", "lighter_market": 1},
    "ETH": {"nado_product_id": 4, "nado_symbol": "ETH-PERP", "lighter_market": 0},  # ETH market index is 0
    "SOL": {"nado_product_id": 8, "nado_symbol": "SOL-PERP", "lighter_market": 2}
}


def normalize_price(price: str) -> float:
    """Convert x18 price to human-readable format."""
    try:
        return int(price) / 1e18
    except:
        return 0.0


def normalize_amount(amount: str) -> float:
    """Convert 18-decimal amount to human-readable format."""
    try:
        return int(amount) / 1e18
    except:
        return 0.0


def create_price_callback(product_id: int, symbol: str):
    """Create a callback function for WebSocket price updates."""
    def callback(data: dict):
        """Handle price update from WebSocket."""
        global prices_cache
        
        try:
            bid_price = normalize_price(data.get("bid_price", "0"))
            ask_price = normalize_price(data.get("ask_price", "0"))
            bid_qty = normalize_amount(data.get("bid_qty", "0"))
            ask_qty = normalize_amount(data.get("ask_qty", "0"))
            mid = (bid_price + ask_price) / 2
            spread = ask_price - bid_price
            spread_pct = (spread / mid) * 100 if mid > 0 else 0
            
            prices_cache[product_id] = {
                "product_id": product_id,
                "symbol": symbol,
                "bid_price": bid_price,
                "ask_price": ask_price,
                "bid_qty": bid_qty,
                "ask_qty": ask_qty,
                "mid": mid,
                "spread": spread,
                "spread_pct": spread_pct,
                "timestamp": datetime.now().isoformat(),
                "exchange": "nado"
            }
            print(f"Updated Nado {symbol}: ${mid:,.2f}")  # Debug output
        except Exception as e:
            print(f"Error in price callback: {e}")
    
    return callback


def create_lighter_orderbook_callback(market_index: int, symbol: str):
    """Create a callback function for Lighter orderbook updates."""
    def callback(data: dict):
        """Handle Lighter orderbook update from WebSocket."""
        global lighter_prices_cache, lighter_orderbook_cache
        
        try:
            # Lighter orderbook data is nested under "order_book" key
            orderbook_data = data.get("order_book", {})
            if not orderbook_data:
                # Try direct access (fallback)
                orderbook_data = data
            
            # Lighter format: {"price": "90855.1", "size": "0.19200"}
            raw_asks = orderbook_data.get("asks", [])
            raw_bids = orderbook_data.get("bids", [])
            
            # Convert to [price, size] format for consistency
            asks = [[float(item["price"]), float(item["size"])] for item in raw_asks if "price" in item and "size" in item]
            bids = [[float(item["price"]), float(item["size"])] for item in raw_bids if "price" in item and "size" in item]
            
            # Sort: bids descending (highest first), asks ascending (lowest first)
            bids.sort(key=lambda x: x[0], reverse=True)
            asks.sort(key=lambda x: x[0])
            
            if not bids or not asks:
                print(f"[Lighter] {symbol}: Waiting for complete orderbook (bids: {len(bids)}, asks: {len(asks)})")
                return
            
            # Store orderbook in consistent format
            lighter_orderbook_cache[market_index] = {
                "bids": bids,
                "asks": asks,
                "timestamp": datetime.now().isoformat()
            }
            
            # Extract best bid/ask (already sorted)
            best_bid_price = bids[0][0] if bids else 0.0
            best_ask_price = asks[0][0] if asks else 0.0
            best_bid_qty = bids[0][1] if bids else 0.0
            best_ask_qty = asks[0][1] if asks else 0.0
            
            # Debug: log what we're receiving to verify we have the right market
            print(f"[Lighter] {symbol} (market {market_index}): bid=${best_bid_price:,.2f}, ask=${best_ask_price:,.2f}, qty_bid={best_bid_qty}, qty_ask={best_ask_qty}")
            
            if best_bid_price > 0 and best_ask_price > 0:
                mid = (best_bid_price + best_ask_price) / 2
                spread = best_ask_price - best_bid_price
                spread_pct = (spread / mid) * 100 if mid > 0 else 0
                
                lighter_prices_cache[market_index] = {
                    "market_index": market_index,
                    "symbol": symbol,
                    "bid_price": best_bid_price,
                    "ask_price": best_ask_price,
                    "bid_qty": best_bid_qty,
                    "ask_qty": best_ask_qty,
                    "mid": mid,
                    "spread": spread,
                    "spread_pct": spread_pct,
                    "timestamp": datetime.now().isoformat(),
                    "exchange": "lighter"
                }
                print(f"[Lighter] ✓ {symbol}: ${mid:,.2f} (bid: ${best_bid_price:,.2f}, ask: ${best_ask_price:,.2f})")
            else:
                print(f"[Lighter] ✗ {symbol}: Invalid prices (bid: {best_bid_price}, ask: {best_ask_price})")
        except Exception as e:
            print(f"[Lighter] Error processing {symbol}: {e}")
            import traceback
            traceback.print_exc()
    
    return callback


def create_lighter_funding_callback(market_index: int, symbol: str):
    """Create a callback function for Lighter funding rate updates."""
    def callback(data: dict):
        """Handle Lighter market_stats update from WebSocket."""
        global lighter_funding_cache
        
        try:
            market_stats = data.get("market_stats", {})
            if not market_stats:
                return
            
            funding_rate = market_stats.get("current_funding_rate", "0")
            funding_rate_float = float(funding_rate) if funding_rate else 0.0
            index_price = float(market_stats.get("index_price", 0))
            mark_price = float(market_stats.get("mark_price", 0))
            
            lighter_funding_cache[market_index] = {
                "market_index": market_index,
                "symbol": symbol,
                "funding_rate": funding_rate_float,
                "funding_rate_pct": funding_rate_float * 100,  # Convert to percentage
                "index_price": index_price,
                "mark_price": mark_price,
                "timestamp": datetime.now().isoformat()
            }
            print(f"[Lighter Funding] {symbol}: {funding_rate_float*100:.6f}%")
        except Exception as e:
            print(f"[Lighter Funding] Error processing {symbol}: {e}")
            import traceback
            traceback.print_exc()
    
    return callback


async def fetch_orderbook(ticker_id: str, depth: int = 20):
    """Fetch orderbook from V2 API."""
    global orderbook_cache
    
    try:
        url = "https://gateway.prod.nado.xyz/v2/orderbook"
        params = {"ticker_id": ticker_id, "depth": depth}
        
        print(f"[Backend] Fetching orderbook for {ticker_id}...")
        async with aiohttp.ClientSession() as session:
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    orderbook_cache[ticker_id] = data
                    print(f"[Backend] ✓ Orderbook cached for {ticker_id}: {len(data.get('bids', []))} bids, {len(data.get('asks', []))} asks")
                    return data
                else:
                    text = await resp.text()
                    print(f"[Backend] ✗ Orderbook fetch failed for {ticker_id}: status {resp.status}, {text[:100]}")
    except asyncio.TimeoutError:
        print(f"[Backend] ✗ Timeout fetching orderbook for {ticker_id}")
    except Exception as e:
        print(f"[Backend] Error fetching orderbook for {ticker_id}: {e}")
        import traceback
        traceback.print_exc()
    return None


async def run_lighter_subscriptions():
    """Run Lighter WebSocket subscriptions."""
    global monitoring_active, lighter_client
    
    lighter_client = LighterSubscriptionClient()
    
    try:
        await lighter_client.start()
        print("Lighter WebSocket connected, subscribing to markets...")
        
        # Subscribe to BTC, ETH, SOL orderbooks
        for symbol, market_index in LIGHTER_MARKETS.items():
            callback = create_lighter_orderbook_callback(market_index, symbol)
            await lighter_client.subscribe_order_book(market_index, callback)
            print(f"Subscribed to Lighter {symbol} (market {market_index})")
            
            # Also subscribe to market_stats for funding rates
            try:
                funding_callback = create_lighter_funding_callback(market_index, symbol)
                await lighter_client.subscribe_market_stats(market_index, funding_callback)
                print(f"Subscribed to Lighter {symbol} market_stats (market {market_index})")
            except Exception as e:
                print(f"Warning: Could not subscribe to market_stats for {symbol}: {e}")
        
        print("All Lighter subscriptions active, waiting for updates...")
        
        # Keep running while active - updates come via callbacks
        while monitoring_active:
            await asyncio.sleep(0.1)
    except Exception as e:
        print(f"Lighter WebSocket error: {e}")
        import traceback
        traceback.print_exc()
    finally:
        try:
            await lighter_client.stop()
        except:
            pass


async def run_websocket_subscriptions(product_ids: Dict[int, str]):
    """Run WebSocket subscriptions."""
    global monitoring_active, client
    
    client = NadoSubscriptionClient()
    
    try:
        await client.start()
        print("Nado WebSocket connected, subscribing to products...")
        
        # Subscribe to each product
        for product_id, symbol in product_ids.items():
            callback = create_price_callback(product_id, symbol)
            await client.subscribe_best_bid_offer(product_id, callback)
            print(f"Subscribed to Nado {symbol} (product {product_id})")
        
        print("All Nado subscriptions active, waiting for updates...")
        
        # Keep running while active - prices come via callbacks
        while monitoring_active:
            await asyncio.sleep(0.1)
    except Exception as e:
        print(f"Nado WebSocket error: {e}")
        import traceback
        traceback.print_exc()
    finally:
        try:
            await client.stop()
        except:
            pass


async def fetch_nado_funding_rates(product_ids: Dict[int, str]):
    """Fetch funding rates from Nado V2 Contracts API.
    
    Uses the V2 contracts endpoint as documented at:
    https://docs.nado.xyz/developer-resources/api/v2/contracts
    """
    global nado_funding_cache
    
    import aiohttp
    
    # V2 Archive endpoint - try common patterns
    archive_endpoints = [
        "https://archive.prod.nado.xyz/v2",
        "https://archive-v2.prod.nado.xyz",
        "https://api.prod.nado.xyz/v2",
    ]
    
    # Map product IDs to ticker IDs
    product_to_ticker = {
        2: "BTC-PERP_USDT0",
        4: "ETH-PERP_USDT0",
        8: "SOL-PERP_USDT0",
    }
    
    try:
        async with aiohttp.ClientSession() as session:
            for base_url in archive_endpoints:
                try:
                    url = f"{base_url}/contracts?edge=true"
                    async with session.get(url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                        if resp.status == 200:
                            contracts_data = await resp.json()
                            
                            # The response is a map of ticker_id -> contract info
                            for product_id, symbol in product_ids.items():
                                ticker_id = product_to_ticker.get(product_id)
                                if ticker_id and ticker_id in contracts_data:
                                    contract_info = contracts_data[ticker_id]
                                    
                                    # Extract funding rate (24hr rate, divide by 24 for hourly)
                                    funding_rate_24h = float(contract_info.get("funding_rate", 0))
                                    funding_rate_hourly = funding_rate_24h / 24.0
                                    
                                    nado_funding_cache[product_id] = {
                                        "product_id": product_id,
                                        "symbol": symbol,
                                        "ticker_id": ticker_id,
                                        "funding_rate": funding_rate_hourly,
                                        "funding_rate_24h": funding_rate_24h,
                                        "funding_rate_pct": funding_rate_hourly * 100,  # Convert to percentage
                                        "next_funding_timestamp": contract_info.get("next_funding_rate_timestamp"),
                                        "index_price": contract_info.get("index_price"),
                                        "mark_price": contract_info.get("mark_price"),
                                        "timestamp": datetime.now().isoformat()
                                    }
                                    print(f"[Nado Funding V2] {symbol}: {funding_rate_hourly*100:.6f}% (24h: {funding_rate_24h*100:.6f}%)")
                            
                            # If we got here, the endpoint worked
                            return
                        else:
                            print(f"[Nado Funding V2] Got status {resp.status} from {url}")
                except aiohttp.ClientError as e:
                    print(f"[Nado Funding V2] Client error for {base_url}: {e}")
                    continue
                except Exception as e:
                    print(f"[Nado Funding V2] Error for {base_url}: {e}")
                    continue
                    
    except Exception as e:
        print(f"Error fetching Nado funding rates via V2 API: {e}")
        import traceback
        traceback.print_exc()


async def fetch_lighter_funding_rates_rest():
    """Fetch funding rates from Lighter REST API using /api/v1/funding-rates endpoint.
    
    Based on: https://github.com/elliottech/lighter-python/blob/main/lighter/api/funding_api.py
    """
    global lighter_funding_cache
    
    import aiohttp
    
    try:
        # Try different base URLs for Lighter API
        base_urls = [
            "https://api.lighter.xyz",
            "https://mainnet.zklighter.elliot.ai",
        ]
        
        async with aiohttp.ClientSession() as session:
            for base_url in base_urls:
                try:
                    url = f"{base_url}/api/v1/funding-rates"
                    async with session.get(url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            
                            # The response should be a FundingRates object
                            # It might have a structure like:
                            # {"funding_rates": [{"market_index": 0, "funding_rate": "0.0001", ...}, ...]}
                            # or {"0": {"funding_rate": "0.0001", ...}, "1": {...}, ...}
                            
                            # Try different response formats
                            funding_rates_dict = {}
                            
                            if isinstance(data, dict):
                                # Check if it's a dict with market indices as keys
                                if all(str(k).isdigit() for k in data.keys() if k != "funding_rates"):
                                    funding_rates_dict = data
                                # Check if it has a "funding_rates" key with a list
                                elif "funding_rates" in data:
                                    rates_list = data["funding_rates"]
                                    if isinstance(rates_list, list):
                                        for rate_item in rates_list:
                                            market_idx = rate_item.get("market_index") or rate_item.get("market_id")
                                            if market_idx is not None:
                                                funding_rates_dict[str(market_idx)] = rate_item
                                    elif isinstance(rates_list, dict):
                                        funding_rates_dict = rates_list
                                else:
                                    # Assume the whole dict is the funding rates
                                    funding_rates_dict = data
                            
                            # Update cache for each market we're tracking
                            for symbol, market_index in LIGHTER_MARKETS.items():
                                market_key = str(market_index)
                                if market_key in funding_rates_dict:
                                    rate_data = funding_rates_dict[market_key]
                                    
                                    # Try different field names for funding rate
                                    funding_rate_str = (
                                        rate_data.get("funding_rate") or
                                        rate_data.get("current_funding_rate") or
                                        rate_data.get("rate") or
                                        "0"
                                    )
                                    
                                    funding_rate = float(funding_rate_str) if funding_rate_str else 0.0
                                    
                                    lighter_funding_cache[market_index] = {
                                        "market_index": market_index,
                                        "symbol": symbol,
                                        "funding_rate": funding_rate,
                                        "funding_rate_pct": funding_rate * 100,
                                        "timestamp": datetime.now().isoformat()
                                    }
                                    print(f"[Lighter Funding REST] {symbol} (market {market_index}): {funding_rate*100:.6f}%")
                            
                            # If we got here, the endpoint worked
                            return
                        else:
                            print(f"[Lighter Funding REST] Got status {resp.status} from {url}")
                except aiohttp.ClientError as e:
                    print(f"[Lighter Funding REST] Client error for {base_url}: {e}")
                    continue
                except Exception as e:
                    print(f"[Lighter Funding REST] Error for {base_url}: {e}")
                    continue
                    
    except Exception as e:
        print(f"Error fetching Lighter funding rates via REST: {e}")
        import traceback
        traceback.print_exc()


async def poll_orderbooks_async(product_ids: Dict[int, str]):
    """Poll orderbooks in separate async function."""
    global monitoring_active
    
    print("Starting orderbook polling...")
    
    # Initial fetch immediately
    try:
        for product_id, symbol in product_ids.items():
            ticker_id = TICKER_IDS.get(product_id)
            if ticker_id:
                result = await fetch_orderbook(ticker_id, depth=20)
                if result:
                    print(f"✓ Fetched initial orderbook for {symbol} ({ticker_id})")
                else:
                    print(f"✗ Failed to fetch orderbook for {symbol} ({ticker_id})")
    except Exception as e:
        print(f"Error in initial orderbook fetch: {e}")
        import traceback
        traceback.print_exc()
    
    # Fetch initial funding rates
    try:
        await fetch_nado_funding_rates(product_ids)
        await fetch_lighter_funding_rates_rest()
    except Exception as e:
        print(f"Error in initial funding rate fetch: {e}")
    
    # Then poll every 2 seconds
    while monitoring_active:
        try:
            for product_id, symbol in product_ids.items():
                ticker_id = TICKER_IDS.get(product_id)
                if ticker_id:
                    await fetch_orderbook(ticker_id, depth=20)
            await asyncio.sleep(2.0)  # Update every 2 seconds
        except Exception as e:
            print(f"Orderbook polling error: {e}")
            import traceback
            traceback.print_exc()
            await asyncio.sleep(2.0)
    
    # Poll funding rates every 30 seconds
    async def poll_funding():
        while monitoring_active:
            try:
                await fetch_nado_funding_rates(product_ids)
                await fetch_lighter_funding_rates_rest()
                await asyncio.sleep(30.0)  # Update every 30 seconds
            except Exception as e:
                print(f"Funding rate polling error: {e}")
                await asyncio.sleep(30.0)
    
    # Start funding rate polling in background
    asyncio.create_task(poll_funding())
    
    print("Orderbook polling stopped")


def run_websocket_thread(product_ids: Dict[int, str]):
    """Run WebSocket subscriptions in background thread."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    
    async def run_all():
        # Run WebSocket subscriptions and orderbook polling concurrently
        print("Starting concurrent tasks: Nado WebSocket + Lighter WebSocket + Orderbook polling")
        results = await asyncio.gather(
            run_websocket_subscriptions(product_ids),
            run_lighter_subscriptions(),
            poll_orderbooks_async(product_ids),
            return_exceptions=True
        )
        print(f"Tasks completed. Results: {results}")
    
    try:
        loop.run_until_complete(run_all())
    except Exception as e:
        print(f"WebSocket thread error: {e}")
        import traceback
        traceback.print_exc()
    finally:
        try:
            loop.close()
        except:
            pass


@app.route('/')
def index():
    """Serve the main dashboard page."""
    return render_template_string(HTML_TEMPLATE)


@app.route('/api/prices')
def get_prices():
    """Get current prices and funding rates from both exchanges."""
    return jsonify({
        "status": "success",
        "nado_prices": prices_cache,
        "lighter_prices": lighter_prices_cache,
        "nado_funding": nado_funding_cache,
        "lighter_funding": lighter_funding_cache,
        "monitoring": monitoring_active
    })


@app.route('/api/lighter/orderbook/<int:market_index>')
def get_lighter_orderbook(market_index: int):
    """Get Lighter orderbook for a market."""
    orderbook = lighter_orderbook_cache.get(market_index)
    if orderbook:
        return jsonify({
            "status": "success",
            "orderbook": orderbook
        })
    else:
        return jsonify({
            "status": "error",
            "message": f"Orderbook not available for market {market_index}"
        }), 404


@app.route('/api/orderbook/<ticker_id>')
def get_orderbook(ticker_id: str):
    """Get orderbook for a ticker."""
    orderbook = orderbook_cache.get(ticker_id)
    if orderbook:
        return jsonify({
            "status": "success",
            "orderbook": orderbook
        })
    else:
        # Try to fetch it synchronously if not in cache
        import asyncio
        try:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            result = loop.run_until_complete(fetch_orderbook(ticker_id, depth=20))
            loop.close()
            if result:
                return jsonify({
                    "status": "success",
                    "orderbook": result
                })
        except:
            pass
        
        return jsonify({
            "status": "error",
            "message": f"Orderbook not available for {ticker_id}. Available: {list(orderbook_cache.keys())}"
        }), 404


@app.route('/api/start', methods=['POST'])
def start_monitoring():
    """Start monitoring prices via WebSocket."""
    global monitoring_active, monitoring_thread, prices_cache
    
    if monitoring_active:
        return jsonify({"status": "error", "message": "Already monitoring"}), 400
    
    # Default products
    product_ids = {
        2: "BTC-PERP",
        4: "ETH-PERP",
        8: "SOL-PERP"
    }
    
    monitoring_active = True
    prices_cache = {}
    
    monitoring_thread = threading.Thread(
        target=run_websocket_thread,
        args=(product_ids,),
        daemon=True
    )
    monitoring_thread.start()
    
    return jsonify({"status": "success", "message": "WebSocket monitoring started"})


@app.route('/api/stop', methods=['POST'])
def stop_monitoring():
    """Stop monitoring prices."""
    global monitoring_active, prices_cache, lighter_prices_cache, orderbook_cache, lighter_orderbook_cache
    
    monitoring_active = False
    
    # Give WebSocket a moment to clean up
    import time
    time.sleep(0.5)
    
    prices_cache = {}
    lighter_prices_cache = {}
    orderbook_cache = {}
    lighter_orderbook_cache = {}
    
    return jsonify({"status": "success", "message": "WebSocket monitoring stopped"})


@app.route('/api/orders/place', methods=['POST'])
def place_order():
    """Place an order."""
    from flask import request
    
    try:
        data = request.json
        product_id = data.get('product_id')
        side = data.get('side')  # 'bid' or 'ask'
        price = data.get('price')
        amount = data.get('amount')
        order_type = data.get('order_type', 'limit')
        
        if not all([product_id, side, price, amount]):
            return jsonify({
                "status": "error",
                "message": "Missing required fields: product_id, side, price, amount"
            }), 400
        
        if side not in ['bid', 'ask']:
            return jsonify({
                "status": "error",
                "message": "side must be 'bid' or 'ask'"
            }), 400
        
        # For now, return order details (would need nado-protocol SDK for real orders)
        return jsonify({
            "status": "info",
            "message": "Order placement requires authentication",
            "order_details": {
                "product_id": product_id,
                "side": side,
                "price": float(price),
                "amount": float(amount),
                "order_type": order_type,
                "total": float(price) * float(amount)
            },
            "note": "To place real orders, you need: 1) Install nado-protocol SDK (pip install nado-protocol), 2) Provide private key, 3) Deposit collateral"
        })
    except Exception as e:
        return jsonify({
            "status": "error",
            "message": str(e)
        }), 500


HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Nado Real-time Price Monitor</title>
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }
        
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Oxygen, Ubuntu, Cantarell, sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            padding: 20px;
        }
        
        .container {
            max-width: 1400px;
            margin: 0 auto;
        }
        
        .header {
            text-align: center;
            color: white;
            margin-bottom: 30px;
        }
        
        .header h1 {
            font-size: 2.5em;
            margin-bottom: 10px;
        }
        
        .controls {
            text-align: center;
            margin-bottom: 30px;
        }
        
        button {
            background: white;
            border: none;
            padding: 12px 30px;
            font-size: 16px;
            font-weight: bold;
            border-radius: 8px;
            cursor: pointer;
            margin: 0 10px;
            transition: all 0.3s;
            box-shadow: 0 4px 6px rgba(0,0,0,0.1);
        }
        
        button:hover {
            transform: translateY(-2px);
            box-shadow: 0 6px 12px rgba(0,0,0,0.15);
        }
        
        button:disabled {
            opacity: 0.5;
            cursor: not-allowed;
        }
        
        .start-btn {
            background: #10b981;
            color: white;
        }
        
        .stop-btn {
            background: #ef4444;
            color: white;
        }
        
        .status {
            text-align: center;
            color: white;
            margin-bottom: 20px;
            font-size: 18px;
        }
        
        .status.active {
            color: #10b981;
        }
        
        .prices-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(350px, 1fr));
            gap: 20px;
            margin-top: 30px;
        }
        
        .price-card {
            background: white;
            border-radius: 12px;
            padding: 20px;
            box-shadow: 0 8px 16px rgba(0,0,0,0.1);
            transition: transform 0.3s;
            position: relative;
        }
        
        .price-card:hover {
            transform: translateY(-5px);
        }
        
        .orderbook-container {
            background: #f9fafb;
            border-radius: 8px;
            padding: 12px;
            margin-top: 15px;
            border: 1px solid #e5e7eb;
        }
        
        .orderbook-header {
            font-size: 0.9em;
            font-weight: bold;
            margin-bottom: 8px;
            color: #667eea;
            text-align: center;
        }
        
        .orderbook-wrapper {
            display: flex;
            gap: 8px;
            margin-top: 8px;
        }
        
        .orderbook-side {
            flex: 1;
        }
        
        .orderbook-side-title {
            font-weight: bold;
            padding: 4px 6px;
            text-align: center;
            margin-bottom: 4px;
            border-radius: 4px;
            font-size: 0.75em;
        }
        
        .orderbook-bids .orderbook-side-title {
            background: #d1fae5;
            color: #065f46;
        }
        
        .orderbook-asks .orderbook-side-title {
            background: #fee2e2;
            color: #991b1b;
        }
        
        .orderbook-table {
            width: 100%;
            border-collapse: collapse;
            font-size: 0.7em;
        }
        
        .orderbook-table th {
            padding: 4px 3px;
            text-align: right;
            color: #6b7280;
            font-weight: 600;
            font-size: 0.7em;
            border-bottom: 1px solid #e5e7eb;
            background: #f3f4f6;
        }
        
        .orderbook-table th:first-child {
            text-align: left;
            padding-left: 4px;
        }
        
        .orderbook-table td {
            padding: 3px;
            text-align: right;
            border-bottom: 1px solid #f3f4f6;
            font-family: 'Monaco', 'Menlo', monospace;
            font-size: 0.75em;
            position: relative;
        }
        
        .orderbook-table td:first-child {
            text-align: left;
            font-weight: 600;
            padding-left: 4px;
        }
        
        .qty-cell {
            position: relative;
            padding-left: 20px !important;
        }
        
        .qty-bar {
            position: absolute;
            left: 0;
            top: 0;
            bottom: 0;
            opacity: 0.2;
            z-index: 0;
        }
        
        .qty-bar.bid {
            background: #10b981;
        }
        
        .qty-bar.ask {
            background: #ef4444;
        }
        
        .qty-value {
            position: relative;
            z-index: 1;
        }
        
        .orderbook-table tbody tr:hover {
            background: #f3f4f6;
        }
        
        .bid-price {
            color: #10b981;
            font-weight: 600;
        }
        
        .ask-price {
            color: #ef4444;
            font-weight: 600;
        }
        
        .orderbook-spread {
            text-align: center;
            margin: 8px 0;
            padding: 6px;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            border-radius: 4px;
            font-weight: 600;
            color: white;
            font-size: 0.75em;
        }
        
        .orderbook-quantity {
            color: #6b7280;
            font-size: 0.85em;
        }
        
        .orderbook-total {
            color: #9ca3af;
            font-size: 0.7em;
        }
        
        .order-form {
            background: white;
            border-radius: 12px;
            padding: 25px;
            margin-top: 20px;
            box-shadow: 0 8px 16px rgba(0,0,0,0.1);
        }
        
        .order-form h3 {
            color: #667eea;
            margin-bottom: 20px;
            font-size: 1.3em;
        }
        
        .form-group {
            margin-bottom: 15px;
        }
        
        .form-group label {
            display: block;
            margin-bottom: 5px;
            color: #374151;
            font-weight: 600;
        }
        
        .form-group input,
        .form-group select {
            width: 100%;
            padding: 10px;
            border: 2px solid #e5e7eb;
            border-radius: 6px;
            font-size: 1em;
            transition: border-color 0.3s;
        }
        
        .form-group input:focus,
        .form-group select:focus {
            outline: none;
            border-color: #667eea;
        }
        
        .side-buttons {
            display: flex;
            gap: 10px;
            margin-bottom: 15px;
        }
        
        .side-btn {
            flex: 1;
            padding: 12px;
            border: 2px solid #e5e7eb;
            border-radius: 6px;
            background: white;
            font-weight: bold;
            cursor: pointer;
            transition: all 0.3s;
        }
        
        .side-btn.buy {
            color: #10b981;
        }
        
        .side-btn.sell {
            color: #ef4444;
        }
        
        .side-btn.active {
            border-color: currentColor;
            background: currentColor;
            color: white;
        }
        
        .side-btn.buy.active {
            background: #10b981;
            border-color: #10b981;
        }
        
        .side-btn.sell.active {
            background: #ef4444;
            border-color: #ef4444;
        }
        
        .order-submit {
            width: 100%;
            padding: 12px;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            border: none;
            border-radius: 6px;
            font-size: 1.1em;
            font-weight: bold;
            cursor: pointer;
            transition: transform 0.3s;
        }
        
        .order-submit:hover {
            transform: translateY(-2px);
        }
        
        .order-submit:disabled {
            opacity: 0.5;
            cursor: not-allowed;
        }
        
        .order-result {
            margin-top: 15px;
            padding: 12px;
            border-radius: 6px;
            display: none;
        }
        
        .order-result.success {
            background: #d1fae5;
            color: #065f46;
            display: block;
        }
        
        .order-result.error {
            background: #fee2e2;
            color: #991b1b;
            display: block;
        }
        
        .order-result.info {
            background: #dbeafe;
            color: #1e40af;
            display: block;
        }
        
        .price-card h2 {
            color: #667eea;
            margin-bottom: 15px;
            font-size: 1.5em;
        }
        
        .price-value {
            font-size: 2.5em;
            font-weight: bold;
            color: #1f2937;
            margin: 15px 0;
        }
        
        .price-details {
            margin-top: 20px;
            padding-top: 20px;
            border-top: 1px solid #e5e7eb;
        }
        
        .price-details p {
            margin: 8px 0;
            color: #6b7280;
        }
        
        .price-details strong {
            color: #374151;
        }
        
        .spread {
            display: inline-block;
            padding: 4px 12px;
            border-radius: 20px;
            font-size: 0.9em;
            font-weight: bold;
            margin-top: 10px;
        }
        
        .spread.positive {
            background: #d1fae5;
            color: #065f46;
        }
        
        .arb-opportunity {
            background: linear-gradient(135deg, #10b981 0%, #059669 100%);
            color: white;
            padding: 12px;
            border-radius: 8px;
            margin-bottom: 15px;
            font-weight: bold;
            text-align: center;
            box-shadow: 0 4px 8px rgba(16, 185, 129, 0.3);
            animation: pulse 2s infinite;
        }
        
        @keyframes pulse {
            0%, 100% { opacity: 1; }
            50% { opacity: 0.8; }
        }
        
        .loading {
            text-align: center;
            color: white;
            font-size: 1.2em;
            margin-top: 50px;
        }
        
        .timestamp {
            color: #9ca3af;
            font-size: 0.85em;
            margin-top: 15px;
        }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>📈 Nado Real-time Price Monitor</h1>
            <p>Live market prices from Nado mainnet</p>
        </div>
        
        <div class="controls">
            <button class="start-btn" id="startBtn" onclick="startMonitoring()">▶️ Start Monitoring</button>
            <button class="stop-btn" id="stopBtn" onclick="stopMonitoring()" disabled>⏹️ Stop</button>
        </div>
        
        <div class="status" id="status">⚪ Monitoring Stopped</div>
        <div style="text-align: center; color: white; margin-bottom: 20px; font-size: 14px;">
            Using WebSocket subscriptions for real-time updates (Nado + Lighter)
        </div>
        
        <div id="pricesContainer" class="prices-grid"></div>
        <div id="loading" class="loading" style="display: none;">⏳ Connecting and fetching prices...</div>
        
        <!-- Order Form -->
        <div class="order-form">
            <h3>📝 Place Order</h3>
            <form id="orderForm">
                <div class="form-group">
                    <label>Product</label>
                    <select id="orderProduct" required>
                        <option value="">Select product...</option>
                        <option value="2">BTC-PERP</option>
                        <option value="4">ETH-PERP</option>
                        <option value="8">SOL-PERP</option>
                    </select>
                </div>
                
                <div class="form-group">
                    <label>Side</label>
                    <div class="side-buttons">
                        <button type="button" class="side-btn buy active" data-side="bid">🟢 Buy</button>
                        <button type="button" class="side-btn sell" data-side="ask">🔴 Sell</button>
                    </div>
                    <input type="hidden" id="orderSide" value="bid" required>
                </div>
                
                <div class="form-group">
                    <label>Order Type</label>
                    <select id="orderType" required>
                        <option value="limit">Limit</option>
                        <option value="market">Market</option>
                    </select>
                </div>
                
                <div class="form-group">
                    <label>Price (USD)</label>
                    <input type="number" id="orderPrice" step="0.01" min="0" placeholder="Enter price" required>
                </div>
                
                <div class="form-group">
                    <label>Amount</label>
                    <input type="number" id="orderAmount" step="0.0001" min="0" placeholder="Enter amount" required>
                </div>
                
                <button type="submit" class="order-submit">Place Order</button>
                
                <div id="orderResult" class="order-result"></div>
            </form>
        </div>
    </div>
    
    <script>
        let monitoring = false;
        let pollInterval = null;
        let orderbookInterval = null;
        let prices_cache = {};  // Store prices for orderbook polling
        
        async function startMonitoring() {
            try {
                const response = await fetch('/api/start', { method: 'POST' });
                const data = await response.json();
                
                if (data.status === 'success') {
                    monitoring = true;
                    document.getElementById('startBtn').disabled = true;
                    document.getElementById('stopBtn').disabled = false;
                    document.getElementById('status').textContent = '🟢 Monitoring Active';
                    document.getElementById('status').className = 'status active';
                    document.getElementById('loading').style.display = 'block';
                    
                    // Start polling for prices
                    pollPrices();
                    pollInterval = setInterval(pollPrices, 1000);
                    
                    // Poll orderbooks every 2 seconds
                    orderbookInterval = setInterval(() => {
                        if (monitoring) {
                            // Fetch Nado orderbooks for BTC, ETH, SOL
                            ['BTC', 'ETH', 'SOL'].forEach(symbol => {
                                const mapping = symbolMap[symbol];
                                const nadoPrice = prices_cache[mapping.nado_product_id];
                                if (nadoPrice) {
                                    const tickerId = getTickerId(nadoPrice.product_id);
                                    if (tickerId) {
                                        fetchOrderbook(tickerId, symbol);
                                    }
                                }
                            });
                            
                            // Fetch Lighter orderbooks for all symbols (0 is valid for ETH)
                            ['BTC', 'ETH', 'SOL'].forEach(symbol => {
                                const mapping = symbolMap[symbol];
                                if (mapping.lighter_market !== null && mapping.lighter_market !== undefined) {
                                    fetchLighterOrderbook(mapping.lighter_market, symbol);
                                }
                            });
                        }
                    }, 2000);
                    
                    // Initial orderbook fetch after prices load
                    setTimeout(() => {
                        if (monitoring) {
                            // Fetch Nado orderbooks for BTC, ETH, SOL
                            ['BTC', 'ETH', 'SOL'].forEach(symbol => {
                                const mapping = symbolMap[symbol];
                                const nadoPrice = prices_cache[mapping.nado_product_id];
                                if (nadoPrice) {
                                    const tickerId = getTickerId(nadoPrice.product_id);
                                    if (tickerId) {
                                        fetchOrderbook(tickerId, symbol);
                                    }
                                }
                            });
                            
                            // Fetch Lighter orderbooks for all symbols (0 is valid for ETH)
                            ['BTC', 'ETH', 'SOL'].forEach(symbol => {
                                const mapping = symbolMap[symbol];
                                if (mapping.lighter_market !== null && mapping.lighter_market !== undefined) {
                                    fetchLighterOrderbook(mapping.lighter_market, symbol);
                                }
                            });
                        }
                    }, 2000);
                }
            } catch (error) {
                console.error('Error starting monitoring:', error);
                alert('Failed to start monitoring');
            }
        }
        
        async function stopMonitoring() {
            try {
                const response = await fetch('/api/stop', { method: 'POST' });
                const data = await response.json();
                
                if (data.status === 'success') {
                    monitoring = false;
                    document.getElementById('startBtn').disabled = false;
                    document.getElementById('stopBtn').disabled = true;
                    document.getElementById('status').textContent = '⚪ Monitoring Stopped';
                    document.getElementById('status').className = 'status';
                    document.getElementById('loading').style.display = 'none';
                    
                    if (pollInterval) {
                        clearInterval(pollInterval);
                        pollInterval = null;
                    }
                    
                    if (orderbookInterval) {
                        clearInterval(orderbookInterval);
                        orderbookInterval = null;
                    }
                    
                    document.getElementById('pricesContainer').innerHTML = '';
                }
            } catch (error) {
                console.error('Error stopping monitoring:', error);
            }
        }
        
        const tickerIdMap = {
            2: 'BTC-PERP_USDT0',
            4: 'ETH-PERP_USDT0',
            8: 'SOL-PERP_USDT0',
            10: 'XRP-PERP_USDT0',
            14: 'BNB-PERP_USDT0'
        };
        
        function getTickerId(productId) {
            return tickerIdMap[productId];
        }
        
        async function fetchOrderbook(tickerId, symbol) {
            try {
                console.log(`[Orderbook] Fetching ${tickerId} for ${symbol}`);
                const response = await fetch(`/api/orderbook/${encodeURIComponent(tickerId)}`);
                const data = await response.json();
                
                console.log(`[Orderbook] Response for ${symbol}:`, data.status, data.orderbook ? `${data.orderbook.bids?.length || 0} bids, ${data.orderbook.asks?.length || 0} asks` : 'no data');
                
                if (data.status === 'success' && data.orderbook) {
                    console.log(`[Orderbook] Displaying ${symbol}`);
                    displayOrderbook(data.orderbook, symbol);
                } else {
                    console.warn(`[Orderbook] Not available for ${symbol}:`, data.message);
                }
            } catch (error) {
                console.error(`[Orderbook] Error fetching ${tickerId}:`, error);
            }
        }
        
        function calculateArbOpportunity(nadoPrice, lighterPrice) {
            if (!nadoPrice || !lighterPrice) return null;
            
            // Calculate potential profit from buying on one exchange and selling on the other
            // Buy on exchange with lower ask, sell on exchange with higher bid
            const buyNadoSellLighter = lighterPrice.bid_price - nadoPrice.ask_price;
            const buyLighterSellNado = nadoPrice.bid_price - lighterPrice.ask_price;
            
            const bestArb = Math.max(buyNadoSellLighter, buyLighterSellNado);
            const arbPct = bestArb > 0 ? (bestArb / Math.min(nadoPrice.mid, lighterPrice.mid)) * 100 : 0;
            
            return {
                profit: bestArb,
                profitPct: arbPct,
                direction: buyNadoSellLighter > buyLighterSellNado ? "Buy Nado → Sell Lighter" : "Buy Lighter → Sell Nado"
            };
        }
        
        function displayComparisonCards(nadoPrices, lighterPrices, nadoFunding, lighterFunding, container) {
            // Display comparison for BTC, ETH, SOL
            // Note: ETH may not be available on Lighter
            ['BTC', 'ETH', 'SOL'].forEach(symbol => {
                const mapping = symbolMap[symbol];
                const nadoPrice = nadoPrices[mapping.nado_product_id];
                
                // Find Lighter price by matching symbol first (most reliable)
                let lighterPrice = null;
                for (const marketIndex in lighterPrices) {
                    const price = lighterPrices[marketIndex];
                    if (price && price.symbol === symbol) {
                        lighterPrice = price;
                        break;
                    }
                }
                // Fallback to market_index if symbol match fails (handle 0 correctly)
                if (!lighterPrice && mapping.lighter_market !== null && mapping.lighter_market !== undefined) {
                    lighterPrice = lighterPrices[mapping.lighter_market];
                }
                
                // Debug logging
                if (symbol === 'ETH') {
                    console.log(`[ETH Debug] Looking for ETH, lighter_market=${mapping.lighter_market}, found:`, lighterPrice);
                    console.log(`[ETH Debug] Available lighterPrices keys:`, Object.keys(lighterPrices));
                }
                
                // Debug: log if we found a price with wrong symbol
                if (lighterPrice && lighterPrice.symbol !== symbol) {
                    console.warn(`[Price Mismatch] Looking for ${symbol}, found ${lighterPrice.symbol} at market ${mapping.lighter_market}`);
                }
                
                // Find or create card for this symbol
                let card = container.querySelector(`.price-card[data-symbol="${symbol}"]`);
                if (!card) {
                    card = document.createElement('div');
                    card.className = 'price-card';
                    card.dataset.symbol = symbol;
                    container.appendChild(card);
                }
                
                // Calculate arbitrage opportunity
                const arb = calculateArbOpportunity(nadoPrice, lighterPrice);
                
                // Get funding rates
                const nadoFund = nadoFunding && nadoFunding[mapping.nado_product_id] ? nadoFunding[mapping.nado_product_id] : null;
                const lighterFund = lighterFunding && mapping.lighter_market !== null && mapping.lighter_market !== undefined && lighterFunding[mapping.lighter_market] ? lighterFunding[mapping.lighter_market] : null;
                
                // Calculate funding rate arbitrage opportunity
                let fundingArb = null;
                if (nadoFund && lighterFund) {
                    const fundingDiff = Math.abs(nadoFund.funding_rate_pct - lighterFund.funding_rate_pct);
                    if (fundingDiff > 0.001) {  // 0.001% threshold
                        fundingArb = {
                            diff: fundingDiff,
                            nadoRate: nadoFund.funding_rate_pct,
                            lighterRate: lighterFund.funding_rate_pct,
                            direction: nadoFund.funding_rate_pct > lighterFund.funding_rate_pct 
                                ? "Long on Lighter (lower rate)" 
                                : "Long on Nado (lower rate)"
                        };
                    }
                }
                
                const nadoMid = nadoPrice ? nadoPrice.mid.toFixed(2) : 'N/A';
                const lighterMid = lighterPrice ? lighterPrice.mid.toFixed(2) : 'N/A';
                const priceDiff = nadoPrice && lighterPrice ? (nadoPrice.mid - lighterPrice.mid).toFixed(2) : 'N/A';
                const priceDiffPct = nadoPrice && lighterPrice ? ((nadoPrice.mid - lighterPrice.mid) / lighterPrice.mid * 100).toFixed(3) : 'N/A';
                
                // Update card content but preserve orderbook containers
                const existingNadoOB = card.querySelector(`#orderbook-nado-${symbol}`);
                const existingLighterOB = card.querySelector(`#lighter-orderbook-${symbol}`);
                
                card.innerHTML = `
                    <h2>${symbol} Comparison</h2>
                    ${arb && arb.profit > 0 ? `<div class="arb-opportunity" style="background: #10b981; color: white; padding: 8px; border-radius: 6px; margin-bottom: 15px; font-weight: bold;">
                        💰 Price Arb: $${arb.profit.toFixed(2)} (${arb.profitPct.toFixed(3)}%) - ${arb.direction}
                    </div>` : ''}
                    ${fundingArb ? `<div class="arb-opportunity" style="background: #3b82f6; color: white; padding: 8px; border-radius: 6px; margin-bottom: 15px; font-weight: bold;">
                        📊 Funding Arb: ${fundingArb.diff.toFixed(6)}% diff - ${fundingArb.direction}
                        <div style="font-size: 0.85em; margin-top: 4px;">Nado: ${fundingArb.nadoRate.toFixed(6)}% | Lighter: ${fundingArb.lighterRate.toFixed(6)}%</div>
                    </div>` : ''}
                    <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 15px; margin-bottom: 15px;">
                        <div style="border-right: 2px solid #e5e7eb; padding-right: 15px;">
                            <h3 style="color: #667eea; margin-bottom: 10px;">🔵 Nado</h3>
                            ${nadoPrice ? `
                                <div class="price-value" style="font-size: 1.8em; font-weight: bold; color: #667eea;">$${nadoMid}</div>
                                <div style="margin-top: 5px; color: #6b7280; font-size: 0.9em;">Mid Price</div>
                                <div class="spread positive" style="margin-top: 8px;">Spread: ${nadoPrice.spread_pct.toFixed(4)}%</div>
                                <div class="price-details" style="margin-top: 10px;">
                                    <p><strong>Bid:</strong> $${nadoPrice.bid_price.toFixed(2)}</p>
                                    <p><strong>Ask:</strong> $${nadoPrice.ask_price.toFixed(2)}</p>
                                </div>
                                ${nadoFund ? `
                                    <div style="margin-top: 10px; padding: 8px; background: #f3f4f6; border-radius: 4px;">
                                        <strong>Funding Rate:</strong> ${(nadoFund.funding_rate_pct || 0).toFixed(6)}%
                                    </div>
                                ` : '<div style="margin-top: 10px; color: #9ca3af; font-size: 0.9em;">Funding: Loading...</div>'}
                            ` : '<p style="color: #9ca3af;">Waiting for data...</p>'}
                        </div>
                        <div>
                            <h3 style="color: #f59e0b; margin-bottom: 10px;">🟠 Lighter</h3>
                            ${lighterPrice ? `
                                <div class="price-value" style="font-size: 1.8em; font-weight: bold; color: #f59e0b;">$${lighterMid}</div>
                                <div style="margin-top: 5px; color: #6b7280; font-size: 0.9em;">Mid Price</div>
                                <div class="spread positive" style="margin-top: 8px;">Spread: ${lighterPrice.spread_pct.toFixed(4)}%</div>
                                <div class="price-details" style="margin-top: 10px;">
                                    <p><strong>Bid:</strong> $${lighterPrice.bid_price.toFixed(2)}</p>
                                    <p><strong>Ask:</strong> $${lighterPrice.ask_price.toFixed(2)}</p>
                                </div>
                                ${lighterFund ? `
                                    <div style="margin-top: 10px; padding: 8px; background: #fef3c7; border-radius: 4px;">
                                        <strong>Funding Rate:</strong> ${(lighterFund.funding_rate_pct || 0).toFixed(6)}%
                                    </div>
                                ` : mapping.lighter_market !== null && mapping.lighter_market !== undefined ? '<div style="margin-top: 10px; color: #9ca3af; font-size: 0.9em;">Funding: Loading...</div>' : ''}
                            ` : '<p style="color: #9ca3af;">Waiting for data...</p>'}
                        </div>
                    </div>
                    <div style="text-align: center; padding: 10px; background: #f3f4f6; border-radius: 6px; margin-bottom: 15px;">
                        <strong>Price Difference:</strong> $${priceDiff} (${priceDiffPct}%)
                    </div>
                    <div id="orderbook-nado-${symbol}" class="orderbook-container" style="margin-bottom: 15px;"></div>
                    <div id="lighter-orderbook-${symbol}" class="orderbook-container"></div>
                `;
                
                // Restore existing orderbooks if they were there
                if (existingNadoOB && existingNadoOB.innerHTML.trim()) {
                    card.querySelector(`#orderbook-nado-${symbol}`).innerHTML = existingNadoOB.innerHTML;
                }
                if (existingLighterOB && existingLighterOB.innerHTML.trim()) {
                    card.querySelector(`#lighter-orderbook-${symbol}`).innerHTML = existingLighterOB.innerHTML;
                }
                
                // Fetch orderbooks (will update existing containers)
                if (nadoPrice) {
                    const tickerId = getTickerId(nadoPrice.product_id);
                    if (tickerId) {
                        setTimeout(() => {
                            fetchOrderbook(tickerId, symbol);
                        }, 100);
                    }
                }
                
                // Fetch Lighter orderbook if available (check for null, not falsy, since 0 is valid)
                if (mapping.lighter_market !== null && mapping.lighter_market !== undefined) {
                    setTimeout(() => {
                        fetchLighterOrderbook(mapping.lighter_market, symbol);
                    }, 100);
                }
            });
        }
        
        async function fetchLighterOrderbook(marketIndex, symbol) {
            try {
                const response = await fetch(`/api/lighter/orderbook/${marketIndex}`);
                const data = await response.json();
                
                if (data.status === 'success' && data.orderbook) {
                    displayLighterOrderbook(data.orderbook, symbol);
                }
            } catch (error) {
                console.error(`Error fetching Lighter orderbook for ${symbol}:`, error);
            }
        }
        
        function displayLighterOrderbook(orderbook, symbol) {
            // Find the price card for this symbol (check both data-symbol and h2 text)
            const priceCards = document.querySelectorAll('.price-card');
            let targetCard = null;
            
            priceCards.forEach(card => {
                const cardSymbol = card.dataset.symbol || card.querySelector('h2')?.textContent?.replace(' Comparison', '').trim();
                if (cardSymbol === symbol || cardSymbol === `${symbol} Comparison`) {
                    targetCard = card;
                }
            });
            
            if (!targetCard) {
                console.error(`[Lighter Orderbook] Price card not found for ${symbol}`);
                return;
            }
            
            // Find or create Lighter orderbook container
            let obContainer = targetCard.querySelector(`#lighter-orderbook-${symbol}`);
            if (!obContainer) {
                obContainer = document.createElement('div');
                obContainer.id = `lighter-orderbook-${symbol}`;
                obContainer.className = 'orderbook-container';
                obContainer.style.marginTop = '15px';
                obContainer.style.borderTop = '2px solid #f59e0b';
                targetCard.appendChild(obContainer);
            }
            
            const bids = orderbook.bids || [];
            const asks = orderbook.asks || [];
            const bestBid = bids.length > 0 ? parseFloat(bids[0][0]) : 0;
            const bestAsk = asks.length > 0 ? parseFloat(asks[0][0]) : 0;
            const spread = bestAsk - bestBid;
            const spreadPct = bestBid > 0 ? (spread / bestBid) * 100 : 0;
            
            const maxBidTotal = bids.slice(0, 8).reduce((sum, b) => sum + parseFloat(b[1]), 0);
            const maxAskTotal = asks.slice(0, 8).reduce((sum, a) => sum + parseFloat(a[1]), 0);
            const maxTotal = Math.max(maxBidTotal, maxAskTotal, 1);
            
            obContainer.innerHTML = `
                <div class="orderbook-header">🟠 Lighter ${symbol} Orderbook</div>
                <div class="orderbook-spread">
                    Spread: $${spread.toFixed(2)} (${spreadPct.toFixed(3)}%)
                </div>
                <div class="orderbook-wrapper">
                    <div class="orderbook-side orderbook-bids">
                        <div class="orderbook-side-title">🟢 BIDS</div>
                        <table class="orderbook-table">
                            <thead>
                                <tr>
                                    <th>Price</th>
                                    <th>Qty</th>
                                    <th>Total</th>
                                </tr>
                            </thead>
                            <tbody>
                                ${bids.slice(0, 8).map((bid, idx) => {
                                    const price = parseFloat(bid[0]);
                                    const qty = parseFloat(bid[1]);
                                    const total = bids.slice(0, idx + 1).reduce((sum, b) => sum + parseFloat(b[1]), 0);
                                    const priceStr = price >= 1000 ? price.toFixed(0) : price.toFixed(2);
                                    const qtyPercent = (qty / maxTotal) * 100;
                                    const totalPercent = (total / maxTotal) * 100;
                                    return `
                                        <tr>
                                            <td class="bid-price">$${priceStr}</td>
                                            <td class="orderbook-quantity qty-cell">
                                                <div class="qty-bar bid" style="width: ${qtyPercent}%"></div>
                                                <span class="qty-value">${qty.toFixed(2)}</span>
                                            </td>
                                            <td class="orderbook-total qty-cell">
                                                <div class="qty-bar bid" style="width: ${totalPercent}%"></div>
                                                <span class="qty-value">${total.toFixed(2)}</span>
                                            </td>
                                        </tr>
                                    `;
                                }).join('')}
                            </tbody>
                        </table>
                    </div>
                    <div class="orderbook-side orderbook-asks">
                        <div class="orderbook-side-title">🔴 ASKS</div>
                        <table class="orderbook-table">
                            <thead>
                                <tr>
                                    <th>Price</th>
                                    <th>Qty</th>
                                    <th>Total</th>
                                </tr>
                            </thead>
                            <tbody>
                                ${asks.slice(0, 8).map((ask, idx) => {
                                    const price = parseFloat(ask[0]);
                                    const qty = parseFloat(ask[1]);
                                    const total = asks.slice(0, idx + 1).reduce((sum, a) => sum + parseFloat(a[1]), 0);
                                    const priceStr = price >= 1000 ? price.toFixed(0) : price.toFixed(2);
                                    const qtyPercent = (qty / maxTotal) * 100;
                                    const totalPercent = (total / maxTotal) * 100;
                                    return `
                                        <tr>
                                            <td class="ask-price">$${priceStr}</td>
                                            <td class="orderbook-quantity qty-cell">
                                                <div class="qty-bar ask" style="width: ${qtyPercent}%"></div>
                                                <span class="qty-value">${qty.toFixed(2)}</span>
                                            </td>
                                            <td class="orderbook-total qty-cell">
                                                <div class="qty-bar ask" style="width: ${totalPercent}%"></div>
                                                <span class="qty-value">${total.toFixed(2)}</span>
                                            </td>
                                        </tr>
                                    `;
                                }).join('')}
                            </tbody>
                        </table>
                    </div>
                </div>
            `;
        }
        
        function displayOrderbook(orderbook, symbol) {
            // Find the price card for this symbol (check both h2 text and data-symbol)
            const priceCards = document.querySelectorAll('.price-card');
            let targetCard = null;
            
            priceCards.forEach(card => {
                const cardSymbol = card.dataset.symbol || card.querySelector('h2')?.textContent?.replace(' Comparison', '').trim();
                if (cardSymbol === symbol || cardSymbol === `${symbol} Comparison`) {
                    targetCard = card;
                }
            });
            
            if (!targetCard) {
                console.error(`[Orderbook] Price card not found for ${symbol}`);
                return;
            }
            
            // Find or create Nado orderbook container inside the price card
            let obContainer = targetCard.querySelector(`#orderbook-nado-${symbol}`);
            if (!obContainer) {
                obContainer = document.createElement('div');
                obContainer.id = `orderbook-nado-${symbol}`;
                obContainer.className = 'orderbook-container';
                obContainer.style.marginBottom = '15px';
                targetCard.appendChild(obContainer);
            }
            
            const bids = orderbook.bids || [];
            const asks = orderbook.asks || [];
            const bestBid = bids.length > 0 ? bids[0][0] : 0;
            const bestAsk = asks.length > 0 ? asks[0][0] : 0;
            const spread = bestAsk - bestBid;
            const spreadPct = bestBid > 0 ? (spread / bestBid) * 100 : 0;
            
            // Calculate max total for highlighting
            const maxBidTotal = bids.slice(0, 8).reduce((sum, b) => sum + b[1], 0);
            const maxAskTotal = asks.slice(0, 8).reduce((sum, a) => sum + a[1], 0);
            const maxTotal = Math.max(maxBidTotal, maxAskTotal, 1);
            
            obContainer.innerHTML = `
                <div class="orderbook-header">🔵 Nado ${symbol} Orderbook</div>
                <div class="orderbook-spread">
                    Spread: $${spread.toFixed(2)} (${spreadPct.toFixed(3)}%)
                </div>
                <div class="orderbook-wrapper">
                    <div class="orderbook-side orderbook-bids">
                        <div class="orderbook-side-title">🟢 BIDS</div>
                        <table class="orderbook-table">
                            <thead>
                                <tr>
                                    <th>Price</th>
                                    <th>Qty</th>
                                    <th>Total</th>
                                </tr>
                            </thead>
                            <tbody>
                                ${bids.slice(0, 8).map((bid, idx) => {
                                    const price = bid[0];
                                    const qty = bid[1];
                                    const total = bids.slice(0, idx + 1).reduce((sum, b) => sum + b[1], 0);
                                    const priceStr = price >= 1000 ? price.toFixed(0) : price.toFixed(2);
                                    const qtyPercent = (qty / maxTotal) * 100;
                                    const totalPercent = (total / maxTotal) * 100;
                                    return `
                                        <tr>
                                            <td class="bid-price">$${priceStr}</td>
                                            <td class="orderbook-quantity qty-cell">
                                                <div class="qty-bar bid" style="width: ${qtyPercent}%"></div>
                                                <span class="qty-value">${qty.toFixed(2)}</span>
                                            </td>
                                            <td class="orderbook-total qty-cell">
                                                <div class="qty-bar bid" style="width: ${totalPercent}%"></div>
                                                <span class="qty-value">${total.toFixed(2)}</span>
                                            </td>
                                        </tr>
                                    `;
                                }).join('')}
                            </tbody>
                        </table>
                    </div>
                    <div class="orderbook-side orderbook-asks">
                        <div class="orderbook-side-title">🔴 ASKS</div>
                        <table class="orderbook-table">
                            <thead>
                                <tr>
                                    <th>Price</th>
                                    <th>Qty</th>
                                    <th>Total</th>
                                </tr>
                            </thead>
                            <tbody>
                                ${asks.slice(0, 8).map((ask, idx) => {
                                    const price = ask[0];
                                    const qty = ask[1];
                                    const total = asks.slice(0, idx + 1).reduce((sum, a) => sum + a[1], 0);
                                    const priceStr = price >= 1000 ? price.toFixed(0) : price.toFixed(2);
                                    const qtyPercent = (qty / maxTotal) * 100;
                                    const totalPercent = (total / maxTotal) * 100;
                                    return `
                                        <tr>
                                            <td class="ask-price">$${priceStr}</td>
                                            <td class="orderbook-quantity qty-cell">
                                                <div class="qty-bar ask" style="width: ${qtyPercent}%"></div>
                                                <span class="qty-value">${qty.toFixed(2)}</span>
                                            </td>
                                            <td class="orderbook-total qty-cell">
                                                <div class="qty-bar ask" style="width: ${totalPercent}%"></div>
                                                <span class="qty-value">${total.toFixed(2)}</span>
                                            </td>
                                        </tr>
                                    `;
                                }).join('')}
                            </tbody>
                        </table>
                    </div>
                </div>
            `;
        }
        
        // Symbol mapping for comparison
        const symbolMap = {
            "BTC": {nado_product_id: 2, nado_symbol: "BTC-PERP", lighter_market: 1},
            "ETH": {nado_product_id: 4, nado_symbol: "ETH-PERP", lighter_market: 0},  // ETH market index is 0
            "SOL": {nado_product_id: 8, nado_symbol: "SOL-PERP", lighter_market: 2}
        };
        
        async function pollPrices() {
            try {
                const response = await fetch('/api/prices');
                const data = await response.json();
                
                if (data.status === 'success') {
                    const nadoPrices = data.nado_prices || {};
                    const lighterPrices = data.lighter_prices || {};
                    const nadoFunding = data.nado_funding || {};
                    const lighterFunding = data.lighter_funding || {};
                    const container = document.getElementById('pricesContainer');
                    
                    if (Object.keys(nadoPrices).length > 0 || Object.keys(lighterPrices).length > 0) {
                        document.getElementById('loading').style.display = 'none';
                        
                        // Store prices for orderbook polling
                        prices_cache = nadoPrices;
                        
                        // Display comparison cards for BTC, ETH, SOL with funding rates
                        displayComparisonCards(nadoPrices, lighterPrices, nadoFunding, lighterFunding, container);
                    }
                }
            } catch (error) {
                console.error('Error fetching prices:', error);
            }
        }
        
        // Order form handling (only if form exists)
        try {
            const orderForm = document.getElementById('orderForm');
            const sideButtons = document.querySelectorAll('.side-btn');
            const orderSideInput = document.getElementById('orderSide');
            
            if (orderForm && sideButtons.length > 0 && orderSideInput) {
                // Side button toggle
                sideButtons.forEach(btn => {
                    btn.addEventListener('click', function() {
                        sideButtons.forEach(b => b.classList.remove('active'));
                        this.classList.add('active');
                        orderSideInput.value = this.dataset.side;
                    });
                });
                
                // Use current price button
                function setCurrentPrice(productId) {
                    const price = prices_cache[productId];
                    if (price) {
                        const priceInput = document.getElementById('orderPrice');
                        if (priceInput && orderSideInput.value === 'bid') {
                            priceInput.value = price.bid_price.toFixed(2);
                        } else if (priceInput) {
                            priceInput.value = price.ask_price.toFixed(2);
                        }
                    }
                }
                
                // Update price when product or side changes
                const orderProductSelect = document.getElementById('orderProduct');
                if (orderProductSelect) {
                    orderProductSelect.addEventListener('change', function() {
                        const productId = parseInt(this.value);
                        if (productId && prices_cache[productId]) {
                            setCurrentPrice(productId);
                        }
                    });
                }
                
                if (orderSideInput) {
                    orderSideInput.addEventListener('change', function() {
                        const productId = parseInt(document.getElementById('orderProduct')?.value);
                        if (productId) {
                            setCurrentPrice(productId);
                        }
                    });
                }
                
                // Form submission
                orderForm.addEventListener('submit', async function(e) {
                    e.preventDefault();
                    
                    const productId = parseInt(document.getElementById('orderProduct').value);
                    const side = orderSideInput.value;
                    const orderType = document.getElementById('orderType').value;
                    const price = parseFloat(document.getElementById('orderPrice').value);
                    const amount = parseFloat(document.getElementById('orderAmount').value);
                    const resultDiv = document.getElementById('orderResult');
                    
                    if (!productId || !side || !price || !amount) {
                        resultDiv.className = 'order-result error';
                        resultDiv.textContent = 'Please fill in all fields';
                        return;
                    }
                    
                    try {
                        const response = await fetch('/api/orders/place', {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/json'
                            },
                            body: JSON.stringify({
                                product_id: productId,
                                side: side,
                                price: price,
                                amount: amount,
                                order_type: orderType
                            })
                        });
                        
                        const data = await response.json();
                        
                        if (data.status === 'info' || data.status === 'success') {
                            resultDiv.className = 'order-result info';
                            resultDiv.innerHTML = `
                                <strong>Order Details:</strong><br>
                                Product: ${data.order_details.product_id}<br>
                                Side: ${data.order_details.side.toUpperCase()}<br>
                                Price: $${data.order_details.price.toFixed(2)}<br>
                                Amount: ${data.order_details.amount}<br>
                                Total: $${data.order_details.total.toFixed(2)}<br>
                                <small>${data.note || data.message}</small>
                            `;
                        } else {
                            resultDiv.className = 'order-result error';
                            resultDiv.textContent = data.message || 'Order failed';
                        }
                    } catch (error) {
                        resultDiv.className = 'order-result error';
                        resultDiv.textContent = 'Error: ' + error.message;
                    }
                });
            }
        } catch (error) {
            console.error('Error setting up order form:', error);
        }
    </script>
</body>
</html>
"""

if __name__ == '__main__':
    print("Starting Flask app...")
    print("Open http://localhost:3000 in your browser")
    app.run(host='0.0.0.0', port=3000, debug=True, threaded=True)

