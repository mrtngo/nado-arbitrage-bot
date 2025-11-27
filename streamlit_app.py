"""
Streamlit dashboard for real-time Nado price monitoring.

Run with: streamlit run streamlit_app.py
"""

import asyncio
import queue
import threading
import time
from datetime import datetime
from typing import Dict

import streamlit as st
from nado_client import NadoClient

# Page config
st.set_page_config(
    page_title="Nado Real-time Prices",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Initialize session state
if 'prices' not in st.session_state:
    st.session_state.prices = {}
if 'running' not in st.session_state:
    st.session_state.running = False
if 'price_queue' not in st.session_state:
    st.session_state.price_queue = queue.Queue()
if 'last_update' not in st.session_state:
    st.session_state.last_update = None


def normalize_price(price: str) -> float:
    """Convert x18 price to human-readable format."""
    try:
        return int(price) / 1e18
    except:
        return 0.0


def poll_prices_sync(products: Dict[int, str], price_queue: queue.Queue):
    """Poll prices synchronously in background thread."""
    client = NadoClient(use_websocket=False)
    
    # Initialize client synchronously
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    
    async def init_and_poll():
        await client.__aenter__()
        
        try:
            while st.session_state.running:
                for product_id, symbol in products.items():
                    try:
                        result = await client.get_market_price(product_id)
                        if result.get("status") == "success":
                            data = result.get("data", {})
                            bid_x18 = data.get("bid_x18", "0")
                            ask_x18 = data.get("ask_x18", "0")
                            
                            if bid_x18 and ask_x18:
                                bid = normalize_price(bid_x18)
                                ask = normalize_price(ask_x18)
                                mid = (bid + ask) / 2
                                spread = ask - bid
                                spread_pct = (spread / mid) * 100 if mid > 0 else 0
                                
                                price_data = {
                                    "product_id": product_id,
                                    "symbol": symbol,
                                    "bid_price": bid,
                                    "ask_price": ask,
                                    "mid": mid,
                                    "spread": spread,
                                    "spread_pct": spread_pct,
                                    "timestamp": datetime.now()
                                }
                                
                                price_queue.put(price_data)
                    except Exception as e:
                        print(f"Error polling {symbol}: {e}")
                
                await asyncio.sleep(1.0)  # Poll every 1 second
        finally:
            try:
                await client.__aexit__(None, None, None)
            except:
                pass
    
    try:
        loop.run_until_complete(init_and_poll())
    except Exception as e:
        print(f"Polling error: {e}")
    finally:
        try:
            loop.close()
        except:
            pass


def start_monitoring(products: Dict[int, str]):
    """Start price monitoring in background thread."""
    if not st.session_state.running and products:
        st.session_state.running = True
        st.session_state.price_queue = queue.Queue()
        st.session_state.prices = {}  # Clear old prices
        thread = threading.Thread(
            target=poll_prices_sync,
            args=(products, st.session_state.price_queue),
            daemon=True
        )
        thread.start()
        # Give it a moment to start
        time.sleep(0.1)


def stop_monitoring():
    """Stop price monitoring."""
    st.session_state.running = False


# Sidebar
with st.sidebar:
    st.title("⚙️ Settings")
    
    st.subheader("Products to Monitor")
    
    # Product selection
    btc_checked = st.checkbox("BTC-PERP", value=True)
    eth_checked = st.checkbox("ETH-PERP", value=True)
    sol_checked = st.checkbox("SOL-PERP", value=True)
    xrp_checked = st.checkbox("XRP-PERP", value=False)
    bnb_checked = st.checkbox("BNB-PERP", value=False)
    
    # Build products dict
    products = {}
    if btc_checked:
        products[2] = "BTC-PERP"
    if eth_checked:
        products[4] = "ETH-PERP"
    if sol_checked:
        products[8] = "SOL-PERP"
    if xrp_checked:
        products[10] = "XRP-PERP"
    if bnb_checked:
        products[14] = "BNB-PERP"
    
    st.divider()
    
    # Control buttons
    col1, col2 = st.columns(2)
    
    with col1:
        if st.button("▶️ Start", disabled=st.session_state.running, type="primary"):
            if products:
                start_monitoring(products)
                st.rerun()
            else:
                st.warning("Select at least one product!")
    
    with col2:
        if st.button("⏹️ Stop", disabled=not st.session_state.running):
            stop_monitoring()
            st.rerun()
    
    st.divider()
    
    # Status
    if st.session_state.running:
        st.success("🟢 Monitoring Active")
        st.caption(f"Monitoring {len(products)} product(s)")
        if st.session_state.last_update:
            st.caption(f"Last update: {st.session_state.last_update.strftime('%H:%M:%S')}")
    else:
        st.info("⚪ Monitoring Stopped")
    
    st.divider()
    
    st.caption("**Nado Mainnet**")
    st.caption("Real-time price updates")


# Main content
st.title("📈 Nado Real-time Price Monitor")
st.markdown("Live market prices from Nado mainnet")

# Process queued price updates (non-blocking)
if st.session_state.running and st.session_state.price_queue:
    updates_processed = 0
    try:
        while updates_processed < 10:  # Limit to prevent blocking
            try:
                price_data = st.session_state.price_queue.get_nowait()
                st.session_state.prices[price_data["product_id"]] = price_data
                st.session_state.last_update = price_data["timestamp"]
                updates_processed += 1
            except queue.Empty:
                break
    except:
        pass

# Display prices
if st.session_state.running:
    if st.session_state.prices:
        # Create columns for each product
        num_products = len(st.session_state.prices)
        if num_products > 0:
            cols = st.columns(num_products)
            
            for idx, (product_id, price_data) in enumerate(sorted(st.session_state.prices.items())):
                with cols[idx]:
                    symbol = price_data["symbol"]
                    bid = price_data["bid_price"]
                    ask = price_data["ask_price"]
                    mid = price_data["mid"]
                    spread = price_data["spread"]
                    spread_pct = price_data["spread_pct"]
                    timestamp = price_data["timestamp"]
                    
                    # Price card
                    st.metric(
                        label=symbol,
                        value=f"${mid:,.2f}",
                        delta=f"{spread_pct:.4f}% spread"
                    )
                    
                    # Details
                    with st.expander("Details"):
                        st.write(f"**Bid:** ${bid:,.2f}")
                        st.write(f"**Ask:** ${ask:,.2f}")
                        st.write(f"**Mid:** ${mid:,.2f}")
                        st.write(f"**Spread:** ${spread:,.2f} ({spread_pct:.4f}%)")
                        st.caption(f"Updated: {timestamp.strftime('%H:%M:%S')}")
        else:
            st.info("⏳ Connecting and fetching prices...")
    else:
        st.info("⏳ Connecting and fetching prices...")
    
    # Auto-refresh every 2 seconds (less aggressive)
    time.sleep(2)
    st.rerun()
        
else:
    st.info("👆 Click 'Start' in the sidebar to begin monitoring prices")
    
    if products:
        st.write("**Selected products:**")
        for product_id, symbol in products.items():
            st.write(f"- {symbol} (ID: {product_id})")
    else:
        st.warning("⚠️ No products selected. Check products in the sidebar.")

# Footer
st.divider()
st.caption("Data from Nado mainnet | Updates every 1 second")
