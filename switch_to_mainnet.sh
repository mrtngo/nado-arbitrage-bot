#!/bin/bash
# Quick script to switch to mainnet endpoints
# Update the URLs below with the correct mainnet endpoints from Nado

echo "Switching to mainnet configuration..."
echo ""
echo "NOTE: Mainnet endpoints may require special access or authentication."
echo "Get the correct endpoints from:"
echo "  - Nado documentation: https://docs.nado.xyz"
echo "  - Nado support/community"
echo ""

# Mainnet endpoints from: https://docs.nado.xyz/developer-resources/api/endpoints
MAINNET_REST="https://gateway.prod.nado.xyz/v1"
MAINNET_WS="wss://gateway.prod.nado.xyz/v1/ws"

# Set environment variables for current session
export NADO_GATEWAY_REST_URL="$MAINNET_REST"
export NADO_GATEWAY_WS_URL="$MAINNET_WS"

echo "Mainnet endpoints configured:"
echo "  REST: $NADO_GATEWAY_REST_URL"
echo "  WS:   $NADO_GATEWAY_WS_URL"
echo ""
echo "To make this permanent, add to your .env file or shell profile:"
echo "  export NADO_GATEWAY_REST_URL=\"$MAINNET_REST\""
echo "  export NADO_GATEWAY_WS_URL=\"$MAINNET_WS\""
echo ""
echo "Testing connection..."
python3 -c "
import asyncio
from nado_client import NadoClient

async def test():
    client = NadoClient(use_websocket=False)
    async with client:
        result = await client.get_status()
        if result.get('status') == 'success':
            print('✓ Mainnet connection successful!')
            # Get BTC price
            price = await client.get_market_price(2)
            if price.get('status') == 'success':
                data = price.get('data', {})
                bid = client.normalize_price(int(data.get('bid_x18', '0')))
                ask = client.normalize_price(int(data.get('ask_x18', '0')))
                print(f'✓ BTC-PERP: \${(bid+ask)/2:,.2f}')
        else:
            print('✗ Connection failed. Check endpoints or contact Nado support.')

asyncio.run(test())
"

