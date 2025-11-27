# Nado API Endpoints

## Important: Testnet vs Mainnet

**We are currently using TESTNET endpoints by default**, which provide synthetic/test data that may not match real market prices.

### Testnet Endpoints (Current Default)
- **REST**: `https://gateway.test.nado.xyz/v1`
- **WebSocket**: `wss://gateway.test.nado.xyz/v1/ws`
- **Status**: ✅ Publicly available, no authentication required
- **Data**: Synthetic/test data (e.g., BTC ~$88k when real price is ~$90k+)

### Mainnet Endpoints (Ink Mainnet)
- **REST**: `https://gateway.prod.nado.xyz/v1`
- **WebSocket**: `wss://gateway.prod.nado.xyz/v1/ws`
- **Status**: ✅ Publicly available
- **Data**: Real market prices
- **Source**: [Nado Endpoints Documentation](https://docs.nado.xyz/developer-resources/api/endpoints)

## How to Switch to Mainnet

Once you have the mainnet endpoints, use one of these methods:

### Option 1: Environment Variables (Recommended)
```bash
export NADO_GATEWAY_REST_URL=https://gateway.prod.nado.xyz/v1
export NADO_GATEWAY_WS_URL=wss://gateway.prod.nado.xyz/v1/ws
```

Or create a `.env` file:
```bash
NADO_GATEWAY_REST_URL=https://gateway.prod.nado.xyz/v1
NADO_GATEWAY_WS_URL=wss://gateway.prod.nado.xyz/v1/ws
```

### Option 2: Use the Helper Script
```bash
# Edit switch_to_mainnet.sh with correct endpoints, then:
./switch_to_mainnet.sh
```

### Option 3: Pass URLs Directly in Code
```python
from nado_client import NadoClient

# Use mainnet
client = NadoClient(
    rest_url="https://gateway.prod.nado.xyz/v1",
    ws_url="wss://gateway.prod.nado.xyz/v1/ws"
)
```

### Option 4: Test Mainnet Connection
```bash
python mainnet_setup.py
```

## Note on Price Discrepancies

If you see prices that don't match the real market (e.g., BTC showing ~$88k when it's actually ~$90k+), you're likely on testnet. Testnet uses synthetic data for development and testing purposes.

## Documentation

- [Market Prices API](https://docs.nado.xyz/developer-resources/api/gateway/queries/market-prices)
- [Gateway API Overview](https://docs.nado.xyz/developer-resources/api/gateway)

