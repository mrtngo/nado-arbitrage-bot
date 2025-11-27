# Nado Basis Arbitrage Bot

A basis arbitrage bot for decentralized perpetual exchanges, starting with Nado and Lighter integration.

## Overview

This project implements a foundation for basis arbitrage trading between DEX perpetual exchanges. It provides real-time price monitoring, orderbook visualization, and funding rate comparison between Nado and Lighter exchanges.

## Features

- ✅ Real-time price monitoring for BTC, ETH, SOL on both Nado and Lighter
- ✅ Live orderbook display with visual depth indicators
- ✅ Funding rate fetching from both exchanges
- ✅ Cross-exchange arbitrage opportunity detection (price and funding rate)
- ✅ Web-based UI for monitoring and order placement
- ✅ WebSocket subscriptions for real-time updates

## Setup

### Prerequisites

- Python 3.8+
- pip

### Installation

1. Clone this repository:
   ```bash
   git clone <repository-url>
   cd nado
   ```

2. Create and activate a virtual environment:
   ```bash
   python3 -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

4. (Optional) Configure environment variables:
   ```bash
   cp .env.example .env
   # Edit .env with your preferred endpoints
   ```

## Usage

### Start the Flask App

```bash
source venv/bin/activate
python flask_app.py
```

The app will start on `http://localhost:3000`. Open it in your browser to see:
- Real-time prices for BTC, ETH, SOL on both exchanges
- Orderbooks with bid/ask depth
- Funding rates and arbitrage opportunities
- Order placement interface

## API Documentation

### Nado
- **Gateway API**: https://docs.nado.xyz/developer-resources/api/gateway
- **V2 Contracts API**: https://docs.nado.xyz/developer-resources/api/v2/contracts
- **Endpoints**: https://docs.nado.xyz/developer-resources/api/endpoints

### Lighter
- **WebSocket API**: https://apidocs.lighter.xyz/docs/websocket-reference
- **REST API**: https://apidocs.lighter.xyz

## Project Structure

```
nado/
├── flask_app.py              # Main Flask application with UI
├── nado_client.py            # Nado Gateway API client
├── nado_subscription.py      # Nado WebSocket subscription client
├── lighter_subscription.py   # Lighter WebSocket subscription client
├── requirements.txt          # Python dependencies
└── README.md                 # This file
```

## Key Concepts

### Nado
- **Amounts**: Normalized to 18 decimal places (1 USDT = 1e18)
- **Prices**: In x18 format ($20,000 = 20,000 * 1e18)
- **Endpoints**: 
  - Mainnet Gateway: `https://gateway.prod.nado.xyz/v1`
  - Mainnet WebSocket: `wss://gateway.prod.nado.xyz/v1/ws`
  - Archive V2: `https://archive.prod.nado.xyz/v2` (for contracts/funding rates)

### Lighter
- **Market Indices**: BTC=1, SOL=2, ETH=0
- **WebSocket**: `wss://mainnet.zklighter.elliot.ai/stream`
- **REST API**: `https://api.lighter.xyz` or `https://mainnet.zklighter.elliot.ai`

## Development

### Running Tests

```bash
# Test Nado connection
python -c "import asyncio; from nado_client import NadoClient; asyncio.run(NadoClient().get_status())"

# Test Lighter connection
python -c "import asyncio; from lighter_subscription import LighterSubscriptionClient; asyncio.run(LighterSubscriptionClient().start())"
```

## License

MIT

## Contributing

Contributions welcome! Please open an issue or submit a pull request.
