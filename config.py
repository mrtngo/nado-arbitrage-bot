"""
Configuration settings for Nado client.

You can override these with environment variables or by modifying this file.
"""

import os
from dotenv import load_dotenv

load_dotenv()

# Nado Gateway Endpoints
GATEWAY_WS_URL = os.getenv(
    "NADO_GATEWAY_WS_URL",
    "wss://gateway.test.nado.xyz/v1/ws"
)

GATEWAY_REST_URL = os.getenv(
    "NADO_GATEWAY_REST_URL",
    "https://gateway.test.nado.xyz/v1"
)

# API Settings
USE_WEBSOCKET = os.getenv("NADO_USE_WEBSOCKET", "true").lower() == "true"

# WebSocket ping interval (seconds)
WS_PING_INTERVAL = 30

