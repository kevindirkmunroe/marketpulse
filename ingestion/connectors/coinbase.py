import asyncio
import json
import websockets
import ssl
import certifi

WS_URL = "wss://ws-feed.exchange.coinbase.com"

SUBSCRIPTION = {
    "type": "subscribe",
    "product_ids": [
        "BTC-USD",
        "ETH-USD",
        "SOL-USD"
    ],
    "channels": [
        "matches",
        "ticker",
        "heartbeat"
    ]
}


async def stream():
    ssl_context = ssl.create_default_context(cafile=certifi.where())
    async with websockets.connect(WS_URL, ssl=ssl_context) as ws:
        await ws.send(json.dumps(SUBSCRIPTION))

        print("Connected to Coinbase WebSocket")

        async for message in ws:
            event = json.loads(message)
            print(event)


if __name__ == "__main__":
    asyncio.run(stream())
