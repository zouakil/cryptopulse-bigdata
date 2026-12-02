"""Producer 1 - Binance WebSocket -> Kafka topic `price`.

Binance pushes an update for the current 1-minute candle every ~2 seconds.
We keep ONLY closed candles (k["x"] == True), so we publish exactly one
message per minute per symbol.

Message key = symbol -> all candles of one crypto go to the same partition,
which keeps them in order.
"""
import asyncio
import json
import logging
import os
from datetime import datetime, timezone

import websockets
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_PRICE", "price")
SYMBOLS = [
    s.strip().lower()
    for s in os.getenv(
        "SYMBOLS",
        "btcusdt,ethusdt,solusdt",
    ).split(",")
    if s.strip()
]
INTERVAL = "1m"
WS_URL = "wss://stream.binance.com:9443/stream?streams=" + "/".join(
    f"{symbol}@kline_{INTERVAL}" for symbol in SYMBOLS
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("binance_producer")

producer = Producer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "enable.idempotence": True,  # no duplicates caused by producer retries
        "acks": "all",
        "linger.ms": 50,
    }
)


def on_delivery(err, msg) -> None:
    """Called by Kafka when a message is confirmed (or fails)."""
    if err is not None:
        log.error("Delivery failed for key=%s: %s", msg.key(), err)


def build_message(event: dict) -> dict:
    k = event["k"]
    return {
        "symbol": k["s"],
        "interval": k["i"],
        "open_time": k["t"],          # epoch milliseconds (UTC)
        "close_time": k["T"],
        "open": float(k["o"]),
        "high": float(k["h"]),
        "low": float(k["l"]),
        "close": float(k["c"]),
        "volume": float(k["v"]),
        "quote_volume": float(k["q"]),
        "trades": k["n"],
        "taker_buy_volume": float(k["V"]),
        "event_time": event["E"],     # when Binance sent the update (ms)
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }


async def main() -> None:
    log.info("Kafka: %s | topic: %s | %d symbols", KAFKA_BOOTSTRAP, TOPIC, len(SYMBOLS))
    published = 0

    # "async for ... in connect()" reconnects automatically with a growing delay
    # (Binance closes every connection after 24 hours, so this matters).
    async for ws in websockets.connect(WS_URL, ping_interval=20, ping_timeout=20):
        log.info("Connected to Binance")
        try:
            async for raw in ws:
                payload = json.loads(raw)
                event = payload.get("data", payload)

                if event.get("e") != "kline":
                    continue
                if not event["k"]["x"]:       # candle still open -> ignore
                    continue

                message = build_message(event)
                producer.produce(
                    TOPIC,
                    key=message["symbol"],
                    value=json.dumps(message),
                    on_delivery=on_delivery,
                )
                producer.poll(0)              # serve delivery callbacks
                published += 1
                log.info(
                    "closed candle %-9s close=%-12s total_published=%d",
                    message["symbol"], message["close"], published,
                )
        except (websockets.WebSocketException, OSError, TimeoutError) as exc:
            log.warning("WebSocket error (%s), reconnecting...", exc)
            continue
        except (json.JSONDecodeError, KeyError, ValueError) as exc:
            log.warning("Malformed message (%s), reconnecting...", exc)
            continue


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Stopping...")
    finally:
        producer.flush(10)
