import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager

import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel

KRAKEN_URL = os.getenv("KRAKEN_URL", "wss://ws.kraken.com/v2")
SYMBOLS = os.getenv("SYMBOLS", "BTC/USD,SOL/USD").split(",")

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("dashboard")

prices: dict[str, float] = {}
alerts: list[dict] = []
clients: set[WebSocket] = set()

PRICE = Gauge("crypto_price_usd", "Last price in USD", ["symbol"])
TICKS = Counter("crypto_ticks_total", "Ticks received from exchange", ["symbol"])
ALERTS_FIRED = Counter("crypto_alerts_fired_total", "Alerts fired", ["symbol"])
UPSTREAM_UP = Gauge("crypto_upstream_connected", "1 if connected to the exchange")
CLIENTS = Gauge("crypto_dashboard_clients", "Connected browser clients")


class Alert(BaseModel):
    symbol: str
    direction: str  # "above" or "below"
    price: float


async def broadcast(message: dict) -> None:
    for ws in list(clients):
        try:
            await ws.send_json(message)
        except Exception:
            clients.discard(ws)


async def handle_tick(symbol: str, price: float) -> None:
    prices[symbol] = price
    PRICE.labels(symbol).set(price)
    TICKS.labels(symbol).inc()
    await broadcast({"type": "price", "symbol": symbol, "price": price})

    for alert in list(alerts):
        if alert["symbol"] != symbol:
            continue
        hit = (alert["direction"] == "above" and price >= alert["price"]) or (
            alert["direction"] == "below" and price <= alert["price"]
        )
        if hit:
            alerts.remove(alert)
            ALERTS_FIRED.labels(symbol).inc()
            log.info("ALERT %s %s %s (now %s)", symbol, alert["direction"], alert["price"], price)
            await broadcast({"type": "alert", **alert, "current": price})


async def feed() -> None:
    """Connect to the exchange and keep reconnecting if the connection drops."""
    while True:
        try:
            async with websockets.connect(KRAKEN_URL) as ws:
                await ws.send(json.dumps({
                    "method": "subscribe",
                    "params": {"channel": "ticker", "symbol": SYMBOLS},
                }))
                UPSTREAM_UP.set(1)
                log.info("Connected to %s", KRAKEN_URL)
                async for raw in ws:
                    msg = json.loads(raw)
                    if msg.get("channel") != "ticker":
                        continue
                    for item in msg.get("data", []):
                        await handle_tick(item["symbol"], float(item["last"]))
        except Exception as exc:
            log.warning("Exchange connection error: %s", exc)
        UPSTREAM_UP.set(0)
        await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(feed())
    yield
    task.cancel()


app = FastAPI(title="Crypto Dashboard", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok", "prices": prices}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/api/alerts")
async def add_alert(alert: Alert):
    alerts.append(alert.model_dump())
    return {"alerts": alerts}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    CLIENTS.set(len(clients))
    for symbol, price in prices.items():
        await ws.send_json({"type": "price", "symbol": symbol, "price": price})
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(ws)
        CLIENTS.set(len(clients))


@app.get("/")
async def index():
    return FileResponse("app/static/index.html")


app.mount("/static", StaticFiles(directory="app/static"), name="static")