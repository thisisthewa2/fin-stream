"""
FinStream API 서버.

- REST: TimescaleDB에서 시계열 데이터 조회
- WebSocket: Redis Pub/Sub → 클라이언트 실시간 푸시
"""

import json
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime

import asyncpg
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("finstream_api")

TIMESCALE_DSN = (
    f"postgresql://{os.getenv('TIMESCALE_USER', 'finstream')}"
    f":{os.getenv('TIMESCALE_PASSWORD', 'changeme_in_production')}"
    f"@{os.getenv('TIMESCALE_HOST', 'localhost')}"
    f":{os.getenv('TIMESCALE_PORT', '5432')}"
    f"/{os.getenv('TIMESCALE_DB', 'finstream')}"
)
REDIS_URL = f"redis://{os.getenv('REDIS_HOST', 'localhost')}:{os.getenv('REDIS_PORT', '6379')}"


class ConnectionManager:
    """WebSocket 연결을 ticker별로 관리한다."""

    def __init__(self):
        self.active: dict[str, list[WebSocket]] = {}

    async def connect(self, websocket: WebSocket, ticker: str):
        await websocket.accept()
        self.active.setdefault(ticker, []).append(websocket)
        logger.info("WS connected: %s (total=%d)", ticker, len(self.active[ticker]))

    def disconnect(self, websocket: WebSocket, ticker: str):
        if ticker in self.active:
            self.active[ticker] = [ws for ws in self.active[ticker] if ws != websocket]

    async def broadcast(self, ticker: str, data: dict):
        for ws in self.active.get(ticker, []):
            try:
                await ws.send_json(data)
            except Exception:
                self.disconnect(ws, ticker)


manager = ConnectionManager()
db_pool: asyncpg.Pool | None = None
redis_client: aioredis.Redis | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_pool, redis_client
    db_pool = await asyncpg.create_pool(TIMESCALE_DSN, min_size=2, max_size=10)
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    logger.info("DB pool and Redis connected.")
    yield
    if db_pool:
        await db_pool.close()
    if redis_client:
        await redis_client.close()


app = FastAPI(
    title="FinStream API",
    description="실시간 금융 데이터 수집·처리·서빙 플랫폼",
    version="0.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health():
    return {"status": "ok", "timestamp": datetime.utcnow().isoformat()}


@app.get("/stocks/{ticker}/current")
async def get_current_price(ticker: str):
    """Redis 캐시에서 현재가를 조회한다."""
    cached = await redis_client.get(f"ticker:{ticker}")
    if not cached:
        raise HTTPException(status_code=404, detail=f"No data for {ticker}")
    return json.loads(cached)


@app.get("/stocks/{ticker}/history")
async def get_history(ticker: str, interval: str = "1m", limit: int = 100):
    """TimescaleDB에서 시계열 OHLCV 데이터를 조회한다."""
    interval_map = {
        "1m": "1 minute",
        "5m": "5 minutes",
        "15m": "15 minutes",
        "1h": "1 hour",
        "1d": "1 day",
    }
    bucket = interval_map.get(interval)
    if not bucket:
        raise HTTPException(status_code=400, detail=f"Invalid interval: {interval}")

    query = """
        SELECT
            time_bucket($1::interval, time) AS bucket,
            first(price, time) AS open,
            max(price) AS high,
            min(price) AS low,
            last(price, time) AS close,
            sum(volume) AS volume
        FROM stock_ticks
        WHERE ticker = $2
        GROUP BY bucket
        ORDER BY bucket DESC
        LIMIT $3
    """
    rows = await db_pool.fetch(query, bucket, ticker, limit)
    return [
        {
            "time": str(row["bucket"]),
            "open": float(row["open"]),
            "high": float(row["high"]),
            "low": float(row["low"]),
            "close": float(row["close"]),
            "volume": int(row["volume"]),
        }
        for row in rows
    ]


@app.get("/stocks/{ticker}/alerts")
async def get_recent_alerts(ticker: str, limit: int = 20):
    """최근 급등/급락 알림을 조회한다."""
    query = """
        SELECT time, ticker, price, change_pct, alert_type
        FROM stock_alerts
        WHERE ticker = $1
        ORDER BY time DESC
        LIMIT $2
    """
    rows = await db_pool.fetch(query, ticker, limit)
    return [dict(row) for row in rows]


@app.websocket("/ws/stocks/{ticker}")
async def websocket_stream(websocket: WebSocket, ticker: str):
    """Redis Pub/Sub을 통해 실시간 시세를 WebSocket으로 푸시한다."""
    await manager.connect(websocket, ticker)
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(f"ticker:{ticker}")

    try:
        async for message in pubsub.listen():
            if message["type"] == "message":
                data = json.loads(message["data"])
                await websocket.send_json(data)
    except WebSocketDisconnect:
        logger.info("WS disconnected: %s", ticker)
    finally:
        await pubsub.unsubscribe(f"ticker:{ticker}")
        manager.disconnect(websocket, ticker)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
