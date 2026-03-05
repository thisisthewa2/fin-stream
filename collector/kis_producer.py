"""
KIS Open API 실시간 시세 수집기.

한국투자증권 WebSocket API에서 실시간 체결가/호가 데이터를 수신하여
Kafka의 stock-realtime 토픽으로 발행한다.

파티셔닝 전략: ticker를 key로 사용하여 동일 종목은 동일 파티션으로 라우팅 → 순서 보장
"""

import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone

import websocket
from kafka import KafkaProducer

from config import KafkaConfig, KISConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("kis_producer")

kis_cfg = KISConfig()
kafka_cfg = KafkaConfig()

WATCH_TICKERS = ["005930", "000660", "035420", "035720", "051910"]


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=kafka_cfg.bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=10,
        batch_size=16384,
    )


def parse_kis_realtime(raw: str) -> dict | None:
    """KIS WebSocket 체결가 메시지를 파싱한다."""
    try:
        parts = raw.split("|")
        if len(parts) < 4:
            return None

        header = parts[0]
        tr_id = parts[1]
        body = parts[3]

        if tr_id not in ("H0STCNT0",):  # 실시간 체결가
            return None

        fields = body.split("^")
        return {
            "ticker": fields[0],
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "price": float(fields[2]),
            "change": float(fields[4]),
            "change_pct": float(fields[5]),
            "volume": int(fields[7]),
            "cum_volume": int(fields[8]),
            "bid_price": float(fields[13]) if len(fields) > 13 else None,
            "ask_price": float(fields[14]) if len(fields) > 14 else None,
            "source": "kis_realtime",
        }
    except (IndexError, ValueError) as e:
        logger.warning("Failed to parse message: %s", e)
        return None


class KISProducer:
    def __init__(self):
        self.producer = create_producer()
        self.running = True
        self._setup_signal_handlers()

    def _setup_signal_handlers(self):
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, signum, frame):
        logger.info("Shutting down gracefully...")
        self.running = False

    def on_message(self, ws, message: str):
        parsed = parse_kis_realtime(message)
        if parsed is None:
            return

        ticker = parsed["ticker"]
        future = self.producer.send(
            kafka_cfg.topic_realtime,
            key=ticker,
            value=parsed,
        )
        future.add_callback(
            lambda meta: logger.debug(
                "Sent %s → partition %d offset %d",
                ticker,
                meta.partition,
                meta.offset,
            )
        )
        future.add_errback(
            lambda exc: logger.error("Failed to send %s: %s", ticker, exc)
        )

    def on_error(self, ws, error):
        logger.error("WebSocket error: %s", error)

    def on_close(self, ws, close_status_code, close_msg):
        logger.info("WebSocket closed: %s %s", close_status_code, close_msg)

    def on_open(self, ws):
        logger.info("WebSocket connected. Subscribing to %d tickers...", len(WATCH_TICKERS))
        for ticker in WATCH_TICKERS:
            subscribe_msg = json.dumps({
                "header": {
                    "approval_key": kis_cfg.app_key,
                    "custtype": "P",
                    "tr_type": "1",
                    "content-type": "utf-8",
                },
                "body": {
                    "input": {
                        "tr_id": "H0STCNT0",
                        "tr_key": ticker,
                    }
                },
            })
            ws.send(subscribe_msg)
            logger.info("Subscribed: %s", ticker)

    def run(self):
        logger.info("Starting KIS Producer...")
        while self.running:
            try:
                ws = websocket.WebSocketApp(
                    kis_cfg.ws_url,
                    on_message=self.on_message,
                    on_error=self.on_error,
                    on_close=self.on_close,
                    on_open=self.on_open,
                )
                ws.run_forever(ping_interval=30, ping_timeout=10)
            except Exception as e:
                logger.error("Connection failed: %s. Retrying in 5s...", e)
                time.sleep(5)

        self.producer.flush()
        self.producer.close()
        logger.info("Producer shut down.")


if __name__ == "__main__":
    producer = KISProducer()
    producer.run()
