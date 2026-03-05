import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class KISConfig:
    app_key: str = os.getenv("KIS_APP_KEY", "")
    app_secret: str = os.getenv("KIS_APP_SECRET", "")
    account_no: str = os.getenv("KIS_ACCOUNT_NO", "")
    ws_url: str = os.getenv("KIS_WS_URL", "ws://ops.koreainvestment.com:21000")


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    topic_realtime: str = os.getenv("KAFKA_TOPIC_REALTIME", "stock-realtime")
    topic_alerts: str = os.getenv("KAFKA_TOPIC_ALERTS", "stock-alerts")
