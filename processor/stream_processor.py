"""
Flink 스트림 프로세서.

Kafka stock-realtime 토픽에서 실시간 체결 데이터를 소비하여:
1. 1분/5분 윈도우 이동평균(MA) 및 변동성 계산
2. 급등/급락 감지 → stock-alerts 토픽으로 발행
3. 집계 결과 → stock-aggregated 토픽으로 발행 (→ TimescaleDB, Redis 저장)
"""

import json
import logging
import os

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import AggregateFunction, ProcessWindowFunction
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.common import Time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("flink_processor")

KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_INPUT = os.getenv("KAFKA_TOPIC_REALTIME", "stock-realtime")
TOPIC_ALERTS = os.getenv("KAFKA_TOPIC_ALERTS", "stock-alerts")
TOPIC_AGGREGATED = "stock-aggregated"

ALERT_THRESHOLD_PCT = 3.0


class TickTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp) -> int:
        try:
            data = json.loads(value)
            from datetime import datetime
            ts = datetime.fromisoformat(data["timestamp"])
            return int(ts.timestamp() * 1000)
        except (KeyError, ValueError):
            return record_timestamp


class PriceAggregator(AggregateFunction):
    """윈도우 내 가격 통계를 점진적으로 집계한다."""

    def create_accumulator(self):
        return {
            "count": 0,
            "price_sum": 0.0,
            "price_sq_sum": 0.0,
            "volume_sum": 0,
            "first_price": None,
            "last_price": None,
            "high": float("-inf"),
            "low": float("inf"),
            "ticker": "",
        }

    def add(self, value, accumulator):
        data = json.loads(value)
        price = data["price"]
        volume = data.get("volume", 0)

        accumulator["count"] += 1
        accumulator["price_sum"] += price
        accumulator["price_sq_sum"] += price * price
        accumulator["volume_sum"] += volume
        accumulator["ticker"] = data["ticker"]

        if accumulator["first_price"] is None:
            accumulator["first_price"] = price
        accumulator["last_price"] = price
        accumulator["high"] = max(accumulator["high"], price)
        accumulator["low"] = min(accumulator["low"], price)

        return accumulator

    def get_result(self, accumulator):
        count = accumulator["count"]
        if count == 0:
            return json.dumps({})

        mean = accumulator["price_sum"] / count
        variance = (accumulator["price_sq_sum"] / count) - (mean * mean)
        stddev = variance ** 0.5 if variance > 0 else 0.0

        first = accumulator["first_price"]
        last = accumulator["last_price"]
        change_pct = ((last - first) / first * 100) if first and first != 0 else 0.0

        return json.dumps({
            "ticker": accumulator["ticker"],
            "open": first,
            "high": accumulator["high"],
            "low": accumulator["low"],
            "close": last,
            "ma": round(mean, 2),
            "volatility": round(stddev, 2),
            "volume": accumulator["volume_sum"],
            "change_pct": round(change_pct, 2),
            "tick_count": count,
        })

    def merge(self, a, b):
        a["count"] += b["count"]
        a["price_sum"] += b["price_sum"]
        a["price_sq_sum"] += b["price_sq_sum"]
        a["volume_sum"] += b["volume_sum"]
        if a["first_price"] is None:
            a["first_price"] = b["first_price"]
        if b["last_price"] is not None:
            a["last_price"] = b["last_price"]
        a["high"] = max(a["high"], b["high"])
        a["low"] = min(a["low"], b["low"])
        return a


def build_kafka_source(env: StreamExecutionEnvironment):
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKERS)
        .set_topics(TOPIC_INPUT)
        .set_group_id("finstream-flink-processor")
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def build_kafka_sink(topic: str):
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BROKERS)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .build()
    )


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)

    env.enable_checkpointing(60_000)

    source = build_kafka_source(env)

    stream = env.from_source(
        source,
        WatermarkStrategy
        .for_bounded_out_of_orderness(Time.seconds(5))
        .with_timestamp_assigner(TickTimestampAssigner()),
        "KafkaSource",
    )

    keyed = stream.key_by(lambda raw: json.loads(raw).get("ticker", "UNKNOWN"))

    aggregated = keyed.window(
        TumblingEventTimeWindows.of(Time.minutes(1))
    ).aggregate(PriceAggregator())

    aggregated.sink_to(build_kafka_sink(TOPIC_AGGREGATED))

    alerts = aggregated.filter(
        lambda result: abs(json.loads(result).get("change_pct", 0)) >= ALERT_THRESHOLD_PCT
    )
    alerts.sink_to(build_kafka_sink(TOPIC_ALERTS))

    logger.info("Starting Flink stream processor...")
    env.execute("FinStream-Processor")


if __name__ == "__main__":
    main()
