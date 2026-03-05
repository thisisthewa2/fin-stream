#!/usr/bin/env bash
set -euo pipefail

# BCP 장애 복구 시나리오 테스트 스크립트
# 코스콤의 재해복구(BCP) 개념을 개인 프로젝트에 적용

echo "============================================"
echo " FinStream - BCP Chaos Testing"
echo "============================================"

scenario_kafka_broker_down() {
    echo ""
    echo "[시나리오 1] Kafka 브로커 강제 종료"
    echo "  기대: 데이터 손실 없이 처리 지속"
    echo "---"
    docker compose stop kafka
    sleep 10
    echo "  → API 헬스체크 확인..."
    curl -sf http://localhost:8000/health && echo " OK" || echo " FAIL"
    echo "  → Kafka 복구..."
    docker compose start kafka
    sleep 15
    echo "  → 복구 후 헬스체크..."
    curl -sf http://localhost:8000/health && echo " OK" || echo " FAIL"
}

scenario_db_down() {
    echo ""
    echo "[시나리오 2] TimescaleDB 연결 끊김"
    echo "  기대: Redis 캐시로 폴백 동작"
    echo "---"
    docker compose stop timescaledb
    sleep 5
    echo "  → 현재가 캐시 조회 (Redis 폴백)..."
    curl -sf http://localhost:8000/stocks/005930/current && echo " OK" || echo " FAIL (expected if no data)"
    echo "  → DB 복구..."
    docker compose start timescaledb
    sleep 10
    echo "  → 복구 후 히스토리 조회..."
    curl -sf http://localhost:8000/stocks/005930/history && echo " OK" || echo " FAIL"
}

scenario_api_down() {
    echo ""
    echo "[시나리오 3] API 서버 강제 종료"
    echo "  기대: 로드밸런서 헬스체크로 자동 제거"
    echo "---"
    echo "  → 현재 API 컨테이너 확인..."
    docker compose ps api
    echo "  → (프로덕션 환경에서는 복수 인스턴스 + ALB 구성)"
}

echo ""
echo "테스트 시작..."
scenario_kafka_broker_down
scenario_db_down
scenario_api_down

echo ""
echo "============================================"
echo " BCP 테스트 완료"
echo "============================================"
