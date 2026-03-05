.PHONY: help up down logs ps build test lint clean

help: ## 사용 가능한 명령어 목록
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ── Docker Compose ────────────────────────────────────────────
up: ## 전체 인프라 시작
	docker compose up -d

down: ## 전체 인프라 중지
	docker compose down

down-v: ## 전체 인프라 중지 + 볼륨 삭제
	docker compose down -v

logs: ## 전체 로그 확인 (follow)
	docker compose logs -f

ps: ## 컨테이너 상태 확인
	docker compose ps

build: ## 전체 이미지 빌드
	docker compose build

# ── 개별 서비스 ───────────────────────────────────────────────
up-infra: ## 인프라만 시작 (Kafka, DB, Redis, MinIO)
	docker compose up -d zookeeper kafka timescaledb redis minio kafka-init

up-flink: ## Flink 클러스터 시작
	docker compose up -d flink-jobmanager flink-taskmanager

logs-kafka: ## Kafka 로그
	docker compose logs -f kafka

logs-flink: ## Flink 로그
	docker compose logs -f flink-jobmanager flink-taskmanager

# ── 개발 ─────────────────────────────────────────────────────
api-dev: ## API 서버 로컬 실행
	cd api && uvicorn main:app --reload --host 0.0.0.0 --port 8000

collector-dev: ## 수집기 로컬 실행
	cd collector && python kis_producer.py

# ── 테스트 & 린트 ────────────────────────────────────────────
test: ## 전체 테스트 실행
	pytest tests/ -v --tb=short

lint: ## 코드 린트
	ruff check collector/ api/ processor/

lint-fix: ## 코드 린트 + 자동 수정
	ruff check --fix collector/ api/ processor/

# ── 정리 ─────────────────────────────────────────────────────
clean: ## Docker 볼륨 및 캐시 정리
	docker compose down -v
	docker system prune -f
