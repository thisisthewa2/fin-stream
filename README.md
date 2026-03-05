# FinStream Platform

**실시간 금융 데이터 수집·처리·서빙 클라우드 플랫폼**

> 코스콤의 DataMall이 시세 데이터를 수집해서 금융기관에 제공하는 파이프라인 구조에서 영감을 받아,
> 실시간 금융 데이터 수집부터 스트림 처리, 저장, 서빙, 인프라 자동화까지
> **엔드투엔드(End-to-End)로 설계·구현한 개인 프로젝트**입니다.

---

## 아키텍처

```
┌─────────────────────────────────────────────────────────────────┐
│                     FinStream Platform                          │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  [ 데이터 수집 ]          [ 스트리밍 ]         [ 처리 ]         │
│  KIS Open API   ──────▶   Kafka     ──────▶  Apache Flink      │
│  (WebSocket)              (10 파티션)         (PyFlink)         │
│                                                                 │
│                                               ┌──────────┐     │
│                                           ┌──▶│  Redis   │     │
│                                           │   │ (캐시)    │     │
│                              ┌────────────┤   └──────────┘     │
│                              │            │   ┌──────────┐     │
│                              │ 저장       ├──▶│TimescaleDB│    │
│                              │            │   │(시계열 DB)│     │
│                              │            │   └──────────┘     │
│                              │            │   ┌──────────┐     │
│                              │            └──▶│  MinIO   │     │
│                              │                │(아카이빙) │     │
│                              ▼                └──────────┘     │
│                                                                 │
│  [ 서빙 ]              [ 시각화 ]         [ 인프라 ]           │
│  FastAPI + WS   ──────▶  React +   ◀────  Terraform +          │
│  (REST/실시간)           Grafana           GitHub Actions       │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## 기술 스택

| 레이어 | 기술 | 역할 |
|--------|------|------|
| 데이터 수집 | KIS Open API, Python | 실시간 체결가/호가 WebSocket 수집 |
| 스트리밍 | Apache Kafka | 메시지 브로커, 종목별 파티셔닝 |
| 스트림 처리 | Apache Flink (PyFlink) | 1분 윈도우 집계, 급등/급락 감지 |
| 시계열 DB | TimescaleDB | OHLCV 시계열 저장, 자동 압축 |
| 캐시 | Redis | 현재가/호가 실시간 캐시 (ms 응답) |
| 아카이빙 | MinIO (S3 호환) | 원본 데이터 영구 보존 |
| API | FastAPI | REST + WebSocket 실시간 서빙 |
| 시각화 | React, Grafana | 대시보드 및 모니터링 |
| 인프라 | Terraform, AWS EKS | IaC, 퍼블릭/프라이빗 서브넷 분리 |
| CI/CD | GitHub Actions | 보안스캔 → 테스트 → 빌드 → 배포 |

---

## 프로젝트 구조

```
fin-stream/
├── collector/                # 데이터 수집 레이어
│   ├── kis_producer.py       # KIS WebSocket → Kafka 프로듀서
│   ├── config.py             # 환경 설정
│   ├── Dockerfile
│   └── requirements.txt
├── processor/                # Flink 스트림 처리 레이어
│   ├── stream_processor.py   # PyFlink 윈도우 집계 + 알림
│   ├── Dockerfile
│   └── requirements.txt
├── api/                      # FastAPI 서빙 레이어
│   ├── main.py               # REST + WebSocket 엔드포인트
│   ├── Dockerfile
│   └── requirements.txt
├── db/
│   └── init.sql              # TimescaleDB 스키마 + 하이퍼테이블
├── infra/                    # Terraform IaC
│   ├── main.tf
│   ├── variables.tf
│   ├── outputs.tf
│   └── modules/
│       ├── vpc/              # VPC (퍼블릭/프라이빗 서브넷)
│       └── eks/              # EKS 클러스터 + 노드 그룹
├── scripts/
│   ├── create_topics.sh      # Kafka 토픽 생성
│   └── chaos_test.sh         # BCP 장애 복구 테스트
├── tests/                    # 단위/통합 테스트
├── .github/workflows/
│   └── ci.yml                # CI/CD 파이프라인
├── docker-compose.yml        # 로컬 개발 환경
├── Makefile                  # 프로젝트 명령어
└── .env.example              # 환경변수 템플릿
```

---

## 빠른 시작

### 사전 요구사항

- Docker & Docker Compose
- Python 3.11+
- KIS Developers Open API 계정 ([신청](https://apiportal.koreainvestment.com/))

### 1. 환경 설정

```bash
cp .env.example .env
# .env 파일에 KIS API 키 등 설정값 입력
```

### 2. 인프라 실행

```bash
# 전체 인프라 시작
make up

# 또는 인프라만 먼저 시작
make up-infra
```

### 3. Kafka 토픽 확인

토픽은 `docker-compose.yml`의 `kafka-init` 서비스가 자동 생성합니다.

### 4. 서비스 실행

```bash
# API 서버 (개발 모드)
make api-dev

# 수집기 실행
make collector-dev

# Flink 클러스터
make up-flink
```

### 5. 접속

| 서비스 | URL |
|--------|-----|
| FastAPI Docs | http://localhost:8000/docs |
| Kafka UI | http://localhost:8080 |
| Flink Dashboard | http://localhost:8081 |
| Grafana | http://localhost:3000 |
| MinIO Console | http://localhost:9001 |

---

## 핵심 설계 결정

### Kafka 파티셔닝 전략

종목코드(ticker)를 Kafka 메시지 key로 사용하여 **동일 종목은 항상 동일 파티션**으로 라우팅합니다.
이를 통해 종목별 순서를 보장하며, Flink 윈도우 집계 시 데이터 정합성을 확보합니다.

### Flink 윈도우 처리

- **1분 텀블링 윈도우**: OHLCV, 이동평균(MA), 변동성(표준편차) 계산
- **급등/급락 감지**: 윈도우 내 가격 변동률 ±3% 이상 시 `stock-alerts` 토픽 발행
- **Exactly-once 보장**: Flink 체크포인팅 + Kafka 트랜잭션

### 3단계 스토리지 전략

| 계층 | 스토리지 | 보존 | 지연 |
|------|----------|------|------|
| Hot | Redis | 실시간 | < 1ms |
| Warm | TimescaleDB | 1년 (7일 후 압축) | < 50ms |
| Cold | MinIO (S3) | 영구 | 수 초 |

### 보안 설계

- DB, Kafka는 **프라이빗 서브넷에만 배치** — 외부 접근 차단
- 앱 레이어에서만 Security Group을 통해 접근 허용
- CI/CD에 **Trivy 컨테이너 보안 스캔** 내장
- API 키 등 시크릿은 `.env`로 관리 (`.gitignore`에 포함)

### BCP (재해복구) 설계

`scripts/chaos_test.sh`를 통해 장애 시나리오를 검증합니다:
1. **Kafka 브로커 다운** → 데이터 손실 없이 처리 지속
2. **DB 연결 끊김** → Redis 캐시 폴백(fallback)
3. **API 서버 다운** → 로드밸런서 헬스체크 자동 제거

---

## 개선 방향

- [ ] Kubernetes Helm Chart 패키징
- [ ] Prometheus + Grafana 메트릭 수집 자동화
- [ ] Flink CDC를 활용한 DB → 실시간 동기화
- [ ] React 대시보드 (실시간 차트, 알림 패널)
- [ ] 일별 배치 수집 (Airflow 스케줄링)
- [ ] API 인증/인가 (JWT + Rate Limiting)
- [ ] 부하 테스트 및 성능 벤치마크 (k6)

---

## 라이선스

MIT License
