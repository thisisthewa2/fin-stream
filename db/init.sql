-- ============================================================
-- FinStream Platform - TimescaleDB 초기화 스크립트
-- ============================================================

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- 실시간 체결 데이터 (틱 레벨)
CREATE TABLE IF NOT EXISTS stock_ticks (
    time        TIMESTAMPTZ    NOT NULL,
    ticker      VARCHAR(10)    NOT NULL,
    price       NUMERIC(12, 2) NOT NULL,
    volume      BIGINT         NOT NULL DEFAULT 0,
    bid_price   NUMERIC(12, 2),
    ask_price   NUMERIC(12, 2),
    change_pct  NUMERIC(8, 4)
);

SELECT create_hypertable('stock_ticks', 'time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_ticks_ticker_time
    ON stock_ticks (ticker, time DESC);

-- 7일 이후 자동 압축
SELECT add_compression_policy('stock_ticks', INTERVAL '7 days', if_not_exists => TRUE);

-- 1년 보존 후 자동 삭제
SELECT add_retention_policy('stock_ticks', INTERVAL '1 year', if_not_exists => TRUE);


-- 집계 데이터 (1분봉)
CREATE TABLE IF NOT EXISTS stock_ohlcv_1m (
    time        TIMESTAMPTZ    NOT NULL,
    ticker      VARCHAR(10)    NOT NULL,
    open        NUMERIC(12, 2) NOT NULL,
    high        NUMERIC(12, 2) NOT NULL,
    low         NUMERIC(12, 2) NOT NULL,
    close       NUMERIC(12, 2) NOT NULL,
    volume      BIGINT         NOT NULL DEFAULT 0,
    ma          NUMERIC(12, 2),
    volatility  NUMERIC(12, 4)
);

SELECT create_hypertable('stock_ohlcv_1m', 'time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_ohlcv1m_ticker_time
    ON stock_ohlcv_1m (ticker, time DESC);


-- 급등/급락 알림 테이블
CREATE TABLE IF NOT EXISTS stock_alerts (
    time        TIMESTAMPTZ    NOT NULL,
    ticker      VARCHAR(10)    NOT NULL,
    price       NUMERIC(12, 2) NOT NULL,
    change_pct  NUMERIC(8, 4)  NOT NULL,
    alert_type  VARCHAR(20)    NOT NULL  -- 'SURGE' | 'PLUNGE'
);

SELECT create_hypertable('stock_alerts', 'time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_alerts_ticker_time
    ON stock_alerts (ticker, time DESC);

SELECT add_retention_policy('stock_alerts', INTERVAL '90 days', if_not_exists => TRUE);
