import pytest


@pytest.fixture
def sample_tick():
    return {
        "ticker": "005930",
        "timestamp": "2026-03-05T10:00:00+09:00",
        "price": 71500.0,
        "change": 500.0,
        "change_pct": 0.70,
        "volume": 1200,
        "cum_volume": 5000000,
        "bid_price": 71400.0,
        "ask_price": 71500.0,
        "source": "kis_realtime",
    }


@pytest.fixture
def sample_aggregated():
    return {
        "ticker": "005930",
        "open": 71000.0,
        "high": 72000.0,
        "low": 70800.0,
        "close": 71500.0,
        "ma": 71350.0,
        "volatility": 320.50,
        "volume": 150000,
        "change_pct": 0.70,
        "tick_count": 120,
    }
