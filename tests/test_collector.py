"""collector 레이어 단위 테스트."""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "collector"))


def test_parse_kis_realtime_valid():
    from kis_producer import parse_kis_realtime

    raw = "0|H0STCNT0|001|005930^20260305^71500^100^500^0.70^+^71000^5000000^1200^0^0^0^71400^71500"
    result = parse_kis_realtime(raw)

    assert result is not None
    assert result["ticker"] == "005930"
    assert result["price"] == 71500.0
    assert result["volume"] == 1200
    assert result["source"] == "kis_realtime"


def test_parse_kis_realtime_invalid():
    from kis_producer import parse_kis_realtime

    assert parse_kis_realtime("invalid_message") is None
    assert parse_kis_realtime("") is None


def test_parse_kis_realtime_wrong_tr_id():
    from kis_producer import parse_kis_realtime

    raw = "0|H0STASP0|001|005930^data"
    result = parse_kis_realtime(raw)
    assert result is None
