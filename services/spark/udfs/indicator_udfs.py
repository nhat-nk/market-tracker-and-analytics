"""
udfs/indicator_udfs.py
Custom UDFs và UDAFs cho technical indicators:
  - udf_classify_candle    : Phân loại mẫu nến (Doji, Hammer, Shooting Star, Engulfing)
  - udf_calculate_atr      : Average True Range (ATR-14)
  - udf_format_signal      : Format alert signal thành JSON chuẩn
  - rsi_udf                : Tính RSI-14 trên cửa sổ sliding (dùng pandas_udf)
  - macd_udf               : Tính MACD trên cửa sổ (dùng pandas_udf)
"""

import json
import math
from typing import Iterator, Optional

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType, DoubleType, BooleanType,
    StructType, StructField,
)
from pyspark.sql.functions import udf, pandas_udf, PandasUDFType


# ═══════════════════════════════════════════════════════════════════════════════
# 1. CANDLE CLASSIFICATION UDF
# ═══════════════════════════════════════════════════════════════════════════════

def _classify_candle(
    open_: Optional[float],
    high:  Optional[float],
    low:   Optional[float],
    close: Optional[float],
) -> Optional[str]:
    """
    Classify a single candlestick into a named pattern.

    Returns one of:
        DOJI, HAMMER, SHOOTING_STAR, BULLISH_ENGULFING, BEARISH_ENGULFING,
        BULLISH, BEARISH, NEUTRAL
    """
    if None in (open_, high, low, close):
        return None
    if open_ == 0:
        return None

    body        = abs(close - open_)
    total_range = high - low if high != low else 1e-9
    upper_wick  = high - max(open_, close)
    lower_wick  = min(open_, close) - low
    body_ratio  = body / total_range

    # Hammer – small body at top, long lower wick and relatively small upper wick
    if lower_wick >= 2 * body and upper_wick <= (0.5 * lower_wick) and close > open_:
        return "HAMMER"

    # Shooting Star – small body at bottom, long upper wick and relatively small lower wick
    if upper_wick >= 2 * body and lower_wick <= (0.5 * upper_wick) and close < open_:
        return "SHOOTING_STAR"

    # Doji – body is very small relative to range
    if body_ratio < 0.05:
        return "DOJI"

    # Marubozu-style strong candles (body > 80% of range)
    if body_ratio > 0.8:
        return "BULLISH" if close > open_ else "BEARISH"

    return "NEUTRAL"


udf_classify_candle = udf(_classify_candle, StringType())


# ═══════════════════════════════════════════════════════════════════════════════
# 2. ATR UDF  (uses pandas_udf on a window of rows)
# ═══════════════════════════════════════════════════════════════════════════════

@pandas_udf(DoubleType())
def udf_calculate_atr(
    high:      pd.Series,
    low:       pd.Series,
    prev_close:pd.Series,
) -> pd.Series:
    """
    Compute True Range = max(high-low, |high-prev_close|, |low-prev_close|).
    This UDF is applied per-row; ATR-14 rolling mean is applied via Window in the job.
    """
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low  - prev_close).abs(),
    ], axis=1).max(axis=1)
    return tr


# ═══════════════════════════════════════════════════════════════════════════════
# 5. ALERT SIGNAL FORMATTER UDF
# ═══════════════════════════════════════════════════════════════════════════════

def _format_signal(
    symbol:        Optional[str],
    action:        Optional[str],
    close:         Optional[float],
    rsi:           Optional[float],
    macd:          Optional[float],
    volume_ratio:  Optional[float],
    candle_pattern:Optional[str],
    rule_id:       Optional[str],
) -> Optional[str]:
    """
    Serialize a trading signal into a standardized JSON string
    ready for the notification service to consume.
    """
    if not symbol or not action:
        return None

    payload = {
        "symbol":         symbol,
        "action":         action,
        "close_price":    round(close, 4)        if close         is not None else None,
        "rsi_14":         round(rsi, 2)          if rsi           is not None else None,
        "macd":           round(macd, 4)         if macd          is not None else None,
        "volume_ratio":   round(volume_ratio, 2) if volume_ratio  is not None else None,
        "candle_pattern": candle_pattern,
        "rule_id":        rule_id,
        "signal_type":    _signal_strength(rsi, macd, volume_ratio),
    }
    return json.dumps(payload, ensure_ascii=False)


def _signal_strength(rsi, macd, volume_ratio) -> str:
    """Heuristic: assign STRONG / MODERATE / WEAK."""
    score = 0
    if rsi is not None:
        if rsi < 30 or rsi > 70:
            score += 2
        elif rsi < 40 or rsi > 60:
            score += 1
    if macd is not None and abs(macd) > 0.001:
        score += 1
    if volume_ratio is not None and volume_ratio > 1.5:
        score += 1
    if score >= 3:
        return "STRONG"
    elif score >= 2:
        return "MODERATE"
    return "WEAK"


udf_format_signal = udf(_format_signal, StringType())


