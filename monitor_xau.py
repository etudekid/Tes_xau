import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests

API_KEY = os.environ["TWELVEDATA_API_KEY"]
BOT_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
SYMBOL = "XAU/USD"
INTERVAL = "15min"
TEST_MODE = os.environ.get("TEST_MODE", "false").lower() == "true"


def get_xau_data() -> pd.DataFrame:
    url = "https://api.twelvedata.com/time_series"
    params = {
        "symbol": SYMBOL,
        "interval": INTERVAL,
        "outputsize": 500,
        "timezone": "Asia/Jakarta",
        "apikey": API_KEY,
    }
    resp = requests.get(url, params=params, timeout=15)
    resp.raise_for_status()
    data = resp.json()

    if "values" not in data:
        raise RuntimeError(f"Failed to fetch market data: {data}")

    df = pd.DataFrame(data["values"])
    df["datetime"] = pd.to_datetime(df["datetime"])
    for col in ["open", "high", "low", "close"]:
        df[col] = df[col].astype(float)

    df = df.drop_duplicates(subset=["datetime"]).sort_values("datetime").reset_index(drop=True)

    # Buang candle akhir pekan (Sabtu >= 05:00 WIB, Minggu, Senin < 06:00 WIB)
    is_weekend = (
        ((df["datetime"].dt.day_of_week == 5) & (df["datetime"].dt.hour >= 5))
        | (df["datetime"].dt.day_of_week == 6)
        | ((df["datetime"].dt.day_of_week == 0) & (df["datetime"].dt.hour < 6))
    )
    df = df[~is_weekend].reset_index(drop=True)

    # Ambil hanya candle yang benar-benar sudah resmi tutup berdasarkan jam WIB sekarang
    now_wib = datetime.now(timezone(timedelta(hours=7))).replace(tzinfo=None)
    df = df[df["datetime"] + pd.Timedelta(minutes=15) <= now_wib].reset_index(drop=True)

    if len(df) < 55:
        raise RuntimeError(f"Data candle terlalu sedikit: {len(df)}")

    print(
        f"Candle tertutup bersih: {len(df)} | Awal: {df['datetime'].iloc[0]} | "
        f"Terakhir (Tutup): {df['datetime'].iloc[-1]} | WIB sekarang: {now_wib.strftime('%H:%M:%S')}"
    )
    return df


def calculate_psar(
    df: pd.DataFrame, af_start: float = 0.02, af_step: float = 0.02, af_max: float = 0.2
) -> pd.Series:
    highs = df["high"].values
    lows = df["low"].values
    n = len(df)
    psar = [float("nan")] * n
    bull = True
    af = af_start
    ep = highs[0]
    psar[0] = lows[0]

    for i in range(1, n):
        prev_psar = psar[i - 1]
        curr_psar = prev_psar + af * (ep - prev_psar)

        if bull:
            if i >= 2:
                curr_psar = min(curr_psar, lows[i - 1], lows[i - 2])
            else:
                curr_psar = min(curr_psar, lows[i - 1])

            if lows[i] < curr_psar:
                bull = False
                curr_psar = max(ep, highs[i - 1])
                ep = lows[i]
                af = af_start
            else:
                if highs[i] > ep:
                    ep = highs[i]
                    af = min(af + af_step, af_max)
        else:
            if i >= 2:
                curr_psar = max(curr_psar, highs[i - 1], highs[i - 2])
            else:
                curr_psar = max(curr_psar, highs[i - 1])

            if highs[i] > curr_psar:
                bull = True
                curr_psar = min(ep, lows[i - 1])
                ep = highs[i]
                af = af_start
            else:
                if lows[i] < ep:
                    ep = lows[i]
                    af = min(af + af_step, af_max)

        psar[i] = curr_psar

    return pd.Series(psar, index=df.index)


def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    # 3 EMA setup: EMA 9 (Blue), EMA 21 (Yellow), EMA 50 (Purple)
    df["ema9"] = df["close"].ewm(span=9, adjust=False).mean()
    df["ema21"] = df["close"].ewm(span=21, adjust=False).mean()
    df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()

    # Parabolic SAR (0.02, 0.02, 0.2)
    df["psar"] = calculate_psar(df, 0.02, 0.02, 0.2)

    # 14-period ATR for dynamic tolerance
    high_low = df["high"] - df["low"]
    high_close = (df["high"] - df["close"].shift()).abs()
    low_close = (df["low"] - df["close"].shift()).abs()
    true_range = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    df["atr"] = true_range.rolling(window=14).mean()
    return df


def is_resting_candle(candle: pd.Series, atr: float, trend: str) -> bool:
    body = abs(candle["close"] - candle["open"])
    small_body = body <= (0.65 * atr)
    if trend == "bullish":
        return (candle["close"] <= candle["open"]) or small_body
    return (candle["close"] >= candle["open"]) or small_body


def detect_squeeze_breakout_signal(df: pd.DataFrame):
    """Konfirmasi Awal Tren: 3 EMA merapat lalu ditembus candle impulsif."""
    curr = df.iloc[-1]
    prev1 = df.iloc[-2]
    prev2 = df.iloc[-3]

    atr = curr["atr"]
    if pd.isna(atr) or atr == 0:
        return None

    spreads = [
        max(c["ema9"], c["ema21"], c["ema50"]) - min(c["ema9"], c["ema21"], c["ema50"])
        for c in [curr, prev1, prev2]
    ]
    if min(spreads) > (1.8 * atr):
        return None

    curr_max_ema = max(curr["ema9"], curr["ema21"], curr["ema50"])
    curr_min_ema = min(curr["ema9"], curr["ema21"], curr["ema50"])
    prev1_max_ema = max(prev1["ema9"], prev1["ema21"], prev1["ema50"])
    prev1_min_ema = min(prev1["ema9"], prev1["ema21"], prev1["ema50"])

    body = abs(curr["close"] - curr["open"])
    clear_margin = 0.15 * atr

    # 1. BULLISH SQUEEZE BREAKOUT (Awal Tren Naik)
    if (
        curr["close"] > curr["open"]
        and body >= (0.35 * atr)
        and curr["close"] >= (curr_max_ema + clear_margin)
        and (prev1["close"] < (prev1_max_ema + clear_margin))
        and curr["close"] > prev1["high"]
        and curr["ema9"] > prev1["ema9"]
        and curr["ema9"] >= (curr["ema21"] - 0.15 * atr)
    ):
        return (
            "🚀 <b>AWAL TREN BUY (3-EMA Squeeze Breakout)</b>",
            "3 EMA merapat lalu ditembus candle hijau solid ke atas semua EMA. Potensi awal reli bullish.",
        )

    # 2. BEARISH SQUEEZE BREAKOUT (Awal Tren Turun)
    if (
        curr["close"] < curr["open"]
        and body >= (0.35 * atr)
        and curr["close"] <= (curr_min_ema - clear_margin)
        and (prev1["close"] > (prev1_min_ema - clear_margin))
        and curr["close"] < prev1["low"]
        and curr["ema9"] < prev1["ema9"]
        and curr["ema9"] <= (curr["ema21"] + 0.15 * atr)
    ):
        return (
            "🔻 <b>AWAL TREN SELL (3-EMA Squeeze Breakout)</b>",
            "3 EMA merapat lalu ditembus candle merah solid ke bawah semua EMA. Potensi awal penurunan tajam.",
        )

    return None


def detect_squeeze_pre_alert(df: pd.DataFrame):
    """Pre-Alert Awal Tren: 3 EMA menyempit rapat sebelum breakout agar siap memantau."""
    curr = df.iloc[-1]
    prev1 = df.iloc[-2]

    atr = curr["atr"]
    if pd.isna(atr) or atr == 0:
        return None

    curr_max_ema = max(curr["ema9"], curr["ema21"], curr["ema50"])
    curr_min_ema = min(curr["ema9"], curr["ema21"], curr["ema50"])
    curr_spread = curr_max_ema - curr_min_ema

    prev1_spread = (
        max(prev1["ema9"], prev1["ema21"], prev1["ema50"])
        - min(prev1["ema9"], prev1["ema21"], prev1["ema50"])
    )

    is_tightening = (curr_spread <= (1.4 * atr) and curr_spread < prev1_spread) or (
        curr_spread <= (0.9 * atr)
    )
    price_near_cluster = (
        (curr_min_ema - 0.35 * atr) <= curr["close"] <= (curr_max_ema + 0.35 * atr)
    )

    if is_tightening and price_near_cluster:
        bias = (
            "cenderung menguji batas atas"
            if curr["close"] >= curr["ema9"]
            else "cenderung menguji batas bawah"
        )
        return (
            "⏳ <b>PRE-ALERT AWAL TREN (3-EMA Merapat)</b>",
            f"Jarak 3 EMA menyempit (${curr_spread:.2f}), harga {bias}. Siapkan pantauan sebelum breakout!",
        )

    return None


def detect_ema9_pullback_signal(df: pd.DataFrame):
    """Strategi Pullback: Tren sudah jalan, candle istirahat menunggu EMA 9 biru lalu lanjut."""
    curr = df.iloc[-1]
    prev1 = df.iloc[-2]
    prev2 = df.iloc[-3]
    ref_slope = df.iloc[-4]

    atr = curr["atr"]
    if pd.isna(atr) or atr == 0:
        return None

    touch_buffer = max(1.0, 0.25 * atr)

    bull_trend = (
        curr["ema9"] > curr["ema21"] > curr["ema50"]
        and curr["ema9"] > ref_slope["ema9"]
    )
    bear_trend = (
        curr["ema9"] < curr["ema21"] < curr["ema50"]
        and curr["ema9"] < ref_slope["ema9"]
    )

    # BULLISH Pullback
    if bull_trend:
        prev_touched_ema9 = any(
            is_resting_candle(c, atr, "bullish")
            and c["low"] <= (c["ema9"] + touch_buffer)
            and c["close"] > c["ema21"]
            for c in [prev1, prev2]
        )

        if (
            prev_touched_ema9
            and curr["close"] > curr["open"]
            and curr["close"] > curr["ema9"]
            and curr["close"] > prev1["close"]
            and curr["low"] > curr["ema21"]
        ):
            return (
                "🟢 <b>BULLISH CONTINUATION READY (EMA 9 Bounce)</b>",
                "Harga istirahat, terjemput EMA 9 biru, dan memantul lanjut naik.",
            )

        if (
            is_resting_candle(curr, atr, "bullish")
            and curr["low"] <= (curr["ema9"] + touch_buffer)
            and curr["close"] > curr["ema21"]
            and curr["close"] >= (curr["ema9"] - 0.5 * touch_buffer)
        ):
            return (
                "🟡 <b>PRE-ALERT BUY: Candle Istirahat di EMA 9 Biru</b>",
                "Tren naik aktif. Harga sedang istirahat menyentuh EMA 9—siapkan pantauan.",
            )

    # BEARISH Pullback
    if bear_trend:
        prev_touched_ema9 = any(
            is_resting_candle(c, atr, "bearish")
            and c["high"] >= (c["ema9"] - touch_buffer)
            and c["close"] < c["ema21"]
            for c in [prev1, prev2]
        )

        if (
            prev_touched_ema9
            and curr["close"] < curr["open"]
            and curr["close"] < curr["ema9"]
            and curr["close"] < prev1["close"]
            and curr["high"] < curr["ema21"]
        ):
            return (
                "🔴 <b>BEARISH CONTINUATION READY (EMA 9 Bounce)</b>",
                "Harga istirahat, terjemput EMA 9 biru, dan memantul lanjut turun.",
            )

        if (
            is_resting_candle(curr, atr, "bearish")
            and curr["high"] >= (curr["ema9"] - touch_buffer)
            and curr["close"] < curr["ema21"]
            and curr["close"] <= (curr["ema9"] + 0.5 * touch_buffer)
        ):
            return (
                "🟠 <b>PRE-ALERT SELL: Candle Istirahat di EMA 9 Biru</b>",
                "Tren turun aktif. Harga sedang istirahat menyentuh EMA 9—siapkan pantauan.",
            )

    return None


def send_telegram(message: str):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": CHAT_ID,
        "text": message,
        "parse_mode": "HTML",
    }
    resp = requests.post(url, json=payload, timeout=15)
    resp.raise_for_status()


def main():
    df = add_indicators(get_xau_data())
    curr = df.iloc[-1]

    start_str = curr["datetime"].strftime("%d-%m-%Y %H:%M")
    end_str = (curr["datetime"] + pd.Timedelta(minutes=15)).strftime("%H:%M WIB")
    candle_time = f"{start_str}–{end_str}"

    # Urutan prioritas: Breakout Awal Tren -> Pullback Tren Aktif -> Pre-Alert 3-EMA Merapat
    result = (
        detect_squeeze_breakout_signal(df)
        or detect_ema9_pullback_signal(df)
        or detect_squeeze_pre_alert(df)
    )

    sar_status = (
        "Bullish (Di bawah candle)"
        if curr["psar"] < curr["close"]
        else "Bearish (Di atas candle)"
    )

    if result or TEST_MODE:
        if result:
            title, detail = result
        else:
            title = "ℹ️ <b>TEST CONNECTION OK (Belum Ada Setup)</b>"
            detail = "Memantau XAUUSD 15m: Pre-Alert Squeeze, Awal Tren, & Pullback EMA 9."

        msg = (
            f"{title}\n"
            f"{detail}\n\n"
            f"Pair: <b>{SYMBOL} ({INTERVAL})</b>\n"
            f"Close: <b>{curr['close']:.2f}</b>\n"
            f"EMA 9 (Biru): {curr['ema9']:.2f}\n"
            f"EMA 21 (Kuning): {curr['ema21']:.2f}\n"
            f"EMA 50 (Ungu): {curr['ema50']:.2f}\n"
            f"SAR: {curr['psar']:.2f} ({sar_status})\n"
            f"Candle: {candle_time}"
        )
        send_telegram(msg)
        print(f"Alert sent: {title}")
    else:
        print(f"No setup ({candle_time}). Close: {curr['close']:.2f}")


if __name__ == "__main__":
    main()
