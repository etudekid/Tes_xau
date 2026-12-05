import os
import requests
import pandas as pd

API_KEY = os.environ["TWELVEDATA_API_KEY"]
BOT_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
TEST_MODE = os.environ.get("TEST_MODE", "false").lower() == "true"

SYMBOL = "XAU/USD"
INTERVAL = "15min"


def get_xau_data() -> pd.DataFrame:
    url = "https://api.twelvedata.com/time_series"
    params = {
        "symbol": SYMBOL,
        "interval": INTERVAL,
        "outputsize": 100,
        "timezone": "Asia/Jakarta",
        "apikey": API_KEY,
    }
    resp = requests.get(url, params=params, timeout=15)
    resp.raise_for_status()
    data = resp.json()

    if "values" not in data:
        raise RuntimeError(f"Failed to fetch market data: {data.get('message', data)}")

    df = pd.DataFrame(data["values"])
    df["datetime"] = pd.to_datetime(df["datetime"])
    for col in ["open", "high", "low", "close"]:
        df[col] = df[col].astype(float)

    return df.sort_values("datetime").reset_index(drop=True)


def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    # 3 EMA setup matching chart: EMA 9 (Blue), EMA 21 (Yellow), EMA 50 (Purple)
    df["ema9"] = df["close"].ewm(span=9, adjust=False).mean()
    df["ema21"] = df["close"].ewm(span=21, adjust=False).mean()
    df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()

    # 14-period ATR for dynamic touch tolerance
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


def detect_ema9_pullback_signal(df: pd.DataFrame):
    # Use closed candles only (iloc[-1] is the live forming candle)
    curr = df.iloc[-2]
    prev1 = df.iloc[-3]
    prev2 = df.iloc[-4]
    ref_slope = df.iloc[-5]

    atr = curr["atr"]
    if pd.isna(atr) or atr == 0:
        return None

    # Dynamic tolerance so "touching EMA 9" adapts to gold volatility
    touch_buffer = max(1.0, 0.25 * atr)

    # 1. Trend Alignment Check
    bull_trend = (
        curr["ema9"] > curr["ema21"] > curr["ema50"]
        and curr["ema9"] > ref_slope["ema9"]
    )
    bear_trend = (
        curr["ema9"] < curr["ema21"] < curr["ema50"]
        and curr["ema9"] < ref_slope["ema9"]
    )

    # 2. Check BULLISH Setup
    if bull_trend:
        prev_touched_ema9 = any(
            is_resting_candle(c, atr, "bullish")
            and c["low"] <= (c["ema9"] + touch_buffer)
            and c["close"] > c["ema21"]
            for c in [prev1, prev2]
        )

        # Confirmation: candle bounced bullish after EMA 9 catch-up
        if (
            prev_touched_ema9
            and curr["close"] > curr["open"]
            and curr["close"] > curr["ema9"]
            and curr["close"] > prev1["close"]
            and curr["low"] > curr["ema21"]
        ):
            return (
                "🟢 <b>BULLISH CONTINUATION READY (EMA 9 Bounce)</b>",
                "Price rested, caught up with Blue EMA 9, and printed a bullish continuation candle.",
            )

        # Pre-Alert: candle is currently resting and touching Blue EMA 9
        if (
            is_resting_candle(curr, atr, "bullish")
            and curr["low"] <= (curr["ema9"] + touch_buffer)
            and curr["close"] > curr["ema21"]
            and curr["close"] >= (curr["ema9"] - 0.5 * touch_buffer)
        ):
            return (
                "🟡 <b>PRE-ALERT BUY: Candle Resting on Blue EMA 9</b>",
                "Uptrend intact. Price has paused and reached EMA 9—watch for bullish continuation.",
            )

    # 3. Check BEARISH Setup
    if bear_trend:
        prev_touched_ema9 = any(
            is_resting_candle(c, atr, "bearish")
            and c["high"] >= (c["ema9"] - touch_buffer)
            and c["close"] < c["ema21"]
            for c in [prev1, prev2]
        )

        # Confirmation: candle rejected downward after EMA 9 catch-up
        if (
            prev_touched_ema9
            and curr["close"] < curr["open"]
            and curr["close"] < curr["ema9"]
            and curr["close"] < prev1["close"]
            and curr["high"] < curr["ema21"]
        ):
            return (
                "🔴 <b>BEARISH CONTINUATION READY (EMA 9 Bounce)</b>",
                "Price rested, caught up with Blue EMA 9, and printed a bearish continuation candle.",
            )

        # Pre-Alert: candle is currently resting and touching Blue EMA 9
        if (
            is_resting_candle(curr, atr, "bearish")
            and curr["high"] >= (curr["ema9"] - touch_buffer)
            and curr["close"] < curr["ema21"]
            and curr["close"] <= (curr["ema9"] + 0.5 * touch_buffer)
        ):
            return (
                "🟠 <b>PRE-ALERT SELL: Candle Resting on Blue EMA 9</b>",
                "Downtrend intact. Price has paused and reached EMA 9—watch for bearish continuation.",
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
    curr = df.iloc[-2]
    candle_time = curr["datetime"].strftime("%d-%m-%Y %H:%M WIB")

    result = detect_ema9_pullback_signal(df)

    if result or TEST_MODE:
        if result:
            title, detail = result
        else:
            title = "ℹ️ <b>TEST CONNECTION OK (No Setup Yet)</b>"
            detail = "Monitoring XAUUSD 15m for EMA 9 rest & continuation setups."

        msg = (
            f"{title}\n"
            f"{detail}\n\n"
            f"Pair: <b>{SYMBOL} ({INTERVAL})</b>\n"
            f"Close: <b>{curr['close']:.2f}</b>\n"
            f"EMA 9 (Blue): {curr['ema9']:.2f}\n"
            f"EMA 21 (Yellow): {curr['ema21']:.2f}\n"
            f"EMA 50 (Purple): {curr['ema50']:.2f}\n"
            f"Candle: {candle_time}"
        )
        send_telegram(msg)
        print(f"Alert sent: {title}")
    else:
        print(f"No EMA 9 pullback setup ({candle_time}). Close: {curr['close']:.2f}")


if __name__ == "__main__":
    main()
