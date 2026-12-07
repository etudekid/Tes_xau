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

TARGET_MIN_POINTS = 3.0
TARGET_MAX_POINTS = 5.0


def get_xau_data(interval: str = "15min", outputsize: int = 500) -> pd.DataFrame:
    url = "https://api.twelvedata.com/time_series"
    params = {
        "symbol": SYMBOL,
        "interval": interval,
        "outputsize": outputsize,
        "timezone": "Asia/Jakarta",
        "apikey": API_KEY,
    }
    resp = requests.get(url, params=params, timeout=15)
    resp.raise_for_status()
    data = resp.json()

    if "values" not in data:
        raise RuntimeError(f"Failed to fetch {interval} market data: {data}")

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
    candle_minutes = 5 if interval == "5min" else 15
    now_wib = datetime.now(timezone(timedelta(hours=7))).replace(tzinfo=None)
    df = df[df["datetime"] + pd.Timedelta(minutes=candle_minutes) <= now_wib].reset_index(drop=True)

    if len(df) < 55:
        raise RuntimeError(f"Data candle {interval} terlalu sedikit: {len(df)}")

    if interval == "15min":
        print(
            f"Candle M15 tertutup bersih: {len(df)} | Awal: {df['datetime'].iloc[0]} | "
            f"Terakhir: {df['datetime'].iloc[-1]} | WIB: {now_wib.strftime('%H:%M:%S')}"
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
    df["ema9"] = df["close"].ewm(span=9, adjust=False).mean()
    df["ema21"] = df["close"].ewm(span=21, adjust=False).mean()
    df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
    df["psar"] = calculate_psar(df, 0.02, 0.02, 0.2)

    high_low = df["high"] - df["low"]
    high_close = (df["high"] - df["close"].shift()).abs()
    low_close = (df["low"] - df["close"].shift()).abs()
    true_range = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    df["atr"] = true_range.rolling(window=14).mean()
    return df


def check_m5_cleanliness(df_m5: pd.DataFrame | None, direction: str) -> str:
    """Mengecek apakah chart M5 sudah tembus bersih dari kotak konsolidasi atau masih rawan retest."""
    if df_m5 is None or len(df_m5) < 20:
        return "⚠️ <b>Cek M5:</b> Data M5 gagal diambil sementara."

    curr = df_m5.iloc[-1]
    atr5 = curr["atr"]
    if pd.isna(atr5) or atr5 == 0:
        return "⚠️ <b>Cek M5:</b> Data ATR M5 belum cukup."

    # Kotak konsolidasi = 8 candle M5 tutup sebelum candle terakhir (40 menit)
    box_df = df_m5.iloc[-9:-1]
    box_high = box_df["high"].max()
    box_low = box_df["low"].min()

    m5_start = curr["datetime"].strftime("%H:%M")
    m5_end = (curr["datetime"] + pd.Timedelta(minutes=5)).strftime("%H:%M WIB")
    m5_label = f"M5 {m5_start}–{m5_end}"

    candle_range = curr["high"] - curr["low"]
    body = abs(curr["close"] - curr["open"])
    solid_body = (candle_range > 0) and (body >= 0.45 * candle_range) and (body >= 0.35 * atr5)

    dist_ema9 = abs(curr["close"] - curr["ema9"])
    too_far_limit = max(6.0, 1.8 * atr5)

    if direction == "buy":
        is_clean = (
            curr["close"] > box_high
            and curr["close"] > curr["open"]
            and solid_body
            and curr["close"] > curr["ema9"]
            and curr["ema9"] > curr["ema21"]
            and curr["psar"] < curr["close"]
        )
        if is_clean:
            if dist_ema9 > too_far_limit:
                return (
                    f"🛑 <b>Cek M5 ({m5_label}): TERLANJUR JAUH</b>\n"
                    f"Kotak {box_low:.2f}–{box_high:.2f} sudah jebol naik, tapi Close M5 ({curr['close']:.2f}) "
                    f"sudah {dist_ema9:.2f} poin di atas EMA 9 M5 ({curr['ema9']:.2f}). Jangan kejar—tunggu retest."
                )
            return (
                f"✅ <b>Cek M5 ({m5_label}): SUDAH BERSIH (Breakout Buy)</b>\n"
                f"Close M5 solid di {curr['close']:.2f}, mematahkan puncak kotak {box_high:.2f} "
                f"(EMA 9/21 &amp; SAR M5 searah). Ref. SL tipis di bawah {box_low:.2f}."
            )
    else:
        is_clean = (
            curr["close"] < box_low
            and curr["close"] < curr["open"]
            and solid_body
            and curr["close"] < curr["ema9"]
            and curr["ema9"] < curr["ema21"]
            and curr["psar"] > curr["close"]
        )
        if is_clean:
            if dist_ema9 > too_far_limit:
                return (
                    f"🛑 <b>Cek M5 ({m5_label}): TERLANJUR JAUH</b>\n"
                    f"Kotak {box_low:.2f}–{box_high:.2f} sudah jebol turun, tapi Close M5 ({curr['close']:.2f}) "
                    f"sudah {dist_ema9:.2f} poin di bawah EMA 9 M5 ({curr['ema9']:.2f}). Jangan kejar—tunggu retest."
                )
            return (
                f"✅ <b>Cek M5 ({m5_label}): SUDAH BERSIH (Breakout Sell)</b>\n"
                f"Close M5 solid di {curr['close']:.2f}, mematahkan dasar kotak {box_low:.2f} "
                f"(EMA 9/21 &amp; SAR M5 searah). Ref. SL tipis di atas {box_high:.2f}."
            )

    if box_low <= curr["close"] <= box_high:
        reason = (
            f"Close M5 ({curr['close']:.2f}) masih di dalam kotak konsolidasi "
            f"{box_low:.2f}–{box_high:.2f}."
        )
    else:
        reason = (
            f"Close M5 ({curr['close']:.2f}) belum solid melewati kotak {box_low:.2f}–{box_high:.2f} "
            f"atau EMA &amp; SAR M5 belum searah penuh."
        )

    return (
        f"⚠️ <b>Cek M5 ({m5_label}): BELUM BERSIH (Rawan Retest)</b>\n"
        f"{reason} Tahan dulu sampai candle M5 tutup solid."
    )


def check_sr_and_fvg_obstacles(
    df_m15: pd.DataFrame, direction: str, ref_price: float
) -> str:
    """Mengecek jarak Support/Resistance & FVG M15 aktif di depan harga untuk target 3-5 poin."""
    recent = df_m15.iloc[-100:].reset_index(drop=True)
    n = len(recent)
    if n < 10:
        return "⚠️ <b>Cek S/R &amp; FVG:</b> Data riwayat belum cukup."

    sr_levels = []
    fvg_zones = []
    min_fvg_gap = 0.50  # Abaikan celah mikro di bawah 0.5 poin

    # 1. Deteksi Swing High (Resistance) & Swing Low (Support) aktif (5-bar fractal)
    for i in range(2, n - 2):
        after_closes = recent["close"].iloc[i + 1 :]
        if direction == "buy":
            level = recent["high"].iloc[i]
            is_swing_high = level >= recent["high"].iloc[i - 2 : i + 3].max()
            # Aktif jika berada di atas harga sekarang & belum ditembus penutupan candle sesudahnya
            if is_swing_high and level > ref_price and after_closes.max() < level:
                sr_levels.append((level - ref_price, level))
        else:
            level = recent["low"].iloc[i]
            is_swing_low = level <= recent["low"].iloc[i - 2 : i + 3].min()
            if is_swing_low and level < ref_price and after_closes.min() > level:
                sr_levels.append((ref_price - level, level))

    # 2. Deteksi FVG berlawanan yang masih aktif (unmitigated)
    for i in range(2, n):
        after_closes = recent["close"].iloc[i + 1 :]
        if direction == "buy":
            # Bearish FVG (halangan di atas saat Buy): Low[i-2] > High[i]
            fvg_top = recent["low"].iloc[i - 2]
            fvg_bottom = recent["high"].iloc[i]
            if (fvg_top - fvg_bottom) >= min_fvg_gap:
                is_filled = (len(after_closes) > 0) and (after_closes.max() >= fvg_top)
                if not is_filled and fvg_top > ref_price:
                    dist = 0.0 if ref_price >= fvg_bottom else (fvg_bottom - ref_price)
                    fvg_zones.append((dist, fvg_bottom, fvg_top))
        else:
            # Bullish FVG (halangan di bawah saat Sell): High[i-2] < Low[i]
            fvg_bottom = recent["high"].iloc[i - 2]
            fvg_top = recent["low"].iloc[i]
            if (fvg_top - fvg_bottom) >= min_fvg_gap:
                is_filled = (len(after_closes) > 0) and (after_closes.min() <= fvg_bottom)
                if not is_filled and fvg_bottom < ref_price:
                    dist = 0.0 if ref_price <= fvg_top else (ref_price - fvg_top)
                    fvg_zones.append((dist, fvg_bottom, fvg_top))

    sr_label = "Resistance" if direction == "buy" else "Support"
    fvg_label = "Bearish FVG" if direction == "buy" else "Bullish FVG"

    nearest_sr = min(sr_levels, key=lambda x: x[0]) if sr_levels else None
    nearest_fvg = min(fvg_zones, key=lambda x: x[0]) if fvg_zones else None

    details = []
    obstacle_dists = []

    if nearest_sr:
        sr_dist, sr_price = nearest_sr
        obstacle_dists.append(sr_dist)
        details.append(f"• {sr_label}: {sr_price:.2f} (jarak {sr_dist:.2f} poin)")
    else:
        details.append(f"• {sr_label}: Tidak ada halangan dekat")

    if nearest_fvg:
        fvg_dist, fvg_bot, fvg_top = nearest_fvg
        obstacle_dists.append(fvg_dist)
        if fvg_dist == 0.0:
            details.append(f"• {fvg_label}: {fvg_bot:.2f}–{fvg_top:.2f} (SEDANG DI DALAM ZONA)")
        else:
            details.append(f"• {fvg_label}: {fvg_bot:.2f}–{fvg_top:.2f} (jarak {fvg_dist:.2f} poin)")
    else:
        details.append(f"• {fvg_label}: Tidak ada halangan dekat")

    min_dist = min(obstacle_dists) if obstacle_dists else 999.0

    if min_dist < TARGET_MIN_POINTS:
        header = (
            f"🚨 <b>Cek S/R &amp; FVG (Target 3–5 Poin): NABRAK HALANGAN</b>\n"
            f"Ruang gerak cuma {min_dist:.2f} poin (di bawah target 3 poin)—rawan terpental, sebaiknya skip/tunggu tembus."
        )
    elif min_dist <= TARGET_MAX_POINTS:
        header = (
            f"⚠️ <b>Cek S/R &amp; FVG (Target 3–5 Poin): RUANG PAS-PASAN</b>\n"
            f"Jarak ke halangan {min_dist:.2f} poin. Target 3 poin masih muat, tapi wajib TP cepat sebelum menyentuh batas."
        )
    else:
        ruang_txt = f"{min_dist:.2f} poin" if min_dist < 999.0 else "sangat lebar"
        header = (
            f"✅ <b>Cek S/R &amp; FVG (Target 3–5 Poin): JALUR LEGA</b>\n"
            f"Ruang kosong {ruang_txt} di depan harga—aman untuk incar profit 3–5 poin."
        )

    return header + "\n" + "\n".join(details)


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
            "buy",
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
            "sell",
        )

    return None


def detect_squeeze_pre_alert(df: pd.DataFrame):
    """Pre-Alert Awal Tren: 3 EMA menyempit rapat dengan arah siap BUY atau SELL."""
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
        # Hitung kecenderungan arah BUY vs SELL dari EMA, SAR, dan kemiringan EMA 9
        bias_score = 0
        bias_score += 2 if curr["close"] >= curr["ema9"] else -2
        bias_score += 1 if curr["close"] >= curr["ema21"] else -1
        bias_score += 1 if curr["psar"] < curr["close"] else -1
        bias_score += 1 if curr["ema9"] >= prev1["ema9"] else -1

        if bias_score >= 0:
            return (
                "🟡 <b>PRE-ALERT SIAP BUY (3-EMA Merapat)</b>",
                f"Jarak 3 EMA menyempit ({curr_spread:.2f} poin), arah condong menguji breakout ATAS. Siapkan pantauan BUY!",
                "buy",
            )
        return (
            "🟠 <b>PRE-ALERT SIAP SELL (3-EMA Merapat)</b>",
            f"Jarak 3 EMA menyempit ({curr_spread:.2f} poin), arah condong menguji breakout BAWAH. Siapkan pantauan SELL!",
            "sell",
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
                "buy",
            )

        if (
            is_resting_candle(curr, atr, "bullish")
            and curr["low"] <= (curr["ema9"] + touch_buffer)
            and curr["close"] > curr["ema21"]
            and curr["close"] >= (curr["ema9"] - 0.5 * touch_buffer)
        ):
            return (
                "🟡 <b>PRE-ALERT SIAP BUY (Istirahat di EMA 9 Biru)</b>",
                "Tren naik aktif. Harga sedang istirahat menyentuh EMA 9—siapkan pantauan BUY.",
                "buy",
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
                "sell",
            )

        if (
            is_resting_candle(curr, atr, "bearish")
            and curr["high"] >= (curr["ema9"] - touch_buffer)
            and curr["close"] < curr["ema21"]
            and curr["close"] <= (curr["ema9"] + 0.5 * touch_buffer)
        ):
            return (
                "🟠 <b>PRE-ALERT SIAP SELL (Istirahat di EMA 9 Biru)</b>",
                "Tren turun aktif. Harga sedang istirahat menyentuh EMA 9—siapkan pantauan SELL.",
                "sell",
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
    df_m15 = add_indicators(get_xau_data(interval="15min", outputsize=500))
    curr = df_m15.iloc[-1]

    start_str = curr["datetime"].strftime("%d-%m-%Y %H:%M")
    end_str = (curr["datetime"] + pd.Timedelta(minutes=15)).strftime("%H:%M WIB")
    candle_time = f"{start_str}–{end_str}"

    result = (
        detect_squeeze_breakout_signal(df_m15)
        or detect_ema9_pullback_signal(df_m15)
        or detect_squeeze_pre_alert(df_m15)
    )

    sar_status = (
        "Bullish (Di bawah candle)"
        if curr["psar"] < curr["close"]
        else "Bearish (Di atas candle)"
    )

    if result or TEST_MODE:
        if result:
            title, detail, direction = result
        else:
            direction = "buy" if curr["close"] >= curr["ema9"] else "sell"
            arah_label = "BUY" if direction == "buy" else "SELL"
            title = f"ℹ️ <b>TEST OK — Belum Ada Setup (Simulasi Cek {arah_label})</b>"
            detail = "Memantau XAUUSD M15 + Verifikasi M5 + Halangan S/R &amp; FVG."

        # Tarik data M5 hanya saat ada sinyal / test mode agar hemat kuota API
        try:
            df_m5 = add_indicators(get_xau_data(interval="5min", outputsize=120))
            ref_price = df_m5.iloc[-1]["close"]
        except Exception as err:
            print(f"Warning gagal ambil M5: {err}")
            df_m5 = None
            ref_price = curr["close"]

        m5_report = check_m5_cleanliness(df_m5, direction=direction)
        sr_fvg_report = check_sr_and_fvg_obstacles(df_m15, direction=direction, ref_price=ref_price)

        msg = (
            f"{title}\n"
            f"{detail}\n\n"
            f"{m5_report}\n\n"
            f"{sr_fvg_report}\n\n"
            f"Pair: <b>{SYMBOL} ({INTERVAL})</b>\n"
            f"Close M15: <b>{curr['close']:.2f}</b>\n"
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
