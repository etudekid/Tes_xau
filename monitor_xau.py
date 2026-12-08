import json
import os
import random
import re
import string
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests

try:
    import websocket
except Exception:
    websocket = None

API_KEY = os.environ.get("TWELVEDATA_API_KEY", "")
BOT_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
SYMBOL = "XAU/USD"
INTERVAL = "15min"
TEST_MODE = os.environ.get("TEST_MODE", "false").lower() == "true"

TARGET_MIN_POINTS = 3.0
TARGET_MAX_POINTS = 5.0


def _drop_weekend_and_unclosed(df: pd.DataFrame, interval: str) -> pd.DataFrame:
    """Buang candle akhir pekan (Sabtu >= 05:00 s/d Senin < 05:00 WIB) & candle yang belum tutup."""
    bar_minutes = 5 if interval == "5min" else 15
    now_wib = datetime.now(timezone(timedelta(hours=7))).replace(tzinfo=None)

    wd = df["datetime"].dt.weekday
    hr = df["datetime"].dt.hour
    is_weekend = (
        ((wd == 5) & (hr >= 5))
        | (wd == 6)
        | ((wd == 0) & (hr < 5))
    )
    df = df[~is_weekend].copy()
    df = df[df["datetime"] + pd.Timedelta(minutes=bar_minutes) <= now_wib].copy()
    df = (
        df.drop_duplicates(subset=["datetime"])
        .sort_values("datetime")
        .reset_index(drop=True)
    )
    return df


def _tv_pack(func: str, params: list) -> str:
    payload = json.dumps({"m": func, "p": params}, separators=(",", ":"))
    return f"~m~{len(payload)}~m~{payload}"


def _tv_session(prefix: str) -> str:
    return prefix + "".join(random.choices(string.ascii_lowercase, k=12))


def _fetch_tv_direct(interval: str, outputsize: int) -> pd.DataFrame:
    """Tarik data candle langsung dari WebSocket TradingView (FOREXCOM:XAUUSD)."""
    if websocket is None:
        raise RuntimeError("Library websocket-client belum terpasang.")

    tv_tf = "5" if interval == "5min" else "15"
    tv_symbol = "FOREXCOM:XAUUSD"
    last_err = None

    for attempt in range(2):
        ws = None
        try:
            ws = websocket.create_connection(
                "wss://data.tradingview.com/socket.io/websocket",
                timeout=15,
                origin="https://data.tradingview.com",
            )
            chart_session = _tv_session("cs_")
            quote_session = _tv_session("qs_")
            sym_cfg = json.dumps(
                {"symbol": tv_symbol, "adjustment": "splits", "session": "regular"},
                separators=(",", ":"),
            )

            ws.send(_tv_pack("set_auth_token", ["unauthorized_user_token"]))
            ws.send(_tv_pack("chart_create_session", [chart_session, ""]))
            ws.send(_tv_pack("quote_create_session", [quote_session]))
            ws.send(_tv_pack("quote_set_fields", [quote_session, "lp", "ch", "chp"]))
            ws.send(_tv_pack("quote_add_symbols", [quote_session, tv_symbol]))
            ws.send(_tv_pack("quote_fast_symbols", [quote_session, tv_symbol]))
            ws.send(_tv_pack("resolve_symbol", [chart_session, "symbol_1", f"={sym_cfg}"]))
            ws.send(_tv_pack("create_series", [chart_session, "s1", "s1", "symbol_1", tv_tf, outputsize]))

            candles = {}
            completed = False
            deadline = time.time() + 15

            while time.time() < deadline:
                chunk = ws.recv()
                if not chunk:
                    break
                if isinstance(chunk, bytes):
                    chunk = chunk.decode("utf-8", errors="ignore")

                for part in re.split(r"~m~\d+~m~", chunk):
                    if not part:
                        continue
                    if part.startswith("~h~"):
                        ws.send(f"~m~{len(part)}~m~{part}")
                        continue
                    try:
                        msg = json.loads(part)
                    except json.JSONDecodeError:
                        continue

                    m = msg.get("m")
                    if m in ("timescale_update", "du"):
                        p = msg.get("p", [])
                        if len(p) >= 2 and isinstance(p[1], dict):
                            for val in p[1].values():
                                if isinstance(val, dict) and isinstance(val.get("s"), list):
                                    for bar in val["s"]:
                                        v = bar.get("v", [])
                                        if len(v) >= 5:
                                            candles[int(v[0])] = (
                                                float(v[1]),
                                                float(v[2]),
                                                float(v[3]),
                                                float(v[4]),
                                            )
                    elif m == "series_completed":
                        completed = True
                    elif m in ("symbol_error", "critical_error", "protocol_error"):
                        raise RuntimeError(f"TradingView error ({m}): {msg.get('p')}")

                if completed and candles:
                    break

            if not candles:
                raise RuntimeError("TradingView tidak mengirim data candle.")

            rows = []
            for ts in sorted(candles.keys()):
                o, h, l, c = candles[ts]
                dt_wib = (
                    datetime.fromtimestamp(ts, tz=timezone.utc) + timedelta(hours=7)
                ).replace(tzinfo=None)
                rows.append({"datetime": dt_wib, "open": o, "high": h, "low": l, "close": c})

            df = pd.DataFrame(rows)
            df = _drop_weekend_and_unclosed(df, interval)
            if len(df) < 55:
                raise RuntimeError(f"Candle tertutup TradingView terlalu sedikit: {len(df)}")
            return df
        except Exception as exc:
            last_err = exc
            print(f"Percobaan TradingView ke-{attempt + 1} ({interval}) gagal: {exc}")
            if attempt == 0:
                time.sleep(2)
        finally:
            if ws is not None:
                try:
                    ws.close()
                except Exception:
                    pass

    raise RuntimeError(f"Gagal ambil data TradingView: {last_err}")


def _fetch_twelvedata(interval: str, outputsize: int) -> pd.DataFrame:
    """Cadangan otomatis (fallback) ke Twelve Data jika TradingView sedang rewel."""
    if not API_KEY:
        raise RuntimeError("TWELVEDATA_API_KEY kosong, tidak bisa fallback.")

    url = "https://api.twelvedata.com/time_series"
    params = {
        "symbol": "XAU/USD",
        "interval": interval,
        "outputsize": outputsize,
        "timezone": "UTC",
        "apikey": API_KEY,
    }
    resp = requests.get(url, params=params, timeout=15)
    data = resp.json()
    if "values" not in data:
        raise RuntimeError(f"Gagal ambil data Twelve Data ({interval}): {data}")

    df = pd.DataFrame(data["values"])
    df["datetime"] = pd.to_datetime(df["datetime"]) + pd.Timedelta(hours=7)
    for col in ["open", "high", "low", "close"]:
        df[col] = df[col].astype(float)

    df = df[["datetime", "open", "high", "low", "close"]].copy()
    df = _drop_weekend_and_unclosed(df, interval)
    if len(df) < 55:
        raise RuntimeError(f"Candle tertutup Twelve Data terlalu sedikit: {len(df)}")
    return df


def get_xau_data(interval: str = "15min", outputsize: int = 500) -> pd.DataFrame:
    global SYMBOL
    source_tag = "TV:FOREXCOM"

    try:
        df = _fetch_tv_direct(interval=interval, outputsize=outputsize)
    except Exception as tv_err:
        print(f"Pindah ke cadangan Twelve Data ({interval}) karena: {tv_err}")
        df = _fetch_twelvedata(interval=interval, outputsize=outputsize)
        source_tag = "Cadangan: TwelveData"

    if interval == "15min":
        SYMBOL = f"XAU/USD [{source_tag}]"
        now_wib = datetime.now(timezone(timedelta(hours=7))).replace(tzinfo=None)
        print(
            f"Sumber: {source_tag} | Candle M15 tertutup: {len(df)} | "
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

def _nearest_fvg_distances(df: pd.DataFrame):
    """Hitung jarak ke Bearish FVG aktif di atas & Bullish FVG aktif di bawah."""
    sub = df.iloc[-26:]
    highs = sub["high"].tolist()
    lows = sub["low"].tolist()
    closes = sub["close"].tolist()
    curr_close = closes[-1]
    n = len(closes)

    nearest_bear_above = float("inf")
    nearest_bull_below = float("inf")

    for i in range(2, n - 1):
        # Bullish FVG di bawah harga
        if lows[i] > highs[i - 2]:
            zone_bot, zone_top = highs[i - 2], lows[i]
            if all(closes[j] >= zone_bot for j in range(i + 1, n)):
                if curr_close >= zone_top:
                    nearest_bull_below = min(nearest_bull_below, curr_close - zone_top)
                elif zone_bot <= curr_close < zone_top:
                    nearest_bull_below = 0.0

        # Bearish FVG di atas harga
        if highs[i] < lows[i - 2]:
            zone_bot, zone_top = highs[i], lows[i - 2]
            if all(closes[j] <= zone_top for j in range(i + 1, n)):
                if curr_close <= zone_bot:
                    nearest_bear_above = min(nearest_bear_above, zone_bot - curr_close)
                elif zone_bot < curr_close <= zone_top:
                    nearest_bear_above = 0.0

    return nearest_bear_above, nearest_bull_below


def is_sideways_market(df: pd.DataFrame):
    """Filter Anti-Sideways: deteksi pasar datar/mengocok atau terjepit FVG atas-bawah."""
    if len(df) < 30:
        return False, ""

    curr = df.iloc[-1]
    atr = curr["atr"]
    if pd.isna(atr) or atr == 0:
        return False, ""

    recent = df.iloc[-8:]
    prev_8 = df.iloc[-9]

    # 1. Hitung whipsaw (bolak-balik memotong EMA 21)
    sides = [1 if c >= e else -1 for c, e in zip(recent["close"], recent["ema21"])]
    side_flips = sum(1 for i in range(1, len(sides)) if sides[i] != sides[i - 1])
    ema21_touches = sum(
        1 for lo, hi, e in zip(recent["low"], recent["high"], recent["ema21"])
        if lo <= e <= hi
    )
    whipsaw = (side_flips >= 3) or (ema21_touches >= 5)

    # 2. Cek kemiringan EMA 21 & EMA 50 (mendatar = tidak ada tren)
    ema21_move = abs(curr["ema21"] - prev_8["ema21"])
    ema50_move = abs(curr["ema50"] - prev_8["ema50"])
    flat_emas = (ema21_move <= 0.70 * atr) and (ema50_move <= 0.55 * atr)

    # 3. Cek apakah harga terjepit FVG atas dan bawah sekaligus
    pinch_limit = max(4.5, 1.0 * atr)
    bear_above, bull_below = _nearest_fvg_distances(df)
    fvg_pinched = (bear_above <= pinch_limit) and (bull_below <= pinch_limit)

    if fvg_pinched:
        return True, f"Terjepit FVG atas ({bear_above:.2f}) & bawah ({bull_below:.2f})"
    if flat_emas and whipsaw:
        return True, f"EMA datar & whipsaw EMA 21 ({side_flips}x balik, {ema21_touches}/8 sentuh)"
    if side_flips >= 4:
        return True, f"Whipsaw ekstrem ({side_flips}x bolak-balik EMA 21)"

    return False, ""


def detect_squeeze_pre_alert(df: pd.DataFrame):
    """Pre-Alert Awal Tren: 3 EMA menyempit rapat dengan Filter Anti-Sideways."""
    sideways, reason = is_sideways_market(df)
    if sideways:
        print(f"Filter Anti-Sideways aktif (Pre-Alert 3-EMA): {reason}")
        return None

    curr = df.iloc[-1]
    prev1 = df.iloc[-2]

    atr = curr["atr"]
    if pd.isna(atr) or atr == 0:
        return None

    curr_max_ema = max(curr["ema9"], curr["ema21"], curr["ema50"])
    curr_min_ema = min(curr["ema9"], curr["ema21"], curr["ema50"])
    curr_spread = curr_max_ema - curr_min_ema
    ema_mid = (curr_max_ema + curr_min_ema) / 2.0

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
        body = abs(curr["close"] - curr["open"])
        strong_body = body >= (0.50 * atr)
        prev1_body_top = max(prev1["open"], prev1["close"])
        prev1_body_bot = min(prev1["open"], prev1["close"])

        strong_bull = (
            curr["close"] > curr["open"]
            and strong_body
            and curr["close"] > prev1_body_top
        )
        strong_bear = (
            curr["close"] < curr["open"]
            and strong_body
            and curr["close"] < prev1_body_bot
        )

        # Aturan Mutlak 1 & 2: harga di luar seluruh 3 EMA
        if curr["close"] < curr_min_ema and not strong_bull:
            direction = "sell"
        elif curr["close"] > curr_max_ema and not strong_bear:
            direction = "buy"
        else:
            bias_score = 0
            bias_score += 2 if curr["ema9"] >= prev1["ema9"] else -2
            bias_score += 1 if curr["ema9"] >= curr["ema21"] else -1
            bias_score += 1 if curr["close"] >= ema_mid else -1

            if strong_bull and curr["close"] >= ema_mid:
                bias_score += 4
            elif strong_bear and curr["close"] <= ema_mid:
                bias_score -= 4

            if bias_score > 0:
                direction = "buy"
            elif bias_score < 0:
                direction = "sell"
            else:
                direction = "buy" if curr["ema9"] >= prev1["ema9"] else "sell"

        # Jangan bunyi jika harga masih di area tengah/sisi berlawanan kotak 10 candle terakhir
        box = df.iloc[-10:]
        box_high = box["high"].max()
        box_low = box["low"].min()
        box_range = box_high - box_low
        pos_in_box = (curr["close"] - box_low) / box_range if box_range > 0 else 0.5

        if direction == "buy" and pos_in_box < 0.55:
            print(f"Pre-Alert BUY ditahan: harga masih di bawah/tengah kotak ({pos_in_box:.2f})")
            return None
        if direction == "sell" and pos_in_box > 0.45:
            print(f"Pre-Alert SELL ditahan: harga masih di atas/tengah kotak ({pos_in_box:.2f})")
            return None

        # Jangan bunyi jika langsung nabrak FVG di depan kurang dari 3.5 poin
        bear_above, bull_below = _nearest_fvg_distances(df)
        if direction == "buy" and bear_above < 3.5:
            print(f"Pre-Alert BUY ditahan: langsung nabrak Bearish FVG ({bear_above:.2f} poin)")
            return None
        if direction == "sell" and bull_below < 3.5:
            print(f"Pre-Alert SELL ditahan: langsung nabrak Bullish FVG ({bull_below:.2f} poin)")
            return None

        if direction == "buy":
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
    """Strategi Pullback: tangkap awal tren baru, zona siaga EMA 9, & rejection wick hingga EMA 21."""
    sideways, reason = is_sideways_market(df)
    if sideways:
        print(f"Filter Anti-Sideways aktif (Pullback EMA 9): {reason}")
        return None

    curr = df.iloc[-1]
    prev1 = df.iloc[-2]
    prev2 = df.iloc[-3]
    ref_slope = df.iloc[-4]
    prev_ref_slope = df.iloc[-5]

    atr = curr["atr"]
    if pd.isna(atr) or atr == 0:
        return None

    prev1_atr = prev1["atr"] if (not pd.isna(prev1["atr"]) and prev1["atr"] > 0) else atr

    touch_buffer = max(1.0, 0.30 * atr)
    prev1_touch_buffer = max(1.0, 0.30 * prev1_atr)
    near_ema9_limit = max(2.5, 1.1 * atr)

    # Zona siaga hybrid: dinamis 2.0 x ATR, dikunci minimal 5 poin & maksimal 12 poin
    approach_limit = min(12.0, max(5.0, 2.0 * atr))
    prev1_approach_limit = min(12.0, max(5.0, 2.0 * prev1_atr))

    curr_body = abs(curr["close"] - curr["open"])
    prev1_body = abs(prev1["close"] - prev1["open"])

    # Jarak tren minimal EMA 9 vs EMA 50 dibatasi max 3.5 poin agar tidak tercekik ATR besar sesi AS
    min_trend_gap = max(2.2, min(3.5, 0.45 * atr))
    trend_wide_enough = abs(curr["ema9"] - curr["ema50"]) >= min_trend_gap

    # Struktur rapi (9-21-50) ATAU awal tren baru saat EMA 21 & EMA 50 persis bersilangan (<= 1.0 poin)
    bull_ema_ok = (curr["ema9"] > curr["ema21"] > curr["ema50"]) or (
        curr["ema9"] > max(curr["ema21"], curr["ema50"])
        and curr["ema21"] > prev1["ema21"]
        and (curr["ema50"] - curr["ema21"]) <= 1.0
    )
    bear_ema_ok = (curr["ema9"] < curr["ema21"] < curr["ema50"]) or (
        curr["ema9"] < min(curr["ema21"], curr["ema50"])
        and curr["ema21"] < prev1["ema21"]
        and (curr["ema21"] - curr["ema50"]) <= 1.0
    )

    bull_trend = trend_wide_enough and bull_ema_ok and (curr["ema9"] > ref_slope["ema9"])
    bear_trend = trend_wide_enough and bear_ema_ok and (curr["ema9"] < ref_slope["ema9"])

    prev1_min_trend_gap = max(2.2, min(3.5, 0.45 * prev1_atr))
    prev1_trend_wide = abs(prev1["ema9"] - prev1["ema50"]) >= prev1_min_trend_gap
    prev1_bull_ema_ok = (prev1["ema9"] > prev1["ema21"] > prev1["ema50"]) or (
        prev1["ema9"] > max(prev1["ema21"], prev1["ema50"])
        and prev1["ema21"] > prev2["ema21"]
        and (prev1["ema50"] - prev1["ema21"]) <= 1.0
    )
    prev1_bear_ema_ok = (prev1["ema9"] < prev1["ema21"] < prev1["ema50"]) or (
        prev1["ema9"] < min(prev1["ema21"], prev1["ema50"])
        and prev1["ema21"] < prev2["ema21"]
        and (prev1["ema21"] - prev1["ema50"]) <= 1.0
    )

    # ================= BULLISH PULLBACK =================
    if bull_trend:
        prev1_touched_ema9 = (
            prev1["low"] <= (prev1["ema9"] + prev1_touch_buffer)
            and prev1["close"] > prev1["ema21"]
            and ((prev1["close"] <= prev1["open"]) or (prev1_body <= 0.85 * prev1_atr))
        )
        curr_touched_ema9 = (
            curr["low"] <= (curr["ema9"] + touch_buffer)
            and curr["close"] > curr["ema21"]
        )
        curr_starts_near_ema9 = (
            min(curr["open"], curr["low"]) <= (curr["ema9"] + near_ema9_limit)
        )

        # Izinkan sumbu bawah menyolek EMA 21/50 selama badan tetap tutup solid di atas EMA 9 & 21
        if (
            (prev1_touched_ema9 or curr_touched_ema9)
            and curr_starts_near_ema9
            and curr["close"] > curr["open"]
            and curr["close"] > curr["ema9"]
            and curr["close"] > curr["ema21"]
            and curr["close"] > prev1["close"]
            and curr["open"] >= (curr["ema21"] - 0.5 * touch_buffer)
            and curr["low"] >= (min(curr["ema21"], curr["ema50"]) - touch_buffer)
        ):
            return (
                "🟢 <b>BULLISH CONTINUATION READY (EMA 9 Bounce)</b>",
                "Candle pantulan resmi tutup solid dari area EMA 9 biru dan lanjut naik.",
                "buy",
            )

        curr_is_pullback = (curr["close"] <= curr["open"]) or (curr_body <= 0.50 * atr)
        curr_dist_ema9 = curr["close"] - curr["ema9"]
        curr_in_zone = (
            curr_dist_ema9 <= approach_limit
            and curr["close"] > curr["ema21"]
            and curr["close"] >= (curr["ema9"] - 0.5 * touch_buffer)
        )

        prev1_dist_ema9 = prev1["close"] - prev1["ema9"]
        prev1_already_alerted = (
            prev1_trend_wide
            and prev1_bull_ema_ok
            and prev1["ema9"] > prev_ref_slope["ema9"]
            and ((prev1["close"] <= prev1["open"]) or (prev1_body <= 0.50 * prev1_atr))
            and prev1_dist_ema9 <= prev1_approach_limit
            and prev1["close"] > prev1["ema21"]
            and prev1["close"] >= (prev1["ema9"] - 0.5 * prev1_touch_buffer)
        )

        if curr_is_pullback and curr_in_zone and not prev1_already_alerted:
            if curr["low"] <= (curr["ema9"] + touch_buffer):
                return (
                    "🟡 <b>PRE-ALERT SIAP BUY (Sentuh EMA 9 Biru)</b>",
                    "Tren naik aktif. Harga sudah menyentuh EMA 9 biru—siapkan pantauan BUY.",
                    "buy",
                )
            return (
                "🟡 <b>PRE-ALERT SIAP BUY (Mendekati EMA 9 Biru)</b>",
                f"Tren naik aktif. Harga masuk zona siaga ({curr_dist_ema9:.2f} poin di atas EMA 9, batas {approach_limit:.1f} poin)—siapkan analisa &amp; pantau saat menyentuh garis biru.",
                "buy",
            )

    # ================= BEARISH PULLBACK =================
    if bear_trend:
        prev1_touched_ema9 = (
            prev1["high"] >= (prev1["ema9"] - prev1_touch_buffer)
            and prev1["close"] < prev1["ema21"]
            and ((prev1["close"] >= prev1["open"]) or (prev1_body <= 0.85 * prev1_atr))
        )
        curr_touched_ema9 = (
            curr["high"] >= (curr["ema9"] - touch_buffer)
            and curr["close"] < curr["ema21"]
        )
        curr_starts_near_ema9 = (
            max(curr["open"], curr["high"]) >= (curr["ema9"] - near_ema9_limit)
        )

        # Izinkan sumbu atas menyolek EMA 21/50 selama badan tetap tutup solid di bawah EMA 9 & 21
        if (
            (prev1_touched_ema9 or curr_touched_ema9)
            and curr_starts_near_ema9
            and curr["close"] < curr["open"]
            and curr["close"] < curr["ema9"]
            and curr["close"] < curr["ema21"]
            and curr["close"] < prev1["close"]
            and curr["open"] <= (curr["ema21"] + 0.5 * touch_buffer)
            and curr["high"] <= (max(curr["ema21"], curr["ema50"]) + touch_buffer)
        ):
            return (
                "🔴 <b>BEARISH CONTINUATION READY (EMA 9 Bounce)</b>",
                "Candle pantulan resmi tutup solid dari area EMA 9 biru dan lanjut turun.",
                "sell",
            )

        curr_is_pullback = (curr["close"] >= curr["open"]) or (curr_body <= 0.50 * atr)
        curr_dist_ema9 = curr["ema9"] - curr["close"]
        curr_in_zone = (
            curr_dist_ema9 <= approach_limit
            and curr["close"] < curr["ema21"]
            and curr["close"] <= (curr["ema9"] + 0.5 * touch_buffer)
        )

        prev1_dist_ema9 = prev1["ema9"] - prev1["close"]
        prev1_already_alerted = (
            prev1_trend_wide
            and prev1_bear_ema_ok
            and prev1["ema9"] < prev_ref_slope["ema9"]
            and ((prev1["close"] >= prev1["open"]) or (prev1_body <= 0.50 * prev1_atr))
            and prev1_dist_ema9 <= prev1_approach_limit
            and prev1["close"] < prev1["ema21"]
            and prev1["close"] <= (prev1["ema9"] + 0.5 * prev1_touch_buffer)
        )

        if curr_is_pullback and curr_in_zone and not prev1_already_alerted:
            if curr["high"] >= (curr["ema9"] - touch_buffer):
                return (
                    "🟠 <b>PRE-ALERT SIAP SELL (Sentuh EMA 9 Biru)</b>",
                    "Tren turun aktif. Harga sudah menyentuh EMA 9 biru—siapkan pantauan SELL.",
                    "sell",
                )
            return (
                "🟠 <b>PRE-ALERT SIAP SELL (Mendekati EMA 9 Biru)</b>",
                f"Tren turun aktif. Harga masuk zona siaga ({curr_dist_ema9:.2f} poin di bawah EMA 9, batas {approach_limit:.1f} poin)—siapkan analisa &amp; pantau saat menyentuh garis biru.",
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
