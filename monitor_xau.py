# monitor_xau.py — Bot Pantau XAU/USD M5 (Fokus SAR 1–2 + Sideways Lebar/Sempit | Pullback EMA 9 & Flag Nonaktif Sementara)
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
INTERVAL = "5min"
TEST_MODE = os.environ.get("TEST_MODE", "false").lower() == "true"

SIDEWAYS_WINDOW = 10  # Batas 10 candle M5 (50 menit) untuk filter sideways utama & kotak breakout
SIDEWAYS_SHORT_WINDOW = 6  # Deteksi dini kotak datar 6 candle M5 (30 menit) agar tidak telat


# ==================== PENGAMBILAN DATA ====================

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
            if len(df) < 60:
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
    if len(df) < 60:
        raise RuntimeError(f"Candle tertutup Twelve Data terlalu sedikit: {len(df)}")
    return df


def get_xau_data(interval: str = "5min", outputsize: int = 400) -> pd.DataFrame:
    global SYMBOL
    source_tag = "TV:FOREXCOM"

    try:
        df = _fetch_tv_direct(interval=interval, outputsize=outputsize)
    except Exception as tv_err:
        print(f"Pindah ke cadangan Twelve Data ({interval}) karena: {tv_err}")
        df = _fetch_twelvedata(interval=interval, outputsize=outputsize)
        source_tag = "Cadangan: TwelveData"

    SYMBOL = f"XAU/USD [{source_tag}]"
    now_wib = datetime.now(timezone(timedelta(hours=7))).replace(tzinfo=None)
    print(
        f"Sumber: {source_tag} | Candle M5 tertutup: {len(df)} | "
        f"Terakhir: {df['datetime'].iloc[-1]} | WIB: {now_wib.strftime('%H:%M:%S')}"
    )
    return df


# ==================== INDIKATOR ====================

def calculate_psar(df: pd.DataFrame, start: float = 0.02, inc: float = 0.02, max_af: float = 0.20):
    """Parabolic SAR identik 100% dengan rumus resmi TradingView ta.sar(0.02, 0.02, 0.2)."""
    highs = df["high"].tolist()
    lows = df["low"].tolist()
    closes = df["close"].tolist()
    n = len(df)

    psar = [float("nan")] * n
    bull_flags = [True] * n

    if n < 3:
        return pd.Series(psar, index=df.index), pd.Series(bull_flags, index=df.index), float("nan")

    # Inisialisasi persis bar_index == 1 pada TradingView ta.sar
    is_below = closes[1] > closes[0]
    if is_below:
        max_min = highs[1]
        result = lows[0]
    else:
        max_min = lows[1]
        result = highs[0]
    acceleration = start

    for i in range(1, n):
        is_first_trend_bar = (i == 1)

        # 1. Proyeksi SAR SEBELUM clamp (persis TradingView)
        result = result + acceleration * (max_min - result)

        # 2. Cek balik arah (flip) SEBELUM clamp
        if is_below:
            if result > lows[i]:
                is_first_trend_bar = True
                is_below = False
                result = max(highs[i], max_min)
                max_min = lows[i]
                acceleration = start
        else:
            if result < highs[i]:
                is_first_trend_bar = True
                is_below = True
                result = min(lows[i], max_min)
                max_min = highs[i]
                acceleration = start

        # 3. Update EP (max_min) & AF hanya jika bukan bar pertama tren baru
        if not is_first_trend_bar:
            if is_below:
                if highs[i] > max_min:
                    max_min = highs[i]
                    acceleration = min(acceleration + inc, max_af)
            else:
                if lows[i] < max_min:
                    max_min = lows[i]
                    acceleration = min(acceleration + inc, max_af)

        # 4. Clamp terhadap 2 candle sebelumnya DI AKHIR bar (persis TradingView)
        if is_below:
            result = min(result, lows[i - 1])
            if i > 1:
                result = min(result, lows[i - 2])
        else:
            result = max(result, highs[i - 1])
            if i > 1:
                result = max(result, highs[i - 2])

        psar[i] = result
        bull_flags[i] = is_below

    # Level pemicu flip SAR pada candle M5 berjalan berikutnya (persis TradingView)
    next_sar = result + acceleration * (max_min - result)

    return pd.Series(psar, index=df.index), pd.Series(bull_flags, index=df.index), float(next_sar)


def calculate_atr_adx(df: pd.DataFrame, period: int = 14):
    """Hitung ATR(14), ADX(14), +DI(14), dan -DI(14) metode Wilder."""
    highs = df["high"].tolist()
    lows = df["low"].tolist()
    closes = df["close"].tolist()
    n = len(df)

    tr_list = [0.0] * n
    plus_dm = [0.0] * n
    minus_dm = [0.0] * n

    for i in range(1, n):
        tr_list[i] = max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]),
        )
        up_move = highs[i] - highs[i - 1]
        down_move = lows[i - 1] - lows[i]
        plus_dm[i] = up_move if (up_move > down_move and up_move > 0) else 0.0
        minus_dm[i] = down_move if (down_move > up_move and down_move > 0) else 0.0

    tr_s = pd.Series(tr_list, index=df.index)
    pdm_s = pd.Series(plus_dm, index=df.index)
    mdm_s = pd.Series(minus_dm, index=df.index)

    alpha = 1.0 / period
    atr = tr_s.ewm(alpha=alpha, adjust=False).mean()
    smooth_pdm = pdm_s.ewm(alpha=alpha, adjust=False).mean()
    smooth_mdm = mdm_s.ewm(alpha=alpha, adjust=False).mean()

    safe_atr = atr.replace(0, float("nan"))
    plus_di = (100.0 * (smooth_pdm / safe_atr)).fillna(0.0)
    minus_di = (100.0 * (smooth_mdm / safe_atr)).fillna(0.0)
    di_sum = (plus_di + minus_di).replace(0, float("nan"))
    dx = 100.0 * (plus_di - minus_di).abs() / di_sum
    adx = dx.ewm(alpha=alpha, adjust=False).mean().fillna(0.0)

    return atr, adx, plus_di, minus_di


def add_indicators(df: pd.DataFrame):
    df = df.copy()
    df["ema9"] = df["close"].ewm(span=9, adjust=False).mean()
    df["ema21"] = df["close"].ewm(span=21, adjust=False).mean()
    df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
    df["ema100"] = df["close"].ewm(span=100, adjust=False).mean()
    df["atr"], df["adx"], df["plus_di"], df["minus_di"] = calculate_atr_adx(df, period=14)
    df["psar"], df["psar_bull"], next_sar = calculate_psar(df, start=0.02, inc=0.02, max_af=0.20)
    return df, next_sar


# ==================== ANALISIS TREN & TITIK ENTRI OBJEKTIF (BERBASIS DATA) ====================

def determine_market_trend(df: pd.DataFrame) -> tuple[str, str]:
    """
    Tentukan arah tren objektif (BUY / SELL) beserta kekuatannya (Kuat / Moderat / Melemah / Lemah)
    secara independen dari data pasar:
    - Susunan EMA 9/21/50/100 & jarak EMA 9-21
    - Kemiringan EMA 21 (30 menit) & EMA 50 (1 jam)
    - Dominasi +DI/-DI (Wilder) & struktur swing 12 candle
    - Deteksi pelemahan tren: EMA 9 mulai berbalik arah, jarak EMA 9-21 merapat, ADX turun dari puncak,
      atau harga & SAR sudah memotong EMA 9 melawan tren utama.
    Return: (trend_dir: "buy"|"sell", trend_display: str)
    """
    curr = df.iloc[-1]
    n = len(df)

    close_px = float(curr["close"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])
    ema100 = float(curr["ema100"]) if "ema100" in df.columns else ema50
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 1.0
    adx = float(curr["adx"]) if not pd.isna(curr["adx"]) else 0.0
    plus_di = float(curr["plus_di"]) if ("plus_di" in df.columns and not pd.isna(curr["plus_di"])) else 0.0
    minus_di = float(curr["minus_di"]) if ("minus_di" in df.columns and not pd.isna(curr["minus_di"])) else 0.0
    curr_bull = bool(curr["psar_bull"])

    score = 0.0
    ema9_21_gap = abs(ema9 - ema21)

    # 1. Susunan & posisi harga terhadap EMA (maks +-3.0; bobot EMA 9-21 diperkecil saat sudah rapat)
    ema9_21_weight = 0.5 if ema9_21_gap <= max(1.00, 0.35 * atr) else 1.0
    score += ema9_21_weight if ema9 >= ema21 else -ema9_21_weight
    score += 1.0 if ema21 >= ema50 else -1.0
    score += 0.5 if close_px >= ema50 else -0.5
    score += 0.5 if ema50 >= ema100 else -0.5

    # 2. Kemiringan EMA 21 (30 menit) & EMA 50 (1 jam) (maks +-1.5)
    if n >= 7:
        ema21_prev = float(df["ema21"].iloc[-7])
        score += 0.75 if ema21 >= ema21_prev else -0.75
    if n >= 13:
        ema50_prev = float(df["ema50"].iloc[-13])
        score += 0.75 if ema50 >= ema50_prev else -0.75

    # 3. Dominasi directional index +DI vs -DI (maks +-1.5)
    di_diff = plus_di - minus_di
    if abs(di_diff) >= 3.0:
        score += 1.5 if di_diff > 0 else -1.5
    elif di_diff != 0:
        score += 0.75 if di_diff > 0 else -0.75

    # 4. Struktur swing 12 candle terakhir: HH/HL vs LH/LL (maks +-1.0)
    if n >= 12:
        recent6 = df.iloc[-6:]
        prev6 = df.iloc[-12:-6]
        hh = float(recent6["high"].max()) > float(prev6["high"].max())
        hl = float(recent6["low"].min()) > float(prev6["low"].min())
        lh = float(recent6["high"].max()) < float(prev6["high"].max())
        ll = float(recent6["low"].min()) < float(prev6["low"].min())
        if hh and hl:
            score += 1.0
        elif lh and ll:
            score -= 1.0
        else:
            mid12 = (float(df["high"].iloc[-12:].max()) + float(df["low"].iloc[-12:].min())) / 2.0
            score += 0.5 if close_px >= mid12 else -0.5

    trend_dir = "buy" if score >= 0 else "sell"
    dir_text = "BUY" if trend_dir == "buy" else "SELL"

    # 5. Deteksi pelemahan tren jangka pendek (EMA 9 berbalik, jarak EMA 9-21 merapat, ADX turun, SAR lawan)
    weakening_signs = 0

    if n >= 4:
        ema9_prev1 = float(df["ema9"].iloc[-2])
        ema9_prev3 = float(df["ema9"].iloc[-4])
        if trend_dir == "sell":
            ema9_turning = (ema9 > ema9_prev3) or (ema9 > ema9_prev1 and close_px > ema9)
        else:
            ema9_turning = (ema9 < ema9_prev3) or (ema9 < ema9_prev1 and close_px < ema9)
        if ema9_turning:
            weakening_signs += 1

    if n >= 6:
        gaps6 = (df["ema9"].iloc[-6:] - df["ema21"].iloc[-6:]).abs()
        max_gap6 = float(gaps6.max())
        prev_gap1 = float(gaps6.iloc[-2])
        prev_gap3 = float(gaps6.iloc[-4])
        gap_narrowing = (
            (ema9_21_gap <= max(1.20, 0.40 * atr))
            or (max_gap6 > 0 and ema9_21_gap < 0.78 * max_gap6 and ema9_21_gap < prev_gap1)
            or (prev_gap3 > 0 and ema9_21_gap < 0.85 * prev_gap3 and ema9_21_gap < prev_gap1)
        )
        if gap_narrowing:
            weakening_signs += 1

    if n >= 6:
        adx_series6 = df["adx"].iloc[-6:]
        adx_peak6 = float(adx_series6.max())
        adx_prev1 = float(adx_series6.iloc[-2])
        adx_prev3 = float(adx_series6.iloc[-4])
        adx_fading = (
            (adx < adx_prev1 and adx <= adx_peak6 - 0.6)
            or (adx < adx_prev3 - 1.5)
        )
        if adx_fading:
            weakening_signs += 1

    counter_price_sar = (
        (trend_dir == "sell" and close_px > ema9 and curr_bull)
        or (trend_dir == "buy" and close_px < ema9 and (not curr_bull))
    )
    if counter_price_sar:
        weakening_signs += 1

    abs_score = abs(score)
    if abs_score < 2.5:
        strength = "Lemah"
    elif abs_score >= 5.0 and adx >= 20.0:
        if weakening_signs >= 2:
            strength = "Melemah"
        elif weakening_signs == 1:
            strength = "Moderat"
        else:
            strength = "Kuat"
    else:
        strength = "Melemah" if weakening_signs >= 2 else "Moderat"

    return trend_dir, f"<b>{dir_text}</b> ({strength})"


def _empirical_retrace_quantile(df: pd.DataFrame, quantile: float = 0.40) -> float:
    """
    Hitung persentil empiris koreksi (dalam satuan ATR) dari seluruh riwayat candle M5 yang tersedia
    pada pergerakan searah / transisi SAR (murni dari data OHLC historis).
    """
    if len(df) < 30:
        return 0.25

    bulls = df["psar_bull"].tolist()
    opens = df["open"].tolist()
    highs = df["high"].tolist()
    lows = df["low"].tolist()
    closes = df["close"].tolist()
    atrs = df["atr"].tolist()

    ratios = []
    for i in range(15, len(df) - 1):
        bar_atr = atrs[i]
        if pd.isna(bar_atr) or bar_atr <= 0:
            continue
        is_flip = bulls[i] != bulls[i - 1]
        body = abs(closes[i] - opens[i])
        is_impulse = (body >= 0.60 * bar_atr) and (
            (bulls[i] and closes[i] > opens[i]) or ((not bulls[i]) and closes[i] < opens[i])
        )
        if not (is_flip or is_impulse):
            continue

        if bulls[i]:
            retrace = max(0.0, opens[i + 1] - lows[i + 1])
        else:
            retrace = max(0.0, highs[i + 1] - opens[i + 1])
        ratios.append(retrace / bar_atr)

    if len(ratios) < 5:
        return 0.25

    q_val = float(pd.Series(ratios).quantile(quantile))
    return max(0.12, min(0.65, q_val))


def _format_price_zone(low_px: float, high_px: float) -> str:
    lo = min(low_px, high_px)
    hi = max(low_px, high_px)
    if (hi - lo) < 0.15:
        return f"<b>{(lo + hi) / 2.0:.2f}</b>"
    return f"<b>{lo:.2f} – {hi:.2f}</b>"


def _build_ema_wall_note(close_px: float, ema21: float, ema50: float, atr: float, direction: str) -> str:
    """Bangun catatan tahanan EMA 21 / EMA 50 di depan harga (informasional, tidak menahan entri)."""
    max_watch_dist = max(4.50, 1.80 * atr)
    if direction == "buy":
        walls = [(n, v) for n, v in [("EMA 21", ema21), ("EMA 50", ema50)] if v > close_px]
        walls.sort(key=lambda x: x[1])
        if walls and (walls[0][1] - close_px) <= max_watch_dist:
            w_name, w_val = walls[0]
            return f" | tahanan {w_name} di {w_val:.2f}"
        return ""

    walls = [(n, v) for n, v in [("EMA 21", ema21), ("EMA 50", ema50)] if v < close_px]
    walls.sort(key=lambda x: x[1], reverse=True)
    if walls and (close_px - walls[0][1]) <= max_watch_dist:
        w_name, w_val = walls[0]
        return f" | tahanan {w_name} di {w_val:.2f}"
    return ""


def _is_steep_trend(df: pd.DataFrame, direction: str, allow_counter_sar: bool = False) -> bool:
    """
    Deteksi apakah tren searah sinyal sedang SANGAT CURAM sehingga harga berpeluang besar
    langsung memantul di EMA 9 tanpa koreksi lebih dalam ke EMA 21.
    """
    if len(df) < 8:
        return False

    curr = df.iloc[-1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 0.0
    adx = float(curr["adx"]) if not pd.isna(curr["adx"]) else 0.0
    if atr <= 0 or adx < 28.0:
        return False

    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])
    curr_bull = bool(curr["psar_bull"])

    if direction == "buy":
        if not (ema9 > ema21 > ema50 and (curr_bull or allow_counter_sar)):
            return False
        ema9_slope3 = ema9 - float(df["ema9"].iloc[-4])
        ema21_slope5 = ema21 - float(df["ema21"].iloc[-6])
        gap_now = ema9 - ema21
        gap_prev3 = float(df["ema9"].iloc[-4]) - float(df["ema21"].iloc[-4])
    else:
        if not (ema9 < ema21 < ema50 and ((not curr_bull) or allow_counter_sar)):
            return False
        ema9_slope3 = float(df["ema9"].iloc[-4]) - ema9
        ema21_slope5 = float(df["ema21"].iloc[-6]) - ema21
        gap_now = ema21 - ema9
        gap_prev3 = float(df["ema21"].iloc[-4]) - float(df["ema9"].iloc[-4])

    adx_prev3 = float(df["adx"].iloc[-4])
    adx_holding = adx >= (adx_prev3 - 1.0)
    steep_slopes = (ema9_slope3 >= max(1.80, 0.50 * atr)) and (ema21_slope5 >= max(1.80, 0.55 * atr))
    wide_fanning = (gap_now >= max(2.80, 0.85 * atr)) and (gap_prev3 <= 0 or gap_now >= 0.85 * gap_prev3)

    return adx_holding and steep_slopes and wide_fanning


def _build_closed_m15_df(df: pd.DataFrame) -> pd.DataFrame:
    """
    Gabungkan (resample) data candle M5 menjadi candle M15 yang SUDAH RESMI TUTUP.
    Candle M15 yang masih berjalan (misal saat bot cek di menit :05 atau :10) tidak diikutsertakan
    agar posisi FVG M15 tetap stabil dan tidak berubah-ubah.
    """
    if "datetime" not in df.columns or len(df) < 12:
        return pd.DataFrame(columns=["datetime", "open", "high", "low", "close"])

    dt_s = pd.to_datetime(df["datetime"])
    latest_m5_close = dt_s.iloc[-1] + pd.Timedelta(minutes=5)

    tmp = df[["open", "high", "low", "close"]].copy()
    tmp["m15_dt"] = dt_s.dt.floor("15min")

    grouped = (
        tmp.groupby("m15_dt", sort=True)
        .agg(
            open=("open", "first"),
            high=("high", "max"),
            low=("low", "min"),
            close=("close", "last"),
            m5_count=("close", "size"),
        )
        .reset_index()
        .rename(columns={"m15_dt": "datetime"})
    )

    closed_mask = (grouped["datetime"] + pd.Timedelta(minutes=15) <= latest_m5_close) & (
        grouped["m5_count"] >= 2
    )
    m15 = (
        grouped.loc[closed_mask, ["datetime", "open", "high", "low", "close"]]
        .sort_values("datetime")
        .reset_index(drop=True)
    )
    return m15


def _scan_unmitigated_fvg_m15(
    df: pd.DataFrame,
    direction: str,
    atr_m5: float,
    max_m15_bars: int = 32,
) -> list[dict]:
    """
    Pindai FVG (Fair Value Gap) 3-candle pada TF M15 yang masih segar (unmitigated < 50% terisi):
    - SELL -> Bearish FVG M15 (c3.high < c1.low, candle tengah bearish)
    - BUY  -> Bullish FVG M15 (c3.low > c1.high, candle tengah bullish)
    - Mengabaikan celah mini (< max(0.80, 0.25 * ATR M5)) dan celah lintas jeda pasar.
    """
    m15 = _build_closed_m15_df(df)
    if len(m15) < 3 or atr_m5 <= 0:
        return []

    sub_m15 = m15.iloc[-min(len(m15), max_m15_bars + 2) :].reset_index(drop=True)
    m5_dts = pd.to_datetime(df["datetime"])
    m5_highs = df["high"].to_numpy(dtype=float)
    m5_lows = df["low"].to_numpy(dtype=float)

    min_gap = max(0.80, 0.25 * atr_m5)
    results = []

    for i in range(2, len(sub_m15)):
        c1 = sub_m15.iloc[i - 2]
        c2 = sub_m15.iloc[i - 1]
        c3 = sub_m15.iloc[i]

        # Pastikan 3 candle M15 berurutan tanpa jeda tutup pasar
        if (c3["datetime"] - c1["datetime"]) > pd.Timedelta(minutes=35):
            continue

        c3_end = c3["datetime"] + pd.Timedelta(minutes=15)
        subseq_mask = (m5_dts >= c3_end).to_numpy()

        if direction == "sell":
            if not (float(c2["close"]) < float(c2["open"]) and float(c3["high"]) < float(c1["low"])):
                continue
            gap_low = float(c3["high"])
            gap_high = float(c1["low"])
            gap_size = gap_high - gap_low
            if gap_size < min_gap:
                continue

            fvg_mid = (gap_low + gap_high) / 2.0
            eff_edge = gap_low
            if subseq_mask.any():
                max_sub_h = float(m5_highs[subseq_mask].max())
                if max_sub_h >= fvg_mid:
                    continue
                if max_sub_h > gap_low:
                    eff_edge = max_sub_h
                if (gap_high - eff_edge) < min_gap:
                    continue

            results.append(
                {
                    "gap_low": gap_low,
                    "gap_high": gap_high,
                    "eff_edge": eff_edge,
                    "mid": fvg_mid,
                    "fvg_dt": c2["datetime"],
                }
            )
        else:
            if not (float(c2["close"]) > float(c2["open"]) and float(c3["low"]) > float(c1["high"])):
                continue
            gap_low = float(c1["high"])
            gap_high = float(c3["low"])
            gap_size = gap_high - gap_low
            if gap_size < min_gap:
                continue

            fvg_mid = (gap_low + gap_high) / 2.0
            eff_edge = gap_high
            if subseq_mask.any():
                min_sub_l = float(m5_lows[subseq_mask].min())
                if min_sub_l <= fvg_mid:
                    continue
                if min_sub_l < gap_high:
                    eff_edge = min_sub_l
                if (eff_edge - gap_low) < min_gap:
                    continue

            results.append(
                {
                    "gap_low": gap_low,
                    "gap_high": gap_high,
                    "eff_edge": eff_edge,
                    "mid": fvg_mid,
                    "fvg_dt": c2["datetime"],
                }
            )

    return results


def _format_nearest_fvg_m15_text(df: pd.DataFrame, direction: str, atr_m5: float) -> str:
    """Ringkasan 1 baris FVG M15 segar terdekat di arah pullback (khusus tampilan TEST MODE)."""
    if len(df) < 12 or atr_m5 <= 0:
        return "Tidak ada"

    close_px = float(df.iloc[-1]["close"])
    fvgs = _scan_unmitigated_fvg_m15(df, direction=direction, atr_m5=atr_m5)
    if not fvgs:
        return "Tidak ada"

    max_watch = max(12.0, 2.8 * atr_m5)
    candidates = []
    for f in fvgs:
        if direction == "sell":
            if f["mid"] <= close_px:
                continue
            dist = max(0.0, f["eff_edge"] - close_px)
        else:
            if f["mid"] >= close_px:
                continue
            dist = max(0.0, close_px - f["eff_edge"])
        if dist <= max_watch:
            candidates.append((dist, -f["fvg_dt"].value, f))

    if not candidates:
        return "Tidak ada (di sekitar harga)"

    candidates.sort(key=lambda x: (x[0], x[1]))
    best = candidates[0][2]
    return f"<b>{best['gap_low']:.2f} – {best['gap_high']:.2f}</b> (50%: {best['mid']:.2f})"


def _find_stronger_magnet_behind_ema9(
    df: pd.DataFrame,
    direction: str,
    signal_kind: str,
    active_flag=None,
    is_steep: bool = False,
):
    """
    Pindai apakah di belakang EMA 9 M5 (searah koreksi) terdapat area magnet yang lebih kuat
    yang berpotensi membuat harga menembus EMA 9 dulu sebelum berbalik:
    1. FVG M15 segar (unmitigated < 50%, dari candle M15 yang resmi tutup, area bibir masuk s/d 50%)
    2. Klaster struktur SBR/RBS M5 (pivot swing 5-candle dari 35 candle terakhir) atau atap/lantai Flag
    3. EMA 21 / EMA 50 M5 yang berada cukup dekat di belakang EMA 9 (masih dalam jangkauan koreksi & di dalam SAR)

    Return dict {'z_lo', 'z_hi', 'reason', 'inval_text'} atau None jika tidak ada magnet lebih kuat.
    """
    if len(df) < 12:
        return None

    curr = df.iloc[-1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 0.0
    if atr <= 0:
        return None

    close_px = float(curr["close"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])
    psar = float(curr["psar"])

    min_sep = max(0.75, 0.22 * atr)
    safety_pad = max(0.25, 0.06 * atr)

    # Jangkauan wajar magnet di belakang EMA 9
    if is_steep:
        ema21_max_dist = max(3.50, 0.90 * atr)
        struct_max_dist = max(3.50, 0.85 * atr)
        fvg_max_dist = max(3.50, 0.90 * atr)
    else:
        ema21_mult = 1.20 if atr >= 4.50 else 1.10
        ema21_max_dist = max(4.50, ema21_mult * atr)
        struct_max_dist = max(4.20, 1.05 * atr)
        fvg_max_dist = max(4.50, 1.15 * atr)
    ema50_max_dist = max(4.00, 1.00 * atr)

    # Batas pengaman SAR (berlaku jika SAR sudah berada di sisi pelindung sinyal)
    sar_guards = (
        (signal_kind != "sar_prealert")
        and ((direction == "sell" and psar > ema9) or (direction == "buy" and psar < ema9))
    )

    if direction == "sell":
        min_level = ema9 + min_sep
        max_level = ema9 + max(ema21_max_dist, struct_max_dist, fvg_max_dist)
        if sar_guards:
            max_level = min(max_level, psar - safety_pad)
        if max_level <= min_level:
            return None
    else:
        max_level = ema9 - min_sep
        min_level = ema9 - max(ema21_max_dist, struct_max_dist, fvg_max_dist)
        if sar_guards:
            min_level = max(min_level, psar + safety_pad)
        if max_level <= min_level:
            return None

    max_zone_width = max(1.50, min(2.80, 0.50 * atr))

    # --- 1. Cek Magnet FVG M15 Segar (Unmitigated) di belakang EMA 9 ---
    best_fvg = None  # dict: {f_lo, f_hi, gap_low, gap_high, mid}
    fvg_candidates = []
    for fvg in _scan_unmitigated_fvg_m15(df, direction=direction, atr_m5=atr):
        if direction == "sell":
            limit_hi = min(max_level, ema9 + fvg_max_dist)
            starts_behind = min_level <= fvg["eff_edge"] <= limit_hi
            mid_behind = fvg["eff_edge"] < min_level <= fvg["mid"] <= limit_hi
            if not (starts_behind or mid_behind):
                continue
            f_lo = max(min_level, fvg["eff_edge"])
            if f_lo <= close_px:
                continue
            f_hi = min(max_level, fvg["mid"])
            if f_hi < f_lo:
                f_hi = min(max_level, fvg["gap_high"], f_lo + max_zone_width)
            f_hi = min(f_hi, f_lo + max_zone_width)
            dist_ema9 = abs(f_lo - ema9)
            fvg_candidates.append((dist_ema9, -fvg["fvg_dt"].value, f_lo, f_hi, fvg))
        else:
            limit_lo = max(min_level, ema9 - fvg_max_dist)
            starts_behind = limit_lo <= fvg["eff_edge"] <= max_level
            mid_behind = limit_lo <= fvg["mid"] <= max_level < fvg["eff_edge"]
            if not (starts_behind or mid_behind):
                continue
            f_hi = min(max_level, fvg["eff_edge"])
            if f_hi >= close_px:
                continue
            f_lo = max(min_level, fvg["mid"])
            if f_lo > f_hi:
                f_lo = max(min_level, fvg["gap_low"], f_hi - max_zone_width)
            f_lo = max(f_lo, f_hi - max_zone_width)
            dist_ema9 = abs(ema9 - f_hi)
            fvg_candidates.append((dist_ema9, -fvg["fvg_dt"].value, f_lo, f_hi, fvg))

    if fvg_candidates:
        fvg_candidates.sort(key=lambda x: (x[0], x[1]))
        _, _, f_lo, f_hi, fvg_obj = fvg_candidates[0]
        best_fvg = {
            "f_lo": min(f_lo, f_hi),
            "f_hi": max(f_lo, f_hi),
            "gap_low": fvg_obj["gap_low"],
            "gap_high": fvg_obj["gap_high"],
            "mid": fvg_obj["mid"],
        }

    # --- 2. Cek Magnet Struktur Horizontal M5 (SBR / RBS / Swing 5-bar / Batas Flag) ---
    hist_start = max(0, len(df) - 36)
    hist_end = max(hist_start, len(df) - 2)
    hist = df.iloc[hist_start:hist_end]
    h_vals = hist["high"].tolist()
    l_vals = hist["low"].tolist()

    struct_points = []  # (price, weight, tag)
    last_hi_k = -10
    last_lo_k = -10
    if len(hist) >= 5:
        for k in range(2, len(hist) - 2):
            win_hi = max(h_vals[k - 2 : k + 3])
            win_lo = min(l_vals[k - 2 : k + 3])
            is_piv_hi = (
                h_vals[k] == win_hi
                and h_vals[k] > min(h_vals[k - 2], h_vals[k - 1])
                and h_vals[k] > min(h_vals[k + 1], h_vals[k + 2])
                and (k - last_hi_k) >= 3
            )
            is_piv_lo = (
                l_vals[k] == win_lo
                and l_vals[k] < max(l_vals[k - 2], l_vals[k - 1])
                and l_vals[k] < max(l_vals[k + 1], l_vals[k + 2])
                and (k - last_lo_k) >= 3
            )

            if is_piv_hi:
                last_hi_k = k
            if is_piv_lo:
                last_lo_k = k

            if direction == "sell":
                if is_piv_lo and min_level <= l_vals[k] <= min(max_level, ema9 + struct_max_dist) and l_vals[k] > close_px:
                    struct_points.append((float(l_vals[k]), 2, "SBR"))
                if is_piv_hi and min_level <= h_vals[k] <= min(max_level, ema9 + struct_max_dist):
                    struct_points.append((float(h_vals[k]), 1, "resistance"))
            else:
                if is_piv_hi and max(min_level, ema9 - struct_max_dist) <= h_vals[k] <= max_level and h_vals[k] < close_px:
                    struct_points.append((float(h_vals[k]), 2, "RBS"))
                if is_piv_lo and max(min_level, ema9 - struct_max_dist) <= l_vals[k] <= max_level:
                    struct_points.append((float(l_vals[k]), 1, "support"))

    if active_flag is not None and active_flag[0] == direction:
        _, f_high, f_low, _ = active_flag
        if direction == "sell" and min_level <= f_high <= min(max_level, ema9 + struct_max_dist):
            struct_points.append((float(f_high), 2, "atap Flag/SBR"))
        elif direction == "buy" and max(min_level, ema9 - struct_max_dist) <= f_low <= max_level:
            struct_points.append((float(f_low), 2, "lantai Flag/RBS"))

    best_struct = None  # (level, weight, tag)
    if struct_points:
        tol = max(0.60, 0.25 * atr)
        struct_points.sort(key=lambda x: x[0])
        clusters = []
        for px, w, tag in struct_points:
            if clusters and (px - clusters[-1]["max_px"]) <= tol:
                clusters[-1]["items"].append((px, w, tag))
                clusters[-1]["max_px"] = px
            else:
                clusters.append({"items": [(px, w, tag)], "max_px": px})

        valid_clusters = []
        for cl in clusters:
            total_w = sum(it[1] for it in cl["items"])
            if total_w < 2:
                continue
            avg_px = sum(it[0] * it[1] for it in cl["items"]) / total_w
            tags = [it[2] for it in cl["items"]]
            if "atap Flag/SBR" in tags:
                lbl = "atap Flag/SBR"
            elif "lantai Flag/RBS" in tags:
                lbl = "lantai Flag/RBS"
            elif "SBR" in tags:
                lbl = "SBR"
            elif "RBS" in tags:
                lbl = "RBS"
            else:
                lbl = "resistance" if direction == "sell" else "support"
            dist_from_ema9 = abs(avg_px - ema9)
            valid_clusters.append((total_w, -dist_from_ema9, avg_px, lbl))

        if valid_clusters:
            valid_clusters.sort(reverse=True)
            best_w, _, best_px, best_lbl = valid_clusters[0]
            best_struct = (best_px, best_w, best_lbl)

    # --- 3. Cek Magnet EMA 21 / EMA 50 M5 di belakang EMA 9 ---
    best_ema = None  # (level, name)
    if direction == "sell":
        if min_level <= ema21 <= min(max_level, ema9 + ema21_max_dist):
            best_ema = (ema21, "EMA 21")
        elif min_level <= ema50 <= min(max_level, ema9 + ema50_max_dist):
            best_ema = (ema50, "EMA 50")
    else:
        if max(min_level, ema9 - ema21_max_dist) <= ema21 <= max_level:
            best_ema = (ema21, "EMA 21")
        elif max(min_level, ema9 - ema50_max_dist) <= ema50 <= max_level:
            best_ema = (ema50, "EMA 50")

    if best_fvg is None and best_struct is None and best_ema is None:
        return None

    # --- 4. Hitung Zona Area 2 (Magnet Kuat) yang presisi & tidak terlalu lebar ---
    zone_pad = max(0.45, min(1.40, 0.30 * atr))
    struct_band = max(0.35, min(0.85, 0.18 * atr))

    if direction == "sell":
        if best_fvg is not None:
            f_lo = best_fvg["f_lo"]
            f_hi = best_fvg["f_hi"]
            fvg_range = f"{best_fvg['gap_low']:.2f}–{best_fvg['gap_high']:.2f}"
            if best_ema is not None:
                e_px, e_name = best_ema
                if e_px >= f_lo:
                    z_lo = f_lo
                    z_hi = min(max_level, max(f_hi, min(e_px, f_lo + max_zone_width)))
                else:
                    z_lo = max(min_level, e_px)
                    z_hi = min(max_level, max(f_hi, f_lo), z_lo + max_zone_width)
                reason = f"rawan tembus EMA 9 menuju FVG M15 {fvg_range} &amp; arah {e_name} {e_px:.2f}"
            elif best_struct is not None:
                s_px, _, s_lbl = best_struct
                z_lo = max(min_level, min(f_lo, s_px))
                z_hi = min(max_level, max(f_hi, s_px), z_lo + max_zone_width)
                reason = f"rawan tembus EMA 9 menuju FVG M15 {fvg_range} &amp; {s_lbl} {s_px:.2f}"
            else:
                z_lo, z_hi = f_lo, f_hi
                reason = f"rawan tembus EMA 9 menuju FVG M15 {fvg_range} (bibir–50%)"
        elif best_struct is not None and best_ema is not None:
            s_px, _, s_lbl = best_struct
            e_px, e_name = best_ema
            if e_px >= s_px:
                z_lo = max(min_level, s_px)
                z_hi = min(max_level, e_px, z_lo + max_zone_width)
                reason = f"rawan tembus EMA 9 menuju {s_lbl} {s_px:.2f} &amp; arah {e_name} {e_px:.2f}"
            else:
                z_lo = max(min_level, e_px)
                z_hi = min(max_level, s_px, z_lo + max_zone_width)
                reason = f"rawan tembus EMA 9 menuju {e_name} {e_px:.2f} &amp; {s_lbl} {s_px:.2f}"
        elif best_ema is not None:
            e_px, e_name = best_ema
            z_lo = max(min_level, e_px - zone_pad)
            z_hi = min(max_level, e_px + (0.25 * zone_pad))
            reason = f"rawan tembus EMA 9 menuju magnet {e_name} {e_px:.2f}"
        else:
            s_px, _, s_lbl = best_struct
            z_lo = max(min_level, s_px - (0.35 * struct_band))
            z_hi = min(max_level, s_px + struct_band)
            reason = f"rawan tembus EMA 9 menuju magnet {s_lbl} {s_px:.2f}"

        inval_text = f" | batal &gt; SAR {psar:.2f}" if sar_guards else ""
    else:
        if best_fvg is not None:
            f_lo = best_fvg["f_lo"]
            f_hi = best_fvg["f_hi"]
            fvg_range = f"{best_fvg['gap_low']:.2f}–{best_fvg['gap_high']:.2f}"
            if best_ema is not None:
                e_px, e_name = best_ema
                if e_px <= f_hi:
                    z_hi = f_hi
                    z_lo = max(min_level, min(f_lo, max(e_px, f_hi - max_zone_width)))
                else:
                    z_hi = min(max_level, e_px)
                    z_lo = max(min_level, min(f_lo, f_hi), z_hi - max_zone_width)
                reason = f"rawan tembus EMA 9 menuju FVG M15 {fvg_range} &amp; arah {e_name} {e_px:.2f}"
            elif best_struct is not None:
                s_px, _, s_lbl = best_struct
                z_hi = min(max_level, max(f_hi, s_px))
                z_lo = max(min_level, min(f_lo, s_px), z_hi - max_zone_width)
                reason = f"rawan tembus EMA 9 menuju FVG M15 {fvg_range} &amp; {s_lbl} {s_px:.2f}"
            else:
                z_lo, z_hi = f_lo, f_hi
                reason = f"rawan tembus EMA 9 menuju FVG M15 {fvg_range} (bibir–50%)"
        elif best_struct is not None and best_ema is not None:
            s_px, _, s_lbl = best_struct
            e_px, e_name = best_ema
            if e_px <= s_px:
                z_hi = min(max_level, s_px)
                z_lo = max(min_level, e_px, z_hi - max_zone_width)
                reason = f"rawan tembus EMA 9 menuju {s_lbl} {s_px:.2f} &amp; arah {e_name} {e_px:.2f}"
            else:
                z_hi = min(max_level, e_px)
                z_lo = max(min_level, s_px, z_hi - max_zone_width)
                reason = f"rawan tembus EMA 9 menuju {e_name} {e_px:.2f} &amp; {s_lbl} {s_px:.2f}"
        elif best_ema is not None:
            e_px, e_name = best_ema
            z_hi = min(max_level, e_px + zone_pad)
            z_lo = max(min_level, e_px - (0.25 * zone_pad))
            reason = f"rawan tembus EMA 9 menuju magnet {e_name} {e_px:.2f}"
        else:
            s_px, _, s_lbl = best_struct
            z_hi = min(max_level, s_px + (0.35 * struct_band))
            z_lo = max(min_level, s_px - struct_band)
            reason = f"rawan tembus EMA 9 menuju magnet {s_lbl} {s_px:.2f}"

        inval_text = f" | batal &lt; SAR {psar:.2f}" if sar_guards else ""

    if z_lo > z_hi:
        z_lo, z_hi = min(z_lo, z_hi), max(z_lo, z_hi)

    return {
        "z_lo": z_lo,
        "z_hi": z_hi,
        "reason": reason,
        "inval_text": inval_text,
    }


def _format_entry_output(
    area1_zone: str,
    area1_note: str,
    magnet: dict | None,
) -> str:
    """Format 1 area jika tidak ada magnet lebih kuat, atau 2 area jika magnet kuat terdeteksi."""
    if magnet is None:
        return f"{area1_zone} ({area1_note})"

    area2_zone = _format_price_zone(magnet["z_lo"], magnet["z_hi"])
    return (
        f"\n• Area 1 (EMA 9): {area1_zone} ({area1_note})\n"
        f"• Area 2 (Magnet Kuat): {area2_zone} ({magnet['reason']}{magnet['inval_text']})"
    )


def calculate_data_driven_entry(
    df: pd.DataFrame,
    signal_direction: str,
    signal_kind: str,
    next_sar: float,
    sw_info: dict,
    trend_dir: str,
    active_flag=None,
) -> str:
    """
    Tentukan titik / zona entri secara objektif dari data OHLC, struktur kotak, volatilitas ATR,
    persentil koreksi empiris historis, keseimbangan body candle, posisi EMA 9/21/50,
    deteksi tren sangat curam, serta pemindaian magnet lebih kuat di belakang EMA 9.

    Prinsip utama:
    - Pasar AKTIF (tidak sideways):
      * Selalu berikan angka zona entri dekat EMA 9 (tanpa memaksa tunggu tembus EMA 21/50).
      * Jika tren sedang SANGAT CURAM, beri keterangan eksplisit bahwa tren sangat curam sehingga
        bisa langsung ambil di EMA 9.
      * Jika terdeteksi magnet yang lebih kuat di belakang EMA 9 (FVG M15 segar, SBR/RBS, atau EMA 21/50 dalam
        jangkauan wajar & di dalam SAR), tampilkan 2 area (Area 1 EMA 9 & Area 2 Magnet Kuat).
        Jika tidak ada magnet lebih kuat, tampilkan 1 area saja.
    - Syarat "Tunggu breakout" hanya dipakai ketika pasar benar-benar berstatus SIDEWAYS.

    signal_kind: "sar_flip" | "sar_flip_dot1" | "sar_prealert" | "flag_prealert" | "flag_breakout" | "ema9_pullback_prealert" | "ema9_pullback_confirm"
    """
    curr = df.iloc[-1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 1.0
    close_px = float(curr["close"])
    open_px = float(curr["open"])
    high_px = float(curr["high"])
    low_px = float(curr["low"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])
    psar = float(curr["psar"])

    sideways = bool(sw_info["curr_sideways"])
    sideways_wide = bool(sideways and sw_info.get("is_wide", False))
    box_low = float(sw_info["box_low"])
    box_high = float(sw_info["box_high"])
    bo_margin = max(0.80, 0.30 * atr)
    aligned_trend = (signal_direction == trend_dir)
    wall_note = ""
    if sideways_wide and signal_kind in ("sar_prealert", "sar_flip", "sar_flip_dot1"):
        wall_note = (
            f" | sideways lebar — waspada atap {box_high:.2f}"
            if signal_direction == "buy"
            else f" | sideways lebar — waspada lantai {box_low:.2f}"
        )

    # 0. Syarat "Tunggu breakout" HANYA keluar saat SIDEWAYS SEMPIT (sideways lebar tetap beri zona entri SAR)
    if sideways and not (sideways_wide and signal_kind in ("sar_prealert", "sar_flip", "sar_flip_dot1")):
        bo_margin_2c = max(0.60, 0.22 * atr)
        box_label = "kotak terkunci" if sw_info.get("box_locked") else "kotak sideways 10 candle"

        if signal_kind == "sideways_breakout_prealert":
            if signal_direction == "buy":
                bo_1c = box_high + bo_margin
                bo_2c = box_high + bo_margin_2c
                if close_px <= box_high:
                    dist_pts = box_high - close_px
                    return (
                        f"Siap breakout &gt; <b>{bo_1c:.2f}</b> "
                        f"(jarak {dist_pts:.2f} poin ke atap {box_label} {box_low:.2f}–{box_high:.2f})"
                    )
                over_pts = close_px - box_high
                return (
                    f"Siap konfirmasi candle ke-2 &gt; <b>{bo_2c:.2f}</b> "
                    f"(sudah +{over_pts:.2f} poin di atas atap {box_label} {box_low:.2f}–{box_high:.2f})"
                )

            bo_1c = box_low - bo_margin
            bo_2c = box_low - bo_margin_2c
            if close_px >= box_low:
                dist_pts = close_px - box_low
                return (
                    f"Siap breakout &lt; <b>{bo_1c:.2f}</b> "
                    f"(jarak {dist_pts:.2f} poin ke lantai {box_label} {box_low:.2f}–{box_high:.2f})"
                )
            over_pts = box_low - close_px
            return (
                f"Siap konfirmasi candle ke-2 &lt; <b>{bo_2c:.2f}</b> "
                f"(sudah -{over_pts:.2f} poin di bawah lantai {box_label} {box_low:.2f}–{box_high:.2f})"
            )

        if signal_kind == "sar_prealert":
            if signal_direction == "buy":
                safe_lvl = max(next_sar, box_high + bo_margin)
                return (
                    f"Tunggu breakout &gt; <b>{safe_lvl:.2f}</b> "
                    f"(keluar {box_label} {box_low:.2f}–{box_high:.2f} &amp; flip SAR di {next_sar:.2f})"
                )
            safe_lvl = min(next_sar, box_low - bo_margin)
            return (
                f"Tunggu breakout &lt; <b>{safe_lvl:.2f}</b> "
                f"(keluar {box_label} {box_low:.2f}–{box_high:.2f} &amp; flip SAR di {next_sar:.2f})"
            )

        if signal_direction == "buy":
            if close_px > box_high:
                confirm_lvl = box_high + bo_margin_2c
                return (
                    f"Tunggu konfirmasi candle ke-2 tutup &gt; <b>{confirm_lvl:.2f}</b> "
                    f"(keluar {box_label} {box_low:.2f}–{box_high:.2f})"
                )
            bo_lvl = box_high + bo_margin
            return (
                f"Tunggu breakout &gt; <b>{bo_lvl:.2f}</b> "
                f"(keluar {box_label} {box_low:.2f}–{box_high:.2f})"
            )

        if close_px < box_low:
            confirm_lvl = box_low - bo_margin_2c
            return (
                f"Tunggu konfirmasi candle ke-2 tutup &lt; <b>{confirm_lvl:.2f}</b> "
                f"(keluar {box_label} {box_low:.2f}–{box_high:.2f})"
            )
        bo_lvl = box_low - bo_margin
        return (
            f"Tunggu breakout &lt; <b>{bo_lvl:.2f}</b> "
            f"(keluar {box_label} {box_low:.2f}–{box_high:.2f})"
        )

    # Pasar AKTIF: cek tren sangat curam & magnet lebih kuat di belakang EMA 9
    is_pullback_sig = signal_kind in ("ema9_pullback_prealert", "ema9_pullback_confirm")
    is_steep = aligned_trend and _is_steep_trend(df, signal_direction, allow_counter_sar=is_pullback_sig)
    magnet = _find_stronger_magnet_behind_ema9(
        df=df,
        direction=signal_direction,
        signal_kind=signal_kind,
        active_flag=active_flag,
        is_steep=is_steep,
    )

    # 0b. PULLBACK EMA 9 SEARAH TREN (Tahap 1: Pre-Alert Sentuh EMA 9 | Tahap 2: Konfirmasi Pantulan EMA 9)
    if is_pullback_sig:
        band = max(0.55, min(1.30, 0.28 * atr))
        confirm_span = max(0.90, min(2.00, 0.55 * atr))
        ema21_pad = max(0.30, 0.10 * atr)

        if signal_direction == "buy":
            safe_floor = ema21 + ema21_pad
            if signal_kind == "ema9_pullback_prealert":
                if close_px >= ema9:
                    z_lo = max(safe_floor, ema9)
                    z_hi = min(close_px, z_lo + band)
                else:
                    z_lo = max(safe_floor, close_px)
                    z_hi = max(z_lo, min(ema9, z_lo + band))
                if is_steep:
                    note = f"tren sangat curam — pantau pantulan langsung di EMA 9{wall_note}"
                elif magnet is not None:
                    note = f"opsi cepat pantau pantulan di EMA 9{wall_note}"
                else:
                    note = f"siap pantau pantulan di EMA 9, batal tutup &lt; EMA 21 ({ema21:.2f}){wall_note}"
                return _format_entry_output(_format_price_zone(z_lo, z_hi), note, magnet)

            # ema9_pullback_confirm BUY
            dist_ema9 = max(0.0, close_px - ema9)
            if dist_ema9 <= 0.65 * atr:
                z_lo = max(safe_floor, ema9, close_px - confirm_span)
                z_hi = close_px
                if is_steep:
                    note = f"tren sangat curam — pantulan EMA 9 terkonfirmasi, bisa langsung masuk{wall_note}"
                elif magnet is not None:
                    note = f"opsi cepat / area sekarang pantulan EMA 9{wall_note}"
                else:
                    note = f"area sekarang / pantulan EMA 9 terkonfirmasi{wall_note}"
            else:
                z_lo = max(safe_floor, ema9)
                z_hi = min(close_px, z_lo + band)
                if is_steep:
                    note = f"tren sangat curam — bisa langsung di EMA 9{wall_note}"
                elif magnet is not None:
                    note = f"opsi cepat dekat EMA 9{wall_note}"
                else:
                    note = f"limit pullback dekat EMA 9 (pantulan terkonfirmasi){wall_note}"
            return _format_entry_output(_format_price_zone(z_lo, z_hi), note, magnet)

        # signal_direction == "sell"
        safe_ceil = ema21 - ema21_pad
        if signal_kind == "ema9_pullback_prealert":
            if close_px <= ema9:
                z_hi = min(safe_ceil, ema9)
                z_lo = max(close_px, z_hi - band)
            else:
                z_hi = min(safe_ceil, close_px)
                z_lo = min(z_hi, max(ema9, z_hi - band))
            if is_steep:
                note = f"tren sangat curam — pantau pantulan langsung di EMA 9{wall_note}"
            elif magnet is not None:
                note = f"opsi cepat pantau pantulan di EMA 9{wall_note}"
            else:
                note = f"siap pantau pantulan di EMA 9, batal tutup &gt; EMA 21 ({ema21:.2f}){wall_note}"
            return _format_entry_output(_format_price_zone(z_lo, z_hi), note, magnet)

        # ema9_pullback_confirm SELL
        dist_ema9 = max(0.0, ema9 - close_px)
        if dist_ema9 <= 0.65 * atr:
            z_lo = close_px
            z_hi = min(safe_ceil, ema9, close_px + confirm_span)
            if is_steep:
                note = f"tren sangat curam — pantulan EMA 9 terkonfirmasi, bisa langsung masuk{wall_note}"
            elif magnet is not None:
                note = f"opsi cepat / area sekarang pantulan EMA 9{wall_note}"
            else:
                note = f"area sekarang / pantulan EMA 9 terkonfirmasi{wall_note}"
        else:
            z_hi = min(safe_ceil, ema9)
            z_lo = max(close_px, z_hi - band)
            if is_steep:
                note = f"tren sangat curam — bisa langsung di EMA 9{wall_note}"
            elif magnet is not None:
                note = f"opsi cepat dekat EMA 9{wall_note}"
            else:
                note = f"limit pullback dekat EMA 9 (pantulan terkonfirmasi){wall_note}"
        return _format_entry_output(_format_price_zone(z_lo, z_hi), note, magnet)

    # 1. PRE-ALERT STRUKTUR ISTIRAHAT (Bull/Bear Flag M5)
    if signal_kind == "flag_prealert" and active_flag is not None:
        _, base_high, base_low, _ = active_flag
        band = max(0.60, min(1.50, 0.30 * atr))
        safety_pad = max(0.20, 0.05 * atr)

        if signal_direction == "buy":
            floor_safe = max(base_low, psar) + safety_pad
            if close_px >= ema9:
                z_lo = max(ema9, floor_safe)
                z_hi = min(close_px, z_lo + band)
                if z_lo > z_hi:
                    z_lo = max(floor_safe, close_px - band)
                    z_hi = close_px
                is_now = (close_px - ema9) <= (0.35 * atr)
            else:
                z_lo = max(close_px, floor_safe)
                z_hi = min(ema9, base_high - safety_pad)
                if z_lo > z_hi:
                    z_lo, z_hi = min(z_lo, z_hi), max(z_lo, z_hi)
                is_now = True

            if is_steep:
                mode_label = "tren sangat curam — bisa langsung di EMA 9"
            elif magnet is not None:
                mode_label = "opsi cepat dekat EMA 9"
            else:
                mode_label = "area sekarang / pullback EMA 9" if is_now else "limit pullback dekat EMA 9"
            batal_part = "" if magnet is not None else f", batal jika jebol {base_low:.2f}"
            return _format_entry_output(_format_price_zone(z_lo, z_hi), f"{mode_label}{batal_part}{wall_note}", magnet)

        # signal_direction == "sell" (Bear Flag)
        ceil_safe = min(base_high, psar) - safety_pad
        if close_px <= ema9:
            z_hi = min(ema9, ceil_safe)
            z_lo = max(close_px, z_hi - band)
            if z_lo > z_hi:
                z_lo = close_px
                z_hi = min(ceil_safe, close_px + band)
            is_now = (ema9 - close_px) <= (0.35 * atr)
        else:
            z_lo = max(ema9, base_low + safety_pad)
            z_hi = min(close_px, ceil_safe)
            if z_lo > z_hi:
                z_lo, z_hi = min(z_lo, z_hi), max(z_lo, z_hi)
            is_now = True

        if is_steep:
            mode_label = "tren sangat curam — bisa langsung di EMA 9"
        elif magnet is not None:
            mode_label = "opsi cepat dekat EMA 9"
        else:
            mode_label = "area sekarang / pullback EMA 9" if is_now else "limit pullback dekat EMA 9"
        batal_part = "" if magnet is not None else f", batal jika tembus {base_high:.2f}"
        return _format_entry_output(_format_price_zone(z_lo, z_hi), f"{mode_label}{batal_part}{wall_note}", magnet)

    # 2. BREAKOUT LANJUT (Bull/Bear Flag sudah tembus kotak)
    if signal_kind == "flag_breakout":
        prev_flag = _check_flag_setup(df.iloc[:-1])
        if prev_flag is not None:
            _, base_high, base_low, _ = prev_flag
            retest_pad = max(0.25, 0.15 * atr)
            steep_prefix = "tren sangat curam — " if is_steep else ""
            if signal_direction == "buy":
                dist_box = close_px - base_high
                dist_ema9 = max(0.0, close_px - ema9)
                if dist_box <= 0.40 * atr and dist_ema9 <= 0.85 * atr:
                    lo = max(ema9, base_high) if base_high <= close_px else max(ema9, close_px - retest_pad)
                    note = f"{steep_prefix}bisa langsung di EMA 9 / area sekarang{wall_note}" if is_steep else f"area sekarang / retest dekat EMA 9{wall_note}"
                    return _format_entry_output(_format_price_zone(lo, close_px), note, magnet)
                if dist_ema9 > 1.00 * atr and ema9 < base_high:
                    anchor_lo = max(ema9, close_px - 1.15 * atr)
                    note = f"{steep_prefix}pullback ke EMA 9 / retest {base_high:.2f}, jangan kejar atas{wall_note}"
                    return _format_entry_output(_format_price_zone(anchor_lo, base_high), note, magnet)
                note = f"{steep_prefix}retest batas {base_high:.2f} / EMA 9{wall_note}"
                return _format_entry_output(_format_price_zone(base_high, base_high + retest_pad), note, magnet)

            dist_box = base_low - close_px
            dist_ema9 = max(0.0, ema9 - close_px)
            if dist_box <= 0.40 * atr and dist_ema9 <= 0.85 * atr:
                hi = min(ema9, base_low) if base_low >= close_px else min(ema9, close_px + retest_pad)
                note = f"{steep_prefix}bisa langsung di EMA 9 / area sekarang{wall_note}" if is_steep else f"area sekarang / retest dekat EMA 9{wall_note}"
                return _format_entry_output(_format_price_zone(close_px, hi), note, magnet)
            if dist_ema9 > 1.00 * atr and ema9 > base_low:
                anchor_hi = min(ema9, close_px + 1.15 * atr)
                note = f"{steep_prefix}pullback ke EMA 9 / retest {base_low:.2f}, jangan kejar bawah{wall_note}"
                return _format_entry_output(_format_price_zone(base_low, anchor_hi), note, magnet)
            note = f"{steep_prefix}retest batas {base_low:.2f} / EMA 9{wall_note}"
            return _format_entry_output(_format_price_zone(base_low - retest_pad, base_low), note, magnet)

    # 3. PRE-ALERT SAR M5 (aba-aba awal sebelum titik SAR flip)
    if signal_kind == "sar_prealert":
        pad = max(0.35, min(1.00, 0.25 * atr))
        if signal_direction == "buy":
            if close_px >= ema9:
                z_lo = max(ema9, close_px - max(0.80, 0.45 * atr))
                z_hi = close_px
            else:
                z_lo = max(low_px, close_px - pad)
                z_hi = min(ema9, next_sar)
                if z_hi < close_px:
                    z_hi = close_px
        else:
            if close_px <= ema9:
                z_lo = close_px
                z_hi = min(ema9, close_px + max(0.80, 0.45 * atr))
            else:
                z_lo = max(ema9, next_sar)
                if z_lo > close_px:
                    z_lo = close_px
                z_hi = min(high_px, close_px + pad)

        base_note = (
            "tren sangat curam — bisa langsung di EMA 9"
            if is_steep
            else ("opsi cepat dekat EMA 9" if magnet is not None else "area siap entri dekat EMA 9")
        )
        return _format_entry_output(
            _format_price_zone(z_lo, z_hi),
            f"{base_note}{wall_note}",
            magnet,
        )

    # 4. SAR M5 RESMI BERUBAH (atau simulasi TEST_MODE) di pasar AKTIF
    bar_range = max(0.01, high_px - low_px)
    mid_body = (open_px + close_px) / 2.0
    q_target = 0.40 if aligned_trend else 0.45
    emp_retrace = _empirical_retrace_quantile(df, quantile=q_target) * atr
    half_band = max(0.20, min(0.55, 0.12 * atr))

    if signal_direction == "buy":
        dist_ema9 = close_px - ema9
        sar_floor = psar + max(0.25, 0.15 * atr)
        min_allowed = max(sar_floor, close_px - 1.25 * atr)
        if min_allowed > close_px:
            min_allowed = close_px - max(0.30, 0.15 * atr)

        if dist_ema9 <= 0.35 * atr and bar_range <= 1.40 * atr:
            lo = max(min_allowed, ema9) if dist_ema9 >= 0 else max(min_allowed, close_px - max(0.35, 0.20 * atr))
            if is_steep:
                note = f"tren sangat curam — bisa langsung di EMA 9{wall_note}"
            elif magnet is not None:
                note = f"opsi cepat / area sekarang dekat EMA 9{wall_note}"
            else:
                note = f"area sekarang / pullback EMA 9{wall_note}"
            return _format_entry_output(_format_price_zone(lo, close_px), note, magnet)

        # Jika tren sangat curam & EMA 9 masih dalam jangkauan wajar, jangkarkan langsung di EMA 9
        if is_steep and ema9 <= close_px and ema9 >= sar_floor and dist_ema9 <= 1.25 * atr:
            z_lo = max(sar_floor, ema9)
            z_hi = min(close_px, z_lo + max(0.55, min(1.20, 0.28 * atr)))
            return _format_entry_output(
                _format_price_zone(z_lo, z_hi),
                f"tren sangat curam — bisa langsung di EMA 9{wall_note}",
                magnet,
            )

        candidates = [close_px - emp_retrace]
        if mid_body < close_px:
            candidates.append(mid_body)
        if ema9 <= close_px:
            candidates.append(ema9)
        anchor = float(pd.Series(candidates).median())
        anchor = max(min_allowed, min(close_px - max(0.20, 0.10 * atr), anchor))

        z_lo = max(min_allowed, anchor - half_band)
        z_hi = min(close_px, anchor + half_band)
        if is_steep:
            if abs(z_lo - ema9) <= max(1.00, 0.45 * atr):
                note = f"tren sangat curam — bisa langsung di EMA 9{wall_note}"
            else:
                note = f"tren sangat curam — pullback cepat / tunggu EMA 9 di {ema9:.2f}{wall_note}"
        elif magnet is not None:
            note = f"opsi cepat dekat EMA 9{wall_note}"
        else:
            trend_tag = "searah tren" if aligned_trend else "lawan tren"
            note = f"limit pullback dekat EMA 9, {trend_tag}{wall_note}"
        return _format_entry_output(_format_price_zone(z_lo, z_hi), note, magnet)

    # signal_direction == "sell"
    dist_ema9 = ema9 - close_px
    sar_ceil = psar - max(0.25, 0.15 * atr)
    max_allowed = min(sar_ceil, close_px + 1.25 * atr)
    if max_allowed < close_px:
        max_allowed = close_px + max(0.30, 0.15 * atr)

    if dist_ema9 <= 0.35 * atr and bar_range <= 1.40 * atr:
        hi = min(max_allowed, ema9) if dist_ema9 >= 0 else min(max_allowed, close_px + max(0.35, 0.20 * atr))
        if is_steep:
            note = f"tren sangat curam — bisa langsung di EMA 9{wall_note}"
        elif magnet is not None:
            note = f"opsi cepat / area sekarang dekat EMA 9{wall_note}"
        else:
            note = f"area sekarang / pullback EMA 9{wall_note}"
        return _format_entry_output(_format_price_zone(close_px, hi), note, magnet)

    # Jika tren sangat curam & EMA 9 masih dalam jangkauan wajar, jangkarkan langsung di EMA 9
    if is_steep and ema9 >= close_px and ema9 <= sar_ceil and dist_ema9 <= 1.25 * atr:
        z_hi = min(sar_ceil, ema9)
        z_lo = max(close_px, z_hi - max(0.55, min(1.20, 0.28 * atr)))
        return _format_entry_output(
            _format_price_zone(z_lo, z_hi),
            f"tren sangat curam — bisa langsung di EMA 9{wall_note}",
            magnet,
        )

    candidates = [close_px + emp_retrace]
    if mid_body > close_px:
        candidates.append(mid_body)
    if ema9 >= close_px:
        candidates.append(ema9)
    anchor = float(pd.Series(candidates).median())
    anchor = min(max_allowed, max(close_px + max(0.20, 0.10 * atr), anchor))

    z_lo = max(close_px, anchor - half_band)
    z_hi = min(max_allowed, anchor + half_band)
    if is_steep:
        if abs(z_hi - ema9) <= max(1.00, 0.45 * atr):
            note = f"tren sangat curam — bisa langsung di EMA 9{wall_note}"
        else:
            note = f"tren sangat curam — pullback cepat / tunggu EMA 9 di {ema9:.2f}{wall_note}"
    elif magnet is not None:
        note = f"opsi cepat dekat EMA 9{wall_note}"
    else:
        trend_tag = "searah tren" if aligned_trend else "lawan tren"
        note = f"limit pullback dekat EMA 9, {trend_tag}{wall_note}"
    return _format_entry_output(_format_price_zone(z_lo, z_hi), note, magnet)


# ==================== FILTER ANTI-SIDEWAYS M5 (6 CANDLE DINI + 10 CANDLE UTAMA) ====================

def _detect_sideways_m5(df: pd.DataFrame) -> tuple[bool, str, int]:
    """
    Deteksi pasar M5 sideways/choppy terkalibrasi untuk scalping TP 3 poin (butuh ruang chart ~3,37+ poin):
    - Jendela dini 6 candle (30 menit) dengan PLAFON ATAS (<= 6,0–6,8 poin): cepat menangkap kotak istirahat
      maupun basis pembalikan sempit tanpa ikut melar saat ATR tinggi di sesi London/NY.
    - Dilengkapi pengaman kemajuan arah (stall_ratio = net_move / rentang) agar tren searah yang bersih
      atau koreksi sehat tidak salah dicap sideways.
    - Jendela utama 10 candle (50 menit): SAR bolak-balik, kocokan EMA 21, pita 3 EMA menyatu,
      rentang sempit (berplafon <= 7,2 poin + cek macet arah), dan ADX lemah.
    Return: (is_sideways, reason, box_window_size)
    """
    win = SIDEWAYS_WINDOW
    short_win = SIDEWAYS_SHORT_WINDOW
    if len(df) < 35:
        return False, "", win

    curr = df.iloc[-1]
    atr = float(curr["atr"]) if not pd.isna(curr["atr"]) else 0.0
    adx = float(curr["adx"]) if not pd.isna(curr["adx"]) else 0.0
    if atr <= 0:
        return False, "", win

    recent10 = df.iloc[-win:]
    recent6 = df.iloc[-short_win:]
    prev_10 = df.iloc[-(win + 1)]
    prev_6 = df.iloc[-(short_win + 1)]
    prev_5 = df.iloc[-6]

    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])

    box6_range = float(recent6["high"].max() - recent6["low"].min())
    box10_range = float(recent10["high"].max() - recent10["low"].min())
    net_move6 = abs(float(recent6["close"].iloc[-1]) - float(recent6["open"].iloc[0]))
    net_move10 = abs(float(recent10["close"].iloc[-1]) - float(recent10["open"].iloc[0]))
    stall_ratio6 = net_move6 / max(0.01, box6_range)
    stall_ratio10 = net_move10 / max(0.01, box10_range)

    # Plafon batas kotak (dikalibrasi ke TP 3 poin agar tidak melar berlebihan saat ATR tinggi >= 5)
    tight_box6_lim = min(6.0, max(4.2, 1.85 * atr))
    chop_box6_lim = min(6.8, max(5.2, 2.10 * atr))
    sar_tight6_lim = min(6.2, max(5.0, 2.00 * atr))
    tight_box10_lim = min(7.2, max(4.5, 1.90 * atr))

    # Metrik jendela pendek 6 candle (30 menit) untuk deteksi dini kotak datar & kocokan EMA 9
    ema9_move_6 = abs(ema9 - float(prev_6["ema9"]))
    ema9_move_3 = abs(ema9 - float(df["ema9"].iloc[-4]))
    flat_ema9_6 = (
        (ema9_move_6 <= min(2.2, max(1.6, 0.65 * atr)))
        or (ema9_move_3 <= min(1.30, max(1.00, 0.42 * atr)))
    )
    ema9_sides6 = [1 if c >= e else -1 for c, e in zip(recent6["close"], recent6["ema9"])]
    ema9_flips6 = sum(1 for i in range(1, len(ema9_sides6)) if ema9_sides6[i] != ema9_sides6[i - 1])
    ema9_touches6 = sum(
        1 for lo, hi, e in zip(recent6["low"], recent6["high"], recent6["ema9"])
        if lo <= e <= hi
    )
    bull_bars6 = sum(1 for o, c in zip(recent6["open"], recent6["close"]) if c > o)
    bear_bars6 = sum(1 for o, c in zip(recent6["open"], recent6["close"]) if c < o)
    has_two_way6 = (bull_bars6 >= 2 and bear_bars6 >= 2)
    highs6 = recent6["high"].tolist()
    lows6 = recent6["low"].tolist()
    overlap_pairs6 = sum(
        1 for i in range(1, short_win)
        if min(highs6[i], highs6[i - 1]) > max(lows6[i], lows6[i - 1])
    )

    adx_prev5 = float(prev_5["adx"]) if not pd.isna(prev_5["adx"]) else adx
    adx_cooling = adx <= (adx_prev5 + 0.5)

    # 1. Cek SAR bolak-balik (whipsaw) — berplafon ketat agar tidak memblokir jeda lebar di sesi ramai
    prior_sar = df["psar_bull"].iloc[-(win + 1):-1].tolist()
    prior_sar_flips = sum(
        1 for i in range(1, len(prior_sar)) if prior_sar[i] != prior_sar[i - 1]
    )
    recent10_sar = recent10["psar_bull"].tolist()
    curr_sar_flips = sum(
        1 for i in range(1, len(recent10_sar)) if recent10_sar[i] != recent10_sar[i - 1]
    )
    sar_box_win = (
        short_win
        if (box6_range <= sar_tight6_lim and box10_range > 1.45 * max(0.01, box6_range))
        else win
    )

    if prior_sar_flips >= 3 or (prior_sar_flips >= 2 and adx < 20.0):
        return True, f"SAR bolak-balik ({prior_sar_flips}x flip dalam 50 menit terakhir)", sar_box_win
    if prior_sar_flips >= 2 and (
        (box6_range <= sar_tight6_lim and stall_ratio6 <= 0.65)
        or (adx < 26.0 and adx_cooling and flat_ema9_6 and stall_ratio6 <= 0.60)
    ):
        return (
            True,
            f"SAR bolak-balik saat pasar melandai ({prior_sar_flips}x flip, ADX {adx:.1f}, rentang 30m {box6_range:.2f} poin)",
            sar_box_win,
        )
    if curr_sar_flips >= 2 and box6_range <= min(5.8, sar_tight6_lim) and flat_ema9_6 and stall_ratio6 <= 0.60:
        return (
            True,
            f"SAR bolak-balik di kotak sempit ({curr_sar_flips}x flip, rentang 30m {box6_range:.2f} poin)",
            short_win,
        )

    # 2. Deteksi dini kotak datar 6 candle (30 menit) & kocokan EMA 9 (berplafon <= 6,0–6,8 poin)
    if (
        box6_range < tight_box6_lim
        and flat_ema9_6
        and has_two_way6
        and overlap_pairs6 >= 4
        and stall_ratio6 <= 0.55
        and (
            ema9_flips6 >= 2
            or (ema9_touches6 >= 3 and stall_ratio6 <= 0.48)
        )
    ):
        return (
            True,
            f"Kotak datar 30 menit sempit ({box6_range:.2f} poin, {ema9_flips6}x potong EMA 9)",
            short_win,
        )

    if (
        flat_ema9_6
        and box6_range <= chop_box6_lim
        and has_two_way6
        and overlap_pairs6 >= 4
        and stall_ratio6 <= 0.45
        and (
            ema9_flips6 >= 3
            or (ema9_flips6 >= 2 and ema9_touches6 >= 5)
        )
    ):
        return (
            True,
            f"EMA 9 datar & dikocok 30 menit ({ema9_flips6}x balik sisi, rentang {box6_range:.2f} poin)",
            short_win,
        )

    # 3. Cek harga mengocok EMA 21 + kemiringan EMA 21 datar + pita 3 EMA menyatu (10 candle / 50 menit)
    sides = [1 if c >= e else -1 for c, e in zip(recent10["close"], recent10["ema21"])]
    side_flips = sum(1 for i in range(1, len(sides)) if sides[i] != sides[i - 1])
    ema21_touches = sum(
        1 for lo, hi, e in zip(recent10["low"], recent10["high"], recent10["ema21"])
        if lo <= e <= hi
    )
    ema21_move = abs(ema21 - float(prev_10["ema21"]))
    ema21_move_5 = abs(ema21 - float(prev_5["ema21"]))
    ema9_21_gap = abs(ema9 - ema21)
    ema_ribbon = max(ema9, ema21, ema50) - min(ema9, ema21, ema50)

    flat_ema21 = ema21_move <= min(3.2, max(1.8, 0.85 * atr))
    very_flat_ema21 = (ema21_move <= min(2.6, max(1.6, 0.65 * atr))) and (ema21_move_5 <= min(1.5, max(1.0, 0.35 * atr)))
    tight_ema = ema9_21_gap <= min(2.2, max(1.5, 0.50 * atr))
    very_tight_ema = ema9_21_gap <= min(1.4, max(1.0, 0.28 * atr))
    tight_ribbon = ema_ribbon <= min(3.0, max(2.2, 0.65 * atr))

    if side_flips >= 4:
        return True, f"Whipsaw ekstrem EMA 21 ({side_flips}x potong dalam 50 menit)", win
    if flat_ema21 and (side_flips >= 3 or ema21_touches >= 6):
        return (
            True,
            f"EMA 21 datar & dikocok ({side_flips}x balik sisi, {ema21_touches}/10 candle sentuh)",
            win,
        )
    if very_flat_ema21 and very_tight_ema and (side_flips >= 2 or ema21_touches >= 4):
        return (
            True,
            f"EMA 9-21 berimpit & datar (jarak {ema9_21_gap:.2f} poin, {ema21_touches}/10 candle sentuh EMA 21)",
            win,
        )
    if flat_ema21 and tight_ribbon and (side_flips >= 2 or ema21_touches >= 5):
        return True, f"3 EMA menyatu & datar (lebar pita {ema_ribbon:.2f} poin)", win

    # 4. Cek rentang gerak sempit (pasar mati) pada 10 candle (50 menit) & ADX lemah
    # Jika rentang > 4,5 poin, pastikan harga memang macet arah (bukan tren lambat searah yang rapi)
    if box10_range < tight_box10_lim and (box10_range < 4.5 or stall_ratio10 <= 0.60):
        return True, f"Rentang harga 50 menit terlalu sempit ({box10_range:.2f} poin)", win

    if adx < 18.0 and flat_ema21 and tight_ema:
        return True, f"Tren lemah/datar (ADX {adx:.1f}, jarak EMA 9-21 {ema9_21_gap:.2f} poin)", win

    return False, "", win


def is_sideways_m5(df: pd.DataFrame):
    """Deteksi pasar M5 sideways/choppy (wrapper kompatibilitas mengembalikan (bool, reason))."""
    is_sw, reason, _box_win = _detect_sideways_m5(df)
    return is_sw, reason


def _is_clean_breakout_from_sideways(
    df: pd.DataFrame,
    locked_box: tuple[float, float] | None = None,
):
    """
    Cek apakah candle terakhir melakukan breakout valid keluar dari kotak sideways:
    - Jika `locked_box` tersedia (fase sideways sedang aktif), acuan breakout DIKUNCI pada
      batas kotak awal `(box_low, box_high)` agar tidak ikut melar mengikuti candle baru.
    - Dua jalur konfirmasi breakout valid:
      1. 1 candle solid (body >= 55% rentang) tutup melewati batas kotak + margin `max(0.80, 0.30 * ATR)`.
      2. 2 candle berturut-turut sama-sama tutup di luar batas kotak terkunci dengan candle ke-2
         melewati margin `max(0.60, 0.22 * ATR)` dan tetap bertahan/melanjut searah breakout.
    Return: (is_bo, reason, direction, broken_level, box_low, box_high)
    """
    win = SIDEWAYS_WINDOW
    if len(df) < (win + 3):
        return False, "", "", 0.0, 0.0, 0.0

    curr = df.iloc[-1]
    prev1 = df.iloc[-2]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 1.0

    if locked_box is not None:
        box_low, box_high = float(locked_box[0]), float(locked_box[1])
        box_tag = "kotak sideways terkunci"
    else:
        prev_box = df.iloc[-(win + 1):-1]
        box_high = float(prev_box["high"].max())
        box_low = float(prev_box["low"].min())
        box_tag = "sideways 10 candle"

    curr_open = float(curr["open"])
    curr_close = float(curr["close"])
    prev1_close = float(prev1["close"])

    candle_range = float(curr["high"] - curr["low"])
    body = abs(curr_close - curr_open)
    body_ratio = (body / candle_range) if candle_range > 0 else 0.0

    margin_1c = max(0.80, 0.30 * atr)
    margin_2c = max(0.60, 0.22 * atr)

    # Jalur 1: 1 candle solid tutup tegas di luar kotak
    if body_ratio >= 0.55:
        if curr_close > curr_open and curr_close >= (box_high + margin_1c):
            return (
                True,
                f"Breakout NAIK solid tembus {box_tag} ({box_high:.2f})",
                "buy",
                box_high,
                box_low,
                box_high,
            )
        if curr_close < curr_open and curr_close <= (box_low - margin_1c):
            return (
                True,
                f"Breakout TURUN solid tembus {box_tag} ({box_low:.2f})",
                "sell",
                box_low,
                box_low,
                box_high,
            )

    # Jalur 2: 2 candle berturut-turut tutup di luar kotak terkunci (menangkap breakout merangkak / berekor)
    if locked_box is not None:
        if (
            prev1_close > box_high
            and curr_close >= (box_high + margin_2c)
            and (curr_close >= curr_open or curr_close >= prev1_close)
        ):
            return (
                True,
                f"Breakout NAIK (2 candle tutup di atas {box_tag} {box_high:.2f})",
                "buy",
                box_high,
                box_low,
                box_high,
            )

        if (
            prev1_close < box_low
            and curr_close <= (box_low - margin_2c)
            and (curr_close <= curr_open or curr_close <= prev1_close)
        ):
            return (
                True,
                f"Breakout TURUN (2 candle tutup di bawah {box_tag} {box_low:.2f})",
                "sell",
                box_low,
                box_low,
                box_high,
            )

    return False, "", "", 0.0, box_low, box_high


def evaluate_sideways_lifecycle(df: pd.DataFrame) -> dict:
    """
    Evaluasi status sideways saat ini & transisi terhadap candle sebelumnya secara deterministik:
    - Begitu fase SIDEWAYS mulai terbentuk (baik dari jendela dini 6 candle maupun utama 10 candle),
      batas kotak awal DIKUNCI (`locked_box_low`, `locked_box_high`) sehingga tidak ikut bergeser
      naik/turun saat harga mulai mencoba menembus.
    - Pintu keluar alami (`ended_natural`) DIKUNCI ketat: selama harga Close M5 masih berada di
      dalam kotak terkunci, sideways tidak boleh ditutup hanya karena ekor sapuan sesaat.
    - Jika sideways berlangsung sangat lama (>= 18 candle / 1,5 jam) dan harga masih berada di dalam
      kotak tanpa pernah breakout, batas kotak disegarkan ulang agar tetap relevan.
    - Dilengkapi konfirmasi breakout 1 candle solid / 2 candle tutup di luar kotak terkunci serta
      pengaman anti-kedip pasca breakout.
    """
    win = SIDEWAYS_WINDOW
    n = len(df)
    if n < 36:
        box = df.iloc[-min(win, n):]
        return {
            "curr_sideways": False,
            "prev_sideways": False,
            "sw_reason": "",
            "prev_sw_reason": "",
            "breakout_note": "",
            "breakout_dir": "",
            "event": "",  # "started" | "ended_breakout" | "ended_natural" | ""
            "box_low": float(box["low"].min()) if len(box) else 0.0,
            "box_high": float(box["high"].max()) if len(box) else 0.0,
            "box_locked": False,
            "box_window": win,
            "sw_bars_count": 0,
            "is_wide": False,
            "prev_is_wide": False,
            "wide_threshold": 10.0,
        }

    # Horizon replay 80 candle (~6,5 jam) agar batas kotak terkunci stabil & identik di setiap run 5 menit
    start_i = max(35, n - 80)
    in_sideways = False
    last_sw_reason = ""
    clear_streak = 0

    # Batas kotak terkunci selama fase sideways aktif
    locked_box: tuple[float, float] | None = None
    locked_box_win = win
    sw_bars_count = 0

    # Pengaman pasca-breakout agar sisa candle lama tidak langsung membalikkan status ke SIDEWAYS
    bo_dir = ""
    bo_level = 0.0
    bo_bars_ago = 0

    prev_state = None
    curr_state = None

    for i in range(start_i, n):
        sub_df = df.iloc[: i + 1]
        curr_bar = sub_df.iloc[-1]
        raw_sw, raw_reason, raw_box_win = _detect_sideways_m5(sub_df)
        active_locked = locked_box if in_sideways else None
        is_bo, bo_reason, curr_bo_dir, curr_bo_level, bo_box_low, bo_box_high = (
            _is_clean_breakout_from_sideways(sub_df, locked_box=active_locked)
        )

        # Update status breakout carry-over (maksimal 5 candle / 25 menit selama harga bertahan di luar kotak)
        if bo_dir:
            bo_bars_ago += 1
            still_outside = (
                (bo_dir == "buy" and float(curr_bar["close"]) > bo_level and bool(curr_bar["psar_bull"]))
                or (bo_dir == "sell" and float(curr_bar["close"]) < bo_level and (not bool(curr_bar["psar_bull"])))
            )
            if (not still_outside) or (bo_bars_ago > 5):
                bo_dir = ""
                bo_level = 0.0
                bo_bars_ago = 0

        breakout_note = ""
        breakout_dir = ""
        recent_box = sub_df.iloc[-win:]

        if is_bo and (in_sideways or raw_sw):
            # Keluar instan dari sideways melalui breakout 1 candle solid atau 2 candle tutup di luar kotak terkunci
            in_sideways = False
            clear_streak = 0
            locked_box = None
            locked_box_win = win
            sw_bars_count = 0
            breakout_note = bo_reason
            breakout_dir = curr_bo_dir
            bo_dir = curr_bo_dir
            bo_level = curr_bo_level
            bo_bars_ago = 0
        elif bo_dir:
            # Harga masih bertahan di luar kotak pasca breakout -> jangan kembali ke sideways dulu
            in_sideways = False
            clear_streak = 0
            locked_box = None
            locked_box_win = win
            sw_bars_count = 0
        else:
            if not in_sideways:
                if raw_sw:
                    in_sideways = True
                    last_sw_reason = raw_reason
                    clear_streak = 0
                    init_box = sub_df.iloc[-raw_box_win:]
                    locked_box = (
                        float(init_box["low"].min()),
                        float(init_box["high"].max()),
                    )
                    locked_box_win = raw_box_win
                    sw_bars_count = 1
            else:
                curr_c = float(curr_bar["close"])
                close_inside_locked = (
                    locked_box is not None
                    and (locked_box[0] <= curr_c <= locked_box[1])
                )
                if raw_sw:
                    last_sw_reason = raw_reason
                    clear_streak = 0
                    sw_bars_count += 1
                elif close_inside_locked:
                    # Opsi 1: selama Close M5 masih di dalam kotak terkunci, sideways tidak boleh tutup alami
                    clear_streak = 0
                    sw_bars_count += 1
                else:
                    # Keluar alami hanya diizinkan bila Close sudah di luar kotak terkunci & 2 candle berturut-turut bersih
                    clear_streak += 1
                    sw_bars_count += 1
                    if clear_streak >= 2:
                        in_sideways = False
                        clear_streak = 0
                        locked_box = None
                        locked_box_win = win
                        sw_bars_count = 0

                # Segarkan kotak hanya jika sideways berlangsung lama (>= 18 candle) & harga masih di dalam kotak
                if in_sideways and locked_box is not None and sw_bars_count >= 18:
                    if locked_box[0] <= curr_c <= locked_box[1]:
                        locked_box = (
                            float(recent_box["low"].min()),
                            float(recent_box["high"].max()),
                        )
                        locked_box_win = win
                        sw_bars_count = 1

        if breakout_note:
            box_low, box_high = bo_box_low, bo_box_high
            box_locked = False
            box_window = locked_box_win
        elif in_sideways and locked_box is not None:
            box_low, box_high = locked_box[0], locked_box[1]
            box_locked = True
            box_window = locked_box_win
        else:
            box_low = float(recent_box["low"].min())
            box_high = float(recent_box["high"].max())
            box_locked = False
            box_window = win

        state = {
            "sideways": in_sideways,
            "sw_reason": last_sw_reason if in_sideways else "",
            "last_sw_reason": last_sw_reason,
            "breakout_note": breakout_note,
            "breakout_dir": breakout_dir,
            "box_low": box_low,
            "box_high": box_high,
            "box_locked": box_locked,
            "box_window": box_window,
            "sw_bars_count": sw_bars_count if in_sideways else 0,
        }
        prev_state = curr_state
        curr_state = state

    prev_sw = prev_state["sideways"] if prev_state is not None else curr_state["sideways"]
    curr_sw = curr_state["sideways"]
    prev_reason = prev_state["sw_reason"] if prev_state is not None else ""

    event = ""
    if (not prev_sw) and curr_sw:
        event = "started"
    elif prev_sw and (not curr_sw):
        event = "ended_breakout" if curr_state["breakout_note"] else "ended_natural"

    curr_atr = float(df["atr"].iloc[-1]) if (not pd.isna(df["atr"].iloc[-1]) and df["atr"].iloc[-1] > 0) else 0.0
    prev_atr = float(df["atr"].iloc[-2]) if (n >= 2 and not pd.isna(df["atr"].iloc[-2]) and df["atr"].iloc[-2] > 0) else curr_atr
    wide_threshold = min(11.5, max(9.5, 2.30 * curr_atr)) if curr_atr > 0 else 9.5
    curr_is_wide = bool(curr_sw and is_wide_sideways(curr_state["box_low"], curr_state["box_high"], curr_atr))
    prev_box_low = prev_state["box_low"] if prev_state is not None else curr_state["box_low"]
    prev_box_high = prev_state["box_high"] if prev_state is not None else curr_state["box_high"]
    prev_is_wide = bool(prev_sw and is_wide_sideways(prev_box_low, prev_box_high, prev_atr))

    return {
        "curr_sideways": curr_sw,
        "prev_sideways": prev_sw,
        "sw_reason": curr_state["sw_reason"],
        "prev_sw_reason": prev_reason,
        "breakout_note": curr_state["breakout_note"],
        "breakout_dir": curr_state["breakout_dir"],
        "event": event,
        "box_low": curr_state["box_low"],
        "box_high": curr_state["box_high"],
        "box_locked": curr_state["box_locked"],
        "box_window": curr_state["box_window"],
        "sw_bars_count": curr_state["sw_bars_count"],
        "is_wide": curr_is_wide,
        "prev_is_wide": prev_is_wide,
        "wide_threshold": wide_threshold,
    }


def is_wide_sideways(box_low: float, box_high: float, atr: float) -> bool:
    """
    Bedakan Sideways Lebar vs Sideways Sempit (terkalibrasi ke TP 3 poin):
    - Sideways Lebar  : lebar kotak terkunci >= min(11.5, max(9.5, 2.30 * ATR)) -> ruang cukup untuk flip SAR
                        (tetap dilindungi jarak aman ke dinding kotak oleh _has_wide_box_room).
    - Sideways Sempit : lebar kotak terkunci < batas di atas -> ruang terlalu sempit untuk TP 3 poin, bot hening total.
    """
    if box_high <= box_low or atr <= 0:
        return False
    return (box_high - box_low) >= min(11.5, max(9.5, 2.30 * atr))


def build_sideways_event_signal(sw_info: dict):
    """Buat notifikasi khusus saat sideways baru terbentuk (Sempit/Lebar) atau resmi selesai/tertutup."""
    event = sw_info["event"]
    if not event:
        return None

    box_low = sw_info["box_low"]
    box_high = sw_info["box_high"]
    box_width = max(0.0, box_high - box_low)
    box_win = int(sw_info.get("box_window", SIDEWAYS_WINDOW))

    if event == "started":
        if sw_info.get("is_wide"):
            title = "⚠️ <b>SIDEWAYS M5 AWAL TERBENTUK (Lebar)</b>"
            detail = (
                f"Pasar M5 mulai masuk fase sideways lebar ({sw_info['sw_reason']}).\n"
                f"Area Kotak Terkunci ({box_win} candle awal): <b>{box_low:.2f} – {box_high:.2f}</b> (lebar {box_width:.2f} poin).\n"
                f"Aksi: Ruang gerak cukup lebar — bot tetap kirim Pre-Alert SAR / Titik SAR ke-1 selama jarak ke dinding kotak masih aman (Pullback EMA 9 &amp; Flag ditahan)."
            )
        else:
            title = "⚠️ <b>SIDEWAYS M5 AWAL TERBENTUK (Sempit)</b>"
            detail = (
                f"Pasar M5 mulai masuk fase sideways sempit ({sw_info['sw_reason']}).\n"
                f"Area Kotak Terkunci ({box_win} candle awal): <b>{box_low:.2f} – {box_high:.2f}</b> (lebar {box_width:.2f} poin).\n"
                f"Aksi: Kotak sempit — bot hening total sampai sideways berakhir / breakout."
            )
        return title, detail

    if event == "ended_breakout":
        dir_label = "NAIK" if sw_info["breakout_dir"] == "buy" else "TURUN"
        icon = "🟢" if sw_info["breakout_dir"] == "buy" else "🔴"
        title = f"{icon} <b>SIDEWAYS M5 TERTUTUP — BREAKOUT {dir_label}</b>"
        detail = (
            f"Fase sideways resmi selesai! {sw_info['breakout_note']}.\n"
            f"Kotak terkunci yang dijebol: <b>{box_low:.2f} – {box_high:.2f}</b> (lebar {box_width:.2f} poin).\n"
            f"Aksi: Pasar kembali aktif — fokus pantau konfirmasi SAR searah breakout."
        )
        return title, detail

    # event == "ended_natural"
    prev_reason_text = f" (sebelumnya: {sw_info['prev_sw_reason']})" if sw_info["prev_sw_reason"] else ""
    title = "✅ <b>SIDEWAYS M5 TERTUTUP — PASAR KEMBALI AKTIF</b>"
    detail = (
        f"Fase sideways sudah berakhir secara bertahap{prev_reason_text}.\n"
        f"Area 10 candle terakhir: <b>{box_low:.2f} – {box_high:.2f}</b> (lebar {box_width:.2f} poin).\n"
        f"Aksi: Kondisi kocokan sudah mereda — bot kembali memantau sinyal SAR & Struktur Istirahat secara normal."
    )
    return title, detail


def _eval_sideways_bo_prealert_bar(sub_df: pd.DataFrame, box_low: float, box_high: float) -> str:
    """
    Evaluasi apakah candle terakhir pada `sub_df` sudah berada pada jarak siap breakout (~1 candle lebih awal)
    dari kotak sideways terkunci `(box_low, box_high)` dengan sistem 2 lapis:
    - Lapis 1 (dekat batas kotak):
      jarak <= min(3.50, max(1.50, 0.85 * ATR), max(0.80, 0.38 * lebar_kotak))
      dengan arah momentum menuju batas kotak & tidak ditolak ekor ekstrem.
    - Lapis 2 (aba-aba awal ~1 candle lebih cepat sebelum menyentuh batas kotak):
      jarak <= min(4.80, max(2.20, 1.15 * ATR), max(1.20, 0.40 * lebar_kotak))
      saat muncul candle dorongan solid (body >= 0.25 * ATR) ATAU candle penolakan/rejection
      (ekor lawan >= 35% rentang & tutup di separuh arah breakout), sudah melewati tengah kotak,
      menyeberang EMA 9 searah breakout, serta melanjut dari close candle sebelumnya.
    - Baru menembus tipis (menunggu konfirmasi candle ke-2): lewat batas kotak <= max(1.80, 0.55 * ATR).
    Return: "buy" | "sell" | ""
    """
    if len(sub_df) < 3 or box_high <= box_low:
        return ""

    curr = sub_df.iloc[-1]
    prev1 = sub_df.iloc[-2]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 0.0
    if atr <= 0:
        return ""

    open_px = float(curr["open"])
    high_px = float(curr["high"])
    low_px = float(curr["low"])
    close_px = float(curr["close"])
    prev1_close = float(prev1["close"])
    ema9 = float(curr["ema9"])

    box_width = box_high - box_low
    box_mid = (box_low + box_high) / 2.0

    near_dist = min(3.50, max(1.50, 0.85 * atr), max(0.80, 0.38 * box_width))
    early_dist = min(4.80, max(2.20, 1.15 * atr), max(1.20, 0.40 * box_width))
    max_over = max(1.80, 0.55 * atr)

    candle_range = max(0.01, high_px - low_px)
    body = abs(close_px - open_px)
    upper_wick = high_px - max(open_px, close_px)
    lower_wick = min(open_px, close_px) - low_px

    # Cek potensi breakout NAIK menuju / menembus tipis atap kotak terkunci
    momentum_up = (close_px > open_px) or (close_px > prev1_close and close_px >= ema9)
    not_overext_up = (close_px - ema9) <= max(4.80, 1.45 * atr)
    dist_top = box_high - close_px
    near_up = (
        0.0 <= dist_top <= near_dist
        and momentum_up
        and not_overext_up
        and ((upper_wick <= 0.45 * candle_range) or (dist_top <= 0.45 * near_dist))
    )
    reject_up = (
        (lower_wick >= 0.35 * candle_range)
        and (close_px >= (high_px - 0.50 * candle_range))
        and (candle_range >= 0.25 * atr)
    )
    early_up = (
        0.0 <= dist_top <= early_dist
        and close_px > open_px
        and (body >= (0.25 * atr) or reject_up)
        and close_px > prev1_close
        and close_px > ema9
        and close_px > box_mid
        and not_overext_up
        and (upper_wick <= 0.40 * candle_range)
    )
    early_poke_up = (
        0.0 < (close_px - box_high) <= max_over
        and momentum_up
        and not_overext_up
    )
    if near_up or early_up or early_poke_up:
        return "buy"

    # Cek potensi breakout TURUN menuju / menembus tipis lantai kotak terkunci
    momentum_down = (close_px < open_px) or (close_px < prev1_close and close_px <= ema9)
    not_overext_down = (ema9 - close_px) <= max(4.80, 1.45 * atr)
    dist_bot = close_px - box_low
    near_down = (
        0.0 <= dist_bot <= near_dist
        and momentum_down
        and not_overext_down
        and ((lower_wick <= 0.45 * candle_range) or (dist_bot <= 0.45 * near_dist))
    )
    reject_down = (
        (upper_wick >= 0.35 * candle_range)
        and (close_px <= (low_px + 0.50 * candle_range))
        and (candle_range >= 0.25 * atr)
    )
    early_down = (
        0.0 <= dist_bot <= early_dist
        and close_px < open_px
        and (body >= (0.25 * atr) or reject_down)
        and close_px < prev1_close
        and close_px < ema9
        and close_px < box_mid
        and not_overext_down
        and (lower_wick <= 0.40 * candle_range)
    )
    early_poke_down = (
        0.0 < (box_low - close_px) <= max_over
        and momentum_down
        and not_overext_down
    )
    if near_down or early_down or early_poke_down:
        return "sell"

    return ""


def detect_sideways_breakout_prealert(df: pd.DataFrame, sw_info: dict):
    """
    Kirim Pre-Alert khusus saat pasar sedang SIDEWAYS dan harga sudah mendekati / mulai menekan
    batas kotak terkunci (~1 candle lebih awal) sehingga trader bisa bersiap sebelum breakout resmi terjadi.
    - Tidak dikirim bersamaan dengan candle pertama saat `SIDEWAYS M5 AWAL TERBENTUK`.
    - Dilengkapi anti-spam agar tidak mengirim ulang berturut-turut di arah yang sama.
    Return: (title, detail, direction, signal_kind) | None
    """
    if not sw_info.get("curr_sideways"):
        return None
    if sw_info.get("event") == "started":
        return None

    box_low = float(sw_info.get("box_low", 0.0))
    box_high = float(sw_info.get("box_high", 0.0))
    if box_high <= box_low:
        return None

    curr_dir = _eval_sideways_bo_prealert_bar(df, box_low, box_high)
    if not curr_dir:
        return None

    # Anti-spam: jangan kirim ulang jika candle sebelumnya (yang bukan candle awal sideways)
    # sudah memicu pre-alert breakout di arah yang sama
    if sw_info.get("sw_bars_count", 0) >= 3 and len(df) >= 4:
        prev_dir = _eval_sideways_bo_prealert_bar(df.iloc[:-1], box_low, box_high)
        if prev_dir == curr_dir:
            print(f"Pre-Alert Breakout Sideways {curr_dir.upper()} ditahan: sudah dikirim di candle sebelumnya.")
            return None

    if curr_dir == "buy":
        return (
            "🟡 <b>PRE-ALERT SIDEWAYS M5: MAU BREAKOUT NAIK</b>",
            "",
            "buy",
            "sideways_breakout_prealert",
        )
    return (
        "🟠 <b>PRE-ALERT SIDEWAYS M5: MAU BREAKOUT TURUN</b>",
        "",
        "sell",
        "sideways_breakout_prealert",
    )


# ==================== DETEKSI STRUKTUR ISTIRAHAT (BULL/BEAR FLAG M5) ====================

def _check_flag_setup(sub_df: pd.DataFrame):
    """
    Cek apakah 3 candle terakhir membentuk kotak istirahat rapat di puncak/dasar tren kuat
    sebelum breakout terjadi (menolak candle terakhir yang sudah terlanjur breakout/melar).
    """
    if len(sub_df) < 25:
        return None

    curr = sub_df.iloc[-1]
    atr = curr["atr"]
    adx = curr["adx"]
    if pd.isna(atr) or atr == 0 or adx < 18.0:
        return None

    base = sub_df.iloc[-3:]
    prev_3 = sub_df.iloc[-4:-1]
    imp = sub_df.iloc[-13:-2]
    base_high = float(base["high"].max())
    base_low = float(base["low"].min())
    base_range = base_high - base_low
    close_span = float(base["close"].max() - base["close"].min())

    # Rentang kotak harus rapat dan harga tutup tidak liar
    if base_range <= 0 or base_range > max(7.5, 2.2 * atr):
        return None
    if close_span > max(5.5, 1.5 * atr):
        return None

    # --- BULL FLAG (Istirahat di puncak tren naik) ---
    bull_trend = (
        curr["ema9"] > curr["ema21"] > curr["ema50"]
        and bool(curr["psar_bull"])
        and curr["ema9"] > sub_df["ema9"].iloc[-5]
        and curr["ema21"] > sub_df["ema21"].iloc[-6]
        and (curr["ema9"] - curr["ema21"]) >= max(1.5, 0.45 * atr)
        and (curr["ema21"] - curr["ema50"]) >= max(1.5, 0.45 * atr)
    )
    if bull_trend:
        imp_move = base_high - float(imp["low"].min())
        has_pause_candle = bool((base["close"] <= base["open"]).any())
        holds_high = (
            bool((base["low"] > base["ema21"]).all())
            and bool((base["close"] >= (base["ema9"] - 0.35 * atr)).all())
        )
        not_already_broken_up = (
            float(curr["close"]) <= float(prev_3["high"].max())
            and (float(curr["close"]) - float(curr["open"])) < (0.70 * atr)
        )
        ema9_caught_up = (
            (base_low - curr["ema9"]) <= max(2.5, 0.95 * atr)
            and (curr["close"] - curr["ema9"]) <= max(4.5, 1.10 * atr)
        )
        if (
            imp_move >= max(8.0, 2.5 * atr)
            and base_range <= (0.48 * imp_move)
            and has_pause_candle
            and holds_high
            and not_already_broken_up
            and ema9_caught_up
        ):
            return ("buy", base_high, base_low, base_range)

    # --- BEAR FLAG (Istirahat di dasar tren turun) ---
    bear_trend = (
        curr["ema9"] < curr["ema21"] < curr["ema50"]
        and (not bool(curr["psar_bull"]))
        and curr["ema9"] < sub_df["ema9"].iloc[-5]
        and curr["ema21"] < sub_df["ema21"].iloc[-6]
        and (curr["ema21"] - curr["ema9"]) >= max(1.5, 0.45 * atr)
        and (curr["ema50"] - curr["ema21"]) >= max(1.5, 0.45 * atr)
    )
    if bear_trend:
        imp_move = float(imp["high"].max()) - base_low
        has_pause_candle = bool((base["close"] >= base["open"]).any())
        holds_low = (
            bool((base["high"] < base["ema21"]).all())
            and bool((base["close"] <= (base["ema9"] + 0.35 * atr)).all())
        )
        not_already_broken_down = (
            float(curr["close"]) >= float(prev_3["low"].min())
            and (float(curr["open"]) - float(curr["close"])) < (0.70 * atr)
        )
        ema9_caught_up = (
            (curr["ema9"] - base_high) <= max(2.5, 0.95 * atr)
            and (curr["ema9"] - curr["close"]) <= max(4.5, 1.10 * atr)
        )
        if (
            imp_move >= max(8.0, 2.5 * atr)
            and base_range <= (0.48 * imp_move)
            and has_pause_candle
            and holds_low
            and not_already_broken_down
            and ema9_caught_up
        ):
            return ("sell", base_high, base_low, base_range)

    return None


def detect_rest_structure_m5(df: pd.DataFrame):
    """
    Deteksi Pre-Alert struktur istirahat di tren kuat (Bull/Bear Flag M5):
    Hanya mengirim PRE-ALERT saat kotak istirahat baru matang & EMA 9 menyusul (anti-spam).
    Tidak mengirim sinyal breakout resmi.
    Return: (title, detail, direction, signal_kind)
    """
    curr = df.iloc[-1]
    atr = curr["atr"]
    if pd.isna(atr) or atr == 0:
        return None

    prev_flag = _check_flag_setup(df.iloc[:-1])
    curr_flag = _check_flag_setup(df)

    # Hanya kirim PRE-ALERT STRUKTUR ISTIRAHAT (sekali saat baru matang)
    if curr_flag is not None and prev_flag is None:
        f_dir, base_high, base_low, base_range = curr_flag
        if f_dir == "buy":
            return (
                "🏁 <b>PRE-ALERT STRUKTUR ISTIRAHAT BUY (Bull Flag M5)</b>",
                "",
                "buy",
                "flag_prealert",
            )
        return (
            "🏁 <b>PRE-ALERT STRUKTUR ISTIRAHAT SELL (Bear Flag M5)</b>",
            "",
            "sell",
            "flag_prealert",
        )

    return None


# ==================== DETEKSI PULLBACK EMA 9 SEARAH TREN (2 TAHAP) ====================

def _strong_3ema_trend_dir(sub_df: pd.DataFrame) -> str:
    """
    Cek apakah 3 EMA (9/21/50) sedang dalam tren kuat & terbuka renggang (independen dari flip SAR sesaat):
    - ADX(14) >= 22.0
    - EMA 9 / 21 / 50 berurutan rapi dengan jarak renggang (tidak sedang merapat)
    - EMA 21 miring searah tren & EMA 50 tidak melawan tren
    - Dominasi +DI vs -DI searah tren
    Return: "buy" | "sell" | ""
    """
    if len(sub_df) < 15:
        return ""

    curr = sub_df.iloc[-1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 0.0
    adx = float(curr["adx"]) if not pd.isna(curr["adx"]) else 0.0
    if atr <= 0 or adx < 22.0:
        return ""

    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])
    plus_di = float(curr["plus_di"]) if ("plus_di" in sub_df.columns and not pd.isna(curr["plus_di"])) else 0.0
    minus_di = float(curr["minus_di"]) if ("minus_di" in sub_df.columns and not pd.isna(curr["minus_di"])) else 0.0

    ema21_prev5 = float(sub_df["ema21"].iloc[-6])
    ema50_prev8 = float(sub_df["ema50"].iloc[-9])

    min_gap_9_21 = max(1.60, 0.50 * atr)
    min_gap_21_50 = max(1.80, 0.55 * atr)

    if (
        ema9 > ema21 > ema50
        and (ema9 - ema21) >= min_gap_9_21
        and (ema21 - ema50) >= min_gap_21_50
        and ema21 > ema21_prev5
        and ema50 >= ema50_prev8
        and plus_di > minus_di
    ):
        return "buy"

    if (
        ema9 < ema21 < ema50
        and (ema21 - ema9) >= min_gap_9_21
        and (ema50 - ema21) >= min_gap_21_50
        and ema21 < ema21_prev5
        and ema50 <= ema50_prev8
        and minus_di > plus_di
    ):
        return "sell"

    return ""


def _is_ema9_pullback_candle(sub_df: pd.DataFrame, direction: str) -> bool:
    """
    Tahap 1 — Cek apakah candle terakhir adalah candle koreksi sehat yang menyentuh/mendekati EMA 9
    di tren 3 EMA kuat, sambil tetap bertahan aman sebelum EMA 21 (meski titik SAR sempat berbalik).
    """
    if len(sub_df) < 15 or _strong_3ema_trend_dir(sub_df) != direction:
        return False

    curr = sub_df.iloc[-1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 0.0
    if atr <= 0:
        return False

    open_px = float(curr["open"])
    high_px = float(curr["high"])
    low_px = float(curr["low"])
    close_px = float(curr["close"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])

    touch_tol = max(0.55, 0.20 * atr)
    ema21_safe_buf = max(0.40, 0.15 * atr)
    max_close_pierce = max(1.10, 0.38 * atr)
    prior_bars = sub_df.iloc[-6:-1]

    if direction == "buy":
        is_retrace_bar = close_px <= open_px
        touches_ema9 = low_px <= (ema9 + touch_tol)
        holds_above_ema21 = (low_px > (ema21 + ema21_safe_buf)) and (close_px > (ema21 + ema21_safe_buf))
        close_near_ema9 = close_px >= (ema9 - max_close_pierce)
        had_prior_push = float(prior_bars["high"].max()) >= (ema9 + max(1.20, 0.40 * atr))
        return is_retrace_bar and touches_ema9 and holds_above_ema21 and close_near_ema9 and had_prior_push

    # direction == "sell"
    is_retrace_bar = close_px >= open_px
    touches_ema9 = high_px >= (ema9 - touch_tol)
    holds_below_ema21 = (high_px < (ema21 - ema21_safe_buf)) and (close_px < (ema21 - ema21_safe_buf))
    close_near_ema9 = close_px <= (ema9 + max_close_pierce)
    had_prior_push = float(prior_bars["low"].min()) <= (ema9 - max(1.20, 0.40 * atr))
    return is_retrace_bar and touches_ema9 and holds_below_ema21 and close_near_ema9 and had_prior_push


def _is_ema9_bounce_confirm_candle(sub_df: pd.DataFrame, direction: str) -> bool:
    """
    Tahap 2 — Cek apakah candle terakhir adalah candle pantulan pertama yang kembali searah tren
    dan tutup di sisi valid EMA 9 tepat 1–2 candle setelah Tahap 1 (tanpa menunggu SAR flip dulu).
    """
    if len(sub_df) < 17 or _strong_3ema_trend_dir(sub_df) != direction:
        return False

    curr = sub_df.iloc[-1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 0.0
    if atr <= 0:
        return False

    open_px = float(curr["open"])
    high_px = float(curr["high"])
    low_px = float(curr["low"])
    close_px = float(curr["close"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    body = abs(close_px - open_px)
    ema21_safe_buf = max(0.30, 0.10 * atr)

    if direction == "buy":
        valid_bounce = (
            close_px > open_px
            and close_px > ema9
            and low_px > (ema21 + ema21_safe_buf)
            and body >= (0.15 * atr)
            and (close_px - ema9) <= max(5.50, 1.50 * atr)
        )
    else:
        valid_bounce = (
            close_px < open_px
            and close_px < ema9
            and high_px < (ema21 - ema21_safe_buf)
            and body >= (0.15 * atr)
            and (ema9 - close_px) <= max(5.50, 1.50 * atr)
        )

    if not valid_bounce:
        return False

    # Pastikan tepat 1 candle sebelumnya adalah Tahap 1, ATAU 2 candle sebelumnya Tahap 1
    # dengan candle di antaranya masih koreksi/jeda (bukan sudah konfirmasi pantulan).
    prev1_is_pb = _is_ema9_pullback_candle(sub_df.iloc[:-1], direction)
    if prev1_is_pb:
        return True

    prev2_is_pb = _is_ema9_pullback_candle(sub_df.iloc[:-2], direction)
    if not prev2_is_pb:
        return False

    prev1 = sub_df.iloc[-2]
    prev1_atr = float(prev1["atr"]) if (not pd.isna(prev1["atr"]) and prev1["atr"] > 0) else atr
    prev1_body = abs(float(prev1["close"]) - float(prev1["open"]))
    if direction == "buy":
        prev1_already_bounced = (
            float(prev1["close"]) > float(prev1["open"])
            and float(prev1["close"]) > float(prev1["ema9"])
            and prev1_body >= (0.15 * prev1_atr)
        )
        prev1_held_ema21 = float(prev1["low"]) > (float(prev1["ema21"]) + ema21_safe_buf)
    else:
        prev1_already_bounced = (
            float(prev1["close"]) < float(prev1["open"])
            and float(prev1["close"]) < float(prev1["ema9"])
            and prev1_body >= (0.15 * prev1_atr)
        )
        prev1_held_ema21 = float(prev1["high"]) < (float(prev1["ema21"]) - ema21_safe_buf)

    return (not prev1_already_bounced) and prev1_held_ema21


def detect_ema9_pullback_m5(df: pd.DataFrame):
    """
    Deteksi Pre-Alert Pullback EMA 9 searah tren kuat (tanpa menunggu titik SAR berbalik):
    Hanya mengirim PRE-ALERT saat candle koreksi pertama kali menyentuh EMA 9 & bertahan aman
    sebelum EMA 21 (anti-spam). Tidak mengirim sinyal konfirmasi lanjutan.
    Return: (title, detail, direction, signal_kind)
    """
    strong_dir = _strong_3ema_trend_dir(df)
    if not strong_dir:
        return None

    # Hanya kirim PRE-ALERT saat candle koreksi pertama kali menyentuh EMA 9 (anti-spam)
    if _is_ema9_pullback_candle(df, strong_dir) and (not _is_ema9_pullback_candle(df.iloc[:-1], strong_dir)):
        if strong_dir == "buy":
            return (
                "🟡 <b>PRE-ALERT PULLBACK EMA 9 BUY</b>",
                "",
                "buy",
                "ema9_pullback_prealert",
            )
        return (
            "🟠 <b>PRE-ALERT PULLBACK EMA 9 SELL</b>",
            "",
            "sell",
            "ema9_pullback_prealert",
        )

    return None


def _had_recent_ema9_bounce_without_ema21_touch(df: pd.DataFrame, direction: str, lookback: int = 4) -> bool:
    """
    Cek apakah dalam 1..lookback candle sebelumnya sudah terpicu KONFIRMASI PANTULAN EMA 9
    searah `direction` dan setelahnya harga tidak pernah koreksi menyentuh EMA 21.
    Dipakai agar Flip SAR / Pre-Alert SAR yang telat sesaat setelah pantulan EMA 9 tidak dobel.
    """
    n = len(df)
    if n < 20:
        return False

    for back in range(1, min(lookback, n - 17) + 1):
        sub = df.iloc[:-back]
        if _is_ema9_bounce_confirm_candle(sub, direction):
            after_bars = df.iloc[-back:]
            touched_ema21 = False
            for _, row in after_bars.iterrows():
                bar_atr = float(row["atr"]) if (not pd.isna(row["atr"]) and row["atr"] > 0) else 1.0
                buf = max(0.35, 0.12 * bar_atr)
                if direction == "buy" and float(row["low"]) <= float(row["ema21"]) + buf:
                    touched_ema21 = True
                    break
                if direction == "sell" and float(row["high"]) >= float(row["ema21"]) - buf:
                    touched_ema21 = True
                    break
            if not touched_ema21:
                return True
    return False


# ==================== DETEKSI SINYAL SAR M5 ====================

def _is_weak_counter_trend_sar(df: pd.DataFrame, sar_dir: str, sideways: bool) -> bool:
    """
    Saring Flip SAR / Pre-Alert SAR lawan tren yang masih terlalu dini/lemah:
    hanya ditahan bila pasar aktif, 3 EMA masih kuat & renggang, harga belum menyentuh EMA 21,
    DAN Close candle terakhir BELUM menembus EMA 9 ke arah calon flip.
    Begitu Close sudah menembus EMA 9 searah calon flip, atau harga menyentuh EMA 21,
    atau EMA mulai merapat -> langsung lolos penuh agar Pre-Alert SAR tidak terlambat.
    """
    if sideways:
        return False

    strong_dir = _strong_3ema_trend_dir(df)
    if not strong_dir or sar_dir == strong_dir:
        return False

    curr = df.iloc[-1]
    prev1 = df.iloc[-2]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 1.0
    ema21_buf = max(0.35, 0.12 * atr)

    if strong_dir == "buy":
        crossed_ema9 = float(curr["close"]) < float(curr["ema9"])
        touched_ema21 = min(float(curr["low"]), float(prev1["low"])) <= (float(curr["ema21"]) + ema21_buf)
        return not (crossed_ema9 or touched_ema21)

    crossed_ema9 = float(curr["close"]) > float(curr["ema9"])
    touched_ema21 = max(float(curr["high"]), float(prev1["high"])) >= (float(curr["ema21"]) - ema21_buf)
    return not (crossed_ema9 or touched_ema21)


def _has_wide_box_room(
    close_px: float,
    direction: str,
    atr: float,
    box_low: float,
    box_high: float,
    min_pts: float,
    min_atr_mult: float,
) -> bool:
    """
    Di fase Sideways Lebar, pastikan masih ada ruang gerak yang aman ke dinding kotak berlawanan
    agar tidak memberi sinyal BUY tepat di bawah atap kotak atau SELL tepat di atas lantai kotak.
    """
    if box_high <= box_low or atr <= 0:
        return True
    req_room = max(min_pts, min_atr_mult * atr)
    if direction == "buy":
        return (box_high - close_px) >= req_room
    return (close_px - box_low) >= req_room


def _eval_sar_prealert_bar(
    sub_df: pd.DataFrame,
    next_sar_val: float,
    target_dir: str,
    active_flag=None,
    sideways: bool = False,
    sideways_wide: bool = False,
    box_low: float = 0.0,
    box_high: float = 0.0,
    verbose: bool = False,
) -> bool:
    """
    Evaluasi apakah candle terakhir pada `sub_df` memenuhi syarat PRE-ALERT SAR AKAN BERUBAH
    searah `target_dir` ("buy" | "sell"):
    - Lapis 1 (dekat / sudah menyentuh proyeksi flip): dist_to_flip <= min(4.8, max(1.8, 0.85 * ATR))
    - Lapis 2 (aba-aba awal): dist_to_flip <= min(6.5, max(3.5, 1.45 * ATR)),
      warna candle searah calon flip, Close sudah menyeberang EMA 9, dan body >= 0.20 * ATR.
    - Wajib mendekat ke titik flip & tidak ditolak pin-bar ekstrem (> 70% rentang).
    - Di Sideways Lebar: wajib masih ada sisa ruang >= max(3.5, 0.90 * ATR) ke dinding kotak lawan.
    """
    if len(sub_df) < 4:
        return False
    if sideways and (not sideways_wide):
        return False

    curr = sub_df.iloc[-1]
    prev1 = sub_df.iloc[-2]
    atr = float(curr["atr"]) if not pd.isna(curr["atr"]) else 0.0
    if atr <= 0 or pd.isna(next_sar_val):
        return False

    curr_bull = bool(curr["psar_bull"])
    if target_dir == "buy" and curr_bull:
        return False
    if target_dir == "sell" and (not curr_bull):
        return False

    # Filter pengaman: di pasar aktif hanya tahan bila lawan 3 EMA kuat & belum tembus EMA 9/21
    if not sideways:
        if _is_weak_counter_trend_sar(sub_df, target_dir, sideways=False):
            if verbose:
                print(f"Pre-Alert SAR {target_dir.upper()} ditahan: lawan tren 3 EMA kuat & belum tembus EMA 9/21.")
            return False
    else:
        # Sideways Lebar: pastikan tidak mepet atap (BUY) atau mepet lantai (SELL)
        if not _has_wide_box_room(
            float(curr["close"]), target_dir, atr, box_low, box_high, min_pts=3.5, min_atr_mult=0.90
        ):
            if verbose:
                print(f"Pre-Alert SAR {target_dir.upper()} ditahan: terlalu dekat batas kotak sideways lebar.")
            return False

    open_px = float(curr["open"])
    high_px = float(curr["high"])
    low_px = float(curr["low"])
    close_px = float(curr["close"])
    ema9 = float(curr["ema9"])
    candle_range = max(0.01, high_px - low_px)
    body = abs(close_px - open_px)

    near_limit = min(4.8, max(1.8, 0.85 * atr))
    early_limit = min(6.5, max(3.5, 1.45 * atr))

    if target_dir == "buy":
        dist_to_flip = float(next_sar_val) - close_px
        prev_dist = float(curr["psar"]) - float(prev1["close"])
        upper_wick = high_px - max(open_px, close_px)
        wick_ok = upper_wick <= (0.70 * candle_range)
        approaching = (
            (close_px >= open_px)
            or (high_px >= float(prev1["high"]))
            or (dist_to_flip < prev_dist)
        )
        near_hit = dist_to_flip <= near_limit
        early_hit = (
            (dist_to_flip <= early_limit)
            and (close_px > open_px)
            and (close_px > ema9)
            and (body >= (0.20 * atr))
        )
        return bool((near_hit or early_hit) and approaching and wick_ok)

    # target_dir == "sell"
    dist_to_flip = close_px - float(next_sar_val)
    prev_dist = float(prev1["close"]) - float(curr["psar"])
    lower_wick = min(open_px, close_px) - low_px
    wick_ok = lower_wick <= (0.70 * candle_range)
    approaching = (
        (close_px <= open_px)
        or (low_px <= float(prev1["low"]))
        or (dist_to_flip < prev_dist)
    )
    near_hit = dist_to_flip <= near_limit
    early_hit = (
        (dist_to_flip <= early_limit)
        and (close_px < open_px)
        and (close_px < ema9)
        and (body >= (0.20 * atr))
    )
    return bool((near_hit or early_hit) and approaching and wick_ok)


def detect_sar_m5_signal(
    df: pd.DataFrame,
    next_sar: float,
    active_flag=None,
    sideways: bool = False,
    sideways_wide: bool = False,
    box_low: float = 0.0,
    box_high: float = 0.0,
    prev_sideways: bool = False,
    prev_sideways_wide: bool = False,
):
    """
    Fokus utama Flip SAR (untuk siap entri di awal SAR Titik 1 atau Titik 2):
    1. PRE-ALERT SAR (2 lapis) sebelum SAR pindah, aktif di Pasar Aktif DAN Sideways Lebar
       (dengan pengaman sisa ruang ke dinding kotak di Sideways Lebar).
    2. PENGAMAN ANTI-TERLAMBAT (SAR TITIK KE-1):
       - Jika 1–2 candle sebelumnya SUDAH mengirim Pre-Alert SAR searah -> HENING (tidak dobel).
       - Jika SAR langsung melompat pindah dalam 1 candle kencang tanpa sempat Pre-Alert sebelumnya
         -> kirim `SAR M5 TITIK KE-1: PINDAH KE BUY/SELL (Siap SAR 1–2)` agar langsung siap
         entri di akhir Titik 1 / awal Titik 2.
    3. Di Sideways Sempit -> hening total.
    Return: (title, detail, direction, signal_kind) | None
    """
    if sideways and (not sideways_wide):
        return None
    if len(df) < 5:
        return None

    curr = df.iloc[-1]
    prev1 = df.iloc[-2]
    atr = float(curr["atr"]) if not pd.isna(curr["atr"]) else 0.0
    if atr <= 0:
        return None

    curr_bull = bool(curr["psar_bull"])
    prev1_bull = bool(prev1["psar_bull"])
    prev_flag = None if prev_sideways else _check_flag_setup(df.iloc[:-1])

    def _bar_actually_prealerted(sub_df: pd.DataFrame, target_dir: str, flag_obj) -> bool:
        """
        Cek apakah candle terakhir di `sub_df` benar-benar sempat masuk ke jalur Pre-Alert SAR:
        - Candle yang merupakan candle FLIP SAR (`psar_bull[-1] != psar_bull[-2]`) tidak pernah
          menjalankan jalur Pre-Alert SAR (melainkan jalur Titik ke-1), sehingga tidak boleh
          dianggap sudah mengirim Pre-Alert arah sebaliknya (mencegah gocekan SAR 1–2 candle
          menelan sinyal balik arah searah tren).
        """
        if len(sub_df) < 5:
            return False
        if bool(sub_df["psar_bull"].iloc[-1]) != bool(sub_df["psar_bull"].iloc[-2]):
            return False
        _, _, sub_next_sar = calculate_psar(sub_df, start=0.02, inc=0.02, max_af=0.20)
        return _eval_sar_prealert_bar(
            sub_df,
            sub_next_sar,
            target_dir,
            active_flag=flag_obj,
            sideways=prev_sideways,
            sideways_wide=prev_sideways_wide,
            box_low=box_low,
            box_high=box_high,
            verbose=False,
        )

    # --- 1. PENGAMAN ANTI-TERLAMBAT: SAR BARU RESMI PINDAH (TITIK KE-1) ---
    if prev1_bull != curr_bull:
        flip_dir = "buy" if curr_bull else "sell"

        # Cek apakah 1 atau 2 candle sebelumnya benar-benar mengirim Pre-Alert SAR searah (anti-dobel)
        prev1_already_pre = _bar_actually_prealerted(df.iloc[:-1], flip_dir, prev_flag)
        prev2_already_pre = False
        if (not prev1_already_pre) and len(df) >= 7:
            prev2_bull = bool(df["psar_bull"].iloc[-3])
            if prev2_bull == prev1_bull:
                prev2_flag = None if prev_sideways else _check_flag_setup(df.iloc[:-2])
                prev2_already_pre = _bar_actually_prealerted(df.iloc[:-2], flip_dir, prev2_flag)

        if prev1_already_pre or prev2_already_pre:
            return None

        if (not sideways) and _is_weak_counter_trend_sar(df, flip_dir, sideways=False):
            print(f"SAR Titik ke-1 {flip_dir.upper()} ditahan: lawan tren 3 EMA kuat & belum tembus EMA 9/21.")
            return None
        if sideways and sideways_wide:
            if not _has_wide_box_room(
                float(curr["close"]), flip_dir, atr, box_low, box_high, min_pts=3.0, min_atr_mult=0.80
            ):
                print(f"SAR Titik ke-1 {flip_dir.upper()} ditahan: terlalu dekat batas kotak sideways lebar.")
                return None

        if flip_dir == "buy":
            return (
                "🟢 <b>SAR M5 TITIK KE-1: PINDAH KE BUY (Siap SAR 1–2)</b>",
                "",
                "buy",
                "sar_flip_dot1",
            )
        return (
            "🔴 <b>SAR M5 TITIK KE-1: PINDAH KE SELL (Siap SAR 1–2)</b>",
            "",
            "sell",
            "sar_flip_dot1",
        )

    # --- 2. PRE-ALERT SAR (2 LAPIS): SAR AKAN SEGERA BERUBAH ---
    target_dir = "buy" if (not curr_bull) else "sell"
    curr_pre = _eval_sar_prealert_bar(
        df,
        next_sar,
        target_dir,
        active_flag=active_flag,
        sideways=sideways,
        sideways_wide=sideways_wide,
        box_low=box_low,
        box_high=box_high,
        verbose=True,
    )
    if not curr_pre:
        return None

    prev1_already_pre = _bar_actually_prealerted(df.iloc[:-1], target_dir, prev_flag)
    if prev1_already_pre:
        print(f"Pre-Alert SAR {target_dir.upper()} ditahan: sudah terkirim di candle sebelumnya.")
        return None

    if target_dir == "buy":
        return (
            "🟡 <b>PRE-ALERT SAR M5: AKAN BERUBAH KE BUY</b>",
            "",
            "buy",
            "sar_prealert",
        )
    return (
        "🟠 <b>PRE-ALERT SAR M5: AKAN BERUBAH KE SELL</b>",
        "",
        "sell",
        "sar_prealert",
    )


# ==================== EVALUASI POTENSI TITIK KE-2 SAR ====================

def _historical_dot2_pullback_ratio(df: pd.DataFrame) -> float:
    """Hitung median rasio koreksi (poin / ATR) di candle Titik ke-2 dari riwayat flip SAR terbaru."""
    if len(df) < 30:
        return 0.28

    bulls = df["psar_bull"].tolist()
    opens = df["open"].tolist()
    highs = df["high"].tolist()
    lows = df["low"].tolist()
    atrs = df["atr"].tolist()

    ratios = []
    for i in range(15, len(df) - 1):
        if bulls[i] != bulls[i - 1]:
            bar_atr = atrs[i]
            if pd.isna(bar_atr) or bar_atr <= 0:
                continue
            if bulls[i]:  # Flip ke BUY -> koreksi Titik ke-2 diukur turun dari open
                pb = max(0.0, opens[i + 1] - lows[i + 1])
            else:         # Flip ke SELL -> koreksi Titik ke-2 diukur naik dari open
                pb = max(0.0, highs[i + 1] - opens[i + 1])
            ratios.append(pb / bar_atr)

    if len(ratios) < 4:
        return 0.28

    med = float(pd.Series(ratios).median())
    return max(0.15, min(0.55, med))


def _get_target_ema_text(curr, direction: str, est_pb: float) -> str:
    """Cari level EMA terdekat di arah koreksi sebagai area tunggu entri."""
    close_px = float(curr["close"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])

    if direction == "buy":
        below = [
            (name, val)
            for name, val in [("EMA 9", ema9), ("EMA 21", ema21), ("EMA 50", ema50)]
            if val <= close_px
        ]
        if not below:
            return f"EMA 9 ({ema9:.2f})"
        below.sort(key=lambda x: x[1], reverse=True)
        first_name, first_val = below[0]
        if len(below) > 1 and est_pb > ((close_px - first_val) + 0.50):
            sec_name, sec_val = below[1]
            return f"{first_name} ({first_val:.2f}) / {sec_name} ({sec_val:.2f})"
        return f"{first_name} ({first_val:.2f})"

    above = [
        (name, val)
        for name, val in [("EMA 9", ema9), ("EMA 21", ema21), ("EMA 50", ema50)]
        if val >= close_px
    ]
    if not above:
        return f"EMA 9 ({ema9:.2f})"
    above.sort(key=lambda x: x[1])
    first_name, first_val = above[0]
    if len(above) > 1 and est_pb > ((first_val - close_px) + 0.50):
        sec_name, sec_val = above[1]
        return f"{first_name} ({first_val:.2f}) / {sec_name} ({sec_val:.2f})"
    return f"{first_name} ({first_val:.2f})"


def assess_dot2_sar_potential(df: pd.DataFrame, direction: str, sideways: bool = False) -> str:
    """
    Klasifikasi potensi pergerakan di Titik SAR ke-2 (khusus saat Titik ke-1 baru tutup):
    1. Langsung lanjut (0 - 0.49 poin)
    2. Koreksi dulu sedikit (0.5 - 1.49 poin)
    3. Koreksi sedang (1.5 - 2.5 poin)
    4. Koreksi dalam (> 2.5 poin)
    5. Jangan masuk (veto berat)
    """
    curr = df.iloc[-1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 1.0

    candle_range = float(curr["high"] - curr["low"])
    body = abs(float(curr["close"] - curr["open"]))
    body_ratio = (body / candle_range) if candle_range > 0 else 0.0
    dist_sar = abs(float(curr["close"] - curr["psar"]))
    sar_ratio = dist_sar / atr
    ema_spread = abs(float(curr["ema9"] - curr["ema50"]))
    ema9_21_gap = abs(float(curr["ema9"] - curr["ema21"]))
    ema_gap_ok = (not sideways) and (ema9_21_gap >= max(0.60, 0.25 * atr))
    dir_word = "NAIK" if direction == "buy" else "TURUN"

    consec_same = 0
    for idx in range(len(df) - 1, max(-1, len(df) - 9), -1):
        bar = df.iloc[idx]
        if direction == "buy" and bar["close"] >= bar["open"]:
            consec_same += 1
        elif direction == "sell" and bar["close"] <= bar["open"]:
            consec_same += 1
        else:
            break

    if direction == "buy":
        lead_wick = float(curr["high"] - max(curr["open"], curr["close"]))
        dist_ema9 = max(0.0, float(curr["close"] - curr["ema9"]))
        close_on_valid_side = curr["close"] >= curr["ema9"]

        aligned_3ema = (curr["ema9"] > curr["ema21"] > curr["ema50"]) and ema_gap_ok
        against_3ema = (curr["ema9"] < curr["ema21"] < curr["ema50"]) and (
            ema_spread >= max(2.5, 0.80 * atr)
        )
        wall_21_dead = (
            curr["ema21"] >= curr["open"]
            and (curr["ema21"] - curr["close"]) >= -0.15 * atr
            and (curr["ema21"] - curr["close"]) <= 0.35 * atr
        )
        wall_50_dead = (
            curr["ema50"] >= curr["open"]
            and (curr["ema50"] - curr["close"]) >= -0.15 * atr
            and (curr["ema50"] - curr["close"]) <= 0.35 * atr
        )
        near_wall = (
            (curr["ema21"] > curr["close"] and 0.35 * atr < (curr["ema21"] - curr["close"]) <= 0.85 * atr)
            or (curr["ema50"] > curr["close"] and 0.35 * atr < (curr["ema50"] - curr["close"]) <= 0.85 * atr)
        )
    else:
        lead_wick = float(min(curr["open"], curr["close"]) - curr["low"])
        dist_ema9 = max(0.0, float(curr["ema9"] - curr["close"]))
        close_on_valid_side = curr["close"] <= curr["ema9"]

        aligned_3ema = (curr["ema9"] < curr["ema21"] < curr["ema50"]) and ema_gap_ok
        against_3ema = (curr["ema9"] > curr["ema21"] > curr["ema50"]) and (
            ema_spread >= max(2.5, 0.80 * atr)
        )
        wall_21_dead = (
            curr["ema21"] <= curr["open"]
            and (curr["close"] - curr["ema21"]) >= -0.15 * atr
            and (curr["close"] - curr["ema21"]) <= 0.35 * atr
        )
        wall_50_dead = (
            curr["ema50"] <= curr["open"]
            and (curr["close"] - curr["ema50"]) >= -0.15 * atr
            and (curr["close"] - curr["ema50"]) <= 0.35 * atr
        )
        near_wall = (
            (curr["ema21"] < curr["close"] and 0.35 * atr < (curr["close"] - curr["ema21"]) <= 0.85 * atr)
            or (curr["ema50"] < curr["close"] and 0.35 * atr < (curr["close"] - curr["ema50"]) <= 0.85 * atr)
        )

    hit_wall_dead = wall_21_dead or wall_50_dead
    wick_ratio = (lead_wick / candle_range) if candle_range > 0 else 0.0
    ext_ratio = dist_ema9 / atr
    size_ratio = candle_range / atr
    overextended = (ext_ratio >= 0.80) or (size_ratio >= 1.55)

    # ---------- 1. CEK SYARAT VETO BERAT ----------
    severe_veto = []

    if (consec_same >= 4 and sar_ratio >= 2.80 and ext_ratio >= 0.80) or (
        sar_ratio >= 3.50 and ext_ratio >= 0.80
    ):
        severe_veto.append(
            f"kelelahan {consec_same} candle searah &amp; jarak SAR {dist_sar:.2f} poin ({sar_ratio:.1f}x ATR)"
        )

    if sideways and body_ratio < 0.25:
        severe_veto.append("sideways dengan candle 1 ragu/doji")

    if severe_veto:
        return f"⛔ <b>JANGAN MASUK</b> — {', '.join(severe_veto)}"

    # ---------- 2. ESTIMASI POIN KOREKSI DI TITIK KE-2 ----------
    base_ratio = _historical_dot2_pullback_ratio(df)
    mult = 1.0
    notes = []

    if aligned_3ema:
        mult *= 0.55
        notes.append("searah 3 EMA")
    elif against_3ema:
        mult *= 1.45
        notes.append("lawan 3 EMA")
    else:
        notes.append("EMA transisi")

    if wick_ratio <= 0.12 and body_ratio >= 0.65 and not overextended:
        mult *= 0.50
        notes.append("tutup solid")
    elif wick_ratio <= 0.25:
        mult *= 0.85
    elif wick_ratio < 0.38:
        mult *= 1.25
        notes.append("ada ekor sedang")
    else:
        mult *= 1.75
        notes.append("ekor penolakan cukup panjang")

    hugging_ema9 = close_on_valid_side and (ext_ratio <= 0.12)

    if hugging_ema9:
        mult *= 0.45
        notes.append("harga sudah di EMA 9")
    elif ext_ratio <= 0.40:
        mult *= 0.85
    elif ext_ratio <= 0.75:
        mult *= 1.05
    elif ext_ratio <= 1.15:
        mult *= 1.45
        notes.append("agak jauh dari EMA 9")
    else:
        mult *= 1.90
        notes.append("sangat melar dari EMA 9")

    if not hugging_ema9:
        if size_ratio <= 1.10:
            mult *= 0.90
        elif size_ratio <= 1.50:
            mult *= 1.25
            notes.append("candle 1 agak panjang")
        else:
            mult *= 1.65
            notes.append("candle 1 terlalu panjang")

    if hit_wall_dead:
        mult *= 1.65
        notes.append("dekat tembok EMA 21/50")
    elif near_wall:
        mult *= 1.25
        notes.append("mendekati EMA 21/50")

    if consec_same >= 4:
        mult *= 1.40
        notes.append(f"{consec_same} candle searah")

    if sideways:
        mult *= 1.20

    if sar_ratio >= 2.80:
        mult *= 1.35
        notes.append("jarak SAR lebar")

    raw_est = max(0.0, atr * base_ratio * mult)
    ema9_gap = abs(float(curr["close"]) - float(curr["ema9"]))
    if close_on_valid_side and (not hugging_ema9) and (raw_est >= 0.50 or ema9_gap >= 2.50):
        raw_est = max(raw_est, ema9_gap)

    est_pb = round(raw_est, 2)
    note_str = ", ".join(notes[:3])
    target_ema = _get_target_ema_text(curr, direction, est_pb)
    action_text = (
        f"Harga sudah di <b>EMA 9 ({curr['ema9']:.2f})</b> (pantau pantulan)"
        if hugging_ema9
        else f"Tunggu di <b>{target_ema}</b>"
    )

    # ---------- 3. MAPPING KE 4 KATEGORI KOREKSI ----------
    if est_pb < 0.50:
        return (
            f"🟢 <b>LANGSUNG LANJUT {dir_word} (0 – 0,49 poin)</b> — "
            f"Bisa langsung masuk | Est. ~{est_pb:.2f} poin ({note_str})"
        )
    if est_pb < 1.50:
        return (
            f"🟡 <b>KOREKSI DULU SEDIKIT (0,5 – 1,49 poin)</b> — "
            f"{action_text} | Est. ~{est_pb:.2f} poin ({note_str})"
        )
    if est_pb <= 2.50:
        return (
            f"🟠 <b>KOREKSI SEDANG (1,5 – 2,5 poin)</b> — "
            f"{action_text} | Est. ~{est_pb:.2f} poin ({note_str})"
        )
    return (
        f"🔴 <b>KOREKSI DALAM (&gt; 2,5 poin)</b> — "
        f"{action_text} | Est. ~{est_pb:.2f} poin ({note_str})"
    )


# ==================== TELEGRAM & MAIN ====================

def send_telegram(message: str):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": CHAT_ID,
        "text": message,
        "parse_mode": "HTML",
    }
    resp = requests.post(url, json=payload, timeout=15)
    resp.raise_for_status()


def format_candle_range_wib(dt_val: pd.Timestamp) -> str:
    end_dt = dt_val + pd.Timedelta(minutes=5)
    return f"{dt_val.strftime('%d-%m-%Y %H:%M')}–{end_dt.strftime('%H:%M')} WIB"


def _append_trend_alignment_tag(title: str, signal_dir: str, trend_dir: str) -> str:
    """Tempelkan status searah / berlawanan tren langsung di judul sinyal (Opsi B)."""
    tag = "✅ Searah Tren" if signal_dir == trend_dir else "⚠️ Berlawanan Tren"
    return f"{title} <b>({tag})</b>"


def main():
    df_raw = get_xau_data(interval=INTERVAL, outputsize=400)
    df, next_sar = add_indicators(df_raw)
    curr = df.iloc[-1]

    sw_info = evaluate_sideways_lifecycle(df)
    sideways = sw_info["curr_sideways"]
    sideways_wide = bool(sw_info.get("is_wide", False))
    sw_reason = sw_info["sw_reason"]
    breakout_note = sw_info["breakout_note"]
    box_low = float(sw_info["box_low"])
    box_high = float(sw_info["box_high"])

    trend_dir, trend_display = determine_market_trend(df)
    # Pullback EMA 9 & Struktur Istirahat (Flag) dinonaktifkan sementara
    active_flag = None

    # 1. Notifikasi siklus SIDEWAYS: AWAL TERBENTUK (Sempit/Lebar) & TERTUTUP/BERAKHIR (Breakout / Alami)
    sw_event_signal = build_sideways_event_signal(sw_info)

    # 2. Deteksi sinyal utama (Hanya fokus Flip SAR; Pullback EMA 9, Flag & Pre-Alert Breakout dimatikan sementara):
    # - Saat SIDEWAYS SEMPIT : hening total sampai sideways berakhir.
    # - Saat SIDEWAYS LEBAR  : tetap pantau Pre-Alert SAR / SAR Titik ke-1 (kecuali di candle awal sideways).
    # - Saat PASAR AKTIF     : Pre-Alert SAR / SAR Titik ke-1.
    signal = None
    if sideways:
        if sideways_wide and sw_info.get("event") != "started":
            signal = detect_sar_m5_signal(
                df,
                next_sar,
                active_flag=None,
                sideways=True,
                sideways_wide=True,
                box_low=box_low,
                box_high=box_high,
                prev_sideways=bool(sw_info.get("prev_sideways", False)),
                prev_sideways_wide=bool(sw_info.get("prev_is_wide", False)),
            )
    else:
        signal = detect_sar_m5_signal(
            df,
            next_sar,
            active_flag=None,
            sideways=False,
            sideways_wide=False,
            box_low=box_low,
            box_high=box_high,
            prev_sideways=bool(sw_info.get("prev_sideways", False)),
            prev_sideways_wide=bool(sw_info.get("prev_is_wide", False)),
        )

    candle_range = format_candle_range_wib(curr["datetime"])
    sar_pos = "Bullish / BUY (Di bawah candle)" if bool(curr["psar_bull"]) else "Bearish / SELL (Di atas candle)"

    if sideways:
        sw_mode_tag = "LEBAR — SAR Aktif" if sideways_wide else "SEMPIT — Hening"
        sw_text = f"⚠️ SEDANG SIDEWAYS [{sw_mode_tag}] ({sw_reason})"
    elif breakout_note:
        sw_text = f"✅ TIDAK SIDEWAYS ({breakout_note})"
    else:
        sw_text = "✅ TIDAK SIDEWAYS (Pasar Aktif)"

    if sideways:
        sw_banner = (
            "⚠️ <b>PERINGATAN: SIDEWAYS LEBAR (SAR Aktif)</b>\n"
            if sideways_wide
            else "⚠️ <b>PERINGATAN: SIDEWAYS SEMPIT (Hening)</b>\n"
        )
    else:
        sw_banner = ""

    atr_val = float(curr["atr"])
    if atr_val < 4.0:
        atr_label = "<b>(Jauh)</b>"
    elif atr_val <= 5.0:
        atr_label = "<b>(Normal)</b>"
    else:
        atr_label = "<b>(Rapat)</b>"

    atr_top_line = f"ATR(14): {curr['atr']:.2f} {atr_label}"

    # Kirim notifikasi SIDEWAYS AWAL TERBENTUK / SIDEWAYS TERTUTUP BERAKHIR
    if sw_event_signal:
        sw_title, sw_detail = sw_event_signal
        extra_sig_block = ""
        adx_bottom_line = f"ADX(14): {curr['adx']:.1f} | {atr_top_line}"
        if sw_info.get("event") in ("ended_breakout", "ended_natural") and signal is not None:
            s_title, _s_detail, s_dir, s_kind = signal
            s_title_tagged = _append_trend_alignment_tag(s_title, s_dir, trend_dir)
            s_entry = calculate_data_driven_entry(
                df=df,
                signal_direction=s_dir,
                signal_kind=s_kind,
                next_sar=next_sar,
                sw_info=sw_info,
                trend_dir=trend_dir,
                active_flag=None,
            )
            s_sep = "" if s_entry.startswith("\n") else " "
            extra_sig_block = (
                f"\n\n{s_title_tagged}\n"
                f"Arah Tren: {trend_display}\n"
                f"{atr_top_line}\n"
                f"Titik Entri {s_dir.upper()}:{s_sep}{s_entry}"
            )
            adx_bottom_line = f"ADX(14): {curr['adx']:.1f}"

        sw_msg = (
            f"Status Sideways: {sw_text}\n\n"
            f"{sw_title}\n"
            f"{sw_detail}"
            f"{extra_sig_block}\n\n"
            f"Pair: <b>{SYMBOL} (M5)</b>\n"
            f"Close M5: <b>{curr['close']:.2f}</b>\n"
            f"SAR Saat Ini: <b>{curr['psar']:.2f}</b> ({sar_pos})\n"
            f"EMA 9 / 21 / 50: {curr['ema9']:.2f} / {curr['ema21']:.2f} / {curr['ema50']:.2f}\n"
            f"{adx_bottom_line}\n"
            f"Candle: {candle_range}"
        )
        send_telegram(sw_msg)
        print(f"Notifikasi Siklus Sideways terkirim: {sw_title} (event={sw_info.get('event')})")
        return

    # Kirim sinyal PRE-ALERT SAR / SAR TITIK KE-1 jika ada
    if signal:
        title, _detail, direction, signal_kind = signal
        title_tagged = _append_trend_alignment_tag(title, direction, trend_dir)
        entry_text = calculate_data_driven_entry(
            df=df,
            signal_direction=direction,
            signal_kind=signal_kind,
            next_sar=next_sar,
            sw_info=sw_info,
            trend_dir=trend_dir,
            active_flag=None,
        )
        entry_sep = "" if entry_text.startswith("\n") else " "
        box_line = (
            f"Kotak Sideways Lebar: <b>{box_low:.2f} – {box_high:.2f}</b> (lebar {box_high - box_low:.2f} poin)\n"
            if (sideways and sideways_wide)
            else ""
        )
        msg = (
            f"Status Sideways: {sw_text}\n\n"
            f"{title_tagged}\n"
            f"Arah Tren: {trend_display}\n"
            f"{atr_top_line}\n"
            f"Titik Entri {direction.upper()}:{entry_sep}{entry_text}\n\n"
            f"{box_line}"
            f"Pair: <b>{SYMBOL} (M5)</b>\n"
            f"Close M5: <b>{curr['close']:.2f}</b>\n"
            f"SAR Saat Ini: <b>{curr['psar']:.2f}</b> ({sar_pos})\n"
            f"EMA 9 / 21 / 50: {curr['ema9']:.2f} / {curr['ema21']:.2f} / {curr['ema50']:.2f}\n"
            f"ADX(14): {curr['adx']:.1f}\n"
            f"Candle: {candle_range}"
        )
        send_telegram(msg)
        print(f"Sinyal M5 terkirim: {title_tagged} | Kind={signal_kind} | Sideways={sideways} (Wide={sideways_wide}) | Tren={trend_dir}")
        return

    if TEST_MODE:
        curr_dir = "buy" if bool(curr["psar_bull"]) else "sell"
        sample_kind = "sar_flip"
        sample_dir = curr_dir

        sample_entry = calculate_data_driven_entry(
            df=df,
            signal_direction=sample_dir,
            signal_kind=sample_kind,
            next_sar=next_sar,
            sw_info=sw_info,
            trend_dir=trend_dir,
            active_flag=None,
        )
        fvg_m15_text = _format_nearest_fvg_m15_text(df, sample_dir, atr_val)
        box_label = (
            ("Kotak Sideways Lebar" if sideways_wide else "Kotak Sideways Sempit")
            if sw_info.get("box_locked")
            else "Kotak 10 Candle"
        )
        sample_sep = "" if sample_entry.startswith("\n") else " "
        test_title = _append_trend_alignment_tag(
            "ℹ️ <b>TEST MODE — Bot XAU/USD M5 (Fokus SAR 1–2 + Sideways)</b>",
            sample_dir,
            trend_dir,
        )
        msg = (
            f"Status Sideways: {sw_text}\n\n"
            f"{test_title}\n"
            f"{sw_banner}"
            f"Arah Tren: {trend_display}\n"
            f"{atr_top_line}\n"
            f"Titik Entri {sample_dir.upper()}:{sample_sep}{sample_entry}\n\n"
            f"FVG M15 Segar ({sample_dir.upper()}): {fvg_m15_text}\n"
            f"{box_label}: <b>{box_low:.2f} – {box_high:.2f}</b> (lebar {box_high - box_low:.2f} poin)\n"
            f"Pair: <b>{SYMBOL} (M5)</b>\n"
            f"Close M5: <b>{curr['close']:.2f}</b>\n"
            f"SAR Saat Ini: <b>{curr['psar']:.2f}</b> ({sar_pos})\n"
            f"EMA 9 / 21 / 50: {curr['ema9']:.2f} / {curr['ema21']:.2f} / {curr['ema50']:.2f}\n"
            f"ADX(14): {curr['adx']:.1f}\n"
            f"Candle: {candle_range}"
        )
        send_telegram(msg)
        print("Test mode terkirim.")
    else:
        print(f"Tidak ada sinyal M5. Sideways={sideways} (Wide={sideways_wide}) ({sw_reason})")


if __name__ == "__main__":
    main()
