# monitor_xau_sideways.py — Bot Pantau Sideways XAU/USD M5 (Sempit / Lebar + Breakout Cepat 0,25 Poin)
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
BREAKOUT_MARGIN = 0.25  # Toleransi tipis (poin) di luar batas kotak agar breakout cepat & tidak nempel garis


# ==================== PENGAMBILAN DATA ====================

def _drop_weekend_and_unclosed(df: pd.DataFrame, interval: str) -> pd.DataFrame:
    """Buang candle akhir pekan (Sabtu >= 05:00 s/d Senin < 05:00 WIB) & candle yang belum tutup."""
    bar_minutes = 5 if interval == "5min" else 15
    now_wib = datetime.now(timezone(timedelta(hours=7))).replace(tzinfo=None)

    wd = df["datetime"].dt.day_of_week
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


# ==================== INDIKATOR (PENDUKUNG DETEKSI SIDEWAYS) ====================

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
    df["atr"], df["adx"], df["plus_di"], df["minus_di"] = calculate_atr_adx(df, period=14)
    df["psar"], df["psar_bull"], next_sar = calculate_psar(df, start=0.02, inc=0.02, max_af=0.20)
    return df, next_sar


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
    Cek apakah candle terakhir melakukan breakout valid keluar dari kotak sideways (standar cepat):
    - Jika `locked_box` tersedia (fase sideways sedang aktif), acuan breakout DIKUNCI pada
      batas kotak awal `(box_low, box_high)` agar tidak ikut melar mengikuti candle baru.
    - Dua jalur konfirmasi breakout valid (ekor/wick saja tetap tidak dihitung breakout):
      1. 1 candle searah (hijau untuk NAIK / merah untuk TURUN) tutup melewati batas kotak
         + toleransi tipis `BREAKOUT_MARGIN` (0,25 poin), tanpa syarat rasio badan >= 55%.
      2. 2 candle berturut-turut sama-sama tutup di luar batas kotak terkunci (menangkap
         penembusan sangat tipis < 0,25 poin atau candle doji di luar kotak).
    Return: (is_bo, reason, direction, broken_level, box_low, box_high)
    """
    win = SIDEWAYS_WINDOW
    if len(df) < (win + 3):
        return False, "", "", 0.0, 0.0, 0.0

    curr = df.iloc[-1]
    prev1 = df.iloc[-2]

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

    margin = BREAKOUT_MARGIN

    # Jalur 1: 1 candle searah tutup melewati batas kotak + toleransi tipis 0,25 poin
    if curr_close > curr_open and curr_close >= (box_high + margin):
        return (
            True,
            f"Breakout NAIK tutup tembus {box_tag} ({box_high:.2f})",
            "buy",
            box_high,
            box_low,
            box_high,
        )
    if curr_close < curr_open and curr_close <= (box_low - margin):
        return (
            True,
            f"Breakout TURUN tutup tembus {box_tag} ({box_low:.2f})",
            "sell",
            box_low,
            box_low,
            box_high,
        )

    # Jalur 2: 2 candle berturut-turut tutup di luar kotak terkunci (jika candle ke-1 sangat tipis/doji)
    if locked_box is not None:
        if prev1_close > box_high and curr_close > box_high:
            return (
                True,
                f"Breakout NAIK (2 candle tutup di atas {box_tag} {box_high:.2f})",
                "buy",
                box_high,
                box_low,
                box_high,
            )

        if prev1_close < box_low and curr_close < box_low:
            return (
                True,
                f"Breakout TURUN (2 candle tutup di bawah {box_tag} {box_low:.2f})",
                "sell",
                box_low,
                box_low,
                box_high,
            )

    return False, "", "", 0.0, box_low, box_high


def is_wide_sideways(box_low: float, box_high: float, atr: float) -> bool:
    """
    Bedakan Sideways Lebar vs Sideways Sempit (terkalibrasi ke TP 3 poin):
    - Sideways Lebar  : lebar kotak terkunci >= min(11.5, max(9.5, 2.30 * ATR)).
    - Sideways Sempit : lebar kotak terkunci < batas di atas.
    """
    if box_high <= box_low or atr <= 0:
        return False
    return (box_high - box_low) >= min(11.5, max(9.5, 2.30 * atr))


def evaluate_sideways_lifecycle(df: pd.DataFrame) -> dict:
    """
    Evaluasi status sideways saat ini & transisi terhadap candle sebelumnya secara deterministik:
    - Begitu fase SIDEWAYS mulai terbentuk (baik dari jendela dini 6 candle maupun utama 10 candle),
      batas kotak awal DIKUNCI (`locked_box_low`, `locked_box_high`) sehingga tidak ikut bergeser
      naik/turun saat harga mulai mencoba menembus.
    - Pintu keluar alami (`ended_natural`) DIKUNCI ketat (Opsi 1): selama harga Close M5 masih berada di
      dalam kotak terkunci, sideways tidak boleh ditutup hanya karena ekor sapuan sesaat.
    - Jika sideways berlangsung sangat lama (>= 18 candle / 1,5 jam) dan harga masih berada di dalam
      kotak tanpa pernah breakout, batas kotak disegarkan ulang agar tetap relevan.
    - Dilengkapi konfirmasi breakout 1 candle searah (+0,25 poin) / 2 candle tutup di luar kotak terkunci
      serta pengaman anti-kedip pasca breakout.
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
            # Keluar instan dari sideways melalui breakout 1 candle searah atau 2 candle tutup di luar kotak terkunci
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
                f"Aksi: Ruang gerak cukup lebar — pantau jarak aman ke dinding kotak saat eksekusi."
            )
        else:
            title = "⚠️ <b>SIDEWAYS M5 AWAL TERBENTUK (Sempit)</b>"
            detail = (
                f"Pasar M5 mulai masuk fase sideways sempit ({sw_info['sw_reason']}).\n"
                f"Area Kotak Terkunci ({box_win} candle awal): <b>{box_low:.2f} – {box_high:.2f}</b> (lebar {box_width:.2f} poin).\n"
                f"Aksi: Kotak sempit — tunggu sampai sideways berakhir / breakout."
            )
        return title, detail

    if event == "ended_breakout":
        dir_label = "NAIK" if sw_info["breakout_dir"] == "buy" else "TURUN"
        icon = "🟢" if sw_info["breakout_dir"] == "buy" else "🔴"
        title = f"{icon} <b>SIDEWAYS M5 TERTUTUP — BREAKOUT {dir_label}</b>"
        detail = (
            f"Fase sideways resmi selesai! {sw_info['breakout_note']}.\n"
            f"Kotak terkunci yang dijebol: <b>{box_low:.2f} – {box_high:.2f}</b> (lebar {box_width:.2f} poin).\n"
            f"Aksi: Pasar kembali aktif — fokus pantau konfirmasi searah breakout."
        )
        return title, detail

    # event == "ended_natural"
    prev_reason_text = f" (sebelumnya: {sw_info['prev_sw_reason']})" if sw_info["prev_sw_reason"] else ""
    title = "✅ <b>SIDEWAYS M5 TERTUTUP — PASAR KEMBALI AKTIF</b>"
    detail = (
        f"Fase sideways sudah berakhir secara bertahap{prev_reason_text}.\n"
        f"Area 10 candle terakhir: <b>{box_low:.2f} – {box_high:.2f}</b> (lebar {box_width:.2f} poin).\n"
        f"Aksi: Kondisi kocokan sudah mereda — pasar kembali aktif."
    )
    return title, detail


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


def main():
    df_raw = get_xau_data(interval=INTERVAL, outputsize=400)
    df, _next_sar = add_indicators(df_raw)
    curr = df.iloc[-1]

    sw_info = evaluate_sideways_lifecycle(df)
    sideways = sw_info["curr_sideways"]
    sideways_wide = bool(sw_info.get("is_wide", False))
    sw_reason = sw_info["sw_reason"]
    breakout_note = sw_info["breakout_note"]
    box_low = float(sw_info["box_low"])
    box_high = float(sw_info["box_high"])

    sw_event_signal = build_sideways_event_signal(sw_info)

    candle_range = format_candle_range_wib(curr["datetime"])
    sar_pos = "Bullish / BUY (Di bawah candle)" if bool(curr["psar_bull"]) else "Bearish / SELL (Di atas candle)"

    if sideways:
        sw_mode_tag = "LEBAR" if sideways_wide else "SEMPIT — Hening"
        sw_text = f"⚠️ SEDANG SIDEWAYS [{sw_mode_tag}] ({sw_reason})"
    elif breakout_note:
        sw_text = f"✅ TIDAK SIDEWAYS ({breakout_note})"
    else:
        sw_text = "✅ TIDAK SIDEWAYS (Pasar Aktif)"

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
        sw_msg = (
            f"Status Sideways: {sw_text}\n\n"
            f"{sw_title}\n"
            f"{sw_detail}\n\n"
            f"Pair: <b>{SYMBOL} (M5)</b>\n"
            f"Close M5: <b>{curr['close']:.2f}</b>\n"
            f"SAR Saat Ini: <b>{curr['psar']:.2f}</b> ({sar_pos})\n"
            f"EMA 9 / 21 / 50: {curr['ema9']:.2f} / {curr['ema21']:.2f} / {curr['ema50']:.2f}\n"
            f"ADX(14): {curr['adx']:.1f} | {atr_top_line}\n"
            f"Candle: {candle_range}"
        )
        send_telegram(sw_msg)
        print(f"Notifikasi Siklus Sideways terkirim: {sw_title} (event={sw_info.get('event')})")
        return

    if TEST_MODE:
        box_label = (
            ("Kotak Sideways Lebar" if sideways_wide else "Kotak Sideways Sempit")
            if sw_info.get("box_locked")
            else "Kotak 10 Candle"
        )
        msg = (
            f"Status Sideways: {sw_text}\n\n"
            f"ℹ️ <b>TEST MODE — Bot Pantau Sideways XAU/USD M5</b>\n"
            f"{box_label}: <b>{box_low:.2f} – {box_high:.2f}</b> (lebar {box_high - box_low:.2f} poin)\n"
            f"Pair: <b>{SYMBOL} (M5)</b>\n"
            f"Close M5: <b>{curr['close']:.2f}</b>\n"
            f"SAR Saat Ini: <b>{curr['psar']:.2f}</b> ({sar_pos})\n"
            f"EMA 9 / 21 / 50: {curr['ema9']:.2f} / {curr['ema21']:.2f} / {curr['ema50']:.2f}\n"
            f"ADX(14): {curr['adx']:.1f} | {atr_top_line}\n"
            f"Candle: {candle_range}"
        )
        send_telegram(msg)
        print("Test mode sideways terkirim.")
    else:
        print(f"Tidak ada perubahan status sideways M5. Sideways={sideways} (Wide={sideways_wide}) ({sw_reason})")


if __name__ == "__main__":
    main()
