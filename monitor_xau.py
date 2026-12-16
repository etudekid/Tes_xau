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
    """Hitung ATR(14) dan ADX(14) metode Wilder."""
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
    plus_di = 100.0 * (smooth_pdm / safe_atr)
    minus_di = 100.0 * (smooth_mdm / safe_atr)
    di_sum = (plus_di + minus_di).replace(0, float("nan"))
    dx = 100.0 * (plus_di - minus_di).abs() / di_sum
    adx = dx.ewm(alpha=alpha, adjust=False).mean().fillna(0.0)

    return atr, adx


def add_indicators(df: pd.DataFrame):
    df = df.copy()
    df["ema9"] = df["close"].ewm(span=9, adjust=False).mean()
    df["ema21"] = df["close"].ewm(span=21, adjust=False).mean()
    df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
    df["atr"], df["adx"] = calculate_atr_adx(df, period=14)
    df["psar"], df["psar_bull"], next_sar = calculate_psar(df, start=0.02, inc=0.02, max_af=0.20)
    return df, next_sar


# ==================== FILTER ANTI-SIDEWAYS M5 ====================

def is_sideways_m5(df: pd.DataFrame):
    """Deteksi pasar M5 sideways/choppy agar sinyal SAR palsu tidak dikirim."""
    if len(df) < 35:
        return False, ""

    curr = df.iloc[-1]
    atr = curr["atr"]
    adx = curr["adx"]
    if pd.isna(atr) or atr == 0:
        return False, ""

    recent10 = df.iloc[-10:]
    recent12 = df.iloc[-12:]
    prev_10 = df.iloc[-11]

    # 1. Cek SAR bolak-balik (whipsaw) pada 12 candle SEBELUM candle terakhir
    prior_sar = df["psar_bull"].iloc[-13:-1].tolist()
    prior_sar_flips = sum(
        1 for i in range(1, len(prior_sar)) if prior_sar[i] != prior_sar[i - 1]
    )
    if prior_sar_flips >= 3 or (prior_sar_flips >= 2 and adx < 20.0):
        return True, f"SAR bolak-balik ({prior_sar_flips}x flip dalam 1 jam terakhir)"

    # 2. Cek harga mengocok EMA 21 + kemiringan EMA 21 datar
    sides = [1 if c >= e else -1 for c, e in zip(recent10["close"], recent10["ema21"])]
    side_flips = sum(1 for i in range(1, len(sides)) if sides[i] != sides[i - 1])
    ema21_touches = sum(
        1 for lo, hi, e in zip(recent10["low"], recent10["high"], recent10["ema21"])
        if lo <= e <= hi
    )
    ema21_move = abs(curr["ema21"] - prev_10["ema21"])
    ema9_21_gap = abs(curr["ema9"] - curr["ema21"])

    flat_ema21 = ema21_move <= max(1.8, 0.85 * atr)
    tight_ema = ema9_21_gap <= max(1.5, 0.50 * atr)

    if side_flips >= 4:
        return True, f"Whipsaw ekstrem EMA 21 ({side_flips}x potong dalam 50 menit)"
    if flat_ema21 and (side_flips >= 3 or ema21_touches >= 6):
        return True, (
            f"EMA 21 datar & dikocok ({side_flips}x balik sisi, {ema21_touches}/10 candle sentuh)"
        )

    # 3. Cek rentang gerak sempit (pasar mati) & ADX lemah
    box_range = recent12["high"].max() - recent12["low"].min()
    if box_range < max(4.5, 2.2 * atr):
        return True, f"Rentang harga 1 jam terlalu sempit ({box_range:.2f} poin)"

    if adx < 18.0 and flat_ema21 and tight_ema:
        return True, f"Tren lemah/datar (ADX {adx:.1f}, jarak EMA 9-21 {ema9_21_gap:.2f} poin)"

    return False, ""


# ==================== DETEKSI STRUKTUR ISTIRAHAT (BULL/BEAR FLAG M5) ====================

def _check_flag_setup(sub_df: pd.DataFrame):
    """Cek apakah 4 candle terakhir membentuk kotak istirahat rapat di puncak/dasar tren kuat."""
    if len(sub_df) < 25:
        return None

    curr = sub_df.iloc[-1]
    atr = curr["atr"]
    adx = curr["adx"]
    if pd.isna(atr) or atr == 0 or adx < 20.0:
        return None

    base = sub_df.iloc[-4:]
    imp = sub_df.iloc[-14:-3]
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
        and (curr["ema21"] - curr["ema50"]) >= max(2.0, 0.65 * atr)
    )
    if bull_trend:
        imp_move = base_high - float(imp["low"].min())
        has_pause_candle = bool((base["close"] <= base["open"]).any())
        holds_high = (
            bool((base["low"] > base["ema21"]).all())
            and bool((base["close"] >= (base["ema9"] - 0.35 * atr)).all())
        )
        ema9_caught_up = (
            (base_low - curr["ema9"]) <= max(2.5, 0.95 * atr)
            and (curr["close"] - curr["ema9"]) <= max(6.5, 1.9 * atr)
        )
        if (
            imp_move >= max(8.0, 2.5 * atr)
            and base_range <= (0.48 * imp_move)
            and has_pause_candle
            and holds_high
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
        and (curr["ema50"] - curr["ema21"]) >= max(2.0, 0.65 * atr)
    )
    if bear_trend:
        imp_move = float(imp["high"].max()) - base_low
        has_pause_candle = bool((base["close"] >= base["open"]).any())
        holds_low = (
            bool((base["high"] < base["ema21"]).all())
            and bool((base["close"] <= (base["ema9"] + 0.35 * atr)).all())
        )
        ema9_caught_up = (
            (curr["ema9"] - base_high) <= max(2.5, 0.95 * atr)
            and (curr["ema9"] - curr["close"]) <= max(6.5, 1.9 * atr)
        )
        if (
            imp_move >= max(8.0, 2.5 * atr)
            and base_range <= (0.48 * imp_move)
            and has_pause_candle
            and holds_low
            and ema9_caught_up
        ):
            return ("sell", base_high, base_low, base_range)

    return None


def detect_rest_structure_m5(df: pd.DataFrame):
    """
    Deteksi struktur istirahat di tren kuat (Bull/Bear Flag M5):
    1. BREAKOUT LANJUT TREN (candle tutup menembus kotak istirahat)
    2. PRE-ALERT STRUKTUR ISTIRAHAT (kotak matang & EMA 9 sudah menyusul)
    """
    curr = df.iloc[-1]
    atr = curr["atr"]
    if pd.isna(atr) or atr == 0:
        return None

    prev_flag = _check_flag_setup(df.iloc[:-1])
    curr_flag = _check_flag_setup(df)

    # --- 1. KONFIRMASI BREAKOUT LANJUT TREN ---
    if prev_flag is not None:
        f_dir, base_high, base_low, base_range = prev_flag
        body = abs(curr["close"] - curr["open"])

        if (
            f_dir == "buy"
            and curr["close"] > curr["open"]
            and curr["close"] > base_high
            and bool(curr["psar_bull"])
            and curr["ema9"] > curr["ema21"] > curr["ema50"]
            and body >= (0.25 * atr)
        ):
            return (
                "🚀 <b>BREAKOUT LANJUT NAIK (Bull Flag M5)</b>",
                f"Harga resmi tutup di atas kotak istirahat <b>{base_low:.2f}–{base_high:.2f}</b> "
                f"(lebar {base_range:.2f} poin). Struktur tren naik lanjut!",
                "buy",
            )

        if (
            f_dir == "sell"
            and curr["close"] < curr["open"]
            and curr["close"] < base_low
            and (not bool(curr["psar_bull"]))
            and curr["ema9"] < curr["ema21"] < curr["ema50"]
            and body >= (0.25 * atr)
        ):
            return (
                "☄️ <b>BREAKOUT LANJUT TURUN (Bear Flag M5)</b>",
                f"Harga resmi tutup di bawah kotak istirahat <b>{base_low:.2f}–{base_high:.2f}</b> "
                f"(lebar {base_range:.2f} poin). Struktur tren turun lanjut!",
                "sell",
            )

    # --- 2. PRE-ALERT STRUKTUR ISTIRAHAT (Anti-Spam: hanya sekali saat baru matang) ---
    if curr_flag is not None and prev_flag is None:
        f_dir, base_high, base_low, base_range = curr_flag
        if f_dir == "buy":
            return (
                "🏁 <b>PRE-ALERT STRUKTUR ISTIRAHAT BUY (Bull Flag M5)</b>",
                f"Tren naik kuat sedang istirahat rapat di area <b>{base_low:.2f}–{base_high:.2f}</b> "
                f"(lebar {base_range:.2f} poin) dan EMA 9 sudah menyusul. "
                f"Pantau breakout solid di atas <b>{base_high:.2f}</b> (batal jika jebol {base_low:.2f}).",
                "buy",
            )
        return (
            "🏁 <b>PRE-ALERT STRUKTUR ISTIRAHAT SELL (Bear Flag M5)</b>",
            f"Tren turun kuat sedang istirahat rapat di area <b>{base_low:.2f}–{base_high:.2f}</b> "
            f"(lebar {base_range:.2f} poin) dan EMA 9 sudah menyusul. "
            f"Pantau breakout solid di bawah <b>{base_low:.2f}</b> (batal jika tembus {base_high:.2f}).",
            "sell",
        )

    return None


# ==================== DETEKSI SINYAL SAR M5 ====================

def detect_sar_m5_signal(df: pd.DataFrame, next_sar: float, active_flag=None):
    """
    Deteksi:
    1. SAR RESMI BERUBAH (titik pertama muncul di sisi berlawanan)
    2. PRE-ALERT SAR AKAN BERUBAH (posisi garis hijau: harga sudah tipis di depan Next SAR)
    """
    curr = df.iloc[-1]
    prev1 = df.iloc[-2]
    prev2 = df.iloc[-3]

    atr = curr["atr"]
    if pd.isna(atr) or atr == 0:
        return None

    prev1_atr = prev1["atr"] if (not pd.isna(prev1["atr"]) and prev1["atr"] > 0) else atr
    curr_bull = bool(curr["psar_bull"])
    prev1_bull = bool(prev1["psar_bull"])

    # --- 1. KONFIRMASI: SAR BARU SAJA RESMI BERUBAH ---
    if (not prev1_bull) and curr_bull:
        return (
            "🟢 <b>SAR M5 RESMI BERUBAH KE BUY</b>",
            f"Titik SAR pertama muncul di BAWAH candle ({curr['psar']:.2f}). Arah berbalik dari Sell ke Buy.",
            "buy",
        )

    if prev1_bull and (not curr_bull):
        return (
            "🔴 <b>SAR M5 RESMI BERUBAH KE SELL</b>",
            f"Titik SAR pertama muncul di ATAS candle ({curr['psar']:.2f}). Arah berbalik dari Buy ke Sell.",
            "sell",
        )

    # --- 2. PRE-ALERT (GARIS HIJAU): SAR AKAN SEGERA BERUBAH ---
    pre_flip_limit = min(4.0, max(1.2, 0.65 * atr))
    prev1_pre_limit = min(4.0, max(1.2, 0.65 * prev1_atr))

    # A. SAR saat ini masih SELL (di atas), harga mendekati Next SAR -> AKAN BERUBAH KE BUY
    if not curr_bull:
        if active_flag is not None and active_flag[0] == "sell":
            print("Pre-Alert SAR BUY ditahan: struktur Bear Flag masih aktif.")
            return None

        dist_to_flip = next_sar - curr["close"]
        prev_dist = curr["psar"] - prev1["close"]
        approaching = (
            (curr["close"] >= curr["open"])
            or (curr["high"] >= prev1["high"])
            or (dist_to_flip < prev_dist)
        )

        prev1_already_pre = (
            (not prev1_bull)
            and (0 < prev_dist <= prev1_pre_limit)
            and (
                (prev1["close"] >= prev1["open"])
                or (prev1["high"] >= prev2["high"])
                or (prev_dist < (prev1["psar"] - prev2["close"]))
            )
        )

        if (0 < dist_to_flip <= pre_flip_limit) and approaching and not prev1_already_pre:
            return (
                "🟡 <b>PRE-ALERT SAR M5: AKAN BERUBAH KE BUY</b>",
                f"SAR masih di atas, tapi jarak ke titik balik tinggal <b>{dist_to_flip:.2f} poin</b> "
                f"(tembus <b>{next_sar:.2f}</b> di candle berjalan = SAR langsung balik ke BUY).",
                "buy",
            )

    # B. SAR saat ini masih BUY (di bawah), harga mendekati Next SAR -> AKAN BERUBAH KE SELL
    if curr_bull:
        if active_flag is not None and active_flag[0] == "buy":
            print("Pre-Alert SAR SELL ditahan: struktur Bull Flag masih aktif.")
            return None

        dist_to_flip = curr["close"] - next_sar
        prev_dist = prev1["close"] - curr["psar"]
        approaching = (
            (curr["close"] <= curr["open"])
            or (curr["low"] <= prev1["low"])
            or (dist_to_flip < prev_dist)
        )

        prev1_already_pre = (
            prev1_bull
            and (0 < prev_dist <= prev1_pre_limit)
            and (
                (prev1["close"] <= prev1["open"])
                or (prev1["low"] <= prev2["low"])
                or (prev_dist < (prev2["close"] - prev1["psar"]))
            )
        )

        if (0 < dist_to_flip <= pre_flip_limit) and approaching and not prev1_already_pre:
            return (
                "🟠 <b>PRE-ALERT SAR M5: AKAN BERUBAH KE SELL</b>",
                f"SAR masih di bawah, tapi jarak ke titik balik tinggal <b>{dist_to_flip:.2f} poin</b> "
                f"(tembus <b>{next_sar:.2f}</b> di candle berjalan = SAR langsung balik ke SELL).",
                "sell",
            )

    return None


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
        # Koreksi BUY turun ke bawah -> cari EMA di bawah harga Close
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

    # Koreksi SELL naik ke atas -> cari EMA di atas harga Close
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
    5. Retest EMA 9 (pengecualian candle 1 jemput EMA 9)
    6. Jangan masuk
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

    # Hitung jumlah candle searah berturut-turut (termasuk candle Titik ke-1) untuk cek kelelahan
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
        same_color = curr["close"] > curr["open"]
        lead_wick = float(curr["high"] - max(curr["open"], curr["close"]))
        dist_ema9 = max(0.0, float(curr["close"] - curr["ema9"]))
        close_on_valid_side = curr["close"] >= curr["ema9"]
        ema21_ahead = curr["ema21"] > curr["ema9"]
        room_ema21_ok = (not ema21_ahead) or ((curr["ema21"] - curr["ema9"]) >= 3.5)
        room_ema50_ok = (curr["ema50"] <= curr["ema9"]) or ((curr["ema50"] - curr["ema9"]) >= 3.5)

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
        same_color = curr["close"] < curr["open"]
        lead_wick = float(min(curr["open"], curr["close"]) - curr["low"])
        dist_ema9 = max(0.0, float(curr["ema9"] - curr["close"]))
        close_on_valid_side = curr["close"] <= curr["ema9"]
        ema21_ahead = curr["ema21"] < curr["ema9"]
        room_ema21_ok = (not ema21_ahead) or ((curr["ema9"] - curr["ema21"]) >= 3.5)
        room_ema50_ok = (curr["ema50"] >= curr["ema9"]) or ((curr["ema9"] - curr["ema50"]) >= 3.5)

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
    sar_far = dist_sar >= max(10.0, 1.90 * atr)
    overextended = (ext_ratio >= 0.80) or (size_ratio >= 1.55)

    # ---------- 1. CEK SYARAT VETO BERAT (TIDAK BISA DIKECUALIKAN) ----------
    severe_veto = []
    
    if (consec_same >= 4 and sar_ratio >= 2.80 and ext_ratio >= 0.80) or (
        sar_ratio >= 3.50 and ext_ratio >= 0.80
    ):
        severe_veto.append(
            f"kelelahan {consec_same} candle searah &amp; jarak SAR {dist_sar:.2f} poin ({sar_ratio:.1f}x ATR)"
        )
        
    if sideways and body_ratio < 0.25:
        severe_veto.append("sideways dengan candle 1 ragu/doji")

    # ---------- 2. CEK VETO WARNA / EKOR + PENGECUALIAN JEMPUT EMA 9 ----------
    soft_veto = []
    wick_veto = False

    is_ema9_retest = (
        (not severe_veto)
        and bool(soft_veto)
        and (not sideways)
        and close_on_valid_side
        and (dist_ema9 <= 0.35 * atr)
        and room_ema21_ok
        and room_ema50_ok
        and (wick_ratio < 0.65)
    )

    if is_ema9_retest:
        retest_notes = ["candle 1 jemput EMA 9"]
        if ema21_ahead:
            retest_notes.append(f"ruang ke EMA 21: {ema9_21_gap:.2f} poin")
        if against_3ema:
            retest_notes.append("waspada lawan 3 EMA")
        return (
            f"🟠 <b>RETEST EMA 9</b> — Tunggu pantulan di <b>EMA 9 ({curr['ema9']:.2f})</b> | "
            f"({', '.join(retest_notes)})"
        )

    all_veto = severe_veto + soft_veto
    if all_veto:
        return f"⛔ <b>JANGAN MASUK</b> — {', '.join(all_veto)}"

    # ---------- 3. ESTIMASI POIN KOREKSI DI TITIK KE-2 ----------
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

    # ---------- 4. MAPPING KE 4 KATEGORI KOREKSI ----------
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


def _is_clean_breakout_from_sideways(df: pd.DataFrame) -> tuple[bool, str]:
    """Cek apakah candle terakhir melakukan breakout solid keluar dari range 12 candle sebelumnya."""
    if len(df) < 15:
        return False, ""

    curr = df.iloc[-1]
    prev_box = df.iloc[-13:-1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 1.0

    candle_range = float(curr["high"] - curr["low"])
    body = abs(float(curr["close"] - curr["open"]))
    body_ratio = (body / candle_range) if candle_range > 0 else 0.0
    if body_ratio < 0.55:
        return False, ""

    box_high = float(prev_box["high"].max())
    box_low = float(prev_box["low"].min())
    margin = max(0.80, 0.30 * atr)

    if curr["close"] > curr["open"] and float(curr["close"]) >= (box_high + margin):
        return True, f"Breakout NAIK tembus high sideways ({box_high:.2f})"
    if curr["close"] < curr["open"] and float(curr["close"]) <= (box_low - margin):
        return True, f"Breakout TURUN tembus low sideways ({box_low:.2f})"

    return False, ""


def _get_sar_dot_number(df: pd.DataFrame, idx: int) -> int:
    """Hitung posisi titik SAR ke berapa pada indeks candle tertentu."""
    curr_bull = bool(df.iloc[idx]["psar_bull"])
    dot_num = 1
    for k in range(idx - 1, max(-1, idx - 15), -1):
        if bool(df.iloc[k]["psar_bull"]) == curr_bull:
            dot_num += 1
        else:
            break
    return dot_num


def _is_ema9_pullback_bar(df: pd.DataFrame, idx: int) -> tuple[bool, str, int]:
    """Cek apakah candle pada indeks `idx` adalah candle konfirmasi menolak EMA 9 searah tren."""
    if idx < 2:
        return False, "", 0

    curr = df.iloc[idx]
    prev = df.iloc[idx - 1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and curr["atr"] > 0) else 1.0
    adx = float(curr["adx"]) if not pd.isna(curr["adx"]) else 0.0
    if adx < 16.0:
        return False, "", 0

    dot_num = _get_sar_dot_number(df, idx)
    if dot_num < 2 or dot_num > 20:
        return False, "", dot_num

    candle_range = float(curr["high"] - curr["low"])
    if candle_range <= 0 or candle_range > (1.80 * atr):
        return False, "", dot_num

    curr_bull = bool(curr["psar_bull"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])
    prev_ema9 = float(prev["ema9"])
    open_px = float(curr["open"])
    high_px = float(curr["high"])
    low_px = float(curr["low"])
    close_px = float(curr["close"])

    if not curr_bull:
        # Tren turun (SELL): candle konfirmasi MERAH menyentuh & tutup di bawah EMA 9
        is_confirm_red = close_px < open_px
        ema_ok = (
            ema9 < ema21
            and ema9 < ema50
            and ema9 < prev_ema9
            and ema21 <= (ema50 + 0.35 * atr)
        )
        touched_ema9 = high_px >= (ema9 - 0.20 * atr)
        held_below = (
            close_px < ema9
            and close_px <= ema21
            and close_px < ema50
            and high_px <= (ema50 + 0.35 * atr)
        )
        not_too_far = (ema9 - close_px) <= (1.10 * atr)
        if is_confirm_red and ema_ok and touched_ema9 and held_below and not_too_far:
            return True, "sell", dot_num
    else:
        # Tren naik (BUY): candle konfirmasi HIJAU menyentuh & tutup di atas EMA 9
        is_confirm_green = close_px > open_px
        ema_ok = (
            ema9 > ema21
            and ema9 > ema50
            and ema9 > prev_ema9
            and ema21 >= (ema50 - 0.35 * atr)
        )
        touched_ema9 = low_px <= (ema9 + 0.20 * atr)
        held_above = (
            close_px > ema9
            and close_px >= ema21
            and close_px > ema50
            and low_px >= (ema50 - 0.35 * atr)
        )
        not_too_far = (close_px - ema9) <= (1.10 * atr)
        if is_confirm_green and ema_ok and touched_ema9 and held_above and not_too_far:
            return True, "buy", dot_num

    return False, "", dot_num


def _has_clean_ema21_separation(df_slice: pd.DataFrame, direction: str) -> bool:
    """Cek apakah 3 candle terakhir bersih di satu sisi EMA 21 & EMA 21 melengkung searah tren."""
    if len(df_slice) < 4:
        return False

    recent3 = df_slice.iloc[-3:]
    e1 = float(df_slice.iloc[-1]["ema21"])
    e2 = float(df_slice.iloc[-2]["ema21"])
    e3 = float(df_slice.iloc[-3]["ema21"])

    if direction == "sell":
        clean_side = all(float(row["high"]) < float(row["ema21"]) for _, row in recent3.iterrows())
        sloping = (e1 < e2) and (e2 < e3)
        return clean_side and sloping

    clean_side = all(float(row["low"]) > float(row["ema21"]) for _, row in recent3.iterrows())
    sloping = (e1 > e2) and (e2 > e3)
    return clean_side and sloping


def _can_trigger_ema9_pullback(
    df_slice: pd.DataFrame, sideways: bool, sw_reason: str
) -> tuple[bool, str, int]:
    """Cek syarat Pantulan EMA 9 termasuk pelonggaran jika 3 candle sudah bersih di luar EMA 21."""
    curr_idx = len(df_slice) - 1
    ok, direction, dot_num = _is_ema9_pullback_bar(df_slice, curr_idx)
    if not ok:
        return False, "", dot_num

    if sideways:
        adx = float(df_slice.iloc[-1]["adx"]) if not pd.isna(df_slice.iloc[-1]["adx"]) else 0.0
        ema21_clean = _has_clean_ema21_separation(df_slice, direction)
        allow_override = ema21_clean and (("EMA 21" in sw_reason) or (adx >= 18.0))
        if not allow_override:
            return False, "", dot_num

    return True, direction, dot_num

def _can_trigger_ema9_prealert(df: pd.DataFrame, idx: int, sideways: bool):
    """Pre-Alert tepat saat candle koreksi mulai mendekati/menyentuh zona EMA 9."""
    if idx < 2:
        return False, "", 0

    curr = df.iloc[idx]
    prev = df.iloc[idx - 1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and float(curr["atr"]) > 0) else 1.0
    adx = float(curr["adx"]) if not pd.isna(curr["adx"]) else 0.0
    if adx < 13.0:
        return False, "", 0

    dot_num = _get_sar_dot_number(df, idx)
    if dot_num < 2 or dot_num > 20:
        return False, "", dot_num

    candle_range = float(curr["high"]) - float(curr["low"])
    if candle_range <= 0 or candle_range > (2.20 * atr):
        return False, "", dot_num

    curr_bull = bool(curr["psar_bull"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])
    prev_ema9 = float(prev["ema9"])
    prev_close = float(prev["close"])
    prev_ema21 = float(prev["ema21"])
    prev_ema50 = float(prev["ema50"])
    prev_high = float(prev["high"])
    prev_low = float(prev["low"])
    open_px = float(curr["open"])
    high_px = float(curr["high"])
    low_px = float(curr["low"])
    close_px = float(curr["close"])

    # Batas ketat agar tidak bunyi saat harga masih jauh dari EMA 9
    max_touch_gap = max(1.20, min(2.00, 0.35 * atr))
    max_close_gap = max(1.80, min(2.50, 0.50 * atr))

    if not curr_bull:
        escaped_sw = (
            close_px < ema21
            and close_px < ema50
            and prev_close < prev_ema21
            and prev_close < prev_ema50
            and ema9 < prev_ema9
        )
        if sideways and not escaped_sw:
            return False, "", dot_num

        ema_ok = (
            ema9 < ema21
            and ema9 <= (ema50 + 0.30 * atr)
            and ema9 < prev_ema9
            and ema21 <= (ema50 + 0.50 * atr)
        )
        held_zone = (
            close_px <= (ema9 + 0.35 * atr)
            and close_px < ema21
            and close_px < ema50
            and high_px <= (ema50 + 0.35 * atr)
        )
        approaching = (close_px >= open_px) or (high_px > prev_high)
        near_ema9_touch = high_px >= (ema9 - max_touch_gap)
        near_ema9_close = (ema9 - close_px) <= max_close_gap

        if ema_ok and held_zone and approaching and near_ema9_touch and near_ema9_close:
            return True, "sell", dot_num
    else:
        escaped_sw = (
            close_px > ema21
            and close_px > ema50
            and prev_close > prev_ema21
            and prev_close > prev_ema50
            and ema9 > prev_ema9
        )
        if sideways and not escaped_sw:
            return False, "", dot_num

        ema_ok = (
            ema9 > ema21
            and ema9 >= (ema50 - 0.30 * atr)
            and ema9 > prev_ema9
            and ema21 >= (ema50 - 0.50 * atr)
        )
        held_zone = (
            close_px >= (ema9 - 0.35 * atr)
            and close_px > ema21
            and close_px > ema50
            and low_px >= (ema50 - 0.35 * atr)
        )
        approaching = (close_px <= open_px) or (low_px < prev_low)
        near_ema9_touch = low_px <= (ema9 + max_touch_gap)
        near_ema9_close = (close_px - ema9) <= max_close_gap

        if ema_ok and held_zone and approaching and near_ema9_touch and near_ema9_close:
            return True, "buy", dot_num

    return False, "", dot_num


def _can_trigger_ema9_pinbar(df: pd.DataFrame, idx: int, sideways: bool):
    """Deteksi candle penolakan (pin bar) yang menyentuh EMA 9 & tutup searah tren."""
    if idx < 2:
        return False, "", 0

    curr = df.iloc[idx]
    prev = df.iloc[idx - 1]
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and float(curr["atr"]) > 0) else 1.0
    adx = float(curr["adx"]) if not pd.isna(curr["adx"]) else 0.0
    if adx < 13.0:
        return False, "", 0

    dot_num = _get_sar_dot_number(df, idx)
    if dot_num < 2 or dot_num > 20:
        return False, "", dot_num

    candle_range = float(curr["high"]) - float(curr["low"])
    if candle_range <= 0 or candle_range > (2.20 * atr):
        return False, "", dot_num

    curr_bull = bool(curr["psar_bull"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])
    prev_ema9 = float(prev["ema9"])
    prev_close = float(prev["close"])
    prev_ema21 = float(prev["ema21"])
    prev_ema50 = float(prev["ema50"])
    open_px = float(curr["open"])
    high_px = float(curr["high"])
    low_px = float(curr["low"])
    close_px = float(curr["close"])

    if not curr_bull:
        escaped_sw = (
            close_px < ema21
            and close_px < ema50
            and prev_close < prev_ema21
            and prev_close < prev_ema50
            and ema9 < prev_ema9
        )
        if sideways and not escaped_sw:
            return False, "", dot_num

        ema_ok = (
            ema9 < ema21
            and ema9 <= (ema50 + 0.30 * atr)
            and ema9 < prev_ema9
            and ema21 <= (ema50 + 0.50 * atr)
        )
        touched_ema9 = high_px >= (ema9 - 0.20 * atr)
        upper_wick = high_px - max(open_px, close_px)
        is_pinbar = (upper_wick >= 0.45 * candle_range) and (close_px < ema9)
        held_zone = (
            close_px < ema21
            and close_px < ema50
            and high_px <= (ema50 + 0.35 * atr)
        )
        if ema_ok and touched_ema9 and is_pinbar and held_zone:
            return True, "sell", dot_num
    else:
        escaped_sw = (
            close_px > ema21
            and close_px > ema50
            and prev_close > prev_ema21
            and prev_close > prev_ema50
            and ema9 > prev_ema9
        )
        if sideways and not escaped_sw:
            return False, "", dot_num

        ema_ok = (
            ema9 > ema21
            and ema9 >= (ema50 - 0.30 * atr)
            and ema9 > prev_ema9
            and ema21 >= (ema50 - 0.50 * atr)
        )
        touched_ema9 = low_px <= (ema9 + 0.20 * atr)
        lower_wick = min(open_px, close_px) - low_px
        is_pinbar = (lower_wick >= 0.45 * candle_range) and (close_px > ema9)
        held_zone = (
            close_px > ema21
            and close_px > ema50
            and low_px >= (ema50 - 0.35 * atr)
        )
        if ema_ok and touched_ema9 and is_pinbar and held_zone:
            return True, "buy", dot_num

    return False, "", dot_num


def detect_ema9_pullback_m5(df: pd.DataFrame, sideways: bool, sw_reason: str = ""):
    """Deteksi Pre-Alert kesiapan tren dan konfirmasi pantulan EMA 9 (reguler / pin bar)."""
    if len(df) < 15:
        return None

    curr_idx = len(df) - 1
    curr = df.iloc[curr_idx]
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    ema50 = float(curr["ema50"])
    close_px = float(curr["close"])
    atr = float(curr["atr"]) if (not pd.isna(curr["atr"]) and float(curr["atr"]) > 0) else 1.0

    # --- TAHAP 2: KONFIRMASI PANTULAN EMA 9 (CANDLE RETEST / EKSEKUSI) ---
    ok, direction, dot_num = _can_trigger_ema9_pullback(df, sideways, sw_reason)
    is_pinbar_confirm = False
    if not ok:
        ok, direction, dot_num = _can_trigger_ema9_pinbar(df, curr_idx, sideways)
        is_pinbar_confirm = ok

    if ok:
        start_check = max(14, curr_idx - min(max(dot_num - 2, 0), 4))
        for prev_idx in range(curr_idx - 1, start_check - 1, -1):
            prev_df = df.iloc[: prev_idx + 1]
            prev_sw, prev_sw_reason = is_sideways_m5(prev_df)
            if prev_sw:
                prev_bo, _ = _is_clean_breakout_from_sideways(prev_df)
                if prev_bo:
                    prev_sw = False
            prev_ok, _, _ = _can_trigger_ema9_pullback(prev_df, prev_sw, prev_sw_reason)
            prev_pin, _, _ = _can_trigger_ema9_pinbar(prev_df, len(prev_df) - 1, prev_sw)
            if prev_ok or prev_pin:
                return None

        dist_ema9 = abs(close_px - ema9)
        is_near_ema9 = dist_ema9 <= max(1.80, 0.50 * atr)

        if direction == "sell":
            candle_desc = (
                "Candle penolakan (pin bar) selesai menyentuh EMA 9 & tutup di bawah EMA 9/21/50."
                if is_pinbar_confirm
                else "Candle konfirmasi MERAH selesai memantul dari EMA 9 & tertahan di bawah EMA 21/50."
            )
            if is_near_ema9:
                title = "🎯 <b>PANTULAN EMA 9 — AMAN MASUK SELL</b>"
                entry_status = f"<b>✅ AMAN LANGSUNG MASUK</b> (dekat EMA 9: {ema9:.2f}, selisih {dist_ema9:.2f} poin)"
            else:
                title = "🎯 <b>PANTULAN EMA 9 — SIAP SELL (TUNGGU RETEST)</b>"
                entry_status = f"<b>⚠️ JARAK SUDAH MELAR — Tunggu retest EMA 9 ({ema9:.2f})</b> (selisih {dist_ema9:.2f} poin)"
            detail = (
                f"{candle_desc}\n"
                f"Posisi Tren: <b>Titik SAR ke-{dot_num} (SELL)</b>\n"
                f"Status Entri: {entry_status}\n"
                f"Batas Batal: batal jika candle berikutnya tutup di atas EMA 21 ({ema21:.2f}) / EMA 50 ({ema50:.2f})"
            )
            return title, detail, direction
        else:
            candle_desc = (
                "Candle penolakan (pin bar) selesai menyentuh EMA 9 & tutup di atas EMA 9/21/50."
                if is_pinbar_confirm
                else "Candle konfirmasi HIJAU selesai memantul dari EMA 9 & tertahan di atas EMA 21/50."
            )
            if is_near_ema9:
                title = "🎯 <b>PANTULAN EMA 9 — AMAN MASUK BUY</b>"
                entry_status = f"<b>✅ AMAN LANGSUNG MASUK</b> (dekat EMA 9: {ema9:.2f}, selisih {dist_ema9:.2f} poin)"
            else:
                title = "🎯 <b>PANTULAN EMA 9 — SIAP BUY (TUNGGU RETEST)</b>"
                entry_status = f"<b>⚠️ JARAK SUDAH MELAR — Tunggu retest EMA 9 ({ema9:.2f})</b> (selisih {dist_ema9:.2f} poin)"
            detail = (
                f"{candle_desc}\n"
                f"Posisi Tren: <b>Titik SAR ke-{dot_num} (BUY)</b>\n"
                f"Status Entri: {entry_status}\n"
                f"Batas Batal: batal jika candle berikutnya tutup di bawah EMA 21 ({ema21:.2f}) / EMA 50 ({ema50:.2f})"
            )
            return title, detail, direction

    # --- TAHAP 1: PRE-ALERT KESIAPAN TREN (1 CANDLE LEBIH AWAL) ---
    pre_ok, pre_dir, pre_dot = _can_trigger_ema9_prealert(df, curr_idx, sideways)
    if pre_ok:
        pre_start = max(14, curr_idx - 4)
        for prev_idx in range(curr_idx - 1, pre_start - 1, -1):
            prev_df = df.iloc[: prev_idx + 1]
            prev_sw, prev_sw_reason = is_sideways_m5(prev_df)
            if prev_sw:
                prev_bo, _ = _is_clean_breakout_from_sideways(prev_df)
                if prev_bo:
                    prev_sw = False
            p_ok, _, _ = _can_trigger_ema9_prealert(prev_df, len(prev_df) - 1, prev_sw)
            c_ok, _, _ = _can_trigger_ema9_pullback(prev_df, prev_sw, prev_sw_reason)
            r_ok, _, _ = _can_trigger_ema9_pinbar(prev_df, len(prev_df) - 1, prev_sw)
            if p_ok or c_ok or r_ok:
                return None

        if pre_dir == "sell":
            title = "👀 <b>PRE-ALERT PANTULAN EMA 9 — SIAP PANTAU SELL</b>"
            detail = (
                f"Struktur tren SELL rapi & harga dalam jangkauan <b>EMA 9 ({ema9:.2f})</b>.\n"
                f"Posisi Tren: <b>Titik SAR ke-{pre_dot} (SELL)</b>\n"
                f"Aksi: Buka chart & bersiap jika candle berikutnya retest lalu ditolak di area EMA 9 (jika langsung lanjut turun tanpa retest, biarkan).\n"
                f"Batas Batal: batal jika tembus ke atas EMA 21 ({ema21:.2f}) / EMA 50 ({ema50:.2f})"
            )
            return title, detail, pre_dir
        else:
            title = "👀 <b>PRE-ALERT PANTULAN EMA 9 — SIAP PANTAU BUY</b>"
            detail = (
                f"Struktur tren BUY rapi & harga dalam jangkauan <b>EMA 9 ({ema9:.2f})</b>.\n"
                f"Posisi Tren: <b>Titik SAR ke-{pre_dot} (BUY)</b>\n"
                f"Aksi: Buka chart & bersiap jika candle berikutnya retest lalu memantul di area EMA 9 (jika langsung lanjut naik tanpa retest, biarkan).\n"
                f"Batas Batal: batal jika jebol ke bawah EMA 21 ({ema21:.2f}) / EMA 50 ({ema50:.2f})"
            )
            return title, detail, pre_dir

    return None


def main():
    df_raw = get_xau_data(interval=INTERVAL, outputsize=400)
    df, next_sar = add_indicators(df_raw)
    curr = df.iloc[-1]

    sideways, sw_reason = is_sideways_m5(df)
    breakout_note = ""
    if sideways:
        is_bo, bo_reason = _is_clean_breakout_from_sideways(df)
        if is_bo:
            sideways = False
            breakout_note = bo_reason

    active_flag = _check_flag_setup(df)

    # Urutan prioritas: Struktur Istirahat -> SAR Titik ke-1/Pre-Alert -> Pantulan EMA 9
    signal = None
    if signal is None:
        signal = detect_sar_m5_signal(df, next_sar, active_flag=active_flag)
    if signal is None:
        signal = detect_ema9_pullback_m5(df, sideways=sideways, sw_reason=sw_reason)
        if signal is not None and sideways:
            sideways = False
            breakout_note = "3 candle bersih di luar EMA 21 & EMA 21 melengkung searah tren"

    candle_range = format_candle_range_wib(curr["datetime"])
    sar_pos = "Bullish / BUY (Di bawah candle)" if bool(curr["psar_bull"]) else "Bearish / SELL (Di atas candle)"

    if active_flag is not None:
        flag_label = "Bull Flag" if active_flag[0] == "buy" else "Bear Flag"
        flag_text = f"🏁 Aktif ({flag_label} {active_flag[2]:.2f}–{active_flag[1]:.2f})"
    else:
        flag_text = "Tidak ada"

    if sideways:
        sw_text = f"⚠️ SEDANG SIDEWAYS ({sw_reason})"
    elif breakout_note:
        sw_text = f"✅ TIDAK SIDEWAYS ({breakout_note})"
    else:
        sw_text = "✅ TIDAK SIDEWAYS (Pasar Aktif)"

    sw_banner = f"⚠️ <b>PERINGATAN: PASAR SEDANG SIDEWAYS</b> ({sw_reason})\n" if sideways else ""
    
    atr_val = float(curr["atr"])
    if atr_val < 4.0:
        atr_label = "<b>(Jauh)</b>"
    elif atr_val <= 5.0:
        atr_label = "<b>(Normal)</b>"
    else:
        atr_label = "<b>(Rapat)</b>"
        
    if signal:
        title, detail, direction = signal
        is_ema9_signal = "PANTULAN EMA 9" in title
        dot2_line = (
            ""
            if is_ema9_signal
            else f"Potensi Titik ke-2 SAR: {assess_dot2_sar_potential(df, direction, sideways=sideways)}\n"
        )
        msg = (
            f"{title}\n"
            f"{sw_banner}"
            f"{detail}\n\n"
            f"{dot2_line}"
            f"Pair: <b>{SYMBOL} (M5)</b>\n"
            f"Close M5: <b>{curr['close']:.2f}</b>\n"
            f"SAR Saat Ini: <b>{curr['psar']:.2f}</b> ({sar_pos})\n"
            f"EMA 9 / 21 / 50: {curr['ema9']:.2f} / {curr['ema21']:.2f} / {curr['ema50']:.2f}\n"
            f"ADX(14): {curr['adx']:.1f} | ATR(14): {curr['atr']:.2f} {atr_label}\n"
            f"Struktur Istirahat: {flag_text}\n"
            f"Status Sideways: {sw_text}\n"
            f"Candle: {candle_range}"
        )
        send_telegram(msg)
        print(f"Sinyal M5 terkirim: {title} | Sideways={sideways}")
        return

    if TEST_MODE:
        curr_dir = "buy" if bool(curr["psar_bull"]) else "sell"
        sample_dot2 = assess_dot2_sar_potential(df, curr_dir, sideways=sideways)
        msg = (
            f"ℹ️ <b>TEST MODE — Bot XAU/USD M5 (SAR + Flag + EMA 9)</b>\n"
            f"Tidak ada sinyal SAR, Struktur Istirahat, maupun Pantulan EMA 9 pada candle M5 terbaru.\n\n"
            f"Simulasi Potensi Titik ke-2 ({curr_dir.upper()}): {sample_dot2}\n"
            f"Pair: <b>{SYMBOL} (M5)</b>\n"
            f"Close M5: <b>{curr['close']:.2f}</b>\n"
            f"SAR Saat Ini: <b>{curr['psar']:.2f}</b> ({sar_pos})\n"
            f"EMA 9 / 21 / 50: {curr['ema9']:.2f} / {curr['ema21']:.2f} / {curr['ema50']:.2f}\n"
            f"ADX(14): {curr['adx']:.1f} | ATR(14): {curr['atr']:.2f} {atr_label}\n"
            f"Struktur Istirahat: {flag_text}\n"
            f"Status Sideways: {sw_text}\n"
            f"Candle: {candle_range}"
        )
        send_telegram(msg)
        print("Test mode terkirim.")
    else:
        print(f"Tidak ada sinyal M5. Sideways={sideways} ({sw_reason}) | Flag={flag_text}")


if __name__ == "__main__":
    main()
