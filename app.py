
import os, json, threading, time
from collections import defaultdict, deque
from datetime import datetime, timezone
import pandas as pd
import streamlit as st
import websocket
from dotenv import load_dotenv
from streamlit_autorefresh import st_autorefresh

load_dotenv()
st.set_page_config(page_title="QQQ + GLD Signal Desk", layout="wide")
st.title("QQQ + GLD | Live Signal Desk")
st.caption("Alpaca Market Data · IEX feed · Read-only prototype")

KEY = os.getenv("APCA_API_KEY_ID", "")
SECRET = os.getenv("APCA_API_SECRET_KEY", "")
FEED = "iex"
SYMBOLS = ["QQQ", "GLD"]

if not KEY or not SECRET:
    st.error("API credentials not found. Add them to the .env file, then restart the app.")
    st.code("APCA_API_KEY_ID=your_key_id\nAPCA_API_SECRET_KEY=your_secret_key", language="text")
    st.stop()

if "market_data" not in st.session_state:
    st.session_state.market_data = {
        s: {"price": None, "last_trade": None, "bars": deque(maxlen=500), "status": "Waiting for data"}
        for s in SYMBOLS
    }
if "ws_started" not in st.session_state:
    st.session_state.ws_started = False

shared = st.session_state.market_data

def on_message(ws, message):
    try:
        payload = json.loads(message)
        if not isinstance(payload, list):
            payload = [payload]
        for item in payload:
            typ = item.get("T")
            sym = item.get("S")
            if sym not in SYMBOLS:
                continue
            if typ == "t":
                shared[sym]["price"] = float(item["p"])
                shared[sym]["last_trade"] = item.get("t")
                shared[sym]["status"] = "Streaming"
            elif typ == "b":
                shared[sym]["bars"].append({
                    "timestamp": item.get("t"),
                    "open": float(item["o"]), "high": float(item["h"]),
                    "low": float(item["l"]), "close": float(item["c"]),
                    "volume": float(item["v"])
                })
                shared[sym]["price"] = float(item["c"])
                shared[sym]["status"] = "Streaming"
    except Exception:
        pass

def on_open(ws):
    ws.send(json.dumps({"action": "auth", "key": KEY, "secret": SECRET}))
    time.sleep(0.4)
    ws.send(json.dumps({"action": "subscribe", "trades": SYMBOLS, "bars": SYMBOLS}))

def on_error(ws, error):
    for s in SYMBOLS:
        shared[s]["status"] = f"Connection error: {error}"

def on_close(ws, code, msg):
    for s in SYMBOLS:
        shared[s]["status"] = "Disconnected"

def stream_worker():
    ws = websocket.WebSocketApp(
        f"wss://stream.data.alpaca.markets/v2/{FEED}",
        on_open=on_open, on_message=on_message, on_error=on_error, on_close=on_close
    )
    ws.run_forever(ping_interval=20, ping_timeout=10)

if not st.session_state.ws_started:
    threading.Thread(target=stream_worker, daemon=True).start()
    st.session_state.ws_started = True

st_autorefresh(interval=1000, key="refresh")

def indicators(rows):
    if not rows:
        return None
    df = pd.DataFrame(list(rows))
    if len(df) < 2:
        return {"df": df}
    close = df["close"]
    df["ema9"] = close.ewm(span=9, adjust=False).mean()
    df["ema21"] = close.ewm(span=21, adjust=False).mean()
    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1/14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False).mean()
    rs = gain / loss.replace(0, pd.NA)
    df["rsi"] = 100 - (100 / (1 + rs))
    ema12 = close.ewm(span=12, adjust=False).mean()
    ema26 = close.ewm(span=26, adjust=False).mean()
    df["macd"] = ema12 - ema26
    df["macd_signal"] = df["macd"].ewm(span=9, adjust=False).mean()
    typical = (df["high"] + df["low"] + df["close"]) / 3
    cumvol = df["volume"].cumsum().replace(0, pd.NA)
    df["vwap"] = (typical * df["volume"]).cumsum() / cumvol
    return {"df": df}

cols = st.columns(2)
for col, symbol in zip(cols, SYMBOLS):
    with col:
        data = shared[symbol]
        calc = indicators(data["bars"])
        st.subheader(symbol)
        price = data["price"]
        st.metric("Last price (IEX)", f"${price:,.2f}" if price is not None else "Waiting…")
        st.caption(f"Feed status: {data['status']} · Completed minute bars received: {len(data['bars'])}")
        if calc and len(calc["df"]) >= 2:
            last = calc["df"].iloc[-1]
            checks = {
                "Price above VWAP": price is not None and pd.notna(last.get("vwap")) and price > last["vwap"],
                "EMA 9 above EMA 21": last["ema9"] > last["ema21"],
                "RSI above 50": pd.notna(last["rsi"]) and last["rsi"] > 50,
                "MACD above signal": last["macd"] > last["macd_signal"],
            }
            bull = sum(bool(v) for v in checks.values())
            bear = len(checks) - bull
            score = round(100 * bull / len(checks))
            direction = "Bullish tilt" if bull >= 3 else ("Bearish tilt" if bear >= 3 else "Mixed / no clear edge")
            st.metric("Indicator score (not a probability)", f"{score}/100", direction)
            st.write("**Triggered checks**")
            for label, passed in checks.items():
                st.write(("🟢 " if passed else "⚪ ") + label)
            st.write("**Latest indicators**")
            a, b = st.columns(2)
            a.metric("VWAP", f"${last['vwap']:.2f}" if pd.notna(last["vwap"]) else "—")
            b.metric("EMA 9 / 21", f"{last['ema9']:.2f} / {last['ema21']:.2f}")
            a.metric("RSI (14)", f"{last['rsi']:.1f}" if pd.notna(last["rsi"]) else "—")
            b.metric("MACD", f"{last['macd']:.4f}")
            st.line_chart(calc["df"].set_index("timestamp")[["close", "ema9", "ema21"]].tail(120))
        else:
            st.info("Waiting for enough live minute bars to calculate indicators. The dashboard builds its indicator history while the stream runs.")

st.divider()
st.warning("Important: This is a read-only prototype using Alpaca's IEX feed, not consolidated SIP data. Indicator score is a rule count, NOT a statistically calibrated probability or a trade recommendation. No order placement is enabled.")
st.caption("Prices update from incoming trades; indicator calculations update when Alpaca sends minute bars. Keep this browser tab open while testing.")
