"""QQQ + GLD Signal Desk. Read-only Alpaca IEX market data."""
import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import requests
import streamlit as st
import websocket
from plotly.subplots import make_subplots

SYMBOLS = ("QQQ", "GLD")
NY = "America/New_York"
REST = "https://data.alpaca.markets/v2/stocks/bars"
WS = "wss://stream.data.alpaca.markets/v2/iex"
FIELDS = ["open", "high", "low", "close", "volume", "vwap"]
FRAMES = {"1m": 1, "5m": 5, "15m": 15, "1h": 60, "1D": 1440}
UP, DOWN, MUTED = "#39D6A2", "#FF7389", "#A7B8C9"

def utcnow():
    return datetime.now(timezone.utc)

def ts(value):
    return pd.Timestamp(value).tz_convert("UTC")

def regular(t):
    local = t.tz_convert(NY)
    return local.weekday() < 5 and 570 <= local.hour * 60 + local.minute < 960

def parse_bar(b):
    p = [float(b[k]) for k in ("o", "h", "l", "c", "v")]
    return ts(b["t"]), dict(zip(FIELDS, p + [float(b.get("vw") or np.nan)]))

class Feed:
    """One shared connection per server process. No Streamlit calls in worker."""
    def __init__(self, key, secret):
        self.key, self.secret = key, secret
        self.lock = threading.RLock()
        self.minute = {s: {} for s in SYMBOLS}
        self.daily = {s: {} for s in SYMBOLS}
        self.trades = {s: None for s in SYMBOLS}
        self.status = "Starting"
        self.detail = "Loading history"
        self.rest_status = "Pending"
        self.last_message = None
        self.retries = 0
        self.authenticated = False
        self.subscribed = False
        self.fatal = False
        self.ws = None
        self.worker = threading.Thread(target=self.run, daemon=True)
        self.worker.start()
        threading.Thread(target=self.maintenance, daemon=True).start()

    def set_status(self, status, detail):
        with self.lock:
            self.status, self.detail = status, detail

    def load(self, timeframe, days):
        now = utcnow()
        args = dict(symbols=",".join(SYMBOLS), timeframe=timeframe,
                    start=(now - timedelta(days=days)).isoformat(),
                    end=now.isoformat(), feed="iex", adjustment="raw",
                    limit=10000, sort="asc")
        headers = {"APCA-API-KEY-ID": self.key, "APCA-API-SECRET-KEY": self.secret}
        daily = timeframe == "1Day"
        for _ in range(30):
            response = requests.get(REST, params=args, headers=headers, timeout=20)
            if response.status_code != 200:
                hints = {401: "Check API key and secret", 403: "Check key permissions and IEX entitlement",
                         429: "Rate limited; retry later"}
                raise RuntimeError(f"REST HTTP {response.status_code}: " +
                                   hints.get(response.status_code, "History request failed"))
            payload = response.json()
            with self.lock:
                for symbol, bars in (payload.get("bars") or {}).items():
                    if symbol not in SYMBOLS:
                        continue
                    store = self.daily[symbol] if daily else self.minute[symbol]
                    for bar in bars or []:
                        t, row = parse_bar(bar)
                        if daily:
                            if t.tz_convert(NY).date() >= pd.Timestamp(now).tz_convert(NY).date():
                                continue
                        elif not regular(t) or t + pd.Timedelta(minutes=1) > pd.Timestamp(now):
                            continue
                        # REST fetch cannot overwrite a newer stream revision.
                        store.setdefault(t, row)
            token = payload.get("next_page_token")
            if not token:
                return
            args["page_token"] = token
        raise RuntimeError("History pagination limit reached")

    def preload(self, initial=True):
        try:
            self.load("1Min", 21 if initial else 2)
            self.load("1Day", 220 if initial else 7)
            with self.lock:
                self.rest_status = "OK · IEX history loaded"
        except RuntimeError as e:
            with self.lock:
                self.rest_status = str(e)
        except Exception:
            with self.lock:
                self.rest_status = "History request failed (network or invalid response)"

    def maintenance(self):
        # Refresh daily history in long-running sessions and fill occasional minute gaps.
        while not self.fatal:
            time.sleep(900)
            if not self.fatal:
                self.preload(False)

    def on_open(self, ws):
        self.set_status("Authenticating", "Socket opened; awaiting Alpaca")
        ws.send(json.dumps({"action": "auth", "key": self.key, "secret": self.secret}))

    def on_message(self, ws, message):
        try:
            packet = json.loads(message)
            if isinstance(packet, dict):
                packet = [packet]
            with self.lock:
                self.last_message = utcnow()
            for item in packet:
                kind = item.get("T")
                if kind == "success" and item.get("msg") == "authenticated":
                    with self.lock:
                        self.authenticated = True
                    self.set_status("Subscribing", "Authenticated; subscribing to both ETFs")
                    ws.send(json.dumps({"action": "subscribe", "trades": list(SYMBOLS),
                                        "bars": list(SYMBOLS), "updatedBars": list(SYMBOLS)}))
                elif kind == "subscription":
                    if all(s in item.get("trades", []) and s in item.get("bars", []) for s in SYMBOLS):
                        with self.lock:
                            self.subscribed = True
                            self.retries = 0
                        self.set_status("Connected", "Authenticated; both trade and minute-bar subscriptions confirmed")
                        # Refill gaps outside websocket callback to avoid blocking ticks.
                        threading.Thread(target=self.preload, args=(False,), daemon=True).start()
                elif kind == "error":
                    code = item.get("code")
                    hints = {401: "Invalid request", 402: "Authentication failed; check secrets",
                             403: "Already authenticated", 404: "Authentication timeout",
                             405: "Symbol limit exceeded", 406: "Connection limit: close other Alpaca streams or reboot old app",
                             407: "Slow client", 408: "Feed unavailable with current subscription",
                             409: "Insufficient subscription"}
                    self.set_status("Alpaca error", f"Code {code}: {hints.get(code, 'See Alpaca Market Data permissions')}")
                    if code in (402, 405, 408, 409):
                        self.fatal = True
                    ws.close()
                    return
                else:
                    s = item.get("S")
                    if s not in SYMBOLS:
                        continue
                    if kind == "t":
                        t = ts(item["t"])
                        trade = (t, float(item["p"]))
                        with self.lock:
                            old = self.trades[s]
                            if old is None or t >= old[0]:
                                self.trades[s] = trade
                    elif kind in ("b", "u"):
                        t, row = parse_bar(item)
                        if not regular(t):
                            continue
                        with self.lock:
                            self.minute[s][t] = row
                            cutoff = pd.Timestamp(utcnow()) - pd.Timedelta(days=30)
                            if len(self.minute[s]) > 10000:
                                self.minute[s] = {k:v for k,v in self.minute[s].items() if k >= cutoff}
        except Exception:
            self.set_status("Message warning", "A stream message could not be processed")

    def on_error(self, ws, error):
        # Never show a raw exception or headers that might expose credentials.
        if self.status != "Alpaca error":
            self.set_status("Socket error", "Network or websocket error; reconnecting")

    def on_close(self, ws, code, msg):
        with self.lock:
            self.authenticated = self.subscribed = False
            if self.status not in ("Alpaca error", "Socket error"):
                self.status, self.detail = "Disconnected", f"Socket closed ({code or 'no code'}); retrying"

    def run(self):
        self.preload()
        while not self.fatal:
            self.set_status("Connecting", "Opening Alpaca IEX websocket")
            self.ws = websocket.WebSocketApp(WS, on_open=self.on_open, on_message=self.on_message,
                                             on_error=self.on_error, on_close=self.on_close)
            try:
                self.ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception:
                self.set_status("Socket error", "Network interruption; reconnecting")
            with self.lock:
                self.authenticated = self.subscribed = False
            if self.fatal:
                break
            self.retries += 1
            delay = min(60, 2 ** min(self.retries, 6))
            with self.lock:
                self.detail += f" · Retry in {delay}s"
            time.sleep(delay)

    def snapshot(self):
        with self.lock:
            return dict(minute={s:dict(v) for s,v in self.minute.items()},
                        daily={s:dict(v) for s,v in self.daily.items()},
                        trades=dict(self.trades), status=self.status, detail=self.detail,
                        rest=self.rest_status, subscribed=self.subscribed,
                        last_message=self.last_message)

def frame(rows):
    if not rows:
        return pd.DataFrame(columns=FIELDS, index=pd.DatetimeIndex([], tz="UTC"))
    return pd.DataFrame.from_dict(rows, orient="index").sort_index()[FIELDS]

def resample(rows, minutes, now):
    df = frame(rows)
    if df.empty:
        return df
    df = df[df.index + pd.Timedelta(minutes=1) <= now].copy()
    if df.empty:
        return df
    df.index = df.index.tz_convert(NY)
    df["pv"] = df["vwap"].fillna((df.high + df.low + df.close)/3) * df.volume
    # VWAP resets each regular session; use Alpaca's bar VWAP when available.
    session = df.index.normalize()
    df["session_vwap"] = df.groupby(session)["pv"].cumsum() / df.groupby(session)["volume"].cumsum().replace(0,np.nan)
    if minutes == 1:
        return df
    parts = []
    for day, group in df.groupby(session):
        start = day + pd.Timedelta(hours=9, minutes=30)
        out = group.resample(f"{minutes}min", origin=start).agg(
            open=("open","first"), high=("high","max"), low=("low","min"), close=("close","last"),
            volume=("volume","sum"), pv=("pv","sum"), session_vwap=("session_vwap","last"))
        out = out.dropna(subset=["close"])
        # A normal session ends at 16:00; clip the final 60-min bucket to that boundary.
        ends = pd.DatetimeIndex([min(x + pd.Timedelta(minutes=minutes), day + pd.Timedelta(hours=16)) for x in out.index])
        out = out[ends <= now.tz_convert(NY)]
        parts.append(out)
    return pd.concat(parts).sort_index() if parts else df.iloc[:0]

def wilder(s, n=14):
    # Wilder-style exponential smoothing, with a minimum warmup.
    return s.ewm(alpha=1/n, adjust=False, min_periods=n).mean()

def indicators(df):
    df = df.copy()
    if df.empty:
        return df
    c, h, l = df.close, df.high, df.low
    df["ema9"] = c.ewm(span=9, adjust=False, min_periods=9).mean()
    df["ema21"] = c.ewm(span=21, adjust=False, min_periods=21).mean()
    d = c.diff()
    gain, loss = wilder(d.clip(lower=0)), wilder(-d.clip(upper=0))
    df["rsi"] = (100 - 100/(1 + gain/loss)).mask((loss==0)&(gain==0),50).mask((loss==0)&(gain>0),100)
    df["macd"] = c.ewm(span=12, adjust=False, min_periods=12).mean() - c.ewm(span=26, adjust=False, min_periods=26).mean()
    df["signal"] = df.macd.ewm(span=9, adjust=False, min_periods=9).mean()
    df["hist"] = df.macd - df.signal
    tr = pd.concat([h-l, (h-c.shift()).abs(), (l-c.shift()).abs()],axis=1).max(axis=1)
    df["atr"] = wilder(tr)
    u, dn = h.diff(), -l.diff()
    plus = wilder(u.where((u>dn)&(u>0),0)) / df.atr.replace(0,np.nan) * 100
    minus = wilder(dn.where((dn>u)&(dn>0),0)) / df.atr.replace(0,np.nan) * 100
    df["plusdi"], df["minusdi"] = plus, minus
    df["adx"] = wilder(100*(plus-minus).abs()/(plus+minus).replace(0,np.nan))
    df["rvol"] = df.volume / df.volume.shift().rolling(20).mean().replace(0,np.nan)
    if "session_vwap" not in df:
        df["session_vwap"] = np.nan
    return df

def sign(a,b):
    if pd.isna(a) or pd.isna(b): return None
    return 1 if a>b else -1 if a<b else 0

def checks(row, daily=False):
    return {
        "Session VWAP": None if daily else sign(row.close,row.session_vwap),
        "EMA 9 / 21": sign(row.ema9,row.ema21),
        "RSI vs 50": sign(row.rsi,50),
        "MACD vs signal": sign(row.macd,row.signal),
        "DMI +DI / −DI": sign(row.plusdi,row.minusdi),
    }

def assessment(row, daily=False):
    hit = checks(row,daily)
    vals = [v for v in hit.values() if v is not None]
    up, down = vals.count(1), vals.count(-1)
    expected = 4 if daily else 5
    if len(vals) < expected or pd.isna(row.adx) or pd.isna(row.rvol):
        bias = "WARMING UP"
    elif row.adx < 20 or row.rvol < 1:
        bias = "NO TRADE"
    elif up >= expected-1 and up>down:
        bias = "BULLISH WATCH"
    elif down >= expected-1 and down>up:
        bias = "BEARISH WATCH"
    else:
        bias = "NO TRADE"
    return hit, up, down, len(vals), bias

def fmt(v, decimals=2):
    return "—" if pd.isna(v) else f"{v:,.{decimals}f}"

def chart(df,symbol,tf):
    x = df.tail(140)
    # Compact sequential x-axis preserves spacing across overnight IEX gaps.
    labels = x.index.tz_convert(NY).strftime("%m/%d %H:%M") if tf != "1D" else x.index.tz_convert(NY).strftime("%Y-%m-%d")
    n = np.arange(len(x))
    fig=make_subplots(rows=4,cols=1,shared_xaxes=True,vertical_spacing=.035,
                      row_heights=[.55,.15,.15,.15], subplot_titles=("Price · EMA / VWAP","Volume","RSI (14)","MACD"))
    fig.add_trace(go.Candlestick(x=n,open=x.open,high=x.high,low=x.low,close=x.close,
                    text=labels,name=symbol,increasing_line_color=UP,decreasing_line_color=DOWN),row=1,col=1)
    for field,name,color in [("ema9","EMA 9","#FFBE62"),("ema21","EMA 21","#72A7FF"),("session_vwap","VWAP","#BB99F5")]:
        if x[field].notna().any():
            fig.add_trace(go.Scatter(x=n,y=x[field],customdata=labels,mode="lines",name=name,
                          line=dict(color=color,width=1.3),hovertemplate="%{customdata}<br>%{y:.2f}<extra>%{fullData.name}</extra>"),row=1,col=1)
    colors=np.where(x.close>=x.open,UP,DOWN)
    fig.add_trace(go.Bar(x=n,y=x.volume,customdata=labels,marker_color=colors,name="IEX volume",showlegend=False),row=2,col=1)
    fig.add_trace(go.Scatter(x=n,y=x.rsi,customdata=labels,line=dict(color="#BB99F5"),name="RSI",showlegend=False),row=3,col=1)
    for level in (30,50,70): fig.add_hline(y=level,line_dash="dot",line_color="#46576B",row=3,col=1)
    fig.update_yaxes(range=[0,100],row=3,col=1)
    fig.add_trace(go.Bar(x=n,y=x["hist"],marker_color=np.where(x["hist"]>=0,UP,DOWN),name="Histogram",showlegend=False),row=4,col=1)
    for f,name,c in [("macd","MACD","#72A7FF"),("signal","Signal","#FFBE62")]:
        fig.add_trace(go.Scatter(x=n,y=x[f],line=dict(color=c,width=1),name=name),row=4,col=1)
    ticks=list(range(0,len(n),max(1,len(n)//6)))
    fig.update_xaxes(rangeslider_visible=False,showgrid=False)
    fig.update_xaxes(tickmode="array",tickvals=ticks,ticktext=[labels[i] for i in ticks],row=4,col=1)
    fig.update_yaxes(gridcolor="#253449",side="right",zeroline=False)
    fig.update_layout(template="plotly_dark",paper_bgcolor="#101A29",plot_bgcolor="#101A29",
                      height=640,margin=dict(l=12,r=12,t=35,b=20),legend=dict(orientation="h",y=1.04),
                      hovermode="x unified",uirevision=f"{symbol}-{tf}")
    return fig

def history(df,daily):
    events=[]
    prev=None
    for t,row in df.tail(220).iterrows():
        hit,u,d,n,bias=assessment(row,daily)
        signature=(bias,tuple(hit.values()))
        if signature != prev:
            events.append({"Candle (ET)":t.tz_convert(NY).strftime("%m/%d %H:%M"),"Watch state":bias,
                           "Up hits":u,"Down hits":d,"Available":n,
                           "Up triggers":", ".join(k for k,v in hit.items() if v==1),
                           "Down triggers":", ".join(k for k,v in hit.items() if v==-1)})
        prev=signature
    return pd.DataFrame(events[-12:][::-1])

def credentials():
    try:
        key=st.secrets.get("APCA_API_KEY_ID","")
        secret=st.secrets.get("APCA_API_SECRET_KEY","")
    except Exception:
        key=secret=""
    return str(key or os.getenv("APCA_API_KEY_ID","")).strip(), str(secret or os.getenv("APCA_API_SECRET_KEY","")).strip()

@st.cache_resource(show_spinner=False)
def get_feed(_key,_secret):
    return Feed(_key,_secret)

def main():
    st.set_page_config(page_title="Signal Desk | QQQ + GLD",layout="wide")
    st.title("Signal Desk")
    st.caption("QQQ / GLD   ·   ALPACA IEX   ·   READ-ONLY")
    key,secret=credentials()
    if not key or not secret or key.startswith("YOUR_") or secret.startswith("YOUR_"):
        st.error("Missing Alpaca credentials. Add APCA_API_KEY_ID and APCA_API_SECRET_KEY in Streamlit Cloud → Settings → Secrets, save and reboot.")
        st.stop()
    feed=get_feed(key,secret)
    with st.sidebar:
        st.header("Desk controls")
        tf=st.radio("Confirmed candle timeframe",list(FRAMES),index=1,horizontal=False)
        refresh=st.selectbox("Screen refresh",["1 second","2 seconds","5 seconds"],index=0)
        symbol=st.radio("Chart focus",SYMBOLS,horizontal=True)
        st.caption("Every received trade updates server state; screen draws snapshots at the selected rate. Indicators use completed regular-session candles, not individual ticks.")
        st.caption("IEX is one venue, not consolidated volume or prices. No orders are sent.")
    interval={"1 second":1,"2 seconds":2,"5 seconds":5}[refresh]

    @st.fragment(run_every=interval)
    def dashboard():
        snap=feed.snapshot()
        now=pd.Timestamp(utcnow())
        st.write(("🟢 " if snap["subscribed"] else "🟠 ") + "**" + snap["status"] + "** · " + snap["detail"])
        st.caption(snap["rest"] + " · Last socket message: " +
                   (snap["last_message"].astimezone(timezone.utc).strftime("%H:%M:%S UTC") if snap["last_message"] else "—") +
                   " · All chart labels Eastern Time")
        ds={}
        cards=st.columns(2)
        for s,col in zip(SYMBOLS,cards):
            minute=resample(snap["minute"][s],FRAMES[tf],now) if tf!="1D" else frame(snap["daily"][s])
            ds[s]=indicators(minute)
            data=ds[s]
            trade=snap["trades"][s]
            fresh=bool(trade and snap["subscribed"] and (now-trade[0]).total_seconds()<120 and regular(now))
            with col:
                st.subheader(s + (" · Nasdaq-100" if s=="QQQ" else " · Gold"))
                latest=trade[1] if trade else (data.close.iloc[-1] if not data.empty else None)
                st.metric("Last IEX trade" if trade else "Historical close",fmt(latest) if latest is not None else "—")
                if trade:
                    st.caption("Trade: "+trade[0].tz_convert(NY).strftime("%m/%d %H:%M:%S ET") + (" · Recent" if fresh else " · Stale / outside regular hours"))
                if data.empty:
                    st.info("Waiting for completed historical candles.")
                    continue
                row=data.iloc[-1]; hits,u,d,n,bias=assessment(row,tf=="1D")
                age=(now-data.index[-1]).total_seconds()/60
                bar_fresh= tf!="1D" and age <= FRAMES[tf]+5
                if not fresh or (tf!="1D" and not bar_fresh):
                    shown="NO LIVE SIGNAL"
                else:
                    shown=bias
                st.markdown(f"**{shown}**")
                st.caption(f"Last confirmed candle: {data.index[-1].tz_convert(NY):%m/%d %H:%M ET} · Historical/confirmed state: {bias}")
                a,b=st.columns(2)
                a.metric("Up indicator hits",f"{u}/{n}" if n else "—")
                b.metric("Down indicator hits",f"{d}/{n}" if n else "—")
                if n:
                    st.progress(u/n,text="Up alignment · not probability")
                labels={1:"🟢 UP", -1:"🔴 DOWN",0:"⚪ NEUTRAL",None:"— N/A"}
                reading=[fmt(row.session_vwap),f"{fmt(row.ema9)} / {fmt(row.ema21)}",fmt(row.rsi,1),
                         f"{fmt(row.macd,4)} / {fmt(row.signal,4)}",f"{fmt(row.plusdi,1)} / {fmt(row.minusdi,1)}"]
                table=pd.DataFrame({"Indicator":list(hits),"Value":reading,"Hit":[labels[v] for v in hits.values()]})
                st.dataframe(table,hide_index=True,use_container_width=True)
                a,b,c=st.columns(3)
                a.metric("ADX",fmt(row.adx,1)); b.metric("Relative volume",fmt(row.rvol,2)+"×" if pd.notna(row.rvol) else "—"); c.metric("ATR",fmt(row.atr))
                st.caption("ADX ≥20 and relative volume ≥1× are watch filters; neither is an up/down vote.")
        st.divider()
        st.subheader(f"{symbol} · {tf} candlesticks")
        df=ds[symbol]
        if df.empty:
            st.info("Chart will appear when history is available.")
        else:
            st.plotly_chart(chart(df,symbol,tf),use_container_width=True,key=f"chart-{symbol}-{tf}",
                            config={"displaylogo":False,"scrollZoom":True})
            st.caption("Last 140 observed candles; missing intervals are not fabricated. Daily mode has no session VWAP.")
            st.subheader("Recent signal changes")
            st.dataframe(history(df,tf=="1D"),hide_index=True,use_container_width=True)
            st.caption("Reconstructed from recent completed candles; not an execution log or backtest. History is not persisted across reboots.")
        with st.expander("How to read the signals / limitations"):
            st.write("Up/down hits count VWAP, EMA, RSI, MACD and directional movement alignment. Missing readings are not counted as bearish. Bullish/bearish watch requires at least four of five (three of four on daily), ADX ≥20 and relative volume ≥1. Otherwise no trade or warming up. These are heuristic watch states, not validated probabilities or instructions to buy or sell.")
            st.write("Relative volume compares the current bar with the prior 20 observed bars, not time-of-day adjusted. The free feed samples IEX only. Session handling uses standard 09:30–16:00 ET weekdays, not a holiday/early-close calendar. Daily history excludes today's unfinished bar. Higher timeframe bars may contain sparse IEX trades. Candle revisions can change historical signals.")
            st.write("Probability of success: not available. A separately validated, out-of-sample model with a defined forecast horizon and costs is required. Live prices may update after-hours; confirmed signals use regular hours only.")
            st.write("If error 406 appears, close other IEX WebSocket clients using these credentials, then allow reconnection. For authentication or entitlement errors, check secrets and reboot. If markets are closed, a connected socket can legitimately have no recent ticks.")
    dashboard()

if __name__=="__main__":
    main()
