# QQQ + GLD Live Signal Desk

## 1. Install
In Terminal:
```bash
cd ~/Downloads/qqq_gld_dashboard
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 2. Add Alpaca keys
Copy `.env.example` to `.env`:
```bash
cp .env.example .env
```
Edit `.env` in a text editor and replace the placeholders. Never share this file or commit it to Git.

## 3. Run
```bash
streamlit run app.py
```
Your browser should open to the local dashboard. Stop it with Control-C in Terminal.

## Notes
- Uses Alpaca's free IEX real-time feed (`v2/iex`), not consolidated SIP.
- Subscribes to QQQ and GLD trades and minute bars.
- Indicator history accumulates after the app starts. Keep it running to build enough bars.
- The score is a simple indicator checklist, not a measured probability or a buy/sell instruction.
- This is read-only and does not place trades.
