#!/usr/bin/env python3
"""
HAWK TRADER v18 — All-In, No Partials, Premium Divergence

  ENTRY:
  - CONVICTION: 0.64-0.80 (cap blocks chasing) | VOTES_MIN: 6 | Categories: 2 of 3
  - IMS gate: -0.05 to +0.40 (tightened ceiling — high IMS = chasing)
  - SIGNAL_PERSISTENCE: 3 out of 5 ticks (sliding window)
  - Premium Divergence Filter: blocks wrong-direction entries via CE/PE velocity divergence
  EXIT:
  - SL: 11pts | STALL KILL: exit dead trades (<2pts peak) at market after 200s
  - PROGRESSIVE CHANDELIER: 15→13→11→9 trail as peak grows (holds through 10-15pt pullbacks)
  - BREAKEVEN: SL -> entry+1.0 at 10pts profit
  - BLIND HOLD: 30s (escapes permanently at 8+ pts profit; hard SL still active)
  - ALL-IN: No partial booking. Capital compounds on every trade.
"""
import sys as _sys
try:
    _sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    _sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

import os, sys, time, threading, logging, logging.handlers
import json
from dataclasses import dataclass
from typing import Optional, List, Tuple
from datetime import datetime, timedelta, timezone
from collections import deque

import multiprocessing as mp

from breeze_connect import BreezeConnect

try:
    import login as _login
except ImportError:
    print("FATAL: login.py not found"); sys.exit(1)

try:
    from rich.console import Console
    from rich.live import Live
    from rich.table import Table
    from rich.panel import Panel
    from rich.text import Text
    from rich.layout import Layout
    from rich.align import Align
    from rich import box
    RICH = True
except ImportError:
    RICH = False

_DIR = os.path.dirname(os.path.abspath(__file__))

# ── Sound setup ──────────────────────────────────────────────────────────────
import struct as _struct, math as _math
_IS_MAIN_PROC = (mp.current_process().name == "MainProcess")
HAS_SOUND     = False
_SND_ENTRY    = None
_SND_WIN      = None
_SND_LOSS     = None
_ALERT_MP3 = os.path.join(_DIR, "alert.mp3")

def _generate_tone(freq: int, duration_ms: int, volume: float = 0.85) -> bytes:
    sr  = 22050
    n   = int(sr * duration_ms / 1000)
    buf = bytearray(n * 2)
    for i in range(n):
        fade = 1.0 - (i / n) ** 0.3
        val  = int(32767 * volume * fade * _math.sin(2 * _math.pi * freq * i / sr))
        _struct.pack_into("<h", buf, i * 2, max(-32767, min(32767, val)))
    return bytes(buf)

if _IS_MAIN_PROC:
    try:
        import pygame
        pygame.mixer.pre_init(22050, -16, 1, 512)
        pygame.mixer.init()
        if pygame.mixer.get_init():
            if os.path.exists(_ALERT_MP3):
                _SND_ENTRY = pygame.mixer.Sound(_ALERT_MP3)
                _SND_WIN   = pygame.mixer.Sound(_ALERT_MP3)
                _SND_LOSS  = pygame.mixer.Sound(_ALERT_MP3)
                _SND_ENTRY.set_volume(1.0)
                _SND_WIN.set_volume(0.6)
                _SND_LOSS.set_volume(0.9)
            else:
                _SND_ENTRY = pygame.mixer.Sound(buffer=_generate_tone(1000, 300))
                _SND_WIN   = pygame.mixer.Sound(buffer=_generate_tone(880,  200))
                _SND_LOSS  = pygame.mixer.Sound(buffer=_generate_tone(400,  500))
                _SND_ENTRY.set_volume(0.9)
                _SND_WIN.set_volume(0.8)
                _SND_LOSS.set_volume(0.9)
            HAS_SOUND = True
    except Exception as _e:
        print(f"  [WARN] Sound init failed: {_e}")

def play_sound(kind: str = "entry"):
    if not HAS_SOUND:
        return
    try:
        snd = {"entry": _SND_ENTRY, "win": _SND_WIN, "loss": _SND_LOSS}.get(kind)
        if snd is not None:
            snd.play()
    except Exception:
        pass

from hawk_feed import (
    PriceStore, FeedManager, build_snapshot,
    _NEW_TICK_EVENT,
)

IST = timezone(timedelta(hours=5, minutes=30))
_IS_MAIN = (mp.current_process().name == "MainProcess")

# =============================================================================
# CONFIG
# =============================================================================
class CFG:
    STOCK_CODE        = "NIFTY"
    SPOT_FRAGMENT     = "NIFTY 50"
    EXCHANGE          = "NFO"
    STRIKE_STEP       = 50
    LOT_SIZE          = 25
    NUM_STRIKES       = 8
    EXPIRY_DATE       = "2026-03-30"
    FUTURES_EXPIRY    = "2026-03-30"

    @staticmethod
    def ws_expiry() -> str:
        d = datetime.strptime(CFG.EXPIRY_DATE, "%Y-%m-%d")
        return d.strftime("%d-%b-%Y")

    @staticmethod
    def futures_ws_expiry() -> str:
        d = datetime.strptime(CFG.FUTURES_EXPIRY, "%Y-%m-%d")
        return d.strftime("%d-%b-%Y")

    @staticmethod
    def futures_rest_expiry() -> str:
        d = datetime.strptime(CFG.FUTURES_EXPIRY, "%Y-%m-%d")
        return d.strftime("%Y-%m-%dT06:00:00.000Z")

    @staticmethod
    def rest_expiry() -> str:
        d = datetime.strptime(CFG.EXPIRY_DATE, "%Y-%m-%d")
        return d.strftime("%Y-%m-%dT06:00:00.000Z")

    STARTING_CAPITAL  = 100_000.0
    MAX_OPEN          = 1
    SLIPPAGE          = 0.50
    MIN_PREMIUM       = 40.0             # v17.2: widened from 50 — realistic data calibration
    MAX_PREMIUM       = 350.0            # v17.2: widened from 280 — capture higher-IV entries
    CONVICTION_MIN    = 0.64           # v17.3: raised — match engine floor, 0.60 was coin-flip

    SL_MIN            = 11.0           # v17.3: sweep winner — 11pts room for realistic vol
    SIGNAL_PERSISTENCE_TICKS = 3       # v17.1: need 3 out of last 5 ticks
    SIGNAL_PERSIST_WINDOW    = 5       # sliding window size

    VOTES_MIN         = 6              # v17.2: matches engine MIN_SIGNALS_REQUIRED
    HIGH_QUALITY_VOTES = 10
    HIGH_QUALITY_CONV  = 0.75

    MARKET_OPEN_H     = 9
    MARKET_OPEN_M     = 15
    MARKET_CLOSE_H    = 15
    MARKET_CLOSE_M    = 30
    AVOID_FIRST_MINS  = 5
    AVOID_LAST_MINS   = 15
    NO_ENTRY_AFTER_H  = 15
    NO_ENTRY_AFTER_M  = 15
    TRADE_COOLDOWN    = 0              # v17.3: removed win cooldown — if signal is strong, enter immediately
    SL_COOLDOWN       = 120            # v17.3: keep loss cooldown — need brief pause after SL hit
    MAX_SPREAD        = 2.0

    SNAP_INTERVAL     = 1.0

    # v17.3: Stall detection — kill dead trades or tighten SL
    ADAPTIVE_SL_SECONDS  = 200.0       # stall window (~720 ticks)
    ADAPTIVE_SL_MIN_MOVE = 5.0         # need 5pts in 200s to avoid stall action
    SL_TIGHT             = 9.0         # v17.3: tightened SL (SL_MIN - 2)
    STALL_KILL           = True        # v17.3: sweep winner — exit dead trades at market
    STALL_KILL_THRESHOLD = 2.0         # v17.3: kill if peak < 2pts after stall window

    # v17: Chandelier Exit — ATR-based trailing that hangs from peak price
    # Trail = peak_price - (CHANDELIER_MULT × ATR)
    # This adapts to actual market volatility instead of fixed percentages
    CHANDELIER_ATR_PERIOD = 10         # 10 one-minute candles for ATR
    CHANDELIER_MULT       = 2.5        # v17.2: 2.5× ATR — wider trail to hold winners longer
    CHANDELIER_MIN_PROFIT = 8.0        # v17.2: activate after 8pts — avoid premature trailing

    # v17.2: Breakeven move — once up by trigger, move SL to entry
    BREAKEVEN_TRIGGER     = 10.0       # v17.5: synced with backtest
    BREAKEVEN_BUFFER      = 1.0        # v17.2: raised from 0.5 — cover costs + slippage

    # v18: ALL-IN — no partial booking. Full capital on every trade.
    # Partial booking was giving away big moves (50% at 8pts = only 22pts captured on a 60pt move)

    # v18: Blind hold reduced, with early escape
    MIN_HOLD_SECONDS      = 30.0       # 30s blind hold (was 45s)
    HOLD_ESCAPE_PTS       = 8.0        # if trade hits 8+ pts, blind hold permanently off

    # v17.4: Dead zone REMOVED — engine quality gates handle all regimes
    # (Previously: 12:00-13:00 blocked. Data shows no consistent midday penalty.)

    # v17.3: Removed arbitrary guardrails — engine quality gates are the real filter
    MAX_TRADES_PER_HOUR = 99           # v17.3: removed hard cap
    MAX_CONSEC_SL_SAME_DIR = 99        # v17.3: removed direction block — engine handles this

    CONFIG_JSON       = os.path.join(_DIR, "hawk_config.json")
    TRADE_LOG         = os.path.join(_DIR, "hawk_trades.json")
    LEARNING_FILE     = os.path.join(_DIR, "hawk_learning.json")
    LOG_FILE          = os.path.join(_DIR, "logs", "hawk_main.log")

# ── Logging setup ────────────────────────────────────────────────────────────
if _IS_MAIN:
    os.makedirs(os.path.dirname(CFG.LOG_FILE), exist_ok=True)
    _fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%H:%M:%S")
    _fh  = logging.handlers.RotatingFileHandler(
        CFG.LOG_FILE, maxBytes=5_000_000, backupCount=3, encoding="utf-8")
    _fh.setFormatter(_fmt); _fh.setLevel(logging.DEBUG)
    _ch = logging.StreamHandler(sys.stdout)
    _ch.setFormatter(_fmt); _ch.setLevel(logging.CRITICAL)
    log = logging.getLogger("hawk")
    log.setLevel(logging.INFO)
    log.addHandler(_fh); log.addHandler(_ch)
    for _bl in ("WebsocketLogger", "APILogger"):
        logging.getLogger(_bl).propagate = False
else:
    log = logging.getLogger("hawk_child")
    log.addHandler(logging.NullHandler())

# =============================================================================
# PREMIUM TRACKER  (ported from backtest — gates entries on momentum)
# =============================================================================
class PremTracker:
    """Tracks recent ATM CE/PE premium history to gate entries.
    Ensures we only enter when premium is actively rising and not fading.
    Aligned with backtest PremTracker exactly."""
    def __init__(self):
        self.ce: deque = deque(maxlen=15)
        self.pe: deque = deque(maxlen=15)

    def update(self, ce_ltp: float, pe_ltp: float):
        if ce_ltp > 0: self.ce.append(ce_ltp)
        if pe_ltp  > 0: self.pe.append(pe_ltp)

    def rising(self, direction: str, n: int = 3) -> bool:
        """Latest premium is higher than n bars ago. True if not enough data (benefit of doubt)."""
        h = list(self.ce) if direction == "CE" else list(self.pe)
        if len(h) < n + 1: return True
        return h[-1] > h[-(n + 1)]

    def not_fading(self, direction: str, n: int = 10, mx: float = 0.02) -> bool:
        """Premium has not dropped more than mx% from its n-bar peak. True if insufficient data."""
        h = list(self.ce) if direction == "CE" else list(self.pe)
        if len(h) < n: return True
        pk = max(h[-n:])
        return ((pk - h[-1]) / pk) <= mx if pk > 0 else True

    def reset(self):
        self.ce.clear(); self.pe.clear()


# =============================================================================
# DECISION QUEUE
# =============================================================================
class DecisionQueue:
    def __init__(self):
        self._d = None
        self._lock = threading.Lock()
    def put(self, d: dict):
        with self._lock:
            self._d = d
    def peek(self) -> Optional[dict]:
        with self._lock:
            return self._d
    def get_latest(self) -> Optional[dict]:
        with self._lock:
            d = self._d
            self._d = None
            return d

# =============================================================================
# BRAIN BRIDGE
# =============================================================================
class BrainBridge:
    SNAP_Q_MAX     = 50
    DECISION_Q_MAX = 5
    RESULT_Q_MAX   = 200

    def __init__(self):
        self.snap_mp_q     = mp.Queue(maxsize=self.SNAP_Q_MAX)
        self.decision_mp_q = mp.Queue(maxsize=self.DECISION_Q_MAX)
        self.result_q      = mp.Queue(maxsize=self.RESULT_Q_MAX)
        self.decision_q    = DecisionQueue()
        self._process: Optional[mp.Process] = None
        self._bridge: Optional[threading.Thread] = None
        self._running = False
        self._snap_count = 0

    def start(self):
        self._running = True
        try:
            from hawk_brain import run_brain
        except ImportError:
            log.critical("BrainBridge: hawk_brain.py not found")
            raise
        self._process = mp.Process(
            target=run_brain,
            args=(self.snap_mp_q, self.decision_mp_q, self.result_q),
            daemon=True, name="HawkBrain",
        )
        self._process.start()
        log.info("BrainBridge: HawkBrain started (pid=%d)", self._process.pid)
        self._bridge = threading.Thread(
            target=self._drain, daemon=True, name="BrainBridge")
        self._bridge.start()

    def stop(self):
        self._running = False
        try:
            self.snap_mp_q.put_nowait(None)
        except Exception:
            pass
        if self._bridge and self._bridge.is_alive():
            self._bridge.join(timeout=1.0)
        if self._process and self._process.is_alive():
            self._process.join(timeout=3.0)
            if self._process.is_alive():
                self._process.terminate()

    def is_alive(self) -> bool:
        return self._process is not None and self._process.is_alive()

    def feed(self, snap: dict):
        try:
            self.snap_mp_q.put_nowait(snap)
        except Exception:
            try:
                self.snap_mp_q.get_nowait()
                self.snap_mp_q.put_nowait(snap)
            except Exception:
                pass

    def send_result(self, result: dict):
        try:
            self.result_q.put_nowait(result)
        except Exception:
            pass

    def _drain(self):
        _first = True
        _last_hb = time.monotonic()
        while self._running:
            try:
                d = self.decision_mp_q.get(timeout=0.5)
                self.decision_q.put(d)
                if _first:
                    log.info("BrainBridge: first decision received dir=%s score=%.2f",
                             d.get("entry_direction","?"), d.get("entry_conviction",0))
                    _first = False
                now = time.monotonic()
                if now - _last_hb > 60:
                    log.info("BrainBridge: drain alive, brain pid=%s alive=%s",
                             self._process.pid if self._process else "?",
                             self.is_alive())
                    _last_hb = now
            except Exception:
                pass
        log.warning("BrainBridge._drain: _running cleared, thread exiting")

# =============================================================================
# PAPER TRADER
# =============================================================================
@dataclass
class Trade:
    id:           int
    direction:    str
    strike:       float
    entry_price:  float
    entry_time:   str
    entry_epoch:  float
    stop_loss:    float
    target:       float
    sl_pts:       float
    tgt_pts:      float
    peak_price:   float      = 0.0
    trail_sl:     Optional[float] = None
    exit_price:   Optional[float] = None
    exit_time:    Optional[str]   = None
    exit_reason:  Optional[str]   = None
    pnl_pts:      Optional[float] = None
    status:       str             = "OPEN"
    conviction:   float           = 0.0
    smart_money:  str             = ""
    votes:        int             = 0
    entry_capital: float          = 0.0
    tightened:    bool            = False
    vix_regime:   str             = "MID"
    sl_adapted:   bool            = False
    probability:  float           = 0.0
    # v18: Chandelier exit fields (no partial booking)
    moved_to_breakeven: bool      = False
    hold_escaped:       bool      = False  # v18: blind hold auto-disabled at 8+ pts

class PaperTrader:
    def __init__(self, prices: PriceStore):
        self._prices    = prices
        self._lock      = threading.Lock()
        self._next_id   = 1
        self.capital    = CFG.STARTING_CAPITAL
        self.open:  List[Trade] = []
        self.closed: List[Trade] = []
        self._last_trade_epoch: float = 0.0
        self._last_exit_epoch: float  = 0.0
        self._last_exit_was_sl: bool  = False  # True = loss, triggers SL_COOLDOWN
        self._consec_sl: dict = {"CE": 0, "PE": 0}
        self._dir_blocked: dict = {"CE": False, "PE": False}  # v17: hard block after MAX_CONSEC_SL
        self._recent_entry_epochs: deque = deque(maxlen=20)     # v17: for hourly rate limit
        self.reentry_block: str  = ""
        self.consecutive_ticks_ce = 0
        self.consecutive_ticks_pe = 0
        self._load()

    # ── Entry ─────────────────────────────────────────────────────────────────
    def enter(self, direction: str, conviction: float,
              votes: int = 0, smart_money: str = "", suggested_sl: float = 0.0,
              brain_decision: dict = None) -> Optional[Trade]:
        with self._lock:
            if len(self.open) >= CFG.MAX_OPEN:
                log.info("Entry rejected: MAX_OPEN reached (%d)", CFG.MAX_OPEN)
                return None

            now = time.monotonic()
            elapsed_entry = now - self._last_trade_epoch
            if elapsed_entry < CFG.TRADE_COOLDOWN:
                remaining = CFG.TRADE_COOLDOWN - elapsed_entry
                self.reentry_block = f"Cooldown: {remaining:.0f}s left"
                return None

            elapsed_exit = now - self._last_exit_epoch if self._last_exit_epoch > 0 else 9999
            if self._last_exit_was_sl and elapsed_exit < CFG.SL_COOLDOWN:
                remaining = CFG.SL_COOLDOWN - elapsed_exit
                self.reentry_block = f"SL Cooldown: {remaining:.0f}s left"
                return None
            elif elapsed_exit < CFG.TRADE_COOLDOWN:
                remaining = CFG.TRADE_COOLDOWN - elapsed_exit
                self.reentry_block = f"Exit Cooldown: {remaining:.0f}s left"
                return None

            # v17: Hard block — direction completely blocked after MAX_CONSEC_SL consecutive losses
            if self._dir_blocked.get(direction, False):
                self.reentry_block = f"HARD BLOCK: {direction} blocked after {CFG.MAX_CONSEC_SL_SAME_DIR}× consecutive SL"
                log.info(self.reentry_block)
                return None

            # v17: Hourly rate limit — max N trades per rolling 60-min window
            now = time.monotonic()
            cutoff = now - 3600.0
            recent = [ep for ep in self._recent_entry_epochs if ep > cutoff]
            if len(recent) >= CFG.MAX_TRADES_PER_HOUR:
                self.reentry_block = f"Rate limit: {len(recent)}/{CFG.MAX_TRADES_PER_HOUR} trades this hour"
                log.info(self.reentry_block)
                return None

            consec_same = self._consec_sl.get(direction, 0)
            min_conv = CFG.CONVICTION_MIN
            # v17: consecutive SL bumps — +0.05 per consecutive SL
            if consec_same >= 1: min_conv += 0.05 * consec_same

            if conviction < min_conv:
                msg = (f"ReEntry gate: {consec_same}×SL — need {min_conv:.0%} conv got {conviction:.0%}")
                log.info(msg)
                self.reentry_block = msg
                return None
            else:
                self.reentry_block = ""

            atm   = self._prices.atm
            right = "call" if direction == "CE" else "put"
            price = self._prices.get_option_price(atm, right)
            if price < CFG.MIN_PREMIUM:
                return None

            bid = self._prices.opt_bid.get((atm, right), 0.0)
            ask = self._prices.opt_ask.get((atm, right), 0.0)
            if bid > 0 and ask > 0:
                spread = ask - bid
                if spread > CFG.MAX_SPREAD:
                    return None

            now_ist = datetime.now(IST)
            cutoff  = now_ist.replace(hour=CFG.NO_ENTRY_AFTER_H, minute=CFG.NO_ENTRY_AFTER_M, second=0, microsecond=0)
            if now_ist >= cutoff:
                return None

            entry   = price          # backtest: enters at LTP, no slippage added
            if entry > CFG.MAX_PREMIUM:
                return None

            final_sl = CFG.SL_MIN
            final_tgt = final_sl * 3.0  # v17: 7 * 3 = 21pts target
            sl_lvl  = entry - final_sl
            tgt_lvl = entry + final_tgt

            vix_regime = brain_decision.get("vix_regime", "MID") if brain_decision else "MID"
            prob = float(brain_decision.get("probability", 0.0)) if brain_decision else 0.0

            t = Trade(
                id          = self._next_id,
                direction   = direction,
                strike      = atm,
                entry_price = entry,
                entry_time  = now_ist.strftime("%H:%M:%S"),
                entry_epoch = time.monotonic(),
                stop_loss   = sl_lvl,
                target      = tgt_lvl,
                sl_pts      = final_sl,
                tgt_pts     = final_tgt,
                peak_price  = entry,
                conviction  = conviction,
                smart_money = smart_money,
                votes       = votes,
                entry_capital = self.capital,
                tightened   = False,
                vix_regime  = vix_regime,
                sl_adapted  = False,
                probability = prob,
            )
            self.open.append(t)
            self._next_id += 1
            self._last_trade_epoch = time.monotonic()
            self._recent_entry_epochs.append(self._last_trade_epoch)  # v17: rate limit tracking
            log.info("ENTRY #%d %s %s @₹%.2f SL=%.1f TGT=%.1f P(win)=%.0f%% VIX=%s",
                     t.id, direction, atm, entry, final_sl, final_tgt, prob*100, vix_regime)
            self._save()
            return t

    # ── Exit checks ───────────────────────────────────────────────────────────
    def check_exits(self, brain_decision: Optional[dict] = None) -> List[Tuple[Trade, str]]:
        closed = []
        with self._lock:
            for t in list(self.open):
                result = self._check_exit(t, brain_decision=brain_decision)
                if result:
                    closed.append((t, result))
                    self.open.remove(t)
                    self.closed.append(t)
        if closed:
            self._save()
        return closed

    def _check_exit(self, t: Trade, brain_decision: Optional[dict] = None) -> Optional[str]:
        right = "call" if t.direction == "CE" else "put"
        price = self._prices.get_option_price(t.strike, right)
        if price <= 0:
            return None

        # v18: Blind hold — 30s, but escape permanently if trade hits 8+ pts
        elapsed_s = time.monotonic() - t.entry_epoch
        in_hold = elapsed_s < CFG.MIN_HOLD_SECONDS and not t.hold_escaped
        if in_hold:
            cp_hold = price - t.entry_price
            if cp_hold >= CFG.HOLD_ESCAPE_PTS:
                t.hold_escaped = True
                in_hold = False
            if in_hold:
                if price > t.peak_price:
                    t.peak_price = price
                # Hard SL still active during blind hold
                if price <= t.stop_loss:
                    t.exit_price = price
                    t.exit_time = datetime.now(IST).strftime("%H:%M:%S")
                    t.exit_reason = "SL HIT"
                    t.pnl_pts = price - t.entry_price
                    t.status = "CLOSED"
                    self._finalize_trade(t)
                    return "SL HIT"
                return None

        if price > t.peak_price:
            t.peak_price = price
        peak_profit = t.peak_price - t.entry_price
        current_profit = price - t.entry_price

        # ── Stage 1: Stall check — kill dead trades or tighten SL ──
        if not t.sl_adapted:
            elapsed = time.monotonic() - t.entry_epoch
            if elapsed >= CFG.ADAPTIVE_SL_SECONDS and peak_profit < CFG.ADAPTIVE_SL_MIN_MOVE:
                if CFG.STALL_KILL and peak_profit < CFG.STALL_KILL_THRESHOLD:
                    log.info("STALL KILL #%d: dead trade (peak=%.2f<%.1f in %.0fs) -> exit at market",
                             t.id, peak_profit, CFG.STALL_KILL_THRESHOLD, elapsed)
                    t.exit_price = price
                    t.exit_time = datetime.now(IST).strftime("%H:%M:%S")
                    t.exit_reason = "STALL KILL"
                    t.pnl_pts = price - t.entry_price
                    t.status = "CLOSED"
                    self._finalize_trade(t)
                    return "STALL KILL"
                new_sl = t.entry_price - CFG.SL_TIGHT
                if new_sl > t.stop_loss:
                    t.stop_loss = new_sl
                    t.sl_adapted = True
                    log.info("ADAPTIVE SL #%d: stalled (peak=%.2f<%.1f in %.0fs) -> ep-%.1f",
                             t.id, peak_profit, CFG.ADAPTIVE_SL_MIN_MOVE, elapsed, CFG.SL_TIGHT)

        # ── Stage 2: Move to breakeven once in profit by 1× SL ──
        if not t.moved_to_breakeven and peak_profit >= CFG.BREAKEVEN_TRIGGER:
            be_sl = t.entry_price + CFG.BREAKEVEN_BUFFER
            if be_sl > t.stop_loss:
                t.stop_loss = be_sl
                t.moved_to_breakeven = True
                log.info("BREAKEVEN #%d: peak=%.1f → SL moved to entry+%.1f",
                         t.id, peak_profit, CFG.BREAKEVEN_BUFFER)

        # ── Stage 3: Progressive Chandelier Exit (ATR-based trail from peak) ──
        # v17.3: Trail tightens as profit grows — captures more from big winners
        trail_sl = t.trail_sl if t.trail_sl is not None else t.stop_loss

        if peak_profit >= CFG.CHANDELIER_MIN_PROFIT:
            # v17.5: Progressive Chandelier — synced with backtest
            # Real NIFTY ATM pullbacks: 12-18pts during trends
            # Wider trail at start, tighten as profit grows
            if peak_profit >= 50:
                trail_width = 9.0    # monster move — lock gains
            elif peak_profit >= 35:
                trail_width = 11.0   # strong move — protect
            elif peak_profit >= 20:
                trail_width = 13.0   # confirmed trend — moderate room
            else:
                trail_width = 15.0   # early trend — max room for pullbacks
            atr = trail_width / CFG.CHANDELIER_MULT  # reverse-compute to keep same trail logic

            chandelier_sl = t.peak_price - (CFG.CHANDELIER_MULT * atr)
            trail_sl = max(trail_sl, chandelier_sl)

        t.trail_sl = trail_sl
        effective_sl = max(t.stop_loss, t.trail_sl)

        reason = None
        now_ist = datetime.now(IST)
        current_mins = now_ist.hour * 60 + now_ist.minute

        EOD_CLOSE_MINS = 15 * 60 + 25
        if current_mins >= EOD_CLOSE_MINS:
            reason = "EOD CLOSE"
        elif price <= effective_sl:
            reason = "TRAIL SL" if t.trail_sl > t.stop_loss else "SL HIT"

        if reason is None and (time.monotonic() - t.entry_epoch) > 3600:
            reason = "TIMEOUT"

        if reason:
            EXEC_SLIP = 1.0
            if reason == "EOD CLOSE" or reason == "TIMEOUT":
                exit_px = price
            elif reason == "TRAIL SL":
                exit_px = max(price, t.trail_sl - EXEC_SLIP)
            else:  # SL HIT
                exit_px = max(price, t.stop_loss - EXEC_SLIP)

            t.exit_price  = exit_px
            t.exit_time   = now_ist.strftime("%H:%M:%S")
            t.exit_reason = reason
            t.pnl_pts     = t.exit_price - t.entry_price
            t.status      = "CLOSED"
            self._finalize_trade(t)
            return reason

        return None

    def _finalize_trade(self, t: Trade):
        # v18: All-in — simple PnL, no partial booking
        t.pnl_pts = t.exit_price - t.entry_price
        pnl_pct = t.pnl_pts / t.entry_price if t.entry_price > 0 else 0.0
        base_cap = t.entry_capital if t.entry_capital > 0 else self.capital
        pnl_cash = base_cap * pnl_pct
        self.capital = base_cap + pnl_cash
        self._last_exit_epoch = time.monotonic()

        # Backtest: loss (pnl<0) → SL cooldown; win (pnl>=0) → win cooldown
        is_loss = (t.pnl_pts or 0) < 0
        self._last_exit_was_sl = is_loss

        if is_loss:
            self._consec_sl[t.direction] = min(self._consec_sl.get(t.direction, 0) + 1, 5)
            opp = "PE" if t.direction == "CE" else "CE"
            self._consec_sl[opp] = 0
            # v17: hard block direction after MAX_CONSEC_SL consecutive losses
            if self._consec_sl[t.direction] >= CFG.MAX_CONSEC_SL_SAME_DIR:
                self._dir_blocked[t.direction] = True
                log.warning("HARD BLOCK activated: %s blocked after %d consecutive SL",
                           t.direction, self._consec_sl[t.direction])
        else:
            self._consec_sl[t.direction] = 0
            self._dir_blocked[t.direction] = False  # win clears the block

        sl_str = f" consec_sl={self._consec_sl[t.direction]}" if is_loss else ""
        log.info("EXIT #%d %s %+.1fpts (%+.2f%%) ₹%+.0f→₹%.0f [%s] peak=%.1f sl=%.1f%s",
                 t.id, t.direction, t.pnl_pts, pnl_pct * 100,
                 pnl_cash, self.capital, t.exit_reason, t.peak_price - t.entry_price,
                 t.stop_loss, sl_str)

    def snapshot_open(self) -> list:
        with self._lock: return list(self.open)

    def snapshot_closed(self, n: int = 6) -> list:
        with self._lock: return list(self.closed[-n:])

    @property
    def wins(self) -> int:
        with self._lock: return sum(1 for t in self.closed if (t.pnl_pts or 0) >= 0)

    @property
    def losses(self) -> int:
        with self._lock: return sum(1 for t in self.closed if (t.pnl_pts or 0) < 0)

    @property
    def total_pts(self) -> float:
        with self._lock: return sum(t.pnl_pts or 0 for t in self.closed)

    @property
    def win_rate(self) -> float:
        with self._lock:
            n = len(self.closed)
            return (sum(1 for t in self.closed if (t.pnl_pts or 0) >= 0) / n * 100) if n > 0 else 0.0

    def _save(self):
        try:
            data = {"capital": self.capital, "next_id": self._next_id, "trades": [self._trade_dict(t) for t in self.closed]}
            tmp = CFG.TRADE_LOG + ".tmp"
            with open(tmp, "w") as f: json.dump(data, f, indent=2)
            os.replace(tmp, CFG.TRADE_LOG)
        except Exception as e:
            log.warning("Trade save failed: %s", e)

    def _load(self):
        try:
            if not os.path.exists(CFG.TRADE_LOG): return
            with open(CFG.TRADE_LOG) as f: data = json.load(f)
            self.capital  = data.get("capital", CFG.STARTING_CAPITAL)
            self._next_id = data.get("next_id", 1)
            for td in data.get("trades", []):
                t = Trade(**{k: td[k] for k in td if k in Trade.__dataclass_fields__})
                self.closed.append(t)
            log.info("Loaded %d past trades, capital=₹%.0f", len(self.closed), self.capital)
        except Exception as e:
            log.warning("Trade load failed: %s", e)

    @staticmethod
    def _trade_dict(t: Trade) -> dict:
        return {k: getattr(t, k) for k in Trade.__dataclass_fields__}

# =============================================================================
# DASHBOARD
# =============================================================================
class Dashboard:
    PHASE_WAITING    = "WAITING"
    PHASE_CONNECTING = "CONNECTING"
    PHASE_LIVE       = "LIVE"

    def __init__(self, prices: Optional[PriceStore] = None,
                 trader: Optional[PaperTrader] = None,
                 brain: Optional[BrainBridge] = None):
        self._p      = prices
        self._trader = trader
        self._brain  = brain
        self.events: deque = deque(maxlen=200)
        self._events_lock  = threading.Lock()
        self.status: str   = "Starting…"
        self.phase: str    = self.PHASE_WAITING
        self.phase_detail: str = ""
        self.connect_target: str = ""
        self._start = time.monotonic()

    def set_components(self, prices: PriceStore, trader: PaperTrader, brain: BrainBridge):
        self._p = prices
        self._trader = trader
        self._brain = brain

    def event(self, msg: str):
        ts = datetime.now(IST).strftime("%H:%M:%S")
        with self._events_lock:
            self.events.appendleft(f"[{ts}] {msg}")

    def renderable(self):
        try: return self._build()
        except Exception as e: return Text(f"Render error: {e}")

    def _build(self):
        now_ist = datetime.now(IST)
        p = self._p
        tr = self._trader
        d = self._brain.decision_q.peek() if self._brain else None

        layout = Layout()
        layout.split_column(
            Layout(name="header", size=3),
            Layout(name="body")
        )
        layout["body"].split_row(
            Layout(name="left", ratio=5),
            Layout(name="right", ratio=5)
        )
        layout["left"].split_column(
            Layout(name="engine", ratio=3),
            Layout(name="events", size=8)
        )
        layout["right"].split_column(
            Layout(name="prices", size=5),
            Layout(name="trades", size=9),
            Layout(name="recent")
        )

        cap = tr.capital if tr else CFG.STARTING_CAPITAL
        cap_pct = ((cap / CFG.STARTING_CAPITAL) - 1.0) * 100
        cap_col = "green" if cap_pct >= 0 else "red"
        conv = float(d.get("entry_conviction", 0.0)) if d else 0.0
        conv_col = "green" if conv >= CFG.CONVICTION_MIN else "yellow"
        vix_regime = str(d.get("vix_regime", "—")) if d else "—"
        vix_col = {"LOW": "green", "MID": "cyan", "HIGH": "yellow", "EXTREME": "red bold"}.get(vix_regime, "dim")
        prob = float(d.get("probability", 0.0)) if d else 0.0
        ims = float(d.get("imm_momentum", 0.0)) if d else 0.0
        ims_col = "green" if ims > 0.1 else "red" if ims < -0.05 else "yellow"
        prob_col = "green" if prob >= 0.55 else "red" if prob < 0.40 else "yellow"

        head_text = (f"[bold cyan]🦅 HAWK v17.1[/bold cyan]  |  "
                     f"Capital: [{cap_col}]₹{cap:,.2f} ({cap_pct:+.2f}%)[/{cap_col}]  |  "
                     f"P(win): [{prob_col}]{prob:.0%}[/{prob_col}]  |  "
                     f"IMS: [{ims_col}]{ims:+.2f}[/{ims_col}]  |  "
                     f"VIX: [{vix_col}]{vix_regime}[/{vix_col}]")
        layout["header"].update(Panel(Align.center(Text.from_markup(head_text), vertical="middle"), style="bold blue", box=box.ROUNDED))

        if self.phase == self.PHASE_LIVE and d:
            direction = str(d.get("entry_direction", "NEUTRAL"))
            sm = str(d.get("smart_money", "UNCLEAR")[:15])
            blocked = str(d.get("blocked_reason", ""))

            bdr_style = "green" if d.get("entry_allowed") else "yellow"
            title_text = f"🧠 ENGINE ROOM | Leading: [bold]{direction}[/bold] | SM: {sm}"

            sig_table = Table(expand=True, show_lines=False, box=None, padding=(0, 1))
            sig_table.add_column("Vote", width=4, justify="center")
            sig_table.add_column("Indicator", style="cyan", width=15)
            sig_table.add_column("Reason", style="dim", overflow="fold")

            for v in (d.get("vote_detail", []) or []):
                vs = str(v)
                try:
                    name_part = vs.split(":")[0]
                    dir_part = vs.split(":")[1].split("(")[0]
                    reason = vs.split("[")[1].rstrip("]")
                    icon = "[green]▲[/green]" if dir_part == "CE" else "[red]▼[/red]" if dir_part == "PE" else "[dim]—[/dim]"
                    sig_table.add_row(icon, name_part, reason.replace("[", "\\[").replace("]", "\\]"))
                except:
                    sig_table.add_row("?", "Unknown", vs.replace("[", "\\[").replace("]", "\\]"))

            warns = d.get("reversal_warnings", [])
            if warns:
                sig_table.add_row("", "", "")
                for w in warns:
                    w_safe = str(w).replace("[", "\\[").replace("]", "\\]")
                    sig_table.add_row("[red]⚠[/red]", "[red]WARNING[/red]", f"[red]{w_safe}[/red]")

            if blocked:
                sig_table.add_row("", "", "")
                blocked_safe = blocked.replace("[", "\\[").replace("]", "\\]")
                sig_table.add_row("[yellow]⛔[/yellow]", "[yellow]BLOCKED[/yellow]", f"[yellow]{blocked_safe}[/yellow]")

            layout["engine"].update(Panel(sig_table, title=title_text, border_style=bdr_style))
        else:
            layout["engine"].update(Panel("[dim]Waiting for brain data...[/dim]", title="🧠 ENGINE ROOM"))

        spot = p.spot if p else 0.0; fut = p.futures if p else 0.0; atm = p.atm if p else 0.0
        ce_p = p.ce_ltp(atm) if p else 0; pe_p = p.pe_ltp(atm) if p else 0
        price_txt = (f"Spot: [bold]{spot:.2f}[/bold]  Fut: [bold]{fut:.2f}[/bold]  ATM: [bold yellow]{atm:.0f}[/bold yellow]\n"
                     f"[green]NIFTY {atm:.0f} CE: ₹{ce_p:.2f}[/green]  |  [red]NIFTY {atm:.0f} PE: ₹{pe_p:.2f}[/red]")
        layout["prices"].update(Panel(Text.from_markup(price_txt), title="📡 LIVE PRICES", border_style="green"))

        if tr and tr.open:
            open_tbl = Table(expand=True, show_lines=True, box=box.SIMPLE, padding=(0, 1))
            open_tbl.add_column("#", width=3, justify="right", style="dim")
            open_tbl.add_column("Option", style="bold cyan", min_width=22)
            open_tbl.add_column("Entry", justify="right", width=8)
            open_tbl.add_column("LTP", justify="right", width=8)
            open_tbl.add_column("PnL", justify="right", width=8)
            open_tbl.add_column("SL", justify="right", width=8)
            open_tbl.add_column("TGT", justify="right", width=8)
            open_tbl.add_column("Peak", justify="right", width=6)
            open_tbl.add_column("P(w)", justify="right", width=5)
            open_tbl.add_column("Flags", width=8)
            for t in tr.open:
                right = "call" if t.direction == "CE" else "put"
                curr = p.get_option_price(t.strike, right) if p else t.entry_price
                pts = curr - t.entry_price
                peak_pts = t.peak_price - t.entry_price
                col = "green" if pts >= 0 else "red"
                dir_col = "green" if t.direction == "CE" else "red"
                opt_name = f"[{dir_col}]NIFTY {t.strike:.0f} {t.direction}[/{dir_col}]"
                tsl_str = f"{t.trail_sl:.1f}" if t.trail_sl and t.trail_sl > t.stop_loss else f"{t.stop_loss:.1f}"
                # Status flags
                flags = []
                if t.moved_to_breakeven: flags.append("[green]BE[/green]")
                if t.hold_escaped: flags.append("[yellow]ESC[/yellow]")
                flags_str = " ".join(flags) if flags else "[dim]—[/dim]"
                open_tbl.add_row(
                    str(t.id),
                    opt_name,
                    f"₹{t.entry_price:.1f}",
                    f"[{col}]₹{curr:.1f}[/{col}]",
                    f"[{col}]{pts:+.1f}[/{col}]",
                    f"[red]{tsl_str}[/red]",
                    f"[cyan]{t.target:.1f}[/cyan]",
                    f"[yellow]{peak_pts:+.1f}[/yellow]",
                    f"{t.probability:.0%}",
                    flags_str,
                )
            layout["trades"].update(Panel(open_tbl, title=f"📈 OPEN ({len(tr.open)})", border_style="bold green"))
        else:
            layout["trades"].update(Panel("[dim]No active trades.[/dim]", title="📈 OPEN (0)", border_style="dim"))

        if tr and tr.closed:
            rec_tbl = Table(expand=True, show_lines=True, box=box.SIMPLE, padding=(0, 1))
            rec_tbl.add_column("", width=2, justify="center")
            rec_tbl.add_column("#", width=3, justify="right", style="dim")
            rec_tbl.add_column("Option", style="bold", min_width=22)
            rec_tbl.add_column("Entry", justify="right", width=8)
            rec_tbl.add_column("Exit", justify="right", width=8)
            rec_tbl.add_column("PnL", justify="right", width=8)
            rec_tbl.add_column("P(w)", justify="right", width=5)
            rec_tbl.add_column("Reason", width=12)
            rec_tbl.add_column("Time", width=11)
            for t in reversed(tr.snapshot_closed(8)):
                pnl = t.pnl_pts or 0
                col = "green" if pnl >= 0 else "red"
                icon = "✅" if pnl >= 0 else "❌"
                dir_col = "green" if t.direction == "CE" else "red"
                opt_name = f"[{dir_col}]NIFTY {t.strike:.0f} {t.direction}[/{dir_col}]"
                reason_safe = (t.exit_reason or "—").replace("[", "\\[").replace("]", "\\]")
                time_str = f"{t.entry_time}→{t.exit_time}" if t.exit_time else t.entry_time
                rec_tbl.add_row(
                    icon,
                    str(t.id),
                    opt_name,
                    f"₹{t.entry_price:.1f}",
                    f"₹{t.exit_price:.1f}" if t.exit_price else "—",
                    f"[{col}]{pnl:+.1f}[/{col}]",
                    f"{t.probability:.0%}",
                    reason_safe,
                    time_str,
                )
            layout["recent"].update(Panel(rec_tbl, title=f"📋 RECENT  W:{tr.wins} L:{tr.losses}  WR:{tr.win_rate:.0f}%  Total:{tr.total_pts:+.1f}pts", border_style="blue"))
        else:
            layout["recent"].update(Panel("[dim]No recent history.[/dim]", title="📋 RECENT"))

        with self._events_lock: evts = list(self.events)[:6]
        layout["events"].update(Panel(Text.from_markup("\n".join(evts)), title="📢 EVENTS", border_style="dim"))

        return layout

# =============================================================================
# MARKET HOURS
# =============================================================================
def in_market_hours() -> Tuple[bool, str]:
    now = datetime.now(IST)
    if now.weekday() >= 5:
        return False, "Weekend"
    o = now.replace(hour=CFG.MARKET_OPEN_H,  minute=CFG.MARKET_OPEN_M,  second=0, microsecond=0)
    c = now.replace(hour=CFG.MARKET_CLOSE_H, minute=CFG.MARKET_CLOSE_M, second=0, microsecond=0)
    if now < o:
        return False, "Pre-market"
    if now > c + timedelta(minutes=5):
        return False, "Closed"
    return True, "Open"

def in_safe_hours() -> bool:
    now = datetime.now(IST)
    o = now.replace(hour=CFG.MARKET_OPEN_H, minute=CFG.MARKET_OPEN_M + CFG.AVOID_FIRST_MINS, second=0)
    c = now.replace(hour=CFG.MARKET_CLOSE_H, minute=CFG.MARKET_CLOSE_M - CFG.AVOID_LAST_MINS, second=0)
    cutoff = now.replace(hour=CFG.NO_ENTRY_AFTER_H, minute=CFG.NO_ENTRY_AFTER_M, second=0)
    if not (o <= now <= c and now < cutoff):
        return False
    # v17.4: Dead zone removed — engine handles all regimes
    return True

# =============================================================================
# BOOTSTRAP
# =============================================================================
def bootstrap_prices(breeze: BreezeConnect, prices: PriceStore):
    try:
        r = breeze.get_quotes(
            stock_code=CFG.STOCK_CODE,
            exchange_code="NSE",
            product_type="cash",
        )
        if isinstance(r, dict) and r.get("Status") == 200:
            items = r.get("Success") or []
            if items:
                item = items[0] if isinstance(items, list) else items
                ltp = float(item.get("ltp") or 0)
                if ltp > 0:
                    prices.spot = ltp
                    log.info("Bootstrap spot: %.2f", ltp)
        else:
            log.warning("Bootstrap spot response: %s", r)
    except Exception as e:
        log.warning("bootstrap_prices spot: %s", e)

    futures_loaded = False
    try:
        r = breeze.get_quotes(
            stock_code=CFG.STOCK_CODE,
            exchange_code=CFG.EXCHANGE,
            product_type="futures",
            expiry_date=CFG.futures_rest_expiry(),
        )
        if isinstance(r, dict) and r.get("Status") == 200:
            items = r.get("Success") or []
            if items:
                item = items[0] if isinstance(items, list) else items
                ltp = float(item.get("ltp") or 0)
                if ltp > 0:
                    prices.futures = ltp
                    futures_loaded = True
                    log.info("Bootstrap futures (get_quotes): %.2f", ltp)
        else:
            log.warning("Bootstrap futures get_quotes response: %s",
                        str(r)[:200] if r else "None")
    except Exception as e:
        log.warning("bootstrap_prices futures get_quotes: %s", e)

    if not futures_loaded:
        try:
            r = breeze.get_option_chain_quotes(
                stock_code=CFG.STOCK_CODE,
                exchange_code=CFG.EXCHANGE,
                product_type="futures",
                expiry_date=CFG.futures_rest_expiry(),
            )
            if isinstance(r, dict) and r.get("Status") == 200:
                items = r.get("Success") or []
                if items:
                    item = items[0] if isinstance(items, list) else items
                    ltp = float(item.get("ltp") or 0)
                    if ltp > 0:
                        prices.futures = ltp
                        futures_loaded = True
                        log.info("Bootstrap futures (option_chain): %.2f", ltp)
            else:
                log.warning("Bootstrap futures option_chain response: %s",
                            str(r)[:200] if r else "None")
        except Exception as e:
            log.warning("bootstrap_prices futures option_chain: %s", e)

    if not futures_loaded and prices.spot > 0:
        prices.futures = prices.spot
        log.info("Bootstrap futures: using spot %.2f as proxy", prices.spot)

def bootstrap_oi(breeze: BreezeConnect, prices: PriceStore):
    print("  Bootstrapping OI from REST…")
    for right in ("call", "put"):
        try:
            r = breeze.get_option_chain_quotes(
                stock_code=CFG.STOCK_CODE, exchange_code=CFG.EXCHANGE,
                product_type="options", expiry_date=CFG.rest_expiry(),
                right=right,
            )
            if isinstance(r, dict) and r.get("Status") == 200:
                for item in (r.get("Success") or []):
                    try:
                        s   = float(item.get("strike_price") or 0)
                        ltp = float(item.get("ltp")          or 0)
                        oi  = float(item.get("open_interest") or 0)
                        rr  = str(item.get("right", "")).strip().lower()
                        if s > 0 and rr in ("call", "put"):
                            prices._write_option(s, rr, ltp, oi)
                    except Exception:
                        pass
        except Exception as e:
            log.warning("bootstrap_oi %s: %s", right, e)
    print(f"  Bootstrap done: {len(prices.opt_ltp)} option prices loaded")

# =============================================================================
# TRADING THREAD
# =============================================================================
def trading_thread(trader: PaperTrader, brain: BrainBridge,
                   dash: Dashboard, running: threading.Event):
    _last_acted_ts = -1.0
    _current_signal_ts = -1.0
    _current_signal_eligible = False
    _consecutive_ticks = 0
    _sig_window: deque = deque(maxlen=CFG.SIGNAL_PERSIST_WINDOW)
    _current_direction = "NEUTRAL"
    _prem = PremTracker()          # v16.1: premium momentum gate (ported from backtest)
    _last_day = ""                 # reset PremTracker on new day

    while running.is_set():
        try:
            fired = _NEW_TICK_EVENT.wait(timeout=0.1)
            if fired:
                _NEW_TICK_EVENT.clear()

            # Update PremTracker every tick and reset on new day
            current_decision = brain.decision_q.peek()
            if current_decision:
                _today = datetime.now(IST).strftime("%Y-%m-%d")
                if _today != _last_day:
                    _prem.reset()
                    _last_day = _today
                _prem.update(
                    current_decision.get("ce_ltp", 0.0),
                    current_decision.get("pe_ltp", 0.0),
                )
            exits = trader.check_exits(brain_decision=current_decision)
            for t, reason in exits:
                is_win = (t.pnl_pts or 0) >= 0
                em = "✅" if is_win else "❌"
                play_sound("win" if is_win else "loss")
                dash.event(f"{em} #{t.id} {t.direction} {t.pnl_pts:+.1f}pts [{reason}]")
                try:
                    entry_dt = datetime.strptime(t.entry_time, "%H:%M:%S")
                    brain.send_result({
                        "pnl_pts":     t.pnl_pts or 0.0,
                        "direction":   t.direction,
                        "exit_reason": reason,
                        "entry_hour":  entry_dt.hour,
                        "entry_minute": entry_dt.minute,
                    })
                except Exception:
                    pass

            if not in_safe_hours():
                _sig_window.clear()
                _current_signal_ts = -1.0
                continue

            if len(trader.snapshot_open()) >= CFG.MAX_OPEN:
                _sig_window.clear()
                _current_signal_ts = -1.0
                continue

            decision = brain.decision_q.peek()
            if not decision:
                continue

            decision_ts = decision.get("ts", 0.0)

            if decision_ts == _last_acted_ts:
                continue

            if decision_ts != _current_signal_ts:
                _current_signal_ts = decision_ts

                direction = decision.get("entry_direction", "NEUTRAL")
                conviction = decision.get("entry_conviction", 0.0)
                votes = decision.get("votes_for", 0)

                sig_tick = None  # what this tick votes
                if (decision.get("entry_allowed") and
                    conviction >= CFG.CONVICTION_MIN and
                    conviction <= 0.80):  # v17.3: cap — conv>0.80 = chasing (0% WR)

                    passes_prem_vel = True
                    for v in decision.get("vote_detail", []):
                        vs = str(v)
                        if "PREM_VEL:CE" in vs and direction == "PE":
                            passes_prem_vel = False; break
                        if "PREM_VEL:PE" in vs and direction == "CE":
                            passes_prem_vel = False; break

                    passes_prem_rising  = _prem.rising(direction, n=3)
                    passes_prem_fading  = _prem.not_fading(direction, n=10, mx=0.02)

                    if passes_prem_vel and passes_prem_rising and passes_prem_fading:
                        sig_tick = direction
                    elif not passes_prem_rising:
                        log.debug("PremTracker: %s premium NOT rising — entry blocked", direction)
                    elif not passes_prem_fading:
                        log.debug("PremTracker: %s premium FADING — entry blocked", direction)

                _sig_window.append(sig_tick)

                # v17.1: sliding window persistence — need PERSIST out of last WINDOW ticks
                ce_count = sum(1 for s in _sig_window if s == 'CE')
                pe_count = sum(1 for s in _sig_window if s == 'PE')

                if ce_count >= CFG.SIGNAL_PERSISTENCE_TICKS or pe_count >= CFG.SIGNAL_PERSISTENCE_TICKS:
                    trade_dir = 'CE' if ce_count >= pe_count else 'PE'
                    conviction = decision.get("entry_conviction", 0.0)
                    votes = decision.get("votes_for", 0)
                    smart = decision.get("smart_money", "")
                    suggested_sl = decision.get("suggested_sl", CFG.SL_MIN)

                    log.info("TradingThread: Signal Persisted (%d/%d window). Attempting entry %s conv=%.2f",
                             max(ce_count, pe_count), CFG.SIGNAL_PERSIST_WINDOW, trade_dir, conviction)

                    trade = trader.enter(trade_dir, conviction, votes, smart, suggested_sl=suggested_sl, brain_decision=decision)
                    if trade:
                        play_sound("entry")
                        dash.event(
                            f"🔔 #{trade.id} NIFTY {trade.strike:.0f} {trade_dir} "
                            f"@₹{trade.entry_price:.1f}  "
                            f"P(win):{trade.probability:.0%} Conv:{conviction:.0%} "
                            f"SL:{trade.sl_pts:.1f} TGT:{trade.tgt_pts:.1f}"
                        )
                        _last_acted_ts = decision_ts
                        _sig_window.clear()
                        _current_signal_ts = -1.0

        except Exception as e:
            log.error("TradingThread error: %s", e, exc_info=True)
            time.sleep(0.1)

# =============================================================================
# MAIN
# =============================================================================
def main():
    print("\n  🦅 HAWK TRADER v17 (sniper entries, strong holds) — launching dashboard…\n")

    try:
        breeze = BreezeConnect(api_key=_login.api_key)
        breeze.generate_session(api_secret=_login.api_secret,
                                session_token=_login.session_key)
    except Exception as e:
        print(f"  [FATAL] Session creation failed: {e}")
        print(f"  Check: 1) login.py credentials  2) session_key freshness  3) API key validity")
        sys.exit(1)

    console = Console() if RICH else None
    dash    = Dashboard()
    running = threading.Event()
    running.set()

    prices = PriceStore(spot_name_fragment=CFG.SPOT_FRAGMENT,
                        strike_step=CFG.STRIKE_STEP)

    try:
        bootstrap_prices(breeze, prices)
        dash.event(f"Prices loaded: Spot={prices.spot:.2f} Fut={prices.futures:.2f} "
                   f"Options={len(prices.opt_ltp)}")
    except Exception as e:
        dash.event(f"Price bootstrap warning: {e}")

    _pre_trader = PaperTrader(prices)
    dash._p = prices
    dash._trader = _pre_trader

    PRE_CONNECT_MINS = 15

    def next_connect_time(now: datetime) -> datetime:
        today_connect = now.replace(
            hour=CFG.MARKET_OPEN_H,
            minute=max(CFG.MARKET_OPEN_M - PRE_CONNECT_MINS, 0),
            second=0, microsecond=0)
        today_close = now.replace(
            hour=CFG.MARKET_CLOSE_H,
            minute=CFG.MARKET_CLOSE_M,
            second=0, microsecond=0) + timedelta(minutes=5)

        if now.weekday() >= 5:
            target = today_connect
            while target.weekday() >= 5:
                target += timedelta(days=1)
            return target

        if now < today_connect:
            return today_connect

        if now <= today_close:
            return now

        target = today_connect + timedelta(days=1)
        while target.weekday() >= 5:
            target += timedelta(days=1)
        return target

    now_ist = datetime.now(IST)
    connect_at = next_connect_time(now_ist)

    connect_is_now = (connect_at - now_ist).total_seconds() < 5
    if connect_is_now:
        dash.connect_target = "NOW"
    else:
        dash.connect_target = connect_at.strftime("%A %d-%b %H:%M IST")
    dash.connect_at_dt = connect_at

    _setup_done = threading.Event()
    _setup_error = [None]
    _components = {}

    def setup_thread():
        nonlocal connect_at
        try:
            now = datetime.now(IST)
            connect_at = next_connect_time(now)
            wait_needed = (connect_at - now).total_seconds() > 5

            if wait_needed:
                _, market_reason = in_market_hours()
                dash.phase = Dashboard.PHASE_WAITING
                dash.connect_target = connect_at.strftime("%A %d-%b %H:%M IST")
                dash.event(f"Market is {market_reason} — waiting for {dash.connect_target}")

                while running.is_set():
                    now = datetime.now(IST)
                    target = next_connect_time(now)
                    remaining = (target - now).total_seconds()
                    if remaining <= 0:
                        break
                    dash.connect_target = target.strftime("%A %d-%b %H:%M IST")
                    dash.connect_at_dt = target
                    time.sleep(1.0)

                if not running.is_set():
                    return

            dash.phase = Dashboard.PHASE_CONNECTING
            dash.phase_detail = "Connecting to ICICI WebSocket…"
            dash.event("Connecting WebSocket…")

            feed = FeedManager(breeze, prices,
                               expiry_ws=CFG.ws_expiry(),
                               stock_code=CFG.STOCK_CODE,
                               futures_expiry_ws=CFG.futures_ws_expiry())

            try:
                feed.connect(max_retries=5, base_wait=3.0)
            except ConnectionError as e:
                _setup_error[0] = str(e)
                dash.event(f"⚠ Connection failed: {e}")
                dash.phase_detail = f"FAILED: {e}"
                return

            dash.phase_detail = "Subscribing spot + futures…"
            dash.event("WebSocket connected")
            try:
                feed.subscribe_spot()
                feed.subscribe_futures(expiry_ws=CFG.futures_ws_expiry())
            except Exception as e:
                dash.event(f"Subscription warning: {e}")

            dash.phase_detail = "Waiting for first tick…"
            _NEW_TICK_EVENT.wait(timeout=10.0)
            _NEW_TICK_EVENT.clear()

            if prices.spot <= 0:
                dash.phase_detail = "Bootstrapping OI from REST…"
            bootstrap_oi(breeze, prices)

            if prices.spot <= 0:
                _setup_error[0] = "No spot price available after bootstrap"
                dash.event("⚠ No spot price — check feed")
                dash.phase_detail = "FAILED: no spot price"
                return

            atm = prices.atm
            dash.phase_detail = f"Subscribing {CFG.NUM_STRIKES*2+2} option strikes…"
            feed.subscribe_strikes(atm, n=CFG.NUM_STRIKES, step=CFG.STRIKE_STEP)
            time.sleep(3.0)

            dash.phase_detail = "Starting brain subprocess…"
            trader = PaperTrader(prices)
            brain  = BrainBridge()
            brain.start()

            _components['prices'] = prices
            _components['feed']   = feed
            _components['trader'] = trader
            _components['brain']  = brain

            dash.set_components(prices, trader, brain)
            dash.phase = Dashboard.PHASE_LIVE
            dash.event(f"✓ LIVE — Spot:{prices.spot:.2f} ATM:{atm:.0f} "
                       f"Options:{len(prices.opt_ltp)} Brain:pid={brain._process.pid}")

            _snap_count = [0]
            def snap_feeder():
                _last_hb = time.monotonic()
                while running.is_set():
                    try:
                        snap = build_snapshot(prices)
                        if snap:
                            try:
                                brain.snap_mp_q.put_nowait(snap)
                            except Exception:
                                try:
                                    brain.snap_mp_q.get_nowait()
                                    brain.snap_mp_q.put_nowait(snap)
                                except Exception:
                                    pass
                            _snap_count[0] += 1
                            if _snap_count[0] == 1:
                                log.info("FIRST snap sent spot=%.2f", snap.get("spot",0))
                            now = time.monotonic()
                            if now - _last_hb > 60:
                                log.info("SnapFeeder alive snaps=%d", _snap_count[0])
                                _last_hb = now
                    except Exception as e:
                        log.warning("snap_feeder: %s", e)
                    time.sleep(CFG.SNAP_INTERVAL)

            def status_loop():
                while running.is_set():
                    try:
                        _NEW_TICK_EVENT.wait(timeout=0.3)
                        market_ok, market_reason = in_market_hours()
                        d = brain.decision_q.peek()
                        feed.reconnect_if_needed()
                        if not market_ok:
                            dash.status = f"{market_reason} | Ticks:{prices.tick_count}"
                        elif d:
                            direction = str(d.get("entry_direction", "?"))
                            score = float(d.get("entry_conviction", 0.0))
                            votes = int(d.get("votes_for", 0))
                            vix_r = str(d.get("vix_regime", "?"))
                            dash.status = (
                                f"Ticks:{prices.tick_count} Snaps:{_snap_count[0]} "
                                f"Brain:{direction}({score:.0%},{votes}/18) "
                                f"VIX:{vix_r} "
                                f"{'✓' if brain.is_alive() else '✗'}")
                        else:
                            dash.status = (
                                f"Ticks:{prices.tick_count} Snaps:{_snap_count[0]} "
                                f"Brain:warming… {'✓' if brain.is_alive() else '✗'}")
                    except Exception as e:
                        log.error("StatusLoop: %s", e)
                        time.sleep(0.5)

            def management_loop():
                last_resub = 0.0
                last_brain_check = 0.0
                last_oi_refresh = time.monotonic()
                last_tick_count = 0
                last_tick_check = time.monotonic()
                OI_REFRESH_INTERVAL = 900.0
                while running.is_set():
                    try:
                        now = time.monotonic()
                        if now - last_resub > 60.0 and prices.spot > 0:
                            feed.subscribe_strikes(prices.atm, n=CFG.NUM_STRIKES,
                                                   step=CFG.STRIKE_STEP)
                            last_resub = now

                        if now - last_tick_check > 60.0:
                            current_ticks = prices.tick_count
                            if current_ticks == last_tick_count and current_ticks > 0:
                                market_ok, _ = in_market_hours()
                                if market_ok:
                                    log.warning("STALE FEED: no new ticks for 60s (count=%d) — forcing reconnect", current_ticks)
                                    dash.event("⚠ Stale feed detected — reconnecting WS")
                                    feed._reconnect_needed = True
                            last_tick_count = current_ticks
                            last_tick_check = now

                        if now - last_oi_refresh > OI_REFRESH_INTERVAL:
                            last_oi_refresh = now
                            try:
                                for right in ("call", "put"):
                                    r = breeze.get_option_chain_quotes(
                                        stock_code=CFG.STOCK_CODE,
                                        exchange_code=CFG.EXCHANGE,
                                        product_type="options",
                                        expiry_date=CFG.rest_expiry(),
                                        right=right)
                                    if isinstance(r, dict) and r.get("Status") == 200:
                                        for item in (r.get("Success") or []):
                                            try:
                                                s   = float(item.get("strike_price") or 0)
                                                oi  = float(item.get("open_interest") or 0)
                                                rr  = str(item.get("right","")).strip().lower()
                                                if s > 0 and oi > 0 and rr in ("call","put"):
                                                    prices.opt_oi[(s, rr)] = oi
                                            except Exception:
                                                pass
                                log.info("OI refresh: %d strikes updated",
                                         len(prices.opt_oi))
                                dash.event("OI chain refreshed")
                            except Exception as oe:
                                log.warning("OI refresh failed: %s", oe)

                        if now - last_brain_check > 30.0:
                            last_brain_check = now
                            if not brain.is_alive():
                                log.critical("Brain died — restarting")
                                dash.event("⚠ Brain died — restarting")
                                try:
                                    brain.stop()
                                    brain._process = None
                                    brain._bridge = None
                                    brain.start()
                                    dash.event("✓ Brain restarted")
                                except Exception as re:
                                    log.critical("Brain restart failed: %s", re)
                    except Exception as e:
                        log.debug("Management: %s", e)
                    time.sleep(10.0)

            threading.Thread(target=snap_feeder, daemon=True, name="SnapFeeder").start()
            threading.Thread(target=status_loop, daemon=True, name="StatusLoop").start()
            threading.Thread(target=management_loop, daemon=True, name="Management").start()
            threading.Thread(target=trading_thread, args=(trader, brain, dash, running),
                             daemon=True, name="TradingThread").start()

            _setup_done.set()

        except Exception as e:
            _setup_error[0] = str(e)
            dash.event(f"⚠ Setup error: {e}")
            log.critical("Setup thread error: %s", e, exc_info=True)

    threading.Thread(target=setup_thread, daemon=True, name="Setup").start()

    try:
        if RICH and console:
            with Live(
                get_renderable=dash.renderable,
                screen=True,
                auto_refresh=True,
                refresh_per_second=4,
                console=console,
                vertical_overflow="visible",
            ):
                while running.is_set():
                    time.sleep(0.25)
        else:
            while running.is_set():
                time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        print("\n  Shutting down…")
        running.clear()
        brain  = _components.get('brain')
        feed   = _components.get('feed')
        trader = _components.get('trader') or _pre_trader
        if brain:
            brain.stop()
        if feed:
            feed.disconnect()
        trader._save()
        cap_pct = ((trader.capital / CFG.STARTING_CAPITAL) - 1.0) * 100
        print(f"\n  Session complete")
        print(f"  Capital : ₹{trader.capital:,.2f}  ({cap_pct:+.2f}%)")
        print(f"  Trades  : {len(trader.closed)} ({trader.wins}W/{trader.losses}L)")
        print(f"  Win rate: {trader.win_rate:.0f}%")
        print()
        for t in trader.closed:
            pts = t.pnl_pts or 0
            pct = ((t.exit_price / t.entry_price) - 1.0) * 100 if (t.exit_price and t.entry_price) else 0.0
            print(f"  {'WIN' if pts>=0 else 'LOSS'} #{t.id} "
                  f"{t.direction} {pct:+.2f}% [{t.exit_reason}] "
                  f"{t.entry_time}→{t.exit_time}")

if __name__ == "__main__":
    mp.freeze_support()
    main()