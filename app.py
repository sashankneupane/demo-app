"""Flask application for real-time cryptocurrency data visualization.

This application provides a beautiful web interface for monitoring:
- Real-time liquidations
- Open Interest data
- Market analytics
"""

import asyncio
import contextlib
import logging
from collections import deque
from datetime import datetime, timezone
from threading import Lock, Thread
from typing import Any, Dict, List, Tuple

from flask import Flask, render_template, jsonify
from flask_socketio import SocketIO, emit, join_room, leave_room

import os
from laakhay.data import BinanceProvider, BybitProvider, OKXProvider, HyperliquidProvider, KrakenProvider, CoinbaseProvider
from laakhay.data import MarketType, Timeframe
from laakhay.data.core import BaseProvider

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize Flask app
app = Flask(__name__)
app.config['SECRET_KEY'] = 'your-secret-key-here-change-in-production'

# Initialize SocketIO for real-time updates
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading')

# Global data stores with thread safety
data_lock = Lock()
liquidations_buffer = deque(maxlen=200)  # Keep last 200 liquidations (from both providers)
oi_buffer = {}  # Symbol -> latest OI data (from both providers)
orderbook_buffer = {}  # Symbol -> latest order book (from both providers)
trades_buffer = deque(maxlen=400)  # Keep last 400 trades (from both providers)
stats = {
    'total_liquidations': 0,
    'total_liquidation_value': 0,
    'large_liquidations': 0,
    'long_liquidations': 0,
    'short_liquidations': 0,
    'last_update': None,
    'symbols_tracked': set(),
    'total_trades': 0,
    'buy_volume': 0,
    'sell_volume': 0,
    'binance_liquidations': 0,
    'bybit_liquidations': 0,
    'okx_liquidations': 0,
    'hyperliquid_liquidations': 0,
    'kraken_liquidations': 0,
    'coinbase_liquidations': 0,
}

# Provider instances - run all six simultaneously
binance_provider = None
bybit_provider = None
okx_provider = None
hyperliquid_provider = None
kraken_provider = None
coinbase_provider = None
background_loop = None
background_tasks: list[asyncio.Task] = []
background_tasks_lock = Lock()

# Run both providers simultaneously
RUN_BOTH_PROVIDERS = True

SNAPSHOT_REFRESH_INTERVAL = 30  # seconds
MAX_WATCH_CANDLES = 360

# Watch-specific registry
watch_registry: Dict[str, "WatchSymbolState"] = {}
watch_registry_lock = Lock()
class OrderBookState:
    """Maintain high-depth order book state with incremental updates."""

    def __init__(self, symbol: str, depth_limit: int = 5000, display_levels: int = 50, depth_points: int = 150):
        self.symbol = symbol
        self.depth_limit = depth_limit
        self.display_levels = display_levels
        self.depth_points = depth_points
        self.bids: Dict[float, float] = {}
        self.asks: Dict[float, float] = {}
        self.total_bid_volume: float = 0.0
        self.total_ask_volume: float = 0.0
        self.last_update_id: int | None = None
        self.timestamp: datetime | None = None

    # --- State management -------------------------------------------------
    def load_snapshot(self, snapshot) -> None:
        """Seed cache from REST snapshot."""
        self.last_update_id = snapshot.last_update_id
        self.timestamp = snapshot.timestamp
        self.bids.clear()
        self.asks.clear()
        self.total_bid_volume = 0.0
        self.total_ask_volume = 0.0

        for price, qty in snapshot.bids[: self.depth_limit]:
            price_f = float(price)
            qty_f = float(qty)
            if qty_f <= 0:
                continue
            self.bids[price_f] = qty_f
            self.total_bid_volume += qty_f

        for price, qty in snapshot.asks[: self.depth_limit]:
            price_f = float(price)
            qty_f = float(qty)
            if qty_f <= 0:
                continue
            self.asks[price_f] = qty_f
            self.total_ask_volume += qty_f

        self._enforce_depth()

    def apply_delta(self, delta) -> bool:
        """Apply incremental updates from WebSocket stream."""
        if self.last_update_id is not None and delta.last_update_id <= self.last_update_id:
            return False

        changed = False

        for price, qty in delta.bids:
            changed |= self._apply_level(self.bids, float(price), float(qty), is_bid=True)

        for price, qty in delta.asks:
            changed |= self._apply_level(self.asks, float(price), float(qty), is_bid=False)

        if changed:
            self.last_update_id = delta.last_update_id
            self.timestamp = delta.timestamp
            self._enforce_depth()

        return changed

    def _apply_level(self, book: Dict[float, float], price: float, qty: float, *, is_bid: bool) -> bool:
        """Insert/update/remove a single price level."""
        if price <= 0:
            return False

        prev_qty = book.get(price, 0.0)
        if qty <= 0:
            if prev_qty <= 0:
                return False
            if is_bid:
                self.total_bid_volume = max(0.0, self.total_bid_volume - prev_qty)
            else:
                self.total_ask_volume = max(0.0, self.total_ask_volume - prev_qty)
            book.pop(price, None)
            return True

        if is_bid:
            self.total_bid_volume += qty - prev_qty
        else:
            self.total_ask_volume += qty - prev_qty
        book[price] = qty
        return True

    def _enforce_depth(self) -> None:
        """Trim book to configured depth."""
        if len(self.bids) > self.depth_limit:
            allowed_prices = set(sorted(self.bids.keys(), reverse=True)[: self.depth_limit])
            for price in list(self.bids.keys()):
                if price not in allowed_prices:
                    qty = self.bids.pop(price, 0.0)
                    self.total_bid_volume = max(0.0, self.total_bid_volume - qty)

        if len(self.asks) > self.depth_limit:
            allowed_prices = set(sorted(self.asks.keys())[: self.depth_limit])
            for price in list(self.asks.keys()):
                if price not in allowed_prices:
                    qty = self.asks.pop(price, 0.0)
                    self.total_ask_volume = max(0.0, self.total_ask_volume - qty)

    # --- Derived metrics --------------------------------------------------
    def _best_level(self, book: Dict[float, float], *, reverse: bool) -> Tuple[float, float] | None:
        if not book:
            return None
        price = max(book) if reverse else min(book)
        return price, book[price]

    def _mid_price(self, best_bid: Tuple[float, float] | None, best_ask: Tuple[float, float] | None) -> float | None:
        if not best_bid or not best_ask:
            return None
        return (best_bid[0] + best_ask[0]) / 2

    def _spread(self, best_bid: Tuple[float, float] | None, best_ask: Tuple[float, float] | None) -> Tuple[float | None, float | None]:
        if not best_bid or not best_ask:
            return None, None
        spread = best_ask[0] - best_bid[0]
        mid = self._mid_price(best_bid, best_ask)
        if mid and mid > 0:
            spread_bps = (spread / mid) * 10000
        else:
            spread_bps = None
        return spread, spread_bps

    def _depth_score(self, mid_price: float | None) -> str:
        if not mid_price or mid_price <= 0:
            return "unknown"

        pct_range = mid_price * 0.01
        bid_depth = sum(qty for price, qty in self.bids.items() if mid_price - price <= pct_range and price <= mid_price)
        ask_depth = sum(qty for price, qty in self.asks.items() if price - mid_price <= pct_range and price >= mid_price)
        total_depth = bid_depth + ask_depth
        depth_value = total_depth * mid_price

        if depth_value < 10_000:
            return "thin"
        if depth_value < 100_000:
            return "moderate"
        return "deep"

    def _top_levels(self, book: Dict[float, float], *, reverse: bool) -> List[dict[str, float]]:
        ordered_prices = sorted(book.keys(), reverse=reverse)
        top_prices = ordered_prices[: self.display_levels]
        result: List[dict[str, float]] = []
        cumulative_qty = 0.0
        cumulative_notional = 0.0
        for price in top_prices:
            qty = book[price]
            cumulative_qty += qty
            cumulative_notional += qty * price
            result.append(
                {
                    "price": price,
                    "quantity": qty,
                    "cumulative_quantity": cumulative_qty,
                    "cumulative_notional": cumulative_notional,
                }
            )
        return result

    def _depth_profile(self, mid_price: float | None) -> dict[str, List[dict[str, float]]]:
        if not mid_price or mid_price <= 0:
            return {"bids": [], "asks": []}

        bid_prices = sorted(self.bids.keys(), reverse=True)
        ask_prices = sorted(self.asks.keys())
        bid_slice = bid_prices[: self.depth_points]
        ask_slice = ask_prices[: self.depth_points]

        bid_curve: List[dict[str, float]] = []
        cumulative = 0.0
        for price in bid_slice:
            cumulative += self.bids[price]
            bid_curve.append({"price": price, "cumulative": cumulative})

        ask_curve: List[dict[str, float]] = []
        cumulative = 0.0
        for price in ask_slice:
            cumulative += self.asks[price]
            ask_curve.append({"price": price, "cumulative": cumulative})

        return {"bids": bid_curve, "asks": ask_curve}

    def _volume_bands(self, mid_price: float | None) -> dict[str, Any]:
        if not mid_price or mid_price <= 0:
            return {"pct_0_1": {"bid_volume": 0.0, "ask_volume": 0.0}, "pct_0_5": {"bid_volume": 0.0, "ask_volume": 0.0}, "pct_1_0": {"bid_volume": 0.0, "ask_volume": 0.0}}

        bands = {}
        for pct in (0.1, 0.5, 1.0):
            pct_key = f"pct_{str(pct).replace('.', '_')}"
            range_size = mid_price * (pct / 100)
            bid_volume = sum(qty for price, qty in self.bids.items() if mid_price - price <= range_size)
            ask_volume = sum(qty for price, qty in self.asks.items() if price - mid_price <= range_size)
            bands[pct_key] = {
                "bid_volume": bid_volume,
                "ask_volume": ask_volume,
                "total": bid_volume + ask_volume,
            }
        return bands

    def _liquidity_bins(self, mid_price: float | None) -> List[dict[str, Any]]:
        """Aggregate liquidity into coarse percentage buckets around mid price."""
        if not mid_price or mid_price <= 0:
            return []

        buckets = [
            (0.0, 0.1),
            (0.1, 0.25),
            (0.25, 0.5),
            (0.5, 1.0),
            (1.0, 2.0),
            (2.0, 5.0),
        ]
        max_pct = buckets[-1][1]
        max_distance = mid_price * (max_pct / 100.0)

        bucket_data = [
            {
                "lower_pct": low,
                "upper_pct": high,
                "label": f"{low:.2f}-{high:.2f}%",
                "bid_volume": 0.0,
                "ask_volume": 0.0,
                "bid_notional": 0.0,
                "ask_notional": 0.0,
            }
            for low, high in buckets
        ]

        # Aggregate bid side
        for price, qty in self.bids.items():
            distance = mid_price - price
            if distance < 0 or distance > max_distance:
                continue
            pct = (distance / mid_price) * 100.0
            for idx, bucket in enumerate(bucket_data):
                low = bucket["lower_pct"]
                high = bucket["upper_pct"]
                is_last = idx == len(bucket_data) - 1
                if (pct >= low) and (pct < high or (is_last and pct <= high)):
                    bucket["bid_volume"] += qty
                    bucket["bid_notional"] += qty * price
                    break

        # Aggregate ask side
        for price, qty in self.asks.items():
            distance = price - mid_price
            if distance < 0 or distance > max_distance:
                continue
            pct = (distance / mid_price) * 100.0
            for idx, bucket in enumerate(bucket_data):
                low = bucket["lower_pct"]
                high = bucket["upper_pct"]
                is_last = idx == len(bucket_data) - 1
                if (pct >= low) and (pct < high or (is_last and pct <= high)):
                    bucket["ask_volume"] += qty
                    bucket["ask_notional"] += qty * price
                    break

        return bucket_data

    def build_payload(self) -> dict[str, Any]:
        """Generate serialized payload for clients."""
        best_bid = self._best_level(self.bids, reverse=True)
        best_ask = self._best_level(self.asks, reverse=False)
        mid_price = self._mid_price(best_bid, best_ask)
        spread, spread_bps = self._spread(best_bid, best_ask)

        total_volume = self.total_bid_volume + self.total_ask_volume
        imbalance = 0.0
        if total_volume > 0:
            imbalance = (self.total_bid_volume - self.total_ask_volume) / total_volume

        bid_ratio = (self.total_bid_volume / total_volume) if total_volume > 0 else 0.5
        if bid_ratio > 0.6:
            market_pressure = "bullish"
        elif bid_ratio < 0.4:
            market_pressure = "bearish"
        else:
            market_pressure = "neutral"

        payload = {
            "symbol": self.symbol,
            "last_update_id": self.last_update_id,
            "timestamp": self.timestamp.isoformat() if self.timestamp else None,
            "best_bid": best_bid[0] if best_bid else None,
            "best_bid_qty": best_bid[1] if best_bid else None,
            "best_ask": best_ask[0] if best_ask else None,
            "best_ask_qty": best_ask[1] if best_ask else None,
            "mid_price": mid_price,
            "spread": spread,
            "spread_bps": spread_bps,
            "is_tight_spread": bool(spread_bps is not None and spread_bps < 10),
            "total_bid_volume": self.total_bid_volume,
            "total_ask_volume": self.total_ask_volume,
            "imbalance": imbalance,
            "market_pressure": market_pressure,
            "depth_score": self._depth_score(mid_price),
            "bids": self._top_levels(self.bids, reverse=True),
            "asks": self._top_levels(self.asks, reverse=False),
            "depth_profile": self._depth_profile(mid_price),
            "volume_bands": self._volume_bands(mid_price),
            "liquidity_bins": self._liquidity_bins(mid_price),
        }
        return payload


class WatchSymbolState:
    """Manage per-symbol watch state with deep order book and streaming candles."""

    def __init__(self, symbol: str):
        self.symbol = symbol
        self.orderbook_state = OrderBookState(symbol)
        self.state_lock = asyncio.Lock()
        # Use Binance for watch by default (can be made configurable)
        self.provider = BinanceProvider(market_type=MarketType.SPOT)
        self.ready_event = asyncio.Event()
        self.error: str | None = None
        self.candles: deque[dict[str, Any]] = deque(maxlen=MAX_WATCH_CANDLES)
        self.latest_orderbook_payload: dict[str, Any] | None = None
        self.tasks: list[asyncio.Task] = []
        self.closed = False

    async def initialize(self) -> None:
        if self.ready_event.is_set():
            return
        try:
            await self.provider.__aenter__()
            await self._seed_initial()
            self.tasks.append(asyncio.create_task(self._stream_order_book()))
            self.tasks.append(asyncio.create_task(self._refresh_snapshots()))
            self.tasks.append(asyncio.create_task(self._stream_ohlcv()))
        except Exception as err:  # noqa: BLE001
            self.error = str(err)
            logger.error("Failed to initialize watch state for %s: %s", self.symbol, err, exc_info=True)
        finally:
            self.ready_event.set()

    async def _seed_initial(self) -> None:
        snapshot = await self.provider.get_order_book(self.symbol, limit=5000)
        ohlcv = await self.provider.get_candles(self.symbol, Timeframe.M1, limit=MAX_WATCH_CANDLES)
        async with self.state_lock:
            self.orderbook_state.load_snapshot(snapshot)
            self.latest_orderbook_payload = self.orderbook_state.build_payload()
            self.candles.clear()
            for bar in ohlcv.bars:
                self.candles.append(self._format_bar(bar))

    async def build_snapshot(self) -> dict[str, Any]:
        async with self.state_lock:
            payload = self.orderbook_state.build_payload()
            self.latest_orderbook_payload = payload
            candles = [dict(entry) for entry in self.candles]
        return {
            'orderbook': payload,
            'candles': candles,
        }

    async def _stream_order_book(self) -> None:
        while not self.closed:
            try:
                async for delta in self.provider.stream_order_book(self.symbol, update_speed="100ms"):
                    async with self.state_lock:
                        if not self.orderbook_state.apply_delta(delta):
                            continue
                        payload = self.orderbook_state.build_payload()
                        self.latest_orderbook_payload = payload
                    socketio.emit(
                        'watch_orderbook',
                        {'symbol': self.symbol, 'orderbook': payload},
                        namespace='/',
                        room=f'watch:{self.symbol}',
                    )
            except Exception as err:  # noqa: BLE001
                logger.error("Order book stream error for %s: %s", self.symbol, err, exc_info=True)
                await asyncio.sleep(1)

    async def _refresh_snapshots(self) -> None:
        while not self.closed:
            await asyncio.sleep(SNAPSHOT_REFRESH_INTERVAL)
            try:
                snapshot = await self.provider.get_order_book(self.symbol, limit=5000)
                async with self.state_lock:
                    self.orderbook_state.load_snapshot(snapshot)
                    payload = self.orderbook_state.build_payload()
                    self.latest_orderbook_payload = payload
                socketio.emit(
                    'watch_orderbook',
                    {'symbol': self.symbol, 'orderbook': payload},
                    namespace='/',
                    room=f'watch:{self.symbol}',
                )
            except Exception as err:  # noqa: BLE001
                logger.error("Snapshot refresh error for %s: %s", self.symbol, err, exc_info=True)

    async def _stream_ohlcv(self) -> None:
        while not self.closed:
            try:
                async for bar in self.provider.stream_ohlcv(
                    self.symbol, Timeframe.M1, only_closed=False, throttle_ms=500, dedupe_same_candle=True
                ):
                    candle = self._format_streaming_bar(bar)
                    async with self.state_lock:
                        if self.candles and self.candles[-1]['timestamp'] == candle['timestamp']:
                            self.candles[-1] = candle
                        else:
                            self.candles.append(candle)
                            while len(self.candles) > MAX_WATCH_CANDLES:
                                self.candles.popleft()
                    socketio.emit(
                        'watch_candle',
                        {'symbol': self.symbol, 'candle': candle},
                        namespace='/',
                        room=f'watch:{self.symbol}',
                    )
            except Exception as err:  # noqa: BLE001
                logger.error("OHLCV stream error for %s: %s", self.symbol, err, exc_info=True)
                await asyncio.sleep(1)

    @staticmethod
    def _format_bar(bar) -> dict[str, Any]:
        return {
            'timestamp': bar.timestamp.isoformat(),
            'open': float(bar.open),
            'high': float(bar.high),
            'low': float(bar.low),
            'close': float(bar.close),
            'volume': float(bar.volume),
            'is_closed': bool(getattr(bar, "is_closed", True)),
        }

    @staticmethod
    def _format_streaming_bar(bar) -> dict[str, Any]:
        return {
            'timestamp': bar.timestamp.isoformat(),
            'open': float(bar.open),
            'high': float(bar.high),
            'low': float(bar.low),
            'close': float(bar.close),
            'volume': float(bar.volume),
            'is_closed': bool(bar.is_closed),
        }

    def get_latest_orderbook(self) -> dict[str, Any] | None:
        return self.latest_orderbook_payload

    async def shutdown(self) -> None:
        self.closed = True
        for task in self.tasks:
            task.cancel()
        with contextlib.suppress(Exception):
            await self.provider.__aexit__(None, None, None)


def ensure_watch_symbol(symbol: str) -> WatchSymbolState:
    """Ensure watch tasks are running for the given symbol."""
    symbol = symbol.upper()
    if background_loop is None:
        raise RuntimeError("Background loop not initialized")
    with watch_registry_lock:
        state = watch_registry.get(symbol)
        if state is None:
            state = WatchSymbolState(symbol)
            watch_registry[symbol] = state
            asyncio.run_coroutine_threadsafe(state.initialize(), background_loop)
        elif not state.ready_event.is_set():
            asyncio.run_coroutine_threadsafe(state.initialize(), background_loop)
    future = asyncio.run_coroutine_threadsafe(state.ready_event.wait(), background_loop)
    future.result(timeout=20)
    if state.error:
        with watch_registry_lock:
            watch_registry.pop(symbol, None)
        raise RuntimeError(state.error)
    return state


def build_watch_snapshot(symbol: str) -> dict[str, Any]:
    """Return the latest snapshot for the watch symbol."""
    state = ensure_watch_symbol(symbol)
    snapshot_future = asyncio.run_coroutine_threadsafe(state.build_snapshot(), background_loop)
    return snapshot_future.result(timeout=20)
# ==================== Background Data Consumers ====================

def run_async_loop(loop):
    """Run asyncio event loop in a separate thread."""
    asyncio.set_event_loop(loop)
    loop.run_forever()


async def consume_liquidations(provider_name: str):
    """Consume liquidation data from market data provider WebSocket."""
    global binance_provider, bybit_provider, okx_provider, hyperliquid_provider, kraken_provider, coinbase_provider, liquidations_buffer, stats, _stop_flag
    
    logger.info(f"Starting liquidation consumer with {provider_name} provider...")
    
    provider = None
    try:
        if provider_name == 'binance':
            provider = BinanceProvider(market_type=MarketType.FUTURES)
            binance_provider = provider
        elif provider_name == 'bybit':
            provider = BybitProvider(market_type=MarketType.FUTURES)
            bybit_provider = provider
        elif provider_name == 'okx':
            provider = OKXProvider(market_type=MarketType.FUTURES)
            okx_provider = provider
        elif provider_name == 'hyperliquid':
            provider = HyperliquidProvider(market_type=MarketType.FUTURES)
            hyperliquid_provider = provider
        elif provider_name == 'kraken':
            provider = KrakenProvider(market_type=MarketType.FUTURES)
            kraken_provider = provider
        elif provider_name == 'coinbase':
            # Coinbase only supports Spot markets - liquidations are futures-only
            logger.info("Skipping Coinbase liquidations - Coinbase only supports Spot markets")
            return
        else:
            logger.error(f"Unknown provider: {provider_name}")
            return
        
        await provider.__aenter__()
        
        # OKX liquidations WebSocket doesn't work reliably - skip it
        if provider_name == 'okx':
            logger.info("Skipping OKX liquidations WebSocket - not supported reliably")
            return
        
        async for liquidation in provider.stream_liquidations():
            if _stop_flag:
                break
            with data_lock:
                # Convert Hyperliquid symbol back to standard format (BTC -> BTCUSDT)
                standard_symbol = liquidation.symbol
                if provider_name == 'hyperliquid':
                    symbol_map = {'BTC': 'BTCUSDT', 'ETH': 'ETHUSDT', 'SOL': 'SOLUSDT'}
                    standard_symbol = symbol_map.get(liquidation.symbol, liquidation.symbol + 'USDT')
                
                # Add to buffer with provider tag
                liq_data = {
                    'symbol': standard_symbol,
                    'side': liquidation.side,
                    'price': float(liquidation.price),
                    'quantity': float(liquidation.original_quantity),
                    'value': float(liquidation.value_usdt),
                    'timestamp': liquidation.timestamp.isoformat(),
                    'is_large': liquidation.is_large,
                    'is_long': liquidation.is_long_liquidation,
                    'provider': provider_name,  # Tag with provider name
                }
                liquidations_buffer.append(liq_data)
                
                # Update stats
                stats['total_liquidations'] += 1
                stats['total_liquidation_value'] += float(liquidation.value_usdt)
                stats[f'{provider_name}_liquidations'] += 1
                if liquidation.is_large:
                    stats['large_liquidations'] += 1
                if liquidation.is_long_liquidation:
                    stats['long_liquidations'] += 1
                else:
                    stats['short_liquidations'] += 1
                stats['last_update'] = datetime.now(timezone.utc).isoformat()
                stats['symbols_tracked'].add(standard_symbol)
            
            # Emit to all connected clients
            socketio.emit('liquidation', liq_data, namespace='/')
            # Emit updated stats
            with data_lock:
                socketio.emit('stats', {
                    'total_liquidations': stats['total_liquidations'],
                    'total_liquidation_value': stats['total_liquidation_value'],
                    'large_liquidations': stats['large_liquidations'],
                    'long_liquidations': stats['long_liquidations'],
                    'short_liquidations': stats['short_liquidations'],
                    'last_update': stats['last_update'],
                    'total_trades': stats.get('total_trades', 0),
                    'binance_liquidations': stats.get('binance_liquidations', 0),
                    'bybit_liquidations': stats.get('bybit_liquidations', 0),
                    'okx_liquidations': stats.get('okx_liquidations', 0),
                    'hyperliquid_liquidations': stats.get('hyperliquid_liquidations', 0),
                    'kraken_liquidations': stats.get('kraken_liquidations', 0),
                }, namespace='/')
            
    except Exception as e:
        logger.error(f"Error in {provider_name} liquidation consumer: {e}", exc_info=True)
    finally:
        if provider:
            await provider.__aexit__(None, None, None)


async def consume_open_interest(provider_name: str):
    """Consume Open Interest data from market data provider WebSocket."""
    global binance_provider, bybit_provider, okx_provider, hyperliquid_provider, kraken_provider, coinbase_provider, oi_buffer, _stop_flag
    
    logger.info(f"Starting Open Interest consumer with {provider_name} provider...")
    
    # Track popular symbols (available on all exchanges: Binance, Bybit, OKX, Hyperliquid, Kraken)
    symbols = ['BTCUSDT', 'ETHUSDT', 'SOLUSDT']
    
    provider_oi = None
    try:
        if provider_name == 'binance':
            provider_oi = BinanceProvider(market_type=MarketType.FUTURES)
            binance_provider = provider_oi
        elif provider_name == 'bybit':
            provider_oi = BybitProvider(market_type=MarketType.FUTURES)
            bybit_provider = provider_oi
        elif provider_name == 'okx':
            provider_oi = OKXProvider(market_type=MarketType.FUTURES)
            okx_provider = provider_oi
        elif provider_name == 'hyperliquid':
            # Convert symbols for Hyperliquid (BTCUSDT -> BTC)
            hyperliquid_symbols = [to_hyperliquid_symbol(s) for s in symbols]
            provider_oi = HyperliquidProvider(market_type=MarketType.FUTURES)
            hyperliquid_provider = provider_oi
        elif provider_name == 'kraken':
            provider_oi = KrakenProvider(market_type=MarketType.FUTURES)
            kraken_provider = provider_oi
        elif provider_name == 'coinbase':
            # Coinbase only supports Spot markets - Open Interest is futures-only
            logger.info("Skipping Coinbase Open Interest - Coinbase only supports Spot markets")
            return
        else:
            logger.error(f"Unknown provider: {provider_name}")
            return
        
        await provider_oi.__aenter__()
        
        # Seed initial OI via REST so UI has immediate values
        try:
            async def fetch_current(symbol: str):
                # Use Hyperliquid symbol format if needed
                fetch_symbol = to_hyperliquid_symbol(symbol) if provider_name == 'hyperliquid' else symbol
                items = await provider_oi.get_open_interest(fetch_symbol, historical=False)
                return items[0] if items else None
            results = await asyncio.gather(*(fetch_current(s) for s in symbols), return_exceptions=True)
            for item in results:
                if _stop_flag:
                    break
                if not item or isinstance(item, Exception):
                    continue
                with data_lock:
                    # Convert Hyperliquid symbol back to standard format
                    standard_symbol = item.symbol
                    if provider_name == 'hyperliquid':
                        symbol_map = {'BTC': 'BTCUSDT', 'ETH': 'ETHUSDT', 'SOL': 'SOLUSDT'}
                        standard_symbol = symbol_map.get(item.symbol, item.symbol + 'USDT')
                    
                    key = f"{standard_symbol}_{provider_name}"  # Unique key per provider
                    oi_data = {
                        'symbol': standard_symbol,
                        'open_interest': float(item.open_interest),
                        'open_interest_value': float(item.open_interest_value) if item.open_interest_value else None,
                        'timestamp': item.timestamp.isoformat(),
                        'provider': provider_name,
                    }
                    oi_buffer[key] = oi_data
                socketio.emit('open_interest', oi_data, namespace='/')
        except Exception as seeding_err:  # noqa: BLE001
            logger.warning(f"{provider_name} OI seeding failed (will continue with WS): {seeding_err}")

        # Use 5m period for open interest statistics stream
        # Convert symbols for Hyperliquid
        # Skip Bybit and OKX OI WebSocket - they don't support openInterest topic reliably, use REST polling instead
        if provider_name == 'bybit' or provider_name == 'okx':
            # Poll REST API every 30 seconds for Bybit OI updates
            while not _stop_flag:
                await asyncio.sleep(30)
                if _stop_flag:
                    break
                try:
                    async def fetch_current(symbol: str):
                        items = await provider_oi.get_open_interest(symbol, historical=False)
                        return items[0] if items else None
                    results = await asyncio.gather(*(fetch_current(s) for s in symbols), return_exceptions=True)
                    for item in results:
                        if _stop_flag:
                            break
                        if not item or isinstance(item, Exception):
                            continue
                        with data_lock:
                            key = f"{item.symbol}_{provider_name}"
                            oi_data = {
                                'symbol': item.symbol,
                                'open_interest': float(item.open_interest),
                                'open_interest_value': float(item.open_interest_value) if item.open_interest_value else None,
                                'timestamp': item.timestamp.isoformat(),
                                'provider': provider_name,
                            }
                            oi_buffer[key] = oi_data
                        socketio.emit('open_interest', oi_data, namespace='/')
                except Exception as poll_err:  # noqa: BLE001
                    logger.warning(f"{provider_name} OI polling error: {poll_err}")
            return
        
        stream_symbols = [to_hyperliquid_symbol(s) for s in symbols] if provider_name == 'hyperliquid' else symbols
        async for oi in provider_oi.stream_open_interest(stream_symbols, period="5m"):
            if _stop_flag:
                break
            with data_lock:
                # Convert Hyperliquid symbol back to standard format (BTC -> BTCUSDT)
                standard_symbol = oi.symbol
                if provider_name == 'hyperliquid':
                    symbol_map = {'BTC': 'BTCUSDT', 'ETH': 'ETHUSDT', 'SOL': 'SOLUSDT'}
                    standard_symbol = symbol_map.get(oi.symbol, oi.symbol + 'USDT')
                
                key = f"{standard_symbol}_{provider_name}"  # Unique key per provider
                oi_data = {
                    'symbol': standard_symbol,
                    'open_interest': float(oi.open_interest),
                    'open_interest_value': float(oi.open_interest_value) if oi.open_interest_value else None,
                    'timestamp': oi.timestamp.isoformat(),
                    'provider': provider_name,
                }
                oi_buffer[key] = oi_data
            
            # Emit to all connected clients
            socketio.emit('open_interest', oi_data, namespace='/')
            
    except Exception as e:
        logger.error(f"Error in {provider_name} OI consumer: {e}", exc_info=True)
    finally:
        if provider_oi:
            await provider_oi.__aexit__(None, None, None)


def to_hyperliquid_symbol(symbol: str) -> str:
    """Convert BTCUSDT to BTC for Hyperliquid."""
    symbol_map = {
        'BTCUSDT': 'BTC',
        'ETHUSDT': 'ETH',
        'SOLUSDT': 'SOL',
    }
    return symbol_map.get(symbol.upper(), symbol.upper().replace('USDT', ''))


def to_coinbase_symbol(symbol: str) -> str:
    """Convert BTCUSDT to BTC-USD for Coinbase."""
    from laakhay.data.providers.coinbase.constants import normalize_symbol_to_coinbase
    return normalize_symbol_to_coinbase(symbol.upper())


async def consume_order_books(provider_name: str):
    """Maintain deep order book via REST snapshot + WebSocket deltas."""
    global orderbook_buffer, _stop_flag, binance_provider, bybit_provider, okx_provider, hyperliquid_provider, kraken_provider, coinbase_provider

    logger.info(f"Starting Order Book consumer (REST snapshot + WS updates) with {provider_name} provider...")

    symbols = ['BTCUSDT', 'ETHUSDT', 'SOLUSDT']
    
    # Hyperliquid and Coinbase use different symbol formats - convert for API calls
    hyperliquid_symbols = None
    coinbase_symbols = None
    if provider_name == 'hyperliquid':
        hyperliquid_symbols = [to_hyperliquid_symbol(s) for s in symbols]
        logger.info(f"Using Hyperliquid symbols: {hyperliquid_symbols}")
    elif provider_name == 'coinbase':
        coinbase_symbols = [to_coinbase_symbol(s) for s in symbols]
        logger.info(f"Using Coinbase symbols: {coinbase_symbols}")
    
    states: Dict[str, OrderBookState] = {symbol: OrderBookState(symbol) for symbol in symbols}
    state_locks: Dict[str, asyncio.Lock] = {symbol: asyncio.Lock() for symbol in symbols}

    provider_ob = None
    try:
        if provider_name == 'binance':
            provider_ob = BinanceProvider(market_type=MarketType.SPOT)
            binance_provider = provider_ob
        elif provider_name == 'bybit':
            provider_ob = BybitProvider(market_type=MarketType.SPOT)
            bybit_provider = provider_ob
        elif provider_name == 'okx':
            provider_ob = OKXProvider(market_type=MarketType.SPOT)
            okx_provider = provider_ob
        elif provider_name == 'hyperliquid':
            provider_ob = HyperliquidProvider(market_type=MarketType.FUTURES)
            hyperliquid_provider = provider_ob
        elif provider_name == 'kraken':
            provider_ob = KrakenProvider(market_type=MarketType.SPOT)
            kraken_provider = provider_ob
        elif provider_name == 'coinbase':
            provider_ob = CoinbaseProvider(market_type=MarketType.SPOT)
            coinbase_provider = provider_ob
        else:
            logger.error(f"Unknown provider: {provider_name}")
            return
        
        await provider_ob.__aenter__()

        # Seed snapshots concurrently
        # Use exchange-specific symbol format for API calls
        if provider_name == 'hyperliquid':
            api_symbols = hyperliquid_symbols
        elif provider_name == 'coinbase':
            api_symbols = coinbase_symbols
        elif provider_name == 'kraken':
            # Kraken Spot: BTCUSDT -> XBT/USDT (keep USDT), others convert to USD
            api_symbols = []
            for s in symbols:
                if s == 'BTCUSDT':
                    api_symbols.append(s)  # Keep BTCUSDT
                elif s.endswith('USDT'):
                    api_symbols.append(s.replace('USDT', 'USD'))
                else:
                    api_symbols.append(s)
        else:
            api_symbols = symbols
        
        async def fetch_snapshot(symbol: str, api_symbol: str):
            try:
                return await provider_ob.get_order_book(api_symbol, limit=5000)
            except Exception as e:
                logger.error(f"Failed to fetch snapshot for {symbol} (API: {api_symbol}): {e}")
                raise

        snapshots = await asyncio.gather(*(fetch_snapshot(sym, api_sym) for sym, api_sym in zip(symbols, api_symbols)), return_exceptions=True)
        for symbol, snapshot in zip(symbols, snapshots):
            if isinstance(snapshot, Exception):
                logger.error(f"Snapshot fetch failed for {symbol}: {snapshot}")
                continue
            async with state_locks[symbol]:
                states[symbol].load_snapshot(snapshot)
                payload = states[symbol].build_payload()
                logger.info(
                    "Seeded %s order book snapshot (bids=%d, asks=%d, last_update_id=%s) [%s]",
                    symbol,
                    len(states[symbol].bids),
                    len(states[symbol].asks),
                    states[symbol].last_update_id,
                    provider_name,
                )
            with data_lock:
                key = f"{symbol}_{provider_name}"  # Unique key per provider
                payload['provider'] = provider_name
                orderbook_buffer[key] = payload
            socketio.emit('orderbook', payload, namespace='/')

        async def stream_symbol(symbol: str):
            state = states[symbol]
            lock = state_locks[symbol]
            # Use exchange-specific symbol format for API calls
            if provider_name == 'hyperliquid':
                api_symbol = to_hyperliquid_symbol(symbol)
            elif provider_name == 'coinbase':
                api_symbol = to_coinbase_symbol(symbol)
            else:
                api_symbol = symbol
            
            # Coinbase Exchange API requires authentication for level2 WebSocket
            # Skip streaming and rely on periodic REST snapshots only
            if provider_name == 'coinbase':
                logger.info(f"Skipping Coinbase order book streaming for {symbol} - using REST snapshots only (level2 requires auth)")
                return
            
            try:
                async for delta in provider_ob.stream_order_book(api_symbol, update_speed="100ms"):
                    if _stop_flag:
                        break
                    try:
                        async with lock:
                            if not state.apply_delta(delta):
                                continue
                            payload = state.build_payload()
                        with data_lock:
                            key = f"{symbol}_{provider_name}"  # Unique key per provider
                            payload['provider'] = provider_name
                            orderbook_buffer[key] = payload
                        socketio.emit('orderbook', payload, namespace='/')
                    except Exception as err:  # noqa: BLE001
                        logger.error(f"Error processing order book delta for {symbol}: {err}", exc_info=True)
            except NotImplementedError as not_impl_err:
                # Handle providers that don't support order book streaming
                logger.info(f"Order book streaming not supported for {symbol} [{provider_name}]: {not_impl_err}")
            except Exception as stream_err:  # noqa: BLE001
                logger.error(f"Error setting up order book stream for {symbol} (API: {api_symbol}): {stream_err}", exc_info=True)

        async def refresh_snapshot(symbol: str):
            state = states[symbol]
            lock = state_locks[symbol]
            while not _stop_flag:
                await asyncio.sleep(SNAPSHOT_REFRESH_INTERVAL)
                if _stop_flag:
                    break
                try:
                    # Use exchange-specific symbol format for API calls
                    if provider_name == 'hyperliquid':
                        api_symbol = to_hyperliquid_symbol(symbol)
                    elif provider_name == 'coinbase':
                        api_symbol = to_coinbase_symbol(symbol)
                    elif provider_name == 'kraken':
                        # Kraken Spot: BTCUSDT -> XBT/USDT (keep USDT, don't convert)
                        # Only convert non-BTC USDT pairs to USD (ETHUSDT -> ETHUSD, SOLUSDT -> SOLUSD)
                        if symbol == 'BTCUSDT':
                            api_symbol = symbol  # Keep BTCUSDT, will normalize to XBT/USDT
                        elif symbol.endswith('USDT'):
                            api_symbol = symbol.replace('USDT', 'USD')
                        else:
                            api_symbol = symbol
                    else:
                        api_symbol = symbol
                    snapshot = await provider_ob.get_order_book(api_symbol, limit=5000)
                    async with lock:
                        state.load_snapshot(snapshot)
                        payload = state.build_payload()
                    logger.info(
                        "Refreshed %s order book snapshot (bids=%d, asks=%d, last_update_id=%s) [%s]",
                        symbol,
                        len(state.bids),
                        len(state.asks),
                        state.last_update_id,
                        provider_name,
                    )
                    with data_lock:
                        key = f"{symbol}_{provider_name}"  # Unique key per provider
                        payload['provider'] = provider_name
                        orderbook_buffer[key] = payload
                    socketio.emit('orderbook', payload, namespace='/')
                except Exception as err:  # noqa: BLE001
                    logger.error(f"Snapshot refresh failed for {symbol}: {err}", exc_info=True)

        async def handle_streams():
            await asyncio.gather(*(stream_symbol(sym) for sym in symbols))

        async def handle_refreshes():
            await asyncio.gather(*(refresh_snapshot(sym) for sym in symbols))

        await asyncio.gather(handle_streams(), handle_refreshes())

    except Exception as e:
        logger.error(f"Error in order book consumer: {e}", exc_info=True)
    finally:
        if provider_ob:
            await provider_ob.__aexit__(None, None, None)


async def consume_trades(provider_name: str):
    """Consume real-time trades from market data provider WebSocket."""
    global trades_buffer, stats, _stop_flag, binance_provider, bybit_provider, okx_provider, hyperliquid_provider, kraken_provider, coinbase_provider
    
    logger.info(f"Starting Trades consumer with {provider_name} provider...")
    
    symbols = ['BTCUSDT', 'ETHUSDT', 'SOLUSDT']
    
    provider_trades = None
    try:
        if provider_name == 'binance':
            provider_trades = BinanceProvider(market_type=MarketType.SPOT)
            binance_provider = provider_trades
        elif provider_name == 'bybit':
            provider_trades = BybitProvider(market_type=MarketType.SPOT)
            bybit_provider = provider_trades
        elif provider_name == 'okx':
            provider_trades = OKXProvider(market_type=MarketType.SPOT)
            okx_provider = provider_trades
        elif provider_name == 'hyperliquid':
            # Skip Hyperliquid trades for now - WebSocket connection issues
            logger.info("Skipping Hyperliquid trades - WebSocket stability issues")
            return
        elif provider_name == 'kraken':
            provider_trades = KrakenProvider(market_type=MarketType.SPOT)
            kraken_provider = provider_trades
        elif provider_name == 'coinbase':
            provider_trades = CoinbaseProvider(market_type=MarketType.SPOT)
            coinbase_provider = provider_trades
        else:
            logger.error(f"Unknown provider: {provider_name}")
            return
        
        await provider_trades.__aenter__()
        
        # Convert symbols for exchange-specific formats
        if provider_name == 'coinbase':
            api_symbols = [to_coinbase_symbol(s) for s in symbols]
        elif provider_name == 'kraken':
            # Kraken Spot: BTCUSDT -> XBT/USDT (keep USDT), others convert to USD
            api_symbols = []
            for s in symbols:
                if s == 'BTCUSDT':
                    api_symbols.append(s)  # Keep BTCUSDT
                elif s.endswith('USDT'):
                    api_symbols.append(s.replace('USDT', 'USD'))
                else:
                    api_symbols.append(s)
        else:
            api_symbols = symbols
        
        logger.info(f"{provider_name}: Subscribed to trades stream for: %s", ", ".join(api_symbols))
        
        async for trade in provider_trades.stream_trades_multi(api_symbols):
            if _stop_flag:
                break
            with data_lock:
                trade_data = {
                    'symbol': trade.symbol,
                    'trade_id': trade.trade_id,
                    'price': float(trade.price),
                    'quantity': float(trade.quantity),
                    'value': float(trade.value),
                    'side': trade.side,
                    'is_large': trade.is_large,
                    'size_category': trade.size_category,
                    'timestamp': trade.timestamp.isoformat(),
                    'provider': provider_name,  # Tag with provider name
                }
                trades_buffer.append(trade_data)
                
                # Update stats
                stats['total_trades'] += 1
                if trade.is_buy:
                    stats['buy_volume'] += float(trade.value)
                else:
                    stats['sell_volume'] += float(trade.value)
            
            # Emit to clients
            socketio.emit('trade', trade_data, namespace='/')
            
    except Exception as e:
        logger.error(f"Error in {provider_name} trades consumer: {e}", exc_info=True)
    finally:
        if provider_trades:
            await provider_trades.__aexit__(None, None, None)


# Global flag to signal tasks to stop
_stop_flag = False

async def stop_background_tasks():
    """Stop all background tasks and close providers."""
    global background_tasks, binance_provider, bybit_provider, okx_provider, hyperliquid_provider, kraken_provider, _stop_flag
    
    logger.info("Stopping background tasks...")
    
    # Set stop flag
    _stop_flag = True
    
    # Wait a bit for tasks to notice the flag and exit gracefully
    await asyncio.sleep(2)
    
    # Clear the futures list (they'll complete or be abandoned)
    with background_tasks_lock:
        background_tasks.clear()
    
    # Close providers
    if binance_provider:
        await binance_provider.__aexit__(None, None, None)
        binance_provider = None
    if bybit_provider:
        await bybit_provider.__aexit__(None, None, None)
        bybit_provider = None
    if okx_provider:
        await okx_provider.__aexit__(None, None, None)
        okx_provider = None
    if hyperliquid_provider:
        await hyperliquid_provider.__aexit__(None, None, None)
        hyperliquid_provider = None
    
    # Reset stop flag
    _stop_flag = False
    
    # Clear buffers
    with data_lock:
        liquidations_buffer.clear()
        oi_buffer.clear()
        orderbook_buffer.clear()
        trades_buffer.clear()
        stats['total_liquidations'] = 0
        stats['total_liquidation_value'] = 0
        stats['large_liquidations'] = 0
        stats['long_liquidations'] = 0
        stats['short_liquidations'] = 0
        stats['symbols_tracked'].clear()
        stats['total_trades'] = 0
        stats['buy_volume'] = 0
        stats['sell_volume'] = 0
        stats['binance_liquidations'] = 0
        stats['bybit_liquidations'] = 0
        stats['okx_liquidations'] = 0
        stats['hyperliquid_liquidations'] = 0
    
    # Close watch symbols
    with watch_registry_lock:
        for state in list(watch_registry.values()):
            asyncio.run_coroutine_threadsafe(state.shutdown(), background_loop)
        watch_registry.clear()
    
    logger.info("Background tasks stopped")


def start_background_tasks():
    """Start background tasks for consuming market data from both providers."""
    global background_loop, background_tasks
    
    if background_loop is None:
        # Create new event loop for background tasks
        loop = asyncio.new_event_loop()
        background_loop = loop
        
        # Start event loop in separate thread
        thread = Thread(target=run_async_loop, args=(loop,), daemon=True)
        thread.start()
    
    # Schedule coroutines for all providers
    # Binance tasks
    task1 = asyncio.run_coroutine_threadsafe(consume_liquidations('binance'), background_loop)
    task2 = asyncio.run_coroutine_threadsafe(consume_open_interest('binance'), background_loop)
    task3 = asyncio.run_coroutine_threadsafe(consume_order_books('binance'), background_loop)
    task4 = asyncio.run_coroutine_threadsafe(consume_trades('binance'), background_loop)
    
    # Bybit tasks
    task5 = asyncio.run_coroutine_threadsafe(consume_liquidations('bybit'), background_loop)
    task6 = asyncio.run_coroutine_threadsafe(consume_open_interest('bybit'), background_loop)
    task7 = asyncio.run_coroutine_threadsafe(consume_order_books('bybit'), background_loop)
    task8 = asyncio.run_coroutine_threadsafe(consume_trades('bybit'), background_loop)
    
    # OKX tasks
    task9 = asyncio.run_coroutine_threadsafe(consume_liquidations('okx'), background_loop)
    task10 = asyncio.run_coroutine_threadsafe(consume_open_interest('okx'), background_loop)
    task11 = asyncio.run_coroutine_threadsafe(consume_order_books('okx'), background_loop)
    task12 = asyncio.run_coroutine_threadsafe(consume_trades('okx'), background_loop)
    
    # Hyperliquid tasks (order books enabled - can be swapped in/out via UI)
    task13 = asyncio.run_coroutine_threadsafe(consume_liquidations('hyperliquid'), background_loop)
    task14 = asyncio.run_coroutine_threadsafe(consume_open_interest('hyperliquid'), background_loop)
    task15 = asyncio.run_coroutine_threadsafe(consume_order_books('hyperliquid'), background_loop)
    # Skip trades for Hyperliquid due to WebSocket issues
    
    # Kraken tasks
    task16 = asyncio.run_coroutine_threadsafe(consume_liquidations('kraken'), background_loop)
    task17 = asyncio.run_coroutine_threadsafe(consume_open_interest('kraken'), background_loop)
    task18 = asyncio.run_coroutine_threadsafe(consume_order_books('kraken'), background_loop)
    task19 = asyncio.run_coroutine_threadsafe(consume_trades('kraken'), background_loop)
    
    # Coinbase tasks (Spot only - no liquidations or OI)
    task20 = asyncio.run_coroutine_threadsafe(consume_order_books('coinbase'), background_loop)
    task21 = asyncio.run_coroutine_threadsafe(consume_trades('coinbase'), background_loop)
    
    with background_tasks_lock:
        background_tasks = [task1, task2, task3, task4, task5, task6, task7, task8, task9, task10, task11, task12, task13, task14, task15, task16, task17, task18, task19, task20, task21]
    
    logger.info("Background tasks started with Binance, Bybit, OKX, Hyperliquid, Kraken, and Coinbase providers")


async def restart_background_tasks():
    """Restart background tasks with current provider setting."""
    await stop_background_tasks()
    await asyncio.sleep(1)  # Brief pause before restart
    start_background_tasks()


# ==================== Flask Routes ====================

@app.route('/')
def index():
    """Main dashboard page."""
    return render_template('index.html')


@app.route('/liquidations')
def liquidations():
    """Liquidations monitoring page."""
    return render_template('liquidations.html')


@app.route('/open-interest')
def open_interest():
    """Open Interest monitoring page."""
    return render_template('open_interest.html')


@app.route('/order-book')
def order_book():
    """Order Book monitoring page."""
    return render_template('order_book.html')


@app.route('/watch/<symbol>')
def watch_symbol(symbol: str):
    """Single-symbol watch page."""
    return render_template('watch.html', symbol=symbol.upper())


@app.route('/trades')
def trades_page():
    """Trades monitoring page."""
    return render_template('trades.html')


@app.route('/api/stats')
def get_stats():
    """Get current statistics."""
    with data_lock:
        return jsonify({
            'total_liquidations': stats['total_liquidations'],
            'total_liquidation_value': stats['total_liquidation_value'],
            'large_liquidations': stats['large_liquidations'],
            'long_liquidations': stats['long_liquidations'],
            'short_liquidations': stats['short_liquidations'],
            'last_update': stats['last_update'],
            'symbols_tracked': len(stats['symbols_tracked']),
            'total_trades': stats.get('total_trades', 0),
            'buy_volume': stats.get('buy_volume', 0),
            'sell_volume': stats.get('sell_volume', 0),
            'binance_liquidations': stats.get('binance_liquidations', 0),
            'bybit_liquidations': stats.get('bybit_liquidations', 0),
            'okx_liquidations': stats.get('okx_liquidations', 0),
            'hyperliquid_liquidations': stats.get('hyperliquid_liquidations', 0),
            'kraken_liquidations': stats.get('kraken_liquidations', 0),
            'coinbase_liquidations': stats.get('coinbase_liquidations', 0),
        })


@app.route('/api/liquidations/recent')
def get_recent_liquidations():
    """Get recent liquidations."""
    with data_lock:
        return jsonify(list(liquidations_buffer))


@app.route('/api/open-interest/current')
def get_current_oi():
    """Get current Open Interest for all tracked symbols."""
    with data_lock:
        return jsonify(oi_buffer)


@app.route('/api/orderbook/current')
def get_current_orderbook():
    """Get current order books for all tracked symbols."""
    with data_lock:
        return jsonify(orderbook_buffer)


@app.route('/api/trades/recent')
def get_recent_trades():
    """Get recent trades."""
    with data_lock:
        return jsonify(list(trades_buffer))


@app.route('/api/watch/<symbol>/initial')
def get_watch_initial(symbol: str):
    """Provide initial snapshot for watch dashboard."""
    symbol_upper = symbol.upper()
    try:
        snapshot = build_watch_snapshot(symbol_upper)
    except Exception as err:  # noqa: BLE001
        logger.error("Failed to build watch snapshot for %s: %s", symbol_upper, err, exc_info=True)
        return jsonify({'error': str(err)}), 500

    orderbook = snapshot.get('orderbook') or {}
    candles = snapshot.get('candles') or []
    with data_lock:
        recent_liqs = [
            liq for liq in reversed(liquidations_buffer)
            if liq.get('symbol') == symbol_upper
        ][:50]

    return jsonify({
        'symbol': symbol_upper,
        'orderbook': orderbook,
        'candles': candles,
        'liquidity_bins': orderbook.get('liquidity_bins', []),
        'liquidations': recent_liqs,
    })

@app.route('/api/provider/status')
def get_provider_status():
    """Get status of all providers."""
    return jsonify({
        'binance': {'running': binance_provider is not None},
        'bybit': {'running': bybit_provider is not None},
        'okx': {'running': okx_provider is not None},
        'hyperliquid': {'running': hyperliquid_provider is not None},
        'kraken': {'running': kraken_provider is not None},
        'all_enabled': RUN_BOTH_PROVIDERS
    })


# ==================== SocketIO Events ====================

@socketio.on('connect')
def handle_connect():
    """Handle client connection."""
    logger.info('Client connected')
    emit('connected', {'status': 'connected'})


@socketio.on('disconnect')
def handle_disconnect():
    """Handle client disconnection."""
    logger.info('Client disconnected')


@socketio.on('watch_subscribe')
def handle_watch_subscribe(data):
    """Subscribe client to watch updates for given symbol."""
    symbol = (data or {}).get('symbol', '')
    symbol_upper = symbol.upper()
    if not symbol_upper:
        emit('watch_error', {'error': 'symbol is required'})
        return
    try:
        ensure_watch_symbol(symbol_upper)
    except Exception as err:  # noqa: BLE001
        logger.error("Watch subscription failed for %s: %s", symbol_upper, err, exc_info=True)
        emit('watch_error', {'symbol': symbol_upper, 'error': str(err)})
        return
    join_room(f'watch:{symbol_upper}')
    emit('watch_ack', {'symbol': symbol_upper})


@socketio.on('watch_unsubscribe')
def handle_watch_unsubscribe(data):
    """Unsubscribe client from watch updates."""
    symbol = (data or {}).get('symbol', '')
    symbol_upper = symbol.upper()
    if not symbol_upper:
        return
    leave_room(f'watch:{symbol_upper}')


@socketio.on('request_recent_data')
def handle_recent_data_request():
    """Send recent data to newly connected client."""
    logger.info('Client requested recent data')
    with data_lock:
        # Send recent liquidations
        recent_liqs = list(liquidations_buffer)
        emit('recent_liquidations', recent_liqs)
        logger.debug(f'Sent {len(recent_liqs)} recent liquidations')
        
        # Send current OI data
        emit('recent_oi', oi_buffer)
        logger.debug(f'Sent {len(oi_buffer)} OI entries')
        
        # Send current stats
        stats_data = {
            'total_liquidations': stats['total_liquidations'],
            'total_liquidation_value': stats['total_liquidation_value'],
            'large_liquidations': stats['large_liquidations'],
            'long_liquidations': stats['long_liquidations'],
            'short_liquidations': stats['short_liquidations'],
            'last_update': stats['last_update'],
            'total_trades': stats.get('total_trades', 0),
            'binance_liquidations': stats.get('binance_liquidations', 0),
            'bybit_liquidations': stats.get('bybit_liquidations', 0),
            'okx_liquidations': stats.get('okx_liquidations', 0),
            'hyperliquid_liquidations': stats.get('hyperliquid_liquidations', 0),
        }
        emit('stats', stats_data)
        logger.debug(f'Sent stats: {stats_data}')


# ==================== Application Entry Point ====================

def emit_periodic_stats():
    """Emit stats periodically to keep frontend updated."""
    def _emit():
        import time
        while True:
            time.sleep(5)  # Emit every 5 seconds
            with data_lock:
                socketio.emit('stats', {
                    'total_liquidations': stats['total_liquidations'],
                    'total_liquidation_value': stats['total_liquidation_value'],
                    'large_liquidations': stats['large_liquidations'],
                    'long_liquidations': stats['long_liquidations'],
                    'short_liquidations': stats['short_liquidations'],
                    'last_update': stats['last_update'],
                    'total_trades': stats.get('total_trades', 0),
                    'binance_liquidations': stats.get('binance_liquidations', 0),
                    'bybit_liquidations': stats.get('bybit_liquidations', 0),
                    'okx_liquidations': stats.get('okx_liquidations', 0),
                    'hyperliquid_liquidations': stats.get('hyperliquid_liquidations', 0),
                    'kraken_liquidations': stats.get('kraken_liquidations', 0),
                    'coinbase_liquidations': stats.get('coinbase_liquidations', 0),
                }, namespace='/')
    
    thread = Thread(target=_emit, daemon=True)
    thread.start()


if __name__ == '__main__':
    logger.info("Starting Laakhay Data Visualization Server with Binance, Bybit, OKX, Hyperliquid, Kraken, and Coinbase providers...")
    
    # Start background data consumers (all providers)
    start_background_tasks()
    
    # Start periodic stats emitter
    emit_periodic_stats()
    
    # Run Flask app
    # Enable hot reload in dev mode (reads from ENV or defaults to False)
    import os
    is_dev = os.getenv('ENV', 'prod').lower() == 'dev'
    socketio.run(
        app,
        host='0.0.0.0',
        port=6969,
        debug=is_dev,  # Hot reload enabled in dev mode
        use_reloader=is_dev,  # Auto-reload on file changes (Flask-SocketIO uses use_reloader)
        allow_unsafe_werkzeug=True
    )
