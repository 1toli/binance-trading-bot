"""
實時數據引擎

負責：
- WebSocket 連接管理
- 實時數據接收和處理
- 特徵計算和緩存
"""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import json
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Dict, List, Optional, Callable, Any
from dataclasses import dataclass, field
from enum import Enum
import websockets
import pandas as pd
import numpy as np

from src.config import settings
from src.services.binance_futures_client import (
    binance_futures_client,
    binance_futures_live_client,
)

def _active_futures_client():
    """Select account stream and REST client from the configured environment."""
    return binance_futures_client if settings.BINANCE_TESTNET else binance_futures_live_client

def _private_stream_url(listen_key: str) -> str:
    """Build the environment-specific USD-M Futures private stream URL."""
    base = settings.BINANCE_FUTURES_PRIVATE_WS_URL.rstrip("/")
    if settings.BINANCE_TESTNET:
        return f"{base}/ws/{listen_key}"
    # Live base already ends in /private/ws; append only the listenKey.
    return f"{base}/{listen_key}"

from src.logger import logger
from src.features.technical import TechnicalFeatures
from src.features.feature_store import feature_store

# 用於 CPU 密集型特徵計算的線程池
_feature_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="feature_")


class ConnectionState(Enum):
    """連接狀態"""
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    RECONNECTING = "reconnecting"
    ERROR = "error"


@dataclass
class KlineData:
    """K線數據"""
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_closed: bool = False


@dataclass
class SubscriptionConfig:
    """訂閱配置"""
    symbols: List[str] = field(default_factory=lambda: ["BTCUSDT"])
    intervals: List[str] = field(default_factory=lambda: ["1m", "5m", "15m"])
    include_depth: bool = False
    depth_levels: int = 5


class DataEngine:
    """
    實時數據引擎

    功能：
    - 管理 Binance WebSocket 連接
    - 接收和處理 K 線數據
    - 計算技術指標特徵
    - 緩存數據到 Redis
    """

    def __init__(self, config: Optional[SubscriptionConfig] = None):
        self.config = config or SubscriptionConfig()
        self.state = ConnectionState.DISCONNECTED
        self.route_states = {
            "market": ConnectionState.DISCONNECTED,
            "public": ConnectionState.DISCONNECTED,
        }

        # Separate routed USD-M Futures sockets: regular market and public depth.
        self.ws = None
        self.depth_ws = None
        self.private_ws = None
        self.listen_key: Optional[str] = None
        self._latest_account_snapshot: Optional[dict] = None
        self._latest_open_orders: List[dict] = []
        self._latest_account_event: Optional[dict] = None
        self._latest_order_event: Optional[dict] = None
        self._private_last_event_at: Optional[str] = None
        self._private_last_reconciled_at: Optional[str] = None
        self.ws_url = settings.BINANCE_FUTURES_WS_URL
        self.depth_ws_url = (self.ws_url if settings.BINANCE_TESTNET else self.ws_url.replace("/market", "/public"))
        self._connection_tasks = []
        self._latest_depth: Dict[str, dict] = {}

        # 數據緩存（內存）
        self._kline_cache: Dict[str, pd.DataFrame] = {}  # symbol:interval -> DataFrame
        self._latest_prices: Dict[str, float] = {}
        self._last_market_message_at: Optional[datetime] = None

        # 特徵計算
        self.feature_calculator = TechnicalFeatures()

        # 回調函數
        self._callbacks: Dict[str, List[Callable]] = {
            'kline': [],
            'depth': [],
            'order': [],
            'account': [],
            'signal': [],
            'error': []
        }

        # 控制
        self._running = False
        self._reconnect_delay = 1
        self._max_reconnect_delay = 60
        self._heartbeat_task = None

        logger.info(f"DataEngine initialized with symbols: {self.config.symbols}")

    # ==================== 連接管理 ====================

    async def start(self):
        """啟動數據引擎"""
        if self._running:
            return

        self._running = True
        logger.info("Starting DataEngine...")

        # 初始化特徵存儲
        await feature_store.init()

        # Klines use /market; high-frequency depth uses a separate /public socket.
        self._connection_tasks = [asyncio.create_task(self._connect_loop("market"))]
        if self.config.include_depth:
            self._connection_tasks.append(asyncio.create_task(self._connect_loop("public")))
        if _active_futures_client().api_key and _active_futures_client().api_secret:
            self._connection_tasks.append(asyncio.create_task(self._private_connect_loop()))
        else:
            logger.info("Futures private stream disabled: API credentials are not configured")

        # 啟動心跳檢測
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def stop(self):
        """停止數據引擎"""
        self._running = False
        self.state = ConnectionState.DISCONNECTED
        for route in self.route_states:
            self.route_states[route] = ConnectionState.DISCONNECTED

        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            await asyncio.gather(self._heartbeat_task, return_exceptions=True)
            self._heartbeat_task = None

        for task in self._connection_tasks:
            task.cancel()
        if self._connection_tasks:
            await asyncio.gather(*self._connection_tasks, return_exceptions=True)
        self._connection_tasks.clear()
        for connection in (self.ws, self.depth_ws, self.private_ws):
            if connection:
                await connection.close()
        self.ws = None
        self.depth_ws = None
        self.private_ws = None
        if self.listen_key:
            try:
                await _active_futures_client().close_listen_key(self.listen_key)
            except Exception as exc:
                logger.warning(f"Could not close Futures listenKey during shutdown: {exc}")
            self.listen_key = None

        await feature_store.close()
        logger.info("DataEngine stopped")

    async def _connect_loop(self, route: str = "market"):
        """Maintain an independently reconnecting Futures WebSocket route."""
        retry_delay = 1
        while self._running:
            self.route_states[route] = ConnectionState.CONNECTING
            try:
                await self._connect(route)
                self.route_states[route] = ConnectionState.DISCONNECTED
                retry_delay = 1
            except asyncio.CancelledError:
                self.route_states[route] = ConnectionState.DISCONNECTED
                raise
            except Exception as e:
                logger.error(f"Futures {route} WebSocket error: {e}")
                self.route_states[route] = ConnectionState.RECONNECTING
                self.state = ConnectionState.RECONNECTING
                if route == "market":
                    self.ws = None
                else:
                    self.depth_ws = None
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, self._max_reconnect_delay)

    async def _private_connect_loop(self):
        """Reconnect the USD-M Futures private stream and reconcile after gaps."""
        retry_delay = 1
        while self._running:
            keepalive_task = None
            reconcile_task = None
            try:
                self.listen_key = await _active_futures_client().create_listen_key()
                url = _private_stream_url(self.listen_key)
                logger.info("Connecting to Binance USD-M Futures private user stream")
                async with websockets.connect(url, ping_interval=20, ping_timeout=10, close_timeout=5) as ws:
                    self.private_ws = ws
                    retry_delay = 1
                    logger.info("Futures private user stream connected")
                    keepalive_task = asyncio.create_task(self._private_keepalive_loop())
                    await self._reconcile_private_state()
                    reconcile_task = asyncio.create_task(self._private_reconcile_loop())
                    async for message in ws:
                        if not self._running:
                            break
                        if await self._handle_private_message(message):
                            break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error(f"Futures private WebSocket error: {exc}")
            finally:
                for background_task in (keepalive_task, reconcile_task):
                    if background_task:
                        background_task.cancel()
                        await asyncio.gather(background_task, return_exceptions=True)
                self.private_ws = None
                if self.listen_key:
                    try:
                        await _active_futures_client().close_listen_key(self.listen_key)
                    except Exception as exc:
                        logger.warning(f"Could not close stale Futures listenKey: {exc}")
                    self.listen_key = None
            if self._running:
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, self._max_reconnect_delay)

    async def _private_keepalive_loop(self):
        """Refresh the 60-minute listenKey well before expiry."""
        while self._running and self.listen_key:
            await asyncio.sleep(30 * 60)
            if not self._running or not self.listen_key:
                return
            try:
                await _active_futures_client().keepalive_listen_key(self.listen_key)
            except Exception as exc:
                logger.error(f"Futures listenKey keepalive failed; reconnecting: {exc}")
                if self.private_ws:
                    await self.private_ws.close()
                return

    async def _reconcile_private_state(self, include_orders: bool = True):
        """Refresh the REST account snapshot and optionally reconcile open orders."""
        try:
            account = await _active_futures_client().get_account_info()
            self._latest_account_snapshot = account
            await self._emit_callback("account", {"event": "REST_RECONCILIATION", "account": account})
            if include_orders:
                orders = await _active_futures_client().get_open_orders()
                self._latest_open_orders = orders
                await self._emit_callback("order", {"event": "REST_RECONCILIATION", "open_orders": orders})
            self._private_last_reconciled_at = datetime.utcnow().isoformat()
        except Exception as exc:
            logger.critical(
                "Futures private REST reconciliation failed; private stream is not trusted: %s",
                exc,
            )
            raise RuntimeError("Private Futures state reconciliation failed") from exc

    async def _private_reconcile_loop(self):
        """Refresh account fields absent from ACCOUNT_UPDATE every minute."""
        cycle = 0
        while self._running and self.private_ws is not None:
            await asyncio.sleep(60)
            if not self._running or self.private_ws is None:
                return
            cycle += 1
            # Account info is refreshed every minute; all-symbol open orders are
            # reconciled less frequently to avoid unnecessary request weight.
            try:
                await self._reconcile_private_state(include_orders=(cycle % 5 == 0))
            except Exception:
                # A failed REST snapshot means private events may have been missed.
                # Force the outer connection loop to reconnect and retry a full snapshot.
                if self.private_ws:
                    await self.private_ws.close()
                return

    async def _handle_private_message(self, message: str) -> bool:
        """Dispatch private account/order events. Return True to reconnect."""
        try:
            payload = json.loads(message)
            if isinstance(payload, dict) and "data" in payload:
                payload = payload["data"]
            if not isinstance(payload, dict):
                return False
            event_type = payload.get("e")
            if event_type == "ORDER_TRADE_UPDATE":
                self._latest_order_event = payload
                self._private_last_event_at = datetime.utcnow().isoformat()
                # Keep the REST-style open-order snapshot current from stream events.
                order = payload.get("o") or {}
                symbol = order.get("s")
                order_id = order.get("i")
                status = order.get("X")
                if symbol and order_id is not None:
                    self._latest_open_orders = [
                        item for item in self._latest_open_orders
                        if not (
                            item.get("symbol") == symbol
                            and str(item.get("orderId")) == str(order_id)
                        )
                    ]
                    if status not in {"FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH"}:
                        self._latest_open_orders.append({
                            "symbol": symbol,
                            "orderId": order_id,
                            "clientOrderId": order.get("c"),
                            "side": order.get("S"),
                            "type": order.get("o"),
                            "status": status,
                            "origQty": order.get("q"),
                            "executedQty": order.get("z"),
                            "avgPrice": order.get("ap"),
                            "price": order.get("p"),
                            "reduceOnly": order.get("R"),
                            "updateTime": payload.get("T") or payload.get("E"),
                        })
                await self._emit_callback("order", payload)
            elif event_type == "ACCOUNT_UPDATE":
                self._latest_account_event = payload
                self._private_last_event_at = datetime.utcnow().isoformat()
                # Merge incremental account updates into the last REST snapshot so
                # dashboard positions/balances do not remain stale between reconnects.
                if self._latest_account_snapshot is None:
                    self._latest_account_snapshot = {"assets": [], "positions": []}
                account_update = payload.get("a") or {}
                assets = self._latest_account_snapshot.setdefault("assets", [])
                for update in account_update.get("B") or []:
                    asset_code = update.get("a")
                    if not asset_code:
                        continue
                    asset = next((x for x in assets if x.get("asset") == asset_code), None)
                    if asset is None:
                        asset = {"asset": asset_code}
                        assets.append(asset)
                    if "wb" in update:
                        asset["walletBalance"] = update["wb"]
                    if "cw" in update:
                        asset["crossWalletBalance"] = update["cw"]
                positions = self._latest_account_snapshot.setdefault("positions", [])
                for update in account_update.get("P") or []:
                    symbol = update.get("s")
                    position_side = update.get("ps", "BOTH")
                    if not symbol:
                        continue
                    position = next(
                        (
                            x for x in positions
                            if x.get("symbol") == symbol
                            and x.get("positionSide", "BOTH") == position_side
                        ),
                        None,
                    )
                    if position is None:
                        position = {"symbol": symbol, "positionSide": position_side}
                        positions.append(position)
                    field_map = {
                        "pa": "positionAmt",
                        "ep": "entryPrice",
                        "cr": "initialMargin",
                        "up": "unrealizedProfit",
                        "mt": "marginType",
                        "iw": "isolatedWallet",
                        "ma": "maintMargin",
                    }
                    for source, target in field_map.items():
                        if source in update:
                            position[target] = update[source]
                try:
                    self._latest_account_snapshot["totalUnrealizedProfit"] = str(
                        sum(
                            Decimal(str(position.get("unrealizedProfit") or "0"))
                            for position in positions
                        )
                    )
                except (InvalidOperation, TypeError, ValueError):
                    pass
                await self._emit_callback("account", payload)
            elif event_type == "MARGIN_CALL":
                self._latest_account_event = payload
                self._private_last_event_at = datetime.utcnow().isoformat()
                await self._emit_callback("account", payload)
            elif event_type == "listenKeyExpired":
                logger.warning("Futures listenKey expired; creating a new stream")
                return True
            return False
        except Exception as exc:
            logger.error(f"Error handling Futures private event: {exc}")
            await self._emit_callback("error", {"error": str(exc), "source": "private"})
            return False

    async def _connect(self, route: str = "market"):
        """Connect to the correct routed USD-M Futures stream endpoint."""
        self.state = ConnectionState.CONNECTING
        streams = self._build_streams(route)
        if not streams:
            return
        base_ws_url = self.ws_url.rstrip("/") if route == "market" else self.depth_ws_url.rstrip("/")
        url = f"{base_ws_url}/stream?streams={'/'.join(streams)}"
        logger.info(f"Connecting to Futures {route} WebSocket: {url[:120]}...")
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=10, close_timeout=5) as ws:
                if route == "market":
                    self.ws = ws
                else:
                    self.depth_ws = ws
                self.state = ConnectionState.CONNECTED
                self.route_states[route] = ConnectionState.CONNECTED
                logger.info(f"Futures {route} WebSocket connected")
                async for message in ws:
                    await self._handle_message(message)
        finally:
            # Do not retain a closed socket after a normal close or cancellation.
            if route == "market":
                self.ws = None
            else:
                self.depth_ws = None
            self.route_states[route] = ConnectionState.DISCONNECTED

    def _build_streams(self, route: str = "market") -> List[str]:
        """Build stream names for a specific Binance Futures route."""
        streams = []
        for symbol in self.config.symbols:
            symbol_lower = symbol.lower()
            if route == "market":
                for interval in self.config.intervals:
                    streams.append(f"{symbol_lower}@kline_{interval}")
            elif route == "public" and self.config.include_depth:
                streams.append(f"{symbol_lower}@depth{self.config.depth_levels}@100ms")
        return streams

    async def _heartbeat_loop(self):
        """心跳檢測循環"""
        while self._running:
            await asyncio.sleep(30)

            if self.route_states["market"] == ConnectionState.CONNECTED:
                last_message = self._last_market_message_at
                if last_message is None or (datetime.utcnow() - last_message).total_seconds() > 90:
                    logger.error("Futures market stream is stale; closing socket to force reconnect")
                    if self.ws:
                        await self.ws.close()

    # ==================== 消息處理 ====================

    async def _handle_message(self, message: str):
        """處理 WebSocket 消息"""
        try:
            data = json.loads(message)

            # 多流格式
            if 'stream' in data:
                stream = data['stream']
                payload = data['data']

                if '@kline_' in stream:
                    await self._handle_kline(payload)
                elif '@depth' in stream:
                    await self._handle_depth(payload)

        except Exception as e:
            logger.error(f"Error handling message: {e}")
            await self._emit_callback('error', {'error': str(e)})

    async def _handle_kline(self, data: dict):
        """處理 K 線數據"""
        try:
            kline = data['k']
            symbol = data['s']
            interval = kline['i']

            kline_data = KlineData(
                timestamp=datetime.fromtimestamp(kline['t'] / 1000),
                open=float(kline['o']),
                high=float(kline['h']),
                low=float(kline['l']),
                close=float(kline['c']),
                volume=float(kline['v']),
                is_closed=kline['x']
            )

            # Update market-feed freshness for the trading health guard.
            self._last_market_message_at = datetime.utcnow()
            # 更新最新價格
            self._latest_prices[symbol] = kline_data.close

            # 更新緩存
            cache_key = f"{symbol}:{interval}"
            await self._update_kline_cache(cache_key, kline_data)

            # 如果 K 線完成，計算特徵
            if kline_data.is_closed:
                await self._process_closed_kline(symbol, interval)

            # 觸發回調
            await self._emit_callback('kline', {
                'symbol': symbol,
                'interval': interval,
                'kline': kline_data,
                'price': kline_data.close
            })

        except Exception as e:
            logger.error(f"Error handling kline: {e}")

    async def _handle_depth(self, data: dict):
        """Cache partial depth updates and notify depth subscribers."""
        try:
            symbol = str(data.get("s", "")).upper()
            if not symbol:
                return
            depth = {
                "symbol": symbol,
                "event_time": data.get("E"),
                "update_id": data.get("lastUpdateId", data.get("u")),
                "bids": data.get("bids", data.get("b", [])),
                "asks": data.get("asks", data.get("a", [])),
            }
            self._latest_depth[symbol] = depth
            await self._emit_callback("depth", depth)
        except Exception as e:
            logger.error(f"Error handling Futures depth update: {e}")

    async def _update_kline_cache(self, cache_key: str, kline: KlineData):
        """更新 K 線緩存"""
        if cache_key not in self._kline_cache:
            self._kline_cache[cache_key] = pd.DataFrame(
                columns=['timestamp', 'open', 'high', 'low', 'close', 'volume']
            )

        df = self._kline_cache[cache_key]

        # 檢查是否是同一根 K 線（更新）或新 K 線
        if len(df) > 0 and df.iloc[-1]['timestamp'] == kline.timestamp:
            # 更新現有 K 線
            df.iloc[-1] = [
                kline.timestamp, kline.open, kline.high,
                kline.low, kline.close, kline.volume
            ]
        else:
            # 添加新 K 線（使用 loc 避免 FutureWarning）
            new_data = {
                'timestamp': kline.timestamp,
                'open': kline.open,
                'high': kline.high,
                'low': kline.low,
                'close': kline.close,
                'volume': kline.volume
            }
            df.loc[len(df)] = new_data

            # 保留最近 1000 根
            if len(df) > 1000:
                df = df.tail(1000).reset_index(drop=True)

        self._kline_cache[cache_key] = df

    async def _process_closed_kline(self, symbol: str, interval: str):
        """處理完成的 K 線，計算特徵"""
        cache_key = f"{symbol}:{interval}"
        df = self._kline_cache.get(cache_key)

        if df is None or len(df) < 50:  # 需要足夠數據計算指標
            return

        try:
            loop = asyncio.get_event_loop()
            df_copy = df.copy()

            # 將 CPU 密集型的特徵計算移到線程池執行，避免阻塞事件循環
            features_df = await loop.run_in_executor(
                _feature_executor,
                self.feature_calculator.calculate_all,
                df_copy
            )

            # 存儲到 Redis
            await feature_store.store_klines(symbol, interval, df)
            await feature_store.store_features(symbol, interval, features_df)

            # 計算信號特徵 - 也移到線程池
            signal_features = await loop.run_in_executor(
                _feature_executor,
                self.feature_calculator.calculate_signal_features,
                df_copy
            )

            # 生成交易信號 (這個是輕量計算，可以同步執行)
            signal = self._generate_signal(symbol, signal_features)

            if signal:
                signal["interval"] = interval
                signal["price"] = float(df.iloc[-1]["close"])
                await feature_store.store_signal(symbol, signal)
                await self._emit_callback('signal', signal)

            logger.debug(f"Processed kline for {symbol}:{interval}, signal: {signal_features.get('overall_signal', 0):.2f}")

        except Exception as e:
            logger.error(f"Error processing closed kline: {e}")

    def _generate_signal(
        self,
        symbol: str,
        features: Dict[str, float]
    ) -> Optional[Dict[str, Any]]:
        """
        根據特徵生成交易信號

        Returns:
            信號字典或 None（無明確信號）
        """
        overall = features.get('overall_signal', 0)
        trend = features.get('trend_score', 0)
        rsi = features.get('rsi_14', 50)

        # 信號強度閾值
        STRONG_SIGNAL_THRESHOLD = 0.3
        WEAK_SIGNAL_THRESHOLD = 0.15

        # 確定方向
        if overall > STRONG_SIGNAL_THRESHOLD:
            direction = 1
            strength = min(overall, 1.0)
        elif overall < -STRONG_SIGNAL_THRESHOLD:
            direction = -1
            strength = min(abs(overall), 1.0)
        elif abs(overall) > WEAK_SIGNAL_THRESHOLD:
            direction = 1 if overall > 0 else -1
            strength = abs(overall)
        else:
            direction = 0
            strength = abs(overall)

        return {
            'symbol': symbol,
            'direction': direction,  # 1=做多, -1=做空, 0=觀望
            'strength': strength,
            'strategy': 'technical_composite',
            'features': {
                'overall_signal': overall,
                'trend_score': trend,
                'rsi': rsi,
                'volatility': features.get('volatility', 0),
                'volume_ratio': features.get('volume_ratio', 1)
            },
            'recommendation': self._get_recommendation(direction, strength)
        }

    def _get_recommendation(self, direction: int, strength: float) -> str:
        """獲取交易建議文字"""
        if direction == 0:
            return "HOLD - No clear signal"
        elif direction == 1:
            if strength > 0.7:
                return "STRONG BUY - Multiple indicators aligned bullish"
            elif strength > 0.5:
                return "BUY - Bullish momentum detected"
            else:
                return "WEAK BUY - Consider waiting for confirmation"
        else:
            if strength > 0.7:
                return "STRONG SELL - Multiple indicators aligned bearish"
            elif strength > 0.5:
                return "SELL - Bearish momentum detected"
            else:
                return "WEAK SELL - Consider waiting for confirmation"

    # ==================== 回調管理 ====================

    def on_kline(self, callback: Callable):
        """註冊 K 線回調"""
        self._callbacks['kline'].append(callback)

    def on_order(self, callback: Callable):
        """Register Futures order lifecycle callbacks."""
        self._callbacks["order"].append(callback)

    def on_account(self, callback: Callable):
        """Register Futures account and position callbacks."""

        self._callbacks["account"].append(callback)

    def on_signal(self, callback: Callable):
        """註冊信號回調"""
        self._callbacks['signal'].append(callback)

    def on_error(self, callback: Callable):
        """註冊錯誤回調"""
        self._callbacks['error'].append(callback)

    async def _emit_callback(self, event: str, data: Any):
        """觸發回調"""
        for callback in self._callbacks.get(event, []):
            try:
                if asyncio.iscoroutinefunction(callback):
                    await callback(data)
                else:
                    callback(data)
            except Exception as e:
                logger.error(f"Callback error: {e}")

    # ==================== 數據訪問 ====================

    def get_latest_price(self, symbol: str) -> Optional[float]:
        """獲取最新價格"""
        return self._latest_prices.get(symbol)

    def get_all_prices(self) -> Dict[str, float]:
        """獲取所有最新價格"""
        return self._latest_prices.copy()

    def get_klines(
        self,
        symbol: str,
        interval: str,
        limit: int = 100
    ) -> Optional[pd.DataFrame]:
        """獲取 K 線數據"""
        cache_key = f"{symbol}:{interval}"
        df = self._kline_cache.get(cache_key)
        if df is not None:
            return df.tail(limit).copy()
        return None

    async def get_features(
        self,
        symbol: str,
        interval: str = "1m"
    ) -> Optional[pd.DataFrame]:
        """獲取特徵數據"""
        return await feature_store.get_features(symbol, interval)

    async def get_latest_signal(self, symbol: str) -> Optional[Dict[str, Any]]:
        """獲取最新信號"""
        return await feature_store.get_latest_signal(symbol)

    # ==================== 狀態信息 ====================

    def get_private_status(self) -> Dict[str, Any]:
        """Return cached private account state for authenticated API consumers only."""
        return {
            "enabled": bool(_active_futures_client().api_key and _active_futures_client().api_secret),
            "connected": self.private_ws is not None,
            "last_event_at": self._private_last_event_at,
            "last_reconciled_at": self._private_last_reconciled_at,
            "account": self._latest_account_snapshot,
            "latest_account_event": self._latest_account_event,
            "latest_order_event": self._latest_order_event,
            "open_orders": self._latest_open_orders,
        }

    def get_status(self) -> Dict[str, Any]:
        """獲取引擎狀態"""
        return {
            'state': self.state.value,
            'market_connected': self.route_states["market"] == ConnectionState.CONNECTED and self.ws is not None,
            'public_connected': self.route_states["public"] == ConnectionState.CONNECTED and self.depth_ws is not None,
            'market_state': self.route_states["market"].value,
            'public_state': self.route_states["public"].value,
            'running': self._running,
            'symbols': self.config.symbols,
            'intervals': self.config.intervals,
            'cached_symbols': list(self._kline_cache.keys()),
            'latest_prices': self._latest_prices,
            'private_stream_connected': self.private_ws is not None,
            'market_data_fresh': bool(
                self._last_market_message_at
                and (datetime.utcnow() - self._last_market_message_at).total_seconds() <= 90
            ),
            'last_market_message_at': self._last_market_message_at.isoformat() if self._last_market_message_at else None,
            'private_stream_enabled': bool(_active_futures_client().api_key and _active_futures_client().api_secret)
        }


# 全局實例
data_engine = DataEngine()
