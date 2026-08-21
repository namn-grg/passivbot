"""HyperLink connector.

HyperLink uses Hyperliquid's public market data and wire formats, but private
account reads and writes are agent-signed requests to HyperLink's ``/exchange``
endpoint.  CCXT does not implement that private API, so this module keeps the
existing Hyperliquid public client only for market data and local normalization.
"""

from __future__ import annotations

import asyncio
import math
import re
import time
from copy import deepcopy
from typing import Any, Callable

import ccxt.async_support as ccxt_async
from ccxt.base.errors import (
    ExchangeError,
    InsufficientFunds,
    InvalidOrder,
    NetworkError,
    RateLimitExceeded,
)

from exchanges.hyperliquid import HyperliquidBot
from passivbot import logging
from procedures import assert_correct_ccxt_version

assert_correct_ccxt_version(ccxt=ccxt_async)


HYPERLINK_API_URL = "https://api.hyperlink.xyz"
_CLOID_RE = re.compile(r"^0x[0-9a-fA-F]{32}$")


class HyperlinkClient:
    """Async HyperLink private transport plus Hyperliquid public-data client."""

    PRIVATE_REQUEST_INTERVAL_SECONDS = 0.1

    def __init__(
        self,
        public_client,
        private_key: str,
        *,
        signer: Callable[[dict, int], dict] | None = None,
        post_json: Callable[[dict], Any] | None = None,
        request_interval_seconds: float | None = None,
    ) -> None:
        self._public = public_client
        self._request_lock = asyncio.Lock()
        self._last_nonce = 0
        self._last_request_at = 0.0
        self._request_interval_seconds = float(
            self.PRIVATE_REQUEST_INTERVAL_SECONDS
            if request_interval_seconds is None
            else request_interval_seconds
        )
        if self._request_interval_seconds < 0.0:
            raise ValueError("HyperLink private request interval must be nonnegative")

        self._session = None
        if signer is None:
            if not isinstance(private_key, str) or not private_key.strip():
                raise ValueError("HyperLink account requires agent private_key")
            try:
                from eth_account import Account
                from hyperliquid.utils.signing import sign_l1_action
            except ImportError as exc:
                raise RuntimeError(
                    "HyperLink support requires hyperlink-python-sdk==0.24.0"
                ) from exc

            wallet = Account.from_key(private_key.strip())

            def signer(action: dict, nonce: int) -> dict:
                return sign_l1_action(wallet, action, None, nonce, None, True)

        self._signer = signer

        if post_json is None:
            try:
                import requests
            except ImportError as exc:
                raise RuntimeError(
                    "HyperLink support requires hyperlink-python-sdk==0.24.0"
                ) from exc
            self._requests = requests
            self._session = requests.Session()
            self._session.headers.update({"Content-Type": "application/json"})
            self._post_json = self._post_json_sync
        else:
            self._requests = None
            self._post_json = post_json

    def __getattr__(self, name: str):
        return getattr(self._public, name)

    def _post_json_sync(self, envelope: dict):
        try:
            response = self._session.post(
                f"{HYPERLINK_API_URL}/exchange",
                json=envelope,
                timeout=60.0,
            )
        except self._requests.RequestException as exc:
            raise NetworkError(
                f"HyperLink private request failed: {type(exc).__name__}"
            ) from exc
        try:
            payload = response.json()
        except ValueError as exc:
            if response.status_code == 429:
                raise RateLimitExceeded("HyperLink returned HTTP 429") from exc
            raise ExchangeError(
                f"HyperLink returned non-JSON HTTP {response.status_code}"
            ) from exc
        if response.status_code >= 400:
            message = self._extract_error_message(payload) or f"HTTP {response.status_code}"
            if response.status_code == 429:
                raise RateLimitExceeded(message)
            self._raise_exchange_error(message)
        return payload

    @staticmethod
    def _extract_error_message(payload: Any) -> str:
        if isinstance(payload, str):
            return payload[:500]
        if not isinstance(payload, dict):
            return ""
        for key in ("error", "message", "msg"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                return value[:500]
        response = payload.get("response")
        if isinstance(response, str):
            return response[:500]
        if isinstance(response, dict):
            for key in ("error", "message", "msg"):
                value = response.get(key)
                if isinstance(value, str) and value:
                    return value[:500]
            data = response.get("data")
            if isinstance(data, dict):
                for key in ("error", "message", "msg"):
                    value = data.get(key)
                    if isinstance(value, str) and value:
                        return value[:500]
                statuses = data.get("statuses")
                if isinstance(statuses, list):
                    for status in statuses:
                        if isinstance(status, dict) and isinstance(status.get("error"), str):
                            return status["error"][:500]
        return ""

    @staticmethod
    def _raise_exchange_error(message: str) -> None:
        normalized = str(message or "unknown HyperLink exchange error")[:500]
        lower = normalized.lower()
        if "too many open orders" in lower:
            raise InvalidOrder(normalized)
        if "too many pending requests" in lower or "rate limit" in lower:
            raise RateLimitExceeded(normalized)
        if "insufficient margin" in lower or "insufficient balance" in lower:
            raise InsufficientFunds(normalized)
        raise ExchangeError(normalized)

    def _validate_response(self, payload: Any) -> Any:
        if isinstance(payload, str):
            self._raise_exchange_error(payload)
        if not isinstance(payload, dict):
            return payload
        status = str(payload.get("status") or "").lower()
        response = payload.get("response")
        response_type = (
            str(response.get("type") or "").lower()
            if isinstance(response, dict)
            else ""
        )
        message = self._extract_error_message(payload)
        if status in {"err", "error"} or response_type == "error" or message:
            self._raise_exchange_error(message)
        return payload

    async def _signed_request(self, action: dict) -> Any:
        if not isinstance(action, dict) or not isinstance(action.get("type"), str):
            raise ValueError("HyperLink action must contain string type")
        async with self._request_lock:
            elapsed = time.monotonic() - self._last_request_at
            delay = self._request_interval_seconds - elapsed
            if delay > 0.0:
                await asyncio.sleep(delay)
            now_ms = int(time.time() * 1000)
            nonce = max(now_ms, self._last_nonce + 1)
            self._last_nonce = nonce
            signature = self._signer(deepcopy(action), nonce)
            if not isinstance(signature, dict) or not {"r", "s", "v"} <= signature.keys():
                raise ValueError("HyperLink signer returned an invalid signature")
            envelope = {
                "action": deepcopy(action),
                "signature": signature,
                "nonce": nonce,
                "vaultAddress": None,
                "expiresAfter": None,
            }
            try:
                payload = await asyncio.to_thread(self._post_json, envelope)
            finally:
                self._last_request_at = time.monotonic()
            return self._validate_response(payload)

    @staticmethod
    def _action_with_optional_dex(action_type: str, dex: Any = None) -> dict:
        action = {"type": action_type}
        if dex not in (None, ""):
            action["dex"] = str(dex)
        return action

    async def fetch_balance(self, params: dict | None = None) -> dict:
        params = dict(params or {})
        raw = await self._signed_request(
            self._action_with_optional_dex("clearinghouseState", params.get("dex"))
        )
        if not isinstance(raw, dict):
            raise ValueError("HyperLink clearinghouseState response must be an object")
        margin_summary = raw.get("marginSummary")
        if not isinstance(margin_summary, dict):
            raise ValueError("HyperLink clearinghouseState missing marginSummary")
        account_value = float(margin_summary["accountValue"])
        used = float(margin_summary["totalMarginUsed"])
        free = float(raw["withdrawable"])
        if not all(math.isfinite(value) for value in (account_value, used, free)):
            raise ValueError("HyperLink clearinghouseState contains non-finite balance values")
        return {
            "info": raw,
            "USDC": {"free": free, "used": used, "total": account_value},
            "free": {"USDC": free},
            "used": {"USDC": used},
            "total": {"USDC": account_value},
        }

    async def fetch_positions(
        self, symbols: list[str] | None = None, params: dict | None = None
    ) -> list[dict]:
        params = dict(params or {})
        raw = await self._signed_request(
            self._action_with_optional_dex("clearinghouseState", params.get("dex"))
        )
        if not isinstance(raw, dict) or not isinstance(raw.get("assetPositions"), list):
            raise ValueError("HyperLink clearinghouseState missing assetPositions")
        parsed = [self._public.parse_position(row) for row in raw["assetPositions"]]
        if symbols is None:
            return parsed
        wanted = set(self._public.market_symbols(symbols))
        return [position for position in parsed if position.get("symbol") in wanted]

    @staticmethod
    def _historical_order_rows(payload: Any) -> dict[str, list[dict]]:
        by_id: dict[str, list[dict]] = {}
        if not isinstance(payload, list):
            raise ValueError("HyperLink userHistoricalOrders response must be a list")
        for item in payload:
            if not isinstance(item, dict):
                continue
            order = item.get("order") if isinstance(item.get("order"), dict) else item
            order_id = order.get("oid")
            if order_id is None:
                continue
            by_id.setdefault(str(order_id), []).append(order)
        return by_id

    @staticmethod
    def _same_open_order_identity(current: dict, historical: dict) -> bool:
        if str(current.get("oid")) != str(historical.get("oid")):
            return False
        for key in ("coin", "side"):
            if current.get(key) not in (None, "") and str(current.get(key)) != str(
                historical.get(key)
            ):
                return False
        if current.get("limitPx") not in (None, "") and historical.get("limitPx") not in (
            None,
            "",
        ):
            try:
                if float(current["limitPx"]) != float(historical["limitPx"]):
                    return False
            except (TypeError, ValueError, OverflowError):
                return False
        for key in ("cloid", "reduceOnly"):
            if current.get(key) not in (None, "") and historical.get(key) not in (
                None,
                "",
            ):
                if current.get(key) != historical.get(key):
                    return False
        return True

    async def _enrich_open_order_semantics(self, rows: list[dict]) -> list[dict]:
        missing = [
            row
            for row in rows
            if not isinstance(row.get("reduceOnly"), bool)
            or not row.get("cloid")
            or row.get("origSz") in (None, "")
        ]
        if not missing:
            return rows
        history = await self._signed_request({"type": "userHistoricalOrders"})
        history_by_id = self._historical_order_rows(history)
        semantic_keys = (
            "reduceOnly",
            "cloid",
            "origSz",
            "orderType",
            "tif",
            "isTrigger",
            "triggerCondition",
            "triggerPx",
        )
        for row in missing:
            matches = [
                candidate
                for candidate in history_by_id.get(str(row.get("oid")), [])
                if self._same_open_order_identity(row, candidate)
            ]
            if len(matches) != 1:
                raise ValueError(
                    "HyperLink open order lacks unique historical semantics for "
                    f"oid={str(row.get('oid'))[:40]}"
                )
            historical = matches[0]
            for key in semantic_keys:
                if key not in row and key in historical:
                    row[key] = historical[key]
            if (
                not isinstance(row.get("reduceOnly"), bool)
                or not row.get("cloid")
                or row.get("origSz") in (None, "")
            ):
                raise ValueError(
                    "HyperLink open order lacks reduceOnly/cloid/size semantics for "
                    f"oid={str(row.get('oid'))[:40]}"
                )
        return rows

    async def fetch_open_orders(
        self,
        symbol: str | None = None,
        since: int | None = None,
        limit: int | None = None,
        params: dict | None = None,
    ) -> list[dict]:
        params = dict(params or {})
        dex = params.get("dex")
        if symbol is not None:
            market = self._public.market(symbol)
            base_name = str(market.get("baseName") or "")
            if ":" in base_name:
                dex = base_name.split(":", 1)[0]
        raw = await self._signed_request(
            self._action_with_optional_dex("openOrders", dex)
        )
        if not isinstance(raw, list) or not all(isinstance(row, dict) for row in raw):
            raise ValueError("HyperLink openOrders response must be a list of objects")
        rows = await self._enrich_open_order_semantics([dict(row) for row in raw])
        for row in rows:
            row.setdefault("ccxtStatus", "open")
        market = self._public.market(symbol) if symbol is not None else None
        return self._public.parse_orders(rows, market, since, limit)

    async def fetch_my_trades(
        self,
        symbol: str | None = None,
        since: int | None = None,
        limit: int | None = None,
        params: dict | None = None,
    ) -> list[dict]:
        params = dict(params or {})
        action = {"type": "userFills", "aggregateByTime": False}
        if since is not None:
            action["startTime"] = max(0, int(since))
        raw = await self._signed_request(action)
        if not isinstance(raw, list):
            raise ValueError("HyperLink userFills response must be a list")
        market = self._public.market(symbol) if symbol is not None else None
        trades = self._public.parse_trades(raw, market, since, limit)
        until = params.get("until")
        if until is not None:
            trades = [
                trade
                for trade in trades
                if trade.get("timestamp") is not None
                and int(trade["timestamp"]) <= int(until)
            ]
        return trades

    async def create_order(
        self,
        symbol: str,
        type: str,
        side: str,
        amount: float,
        price: float | None = None,
        params: dict | None = None,
    ) -> dict:
        params = dict(params or {})
        client_order_id = params.get("clientOrderId") or params.get("client_id")
        if not isinstance(client_order_id, str) or not _CLOID_RE.fullmatch(client_order_id):
            raise InvalidOrder(
                "HyperLink requires clientOrderId as 0x plus exactly 32 hex characters"
            )
        if str(type).lower() == "market":
            params["timeInForce"] = "Ioc"
            params["postOnly"] = False
            params.setdefault(
                "slippage", str(self._public.options.get("defaultSlippage", 0.05))
            )
        wire = self._public.create_order_request(
            symbol,
            type,
            side,
            str(amount),
            None if price is None else str(price),
            params,
        )
        payload = await self._signed_request(
            {"type": "order", "orders": [wire], "grouping": "na"}
        )
        if not isinstance(payload, dict) or str(payload.get("status") or "").lower() != "ok":
            raise ExchangeError("HyperLink order response missing ok status")
        response = payload.get("response") if isinstance(payload, dict) else None
        if not isinstance(response, dict) or response.get("type") != "order":
            raise ExchangeError("HyperLink order response missing order type")
        data = response.get("data") if isinstance(response, dict) else None
        statuses = data.get("statuses") if isinstance(data, dict) else None
        if not isinstance(statuses, list) or len(statuses) != 1:
            raise ExchangeError("HyperLink order response missing one status")
        parsed = self._public.parse_orders(statuses, self._public.market(symbol))
        if len(parsed) != 1:
            raise ExchangeError("HyperLink order response could not be normalized")
        normalized = parsed[0]
        fallbacks = {
            "symbol": symbol,
            "type": str(type).lower(),
            "side": str(side).lower(),
            "amount": float(amount),
            "price": price,
            "clientOrderId": client_order_id,
            "reduceOnly": bool(params.get("reduceOnly")),
        }
        for key, value in fallbacks.items():
            if normalized.get(key) is None:
                normalized[key] = value
        return normalized

    async def cancel_order(
        self, order_id: str, symbol: str | None = None, params: dict | None = None
    ) -> dict:
        if symbol is None:
            raise ValueError("HyperLink cancel_order requires symbol")
        market = self._public.market(symbol)
        action = {
            "type": "cancel",
            "cancels": [
                {"a": int(market["baseId"]), "o": int(order_id)},
            ],
        }
        payload = await self._signed_request(action)
        if not isinstance(payload, dict) or str(payload.get("status") or "").lower() != "ok":
            raise ExchangeError("HyperLink cancel response missing ok status")
        response = payload.get("response") if isinstance(payload, dict) else None
        if not isinstance(response, dict) or response.get("type") != "cancel":
            raise ExchangeError("HyperLink cancel response missing cancel type")
        data = response.get("data") if isinstance(response, dict) else None
        statuses = data.get("statuses") if isinstance(data, dict) else None
        if not isinstance(statuses, list) or statuses != ["success"]:
            raise ExchangeError("HyperLink cancel response was not authoritative success")
        return {"id": str(order_id), "status": "success", "info": statuses[0]}

    async def set_margin_mode(
        self, margin_mode: str, symbol: str | None = None, params: dict | None = None
    ) -> dict:
        if symbol is None:
            raise ValueError("HyperLink set_margin_mode requires symbol")
        params = dict(params or {})
        leverage = params.get("leverage")
        if isinstance(leverage, bool):
            raise ValueError("HyperLink leverage must be an integer")
        leverage = int(leverage)
        if leverage < 1:
            raise ValueError("HyperLink leverage must be at least 1")
        margin_mode = str(margin_mode).lower()
        if margin_mode not in {"cross", "isolated"}:
            raise ValueError("HyperLink margin mode must be cross or isolated")
        market = self._public.market(symbol)
        return await self._signed_request(
            {
                "type": "updateLeverage",
                "asset": int(market["baseId"]),
                "isCross": margin_mode == "cross",
                "leverage": leverage,
            }
        )

    async def close(self) -> None:
        if self._session is not None:
            await asyncio.to_thread(self._session.close)
        await self._public.close()


class HyperlinkBot(HyperliquidBot):
    """Passivbot connector for HyperLink's Hyperliquid prime-broker layer."""

    DEFAULT_OPEN_ORDER_LIMIT = 5
    MAX_OPEN_ORDER_LIMIT = 100
    CONSERVATIVE_MAX_LEVERAGE = 5
    HIP3_ISOLATED_SUPPORTED = False

    def __init__(self, config: dict):
        super().__init__(config)
        configured_limit = self.user_info.get(
            "open_order_limit", self.DEFAULT_OPEN_ORDER_LIMIT
        )
        if isinstance(configured_limit, bool) or not isinstance(configured_limit, int):
            raise ValueError("HyperLink open_order_limit must be an integer from 5 to 100")
        if not self.DEFAULT_OPEN_ORDER_LIMIT <= configured_limit <= self.MAX_OPEN_ORDER_LIMIT:
            raise ValueError("HyperLink open_order_limit must be an integer from 5 to 100")
        self._hyperlink_open_order_limit = configured_limit

    def create_ccxt_sessions(self) -> None:
        if bool(self.user_info.get("is_vault")):
            raise ValueError("HyperLink connector does not support Hyperliquid vault accounts")
        public_client = ccxt_async.hyperliquid(
            {"enableRateLimit": True, "timeout": 60_000}
        )
        public_client.options.update(self._build_ccxt_options())
        public_client.options["defaultType"] = "swap"
        public_client.options["fetchMarkets"] = {"types": ["swap"]}
        self._apply_endpoint_override(public_client)
        self.cca = HyperlinkClient(public_client, self.user_info.get("private_key", ""))
        self.ccp = None
        self.ws_enabled = False

    async def refresh_and_log_user_abstraction_state(self) -> str:
        self._hl_user_abstraction = "hyperlink"
        self._hl_unified_enabled = False
        self.cca.options["enableUnifiedMargin"] = False
        if not getattr(self, "_hyperlink_account_mode_logged", False):
            logging.info(
                "[account] HyperLink private account state enabled; signed REST polling active"
            )
            self._hyperlink_account_mode_logged = True
        return self._hl_user_abstraction

    def _hl_state_fetch_concurrency(self) -> int:
        return 1

    def set_market_specific_settings(self) -> None:
        super().set_market_specific_settings()
        for symbol, leverage in list(self.max_leverage.items()):
            if int(leverage) > 0:
                self.max_leverage[symbol] = min(
                    int(leverage), self.CONSERVATIVE_MAX_LEVERAGE
                )

    def _limit_hyperlink_resting_orders(
        self, ideal_orders: dict[str, list[dict]]
    ) -> dict[str, list[dict]]:
        candidates = []
        ordinal = 0
        for symbol in sorted(ideal_orders):
            for order in ideal_orders[symbol]:
                execution_type = self._order_execution_type(order)
                if execution_type == "market":
                    ordinal += 1
                    continue
                priority = str(order.get("execution_priority") or "ordinary")
                candidates.append(
                    (
                        0 if priority == "risk_critical" else 1,
                        0 if bool(order.get("reduce_only")) else 1,
                        ordinal,
                        id(order),
                    )
                )
                ordinal += 1
        limit = int(self._hyperlink_open_order_limit)
        keep_ids = {item[3] for item in sorted(candidates)[:limit]}
        trimmed = {
            symbol: [
                order
                for order in orders
                if self._order_execution_type(order) == "market" or id(order) in keep_ids
            ]
            for symbol, orders in ideal_orders.items()
        }
        dropped = len(candidates) - min(len(candidates), limit)
        if dropped:
            last_logged = getattr(self, "_hyperlink_last_order_limit_log", None)
            log_key = (len(candidates), limit, dropped)
            if last_logged != log_key:
                logging.warning(
                    "[order] HyperLink resting-order cap applied | planned=%d limit=%d dropped=%d",
                    len(candidates),
                    limit,
                    dropped,
                )
                self._hyperlink_last_order_limit_log = log_key
        return trimmed

    async def calc_ideal_orders(self):
        ideal_orders = await super().calc_ideal_orders()
        return self._limit_hyperlink_resting_orders(ideal_orders)

    async def execute_order(self, order: dict) -> dict:
        try:
            return await super().execute_order(order)
        except InvalidOrder as exc:
            if "too many open orders for this account right now" not in str(exc).lower():
                raise
            current_count = sum(
                len(orders) for orders in (getattr(self, "open_orders", {}) or {}).values()
            )
            learned_limit = max(
                self.DEFAULT_OPEN_ORDER_LIMIT,
                min(int(self._hyperlink_open_order_limit), int(current_count)),
            )
            self._hyperlink_open_order_limit = learned_limit
            logging.warning(
                "[order] HyperLink rejected resting-order capacity; limiting this run to %d",
                learned_limit,
            )
            return {}
