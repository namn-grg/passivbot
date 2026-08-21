from __future__ import annotations

from copy import deepcopy

import pytest
from ccxt.base.errors import InvalidOrder

from ccxt_contracts import get_bot_class
from exchanges.hyperlink import HyperlinkBot, HyperlinkClient


class FakeHyperliquidPublicClient:
    def __init__(self):
        self.options = {"defaultSlippage": 0.05}
        self.closed = False
        self.last_order_request = None
        self._market = {
            "symbol": "BTC/USDC:USDC",
            "baseId": 0,
            "baseName": "BTC",
        }

    def market(self, symbol):
        assert symbol == self._market["symbol"]
        return self._market

    def market_symbols(self, symbols):
        return list(symbols)

    def parse_position(self, row):
        return {
            "symbol": self._market["symbol"],
            "side": "long",
            "contracts": float(row["position"]["szi"]),
            "info": row,
        }

    def parse_orders(self, rows, market=None, since=None, limit=None):
        del market, since
        parsed = []
        for row in rows:
            resting = row.get("resting") if isinstance(row, dict) else None
            parsed.append(
                {
                    "id": str(resting["oid"] if isinstance(resting, dict) else row["oid"]),
                    "clientOrderId": row.get("cloid"),
                    "reduceOnly": row.get("reduceOnly"),
                    "info": row,
                }
            )
        return parsed if limit is None else parsed[:limit]

    def parse_trades(self, rows, market=None, since=None, limit=None):
        del market
        parsed = [
            {
                "id": str(row["tid"]),
                "timestamp": int(row["time"]),
                "info": row,
            }
            for row in rows
            if since is None or int(row["time"]) >= int(since)
        ]
        return parsed if limit is None else parsed[:limit]

    def create_order_request(self, symbol, type_, side, amount, price, params):
        self.last_order_request = {
            "symbol": symbol,
            "type": type_,
            "side": side,
            "amount": amount,
            "price": price,
            "params": deepcopy(params),
        }
        return {
            "a": 0,
            "b": side == "buy",
            "p": price,
            "s": amount,
            "r": bool(params.get("reduceOnly")),
            "t": {"limit": {"tif": params["timeInForce"]}},
            "c": params["clientOrderId"],
        }

    async def close(self):
        self.closed = True


def make_client(post_json):
    signatures = []

    def signer(action, nonce):
        signatures.append((deepcopy(action), nonce))
        return {"r": "0x1", "s": "0x2", "v": 27}

    public = FakeHyperliquidPublicClient()
    client = HyperlinkClient(
        public,
        "",
        signer=signer,
        post_json=post_json,
        request_interval_seconds=0.0,
    )
    return client, public, signatures


@pytest.mark.asyncio
async def test_signed_balance_read_has_no_public_user_field_and_uses_unique_nonce():
    envelopes = []

    def post_json(envelope):
        envelopes.append(deepcopy(envelope))
        return {
            "assetPositions": [],
            "marginSummary": {
                "accountValue": "100.0",
                "totalMarginUsed": "2.0",
            },
            "withdrawable": "98.0",
        }

    client, public, signatures = make_client(post_json)
    first = await client.fetch_balance()
    second = await client.fetch_balance()
    await client.close()

    assert first["total"]["USDC"] == 100.0
    assert second["free"]["USDC"] == 98.0
    assert [envelope["action"] for envelope in envelopes] == [
        {"type": "clearinghouseState"},
        {"type": "clearinghouseState"},
    ]
    assert "user" not in envelopes[0]["action"]
    assert envelopes[1]["nonce"] > envelopes[0]["nonce"]
    assert signatures[0][0] == {"type": "clearinghouseState"}
    assert public.closed is True


@pytest.mark.asyncio
async def test_market_order_is_signed_as_ioc_with_required_cloid():
    envelopes = []

    def post_json(envelope):
        envelopes.append(deepcopy(envelope))
        return {
            "status": "ok",
            "response": {
                "type": "order",
                "data": {"statuses": [{"resting": {"oid": 123}}]},
            },
        }

    client, public, _ = make_client(post_json)
    cloid = "0x1234567890abcdef1234567890abcdef"
    result = await client.create_order(
        "BTC/USDC:USDC",
        "market",
        "sell",
        0.01,
        50_000.0,
        {"timeInForce": "Alo", "reduceOnly": True, "clientOrderId": cloid},
    )

    assert result["id"] == "123"
    assert public.last_order_request["params"]["timeInForce"] == "Ioc"
    assert public.last_order_request["params"]["postOnly"] is False
    wire = envelopes[0]["action"]["orders"][0]
    assert wire["c"] == cloid
    assert wire["r"] is True
    assert wire["t"] == {"limit": {"tif": "Ioc"}}


@pytest.mark.asyncio
async def test_cancel_and_leverage_use_native_signed_actions():
    actions = []

    def post_json(envelope):
        action = envelope["action"]
        actions.append(deepcopy(action))
        if action["type"] == "cancel":
            return {
                "status": "ok",
                "response": {
                    "type": "cancel",
                    "data": {"statuses": ["success"]},
                },
            }
        return {"status": "ok", "response": {"type": "default"}}

    client, _, _ = make_client(post_json)
    canceled = await client.cancel_order("42", "BTC/USDC:USDC")
    leverage = await client.set_margin_mode(
        "cross", "BTC/USDC:USDC", {"leverage": 5}
    )

    assert canceled == {"id": "42", "status": "success", "info": "success"}
    assert leverage["response"]["type"] == "default"
    assert actions == [
        {"type": "cancel", "cancels": [{"a": 0, "o": 42}]},
        {"type": "updateLeverage", "asset": 0, "isCross": True, "leverage": 5},
    ]


@pytest.mark.asyncio
async def test_documented_resting_order_limit_error_maps_to_invalid_order():
    def post_json(_envelope):
        return {
            "status": "ok",
            "response": {
                "type": "order",
                "data": {
                    "statuses": [
                        {"error": "Too many open orders for this account right now"}
                    ]
                },
            },
        }

    client, _, _ = make_client(post_json)
    with pytest.raises(InvalidOrder, match="Too many open orders"):
        await client.create_order(
            "BTC/USDC:USDC",
            "limit",
            "buy",
            0.01,
            50_000.0,
            {
                "timeInForce": "Gtc",
                "reduceOnly": False,
                "clientOrderId": "0x1234567890abcdef1234567890abcdef",
            },
        )


@pytest.mark.asyncio
async def test_open_orders_enrich_missing_semantics_by_exact_order_id():
    actions = []
    cloid = "0x1234567890abcdef1234567890abcdef"

    def post_json(envelope):
        action = envelope["action"]
        actions.append(deepcopy(action))
        if action["type"] == "openOrders":
            return [
                {
                    "coin": "BTC",
                    "limitPx": "50000",
                    "oid": 7,
                    "side": "A",
                    "sz": "0.01",
                    "timestamp": 1,
                }
            ]
        assert action == {"type": "userHistoricalOrders"}
        return [
            {
                "order": {
                    "coin": "BTC",
                    "limitPx": "50000.0",
                    "oid": 7,
                    "side": "A",
                    "origSz": "0.01",
                    "reduceOnly": True,
                    "cloid": cloid,
                },
                "status": "open",
            }
        ]

    client, _, _ = make_client(post_json)
    orders = await client.fetch_open_orders()

    assert actions == [{"type": "openOrders"}, {"type": "userHistoricalOrders"}]
    assert orders[0]["reduceOnly"] is True
    assert orders[0]["clientOrderId"] == cloid


@pytest.mark.asyncio
async def test_open_orders_fail_closed_on_duplicate_historical_semantics():
    def post_json(envelope):
        if envelope["action"]["type"] == "openOrders":
            return [{"coin": "BTC", "limitPx": "1", "oid": 7, "side": "B", "sz": "1"}]
        historical = {
            "order": {
                "coin": "BTC",
                "limitPx": "1",
                "oid": 7,
                "side": "B",
                "reduceOnly": False,
                "cloid": "0x1234567890abcdef1234567890abcdef",
            }
        }
        return [historical, deepcopy(historical)]

    client, _, _ = make_client(post_json)
    with pytest.raises(ValueError, match="lacks unique historical semantics"):
        await client.fetch_open_orders()


@pytest.mark.asyncio
async def test_open_orders_fail_closed_on_conflicting_existing_cloid():
    def post_json(envelope):
        if envelope["action"]["type"] == "openOrders":
            return [
                {
                    "coin": "BTC",
                    "limitPx": "1",
                    "oid": 7,
                    "side": "B",
                    "sz": "1",
                    "cloid": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                }
            ]
        return [
            {
                "order": {
                    "coin": "BTC",
                    "limitPx": "1",
                    "oid": 7,
                    "side": "B",
                    "reduceOnly": False,
                    "cloid": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                }
            }
        ]

    client, _, _ = make_client(post_json)
    with pytest.raises(ValueError, match="lacks unique historical semantics"):
        await client.fetch_open_orders()


def test_resting_order_cap_keeps_market_and_prioritizes_risk_orders():
    bot = object.__new__(HyperlinkBot)
    bot._hyperlink_open_order_limit = 2
    market = {"type": "market", "execution_priority": "risk_critical"}
    risk_close = {
        "type": "limit",
        "execution_priority": "risk_critical",
        "reduce_only": True,
    }
    risk_entry = {
        "type": "limit",
        "execution_priority": "risk_critical",
        "reduce_only": False,
    }
    ordinary_close = {
        "type": "limit",
        "execution_priority": "ordinary",
        "reduce_only": True,
    }
    ordinary_entry = {
        "type": "limit",
        "execution_priority": "ordinary",
        "reduce_only": False,
    }

    trimmed = bot._limit_hyperlink_resting_orders(
        {
            "BTC/USDC:USDC": [ordinary_entry, market, ordinary_close],
            "ETH/USDC:USDC": [risk_entry, risk_close],
        }
    )

    kept = [order for orders in trimmed.values() for order in orders]
    assert market in kept
    assert risk_close in kept
    assert risk_entry in kept
    assert ordinary_close not in kept
    assert ordinary_entry not in kept


def test_hyperlink_connector_contract_and_public_ticker_strategy():
    assert get_bot_class("hyperlink") is HyperlinkBot
    bot = object.__new__(HyperlinkBot)
    bot.exchange = "hyperlink"
    bot.config = {"live": {}}
    assert bot._market_snapshot_ticker_strategy() == "symbols"
