# HyperLink

Passivbot supports core Hyperliquid perpetuals through
[HyperLink](https://docs.hyperlink.xyz/), using HyperLink's signed private API and
Hyperliquid's public market data. CCXT does not provide HyperLink private-account support.

## Setup

Create and fund a HyperLink account, then generate a trading agent in the HyperLink app. Add the
agent private key to `api-keys.json`:

```json
{
  "hyperlink_01": {
    "exchange": "hyperlink",
    "private_key": "agent_private_key",
    "open_order_limit": 5
  }
}
```

Keep `open_order_limit` at `5` unless the account's trailing 14-day raw volume currently grants a
higher tier. HyperLink grants one additional resting-order slot per $50,000 traded, up to 100.
An overstated value can cause order rejection if the volume tier later falls; Passivbot lowers its
in-memory cap after HyperLink returns the documented capacity error. Market and IOC orders do not
consume resting-order slots.

Use a separate agent key for each running process. HyperLink nonces are single-use per signer, and
the resting-order tier is shared by the whole account even when it has multiple agents.

## Connector limits

- Private account reads and writes use agent-signed `POST /exchange` requests. Public metadata,
  prices, and candles come directly from Hyperliquid.
- Private requests are serialized and paced. Private WebSocket subscriptions are not used; order
  state is polled over signed REST.
- Every order includes HyperLink's required 128-bit `cloid`. Open-order rows missing authoritative
  `reduceOnly` or `cloid` semantics are enriched by exact order ID from signed historical orders;
  missing or contradictory matches fail closed.
- Passivbot defaults to five resting orders and prioritizes risk-critical and reduce-only orders
  when trimming a larger grid. Set `open_order_limit` only to the account's verified current tier.
- Live leverage is conservatively capped at 5x because HyperLink applies lower per-asset caps than
  Hyperliquid. This avoids relying on Hyperliquid's higher public leverage metadata.
- HIP-3 live trading remains unsupported through this connector. Core perpetuals are supported.
- Hyperliquid vault configuration (`is_vault`) is not supported for HyperLink accounts.

No authenticated probe is required during installation. Starting a live bot makes authenticated
requests and may place or cancel orders.
