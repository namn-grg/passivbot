from types import SimpleNamespace

import pytest

from fill_events_manager import _build_fetcher_for_bot, HyperliquidFetcher


@pytest.mark.parametrize("exchange", ["hyperliquid", "hyperlink"])
def test_build_fetcher_hyperliquid_family(exchange):
    bot = SimpleNamespace()
    bot.exchange = exchange
    bot.cca = "dummy"
    bot.user = "u"
    bot.markets_dict = {}
    bot.coin_to_symbol = lambda x, verbose=False: x
    fetcher = _build_fetcher_for_bot(bot, symbols=["BTC"])
    assert isinstance(fetcher, HyperliquidFetcher)
