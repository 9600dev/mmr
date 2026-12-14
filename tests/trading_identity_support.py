"""What a trader states about itself, for the SDK stand-ins of the executor's tests.

No tests live here.

Since owner decision 14a (BUG-86) the executor asks the trader which account and mode an
opening would be placed under - ``MMR.trading_identity()``, trader_service's
``get_trading_identity`` - and opens under paper rules only when its own mode is paper AND
the trader states mode ``paper`` on a paper account. A stand-in that states nothing is a
trader whose identity cannot be read, and every open through it is refused: that is the
rule, not a gap in the stand-in. So a stand-in through which a test drives an OPEN states
an identity, and it states this one - ONE constant, so that "the trader of the tests is a
paper trader" is said in one place:

    class FakeSDK:
        trading_identity = staticmethod(paper_identity)

    sdk = MagicMock(); sdk.trading_identity = paper_identity

A test about the rule itself states something else (``LIVE_IDENTITY``, None, a damaged
answer): tests/test_executor_trading_identity.py.

The account ids are made up: nobody's account.
"""

PAPER_IDENTITY = {'account': 'DUM000001', 'paper_account': True, 'mode': 'paper',
                  'boot_id': 'boot-of-the-stand-in-trader'}
LIVE_IDENTITY = {'account': 'U11111111', 'paper_account': False, 'mode': 'live',
                 'boot_id': 'boot-of-the-stand-in-trader'}


def paper_identity(*_args, **_kwargs) -> dict:
    """A paper trader's answer: mode paper on a paper account. A new dict every call."""
    return dict(PAPER_IDENTITY)


def live_identity(*_args, **_kwargs) -> dict:
    """A live trader's answer: mode live on an account that is not a paper account."""
    return dict(LIVE_IDENTITY)
