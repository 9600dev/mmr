from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from dateutil.tz import gettz
from dateutil.tz.tz import tzfile
from durations import Duration
from ib_async.contract import Contract, ContractDetails
from pandas.core.base import PandasObject
from trader.common.helpers import daily_close, daily_open, dateify, market_hours, symbol_to_contract
from trader.common.ib_compat import num
from trader.common.logging_helper import setup_logging
from trader.data.bar_quality import impossible_mask
from trader.data.store import DateRange
from trader.data.duckdb_store import (
    DuckDBDataStore, DuckDBObjectStore, _default_db_path, _say_default_db_path_used,
)
from trader.objects import BarSize
from typing import Any, cast, Dict, Generic, List, NamedTuple, Optional, Set, Tuple, TypeVar, Union, TYPE_CHECKING

import datetime as dt
import pandas as pd

if TYPE_CHECKING:
    # exchange_calendars costs ~200ms at import and this module is on the
    # `import trader.mmr_cli` path; it is only needed for the annotation.
    from exchange_calendars import ExchangeCalendar


logging = setup_logging(module_name='data')

# todo make sure all writes are monotonically ordered, as TickStore assumes this
# right now, I don't think this is the case


class PortfolioSummary(NamedTuple):
    contract: Contract
    position: float
    marketPrice: float
    marketValue: float
    averageCost: float
    unrealizedPNL: float
    realizedPNL: float
    account: str
    dailyPNL: float


def _stated_text(contract, name: str) -> str:
    """A text field of an IB contract, '' when it states none (or is not text)."""
    value = getattr(contract, name, '') if contract is not None else ''
    return value if isinstance(value, str) else ''


def _stated_strike(contract) -> float:
    """An IB contract's strike as a float, 0.0 when it states none."""
    value = getattr(contract, 'strike', None) if contract is not None else None
    if isinstance(value, bool) or value is None:
        return 0.0
    try:
        strike = float(value)
    except (TypeError, ValueError):
        return 0.0
    return strike if strike == strike and strike not in (float('inf'), float('-inf')) and strike > 0 else 0.0


@dataclass(eq=True, frozen=True)
class SecurityDefinition:
    symbol: str
    exchange: str
    conId: int
    secType: str
    primaryExchange: str
    currency: str
    tradingClass: str
    includeExpired: bool
    secIdType: str
    secId: str
    description: str
    minTick: float
    orderTypes: str
    validExchanges: str
    priceMagnifier: float
    longName: str
    category: str
    subcategory: str
    tradingHours: str
    timeZoneId: str
    liquidHours: str
    stockType: str
    minSize: float
    sizeIncrement: float
    suggestedSizeIncrement: float
    bondType: str
    couponType: str
    callable: bool
    putable: bool
    coupon: float
    convertable: bool
    maturity: str
    issueDate: str
    nextOptionDate: str
    nextOptionPartial: bool
    nextOptionType: str
    marketRuleIds: str
    company_name: str = ''
    industry: str = ''
    contractMonth: str = ''
    # Empty also covers definitions stored before this field existed.
    multiplier: str = ''
    # What names ONE contract of an option chain, as IB states it for this
    # conId: the last trade date (YYYYMMDD), the strike and the right (C / P).
    # Empty / 0.0 for an instrument that has none, and for a definition stored
    # or sent before these fields existed.
    lastTradeDateOrContractMonth: str = ''
    strike: float = 0.0
    right: str = ''

    @staticmethod
    def from_contract_details(d: ContractDetails):
        return SecurityDefinition(
            symbol=d.contract.symbol if d.contract else '',
            exchange=d.contract.exchange if d.contract else '',
            conId=d.contract.conId if d.contract else -1,
            secType=d.contract.secType if d.contract else '',
            primaryExchange=d.contract.primaryExchange if d.contract else '',
            currency=d.contract.currency if d.contract else '',
            tradingClass=d.contract.tradingClass if d.contract else '',
            includeExpired=d.contract.includeExpired if d.contract else False,
            secIdType=d.contract.secIdType if d.contract else '',
            secId=d.contract.secId if d.contract else '',
            description=d.contract.description if d.contract else '',
            # ib_async 3 reads these five as Decimal | None. A definition is
            # stored (object store: plain values only) and crosses RPC, so
            # they are floats here, with ib_async 2's default of 0 for unset.
            minTick=num(d.minTick, 0.0),
            orderTypes=d.orderTypes,
            validExchanges=d.validExchanges,
            priceMagnifier=d.priceMagnifier,
            longName=d.longName,
            category=d.category,
            subcategory=d.subcategory,
            tradingHours=d.tradingHours,
            timeZoneId=d.timeZoneId,
            liquidHours=d.liquidHours,
            stockType=d.stockType,
            minSize=num(d.minSize, 0.0),
            sizeIncrement=num(d.sizeIncrement, 0.0),
            suggestedSizeIncrement=num(d.suggestedSizeIncrement, 0.0),
            bondType=d.bondType,
            couponType=d.couponType,
            callable=d.callable,
            putable=d.putable,
            coupon=num(d.coupon, 0.0),
            convertable=d.convertible,
            maturity=d.maturity,
            issueDate=d.issueDate,
            nextOptionDate=d.nextOptionDate,
            nextOptionPartial=d.nextOptionPartial,
            nextOptionType=d.nextOptionType,
            marketRuleIds=d.marketRuleIds,
            company_name=d.longName,
            industry=d.industry,
            contractMonth=d.contractMonth,
            multiplier=d.contract.multiplier if d.contract else '',
            lastTradeDateOrContractMonth=_stated_text(d.contract, 'lastTradeDateOrContractMonth'),
            strike=_stated_strike(d.contract),
            right=_stated_text(d.contract, 'right'),
        )

    @staticmethod
    def validate_multiplier_consistency(definitions: List['SecurityDefinition']) -> None:
        """Refuse conflicting metadata before choosing a venue copy of a listing.

        Decimal comparison preserves numerical equivalence without rounding a
        large value to float. It does not establish that an individual value is
        usable for sizing; the execution arithmetic still validates that value.
        """
        seen = {}
        for definition in definitions:
            key = (definition.conId, definition.secType, definition.currency)
            raw = getattr(definition, 'multiplier', '')
            if raw is None or raw == '':
                value = ('missing', '')
            else:
                try:
                    number = Decimal(str(raw))
                except (InvalidOperation, ValueError):
                    number = None
                if number is not None and number.is_finite() and number > 0:
                    value = ('positive', number)
                else:
                    # Keep invalid values distinguishable; missing data and
                    # malformed nonempty data are not interchangeable.
                    value = ('invalid', str(raw))
            previous = seen.get(key)
            if previous is not None and previous[0] != value:
                raise ValueError(
                    f'Conflicting multipliers for conId {definition.conId} '
                    f'({definition.secType}/{definition.currency}): '
                    f'{previous[1]!r} versus {raw!r}')
            seen[key] = (value, raw)

    @staticmethod
    def to_contract(definition: Union['SecurityDefinition', Contract]) -> Contract:
        if isinstance(definition, SecurityDefinition):
            contract = Contract(secType=definition.secType, conId=definition.conId, symbol=definition.symbol,
                                currency=definition.currency, exchange=definition.exchange,
                                primaryExchange=definition.primaryExchange,
                                multiplier=definition.multiplier)
            return contract
        elif isinstance(definition, Contract):
            return definition
        else:
            raise ValueError('unable to cast type to Contract')


@dataclass(eq=True, frozen=True)
class MMRBarData():
    date: dt.datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    average: float
    bar_count: int
    bar_size: int
    what_to_show: int

    @staticmethod
    def has_schema(data_frame: pd.DataFrame) -> bool:
        for column in MMRBarData.__annotations__.keys():
            if column not in data_frame.columns:
                return False
        return True

class IBTradeConfirm(NamedTuple):
    accountId: str
    acctAlias: str
    model: str
    currency: str
    assetCategory: str
    symbol: str
    description: str
    conid: str
    securityID: str
    securityIDType: str
    cusip: str
    isin: str
    listingExchange: str
    underlyingConid: str
    underlyingSymbol: str
    underlyingSecurityID: str
    underlyingListingExchange: str
    issuer: str
    multiplier: str
    strike: str
    expiry: str
    putCall: str
    principalAdjustFactor: str
    transactionType: str
    tradeID: str
    orderID: str
    execID: str
    brokerageOrderID: str
    orderReference: str
    volatilityOrderLink: str
    clearingFirmID: str
    origTradePrice: str
    origTradeDate: str
    origTradeID: str
    orderTime: str
    dateTime: str
    reportDate: str
    settleDate: str
    tradeDate: str
    exchange: str
    buySell: str
    quantity: str
    price: str
    amount: str
    proceeds: str
    commission: str
    brokerExecutionCommission: str
    brokerClearingCommission: str
    thirdPartyExecutionCommission: str
    thirdPartyClearingCommission: str
    thirdPartyRegulatoryCommission: str
    otherCommission: str
    commissionCurrency: str
    tax: str
    code: str
    orderType: str
    levelOfDetail: str
    traderID: str
    isAPIOrder: str
    allocatedTo: str
    accruedInt: str
    rfqID: str
    serialNumber: str
    deliveryType: str
    commodityType: str
    fineness: str
    weight: str


class IBChangeInDividendAccrual(NamedTuple):
    accountId: str
    acctAlias: str
    model: str
    currency: str
    fxRateToBase: str
    assetCategory: str
    symbol: str
    description: str
    conid: str
    securityID: str
    securityIDType: str
    cusip: str
    isin: str
    listingExchange: str
    underlyingConid: str
    underlyingSymbol: str
    underlyingSecurityID: str
    underlyingListingExchange: str
    issuer: str
    multiplier: str
    strike: str
    expiry: str
    putCall: str
    principalAdjustFactor: str
    reportDate: str
    date: str
    exDate: str
    payDate: str
    quantity: str
    tax: str
    fee: str
    grossRate: str
    grossAmount: str
    netAmount: str
    code: str
    fromAcct: str
    toAcct: str


class IBInterestAccrualsCurrency(NamedTuple):
    accountId: str
    acctAlias: str
    model: str
    currency: str
    fromDate: str
    toDate: str
    startingAccrualBalance: str
    interestAccrued: str
    accrualReversal: str
    fxTranslation: str
    endingAccrualBalance: str


class IBSLBFee(NamedTuple):
    accountId: str
    acctAlias: str
    model: str
    currency: str
    fxRateToBase: str
    assetCategory: str
    symbol: str
    description: str
    conid: str
    securityID: str
    securityIDType: str
    cusip: str
    isin: str
    listingExchange: str
    underlyingConid: str
    underlyingSymbol: str
    underlyingSecurityID: str
    underlyingListingExchange: str
    issuer: str
    multiplier: str
    strike: str
    expiry: str
    putCall: str
    principalAdjustFactor: str
    valueDate: str
    startDate: str
    type: str
    exchange: str
    quantity: str
    collateralAmount: str
    feeRate: str
    fee: str
    carryCharge: str
    ticketCharge: str
    totalCharges: str
    marketFeeRate: str
    grossLendFee: str
    netLendFeeRate: str
    netLendFee: str
    code: str
    fromAcct: str
    toAcct: str


def session_fetch_window(
    date_range: DateRange,
    timezone: str,
    now: Optional[dt.datetime] = None,
) -> Tuple[dt.datetime, dt.datetime]:
    """The tz-aware ``[start, end]`` to FETCH for a range of session dates.

    ``TickData.missing()`` answers in inclusive session DATES. Handing those
    straight to a vendor reads the end date as that day's MIDNIGHT — the start
    of the last missing session rather than its end — so the newest session was
    never fetched: a one-session gap produced an empty request, and a longer one
    lost its final day. The nightly refresh therefore ran one session behind,
    every night (found 2026-11-14: Friday's bars absent after Friday night's
    run, which reported success). The IB path had the same shape and stored
    only the first hour of the last ASX session.

    Dates are widened to start-of-day .. end-of-day in the venue's timezone;
    datetimes pass through (made aware in that timezone if naive). ``end`` is
    capped at ``now`` — nothing useful is requested from the future.
    """
    from dateutil.tz import gettz
    zone = gettz(timezone) or dt.timezone.utc
    current = (now or dt.datetime.now(dt.timezone.utc)).astimezone(zone)

    def widen(value: Any, end_of_day: bool) -> dt.datetime:
        if isinstance(value, dt.datetime):
            return value.astimezone(zone) if value.tzinfo is not None else value.replace(tzinfo=zone)
        clock = dt.time(23, 59, 59) if end_of_day else dt.time(0, 0, 0)
        return dt.datetime.combine(value, clock, tzinfo=zone)

    start = widen(date_range.start, end_of_day=False)
    end = min(widen(date_range.end, end_of_day=True), current)
    return start, end


T = TypeVar('T')


class Data():
    def __init__(self,
                 duckdb_path: str,
                 library_name: str,
                 lib_type: str = '',
                 timezone: str = 'America/New_York'):
        self.duckdb_path = duckdb_path
        self.library_name = library_name
        if duckdb_path and (
            duckdb_path.endswith('.duckdb')
            or duckdb_path.startswith('/')
            or duckdb_path.startswith('~')
        ):
            db_path = duckdb_path
        else:
            db_path = _default_db_path()
            _say_default_db_path_used(type(self).__name__, duckdb_path, db_path)
        self.library = DuckDBDataStore(db_path)
        self.zone: tzfile = gettz(timezone)  # type: ignore

    def _fix_df_timezone(self, data_frame: pd.DataFrame):
        if data_frame.empty:
            return data_frame
        if data_frame.index.tz is not None:
            data_frame.index = data_frame.index.tz_convert(self.zone)  # type: ignore
        return data_frame

    def _to_symbol(self, contract: Union[Contract, SecurityDefinition, int, str]) -> str:
        if type(contract) is str:
            return contract
        elif type(contract) == int:
            return str(contract)
        elif type(contract) is Contract:
            return str(cast(Contract, contract).conId)
        elif type(contract) is SecurityDefinition:
            definition = cast(SecurityDefinition, contract)
            return str(definition.conId)
        else:
            raise ValueError('cast not supported')

    def get_date_range_from_datetime(self, day: dt.datetime):
        date_time = dateify(day)
        return DateRange(start=date_time, end=date_time + dt.timedelta(days=1))

    def read(self,
             contract: Union[Contract, SecurityDefinition, int],
             date_range: Optional[DateRange] = None) -> pd.DataFrame:
        # Construct the default fresh per call — a DateRange literal in the
        # signature freezes dt.datetime.now() at import time, so in a long-lived
        # process the upper bound would stop advancing and reads would silently
        # miss recent bars.
        if date_range is None:
            date_range = DateRange(dt.datetime(1970, 1, 1), dt.datetime.now())
        result = self.library.read(self._to_symbol(contract), start=date_range.start, end=date_range.end)
        if result.empty:
            return pd.DataFrame()
        return self._fix_df_timezone(result)

    def write(self,
              contract: Union[Contract, SecurityDefinition, int],
              data_frame: pd.DataFrame,
              exchange_calendar: Optional['ExchangeCalendar'] = None,
              now: Optional[dt.datetime] = None) -> int:
        """Persist bars, refusing any that cannot describe a real market.

        Also refuses daily-or-larger bars for a session that has not CLOSED
        (trader/data/session_guard.py): a still-forming session stored as a
        complete bar is permanent, because missing() then treats the day as
        covered. Found 2026-11-05 — AAPL's 14:30 ET partial bar (9.8M shares)
        stored as the day's bar. The calendar is ``exchange_calendar`` when
        given, else resolved from a SecurityDefinition/Contract's exchange;
        with neither the check fails closed (see session_guard). ``now`` is
        injectable for tests. Returns the number of rows actually persisted.

        This is the lowest chokepoint every writer passes through: the download
        service, the strategy runtime's history priming, and
        write_resolve_overlap. Validating here rather than at each caller is
        the same argument as the IB placement chokepoint — a path that skips
        the check should not exist.

        Structurally impossible bars are DROPPED, not raised on. One bad row in
        a 20,000-row frame must not cost a day of data, and refusing the frame
        would make ingestion fail closed in a way that starves strategies. But
        it is never silent: the count and the reason are logged, and the
        standing `mmr data audit` gate measures what is in the store
        independently.

        Found necessary on 2026-07-28: 2,580 stored 1-min bars had a "high"
        between open and close with bar_count=0, i.e. synthesised from bid/ask
        midpoints rather than trades. ORB's whole signal is the high and low of
        the opening range, so it had been reading fiction.
        """
        symbol = self._to_symbol(contract)
        if data_frame is None:
            raise ValueError('OHLCV frame must not be None')
        if data_frame.empty:
            return 0
        # Validation is part of committing data, not a best-effort diagnostic.
        # Missing columns and validator failures must leave the old data intact.
        missing = [c for c in ('open', 'high', 'low', 'close', 'volume')
                   if c not in data_frame.columns]
        if missing:
            raise ValueError(f'OHLCV frame is missing required columns: {missing}')
        bad = impossible_mask(data_frame)
        n_bad = int(bad.sum())
        if n_bad:
            rejected = cast(pd.DataFrame, data_frame[bad])
            try:
                self.library.quarantine(
                    symbol, rejected, reason='structurally impossible bar (bar_quality)')
            except Exception:
                logging.exception('could not quarantine rejected bars for %s', symbol)
            logging.warning('REFUSED %d structurally impossible bar(s) for %s; first: %s',
                            n_bad, symbol, rejected.head(1).to_dict('records'))
            data_frame = cast(pd.DataFrame, data_frame[~bad])
            if data_frame.empty:
                return 0
        data_frame = self._drop_unclosed_sessions(
            symbol, contract, data_frame, exchange_calendar, now)
        if data_frame.empty:
            return 0
        self.library.write(symbol, data_frame)
        return len(data_frame)

    def _drop_unclosed_sessions(self, symbol: str, contract, data_frame: pd.DataFrame,
                                exchange_calendar: Optional['ExchangeCalendar'],
                                now: Optional[dt.datetime]) -> pd.DataFrame:
        from trader.data.session_guard import calendar_for, unclosed_session_mask
        default_bar_size = self.library_name if self.library_name in BarSize.bar_sizes() else ''
        calendar = exchange_calendar
        if calendar is None and isinstance(contract, (SecurityDefinition, Contract)):
            calendar = calendar_for(contract)
        unclosed = unclosed_session_mask(data_frame, default_bar_size, calendar, now)
        n = int(unclosed.sum())
        if not n:
            return data_frame
        skipped = cast(pd.DataFrame, data_frame[unclosed])
        dates = [str(ts) for ts in (skipped['date'] if 'date' in skipped.columns else skipped.index)]
        if calendar is not None:
            logging.info('SKIPPED %d bar(s) for %s: session not closed yet on %s (%s)',
                         n, symbol, getattr(calendar, 'name', calendar), dates)
        else:
            logging.warning('SKIPPED %d bar(s) for %s: no exchange calendar to prove the '
                            'session closed, so a period reaching today is refused (%s)',
                            n, symbol, dates)
        return cast(pd.DataFrame, data_frame[~unclosed])

    def delete(self,
               contract: Union[Contract, SecurityDefinition, int]):
        self.library.delete(self._to_symbol(contract))

    def list_symbols(self) -> List[str]:
        return self.library.list_symbols()


class DictData(Data, Generic[T]):
    def __init__(self,
                 duckdb_path: str,
                 library_name: str):
        if not library_name:
            raise ValueError('library_name must be supplied')
        self.duckdb_path = duckdb_path
        self.library_name = library_name
        if duckdb_path and (
            duckdb_path.endswith('.duckdb')
            or duckdb_path.startswith('/')
            or duckdb_path.startswith('~')
        ):
            db_path = duckdb_path
        else:
            db_path = _default_db_path()
            _say_default_db_path_used(type(self).__name__, duckdb_path, db_path)
        self.zone: tzfile = gettz('America/New_York')  # type: ignore
        self.object_store = DuckDBObjectStore(db_path)

    def _to_symbol(self, contract: Union[Contract, SecurityDefinition, int, str]) -> str:
        if type(contract) is str:
            return contract
        elif type(contract) == int:
            return str(contract)
        elif type(contract) is Contract:
            return str(cast(Contract, contract).conId)
        elif type(contract) is SecurityDefinition:
            definition = cast(SecurityDefinition, contract)
            return str(definition.conId)
        else:
            raise ValueError('cast not supported')

    def read(self,
             contract: Union[Contract, SecurityDefinition, int],
             date_range: Optional[DateRange] = None) -> Optional[T]:
        key = self.library_name + '/' + self._to_symbol(contract)
        return self.object_store.read(key)

    def write(self, contract: Union[Contract, SecurityDefinition, int], data: T) -> None:
        logging.info('DictData writing contract {}'.format(contract))
        key = self.library_name + '/' + self._to_symbol(contract)
        self.object_store.write(key, data)

    def delete(self, contract: Union[Contract, SecurityDefinition, int]) -> None:
        logging.info('DictData deleting contract {}'.format(contract))
        key = self.library_name + '/' + self._to_symbol(contract)
        self.object_store.delete(key)

    def list_symbols(self) -> List[str]:
        prefix = self.library_name + '/'
        all_keys = self.object_store.list_symbols()
        return [k[len(prefix):] for k in all_keys if k.startswith(prefix)]


class TickData(Data):
    def __init__(self,
                 duckdb_path: str,
                 library_name: str):
        super().__init__(duckdb_path=duckdb_path,
                         library_name=library_name,
                         lib_type='')
        PandasObject.daily_open = daily_open  # type: ignore
        PandasObject.daily_close = daily_close  # type: ignore
        PandasObject.market_hours = market_hours  # type: ignore
        logging.info('initializing TickData {} {}'.format(duckdb_path, library_name))

    def get_schema(self) -> Set[str]:
        return {'date', 'open', 'high', 'low', 'close', 'volume', 'average', 'bar_count', 'bar_size'}

    def date_summary(self, contract: Union[Contract, SecurityDefinition, int]) -> Tuple[dt.datetime, dt.datetime]:
        if type(contract) is int:
            contract = Contract(conId=cast(int, contract))
        contract = cast(Contract, contract)
        try:
            min_date = dateify(self.library.min_date(symbol=self._to_symbol(contract)), timezone=self.zone)
            max_date = dateify(self.library.max_date(symbol=self._to_symbol(contract)), timezone=self.zone)
        except ValueError:
            return (dateify(dt.date(1970, 1, 1), timezone=self.zone),
                    dateify(dt.date(1970, 1, 1), timezone=self.zone))
        return (min_date, max_date)

    def summary(
        self,
        contract: Union[Contract, SecurityDefinition, int]
    ) -> Tuple[dt.datetime, dt.datetime, pd.Series, pd.Series]:
        if type(contract) is int:
            contract = Contract(conId=cast(int, contract))

        contract = cast(Contract, contract)
        try:
            min_date = self.library.min_date(symbol=self._to_symbol(contract))
            max_date = self.library.max_date(symbol=self._to_symbol(contract))
        except ValueError:
            empty_series = pd.Series(dtype='float64')
            return (dateify(dt.date(1970, 1, 1), self.zone),
                    dateify(dt.date(1970, 1, 1), self.zone),
                    empty_series, empty_series)
        min_date_range = DateRange(min_date, min_date)
        max_date_range = DateRange(max_date, max_date + dt.timedelta(days=1))

        return (dateify(min_date, self.zone),
                dateify(max_date, self.zone),
                self.read(contract, date_range=min_date_range).iloc[0],
                self.read(contract, date_range=max_date_range).iloc[-1])

    def write_resolve_overlap(
        self,
        contract: Union[Contract, SecurityDefinition, int],
        data_frame: pd.DataFrame,
        exchange_calendar: Optional['ExchangeCalendar'] = None,
    ):
        # The store atomically replaces incoming timestamp/bar-size keys.
        # Reading all existing history here created lost updates and turned a
        # ten-bar refresh into a rewrite of years of data.
        if data_frame is None:
            raise ValueError('OHLCV frame must not be None')
        if 'close' in data_frame.columns:
            data_frame = cast(pd.DataFrame, data_frame[data_frame['close'].notna()])
        return self.write(contract, data_frame, exchange_calendar=exchange_calendar)

    def read(self,
             contract: Union[Contract, SecurityDefinition, int],
             date_range: Optional[DateRange] = None) -> pd.DataFrame:
        if date_range is None:
            date_range = DateRange(dt.datetime(1970, 1, 1), dt.datetime.now())
        return self.get_data(contract, date_range=date_range)

    def get_date_range(self,
                       period: Optional[str] = None,
                       date_range: Optional[DateRange] = None) -> DateRange:
        if not period and not date_range:
            raise ValueError('period or date_range must be set')

        actual_date_range: DateRange
        if period:
            start_date = dt.datetime.now() - dt.timedelta(seconds=Duration(period).seconds)
            end_date = dt.datetime.now()
            actual_date_range = DateRange(start=start_date, end=end_date)
        elif date_range:
            actual_date_range = date_range
        else:
            raise ValueError('cannot get here')
        return actual_date_range

    # https://pandas.pydata.org/pandas-docs/stable/user_guide/timeseries.html#offset-aliases
    def get_data(self,
                 contract: Union[Contract, SecurityDefinition, int],
                 pd_offset: Optional[str] = None,
                 period: Optional[str] = None,
                 date_range: Optional[DateRange] = None) -> pd.DataFrame:
        actual_date_range: DateRange
        if period or date_range:
            actual_date_range = self.get_date_range(period, date_range)
        else:
            try:
                actual_date_range = DateRange(
                    self.library.min_date(symbol=self._to_symbol(contract)),
                    self.library.max_date(symbol=self._to_symbol(contract))
                )
            except ValueError:
                return pd.DataFrame()

        # Filter by bar_size (library_name) so that when multiple bar sizes
        # share the same DuckDB table, only the relevant rows are returned.
        bar_size_filter = self.library_name if self.library_name else None
        result = self.library.read(
            symbol=self._to_symbol(contract),
            start=actual_date_range.start,
            end=actual_date_range.end,
            bar_size=bar_size_filter,
        )
        if result.empty:
            return pd.DataFrame()

        df = self._fix_df_timezone(result)

        if pd_offset:
            return df.resample(pd_offset).last()
        else:
            return df

    def history(self,
                contract: Union[Contract, SecurityDefinition, int],
                pd_offset: Optional[str] = None,
                period: Optional[str] = None,
                date_range: Optional[DateRange] = None) -> pd.DataFrame:
        return self.get_data(contract, pd_offset, period, date_range)

    def date_exists(self,
                    contract: Union[Contract, SecurityDefinition, int],
                    date_time: dt.datetime) -> bool:
        date_range = DateRange(date_time, date_time + dt.timedelta(days=1))
        result = self.get_data(contract, date_range=date_range)
        return len(result) > 0

    # How many of the newest stored sessions are re-checked for intraday
    # completeness. Bounded so an illiquid name whose last print is routinely
    # well before the close costs a few re-fetched sessions, not a whole window.
    _COMPLETENESS_SESSIONS = 5

    def _intraday_bar_seconds(self) -> Optional[int]:
        """This library's bar length in seconds when it is 30 minutes or less,
        else ``None`` (hourly-and-up bars say too little about where a session
        stopped for the completeness rule below to mean anything)."""
        parts = str(self.library_name or '').split()
        if len(parts) != 2 or not parts[0].isdigit():
            return None
        unit = parts[1].lower()
        scale = 1 if unit.startswith('sec') else 60 if unit.startswith('min') else None
        if scale is None:
            return None
        seconds = int(parts[0]) * scale
        return seconds if 0 < seconds <= 1800 else None

    def _incomplete_sessions(self, sessions: List[dt.date], last_bar: Dict[dt.date, Any],
                             exchange_calendar: 'ExchangeCalendar') -> Set[dt.date]:
        """Recent sessions whose stored intraday bars stop well short of the close.

        Anything that writes a session while it is still trading leaves it
        truncated: strategy priming on a mid-session restart, or a download
        run before the close. The day then HAS bars, so date-level coverage
        called it present and nothing ever fetched the rest. Found 2026-11-14
        in the live store: PLTR and CAT (the symbols the strategies trade)
        ended at 14:29, 15:07 and 11:12 ET on the three days strategy_service
        had been restarted during the session, permanently.
        """
        seconds = self._intraday_bar_seconds()
        if seconds is None or not last_bar:
            return set()
        tolerance = max(dt.timedelta(minutes=30), dt.timedelta(seconds=2 * seconds))
        # US intraday series carry the post-market (to 20:00 ET; 4h after the
        # regular close on a half day too). A fetch at 15:40 or 16:30 passes
        # the regular-close test and still leaves the evening missing, so the
        # NEWEST stored session — the only one a pre-close fetch can have left
        # short without an earlier run noticing — must reach the extended
        # close. A name with no late prints simply has that one session
        # re-fetched each run.
        extended = (dt.timedelta(hours=4)
                    if getattr(exchange_calendar, 'name', '') == 'XNYS' else dt.timedelta(0))
        incomplete: Set[dt.date] = set()
        recent = [d for d in sessions if d in last_bar][-self._COMPLETENESS_SESSIONS:]
        for day in recent:
            try:
                close = pd.Timestamp(exchange_calendar.session_close(day.isoformat()))
                last = pd.Timestamp(last_bar[day])
            except Exception:
                continue
            if last.tzinfo is None:
                continue
            if close.tzinfo is None:
                close = close.tz_localize('UTC')
            if day == recent[-1] and extended:
                if last < close + extended - dt.timedelta(minutes=60):
                    incomplete.add(day)
            elif last < close - tolerance:
                incomplete.add(day)
        return incomplete

    def missing(self,
                contract: Union[Contract, SecurityDefinition, int],
                exchange_calendar: 'ExchangeCalendar',
                pd_offset: Optional[str] = None,
                period: Optional[str] = None,
                date_range: Optional[DateRange] = None) -> List[DateRange]:
        """Contiguous runs of exchange sessions with no (complete) stored data.

        Each returned DateRange holds INCLUSIVE session DATES (``dt.date``), in
        the exchange's own timezone — callers must widen ``end`` to the end of
        that day before fetching (see ``session_fetch_window``).
        """
        if not pd_offset and not period and not date_range:
            try:
                date_range = DateRange(dateify(self.library.min_date(symbol=self._to_symbol(contract))),
                                       dateify() - dt.timedelta(days=1))
            except ValueError:
                return []

        # Read from the START of the window's first day. A daily bar is keyed
        # at venue midnight, so a window that begins mid-day ("365 days before
        # now") excluded its own first session's bar from the read, called that
        # session missing, and re-requested it on every run — one wasted vendor
        # call per symbol per night, forever, since the bar was already stored.
        actual_range = self.get_date_range(period, date_range)
        calendar_tz = getattr(exchange_calendar, 'tz', None)
        read_start = actual_range.start
        if isinstance(read_start, dt.datetime):
            if read_start.tzinfo is not None and calendar_tz is not None:
                read_start = read_start.astimezone(calendar_tz)
            read_start = read_start.replace(hour=0, minute=0, second=0, microsecond=0)
        df = self.get_data(contract, pd_offset,
                           date_range=DateRange(start=read_start, end=actual_range.end))

        dates: List[dt.date] = []
        last_bar: Dict[dt.date, Any] = {}
        sessions = exchange_calendar.sessions.date
        if len(df) > 0:
            # Count only days that actually carry a (non-NaN) observation.
            # The old `df.resample('D').first().index.date` fabricated an index
            # entry for EVERY calendar day between min and max — so an interior
            # gap (a missing trading day in the middle) looked "present" and was
            # never re-fetched, silently leaving holes backtests then train on.
            if 'close' in df.columns:
                valid = df[df['close'].notna()]
            else:
                valid = df
            # Bucket bars by the EXCHANGE's calendar date, not the frame's.
            # Frames come back in America/New_York for every venue, and a
            # session is a local-date concept: an ASX daily bar is keyed at
            # Sydney midnight, which is the PREVIOUS day in New York, so every
            # ASX session looked like its predecessor and the newest one
            # looked missing on every run.
            index = valid.index
            if calendar_tz is not None and getattr(index, 'tz', None) is not None:
                index = index.tz_convert(calendar_tz)  # type: ignore
            local_dates = index.date  # type: ignore
            dates = sorted(set(local_dates))
            if len(index) > 0 and self._intraday_bar_seconds() is not None:
                last_bar = pd.Series(index, index=local_dates).groupby(level=0).max().to_dict()

        # filter
        range_start = self._as_date(actual_range.start)
        range_end = self._as_date(actual_range.end)
        sessions = [d for d in sessions if range_start <= d <= range_end]
        present = {d for d in dates if range_start <= d <= range_end}
        present -= self._incomplete_sessions(sessions, last_bar, exchange_calendar)

        ranges: List[DateRange] = []
        start_date = None
        end_date = None
        for d in sessions:
            if d not in present:
                if not start_date:
                    start_date = d
                end_date = d
            else:
                if start_date and end_date:
                    ranges.append(DateRange(start=start_date, end=end_date))
                    start_date = None
                    end_date = None
        if start_date and end_date:
            ranges.append(DateRange(start=start_date, end=end_date))

        return ranges

    @staticmethod
    def _as_date(value: Any) -> dt.date:
        return value.date() if isinstance(value, dt.datetime) else value

    def dump(self, csv_file_location: str):
        for symbol in self.library.list_symbols():
            csv_filename = csv_file_location + '/' + symbol + '.csv'
            logging.info('writing {} to {}'.format(symbol, csv_filename))
            data_frame = self.history(symbol_to_contract(symbol))
            data_frame.index.name = 'date'
            data_frame.to_csv(csv_file_location + '/' + symbol + '.csv', header=True)


#: `TickStorage._default_path_said_for` before it has said anything (a path can be None or '').
_NOTHING_SAID = object()


class TickStorage():
    def __init__(
        self,
        duckdb_path: str
    ):
        self.duckdb_path = duckdb_path
        self._default_path_said_for: object = _NOTHING_SAID

    def _store(self, *, report=False) -> DuckDBDataStore:
        if self.duckdb_path and (
            self.duckdb_path.endswith('.duckdb')
            or self.duckdb_path.startswith('/')
            or self.duckdb_path.startswith('~')
        ):
            db_path = self.duckdb_path
        else:
            db_path = _default_db_path()
            # The choice is made again at every query: said once per path this
            # store replaced, not once per query. `getattr`, because a store
            # built without __init__ has no such attribute yet.
            if getattr(self, '_default_path_said_for', _NOTHING_SAID) != self.duckdb_path:
                self._default_path_said_for = self.duckdb_path
                _say_default_db_path_used(type(self).__name__, self.duckdb_path, db_path)
        return DuckDBDataStore(db_path, report=True) if report else DuckDBDataStore(db_path)

    def series_summary(self) -> pd.DataFrame:
        """One row per stored (symbol, bar_size) series, from a single query.

        Columns: symbol, bar_size, start, end, rows, bars (see
        DuckDBDataStore.series_summary). Series whose bar_size is NULL or not a
        known BarSize are excluded — the same rule list_libraries() applies —
        but the excluded row count is LOGGED, never dropped silently.
        """
        df = self._store(report=True).series_summary()
        if df.empty:
            return df
        known = df['bar_size'].isin(BarSize.bar_sizes())
        if not bool(known.all()):
            excluded = df[~known]
            logging.warning(
                'series_summary: excluded %d series (%d rows) whose bar_size is NULL '
                'or unknown: %s', len(excluded), int(excluded['rows'].sum()),
                sorted({str(b) for b in excluded['bar_size'].tolist()}))
        return cast(pd.DataFrame, df[known]).reset_index(drop=True)

    def list_libraries(self) -> List[str]:
        # In the DuckDB world, "libraries" are just bar_size strings that have
        # been used as prefixes.  We look for symbols in the tick_data table
        # that have an associated bar_size value.
        store = self._store()
        rows = store._db.execute(
            f"SELECT DISTINCT bar_size FROM {store.TABLE_NAME} "
            f"WHERE bar_size IS NOT NULL ORDER BY bar_size",
            fetch='all',
        ) or []
        all_bar_sizes = [row[0] for row in rows]
        return [x for x in all_bar_sizes if x in BarSize.bar_sizes()]

    def list_libraries_barsize(self) -> List[BarSize]:
        return [BarSize.parse_str(x) for x in self.list_libraries()]

    def get_tickdata(self, bar_size: BarSize):
        # todo: sharding this by bar_size doesn't seem right, but
        # neither does universe_name + bar_size
        library_name = TickStorage.history_to_library_hash(bar_size)
        library = TickData(self.duckdb_path, library_name)
        return library

    def read(
        self,
        contract: Union[Contract, SecurityDefinition, int],
        date_range: Optional[DateRange] = None
    ) -> pd.DataFrame:
        if date_range is None:
            date_range = DateRange(dt.datetime(1970, 1, 1), dt.datetime.now())
        results = pd.DataFrame()

        for bar_size in self.list_libraries_barsize():
            result = self.get_tickdata(bar_size).read(contract=contract, date_range=date_range)
            results = pd.concat([results, result])
        return results

    @staticmethod
    def history_to_library_hash(bar_size: BarSize):
        return str(bar_size)
