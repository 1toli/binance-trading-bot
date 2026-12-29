"""Composition roots for isolated paper and Binance Futures Demo runtimes."""
from __future__ import annotations
from dataclasses import dataclass
import os
from decimal import Decimal

from .anthropic_analyst import AnthropicMarketAnalyst
from .autonomous import AutonomousTradingLoop
from .audit import SQLiteAuditLog
from .binance_demo_execution import BinanceFuturesDemoExecution
from .binance_demo_risk_context import BinanceDemoRiskContextProvider
from .binance_market_data import BinanceUsdMFuturesMarketData
from .market_stream_hub import MarketStreamHub
from .contracts import RiskLimits
from .orchestrator import TradingOrchestrator
from .paper_execution import PaperExecutionAdapter
from .paper_risk_context import PaperRiskContextProvider
from .risk import RiskGate
from .strategy import MultiTimeframeTrendStrategy


@dataclass
class PaperRuntime:
    orchestrator: TradingOrchestrator
    market: BinanceUsdMFuturesMarketData
    audit: SQLiteAuditLog
    execution: PaperExecutionAdapter
    market_stream: MarketStreamHub

    async def close(self) -> None:
        await self.market_stream.stop()
        await self.market.close()


@dataclass
class DemoRuntime:
    """Separate demo-only runtime; its execution adapter hardcodes Binance Demo URL."""
    orchestrator: TradingOrchestrator
    market: BinanceUsdMFuturesMarketData
    audit: SQLiteAuditLog
    execution: BinanceFuturesDemoExecution
    risk_context: BinanceDemoRiskContextProvider
    automation: AutonomousTradingLoop
    market_stream: MarketStreamHub

    async def close(self) -> None:
        await self.automation.stop()
        await self.market_stream.stop()
        await self.market.close()
        await self.execution.close()


async def create_paper_runtime(*, anthropic_api_key: str,
                               risk_limits: RiskLimits,
                               starting_balance: Decimal = Decimal("10000"),
                               leverage: Decimal = Decimal("1"),
                               model: str = "claude-sonnet-4-5",
                               audit_path: str = "data/platform_v2_audit.sqlite3",
                               intervals: tuple[str, ...] = ("5m", "15m", "1h")) -> PaperRuntime:
    """Create a paper-only pipeline. No Binance order credentials are accepted."""
    market = BinanceUsdMFuturesMarketData(testnet=False)
    execution = PaperExecutionAdapter(starting_balance=starting_balance, leverage=leverage)
    market_stream = MarketStreamHub(symbols=("BTCUSDT",))
    await market_stream.start()
    context = PaperRiskContextProvider(execution=execution, leverage=leverage, trading_enabled=True)
    audit = SQLiteAuditLog(audit_path)
    await audit.initialize()
    orchestrator = TradingOrchestrator(
        market=market,
        strategy=MultiTimeframeTrendStrategy(required_intervals=intervals),
        ai=AnthropicMarketAnalyst(api_key=anthropic_api_key, model=model),
        risk_context=context,
        risk_gate=RiskGate(risk_limits),
        execution=execution,
        audit=audit,
        intervals=intervals,
    )
    return PaperRuntime(orchestrator=orchestrator, market=market,
                        audit=audit, execution=execution, market_stream=market_stream)


async def create_demo_runtime(*, anthropic_api_key: str, binance_api_key: str,
                              binance_api_secret: str, risk_limits: RiskLimits,
                              leverage: Decimal, trading_enabled: bool,
                              user_authorized: bool = False, model: str = "claude-sonnet-4-5",
                              audit_path: str = "data/platform_v2_demo_audit.sqlite3",
                              intervals: tuple[str, ...] = ("5m", "15m", "1h"),
                              symbols: tuple[str, ...] = ("BTCUSDT",),
                              proposed_notional: Decimal = Decimal("25"),
                              scan_interval_seconds: int = 60) -> DemoRuntime:
    """Create a Futures Demo-only pipeline. Mainnet URL cannot be configured here."""
    if not binance_api_key or not binance_api_secret:
        raise ValueError("Binance Futures Demo API credentials are required")
    if not trading_enabled:
        raise ValueError("Demo execution requires the server-side Demo enable switch")
    market = BinanceUsdMFuturesMarketData(testnet=False)
    execution = BinanceFuturesDemoExecution(
        api_key=binance_api_key, api_secret=binance_api_secret,
    )
    market_stream = MarketStreamHub(symbols=symbols)
    await market_stream.start()
    context = BinanceDemoRiskContextProvider(
        execution=execution, leverage=leverage,
        trading_enabled=trading_enabled, user_authorized=user_authorized,
    )
    audit = SQLiteAuditLog(audit_path)
    await audit.initialize()
    orchestrator = TradingOrchestrator(
        market=market,
        strategy=MultiTimeframeTrendStrategy(required_intervals=intervals),
        ai=AnthropicMarketAnalyst(api_key=anthropic_api_key, model=model),
        risk_context=context,
        risk_gate=RiskGate(risk_limits),
        execution=execution,
        audit=audit,
        intervals=intervals,
        protection=execution,
        stop_loss_pct=Decimal(os.getenv("V2_DEMO_STOP_LOSS_PCT", "0.01")),
        take_profit_pct=Decimal(os.getenv("V2_DEMO_TAKE_PROFIT_PCT", "0.02")),
    )
    automation = AutonomousTradingLoop(
        orchestrator=orchestrator, audit=audit, symbols=symbols,
        proposed_notional=proposed_notional,
        interval_seconds=scan_interval_seconds,
        maintenance=execution.maintain_protection,
    )
    return DemoRuntime(orchestrator=orchestrator, market=market,
                       audit=audit, execution=execution, risk_context=context,
                       automation=automation, market_stream=market_stream)
