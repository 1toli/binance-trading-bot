"""Fail-closed orchestration for one AI-assisted entry evaluation."""
from __future__ import annotations
import hashlib
from decimal import Decimal
from typing import Any
from .contracts import TradeAction
from .ports import (AIAnalysisPort, AuditPort, ExchangeExecutionPort,
                    MarketDataPort, RiskContextPort, StrategyPort)
from .risk import RiskGate

class TradingOrchestrator:
    """Coordinates analysis and entry; adapters own all external I/O.

    This service intentionally has no credential access and never sends secrets
    to the AI provider. Any upstream exception produces HOLD and is audited.
    """
    def __init__(self, *, market: MarketDataPort, strategy: StrategyPort,
                 ai: AIAnalysisPort, risk_context: RiskContextPort,
                 risk_gate: RiskGate, execution: ExchangeExecutionPort,
                 audit: AuditPort, intervals: tuple[str, ...] = ("5m", "15m", "1h"),
                 protection: Any | None = None,
                 stop_loss_pct: Decimal = Decimal("0.01"),
                 take_profit_pct: Decimal = Decimal("0.02")):
        self.market = market
        self.strategy = strategy
        self.ai = ai
        self.risk_context = risk_context
        self.risk_gate = risk_gate
        self.execution = execution
        self.audit = audit
        self.intervals = intervals
        self.protection = protection
        self.stop_loss_pct = stop_loss_pct
        self.take_profit_pct = take_profit_pct

    async def evaluate_and_execute(self, *, symbol: str, proposed_notional: Decimal) -> dict[str, Any]:
        if not symbol or not isinstance(proposed_notional, Decimal) or not proposed_notional.is_finite() or proposed_notional <= 0:
            return {"status": "rejected", "action": "HOLD", "reason": "Invalid symbol or proposed notional"}
        submission_started = False
        client_order_id = ""
        try:
            blocked_check = getattr(self.audit, "is_symbol_blocked", None)
            if callable(blocked_check) and await blocked_check(symbol):
                return {"status": "submission_unknown_reconcile_required",
                        "reason": "A previous order submission is unresolved; manual exchange reconciliation is required"}
            snapshot = await self.market.snapshot(symbol, self.intervals)
            snapshot.validate()
            if snapshot.symbol.upper() != symbol.upper():
                raise ValueError("Market snapshot symbol does not match request")
            evidence = await self.strategy.evaluate(snapshot)
            evidence.validate()
            decision = await self.ai.analyze(snapshot, evidence)
            decision.validate()
            context = await self.risk_context.build(snapshot, str(proposed_notional))
            if decision.action == TradeAction.CLOSE:
                if not (context.trading_enabled and context.user_authorized
                        and context.exchange_connected and context.account_reconciled):
                    return {"status": "rejected", "action": "CLOSE",
                            "reason": "Authorized, connected and reconciled exit path is required"}
                account = await self.execution.reconcile_account()
                if account.get("reconciled", True) is not True:
                    return {"status": "rejected", "action": "CLOSE",
                            "reason": "Account reconciliation is not confirmed"}
                if account.get("dualSidePosition", False):
                    return {"status": "rejected", "action": "CLOSE",
                            "reason": "Hedge mode is not supported by the automatic close adapter"}
                pending_close_orders = [
                    order for order in account.get("openOrders", [])
                    if order.get("symbol") == symbol.upper()
                ]
                if pending_close_orders:
                    return {"status": "close_pending_reconcile_required", "action": "CLOSE",
                            "reason": "An exchange order is still open for this symbol; reconcile before another close"}
                position = None
                if isinstance(account.get("positions"), list):
                    position = next((p for p in account["positions"]
                                     if p.get("symbol") == symbol.upper()
                                     and Decimal(str(p.get("positionAmt", "0"))) != 0), None)
                    quantity = abs(Decimal(str(position["positionAmt"]))) if position else Decimal("0")
                    position_fingerprint = str(position.get("positionAmt", "")) if position else "flat"
                else:
                    paper_positions = account.get("open_positions", {})
                    position = paper_positions.get(symbol.upper()) or paper_positions.get(symbol)
                    quantity = abs(Decimal(str(position.get("quantity", "0")))) if position else Decimal("0")
                    position_fingerprint = str(position.get("quantity", "")) if position else "flat"
                if position is None or quantity <= 0:
                    return {"status": "no_position", "action": "CLOSE",
                            "reason": "No open position exists for this symbol"}
                fingerprint = decision.input_fingerprint or snapshot.observed_at.isoformat()
                close_digest = hashlib.sha256(
                    f"{symbol}|{fingerprint}|{position_fingerprint}|CLOSE".encode()
                ).hexdigest()[:32]
                final_context = await self.risk_context.build(snapshot, str(proposed_notional))
                if not (final_context.trading_enabled and final_context.user_authorized
                        and final_context.exchange_connected and final_context.account_reconciled):
                    return {"status": "rejected", "action": "CLOSE",
                            "reason": "Exit authorization or account state changed before submission"}
                client_order_id = f"v2c_{close_digest}"
                submission_started = True
                close_order = await self.execution.close_position(
                    symbol=symbol, quantity=str(quantity),
                    reference_price=str(snapshot.mark_price),
                    client_order_id=client_order_id,
                )
                await self.audit.record("position_close_result", {
                    "symbol": symbol, "client_order_id": client_order_id,
                    "result": dict(close_order),
                })
                return {"status": "closed" if close_order.get("status") == "FILLED" else "close_submitted",
                        "action": "CLOSE", "client_order_id": client_order_id,
                        "exchange_result": dict(close_order)}
            result = self.risk_gate.evaluate(snapshot, evidence, decision, context)
            await self.audit.record("risk_evaluated", {
                "symbol": symbol, "action": result.action.value,
                "approved": result.approved, "reason": result.reason,
                "allowed_notional": str(result.allowed_notional),
                "model": decision.model, "confidence": str(decision.confidence),
            })
            if not result.approved:
                return {"status": "rejected", "action": "HOLD", "reason": result.reason}
            final_context = await self.risk_context.build(snapshot, str(proposed_notional))
            final_result = self.risk_gate.evaluate(snapshot, evidence, decision, final_context)
            if not final_result.approved:
                return {"status": "rejected", "action": "HOLD",
                        "reason": "Final pre-submit check: " + final_result.reason}
            result = final_result
            if result.action not in {TradeAction.LONG, TradeAction.SHORT}:
                return {"status": "rejected", "action": "HOLD", "reason": "Only entry actions are executable here"}
            fingerprint = decision.input_fingerprint or snapshot.observed_at.isoformat()
            digest = hashlib.sha256(f"{symbol}|{fingerprint}|{result.action.value}".encode()).hexdigest()[:32]
            client_order_id = f"v2_{digest}"
            submission_started = True  # network failures can leave exchange outcome unknown
            order = await self.execution.submit_entry(
                symbol=symbol,
                side="BUY" if result.action == TradeAction.LONG else "SELL",
                notional=str(result.allowed_notional),
                reference_price=str(snapshot.mark_price),
                client_order_id=client_order_id,
            )
            protection_result = None
            if self.protection is not None:
                executed = Decimal(str(order.get("executedQty", "0")))
                order_status = str(order.get("status", "")).upper()
                if executed > 0 or order_status == "FILLED":
                    prefix = "v2p_" + hashlib.sha256(client_order_id.encode()).hexdigest()[:20]
                    try:
                        protection_result = await self.protection.protect_position(
                            symbol=symbol, stop_loss_pct=self.stop_loss_pct,
                            take_profit_pct=self.take_profit_pct,
                            client_order_id_prefix=prefix,
                        )
                    except Exception as protection_error:
                        await self.audit.record("protection_failed", {
                            "symbol": symbol, "client_order_id_prefix": prefix,
                            "error_type": type(protection_error).__name__,
                        })
                        return {"status": "protection_failed_manual_intervention",
                                "action": result.action.value,
                                "client_order_id": client_order_id,
                                "reason": "Entry may be open but both protective orders were not verified; inspect Demo account immediately"}
                    await self.audit.record("protection_verified", {
                        "symbol": symbol, "client_order_id_prefix": prefix,
                        "verified": bool(protection_result.get("verified")),
                    })
                else:
                    await self.audit.record("submission_unknown", {
                        "symbol": symbol, "client_order_id": client_order_id,
                        "reason": "entry_fill_or_protection_not_confirmed",
                    })
                    return {"status": "entry_pending_reconcile_required",
                            "client_order_id": client_order_id,
                            "reason": "Entry fill is not confirmed and protection is not installed; reconcile exchange state before retrying"}
            await self.audit.record("entry_submission_result", {
                "symbol": symbol, "client_order_id": client_order_id,
                "result": dict(order),
            })
            return {"status": "submitted", "action": result.action.value,
                    "allowed_notional": str(result.allowed_notional),
                    "client_order_id": client_order_id, "exchange_result": dict(order),
                    "protection": protection_result}
        except Exception as exc:
            # Never leak credentials or exception payloads into client responses.
            try:
                await self.audit.record("pipeline_error", {
                    "symbol": symbol, "error_type": type(exc).__name__,
                })
            except Exception:
                pass
            if submission_started:
                try:
                    await self.audit.record("submission_unknown", {
                        "symbol": symbol, "client_order_id": client_order_id,
                        "error_type": type(exc).__name__,
                    })
                except Exception:
                    pass
                return {"status": "submission_unknown_reconcile_required",
                        "client_order_id": client_order_id,
                        "reason": "Order outcome is uncertain; reconcile exchange orders before retrying"}
            return {"status": "error", "action": "HOLD",
                    "reason": "Analysis pipeline failed; no new entry was submitted"}
