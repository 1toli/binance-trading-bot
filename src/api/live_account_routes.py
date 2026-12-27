"""Read-only verification for the separately configured Binance USD-M Live account."""
from fastapi import APIRouter, Depends, HTTPException

from src.api.auth import TokenData, require_scope
from src.config import settings
from src.services.binance_futures_client import binance_futures_live_client

router = APIRouter(prefix="/settings", tags=["Live account verification"])


@router.get("/live-account-check")
async def check_live_account(user: TokenData = Depends(require_scope("trading"))):
    """Verify Live credentials and account access without placing or changing orders."""
    if not settings.BINANCE_LIVE_API_KEY or not settings.BINANCE_LIVE_API_SECRET:
        return {
            "configured": False,
            "connected": False,
            "can_trade": None,
            "environment": "live",
            "read_only_check": True,
            "message": "Live API credentials are not configured.",
        }

    try:
        account = await binance_futures_live_client.get_account_info()
        return {
            "configured": True,
            "connected": True,
            "can_trade": bool(account.get("canTrade", False)),
            "environment": "live",
            "read_only_check": True,
            "total_wallet_balance": account.get("totalWalletBalance"),
            "available_balance": account.get("availableBalance"),
            "message": "Live account read-only verification succeeded. No orders were sent.",
        }
    except Exception as exc:
        from src.logger import logger
        logger.warning("Live account read-only verification failed: %s", type(exc).__name__)
        raise HTTPException(
            status_code=502,
            detail=f"Live account verification failed: {type(exc).__name__}",
        ) from None
