"""Custom exception hierarchy for market-scanner."""


class MarketScannerError(Exception):
    """Base exception for all market-scanner errors."""


class ConfigurationError(MarketScannerError):
    """Raised when application configuration is missing or invalid."""


class UpstoxAPIError(MarketScannerError):
    """Raised when an Upstox API request fails."""


class UpstoxAuthenticationError(UpstoxAPIError):
    """Raised when Upstox authentication or token validation fails."""


class UpstoxRateLimitError(UpstoxAPIError):
    """Raised when Upstox API rate limits are exceeded."""


class DataValidationError(MarketScannerError):
    """Raised when market or exchange data fails validation."""


class InsufficientMarketDataError(MarketScannerError):
    """Raised when available market data is insufficient for a calculation."""
