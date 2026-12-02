"""Compatibility exports for the shared scenario router."""

from tests.client.routing import (
    AB_ONLY_ENDPOINTS,
    COMMON_ENDPOINTS,
    KNOWN_ENDPOINTS,
    REQUIRED_FOR_LOAD,
    SCENARIOS,
    Route,
    Router,
    RoutingError,
    load_router,
    parse_targets,
)

__all__ = [
    "AB_ONLY_ENDPOINTS",
    "COMMON_ENDPOINTS",
    "KNOWN_ENDPOINTS",
    "REQUIRED_FOR_LOAD",
    "SCENARIOS",
    "Route",
    "Router",
    "RoutingError",
    "load_router",
    "parse_targets",
]
