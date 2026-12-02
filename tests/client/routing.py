"""Shared routing, adapted from the received E1b implementation."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Mapping
from urllib.parse import quote

SCENARIOS = ("A", "B", "C")

# Endpoints comuns aos tres cenarios (usaveis em experimentos comparativos).
COMMON_ENDPOINTS = frozenset({
    "health", "events", "event", "purchases", "reservation", "cancel_reservation",
    "reservation_payment", "payment", "tickets", "ticket", "payment_fault",
})
# Existem so em A e B; proibidos no workload comparativo.
AB_ONLY_ENDPOINTS = frozenset({"reservations", "payments"})
KNOWN_ENDPOINTS = COMMON_ENDPOINTS | AB_ONLY_ENDPOINTS
REQUIRED_FOR_LOAD = ("purchases", "reservation", "tickets", "events", "health")


class RoutingError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class Route:
    path: str
    base_url: str
    service: str | None


class Router:
    def __init__(self, scenario: str, routes: Mapping[str, Route]):
        if scenario not in SCENARIOS:
            raise RoutingError(f"cenario invalido {scenario!r}")
        self.scenario = scenario
        self._routes = dict(routes)
        missing = [e for e in REQUIRED_FOR_LOAD if e not in self._routes]
        if missing:
            raise RoutingError(f"rotas obrigatorias ausentes em {scenario}: {missing}")
        if scenario == "C":
            leaked = sorted(AB_ONLY_ENDPOINTS & set(self._routes))
            if leaked:
                raise RoutingError(f"C nao possui endpoints A/B-only: {leaked}")

    # ---- resolucao -------------------------------------------------------
    def route(self, endpoint: str) -> Route:
        if endpoint not in KNOWN_ENDPOINTS:
            raise RoutingError(f"endpoint desconhecido {endpoint!r}")
        if endpoint not in self._routes:
            raise RoutingError(f"endpoint {endpoint!r} inexistente no cenario {self.scenario}")
        return self._routes[endpoint]

    def url(self, endpoint: str, **params: str) -> str:
        """URL completa; parametros de caminho sao validados e codificados."""
        route = self.route(endpoint)
        safe = {k: quote(str(v), safe="") for k, v in params.items()}
        try:
            path = route.path.format(**safe)
        except KeyError as exc:
            raise RoutingError(f"parametro ausente {exc} para {endpoint!r}") from exc
        if "{" in path or "}" in path:
            raise RoutingError(f"rota {endpoint!r} com parametro nao resolvido: {path}")
        return route.base_url.rstrip("/") + path

    def comparative_url(self, endpoint: str, **params: str) -> str:
        """Igual a url(), mas recusa endpoints exclusivos de A/B (workload comparativo)."""
        if endpoint in AB_ONLY_ENDPOINTS:
            raise RoutingError(f"{endpoint!r} e A/B-only e nao pode compor o workload comparativo")
        return self.url(endpoint, **params)

    def service_urls(self) -> dict[str, str]:
        """base_url unica por servico (A/B: um servico 'app')."""
        out: dict[str, str] = {}
        for route in self._routes.values():
            out[route.service or "app"] = route.base_url
        return out

    def health_urls(self) -> dict[str, str]:
        """Um health por servico: tres em C, um em A/B (Testes v0.4 secao 4.1)."""
        if self.scenario != "C":
            return {"app": self.url("health")}
        return {name: base.rstrip("/") + self._routes["health"].path for name, base in self.service_urls().items()}

    def with_service_urls(self, overrides: Mapping[str, str]) -> Router:
        expected = set(self.service_urls())
        if set(overrides) != expected:
            raise RoutingError(f"Expected complete URL override for {sorted(expected)}")
        from urllib.parse import urlsplit
        for value in overrides.values():
            parsed = urlsplit(value)
            if (parsed.scheme not in ("http", "https") or not parsed.hostname
                    or parsed.username or parsed.password or parsed.query or parsed.fragment
                    or parsed.path not in ("", "/")):
                raise RoutingError(f"Invalid service base URL: {value!r}")
        return Router(self.scenario, {
            name: Route(route.path, overrides[route.service or "app"], route.service)
            for name, route in self._routes.items()
        })

    def base_urls_hosts(self) -> list[str]:
        return sorted(set(self.service_urls().values()))


def _norm_route(name: str, value, scenario: str, base_url, services) -> Route:
    if isinstance(value, str):
        if not base_url:
            raise RoutingError(f"{scenario}.{name}: rota plana exige base_url")
        return Route(value, base_url, None)
    if isinstance(value, Mapping):
        path = value.get("path")
        service = value.get("service")
        if not isinstance(path, str) or not path.startswith("/"):
            raise RoutingError(f"{scenario}.{name}: path invalido")
        if service is None:
            if not base_url:
                raise RoutingError(f"{scenario}.{name}: sem service e sem base_url")
            return Route(path, base_url, None)
        if not services or service not in services:
            raise RoutingError(f"{scenario}.{name}: servico {service!r} nao declarado")
        return Route(path, services[service], service)
    raise RoutingError(f"{scenario}.{name}: formato de rota invalido")


def parse_targets(data: Mapping, scenario: str) -> Router:
    if scenario not in data:
        raise RoutingError(f"cenario {scenario!r} ausente em targets")
    cfg = data[scenario]
    routes = cfg.get("routes")
    if not isinstance(routes, Mapping) or not routes:
        raise RoutingError(f"{scenario}: 'routes' ausente")
    base_url = cfg.get("base_url")
    services = cfg.get("services")
    if base_url is None and services is None:
        raise RoutingError(f"{scenario}: exige base_url ou services")
    for url in [base_url, *(services or {}).values()]:
        if url is not None and not str(url).startswith(("http://", "https://")):
            raise RoutingError(f"{scenario}: URL invalida {url!r}")
    parsed = {name: _norm_route(name, v, scenario, base_url, services) for name, v in routes.items()}
    expected = COMMON_ENDPOINTS | (AB_ONLY_ENDPOINTS if scenario in ("A", "B") else frozenset())
    if set(parsed) != expected:
        raise RoutingError(f"Unexpected route set for {scenario}: {set(parsed) ^ expected}")
    if scenario == "C":
        expected_services = {"payment": {"payment", "reservation_payment", "payment_fault"},
                             "ticket": {"ticket", "tickets"}}
        for name, route in parsed.items():
            expected_service = next((s for s, names in expected_services.items() if name in names), "reservation")
            if route.service != expected_service:
                raise RoutingError(f"Wrong service for {name}: {route.service}")
        if set(services or {}) != {"reservation", "payment", "ticket"}:
            raise RoutingError("C requires exactly three services")
    return Router(scenario, parsed)


def load_router(path: Path, scenario: str) -> Router:
    import yaml

    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, Mapping):
        raise RoutingError(f"{path}: formato invalido")
    return parse_targets(data, scenario)
