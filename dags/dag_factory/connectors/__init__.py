"""Connector registry. Drop in a module that defines SOURCE and/or SINK and it is registered automatically.

Only modules that exist in this package can be loaded, so a source_type / sink_type value that comes from the
config database can never import arbitrary code. Importing this package needs no Airflow.
"""
import importlib
import pkgutil

from .base import Action, Endpoint, FileLocation, RouteError, Step  # noqa: F401  (re-exported)

_SUPPORT = {"base", "compose", "legacy"}


def _discover():
    sources, sinks = {}, {}
    for m in pkgutil.iter_modules(__path__):
        if m.name.startswith("_") or m.name in _SUPPORT:
            continue
        module = importlib.import_module(f"{__name__}.{m.name}")
        for attr, registry in (("SOURCE", sources), ("SINK", sinks)):
            endpoint = getattr(module, attr, None)
            if isinstance(endpoint, Endpoint):
                registry[endpoint.system] = endpoint
    return dict(sorted(sources.items())), dict(sorted(sinks.items()))


SOURCES, SINKS = _discover()


def get_source(name) -> Endpoint:
    if name not in SOURCES:
        raise RouteError(f"unknown source_type '{name}' (available: {', '.join(SOURCES)})")
    return SOURCES[name]


def get_sink(name) -> Endpoint:
    if name not in SINKS:
        raise RouteError(f"unknown sink_type '{name}' (available: {', '.join(SINKS)})")
    return SINKS[name]


def catalog() -> list[dict]:
    """Every selectable endpoint with its settings: what a UI (or sql/connector_catalog) lists."""
    return [{"system": e.system, "role": e.role, "kind": e.kind, "description": e.description,
             "required": list(e.required), "settings": e.settings}
            for registry in (SOURCES, SINKS) for e in registry.values()]
