"""What the layouts of a Dash application say of its components, and which ids a registered pivot covers."""

from __future__ import annotations

import json
import logging
from typing import Any, Dict, Iterator, List, Mapping, Optional, Set

try:
    from dash import ALL, ALLSMALLER, MATCH
except ImportError:
    ALL = ALLSMALLER = MATCH = None

__all__ = ["component_props", "id_covers", "layouts_of", "normalize_id"]

_LOGGER = logging.getLogger(__name__)


def normalize_id(value: Any) -> str:
    """Create a stable string key for string/dict Dash ids."""
    if isinstance(value, (str, int, float, bool)) or value is None:
        return str(value)
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    except TypeError:  # pragma: no cover - defensive fallback
        return repr(value)


def id_covers(own: Any, component_id: Any) -> bool:
    """True for the id that a pivot is registered under, and for one that fits its pattern, such as
    ``{"type": "pivot", "index": MATCH}``."""
    if not isinstance(own, dict) or not isinstance(component_id, dict):
        return normalize_id(own) == normalize_id(component_id)
    return own.keys() == component_id.keys() and all(
        value in (MATCH, ALL, ALLSMALLER) or normalize_id(value) == normalize_id(component_id[key])
        for key, value in own.items()
    )


def _props_of(component: Any) -> Dict[str, Any]:
    to_plotly_json = getattr(component, "to_plotly_json", None)
    if callable(to_plotly_json):
        try:
            payload = to_plotly_json()
            props = payload.get("props") if isinstance(payload, dict) else None
            if isinstance(props, dict):
                return props
        except Exception:
            return {}
    props = {}
    for name in getattr(component, "_prop_names", []) or []:
        try:
            props[name] = getattr(component, name)
        except Exception:  # nosec B112
            continue
    return props


def component_props(layout: Any, _seen: Optional[Set[int]] = None) -> Iterator[Mapping[str, Any]]:
    """The props of every component of ``layout``: a tree of Dash components, of lists and of dictionaries.

    A component is found in any prop of another, not only among its children. A function is not called.
    """
    if layout is None or callable(layout) or isinstance(layout, (str, int, float, bool)):
        return
    seen = set() if _seen is None else _seen
    if id(layout) in seen:
        return
    seen.add(id(layout))
    if isinstance(layout, (list, tuple, set)):
        nested: Any = layout
    else:
        props = layout if isinstance(layout, dict) else _props_of(layout)
        yield props
        nested = props.values()
    for value in nested:
        yield from component_props(value, seen)


def layouts_of(app: Any) -> Iterator[Any]:
    """The layouts that server code gave a Dash application: its layout, the one that it validates its callbacks
    with, and those of its pages. One that is a function is called without arguments, as for a page that opens;
    one that cannot be built so is left out."""
    layouts: List[Any] = [getattr(app, "layout", None), getattr(app, "validation_layout", None)]
    if getattr(app, "use_pages", False):
        from dash import page_registry

        layouts += [page.get("layout") for page in page_registry.values()]
    for layout in layouts:
        if callable(layout):
            try:
                layout = layout()
            except Exception:  # noqa: BLE001 - the application's own code, which may need a request or arguments
                _LOGGER.debug("A layout function of the application was not read.", exc_info=True)
                continue
        yield layout
