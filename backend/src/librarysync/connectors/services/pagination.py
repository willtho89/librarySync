from typing import Any


class PagedEntries(list[dict[str, Any]]):
    """Entries collected from a paginated endpoint.

    ``truncated`` is True when collection stopped at the page cap before the
    provider signalled the end of the list, so callers must not treat the
    result as the complete list (e.g. when reconciling removals).

    ``item_count`` is the provider's total count of matching items (when the
    endpoint supports it, e.g. ``/films?countItems=true``); ``None`` otherwise.
    Callers can compare ``len(entries)`` against it for a completeness check.
    """

    truncated: bool = False
    item_count: int | None = None
