"""Planned vs unplanned classification of incidents."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace

from .models import Incident, Window


def classify(incident: Incident, windows_for_site: Sequence[Window] | Mapping[str, list[Window]]) -> Incident:
    """Return the incident marked PLANNED or UNPLANNED.

    An incident is PLANNED only when one maintenance window of the same site
    fully covers it: window.start <= incident.start and incident.end <=
    window.end. A partial overlap is UNPLANNED.
    """
    if isinstance(windows_for_site, Mapping):
        windows = list(windows_for_site.get(incident.site_id, []))
    else:
        windows = list(windows_for_site)

    for window in sorted(windows, key=lambda item: (item.start, item.end, item.ticket)):
        if window.start <= incident.start and incident.end <= window.end:
            return replace(incident, classification="PLANNED", ticket=window.ticket)

    return replace(incident, classification="UNPLANNED", ticket=None)
