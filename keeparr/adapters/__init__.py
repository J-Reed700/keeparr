"""External service adapters — the only layer aware of vendor HTTP APIs."""

from .base import ArrAdapter, ArrClientError, HttpClient
from .clients import JellyfinClient, ProwlarrClient, QbitClient, SabnzbdClient
from .radarr import RadarrAdapter
from .sonarr import SonarrAdapter

__all__ = [
    "ArrAdapter",
    "ArrClientError",
    "HttpClient",
    "JellyfinClient",
    "ProwlarrClient",
    "QbitClient",
    "RadarrAdapter",
    "SabnzbdClient",
    "SonarrAdapter",
]
