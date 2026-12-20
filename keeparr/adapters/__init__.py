"""External service adapters — the only layer aware of vendor HTTP APIs."""

from .base import (
    ArrAdapter,
    ArrClientError,
    CommandCountOracle,
    DownloadQueueOracle,
    HttpClient,
    IndexerOracle,
    TorrentCountOracle,
    TorrentOracle,
    WatchOracle,
)
from .clients import JellyfinClient, ProwlarrClient, QbitClient, SabnzbdClient
from .radarr import RadarrAdapter
from .sonarr import SonarrAdapter

__all__ = [
    "ArrAdapter",
    "ArrClientError",
    "CommandCountOracle",
    "DownloadQueueOracle",
    "HttpClient",
    "IndexerOracle",
    "JellyfinClient",
    "ProwlarrClient",
    "QbitClient",
    "RadarrAdapter",
    "SabnzbdClient",
    "SonarrAdapter",
    "TorrentCountOracle",
    "TorrentOracle",
    "WatchOracle",
]
