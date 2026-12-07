"""
Some utility functions for the ingest module.
"""
import json
import logging
import os
from typing import Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import urlencode
from urllib.request import urlopen

from pyproj import Transformer

from eflips.model.util import geometry_has_z, get_altitudes
from eflips.model.util.geometry import BATCH_HTTP_TIMEOUT_SECONDS

logger = logging.getLogger(__name__)

# The transformer is initialized here, so that it is only initialized once
transformer = Transformer.from_crs("EPSG:3068", "EPSG:4326")

LatLon = Tuple[float, float]

#: The django-simba elevation API is queried with GET, so all locations are part of the URL. 200 locations of up to
#: 22 characters plus the percent-encoded separator are about 5,000 characters, below the 8 kB request line limit of
#: common reverse proxies (e.g. nginx).
SIMBA_MAX_LOCATIONS_PER_REQUEST = 200


def get_altitudes_simba(latlons: Sequence[LatLon]) -> List[Optional[float]]:
    """
    Look up altitudes for many coordinates from the elevation API of a django-simba server.

    Requires the ``SIMBA_ELEVATION_URL`` environment variable to be set to the API's base URL including the token,
    e.g. ``https://simba.example.com/elevation_api/<token>`` (the value django-simba uses as ``OPENELEVATION_URL``).
    Points are sent in batches of :data:`SIMBA_MAX_LOCATIONS_PER_REQUEST` via ``GET /api/v1/lookup/``.

    :param latlons: ``(latitude, longitude)`` pairs
    :return: one altitude per input point, in input order. ``None`` marks a point for which the server had no data. It
        covers Germany only and answers ``0`` with an error for points outside of it.
    :raises ValueError: if the URL is not configured or a response is malformed
    :raises OSError: on network failure or an HTTP error status (``urllib.error.URLError`` is a subclass)
    """
    if not latlons:
        return []
    base_url = os.getenv("SIMBA_ELEVATION_URL")
    if not base_url:
        raise ValueError("SIMBA_ELEVATION_URL not set")

    altitudes: List[Optional[float]] = []
    for start in range(0, len(latlons), SIMBA_MAX_LOCATIONS_PER_REQUEST):
        chunk = latlons[start : start + SIMBA_MAX_LOCATIONS_PER_REQUEST]
        query = urlencode({"locations": "|".join(f"{lat:.6f},{lon:.6f}" for lat, lon in chunk)})
        url = f"{base_url.rstrip('/')}/api/v1/lookup/?{query}"
        # The first request to a fresh server can take a while, as it imports the elevation model then.
        with urlopen(url, timeout=BATCH_HTTP_TIMEOUT_SECONDS) as response:
            data = json.load(response)
        results = data.get("results") if isinstance(data, dict) else None
        if not isinstance(results, list) or len(results) != len(chunk):
            raise ValueError(
                f"django-simba elevation API returned {len(results) if isinstance(results, list) else 'no'} "
                f"results for {len(chunk)} locations"
            )
        for result in results:
            elevation = result.get("elevation") if isinstance(result, dict) else None
            if (
                not isinstance(elevation, (int, float))
                or isinstance(elevation, bool)
                or result.get("error")
                or elevation == 0
            ):
                # 0 is the server's "no elevation found" value. As in eflips-model's OpenElevation lookup, a real
                # altitude of exactly 0 is looked up elsewhere instead.
                altitudes.append(None)
            else:
                altitudes.append(float(elevation))
    return altitudes


def _lookup_altitudes(latlons: List[LatLon]) -> List[float]:
    """
    Look up altitudes, asking the django-simba elevation API first if ``SIMBA_ELEVATION_URL`` is set.

    Points it cannot answer, or all points if it fails, are looked up via :func:`eflips.model.util.get_altitudes`.
    """
    if not latlons or os.environ.get("ELEVATION_DUMMY_MODE") == "True" or not os.getenv("SIMBA_ELEVATION_URL"):
        return get_altitudes(latlons)

    try:
        simba = get_altitudes_simba(latlons)
    except (ValueError, OSError) as e:
        logger.warning("django-simba elevation lookup for %d points failed (%s); falling back", len(latlons), e)
        simba = [None] * len(latlons)

    missing = [latlon for latlon, altitude in zip(latlons, simba) if altitude is None]
    fallback = iter(get_altitudes(missing) if missing else [])
    logger.info(
        "Resolved %d altitudes: %d from django-simba, %d via eflips-model",
        len(latlons),
        len(latlons) - len(missing),
        len(missing),
    )
    return [altitude if altitude is not None else next(fallback) for altitude in simba]


def altitude_map(latlons: Iterable[LatLon]) -> Dict[LatLon, float]:
    """
    Look up the altitude of many coordinates in one batch.

    This is the one place an ingester should fetch altitudes from: collect every coordinate
    first, call this once, then build geometries from the returned mapping. Google bills the
    elevation API per request (of up to 512 points), not per point.

    If ``SIMBA_ELEVATION_URL`` is set, the django-simba elevation API is asked first (see
    :func:`get_altitudes_simba`). The remaining points are looked up via
    :func:`eflips.model.util.get_altitudes` (cache, OpenElevation, Google).

    :param latlons: ``(latitude, longitude)`` pairs; duplicates are fine
    :return: ``{(latitude, longitude): altitude}`` for every distinct input pair. Empty if the
        model's geometry types carry no Z coordinate.
    """
    if not geometry_has_z():
        return {}
    unique = list(dict.fromkeys(latlons))
    return dict(zip(unique, _lookup_altitudes(unique)))


def soldner_to_latlon(x: float, y: float) -> LatLon:
    """
    Convert a Soldner coordinate (EPSG:3068) to WGS84.

    :param x: the x coordinate, in millimeters as per the BVG specification
    :param y: the y coordinate, in millimeters as per the BVG specification
    :return: ``(latitude, longitude)``
    """
    lat, lon = transformer.transform(y / 1000, x / 1000)
    return float(lat), float(lon)


def soldner_to_pointz_many(xys: Iterable[Tuple[float, float]]) -> Dict[Tuple[float, float], str]:
    """
    Convert many Soldner coordinates to PostGIS POINTZ strings with a single altitude lookup.

    :param xys: ``(x, y)`` pairs in millimeters as per the BVG specification
    :return: ``{(x, y): "SRID=4326;POINTZ(lon lat z)"}`` for every distinct input pair. If the
        model's geometry types carry no Z coordinate the values are ``POINT`` strings instead.
    """
    unique = list(dict.fromkeys(xys))
    latlons = [soldner_to_latlon(x, y) for x, y in unique]
    altitudes = altitude_map(latlons)

    geoms: Dict[Tuple[float, float], str] = {}
    for xy, (lat, lon) in zip(unique, latlons):
        if altitudes:
            geoms[xy] = f"SRID=4326;POINTZ({lon} {lat} {altitudes[(lat, lon)]})"
        else:
            geoms[xy] = f"SRID=4326;POINT({lon} {lat})"
    return geoms


def soldner_to_pointz(x: float, y: float) -> str:
    """
    Converts a single Soldner coordinate to a PostGIS POINTZ string, also setting the altitude using API lookups.

    Prefer :func:`soldner_to_pointz_many` when converting more than one point: it looks all
    altitudes up in one request.

    :param x: the x coordinate, in millimeters as per the BVG specification
    :param y: the y coordinate, in millimeters as per the BVG specification
    :return: a PostGIS POINTZ string. The altitude is calculated using the lookup methods from the
             eflips.model.util module
    """
    return soldner_to_pointz_many([(x, y)])[(x, y)]
