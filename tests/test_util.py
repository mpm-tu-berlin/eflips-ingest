import io
import json
import urllib.error
from urllib.parse import parse_qs, urlparse

import pytest

from eflips.ingest.util import (
    altitude_map,
    get_altitudes_simba,
    soldner_to_latlon,
    soldner_to_pointz,
    soldner_to_pointz_many,
)
from eflips.model.util import geometry_has_z


class TestGeography:
    @pytest.fixture(autouse=True)
    def disable_altitude_lookups(self, monkeypatch) -> None:
        """Bypass network altitude lookups by enabling dummy mode."""
        monkeypatch.setenv("ELEVATION_DUMMY_MODE", "True")
        monkeypatch.delenv("SIMBA_ELEVATION_URL", raising=False)

    def test_soldner_to_pointz(self):
        wkt_str = soldner_to_pointz(16522000, 29765400)
        if geometry_has_z():
            assert wkt_str == "SRID=4326;POINTZ(13.278952671184285 52.59436500848306 9999.0)"
        else:
            assert wkt_str == "SRID=4326;POINT(13.278952671184285 52.59436500848306)"

    def test_soldner_to_latlon(self):
        lat, lon = soldner_to_latlon(16522000, 29765400)
        assert abs(lat - 52.59436500848306) < 1e-9
        assert abs(lon - 13.278952671184285) < 1e-9

    def test_soldner_to_pointz_many_looks_up_once(self, monkeypatch):
        calls = []

        def fake_get_altitudes(latlons):
            calls.append(list(latlons))
            return [float(index) for index in range(len(latlons))]

        monkeypatch.delenv("ELEVATION_DUMMY_MODE")
        monkeypatch.setattr("eflips.ingest.util.get_altitudes", fake_get_altitudes)
        xys = [(16522000, 29765400), (16600000, 29800000), (16522000, 29765400)]
        geoms = soldner_to_pointz_many(xys)

        assert set(geoms) == {(16522000, 29765400), (16600000, 29800000)}
        assert len(calls) == 1 and len(calls[0]) == 2
        if geometry_has_z():
            assert geoms[(16522000, 29765400)].endswith(" 0.0)")
            assert geoms[(16600000, 29800000)].endswith(" 1.0)")
        assert soldner_to_pointz(16522000, 29765400).startswith("SRID=4326;POINT")

    def test_altitude_map_dedupes_and_keeps_pairs(self, monkeypatch):
        calls = []

        def fake_get_altitudes(latlons):
            calls.append(list(latlons))
            return [10.0 * (index + 1) for index in range(len(latlons))]

        monkeypatch.delenv("ELEVATION_DUMMY_MODE")
        monkeypatch.setattr("eflips.ingest.util.get_altitudes", fake_get_altitudes)
        result = altitude_map([(52.5, 13.4), (48.1, 11.6), (52.5, 13.4)])
        if geometry_has_z():
            assert result == {(52.5, 13.4): 10.0, (48.1, 11.6): 20.0}
            assert calls == [[(52.5, 13.4), (48.1, 11.6)]]
        else:
            assert result == {} and calls == []

    def test_altitude_map_empty(self, monkeypatch):
        monkeypatch.delenv("ELEVATION_DUMMY_MODE")
        assert altitude_map([]) == {}


SIMBA_URL = "http://simba.test/elevation_api/token"


class FakeSimba:
    """Stands in for ``urlopen`` and answers like the django-simba elevation API."""

    def __init__(self, elevation=lambda lat, lon: lat + lon, error=lambda lat, lon: False, status=200):
        self.elevation = elevation
        self.error = error
        self.status = status
        self.urls = []

    def __call__(self, url, timeout):
        self.urls.append(url)
        if self.status != 200:
            raise urllib.error.HTTPError(url, self.status, "error", {}, None)  # type: ignore[arg-type]
        parsed = urlparse(url)
        assert parsed.path == "/elevation_api/token/api/v1/lookup/"
        results = []
        for location in parse_qs(parsed.query)["locations"][0].split("|"):
            lat, lon = (float(value) for value in location.split(","))
            result = {"latitude": lat, "longitude": lon, "elevation": self.elevation(lat, lon), "error": False}
            if self.error(lat, lon):
                result.update(elevation=0, error=True, error_text="Could not interpolate elevation")
            results.append(result)
        return io.BytesIO(json.dumps({"results": results}).encode())


@pytest.mark.skipif(not geometry_has_z(), reason="altitudes are only looked up for geometries with Z coordinates")
class TestSimbaElevation:
    @pytest.fixture(autouse=True)
    def configure(self, monkeypatch):
        monkeypatch.delenv("ELEVATION_DUMMY_MODE", raising=False)
        monkeypatch.setenv("SIMBA_ELEVATION_URL", SIMBA_URL)
        self.fallback_calls = []

        def fake_get_altitudes(latlons):
            self.fallback_calls.append(list(latlons))
            return [-1.0] * len(latlons)

        monkeypatch.setattr("eflips.ingest.util.get_altitudes", fake_get_altitudes)

    def use_simba(self, monkeypatch, simba):
        monkeypatch.setattr("eflips.ingest.util.urlopen", simba)
        return simba

    def test_all_answered_by_simba(self, monkeypatch):
        simba = self.use_simba(monkeypatch, FakeSimba())
        result = altitude_map([(52.5, 13.4), (48.1, 11.6), (52.5, 13.4)])
        assert result == {(52.5, 13.4): pytest.approx(65.9), (48.1, 11.6): pytest.approx(59.7)}
        assert len(simba.urls) == 1
        assert self.fallback_calls == []

    def test_unanswered_points_fall_back(self, monkeypatch):
        self.use_simba(
            monkeypatch,
            FakeSimba(
                elevation=lambda lat, lon: 0 if lat == 50.0 else lat,
                error=lambda lat, lon: lat == 51.0,
            ),
        )
        result = altitude_map([(49.0, 10.0), (50.0, 10.0), (51.0, 10.0), (52.0, 10.0)])
        assert result == {(49.0, 10.0): 49.0, (50.0, 10.0): -1.0, (51.0, 10.0): -1.0, (52.0, 10.0): 52.0}
        assert self.fallback_calls == [[(50.0, 10.0), (51.0, 10.0)]]

    def test_network_error_falls_back(self, monkeypatch):
        def unreachable(url, timeout):
            raise urllib.error.URLError("connection refused")

        monkeypatch.setattr("eflips.ingest.util.urlopen", unreachable)
        assert altitude_map([(52.5, 13.4), (48.1, 11.6)]) == {(52.5, 13.4): -1.0, (48.1, 11.6): -1.0}
        assert self.fallback_calls == [[(52.5, 13.4), (48.1, 11.6)]]

    def test_http_error_falls_back(self, monkeypatch):
        self.use_simba(monkeypatch, FakeSimba(status=404))
        assert altitude_map([(52.5, 13.4)]) == {(52.5, 13.4): -1.0}
        assert self.fallback_calls == [[(52.5, 13.4)]]

    def test_malformed_response_falls_back(self, monkeypatch):
        monkeypatch.setattr("eflips.ingest.util.urlopen", lambda url, timeout: io.BytesIO(b'{"results": []}'))
        assert altitude_map([(52.5, 13.4)]) == {(52.5, 13.4): -1.0}

    def test_batches_requests(self, monkeypatch):
        simba = self.use_simba(monkeypatch, FakeSimba())
        latlons = [(50.0 + index / 1000, 10.0) for index in range(450)]
        result = altitude_map(latlons)
        assert len(simba.urls) == 3
        assert [result[latlon] for latlon in latlons] == [pytest.approx(lat + lon) for lat, lon in latlons]
        assert self.fallback_calls == []

    def test_dummy_mode_skips_simba(self, monkeypatch):
        simba = self.use_simba(monkeypatch, FakeSimba())
        monkeypatch.setenv("ELEVATION_DUMMY_MODE", "True")
        altitude_map([(52.5, 13.4)])
        assert simba.urls == []
        assert self.fallback_calls == [[(52.5, 13.4)]]

    def test_unset_url_skips_simba(self, monkeypatch):
        simba = self.use_simba(monkeypatch, FakeSimba())
        monkeypatch.delenv("SIMBA_ELEVATION_URL")
        assert altitude_map([(52.5, 13.4)]) == {(52.5, 13.4): -1.0}
        assert simba.urls == []

    def test_get_altitudes_simba_needs_url(self, monkeypatch):
        monkeypatch.delenv("SIMBA_ELEVATION_URL")
        assert get_altitudes_simba([]) == []
        with pytest.raises(ValueError):
            get_altitudes_simba([(52.5, 13.4)])
