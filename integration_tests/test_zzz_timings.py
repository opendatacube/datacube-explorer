"""
Tests that use the app monitoring.

The timing decorator modifies global state, run these tests last.
"""

from __future__ import annotations

from cubedash import _monitoring

TYPE_CHECKING = False
if TYPE_CHECKING:
    import pytest
    from flask.testing import FlaskClient


def test_with_timings(client: FlaskClient, monkeypatch: pytest.MonkeyPatch) -> None:
    # Force re-initialization of _monitoring for the second environment (Postgis)
    # that runs the test.
    monkeypatch.setattr(_monitoring, "_INITIALISED", False)
    _monitoring.init_app_monitoring(client.application)
    # ga_ls8c_ard_3 dataset
    rv = client.get("/dataset/e2dd2539-ae18-4edc-a0e6-ddd31848669c")
    assert "Server-Timing" in rv.headers

    count_header = [
        f
        for f in rv.headers["Server-Timing"].split(",")
        if f.startswith("odcquerycount_")
    ]
    assert count_header, (
        f"No query count server timing header found in {rv.headers['Server-Timing']}"
    )

    # Example header:
    # app;dur=1034.12,odcquery;dur=103.03;desc="ODC query time",odcquerycount_6; \
    #    desc="6 ODC queries"
    _, val = count_header[0].split(";")[0].split("_")
    assert int(val) > 0, "At least one query was run, presumably?"
