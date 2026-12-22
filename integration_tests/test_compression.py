"""
Test Flask Compression integration

This test module is supposed to be able to run without any database being set up or
accessible. Most of the Explorer URL handlers, however, do require database access,
since at the very least they list what products are available or count them or
that sort of thing. To work out which functions to monkey patch out to prevent that
happening, I used the following snippet of code.


    from sqlalchemy.engine import Engine
    def trap(*args, **kwargs):
      breakpoint()
    monkeypatch.setattr(Engine, "connect", trap)

"""

import pytest

from cubedash import _pages
from cubedash._model import create_app


# gzip is not included by default as a streaming algorithm.
# Flask can stream/compress static files from disk.
@pytest.mark.parametrize("algorithm", ("zstd", "deflate", "br"))
def test_flask_compression_static_files(algorithm) -> None:

    app = create_app(
        {
            "TESTING": True,
            "CUBEDASH_HIDE_PRODUCTS_BY_NAME_LIST": [],
            "CUBEDASH_SISTER_SITES": None,
            "CUBEDASH_DEFAULT_TIMEZONE": "Australia/Darwin",
            "SHOW_DATA_LOCATION": {"dea-public-data": "data.dea.ga.gov.au"},
        }
    )
    client = app.test_client()
    rv = client.get("/static/base.css", headers={"Accept-Encoding": algorithm})

    assert rv.headers["Content-Encoding"] == algorithm
    assert "Accept-Encoding" in rv.headers["Vary"]


def test_flask_compression_disable(algorithm=False) -> None:
    app = create_app(
        {
            "TESTING": True,
            "CUBEDASH_HIDE_PRODUCTS_BY_NAME_LIST": [],
            "CUBEDASH_SISTER_SITES": None,
            "CUBEDASH_DEFAULT_TIMEZONE": "Australia/Darwin",
            "SHOW_DATA_LOCATION": {"dea-public-data": "data.dea.ga.gov.au"},
            "COMPRESS_REGISTER": False,
        }
    )
    client = app.test_client()
    rv = client.get("/static/base.css", headers={"Accept-Encoding": algorithm})

    assert "Content-Encoding" not in rv.headers
    assert "Vary" not in rv.headers or "Accept-Encoding" not in rv.headers["Vary"]


@pytest.mark.parametrize("algorithm", ("gzip", "zstd", "deflate", "br"))
def test_flask_compression_stac(algorithm, monkeypatch) -> None:

    app = create_app(
        {
            "TESTING": True,
            "CUBEDASH_HIDE_PRODUCTS_BY_NAME_LIST": [],
            "CUBEDASH_SISTER_SITES": None,
            "CUBEDASH_DEFAULT_TIMEZONE": "Australia/Darwin",
            "SHOW_DATA_LOCATION": {"dea-public-data": "data.dea.ga.gov.au"},
        }
    )
    client = app.test_client()

    monkeypatch.setattr(_pages._model, "get_products_with_summaries", lambda: [])
    rv = client.get("/stac", headers={"Accept-Encoding": algorithm})

    assert rv.headers["Content-Encoding"] == algorithm
    assert "Accept-Encoding" in rv.headers["Vary"]

    if algorithm == "gzip":
        import json
        from gzip import decompress as gzip_decompress

        assert json.loads(gzip_decompress(rv.data))
