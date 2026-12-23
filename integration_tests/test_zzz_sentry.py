"""
Tests that use Sentry.

Sentry modifies global state, run these tests last.
"""

from __future__ import annotations

from functools import partial
from typing import override

import pytest
import sentry_sdk
from sentry_sdk.integrations.flask import FlaskIntegration
from sentry_sdk.transport import Transport

from cubedash.startup_utils import create_app

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Generator

    from flask.testing import FlaskClient
    from sentry_sdk.envelope import Envelope


class NullTransport(Transport):
    @override
    def capture_envelope(self, envelope: Envelope) -> None:
        pass


@pytest.fixture()
def sentry_client(
    empty_client: FlaskClient, monkeypatch: pytest.MonkeyPatch
) -> Generator[FlaskClient]:
    monkeypatch.setenv(
        "SENTRY_DSN", "https://githash@number.sentry.opendatacube.org/123456"
    )
    monkeypatch.setattr(
        sentry_sdk, "init", partial(sentry_sdk.init, transport=NullTransport)
    )
    try:
        yield create_app(empty_client.application.config).test_client()
    finally:
        # Sentry is process-wide, so turn it off again. Its patches stay, but do nothing.
        sentry_sdk.get_client().close(timeout=0)
        sentry_sdk.get_global_scope().set_client(None)


def test_prometheus(sentry_client: FlaskClient) -> None:
    """
    Ensure Prometheus metrics endpoint exists
    """
    assert sentry_sdk.get_client().get_integration(FlaskIntegration) is not None
    resp = sentry_client.get("/metrics")
    assert b"flask_exporter_info" in resp.data
