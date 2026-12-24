from __future__ import annotations

import os
import time
from pathlib import Path
from textwrap import indent

import pytest
from click.testing import CliRunner
from jinja2 import FileSystemBytecodeCache

from cubedash import _model, generate, logs
from cubedash.startup_utils import create_app
from cubedash.testutils.database import create_store, disable_logging
from cubedash.warmup import find_examples_of_all_public_urls

from .asserts import format_doc_diffs

TYPE_CHECKING = False
if TYPE_CHECKING:
    from datacube import Datacube
    from flask.testing import FlaskClient

    from cubedash.summary import SummaryStore

######################################################
# Prepare DB for integration test
#####################################################

TEST_DATA_DIR = Path(__file__).parent / "data"


@pytest.fixture()
def summary_store(odc_test_db: Datacube) -> SummaryStore:
    """
    A store in the test's own database.

    It's empty, unless the test also uses `unpopulated_client` or `client`.
    """
    return create_store(odc_test_db.index)


@pytest.fixture(autouse=True, scope="session")
def _init_logs(pytestconfig) -> None:
    logs.init_logging(
        None,
        verbosity=pytestconfig.getoption("verbose"),
        cache_logger_on_first_use=False,
    )


@pytest.fixture()
def clirunner(env_name: str, odc_test_db: Datacube):
    """Run a command in the current ODC environment, on the test's own database."""

    def _run_cli(cli_method, opts, catch_exceptions=False, expect_success=True):
        runner = CliRunner()
        opts += ("--env", env_name)
        result = runner.invoke(cli_method, opts, catch_exceptions=catch_exceptions)
        if expect_success:
            assert result.exit_code == 0, (
                f"Error for {opts}. Out:\n{indent(result.output, ' ' * 4)}"
            )
        return result

    return _run_cli


@pytest.fixture()
def run_generate(clirunner):
    def do(
        *args,
        expect_success=True,
        multi_processed=False,
        grouping_time_zone="Australia/Darwin",
    ):
        args = args or ("--all",)
        if not multi_processed:
            args = ("-j", "1", *tuple(args))
        args = ("-tz", grouping_time_zone, *tuple(args))
        return clirunner(generate.cli, args, expect_success=expect_success)

    return do


@pytest.fixture()
def all_urls(summary_store: SummaryStore):
    """A list of public URLs to try on the current Explorer instance"""
    return list(find_examples_of_all_public_urls(summary_store.index))


@pytest.fixture(scope="session")
def jinja_cache(tmp_path_factory) -> FileSystemBytecodeCache:
    """Jinja cache to compile templates once."""
    return FileSystemBytecodeCache(str(tmp_path_factory.mktemp("jinja")))


@pytest.fixture()
def empty_client(
    summary_store: SummaryStore,
    monkeypatch: pytest.MonkeyPatch,
    jinja_cache: FileSystemBytecodeCache,
) -> FlaskClient:
    monkeypatch.setattr(_model, "STORE", summary_store)
    app = create_app(
        {
            "TESTING": True,
            "CUBEDASH_HIDE_PRODUCTS_BY_NAME_LIST": [],
            "CUBEDASH_SISTER_SITES": None,
            "CUBEDASH_DEFAULT_TIMEZONE": "Australia/Darwin",
            "SHOW_DATA_LOCATION": {"dea-public-data": "data.dea.ga.gov.au"},
        }
    )
    app.jinja_env.bytecode_cache = jinja_cache
    return app.test_client()


@pytest.fixture()
def unpopulated_client(
    empty_client: FlaskClient, summary_store: SummaryStore
) -> FlaskClient:
    """A client with product extents but no summaries."""
    with disable_logging():
        refreshed = summary_store.refresh_all_product_extents()
    assert refreshed
    return empty_client


@pytest.fixture()
def client(empty_client: FlaskClient) -> FlaskClient:
    """
    A client with all products summarised.

    The summaries come from the template database, see `odc_test_db`.
    """
    return empty_client


@pytest.fixture()
def fix_utc_timezone():
    """Set the timezone to UTC."""
    original_tz = os.environ.get("TZ")
    os.environ["TZ"] = "UTC"

    # tzset isn't available in Windows
    if hasattr(time, "tzset"):
        time.tzset()

    yield

    if original_tz is None:
        os.environ.pop("TZ", None)
    else:
        os.environ["TZ"] = original_tz
    if hasattr(time, "tzset"):
        time.tzset()


def pytest_assertrepr_compare(
    config: pytest.Config, op: str, left: dict, right: dict
) -> list[str] | None:
    """Custom pytest error messages for large documents.

    The default pytest dict==dict error messages are unreadable for
    nested document-like dicts. (Such as our json and yaml docs!)

    We just want to know which fields differ.
    """

    def is_a_doc(o: object) -> bool:
        """
        Is it a dict that's not printable on one line?
        """
        return isinstance(o, dict) and len(repr(o)) > 79

    if (is_a_doc(left) or is_a_doc(right)) and op == "==":
        return format_doc_diffs(left, right)
    return None
