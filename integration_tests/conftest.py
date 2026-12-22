from __future__ import annotations

import os
import time
from contextlib import contextmanager
from pathlib import Path
from textwrap import indent

import pytest
import sqlalchemy
import structlog
from click.testing import CliRunner
from structlog import DropEvent

from cubedash import _model, generate, logs
from cubedash.startup_utils import create_app
from cubedash.summary import SummaryStore
from cubedash.summary._schema import METADATA as CUBEDASH_METADATA
from cubedash.warmup import find_examples_of_all_public_urls

# Populating a database takes a while, so it's done once per module in template
# databases. Each test gets its own copy of one of them, which it can freely modify.
from .asserts import format_doc_diffs

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Generator

    from datacube import Datacube
    from flask.testing import FlaskClient

    from cubedash.testutils.database import ClonedDatabase, OdcTemplate

######################################################
# Prepare DB for integration test
#####################################################

TEST_DATA_DIR = Path(__file__).parent / "data"


@contextmanager
def _open_store(database: ClonedDatabase) -> Generator[SummaryStore]:
    """Open a store for filling a template database, without logging."""
    with database.connect() as dc, disable_logging():
        yield _create_store(dc)


def _create_store(dc: Datacube) -> SummaryStore:
    return SummaryStore.create(dc.index, grouping_time_zone="Australia/Darwin")


@pytest.fixture(scope="module")
def store_template(odc_template: OdcTemplate) -> Generator[ClonedDatabase]:
    """The ODC sample data and an empty Explorer schema."""
    with odc_template.database.clone() as database:
        with _open_store(database) as store:
            # Some CRS/storage tests use test data that is 3577
            rv = store.init(grouping_epsg_code=3577)
            assert rv is True
            _make_all_tables_unlogged(store.index, CUBEDASH_METADATA)
        yield database


@pytest.fixture(scope="module")
def extents_template(store_template: ClonedDatabase) -> Generator[ClonedDatabase]:
    """As `store_template`, with the extents of all products."""
    with store_template.clone() as database:
        with _open_store(database) as store:
            assert store.refresh_all_product_extents()
        yield database


@pytest.fixture(scope="module")
def summaries_template(extents_template: ClonedDatabase) -> Generator[ClonedDatabase]:
    """As `extents_template`, with the summaries of all products."""
    with extents_template.clone() as database:
        with _open_store(database) as store:
            for product in store.all_products():
                store.refresh(product.name)
        yield database


@pytest.fixture()
def db_template(request, odc_template: OdcTemplate) -> ClonedDatabase:
    """
    Pick the template with the content that the fixtures of the current test promise.

    The templates are requested dynamically, so that they're only built if needed.
    """
    for fixture, template in (
        ("client", "summaries_template"),
        ("unpopulated_client", "extents_template"),
        ("summary_store", "store_template"),
    ):
        if fixture in request.fixturenames:
            return request.getfixturevalue(template)
    return odc_template.database


@pytest.fixture()
def summary_store(odc_test_db: Datacube) -> SummaryStore:
    """
    A store in the test's own database.

    It's empty, unless the test also uses `unpopulated_client` or `client`.
    """
    return _create_store(odc_test_db)


@pytest.fixture(autouse=True, scope="session")
def _init_logs(pytestconfig) -> None:
    logs.init_logging(
        None,
        verbosity=pytestconfig.getoption("verbose"),
        cache_logger_on_first_use=False,
    )


@pytest.fixture()
def clirunner(env_name: str):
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
def run_generate(clirunner, summary_store: SummaryStore):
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


@pytest.fixture()
def empty_client(
    summary_store: SummaryStore, monkeypatch: pytest.MonkeyPatch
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
    return app.test_client()


@pytest.fixture()
def unpopulated_client(empty_client: FlaskClient) -> FlaskClient:
    """A client with product extents but no summaries. See `db_template`."""
    return empty_client


@contextmanager
def disable_logging():
    """
    Turn off logging within the if-block

    Used for repetitive environment setup that makes test errors too verbose.
    """
    original_processors = structlog.get_config()["processors"]

    def swallow_log(_logger, _log_method, _event_dict):
        raise DropEvent

    structlog.configure(processors=[swallow_log])
    try:
        yield
    finally:
        structlog.configure(processors=original_processors)


@pytest.fixture()
def client(unpopulated_client: FlaskClient) -> FlaskClient:
    """A client with all products summarised. See `db_template`."""
    return unpopulated_client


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


def _make_all_tables_unlogged(index, metadata: sqlalchemy.MetaData) -> None:
    """
    Set all tables in this alchemy metadata to unlogged.

    Make them faster, but data is lost on crashes. Which is a good
    trade-off for tests.
    """
    for table in reversed(metadata.sorted_tables):
        if table.name.startswith("mv_"):
            # Not supported for materialised views.
            continue
        with index._active_connection() as conn:
            conn.execute(
                sqlalchemy.text(
                    f"alter table {table.selectable.fullname} set unlogged;"  # type:ignore[attr-defined]
                )
            )
