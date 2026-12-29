from __future__ import annotations

import configparser
import os
import time
import uuid
from collections import Counter, defaultdict
from contextlib import contextmanager
from functools import cache
from pathlib import Path

# There is a docker directory in the root, skip sorting that import until
# this repository uses a src layout.
import docker  # isort: skip

import pytest
import structlog
from datacube import Datacube
from datacube.cfg import ODCConfig, psql_url_from_config
from datacube.index import index_connect
from datacube.index.abstract import DatasetTuple
from datacube.index.hl import Doc2Dataset
from datacube.model import MetadataType
from datacube.model.utils import flatten_datasets
from datacube.utils import read_documents
from datacube.utils.documents import InvalidDocException, UnknownMetadataType
from sqlalchemy import Engine, create_engine, make_url, text
from sqlalchemy.exc import OperationalError
from structlog import DropEvent

from cubedash.summary import SummaryStore

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Generator
    from typing import Any
    from uuid import UUID

    from datacube.index import Index

GET_DB_FROM_ENV = "get-the-db-from-the-environment-variable"
ENV_NAMES = ["default", "postgis"]
# Key of the advisory lock held while running `init_db()`.
INIT_DB_LOCK_KEY = 0x0DC1


@pytest.fixture(scope="session")
def postgresql_server():
    """
    Provide a temporary PostgreSQL server for the test session using Docker.

    If already running inside Docker, and there's an ODC database configured with
    environment variables, do nothing.

    :return: ODC style dictionary configuration required to connect to the server
    """

    # If we're running inside docker already, don't attempt to start a container!
    # Hopefully we're using the `with-test-db` script and can use *that* database.
    # I think this may be copypasta from odc-tools
    if "CUBEDASH_BYPASS_DOCKER" in os.environ or (
        (Path("/.dockerenv").exists() or Path("/run/.containerenv").exists())
        and ("ODC_DEFAULT_DB_URL" in os.environ or "ODC_POSTGIS_DB_URL" in os.environ)
    ):
        yield GET_DB_FROM_ENV
    else:
        client = docker.from_env()
        container = client.containers.run(
            "postgis/postgis:18-3.6",
            # Same as in docker-compose.yml: trade durability for speed.
            command="-c fsync=off -c full_page_writes=off -c synchronous_commit=off"
            " -c shared_preload_libraries=postgis-3",
            tmpfs={"/var/lib/postgresql": ""},
            auto_remove=True,
            remove=True,
            detach=True,
            environment={
                "POSTGRES_PASSWORD": "badpassword",
                "POSTGRES_USER": "explorer_test",
            },
            ports={"5432/tcp": None},
        )
        try:
            while not container.attrs["NetworkSettings"]["Ports"]:
                time.sleep(1)
                container.reload()
            host_port = container.attrs["NetworkSettings"]["Ports"]["5432/tcp"][0][
                "HostPort"
            ]
            # From the documentation for the postgres docker image. The value of POSTGRES_USER
            # is used for both the user and the default database.
            yield {
                "db_hostname": "127.0.0.1",
                "db_username": "explorer_test",
                "db_port": host_port,
                "db_database": "explorer_test",
                "db_password": "badpassword",
                "index_driver": "default",
            }
        finally:
            container.remove(v=True, force=True)


@pytest.fixture(scope="session")
def odc_db(postgresql_server, tmp_path_factory) -> Generator[None]:
    """Configure the ODC environments to use the PostgreSQL server."""
    if postgresql_server == GET_DB_FROM_ENV:
        yield
        return

    temp_datacube_config_file = tmp_path_factory.mktemp("odc") / "test_datacube.conf"
    config = configparser.ConfigParser()
    config["default"] = postgresql_server
    config["postgis"] = {**postgresql_server, "index_driver": "postgis"}
    with open(temp_datacube_config_file, "w", encoding="utf8") as fout:
        config.write(fout)
    # The monkeypatch fixture is function scoped, so can't be used here.
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("ODC_CONFIG_PATH", str(temp_datacube_config_file.absolute()))
        engine = _server_engine("default")
        deadline = time.monotonic() + 60
        while True:
            try:
                engine.connect().close()
                break
            except OperationalError as e:
                error = e.orig
            if time.monotonic() > deadline:
                pytest.fail(
                    f"Database at {engine.url.host}:{engine.url.port} did not"
                    f" accept a connection within 60 seconds: {error}",
                    pytrace=False,
                )
            print("Waiting for PostgreSQL to become available")
            time.sleep(1)
        yield


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    if "PYTEST_XDIST_WORKER" not in os.environ:
        return
    # Use one worker per (ODC environment, test module) since database setup is slow.
    groups: defaultdict[tuple[str, object], list[pytest.Item]] = defaultdict(list)
    for item in items:
        if isinstance(item, pytest.Function) and "env_name" in item.fixturenames:
            groups[item.path.stem, item.callspec.params["env_name"]].append(item)
    for (module, env), tests in groups.items():
        # The slowest modules are worth setting up several times.
        parts = 3 if module in ("test_stac", "test_summarise_data") else 1
        for i, item in enumerate(tests):
            part = i * parts // len(tests)
            item.add_marker(pytest.mark.xdist_group(f"{module}-{env}-{part}"))


@pytest.fixture(scope="module", params=ENV_NAMES)
def env_name(request) -> str:
    return request.param


@pytest.fixture(scope="session")
def empty_odc_databases(odc_db, request) -> dict[str, str]:
    """
    Databases initialised by ODC and Explorer, without any data, keyed by ODC
    environment name.

    The template databases of each test module are copied from these, as ODC's
    postgres driver can only run `init_db()` once per process: it remembers the
    dynamic indexes it created, and fails trying to create them again in a new
    database.
    """
    databases = {}
    with pytest.MonkeyPatch.context() as mp:
        for env_name in ENV_NAMES:
            databases[env_name], dc = _copy_database(request, mp, env_name, "template1")
            with dc:
                # init_db() creates and grants roles, which are global to the server,
                # so concurrent xdist workers race. Closing the connection releases
                # the lock, but only when it's detached from the engine's pool.
                with _server_engine(env_name).connect() as conn:
                    if "PYTEST_XDIST_WORKER" in os.environ:
                        conn.detach()
                        conn.execute(
                            text("SELECT pg_advisory_lock(:key)"),
                            {"key": INIT_DB_LOCK_KEY},
                        )
                    dc.index.init_db()
                # Some CRS/storage tests use test data that is 3577
                created = create_store(dc.index).init(grouping_epsg_code=3577)
                assert created
    return databases


@pytest.fixture(scope="module")
def template_databases(
    empty_odc_databases: dict[str, str], env_name: str, request
) -> tuple[str, str | None, Counter[str]]:
    """
    Populating a database is slow, so it's done once per test module and ODC
    environment, in two template databases. Each test gets its own copy of one of
    them (see `odc_test_db`), which it can freely modify.

    :return: The names of the template with the sample data (see `auto_odc_db`) and
        an empty Explorer schema, and of the template that also has all products
        summarised (only built if a test in the module uses `client`); and the
        count of sample datasets loaded, per product.
    """
    with pytest.MonkeyPatch.context() as mp, disable_logging():
        template = empty_odc_databases[env_name]
        sample_data_db, dc = _copy_database(request, mp, env_name, template)
        with dc:
            dataset_count = _load_sample_data(dc, request)

        summarised_db = None
        module_items = [i for i in request.session.items if i.path == request.path]
        if any(_uses_client(item) for item in module_items):
            summarised_db, dc = _copy_database(request, mp, env_name, sample_data_db)
            with dc:
                store = create_store(dc.index)
                refreshed = store.refresh_all_product_extents()
                assert refreshed
                for product in store.all_products():
                    store.refresh(product.name)

    return sample_data_db, summarised_db, dataset_count


@pytest.fixture()
def odc_test_db(
    template_databases: tuple[str, str | None, Counter[str]],
    env_name: str,
    request,
    monkeypatch: pytest.MonkeyPatch,
) -> Generator[Datacube]:
    """
    Give each test its own copy of a template database, set as the ODC DB of the
    current environment.

    Tests that use the `client` fixture get a copy with all products summarised.
    """
    sample_data_db, summarised_db, _ = template_databases
    template = summarised_db if _uses_client(request.node) else sample_data_db
    assert template is not None
    _, dc = _copy_database(request, monkeypatch, env_name, template)
    with dc:
        yield dc


@pytest.fixture()
def auto_odc_db(
    odc_test_db: Datacube, template_databases: tuple[str, str | None, Counter[str]]
) -> Counter[str]:
    """
    Give each test its own ODC PostgreSQL Database, loaded with sample data.

    The sample data comes from global variables within the test module named,
    `METADATA_TYPES`, `PRODUCTS`, and `DATASETS`, which should be a list of filenames
    with a `data/` directory relative to the test module.

    The fixture makes available a dict, keyed by name, counting the number of datasets
    added, not including derivatives.
    """
    _, _, dataset_count = template_databases
    # Return a copy to prevent modification of original value.
    return Counter(dataset_count)


def create_store(index: Index) -> SummaryStore:
    return SummaryStore.create(index, grouping_time_zone="Australia/Darwin")


def _uses_client(item: pytest.Item) -> bool:
    return isinstance(item, pytest.Function) and "client" in item.fixturenames


@cache
def _server_engine(env_name: str) -> Engine:
    """An engine for creating and dropping databases on the server of the ODC env."""
    url = make_url(psql_url_from_config(ODCConfig()[env_name]))
    # Connect to the maintenance database, as a database can't be copied while
    # something is connected to it. And databases can't be created or dropped
    # inside a transaction.
    return create_engine(url.set(database="postgres"), isolation_level="AUTOCOMMIT")


def _copy_database(
    request, mp: pytest.MonkeyPatch, env_name: str, template: str
) -> tuple[str, Datacube]:
    """
    Create a copy of the template database, and make it the database of the ODC
    environment. It's dropped at the end of the requesting fixture's scope.

    :return: The name of the new database, and a connection to it.
    """
    engine = _server_engine(env_name)
    name = f"explorer_test_{uuid.uuid4().hex}"

    def drop() -> None:
        with engine.connect() as conn:
            conn.execute(text(f"DROP DATABASE {name} WITH (FORCE)"))

    with engine.connect() as conn:
        conn.execute(
            text(f"CREATE DATABASE {name} TEMPLATE {template} STRATEGY = FILE_COPY")
        )
        request.addfinalizer(drop)

        # Some tests expect the database timezone to be UTC. Database settings
        # are not copied from the template.
        conn.execute(text(f"ALTER DATABASE {name} SET timezone TO 'UTC'"))
    url = engine.url.set(database=name).render_as_string(hide_password=False)
    mp.setenv(f"ODC_{env_name.upper()}_DB_URL", url)
    # The database isn't initialised yet when copying `template1`.
    index = index_connect(ODCConfig()[env_name], validate_connection=False)
    return name, Datacube(index=index)


@contextmanager
def disable_logging():
    """
    Turn off logging within the with-block.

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


@cache
def _read_sample_documents(path: Path) -> list[dict[str, Any]]:
    """Parse a sample data file. It's cached, so don't modify the result."""
    return [doc for _, doc in read_documents(path)]


def _load_sample_data(dc: Datacube, request) -> Counter[str]:
    """Load the files listed in the test module's global variables."""
    dc.index.metadata_types.check_field_indexes(
        allow_table_lock=True, rebuild_indexes=False, rebuild_views=True
    )
    data_path = request.path.parent.joinpath("data")
    if hasattr(request.module, "METADATA_TYPES"):
        for filename in request.module.METADATA_TYPES:
            filename = data_path / filename
            for meta_doc in _read_sample_documents(filename):
                try:
                    dc.index.metadata_types.add(MetadataType(meta_doc))
                except InvalidDocException:
                    # skip non-eo3 metadata/products/datasets when using the postgis index
                    continue

    if hasattr(request.module, "PRODUCTS"):
        for filename in request.module.PRODUCTS:
            filename = data_path / filename
            for prod_doc in _read_sample_documents(filename):
                try:
                    dc.index.products.add_document(prod_doc)
                except UnknownMetadataType:
                    continue

    dataset_count: Counter[str] = Counter()
    if hasattr(request.module, "DATASETS"):
        create_dataset = Doc2Dataset(dc.index)
        loaded: set[UUID] = set()
        for filename in request.module.DATASETS:
            batch: list[DatasetTuple] = []
            filename = data_path / filename
            for doc in _read_sample_documents(filename):
                label = doc["ga_label"] if ("ga_label" in doc) else doc["id"]
                try:
                    dataset, err = create_dataset(
                        doc, f"file://example.com/test_dataset/{label}"
                    )
                except ValueError:
                    continue
                assert dataset is not None, err
                assert dataset.uri
                dataset_count[dataset.product.name] += 1
                for id_, (ds, *_) in flatten_datasets(
                    dataset, with_depth_grouping=False
                ).items():
                    # FIXME: postgres only check, remove loaded in Datacube 2.0.
                    if id_ not in loaded:
                        loaded.add(id_)
                        lineage = (
                            ds.source_tree.to_eo3_doc()
                            if ds.source_tree is not None
                            else {n: [src.id] for n, src in (ds.sources or {}).items()}
                        )
                        batch.append(
                            DatasetTuple(
                                ds.product,
                                ds.metadata_doc_without_lineage(),
                                ds.uri if ds.uri is not None else [],
                                lineage,
                            )
                        )
            dc.index.datasets.bulk_add(batch)
            print(f"Loaded Datasets: {dataset_count}")
    return dataset_count
