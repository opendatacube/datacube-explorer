from __future__ import annotations

import configparser
import os
import time
import uuid
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

# There is a docker directory in the root, skip sorting that import until
# this repository uses a src layout.
import docker  # isort: skip

import pytest
import sqlalchemy
import structlog
from datacube import Datacube
from datacube.cfg import ODCConfig, psql_url_from_config
from datacube.index import index_connect
from datacube.index.hl import Doc2Dataset
from datacube.model import MetadataType
from datacube.utils import read_documents
from datacube.utils.documents import InvalidDocException, UnknownMetadataType
from sqlalchemy import URL, Engine, NullPool, create_engine, make_url, text
from sqlalchemy.exc import OperationalError
from structlog import DropEvent

from cubedash.summary import SummaryStore
from cubedash.summary._schema import METADATA as CUBEDASH_METADATA

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Generator

GET_DB_FROM_ENV = "get-the-db-from-the-environment-variable"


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
            command="-c fsync=off -c full_page_writes=off -c synchronous_commit=off",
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
    if postgresql_server == GET_DB_FROM_ENV:
        yield
        return

    engine = create_engine(
        URL.create(
            "postgresql+psycopg",
            username=postgresql_server["db_username"],
            password=postgresql_server["db_password"],
            host=postgresql_server["db_hostname"],
            port=int(postgresql_server["db_port"]),
            database=postgresql_server["db_database"],
        ),
        poolclass=NullPool,
    )
    # Wait for PostgreSQL Server to start up
    while True:
        try:
            engine.connect().close()
            break
        except OperationalError:
            print("Waiting for PostgreSQL to become available")
            time.sleep(1)

    temp_datacube_config_file = tmp_path_factory.mktemp("odc") / "test_datacube.conf"
    config = configparser.ConfigParser()
    config["default"] = postgresql_server
    config["postgis"] = {**postgresql_server, "index_driver": "postgis"}
    with open(temp_datacube_config_file, "w", encoding="utf8") as fout:
        config.write(fout)
    # The monkeypatch fixture is function scoped, so can't be used here.
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("ODC_CONFIG_PATH", str(temp_datacube_config_file.absolute()))
        yield


ENV_NAMES = ["default", "postgis"]


@pytest.fixture(scope="module", params=ENV_NAMES)
def env_name(request) -> str:
    return request.param


@pytest.fixture(scope="session")
def empty_odc_databases(odc_db, request) -> dict[str, str]:
    """
    Databases initialised by ODC, without any data, keyed by ODC environment name.

    The template databases of each test module are copied from these, as ODC's
    postgres driver can only run `init_db()` once per process: it remembers the
    dynamic indexes it created, and fails trying to create them again in a new
    database.
    """
    databases = {}
    with pytest.MonkeyPatch.context() as mp:
        for env_name in ENV_NAMES:
            engine = _server_engine(env_name)
            databases[env_name] = _create_database(request, engine, "template1")
            _use_database(mp, env_name, engine, databases[env_name])
            with _connect(env_name) as dc:
                dc.index.init_db()
                _make_odc_tables_unlogged(dc)
    return databases


@pytest.fixture(scope="module")
def template_databases(
    empty_odc_databases: dict[str, str], env_name: str, request
) -> tuple[str, str, Counter[str]]:
    """
    Populating a database is slow, so it's done once per test module and ODC
    environment, in two template databases. Each test gets its own copy of one of
    them (see `odc_test_db`), which it can freely modify.

    :return: The names of the template with the sample data (see `auto_odc_db`) and
        an empty Explorer schema, and of the template that also has all products
        summarised (only built if a test in the module uses `client`); and the
        count of sample datasets loaded, per product.
    """
    engine = _server_engine(env_name)
    with pytest.MonkeyPatch.context() as mp, disable_logging():
        sample_data_db = _create_database(
            request, engine, template=empty_odc_databases[env_name]
        )
        _use_database(mp, env_name, engine, sample_data_db)
        with _connect(env_name) as dc:
            dataset_count = _load_sample_data(dc, request)
            store = SummaryStore.create(dc.index, grouping_time_zone="Australia/Darwin")
            # Some CRS/storage tests use test data that is 3577
            assert store.init(grouping_epsg_code=3577)
            _make_all_tables_unlogged(dc.index, CUBEDASH_METADATA)

        summarised_db = ""
        if any(
            "client" in item.fixturenames
            for item in request.session.items
            if item.path == request.path
        ):
            summarised_db = _create_database(request, engine, template=sample_data_db)
            _use_database(mp, env_name, engine, summarised_db)
            with _connect(env_name) as dc:
                store = SummaryStore.create(
                    dc.index, grouping_time_zone="Australia/Darwin"
                )
                assert store.refresh_all_product_extents()
                for product in store.all_products():
                    store.refresh(product.name)

    return sample_data_db, summarised_db, dataset_count


@pytest.fixture()
def odc_test_db(
    template_databases: tuple[str, str, Counter[str]],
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
    template = summarised_db if "client" in request.fixturenames else sample_data_db
    engine = _server_engine(env_name)
    test_db = _create_database(request, engine, template)
    _use_database(monkeypatch, env_name, engine, test_db)
    with _connect(env_name) as dc:
        yield dc


@pytest.fixture()
def auto_odc_db(
    odc_test_db: Datacube, template_databases: tuple[str, str, Counter[str]]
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
    return dataset_count


def _server_engine(env_name: str) -> Engine:
    """An engine for creating and dropping databases on the server of the ODC env."""
    url = make_url(psql_url_from_config(ODCConfig()[env_name]))
    # Databases can't be created or dropped inside a transaction.
    return create_engine(url, isolation_level="AUTOCOMMIT", poolclass=NullPool)


def _create_database(request, engine: Engine, template: str) -> str:
    """
    Create a copy of the template database, which is dropped at the end of the
    requesting fixture's scope.
    """
    name = f"explorer_test_{uuid.uuid4().hex}"
    with engine.connect() as conn:
        conn.execute(
            text(f"CREATE DATABASE {name} TEMPLATE {template} STRATEGY = FILE_COPY")
        )
        # Some tests expect the database timezone to be UTC. Database settings
        # are not copied from the template.
        conn.execute(text(f"ALTER DATABASE {name} SET timezone TO 'UTC'"))

    def drop() -> None:
        with engine.connect() as conn:
            conn.execute(text(f"DROP DATABASE {name} WITH (FORCE)"))

    request.addfinalizer(drop)
    return name


def _use_database(
    mp: pytest.MonkeyPatch, env_name: str, engine: Engine, name: str
) -> None:
    """Make the ODC environment use the given database on the server."""
    url = engine.url.set(database=name).render_as_string(hide_password=False)
    mp.setenv(f"ODC_{env_name.upper()}_DB_URL", url)


def _connect(env_name: str) -> Datacube:
    # The database may not be initialised yet.
    return Datacube(
        index=index_connect(ODCConfig()[env_name], validate_connection=False)
    )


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


def _make_odc_tables_unlogged(dc: Datacube) -> None:
    """
    Disable PostgreSQL Table logging. We don't care about storage reliability
    during testing, and need any performance gains we can get.
    """
    if dc.index.name == "pg_index":
        tables = [
            "agdc.dataset_location",
            "agdc.dataset_source",
            "agdc.dataset",
            "agdc.dataset_type",
            "agdc.metadata_type",
        ]
    else:
        tables = [
            "odc.dataset_lineage",
            "odc.dataset_search_string",
            "odc.dataset_search_num",
            "odc.dataset_search_datetime",
            "odc.spatial_indicies",
            "odc.spatial_4326",
            "odc.dataset",
            "odc.product",
            "odc.metadata_type",
        ]
    with dc.index._db._engine.begin() as conn:  # type: ignore[attr-defined]
        for table in tables:
            conn.execute(text(f"alter table {table} set unlogged"))


def _load_sample_data(dc: Datacube, request) -> Counter[str]:
    """Load the files listed in the test module's global variables."""
    dc.index.metadata_types.check_field_indexes(
        allow_table_lock=True, rebuild_indexes=False, rebuild_views=True
    )
    data_path = request.path.parent.joinpath("data")
    if hasattr(request.module, "METADATA_TYPES"):
        for filename in request.module.METADATA_TYPES:
            filename = data_path / filename
            for _, meta_doc in read_documents(filename):
                try:
                    dc.index.metadata_types.add(MetadataType(meta_doc))
                except InvalidDocException:
                    # skip non-eo3 metadata/products/datasets when using the postgis index
                    continue

    if hasattr(request.module, "PRODUCTS"):
        for filename in request.module.PRODUCTS:
            filename = data_path / filename
            for _, prod_doc in read_documents(filename):
                try:
                    dc.index.products.add_document(prod_doc)
                except UnknownMetadataType:
                    continue

    dataset_count: Counter[str] = Counter()
    if hasattr(request.module, "DATASETS"):
        create_dataset = Doc2Dataset(dc.index)
        for filename in request.module.DATASETS:
            filename = data_path / filename
            for _, doc in read_documents(filename):
                label = doc["ga_label"] if ("ga_label" in doc) else doc["id"]
                try:
                    dataset, err = create_dataset(
                        doc, f"file://example.com/test_dataset/{label}"
                    )
                    assert dataset is not None, err
                    created = dc.index.datasets.add(dataset)
                    assert created.uri
                    dataset_count[created.product.name] += 1
                except ValueError:
                    continue

            print(f"Loaded Datasets: {dataset_count}")
    return dataset_count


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
