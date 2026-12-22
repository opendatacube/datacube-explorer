from __future__ import annotations

import configparser
import os
import time
import uuid
from collections import Counter
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from functools import cache
from pathlib import Path

# There is a docker directory in the root, skip sorting that import until
# this repository uses a src layout.
import docker  # isort: skip

import pytest
from datacube import Datacube
from datacube.cfg import ODCConfig, psql_url_from_config
from datacube.index import index_connect
from datacube.index.hl import Doc2Dataset
from datacube.model import MetadataType
from datacube.utils import read_documents
from datacube.utils.documents import InvalidDocException, UnknownMetadataType
from sqlalchemy import URL, NullPool, create_engine, make_url, text
from sqlalchemy.exc import OperationalError

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from contextlib import AbstractContextManager

    from datacube.cfg import ODCEnvironment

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


@dataclass(frozen=True)
class ClonedDatabase:
    """A cloned database to be used for tests."""

    name: str
    server_url: URL
    env_name: str

    @contextmanager
    def activate(self) -> Generator[ODCEnvironment]:
        url = self.server_url.set(database=self.name)
        with pytest.MonkeyPatch.context() as mp:
            mp.setenv(
                f"ODC_{self.env_name.upper()}_DB_URL",
                url.render_as_string(hide_password=False),
            )
            yield ODCConfig()[self.env_name]

    @contextmanager
    def connect(self) -> Generator[Datacube]:
        with self.activate() as cfg_env:
            index = index_connect(cfg_env, validate_connection=False)
            try:
                yield Datacube(index=index)
            finally:
                index.close()

    def clone(self) -> AbstractContextManager[ClonedDatabase]:
        return create_database(self.server_url, self.env_name, template=self.name)


@contextmanager
def create_database(
    server_url: URL, env_name: str, template: str = "template1"
) -> Generator[ClonedDatabase]:
    """Create a temporary database with the same content as the template database."""
    name = f"explorer_test_{uuid.uuid4().hex}"
    # Databases can't be created or dropped inside a transaction.
    engine = create_engine(server_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    with engine.connect() as conn:
        conn.execute(
            text(f"CREATE DATABASE {name} TEMPLATE {template} STRATEGY = FILE_COPY")
        )
    try:
        with engine.connect() as conn:
            # Some tests expect the database timezone to be UTC. Database settings
            # are not copied from the template.
            conn.execute(text(f"ALTER DATABASE {name} SET timezone TO 'UTC'"))
        yield ClonedDatabase(name, server_url, env_name)
    finally:
        with engine.connect() as conn:
            conn.execute(text(f"DROP DATABASE {name} WITH (FORCE)"))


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


@pytest.fixture(scope="module", params=["default", "postgis"])
def env_name(request) -> str:
    return request.param


@pytest.fixture(scope="session")
def get_empty_odc_template(odc_db) -> Generator[Callable[[str], ClonedDatabase]]:
    """
    Get a template database initialised by ODC, without any sample data.

    There's one per ODC environment, created when first asked for. This is a function
    since `env_name` is module scoped, so a session scoped fixture can't depend on it.
    """
    with ExitStack() as stack:

        @cache
        def get(env_name: str) -> ClonedDatabase:
            server_url = make_url(psql_url_from_config(ODCConfig()[env_name]))
            database = stack.enter_context(create_database(server_url, env_name))
            with database.connect() as dc:
                dc.index.init_db()
                _make_odc_tables_unlogged(dc)
            return database

        yield get


@dataclass(frozen=True)
class OdcTemplate:
    database: ClonedDatabase
    dataset_count: Counter[str]


@pytest.fixture(scope="module")
def odc_template(
    get_empty_odc_template: Callable[[str], ClonedDatabase], env_name: str, request
) -> Generator[OdcTemplate]:
    """
    A template database initialised by ODC, containing the sample data of the test module.

    See `auto_odc_db` for how to specify the sample data.
    """
    with get_empty_odc_template(env_name).clone() as database:
        with database.connect() as dc:
            dataset_count = _load_sample_data(dc, request)
        yield OdcTemplate(database, dataset_count)


@pytest.fixture()
def db_template(odc_template: OdcTemplate) -> ClonedDatabase:
    """
    The database that each test gets its own copy of.

    Override this fixture to add more content than the ODC sample data.
    """
    return odc_template.database


@pytest.fixture()
def odc_test_db(db_template: ClonedDatabase) -> Generator[Datacube]:
    """
    Provide a temporary database for a single test, cloned from `db_template`, usable
    as the ODC DB of the current environment by setting environment variables.
    :return: Datacube instance
    """
    with db_template.clone() as database, database.connect() as dc:
        yield dc


@pytest.fixture()
def auto_odc_db(odc_test_db: Datacube, odc_template: OdcTemplate) -> Counter[str]:
    """
    Give each test its own ODC PostgreSQL Database, loaded with sample data.

    The sample data comes from global variables within the test module named,
    `METADATA_TYPES`, `PRODUCTS`, and `DATASETS`, which should be a list of filenames
    with a `data/` directory relative to the test module.

    The fixture makes available a dict, keyed by name, counting the number of datasets
    added, not including derivatives.
    """
    return odc_template.dataset_count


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
