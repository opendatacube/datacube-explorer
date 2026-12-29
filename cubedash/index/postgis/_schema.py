from __future__ import annotations

# SQLAlchemy evaluates the Mapped[] annotations at runtime.
from datetime import date, datetime  # noqa: TC003
from decimal import Decimal  # noqa: TC003
from typing import Any
from uuid import UUID  # noqa: TC003

from datacube.drivers.common_psql import (
    grant_role,
    has_roles,
    transfer_ownership,
    transfers_required,
)
from datacube.drivers.postgis._core import UserRole
from geoalchemy2 import Geometry, WKBElement
from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
    SmallInteger,
    String,
    bindparam,
    func,
    select,
    text,
)
from sqlalchemy import Enum as SqlEnum
from sqlalchemy.dialects import postgresql as postgres
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from cubedash.summary._schema import (
    _LOG,
    CUBEDASH_SCHEMA,
    METADATA,
    REF_TABLE_METADATA,
    create_safe_transform_func,
    epsg_to_srid,
    pg_create_index,
)

TYPE_CHECKING = False
if TYPE_CHECKING:
    from sqlalchemy.engine import Connection


class Base(DeclarativeBase):
    pass


class DatasetSpatial(Base):
    __tablename__ = "dataset_spatial"
    __table_args__ = (
        METADATA,
        # Default postgres naming conventions.
        Index(
            "dataset_spatial_product_ref_center_time_idx", "product_ref", "center_time"
        ),
        # Faster region pages. Could be removed if faster summary generation is desired...
        Index(
            "dataset_spatial_product_ref_region_code_idx",
            "product_ref",
            "region_code",
            postgresql_ops={"region_code": "text_pattern_ops"},
        ),
        # An index matching the default Stac API Item search and its sort order.
        Index(
            "dataset_spatial_collection_items_all_idx",
            "product_ref",
            "center_time",
            "id",
        ),
        # An index matching the default return of '/stac/search' (ie, all collections.)
        Index("dataset_spatial_all_collections_order_all_idx", "center_time", "id"),
        {"schema": CUBEDASH_SCHEMA, "comment": "A dataset."},
    )
    # Note that we deliberately don't foreign-key to datacube tables:
    # - We don't want to add an external dependency on datacube core
    #   (breaking, eg, product deletion scripts)
    # - they may be in a separate database.
    id: Mapped[UUID] = mapped_column(
        postgres.UUID(as_uuid=True), primary_key=True, comment="Dataset ID"
    )
    product_ref: Mapped[int] = mapped_column(SmallInteger, comment="The ODC product id")
    center_time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    # When was the dataset created?
    # Creation_time if it has one, otherwise datacube index time.
    creation_time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    # Nullable: Some products have no region.
    region_code: Mapped[str | None] = mapped_column(String, comment="")
    # Size of this dataset in bytes, if the product includes it.
    size_bytes: Mapped[int | None] = mapped_column(BigInteger)
    footprint: Mapped[WKBElement | None] = mapped_column(Geometry(spatial_index=False))


Index(
    "dataset_spatial_footprint_wrs86_idx",
    func.ST_Transform(DatasetSpatial.footprint, 4326),
    postgresql_using="gist",
)


# Note that we deliberately don't foreign-key to datacube tables:
# - We don't want to add an external dependency on datacube core
#   (breaking, eg, product deletion scripts)
# - they may be in a separate database.
class Product(Base):
    __tablename__ = "product"
    __table_args__ = (METADATA, {"schema": CUBEDASH_SCHEMA, "comment": "A product."})
    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    name: Mapped[str] = mapped_column(String, unique=True)
    dataset_count: Mapped[int] = mapped_column(Integer)
    last_refresh: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        comment="Last refresh of this product's extents'",
    )
    last_successful_summary: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        comment="The `last_refresh` time that was current when summaries "
        "were last *fully* generated successfully.",
    )
    source_product_refs: Mapped[list[int] | None] = mapped_column(
        postgres.ARRAY(SmallInteger)
    )
    derived_product_refs: Mapped[list[int] | None] = mapped_column(
        postgres.ARRAY(SmallInteger)
    )
    time_earliest: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    time_latest: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # A flat key-value set of metadata fields that are the same ("fixed") on every dataset.
    # (Almost always includes platform, instrument values)
    fixed_metadata: Mapped[dict[str, Any] | None] = mapped_column(postgres.JSONB)


class TimeOverview(Base):
    __tablename__ = "time_overview"
    __table_args__ = (
        METADATA,
        PrimaryKeyConstraint("product_ref", "start_day", "period_type"),
        CheckConstraint(
            r"array_length(timeline_dataset_start_days, 1) = "
            r"array_length(timeline_dataset_counts, 1)",
            name="timeline_lengths_equal",
        ),
        {"schema": CUBEDASH_SCHEMA},
    )
    # Uniquely identified by three values:
    product_ref: Mapped[int] = mapped_column(ForeignKey(Product.id))
    period_type: Mapped[str] = mapped_column(
        SqlEnum("all", "year", "month", "day", name="overviewperiod")
    )
    start_day: Mapped[date] = mapped_column(Date)
    dataset_count: Mapped[int] = mapped_column(Integer)
    # Time range (if there's at least one dataset)
    time_earliest: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    time_latest: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    timeline_period: Mapped[str] = mapped_column(
        SqlEnum("year", "month", "week", "day", name="timelineperiod")
    )
    timeline_dataset_start_days: Mapped[list[datetime]] = mapped_column(
        postgres.ARRAY(DateTime(timezone=True))
    )
    timeline_dataset_counts: Mapped[list[int]] = mapped_column(postgres.ARRAY(Integer))
    regions: Mapped[list[str]] = mapped_column(postgres.ARRAY(String))
    region_dataset_counts: Mapped[list[int]] = mapped_column(postgres.ARRAY(Integer))
    # The most newly created dataset
    newest_dataset_creation_time: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    # When this summary was generated
    generation_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    product_refresh_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        # This is nullable in migrated schemas, as the update time is unknown.
        # (Those environments could be made non-null once everything is known to be refreshed)
        comment="The 'last_refresh' timestamp of the product at the time of generation.",
    )
    footprint_count: Mapped[int] = mapped_column(Integer)
    # SRID is overridden via config.
    footprint_geometry: Mapped[WKBElement | None] = mapped_column(
        Geometry(srid=-999, spatial_index=False)
    )
    crses: Mapped[list[str] | None] = mapped_column(postgres.ARRAY(String))
    # Size of this dataset in bytes, if the product includes it.
    size_bytes: Mapped[int | None] = mapped_column(BigInteger)


# An SQLAlchemy expression to read the configured SRID.
FOOTPRINT_SRID_EXPRESSION = func.Find_SRID(
    # how to access 'schema' and 'name' from TimeOverview?
    CUBEDASH_SCHEMA,
    "time_overview",
    "footprint_geometry",  # should this be TimeOverview.footprint_geometry
)


class Region(Base):
    __tablename__ = "region"
    __table_args__ = (
        METADATA,
        PrimaryKeyConstraint("product_ref", "region_code"),
        {
            "schema": CUBEDASH_SCHEMA,
            "comment": "The geometry of each unique 'region' for a product.",
        },
    )
    product_ref: Mapped[int] = mapped_column(SmallInteger)
    region_code: Mapped[str] = mapped_column(String)
    count: Mapped[int] = mapped_column(Integer)
    generation_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    footprint: Mapped[WKBElement | None] = mapped_column(
        Geometry(srid=4326, spatial_index=False)
    )


# This is a materialised view of the postgis spatial_ref_sys for lookups.
# See creation of mv_spatial_ref_sys below.
class SpatialRefSys(Base):
    __tablename__ = "mv_spatial_ref_sys"
    __table_args__ = (REF_TABLE_METADATA, {"schema": CUBEDASH_SCHEMA})
    srid: Mapped[int] = mapped_column(Integer, primary_key=True)
    auth_name: Mapped[str | None] = mapped_column(String(255))
    auth_srid: Mapped[int | None] = mapped_column(Integer)
    srtext: Mapped[str | None] = mapped_column(String(2048))
    proj4text: Mapped[str | None] = mapped_column(String(2048))


class SpatialQualityStats(Base):
    __tablename__ = "mv_dataset_spatial_quality"
    __table_args__ = (REF_TABLE_METADATA, {"schema": CUBEDASH_SCHEMA})
    product_ref: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    count: Mapped[int | None] = mapped_column(Integer)
    missing_footprint: Mapped[int | None] = mapped_column(Integer)
    footprint_size: Mapped[int | None] = mapped_column(Integer)
    footprint_stddev: Mapped[Decimal | None] = mapped_column(Numeric)
    missing_srid: Mapped[int | None] = mapped_column(Integer)
    has_file_size: Mapped[int | None] = mapped_column(Integer)
    has_region: Mapped[int | None] = mapped_column(Integer)


def get_srid_name(conn: Connection, srid: int):
    """
    Convert an internal postgres srid key to a string auth code: eg: 'EPSG:1234'
    """
    return conn.execute(
        select(
            func.concat(
                SpatialRefSys.auth_name,
                ":",
                SpatialRefSys.auth_srid.cast(Integer),  # do we really need the cast?
            )
        ).where(SpatialRefSys.srid == bindparam("srid", srid, type_=Integer))
    ).scalar()


def create_after_schema(conn: Connection, epsg_code: int) -> None:
    """
    Create any missing parts once there is a cubedash schema

    Run as current user.  ensure_owner will be called later to transfer ownership to odc_admin.
    Running as odc_admin is problematic as some actions on initial (schema creation) run potentially require a
    db superuser - e.g. creating public SQL enums.

    Subsequent (schema update) runs should be able to run as odc_admin.

    Assumes existence of cubedash schema and postgis extension (which should have been created by core
    for the postgix index driver).
    """

    srid = epsg_to_srid(conn, epsg_code)
    if srid is None:
        raise RuntimeError(
            f"Postgis doesn't seem to know about epsg code {epsg_code!r}."
        )

    # Our global SRID.
    TimeOverview.footprint_geometry.type.srid = srid

    # We want an index on the spatial_ref_sys table to do authority name/code lookups.
    # But in RDS environments we cannot add indexes to it.
    # So we create our own copy as a materialised view (it's a very small table).
    conn.execute(
        text(f"""
    create materialized view if not exists {CUBEDASH_SCHEMA}.mv_spatial_ref_sys
        as select * from spatial_ref_sys;
    """)
    )
    # The normal primary key.
    pg_create_index(
        conn,
        "mv_spatial_ref_sys_srid_idx",
        f"{CUBEDASH_SCHEMA}.mv_spatial_ref_sys",
        "srid",
        unique=True,
    )
    # For case-insensitive auth name/code lookups.
    # (Postgis doesn't add one by default, but we're going to do a lot of lookups)
    pg_create_index(
        conn,
        "mv_spatial_ref_sys_lower_auth_srid_idx",
        f"{CUBEDASH_SCHEMA}.mv_spatial_ref_sys",
        "lower(auth_name::text), auth_srid",
        unique=True,
    )

    # is there a way to ensure Base.metadata doesn't include the ref_table_metadata tables?
    non_ref_tables = [
        DatasetSpatial.__table__,
        Product.__table__,
        TimeOverview.__table__,
        Region.__table__,
    ]
    Base.metadata.create_all(
        conn,
        tables=non_ref_tables,  # type: ignore[arg-type]
        checkfirst=True,
    )

    # Useful reporting.
    conn.execute(
        text(f"""
    create materialized view if not exists {CUBEDASH_SCHEMA}.mv_dataset_spatial_quality as (
        select
            product_ref,
            count(*) as count,
            count(*) filter (where footprint is null) as missing_footprint,
            sum(pg_column_size(footprint)) filter (where footprint is not null) as footprint_size,
            stddev(pg_column_size(footprint)) filter (where footprint is not null) as footprint_stddev,
            count(*) filter (where ST_SRID(footprint) is null) as missing_srid,
            count(*) filter (where size_bytes is not null) as has_file_size,
            count(*) filter (where region_code is not null) as has_region
        from {CUBEDASH_SCHEMA}.dataset_spatial
        group by product_ref
    ) with no data;
    """)
    )

    pg_create_index(
        conn,
        "mv_dataset_spatial_quality_product_ref",
        f"{CUBEDASH_SCHEMA}.mv_dataset_spatial_quality",
        "product_ref",
        unique=True,
    )

    create_safe_transform_func(conn, "odc_admin")


def grant_permissions(conn: Connection) -> None:
    for sql in (
        # read only permissions to odc_user
        f"grant usage on schema {CUBEDASH_SCHEMA} to odc_user",
        f"grant select on all tables in schema {CUBEDASH_SCHEMA} to odc_user",
        # write permissions (generating/updating summaries) to odc_manage
        f"grant insert, update, delete on all tables in schema {CUBEDASH_SCHEMA} to odc_manage",
        f"grant usage on {CUBEDASH_SCHEMA}.product_id_seq to odc_manage",
        f"grant create on schema {CUBEDASH_SCHEMA} to odc_manage",
        # Grant any remaining cubedash permissions to odc_admin
        f"grant all privileges on all tables in schema {CUBEDASH_SCHEMA} to odc_admin",
    ):
        conn.execute(text(sql))

    # Check for legacy explorer roles, and grant ODC roles for cross-compatibility
    if has_roles(conn, ["explorer_viewer", "explorer_generator", "explorer_owner"]):
        grant_role(conn, UserRole.MANAGE, ["explorer_generator"])
        grant_role(conn, UserRole.ADMIN, ["explorer_owner"])


def ensure_owners(conn: Connection) -> bool:
    transfers = transfers_required(
        conn,
        "odc_admin",
        CUBEDASH_SCHEMA,
        "tables",
        objects=[
            "dataset_spatial",
            "product",
            "time_overview",
            "region",
        ],
    )
    rv = True
    for table, current_owner in transfers:
        rv = (
            transfer_ownership(
                conn, CUBEDASH_SCHEMA, table, current_owner, "odc_admin", "tables"
            )
            and rv
        )

    transfers = transfers_required(
        conn,
        "odc_manage",
        CUBEDASH_SCHEMA,
        "matviews",
        objects=[
            "mv_dataset_spatial_quality",
            "mv_spatial_ref_sys",
        ],
    )
    for mv, current_owner in transfers:
        rv = (
            transfer_ownership(
                conn, CUBEDASH_SCHEMA, mv, current_owner, "odc_manage", "matviews"
            )
            and rv
        )

    conn.commit()
    return rv


def init_elements(conn: Connection, grouping_epsg_code: int) -> bool | None:
    """
    Initialise any schema elements that don't exist.

    Takes an epsg_code, of the CRS used internally for summaries.

    (Requires `create` permissions in the db)
    """
    # Add any missing schema items or patches.
    create_after_schema(conn, epsg_code=grouping_epsg_code)

    # If they specified an epsg code, make sure the existing schema uses it.
    srid = conn.execute(select(FOOTPRINT_SRID_EXPRESSION)).scalar()
    if srid is None:
        raise RuntimeError("No SRID found in database")
    crs_used_by_schema = get_srid_name(conn, srid)
    # hopefully default epsg wouldn't case an issue?
    if crs_used_by_schema != f"EPSG:{grouping_epsg_code}":
        raise RuntimeError(
            f"""
            Tried to initialise with EPSG:{grouping_epsg_code!r},
            but the schema is already using {crs_used_by_schema}.

            To change the CRS, you need to recreate Explorer's schema.

            Eg.

                # Drop schema
                cubedash-gen --drop

                # Create schema with new epsg, and summarise all products again.
                cubedash-gen --init --epsg {grouping_epsg_code} --all

            (Warning: Resummarising all of your products may take a long time!)
            """
        )
    if not ensure_owners(conn):
        _LOG.error(
            "Failed to transfer ownerships in database. Please re-run the "
            "command as the database administrator user."
        )
        return None
    grant_permissions(conn)

    # no need to add potentially missing columns because we know postgis will have them
    return False
