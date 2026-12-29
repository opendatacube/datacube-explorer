from __future__ import annotations

from typing import Any, override

import shapely.ops
import structlog
from cachetools.func import lru_cache
from datacube.drivers.common_psql import (
    as_role,
    catch_timeout,
    create_schema,
    has_roles,
)
from datacube.drivers.postgres._api import _DATASET_SELECT_FIELDS, PostgresDbAPI
from datacube.drivers.postgres._fields import SimpleDocField

from datacube.drivers.postgres._schema import (  # isort: skip
    DATASET as ODC_DATASET,
    DATASET_LOCATION,
    DATASET_SOURCE,
    PRODUCT as ODC_PRODUCT,
)
from datacube.utils.dates import tz_aware
from geoalchemy2 import Geometry
from geoalchemy2.shape import from_shape
from sqlalchemy import (
    Integer,
    SmallInteger,
    String,
    and_,
    bindparam,
    case,
    column,
    exists,
    func,
    literal,
    or_,
    select,
    text,
    union_all,
)
from sqlalchemy.dialects.postgresql import TSTZRANGE, array, insert

import cubedash.summary._schema as _schema
from cubedash._utils import datetime_expression
from cubedash.index.api import EmptyDbError, ExplorerAbstractIndex

from ._schema import (
    CUBEDASH_SCHEMA,
    DATASET_SPATIAL,
    FOOTPRINT_SRID_EXPRESSION,
    PRODUCT,
    REGION,
    SPATIAL_QUALITY_STATS,
    SPATIAL_REF_SYS,
    TIME_OVERVIEW,
    init_elements,
)
from ._schema import get_srid_name as srid_name

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Generator, Iterable, Mapping, Sequence
    from datetime import date, datetime, timedelta
    from uuid import UUID

    from datacube.index.postgres.index import Index
    from datacube.model import Dataset, Field, MetadataType, Product, Range
    from sqlalchemy import ClauseElement, Label, Result, Row, Select
    from sqlalchemy.sql import ColumnElement
    from sqlalchemy.sql.expression import SQLColumnExpression

    from cubedash.summary._extents import PgDocField

_LOG = structlog.stdlib.get_logger()


class ExplorerIndex(ExplorerAbstractIndex):
    index: Index

    def __init__(self, index: Index) -> None:
        super().__init__("postgres", index)
        self.db_api = PostgresDbAPI

    @override
    def get_mutable_dataset_search_fields(
        self, md: MetadataType
    ) -> Mapping[str, Field]:
        # why not do md.dataset_fields?
        return self.index._db.get_dataset_fields(md.definition)

    @override
    def product_names_to_ids(self, names: list[str]) -> list[int]:
        with self.index._active_connection() as conn:
            return [
                row.id
                for row in conn.run_query(
                    select(ODC_PRODUCT.c.id).where(ODC_PRODUCT.c.name.in_(names))
                )
            ]

    @override
    def ds_added_expr(self):
        # what's the best approach with this one?
        return ODC_DATASET.c.added

    @override
    def get_dataset_sources(
        self, dataset_id: UUID, limit: int | None = None
    ) -> tuple[Iterable[Dataset], int]:
        """
        Get the direct source datasets of a dataset, but without loading the whole upper provenance tree.

        This is a lighter alternative to doing `index.datasets.get(include_source=True)`

        A limit can also be specified.

        Returns a list of sources and how many more sources exist beyond the limit.
        """
        query = select(DATASET_SOURCE.c.source_dataset_ref).where(
            DATASET_SOURCE.c.dataset_ref == dataset_id
        )
        if limit:
            # We add one to detect if there are more records after out limit.
            query = query.limit(limit + 1)

        with self.index._active_connection() as conn:
            source_ids = conn.run_query(query)

            if not source_ids:
                return [], 0

            remaining_records = 0
            if limit and len(source_ids) > limit:
                source_ids = source_ids[:limit]
                remaining_records = (
                    conn.run_scalar_query(
                        select(func.count())
                        .select_from(DATASET_SOURCE)
                        .where(DATASET_SOURCE.c.dataset_ref == dataset_id)
                    )
                    - limit
                )

        source_ids = [res[0] for res in source_ids]  # unpack the result tuples
        return self.index.datasets.bulk_get(source_ids), remaining_records

    # Same as PostgresDbApi.get_derived_datasets but with limit
    @override
    def get_datasets_derived(
        self, dataset_id: UUID, limit: int | None = None
    ) -> tuple[Iterable[Dataset], int]:
        """
        this is similar to ODC's connection.get_derived_datasets() but allows a
        limit, and will return a total count.
        """

        query = (
            select(*_DATASET_SELECT_FIELDS)
            .select_from(
                ODC_DATASET.join(
                    DATASET_SOURCE, ODC_DATASET.c.id == DATASET_SOURCE.c.dataset_ref
                )
            )
            .where(DATASET_SOURCE.c.source_dataset_ref == dataset_id)
        )
        if limit:
            # We add one to detect if there are more records after out limit.
            query = query.limit(limit + 1)

        with self.index._active_connection() as conn:
            remaining_records = 0
            datasets = conn.run_query(query)

            if limit and len(datasets) > limit:
                datasets = datasets[:limit]
                total_count = conn.run_scalar_query(
                    select(func.count())
                    .select_from(
                        ODC_DATASET.join(
                            DATASET_SOURCE,
                            ODC_DATASET.c.id == DATASET_SOURCE.c.dataset_ref,
                        )
                    )
                    .where(DATASET_SOURCE.c.source_dataset_ref == dataset_id)
                )
                remaining_records = total_count - limit

        return [
            self.make_dataset(dataset)
            for dataset in datasets  # is making necessary
        ], remaining_records

    @override
    def outdated_months(
        self, product: Product, only_those_newer_than: datetime
    ) -> Sequence[Row]:
        """
        What months have had dataset changes since they were last generated?
        """
        # Find the most-recently updated datasets and group them by month.
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(
                    func.date_trunc(
                        "month", datetime_expression(product.metadata_type)
                    ).label("month"),
                    func.count(),
                )
                .select_from(ODC_DATASET)
                .where(ODC_DATASET.c.dataset_type_ref == product.id)
                .where(
                    or_(
                        ODC_DATASET.c.added > only_those_newer_than,
                        column("updated") > only_those_newer_than,
                    )
                )
                .group_by("month")
                .order_by("month")
            )

    @override
    def outdated_years(self, product_id: int) -> Sequence[Row]:
        updated_months = TIME_OVERVIEW.alias("updated_months")
        years = TIME_OVERVIEW.alias("years_needing_update")

        with self.index._active_connection() as conn:
            return conn.run_query(
                # Select years
                select(years.c.start_day)
                .where(years.c.period_type == "year")
                .where(years.c.product_ref == product_id)
                # Where there exist months that are more newly created.
                .where(
                    exists(
                        select(updated_months.c.start_day)
                        .where(updated_months.c.period_type == "month")
                        .where(
                            func.extract("year", updated_months.c.start_day)
                            == func.extract("year", years.c.start_day)
                        )
                        .where(updated_months.c.product_ref == product_id)
                        .where(
                            updated_months.c.generation_time > years.c.generation_time
                        )
                    )
                )
            )

    @override
    def product_ds_count_per_period(self) -> Sequence[Row]:
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(
                    PRODUCT.c.name,
                    TIME_OVERVIEW.c.start_day,
                    TIME_OVERVIEW.c.period_type,
                    TIME_OVERVIEW.c.dataset_count,
                )
                .select_from(TIME_OVERVIEW.join(PRODUCT))
                .where(TIME_OVERVIEW.c.product_ref == PRODUCT.c.id)
                .order_by(
                    PRODUCT.c.name,
                    TIME_OVERVIEW.c.start_day,
                    TIME_OVERVIEW.c.period_type,
                )
            )

    @override
    def upsert_product_record(
        self, product_name: str, fields: dict[str, Any]
    ) -> tuple[int, datetime] | None:
        # Dear future reader. This section used to use an 'UPSERT' statement (as in,
        # insert, on_conflict...) and while this works, it triggers the sequence
        # `product_id_seq` to increment as part of the check for insertion. This
        # is bad because there's only 32 k values in the sequence and we have run out
        # a couple of times! So, It appears that this update-else-insert must be done
        # in two statements...
        with self.index._active_connection(transaction=True) as conn:
            rows = conn.run_query(
                select(PRODUCT.c.id, PRODUCT.c.last_refresh).where(
                    PRODUCT.c.name == product_name
                )
            )
            row = rows[0] if rows else None

            if row:
                # Product already exists, so update it
                rows = conn.run_query(
                    PRODUCT.update()
                    .returning(PRODUCT.c.id, PRODUCT.c.last_refresh)
                    .where(PRODUCT.c.id == row[0])
                    .values(**fields)
                )
                return rows[0] if rows else None

            # Product doesn't exist, so insert it
            fields["name"] = product_name
            rows = conn.run_query(
                insert(PRODUCT)
                .returning(PRODUCT.c.id, PRODUCT.c.last_refresh)
                .values(**fields)
            )
            return rows[0] if rows else None

    @override
    def put_summary(
        self, product_id: int, start_day: date, period: str, summary_row: dict
    ) -> Any:
        with self.index._active_connection() as conn:
            return conn.run_scalar_query(
                insert(TIME_OVERVIEW)
                .on_conflict_do_update(
                    index_elements=["product_ref", "start_day", "period_type"],
                    set_=summary_row,
                    where=and_(
                        TIME_OVERVIEW.c.product_ref == product_id,
                        TIME_OVERVIEW.c.start_day == start_day,
                        TIME_OVERVIEW.c.period_type == period,
                    ),
                )
                .returning(TIME_OVERVIEW.c.generation_time)
                .values(
                    product_ref=product_id,
                    start_day=start_day,
                    period_type=period,
                    **summary_row,
                )
            )

    @override
    def product_summary_cols(self, product_name: str) -> Row | None:
        with self.index._active_connection() as conn:
            rows = conn.run_query(
                select(
                    PRODUCT.c.dataset_count,
                    PRODUCT.c.time_earliest,
                    PRODUCT.c.time_latest,
                    PRODUCT.c.last_refresh.label("last_refresh_time"),
                    PRODUCT.c.last_successful_summary.label(
                        "last_successful_summary_time"
                    ),
                    PRODUCT.c.id.label("id_"),
                    PRODUCT.c.source_product_refs,
                    PRODUCT.c.derived_product_refs,
                    PRODUCT.c.fixed_metadata,
                ).where(PRODUCT.c.name == product_name)
            )
            return rows[0] if rows else None

    @override
    def upsert_product_regions(self, product_id: int) -> Sequence[Row]:
        # add new regions row and/or update existing regions based on dataset_spatial
        with self.index._active_connection() as conn:
            return conn.run_query(
                text(f"""
            with srid_groups as (
                select cubedash.dataset_spatial.dataset_type_ref                         as dataset_type_ref,
                        cubedash.dataset_spatial.region_code                             as region_code,
                        ST_Transform(ST_Union(cubedash.dataset_spatial.footprint), 4326) as footprint,
                        count(*)                                                         as count
                from cubedash.dataset_spatial
                where cubedash.dataset_spatial.dataset_type_ref = {product_id}
                        and
                        st_isvalid(cubedash.dataset_spatial.footprint)
                group by cubedash.dataset_spatial.dataset_type_ref,
                        cubedash.dataset_spatial.region_code,
                        st_srid(cubedash.dataset_spatial.footprint)
            )
            insert into cubedash.region (dataset_type_ref, region_code, footprint, count)
                select srid_groups.dataset_type_ref,
                    coalesce(srid_groups.region_code, '')                          as region_code,
                    ST_SimplifyPreserveTopology(
                            ST_Union(ST_MakeValid(srid_groups.footprint)), 0.0001) as footprint,
                    sum(srid_groups.count)                                         as count
                from srid_groups
                group by srid_groups.dataset_type_ref, srid_groups.region_code
            on conflict (dataset_type_ref, region_code)
                do update set count           = excluded.count,
                            generation_time = now(),
                            footprint       = excluded.footprint
            returning dataset_type_ref, region_code, footprint, count

                """)
            )

    @override
    def delete_product_empty_regions(self, product_id: int) -> int:
        with self.index._active_connection() as conn:
            return conn.execute(
                text(f"""
            delete from cubedash.region
            where dataset_type_ref = {product_id} and region_code not in (
                select cubedash.dataset_spatial.region_code
                from cubedash.dataset_spatial
                where cubedash.dataset_spatial.dataset_type_ref = {product_id}
                group by cubedash.dataset_spatial.region_code
            )
                """)
            ).rowcount

    @override
    def product_time_overview(
        self, product_id: int
    ) -> tuple[datetime, datetime, int] | None:
        with self.index._active_connection() as conn:
            rows = conn.run_query(
                select(
                    func.min(DATASET_SPATIAL.c.center_time),
                    func.max(DATASET_SPATIAL.c.center_time),
                    func.count(),
                ).where(DATASET_SPATIAL.c.dataset_type_ref == product_id)
            )
            return rows[0] if rows else None

    @override
    def product_time_summary(
        self, product_id: int, start_day: date, period: str
    ) -> Row | None:
        with self.index._active_connection() as conn:
            rows = conn.run_query(
                select(TIME_OVERVIEW).where(
                    and_(
                        TIME_OVERVIEW.c.product_ref == product_id,
                        TIME_OVERVIEW.c.start_day == start_day,
                        TIME_OVERVIEW.c.period_type == period,
                    )
                )
            )
            return rows[0] if rows else None

    @override
    def collections_search_query(
        self,
        limit: int,
        offset: int,
        name: str | None,
        bbox: tuple[float, float, float, float] | None,
        time: tuple[datetime, datetime] | None,
        q: Sequence[str] | None,
    ) -> list[Row]:
        # STAC Collections only hold a bounding box in EPSG:4326, no polygons
        # Calculate the bounding box on the server, it's far more efficient.

        # The Cubedash Product (which maps to a STAC Collection) doesn't have
        # any bounding box or geometry attached, all the geometries are in the
        # TimeOverview table, grouped by different `period_types`. In this case
        # we use the `period_type=="all"` to get the one that covers all time.

        collection_bbox = func.Box2D(
            # TODO: reinstate ST_Transform once possible
            func.cubedash.safe_transform(TIME_OVERVIEW.c.footprint_geometry, 4326)
        )
        bbox_array = array(
            [
                func.ST_XMin(collection_bbox),
                func.ST_YMin(collection_bbox),
                func.ST_XMax(collection_bbox),
                func.ST_YMax(collection_bbox),
            ]
        )
        query = (
            select(
                ODC_PRODUCT.c.definition,
                PRODUCT.c.name,
                case(
                    (func.ST_XMin(collection_bbox).is_(None), None), else_=bbox_array
                ).label("bbox"),
                PRODUCT.c.time_earliest,
                PRODUCT.c.time_latest,
            )
            .select_from(
                TIME_OVERVIEW.join(
                    PRODUCT, PRODUCT.c.id == TIME_OVERVIEW.c.product_ref
                ).join(ODC_PRODUCT, PRODUCT.c.name == ODC_PRODUCT.c.name)
            )
            .where(TIME_OVERVIEW.c.period_type == "all")
        )

        if name:
            query = query.where(PRODUCT.c.name == name)

        if bbox:
            query = query.where(
                TIME_OVERVIEW.c.footprint_geometry.intersects(
                    func.ST_MakeEnvelope(*bbox)
                )
            )

        if time:
            query = query.where(
                tz_aware(time[0]) <= PRODUCT.c.time_latest,
                PRODUCT.c.time_earliest <= tz_aware(time[1]),
            )

        if q:
            title = SimpleDocField(
                name="title",
                description="product title",
                alchemy_column=ODC_PRODUCT.c.definition,
                indexed=False,
                offset=("metadata", "title"),
            )

            description = SimpleDocField(
                name="description",
                description="product description",
                alchemy_column=ODC_PRODUCT.c.definition,
                indexed=False,
                offset=("description",),
            )

            expressions = []
            for value in q:
                expressions.extend(
                    [
                        title.alchemy_expression.icontains(value),
                        description.alchemy_expression.icontains(value),
                        ODC_PRODUCT.c.name.icontains(value),
                    ]
                )
            query = query.where(or_(*expressions))

        query = query.limit(limit).offset(offset)

        with self.index._active_connection() as conn:
            return conn.run_query(query)

    @override
    def latest_arrivals(self, period_length: timedelta) -> Sequence[Row]:
        with self.index._active_connection() as conn:
            latest_arrival_date = conn.run_scalar_query(
                text("select max(added) from agdc.dataset;")
            )
            if latest_arrival_date is None:
                raise EmptyDbError()

            datasets_since_date = (latest_arrival_date - period_length).date()

            # shouldn't this be getting from agdc.dataset combined with dataset_spatial?
            # no point returning datasets that have been added in the odc database but not the cubedash one
            return conn.execute(
                text("""
                    select
                    date_trunc('day', added) as arrival_date,
                    (select name from agdc.dataset_type where id = d.dataset_type_ref) product_name,
                    count(*),
                    (array_agg(id))[0:3]
                    from agdc.dataset d
                    where d.added > :datasets_since
                    group by arrival_date, product_name
                    order by arrival_date desc, product_name;
                """),
                {"datasets_since": datasets_since_date},
            ).fetchall()

    @override
    def already_summarised_period(self, period: str, product_id: int) -> Sequence[Row]:
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(TIME_OVERVIEW.c.start_day).where(
                    and_(
                        TIME_OVERVIEW.c.product_ref == product_id,
                        TIME_OVERVIEW.c.period_type == period,
                    )
                )
            )

    @override
    def linked_products_search(
        self, product_id: int, sample_sql: str, direction: str
    ) -> Row | None:
        from_ref, to_ref = "source_dataset_ref", "dataset_ref"
        if direction == "derived":
            to_ref, from_ref = from_ref, to_ref

        # surely we could use existing linked datasets logic as part of this?
        with self.index._active_connection() as conn:
            rows = conn.run_query(
                text(f"""
                with datasets as (
                    select id from agdc.dataset {sample_sql}
                    where dataset_type_ref={product_id}
                    and archived is null
                ),
                linked_datasets as (
                    select distinct {from_ref} as linked_dataset_ref
                    from agdc.dataset_source
                    inner join datasets d on d.id = {to_ref}
                ),
                linked_products as (
                    select distinct dataset_type_ref
                    from agdc.dataset
                    inner join linked_datasets on id = linked_dataset_ref
                    where archived is null
                )
                select array_agg(name order by name)
                from agdc.dataset_type
                inner join linked_products sp on id = dataset_type_ref;
            """)
            )
            return rows[0] if rows else None

    @override
    def product_region_summary(self, product_id: int) -> Sequence[Row]:
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(
                    REGION.c.region_code,
                    REGION.c.count,
                    REGION.c.generation_time,
                    REGION.c.footprint,
                )
                .where(REGION.c.dataset_type_ref == product_id)
                .order_by(REGION.c.region_code)
            )

    @override
    def dataset_footprint_region(self, dataset_id: UUID) -> Row | None:
        with self.index._active_connection() as conn:
            rows = conn.run_query(
                select(
                    func.ST_Transform(DATASET_SPATIAL.c.footprint, 4326).label(
                        "footprint"
                    ),
                    DATASET_SPATIAL.c.region_code,
                ).where(DATASET_SPATIAL.c.id == dataset_id)
            )
            return rows[0] if rows else None

    @override
    def latest_dataset_added_time(self, product_id: int) -> datetime:
        # DATASET_SPATIAL doesn't keep track of when the dataset was indexed,
        # so we have to get that info from ODC_DATASET
        # join might not be necessary
        with self.index._active_connection() as conn:
            return conn.run_scalar_query(
                select(func.max(ODC_DATASET.c.added))
                .select_from(
                    DATASET_SPATIAL.join(
                        ODC_DATASET, onclause=DATASET_SPATIAL.c.id == ODC_DATASET.c.id
                    )
                )
                .where(DATASET_SPATIAL.c.dataset_type_ref == product_id)
            )

    @override
    def update_product_refresh_timestamp(
        self, product_id: int, refresh_timestamp: datetime
    ) -> Result:
        with self.index._active_connection() as conn:
            return conn.execute(
                PRODUCT.update()
                .where(PRODUCT.c.id == product_id)
                .where(
                    or_(
                        PRODUCT.c.last_successful_summary.is_(None),
                        PRODUCT.c.last_successful_summary < refresh_timestamp,
                    )
                )
                .values(last_successful_summary=refresh_timestamp)
            )

    # does this add much value? and if so, is there a better way to do it?
    @override
    def find_fixed_columns(
        self,
        field_values: dict,
        candidate_fields: Sequence[tuple[str, PgDocField]],
        sample_ids: Iterable[tuple],
    ) -> Sequence[Row]:
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(
                    *[
                        (
                            func.every(
                                field.alchemy_expression == field_values[field_name]
                            )
                        ).label(field_name)
                        for field_name, field in candidate_fields
                    ]
                )
                .select_from(ODC_DATASET)
                .where(ODC_DATASET.c.id.in_([r for (r,) in sample_ids]))
            )

    # does this really add much value? and if so, is there a better way to do it?
    @override
    def all_products_location_samples(
        self, products: Sequence[Product], sample_size: int
    ) -> Sequence[Row]:
        queries = []
        for product in products:
            subquery = (
                select(
                    literal(product.name).label("name"),
                    func.array_agg(
                        DATASET_LOCATION.c.uri_scheme
                        + ":"
                        + DATASET_LOCATION.c.uri_body
                    ).label("uris"),
                )
                .select_from(DATASET_LOCATION.join(ODC_DATASET))
                .where(ODC_DATASET.c.dataset_type_ref == product.id)
                .where(ODC_DATASET.c.archived.is_(None))
                .limit(sample_size)
            )
            queries.append(subquery)

        if queries:  # Don't run invalid SQL on empty database
            # surely there must be a better way to check the database isn't empty before we get to this point?
            with self.index._active_connection() as conn:
                return conn.run_query(union_all(*queries))
        else:
            raise EmptyDbError()

    # This is tied to ODC's internal Dataset search implementation as there's no higher-level api to allow this.
    # When region_code is integrated into core (as is being discussed) this can be replaced.
    # pylint: disable=protected-access
    @override
    def datasets_by_region(
        self,
        product: Product,
        region_code: str,
        time_range: Range | None,
        limit: int,
        offset: int = 0,
    ) -> Generator[Dataset]:
        query = (
            select(*_DATASET_SELECT_FIELDS)
            .select_from(
                DATASET_SPATIAL.join(
                    ODC_DATASET, DATASET_SPATIAL.c.id == ODC_DATASET.c.id
                )
            )
            .where(
                DATASET_SPATIAL.c.region_code == bindparam("region_code", region_code)
            )
            .where(
                DATASET_SPATIAL.c.dataset_type_ref
                == bindparam("dataset_type_ref", product.id)
            )
        )
        if time_range:
            query = query.where(
                DATASET_SPATIAL.c.center_time > bindparam("from_time", time_range.begin)
            ).where(
                DATASET_SPATIAL.c.center_time < bindparam("to_time", time_range.end)
            )
        query = (
            query.order_by(DATASET_SPATIAL.c.center_time.desc())
            .limit(bindparam("limit", limit))
            .offset(bindparam("offset", offset))
        )
        with self.index._active_connection() as conn:
            return (
                self.index.datasets._make(res, full_info=True)
                for res in conn.run_query(query)
            )

    @override
    def products_by_region(
        self, region_code: str, time_range: Range | None, limit: int, offset: int = 0
    ) -> Generator[int]:
        query = (
            select(DATASET_SPATIAL.c.dataset_type_ref)
            .distinct()
            .where(
                DATASET_SPATIAL.c.region_code == bindparam("region_code", region_code)
            )
        )
        if time_range:
            query = query.where(
                DATASET_SPATIAL.c.center_time > bindparam("from_time", time_range.begin)
            ).where(
                DATASET_SPATIAL.c.center_time < bindparam("to_time", time_range.end)
            )

        query = (
            query.order_by(DATASET_SPATIAL.c.dataset_type_ref)
            .limit(bindparam("limit", limit))
            .offset(bindparam("offset", offset))
        )
        with self.index._active_connection() as conn:
            return (res.dataset_type_ref for res in conn.run_query(query))

    @override
    def delete_datasets(
        self, product_id: int, after_date: datetime | None = None, full: bool = False
    ) -> int:
        with self.index._active_connection() as conn:
            # Forcing? Check every other dataset for removal, so we catch manually-deleted rows from the table.
            if full:
                return conn.execute(
                    DATASET_SPATIAL.delete()
                    .where(DATASET_SPATIAL.c.dataset_type_ref == product_id)
                    .where(
                        ~DATASET_SPATIAL.c.id.in_(
                            select(ODC_DATASET.c.id).where(
                                ODC_DATASET.c.dataset_type_ref == product_id
                            )
                        )
                    )
                ).rowcount

            # Remove any archived datasets from our spatial table.
            # we could replace this with a ds_search_returning but that would mean two executions instead of one
            archived_datasets = (
                select(ODC_DATASET.c.id)
                .select_from(ODC_DATASET)
                .where(
                    and_(
                        ODC_DATASET.c.archived.isnot(None),
                        ODC_DATASET.c.dataset_type_ref == product_id,
                    )
                )
            )
            if after_date is not None:
                archived_datasets = archived_datasets.where(
                    or_(
                        ODC_DATASET.c.added > after_date, column("updated") > after_date
                    )
                )

            return conn.execute(
                DATASET_SPATIAL.delete().where(
                    DATASET_SPATIAL.c.id.in_(archived_datasets)
                )
            ).rowcount

    @override
    def upsert_datasets(
        self,
        product_id: int,
        column_values: dict[str, Label],
        after_date: datetime | None,
    ) -> int:
        column_values["id"] = ODC_DATASET.c.id  # type: ignore[assignment]
        column_values["dataset_type_ref"] = ODC_DATASET.c.dataset_type_ref  # type: ignore[assignment]
        only_where = [
            ODC_DATASET.c.dataset_type_ref
            == bindparam("product_ref", product_id, type_=SmallInteger),
            ODC_DATASET.c.archived.is_(None),
        ]
        if after_date is not None:
            only_where.append(
                or_(ODC_DATASET.c.added > after_date, column("updated") > after_date)
            )
        with self.index._active_connection() as conn:
            stmt = insert(DATASET_SPATIAL).from_select(
                list(column_values.keys()),
                select(*column_values.values()).where(and_(*only_where)),
                # original version includes an order_by... is it needed?
            )
            return conn.execute(
                stmt.on_conflict_do_update(index_elements=["id"], set_=stmt.excluded)
            ).rowcount

    @override
    def synthesize_dataset_footprint(self, rows: Sequence[tuple], shapes: dict) -> int:
        with self.index._active_connection() as conn:
            return conn.execute(
                DATASET_SPATIAL.update()
                .where(DATASET_SPATIAL.c.id == bindparam("dataset_id"))
                .values(footprint=bindparam("footprint")),
                [
                    {
                        "dataset_id": id_,
                        "footprint": from_shape(
                            shapely.ops.unary_union(
                                [
                                    shapes[(int(sat_path.lower), row)]
                                    for row in range(
                                        int(sat_row.lower), int(sat_row.upper) + 1
                                    )
                                ]
                            ),
                            srid=4326,
                            extended=True,
                        ),
                    }
                    for id_, sat_path, sat_row in rows
                ],
            ).rowcount

    @override
    def dataset_spatial_field_exprs(self) -> dict[str, SQLColumnExpression]:
        geom = func.ST_Transform(DATASET_SPATIAL.c.footprint, 4326)
        return {
            "collection_id": DATASET_SPATIAL.c.dataset_type_ref,
            "collection": (
                select(ODC_PRODUCT.c.name)
                .where(ODC_PRODUCT.c.id == DATASET_SPATIAL.c.dataset_type_ref)
                .scalar_subquery()
            ),
            "datetime": DATASET_SPATIAL.c.center_time,
            "creation_time": DATASET_SPATIAL.c.creation_time,
            "geometry": geom,
            "bbox": func.Box2D(geom).cast(String),
            "region_code": DATASET_SPATIAL.c.region_code,
            "id": DATASET_SPATIAL.c.id,
        }

    @override
    def spatial_select_query(
        self, clauses: Sequence[Label | ClauseElement], full: bool = False
    ) -> Select:
        query = select(*clauses)  # type: ignore[arg-type]
        if full:
            return query.select_from(
                DATASET_SPATIAL.join(
                    ODC_DATASET, onclause=ODC_DATASET.c.id == DATASET_SPATIAL.c.id
                )
            )
        return query.select_from(DATASET_SPATIAL)

    @override
    def select_spatial_stats(self) -> Sequence[Row]:
        # the only reason this needs to be in the api is because of the dataset_type_ref column
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(
                    SPATIAL_QUALITY_STATS.c.dataset_type_ref.label("product_ref"),
                    SPATIAL_QUALITY_STATS.c.count,
                    SPATIAL_QUALITY_STATS.c.missing_footprint,
                    SPATIAL_QUALITY_STATS.c.footprint_size,
                    SPATIAL_QUALITY_STATS.c.footprint_stddev,
                    SPATIAL_QUALITY_STATS.c.missing_srid,
                    SPATIAL_QUALITY_STATS.c.has_file_size,
                    SPATIAL_QUALITY_STATS.c.has_region,
                )
            )

    @override
    @catch_timeout
    def schema_compatible_info(
        self, for_writing_operations_too=False
    ) -> tuple[str, bool]:
        """
        Schema compatibility information
        postgis version, if schema has the latest changes
        (optional: and has updated column)
        """
        with self.engine.begin() as conn:
            return _schema.get_postgis_versions(conn), _schema.is_compatible_schema(
                conn, ODC_DATASET.fullname, for_writing_operations_too
            )

    @override
    @catch_timeout
    def create_schema(self) -> bool:
        # Ensure ODC roles exist (roles were formerly optional but not using them is now deprecated)
        with self.engine.connect() as conn:
            if not has_roles(conn, ["agdc_user", "agdc_manage", "agdc_admin"]):
                _LOG.error(
                    "Default datacube users do not exist. Please run 'datacube system init'"
                )
                return False
        # Create schema if necessary and ensure it is owned by agdc_admin
        if not self.schema_initialised():
            with self.engine.connect() as conn:
                create_schema(
                    conn, CUBEDASH_SCHEMA, if_exists=False, owner="agdc_admin"
                )
        else:
            owner = self.run_scalar_query(
                text(
                    "select pg_catalog.pg_get_userbyid(nspowner) from pg_catalog.pg_namespace "
                    f"where nspname='{CUBEDASH_SCHEMA}'"
                )
            )
            if owner != "agdc_admin":
                self.execute(
                    text(f"alter schema {CUBEDASH_SCHEMA} owner to agdc_admin")
                )
        return True

    @override
    @catch_timeout
    def init_schema(self, grouping_epsg_code: int) -> bool | None:
        with self.engine.connect() as conn:
            return init_elements(conn, grouping_epsg_code)

    @override
    @catch_timeout
    def refresh_stats(self, concurrently: bool) -> None:
        """
        Refresh general statistics tables that cover all products.

        This is ideally done once after all needed products have been refreshed.
        """
        with (
            self.engine.begin() as conn,
            as_role(conn, "agdc_manage") as rw_conn,
        ):
            _schema.refresh_supporting_views(rw_conn, concurrently=concurrently)

    @lru_cache()
    @override
    @catch_timeout
    def get_srid_name(self, srid: int) -> str | None:
        """
        Convert an internal postgres srid key to a string auth code: eg: 'EPSG:1234'
        """
        with self.engine.begin() as conn:
            return srid_name(conn, srid)

    @override
    def summary_where_clause(
        self, product_name: str, begin_time: datetime, end_time: datetime
    ) -> ColumnElement:
        return and_(
            func.tstzrange(begin_time, end_time, "[]", type_=TSTZRANGE).contains(
                DATASET_SPATIAL.c.center_time
            ),
            DATASET_SPATIAL.c.dataset_type_ref
            == (
                select(ODC_PRODUCT.c.id).where(ODC_PRODUCT.c.name == product_name)
            ).scalar_subquery(),
            or_(
                func.st_isvalid(DATASET_SPATIAL.c.footprint).is_(True),
                func.st_isvalid(DATASET_SPATIAL.c.footprint).is_(None),
            ),
        )

    @override
    def srid_summary(self, where_clause: ColumnElement) -> Row | None:
        select_by_srid = (
            select(
                func.ST_SRID(DATASET_SPATIAL.c.footprint).label("srid"),
                func.count().label("dataset_count"),
                func.ST_Transform(
                    func.ST_Union(DATASET_SPATIAL.c.footprint),
                    FOOTPRINT_SRID_EXPRESSION,
                    type_=Geometry(),
                ).label("footprint_geometry"),
                func.sum(DATASET_SPATIAL.c.size_bytes).label("size_bytes"),
                func.max(DATASET_SPATIAL.c.creation_time).label(
                    "newest_dataset_creation_time"
                ),
            )
            .where(where_clause)
            .group_by("srid")
            .alias("srid_summaries")
        )

        # Union all srid groups into one summary.
        with self.index._active_connection() as conn:
            rows = conn.run_query(
                select(
                    func.sum(select_by_srid.c.dataset_count).label("dataset_count"),
                    func.array_agg(select_by_srid.c.srid).label("srids"),
                    func.sum(select_by_srid.c.size_bytes).label("size_bytes"),
                    func.ST_Union(
                        func.ST_Buffer(select_by_srid.c.footprint_geometry, 0),
                        type_=Geometry(),
                    ).label("footprint_geometry"),
                    func.max(select_by_srid.c.newest_dataset_creation_time).label(
                        "newest_dataset_creation_time"
                    ),
                    func.now().label("summary_gen_time"),
                )
            )
        return rows[0] if rows else None

    @override
    def day_counts(
        self, grouping_time_zone, where_clause: ColumnElement
    ) -> Sequence[Row]:
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(
                    func.date_trunc(
                        "day",
                        DATASET_SPATIAL.c.center_time.op("AT TIME ZONE")(
                            grouping_time_zone
                        ),
                    ).label("day"),
                    func.count(),
                )
                .where(where_clause)
                .group_by("day")
            )

    @override
    def region_counts(self, where_clause) -> Sequence[Row]:
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(DATASET_SPATIAL.c.region_code.label("region_code"), func.count())
                .where(where_clause)
                .group_by("region_code")
            )

    @override
    def ds_srid_expression(
        self, spatial_ref, projection, default_crs: str | None = None
    ):
        default_crs_expression = None
        if default_crs:
            auth_name, auth_srid = default_crs.split(":")
            default_crs_expression = (
                select(SPATIAL_REF_SYS.c.srid)
                .where(func.lower(SPATIAL_REF_SYS.c.auth_name) == auth_name.lower())
                .where(SPATIAL_REF_SYS.c.auth_srid == int(auth_srid))
                .scalar_subquery()
            )
        return func.coalesce(
            case(
                (
                    # If matches shorthand code: eg. "epsg:1234"
                    spatial_ref.op("~")(r"^[A-Za-z0-9]+:[0-9]+$"),
                    select(SPATIAL_REF_SYS.c.srid)
                    .where(
                        func.lower(SPATIAL_REF_SYS.c.auth_name)
                        == func.lower(func.split_part(spatial_ref, ":", 1))
                    )
                    .where(
                        SPATIAL_REF_SYS.c.auth_srid
                        == func.split_part(spatial_ref, ":", 2).cast(Integer)
                    )
                    .scalar_subquery(),
                ),
                else_=None,
            ),
            case(
                (
                    # Plain WKT that ends in an authority code.
                    # Extract the authority name and code using regexp. Yuck!
                    # Eg: ".... AUTHORITY["EPSG","32756"]]"
                    spatial_ref.op("~")(r'AUTHORITY\["[a-zA-Z0-9]+", *"[0-9]+"\]\]$'),
                    select(SPATIAL_REF_SYS.c.srid)
                    .where(
                        func.lower(SPATIAL_REF_SYS.c.auth_name)
                        == func.lower(
                            func.substring(
                                spatial_ref,
                                r'AUTHORITY\["([a-zA-Z0-9]+)", *"[0-9]+"\]\]$',
                            )
                        )
                    )
                    .where(
                        SPATIAL_REF_SYS.c.auth_srid
                        == func.substring(
                            spatial_ref, r'AUTHORITY\["[a-zA-Z0-9]+", *"([0-9]+)"\]\]$'
                        ).cast(Integer)
                    )
                    .scalar_subquery(),
                ),
                else_=None,
            ),
            # Some older datasets have datum/zone fields instead.
            # The only remaining ones in DEA are 'GDA94'.
            case(
                (
                    projection["datum"].astext == "GDA94",
                    select(SPATIAL_REF_SYS.c.srid)
                    .where(func.lower(SPATIAL_REF_SYS.c.auth_name) == "epsg")
                    .where(
                        SPATIAL_REF_SYS.c.auth_srid
                        == (
                            "283" + func.abs(projection["zone"].astext.cast(Integer))
                        ).cast(Integer)
                    )
                    .scalar_subquery(),
                ),
                else_=None,
            ),
            default_crs_expression,
            # TODO: Handle arbitrary WKT strings (?)
            # 'GEOGCS[\\"GEOCENTRIC DATUM of AUSTRALIA\\",DATUM[\\"GDA94\\",SPHEROID[
            #    \\"GRS80\\",6378137,298.257222101]],PRIMEM[\\"Greenwich\\",0],UNIT[\\
            # "degree\\",0.0174532925199433]]'
        )

    @override
    def sample_dataset(self, product_id: int, columns: Sequence[Label]) -> Row | None:
        with self.index._active_connection() as conn:
            rows = conn.run_query(
                select(
                    ODC_DATASET.c.id,
                    ODC_DATASET.c.dataset_type_ref.label("product_ref"),
                    *columns,
                )
                .where(
                    and_(
                        ODC_DATASET.c.dataset_type_ref
                        == bindparam("product_ref", product_id, type_=SmallInteger),
                        ODC_DATASET.c.archived.is_(None),
                    )
                )
                .limit(1)
            )
            # at this point can we not select the values from DATASET_SPATIAL,
            # or is there a reason we need them to be calculated?
        return rows[0] if rows else None

    @override
    def mapped_crses(self, product, srid_expression) -> Row | None:
        with self.index._active_connection() as conn:
            rows = conn.run_query(
                select(literal(product.name).label("product"), srid_expression)
                .where(ODC_DATASET.c.dataset_type_ref == product.id)
                .where(ODC_DATASET.c.archived.is_(None))
                .limit(1)
            )
        return rows[0] if rows else None
