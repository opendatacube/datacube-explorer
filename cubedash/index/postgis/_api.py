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
from datacube.drivers.postgis._api import PostgisDbAPI
from datacube.drivers.postgis._fields import SimpleDocField

from datacube.drivers.postgis._schema import (  # isort: skip
    Dataset as ODC_DATASET,  # noqa: N814
    Product as ODC_PRODUCT,  # noqa: N814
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
    cast,
    column,
    delete,
    exists,
    func,
    literal,
    or_,
    select,
    text,
    union_all,
    update,
)
from sqlalchemy.dialects.postgresql import TSTZRANGE, array, insert
from sqlalchemy.orm import aliased
from sqlalchemy.types import TIMESTAMP

import cubedash.summary._schema as _schema
from cubedash._utils import datetime_expression
from cubedash.index.api import EmptyDbError, ExplorerAbstractIndex

from ._schema import (  # isort: skip
    CUBEDASH_SCHEMA,
    FOOTPRINT_SRID_EXPRESSION,
    DatasetSpatial,
    Product as ProductSpatial,
    Region,
    SpatialQualityStats,
    SpatialRefSys,
    TimeOverview,
    init_elements,
    get_srid_name as srid_name,
)

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Generator, Iterable, Mapping, Sequence
    from datetime import date, datetime, timedelta
    from uuid import UUID

    from datacube.index.postgis.index import Index
    from datacube.model import Dataset, Field, MetadataType, Product, Range
    from sqlalchemy import ClauseElement, Label, Result, Row, Select
    from sqlalchemy.sql import ColumnElement
    from sqlalchemy.sql.expression import SQLColumnExpression

    from cubedash.summary._extents import PgDocField


_LOG = structlog.stdlib.get_logger()


class ExplorerIndex(ExplorerAbstractIndex):
    index: Index

    def __init__(self, index: Index) -> None:
        super().__init__("pgis_index", index)
        self.db_api = PostgisDbAPI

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
                    select(ODC_PRODUCT.id).where(ODC_PRODUCT.name.in_(names))
                )
            ]

    @override
    def ds_added_expr(self):
        return ODC_DATASET.added

    @override
    def get_datasets_derived(
        self, dataset_id: UUID, limit: int | None = None
    ) -> tuple[Iterable[Dataset], int]:
        derived_ids: list | set = self.index.lineage.get_derived_tree(
            dataset_id, max_depth=1
        ).child_datasets()
        if limit:
            remaining_records = len(derived_ids) - limit
            derived_ids = list(derived_ids)[:limit]
        else:
            remaining_records = 0
        return self.index.datasets.bulk_get(derived_ids), remaining_records

    @override
    def get_dataset_sources(
        self, dataset_id: UUID, limit: int | None = None
    ) -> tuple[Iterable[Dataset], int]:
        """
        Get the direct source datasets of a dataset.

        A limit can also be specified.

        Returns a list of sources and how many more sources exist beyond the limit.
        """
        source_ids: set | list = self.index.lineage.get_source_tree(
            dataset_id, max_depth=1
        ).child_datasets()
        if limit and len(source_ids) > limit:
            remaining_records = len(source_ids) - limit
            source_ids = list(source_ids)[:limit]
        else:
            remaining_records = 0

        return self.index.datasets.bulk_get(source_ids), remaining_records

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
                .where(
                    and_(
                        ODC_DATASET.product_ref == product.id,
                        column("updated") > only_those_newer_than,
                    )
                )
                .group_by("month")
                .order_by("month")
            )

    @override
    def outdated_years(self, product_id: int) -> Sequence[Row]:
        updated_months = aliased(TimeOverview, name="updated_months")
        years = aliased(TimeOverview, name="years_needing_update")

        with self.index._active_connection() as conn:
            return conn.run_query(
                # Select years
                select(years.start_day)
                .where(years.period_type == "year")
                .where(years.product_ref == product_id)
                # Where there exist months that are more newly created.
                .where(
                    exists(
                        select(updated_months.start_day)
                        .where(updated_months.period_type == "month")
                        .where(
                            func.extract("year", updated_months.start_day)
                            == func.extract("year", years.start_day)
                        )
                        .where(updated_months.product_ref == product_id)
                        .where(updated_months.generation_time > years.generation_time)
                    )
                )
            )

    @override
    def product_ds_count_per_period(self) -> Sequence[Row]:
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(
                    ProductSpatial.name,
                    TimeOverview.start_day,
                    TimeOverview.period_type,
                    TimeOverview.dataset_count,
                )
                .select_from(TimeOverview)
                .join(ProductSpatial)
                .where(TimeOverview.product_ref == ProductSpatial.id)
                .order_by(
                    ProductSpatial.name,
                    TimeOverview.start_day,
                    TimeOverview.period_type,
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
                select(ProductSpatial.id, ProductSpatial.last_refresh).where(
                    ProductSpatial.name == product_name
                )
            )
            row = rows[0] if rows else None

            if row:
                # Product already exists, so update it
                rows = conn.run_query(
                    update(ProductSpatial)
                    .returning(ProductSpatial.id, ProductSpatial.last_refresh)
                    .where(ProductSpatial.id == row[0])
                    .values(**fields)
                )
                return rows[0] if rows else None
            # Product doesn't exist, so insert it
            fields["name"] = product_name
            rows = conn.run_query(
                insert(ProductSpatial)
                .returning(ProductSpatial.id, ProductSpatial.last_refresh)
                .values(**fields)
            )
            return rows[0] if rows else None

    @override
    def put_summary(
        self, product_id: int, start_day: date, period: str, summary_row: dict
    ) -> Any:
        with self.index._active_connection() as conn:
            return conn.run_scalar_query(
                insert(TimeOverview)
                .on_conflict_do_update(
                    index_elements=["product_ref", "start_day", "period_type"],
                    set_=summary_row,
                    where=and_(
                        TimeOverview.product_ref == product_id,
                        TimeOverview.start_day == start_day,
                        TimeOverview.period_type == period,
                    ),
                )
                .returning(TimeOverview.generation_time)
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
                    ProductSpatial.dataset_count,
                    ProductSpatial.time_earliest,
                    ProductSpatial.time_latest,
                    ProductSpatial.last_refresh.label("last_refresh_time"),
                    ProductSpatial.last_successful_summary.label(
                        "last_successful_summary_time"
                    ),
                    ProductSpatial.id.label("id_"),
                    ProductSpatial.source_product_refs,
                    ProductSpatial.derived_product_refs,
                    ProductSpatial.fixed_metadata,
                ).where(ProductSpatial.name == product_name)
            )
            return rows[0] if rows else None

    @override
    def upsert_product_regions(self, product_id: int) -> Sequence[Row]:
        # add new regions row and/or update existing regions based on dataset_spatial
        with self.index._active_connection() as conn:
            return conn.run_query(
                text(f"""
            with srid_groups as (
                select cubedash.dataset_spatial.product_ref                         as product_ref,
                        cubedash.dataset_spatial.region_code                             as region_code,
                        ST_Transform(ST_Union(cubedash.dataset_spatial.footprint), 4326) as footprint,
                        count(*)                                                         as count
                from cubedash.dataset_spatial
                where cubedash.dataset_spatial.product_ref = {product_id}
                        and
                        st_isvalid(cubedash.dataset_spatial.footprint)
                group by cubedash.dataset_spatial.product_ref,
                        cubedash.dataset_spatial.region_code,
                        st_srid(cubedash.dataset_spatial.footprint)
            )
            insert into cubedash.region (product_ref, region_code, footprint, count)
                select srid_groups.product_ref,
                    coalesce(srid_groups.region_code, '')                          as region_code,
                    ST_SimplifyPreserveTopology(
                            ST_Union(ST_MakeValid(srid_groups.footprint)), 0.0001) as footprint,
                    sum(srid_groups.count)                                         as count
                from srid_groups
                group by srid_groups.product_ref, srid_groups.region_code
            on conflict (product_ref, region_code)
                do update set count           = excluded.count,
                            generation_time = now(),
                            footprint       = excluded.footprint
            returning product_ref, region_code, footprint, count
                """)
            )

    @override
    def delete_product_empty_regions(self, product_id: int) -> int:
        with self.index._active_connection() as conn:
            return conn.execute(
                text(f"""
            delete from cubedash.region
            where product_ref = {product_id} and region_code not in (
                select cubedash.dataset_spatial.region_code
                from cubedash.dataset_spatial
                where cubedash.dataset_spatial.product_ref = {product_id}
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
                    func.min(DatasetSpatial.center_time),
                    func.max(DatasetSpatial.center_time),
                    func.count(),
                ).where(DatasetSpatial.product_ref == product_id)
            )
        return rows[0] if rows else None

    @override
    def product_time_summary(
        self, product_id: int, start_day: date, period: str
    ) -> Row | None:
        with self.index._active_connection() as conn:
            rows = conn.run_query(
                select(TimeOverview).where(
                    and_(
                        TimeOverview.product_ref == product_id,
                        TimeOverview.start_day == start_day,
                        TimeOverview.period_type == period,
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
        # Calculate the bounding box on the server, it's far more efficient

        # The Cubedash Product (which maps to a STAC Collection) doesn't have
        # any bounding box or geometry attached, all the geometries are in the
        # TimeOverview table, grouped by different `period_types`. In this case
        # we use the `period_type=="all"` to get the one that covers all time.
        collection_bbox = func.Box2D(
            # TODO: reinstate ST_Transform once possible
            func.cubedash.safe_transform(TimeOverview.footprint_geometry, 4326)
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
                ODC_PRODUCT.definition,
                ProductSpatial.name,
                case(
                    (func.ST_XMin(collection_bbox).is_(None), None), else_=bbox_array
                ).label("bbox"),
                ProductSpatial.time_earliest,
                ProductSpatial.time_latest,
            )
            .select_from(TimeOverview)
            .join(ProductSpatial, ProductSpatial.id == TimeOverview.product_ref)
            .join(ODC_PRODUCT, ProductSpatial.name == ODC_PRODUCT.name)
            .where(TimeOverview.period_type == "all")
        )
        if name:
            query = query.where(ProductSpatial.name == name)

        if bbox:
            query = query.where(
                TimeOverview.footprint_geometry.intersects(func.ST_MakeEnvelope(*bbox))
            )

        if time:
            query = query.where(
                tz_aware(time[0]) <= ProductSpatial.time_latest,
                ProductSpatial.time_earliest <= tz_aware(time[1]),
            )

        if q:
            title = SimpleDocField(
                name="title",
                description="product title",
                alchemy_column=ODC_PRODUCT.definition,
                indexed=False,
                offset=("metadata", "title"),
            )

            description = SimpleDocField(
                name="description",
                description="product description",
                alchemy_column=ODC_PRODUCT.definition,
                indexed=False,
                offset=("description",),
            )

            expressions = []
            for value in q:
                expressions.extend(
                    [
                        title.alchemy_expression.icontains(value),
                        description.alchemy_expression.icontains(value),
                        ODC_PRODUCT.name.icontains(value),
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
                text("select max(added) from odc.dataset;")
            )
            if latest_arrival_date is None:
                raise EmptyDbError()

            datasets_since_date = (latest_arrival_date - period_length).date()

            # shouldn't this be getting from odc.dataset combined with dataset_spatial?
            # no point returning datasets that have been added in the odc database but not the cubedash one
            return conn.execute(
                text("""
                    select
                    date_trunc('day', added) as arrival_date,
                    (select name from odc.product where id = d.product_ref) product_name,
                    count(*),
                    (array_agg(id))[0:3]
                    from odc.dataset d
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
                select(TimeOverview.start_day).where(
                    and_(
                        TimeOverview.product_ref == product_id,
                        TimeOverview.period_type == period,
                    )
                )
            )

    @override
    def linked_products_search(
        self, product_id: int, sample_sql: str, direction: str
    ) -> Row | None:
        from_ref, to_ref = "source_dataset_ref", "derived_dataset_ref"
        if direction == "derived":
            to_ref, from_ref = from_ref, to_ref

        with self.index._active_connection() as conn:
            rows = conn.run_query(
                text(f"""
                with datasets as (
                    select id from odc.dataset {sample_sql}
                    where product_ref={product_id}
                    and archived is null
                ),
                linked_datasets as (
                    select distinct {from_ref} as linked_dataset_ref
                    from odc.dataset_lineage
                    inner join datasets d on d.id = {to_ref}
                ),
                linked_products as (
                    select distinct product_ref
                    from odc.dataset
                    inner join linked_datasets on id = linked_dataset_ref
                    where archived is null
                )
                select array_agg(name order by name)
                from odc.product
                inner join linked_products sp on id = product_ref;
            """)
            )
            return rows[0] if rows else None

    @override
    def product_region_summary(self, product_id: int) -> Sequence[Row]:
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(
                    Region.region_code,
                    Region.count,
                    Region.generation_time,
                    Region.footprint,
                )
                .where(Region.product_ref == product_id)
                .order_by(Region.region_code)
            )

    @override
    def dataset_footprint_region(self, dataset_id: UUID) -> Row | None:
        with self.index._active_connection() as conn:
            rows = conn.run_query(
                select(
                    func.ST_Transform(DatasetSpatial.footprint, 4326).label(
                        "footprint"
                    ),
                    DatasetSpatial.region_code,
                ).where(DatasetSpatial.id == dataset_id)
            )
            return rows[0] if rows else None

    @override
    def latest_dataset_added_time(self, product_id: int) -> datetime:
        # DATASET_SPATIAL doesn't keep track of when the dataset was indexed,
        # so we have to get that info from ODC_DATASET
        # join might not be necessary
        with self.index._active_connection() as conn:
            return conn.run_scalar_query(
                select(func.max(ODC_DATASET.added))
                .select_from(DatasetSpatial)
                .join(ODC_DATASET, onclause=DatasetSpatial.id == ODC_DATASET.id)
                .where(DatasetSpatial.product_ref == product_id)
            )

    @override
    def update_product_refresh_timestamp(
        self, product_id: int, refresh_timestamp: datetime
    ) -> Result:
        with self.index._active_connection() as conn:
            return conn.execute(
                update(ProductSpatial)
                .where(ProductSpatial.id == product_id)
                .where(
                    or_(
                        ProductSpatial.last_successful_summary.is_(None),
                        ProductSpatial.last_successful_summary < refresh_timestamp,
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
                        if field.type_name != "datetime"
                        else (
                            func.every(
                                cast(field.alchemy_expression, TIMESTAMP(timezone=True))
                                == field_values[field_name]
                            )
                        ).label(field_name)
                        for field_name, field in candidate_fields
                    ]
                )
                .select_from(ODC_DATASET)
                .where(ODC_DATASET.id.in_([r for (r,) in sample_ids]))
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
                    func.array_agg(ODC_DATASET.uri).label("uris"),
                )
                .where(
                    and_(
                        ODC_DATASET.product_ref == product.id,
                        ODC_DATASET.archived.is_(None),
                    )
                )
                .limit(sample_size)
            )
            queries.append(subquery)

        if queries:  # Don't run invalid SQL on empty database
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
            select(ODC_DATASET)
            .select_from(DatasetSpatial)
            .join(ODC_DATASET, DatasetSpatial.id == ODC_DATASET.id)
            .where(DatasetSpatial.region_code == bindparam("region_code", region_code))
            .where(DatasetSpatial.product_ref == bindparam("product_ref", product.id))
        )
        if time_range:
            query = query.where(
                DatasetSpatial.center_time > bindparam("from_time", time_range.begin)
            ).where(DatasetSpatial.center_time < bindparam("to_time", time_range.end))
        query = (
            query.order_by(DatasetSpatial.center_time.desc())
            .limit(bindparam("limit", limit))
            .offset(bindparam("offset", offset))
        )
        with self.index._active_connection() as conn:
            return (
                self.index.datasets._sqldataset_to_dataset(res)
                for res in conn.run_query(query, orm=True, orm_scalars=True)
            )

    @override
    def products_by_region(
        self, region_code: str, time_range: Range | None, limit: int, offset: int = 0
    ) -> Generator[int]:
        query = (
            select(DatasetSpatial.product_ref)
            .distinct()
            .where(DatasetSpatial.region_code == bindparam("region_code", region_code))
        )
        if time_range:
            query = query.where(
                DatasetSpatial.center_time > bindparam("from_time", time_range.begin)
            ).where(DatasetSpatial.center_time < bindparam("to_time", time_range.end))

        query = (
            query.order_by(DatasetSpatial.product_ref)
            .limit(bindparam("limit", limit))
            .offset(bindparam("offset", offset))
        )
        with self.index._active_connection() as conn:
            return (res.product_ref for res in conn.run_query(query))

    @override
    def delete_datasets(
        self, product_id: int, after_date: datetime | None = None, full: bool = False
    ) -> int:
        with self.index._active_connection() as conn:
            # Forcing? Check every other dataset for removal, so we catch manually-deleted rows from the table.
            if full:
                return conn.execute(
                    delete(DatasetSpatial)
                    .where(DatasetSpatial.product_ref == product_id)
                    .where(
                        ~DatasetSpatial.id.in_(
                            select(ODC_DATASET.id).where(
                                ODC_DATASET.product_ref == product_id
                            )
                        )
                    )
                ).rowcount

            # Remove any archived datasets from our spatial table.
            archived_datasets = (
                select(ODC_DATASET.id)
                .select_from(ODC_DATASET)
                .where(
                    and_(
                        ODC_DATASET.archived.isnot(None),
                        ODC_DATASET.product_ref == product_id,
                    )
                )
            )
            if after_date is not None:
                archived_datasets = archived_datasets.where(
                    ODC_DATASET.updated
                    > after_date  # updated should also capture added time
                )

            return conn.execute(
                delete(DatasetSpatial).where(DatasetSpatial.id.in_(archived_datasets))
            ).rowcount

    @override
    def upsert_datasets(
        self,
        product_id: int,
        column_values: dict[str, Label],
        after_date: datetime | None,
    ) -> int:
        column_values["id"] = ODC_DATASET.id  # type: ignore[assignment]
        column_values["product_ref"] = ODC_DATASET.product_ref  # type: ignore[assignment]
        only_where = [
            ODC_DATASET.product_ref
            == bindparam("product_ref", product_id, type_=SmallInteger),
            ODC_DATASET.archived.is_(None),
        ]
        if after_date is not None:
            only_where.append(
                ODC_DATASET.updated
                > after_date  # updated should also capture added time
            )
        with self.index._active_connection() as conn:
            stmt = insert(DatasetSpatial).from_select(
                list(column_values.keys()),
                select(*column_values.values()).where(and_(*only_where)),
            )
            return conn.execute(
                stmt.on_conflict_do_update(index_elements=["id"], set_=stmt.excluded)
            ).rowcount

    @override
    def synthesize_dataset_footprint(self, rows: Sequence[tuple], shapes: dict) -> int:
        with self.index._active_connection() as conn:
            return conn.execute(
                update(DatasetSpatial)
                .where(DatasetSpatial.id == bindparam("dataset_id"))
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
        geom = func.ST_Transform(DatasetSpatial.footprint, 4326)
        return {
            "collection_id": DatasetSpatial.product_ref,
            "collection": (
                select(ODC_PRODUCT.name)
                .where(ODC_PRODUCT.id == DatasetSpatial.product_ref)
                .scalar_subquery()
            ),
            "datetime": DatasetSpatial.center_time,
            "creation_time": DatasetSpatial.creation_time,
            "geometry": geom,
            "bbox": func.Box2D(geom).cast(String),
            "region_code": DatasetSpatial.region_code,
            "id": DatasetSpatial.id,
        }

    @override
    def spatial_select_query(
        self, clauses: Sequence[Label | ClauseElement], full: bool = False
    ) -> Select:
        query = select(*clauses)  # type: ignore[arg-type]
        if full:
            return query.select_from(DatasetSpatial).join(
                ODC_DATASET, onclause=ODC_DATASET.id == DatasetSpatial.id
            )
        return query.select_from(DatasetSpatial)

    @override
    def select_spatial_stats(self) -> Sequence[Row]:
        with self.index._active_connection() as conn:
            return conn.run_query(
                select(
                    SpatialQualityStats.product_ref.label("product_ref"),
                    SpatialQualityStats.count,
                    SpatialQualityStats.missing_footprint,
                    SpatialQualityStats.footprint_size,
                    SpatialQualityStats.footprint_stddev,
                    SpatialQualityStats.missing_srid,
                    SpatialQualityStats.has_file_size,
                    SpatialQualityStats.has_region,
                )
            )

    @override
    @catch_timeout
    def schema_compatible_info(self, for_writing_operations_too=False):
        """
        Schema compatibility information
        postgis version, if schema has the latest changes
        (optional: and has updated column).
        """
        with self.engine.begin() as conn:
            return (
                _schema.get_postgis_versions(conn),
                _schema.is_compatible_schema(
                    conn,
                    "odc.dataset",  # is there an ODC_DATASET.fullname equivalent?
                    for_writing_operations_too,
                ),
            )

    @override
    @catch_timeout
    def create_schema(self) -> bool:
        # Ensure ODC roles exist (roles were formerly optional but not using them is now deprecated)
        with self.engine.connect() as conn:
            if not has_roles(conn, ["odc_user", "odc_manage", "odc_admin"]):
                _LOG.error(
                    "Default datacube users do not exist. Please run 'datacube system init'"
                )
                return False
        # Create schema if necessary and ensure it is owned by odc_admin
        if not self.schema_initialised():
            with self.engine.connect() as conn:
                create_schema(conn, CUBEDASH_SCHEMA, if_exists=False, owner="odc_admin")
        else:
            owner = self.run_scalar_query(
                text(
                    "select pg_catalog.pg_get_userbyid(nspowner) from pg_catalog.pg_namespace "
                    f"where nspname='{CUBEDASH_SCHEMA}'"
                )
            )
            if owner != "odc_admin":
                self.execute(text(f"alter schema {CUBEDASH_SCHEMA} owner to odc_admin"))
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
            self.engine.connect() as conn,
            as_role(conn, "odc_manage") as rw_conn,
        ):
            _schema.refresh_supporting_views(rw_conn, concurrently=concurrently)

    @lru_cache()
    @override
    @catch_timeout
    def get_srid_name(self, srid: int):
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
                DatasetSpatial.center_time
            ),
            DatasetSpatial.product_ref
            == (
                select(ODC_PRODUCT.id).where(ODC_PRODUCT.name == product_name)
            ).scalar_subquery(),
            or_(
                func.st_isvalid(DatasetSpatial.footprint).is_(True),
                func.st_isvalid(DatasetSpatial.footprint).is_(None),
            ),
        )

    @override
    def srid_summary(self, where_clause: ColumnElement) -> Row | None:
        select_by_srid = (
            select(
                func.ST_SRID(DatasetSpatial.footprint).label("srid"),
                func.count().label("dataset_count"),
                func.ST_Transform(
                    func.ST_Union(DatasetSpatial.footprint),
                    FOOTPRINT_SRID_EXPRESSION,
                    type_=Geometry(),
                ).label("footprint_geometry"),
                func.sum(DatasetSpatial.size_bytes).label("size_bytes"),
                func.max(DatasetSpatial.creation_time).label(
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
                    # do we still need .c. notation here?
                    func.sum(select_by_srid.c.dataset_count).label("dataset_count"),
                    func.array_agg(select_by_srid.c.srid).label("srids"),
                    func.sum(select_by_srid.c.size_bytes).label("size_bytes"),
                    func.ST_Union(
                        func.ST_MakeValid(select_by_srid.c.footprint_geometry),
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
                        DatasetSpatial.center_time.op("AT TIME ZONE")(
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
                select(DatasetSpatial.region_code.label("region_code"), func.count())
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
                select(SpatialRefSys.srid)
                .where(func.lower(SpatialRefSys.auth_name) == auth_name.lower())
                .where(SpatialRefSys.auth_srid == int(auth_srid))
                .scalar_subquery()
            )
        return func.coalesce(
            case(
                (
                    # If matches shorthand code: eg. "epsg:1234"
                    spatial_ref.op("~")(r"^[A-Za-z0-9]+:[0-9]+$"),
                    select(SpatialRefSys.srid)
                    .where(
                        func.lower(SpatialRefSys.auth_name)
                        == func.lower(func.split_part(spatial_ref, ":", 1))
                    )
                    .where(
                        SpatialRefSys.auth_srid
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
                    select(SpatialRefSys.srid)
                    .where(
                        func.lower(SpatialRefSys.auth_name)
                        == func.lower(
                            func.substring(
                                spatial_ref,
                                r'AUTHORITY\["([a-zA-Z0-9]+)", *"[0-9]+"\]\]$',
                            )
                        )
                    )
                    .where(
                        SpatialRefSys.auth_srid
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
            # Is this still relevant for postgis?
            case(
                (
                    projection["datum"].astext == "GDA94",
                    select(SpatialRefSys.srid)
                    .where(func.lower(SpatialRefSys.auth_name) == "epsg")
                    .where(
                        SpatialRefSys.auth_srid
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
                select(ODC_DATASET.id, ODC_DATASET.product_ref, *columns)
                .where(
                    and_(
                        ODC_DATASET.product_ref
                        == bindparam("product_ref", product_id, type_=SmallInteger),
                        ODC_DATASET.archived.is_(None),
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
                .where(ODC_DATASET.product_ref == product.id)
                .where(ODC_DATASET.archived.is_(None))
                .limit(1)
            )
        return rows[0] if rows else None
