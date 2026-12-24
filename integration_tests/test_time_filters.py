from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy import select
from sqlalchemy.dialects import postgresql

TYPE_CHECKING = False
if TYPE_CHECKING:
    from sqlalchemy import ClauseElement

    from cubedash.summary import SummaryStore

pytestmark = pytest.mark.usefixtures("auto_odc_db")

BEGIN = datetime(2021, 12, 1, tzinfo=UTC)
END = datetime(2021, 12, 2, tzinfo=UTC)


def _assert_plain_bounds(clause: ClauseElement) -> None:
    sql = str(clause.compile(dialect=postgresql.dialect()))
    assert "center_time BETWEEN" in sql
    assert "tstzrange" not in sql


def test_summary_time_filter_can_use_index(summary_store: SummaryStore) -> None:
    _assert_plain_bounds(
        summary_store.e_index.summary_where_clause("any_product", BEGIN, END)
    )


def test_search_time_filter_can_use_index(summary_store: SummaryStore) -> None:
    fields = summary_store.e_index.dataset_spatial_field_exprs()
    _assert_plain_bounds(
        summary_store._add_fields_to_query(
            select(fields["id"]),
            fields,
            product_names=None,
            time=(BEGIN, END),
            bbox=None,
            intersects=None,
            dataset_ids=None,
        )
    )
