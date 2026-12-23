from __future__ import annotations

import pytest

from cubedash.summary import ItemSort

TYPE_CHECKING = False
if TYPE_CHECKING:
    from typing import Any

    from cubedash.summary import SummaryStore

pytestmark = pytest.mark.usefixtures("auto_odc_db")

FILTER = {"op": "=", "args": [{"property": "region_code"}, "1_2"]}
SORT = [{"field": "id", "direction": "asc"}]


@pytest.mark.parametrize(
    ("search_args", "expect_join"),
    (
        ({"full_dataset": True}, False),
        ({"full_dataset": True, "order": ItemSort.UNSORTED}, False),
        ({"full_dataset": True, "order": ItemSort.RECENTLY_ADDED}, True),
        ({"full_dataset": True, "filter_cql": FILTER}, True),
        ({"full_dataset": False, "filter_cql": FILTER}, True),
        ({"full_dataset": False, "order": SORT}, True),
    ),
)
def test_item_search_joins_dataset_table_when_needed(
    summary_store: SummaryStore,
    monkeypatch: pytest.MonkeyPatch,
    search_args: dict[str, Any],
    expect_join: bool,
) -> None:
    queries = []

    def capture(query):
        queries.append(str(query))
        return []

    monkeypatch.setattr(summary_store.e_index, "run_query", capture)
    assert list(summary_store.search_items(**search_args)) == []

    [query] = queries
    assert (" JOIN " in query) == expect_join
