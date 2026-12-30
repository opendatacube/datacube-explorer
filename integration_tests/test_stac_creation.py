from datetime import datetime
from unittest.mock import patch

import pytest
from datacube.testutils import mk_sample_dataset
from odc.geo.geobox import GeoBox

from cubedash import _model
from cubedash.summary._stores import DatasetItem


@pytest.mark.parametrize("created", [None, "2024-05-02T11:30:00Z", "absent"])
def test_item_creation_date(created):
    timestamp = "2024-05-01T10:00:00Z"
    dataset = mk_sample_dataset(
        [],
        timestamp=timestamp,
        eo3=True,
        geobox=GeoBox.from_bbox((30, -3, 31, -2), crs="EPSG:4326", resolution=0.1),
    )
    dataset.metadata_doc["$schema"] = "https://schemas.opendatacube.org/dataset"
    grid = dataset.metadata_doc["grids"]["default"]
    grid["shape"] = list(grid["shape"])
    grid["transform"] = list(grid["transform"])
    dataset.metadata_doc["crs"] = "EPSG:4326"
    if created != "absent":
        dataset.properties["odc:processing_datetime"] = created
    record = DatasetItem(
        dataset_id=dataset.id,
        product_name=dataset.product.name,
        bbox=None,
        geometry=None,
        region_code="test",
        creation_time=datetime.fromisoformat(timestamp),
        center_time=datetime.fromisoformat(timestamp),
        odc_dataset=dataset,
    )
    app = _model.create_app({"TESTING": True})
    with patch.object(_model.STORE, "get_item", return_value=record):
        response = app.test_client().get(
            f"/stac/collections/{record.product_name}/items/{record.dataset_id}"
        )
    assert response.status_code == 200
    properties = response.get_json()["properties"]
    assert properties["datetime"] == timestamp
    if created is None or created == "absent":
        assert "created" not in properties
    else:
        assert properties["created"] == created
