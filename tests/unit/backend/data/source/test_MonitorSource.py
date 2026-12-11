from pathlib import Path
from unittest import mock

import pytest

from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.MonitorSource import LOADER, MonitorLocation, MonitorSource, monitorName
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng


def item(useLiteMode=False) -> GroceryListItem:
    return GroceryListItem(workspaceType="neutron", runNumber="12345", useLiteMode=useLiteMode)


def source(filePath="/IPTS-1/nexus/SNAP_12345.nxs.h5") -> MonitorSource:
    dataService = mock.Mock()
    dataService.createNeutronFilePath.return_value = None if filePath is None else Path(filePath)
    grocer = mock.Mock()
    grocer.executeRecipe.return_value = {"result": True, "loader": LOADER, "workspace": "ws"}
    return MonitorSource(dataService, grocer)


def test_name():
    assert monitorName("12345") == wng.monitor().runNumber("12345").build()


def test_kind():
    s = source()
    assert s.kind == DataSourceKind.NEXUS_FILE
    assert s.product == Product.MONITOR
    assert s.provides == Resolution.NATIVE
    assert s.available(item())
    assert not s.exclusiveFor(item())


@pytest.mark.parametrize("useLiteMode", [False, True])
def test_locate(useLiteMode):
    # Always the native file.
    s = source()
    assert s.locate(item(useLiteMode)) == MonitorLocation(
        workspace=monitorName("12345"), filePath=Path("/IPTS-1/nexus/SNAP_12345.nxs.h5")
    )
    s.dataService.createNeutronFilePath.assert_called_once_with("12345", False)


def test_load_from_the_native_file():
    s = source()
    data = s.loadFrom(item(), MonitorLocation(workspace="ws", filePath=Path("/IPTS-1/nexus/SNAP_12345.nxs.h5")))
    s.grocer.executeRecipe.assert_called_once_with("/IPTS-1/nexus/SNAP_12345.nxs.h5", "ws", LOADER)
    assert (data.workspace, data.loader, data.provenance) == ("ws", LOADER, [DataSourceKind.NEXUS_FILE])


def test_no_ipts_directory():
    # The run is checked when it is located: before any cache lookup.
    s = source(filePath=None)
    with pytest.raises(RuntimeError, match=r"Cannot find IPTS directory for run '12345'"):
        s.locate(item())
