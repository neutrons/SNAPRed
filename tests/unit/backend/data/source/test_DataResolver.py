from contextlib import ExitStack
from unittest import mock

import pytest
from mantid.simpleapi import CreateEmptyTableWorkspace, CreateSingleValuedWorkspace, DeleteWorkspace, mtd
from util.Config_helpers import Config_override

from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.data.source.DataCache import DataCache, ResidentDataCache, SingleEntryDataCache
from snapred.backend.data.source.DataResolver import DataResolver
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.DataSourceRegistry import DataSourceRegistry
from snapred.backend.data.source.NamedDataSource import NamedDataSource
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.backend.recipe.algorithm.MantidSnapper import MantidSnapper
from snapred.meta.Config import Config

K = DataSourceKind
P = Product.DIFFCAL_MASK


class FakeSource(NamedDataSource):
    def __init__(self, kind, name, exclusive=False, available=True, table=False):
        super().__init__(provides=Resolution.NATIVE, product=P)
        self._kind, self._name, self._exclusive, self._available, self._table = (
            kind,
            name,
            exclusive,
            available,
            table,
        )
        self.loads = []

    @property
    def kind(self):
        return self._kind

    def exclusiveFor(self, item):  # noqa: ARG002
        return self._exclusive

    def available(self, item):  # noqa: ARG002
        return self._available

    def outputName(self, item):  # noqa: ARG002
        return self._name

    def load(self, item, outputWorkspace):  # noqa: ARG002
        self.loads.append(outputWorkspace)
        if self._table:
            CreateEmptyTableWorkspace(OutputWorkspace=outputWorkspace)
        else:
            CreateSingleValuedWorkspace(OutputWorkspace=outputWorkspace)
        return self._sourced(outputWorkspace, f"load:{self.kind}")


def item(useLiteMode=False) -> GroceryListItem:
    return GroceryListItem(
        workspaceType="diffcal_mask", runNumber="12345", useLiteMode=useLiteMode, state="s", diffCalVersion=1
    )


@pytest.fixture
def workspaceOps():
    created = []
    yield WorkspaceOperations(MantidSnapper(None, "Utensils")), created
    for name in created:
        if mtd.doesExist(name):
            DeleteWorkspace(name)


@pytest.fixture
def resolver(workspaceOps):
    """Make a resolver for the sources, with the order configured for the duration of the test."""
    ops, _ = workspaceOps
    with ExitStack() as stack:

        def make(sources, order, cache=None):
            stack.enter_context(Config_override(f"dataSources.{P}.native", order))
            registry = DataSourceRegistry(Resolution.NATIVE, sources, product=P)
            return DataResolver(registry, cache or ResidentDataCache(ops), ops)

        yield make


def dataSource(workspace):
    return mtd[workspace].getRun().getLogData(f"{Config['metadata.tagPrefix']}dataSource").value


def test_first_available_source_loads_and_tags(workspaceOps, resolver):
    record = FakeSource(K.CALIBRATION_VERSION, "ws_record")
    file = FakeSource(K.CALIBRATION_FILE, "ws_file", available=False)
    workspaceOps[1].extend(["ws_record", "ws_file"])
    r = resolver([file, record], ["calibrationFile", "calibrationVersion"])
    data = r.resolve(item())
    assert data.workspace == "ws_record"
    assert data.loader == "load:calibrationVersion"
    assert data.provenance == [K.CALIBRATION_VERSION]
    assert dataSource("ws_record") == "calibrationVersion"
    assert file.loads == []


def test_exclusive_source_wins(workspaceOps, resolver):
    record = FakeSource(K.CALIBRATION_VERSION, "ws_record")
    file = FakeSource(K.CALIBRATION_FILE, "ws_file", exclusive=True)
    workspaceOps[1].extend(["ws_record", "ws_file"])
    r = resolver([file, record], ["calibrationVersion", "calibrationFile"])
    assert r.resolve(item()).workspace == "ws_file"
    assert record.loads == []


def test_resident_workspace_is_reused_with_its_provenance(workspaceOps, resolver):
    record = FakeSource(K.CALIBRATION_VERSION, "ws_record")
    workspaceOps[1].append("ws_record")
    r = resolver([record], ["calibrationVersion"])
    r.resolve(item())
    data = r.resolve(item())
    assert data.loader == "cached"
    assert data.provenance == [K.CALIBRATION_VERSION]
    assert record.loads == ["ws_record"]


def test_table_has_no_tag(workspaceOps, resolver):
    record = FakeSource(K.CALIBRATION_VERSION, "ws_table", table=True)
    workspaceOps[1].append("ws_table")
    r = resolver([record], ["calibrationVersion"])
    assert r.resolve(item()).provenance == [K.CALIBRATION_VERSION]
    # a reused table has an unknown provenance
    assert r.resolve(item()).provenance == []


def test_no_such_data(resolver):
    record = FakeSource(K.CALIBRATION_VERSION, None)
    r = resolver([record], ["calibrationVersion"])
    assert r.resolve(item()) is None
    assert record.loads == []


def test_no_source_available(resolver):
    record = FakeSource(K.CALIBRATION_VERSION, "ws", available=False)
    r = resolver([record], ["calibrationVersion"])
    with pytest.raises(RuntimeError, match=r"No source of native diffcalMask data is available for run '12345'"):
        r.resolve(item())


def test_resolution_is_checked(resolver):
    r = resolver([FakeSource(K.CALIBRATION_VERSION, "ws")], ["calibrationVersion"])
    with pytest.raises(RuntimeError, match=r"resolver of native diffcalMask data was asked for lite mode: True"):
        r.resolve(item(useLiteMode=True))


def test_single_entry_cache(workspaceOps, resolver):
    ops, created = workspaceOps
    cache = SingleEntryDataCache(ops)
    first = FakeSource(K.CALIBRATION_VERSION, "ws_first")
    created.extend(["ws_first", "ws_second"])
    r = resolver([first], ["calibrationVersion"], cache=cache)
    r.resolve(item())
    assert cache.cachedWorkspaces() == ["ws_first"]
    first._name = "ws_second"
    r.resolve(item())
    assert not mtd.doesExist("ws_first")
    assert cache.cachedWorkspaces() == ["ws_second"]
    cache.clear()
    assert not mtd.doesExist("ws_second")
    assert cache.cachedWorkspaces() == []


def test_resident_cache_policy():
    ops = mock.Mock()
    ops.workspaceDoesExist.return_value = True
    cache = ResidentDataCache(ops)
    assert cache.lookup(item(), "ws") == ("ws", True)
    ops.workspaceDoesExist.return_value = False
    assert cache.lookup(item(), "ws") == ("ws", False)
    cache.beforeLoad(item(), "ws")
    cache.record(item(), "ws")
    assert cache.cachedWorkspaces() == []


class RenamingCache(DataCache):
    """A cache that names the data of every item as one workspace: as a cache keyed by more than the name."""

    def __init__(self, ops, name):
        self.ops = ops
        self.name = name
        self.recorded = []

    def lookup(self, item, proposedName):  # noqa: ARG002
        return self.name, self.ops.workspaceDoesExist(self.name)

    def record(self, item, workspace):
        self.recorded.append((item.runNumber, workspace))


def test_cache_decides_the_name(workspaceOps, resolver):
    ops, created = workspaceOps
    created.append("ws_cached_name")
    source = FakeSource(K.CALIBRATION_VERSION, "ws_source_name")
    cache = RenamingCache(ops, "ws_cached_name")
    r = resolver([source], ["calibrationVersion"], cache=cache)
    # The source loads under the name that the cache decided.
    data = r.resolve(item())
    assert data.workspace == "ws_cached_name"
    assert mtd.doesExist("ws_cached_name")
    assert not mtd.doesExist("ws_source_name")
    assert cache.recorded == [(item().runNumber, "ws_cached_name")]
    # Then it is reused.
    data = r.resolve(item())
    assert data.workspace == "ws_cached_name"
    assert data.loader == "cached"
    assert len(cache.recorded) == 1
