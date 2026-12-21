from contextlib import ExitStack
from unittest import mock

import pytest
from mantid.simpleapi import CreateEmptyTableWorkspace, CreateSingleValuedWorkspace, DeleteWorkspace, mtd
from util.Config_helpers import Config_override

from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.data.source.DataCache import (
    DataCache,
    ResidentDataCache,
    ResidentOnlyDataCache,
    SingleEntryDataCache,
    UncachedDataCache,
)
from snapred.backend.data.source.DataResolver import DataResolver
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.DataSourceRegistry import DataSourceRegistry
from snapred.backend.data.source.NamedDataSource import DataLocation, NamedDataSource
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.backend.recipe.algorithm.MantidSnapper import MantidSnapper
from snapred.meta.Config import Config

K = DataSourceKind
P = Product.DIFFCAL_MASK


class FakeSource(NamedDataSource):
    def __init__(self, kind, name, exclusive=False, available=True, table=False, alsoLoads=None, fails=False):
        super().__init__(provides=Resolution.NATIVE, product=P)
        self._kind, self._name, self._exclusive, self._available, self._table = (
            kind,
            name,
            exclusive,
            available,
            table,
        )
        self._alsoLoads, self._fails = alsoLoads, fails
        self.loads = []
        self.locates = 0

    @property
    def kind(self):
        return self._kind

    def exclusiveFor(self, item):  # noqa: ARG002
        return self._exclusive

    def available(self, item):  # noqa: ARG002
        return self._available

    def locate(self, item):  # noqa: ARG002
        self.locates += 1
        return DataLocation(workspace=self._name) if self._name is not None else None

    def loadFrom(self, item, location):  # noqa: ARG002
        outputWorkspace = location.workspace
        self.loads.append(outputWorkspace)
        if self._table:
            CreateEmptyTableWorkspace(OutputWorkspace=outputWorkspace)
        else:
            CreateSingleValuedWorkspace(OutputWorkspace=outputWorkspace)
        alsoLoaded = []
        if self._alsoLoads is not None:
            CreateSingleValuedWorkspace(OutputWorkspace=self._alsoLoads)
            alsoLoaded = [self._alsoLoads]
        if self._fails:
            # A partial result, as from a load whose validation fails.
            raise RuntimeError("the load failed")
        return self._sourced(outputWorkspace, f"load:{self.kind}", alsoLoaded=alsoLoaded)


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
            registry = DataSourceRegistry(Resolution.NATIVE, sources, P)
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
    # The data is located once per fetch.
    assert record.locates == 1


def test_exclusive_source_wins(workspaceOps, resolver):
    record = FakeSource(K.CALIBRATION_VERSION, "ws_record")
    file = FakeSource(K.CALIBRATION_FILE, "ws_file", exclusive=True)
    workspaceOps[1].extend(["ws_record", "ws_file"])
    r = resolver([file, record], ["calibrationVersion", "calibrationFile"])
    assert r.resolve(item()).workspace == "ws_file"
    assert record.loads == []


def test_exclusive_source_not_configured_is_an_error(workspaceOps, resolver):
    # The item requires the file source: the version source must not stand in for it.
    record = FakeSource(K.CALIBRATION_VERSION, "ws_record")
    file = FakeSource(K.CALIBRATION_FILE, "ws_file", exclusive=True)
    workspaceOps[1].extend(["ws_record", "ws_file"])
    r = resolver([file, record], ["calibrationVersion"])
    with pytest.raises(
        RuntimeError,
        match=r"configuration error: the 'calibrationFile' source of native diffcalMask data is required "
        r"for run '12345', but 'dataSources.diffcalMask.native' does not list it",
    ):
        r.resolve(item())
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


def test_failed_load_is_not_reused(workspaceOps, resolver):
    ops, created = workspaceOps
    cache = ResidentDataCache(ops)
    source = FakeSource(K.CALIBRATION_VERSION, "ws_partial", fails=True)
    created.extend(["ws_partial", "ws_companion"])
    r = resolver([source], ["calibrationVersion"], cache=cache)
    with pytest.raises(RuntimeError, match=r"the load failed"):
        r.resolve(item())
    # The partial result is removed, and is not cached:
    assert not mtd.doesExist("ws_partial")
    assert cache.cachedWorkspaces() == []
    # so that the next fetch loads it again, and fails again.
    with pytest.raises(RuntimeError, match=r"the load failed"):
        r.resolve(item())
    assert source.loads == ["ws_partial", "ws_partial"]


def test_failed_tag_removes_everything_that_was_loaded(workspaceOps, resolver):
    ops, created = workspaceOps
    cache = ResidentDataCache(ops)
    source = FakeSource(K.CALIBRATION_VERSION, "ws_main", alsoLoads="ws_companion")
    created.extend(["ws_main", "ws_companion"])
    r = resolver([source], ["calibrationVersion"], cache=cache)
    with mock.patch.object(r.provenance, "write", side_effect=RuntimeError("no tag")):
        with pytest.raises(RuntimeError, match=r"no tag"):
            r.resolve(item())
    assert not mtd.doesExist("ws_main")
    assert not mtd.doesExist("ws_companion")
    assert cache.cachedWorkspaces() == []


def test_also_loaded_is_tagged_and_cached(workspaceOps, resolver):
    ops, created = workspaceOps
    cache = ResidentDataCache(ops)
    source = FakeSource(K.CALIBRATION_VERSION, "ws_main", alsoLoads="ws_companion")
    created.extend(["ws_main", "ws_companion"])
    r = resolver([source], ["calibrationVersion"], cache=cache)
    data = r.resolve(item())
    assert data.alsoLoaded == ["ws_companion"]
    assert dataSource("ws_main") == dataSource("ws_companion") == "calibrationVersion"
    assert set(cache.cachedWorkspaces()) == {"ws_main", "ws_companion"}


def test_resident_cache_policy():
    ops = mock.Mock()
    ops.workspaceDoesExist.return_value = True
    cache = ResidentDataCache(ops)
    # A resident workspace is reused, whether or not it was loaded through the cache:
    assert cache.lookup(item(), DataLocation(workspace="ws")) == ("ws", True)
    ops.workspaceDoesExist.return_value = False
    assert cache.lookup(item(), DataLocation(workspace="ws")) == ("ws", False)
    cache.beforeLoad(item(), DataLocation(workspace="ws"))
    assert cache.cachedWorkspaces() == []
    # but only those that were loaded are its cached workspaces.
    cache.record(item(), DataLocation(workspace="ws"), "ws")
    assert cache.cachedWorkspaces() == ["ws"]
    ops.deleteWorkspaceUnconditional.assert_not_called()


def test_resident_cache_discard_and_rebuild():
    ops = mock.Mock()
    cache = ResidentDataCache(ops)
    cache.record(item(), DataLocation(workspace="ws_1"), "ws_1")
    cache.record(item(), DataLocation(workspace="ws_2"), "ws_2")
    cache.discard("ws_1")
    ops.deleteWorkspaceUnconditional.assert_called_once_with("ws_1")
    assert cache.cachedWorkspaces() == ["ws_2"]
    ops.workspaceDoesExist.return_value = False
    cache.rebuild()
    assert cache.cachedWorkspaces() == []


def test_single_entry_cache_discard_and_rebuild():
    ops = mock.Mock()
    cache = SingleEntryDataCache(ops)
    cache.record(item(), DataLocation(workspace="ws"), "ws")
    with pytest.raises(RuntimeError, match=r"holds 'ws': it cannot also hold 'ws_other'"):
        cache.record(item(), DataLocation(workspace="ws_other"), "ws_other")
    ops.workspaceDoesExist.return_value = True
    cache.rebuild()
    assert cache.cachedWorkspaces() == ["ws"]
    ops.workspaceDoesExist.return_value = False
    cache.rebuild()
    assert cache.cachedWorkspaces() == []
    cache.record(item(), DataLocation(workspace="ws"), "ws")
    cache.discard("ws")
    ops.deleteWorkspaceUnconditional.assert_called_once_with("ws")


class RenamingCache(DataCache):
    """A cache that names the data of every item as one workspace: as a cache keyed by more than the name."""

    def __init__(self, ops, name):
        self.ops = ops
        self.name = name
        self.recorded = []

    def lookup(self, item, location):  # noqa: ARG002
        return self.name, self.ops.workspaceDoesExist(self.name)

    def record(self, item, location, workspace):  # noqa: ARG002
        self.recorded.append((item.runNumber, workspace))

    def discard(self, workspace):
        self.ops.deleteWorkspaceUnconditional(workspace)

    def rebuild(self):
        pass

    def cachedWorkspaces(self):
        return [workspace for _, workspace in self.recorded]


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


def test_resident_only_cache_holds_nothing():
    ops = mock.Mock()
    ops.workspaceDoesExist.return_value = True
    cache = ResidentOnlyDataCache(ops)
    # A resident workspace is reused,
    assert cache.lookup(item(), DataLocation(workspace="ws")) == ("ws", True)
    # but a workspace that was loaded through the cache is not one of its cached workspaces.
    cache.record(item(), DataLocation(workspace="ws"), "ws")
    assert cache.cachedWorkspaces() == []


def test_uncached_cache_reuses_nothing():
    ops = mock.Mock()
    ops.workspaceDoesExist.return_value = True
    cache = UncachedDataCache(ops)
    # A resident workspace is loaded over.
    assert cache.lookup(item(), DataLocation(workspace="ws")) == ("ws", False)
    # It is deleted first: a loader does not replace a resident workspace.
    cache.beforeLoad(item(), DataLocation(workspace="ws"))
    ops.deleteWorkspaceUnconditional.assert_called_once_with("ws")
    cache.record(item(), DataLocation(workspace="ws"), "ws")
    assert cache.cachedWorkspaces() == []
    ops.deleteWorkspaceUnconditional.reset_mock()
    cache.discard("ws")
    ops.deleteWorkspaceUnconditional.assert_called_once_with("ws")
