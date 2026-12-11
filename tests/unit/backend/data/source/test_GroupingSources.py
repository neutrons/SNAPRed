from pathlib import Path
from unittest import mock

import pytest
from util.instrumentDonors_helpers import mockInstrumentDonors

from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.GroupingSources import (
    LOADER,
    GroupingDataCache,
    GroupingFileSource,
    GroupingLocation,
    groupingWorkspaceName,
)
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.meta.Config import Config
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng

STATE = "0123456789abcdef"


def item(scheme="Column", runNumber="12345", useLiteMode=False, **kwargs) -> GroceryListItem:
    return GroceryListItem(
        workspaceType="grouping", runNumber=runNumber, useLiteMode=useLiteMode, groupingScheme=scheme, **kwargs
    )


class FakeADS:
    def __init__(self, *names):
        self.names = set(names)

    def workspaceDoesExist(self, name):
        return name in self.names


def dataService(state=STATE):
    service = mock.Mock()
    service.generateStateId.return_value = (state, mock.sentinel.detectorState)
    service.groupingDefinitionPath.side_effect = lambda _runNumber, useLiteMode, scheme: Path(
        f"/{scheme}.{'lite' if useLiteMode else 'native'}"
    )
    return service


def location(workspace="ws", state=STATE) -> GroupingLocation:
    return GroupingLocation(workspace=workspace, stateId=state)


class TestWorkspaceName:
    @pytest.mark.parametrize("useLiteMode", [False, True])
    def test_name(self, useLiteMode):
        resolution = "lite" if useLiteMode else "native"
        assert (
            groupingWorkspaceName("Column", "12345", useLiteMode)
            == f"__{Config['grouping.workspacename.' + resolution]}_Column_12345"
        )

    @pytest.mark.parametrize("useLiteMode", [False, True])
    def test_lite_scheme(self, useLiteMode):
        assert groupingWorkspaceName("Lite", "12345", useLiteMode) == wng.liteDataMap().build()


class TestGroupingFileSource:
    def source(self, state=STATE, grocer=None, donors=None):
        return GroupingFileSource(
            Resolution.NATIVE, dataService(state), grocer or mock.Mock(), donors or mockInstrumentDonors()
        )

    def test_kind(self):
        s = self.source()
        assert s.kind == DataSourceKind.GROUPING_FILE
        assert s.product == Product.GROUPING
        assert s.available(item())
        assert not s.exclusiveFor(item())

    @pytest.mark.parametrize("useLiteMode", [False, True])
    def test_locate(self, useLiteMode):
        # The state is read once, when the grouping is located.  The definition is not looked up.
        s = self.source()
        assert s.locate(item(useLiteMode=useLiteMode)) == GroupingLocation(
            workspace=groupingWorkspaceName("Column", "12345", useLiteMode), stateId=STATE
        )
        s.dataService.generateStateId.assert_called_once_with("12345")
        s.dataService.groupingDefinitionPath.assert_not_called()

    def test_load_unknown_scheme(self):
        # Before anything is loaded: not even an instrument donor.
        s = self.source()
        s.dataService.groupingDefinitionPath.side_effect = RuntimeError("not in the native grouping map")
        with pytest.raises(RuntimeError, match=r"not in the native grouping map"):
            s.loadFrom(item("Bank"), location())
        s.instrumentDonors.fetch.assert_not_called()

    @pytest.mark.parametrize("useLiteMode", [False, True])
    def test_load_with_an_instrument_donor(self, useLiteMode):
        grocer = mock.Mock()
        grocer.executeRecipe.return_value = {"result": True, "loader": LOADER, "workspace": "ws"}
        s = self.source(grocer=grocer)
        data = s.loadFrom(item(useLiteMode=useLiteMode), location())
        s.dataService.groupingDefinitionPath.assert_called_once_with("12345", useLiteMode, "Column")
        # A lite-mode grouping gets a lite-mode donor.
        s.instrumentDonors.fetch.assert_called_once_with("12345", useLiteMode)
        grocer.executeRecipe.assert_called_once_with(
            filename=f"/Column.{'lite' if useLiteMode else 'native'}",
            workspace="ws",
            loader=LOADER,
            instrumentPropertySource="InstrumentDonor",
            instrumentSource="donor",
        )
        assert (data.workspace, data.loader, data.provenance) == ("ws", LOADER, [DataSourceKind.GROUPING_FILE])

    def test_load_with_the_item_instrument(self):
        grocer = mock.Mock()
        grocer.executeRecipe.return_value = {"result": True, "loader": LOADER, "workspace": "ws"}
        s = self.source(grocer=grocer)
        s.loadFrom(item(instrumentPropertySource="InstrumentFilename", instrumentSource="/instrument.xml"), location())
        s.instrumentDonors.fetch.assert_not_called()
        kwargs = grocer.executeRecipe.call_args.kwargs
        assert (kwargs["instrumentPropertySource"], kwargs["instrumentSource"]) == (
            "InstrumentFilename",
            "/instrument.xml",
        )


class TestGroupingDataCache:
    def cache(self, *resident):
        ops = FakeADS(*resident)
        ops.deleteWorkspaceUnconditional = mock.Mock()
        return GroupingDataCache(ops)

    def test_key_is_the_state(self):
        c = self.cache()
        # The key is read from the location: the state is not read again.
        assert c.key(item(runNumber="1"), location()) == ("Column", STATE, False)
        assert c.key(item(runNumber="1"), location()) == c.key(item(runNumber="2"), location())
        assert c.key(item(), location(state="other")) != c.key(item(), location())
        assert c.key(item(useLiteMode=True), location()) != c.key(item(useLiteMode=False), location())
        assert c.key(item("Bank"), location()) != c.key(item("Column"), location())

    def test_not_cached(self):
        c = self.cache()
        assert c.lookup(item(), location("ws")) == ("ws", False)
        assert c.entries == {}

    def test_recorded_and_resident(self):
        c = self.cache("ws")
        c.record(item(), location("ws"), "ws")
        assert c.lookup(item(), location("ws")) == ("ws", True)
        assert c.cachedWorkspaces() == ["ws"]

    def test_another_run_of_the_same_state(self):
        c = self.cache("ws_first_run")
        c.record(item(runNumber="1"), location("ws_first_run"), "ws_first_run")
        assert c.lookup(item(runNumber="2"), location("ws_second_run")) == ("ws_first_run", True)

    def test_recorded_but_not_resident(self):
        # The cached name is kept: the workspace is reloaded under that name.
        c = self.cache()
        c.record(item(runNumber="1"), location("ws_first_run"), "ws_first_run")
        assert c.lookup(item(runNumber="2"), location("ws_second_run")) == ("ws_first_run", False)

    def test_resident_but_not_recorded(self):
        # A resident workspace of that name may have been loaded for another state: it is not reused.
        c = self.cache("ws")
        assert c.lookup(item(), location("ws")) == ("ws", False)
        assert c.entries == {}

    def test_another_state_replaces_the_workspace(self):
        # Live data: the state changes, but the name of the grouping does not.
        c = self.cache("ws")
        c.record(item(), location("ws", state="A"), "ws")
        assert c.lookup(item(), location("ws", state="B")) == ("ws", False)
        c.record(item(), location("ws", state="B"), "ws")
        # The load for state B replaced the grouping of state A.
        assert c.lookup(item(), location("ws", state="A")) == ("ws", False)
        assert c.entries == {("Column", "B", False): "ws"}

    def test_before_load(self):
        # The workspace that is about to be loaded is deleted first: a loader does not replace it.
        c = self.cache("ws")
        c.record(item(), location("ws", state="A"), "ws")
        c.beforeLoad(item(), location("ws", state="B"))
        c.workspaceOps.deleteWorkspaceUnconditional.assert_called_once_with("ws")
        assert c.entries == {}

    def test_discard(self):
        c = self.cache("ws")
        c.record(item(), location("ws"), "ws")
        c.discard("ws")
        c.workspaceOps.deleteWorkspaceUnconditional.assert_called_once_with("ws")
        assert c.entries == {}

    def test_rebuild(self):
        c = self.cache("ws_resident")
        c.record(item("Column"), location("ws_resident"), "ws_resident")
        c.record(item("Bank"), location("ws_deleted"), "ws_deleted")
        c.rebuild()
        assert c.entries == {("Column", STATE, False): "ws_resident"}
        assert c.cachedWorkspaces() == ["ws_resident"]
