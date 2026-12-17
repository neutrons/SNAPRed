from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.DataCache import DataCache
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.InstrumentDonors import InstrumentDonors
from snapred.backend.data.source.NamedDataSource import DataLocation, NamedDataSource
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.backend.data.source.SourcedData import SourcedData
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.meta.Config import Config
from snapred.meta.InternalConstants import ReservedGroupingScheme
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng

LOADER = "LoadGroupingDefinition"

#   (<grouping scheme>, stateId, useLiteMode)
GroupingKey = Tuple[str, str, bool]


def groupingWorkspaceName(groupingScheme: str, runNumber: str, useLiteMode: bool) -> WorkspaceName:
    """The name of a grouping workspace, as loaded for a run."""
    # TODO: use WNG here!
    if groupingScheme == ReservedGroupingScheme.LITE:
        return wng.liteDataMap().build()
    instr = "lite" if useLiteMode else "native"
    return f"__{Config['grouping.workspacename.' + instr]}_{groupingScheme}_{runNumber}"


@dataclass(frozen=True)
class GroupingLocation(DataLocation):
    """
    A grouping, and the state of the run that it is for.  `GroupingDataCache` keys on this state, so that a
    grouping is reused only for the state it was loaded for: `LIVE`'s state can change between updates.  The
    cache's lookup and record both use this one read of the state.  (Other reads during a load agree with it:
    the state is cached, or read from a registered workspace, which does not change during an update.)
    """

    stateId: str


class GroupingFileSource(NamedDataSource):
    """
    A grouping workspace, from the grouping-definition file of the item's grouping scheme (see
    `LocalDataService.groupingDefinitionPath`).

    Native and lite mode share this implementation: the resolution only selects which definition is found.
    """

    def __init__(self, resolution: Resolution, dataService, grocer, instrumentDonors: InstrumentDonors):
        super().__init__(provides=resolution, product=Product.GROUPING)
        self.dataService = dataService
        self.grocer = grocer
        self.instrumentDonors = instrumentDonors

    @property
    def kind(self) -> DataSourceKind:
        return DataSourceKind.GROUPING_FILE

    def available(self, item: GroceryListItem) -> bool:  # noqa: ARG002
        # A grouping scheme that has no definition is reported by the load.
        return True

    def locate(self, item: GroceryListItem) -> Optional[GroupingLocation]:
        # The definition is only looked up for a load: a cached grouping is reused without it.
        stateId, _ = self.dataService.generateStateId(item.runNumber)
        return GroupingLocation(
            workspace=groupingWorkspaceName(item.groupingScheme, item.runNumber, item.useLiteMode),
            stateId=stateId,
        )

    def loadFrom(self, item: GroceryListItem, location: GroupingLocation) -> SourcedData:
        # Before an instrument donor is fetched: a grouping scheme that has no definition fails first.
        filePath = self.dataService.groupingDefinitionPath(item.runNumber, item.useLiteMode, item.groupingScheme)
        instrumentPropertySource, instrumentSource = self.instrumentDonors.instrumentFor(item)
        data = self.grocer.executeRecipe(
            filename=str(filePath),
            workspace=location.workspace,
            loader=LOADER,
            instrumentPropertySource=instrumentPropertySource,
            instrumentSource=instrumentSource,
        )
        return self._sourced(data["workspace"], data["loader"])


class GroupingDataCache(DataCache):
    """
    The grouping workspaces, by grouping scheme, state and resolution.

    A grouping is reused for every run of the same state, under the name that it was first loaded with.  That name
    is used even when the workspace is no longer in the ADS, so that it is then reloaded under that name.

    Only a workspace that was loaded through the cache, for the same key, is reused.  A grouping's name does not
    include its state, so a resident workspace of that name may have been loaded for another state: for example,
    for live data, before its detector moved.
    """

    def __init__(self, workspaceOps: WorkspaceOperations):
        self.workspaceOps = workspaceOps
        self.entries: Dict[GroupingKey, WorkspaceName] = {}

    @staticmethod
    def key(item: GroceryListItem, location: GroupingLocation) -> GroupingKey:
        return (item.groupingScheme, location.stateId, item.useLiteMode)

    def lookup(self, item: GroceryListItem, location: GroupingLocation) -> Tuple[WorkspaceName, bool]:
        workspace = self.entries.get(self.key(item, location))
        if workspace is None:
            return location.workspace, False
        return workspace, self.workspaceOps.workspaceDoesExist(workspace)

    def beforeLoad(self, item: GroceryListItem, location: GroupingLocation):  # noqa: ARG002
        # A workspace of that name is not this key's grouping, and a loader does not replace a resident workspace.
        self.discard(location.workspace)

    def record(self, item: GroceryListItem, location: GroupingLocation, workspace: WorkspaceName):
        key = self.key(item, location)
        # The load replaced any workspace of that name: an entry of another key no longer names its grouping.
        self._forget(workspace)
        self.entries[key] = workspace

    def discard(self, workspace: WorkspaceName):
        self.workspaceOps.deleteWorkspaceUnconditional(workspace)
        self._forget(workspace)

    def rebuild(self):
        """Drop the entries whose workspaces are no longer in the ADS."""
        self.entries = {
            key: workspace for key, workspace in self.entries.items() if self.workspaceOps.workspaceDoesExist(workspace)
        }

    def cachedWorkspaces(self) -> List[WorkspaceName]:
        return list(self.entries.values())

    def _forget(self, workspace: WorkspaceName):
        self.entries = {key: entry for key, entry in self.entries.items() if entry != workspace}
