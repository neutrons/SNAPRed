from abc import ABC, abstractmethod
from typing import List, Optional, Set, Tuple

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.NamedDataSource import DataLocation
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName


class DataCache(ABC):
    """
    The cache of a `DataResolver`.

    The resolver passes where the chosen source located the data for an item, which names its workspace.  The
    cache decides the name that is used, whether the data is reused or loaded: a cache that is keyed by more than
    the name (for example, by the state, as the location gives it) may name a workspace loaded for another item.

    The workspaces that were loaded through the cache are its cached workspaces: `GroceryService.clearADS`
    keeps them, unless it is asked to clear the cache.
    """

    @abstractmethod
    def lookup(self, item: GroceryListItem, location: DataLocation) -> Tuple[WorkspaceName, bool]:
        """The name to use for the item's data, and whether that data is cached."""

    def beforeLoad(self, item: GroceryListItem, location: DataLocation):
        """Called before the data at a location is loaded for the item, as `location.workspace`."""

    @abstractmethod
    def record(self, item: GroceryListItem, location: DataLocation, workspace: WorkspaceName):
        """Called for each workspace that was loaded for the item, from the location."""

    @abstractmethod
    def discard(self, workspace: WorkspaceName):
        """Delete a workspace that must not be reused (for example, one whose load failed)."""

    @abstractmethod
    def rebuild(self):
        """Forget the workspaces that are no longer in the ADS."""

    @abstractmethod
    def cachedWorkspaces(self) -> List[WorkspaceName]:
        """The workspaces that were loaded through the cache."""


class ResidentDataCache(DataCache):
    """A workspace that is resident in the ADS, under its name, is reused.  The item is not used."""

    def __init__(self, workspaceOps: WorkspaceOperations):
        self.workspaceOps = workspaceOps
        self._loaded: Set[WorkspaceName] = set()

    def lookup(self, item: GroceryListItem, location: DataLocation) -> Tuple[WorkspaceName, bool]:  # noqa: ARG002
        return location.workspace, self.workspaceOps.workspaceDoesExist(location.workspace)

    def record(self, item: GroceryListItem, location: DataLocation, workspace: WorkspaceName):  # noqa: ARG002
        self._loaded.add(workspace)

    def discard(self, workspace: WorkspaceName):
        self.workspaceOps.deleteWorkspaceUnconditional(workspace)
        self._loaded.discard(workspace)

    def rebuild(self):
        self._loaded = {workspace for workspace in self._loaded if self.workspaceOps.workspaceDoesExist(workspace)}

    def cachedWorkspaces(self) -> List[WorkspaceName]:
        return list(self._loaded)


class ResidentOnlyDataCache(ResidentDataCache):
    """
    As `ResidentDataCache`, but it holds nothing: a workspace that was loaded through it is not a cached workspace,
    so `GroceryService.clearADS` deletes it.
    """

    def cachedWorkspaces(self) -> List[WorkspaceName]:
        return []


class SingleEntryDataCache(ResidentDataCache):
    """As `ResidentDataCache`, but only the last workspace that was loaded is kept: the others are deleted."""

    def __init__(self, workspaceOps: WorkspaceOperations):
        super().__init__(workspaceOps)
        self._entry: Optional[WorkspaceName] = None

    def clear(self):
        if self._entry is not None:
            self.workspaceOps.deleteWorkspaceUnconditional(self._entry)
        self._entry = None

    def beforeLoad(self, item: GroceryListItem, location: DataLocation):  # noqa: ARG002
        self.clear()

    def record(self, item: GroceryListItem, location: DataLocation, workspace: WorkspaceName):  # noqa: ARG002
        if self._entry is not None and self._entry != workspace:
            raise RuntimeError(
                f"implementation error: the single-entry cache holds '{self._entry}': it cannot also hold '{workspace}'"
            )
        self._entry = workspace

    def discard(self, workspace: WorkspaceName):
        self.workspaceOps.deleteWorkspaceUnconditional(workspace)
        if self._entry == workspace:
            self._entry = None

    def rebuild(self):
        if self._entry is not None and not self.workspaceOps.workspaceDoesExist(self._entry):
            self._entry = None

    def cachedWorkspaces(self) -> List[WorkspaceName]:
        return [self._entry] if self._entry is not None else []


class UncachedDataCache(DataCache):
    """
    Nothing is reused: the data is loaded at each fetch, and any workspace of its name is deleted first.  Use it
    for data that is changed in place after it is fetched.
    """

    def __init__(self, workspaceOps: WorkspaceOperations):
        self.workspaceOps = workspaceOps

    def lookup(self, item: GroceryListItem, location: DataLocation) -> Tuple[WorkspaceName, bool]:  # noqa: ARG002
        return location.workspace, False

    def beforeLoad(self, item: GroceryListItem, location: DataLocation):  # noqa: ARG002
        # A loader does not replace a workspace that is already in the ADS.
        self.workspaceOps.deleteWorkspaceUnconditional(location.workspace)

    def record(self, item: GroceryListItem, location: DataLocation, workspace: WorkspaceName):
        pass

    def discard(self, workspace: WorkspaceName):
        self.workspaceOps.deleteWorkspaceUnconditional(workspace)

    def rebuild(self):
        pass

    def cachedWorkspaces(self) -> List[WorkspaceName]:
        return []
