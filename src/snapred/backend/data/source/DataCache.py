from abc import ABC, abstractmethod
from typing import List, Optional, Set, Tuple

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName


class DataCache(ABC):
    """
    The cache of a `DataResolver`.

    The resolver passes the name that the chosen source gives for an item.  The cache decides the name that is
    used, whether the data is reused or loaded: a cache that is keyed by more than the name (for example, by
    state) may name a workspace that was loaded for another item.

    The workspaces that were loaded through the cache are its cached workspaces: `GroceryService.clearADS`
    keeps them, unless it is asked to clear the cache.
    """

    @abstractmethod
    def lookup(self, item: GroceryListItem, proposedName: WorkspaceName) -> Tuple[WorkspaceName, bool]:
        """The name to use for the item's data, and whether that data is cached."""

    def beforeLoad(self, item: GroceryListItem, workspace: WorkspaceName):
        """Called before a workspace is loaded for the item."""

    @abstractmethod
    def record(self, item: GroceryListItem, workspace: WorkspaceName):
        """Called after a workspace is loaded for the item."""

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

    def lookup(self, item: GroceryListItem, proposedName: WorkspaceName) -> Tuple[WorkspaceName, bool]:  # noqa: ARG002
        return proposedName, self.workspaceOps.workspaceDoesExist(proposedName)

    def record(self, item: GroceryListItem, workspace: WorkspaceName):  # noqa: ARG002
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

    def beforeLoad(self, item: GroceryListItem, workspace: WorkspaceName):  # noqa: ARG002
        self.clear()

    def record(self, item: GroceryListItem, workspace: WorkspaceName):  # noqa: ARG002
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
