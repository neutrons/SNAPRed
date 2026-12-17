from typing import List, Optional, Set

from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName


class ResidentDataCache:
    """
    A workspace that is resident in the ADS, under its name, is reused.

    The workspaces that were loaded through the cache are its cached workspaces: `GroceryService.clearADS`
    keeps them, unless it is asked to clear the cache.
    """

    def __init__(self, workspaceOps: WorkspaceOperations):
        self.workspaceOps = workspaceOps
        self._loaded: Set[WorkspaceName] = set()

    def contains(self, workspace: WorkspaceName) -> bool:
        return self.workspaceOps.workspaceDoesExist(workspace)

    def beforeLoad(self, workspace: WorkspaceName):
        """Called before a workspace is loaded."""

    def record(self, workspace: WorkspaceName):
        """Called after a workspace is loaded."""
        self._loaded.add(workspace)

    def discard(self, workspace: WorkspaceName):
        """Delete a workspace that must not be reused (for example, one whose load failed)."""
        self.workspaceOps.deleteWorkspaceUnconditional(workspace)
        self._loaded.discard(workspace)

    def rebuild(self):
        """Forget the workspaces that are no longer in the ADS."""
        self._loaded = {workspace for workspace in self._loaded if self.workspaceOps.workspaceDoesExist(workspace)}

    def cachedWorkspaces(self) -> List[WorkspaceName]:
        return list(self._loaded)


class SingleEntryDataCache(ResidentDataCache):
    """As `ResidentDataCache`, but only the last workspace that was loaded is kept: the others are deleted."""

    def __init__(self, workspaceOps: WorkspaceOperations):
        super().__init__(workspaceOps)
        self._entry: Optional[WorkspaceName] = None

    def clear(self):
        if self._entry is not None:
            self.workspaceOps.deleteWorkspaceUnconditional(self._entry)
        self._entry = None

    def beforeLoad(self, workspace: WorkspaceName):  # noqa: ARG002
        self.clear()

    def record(self, workspace: WorkspaceName):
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
