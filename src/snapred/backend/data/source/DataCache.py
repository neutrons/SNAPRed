from typing import List, Set

from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName


class ResidentDataCache:
    """A workspace that is resident in the ADS, under its name, is reused."""

    def __init__(self, workspaceOps: WorkspaceOperations):
        self.workspaceOps = workspaceOps

    def contains(self, workspace: WorkspaceName) -> bool:
        return self.workspaceOps.workspaceDoesExist(workspace)

    def beforeLoad(self, workspace: WorkspaceName):
        """Called before a workspace is loaded."""

    def record(self, workspace: WorkspaceName):
        """Called after a workspace is loaded."""

    def cachedWorkspaces(self) -> List[WorkspaceName]:
        return []


class SingleEntryDataCache(ResidentDataCache):
    """As `ResidentDataCache`, but only the last workspace that was loaded is kept: the others are deleted."""

    def __init__(self, workspaceOps: WorkspaceOperations):
        super().__init__(workspaceOps)
        self.entries: Set[WorkspaceName] = set()

    def clear(self):
        for workspace in self.entries:
            self.workspaceOps.deleteWorkspaceUnconditional(workspace)
        self.entries = set()

    def beforeLoad(self, workspace: WorkspaceName):  # noqa: ARG002
        self.clear()

    def record(self, workspace: WorkspaceName):
        self.entries.add(workspace)

    def cachedWorkspaces(self) -> List[WorkspaceName]:
        return list(self.entries)
