from typing import List

from snapred.backend.dao.WorkspaceMetadata import UNSET, WorkspaceMetadata
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.SourcedData import SourcedData
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.backend.service.WorkspaceMetadataService import WorkspaceMetadataService
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName


class ProvenanceTags:
    """
    The provenance of a workspace, as its `dataSource` workspace metadata.

    A workspace that has no logs (a table workspace) has no metadata: its provenance is not recorded.
    """

    def __init__(self, workspaceOps: WorkspaceOperations):
        self.workspaceOps = workspaceOps

    def _hasLogs(self, workspace: WorkspaceName) -> bool:
        return hasattr(self.workspaceOps.getWorkspaceForName(workspace), "getRun")

    def read(self, workspace: WorkspaceName) -> List[DataSourceKind]:
        """The recorded provenance of the workspace: empty, if there is none."""
        if not self._hasLogs(workspace):
            return []
        dataSource = WorkspaceMetadataService().readMetadataTag(workspace, "dataSource")
        return [] if dataSource == UNSET else SourcedData.provenanceFrom(dataSource)

    def write(self, workspace: WorkspaceName, data: SourcedData):
        """Record the provenance of the data on the workspace, if it has logs."""
        if self._hasLogs(workspace):
            WorkspaceMetadataService().writeWorkspaceMetadata(workspace, WorkspaceMetadata(dataSource=data.dataSource))
