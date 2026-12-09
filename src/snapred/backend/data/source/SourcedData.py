from dataclasses import dataclass, field
from typing import List, Optional

from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.Resolution import Resolution
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName

PROVENANCE_SEPARATOR = ">"

# The loader of data that is reused from a cache.
CACHED_LOADER = "cached"


@dataclass
class SourcedData:
    """
    A workspace produced by a data source.

    `provenance` is the chain of sources that produced it, from the original source to the final one.
    `derivedFrom` is the data that a deriving source obtained, and derived this data from, if any.
    `alsoLoaded` are the other workspaces that the source loaded with this one, from the same file:
    they have the same provenance (for example, the mask that is loaded with a calibration table).
    """

    workspace: WorkspaceName
    loader: str
    resolution: Resolution
    provenance: List[DataSourceKind] = field(default_factory=list)
    derivedFrom: Optional["SourcedData"] = None
    alsoLoaded: List[WorkspaceName] = field(default_factory=list)

    @property
    def dataSource(self) -> str:
        """The provenance, as it is recorded in the workspace metadata."""
        return PROVENANCE_SEPARATOR.join(str(kind) for kind in self.provenance)

    @staticmethod
    def provenanceFrom(dataSource: str) -> List[DataSourceKind]:
        """The provenance recorded in workspace metadata, as a list of kinds."""
        return [DataSourceKind(kind) for kind in dataSource.split(PROVENANCE_SEPARATOR)]
