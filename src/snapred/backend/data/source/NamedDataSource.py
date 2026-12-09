from abc import abstractmethod
from dataclasses import dataclass
from typing import Optional

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.DataSource import DataSource
from snapred.backend.data.source.SourcedData import SourcedData
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName


@dataclass(frozen=True)
class DataLocation:
    """
    Where a named source finds the data for an item: the workspace that it names.

    A source that looks something up to name the workspace (a record, a file) extends this with what it found,
    so that the lookup is made once per fetch, and the name and the load agree.
    """

    workspace: WorkspaceName


class NamedDataSource(DataSource):
    """
    A source that names the workspace of its data.

    Where the name depends on where the data comes from (a calibration record, or an explicit file), the
    source decides it: the resolver asks the chosen source to locate the data, checks the cache for the
    workspace that it names, and only then asks the source to load from that location.
    """

    @abstractmethod
    def locate(self, item: GroceryListItem) -> Optional[DataLocation]:
        """Where the data for the item is, or `None` if this source has no such data for it."""

    @abstractmethod
    def loadFrom(self, item: GroceryListItem, location: DataLocation) -> SourcedData:
        """Bring the data at a location (from `locate`) into the ADS, as `location.workspace`."""

    def outputName(self, item: GroceryListItem) -> Optional[WorkspaceName]:
        """The name of the workspace for the item, or `None` if this source has no such data for it."""
        location = self.locate(item)
        return location.workspace if location is not None else None

    def load(self, item: GroceryListItem, outputWorkspace: WorkspaceName) -> SourcedData:
        location = self.locate(item)
        if location is None or location.workspace != outputWorkspace:
            raise RuntimeError(
                f"implementation error: the '{self.kind}' source names its own workspace for run "
                f"'{item.runNumber}': it cannot load '{outputWorkspace}'"
            )
        return self.loadFrom(item, location)
