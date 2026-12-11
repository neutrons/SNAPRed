from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.NamedDataSource import DataLocation, NamedDataSource
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.backend.data.source.SourcedData import SourcedData
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng

LOADER = "LoadNexusMonitors"


def monitorName(runNumber: str) -> WorkspaceName:
    """The name of the monitor of a run.  A monitor has no lite-mode form."""
    return wng.monitor().runNumber(runNumber).build()


@dataclass(frozen=True)
class MonitorLocation(DataLocation):
    """The native NeXus file of a run."""

    filePath: Path


class MonitorSource(NamedDataSource):
    """
    The monitor of a run, from its native NeXus file.  A monitor has no lite-mode form: this source is native only.

    It is always available.  If the run has no IPTS directory (as for live data during diagnostic runs), `locate`
    raises an error, with the same message as `LocalDataService`'s: that error propagates.
    """

    def __init__(self, dataService, grocer):
        super().__init__(provides=Resolution.NATIVE, product=Product.MONITOR)
        self.dataService = dataService
        self.grocer = grocer

    @property
    def kind(self) -> DataSourceKind:
        return DataSourceKind.NEXUS_FILE

    def available(self, item: GroceryListItem) -> bool:  # noqa: ARG002
        return True

    def locate(self, item: GroceryListItem) -> Optional[MonitorLocation]:
        # `filePath` is `None` if the run has no IPTS directory.
        filePath = self.dataService.createNeutronFilePath(item.runNumber, False)
        if not filePath:
            raise RuntimeError(f"Cannot find IPTS directory for run '{item.runNumber}'")
        return MonitorLocation(workspace=monitorName(item.runNumber), filePath=Path(filePath))

    def loadFrom(self, item: GroceryListItem, location: MonitorLocation) -> SourcedData:  # noqa: ARG002
        data = self.grocer.executeRecipe(str(location.filePath), location.workspace, LOADER)
        return self._sourced(location.workspace, data["loader"])
