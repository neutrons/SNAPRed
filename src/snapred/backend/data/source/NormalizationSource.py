from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.NamedDataSource import DataLocation, NamedDataSource
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.backend.data.source.SourcedData import SourcedData
from snapred.meta.Config import Config
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng


@dataclass(frozen=True)
class NormalizationLocation(DataLocation):
    """A normalization's workspace, and its file."""

    filePath: Path


class NormalizationVersionSource(NamedDataSource):
    """
    The normalization of the version that the item names (`normCalVersion`, which is required),
    from that version's directory.

    The version's normalization record, read by the data service, gives the run number that the
    workspace, and so its file, is named for.  The record itself is not a product of this source.

    Native and lite mode share this implementation: the resolution only selects which file is found.
    The processing of the loaded data is a separate step, which is not part of the source.
    """

    def __init__(self, resolution: Resolution, dataService, grocer):
        super().__init__(provides=resolution, product=Product.NORMALIZATION)
        self.dataService = dataService
        self.grocer = grocer

    @property
    def kind(self) -> DataSourceKind:
        return DataSourceKind.NORMALIZATION_VERSION

    def available(self, item: GroceryListItem) -> bool:  # noqa: ARG002
        # A missing version, or a missing record, is reported by `locate`.
        return True

    @staticmethod
    def _name(normcalRunNumber: str, version: Optional[int], hidden: bool) -> WorkspaceName:
        return wng.rawVanadium().runNumber(normcalRunNumber).version(version).hidden(hidden).build()

    def locate(self, item: GroceryListItem) -> Optional[DataLocation]:
        version = item.normCalVersion
        if version is None:
            raise RuntimeError(
                f"A normalization version is required, to fetch the normalization for run {item.runNumber}"
            )
        record = self.dataService.readNormalizationRecord(item.runNumber, item.useLiteMode, item.state, version)
        if record is None:
            raise RuntimeError(f"Could not find normalization record for run {item.runNumber} and version {version}")
        # NOTE: The normalization record does not store workspace type -> workspace name mappings:
        #   the file is named for the workspace, as it is when it is not hidden.
        directory = Path(self.dataService.normalizationDataPath(item.useLiteMode, item.state, version))
        extension = Config["calibration.normalization.output.ws.extension"]
        fileName = self._name(record.runNumber, version, False) + extension
        return NormalizationLocation(
            workspace=self._name(record.runNumber, version, item.hidden), filePath=directory / fileName
        )

    def loadFrom(self, item: GroceryListItem, location: NormalizationLocation) -> SourcedData:
        # Unfortunately, `LoadNexusProcessed` does not support the `NumberOfBins=1` optimization for loading
        #   event data.  As a work-around: event-format normalization data will be saved with only one bin
        #   to speed up reload.  (See also:  "nexus.dataFormat.event" flag in "application.yml".)
        # Note: 'LoadNexusProcessed' neither requires nor makes use of an instrument donor.
        data = self.grocer.executeRecipe(
            filename=str(location.filePath), workspace=location.workspace, loader=item.loader
        )
        return self._sourced(location.workspace, data["loader"])
