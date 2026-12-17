import json
from typing import Optional

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.CalibrationSources import LOADER
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.InstrumentDonors import InstrumentDonors
from snapred.backend.data.source.NamedDataSource import DataLocation, NamedDataSource
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.backend.data.source.SourcedData import SourcedData
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng


def reductionPixelMaskName(runNumber: str, timestamp: Optional[float]) -> WorkspaceName:
    """The name of a reduction pixel mask.  It does not depend on the resolution."""
    return wng.reductionPixelMask().runNumber(runNumber).timestamp(timestamp).build()


class ReductionOutputSource(NamedDataSource):
    """
    The pixel mask of a reduction, from the output of the reduction of the item's run number and timestamp
    (see `LocalDataService.reductionPixelMaskPath`).  The reduction record is not read.

    Native and lite mode share this implementation: the resolution only selects which output is found.
    For now, a reduction pixel mask shares the diffraction-calibration loader.
    """

    def __init__(self, resolution: Resolution, dataService, grocer, instrumentDonors: InstrumentDonors):
        super().__init__(provides=resolution, product=Product.REDUCTION_PIXEL_MASK)
        self.dataService = dataService
        self.grocer = grocer
        self.instrumentDonors = instrumentDonors

    @property
    def kind(self) -> DataSourceKind:
        return DataSourceKind.REDUCTION_OUTPUT

    def available(self, item: GroceryListItem) -> bool:  # noqa: ARG002
        # A missing file is reported by the load.
        return True

    def locate(self, item: GroceryListItem) -> Optional[DataLocation]:
        # The file is only looked up for a load: a resident mask is reused without it.
        return DataLocation(workspace=reductionPixelMaskName(item.runNumber, item.timestamp))

    def loadFrom(self, item: GroceryListItem, location: DataLocation) -> SourcedData:
        # Before an instrument donor is fetched: a missing output directory fails first.
        filePath = self.dataService.reductionPixelMaskPath(item.runNumber, item.useLiteMode, item.timestamp)
        instrumentPropertySource, instrumentSource = self.instrumentDonors.instrumentFor(item)
        data = self.grocer.executeRecipe(
            filename=str(filePath),
            workspace=location.workspace,
            loader=LOADER,
            instrumentPropertySource=instrumentPropertySource,
            instrumentSource=instrumentSource,
            # Only the mask is loaded.
            loaderArgs=json.dumps({"MaskWorkspace": location.workspace}),
        )
        return self._sourced(data["workspace"], data["loader"])
