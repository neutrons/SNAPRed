import json
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from snapred.backend.dao.indexing.Versioning import VERSION_START, Version, VersionState
from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.InstrumentDonors import InstrumentDonors
from snapred.backend.data.source.NamedDataSource import DataLocation, NamedDataSource
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.backend.data.source.SourcedData import SourcedData
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.backend.log.logger import snapredLogger
from snapred.meta.Config import Config
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName, WorkspaceType
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng

logger = snapredLogger.getLogger(__name__)

LOADER = "LoadCalibrationWorkspaces"
CALIBRATION_PRODUCTS = (Product.DIFFCAL_TABLE, Product.DIFFCAL_MASK)


def diffCalTableName(diffcalRunNumber: str, version: Optional[Version]) -> WorkspaceName:
    """The name of a diffraction-calibration table.  The default version has its own name, whatever the run."""
    if version in [VersionState.DEFAULT, VERSION_START()]:
        return wng.diffCalTable().runNumber("default").version(VersionState.DEFAULT).build()
    return wng.diffCalTable().runNumber(diffcalRunNumber).version(version).build()


def diffCalTableExtension() -> str:
    return Config["calibration.diffraction.table.extension"]


def validateCalibrationTable(workspaceOps: WorkspaceOperations, useLiteMode: bool, tableWorkspaceName: str):
    """A calibration table must have one row per pixel of the instrument, and positive 'difc' values."""
    tableInst = workspaceOps.getWorkspaceForName(tableWorkspaceName)
    if tableInst is None:
        raise RuntimeError(f"Calibration table workspace '{tableWorkspaceName}' does not exist in the ADS.")

    totalExpectedRows = (
        Config["instrument.lite.pixelResolution"] if useLiteMode else Config["instrument.native.pixelResolution"]
    )
    if len(tableInst.column("detid")) != totalExpectedRows:
        raise RuntimeError(
            f"Calibration table workspace '{tableWorkspaceName}' has {len(tableInst.column('detid'))} rows, "
            f"\nExpected {totalExpectedRows} rows for the {'lite' if useLiteMode else 'native'} resolution."
            f"\ni.e. one row per pixel of the instrument."
        )
    # ensure all difc's are positive floats
    if not all(isinstance(difc, float) and difc > 0 for difc in tableInst.column("difc")):
        raise RuntimeError(
            f"Calibration table workspace '{tableWorkspaceName}' has invalid 'difc' values. "
            "All 'difc' values must be positive floats."
        )


@dataclass(frozen=True)
class CalibrationLocation(DataLocation):
    """
    A diffraction calibration's file, and the names of its table and its mask (if any).
    `workspace` is the one of these that was asked for.
    """

    filePath: Path
    table: WorkspaceName
    mask: Optional[WorkspaceName]


class CalibrationWorkspaceSource(NamedDataSource):
    """
    A diffraction-calibration table, or its mask, from a calibration file.

    The table and the mask are in the same file, and each is a separate product, with its own source.  The
    mask is generally needed whenever the table is, so the file is read once for both: the load of either
    one also loads the other (unless it is already in the ADS), as `SourcedData.alsoLoaded`.  The table is
    validated whenever it is loaded, including when it is loaded with the mask.

    Native and lite mode share this implementation: the resolution only selects which file is found.
    """

    def __init__(
        self,
        product: Product,
        resolution: Resolution,
        grocer,
        workspaceOps: WorkspaceOperations,
        instrumentDonors: InstrumentDonors,
    ):
        if product not in CALIBRATION_PRODUCTS:
            raise RuntimeError(f"implementation error: '{product}' is not a diffraction-calibration product")
        super().__init__(provides=resolution, product=product)
        self.grocer = grocer
        self.workspaceOps = workspaceOps
        self.instrumentDonors = instrumentDonors

    @property
    def isTable(self) -> bool:
        return self.product == Product.DIFFCAL_TABLE

    def _location(self, filePath: Path, table: WorkspaceName, mask: Optional[WorkspaceName]) -> Optional[DataLocation]:
        workspace = table if self.isTable else mask
        if workspace is None:
            return None
        return CalibrationLocation(workspace=workspace, filePath=filePath, table=table, mask=mask)

    def loadFrom(self, item: GroceryListItem, location: CalibrationLocation) -> SourcedData:
        # The other workspace of the file is loaded with this one, unless it is already in the ADS.
        companion = location.mask if self.isTable else location.table
        if companion is not None and self.workspaceOps.workspaceDoesExist(companion):
            companion = None
        table = location.workspace if self.isTable else companion
        mask = companion if self.isTable else location.workspace

        # Unless overridden, an instrument donor in the instrument state of the run is used:
        #   a cached workspace, or a new empty-instrument workspace (see `InstrumentDonors.fetch`).
        instrumentPropertySource, instrumentSource = (
            ("InstrumentDonor", self.instrumentDonors.fetch(item.runNumber, item.useLiteMode))
            if not item.instrumentPropertySource
            else (item.instrumentPropertySource, item.instrumentSource)
        )
        logger.debug(
            f"Loading {self.product} from {location.filePath} for run {item.runNumber}, lite mode {item.useLiteMode}"
        )
        try:
            data = self.grocer.executeRecipe(
                filename=str(location.filePath),
                # The 'workspace' property must be a `MatrixWorkspace`: so it is the mask, or nothing.
                workspace=mask if mask is not None else "",
                loader=LOADER,
                instrumentPropertySource=instrumentPropertySource,
                instrumentSource=instrumentSource,
                loaderArgs=json.dumps(
                    {
                        "CalibrationTable": table if table is not None else "",
                        "MaskWorkspace": mask if mask is not None else "",
                    }
                ),
            )
            if table is not None:
                validateCalibrationTable(self.workspaceOps, item.useLiteMode, table)
        except Exception:
            # The workspace that was asked for is removed by the resolver: the companion is removed here.
            if companion is not None:
                self.workspaceOps.deleteWorkspaceUnconditional(companion)
            raise
        return self._sourced(
            location.workspace, data["loader"], alsoLoaded=[companion] if companion is not None else None
        )


class CalibrationVersionSource(CalibrationWorkspaceSource):
    """
    The table, or the mask, of a calibration version, from that version's directory.

    The item's version (`diffCalVersion`) is used; if it is not set, the latest version that applies to the
    item's run.  The version's calibration record, read by the data service, gives the names of the table and
    the mask, and so the name of their file.  The record itself is not a product of this source.
    """

    def __init__(self, product: Product, resolution: Resolution, dataService, grocer, workspaceOps, instrumentDonors):
        super().__init__(product, resolution, grocer, workspaceOps, instrumentDonors)
        self.dataService = dataService

    @property
    def kind(self) -> DataSourceKind:
        return DataSourceKind.CALIBRATION_VERSION

    def available(self, item: GroceryListItem) -> bool:  # noqa: ARG002
        # A missing record is reported by `locate`.
        return True

    @staticmethod
    def _firstWorkspaceOfType(workspaces, wsType: WorkspaceType) -> Optional[WorkspaceName]:
        # `CalibrationRecord.workspaces: Dict[WorkspaceType, List[WorkspaceName]]`.
        #   `WorkspaceType` is a `StrEnum`: a plain `str` key (as from `use_enum_values`) is found as well.
        names = workspaces.get(wsType)
        return names[0] if names else None

    def locate(self, item: GroceryListItem) -> Optional[DataLocation]:
        # Without a version, the latest version that applies to the run is used.
        version = item.diffCalVersion if isinstance(item.diffCalVersion, int) else VersionState.LATEST
        record = self.dataService.readCalibrationRecord(item.runNumber, item.useLiteMode, item.state, version)
        if record is None:
            raise RuntimeError(f"Could not find calibration record for run {item.runNumber} and version {version}")
        version = record.version
        table = self._firstWorkspaceOfType(record.workspaces, WorkspaceType.DIFFCAL_TABLE)
        if table is None:
            raise RuntimeError(f"Could not find any table workspaces in calibration record for run: '{item.runNumber}'")
        # A mask workspace is optional.
        mask = self._firstWorkspaceOfType(record.workspaces, WorkspaceType.DIFFCAL_MASK)

        directory = self.dataService.calibrationDataPath(item.useLiteMode, item.state, version)
        expectedTable = diffCalTableName(record.runNumber, version)
        if table != expectedTable:
            raise ValueError(
                f"Workspace name {table} does not match the expected diffcal table workspace name "
                f"for run {record.runNumber} (i.e. {expectedTable}), path: {directory}"
            )
        # The table and the mask are in the same file, named for the table.
        return self._location(Path(directory) / (table + diffCalTableExtension()), table, mask)


class CalibrationFileSource(CalibrationWorkspaceSource):
    """
    The table, or the mask, from the calibration file that the item names (`diffCalFilePath`).

    It is exclusive: when the item names a file, no calibration version is used.  The table is named for the
    file, and the mask for the table.
    """

    MASK_SUFFIX = "_mask"

    @property
    def kind(self) -> DataSourceKind:
        return DataSourceKind.CALIBRATION_FILE

    def exclusiveFor(self, item: GroceryListItem) -> bool:
        return item.diffCalFilePath is not None

    def available(self, item: GroceryListItem) -> bool:
        return self.exclusiveFor(item)

    def locate(self, item: GroceryListItem) -> Optional[DataLocation]:
        filePath = Path(item.diffCalFilePath)
        table = filePath.stem
        return self._location(filePath.resolve(), table, f"{table}{self.MASK_SUFFIX}")
