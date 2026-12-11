import json
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
from mantid.simpleapi import DeleteWorkspace, mtd
from util.Config_helpers import Config_override
from util.helpers import createCompatibleDiffCalTable
from util.instrumentDonors_helpers import mockInstrumentDonors

from snapred.backend.dao.indexing.Versioning import VERSION_START, VersionState
from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.data.source.CalibrationSources import (
    CalibrationFileSource,
    CalibrationVersionSource,
    diffCalTableExtension,
    diffCalTableName,
    validateCalibrationTable,
)
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.backend.recipe.algorithm.MantidSnapper import MantidSnapper
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceType

RUN = "12345"
DIFFCAL_RUN = "12300"
VERSION = 7
TABLE = diffCalTableName(DIFFCAL_RUN, VERSION)
MASK = wng.diffCalMask().runNumber(DIFFCAL_RUN).version(VERSION).build()


def item(**kwargs) -> GroceryListItem:
    args = dict(workspaceType="diffcal_table", runNumber=RUN, useLiteMode=False, state="s", diffCalVersion=VERSION)
    args.update(kwargs)
    return GroceryListItem(**args)


def record(withMask=True, table=TABLE):
    workspaces = {WorkspaceType.DIFFCAL_TABLE: [table]}
    if withMask:
        workspaces[WorkspaceType.DIFFCAL_MASK] = [MASK]
    return SimpleNamespace(runNumber=DIFFCAL_RUN, version=VERSION, workspaces=workspaces)


def recordSource(product, rec=None, tmp_path=Path("/calib"), resolution=Resolution.NATIVE, resident=()):
    dataService = mock.Mock()
    dataService.readCalibrationRecord.return_value = rec
    dataService.calibrationDataPath.return_value = tmp_path
    grocer = mock.Mock()
    grocer.executeRecipe.return_value = {"result": True, "loader": "LoadCalibrationWorkspaces"}
    donors = mockInstrumentDonors()
    ops = mock.Mock()
    ops.workspaceDoesExist.side_effect = lambda name: name in resident
    source = CalibrationVersionSource(product, resolution, dataService, grocer, ops, donors)
    return source, dataService, grocer


def companionOf(product):
    return MASK if product == Product.DIFFCAL_TABLE else TABLE


def outputOf(product):
    return TABLE if product == Product.DIFFCAL_TABLE else MASK


def test_diffCalTableName():
    assert TABLE == wng.diffCalTable().runNumber(DIFFCAL_RUN).version(VERSION).build()
    default = wng.diffCalTable().runNumber("default").version(VersionState.DEFAULT).build()
    assert diffCalTableName(DIFFCAL_RUN, VersionState.DEFAULT) == default
    assert diffCalTableName(DIFFCAL_RUN, VERSION_START()) == default


def test_diffCalTableExtension():
    assert diffCalTableExtension() == ".h5"


def test_only_calibration_products():
    with pytest.raises(RuntimeError, match=r"'normalization' is not a diffraction-calibration product"):
        CalibrationFileSource(Product.NORMALIZATION, Resolution.NATIVE, mock.Mock(), mock.Mock(), mock.Mock())


@pytest.mark.parametrize(("product", "name"), [(Product.DIFFCAL_TABLE, TABLE), (Product.DIFFCAL_MASK, MASK)])
def test_record_locate(product, name):
    source, dataService, _ = recordSource(product, record())
    assert source.kind == DataSourceKind.CALIBRATION_VERSION
    assert source.product == product
    assert source.available(item())
    assert not source.exclusiveFor(item())
    assert source.locate(item()).workspace == name
    dataService.readCalibrationRecord.assert_called_with(RUN, False, "s", VERSION)


def test_record_without_a_mask():
    source, _, _ = recordSource(Product.DIFFCAL_MASK, record(withMask=False))
    assert source.locate(item()) is None


def test_record_with_plain_string_keys():
    rec = SimpleNamespace(
        runNumber=DIFFCAL_RUN,
        version=VERSION,
        workspaces={str(WorkspaceType.DIFFCAL_TABLE): [TABLE], str(WorkspaceType.DIFFCAL_MASK): [MASK]},
    )
    source, _, _ = recordSource(Product.DIFFCAL_MASK, rec)
    assert source.locate(item()).table == TABLE
    assert source.locate(item()).workspace == MASK


def test_record_not_found():
    source, _, _ = recordSource(Product.DIFFCAL_TABLE, None)
    with pytest.raises(RuntimeError, match=r"Could not find calibration record for run 12345 and version 7"):
        source.locate(item())


def test_record_without_a_table():
    rec = SimpleNamespace(runNumber=DIFFCAL_RUN, version=VERSION, workspaces={WorkspaceType.DIFFCAL_MASK: [MASK]})
    source, _, _ = recordSource(Product.DIFFCAL_MASK, rec)
    with pytest.raises(RuntimeError, match=r"Could not find any table workspaces in calibration record"):
        source.locate(item())


def test_record_latest_version():
    # Without a version, the data service reads the record of the latest applicable version:
    #   the directory, and the expected table name, are those of the record's version.
    source, dataService, _ = recordSource(Product.DIFFCAL_TABLE, record())
    noVersion = item().model_copy(update={"diffCalVersion": None})
    location = source.locate(noVersion)
    assert location.workspace == TABLE
    dataService.readCalibrationRecord.assert_called_once_with(RUN, False, "s", VersionState.LATEST)
    dataService.calibrationDataPath.assert_called_once_with(False, "s", VERSION)
    assert location.filePath == Path("/calib") / (TABLE + ".h5")


@pytest.mark.parametrize("useLiteMode", [False, True])
@pytest.mark.parametrize("product", [Product.DIFFCAL_TABLE, Product.DIFFCAL_MASK])
def test_record_load_reads_the_table_and_the_mask_together(product, useLiteMode):
    # The mask is generally needed with the table: the file is read once, for both.
    resolution = Resolution.fromLiteMode(useLiteMode)
    source, dataService, grocer = recordSource(product, record(), Path("/calib/v_0007"), resolution=resolution)
    theItem = item(useLiteMode=useLiteMode)
    with mock.patch("snapred.backend.data.source.CalibrationSources.validateCalibrationTable") as validate:
        data = source.loadFrom(theItem, source.locate(theItem))
    grocer.executeRecipe.assert_called_once_with(
        filename=f"/calib/v_0007/{TABLE}.h5",
        workspace=MASK,
        loader="LoadCalibrationWorkspaces",
        instrumentPropertySource="InstrumentDonor",
        instrumentSource="donor",
        loaderArgs=json.dumps({"CalibrationTable": TABLE, "MaskWorkspace": MASK}),
    )
    source.instrumentDonors.fetch.assert_called_once_with(RUN, useLiteMode)
    dataService.calibrationDataPath.assert_called_once_with(useLiteMode, "s", VERSION)
    # The record is read once per fetch.
    dataService.readCalibrationRecord.assert_called_once_with(RUN, useLiteMode, "s", VERSION)
    assert data.workspace == outputOf(product)
    assert data.alsoLoaded == [companionOf(product)]
    assert data.provenance == [DataSourceKind.CALIBRATION_VERSION]
    # The table is validated whenever it is loaded: including with the mask.
    validate.assert_called_once_with(source.workspaceOps, useLiteMode, TABLE)


@pytest.mark.parametrize("product", [Product.DIFFCAL_TABLE, Product.DIFFCAL_MASK])
def test_record_load_keeps_a_resident_companion(product):
    output, companion = outputOf(product), companionOf(product)
    source, _, grocer = recordSource(product, record(), Path("/calib/v_0007"), resident=(companion,))
    with mock.patch("snapred.backend.data.source.CalibrationSources.validateCalibrationTable") as validate:
        data = source.loadFrom(item(), source.locate(item()))
    loaderArgs = json.loads(grocer.executeRecipe.call_args.kwargs["loaderArgs"])
    assert loaderArgs == {
        "CalibrationTable": TABLE if output == TABLE else "",
        "MaskWorkspace": MASK if output == MASK else "",
    }
    assert grocer.executeRecipe.call_args.kwargs["workspace"] == (MASK if output == MASK else "")
    assert data.alsoLoaded == []
    assert validate.called == (product == Product.DIFFCAL_TABLE)


def test_record_load_of_a_table_without_a_mask():
    source, _, grocer = recordSource(Product.DIFFCAL_TABLE, record(withMask=False))
    with mock.patch("snapred.backend.data.source.CalibrationSources.validateCalibrationTable"):
        data = source.loadFrom(item(), source.locate(item()))
    assert json.loads(grocer.executeRecipe.call_args.kwargs["loaderArgs"]) == {
        "CalibrationTable": TABLE,
        "MaskWorkspace": "",
    }
    assert grocer.executeRecipe.call_args.kwargs["workspace"] == ""
    assert data.alsoLoaded == []


@pytest.mark.parametrize("product", [Product.DIFFCAL_TABLE, Product.DIFFCAL_MASK])
def test_record_load_failure_removes_the_companion(product):
    # The resolver removes the workspace that was asked for: the source removes the one loaded with it.
    source, _, _ = recordSource(product, record())
    with mock.patch(
        "snapred.backend.data.source.CalibrationSources.validateCalibrationTable",
        side_effect=RuntimeError("invalid table"),
    ):
        with pytest.raises(RuntimeError, match=r"invalid table"):
            source.loadFrom(item(), source.locate(item()))
    source.workspaceOps.deleteWorkspaceUnconditional.assert_called_once_with(companionOf(product))


def test_record_load_uses_the_item_instrument():
    source, _, grocer = recordSource(Product.DIFFCAL_MASK, record())
    theItem = item(instrumentPropertySource="InstrumentName", instrumentSource="SNAP")
    with mock.patch("snapred.backend.data.source.CalibrationSources.validateCalibrationTable"):
        source.loadFrom(theItem, source.locate(theItem))
    kwargs = grocer.executeRecipe.call_args.kwargs
    assert (kwargs["instrumentPropertySource"], kwargs["instrumentSource"]) == ("InstrumentName", "SNAP")
    source.instrumentDonors.fetch.assert_not_called()


def test_record_name_mismatch():
    source, _, _ = recordSource(Product.DIFFCAL_TABLE, record(table="some_other_table"))
    with pytest.raises(ValueError, match=r"does not match the expected diffcal table workspace name"):
        source.locate(item())


@pytest.mark.parametrize(
    ("product", "name"), [(Product.DIFFCAL_TABLE, "my_cal"), (Product.DIFFCAL_MASK, "my_cal_mask")]
)
def test_file_source(product, name):
    grocer = mock.Mock()
    grocer.executeRecipe.return_value = {"result": True, "loader": "LoadCalibrationWorkspaces"}
    ops = mock.Mock()
    ops.workspaceDoesExist.return_value = False
    source = CalibrationFileSource(product, Resolution.LITE, grocer, ops, mockInstrumentDonors())
    assert source.kind == DataSourceKind.CALIBRATION_FILE
    assert not source.available(item())
    assert not source.exclusiveFor(item())
    withFile = item(diffCalFilePath=Path("/some/where/my_cal.h5"))
    assert source.available(withFile)
    assert source.exclusiveFor(withFile)
    assert source.locate(withFile).workspace == name
    liteItem = withFile.model_copy(update={"useLiteMode": True})
    with mock.patch("snapred.backend.data.source.CalibrationSources.validateCalibrationTable"):
        data = source.loadFrom(liteItem, source.locate(liteItem))
    assert grocer.executeRecipe.call_args.kwargs["filename"] == str(Path("/some/where/my_cal.h5").resolve())
    # The table and the mask are read together.
    assert json.loads(grocer.executeRecipe.call_args.kwargs["loaderArgs"]) == {
        "CalibrationTable": "my_cal",
        "MaskWorkspace": "my_cal_mask",
    }
    assert data.alsoLoaded == ["my_cal_mask" if name == "my_cal" else "my_cal"]


@pytest.fixture
def table():
    from mantid.simpleapi import CreateSampleWorkspace, LoadInstrument

    from snapred.meta.Config import Resource

    donor = mtd.unique_hidden_name()
    CreateSampleWorkspace(OutputWorkspace=donor, NumBanks=4, BankPixelWidth=2)
    LoadInstrument(
        Workspace=donor,
        Filename=Resource.getPath("inputs/testInstrument/fakeSNAP_Definition.xml"),
        RewriteSpectraMap=True,
    )
    name = mtd.unique_hidden_name()
    createCompatibleDiffCalTable(name, donor)
    yield name
    for ws in (donor, name):
        if mtd.doesExist(ws):
            DeleteWorkspace(ws)


def workspaceOps():
    return WorkspaceOperations(MantidSnapper(None, "Utensils"))


def test_validateCalibrationTable(table):
    with Config_override("instrument.native.pixelResolution", 16):
        validateCalibrationTable(workspaceOps(), False, table)


def test_validateCalibrationTable_rows(table):
    with Config_override("instrument.lite.pixelResolution", 17):
        with pytest.raises(RuntimeError, match=r"Expected 17 rows for the lite resolution"):
            validateCalibrationTable(workspaceOps(), True, table)


def test_validateCalibrationTable_missing():
    with pytest.raises(RuntimeError, match=r"does not exist in the ADS"):
        validateCalibrationTable(workspaceOps(), False, "does_not_exist")


def test_validateCalibrationTable_difc(table):
    mtd[table].removeColumn("difc")
    mtd[table].addColumn("float", "difc")
    with Config_override("instrument.native.pixelResolution", 16):
        with pytest.raises(RuntimeError, match=r"All 'difc' values must be positive floats"):
            validateCalibrationTable(workspaceOps(), False, table)
