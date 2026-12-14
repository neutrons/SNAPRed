from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest

from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.NormalizationSource import NormalizationVersionSource
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.meta.Config import Config
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng

RUN = "12345"
NORMCAL_RUN = "12301"
VERSION = 5


def item(hidden=False) -> GroceryListItem:
    return GroceryListItem(
        workspaceType="normalization",
        runNumber=RUN,
        useLiteMode=True,
        state="s",
        normCalVersion=VERSION,
        hidden=hidden,
        loader="LoadNexusProcessed",
    )


def source(rec=SimpleNamespace(runNumber=NORMCAL_RUN)):
    dataService = mock.Mock()
    dataService.readNormalizationRecord.return_value = rec
    dataService.normalizationDataPath.return_value = Path("/norm/v_0005")
    grocer = mock.Mock()
    grocer.executeRecipe.return_value = {"result": True, "loader": "LoadNexusProcessed"}
    return NormalizationVersionSource(Resolution.LITE, dataService, grocer), dataService, grocer


def name(hidden):
    return wng.rawVanadium().runNumber(NORMCAL_RUN).version(VERSION).hidden(hidden).build()


def test_kind():
    src, _, _ = source()
    assert src.kind == DataSourceKind.NORMALIZATION_VERSION
    assert src.product == Product.NORMALIZATION
    assert src.provides == Resolution.LITE
    assert src.available(item())


@pytest.mark.parametrize("hidden", [False, True])
def test_locate(hidden):
    src, dataService, _ = source()
    assert src.locate(item(hidden)).workspace == name(hidden)
    dataService.readNormalizationRecord.assert_called_with(RUN, True, "s", VERSION)


def test_no_record():
    src, _, _ = source(rec=None)
    with pytest.raises(RuntimeError, match=r"Could not find normalization record for run 12345 and version 5"):
        src.locate(item())


def test_no_version():
    src, dataService, _ = source()
    noVersion = item().model_copy(update={"normCalVersion": None})
    with pytest.raises(
        RuntimeError, match=r"A normalization version is required, to fetch the normalization for run 12345"
    ):
        src.locate(noVersion)
    dataService.readNormalizationRecord.assert_not_called()


@pytest.mark.parametrize("hidden", [False, True])
def test_loadFrom(hidden):
    # The file is named for the workspace, as it is when it is not hidden.
    src, _, grocer = source()
    data = src.loadFrom(item(hidden), src.locate(item(hidden)))
    src.dataService.normalizationDataPath.assert_called_with(True, "s", VERSION)
    expected = Path("/norm/v_0005") / (name(False) + Config["calibration.normalization.output.ws.extension"])
    grocer.executeRecipe.assert_called_once_with(
        filename=str(expected), workspace=name(hidden), loader="LoadNexusProcessed"
    )
    assert data.workspace == name(hidden)
    assert data.provenance == [DataSourceKind.NORMALIZATION_VERSION]


def test_the_record_is_read_once_per_load():
    # The location carries what was looked up: the load does not read the record again.
    src, dataService, grocer = source()
    location = src.locate(item())
    assert location.workspace == name(False)
    src.loadFrom(item(), location)
    dataService.readNormalizationRecord.assert_called_once_with(RUN, True, "s", VERSION)
    assert grocer.executeRecipe.call_args.kwargs["filename"] == str(location.filePath)


def test_load_is_not_used():
    # A named source is loaded through `locate` and `loadFrom`.
    src, _, grocer = source()
    with pytest.raises(RuntimeError, match=r"is loaded through 'locate' and 'loadFrom', not through 'load'"):
        src.load(item(), name(False))
    grocer.executeRecipe.assert_not_called()
