import json
from pathlib import Path
from unittest import mock

import pytest
from util.instrumentDonors_helpers import mockInstrumentDonors

from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.NamedDataSource import DataLocation
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.ReductionOutputSource import (
    LOADER,
    ReductionOutputSource,
    reductionPixelMaskName,
)
from snapred.backend.data.source.Resolution import Resolution
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng

TIMESTAMP = 1700000000.0


def item(useLiteMode=False, **kwargs) -> GroceryListItem:
    return GroceryListItem(
        workspaceType="reduction_pixel_mask", runNumber="12345", useLiteMode=useLiteMode, timestamp=TIMESTAMP, **kwargs
    )


def source(grocer=None) -> ReductionOutputSource:
    dataService = mock.Mock()
    dataService.reductionPixelMaskPath.side_effect = lambda runNumber, useLiteMode, timestamp: Path(
        f"/reduction/{runNumber}/{'lite' if useLiteMode else 'native'}/{timestamp}/mask.h5"
    )
    if grocer is None:
        grocer = mock.Mock()
        grocer.executeRecipe.side_effect = lambda **kwargs: {
            "result": True,
            "loader": LOADER,
            "workspace": kwargs["workspace"],
        }
    return ReductionOutputSource(Resolution.NATIVE, dataService, grocer, mockInstrumentDonors())


def location() -> DataLocation:
    return DataLocation(workspace="mask")


def test_name():
    expected = wng.reductionPixelMask().runNumber("12345").timestamp(TIMESTAMP).build()
    assert reductionPixelMaskName("12345", TIMESTAMP) == expected


def test_kind():
    s = source()
    assert s.kind == DataSourceKind.REDUCTION_OUTPUT
    assert s.product == Product.REDUCTION_PIXEL_MASK
    assert s.available(item())
    assert not s.exclusiveFor(item())


@pytest.mark.parametrize("useLiteMode", [False, True])
def test_locate(useLiteMode):
    # The name does not depend on the resolution.  The file is not looked up: a resident mask is reused without it.
    s = source()
    assert s.locate(item(useLiteMode)) == DataLocation(workspace=reductionPixelMaskName("12345", TIMESTAMP))
    s.dataService.reductionPixelMaskPath.assert_not_called()


def test_load_without_an_output_directory():
    # Before anything is loaded: not even an instrument donor.
    s = source()
    s.dataService.reductionPixelMaskPath.side_effect = RuntimeError("Cannot find IPTS directory for run '12345'")
    with pytest.raises(RuntimeError, match=r"Cannot find IPTS directory"):
        s.loadFrom(item(), location())
    s.instrumentDonors.fetch.assert_not_called()


@pytest.mark.parametrize("useLiteMode", [False, True])
def test_load_only_the_mask(useLiteMode):
    s = source()
    data = s.loadFrom(item(useLiteMode), location())
    s.dataService.reductionPixelMaskPath.assert_called_once_with("12345", useLiteMode, TIMESTAMP)
    # A lite-mode mask gets a lite-mode donor.
    s.instrumentDonors.fetch.assert_called_once_with("12345", useLiteMode)
    s.grocer.executeRecipe.assert_called_once_with(
        filename=f"/reduction/12345/{'lite' if useLiteMode else 'native'}/{TIMESTAMP}/mask.h5",
        workspace="mask",
        loader=LOADER,
        instrumentPropertySource="InstrumentDonor",
        instrumentSource="donor",
        loaderArgs=json.dumps({"MaskWorkspace": "mask"}),
    )
    assert (data.workspace, data.loader, data.provenance) == ("mask", LOADER, [DataSourceKind.REDUCTION_OUTPUT])


def test_load_with_the_item_instrument():
    s = source()
    s.loadFrom(item(instrumentPropertySource="InstrumentFilename", instrumentSource="/instrument.xml"), location())
    s.instrumentDonors.fetch.assert_not_called()
    kwargs = s.grocer.executeRecipe.call_args.kwargs
    assert (kwargs["instrumentPropertySource"], kwargs["instrumentSource"]) == ("InstrumentFilename", "/instrument.xml")
