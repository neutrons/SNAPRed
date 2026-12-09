## Python standard imports.

import inspect

##
## In order to preserve the normal import order as much as possible,
##    test-related imports go last.
##
import unittest
import unittest.mock as mock
from datetime import datetime, timedelta
from pathlib import Path
from typing import List

import numpy as np
import pydantic
import pytest

## Mantid imports
from mantid.simpleapi import (
    DeleteWorkspace,
    mtd,
)
from mantid.testing import assert_almost_equal as assert_wksp_almost_equal
from util.Config_helpers import Config_override
from util.dao import DAOFactory
from util.helpers import arrayFromMask, createCompatibleMask, maskFromArray
from util.InstaEats import InstaEats
from util.SculleryBoy import SculleryBoy
from util.state_helpers import reduction_root_redirect

from snapred.backend.api.RequestScheduler import RequestScheduler
from snapred.backend.dao.indexing.Versioning import VERSION_START, VersionState
from snapred.backend.dao.ingredients import ArtificialNormalizationIngredients
from snapred.backend.dao.ingredients.ReductionIngredients import ReductionIngredients
from snapred.backend.dao.reduction.ReductionRecord import ReductionRecord
from snapred.backend.dao.request import (
    CreateArtificialNormalizationRequest,
    FarmFreshIngredients,
    ReductionExportRequest,
    ReductionRequest,
)
from snapred.backend.dao.request.ReductionRequest import Versions
from snapred.backend.dao.SNAPRequest import SNAPRequest
from snapred.backend.dao.state import DetectorState
from snapred.backend.dao.state.FocusGroup import FocusGroup
from snapred.backend.dao.WorkspaceMetadata import DiffcalStateMetadata, NormalizationStateMetadata, WorkspaceMetadata
from snapred.backend.data.DataExportService import DataExportService
from snapred.backend.data.DataFactoryService import DataFactoryService

## SNAPRed imports
from snapred.backend.error.ContinueWarning import ContinueWarning
from snapred.backend.error.RecoverableException import RecoverableException
from snapred.backend.error.StateValidationException import StateValidationException
from snapred.backend.profiling.ProgressRecorder import ComputationalOrder, ProgressRecorder
from snapred.backend.service.ReductionService import ReductionService
from snapred.meta.Config import Resource
from snapred.meta.InternalConstants import ReservedRunNumber
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceNameGenerator as wng

thisService = "snapred.backend.service.ReductionService."


def mockNormcalRunNumber(testCase: unittest.TestCase, groceryService, runNumber: str):
    """The normalization records name this calibration run (for the duration of the test)."""
    patcher = mock.patch.object(
        groceryService.dataService,
        "readNormalizationRecord",
        side_effect=lambda _runNumber, useLiteMode, _state, version: DAOFactory.normalizationRecord(
            runNumber=runNumber, useLiteMode=useLiteMode, version=version
        ),
    )
    patcher.start()
    testCase.addCleanup(patcher.stop)


class TestReductionService(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sculleryBoy = SculleryBoy()
        cls.instaEats = InstaEats()
        cls.localDataService = cls.instaEats.dataService

    @classmethod
    def tearDownClass(cls):
        pass

    def setUp(self):
        ## Mock `LocalDataService` and `GroceryService`
        ##   as used by `DataFactoryService` and `DataExportService` singletons:
        dataFactoryService = DataFactoryService()
        dataExportService = DataExportService()
        self.dataFactoryService_localDataServiceMock = mock.patch.object(
            dataFactoryService, "lookupService", self.localDataService
        )
        self.dataFactoryService_groceryServiceMock = mock.patch.object(
            dataFactoryService, "groceryService", self.instaEats
        )
        self.dataExportService_localDataServiceMock = mock.patch.object(
            dataExportService, "dataService", self.localDataService
        )
        self.dataFactoryService_localDataServiceMock.start()
        self.dataFactoryService_groceryServiceMock.start()
        self.dataExportService_localDataServiceMock.start()

        self.instance = self._initializeInstance()

        ## `ProgressRecorder` mocks: ##
        #      Notes:
        #        -- At the start of tests, almost certainly the `ProgressRecorder` module has already been imported.
        #           The fact that it is _disabled_ for the test environment means that any persistent data will not
        #           have been loaded, and tests start it will be "empty".
        #        -- Any mock that changes the state of `ProgressRecorder.enabled` needs to be applied correctly.
        #           It is important during testing, that at the time of application exit, the `ProgressRecorder`
        #           is in the _disabled_ state -- otherwise it will attempt to automatically unload its persistent data.
        #        -- In order to ensure consistent behavior for the unit tests, the `ProgressRecorder` singleton is
        #           re-initialized here, at the start of each test.
        #        -- The singleton should not be re-instantiated, as references to it exist in the closures of the
        #           `WallClockTime` decorator, which have already been applied at the import of the
        #           `ReductionService` module.
        ProgressRecorder.steps.clear()

        progressRecorderModule = inspect.getmodule(ProgressRecorder)
        # .. this mock entirely bypasses the `ProgressRecorder` function:
        self.progressRecorderMock = mock.patch.object(progressRecorderModule, "ProgressRecorder")

        # .. this mock allows the `ProgressRecorder` to function normally, while tracking all of its calls:
        self.progressRecorderWrapperMock = mock.patch.object(
            progressRecorderModule, "ProgressRecorder", wraps=progressRecorderModule.ProgressRecorder
        )

        self.request = ReductionRequest(
            runNumber="123",
            useLiteMode=False,
            timestamp=self.instance.getUniqueTimestamp(),
            versions=(1, 2),
            pixelMasks=[],
            keepUnfocused=True,
            convertUnitsTo="TOF",
            focusGroups=[FocusGroup(name="apple", definition="path/to/grouping")],
            artificialNormalizationIngredients=mock.Mock(spec=ArtificialNormalizationIngredients),
        )

    def tearDown(self) -> None:
        # Stop mocks applied to all tests
        self.dataFactoryService_localDataServiceMock.stop()
        self.dataFactoryService_groceryServiceMock.stop()
        self.dataExportService_localDataServiceMock.stop()

        # At the end of each test, clear out the workspaces
        self.clearoutWorkspaces()
        return super().tearDown()

    def clearoutWorkspaces(self) -> None:
        # Delete the workspaces created by loading
        for ws in mtd.getObjectNames():
            DeleteWorkspace(ws)

    @classmethod
    def _initializeInstance(cls) -> ReductionService:
        # If necessary, this method allows us to reinitialize the test instance.
        # For example, this will be necessary if we need to reload the `ReductionService`
        #   module, using overridden `Config` settings.

        instance = ReductionService()

        ## Mock out the assistant services
        instance.sousChef = cls.sculleryBoy
        instance.groceryService = cls.instaEats

        # `LocalDataService` as used by `DataFactoryService` and `DataExportService` is
        #    mocked out in `setUp`, not here.
        return instance

    def test_name(self):
        ## this makes codecov happy
        assert "reduction" == self.instance.name()

    def test_loadAllGroupings(self):
        data = self.instance.loadAllGroupings(self.request.runNumber, self.request.useLiteMode)
        assert pydantic.TypeAdapter(List[FocusGroup]).validate_python(data["focusGroups"])
        assert pydantic.TypeAdapter(List[str]).validate_python(data["groupingWorkspaces"])

        data = self.instance.loadAllGroupings(self.request.runNumber, self.request.useLiteMode, allowList=["Column"])
        assert len(data["focusGroups"]) == 1

    def test_loadAllGroupings_default(self):
        self.instance.dataFactoryService.getGroupingMap = mock.Mock(
            side_effect=StateValidationException(Exception("test"))
        )
        self.instance.dataFactoryService.getDefaultGroupingMap = mock.MagicMock()
        self.instance.loadAllGroupings(self.request.runNumber, self.request.useLiteMode)

        self.instance.dataFactoryService.getDefaultGroupingMap.assert_called_once()

    def test_fetchReductionGroupings(self):
        data = self.instance.fetchReductionGroupings(self.request)
        assert data == self.instance.loadAllGroupings(self.request.runNumber, self.request.useLiteMode)

    def test_prepReductionIngredients(self):
        # Call the method with the provided parameters
        result = self.instance.prepReductionIngredients(self.request)

        farmFresh = FarmFreshIngredients(
            runNumber=self.request.runNumber,
            useLiteMode=self.request.useLiteMode,
            timestamp=self.request.timestamp,
            focusGroups=self.request.focusGroups,
            keepUnfocused=self.request.keepUnfocused,
            convertUnitsTo=self.request.convertUnitsTo,
            versions=self.request.versions,
        )
        expected = self.instance.sousChef.prepReductionIngredients(farmFresh)
        expected.artificialNormalizationIngredients = self.request.artificialNormalizationIngredients

        assert ReductionIngredients.model_validate(result)
        assert result == expected

    def test_prepReductionIngredients_alternateiveCalibrationFile(self):
        # Call the method with the provided parameters
        self.request.alternativeCalibrationFilePath = "path/to/calibration/file"
        result = self.instance.prepReductionIngredients(self.request)

        farmFresh = FarmFreshIngredients(
            runNumber=self.request.runNumber,
            useLiteMode=self.request.useLiteMode,
            timestamp=self.request.timestamp,
            focusGroups=self.request.focusGroups,
            keepUnfocused=self.request.keepUnfocused,
            convertUnitsTo=self.request.convertUnitsTo,
            versions=Versions(0, self.request.versions.normalization),
        )
        expected = self.instance.sousChef.prepReductionIngredients(farmFresh)
        expected.artificialNormalizationIngredients = self.request.artificialNormalizationIngredients

        assert ReductionIngredients.model_validate(result)
        assert result == expected

    def test_fetchReductionGroceries(self):
        self.instance.dataFactoryService.getLatestApplicableCalibrationVersion = mock.Mock(return_value=1)
        self.instance.dataFactoryService.getLatestApplicableNormalizationVersion = mock.Mock(return_value=1)
        self.instance.groceryService._processNeutronDataCopy = mock.Mock()
        self.instance.groceryService._validateWorkspaceInstrument = mock.Mock()
        mockNormcalRunNumber(self, self.instance.groceryService, "123456")
        self.instance.groceryService.mantidSnapper = mock.Mock()
        self.instance.groceryService.checkPixelMask = mock.Mock(return_value=True)
        self.instance._markWorkspaceMetadata = mock.Mock()
        self.request.continueFlags = ContinueWarning.Type.UNSET
        res = self.instance.fetchReductionGroceries(self.request)
        assert "inputWorkspace" in res
        assert "normalizationWorkspace" in res

    def test_fetchReductionGroceries_live_data(self):
        # Verify that the live-data settings are passed correctly to the fetch methods.

        self.instance.dataFactoryService.getLatestApplicableCalibrationVersion = mock.Mock(return_value=1)
        self.instance.dataFactoryService.getLatestApplicableNormalizationVersion = mock.Mock(return_value=1)
        self.instance.dataFactoryService.constructStateId = mock.Mock(return_value=("state", None))
        self.instance.groceryService._processNeutronDataCopy = mock.Mock()
        self.instance.groceryService._validateWorkspaceInstrument = mock.Mock()
        mockNormcalRunNumber(self, self.instance.groceryService, "123456")
        self.instance._markWorkspaceMetadata = mock.Mock()
        self.instance.groceryService.dataService.hasLiveDataConnection = mock.Mock(return_value=True)

        request = self.request
        request.continueFlags = ContinueWarning.Type.UNSET
        request.liveDataMode = True
        request.liveDataDuration = timedelta(seconds=123)

        self.instance.groceryClerk.name("inputWorkspace").neutron(request.runNumber).useLiteMode(
            request.useLiteMode
        ).liveData(duration=request.liveDataDuration).diffCalVersion(1).state("state").dirty().add()
        liveDataInputGroceryItem = self.instance.groceryClerk.buildList()[0]

        res = self.instance.fetchReductionGroceries(request)  # noqa: F841
        self.instance.groceryService.fetchNeutronDataSingleUse.assert_called_with(liveDataInputGroceryItem)

    def test_fetchReductionGroceries_use_mask(self):
        """
        Check that this properly handles using the reduction mask.
        This actually sets if the mask workspace inside the RECIPE is set.
        - when a mask is created by prepCombineMask and is non-empty, then should be sent to recipe
        - otherwise, there should be no mask sent to the recipe
        """
        from snapred.backend.recipe.ReductionRecipe import ReductionRecipe

        self.instance.dataFactoryService.getLatestApplicableCalibrationVersion = mock.Mock(return_value=1)
        self.instance.dataFactoryService.getLatestApplicableNormalizationVersion = mock.Mock(return_value=1)
        self.instance.groceryService._processNeutronDataCopy = mock.Mock()
        self.instance.groceryService._validateWorkspaceInstrument = mock.Mock()
        mockNormcalRunNumber(self, self.instance.groceryService, "123456")
        self.instance._markWorkspaceMetadata = mock.Mock()
        self.instance.prepCombinedMask = mock.Mock(return_value=mock.sentinel.mask)
        self.request.continueFlags = ContinueWarning.Type.UNSET

        rx = ReductionRecipe()

        # situation where mask is true -- ensure mask is set
        self.instance.groceryService.checkPixelMask = mock.Mock(return_value=True)
        res = self.instance.fetchReductionGroceries(self.request)
        res["groupingWorkspaces"] = [mock.sentinel.groupingWS]
        rx.unbagGroceries(res)
        assert rx.maskWs == mock.sentinel.mask

        # change mask to be false -- make sure unused
        self.instance.groceryService.checkPixelMask.return_value = False
        res = self.instance.fetchReductionGroceries(self.request)
        res["groupingWorkspaces"] = [mock.sentinel.groupingWS]
        rx.unbagGroceries(res)
        assert rx.maskWs == ""

    def test__reduction_N_ref(self):
        inputFileSize = 409600
        self.instance._getGroupingMap = mock.Mock(
            return_value={"bank": mock.sentinel.back, "column": mock.sentinel.column}
        )
        mockInputPath = mock.Mock(
            spec=Path,
            exists=mock.Mock(return_value=True),
            stat=mock.Mock(return_value=mock.Mock(st_size=inputFileSize)),
        )
        self.instance.groceryService.createNeutronFilePath = mock.Mock(return_value=mockInputPath)
        expected = float(
            len(self.instance._getGroupingMap.return_value) * float(mockInputPath.stat.return_value.st_size)
        )
        assert self.instance._reduction_N_ref(self.request) == expected
        self.instance._getGroupingMap.assert_called_once_with(self.request.runNumber, self.request.useLiteMode)
        self.instance.groceryService.createNeutronFilePath.assert_called_once_with(
            self.request.runNumber, self.request.useLiteMode
        )
        mockInputPath.exists.assert_called_once()
        mockInputPath.stat.assert_called_once()

        # input path doesn't exist: returns `None`
        self.instance._getGroupingMap.reset_mock()
        self.instance.groceryService.createNeutronFilePath.reset_mock()
        mockInputPath.reset_mock()
        mockInputPath.exists.return_value = False
        assert self.instance._reduction_N_ref(self.request) is None
        self.instance._getGroupingMap.assert_called_once_with(self.request.runNumber, self.request.useLiteMode)
        self.instance.groceryService.createNeutronFilePath.assert_called_once()
        mockInputPath.exists.assert_called_once()
        mockInputPath.stat.assert_not_called()

        # live-data mode: returns `None`
        self.instance._getGroupingMap.reset_mock()
        self.instance.groceryService.createNeutronFilePath.reset_mock()
        mockInputPath.reset_mock()
        self.request.liveDataMode = True
        assert self.instance._reduction_N_ref(self.request) is None
        self.instance._getGroupingMap.assert_called_once_with(self.request.runNumber, self.request.useLiteMode)
        self.instance.groceryService.createNeutronFilePath.assert_not_called()
        mockInputPath.exists.assert_not_called()
        mockInputPath.stat.assert_not_called()

        # no groupings: returns `None`
        self.instance._getGroupingMap.reset_mock()
        self.instance._getGroupingMap.return_value = {}
        self.instance.groceryService.createNeutronFilePath.reset_mock()
        mockInputPath.reset_mock()
        self.request.liveDataMode = False
        assert self.instance._reduction_N_ref(self.request) is None
        self.instance._getGroupingMap.assert_called_once_with(self.request.runNumber, self.request.useLiteMode)
        self.instance.groceryService.createNeutronFilePath.assert_not_called()
        mockInputPath.exists.assert_not_called()
        mockInputPath.stat.assert_not_called()

    @mock.patch(thisService + "ReductionRecipe")
    def test_reduction(self, mockReductionRecipe):
        mockReductionRecipe.return_value = mock.Mock()
        mockResult = {
            "result": True,
            "outputs": ["one", "two", "three"],
        }
        mockReductionRecipe.return_value.cook = mock.Mock(return_value=mockResult)
        self.instance.dataFactoryService.getLatestApplicableCalibrationVersion = mock.Mock(return_value=1)
        self.instance.dataFactoryService.stateExists = mock.Mock(return_value=True)
        self.instance.dataFactoryService.calibrationExists = mock.Mock(return_value=True)
        self.instance.dataFactoryService.getLatestApplicableNormalizationVersion = mock.Mock(return_value=1)
        self.instance.dataFactoryService.normalizationExists = mock.Mock(return_value=True)
        self.instance.dataFactoryService.constructStateId = mock.Mock(return_value=("state", None))
        self.instance.groceryService._processNeutronDataCopy = mock.Mock()
        self.instance.groceryService._validateWorkspaceInstrument = mock.Mock()
        mockNormcalRunNumber(self, self.instance.groceryService, "123456")
        self.instance.groceryService.getSNAPRedWorkspaceMetadata = mock.Mock(
            return_value=WorkspaceMetadata(
                diffcalState=DiffcalStateMetadata.EXISTS,
                normalizationState=NormalizationStateMetadata.EXISTS,
            )
        )
        self.instance._markWorkspaceMetadata = mock.Mock()

        result = self.instance.reduction(self.request)
        groupings = self.instance.fetchReductionGroupings(self.request)
        ingredients = self.instance.prepReductionIngredients(self.request)
        ingredients.isDiagnostic = False
        groceries = self.instance.fetchReductionGroceries(self.request)
        groceries["groupingWorkspaces"] = groupings["groupingWorkspaces"]
        mockReductionRecipe.assert_called()
        mockReductionRecipe.return_value.cook.assert_called_once_with(ingredients, groceries)
        assert result.record.workspaceNames == mockReductionRecipe.return_value.cook.return_value["outputs"]

    @mock.patch(thisService + "datetime")
    @mock.patch.object(inspect.getmodule(ProgressRecorder), "ProgressRecorder")
    @mock.patch(thisService + "ReductionResponse")
    @mock.patch(thisService + "ReductionRecipe")
    def test_reduction_full_sequence(
        self, mockReductionRecipe, mockReductionResponse, mockProgressRecorder, mock_datetime
    ):
        # This mock ensures that the `ProgressRecorder` does nothing during this test.
        # The test of reduction + profiling is next.
        # (And here, we just need to do something with `mockProgressRecorder` so that Ruff shuts up!)
        mockProgressRecorder.return_value = mock.Mock()
        mockReductionRecipe.return_value = mock.Mock()
        mockResult = {"result": True, "outputs": ["one", "two", "three"], "unfocusedWS": mock.Mock()}
        mockReductionRecipe.return_value.cook = mock.Mock(return_value=mockResult)

        startTime = datetime.utcnow()
        executionTime = timedelta(microseconds=116)
        endTime = startTime + executionTime
        mock_datetime.utcnow = mock.Mock(side_effect=[startTime, endTime])

        self.instance.dataFactoryService.getThisOrLatestCalibrationVersion = mock.Mock(return_value=1)
        self.instance.dataFactoryService.stateExists = mock.Mock(return_value=True)
        self.instance.dataFactoryService.calibrationExists = mock.Mock(return_value=True)
        self.instance.dataFactoryService.getThisOrLatestNormalizationVersion = mock.Mock(return_value=1)
        self.instance.dataFactoryService.normalizationExists = mock.Mock(return_value=True)
        self.instance._markWorkspaceMetadata = mock.Mock()

        self.instance.fetchReductionGroupings = mock.Mock(
            return_value={"focusGroups": mock.Mock(), "groupingWorkspaces": mock.Mock()}
        )
        self.instance.fetchReductionGroceries = mock.Mock(
            return_value={"combinedPixelMask": mock.Mock(), "inputWorkspace": mock.Mock()}
        )
        self.instance.groceryService.getSNAPRedWorkspaceMetadata = mock.Mock(
            return_value=WorkspaceMetadata(
                diffcalState=DiffcalStateMetadata.EXISTS,
                normalizationState=NormalizationStateMetadata.EXISTS,
            )
        )
        self.instance.prepReductionIngredients = mock.Mock(return_value=mock.Mock())
        self.instance._createReductionRecord = mock.Mock(return_value=mock.Mock())

        request_ = self.request.model_copy()
        self.instance.reduction(request_)

        self.instance.fetchReductionGroupings.assert_called_once_with(request_)
        assert request_.focusGroups == self.instance.fetchReductionGroupings.return_value["focusGroups"]
        self.instance.fetchReductionGroceries.assert_called_once_with(request_)
        self.instance.prepReductionIngredients.assert_called_once_with(
            request_, self.instance.fetchReductionGroceries.return_value["combinedPixelMask"]
        )
        assert (
            self.instance.fetchReductionGroceries.return_value["groupingWorkspaces"]
            == self.instance.fetchReductionGroupings.return_value["groupingWorkspaces"]
        )

        self.instance._createReductionRecord.assert_called_once_with(
            request_,
            self.instance.prepReductionIngredients.return_value,
            mockReductionRecipe.return_value.cook.return_value["outputs"],
        )
        mockReductionResponse.assert_called_once_with(
            record=self.instance._createReductionRecord.return_value,
            unfocusedData=mockReductionRecipe.return_value.cook.return_value["unfocusedWS"],
            executionTime=executionTime,
        )

    @mock.patch(thisService + "ReductionResponse")
    @mock.patch(thisService + "ReductionRecipe")
    def test_reduction_profiling(self, mockReductionRecipe, mockReductionResponse):  # noqa: ARG002
        with (
            # Enable the `ProgressRecorder`: this changes the state of the <classproperty> `enabled`, but
            #   does not regenerate the singleton instance.  This is what we want, because for these tests
            #   we do not want to load the persistent data in "${user.application.data.home}/workflows_data/timing/...".
            Config_override("application.workflows_data.timing.enabled", True),
            # Wrap the `ProgressRecorder` singleton so we can track its calls:
            self.progressRecorderWrapperMock as mockProgressRecorder,
        ):
            # Notes:
            #  -- `ReductionService._reduction_N_ref` will be called by the `ProgressRecorder` methods.
            #     However, as the `WallClockTime` decorator was applied at the time `ReductionService` was
            #     originally imported, the `step` used by the `ProgressRecorder` contains a reference
            #     to the original version of that method.
            #  -- In case mocking the method is actually required, the following approach works.
            #     Here we obtain the correct reference by directly examining the closure object
            #     produced by the decorator.
            ## mock.patch.object(
            ##     self.instance.reduction.__func__.__closure__[1].cell_contents, "N_ref",
            ##     spec=FunctionType,
            ## ) as mock_N_ref
            #
            #  .. and then, at the start of the with-statement's body:
            ## mock_N_ref.__code__.co_code = "SOMETHING_TO_HASH".encode("utf8")
            ## mock_N_ref.return_value = 4096.0
            #
            # This seemed quite fragile to me, and for that reason I decided to take it out.

            mockResult = {"result": True, "outputs": ["one", "two", "three"], "unfocusedWS": mock.Mock()}
            mockReductionRecipe.return_value.cook.return_value = mockResult

            self.instance.dataFactoryService.getLatestApplicableCalibrationVersion = mock.Mock(return_value=1)
            self.instance.dataFactoryService.stateExists = mock.Mock(return_value=True)
            self.instance.dataFactoryService.calibrationExists = mock.Mock(return_value=True)
            self.instance.dataFactoryService.getLatestApplicableNormalizationVersion = mock.Mock(return_value=1)
            self.instance.dataFactoryService.normalizationExists = mock.Mock(return_value=True)
            self.instance.dataFactoryService.constructStateId = mock.Mock(return_value=("state", None))
            self.instance.groceryService._processNeutronDataCopy = mock.Mock()
            mockNormcalRunNumber(self, self.instance.groceryService, "123456")
            self.instance._markWorkspaceMetadata = mock.Mock()

            self.instance.fetchReductionGroupings = mock.Mock(
                return_value={"focusGroups": mock.Mock(), "groupingWorkspaces": mock.Mock()}
            )
            self.instance.fetchReductionGroceries = mock.Mock(
                return_value={"combinedPixelMask": mock.Mock(), "inputWorkspace": mock.Mock()}
            )
            self.instance.groceryService.getSNAPRedWorkspaceMetadata = mock.Mock(
                return_value=WorkspaceMetadata(
                    diffcalState=DiffcalStateMetadata.EXISTS,
                    normalizationState=NormalizationStateMetadata.EXISTS,
                )
            )
            self.instance.prepReductionIngredients = mock.Mock()
            self.instance._createReductionRecord = mock.Mock()

            request_ = self.request.model_copy()
            result = self.instance.reduction(request_)  # noqa: F841

            groupings = self.instance.fetchReductionGroupings(request_)
            ingredients = self.instance.prepReductionIngredients(request_)
            groceries = self.instance.fetchReductionGroceries(request_)
            groceries["groupingWorkspaces"] = groupings["groupingWorkspaces"]
            mockReductionRecipe.assert_called()
            mockReductionRecipe.return_value.cook.assert_called_once_with(ingredients, groceries)

            # Decorated call:
            implicitStepKey = ("snapred.backend.service.ReductionService", "ReductionService.reduction", None)

            # Context-manager call:
            stepName = "load-and-prepare-data"
            explicitStepKey = implicitStepKey[:-1] + (stepName,)

            # As discussed above: if `_reduction_N_ref` were mocked,
            #   the following assertion is successful.
            ## assert mock_N_ref.call_count == 2
            ## mock_N_ref.assert_called_with(
            ##     self.instance,
            ##     self.request
            ## )

            assert mockProgressRecorder.record.call_count == 3

            # Decorated call for `ReductionService.reduce()`:
            mockProgressRecorder.record.assert_any_call(
                stepName=None,
                # The decorator wrapper function calls `record` with the unwrapped
                #   `Reduction.reduction`.
                callerOrStackFrameOverride=ReductionService.reduction.__wrapped__,
                N_ref=ReductionService._reduction_N_ref,
                N_ref_args=((self.instance, request_), {}),
                order=ComputationalOrder.O_N,
                enableLogging=False,
            )

            # It's difficult to obtain the actual stack frame that will be passed in.
            #   However, it's important that the `callerOrStackFrameOverride` arg is set.
            class NotNone:
                def __eq__(self, other):
                    return other is not None

            # Context-manager call for `ReductionService.reduce`:
            #   `stepName="load-and-prepare-data"`.
            mockProgressRecorder.record.assert_any_call(
                stepName=stepName,
                callerOrStackFrameOverride=NotNone(),
                N_ref=ReductionService._reduction_N_ref,
                N_ref_args=((self.instance, request_), {}),
                order=ComputationalOrder.O_N,
                enableLogging=False,
            )
            assert mockProgressRecorder.stop.call_count == mockProgressRecorder.record.call_count
            mockProgressRecorder.stop.assert_any_call(implicitStepKey)
            mockProgressRecorder.stop.assert_any_call(explicitStepKey)

    def test_reduction_noState_withWritePerms(self):
        mockRequest = mock.Mock()
        self.instance.dataFactoryService.stateExists = mock.Mock(return_value=False)
        self.instance.checkReductionWritePermissions = mock.Mock(return_value=True)
        with pytest.raises(RecoverableException, match="State uninitialized"):
            self.instance.validateReduction(mockRequest)

    def test_reduction_noState_noWritePerms(self):
        mockRequest = mock.Mock()
        self.instance.dataFactoryService.stateExists = mock.Mock(return_value=False)
        self.instance.checkCalibrationWritePermissions = mock.Mock(return_value=False)
        self.instance.getSavePath = mock.Mock(return_value="path")
        with pytest.raises(
            RuntimeError,
            match=r".*This run has not been initialized for reduction and you lack the necessary permissions*",
        ):
            self.instance.validateReduction(mockRequest)

    def test_markWorkspaceMetadata(self):
        request = mock.Mock(
            continueFlags=ContinueWarning.Type.UNSET, alternativeState=None, alternativeCalibrationFilePath=None
        )
        metadata = WorkspaceMetadata(diffcalState="exists", normalizationState="exists")
        wsName = "test"
        self.instance.groceryService = mock.Mock()
        self.instance._markWorkspaceMetadata(request, wsName)
        self.instance.groceryService.writeWorkspaceMetadataAsTags.assert_called_once_with(wsName, metadata)

    def test_markWorkspaceMetadata_continue(self):
        request = mock.Mock(continueFlags=ContinueWarning.Type.MISSING_DIFFRACTION_CALIBRATION)
        metadata = WorkspaceMetadata(diffcalState="none", normalizationState="exists")
        wsName = "test"
        self.instance.groceryService = mock.Mock()
        self.instance._markWorkspaceMetadata(request, wsName)
        self.instance.groceryService.writeWorkspaceMetadataAsTags.assert_called_once_with(wsName, metadata)

    def test_markWorkspaceMetadata_alternativeCalibrationFilePath(self):
        request = mock.Mock(
            continueFlags=ContinueWarning.Type.UNSET,
            alternativeState=None,
            alternativeCalibrationFilePath="path/to/calibration/file",
        )
        metadata = WorkspaceMetadata(
            diffcalState="alternate", altDiffcalPath="path/to/calibration/file", normalizationState="exists"
        )
        wsName = "test"
        self.instance.groceryService = mock.Mock()
        self.instance._markWorkspaceMetadata(request, wsName)
        self.instance.groceryService.writeWorkspaceMetadataAsTags.assert_called_once_with(wsName, metadata)

    def test_markWorkspaceMetadata_continueNormalization(self):
        request = mock.Mock(
            continueFlags=ContinueWarning.Type.MISSING_NORMALIZATION,
            alternativeState=None,
            alternativeCalibrationFilePath=None,
        )
        metadata = WorkspaceMetadata(diffcalState="exists", normalizationState="fake")
        wsName = "test"
        self.instance.groceryService = mock.Mock()
        self.instance._markWorkspaceMetadata(request, wsName)
        self.instance.groceryService.writeWorkspaceMetadataAsTags.assert_called_once_with(wsName, metadata)

    def test_markWorkspaceMetadata_state(self):
        self.instance.dataFactoryService.getLatestApplicableCalibrationVersion = mock.Mock(return_value=1)
        self.instance.dataFactoryService.getCalibrationDataPath = mock.Mock(return_value="path")

        request = mock.Mock(continueFlags=ContinueWarning.Type.UNSET, alternativeState="fake")
        metadata = WorkspaceMetadata(diffcalState="alternate", altDiffcalPath="path", normalizationState="exists")
        wsName = "test"
        self.instance.groceryService = mock.Mock()
        self.instance._markWorkspaceMetadata(request, wsName)
        self.instance.groceryService.writeWorkspaceMetadataAsTags.assert_called_once_with(wsName, metadata)

    def test_saveReduction(self):
        with (
            mock.patch.object(self.instance.dataExportService, "exportReductionRecord") as mockExportRecord,
            mock.patch.object(self.instance.dataExportService, "exportReductionData") as mockExportData,
            self.progressRecorderMock,
        ):
            runNumber = "123456"
            useLiteMode = True
            timestamp = self.instance.getUniqueTimestamp()
            record = ReductionRecord.model_construct(
                runNumber=runNumber,
                useLiteMode=useLiteMode,
                timestamp=timestamp,
            )
            request = ReductionExportRequest(record=record)
            with reduction_root_redirect(self.localDataService):
                self.instance.saveReduction(request)
                mockExportRecord.assert_called_once_with(record)
                mockExportData.assert_called_once_with(record)

    def test_saveReduction_LIVE(self):
        # Nothing is written to disk for live data without a run number.
        with (
            mock.patch.object(self.instance.dataExportService, "exportReductionRecord") as mockExportRecord,
            mock.patch.object(self.instance.dataExportService, "exportReductionData") as mockExportData,
        ):
            record = ReductionRecord.model_construct(
                runNumber=ReservedRunNumber.LIVE.value,
                useLiteMode=True,
                timestamp=self.instance.getUniqueTimestamp(),
            )
            self.instance.saveReduction(ReductionExportRequest(record=record))
            mockExportRecord.assert_not_called()
            mockExportData.assert_not_called()

    def test_loadReduction(self):
        ## this makes codecov happy
        with pytest.raises(NotImplementedError):
            self.instance.loadReduction(
                stateId="babeeeee",
                timestamp=self.instance.getUniqueTimestamp(),
            )

    def test_hasState(self):
        assert self.instance.hasState("123456")
        assert not self.instance.hasState("not a state")
        assert not self.instance.hasState("1")

    def test_uniqueTimestamp(self):
        with mock.patch.object(self.instance.dataExportService, "getUniqueTimestamp") as mockTimestamp:
            mockTimestamp.return_value = 123.456
            assert self.instance.getUniqueTimestamp() == mockTimestamp.return_value

    def test_checkReductionWritePermissions(self):
        with (
            mock.patch.object(self.instance.dataExportService, "checkWritePermissions") as mockcheckWritePermissions,
            mock.patch.object(self.instance.dataExportService, "getReductionStateRoot") as mockGetReductionStateRoot,
        ):
            runNumber = "12345"
            mockcheckWritePermissions.return_value = True
            mockGetReductionStateRoot.return_value = Path("/reduction/state/root")
            assert self.instance.checkReductionWritePermissions(runNumber)
            mockcheckWritePermissions.assert_called_once_with(mockGetReductionStateRoot.return_value)
            mockGetReductionStateRoot.assert_called_once_with(runNumber)

    def test_checkReductionWritePermissions_no_IPTS(self):
        with (
            mock.patch.object(self.instance.dataExportService, "checkWritePermissions") as mockcheckWritePermissions,
            mock.patch.object(self.instance.dataExportService, "getReductionStateRoot") as mockGetReductionStateRoot,
        ):
            runNumber = "12345"
            mockcheckWritePermissions.return_value = True
            mockGetReductionStateRoot.side_effect = RuntimeError("Cannot find IPTS directory")
            expected = self.instance.checkReductionWritePermissions(runNumber)
            assert not expected

    def test_checkReductionWritePermissions_other_exception(self):
        with (
            mock.patch.object(self.instance.dataExportService, "checkWritePermissions") as mockcheckWritePermissions,
            mock.patch.object(self.instance.dataExportService, "getReductionStateRoot") as mockGetReductionStateRoot,
        ):
            runNumber = "12345"
            mockcheckWritePermissions.return_value = True
            mockGetReductionStateRoot.side_effect = RuntimeError("some other error")
            with pytest.raises(RuntimeError, match="some other error"):
                expected = self.instance.checkReductionWritePermissions(runNumber)  # noqa: F841

    def test_getSavePath(self):
        with mock.patch.object(self.instance.dataExportService, "getReductionStateRoot") as mockGetReductionStateRoot:
            runNumber = "12345"
            expected = Path("/reduction/state/root")
            mockGetReductionStateRoot.return_value = expected
            actual = self.instance.getSavePath(runNumber)
            assert actual == expected
            mockGetReductionStateRoot.assert_called_once_with(runNumber)

    def test_getSavePath_no_IPTS(self):
        with mock.patch.object(self.instance.dataExportService, "getReductionStateRoot") as mockGetReductionStateRoot:
            runNumber = "12345"
            mockGetReductionStateRoot.side_effect = RuntimeError("Cannot find IPTS directory")
            actual = self.instance.getSavePath(runNumber)
            assert actual is None

    def test_getSavePath_other_exception(self):
        with mock.patch.object(self.instance.dataExportService, "getReductionStateRoot") as mockGetReductionStateRoot:
            runNumber = "12345"
            mockGetReductionStateRoot.side_effect = RuntimeError("some other error")
            with pytest.raises(RuntimeError, match="some other error"):
                actual = self.instance.getSavePath(runNumber)  # noqa: F841

    def test_getStateIds(self):
        expectedStateIds = ["0" * 16, "1" * 16, "2" * 16, "3" * 16]
        with mock.patch.object(self.instance.dataFactoryService, "constructStateId") as mockConstructStateId:
            runNumbers = ["4" * 6, "5" * 6, "6" * 6, "7" * 6]
            mockConstructStateId.side_effect = lambda runNumber: (
                dict(zip(runNumbers, expectedStateIds))[runNumber],
                None,
            )
            actualStateIds = self.instance.getStateIds(runNumbers)
            assert actualStateIds == expectedStateIds
            mockConstructStateId.call_count == len(runNumbers)

    def test_groupRequests(self):
        payload = self.request.json()
        request = SNAPRequest(path="test", payload=payload)

        scheduler = RequestScheduler()
        self.instance.registerGrouping("", self.instance._groupByStateId)
        self.instance.registerGrouping("", self.instance._groupByVanadiumVersion)
        groupings = self.instance.getGroupings("")
        result = scheduler.handle([request], groupings)

        # Verify the request is sorted by state id then normalization version
        mockDataFactory = mock.Mock()
        mockDataFactory.getLatestApplicableNormalizationVersion.side_effect = [0, 1]
        mockDataFactory.constructStateId.return_value = ("state1", "_")
        self.instance.dataFactoryService = mockDataFactory

        # now sort
        result = scheduler.handle(
            [request, request], [self.instance._groupByStateId, self.instance._groupByVanadiumVersion]
        )

        assert result["root"]["state1"]["normalization_1"][0] == request
        assert result["root"]["state1"]["normalization_0"][0] == request

    def test_validateReduction(self):
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = mock.sentinel.version
        fakeDataService.normalizationExists.return_value = True
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        self.instance.validateReduction(self.request)

    def test_validateReduction_alternativeCalibrationFilePath_notExist(self):
        self.request.alternativeCalibrationFilePath = Path("path/to/nonexistent/calibration/file")
        with pytest.raises(RuntimeError, match="does not exist"):
            self.instance.validateReduction(self.request)

    def test_validateReduction_noCalibration(self):
        # assert ContinueWarning is raised

        # copilot come on, we have tested for exceptions before, please pick up on this
        # its even in the same file
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = VERSION_START()
        fakeDataService.normalizationExists.return_value = True
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        with pytest.raises(ContinueWarning) as excInfo:
            self.instance.validateReduction(self.request)
        assert excInfo.value.model.flags == ContinueWarning.Type.MISSING_DIFFRACTION_CALIBRATION

    def test_validateReduction_noCalibration_error(self):
        # assert ContinueWarning is raised:
        #   when the state is uninitialized, `getLatestApplicableCalibrationVersion` will return `None`.
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = None
        fakeDataService.normalizationExists.return_value = True
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        with pytest.raises(
            RuntimeError,
            match="Usage error.*diffraction-calibration version should always be at least the default version.*",
        ):
            self.instance.validateReduction(self.request)

    def test_validateReduction_noNormalization(self):
        # assert ContinueWarning is raised
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = mock.sentinel.version
        fakeDataService.normalizationExists.return_value = False
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        with pytest.raises(ContinueWarning) as excInfo:
            self.instance.validateReduction(self.request)
        assert excInfo.value.model.flags == ContinueWarning.Type.MISSING_NORMALIZATION

    def test_validateReduction_reentry(self):
        # assert ContinueWarning is NOT raised multiple times
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = VERSION_START()
        fakeDataService.normalizationExists.return_value = False
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        self.request.continueFlags = (
            ContinueWarning.Type.MISSING_DIFFRACTION_CALIBRATION | ContinueWarning.Type.MISSING_NORMALIZATION
        )
        self.instance.validateReduction(self.request)

    def test_validateReduction_no_permissions(self):
        # assert ContinueWarning is raised
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = mock.sentinel.version
        fakeDataService.normalizationExists.return_value = True
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        fakeExportService = mock.Mock()
        fakeExportService.checkWritePermissions.return_value = False
        self.instance.dataExportService = fakeExportService
        with pytest.raises(ContinueWarning) as excInfo:
            self.instance.validateReduction(self.request)
        assert excInfo.value.model.flags == ContinueWarning.Type.NO_WRITE_PERMISSIONS

    def test_validateReduction_no_permissions_LIVE(self):
        # Registered live data without a run number is treated as live data: the write-permissions check
        #   does not apply.  Data registered under a real run number is checked as usual.
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = mock.sentinel.version
        fakeDataService.normalizationExists.return_value = True
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        for runNumber, registered, checked in (
            (ReservedRunNumber.LIVE.value, True, False),
            (ReservedRunNumber.LIVE.value, False, True),
            (self.request.runNumber, True, True),
        ):
            with (
                self.subTest(runNumber=runNumber, registered=registered),
                mock.patch("snapred.backend.service.ReductionService.NeutronDataRegistrations") as mockRegistrations,
            ):
                mockRegistrations.return_value.isRegistered.return_value = registered
                self.instance.checkReductionWritePermissions = mock.Mock(return_value=False)
                request = self.request.model_copy(update={"runNumber": runNumber})
                if checked:
                    with pytest.raises(ContinueWarning) as excInfo:
                        self.instance.validateReduction(request)
                    assert excInfo.value.model.flags == ContinueWarning.Type.NO_WRITE_PERMISSIONS
                    self.instance.checkReductionWritePermissions.assert_called_once_with(runNumber)
                else:
                    self.instance.validateReduction(request)
                    self.instance.checkReductionWritePermissions.assert_not_called()

    def test_validateReduction_no_permissions_with_path(self):
        # assert ContinueWarning is raised, and a path actually exists
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = mock.sentinel.version
        fakeDataService.normalizationExists.return_value = True
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        fakeExportService = mock.Mock()
        fakeExportService.checkWritePermissions.return_value = False
        self.instance.dataExportService = fakeExportService
        self.instance.getSavePath = mock.Mock(return_value="any/existing/path")
        with pytest.raises(ContinueWarning, match=".*It looks like you don't have permissions to write.*"):
            self.instance.validateReduction(self.request)

    def test_validateReduction_no_permissions_no_IPTS(self):
        # assert ContinueWarning is raised, and there's no IPTS
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = mock.sentinel.version
        fakeDataService.normalizationExists.return_value = True
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        fakeExportService = mock.Mock()
        fakeExportService.checkWritePermissions.return_value = False
        self.instance.dataExportService = fakeExportService
        self.instance.getSavePath = mock.Mock(return_value=None)
        with pytest.raises(ContinueWarning, match=".*No IPTS-directory exists yet for run*"):
            self.instance.validateReduction(self.request)

    def test_validateReduction_no_permissions_reentry(self):
        # assert ContinueWarning is NOT raised multiple times
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = mock.sentinel.version
        fakeDataService.normalizationExists.return_value = True
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        fakeExportService = mock.Mock()
        fakeExportService.checkReductionWritePermissions.return_value = False
        self.instance.dataExportService = fakeExportService
        self.request.continueFlags = ContinueWarning.Type.NO_WRITE_PERMISSIONS
        self.instance.validateReduction(self.request)

    def test_validateReduction_no_permissions_and_no_calibrations(self):
        # assert that the correct ContinueWarning is raised
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = VERSION_START()
        fakeDataService.normalizationExists.return_value = False
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService

        fakeExportService = mock.Mock()
        fakeExportService.checkReductionWritePermissions.return_value = False
        self.instance.dataExportService = fakeExportService

        with pytest.raises(ContinueWarning) as excInfo:
            self.instance.validateReduction(self.request)

        assert excInfo.value.model.flags == (
            ContinueWarning.Type.MISSING_DIFFRACTION_CALIBRATION | ContinueWarning.Type.MISSING_NORMALIZATION
        )

    def test_validateReduction_no_permissions_and_no_calibrations_first_reentry(self):
        # assert ContinueWarning is raised
        fakeDataService = mock.Mock()
        fakeDataService.calibrationExists.return_value = False
        fakeDataService.normalizationExists.return_value = False
        fakeDataService.constructStateId.return_value = ("state", None)
        self.instance.dataFactoryService = fakeDataService
        fakeExportService = mock.Mock()
        fakeExportService.checkWritePermissions.return_value = False
        self.instance.dataExportService = fakeExportService
        self.request.continueFlags = (
            ContinueWarning.Type.MISSING_DIFFRACTION_CALIBRATION | ContinueWarning.Type.MISSING_NORMALIZATION
        )

        with pytest.raises(ContinueWarning) as excInfo:
            self.instance.validateReduction(self.request)
        assert excInfo.value.model.flags == ContinueWarning.Type.NO_WRITE_PERMISSIONS

    def test_validateReduction_no_permissions_and_no_calibrations_second_reentry(self):
        # assert ContinueWarning is raised
        fakeDataService = mock.Mock()
        fakeDataService.getLatestApplicableCalibrationVersion.return_value = VERSION_START()
        fakeDataService.normalizationExists.return_value = False
        fakeDataService.constructStateId.return_value = ("fake", None)
        self.instance.dataFactoryService = fakeDataService
        fakeExportService = mock.Mock()
        fakeExportService.checkReductionWritePermissions.return_value = False
        self.instance.dataExportService = fakeExportService
        self.request.continueFlags = (
            ContinueWarning.Type.MISSING_DIFFRACTION_CALIBRATION
            | ContinueWarning.Type.MISSING_NORMALIZATION
            | ContinueWarning.Type.NO_WRITE_PERMISSIONS
        )
        # Note: this tests re-entry for the _first_ continue-anyway check,
        #   and in addition, re-entry for the second continue-anyway check.
        self.instance.validateReduction(self.request)

    @mock.patch(thisService + "ArtificialNormalizationRecipe")
    def test_artificialNormalization(self, mockArtificialNormalizationRecipe):
        mockArtificialNormalizationRecipe.return_value = mock.Mock()
        mockResult = mock.Mock()
        mockArtificialNormalizationRecipe.return_value.executeRecipe.return_value = mockResult

        request = CreateArtificialNormalizationRequest(
            runNumber="123",
            useLiteMode=False,
            peakWindowClippingSize=5,
            smoothingParameter=0.1,
            decreaseParameter=True,
            lss=True,
            diffractionWorkspace="mock_diffraction_workspace",
            outputWorkspace="artificial_norm_dsp_column_000123_preview",
        )

        result = self.instance.artificialNormalization(request)

        mockArtificialNormalizationRecipe.return_value.executeRecipe.assert_called_once_with(
            InputWorkspace=request.diffractionWorkspace,
            peakWindowClippingSize=request.peakWindowClippingSize,
            smoothingParameter=request.smoothingParameter,
            decreaseParameter=request.decreaseParameter,
            lss=request.lss,
            OutputWorkspace=request.outputWorkspace,
        )
        assert result == mockResult

    @mock.patch(thisService + "ConvertUnitsRecipe")
    @mock.patch(thisService + "ReductionGroupProcessingRecipe")
    @mock.patch(thisService + "GroceryService")
    @mock.patch(thisService + "DataFactoryService")
    def test_grabWorkspaceforArtificialNorm(
        self,
        mockDataFactoryService,
        mockGroceryService,
        mockReductionGroupProcessingRecipe,
        mockConvertUnitsRecipe,  # noqa: ARG002
    ):
        self.instance.groceryService = mockGroceryService
        self.instance.dataFactoryService = mockDataFactoryService
        self.instance.groceryClerk = mock.Mock()
        request = ReductionRequest(
            runNumber="123",
            useLiteMode=False,
            timestamp=self.instance.getUniqueTimestamp(),
            versions=(1, 2),
            pixelMasks=[],
            focusGroups=[FocusGroup(name="apple", definition="path/to/grouping")],
        )

        mockIngredients = mock.Mock()
        mockIngredients.pixelGroups = [mock.Mock()]

        runWorkspaceName = "runworkspace"
        columnGroupingWS = "columnGroupingWS"
        self.instance.groceryService.fetchGroceryList.return_value = [runWorkspaceName]
        self.instance.loadAllGroupings = mock.Mock(
            return_value={
                "groupingWorkspaces": [columnGroupingWS],
                "focusGroups": [mock.MagicMock(name="columnFocusGroup")],
            }
        )
        self.instance.prepReductionIngredients = mock.Mock(return_value=mockIngredients)

        self.instance.grabWorkspaceforArtificialNorm(request)

        groceries = {
            "inputWorkspace": "artificial_norm_dsp_column_000123_source",
            "groupingWorkspace": columnGroupingWS,
            "outputWorkspace": "artificial_norm_dsp_column_000123_source",
        }

        mockReductionGroupProcessingRecipe().cook.assert_called_once_with(mockIngredients.groupProcessing(0), groceries)

    @mock.patch(thisService + "ConvertUnitsRecipe")
    @mock.patch(thisService + "ReductionGroupProcessingRecipe")
    @mock.patch(thisService + "GroceryService")
    @mock.patch(thisService + "DataFactoryService")
    def test_grabWorkspaceforArtificialNorm_live_data(
        self,
        mockDataFactoryService,
        mockGroceryService,
        mockReductionGroupProcessingRecipe,  # noqa: ARG002
        mockConvertUnitsRecipe,  # noqa: ARG002
    ):
        # This test verifies that live-data args are passed correctly to the fetch methods.

        self.instance.groceryService = mockGroceryService
        self.instance.dataFactoryService = mockDataFactoryService
        request = ReductionRequest(
            runNumber="123",
            useLiteMode=False,
            timestamp=self.instance.getUniqueTimestamp(),
            versions=(1, 2),
            pixelMasks=[],
            focusGroups=[FocusGroup(name="apple", definition="path/to/grouping")],
            liveDataMode=True,
            liveDataDuration=timedelta(seconds=123),
        )

        mockIngredients = mock.Mock()
        mockIngredients.pixelGroups = [mock.Mock()]

        runWorkspaceName = "runworkspace"
        columnGroupingWS = "columnGroupingWS"
        self.instance.groceryService.fetchGroceryList.return_value = [runWorkspaceName]
        self.instance.loadAllGroupings = mock.Mock(
            return_value={
                "groupingWorkspaces": [columnGroupingWS],
                "focusGroups": [mock.MagicMock(name="columnFocusGroup")],
            }
        )
        self.instance.prepReductionIngredients = mock.Mock(return_value=mockIngredients)

        self.instance.grabWorkspaceforArtificialNorm(request)

        self.instance.groceryClerk.name("inputWorkspace").neutron(request.runNumber).useLiteMode(
            request.useLiteMode
        ).liveData(duration=request.liveDataDuration).add()
        liveDataInputGroceryList = self.instance.groceryClerk.buildList()
        self.instance.groceryService.fetchGroceryList.assert_called_with(liveDataInputGroceryList)

    @mock.patch(thisService + "DataFactoryService")
    def test_hasLiveDataConnection(self, mockDataFactoryService):
        mockDataFactoryService.hasLiveDataConnection.return_value = mock.sentinel.hasLiveDataConnection
        self.instance.dataFactoryService = mockDataFactoryService
        result = self.instance.hasLiveDataConnection()
        mockDataFactoryService.hasLiveDataConnection.assert_called_once()
        assert result == mock.sentinel.hasLiveDataConnection

    @mock.patch(thisService + "DataFactoryService")
    def test_getLiveMetadata(self, mockDataFactoryService):
        mockDataFactoryService.getLiveMetadata.return_value = mock.sentinel.liveMetadata
        self.instance.dataFactoryService = mockDataFactoryService
        result = self.instance.getLiveMetadata()
        mockDataFactoryService.getLiveMetadata.assert_called_once()
        assert result == mock.sentinel.liveMetadata


class TestReductionServiceMasks:
    @pytest.fixture(autouse=True, scope="class")
    @classmethod
    def _setup_test_data(
        cls,
        create_sample_workspace,
        create_sample_pixel_mask,
    ):
        # Warning: the order of class `__init__` vs. autouse-fixture setup calls is ambiguous;
        #   for this reason, the `service` attribute, and anything that is initialized using it,
        #   is initialized _here_ in this fixture.

        cls.service = ReductionService()
        cls.dataExportService = cls.service.dataExportService
        cls.localDataService = cls.service.dataExportService.dataService

        cls.runNumber1 = "123456"
        cls.runNumber2 = "123457"
        cls.runNumber3 = "123458"
        cls.runNumber4 = "123459"
        cls.useLiteMode = True

        # Arbitrary `DetectorState`s used for realistic instrument initialization
        cls.detectorState1 = DetectorState(arc=(1.0, 2.0), wav=3.0, freq=4.0, guideStat=1, lin=(5.0, 6.0))
        cls.detectorState2 = DetectorState(arc=(7.0, 8.0), wav=9.0, freq=10.0, guideStat=2, lin=(11.0, 12.0))

        # The corresponding stateIds:
        cls.stateId1 = DetectorState.fromPVLogs(cls.detectorState1.toPVLogs(), DetectorState.LEGACY_SCHEMA).stateId.hex
        cls.stateId2 = DetectorState.fromPVLogs(cls.detectorState2.toPVLogs(), DetectorState.LEGACY_SCHEMA).stateId.hex

        cls.instrumentFilePath = Resource.getPath("inputs/testInstrument/fakeSNAP_Definition.xml")
        cls.instrumentLiteFilePath = Resource.getPath("inputs/testInstrument/fakeSNAPLite.xml")
        instrumentFilePath = cls.instrumentLiteFilePath if cls.useLiteMode else cls.instrumentFilePath

        # create instrument workspaces for each state
        cls.sampleWS1 = mtd.unique_hidden_name()
        create_sample_workspace(cls.sampleWS1, cls.detectorState1, instrumentFilePath, runNumber=cls.runNumber1)
        cls.sampleWS2 = mtd.unique_hidden_name()
        create_sample_workspace(cls.sampleWS2, cls.detectorState2, instrumentFilePath, runNumber=cls.runNumber2)

        # random fraction used for mask initialization
        cls.randomFraction = 0.2

        # Create a pair of mask workspaces for each state
        cls.maskWS1 = (
            wng.reductionPixelMask().runNumber(cls.runNumber1).timestamp(cls.service.getUniqueTimestamp()).build()
        )
        cls.maskWS2 = (
            wng.reductionPixelMask().runNumber(cls.runNumber2).timestamp(cls.service.getUniqueTimestamp()).build()
        )
        cls.maskWS3 = (
            wng.reductionPixelMask().runNumber(cls.runNumber3).timestamp(cls.service.getUniqueTimestamp()).build()
        )
        cls.maskWS4 = (
            wng.reductionPixelMask().runNumber(cls.runNumber4).timestamp(cls.service.getUniqueTimestamp()).build()
        )
        cls.maskWS5 = wng.reductionUserPixelMask().numberTag(1).build()
        cls.maskWS6 = wng.reductionUserPixelMask().numberTag(2).build()
        create_sample_pixel_mask(cls.maskWS1, cls.detectorState1, instrumentFilePath, cls.randomFraction)
        create_sample_pixel_mask(cls.maskWS2, cls.detectorState1, instrumentFilePath, cls.randomFraction)
        create_sample_pixel_mask(cls.maskWS3, cls.detectorState2, instrumentFilePath, cls.randomFraction)
        create_sample_pixel_mask(cls.maskWS4, cls.detectorState2, instrumentFilePath, cls.randomFraction)
        create_sample_pixel_mask(cls.maskWS5, cls.detectorState1, instrumentFilePath, cls.randomFraction)
        create_sample_pixel_mask(cls.maskWS6, cls.detectorState2, instrumentFilePath, cls.randomFraction)
        yield

        # teardown...
        pass

    @pytest.fixture(autouse=True)
    def _setup_test_mocks(self, monkeypatch, cleanup_workspace_at_exit):
        monkeypatch.setattr(
            self.service.dataFactoryService.lookupService,
            "generateStateId",
            lambda runNumber: {
                self.runNumber1: (self.stateId1, None),
                self.runNumber2: (self.stateId1, None),
                self.runNumber3: (self.stateId2, None),
                self.runNumber4: (self.stateId2, None),
            }[runNumber],
        )
        monkeypatch.setattr(
            self.service.dataFactoryService.lookupService,
            "getIPTS",
            lambda runNumber: {
                self.runNumber1: "/SNS/SNAP/IPTS-1",
                self.runNumber2: "/SNS/SNAP/IPTS-1",
                self.runNumber3: "/SNS/SNAP/IPTS-2",
                self.runNumber4: "/SNS/SNAP/IPTS-2",
            }[runNumber],
        )

        def _instrumentDonorFromRun(runNumber):
            match runNumber:
                case self.runNumber1 | self.runNumber2:
                    return self.sampleWS1
                case self.runNumber3 | self.runNumber4:
                    return self.sampleWS2
                case _:
                    raise RuntimeError(f"run number {runNumber} is unknown to this test")

        def _createCompatibleMask(maskWSName, runNumber):
            createCompatibleMask(maskWSName, _instrumentDonorFromRun(runNumber))
            cleanup_workspace_at_exit(maskWSName)
            return maskWSName

        monkeypatch.setattr(
            self.service.groceryService,
            "fetchCompatiblePixelMask",
            lambda combinedMask, runNumber, useLiteMode: _createCompatibleMask(combinedMask, runNumber),  # noqa: ARG005
        )
        yield

        # teardown...
        pass

    def test_prepCombinedMask_correct(self):
        """
        Check that prepCombinedMask correctly combines pixel masks
        """
        masks = [self.maskWS1, self.maskWS2]
        maskArrays = [arrayFromMask(mask) for mask in masks]

        # WARNING: the timestamp used here must be unique,
        #   otherwise `prepCombinedMask` might overwrite one of the
        #   sample mask workspaces!
        timestamp = self.service.getUniqueTimestamp()
        request = ReductionRequest(
            runNumber=self.runNumber1,
            useLiteMode=self.useLiteMode,
            timestamp=timestamp,
            pixelMasks=masks,
        )

        # call code and check result
        with (
            mock.patch.object(
                self.service.dataFactoryService,
                "getLatestApplicableCalibrationVersion",
                return_value=VERSION_START(),
            ),
            mock.patch.object(
                self.service.groceryService,
                "fetchDiffCalMask",
                # there's no mask
                return_value=None,
            ),
            Config_override("instrument.lite.pixelResolution", 4),
            Config_override("instrument.lite.name", "fakesnaplite"),
        ):
            combinedMask = self.service.prepCombinedMask(request)
        actual = arrayFromMask(combinedMask)
        expected = np.zeros(maskArrays[0].shape, dtype=bool)
        for mask in maskArrays:
            expected |= mask
        failmsg = (
            "The expected combined mask doesn't match the calculated mask.\n"
            + f"  Masking values are incorrect for {np.count_nonzero(expected != actual)} pixels."
        )
        assert np.all(expected == actual), failmsg

    def test_prepCombinedMask_load(self):
        """
        Check that prepCombinedMask correctly loads all things it should
        """
        with (
            mock.patch.object(self.service.groceryService, "fetchGroceryDict") as mockFetchGroceryDict,
            mock.patch.object(self.service.dataFactoryService, "getLatestApplicableCalibrationVersion", return_value=1),
            mock.patch.object(self.service.groceryService, "mantidSnapper"),
        ):
            fetchGroceryCallArgs = []

            def trackFetchGroceryDict(*args, **kwargs):
                fetchGroceryCallArgs.append((args, kwargs))
                return mock.MagicMock()

            mockFetchGroceryDict.side_effect = trackFetchGroceryDict

            # timestamp must be unique: see comment at `test_prepCombinedMask`.
            timestamp = self.service.getUniqueTimestamp()
            request = ReductionRequest(
                runNumber=self.runNumber1,
                useLiteMode=self.useLiteMode,
                timestamp=timestamp,
                versions=Versions(1, 2),
                pixelMasks=[self.maskWS1, self.maskWS2, self.maskWS5],
            )

            # prepare the expected grocery dicionary
            groceryClerk = self.service.groceryClerk
            groceryClerk.name("diffcalMaskWorkspace").diffcal_mask(self.stateId1, 1, request.runNumber).useLiteMode(
                request.useLiteMode
            ).add()
            for mask in (self.maskWS1, self.maskWS2):
                runNumber, timestamp = mask.tokens("runNumber", "timestamp")
                groceryClerk.name(mask).reduction_pixel_mask(runNumber, timestamp).useLiteMode(
                    request.useLiteMode
                ).add()

            loadableMaskGroceryItems = groceryClerk.buildDict()
            residentMaskGroceryKwargs = {self.maskWS5.toString(): self.maskWS5}

            self.service.prepCombinedMask(request)

            realArgs = fetchGroceryCallArgs[0][0][0]
            realKwargs = fetchGroceryCallArgs[0][1]
            assert realArgs == loadableMaskGroceryItems
            assert realKwargs == residentMaskGroceryKwargs
            mockFetchGroceryDict.assert_called_with(loadableMaskGroceryItems, **residentMaskGroceryKwargs)

    def test_prepCombinedMask_load_alternativeCalibrationFilePath(self):
        """
        Check that prepCombinedMask correctly loads all things it should
        """
        with (
            mock.patch.object(self.service.groceryService, "fetchGroceryDict") as mockFetchGroceryDict,
            mock.patch.object(self.service.dataFactoryService, "getLatestApplicableCalibrationVersion", return_value=1),
            mock.patch.object(self.service.groceryService, "mantidSnapper"),
        ):
            fetchGroceryCallArgs = []

            def trackFetchGroceryDict(*args, **kwargs):
                fetchGroceryCallArgs.append((args, kwargs))
                return mock.MagicMock()

            mockFetchGroceryDict.side_effect = trackFetchGroceryDict

            # timestamp must be unique: see comment at `test_prepCombinedMask`.
            timestamp = self.service.getUniqueTimestamp()
            request = ReductionRequest(
                runNumber=self.runNumber1,
                useLiteMode=self.useLiteMode,
                timestamp=timestamp,
                versions=Versions(1, 2),
                pixelMasks=[self.maskWS1, self.maskWS2, self.maskWS5],
                alternativeCalibrationFilePath="some/path/to/calibration/file",
            )

            # prepare the expected grocery dicionary
            groceryClerk = self.service.groceryClerk
            groceryClerk.name("diffcalMaskWorkspace").diffcal_mask(self.stateId1, 1, request.runNumber).useLiteMode(
                request.useLiteMode
            ).diffCalFilePath(request.alternativeCalibrationFilePath).add()
            for mask in (self.maskWS1, self.maskWS2):
                runNumber, timestamp = mask.tokens("runNumber", "timestamp")
                groceryClerk.name(mask).reduction_pixel_mask(runNumber, timestamp).useLiteMode(
                    request.useLiteMode
                ).add()

            loadableMaskGroceryItems = groceryClerk.buildDict()
            residentMaskGroceryKwargs = {self.maskWS5.toString(): self.maskWS5}

            self.service.prepCombinedMask(request)

            realArgs = fetchGroceryCallArgs[0][0][0]
            realKwargs = fetchGroceryCallArgs[0][1]
            assert realArgs == loadableMaskGroceryItems
            assert realKwargs == residentMaskGroceryKwargs
            mockFetchGroceryDict.assert_called_with(loadableMaskGroceryItems, **residentMaskGroceryKwargs)

    def test_prepCombinedMask_only_diffcal(self):
        """
        Check that prepCombinedMask will still work if only a diffcal file is present
        Logic:
            - the grocery service is mocked to create a MaskWorkspace based on the item
            - if only the diffcal mask is loaded, it will compare equal to itself at the end
            - if some other mask is loaded, either an error will occur, or it will be unequal
        """
        xLen = 8
        maskArray = [0] * xLen

        def mock_compatible_mask(wsname, runNumber, useLiteMode):  # noqa ARG001
            return maskFromArray(maskArray, wsname)

        def mock_fetch_grocery_list(groceryList):
            groceries = []
            for item in groceryList:
                runNumber, useLiteMode = item.runNumber, item.useLiteMode
                version = item.diffCalVersion if item.diffCalVersion else item.normCalVersion
                workspaceName = f"{runNumber}_{useLiteMode}_v{version}"

                mask = np.random.randint(0, 2, (xLen,))
                workspaceName = maskFromArray(mask, workspaceName)
                groceries.append(workspaceName)
            return groceries

        with (
            mock.patch.object(
                self.service.dataFactoryService,
                "getLatestApplicableCalibrationVersion",
                return_value=1,
            ),
            mock.patch.object(
                self.service.groceryService,
                "fetchGroceryList",
                mock_fetch_grocery_list,
            ),
            mock.patch.object(
                self.service.groceryService,
                "fetchCompatiblePixelMask",
                mock_compatible_mask,
            ),
        ):
            # timestamp must be unique: see comment at `test_prepCombinedMask`.
            timestamp = self.service.getUniqueTimestamp()
            request = ReductionRequest(
                runNumber=self.runNumber1,
                useLiteMode=self.useLiteMode,
                timestamp=timestamp,
                versions=Versions(1, 2),
                pixelMasks=[],
                alternativeState=None,
            )

            # prepare the expected grocery dicionary
            groceryClerk = self.service.groceryClerk
            groceryClerk.name("diffcalMaskWorkspace").diffcal_mask(self.stateId1, 1, request.runNumber).useLiteMode(
                request.useLiteMode
            ).add()
            exp = self.service.groceryService.fetchGroceryDict(groceryClerk.buildDict())

            assert len(mtd[exp["diffcalMaskWorkspace"]].extractX()) == len(maskArray)

            res = self.service.prepCombinedMask(request)
            assert_wksp_almost_equal(exp["diffcalMaskWorkspace"], res, atol=0.0)

    def test_prepCombinedMask_diffcal_error(self):
        """
        Check that prepCombinedMask raises an exception if diffraction-calibration version
        (either the specified version or the latest) ends up being `None`.
        """
        with mock.patch.object(
            self.service.dataFactoryService,
            "getLatestApplicableCalibrationVersion",
            return_value=None,
        ):
            # timestamp must be unique: see comment at `test_prepCombinedMask`.
            timestamp = self.service.getUniqueTimestamp()
            request = ReductionRequest(
                runNumber=self.runNumber1,
                useLiteMode=self.useLiteMode,
                timestamp=timestamp,
                versions=Versions(VersionState.LATEST, VersionState.LATEST),
                pixelMasks=[],
                alternativeState=None,
            )

            with pytest.raises(
                RuntimeError,
                match=(
                    r"Usage error: for an initialized state"
                    r".*diffraction-calibration version should always be at least the default version \(VERSION_START\)"
                ),
            ):
                self.service.prepCombinedMask(request)

    def test_fetchReductionGroceries_load(self):
        """
        Check that fetchReductionGroceries constructs the correct grocery dictionary
        NOTE this probably belongs more properly to the other test class.
        However, it was already here, for simplicity of review I am not moving it.
        """
        # timestamp must be unique: see comment at `test_prepCombinedMask`.
        timestamp = self.service.getUniqueTimestamp()
        request = ReductionRequest(
            runNumber=self.runNumber1,
            useLiteMode=False,
            timestamp=timestamp,
            versions=Versions(1, 2),
            pixelMasks=[self.maskWS1, self.maskWS2, self.maskWS5],
        )

        # prepare mocks
        self.service._markWorkspaceMetadata = mock.Mock()
        fetchGroceryCallArgs = []

        def trackFetchGroceryDict(*args, **kwargs):
            fetchGroceryCallArgs.append((args, kwargs))
            return mock.MagicMock()

        combinedMaskName = wng.reductionPixelMask().runNumber(request.runNumber).build()

        # construct the expected grocery dictionaries
        groceryClerk = self.service.groceryClerk
        groceryClerk.name("inputWorkspace").neutron(request.runNumber).useLiteMode(request.useLiteMode).diffCalVersion(
            request.versions.calibration
        ).state(self.stateId1).dirty().add()
        groceryClerk.name("normalizationWorkspace").normalization(
            request.runNumber,
            self.stateId1,
            request.versions.normalization,
        ).useLiteMode(request.useLiteMode).diffCalVersion(1).dirty().add()
        loadableOtherGroceryItems = groceryClerk.buildDict()
        residentOtherGroceryKwargs = {"combinedPixelMask": combinedMaskName}

        with (
            mock.patch.object(self.service.groceryService, "fetchGroceryDict", side_effect=trackFetchGroceryDict),
            mock.patch.object(self.service, "prepCombinedMask", return_value=combinedMaskName),
            mock.patch.object(
                self.service.dataFactoryService,
                "getLatestApplicableCalibrationVersion",
                return_value=1,
            ),
            mock.patch.object(
                self.service.dataFactoryService,
                "getLatestApplicableNormalizationVersion",
                return_value=2,
            ),
            mock.patch.object(self.service.groceryService, "checkPixelMask") as mockCheckPixelMask,
        ):
            # check -- with valid combinedPixelMask, it is used as keyword arg to fetchGroceryDict
            mockCheckPixelMask.return_value = True
            self.service.fetchReductionGroceries(request)
            self.service.groceryService.fetchGroceryDict.assert_called_with(
                loadableOtherGroceryItems, **residentOtherGroceryKwargs
            )

            # check -- with invalid combinedPixelMask, no mask is added
            mockCheckPixelMask.return_value = False
            self.service.fetchReductionGroceries(request)
            self.service.groceryService.fetchGroceryDict.assert_called_with(
                loadableOtherGroceryItems,
            )
            request.alternativeCalibrationFilePath = Path("some/path/to/calibration/file")
            loadableOtherGroceryItems["inputWorkspace"].diffCalFilePath = request.alternativeCalibrationFilePath
            loadableOtherGroceryItems["normalizationWorkspace"].diffCalFilePath = request.alternativeCalibrationFilePath
            self.service.fetchReductionGroceries(request)
            self.service.groceryService.fetchGroceryDict.assert_called_with(
                loadableOtherGroceryItems,
            )

    def test_fetchReductionGroceries_diffcal_error(self):
        """
        Check that fetchReductionGroceries raises an exception if diffraction-calibration version
        (either the specified version or the latest) ends up being `None`.
        """
        # timestamp must be unique: see comment at `test_prepCombinedMask`.
        timestamp = self.service.getUniqueTimestamp()
        request = ReductionRequest(
            runNumber=self.runNumber1,
            useLiteMode=False,
            timestamp=timestamp,
            versions=Versions(VersionState.LATEST, VersionState.LATEST),
        )

        with (
            mock.patch.object(
                self.service.dataFactoryService,
                "getLatestApplicableCalibrationVersion",
                return_value=None,
            ),
        ):
            with pytest.raises(
                RuntimeError,
                match=(
                    r"Usage error: for an initialized state"
                    r".*diffraction-calibration version should always be at least the default version \(VERSION_START\)"
                ),
            ):
                self.service.fetchReductionGroceries(request)

    def test_prepCombinedMask_not_a_mask(self):
        not_a_mask = (
            wng.reductionOutput()
            .unit(wng.Units.DSP)
            .group("bank")
            .runNumber(self.runNumber1)
            .timestamp(self.service.getUniqueTimestamp())
            .build()
        )

        # timestamp must be unique: see comment at `test_prepCombinedMask`.
        timestamp = self.service.getUniqueTimestamp()
        request = ReductionRequest(
            runNumber=self.runNumber1,
            useLiteMode=self.useLiteMode,
            timestamp=timestamp,
            pixelMasks=[not_a_mask],
        )

        with (
            mock.patch.object(
                self.service.dataFactoryService,
                "getLatestApplicableCalibrationVersion",
                return_value=VERSION_START(),
            ),
            pytest.raises(RuntimeError, match=r".*unexpected workspace-type.*"),
        ):
            self.service.prepCombinedMask(request)

    def test_getCompatibleMasks(self):
        timestamp = self.service.getUniqueTimestamp()
        request = ReductionRequest.model_construct(
            runNumber=self.runNumber1,
            useLiteMode=self.useLiteMode,
            timestamp=timestamp,
            versions=Versions(1, 2),
            pixelMasks=[self.maskWS1, self.maskWS2, self.maskWS5],
            focusGroups=[FocusGroup(name="apple", definition="path/to/grouping")],
        )
        with mock.patch.object(
            self.service.dataFactoryService, "getCompatibleReductionMasks"
        ) as mockGetCompatibleReductionMasks:
            self.service.getCompatibleMasks(request)
            mockGetCompatibleReductionMasks.assert_called_with(request.runNumber, request.useLiteMode)
