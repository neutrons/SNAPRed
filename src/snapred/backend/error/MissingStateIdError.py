class MissingStateIdError(ValueError):
    """
    Raised when a run has no state id: its logs lack one or more of the state PVs.

    This propagates as itself, so that the reduction stops where the state is missing. It derives from
    `ValueError`, which neither `STATE_EXCEPTIONS` nor `checkCalibrationFileExists` catches: those would
    route it into a fallback to the default grouping map.
    """

    def __init__(self, runNumber: str | None = None):
        self.runNumber = runNumber
        if runNumber is not None:
            message = f"Run '{runNumber}' has no state id: one or more of its state PVs are missing from its logs."
        else:
            message = "A state id is required, and an empty state id was given."
        super().__init__(message)
