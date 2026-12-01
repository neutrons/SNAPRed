from snapred.meta.Enum import StrEnum


class DataSourceKind(StrEnum):
    """The kind of a data source: recorded, in order, in the provenance of the data that it produces."""

    NEXUS_FILE = "nexusFile"
    LITE_FILE = "liteFile"
    LIVE = "live"
    REGISTERED = "registered"
    LITE_CONVERSION = "liteConversion"
    CALIBRATION_VERSION = "calibrationVersion"
    CALIBRATION_FILE = "calibrationFile"
    NORMALIZATION_VERSION = "normalizationVersion"
    GROUPING_FILE = "groupingFile"
    REDUCTION_OUTPUT = "reductionOutput"
