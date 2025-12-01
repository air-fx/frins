class FraudDetectionError(Exception):
    pass


class GraphConstructionError(FraudDetectionError):
    pass


class EntityResolutionError(FraudDetectionError):
    pass


class ScoringError(FraudDetectionError):
    pass


class DataSourceError(FraudDetectionError):
    pass


class DataSinkError(FraudDetectionError):
    pass
