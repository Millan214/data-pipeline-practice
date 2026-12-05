from typing import NamedTuple
from pyspark.sql.dataframe import DataFrame

class QuarantineResult(NamedTuple):
    good: DataFrame
    quarantined: DataFrame

class CheckDuplicatesResult(NamedTuple):
    good:DataFrame
    good_count: int
    quarantined: DataFrame
    quarantined_count: int
    original_count: int