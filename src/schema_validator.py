"""Schema validation for streaming events."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


class SchemaValidator:
    def __init__(self, schema: StructType):
        self.schema = schema
        self.required_fields = [f.name for f in schema.fields if not f.nullable]

    def validate_stream(self, df: DataFrame):
        condition = F.lit(True)
        for field in self.required_fields:
            if field in df.columns:
                condition = condition & F.col(field).isNotNull()
        valid = df.filter(condition)
        invalid = df.filter(~condition).withColumn("_error", F.lit("missing_required_field"))
        return valid, invalid
