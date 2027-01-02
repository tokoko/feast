from feast.types import Array


class TestSparkNativeTypeValidation:
    """Test Spark-native type mapping and compatibility checking."""

    def test_feast_string_to_spark_string(self):
        from pyspark.sql.types import StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import String

        assert from_feast_to_spark_type(String) == StringType()

    def test_feast_uuid_to_spark_string(self):
        from pyspark.sql.types import StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Uuid

        assert from_feast_to_spark_type(Uuid) == StringType()

    def test_feast_time_uuid_to_spark_string(self):
        from pyspark.sql.types import StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import TimeUuid

        assert from_feast_to_spark_type(TimeUuid) == StringType()

    def test_feast_int32_to_spark_integer(self):
        from pyspark.sql.types import IntegerType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Int32

        assert from_feast_to_spark_type(Int32) == IntegerType()

    def test_feast_int64_to_spark_long(self):
        from pyspark.sql.types import LongType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Int64

        assert from_feast_to_spark_type(Int64) == LongType()

    def test_feast_float32_to_spark_float(self):
        from pyspark.sql.types import FloatType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Float32

        assert from_feast_to_spark_type(Float32) == FloatType()

    def test_feast_float64_to_spark_double(self):
        from pyspark.sql.types import DoubleType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Float64

        assert from_feast_to_spark_type(Float64) == DoubleType()

    def test_feast_bool_to_spark_boolean(self):
        from pyspark.sql.types import BooleanType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Bool

        assert from_feast_to_spark_type(Bool) == BooleanType()

    def test_feast_bytes_to_spark_binary(self):
        from pyspark.sql.types import BinaryType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Bytes

        assert from_feast_to_spark_type(Bytes) == BinaryType()

    def test_feast_pdf_bytes_to_spark_binary(self):
        from pyspark.sql.types import BinaryType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import PdfBytes

        assert from_feast_to_spark_type(PdfBytes) == BinaryType()

    def test_feast_image_bytes_to_spark_binary(self):
        from pyspark.sql.types import BinaryType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import ImageBytes

        assert from_feast_to_spark_type(ImageBytes) == BinaryType()

    def test_feast_timestamp_to_spark_timestamp(self):
        from pyspark.sql.types import TimestampType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import UnixTimestamp

        assert from_feast_to_spark_type(UnixTimestamp) == TimestampType()

    def test_feast_zoned_timestamp_to_spark_timestamp(self):
        from pyspark.sql.types import TimestampType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import ZonedTimestamp

        assert from_feast_to_spark_type(ZonedTimestamp) == TimestampType()

    def test_feast_map_to_spark_map(self):
        from pyspark.sql.types import MapType, StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Map

        assert from_feast_to_spark_type(Map) == MapType(StringType(), StringType())

    def test_feast_json_to_spark_string(self):
        from pyspark.sql.types import StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Json

        assert from_feast_to_spark_type(Json) == StringType()

    def test_feast_array_int_to_spark_array(self):
        from pyspark.sql.types import ArrayType, IntegerType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Int32

        assert from_feast_to_spark_type(Array(Int32)) == ArrayType(IntegerType())

    def test_feast_array_map_to_spark_array(self):
        from pyspark.sql.types import ArrayType, MapType, StringType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Map

        assert from_feast_to_spark_type(Array(Map)) == ArrayType(
            MapType(StringType(), StringType())
        )

    def test_feast_struct_to_spark_struct(self):
        from pyspark.sql.types import IntegerType, StringType, StructField, StructType

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Int32, String, Struct

        struct = Struct({"name": String, "age": Int32})
        expected = StructType(
            [
                StructField("name", StringType(), True),
                StructField("age", IntegerType(), True),
            ]
        )
        assert from_feast_to_spark_type(struct) == expected

    def test_feast_array_struct_to_spark_array_struct(self):
        from pyspark.sql.types import (
            ArrayType,
            IntegerType,
            StringType,
            StructField,
            StructType,
        )

        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Int32, String, Struct

        struct = Struct({"name": String, "age": Int32})
        expected = ArrayType(
            StructType(
                [
                    StructField("name", StringType(), True),
                    StructField("age", IntegerType(), True),
                ]
            )
        )
        assert from_feast_to_spark_type(Array(struct)) == expected

    def test_unsupported_type_returns_none(self):
        from feast.infra.compute_engines.spark.nodes import from_feast_to_spark_type
        from feast.types import Invalid

        assert from_feast_to_spark_type(Invalid) is None

    # Compatibility tests

    def test_exact_match_compatible(self):
        from pyspark.sql.types import StringType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(StringType(), StringType())

    def test_map_struct_compatible(self):
        from pyspark.sql.types import MapType, StringType, StructType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(
            MapType(StringType(), StringType()), StructType([])
        )

    def test_struct_map_compatible(self):
        from pyspark.sql.types import MapType, StringType, StructType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(
            StructType([]), MapType(StringType(), StringType())
        )

    def test_integer_long_widening_compatible(self):
        from pyspark.sql.types import IntegerType, LongType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(IntegerType(), LongType())
        assert _spark_types_compatible(LongType(), IntegerType())

    def test_float_double_widening_compatible(self):
        from pyspark.sql.types import DoubleType, FloatType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(FloatType(), DoubleType())
        assert _spark_types_compatible(DoubleType(), FloatType())

    def test_string_vs_integer_incompatible(self):
        from pyspark.sql.types import IntegerType, StringType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert not _spark_types_compatible(StringType(), IntegerType())

    def test_bool_vs_double_incompatible(self):
        from pyspark.sql.types import BooleanType, DoubleType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert not _spark_types_compatible(BooleanType(), DoubleType())

    def test_array_element_compatibility(self):
        from pyspark.sql.types import ArrayType, IntegerType, LongType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert _spark_types_compatible(ArrayType(IntegerType()), ArrayType(LongType()))

    def test_array_element_incompatibility(self):
        from pyspark.sql.types import ArrayType, IntegerType, StringType

        from feast.infra.compute_engines.spark.nodes import _spark_types_compatible

        assert not _spark_types_compatible(
            ArrayType(StringType()), ArrayType(IntegerType())
        )
