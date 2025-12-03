from pathlib import Path
from pyspark.sql import SparkSession, DataFrame
from data_layer.interfaces import DataSource, DataSink


class CsvDataSource(DataSource):
    def __init__(self, data_directory: str, spark: SparkSession):
        self.data_directory = Path(data_directory)
        self.spark = spark

    def read_accounts(self) -> DataFrame:
        return self.spark.read.csv(
            str(self.data_directory / "account.csv"),
            header=True,
            inferSchema=True
        )

    def read_policy_transactions(self) -> DataFrame:
        return self.spark.read.csv(
            str(self.data_directory / "policy_trx.csv"),
            header=True,
            inferSchema=True
        )

    def read_contacts(self) -> DataFrame:
        return self.spark.read.csv(
            str(self.data_directory / "contact.csv"),
            header=True,
            inferSchema=True
        )

    def read_drivers(self) -> DataFrame:
        return self.spark.read.csv(
            str(self.data_directory / "driver.csv"),
            header=True,
            inferSchema=True
        )

    def read_vehicles(self) -> DataFrame:
        return self.spark.read.csv(
            str(self.data_directory / "vehicle.csv"),
            header=True,
            inferSchema=True
        )

    def read_addresses(self) -> DataFrame:
        return self.spark.read.csv(
            str(self.data_directory / "address.csv"),
            header=True,
            inferSchema=True
        )

    def read_locations(self) -> DataFrame:
        return self.spark.read.csv(
            str(self.data_directory / "location.csv"),
            header=True,
            inferSchema=True
        )

    def read_payment_methods(self) -> DataFrame:
        return self.spark.read.csv(
            str(self.data_directory / "payment_methods.csv"),
            header=True,
            inferSchema=True
        )


class CsvDataSink(DataSink):
    def __init__(self, output_directory: str, spark: SparkSession):
        self.output_directory = Path(output_directory)
        self.output_directory.mkdir(parents=True, exist_ok=True)
        self.spark = spark

    def write_vertices(self, vertices: DataFrame, path: str) -> None:
        full_path = self.output_directory / path
        vertices.coalesce(1).write.mode("overwrite").csv(
            str(full_path),
            header=True
        )

    def write_edges(self, edges: DataFrame, path: str) -> None:
        from pyspark.sql import functions as F

        full_path = self.output_directory / path
        edges_for_csv = edges.withColumn(
            "evidence",
            F.concat_ws("|", F.col("evidence"))
        )
        edges_for_csv.coalesce(1).write.mode("overwrite").csv(
            str(full_path),
            header=True
        )

    def write_component_assignments(self, components: DataFrame, path: str) -> None:
        full_path = self.output_directory / path
        components.coalesce(1).write.mode("overwrite").csv(
            str(full_path),
            header=True
        )

    def write_fraud_scores(self, scores: DataFrame, path: str) -> None:
        full_path = self.output_directory / path
        scores.coalesce(1).write.mode("overwrite").csv(
            str(full_path),
            header=True
        )

    def read_vertices(self, path: str) -> DataFrame:
        full_path = self.output_directory / path
        return self.spark.read.csv(
            str(full_path),
            header=True,
            inferSchema=True
        )

    def read_edges(self, path: str) -> DataFrame:
        full_path = self.output_directory / path
        return self.spark.read.csv(
            str(full_path),
            header=True,
            inferSchema=True
        )
