from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from data_layer.interfaces import DataSource
from utils.entity_resolution import normalize_contacts_dataframe, normalize_addresses_dataframe


class VertexBuilder:
    def __init__(self, data_source: DataSource):
        self.data_source = data_source

    def build_account_vertices(self) -> DataFrame:
        accounts = self.data_source.read_accounts()

        return accounts.select(
            F.concat(F.lit("ACC_"), F.col("acc_no")).alias("id"),
            F.lit("account").alias("node_type"),
            F.col("acc_no").cast("string").alias("entity_id"),
            F.lit(None).cast("string").alias("normalized_key"),
            F.current_timestamp().alias("last_updated")
        )

    def build_contact_vertices(self) -> DataFrame:
        contacts = self.data_source.read_contacts()
        normalized_contacts = normalize_contacts_dataframe(contacts)

        return normalized_contacts.select(
            F.concat(F.lit("CONT_"), F.col("canonical_id").cast("string")).alias("id"),
            F.lit("contact").alias("node_type"),
            F.col("canonical_id").cast("string").alias("entity_id"),
            F.col("dedup_key").alias("normalized_key"),
            F.current_timestamp().alias("last_updated")
        )

    def build_payment_vertices(self) -> DataFrame:
        payments = self.data_source.read_payment_methods()

        return payments.select(
            F.when(F.col("type") == "card",
                   F.concat(F.lit("PAY_card_"), F.col("cc_last4"))
            ).when(F.col("type") == "pad",
                   F.concat(F.lit("PAY_pad_"), F.col("bank_tr"))
            ).otherwise(
                   F.concat(F.lit("PAY_"), F.col("type"), F.lit("_"), F.col("id"))
            ).alias("id"),
            F.lit("payment").alias("node_type"),
            F.col("id").cast("string").alias("entity_id"),
            F.when(F.col("type") == "card",
                   F.concat(F.lit("card_"), F.col("cc_last4"))
            ).when(F.col("type") == "pad",
                   F.concat(F.lit("pad_"), F.col("bank_tr"))
            ).alias("normalized_key"),
            F.current_timestamp().alias("last_updated")
        ).dropDuplicates(["id"])

    def build_address_vertices(self) -> DataFrame:
        addresses = self.data_source.read_addresses()
        normalized_addresses = normalize_addresses_dataframe(addresses)

        return normalized_addresses.select(
            F.concat(F.lit("ADDR_"), F.regexp_replace(F.col("normalized_address"), "\\s+", "_")).alias("id"),
            F.lit("address").alias("node_type"),
            F.col("canonical_id").cast("string").alias("entity_id"),
            F.col("normalized_address").alias("normalized_key"),
            F.current_timestamp().alias("last_updated")
        ).dropDuplicates(["id"])

    def build_email_vertices(self) -> DataFrame:
        contacts = self.data_source.read_contacts()

        return contacts.filter(F.col("email").isNotNull()).select(
            F.concat(F.lit("EMAIL_"), F.lower(F.trim(F.col("email")))).alias("id"),
            F.lit("email").alias("node_type"),
            F.lower(F.trim(F.col("email"))).alias("entity_id"),
            F.lower(F.trim(F.col("email"))).alias("normalized_key"),
            F.current_timestamp().alias("last_updated")
        ).dropDuplicates(["id"])

    def build_vehicle_vertices(self) -> DataFrame:
        vehicles = self.data_source.read_vehicles()

        return vehicles.select(
            F.concat(F.lit("VEH_"), F.col("vin")).alias("id"),
            F.lit("vehicle").alias("node_type"),
            F.col("vin").alias("entity_id"),
            F.col("vin").alias("normalized_key"),
            F.current_timestamp().alias("last_updated")
        ).dropDuplicates(["id"])

    def build_license_vertices(self) -> DataFrame:
        drivers = self.data_source.read_drivers()

        return drivers.filter(F.col("license").isNotNull()).select(
            F.concat(F.lit("LIC_"), F.col("license")).alias("id"),
            F.lit("license").alias("node_type"),
            F.col("license").alias("entity_id"),
            F.col("license").alias("normalized_key"),
            F.current_timestamp().alias("last_updated")
        ).dropDuplicates(["id"])

    def build_all_vertices(self) -> DataFrame:
        account_vertices = self.build_account_vertices()
        contact_vertices = self.build_contact_vertices()
        payment_vertices = self.build_payment_vertices()
        address_vertices = self.build_address_vertices()
        email_vertices = self.build_email_vertices()
        vehicle_vertices = self.build_vehicle_vertices()
        license_vertices = self.build_license_vertices()

        return account_vertices.unionByName(contact_vertices) \
            .unionByName(payment_vertices) \
            .unionByName(address_vertices) \
            .unionByName(email_vertices) \
            .unionByName(vehicle_vertices) \
            .unionByName(license_vertices)
