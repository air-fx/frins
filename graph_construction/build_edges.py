from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from data_layer.interfaces import DataSource


class EdgeBuilder:
    def __init__(self, data_source: DataSource):
        self.data_source = data_source

    def build_account_holder_edges(self) -> DataFrame:
        accounts = self.data_source.read_accounts()

        primary_holders = accounts.filter(F.col("prim_holder_contact_id").isNotNull()).select(
            F.concat(F.lit("ACC_"), F.col("acc_no")).alias("src"),
            F.concat(F.lit("CONT_"), F.col("prim_holder_contact_id").cast("string")).alias("dst"),
            F.lit("has_holder").alias("relationship"),
            F.lit(1.0).alias("weight"),
            F.current_timestamp().alias("first_seen"),
            F.current_timestamp().alias("last_seen"),
            F.lit(1).alias("occurrence_count"),
            F.array(F.lit("role:primary_holder")).alias("evidence"),
            F.lit(True).alias("is_current")
        )

        secondary_holders = accounts.filter(F.col("sec_holder_contact_id").isNotNull()).select(
            F.concat(F.lit("ACC_"), F.col("acc_no")).alias("src"),
            F.concat(F.lit("CONT_"), F.col("sec_holder_contact_id").cast("string")).alias("dst"),
            F.lit("has_holder").alias("relationship"),
            F.lit(1.0).alias("weight"),
            F.current_timestamp().alias("first_seen"),
            F.current_timestamp().alias("last_seen"),
            F.lit(1).alias("occurrence_count"),
            F.array(F.lit("role:secondary_holder")).alias("evidence"),
            F.lit(True).alias("is_current")
        )

        return primary_holders.unionByName(secondary_holders)

    def build_account_insured_edges(self) -> DataFrame:
        accounts = self.data_source.read_accounts()
        policy_trx = self.data_source.read_policy_transactions()

        joined = policy_trx.join(accounts, "acc_no")

        primary_insured = joined.filter(F.col("pri_insured_contact_id").isNotNull()).select(
            F.concat(F.lit("ACC_"), F.col("acc_no")).alias("src"),
            F.concat(F.lit("CONT_"), F.col("pri_insured_contact_id").cast("string")).alias("dst"),
            F.lit("has_insured").alias("relationship"),
            F.lit(1.0).alias("weight"),
            F.col("trx_entry_dt").alias("first_seen"),
            F.col("trx_entry_dt").alias("last_seen"),
            F.lit(1).alias("occurrence_count"),
            F.array(
                F.concat(F.lit("pol:"), F.col("pol_no")),
                F.concat(F.lit("trx:"), F.col("trx_no").cast("string")),
                F.lit("role:primary_insured")
            ).alias("evidence"),
            F.lit(True).alias("is_current")
        )

        secondary_insured = joined.filter(F.col("sec_insured_contact_id").isNotNull()).select(
            F.concat(F.lit("ACC_"), F.col("acc_no")).alias("src"),
            F.concat(F.lit("CONT_"), F.col("sec_insured_contact_id").cast("string")).alias("dst"),
            F.lit("has_insured").alias("relationship"),
            F.lit(1.0).alias("weight"),
            F.col("trx_entry_dt").alias("first_seen"),
            F.col("trx_entry_dt").alias("last_seen"),
            F.lit(1).alias("occurrence_count"),
            F.array(
                F.concat(F.lit("pol:"), F.col("pol_no")),
                F.concat(F.lit("trx:"), F.col("trx_no").cast("string")),
                F.lit("role:secondary_insured")
            ).alias("evidence"),
            F.lit(True).alias("is_current")
        )

        return primary_insured.unionByName(secondary_insured)

    def build_account_payment_edges(self) -> DataFrame:
        accounts = self.data_source.read_accounts()
        policy_trx = self.data_source.read_policy_transactions()
        payments = self.data_source.read_payment_methods()

        joined = payments.join(policy_trx, ["pol_no", "trx_no"]).join(accounts, "acc_no")

        return joined.select(
            F.concat(F.lit("ACC_"), F.col("acc_no")).alias("src"),
            F.when(F.col("type") == "card",
                   F.concat(F.lit("PAY_card_"), F.col("cc_last4"))
            ).when(F.col("type") == "pad",
                   F.concat(F.lit("PAY_pad_"), F.col("bank_tr"))
            ).otherwise(
                   F.concat(F.lit("PAY_"), F.col("type"), F.lit("_"), F.col("id"))
            ).alias("dst"),
            F.lit("uses_payment").alias("relationship"),
            F.lit(1.0).alias("weight"),
            F.col("trx_entry_dt").alias("first_seen"),
            F.col("trx_entry_dt").alias("last_seen"),
            F.lit(1).alias("occurrence_count"),
            F.array(
                F.concat(F.lit("pol:"), F.col("pol_no")),
                F.concat(F.lit("trx:"), F.col("trx_no").cast("string"))
            ).alias("evidence"),
            F.lit(True).alias("is_current")
        )

    def build_account_vehicle_edges(self) -> DataFrame:
        accounts = self.data_source.read_accounts()
        policy_trx = self.data_source.read_policy_transactions()
        vehicles = self.data_source.read_vehicles()

        joined = vehicles.join(
            policy_trx,
            (vehicles.pol_no == policy_trx.pol_no) & (vehicles.pol_trx_no == policy_trx.trx_no)
        ).join(accounts, "acc_no")

        return joined.select(
            F.concat(F.lit("ACC_"), F.col("acc_no")).alias("src"),
            F.concat(F.lit("VEH_"), F.col("vin")).alias("dst"),
            F.lit("insures_vehicle").alias("relationship"),
            F.lit(1.0).alias("weight"),
            policy_trx.trx_entry_dt.alias("first_seen"),
            policy_trx.trx_entry_dt.alias("last_seen"),
            F.lit(1).alias("occurrence_count"),
            F.array(
                F.concat(F.lit("pol:"), vehicles.pol_no),
                F.concat(F.lit("vehicle:"), F.col("vin"))
            ).alias("evidence"),
            F.lit(True).alias("is_current")
        )

    def build_vehicle_license_edges(self) -> DataFrame:
        drivers = self.data_source.read_drivers()
        vehicles = self.data_source.read_vehicles()

        joined = drivers.join(vehicles, drivers.veh_id == vehicles.id)

        return joined.select(
            F.concat(F.lit("VEH_"), F.col("vin")).alias("src"),
            F.concat(F.lit("LIC_"), F.col("license")).alias("dst"),
            F.lit("driven_by_license").alias("relationship"),
            F.when(F.col("type") == "primary", F.lit(1.0)).otherwise(F.lit(0.5)).alias("weight"),
            F.current_timestamp().alias("first_seen"),
            F.current_timestamp().alias("last_seen"),
            F.lit(1).alias("occurrence_count"),
            F.array(
                F.concat(F.lit("driver_type:"), F.col("type")),
                F.concat(F.lit("vehicle:"), F.col("vin"))
            ).alias("evidence"),
            F.lit(True).alias("is_current")
        )

    def build_license_contact_edges(self) -> DataFrame:
        drivers = self.data_source.read_drivers()

        return drivers.filter(F.col("contact_id").isNotNull()).select(
            F.concat(F.lit("LIC_"), F.col("license")).alias("src"),
            F.concat(F.lit("CONT_"), F.col("contact_id").cast("string")).alias("dst"),
            F.lit("licensed_to").alias("relationship"),
            F.lit(1.0).alias("weight"),
            F.current_timestamp().alias("first_seen"),
            F.current_timestamp().alias("last_seen"),
            F.lit(1).alias("occurrence_count"),
            F.array(F.concat(F.lit("license:"), F.col("license"))).alias("evidence"),
            F.lit(True).alias("is_current")
        ).dropDuplicates(["src", "dst"])

    def build_contact_address_edges(self) -> DataFrame:
        addresses = self.data_source.read_addresses()

        return addresses.select(
            F.concat(F.lit("CONT_"), F.col("contact_id").cast("string")).alias("src"),
            F.concat(F.lit("ADDR_"),
                     F.regexp_replace(
                         F.concat_ws(" ",
                                     F.col("civic_no"),
                                     F.lower(F.trim(F.col("street_name"))),
                                     F.lower(F.trim(F.col("street_type")))
                         ),
                         "\\s+", "_"
                     )
            ).alias("dst"),
            F.lit("has_address").alias("relationship"),
            F.when(F.col("type") == "residential", F.lit(1.0)).otherwise(F.lit(0.7)).alias("weight"),
            F.current_timestamp().alias("first_seen"),
            F.current_timestamp().alias("last_seen"),
            F.lit(1).alias("occurrence_count"),
            F.array(F.concat(F.lit("address_type:"), F.col("type"))).alias("evidence"),
            F.lit(True).alias("is_current")
        )

    def build_contact_email_edges(self) -> DataFrame:
        contacts = self.data_source.read_contacts()

        return contacts.filter(F.col("email").isNotNull()).select(
            F.concat(F.lit("CONT_"), F.col("id").cast("string")).alias("src"),
            F.concat(F.lit("EMAIL_"), F.lower(F.trim(F.col("email")))).alias("dst"),
            F.lit("has_email").alias("relationship"),
            F.lit(1.0).alias("weight"),
            F.current_timestamp().alias("first_seen"),
            F.current_timestamp().alias("last_seen"),
            F.lit(1).alias("occurrence_count"),
            F.array(F.concat(F.lit("email:"), F.lower(F.trim(F.col("email"))))).alias("evidence"),
            F.lit(True).alias("is_current")
        )

    def build_all_edges(self) -> DataFrame:
        account_holder = self.build_account_holder_edges()
        account_insured = self.build_account_insured_edges()
        account_payment = self.build_account_payment_edges()
        account_vehicle = self.build_account_vehicle_edges()
        vehicle_license = self.build_vehicle_license_edges()
        license_contact = self.build_license_contact_edges()
        contact_address = self.build_contact_address_edges()
        contact_email = self.build_contact_email_edges()

        return account_holder.unionByName(account_insured) \
            .unionByName(account_payment) \
            .unionByName(account_vehicle) \
            .unionByName(vehicle_license) \
            .unionByName(license_contact) \
            .unionByName(contact_address) \
            .unionByName(contact_email)
