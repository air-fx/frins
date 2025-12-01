import re
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def normalize_contact_name(name: str | None) -> str:
    if not name:
        return ""
    return re.sub(r'[^\w\s]', '', name.lower().strip())


def normalize_address(street_name: str | None, street_type: str | None) -> str:
    if not street_name:
        return ""

    street_type_map = {
        "ave": "avenue",
        "st": "street",
        "boul": "boulevard",
        "blvd": "boulevard",
        "rd": "road",
        "dr": "drive",
        "ln": "lane",
        "ct": "court",
        "pl": "place"
    }

    normalized_name = street_name.lower().strip()

    if street_type:
        normalized_type = street_type_map.get(street_type.lower().strip(), street_type.lower().strip())
        return f"{normalized_name} {normalized_type}"

    return normalized_name


def normalize_payment_method(payment_type: str, identifier: str) -> str:
    clean_id = re.sub(r'[\s\-]', '', str(identifier))
    return f"{payment_type.lower()}_{clean_id}"


def deduplicate_contacts_exact(contacts_df: DataFrame) -> DataFrame:
    return contacts_df.withColumn(
        "normalized_name",
        F.lower(F.trim(F.regexp_replace(F.col("first_name"), r'[^\w\s]', ''))) + "_" +
        F.lower(F.trim(F.regexp_replace(F.col("last_name"), r'[^\w\s]', '')))
    ).withColumn(
        "normalized_email",
        F.lower(F.trim(F.col("email")))
    ).withColumn(
        "dedup_key",
        F.concat_ws("_", F.col("normalized_name"), F.col("dob"), F.col("normalized_email"))
    )


def deduplicate_addresses(addresses_df: DataFrame) -> DataFrame:
    street_type_map = F.create_map([
        F.lit(k), F.lit(v) for k, v in {
            "ave": "avenue",
            "st": "street",
            "boul": "boulevard",
            "blvd": "boulevard",
            "rd": "road",
            "dr": "drive",
            "ln": "lane",
            "ct": "court",
            "pl": "place"
        }.items()
    ])

    return addresses_df.withColumn(
        "normalized_street_type",
        F.coalesce(
            street_type_map[F.lower(F.trim(F.col("street_type")))],
            F.lower(F.trim(F.col("street_type")))
        )
    ).withColumn(
        "normalized_address",
        F.concat_ws(" ",
            F.col("civic_no"),
            F.lower(F.trim(F.col("street_name"))),
            F.col("normalized_street_type")
        )
    )


def normalize_contacts_dataframe(contacts_df: DataFrame) -> DataFrame:
    return deduplicate_contacts_exact(contacts_df).groupBy("dedup_key").agg(
        F.first("id").alias("canonical_id"),
        F.first("first_name").alias("first_name"),
        F.first("last_name").alias("last_name"),
        F.first("email").alias("email"),
        F.first("dob").alias("dob"),
        F.collect_set("id").alias("original_ids")
    )


def normalize_addresses_dataframe(addresses_df: DataFrame) -> DataFrame:
    return deduplicate_addresses(addresses_df).groupBy("normalized_address").agg(
        F.first("id").alias("canonical_id"),
        F.first("contact_id").alias("contact_id"),
        F.first("type").alias("type"),
        F.collect_set("id").alias("original_ids")
    )
