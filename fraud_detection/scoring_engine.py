from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


class FraudScoringEngine:
    def __init__(self, suspicion_threshold: float = 100.0):
        self.suspicion_threshold = suspicion_threshold

    def score_components(self, components_df: DataFrame) -> DataFrame:
        component_stats = components_df.groupBy("component").agg(
            F.countDistinct(
                F.when(F.col("node_type") == "account", F.col("id"))
            ).alias("account_count"),
            F.countDistinct(
                F.when(F.col("node_type") == "payment", F.col("id"))
            ).alias("shared_payment_count"),
            F.countDistinct(
                F.when(F.col("node_type") == "email", F.col("id"))
            ).alias("shared_email_count"),
            F.countDistinct(
                F.when(F.col("node_type") == "address", F.col("id"))
            ).alias("shared_address_count"),
            F.countDistinct(
                F.when(F.col("node_type") == "vehicle", F.col("id"))
            ).alias("shared_vehicle_count"),
            F.countDistinct(
                F.when(F.col("node_type") == "contact", F.col("id"))
            ).alias("unique_contacts"),
            F.max(F.col("last_updated")).alias("latest_activity")
        ).filter(F.col("account_count") >= 2)

        scored_components = component_stats.withColumn(
            "account_to_contact_ratio",
            F.when(F.col("unique_contacts") > 0,
                   F.col("account_count") / F.col("unique_contacts")
            ).otherwise(0.0)
        ).withColumn(
            "recent_activity_bonus",
            F.when(
                F.datediff(F.current_date(), F.col("latest_activity")) < 90,
                F.lit(20.0)
            ).otherwise(F.lit(0.0))
        ).withColumn(
            "suspicion_score",
            (F.col("account_count") * 10) +
            (F.col("shared_payment_count") * 50) +
            (F.col("shared_email_count") * 40) +
            (F.col("shared_address_count") * 30) +
            (F.col("shared_vehicle_count") * 25) +
            (F.col("account_to_contact_ratio") * 25) +
            F.col("recent_activity_bonus")
        )

        return scored_components.filter(
            F.col("suspicion_score") >= self.suspicion_threshold
        ).orderBy(F.desc("suspicion_score"))

    def score_accounts_in_components(self, components_df: DataFrame, edges_df: DataFrame) -> DataFrame:
        account_nodes = components_df.filter(F.col("node_type") == "account")

        account_edges = account_nodes.join(
            edges_df,
            account_nodes.id == edges_df.src,
            "left"
        ).groupBy("id", "component").agg(
            F.sum(
                F.when(F.col("relationship") == "uses_payment", 1).otherwise(0)
            ).alias("payment_edges"),
            F.sum(
                F.when(F.col("relationship").isin(["has_holder", "has_insured"]), 1).otherwise(0)
            ).alias("contact_edges"),
            F.sum(
                F.when(F.col("relationship") == "insures_vehicle", 1).otherwise(0)
            ).alias("vehicle_edges"),
            F.countDistinct(F.col("dst")).alias("unique_shared_entities"),
            F.max(F.col("last_seen")).alias("latest_connection")
        ).withColumn(
            "recent_connection_bonus",
            F.when(
                F.datediff(F.current_date(), F.col("latest_connection")) < 90,
                F.lit(10.0)
            ).otherwise(F.lit(0.0))
        ).withColumn(
            "account_risk_score",
            (F.col("payment_edges") * 15) +
            (F.col("contact_edges") * 10) +
            (F.col("vehicle_edges") * 12) +
            (F.col("unique_shared_entities") * 10) +
            F.col("recent_connection_bonus")
        )

        return account_edges.orderBy(F.desc("account_risk_score"))

    def generate_evidence_report(self, component_id: str, components_df: DataFrame, edges_df: DataFrame) -> dict:
        component_nodes = components_df.filter(F.col("component") == component_id)

        accounts = component_nodes.filter(F.col("node_type") == "account").select("id", "entity_id").collect()
        shared_entities = component_nodes.filter(
            F.col("node_type").isin(["payment", "email", "address", "vehicle"])
        ).select("node_type", "id", "entity_id").collect()

        component_edges = edges_df.join(
            component_nodes.select("id"),
            (edges_df.src == component_nodes.id) | (edges_df.dst == component_nodes.id)
        ).select("src", "dst", "relationship", "evidence").collect()

        return {
            "component_id": component_id,
            "accounts": [{"id": row.id, "entity_id": row.entity_id} for row in accounts],
            "shared_entities": [
                {"type": row.node_type, "id": row.id, "entity_id": row.entity_id}
                for row in shared_entities
            ],
            "connections": [
                {"src": row.src, "dst": row.dst, "relationship": row.relationship, "evidence": row.evidence}
                for row in component_edges
            ]
        }
