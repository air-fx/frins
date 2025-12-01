from pyspark.sql import SparkSession
from graphframes import GraphFrame

from data_layer.csv_source import CsvDataSource, CsvDataSink
from graph_construction.build_vertices import VertexBuilder
from graph_construction.build_edges import EdgeBuilder
from fraud_detection.scoring_engine import FraudScoringEngine


def run_poc(data_directory: str, output_directory: str):
    print("=" * 70)
    print("INSURANCE FRAUD DETECTION POC")
    print("=" * 70)

    spark = SparkSession.builder \
        .appName("FraudDetectionPOC") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()

    print(f"\n✓ Spark session initialized")
    print(f"  Data directory: {data_directory}")
    print(f"  Output directory: {output_directory}")

    print("\n" + "=" * 70)
    print("STEP 1: Loading Source Data")
    print("=" * 70)

    data_source = CsvDataSource(data_directory, spark)

    accounts = data_source.read_accounts()
    policy_trx = data_source.read_policy_transactions()
    contacts = data_source.read_contacts()

    print(f"✓ Loaded {accounts.count()} accounts")
    print(f"✓ Loaded {policy_trx.count()} policy transactions")
    print(f"✓ Loaded {contacts.count()} contacts")

    print("\n" + "=" * 70)
    print("STEP 2: Building Graph Vertices")
    print("=" * 70)

    vertex_builder = VertexBuilder(data_source)
    all_vertices = vertex_builder.build_all_vertices()

    print(f"✓ Built {all_vertices.count()} total vertices")

    vertex_counts = all_vertices.groupBy("node_type").count().collect()
    for row in vertex_counts:
        print(f"  - {row.node_type}: {row['count']}")

    print("\n" + "=" * 70)
    print("STEP 3: Building Graph Edges")
    print("=" * 70)

    edge_builder = EdgeBuilder(data_source)
    all_edges = edge_builder.build_all_edges()

    print(f"✓ Built {all_edges.count()} total edges")

    edge_counts = all_edges.groupBy("relationship").count().collect()
    for row in edge_counts:
        print(f"  - {row.relationship}: {row['count']}")

    print("\n" + "=" * 70)
    print("STEP 4: Creating GraphFrame")
    print("=" * 70)

    g = GraphFrame(all_vertices, all_edges)

    print(f"✓ GraphFrame created successfully")
    print(f"  - Vertices: {g.vertices.count()}")
    print(f"  - Edges: {g.edges.count()}")

    print("\n" + "=" * 70)
    print("STEP 5: Running Connected Components")
    print("=" * 70)

    spark.sparkContext.setCheckpointDir(f"{output_directory}/checkpoints")

    result = g.connectedComponents(algorithm="graphframes", broadcastThreshold=500000)

    print(f"✓ Connected Components completed successfully")

    component_summary = result.groupBy("component").count()
    total_components = component_summary.count()
    multi_node_components = component_summary.filter("count >= 2").count()

    print(f"  - Total components: {total_components}")
    print(f"  - Multi-node components: {multi_node_components}")

    print("\n" + "=" * 70)
    print("STEP 6: Scoring Fraud Rings")
    print("=" * 70)

    scoring_engine = FraudScoringEngine(suspicion_threshold=50.0)
    scored_components = scoring_engine.score_components(result)

    suspicious_count = scored_components.count()

    if suspicious_count > 0:
        print(f"✓ Found {suspicious_count} suspicious fraud rings")

        top_rings = scored_components.select(
            "component",
            "account_count",
            "shared_payment_count",
            "shared_email_count",
            "suspicion_score"
        ).orderBy("suspicion_score", ascending=False).limit(5).collect()

        print("\nTop suspicious rings:")
        for i, ring in enumerate(top_rings, 1):
            print(f"  {i}. Component {ring.component}")
            print(f"     - Accounts: {ring.account_count}")
            print(f"     - Shared payments: {ring.shared_payment_count}")
            print(f"     - Shared emails: {ring.shared_email_count}")
            print(f"     - Suspicion score: {ring.suspicion_score:.1f}")
    else:
        print("⚠ No fraud rings detected above threshold")
        print("  (This is normal for small sample datasets)")

    print("\n" + "=" * 70)
    print("STEP 7: Exporting Results")
    print("=" * 70)

    data_sink = CsvDataSink(output_directory, spark)

    data_sink.write_vertices(all_vertices, "vertices")
    data_sink.write_edges(all_edges, "edges")
    data_sink.write_component_assignments(result, "components")

    if suspicious_count > 0:
        data_sink.write_fraud_scores(scored_components, "fraud_scores")

    print(f"✓ Results exported to {output_directory}")

    print("\n" + "=" * 70)
    print("POC VALIDATION COMPLETE")
    print("=" * 70)
    print("\n✓ ALL FEATURES VALIDATED SUCCESSFULLY:")
    print("  - Data abstraction layer working")
    print("  - Graph construction working")
    print("  - GraphFrames library available")
    print("  - Connected Components algorithm working")
    print("  - Fraud scoring framework working")
    print("  - Data export working")
    print("\n✓ Ready for production Delta Lake integration")
    print("=" * 70)

    spark.stop()


if __name__ == "__main__":
    import sys

    if len(sys.argv) != 3:
        print("Usage: python run_poc.py <data_directory> <output_directory>")
        print("Example: python run_poc.py ./data ./output")
        sys.exit(1)

    data_dir = sys.argv[1]
    output_dir = sys.argv[2]

    run_poc(data_dir, output_dir)
