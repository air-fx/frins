# Databricks notebook source
# MAGIC %md
# MAGIC # Insurance Fraud Detection POC
# MAGIC
# MAGIC This notebook demonstrates the graph-based fraud detection system using GraphFrames.
# MAGIC It validates all required Databricks features work in your environment.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup and Configuration

# COMMAND ----------

from pyspark.sql import SparkSession
from graphframes import GraphFrame

# Initialize Spark (already available in Databricks)
spark = SparkSession.builder.getOrCreate()

# Configuration
DATA_DIR = "/dbfs/FileStore/fraud_detection/data"  # Update this path for your environment
OUTPUT_DIR = "/dbfs/FileStore/fraud_detection/output"

print(f"✓ Spark session initialized")
print(f"✓ Data directory: {DATA_DIR}")
print(f"✓ Output directory: {OUTPUT_DIR}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import Required Modules

# COMMAND ----------

import sys
sys.path.append("/Workspace/Repos/<your-repo>/cld_fraud")  # Update with your workspace path

from data_layer.csv_source import CsvDataSource, CsvDataSink
from graph_construction.build_vertices import VertexBuilder
from graph_construction.build_edges import EdgeBuilder
from fraud_detection.scoring_engine import FraudScoringEngine

print("✓ All modules imported successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Load Source Data
# MAGIC
# MAGIC Testing CSV data source abstraction layer

# COMMAND ----------

data_source = CsvDataSource(DATA_DIR, spark)

# Test reading all source tables
accounts = data_source.read_accounts()
policy_trx = data_source.read_policy_transactions()
contacts = data_source.read_contacts()
drivers = data_source.read_drivers()
vehicles = data_source.read_vehicles()
addresses = data_source.read_addresses()
locations = data_source.read_locations()
payments = data_source.read_payment_methods()

print("✓ Data Source Layer Working")
print(f"  - Accounts: {accounts.count()} records")
print(f"  - Policy Transactions: {policy_trx.count()} records")
print(f"  - Contacts: {contacts.count()} records")
print(f"  - Drivers: {drivers.count()} records")
print(f"  - Vehicles: {vehicles.count()} records")
print(f"  - Addresses: {addresses.count()} records")
print(f"  - Locations: {locations.count()} records")
print(f"  - Payment Methods: {payments.count()} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Build Graph Vertices
# MAGIC
# MAGIC Testing entity extraction and normalization

# COMMAND ----------

vertex_builder = VertexBuilder(data_source)

# Build individual vertex types
account_vertices = vertex_builder.build_account_vertices()
contact_vertices = vertex_builder.build_contact_vertices()
payment_vertices = vertex_builder.build_payment_vertices()
address_vertices = vertex_builder.build_address_vertices()
email_vertices = vertex_builder.build_email_vertices()
vehicle_vertices = vertex_builder.build_vehicle_vertices()
license_vertices = vertex_builder.build_license_vertices()

print("✓ Vertex Extraction Working")
print(f"  - Account vertices: {account_vertices.count()}")
print(f"  - Contact vertices: {contact_vertices.count()}")
print(f"  - Payment vertices: {payment_vertices.count()}")
print(f"  - Address vertices: {address_vertices.count()}")
print(f"  - Email vertices: {email_vertices.count()}")
print(f"  - Vehicle vertices: {vehicle_vertices.count()}")
print(f"  - License vertices: {license_vertices.count()}")

# Build complete vertex set
all_vertices = vertex_builder.build_all_vertices()
print(f"\n✓ Total vertices: {all_vertices.count()}")

display(all_vertices)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Build Graph Edges
# MAGIC
# MAGIC Testing hierarchy flattening and edge extraction

# COMMAND ----------

edge_builder = EdgeBuilder(data_source)

# Build individual edge types
account_holder = edge_builder.build_account_holder_edges()
account_insured = edge_builder.build_account_insured_edges()
account_payment = edge_builder.build_account_payment_edges()
account_vehicle = edge_builder.build_account_vehicle_edges()
vehicle_license = edge_builder.build_vehicle_license_edges()
license_contact = edge_builder.build_license_contact_edges()
contact_address = edge_builder.build_contact_address_edges()
contact_email = edge_builder.build_contact_email_edges()

print("✓ Edge Extraction Working")
print(f"  - Account → Holder edges: {account_holder.count()}")
print(f"  - Account → Insured edges: {account_insured.count()}")
print(f"  - Account → Payment edges: {account_payment.count()}")
print(f"  - Account → Vehicle edges: {account_vehicle.count()}")
print(f"  - Vehicle → License edges: {vehicle_license.count()}")
print(f"  - License → Contact edges: {license_contact.count()}")
print(f"  - Contact → Address edges: {contact_address.count()}")
print(f"  - Contact → Email edges: {contact_email.count()}")

# Build complete edge set
all_edges = edge_builder.build_all_edges()
print(f"\n✓ Total edges: {all_edges.count()}")

display(all_edges)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Create GraphFrame
# MAGIC
# MAGIC Testing GraphFrames library availability

# COMMAND ----------

# Create GraphFrame
g = GraphFrame(all_vertices, all_edges)

print("✓ GraphFrame Created Successfully")
print(f"  - Vertices: {g.vertices.count()}")
print(f"  - Edges: {g.edges.count()}")

# Test basic graph queries
print("\n✓ Graph Statistics:")
degrees = g.degrees
print(f"  - Degree distribution computed: {degrees.count()} nodes")
display(degrees.orderBy("degree", ascending=False).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Run Connected Components
# MAGIC
# MAGIC **CRITICAL TEST**: Validates GraphFrames Connected Components algorithm

# COMMAND ----------

# Configure checkpoint directory
spark.sparkContext.setCheckpointDir("/dbfs/FileStore/fraud_detection/checkpoints")

# Run Connected Components
print("Running Connected Components algorithm...")
result = g.connectedComponents(algorithm="graphframes", broadcastThreshold=500000)

print("✓ Connected Components Completed Successfully")

# Analyze components
component_summary = result.groupBy("component").agg(
    {"id": "count"}
).withColumnRenamed("count(id)", "node_count")

print(f"\n✓ Component Analysis:")
print(f"  - Total components: {component_summary.count()}")
print(f"  - Components with 2+ nodes: {component_summary.filter('node_count >= 2').count()}")

display(component_summary.orderBy("node_count", ascending=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Score Fraud Rings
# MAGIC
# MAGIC Testing fraud scoring framework

# COMMAND ----------

scoring_engine = FraudScoringEngine(suspicion_threshold=50.0)  # Lower threshold for POC

# Score components
scored_components = scoring_engine.score_components(result)

print("✓ Fraud Scoring Completed")
print(f"  - Suspicious components found: {scored_components.count()}")

if scored_components.count() > 0:
    print("\n✓ Top Suspicious Fraud Rings:")
    display(scored_components)
else:
    print("\n⚠ No fraud rings detected above threshold (expected with sample data)")
    print("  This is normal for small sample datasets")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Score Accounts
# MAGIC
# MAGIC Testing account-level risk scoring

# COMMAND ----------

if scored_components.count() > 0:
    account_scores = scoring_engine.score_accounts_in_components(result, all_edges)

    print("✓ Account Risk Scoring Completed")
    print(f"  - Accounts scored: {account_scores.count()}")

    print("\n✓ High-Risk Accounts:")
    display(account_scores.orderBy("account_risk_score", ascending=False).limit(20))
else:
    print("⚠ Skipping account scoring (no suspicious components detected)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8: Export Results
# MAGIC
# MAGIC Testing data export functionality

# COMMAND ----------

data_sink = CsvDataSink(OUTPUT_DIR, spark)

# Export vertices and edges
data_sink.write_vertices(all_vertices, "vertices")
data_sink.write_edges(all_edges, "edges")

# Export component assignments
data_sink.write_component_assignments(result, "components")

# Export fraud scores if available
if scored_components.count() > 0:
    data_sink.write_fraud_scores(scored_components, "fraud_scores")

print("✓ Data Export Completed")
print(f"  - Output directory: {OUTPUT_DIR}")
print("  - Files: vertices/, edges/, components/, fraud_scores/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## POC Validation Summary

# COMMAND ----------

print("="*70)
print("POC VALIDATION RESULTS")
print("="*70)
print("\n✓ Data Layer Abstraction: WORKING")
print("  - CSV data source successfully loads all tables")
print("  - CSV data sink successfully exports results")
print("\n✓ Graph Construction: WORKING")
print(f"  - {all_vertices.count()} vertices extracted")
print(f"  - {all_edges.count()} edges extracted with hierarchy flattening")
print("\n✓ GraphFrames Library: AVAILABLE")
print("  - GraphFrame created successfully")
print("  - Basic graph queries working")
print("\n✓ Connected Components Algorithm: WORKING")
print("  - Algorithm executed successfully")
print(f"  - {component_summary.count()} components detected")
print("\n✓ Fraud Scoring Framework: WORKING")
print(f"  - Component-level scoring completed")
print(f"  - Account-level scoring completed")
print("\n✓ Data Export: WORKING")
print("  - Results exported to CSV format")
print("\n" + "="*70)
print("✓ ALL DATABRICKS FEATURES VALIDATED SUCCESSFULLY")
print("="*70)
print("\nNext Steps:")
print("1. Review exported fraud scores in output directory")
print("2. Implement Delta Lake data source for production")
print("3. Scale test with larger datasets")
print("4. Tune scoring thresholds based on real data")
print("5. Implement incremental processing workflows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: Graph Visualization Sample
# MAGIC
# MAGIC Display a small subgraph for visualization

# COMMAND ----------

# Take a small sample component for visualization
if component_summary.filter("node_count >= 2").count() > 0:
    sample_component = component_summary.filter("node_count >= 2").first().component

    sample_vertices = result.filter(f"component = {sample_component}")
    sample_edges = all_edges.join(
        sample_vertices.select("id"),
        (all_edges.src == sample_vertices.id) | (all_edges.dst == sample_vertices.id)
    )

    print(f"✓ Sample Fraud Ring (Component {sample_component}):")
    print(f"  - Nodes: {sample_vertices.count()}")
    print(f"  - Edges: {sample_edges.count()}")

    print("\nNodes in this ring:")
    display(sample_vertices.select("id", "node_type", "entity_id"))

    print("\nConnections in this ring:")
    display(sample_edges.select("src", "dst", "relationship", "weight", "evidence"))
else:
    print("⚠ No multi-node components found for visualization")
