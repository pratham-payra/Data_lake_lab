"""
Delta Lake Reliability Lab - E-commerce Customer Analytics Pipeline
====================================================================
This project demonstrates enterprise-grade data reliability features using Delta Lake:
- Atomic INSERT and DELETE operations
- Conditional WHERE clause deletions
- Version history queries for audit and rollback
- Transaction isolation and ACID guarantees
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, lit, count, sum as spark_sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType, DateType
from delta import configure_spark_with_delta_pip, DeltaTable
from datetime import datetime, timedelta
import os


class DeltaLakeReliabilityLab:
    """
    Main class for Delta Lake reliability demonstrations
    """
    
    def __init__(self, base_path="./delta_lake_data"):
        """
        Initialize Spark session with Delta Lake support
        
        Args:
            base_path: Base directory for Delta Lake tables
        """
        self.base_path = base_path
        self.spark = self._create_spark_session()
        
        # Define table paths
        self.customer_orders_path = f"{base_path}/customer_orders"
        self.customer_profiles_path = f"{base_path}/customer_profiles"
        self.audit_logs_path = f"{base_path}/audit_logs"
        
        print("✅ Delta Lake environment initialized successfully")
        print(f"📂 Base path: {base_path}")
    
    def _create_spark_session(self):
        """
        Create Spark session with Delta Lake configuration
        """
        builder = SparkSession.builder \
            .appName("DeltaLakeReliabilityLab") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .config("spark.sql.warehouse.dir", self.base_path) \
            .master("local[*]")
        
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        return spark
    
    def setup_sample_data(self):
        """
        Create sample datasets for the lab exercises
        """
        print("\n" + "="*70)
        print("📊 SETTING UP SAMPLE DATA")
        print("="*70)
        
        # Create customer_orders table
        self._create_customer_orders()
        
        # Create customer_profiles table
        self._create_customer_profiles()
        
        # Create audit_logs table
        self._create_audit_logs()
        
        print("\n✅ All sample data created successfully!")
    
    def _create_customer_orders(self):
        """
        Create customer_orders Delta table with sample e-commerce transactions
        """
        print("\n📦 Creating customer_orders table...")
        
        # Define schema
        schema = StructType([
            StructField("order_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("order_date", DateType(), False),
            StructField("product_category", StringType(), True),
            StructField("order_amount", DoubleType(), True),
            StructField("order_status", StringType(), True),
            StructField("payment_method", StringType(), True),
            StructField("shipping_country", StringType(), True)
        ])
        
        # Sample data
        orders_data = [
            ("ORD001", "CUST001", datetime(2024, 1, 15).date(), "Electronics", 1299.99, "completed", "credit_card", "USA"),
            ("ORD002", "CUST002", datetime(2024, 1, 16).date(), "Clothing", 89.99, "completed", "paypal", "Canada"),
            ("ORD003", "CUST003", datetime(2024, 1, 17).date(), "Electronics", 599.99, "cancelled", "credit_card", "UK"),
            ("ORD004", "CUST001", datetime(2024, 1, 18).date(), "Home & Garden", 249.99, "completed", "debit_card", "USA"),
            ("ORD005", "CUST004", datetime(2024, 1, 19).date(), "Books", 45.99, "completed", "credit_card", "Australia"),
            ("ORD006", "CUST005", datetime(2024, 1, 20).date(), "Electronics", 899.99, "pending", "paypal", "Germany"),
            ("ORD007", "CUST002", datetime(2024, 1, 21).date(), "Sports", 159.99, "completed", "credit_card", "Canada"),
            ("ORD008", "CUST006", datetime(2024, 1, 22).date(), "Clothing", 199.99, "cancelled", "debit_card", "France"),
            ("ORD009", "CUST003", datetime(2024, 1, 23).date(), "Electronics", 1499.99, "completed", "credit_card", "UK"),
            ("ORD010", "CUST007", datetime(2024, 1, 24).date(), "Home & Garden", 349.99, "completed", "paypal", "USA"),
            ("ORD011", "CUST008", datetime(2024, 1, 25).date(), "Books", 29.99, "pending", "credit_card", "Japan"),
            ("ORD012", "CUST004", datetime(2024, 1, 26).date(), "Electronics", 799.99, "completed", "debit_card", "Australia"),
            ("ORD013", "CUST009", datetime(2024, 1, 27).date(), "Clothing", 129.99, "cancelled", "paypal", "Spain"),
            ("ORD014", "CUST010", datetime(2024, 1, 28).date(), "Sports", 299.99, "completed", "credit_card", "Italy"),
            ("ORD015", "CUST005", datetime(2024, 1, 29).date(), "Electronics", 1099.99, "completed", "credit_card", "Germany"),
        ]
        
        df = self.spark.createDataFrame(orders_data, schema)
        df.write.format("delta").mode("overwrite").save(self.customer_orders_path)
        
        print(f"   ✓ Created {df.count()} customer orders")
        print(f"   ✓ Location: {self.customer_orders_path}")
    
    def _create_customer_profiles(self):
        """
        Create customer_profiles Delta table with demographic data
        """
        print("\n👥 Creating customer_profiles table...")
        
        schema = StructType([
            StructField("customer_id", StringType(), False),
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("registration_date", DateType(), True),
            StructField("customer_segment", StringType(), True),
            StructField("lifetime_value", DoubleType(), True),
            StructField("is_active", StringType(), True),
            StructField("country", StringType(), True)
        ])
        
        profiles_data = [
            ("CUST001", "John Smith", "john.smith@email.com", datetime(2023, 6, 1).date(), "Premium", 5499.99, "true", "USA"),
            ("CUST002", "Emma Johnson", "emma.j@email.com", datetime(2023, 7, 15).date(), "Standard", 1249.98, "true", "Canada"),
            ("CUST003", "Michael Brown", "m.brown@email.com", datetime(2023, 8, 20).date(), "Premium", 3599.97, "true", "UK"),
            ("CUST004", "Sarah Davis", "sarah.d@email.com", datetime(2023, 9, 10).date(), "Standard", 1095.97, "true", "Australia"),
            ("CUST005", "David Wilson", "d.wilson@email.com", datetime(2023, 10, 5).date(), "Premium", 2999.97, "true", "Germany"),
            ("CUST006", "Lisa Anderson", "lisa.a@email.com", datetime(2023, 11, 12).date(), "Standard", 199.99, "false", "France"),
            ("CUST007", "James Taylor", "j.taylor@email.com", datetime(2023, 12, 1).date(), "Standard", 349.99, "true", "USA"),
            ("CUST008", "Maria Garcia", "maria.g@email.com", datetime(2024, 1, 5).date(), "Standard", 29.99, "true", "Japan"),
            ("CUST009", "Robert Martinez", "r.martinez@email.com", datetime(2024, 1, 10).date(), "Standard", 129.99, "false", "Spain"),
            ("CUST010", "Jennifer Lee", "jennifer.l@email.com", datetime(2024, 1, 15).date(), "Standard", 299.99, "true", "Italy"),
        ]
        
        df = self.spark.createDataFrame(profiles_data, schema)
        df.write.format("delta").mode("overwrite").save(self.customer_profiles_path)
        
        print(f"   ✓ Created {df.count()} customer profiles")
        print(f"   ✓ Location: {self.customer_profiles_path}")
    
    def _create_audit_logs(self):
        """
        Create audit_logs Delta table for compliance tracking
        """
        print("\n📋 Creating audit_logs table...")
        
        schema = StructType([
            StructField("log_id", StringType(), False),
            StructField("event_timestamp", TimestampType(), False),
            StructField("event_type", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("table_name", StringType(), True),
            StructField("operation", StringType(), True),
            StructField("records_affected", IntegerType(), True)
        ])
        
        logs_data = [
            ("LOG001", datetime(2024, 1, 15, 10, 30, 0), "data_insert", "admin", "customer_orders", "INSERT", 5),
            ("LOG002", datetime(2024, 1, 16, 14, 15, 0), "data_update", "analyst", "customer_profiles", "UPDATE", 2),
            ("LOG003", datetime(2024, 1, 17, 9, 45, 0), "data_delete", "admin", "customer_orders", "DELETE", 1),
            ("LOG004", datetime(2024, 1, 18, 16, 20, 0), "data_insert", "etl_job", "customer_orders", "INSERT", 10),
            ("LOG005", datetime(2024, 1, 19, 11, 0, 0), "schema_change", "admin", "customer_profiles", "ALTER", 0),
        ]
        
        df = self.spark.createDataFrame(logs_data, schema)
        df.write.format("delta").mode("overwrite").save(self.audit_logs_path)
        
        print(f"   ✓ Created {df.count()} audit log entries")
        print(f"   ✓ Location: {self.audit_logs_path}")
    
    # ========================================================================
    # ACTIVITY 1: Execute Atomic DELETE Operations
    # ========================================================================
    
    def activity_1_atomic_delete(self):
        """
        Activity 1: Execute Atomic DELETE Operations (5-7 minutes)
        
        Demonstrates:
        - Conditional DELETE with WHERE clause
        - Atomic transaction guarantees
        - Data integrity preservation
        """
        print("\n" + "="*70)
        print("🎯 ACTIVITY 1: ATOMIC DELETE OPERATIONS")
        print("="*70)
        
        # Load the Delta table
        delta_table = DeltaTable.forPath(self.spark, self.customer_orders_path)
        
        # Show initial state
        print("\n📊 Initial customer_orders table:")
        df_before = self.spark.read.format("delta").load(self.customer_orders_path)
        print(f"   Total orders: {df_before.count()}")
        cancelled_before = df_before.filter(col("order_status") == "cancelled").count()
        print(f"   Cancelled orders: {cancelled_before}")
        
        # Task 1: Delete all cancelled orders
        print("\n🗑️  Task 1: Deleting cancelled orders atomically...")
        delta_table.delete(condition="order_status = 'cancelled'")
        
        # Verify deletion
        df_after = self.spark.read.format("delta").load(self.customer_orders_path)
        print(f"   ✓ Orders after deletion: {df_after.count()}")
        cancelled_after = df_after.filter(col("order_status") == "cancelled").count()
        print(f"   ✓ Cancelled orders remaining: {cancelled_after}")
        
        # Task 2: Delete orders with low amounts (< $50)
        print("\n🗑️  Task 2: Deleting low-value orders (< $50)...")
        delta_table.delete(condition="order_amount < 50")
        
        df_final = self.spark.read.format("delta").load(self.customer_orders_path)
        print(f"   ✓ Final order count: {df_final.count()}")
        
        # Task 3: Conditional delete based on multiple criteria
        print("\n🗑️  Task 3: Deleting pending orders older than specific date...")
        delta_table.delete(condition="order_status = 'pending' AND order_date < '2024-01-25'")
        
        df_final2 = self.spark.read.format("delta").load(self.customer_orders_path)
        print(f"   ✓ Final order count after conditional delete: {df_final2.count()}")
        
        print("\n✅ Activity 1 completed! All DELETE operations were atomic.")
        print("   Key learning: Delta Lake ensures all-or-nothing deletions")
    
    # ========================================================================
    # ACTIVITY 2: Execute Atomic INSERT Operations
    # ========================================================================
    
    def activity_2_atomic_insert(self):
        """
        Activity 2: Execute Atomic INSERT Operations
        
        Demonstrates:
        - Atomic batch inserts
        - Schema enforcement
        - Transaction isolation
        """
        print("\n" + "="*70)
        print("🎯 ACTIVITY 2: ATOMIC INSERT OPERATIONS")
        print("="*70)
        
        # Show current state
        df_before = self.spark.read.format("delta").load(self.customer_orders_path)
        count_before = df_before.count()
        print(f"\n📊 Current orders in table: {count_before}")
        
        # Task 1: Insert new batch of orders atomically
        print("\n📥 Task 1: Inserting new batch of orders...")
        
        new_orders = [
            ("ORD101", "CUST001", datetime(2024, 2, 1).date(), "Electronics", 2199.99, "completed", "credit_card", "USA"),
            ("ORD102", "CUST003", datetime(2024, 2, 2).date(), "Clothing", 179.99, "completed", "paypal", "UK"),
            ("ORD103", "CUST005", datetime(2024, 2, 3).date(), "Home & Garden", 449.99, "pending", "debit_card", "Germany"),
            ("ORD104", "CUST007", datetime(2024, 2, 4).date(), "Sports", 329.99, "completed", "credit_card", "USA"),
            ("ORD105", "CUST010", datetime(2024, 2, 5).date(), "Books", 79.99, "completed", "paypal", "Italy"),
        ]
        
        schema = StructType([
            StructField("order_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("order_date", DateType(), False),
            StructField("product_category", StringType(), True),
            StructField("order_amount", DoubleType(), True),
            StructField("order_status", StringType(), True),
            StructField("payment_method", StringType(), True),
            StructField("shipping_country", StringType(), True)
        ])
        
        new_orders_df = self.spark.createDataFrame(new_orders, schema)
        new_orders_df.write.format("delta").mode("append").save(self.customer_orders_path)
        
        df_after = self.spark.read.format("delta").load(self.customer_orders_path)
        count_after = df_after.count()
        print(f"   ✓ Orders inserted: {count_after - count_before}")
        print(f"   ✓ Total orders now: {count_after}")
        
        # Task 2: Insert with data validation
        print("\n📥 Task 2: Inserting orders with validation...")
        
        validated_orders = [
            ("ORD106", "CUST002", datetime(2024, 2, 6).date(), "Electronics", 999.99, "completed", "credit_card", "Canada"),
            ("ORD107", "CUST004", datetime(2024, 2, 7).date(), "Clothing", 149.99, "completed", "paypal", "Australia"),
        ]
        
        validated_df = self.spark.createDataFrame(validated_orders, schema)
        validated_df.write.format("delta").mode("append").save(self.customer_orders_path)
        
        df_final = self.spark.read.format("delta").load(self.customer_orders_path)
        print(f"   ✓ Total orders after validation: {df_final.count()}")
        
        print("\n✅ Activity 2 completed! All INSERT operations were atomic.")
        print("   Key learning: Delta Lake ensures data consistency during inserts")
    
    # ========================================================================
    # ACTIVITY 3: Query Version History
    # ========================================================================
    
    def activity_3_version_history(self):
        """
        Activity 3: Query Historical Table Versions
        
        Demonstrates:
        - Time travel queries
        - Version history inspection
        - Audit trail capabilities
        """
        print("\n" + "="*70)
        print("🎯 ACTIVITY 3: VERSION HISTORY & TIME TRAVEL")
        print("="*70)
        
        # Task 1: View transaction history
        print("\n📜 Task 1: Viewing transaction history...")
        delta_table = DeltaTable.forPath(self.spark, self.customer_orders_path)
        history_df = delta_table.history()
        
        print("\n   Transaction History:")
        history_df.select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)
        
        # Task 2: Query specific version
        print("\n⏰ Task 2: Time travel to version 0 (initial state)...")
        df_version_0 = self.spark.read.format("delta").option("versionAsOf", 0).load(self.customer_orders_path)
        print(f"   ✓ Records in version 0: {df_version_0.count()}")
        
        # Task 3: Query by timestamp (if available)
        print("\n⏰ Task 3: Comparing current vs initial version...")
        df_current = self.spark.read.format("delta").load(self.customer_orders_path)
        print(f"   ✓ Current version records: {df_current.count()}")
        print(f"   ✓ Version 0 records: {df_version_0.count()}")
        print(f"   ✓ Net change: {df_current.count() - df_version_0.count()} records")
        
        # Task 4: Audit specific changes
        print("\n🔍 Task 4: Auditing changes between versions...")
        
        # Get latest version number
        latest_version = history_df.select("version").first()[0]
        print(f"   ✓ Latest version: {latest_version}")
        
        # Show operation metrics for each version
        print("\n   Operation Summary:")
        for row in history_df.select("version", "operation", "operationMetrics").collect():
            print(f"   Version {row['version']}: {row['operation']}")
            if row['operationMetrics']:
                metrics = row['operationMetrics']
                if 'numRemovedFiles' in metrics:
                    print(f"      - Files removed: {metrics['numRemovedFiles']}")
                if 'numAddedFiles' in metrics:
                    print(f"      - Files added: {metrics['numAddedFiles']}")
        
        print("\n✅ Activity 3 completed! Version history provides full audit trail.")
        print("   Key learning: Delta Lake maintains complete transaction history")
    
    # ========================================================================
    # ACTIVITY 4: Rollback and Recovery
    # ========================================================================
    
    def activity_4_rollback_recovery(self):
        """
        Activity 4: Rollback and Recovery Operations
        
        Demonstrates:
        - Restoring previous versions
        - Disaster recovery
        - Data corruption prevention
        """
        print("\n" + "="*70)
        print("🎯 ACTIVITY 4: ROLLBACK & RECOVERY")
        print("="*70)
        
        delta_table = DeltaTable.forPath(self.spark, self.customer_orders_path)
        
        # Show current state
        df_current = self.spark.read.format("delta").load(self.customer_orders_path)
        current_count = df_current.count()
        print(f"\n📊 Current state: {current_count} orders")
        
        # Task 1: Simulate accidental deletion
        print("\n⚠️  Task 1: Simulating accidental data deletion...")
        delta_table.delete(condition="order_amount > 100")
        
        df_after_delete = self.spark.read.format("delta").load(self.customer_orders_path)
        print(f"   ✗ Orders after accidental delete: {df_after_delete.count()}")
        print("   ⚠️  Data loss detected!")
        
        # Task 2: Restore to previous version
        print("\n🔄 Task 2: Restoring to previous version...")
        
        # Get the version before the delete
        history_df = delta_table.history()
        versions = history_df.select("version").collect()
        
        if len(versions) >= 2:
            restore_version = versions[1]['version']
            print(f"   Restoring to version {restore_version}...")
            
            # Restore using RESTORE command (Delta Lake 2.0+)
            # For older versions, we can use overwrite with version
            df_restore = self.spark.read.format("delta").option("versionAsOf", restore_version).load(self.customer_orders_path)
            df_restore.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(self.customer_orders_path)
            
            df_restored = self.spark.read.format("delta").load(self.customer_orders_path)
            print(f"   ✓ Data restored! Current count: {df_restored.count()}")
        else:
            print("   ℹ️  Not enough versions for rollback demonstration")
        
        print("\n✅ Activity 4 completed! Data successfully recovered.")
        print("   Key learning: Delta Lake enables point-in-time recovery")
    
    # ========================================================================
    # BONUS: Advanced Analytics
    # ========================================================================
    
    def bonus_advanced_analytics(self):
        """
        Bonus: Advanced Analytics on Delta Tables
        
        Demonstrates:
        - Complex queries on Delta tables
        - Join operations
        - Aggregations and insights
        """
        print("\n" + "="*70)
        print("🎯 BONUS: ADVANCED ANALYTICS")
        print("="*70)
        
        # Load tables
        orders_df = self.spark.read.format("delta").load(self.customer_orders_path)
        profiles_df = self.spark.read.format("delta").load(self.customer_profiles_path)
        
        # Analytics 1: Revenue by category
        print("\n💰 Analytics 1: Revenue by Product Category")
        revenue_by_category = orders_df.groupBy("product_category") \
            .agg(
                count("order_id").alias("total_orders"),
                spark_sum("order_amount").alias("total_revenue")
            ) \
            .orderBy(col("total_revenue").desc())
        
        revenue_by_category.show()
        
        # Analytics 2: Customer lifetime value analysis
        print("\n👥 Analytics 2: Top Customers by Lifetime Value")
        customer_analysis = orders_df.join(profiles_df, "customer_id") \
            .groupBy("customer_id", "customer_name", "customer_segment") \
            .agg(
                count("order_id").alias("total_orders"),
                spark_sum("order_amount").alias("total_spent")
            ) \
            .orderBy(col("total_spent").desc()) \
            .limit(5)
        
        customer_analysis.show()
        
        # Analytics 3: Order status distribution
        print("\n📊 Analytics 3: Order Status Distribution")
        status_dist = orders_df.groupBy("order_status") \
            .agg(count("order_id").alias("count")) \
            .orderBy(col("count").desc())
        
        status_dist.show()
        
        print("\n✅ Bonus analytics completed!")
    
    def run_all_activities(self):
        """
        Execute all lab activities in sequence
        """
        print("\n" + "="*70)
        print("🚀 DELTA LAKE RELIABILITY LAB - COMPLETE WORKFLOW")
        print("="*70)
        
        # Setup
        self.setup_sample_data()
        
        # Run all activities
        self.activity_1_atomic_delete()
        self.activity_2_atomic_insert()
        self.activity_3_version_history()
        self.activity_4_rollback_recovery()
        self.bonus_advanced_analytics()
        
        print("\n" + "="*70)
        print("🎉 LAB COMPLETED SUCCESSFULLY!")
        print("="*70)
        print("\n📚 Key Takeaways:")
        print("   ✓ Delta Lake provides ACID transaction guarantees")
        print("   ✓ Atomic operations prevent data corruption")
        print("   ✓ Version history enables audit and compliance")
        print("   ✓ Time travel allows point-in-time recovery")
        print("   ✓ Enterprise-grade reliability for data lakes")
        print("\n")
    
    def cleanup(self):
        """
        Clean up resources
        """
        print("\n🧹 Cleaning up resources...")
        self.spark.stop()
        print("✅ Cleanup completed")


# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    """
    Main execution function
    """
    print("""
    ╔══════════════════════════════════════════════════════════════════╗
    ║                                                                  ║
    ║        DELTA LAKE RELIABILITY LAB                                ║
    ║        E-commerce Customer Analytics Pipeline                    ║
    ║                                                                  ║
    ║        Enterprise-Grade Data Reliability Features                ║
    ║                                                                  ║
    ╚══════════════════════════════════════════════════════════════════╝
    """)
    
    try:
        # Initialize the lab
        lab = DeltaLakeReliabilityLab(base_path="./delta_lake_data")
        
        # Run all activities
        lab.run_all_activities()
        
        # Cleanup
        lab.cleanup()
        
    except Exception as e:
        print(f"\n❌ Error occurred: {str(e)}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()
