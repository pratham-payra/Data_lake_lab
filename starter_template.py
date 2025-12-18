"""
Delta Lake Reliability Lab - Starter Template
==============================================
Complete the TODOs to implement Delta Lake reliability features
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, count, sum as spark_sum
from delta import configure_spark_with_delta_pip, DeltaTable
from datetime import datetime


class DeltaLakeLabStarter:
    """
    Starter template for Delta Lake reliability lab
    """
    
    def __init__(self, base_path="./delta_lake_data"):
        self.base_path = base_path
        self.spark = self._create_spark_session()
        self.customer_orders_path = f"{base_path}/customer_orders"
    
    def _create_spark_session(self):
        """Create Spark session with Delta Lake"""
        builder = SparkSession.builder \
            .appName("DeltaLakeReliabilityLab") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .master("local[*]")
        
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        return spark
    
    def activity_1_atomic_delete(self):
        """
        TODO: Implement atomic DELETE operations
        
        Tasks:
        1. Load the Delta table using DeltaTable.forPath()
        2. Delete all cancelled orders using delta_table.delete()
        3. Delete orders with amount < 50
        4. Verify the deletions were atomic
        """
        print("\n🎯 ACTIVITY 1: ATOMIC DELETE OPERATIONS")
        
        # TODO: Load Delta table
        # delta_table = DeltaTable.forPath(self.spark, self.customer_orders_path)
        
        # TODO: Delete cancelled orders
        # delta_table.delete(condition="order_status = 'cancelled'")
        
        # TODO: Verify deletion
        # df = self.spark.read.format("delta").load(self.customer_orders_path)
        # print(f"Orders after deletion: {df.count()}")
        
        pass
    
    def activity_2_atomic_insert(self):
        """
        TODO: Implement atomic INSERT operations
        
        Tasks:
        1. Create a DataFrame with new orders
        2. Insert using .write.format("delta").mode("append")
        3. Verify the insert was atomic
        """
        print("\n🎯 ACTIVITY 2: ATOMIC INSERT OPERATIONS")
        
        # TODO: Create new orders DataFrame
        # new_orders = [...]
        # new_orders_df = self.spark.createDataFrame(new_orders, schema)
        
        # TODO: Insert atomically
        # new_orders_df.write.format("delta").mode("append").save(self.customer_orders_path)
        
        pass
    
    def activity_3_version_history(self):
        """
        TODO: Query version history
        
        Tasks:
        1. Get Delta table history using delta_table.history()
        2. Query a specific version using versionAsOf
        3. Compare versions
        """
        print("\n🎯 ACTIVITY 3: VERSION HISTORY")
        
        # TODO: Get history
        # delta_table = DeltaTable.forPath(self.spark, self.customer_orders_path)
        # history_df = delta_table.history()
        # history_df.show()
        
        # TODO: Query specific version
        # df_v0 = self.spark.read.format("delta").option("versionAsOf", 0).load(self.customer_orders_path)
        
        pass
    
    def activity_4_rollback(self):
        """
        TODO: Implement rollback and recovery
        
        Tasks:
        1. Simulate accidental deletion
        2. Restore to previous version
        3. Verify recovery
        """
        print("\n🎯 ACTIVITY 4: ROLLBACK & RECOVERY")
        
        # TODO: Simulate deletion
        # delta_table = DeltaTable.forPath(self.spark, self.customer_orders_path)
        # delta_table.delete(condition="order_amount > 100")
        
        # TODO: Restore from previous version
        # df_restore = self.spark.read.format("delta").option("versionAsOf", previous_version).load(...)
        # df_restore.write.format("delta").mode("overwrite").save(...)
        
        pass


if __name__ == "__main__":
    print("🚀 Delta Lake Lab - Starter Template")
    print("Complete the TODOs to implement the lab activities")
    
    lab = DeltaLakeLabStarter()
    
    # Uncomment to run activities
    # lab.activity_1_atomic_delete()
    # lab.activity_2_atomic_insert()
    # lab.activity_3_version_history()
    # lab.activity_4_rollback()
