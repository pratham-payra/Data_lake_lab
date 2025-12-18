# Delta Lake Reliability Lab - E-commerce Customer Analytics Pipeline

## 📋 Overview

This project demonstrates enterprise-grade data reliability features using Delta Lake for an e-commerce customer analytics pipeline. It implements ACID transactions, atomic operations, and version history queries to ensure data integrity in production environments.

## 🎯 Learning Outcomes

By completing this lab, you will learn to:

- ✅ Apply transactional and versioning features to data lake tables
- ✅ Execute atomic INSERT and DELETE operations with conditional WHERE clauses
- ✅ Query historical table versions for audit purposes and rollback verification
- ✅ Implement disaster recovery using time travel
- ✅ Maintain enterprise-grade data reliability

## 📚 Dataset Information

The project works with three main datasets:

1. **customer_orders**: E-commerce transaction data with order details, customer information, and timestamps
2. **customer_profiles**: Customer demographic and behavioral data for analytics
3. **audit_logs**: Sample audit trail data demonstrating compliance requirements

## 🛠️ Prerequisites

- Python 3.8 or higher
- Apache Spark with Delta Lake extension
- 4GB+ RAM recommended
- Windows/Linux/macOS

## 📦 Installation

### Step 1: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 2: Verify Installation

```bash
python -c "import pyspark; from delta import configure_spark_with_delta_pip; print('✅ Installation successful!')"
```

## 🚀 Running the Lab

### Option 1: Run Complete Lab

Execute all activities in sequence:

```bash
python delta_lake_project.py
```

### Option 2: Run Individual Activities

You can also import and run specific activities:

```python
from delta_lake_project import DeltaLakeReliabilityLab

# Initialize
lab = DeltaLakeReliabilityLab(base_path="./delta_lake_data")

# Setup data
lab.setup_sample_data()

# Run specific activity
lab.activity_1_atomic_delete()
lab.activity_2_atomic_insert()
lab.activity_3_version_history()
lab.activity_4_rollback_recovery()
lab.bonus_advanced_analytics()

# Cleanup
lab.cleanup()
```

## 🖥️ Lab Activities

### Activity 1: Atomic DELETE Operations (5-7 minutes)

**Objective**: Execute conditional DELETE operations with ACID guarantees

**Tasks**:
- Delete all cancelled orders atomically
- Delete low-value orders (< $50)
- Conditional delete based on multiple criteria

**Key Learning**: Delta Lake ensures all-or-nothing deletions, preventing partial updates

### Activity 2: Atomic INSERT Operations (5-7 minutes)

**Objective**: Perform atomic batch inserts with schema enforcement

**Tasks**:
- Insert new batch of orders atomically
- Insert with data validation
- Verify transaction isolation

**Key Learning**: Delta Lake maintains data consistency during concurrent inserts

### Activity 3: Version History & Time Travel (5-7 minutes)

**Objective**: Query historical table versions for audit and compliance

**Tasks**:
- View complete transaction history
- Query specific versions using time travel
- Compare versions to audit changes
- Analyze operation metrics

**Key Learning**: Delta Lake maintains complete transaction history for compliance

### Activity 4: Rollback & Recovery (5-7 minutes)

**Objective**: Implement disaster recovery using version rollback

**Tasks**:
- Simulate accidental data deletion
- Restore to previous version
- Verify data recovery

**Key Learning**: Delta Lake enables point-in-time recovery for disaster scenarios

### Bonus: Advanced Analytics

**Objective**: Perform complex analytics on Delta tables

**Tasks**:
- Revenue analysis by product category
- Customer lifetime value analysis
- Order status distribution
- Cross-table joins and aggregations

## 📊 Project Structure

```
Data_lake/
├── delta_lake_project.py      # Main lab implementation
├── requirements.txt            # Python dependencies
├── README.md                   # This file
├── instruction.md              # Lab instructions
├── solution.py                 # Reference solution
├── starter.py                  # Starter code template
└── delta_lake_data/            # Delta Lake tables (created at runtime)
    ├── customer_orders/
    ├── customer_profiles/
    └── audit_logs/
```

## 🔑 Key Features Demonstrated

### ACID Transactions
- **Atomicity**: All-or-nothing operations
- **Consistency**: Schema enforcement and validation
- **Isolation**: Concurrent operation support
- **Durability**: Persistent transaction log

### Time Travel
- Query any historical version
- Audit trail for compliance
- Point-in-time recovery
- Version comparison

### Data Reliability
- Atomic DELETE with WHERE clauses
- Atomic INSERT operations
- Transaction isolation
- Schema evolution support

## 📝 Sample Output

```
╔══════════════════════════════════════════════════════════════════╗
║                                                                  ║
║        DELTA LAKE RELIABILITY LAB                                ║
║        E-commerce Customer Analytics Pipeline                    ║
║                                                                  ║
║        Enterprise-Grade Data Reliability Features                ║
║                                                                  ║
╚══════════════════════════════════════════════════════════════════╝

✅ Delta Lake environment initialized successfully
📂 Base path: ./delta_lake_data

======================================================================
📊 SETTING UP SAMPLE DATA
======================================================================

📦 Creating customer_orders table...
   ✓ Created 15 customer orders
   ✓ Location: ./delta_lake_data/customer_orders

👥 Creating customer_profiles table...
   ✓ Created 10 customer profiles
   ✓ Location: ./delta_lake_data/customer_profiles

📋 Creating audit_logs table...
   ✓ Created 5 audit log entries
   ✓ Location: ./delta_lake_data/audit_logs

✅ All sample data created successfully!
```

## 🔧 Troubleshooting

### Issue: Java not found
**Solution**: Install Java 8 or 11
```bash
# Windows (using Chocolatey)
choco install openjdk11

# Linux
sudo apt-get install openjdk-11-jdk

# macOS
brew install openjdk@11
```

### Issue: Memory errors
**Solution**: Increase Spark memory allocation
```python
builder = SparkSession.builder \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.memory", "4g")
```

### Issue: Permission errors on Windows
**Solution**: Run as administrator or adjust folder permissions

## 📚 Additional Resources

- [Delta Lake Documentation](https://docs.delta.io/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [PySpark API Reference](https://spark.apache.org/docs/latest/api/python/)

## 🎓 Learning Path

1. **Beginner**: Run the complete lab and observe outputs
2. **Intermediate**: Modify queries and explore different scenarios
3. **Advanced**: Implement additional features like MERGE operations, CDC, and optimization

## 💡 Best Practices Demonstrated

- ✅ Use Delta Lake for production data lakes
- ✅ Implement atomic operations for data integrity
- ✅ Maintain version history for audit compliance
- ✅ Use time travel for disaster recovery
- ✅ Apply schema enforcement for data quality
- ✅ Monitor transaction metrics for performance

## 🤝 Contributing

This is a lab project for learning purposes. Feel free to:
- Add more activities
- Enhance analytics examples
- Improve documentation
- Share your learnings

## 📄 License

This project is for educational purposes.

## 🎉 Completion Checklist

- [ ] Successfully installed all dependencies
- [ ] Ran complete lab without errors
- [ ] Understood atomic DELETE operations
- [ ] Understood atomic INSERT operations
- [ ] Explored version history and time travel
- [ ] Performed rollback and recovery
- [ ] Completed bonus analytics
- [ ] Experimented with custom queries

---

**Time Estimate**: 15-20 minutes for complete lab

**Difficulty**: Intermediate

**Prerequisites**: Basic Python and SQL knowledge

Happy Learning! 🚀
