# How to Run - Delta Lake Reliability Lab

## 🎯 Three Ways to Run This Lab

### Option 1: Complete Automated Lab (Recommended for First Time)

**Time**: 5 minutes | **Difficulty**: Beginner

```bash
# Step 1: Install dependencies
pip install -r requirements.txt

# Step 2: Validate your setup
python validate_setup.py

# Step 3: Run the complete lab
python delta_lake_project.py
```

**What happens:**
- ✅ Creates sample datasets automatically
- ✅ Runs all 4 activities sequentially
- ✅ Shows detailed output for each step
- ✅ Includes bonus analytics
- ✅ Cleans up resources

**Expected Output:**
```
🚀 DELTA LAKE RELIABILITY LAB - COMPLETE WORKFLOW
======================================================================
📊 SETTING UP SAMPLE DATA
   ✓ Created 15 customer orders
   ✓ Created 10 customer profiles
   ✓ Created 5 audit log entries

🎯 ACTIVITY 1: ATOMIC DELETE OPERATIONS
   ✓ Deleted 3 cancelled orders
   ✓ Deleted 1 low-value order
   ...

🎉 LAB COMPLETED SUCCESSFULLY!
```

---

### Option 2: Interactive Python Session

**Time**: 10 minutes | **Difficulty**: Intermediate

```python
# Start Python
python

# Import the lab
from delta_lake_project import DeltaLakeReliabilityLab

# Initialize
lab = DeltaLakeReliabilityLab(base_path="./delta_lake_data")

# Setup data
lab.setup_sample_data()

# Run activities one by one
lab.activity_1_atomic_delete()
lab.activity_2_atomic_insert()
lab.activity_3_version_history()
lab.activity_4_rollback_recovery()
lab.bonus_advanced_analytics()

# Cleanup
lab.cleanup()
```

**Benefits:**
- 🎯 Run activities at your own pace
- 🎯 Inspect data between activities
- 🎯 Experiment with custom queries
- 🎯 Debug and learn interactively

---

### Option 3: Complete the Starter Template

**Time**: 20 minutes | **Difficulty**: Intermediate to Advanced

```bash
# Open the starter template
code starter_template.py  # or your preferred editor

# Complete the TODO sections
# Refer to delta_lake_project.py for hints

# Run your implementation
python starter_template.py
```

**Learning Path:**
1. Read each TODO comment
2. Implement the required functionality
3. Test your implementation
4. Compare with delta_lake_project.py
5. Iterate and improve

---

## 🔍 Before You Start

### System Requirements

- ✅ Python 3.8 or higher
- ✅ 4GB RAM minimum (8GB recommended)
- ✅ 500MB free disk space
- ✅ Java 8 or 11 (for Spark)
- ✅ Internet connection (for pip install)

### Quick Environment Check

```bash
# Check Python version
python --version

# Check Java version
java -version

# Check pip
pip --version
```

---

## 📦 Installation Steps

### Windows

```powershell
# Install dependencies
pip install -r requirements.txt

# If Java is missing
choco install openjdk11
# OR download from: https://adoptium.net/
```

### macOS

```bash
# Install dependencies
pip install -r requirements.txt

# If Java is missing
brew install openjdk@11
```

### Linux

```bash
# Install dependencies
pip install -r requirements.txt

# If Java is missing (Ubuntu/Debian)
sudo apt-get update
sudo apt-get install openjdk-11-jdk

# If Java is missing (CentOS/RHEL)
sudo yum install java-11-openjdk
```

---

## 🎓 Learning Sequence

### For Complete Beginners

1. **Read** QUICKSTART.md (5 min)
2. **Install** dependencies (2 min)
3. **Validate** setup (2 min)
4. **Run** complete lab (5 min)
5. **Review** output and understand concepts (10 min)

### For Intermediate Learners

1. **Read** README.md (10 min)
2. **Install** and validate (5 min)
3. **Run** complete lab (5 min)
4. **Study** delta_lake_project.py code (15 min)
5. **Experiment** with modifications (20 min)

### For Advanced Learners

1. **Skim** documentation (5 min)
2. **Setup** environment (5 min)
3. **Complete** starter_template.py (20 min)
4. **Add** custom features (30 min)
5. **Optimize** and enhance (30 min)

---

## 🐛 Troubleshooting

### Issue: "No module named 'pyspark'"

```bash
pip install pyspark delta-spark
```

### Issue: "Java not found"

**Windows:**
```powershell
choco install openjdk11
# OR download from https://adoptium.net/
```

**macOS:**
```bash
brew install openjdk@11
```

**Linux:**
```bash
sudo apt-get install openjdk-11-jdk
```

### Issue: "Permission denied"

**Windows:** Run PowerShell as Administrator

**macOS/Linux:**
```bash
sudo pip install -r requirements.txt
# OR use virtual environment (recommended)
python -m venv venv
source venv/bin/activate  # Linux/macOS
venv\Scripts\activate     # Windows
pip install -r requirements.txt
```

### Issue: "Memory errors"

Reduce Spark memory usage in the code:
```python
.config("spark.driver.memory", "2g")
.config("spark.executor.memory", "2g")
```

### Issue: "Port already in use"

Spark UI port conflict. Change port:
```python
.config("spark.ui.port", "4041")
```

---

## 📊 Expected Results

### Activity 1: Atomic DELETE
- Initial orders: 15
- After deleting cancelled: 12
- After deleting low-value: 11
- After conditional delete: 10

### Activity 2: Atomic INSERT
- New orders inserted: 5
- Validated orders inserted: 2
- Total new orders: 7

### Activity 3: Version History
- Total versions: 6+
- Operations tracked: WRITE, DELETE, INSERT
- Audit trail: Complete

### Activity 4: Rollback
- Simulated deletion: Success
- Restoration: Success
- Data integrity: Verified

---

## 🎯 Success Checklist

After running the lab, you should be able to:

- [ ] Explain what Delta Lake is
- [ ] Describe ACID properties
- [ ] Execute atomic DELETE operations
- [ ] Execute atomic INSERT operations
- [ ] Query version history
- [ ] Perform time travel queries
- [ ] Restore previous versions
- [ ] Understand transaction isolation
- [ ] Implement audit trails
- [ ] Apply concepts to real projects

---

## 🚀 Quick Commands Reference

```bash
# Validate setup
python validate_setup.py

# Run complete lab
python delta_lake_project.py

# Run starter template
python starter_template.py

# Interactive Python
python
>>> from delta_lake_project import DeltaLakeReliabilityLab
>>> lab = DeltaLakeReliabilityLab()
>>> lab.setup_sample_data()
>>> lab.activity_1_atomic_delete()
```

---

## 📚 File Reference

| File | Purpose | When to Use |
|------|---------|-------------|
| `validate_setup.py` | Check environment | Before starting |
| `delta_lake_project.py` | Complete implementation | Learn by running |
| `starter_template.py` | Exercise template | Learn by doing |
| `QUICKSTART.md` | Fast start guide | Quick reference |
| `README.md` | Full documentation | Detailed learning |
| `PROJECT_SUMMARY.md` | Project overview | Understanding scope |

---

## ⏱️ Time Estimates

| Task | Time |
|------|------|
| Installation | 2-5 minutes |
| Validation | 1-2 minutes |
| Running complete lab | 3-5 minutes |
| Understanding output | 5-10 minutes |
| Code review | 10-20 minutes |
| Completing starter template | 20-30 minutes |
| **Total (beginner)** | **20-30 minutes** |
| **Total (advanced)** | **40-60 minutes** |

---

## 💡 Pro Tips

1. **Always validate first**: Run `validate_setup.py` before starting
2. **Read the output**: Each activity explains what it's doing
3. **Check version history**: Use `delta_table.history()` frequently
4. **Experiment safely**: Delta Lake's time travel lets you undo mistakes
5. **Monitor resources**: Watch memory usage on large datasets

---

## 🎉 Ready to Start?

Choose your path:

**Beginner?** → Run `python delta_lake_project.py`

**Intermediate?** → Study code then run interactively

**Advanced?** → Complete `starter_template.py`

---

**Questions?** Check README.md or QUICKSTART.md

**Issues?** Run `validate_setup.py` first

**Have fun learning Delta Lake!** 🚀
