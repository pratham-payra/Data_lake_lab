"""
Delta Lake Setup Validation Script
===================================
Run this script to verify your environment is properly configured
"""

import sys


def check_python_version():
    """Check Python version"""
    print("🔍 Checking Python version...")
    version = sys.version_info
    if version.major == 3 and version.minor >= 8:
        print(f"   ✅ Python {version.major}.{version.minor}.{version.micro} (OK)")
        return True
    else:
        print(f"   ❌ Python {version.major}.{version.minor}.{version.micro} (Need 3.8+)")
        return False


def check_dependencies():
    """Check required packages"""
    print("\n🔍 Checking dependencies...")
    
    packages = {
        'pyspark': 'PySpark',
        'delta': 'Delta Lake',
        'pandas': 'Pandas',
        'numpy': 'NumPy'
    }
    
    all_ok = True
    for package, name in packages.items():
        try:
            __import__(package)
            print(f"   ✅ {name} installed")
        except ImportError:
            print(f"   ❌ {name} NOT installed")
            all_ok = False
    
    return all_ok


def check_java():
    """Check Java installation"""
    print("\n🔍 Checking Java installation...")
    import subprocess
    
    try:
        result = subprocess.run(['java', '-version'], 
                              capture_output=True, 
                              text=True, 
                              timeout=5)
        if result.returncode == 0 or result.stderr:
            version_line = result.stderr.split('\n')[0] if result.stderr else "Unknown"
            print(f"   ✅ Java installed: {version_line}")
            return True
    except (subprocess.TimeoutExpired, FileNotFoundError):
        print("   ❌ Java NOT found")
        print("   💡 Install Java 8 or 11 for Spark to work")
        return False


def test_spark_session():
    """Test Spark session creation"""
    print("\n🔍 Testing Spark session...")
    
    try:
        from pyspark.sql import SparkSession
        from delta import configure_spark_with_delta_pip
        
        builder = SparkSession.builder \
            .appName("ValidationTest") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .master("local[1]")
        
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")
        
        # Test basic operation
        df = spark.createDataFrame([(1, "test")], ["id", "value"])
        count = df.count()
        
        spark.stop()
        
        print(f"   ✅ Spark session created successfully")
        print(f"   ✅ Basic DataFrame operation works (count={count})")
        return True
        
    except Exception as e:
        print(f"   ❌ Spark session failed: {str(e)}")
        return False


def main():
    """Run all validation checks"""
    print("""
    ╔══════════════════════════════════════════════════════════════════╗
    ║                                                                  ║
    ║        DELTA LAKE SETUP VALIDATION                               ║
    ║                                                                  ║
    ╚══════════════════════════════════════════════════════════════════╝
    """)
    
    results = []
    
    # Run checks
    results.append(("Python Version", check_python_version()))
    results.append(("Dependencies", check_dependencies()))
    results.append(("Java", check_java()))
    results.append(("Spark Session", test_spark_session()))
    
    # Summary
    print("\n" + "="*70)
    print("📊 VALIDATION SUMMARY")
    print("="*70)
    
    all_passed = True
    for check_name, passed in results:
        status = "✅ PASS" if passed else "❌ FAIL"
        print(f"   {status}: {check_name}")
        if not passed:
            all_passed = False
    
    print("\n" + "="*70)
    
    if all_passed:
        print("🎉 ALL CHECKS PASSED!")
        print("\n✅ Your environment is ready!")
        print("🚀 Run: python delta_lake_project.py")
    else:
        print("⚠️  SOME CHECKS FAILED")
        print("\n📝 Next steps:")
        print("   1. Install missing dependencies: pip install -r requirements.txt")
        print("   2. Install Java 8 or 11 if needed")
        print("   3. Run this script again to verify")
    
    print("\n")
    return all_passed


if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
