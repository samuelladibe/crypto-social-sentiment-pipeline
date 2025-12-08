# test_imports.py
import sys

def test_imports():
    modules = [
        'kafka',
        'binance',
        'tweepy',
        'textblob',
        'pyspark',
        'pandas',
        'yaml'
    ]
    
    for module in modules:
        try:
            __import__(module)
            print(f"✓ {module} imported successfully")
        except ImportError as e:
            print(f"✗ {module} failed: {e}")

if __name__ == "__main__":
    test_imports()
    print(f"\nPython version: {sys.version}")