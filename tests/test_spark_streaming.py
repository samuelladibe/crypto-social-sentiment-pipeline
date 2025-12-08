# test/test_spark_streaming.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import time

def test_spark_basic():
    """Test basic Spark functionality"""
    print("Testing Spark installation...")
    
    try:
        spark = SparkSession.builder \
            .appName("TestApp") \
            .master("local[*]") \
            .config("spark.sql.shuffle.partitions", "2") \
            .config("spark.ui.enabled", "false") \
            .getOrCreate()
        
        print("✓ Spark session created successfully")
        
        # Test DataFrame creation
        data = [("BTC", 45000.50), ("ETH", 3000.75), ("SOL", 95.20)]
        df = spark.createDataFrame(data, ["symbol", "price"])
        
        print("✓ DataFrame created")
        df.show()
        
        # Test basic operations
        result = df.agg(avg("price").alias("avg_price"))
        print("✓ Aggregation test:")
        result.show()
        
        spark.stop()
        print("✓ All Spark tests passed!")
        
    except Exception as e:
        print(f"✗ Spark test failed: {e}")
        print("\nMake sure:")
        print("1. Java is installed (java -version)")
        print("2. JAVA_HOME is set correctly")
        print("3. You have enough memory available")

def test_spark_kafka():
    """Test Spark-Kafka integration"""
    print("Testing Spark-Kafka integration...")
    
    try:
        spark = SparkSession.builder \
            .appName("KafkaTest") \
            .master("local[*]") \
            .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
            .getOrCreate()
        
        # Read from Kafka (if available)
        df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "test_topic") \
            .option("startingOffsets", "earliest") \
            .load()
        
        print("✓ Kafka source created")
        
        # Simple transformation
        query = df.selectExpr("CAST(value AS STRING)") \
            .writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", "false") \
            .start()
        
        print("✓ Streaming query started")
        print("Waiting for data... (will timeout after 10 seconds)")
        
        query.awaitTermination(10)
        query.stop()
        
        print("✓ Spark-Kafka test completed")
        
    except Exception as e:
        print(f"✗ Spark-Kafka test failed: {e}")
        print("\nNote: This test requires Kafka to be running")

if __name__ == "__main__":
    print("Choose Spark test:")
    print("1. Basic Spark functionality")
    print("2. Spark-Kafka integration (requires Kafka)")
    
    choice = input("Enter choice (1-2): ")
    
    if choice == '1':
        test_spark_basic()
    elif choice == '2':
        test_spark_kafka()