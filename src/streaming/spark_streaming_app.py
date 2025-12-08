from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from sentiment_analyzer import SentimentAnalyzer

class CryptoSocialSentimentApp:
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName("CryptoSocialSentiment") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .getOrCreate()
            
        self.spark.sparkContext.setLogLevel("WARN")
        self.sentiment_analyzer = SentimentAnalyzer()
    
    def create_trades_schema(self):
        return StructType([
            StructField("symbol", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("quantity", DoubleType(), True),
            StructField("timestamp", LongType(), True),
            StructField("event_type", StringType(), True),
            StructField("is_buyer_maker", BooleanType(), True)
        ])
    
    def create_tweets_schema(self):
        return StructType([
            StructField("id", StringType(), True),
            StructField("text", StringType(), True),
            StructField("created_at", StringType(), True),
            StructField("author_id", StringType(), True),
            StructField("symbols", ArrayType(StringType()), True),
            StructField("lang", StringType(), True),
            StructField("retweet_count", IntegerType(), True),
            StructField("like_count", IntegerType(), True)
        ])
    
    def start_streaming(self):
        # Read trades stream
        trades_df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "trades_raw") \
            .option("startingOffsets", "latest") \
            .load() \
            .select(
                from_json(col("value").cast("string"), self.create_trades_schema()).alias("data")
            ) \
            .select("data.*") \
            .withColumn("timestamp", col("timestamp").cast("timestamp")) \
            .withWatermark("timestamp", "1 minute")
        
        # Read tweets stream  
        tweets_df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "tweets_raw") \
            .option("startingOffsets", "latest") \
            .load() \
            .select(
                from_json(col("value").cast("string"), self.create_tweets_schema()).alias("data")
            ) \
            .select("data.*") \
            .withColumn("timestamp", current_timestamp()) \
            .withColumn("sentiment", self.sentiment_analyzer.analyze_sentiment_udf(col("text"))) \
            .withWatermark("timestamp", "2 minutes")
        
        # Process trades: Calculate moving averages and price changes
        trades_processed = trades_df \
            .groupBy(
                window(col("timestamp"), "5 minutes", "1 minute"),
                col("symbol")
            ) \
            .agg(
                avg("price").alias("avg_price"),
                last("price").alias("last_price"),
                sum("quantity").alias("total_volume"),
                count("*").alias("trade_count")
            ) \
            .withColumn("price_change", 
                       (col("last_price") - lag("last_price").over(
                           Window.partitionBy("symbol").orderBy("window"))) / 
                       lag("last_price").over(Window.partitionBy("symbol").orderBy("window")) * 100)
        
        # Process tweets: Aggregate sentiment by symbol and time window
        tweets_exploded = tweets_df \
            .select(
                col("timestamp"),
                col("sentiment"),
                explode(col("symbols")).alias("symbol")
            )
        
        tweets_processed = tweets_exploded \
            .groupBy(
                window(col("timestamp"), "5 minutes", "1 minute"),
                col("symbol")
            ) \
            .agg(
                avg("sentiment").alias("avg_sentiment"),
                count("*").alias("tweet_count"),
                sum(when(col("sentiment") > 0.1, 1).otherwise(0)).alias("positive_tweets"),
                sum(when(col("sentiment") < -0.1, 1).otherwise(0)).alias("negative_tweets")
            ) \
            .withColumn("sentiment_score", 
                       (col("positive_tweets") - col("negative_tweets")) / col("tweet_count"))
        
        # Join trades and sentiment data
        joined_stream = trades_processed.alias("trades") \
            .join(
                tweets_processed.alias("tweets"),
                expr("""
                    trades.symbol = tweets.symbol AND
                    trades.window = tweets.window
                """)
            ) \
            .select(
                col("trades.window").alias("time_window"),
                col("trades.symbol"),
                col("trades.avg_price"),
                col("trades.last_price"),
                col("trades.price_change"),
                col("trades.total_volume"),
                col("tweets.avg_sentiment"),
                col("tweets.sentiment_score"),
                col("tweets.tweet_count"),
                when(
                    (abs(col("price_change")) > 2.0) & (abs(col("sentiment_score")) > 0.3),
                    "HIGH_CORRELATION_ALERT"
                ).otherwise("NORMAL").alias("alert_type")
            )
        
        # Write results to Kafka alerts topic
        query = joined_stream \
            .select(
                to_json(struct("*")).alias("value")
            ) \
            .writeStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("topic", "price_alerts") \
            .option("checkpointLocation", "/tmp/checkpoints/crypto_sentiment") \
            .outputMode("update") \
            .start()
        
        # Also write to console for debugging
        console_query = joined_stream \
            .writeStream \
            .outputMode("update") \
            .format("console") \
            .option("truncate", "false") \
            .start()
        
        query.awaitTermination()

if __name__ == "__main__":
    app = CryptoSocialSentimentApp()
    app.start_streaming()