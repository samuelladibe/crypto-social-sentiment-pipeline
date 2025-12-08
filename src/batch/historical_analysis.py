from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd

class HistoricalAnalyzer:
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName("CryptoHistoricalAnalysis") \
            .config("spark.sql.adaptive.enabled", "true") \
            .getOrCreate()
    
    def analyze_correlations(self, data_path):
        """Analyze correlation between price changes and sentiment"""
        df = self.spark.read.parquet(data_path)
        
        # Calculate correlations
        correlations = df.groupBy("symbol").agg(
            corr("price_change", "sentiment_score").alias("price_sentiment_corr"),
            corr("price_change", "tweet_count").alias("price_volume_corr"),
            avg("price_change").alias("avg_price_change"),
            avg("sentiment_score").alias("avg_sentiment"),
            count("*").alias("data_points")
        )
        
        correlations.show()
        
        # Convert to Pandas for visualization
        pd_df = correlations.toPandas()
        
        # Create visualization
        plt.figure(figsize=(12, 8))
        
        plt.subplot(2, 2, 1)
        sns.barplot(data=pd_df, x='symbol', y='price_sentiment_corr')
        plt.title('Price-Sentiment Correlation by Symbol')
        plt.xticks(rotation=45)
        
        plt.subplot(2, 2, 2)
        sns.scatterplot(data=pd_df, x='avg_sentiment', y='avg_price_change', hue='symbol', s=100)
        plt.title('Avg Sentiment vs Avg Price Change')
        
        plt.tight_layout()
        plt.savefig('correlation_analysis.png')
        plt.show()
        
        return correlations
    
    def detect_anomalies(self, df):
        """Detect anomalous price movements"""
        from pyspark.sql.window import Window
        
        window_spec = Window.partitionBy("symbol").orderBy("timestamp")
        
        anomalies = df.withColumn("price_zscore", 
            (col("price_change") - mean("price_change").over(window_spec)) / 
            stddev("price_change").over(window_spec)
        ).filter(abs(col("price_zscore")) > 2.0)
        
        return anomalies
    
    def generate_report(self, data_path):
        """Generate comprehensive analysis report"""
        df = self.spark.read.parquet(data_path)
        
        print("=== CRYPTO SOCIAL SENTIMENT ANALYSIS REPORT ===")
        print("\n1. Summary Statistics:")
        df.select("symbol", "price_change", "sentiment_score", "tweet_count").describe().show()
        
        print("\n2. Top Correlated Events:")
        high_correlation = df.filter(col("alert_type") == "HIGH_CORRELATION_ALERT")
        high_correlation.groupBy("symbol").count().orderBy(desc("count")).show()
        
        print("\n3. Most Volatile Symbols:")
        volatility = df.groupBy("symbol").agg(
            stddev("price_change").alias("price_volatility"),
            avg("tweet_count").alias("avg_tweet_volume")
        ).orderBy(desc("price_volatility"))
        volatility.show()
        
        return df

if __name__ == "__main__":
    analyzer = HistoricalAnalyzer()
    # Analyze data from your storage path
    analyzer.generate_report("/path/to/your/processed/data")