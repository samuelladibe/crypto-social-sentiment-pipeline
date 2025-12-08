from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import FloatType
from textblob import TextBlob
import re

class SentimentAnalyzer:
    def __init__(self):
        # Crypto-specific keywords that might affect sentiment
        self.positive_terms = ['bull', 'bullish', 'moon', 'rocket', 'buy', 'long', 'pump', 'breakout']
        self.negative_terms = ['bear', 'bearish', 'dump', 'sell', 'short', 'crash', 'correction']
    
    def clean_text(self, text):
        """Clean tweet text for sentiment analysis"""
        # Remove URLs, mentions, and special characters
        text = re.sub(r'http\S+', '', text)
        text = re.sub(r'@\w+', '', text)
        text = re.sub(r'#', '', text)
        text = re.sub(r'[^\w\s]', '', text)
        return text.strip().lower()
    
    def analyze_sentiment(self, text):
        """Analyze sentiment of text with crypto-specific adjustments"""
        if not text:
            return 0.0
        
        clean_text = self.clean_text(text)
        
        # Base sentiment from TextBlob
        blob = TextBlob(clean_text)
        base_sentiment = blob.sentiment.polarity
        
        # Crypto-specific adjustments
        crypto_boost = 0.0
        for term in self.positive_terms:
            if term in clean_text:
                crypto_boost += 0.1
                
        for term in self.negative_terms:
            if term in clean_text:
                crypto_boost -= 0.1
                
        # Combine base sentiment with crypto-specific signals
        final_sentiment = base_sentiment + crypto_boost
        return max(-1.0, min(1.0, final_sentiment))  # Clamp between -1 and 1
    
    @property
    def analyze_sentiment_udf(self):
        return udf(self.analyze_sentiment, FloatType())