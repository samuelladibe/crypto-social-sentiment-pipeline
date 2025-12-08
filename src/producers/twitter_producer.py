import tweepy
import json
import re
from kafka import KafkaProducer

class TwitterProducer:
    def __init__(self, kafka_brokers, bearer_token, track_terms=['BTC', 'Bitcoin', 'ETH', 'Ethereum', 'SOL', 'Solana']):
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_brokers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        self.track_terms = track_terms
        self.client = tweepy.StreamingClient(bearer_token)
        
        # Add rules to track crypto terms
        current_rules = self.client.get_rules().data
        if current_rules:
            self.client.delete_rules([rule.id for rule in current_rules])
        
        self.client.add_rules(tweepy.StreamRule(" OR ".join(track_terms)))
    
    def on_tweet(self, tweet):
        """Process incoming tweets"""
        tweet_data = {
            'id': tweet.id,
            'text': tweet.text,
            'created_at': tweet.created_at.isoformat() if tweet.created_at else None,
            'author_id': tweet.author_id,
            'symbols': self.extract_symbols(tweet.text),
            'lang': tweet.lang,
            'retweet_count': tweet.public_metrics['retweet_count'],
            'like_count': tweet.public_metrics['like_count']
        }
        
        self.producer.send('tweets_raw', tweet_data)
        print(f"Sent tweet: {tweet.text[:50]}...")
    
    def extract_symbols(self, text):
        """Extract crypto symbols from tweet text"""
        symbol_patterns = {
            'BTC': r'\b(BTC|bitcoin|Bitcoin)\b',
            'ETH': r'\b(ETH|ethereum|Ethereum)\b', 
            'SOL': r'\b(SOL|solana|Solana)\b'
        }
        
        detected_symbols = []
        for symbol, pattern in symbol_patterns.items():
            if re.search(pattern, text, re.IGNORECASE):
                detected_symbols.append(symbol)
                
        return detected_symbols
    
    def start_streaming(self):
        self.client.on_tweet = self.on_tweet
        self.client.filter(
            tweet_fields=["created_at", "author_id", "public_metrics", "lang"]
        )

# For Twitter API v1 (if you have those credentials)
class TwitterProducerV1:
    def __init__(self, kafka_brokers, consumer_key, consumer_secret, access_token, access_token_secret):
        auth = tweepy.OAuthHandler(consumer_key, consumer_secret)
        auth.set_access_token(access_token, access_token_secret)
        
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_brokers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        self.stream = tweepy.Stream(
            auth=auth,
            listener=TweetListener(self.producer)
        )
    
    def start_streaming(self, track=['bitcoin', 'ethereum', 'crypto']):
        self.stream.filter(track=track, is_async=True)

class TweetListener(tweepy.Stream):
    def on_status(self, status):
        tweet_data = {
            'id': status.id,
            'text': status.text,
            'created_at': status.created_at.isoformat(),
            'user': status.user.screen_name,
            'retweet_count': status.retweet_count,
            'favorite_count': status.favorite_count
        }
        self.producer.send('tweets_raw', tweet_data)