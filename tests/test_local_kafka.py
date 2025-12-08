# test/test_local_kafka.py
from kafka import KafkaProducer, KafkaConsumer
import json
import time
import threading

def test_kafka_local():
    """Test Kafka connectivity without Docker"""
    
    print("Testing local Kafka connection...")
    
    # First, let's check if we can even connect
    try:
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Send a test message
        test_message = {
            'test': True,
            'timestamp': time.time(),
            'message': 'Hello Kafka!'
        }
        
        producer.send('test_topic', test_message)
        producer.flush()
        print("✓ Message sent successfully")
        
        # Try to consume it
        consumer = KafkaConsumer(
            'test_topic',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        print("Waiting for message... (Ctrl+C to cancel)")
        for message in consumer:
            print(f"✓ Message received: {message.value}")
            break
            
    except Exception as e:
        print(f"✗ Error: {e}")
        print("\nMake sure Kafka is running:")
        print("1. Start Docker: docker-compose -f docker/docker-compose.yml up -d")
        print("2. Wait 30 seconds for services to start")
        print("3. Try again")

def mock_binance_producer():
    """Mock producer for testing without real Binance connection"""
    from kafka import KafkaProducer
    import json
    import random
    import time
    
    symbols = ['BTCUSDT', 'ETHUSDT']
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    print("Starting mock Binance producer...")
    while True:
        for symbol in symbols:
            mock_trade = {
                'symbol': symbol,
                'price': round(random.uniform(30000, 50000), 2),
                'quantity': round(random.uniform(0.1, 5.0), 4),
                'timestamp': int(time.time() * 1000),
                'event_type': 'trade',
                'is_buyer_maker': random.choice([True, False])
            }
            
            producer.send('trades_raw', mock_trade)
            print(f"Sent mock trade: {symbol} @ {mock_trade['price']}")
            time.sleep(1)  # Send every second

def mock_twitter_producer():
    """Mock producer for testing without Twitter API"""
    from kafka import KafkaProducer
    import json
    import random
    import time
    
    symbols = ['BTC', 'ETH']
    sentiments = ['bullish', 'bearish', 'neutral']
    
    tweets = [
        "Bitcoin is going to the moon! 🚀 #BTC",
        "Ethereum looking strong today #ETH",
        "Market correction incoming, be careful #crypto",
        "Just bought more Bitcoin, feeling bullish #BTC",
        "ETH 2.0 will change everything #Ethereum"
    ]
    
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    print("Starting mock Twitter producer...")
    while True:
        mock_tweet = {
            'id': str(int(time.time() * 1000)),
            'text': random.choice(tweets),
            'created_at': time.strftime('%Y-%m-%d %H:%M:%S'),
            'author_id': f'user_{random.randint(1000, 9999)}',
            'symbols': [random.choice(symbols)],
            'lang': 'en',
            'retweet_count': random.randint(0, 50),
            'like_count': random.randint(0, 100)
        }
        
        producer.send('tweets_raw', mock_tweet)
        print(f"Sent mock tweet: {mock_tweet['text'][:50]}...")
        time.sleep(2)  # Send every 2 seconds

if __name__ == "__main__":
    print("Choose test option:")
    print("1. Test Kafka connection")
    print("2. Start mock Binance producer")
    print("3. Start mock Twitter producer")
    
    choice = input("Enter choice (1-3): ")
    
    if choice == '1':
        test_kafka_local()
    elif choice == '2':
        mock_binance_producer()
    elif choice == '3':
        mock_twitter_producer()