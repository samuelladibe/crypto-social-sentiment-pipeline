#!/usr/bin/env python3
"""
Test script to verify Binance producer is sending data to Kafka
"""
import sys
import time
from kafka import KafkaConsumer
import json

def test_kafka_binance_data():
    """Consume from trades_raw topic to verify Binance data is flowing"""
    print("=" * 80)
    print("Testing Binance → Kafka Pipeline")
    print("=" * 80)
    
    try:
        # Connect to Kafka
        consumer = KafkaConsumer(
            'trades_raw',
            bootstrap_servers=['localhost:9092'],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            consumer_timeout_ms=15000  # Timeout after 15 seconds of no messages
        )
        
        print("✓ Connected to Kafka on localhost:9092")
        print("✓ Subscribed to 'trades_raw' topic")
        print("\nWaiting for Binance trade messages (15 second timeout)...\n")
        
        message_count = 0
        start_time = time.time()
        
        for message in consumer:
            message_count += 1
            trade_data = message.value
            
            # Pretty print first message with full details
            if message_count == 1:
                print(f"📊 First message received:")
                print(f"   Symbol: {trade_data.get('symbol')}")
                print(f"   Price: ${trade_data.get('price')}")
                print(f"   Quantity: {trade_data.get('quantity')}")
                print(f"   Timestamp: {trade_data.get('timestamp')}")
                print(f"   Is Buyer Maker: {trade_data.get('is_buyer_maker')}")
                print()
            
            # Print summary every 10 messages
            if message_count % 10 == 0:
                elapsed = time.time() - start_time
                print(f"✓ Received {message_count} messages in {elapsed:.1f}s")
                rate = message_count / elapsed
                print(f"   Rate: {rate:.1f} messages/second")
                print()
        
        elapsed = time.time() - start_time
        if message_count > 0:
            print(f"\n✓ Test completed successfully!")
            print(f"  Total messages received: {message_count}")
            print(f"  Duration: {elapsed:.1f} seconds")
            print(f"  Average rate: {message_count/elapsed:.1f} msg/s")
            consumer.close()
            return True
        else:
            print(f"\n✗ No messages received in {elapsed:.1f} seconds")
            consumer.close()
            return False
        
    except Exception as e:
        print(f"✗ Error: {e}")
        print(f"\nTroubleshooting:")
        print(f"  1. Check if Binance producer is running: 'python src/producers/binance_producer.py'")
        print(f"  2. Check if Kafka is running: 'docker ps | grep kafka'")
        print(f"  3. Check Kafka logs: 'docker logs kafka'")
        return False

if __name__ == "__main__":
    success = test_kafka_binance_data()
    sys.exit(0 if success else 1)
