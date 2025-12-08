from binance.websocket.spot.websocket_client import SpotWebsocketClient
import json
import logging
from kafka import KafkaProducer
from utils.config_loader import config_loader
from utils.kafka_utils import KafkaUtils

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

class BinanceProducer:
    def __init__(self):
        self.config = config_loader.load_kafka_config()
        kafka_config = self.config['kafka']
        
        # Create topics first
        kafka_utils = KafkaUtils(kafka_config['bootstrap_servers'])
        kafka_utils.create_topics([kafka_config['topics']['trades_raw']])
        kafka_utils.close()
        
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_config['bootstrap_servers'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            batch_size=16384,
            linger_ms=10
        )
        
        self.symbols = self.config['producers']['binance']['symbols']
        self.ws_client = SpotWebsocketClient()
        
    def trade_message_handler(self, message):
        """Process real-time trade data"""
        try:
            if 'e' in message and message['e'] == 'trade':
                processed_trade = {
                    'symbol': message['s'],
                    'price': float(message['p']),
                    'quantity': float(message['q']),
                    'timestamp': message['T'],
                    'event_type': 'trade',
                    'is_buyer_maker': message['m'],
                    'trade_time': message['T']
                }
                
                self.producer.send(
                    self.config['kafka']['topics']['trades_raw'], 
                    processed_trade
                )
                logging.debug(f"Sent trade: {processed_trade['symbol']} @ {processed_trade['price']}")
                
        except Exception as e:
            logging.error(f"Error processing trade: {e}")
    
    def start_streaming(self):
        logging.info(f"Starting Binance WebSocket for symbols: {self.symbols}")
        for symbol in self.symbols:
            self.ws_client.trade(
                symbol=symbol.lower(),
                id=1,
                callback=self.trade_message_handler
            )
        
        # Keep the connection alive
        try:
            while True:
                pass
        except KeyboardInterrupt:
            logging.info("Stopping Binance producer...")
            self.ws_client.stop()
            self.producer.close()

if __name__ == "__main__":
    producer = BinanceProducer()
    producer.start_streaming()