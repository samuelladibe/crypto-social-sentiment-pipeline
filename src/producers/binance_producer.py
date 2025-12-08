import json
import logging
import time
from kafka import KafkaProducer
from src.utils.config_loader import config_loader
from src.utils.kafka_utils import KafkaUtils
from binance.client import Client

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class BinanceProducer:
    """Binance producer using REST polling of recent trades.

    Rationale: python-binance WebSocket helpers are no longer available
    or reliable in some environments. Polling the `get_recent_trades`
    endpoint is a robust fallback for development and testing.
    """

    def __init__(self, poll_interval=1.0):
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

        self.symbols = [s.upper() for s in self.config['producers']['binance']['symbols']]
        self.client = Client()  # public endpoints work without keys
        self.poll_interval = poll_interval

        # track last seen trade id per symbol to avoid duplicates
        self.last_trade_id = {symbol: None for symbol in self.symbols}

    def _process_and_send(self, trade, symbol):
        # trade keys may vary between client versions; be defensive
        trade_id = trade.get('id') or trade.get('a') or trade.get('tradeId')
        price = float(trade.get('price') or trade.get('p') or trade.get('price', 0))
        qty = float(trade.get('qty') or trade.get('q') or trade.get('quantity', 0))
        timestamp = trade.get('time') or trade.get('T') or trade.get('tradeTime')
        is_buyer_maker = trade.get('isBuyerMaker') if 'isBuyerMaker' in trade else trade.get('m')

        processed_trade = {
            'symbol': symbol,
            'trade_id': trade_id,
            'price': price,
            'quantity': qty,
            'timestamp': timestamp,
            'event_type': 'trade',
            'is_buyer_maker': is_buyer_maker,
        }

        try:
            self.producer.send(self.config['kafka']['topics']['trades_raw'], processed_trade)
            logger.debug(f"Sent trade {symbol} id={trade_id} price={price}")
        except Exception as e:
            logger.exception(f"Failed to send trade to Kafka: {e}")

    def poll_once(self, symbol):
        try:
            trades = self.client.get_recent_trades(symbol=symbol, limit=500)
            if not trades:
                return 0

            # trades are usually returned newest-first; normalize to oldest-first
            trades_sorted = sorted(trades, key=lambda t: t.get('id') or t.get('a') or 0)

            sent = 0
            last_id = self.last_trade_id.get(symbol)

            for trade in trades_sorted:
                trade_id = trade.get('id') or trade.get('a') or trade.get('tradeId')
                # if we haven't seen any trades yet, send only the newest one to kickstart
                if last_id is None:
                    # send the last (most recent) trade only, then set last_id
                    continue
                if trade_id is None:
                    continue
                if last_id is None or trade_id > last_id:
                    self._process_and_send(trade, symbol)
                    sent += 1
                    last_id = trade_id

            # if last_id was None (first run), set it to the most recent trade id
            if self.last_trade_id.get(symbol) is None:
                most_recent = trades_sorted[-1]
                self.last_trade_id[symbol] = most_recent.get('id') or most_recent.get('a')
                logger.info(f"Initialized last_trade_id for {symbol} -> {self.last_trade_id[symbol]}")
            else:
                self.last_trade_id[symbol] = last_id

            return sent

        except Exception as e:
            logger.exception(f"Error polling trades for {symbol}: {e}")
            return 0

    def start_streaming(self):
        logger.info(f"Starting Binance polling for symbols: {self.symbols}")
        try:
            while True:
                total_sent = 0
                for symbol in self.symbols:
                    sent = self.poll_once(symbol)
                    total_sent += sent
                    # small sleep between symbols to avoid rate limits
                    time.sleep(0.1)

                # flush periodically to ensure messages are delivered
                try:
                    self.producer.flush(timeout=5)
                except Exception:
                    logger.exception("Producer flush failed")

                if total_sent > 0:
                    logger.info(f"Sent {total_sent} trades to Kafka")

                time.sleep(self.poll_interval)

        except KeyboardInterrupt:
            logger.info("Stopping Binance producer...")
        finally:
            try:
                self.producer.flush()
                self.producer.close()
            except Exception:
                pass


if __name__ == "__main__":
    producer = BinanceProducer(poll_interval=1.0)
    producer.start_streaming()