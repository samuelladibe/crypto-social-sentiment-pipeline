# Real-Time Crypto Social Sentiment Pipeline

A real-time data processing pipeline that correlates cryptocurrency price movements with social media sentiment using Apache Spark, Kafka, and WebSocket feeds.

## Features

- **Real-time Data Ingestion**: Live crypto trades from Binance WebSocket + Twitter social data
- **Stream Processing**: Real-time sentiment analysis and correlation detection
- **Alert System**: Automatic alerts for unusual price-sentiment correlations
- **Batch Analysis**: Historical backtesting and pattern recognition
- **Multi-source Integration**: Combines financial and social data streams

## Quick Start

### Prerequisites
- Python 3.8+
- Java 8+
- Docker
- Apache Spark

### Installation

1. **Clone and setup**
```bash
git clone https://github.com/your-username/crypto-social-sentiment-pipeline.git
cd crypto-social-sentiment-pipeline
./setup_environment.sh
```

2. **Start infrastructure**
```bash
docker-compose -f docker/docker-compose.yml up -d
```

3. **Run producers**
```bash
# Terminal 1 - Crypto trades
python src/producers/binance_producer.py

# Terminal 2 - Twitter stream (set your API keys first)
export TWITTER_BEARER_TOKEN="your_token"
python src/producers/twitter_producer.py
```

4. **Start Spark streaming**
```bash
spark-submit src/streaming/spark_streaming_app.py
```

5. **Monitor results**
- Kafka UI: http://localhost:8080
- Check console output for real-time alerts

## Configuration
Update ``config/kafka.yml`` and ``config/symbols.yml`` for your needs.

## Project Structure

![Project Architecture: Real-time data flows from Binance WebSocket and Twitter/Reddit Stream through Kafka Producers into Apache Spark Streaming for sentiment analysis and correlation detection, then branches to Kafka Alerts for real-time dashboard visualization via Grafana, and Data Lake storage in Parquet/S3 for batch analysis using Spark SQL](./media/crypto%20social%20sentiment.png)

1. **Make the setup script executable:**
```bash
chmod +x setup_environment.sh
./setup_environment.sh
```

2. **Start the infrastructure:**
```bash
docker-compose -f docker/docker-compose.yml up -d
```

3. **Set your Twitter API credentials as environment variables:**
```bash
export TWITTER_BEARER_TOKEN="your_bearer_token_here"
# OR for v1.1 API:
export TWITTER_CONSUMER_KEY="your_consumer_key"
export TWITTER_CONSUMER_SECRET="your_consumer_secret"
export TWITTER_ACCESS_TOKEN="your_access_token"
export TWITTER_ACCESS_TOKEN_SECRET="your_access_token_secret"
```

4. **Start the producers and streaming app as shown above.**

The project is now complete and ready to run! You'll see real-time crypto trades flowing through Kafka, sentiment analysis on tweets, and correlation alerts being generated.