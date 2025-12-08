#!/bin/bash

echo "Setting up Crypto Social Sentiment Pipeline Environment..."

# Create necessary directories
mkdir -p data/raw/trades
mkdir -p data/raw/tweets
mkdir -p data/processed
mkdir -p logs
mkdir -p checkpoints

# Install Python dependencies
echo "Installing Python dependencies..."
pip install -r requirements.txt

# Download NLTK data for TextBlob
python -c "import nltk; nltk.download('punkt'); nltk.download('vader_lexicon')"

# Make scripts executable
chmod +x src/producers/*.py
chmod +x src/streaming/*.py

echo "Environment setup complete!"
echo ""
echo "Next steps:"
echo "1. Start Kafka: docker-compose -f docker/docker-compose.yml up -d"
echo "2. Run setup: ./setup_environment.sh"
echo "3. Start Binance producer: python src/producers/binance_producer.py"
echo "4. Start Spark streaming: spark-submit src/streaming/spark_streaming_app.py"