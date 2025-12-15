import asyncio
import json
import os
import random
import time
import logging
from confluent_kafka import Producer

# SETUP LOGGING
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# CONFIGURATION
KAFKA_BROKER = os.getenv("KAFKA_BROKER_URL", "kafka:9092")

# Mock Tickers
TICKERS = ["NVDA", "TSLA", "SPY", "AAPL", "AMD"]

# Initial Prices (State for random walk)
prices = {
    "NVDA": 140.00,
    "TSLA": 250.00,
    "SPY": 590.00,
    "AAPL": 230.00,
    "AMD": 170.00
}

# KAFKA PRODUCER SETUP
def get_kafka_producer():
    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'client.id': 'mock-market-data'
    }
    return Producer(conf)

def generate_mock_trade(symbol):
    """
    Generates a realistic-looking trade packet.
    Occasionally triggers a 'momentum spike' for testing.
    """
    current_price = prices[symbol]
    
    # 90% chance of small move, 10% chance of volatility
    volatility = 0.05 if random.random() > 0.9 else 0.005
    change = current_price * volatility * (random.random() - 0.5)
    
    # Update state
    new_price = round(current_price + change, 2)
    prices[symbol] = new_price
    
    # Random volume (sometimes huge to simulate a breakout)
    volume = random.randint(100, 5000)
    if random.random() > 0.95: 
        volume *= 10 # Massive volume spike
        
    # The standard Alpaca Trade format
    trade = {
        "T": "t",
        "S": symbol,
        "p": new_price,
        "s": volume,
        "t": os.getenv("TZ", "UTC"), # Timestamp
        "c": ["@", "I"] # Conditions (Regular trade)
    }
    return trade

async def run_mock_market():
    logger.info(f"Connecting to Kafka at {KAFKA_BROKER}...")
    
    # Retry logic for Kafka connection (Containers take time to start)
    producer = None
    while not producer:
        try:
            producer = get_kafka_producer()
            producer.list_topics(timeout=5) # Test connection
            logger.info("Connected to Kafka!")
        except Exception as e:
            logger.warning(f"Kafka not ready yet ({e}), retrying in 2s...")
            await asyncio.sleep(2)

    logger.info("Starting Mock Market Feed...")

    while True:
        # Pick a random stock
        symbol = random.choice(TICKERS)
        
        # Generate data
        trade_data = generate_mock_trade(symbol)
        
        # Produce to Kafka
        try:
            producer.produce(
                "market_data", 
                key=symbol, 
                value=json.dumps(trade_data)
            )
            producer.poll(0)
            
            logger.info(f"MOCK TRADE: {symbol} @ {trade_data['p']} (Vol: {trade_data['s']})")
        except Exception as e:
            logger.error(f"Kafka Error: {e}")

        # Simulate delay (10 trades per second approx)
        await asyncio.sleep(0.1)

if __name__ == "__main__":
    try:
        asyncio.run(run_mock_market())
    except KeyboardInterrupt:
        logger.info("Stopping Mock Market...")