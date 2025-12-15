import os
import json
import logging
import redis
from confluent_kafka import Consumer

# LOGGING SETUP
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# CONFIGURATION
KAFKA_BROKER = os.getenv("KAFKA_BROKER_URL", "kafka:9092")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = 6379

# CONNECT TO REDIS
# We use this to store the "State" (History of prices)
r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

# KAFKA CONSUMER SETUP
def get_kafka_consumer():
    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'momentum-strategy-group',
        'auto.offset.reset': 'latest' # Only process new data
    }
    return Consumer(conf)

def process_trade(trade_data):
    symbol = trade_data['S']
    price = float(trade_data['p'])
    
    # --- REDIS SLIDING WINDOW LOGIC ---
    key = f"price_history:{symbol}"
    
    # Push new price to the list (Left Push)
    r.lpush(key, price)
    
    # Trim list to keep only last 20 ticks (Sliding Window)
    r.ltrim(key, 0, 19)
    
    # Get the oldest price in our window (Right-most element)
    oldest_price = float(r.lindex(key, -1))
    
    # --- MOMENTUM CALCULATION ---
    # Check % change between NOW and 20 ticks ago
    if oldest_price > 0:
        pct_change = (price - oldest_price) / oldest_price
        
        # Threshold: 2% move in the last 20 ticks (Simulating a spike)
        if pct_change > 0.02:
            logger.warning(f"MOMENTUM ALERT: {symbol} is up {pct_change*100:.2f}%! (${oldest_price} -> ${price})")

def run_strategy():
    consumer = get_kafka_consumer()
    consumer.subscribe(['market_data']) # Listen to the topic
    
    logger.info("Strategy Engine Listening...")

    try:
        while True:
            # Poll for messages (1.0s timeout)
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue

            # Parse Data
            trade_data = json.loads(msg.value().decode('utf-8'))
            
            # Execute Logic
            process_trade(trade_data)

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    run_strategy()