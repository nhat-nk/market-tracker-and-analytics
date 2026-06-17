import os
import json
import time
import logging
import uuid
from datetime import datetime, timezone
from pymongo import MongoClient, UpdateOne
from confluent_kafka import Consumer, Producer

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s - %(message)s'
)
logger = logging.getLogger("AlertEvaluator")

# ─── CONFIGURATION ────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "crypto_analytics")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "gold-ohlcv")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "alert-events")
CONSUMER_GROUP_ID = os.getenv("CONSUMER_GROUP_ID", "alert-evaluator-group")

RULE_CACHE_TTL_SEC = 10  # Refresh rules every 10 seconds

# ─── STATE MANAGEMENT ─────────────────────────────────────────────────────────
rule_cache = []
rule_cache_last_updated = 0

# Store the previous Gold row for each (symbol, timeframe)
# Key: (symbol, timeframe), Value: dict of metrics
state_cache = {}


def refresh_rules_if_needed(db):
    """Fetch active alert rules from MongoDB and cache them in memory."""
    global rule_cache, rule_cache_last_updated
    now = time.time()
    
    if now - rule_cache_last_updated < RULE_CACHE_TTL_SEC:
        return  # Cache is still fresh

    try:
        rules = list(db["alert_rules"].find())
        active_rules = []
        now_ts = datetime.now(timezone.utc).timestamp()
        
        for r in rules:
            # Check cooldown
            last_triggered = r.get("last_triggered_at")
            cooldown_min = r.get("cooldown_minutes", 0)
            
            is_active = True
            if last_triggered is not None:
                # If last_triggered is naive, make it UTC
                if last_triggered.tzinfo is None:
                    last_triggered = last_triggered.replace(tzinfo=timezone.utc)
                last_triggered_ts = last_triggered.timestamp()
                if last_triggered_ts + (cooldown_min * 60) > now_ts:
                    is_active = False
            
            if is_active:
                active_rules.append(r)
                
        rule_cache = active_rules
        rule_cache_last_updated = now
        logger.debug(f"Refreshed rules. Active rules: {len(rule_cache)}")
    except Exception as e:
        logger.error(f"Failed to refresh rules: {e}")


def _evaluate_single(current_row: dict, prev_row: dict, condition: dict) -> bool:
    """Evaluate a single condition using current and previous state."""
    field = condition.get("field", "")
    operator = condition.get("operator", "")
    val_conf = condition.get("value")
    
    current = current_row.get(field)
    if current is None:
        return False

    # Check if we are comparing against another field
    if isinstance(val_conf, dict) and val_conf.get("type") == "field":
        compare_val = current_row.get(val_conf.get("field"))
    else:
        compare_val = val_conf

    if compare_val is None:
        return False

    try:
        if operator == "greater_than":
            return float(current) > float(compare_val)
        elif operator == "less_than":
            return float(current) < float(compare_val)
        elif operator == "equals":
            return current == compare_val
        elif operator == "crosses_above":
            if prev_row is None:
                return False
            prev = prev_row.get(field)
            if prev is None:
                return False
            return float(prev) <= float(compare_val) and float(current) > float(compare_val)
        elif operator == "crosses_below":
            if prev_row is None:
                return False
            prev = prev_row.get(field)
            if prev is None:
                return False
            return float(prev) >= float(compare_val) and float(current) < float(compare_val)
    except (ValueError, TypeError):
        pass
    
    return False


def evaluate_rules_for_row(row: dict, db, producer):
    """Evaluate all active rules against a single Gold row."""
    symbol = row.get("symbol")
    timeframe = row.get("timeframe")
    
    if not symbol or not timeframe:
        return

    # Find matching active rules
    matching_rules = [r for r in rule_cache if r.get("symbol") == symbol and r.get("timeframe") == timeframe]
    if not matching_rules:
        # Update state and return
        state_cache[(symbol, timeframe)] = row
        return

    prev_row = state_cache.get((symbol, timeframe))
    triggered_rules = []
    
    for rule in matching_rules:
        conditions = rule.get("conditions", [])
        if not conditions:
            continue
            
        is_triggered = True
        for cond in conditions:
            if not _evaluate_single(row, prev_row, cond):
                is_triggered = False
                break
                
        if is_triggered:
            triggered_rules.append(rule)

    # Process triggered rules
    if triggered_rules:
        now_utc = datetime.now(timezone.utc)
        ops = []
        
        for rule in triggered_rules:
            alert_event = {
                "alert_id": str(uuid.uuid4()),
                "rule_id": str(rule.get("_id") if "_id" in rule else rule.get("rule_id")),
                "user_id": rule.get("user_id"),
                "symbol": symbol,
                "timeframe": timeframe,
                "action": rule.get("action"),
                "triggered_at": now_utc.isoformat(),
                "close_price": row.get("close"),
                "rsi_14": row.get("rsi_14"),
                "macd": row.get("macd"),
                "volume_ratio": row.get("volume_ratio"),
                "candle_pattern": row.get("candle_pattern"),
                "message": rule.get("message", f"Alert triggered for {symbol} ({timeframe})")
            }
            
            # Send to Kafka alert-events
            producer.produce(
                OUTPUT_TOPIC,
                key=symbol.encode('utf-8'),
                value=json.dumps(alert_event).encode('utf-8')
            )
            
            # Prepare cooldown update for MongoDB
            ops.append(
                UpdateOne(
                    {"_id": rule["_id"]},
                    {"$set": {"last_triggered_at": now_utc},
                     "$inc": {"trigger_count": 1}}
                )
            )
            
            logger.info(f"ALERT TRIGGERED: {symbol} ({timeframe}) - {rule.get('action')}")

        producer.poll(0)  # Trigger delivery callbacks

        # Update MongoDB cooldowns
        if ops:
            try:
                db["alert_rules"].bulk_write(ops)
            except Exception as e:
                logger.error(f"Failed to update cooldowns in MongoDB: {e}")
                
        # Force cache refresh on next iteration since we updated last_triggered_at
        global rule_cache_last_updated
        rule_cache_last_updated = 0

    # Finally, update state with the current row
    state_cache[(symbol, timeframe)] = row


def main():
    logger.info("Starting Alert Evaluator Service...")
    
    # Wait for infrastructure
    time.sleep(15)
    
    # MongoDB setup
    mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = mongo_client[MONGO_DB]
    
    # Kafka Producer (for alert-events)
    producer_conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'client.id': 'alert-evaluator-producer'
    }
    producer = Producer(producer_conf)
    
    # Kafka Consumer (for gold-ohlcv)
    # Important: enable.auto.commit=False to ensure at-least-once delivery semantics
    consumer_conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': CONSUMER_GROUP_ID,
        'auto.offset.reset': 'latest', # Only evaluate newly arrived data
        'enable.auto.commit': False
    }
    consumer = Consumer(consumer_conf)
    consumer.subscribe([INPUT_TOPIC])
    
    logger.info(f"Subscribed to topic: {INPUT_TOPIC}")
    
    try:
        while True:
            # Refresh rules
            refresh_rules_if_needed(db)
            
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
                
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
                
            try:
                # Process the message
                val = msg.value().decode('utf-8')
                row_data = json.loads(val)
                
                evaluate_rules_for_row(row_data, db, producer)
                
                # Commit offset ONLY AFTER successful processing and producing
                consumer.commit(msg)
                
            except json.JSONDecodeError:
                logger.error("Failed to decode JSON from Kafka message")
                consumer.commit(msg) # Commit to skip poison pill
            except Exception as e:
                logger.exception(f"Error processing message: {e}")
                # Do NOT commit so it retries, or handle dead-letter-queue

    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        consumer.close()
        producer.flush()
        mongo_client.close()

if __name__ == "__main__":
    main()
