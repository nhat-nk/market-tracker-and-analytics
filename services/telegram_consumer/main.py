import os
import json
import logging
import time
import requests
from confluent_kafka import Consumer

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger("TelegramConsumer")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
ALERT_TOPIC = os.getenv("ALERT_TOPIC", "alert-events")
CONSUMER_GROUP_ID = os.getenv("CONSUMER_GROUP_ID", "telegram-consumer-group")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

def send_telegram_message(text: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("Telegram Bot Token or Chat ID not configured. Message not sent.")
        return False
    
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": text,
        "parse_mode": "HTML"
    }
    
    try:
        resp = requests.post(url, json=payload, timeout=10)
        resp.raise_for_status()
        logger.info("Message sent to Telegram successfully.")
        return True
    except Exception as e:
        logger.error(f"Failed to send Telegram message: {e}")
        return False

def main():
    logger.info("Starting Telegram Consumer...")
    
    # Wait for Kafka to be ready
    time.sleep(10)
    
    conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': CONSUMER_GROUP_ID,
        'auto.offset.reset': 'earliest'
    }
    
    consumer = Consumer(conf)
    
    try:
        consumer.subscribe([ALERT_TOPIC])
        logger.info(f"Subscribed to topic: {ALERT_TOPIC}")
        
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
                
            try:
                # Parse Kafka message
                val = msg.value().decode('utf-8')
                event = json.loads(val)
                
                # Format message for Telegram
                symbol = event.get('symbol', 'UNKNOWN')
                action = event.get('action', 'UNKNOWN')
                close_price = event.get('close_price', 'N/A')
                alert_msg_str = event.get('message', '')
                timeframe = event.get('timeframe', 'N/A')
                
                text = f"🚨 <b>CRYPTO ALERT: {symbol}</b>\n\n"
                text += f"<b>Action:</b> {action}\n"
                text += f"<b>Price:</b> {close_price}\n"
                text += f"<b>Timeframe:</b> {timeframe}\n\n"
                
                if alert_msg_str:
                    try:
                        details = json.loads(alert_msg_str)
                        text += f"<b>Signal Strength:</b> {details.get('signal_type', 'N/A')}\n"
                        text += f"<b>Rule Triggered:</b> <code>{details.get('rule_id', 'N/A')}</code>\n"
                        text += f"<b>RSI (14):</b> {details.get('rsi_14', 'N/A')}\n"
                        text += f"<b>MACD:</b> {details.get('macd', 'N/A')}\n"
                        text += f"<b>Vol Ratio:</b> {details.get('volume_ratio', 'N/A')}x\n"
                        text += f"<b>Candle Pattern:</b> {details.get('candle_pattern', 'N/A')}"
                    except Exception:
                        # Fallback if it's not valid JSON
                        text += f"<b>Details:</b>\n{alert_msg_str}"
                
                logger.info(f"Received alert for {symbol} - {action}. Sending to Telegram...")
                
                # Send to Telegram
                send_telegram_message(text)
                
            except json.JSONDecodeError:
                logger.error(f"Failed to decode JSON: {msg.value()}")
            except Exception as e:
                logger.error(f"Error processing message: {e}")
                
    except KeyboardInterrupt:
        logger.info("Consumer stopped by user.")
    finally:
        consumer.close()
        logger.info("Consumer closed.")

if __name__ == "__main__":
    main()
