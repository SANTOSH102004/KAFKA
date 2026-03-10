"""
Kafka Producer for Real-Time Order Processing System

This producer sends sample order events to the "order-events" Kafka topic.
Each order contains: order_id, product_name, quantity, and price.

How it works:
1. Connects to the Kafka broker running on localhost:9092
2. Creates sample orders with unique IDs
3. Sends orders to the "order-events" topic every few seconds
4. The data is serialized to JSON format
"""

import json
import time
import random
from confluent_kafka import Producer
from datetime import datetime
import config


def delivery_report(err, msg):
    """
    Called once for each message produced to indicate delivery result.
    Triggered by poll() or flush().
    """
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        pass  # Message delivered successfully


# Configure the Kafka Producer with SASL authentication for Confluent Cloud
producer = Producer({
    'bootstrap.servers': config.BOOTSTRAP_SERVERS,
    'security.protocol': config.SECURITY_PROTOCOL,
    'sasl.mechanism': config.SASL_MECHANISM,
    'sasl.username': config.API_KEY,
    'sasl.password': config.API_SECRET,
    'acks': 'all',
    'retries': 3,
    'delivery.report.callback': delivery_report
})

# Sample products available in the store
PRODUCTS = [
    'Laptop',
    'Mouse',
    'Keyboard',
    'Monitor',
    'Headphones',
    'USB Cable',
    'Webcam',
    'Desk Lamp'
]


def generate_order():
    """
    Generate a random sample order.
    
    Returns:
        dict: An order with order_id, product_name, quantity, and price
    """
    order = {
        'order_id': random.randint(10000, 99999),
        'product_name': random.choice(PRODUCTS),
        'quantity': random.randint(1, 5),
        'price': round(random.uniform(10, 1000), 2),
        'timestamp': datetime.now().isoformat()
    }
    return order


def main():
    """
    Main function to continuously send order events.
    
    Process:
    1. Generate a random order
    2. Send it to the "order-events" topic
    3. Print confirmation message
    4. Wait 2 seconds before next order
    5. Press Ctrl+C to stop the producer
    """
    print("=" * 60)
    print("Kafka Producer: Real-Time Order Processing System")
    print("=" * 60)
    print("Starting to send orders to the 'order-events' topic...")
    print("Press Ctrl+C to stop.\n")
    
    order_count = 0
    
    try:
        while True:
            # Generate a new order
            order = generate_order()
            
            # Send the order to the Kafka topic
            # - Topic: "order-events"
            # - Value: The order dictionary (automatically serialized to JSON)
            producer.produce(
                config.TOPIC,
                key=str(order['order_id']).encode('utf-8'),
                value=json.dumps(order).encode('utf-8'),
                callback=delivery_report
            )
            
            # Wait for any outstanding messages to be delivered
            producer.poll(0)
            
            order_count += 1
            print(f"[Order #{order_count}] Order ID: {order['order_id']:5d} | "
                  f"Product: {order['product_name']:12s} | "
                  f"Qty: {order['quantity']} | "
                  f"Price: ${order['price']:.2f}")
            
            # Wait 2 seconds before sending the next order
            time.sleep(2)
            
    except KeyboardInterrupt:
        print("\n\nShutting down producer...")
    finally:
        # Ensure all remaining messages are delivered
        producer.flush()
        print(f"Producer closed. Total orders sent: {order_count}")


if __name__ == '__main__':
    main()

