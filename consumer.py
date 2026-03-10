"""
Kafka Consumer for Real-Time Order Processing System

This consumer listens to the "order-events" Kafka topic and processes
incoming order messages in real-time.

How it works:
1. Connects to the Kafka broker running on localhost:9092
2. Subscribes to the "order-events" topic
3. Continuously polls for new messages
4. Deserializes JSON messages and displays order details
5. Runs indefinitely until interrupted (Ctrl+C)

Consumer Group:
- Consumer group: "order-processing-group"
- Offset reset policy: 'earliest' - start from the beginning if no offset is stored
"""

import json
from confluent_kafka import Consumer, KafkaError
from datetime import datetime
import config


# Configure the Kafka Consumer with SASL authentication for Confluent Cloud
consumer = Consumer({
    'bootstrap.servers': config.BOOTSTRAP_SERVERS,
    'security.protocol': config.SECURITY_PROTOCOL,
    'sasl.mechanism': config.SASL_MECHANISM,
    'sasl.username': config.API_KEY,
    'sasl.password': config.API_SECRET,
    'group.id': 'order-processing-group',
    'auto.offset.reset': 'earliest',
    'session.timeout.ms': 30000,
    'enable.auto.commit': True
})

# Subscribe to topic
consumer.subscribe([config.TOPIC])


def format_order_display(order_data, message_count):
    """
    Format order data for display.
    
    Args:
        order_data (dict): The order message from Kafka
        message_count (int): Sequential count of messages received
        
    Returns:
        str: Formatted string for display
    """
    order_id = order_data.get('order_id', 'N/A')
    product = order_data.get('product_name', 'N/A')
    quantity = order_data.get('quantity', 'N/A')
    price = order_data.get('price', 'N/A')
    
    return (f"[Message #{message_count}] "
            f"Order ID: {order_id:5} | "
            f"Product: {product:12s} | "
            f"Quantity: {quantity} | "
            f"Price: ${price:.2f}")


def main():
    """
    Main function to continuously consume and process orders.
    
    Process:
    1. Listen for messages on the "order-events" topic
    2. When a message arrives, deserialize and display it
    3. Print order details in a formatted table
    4. Continue indefinitely until Ctrl+C is pressed
    """
    print("=" * 80)
    print("Kafka Consumer: Real-Time Order Processing System")
    print("=" * 80)
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("Listening for orders on 'order-events' topic...")
    print("Press Ctrl+C to stop.\n")
    
    message_count = 0
    total_revenue = 0.0
    
    try:
        # The consumer will poll indefinitely
        # Each iteration receives a batch of messages (or waits if none available)
        while True:
            msg = consumer.poll(timeout=1.0)
            
            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # End of partition event
                    continue
                else:
                    print(f"Consumer error: {msg.error()}")
                    continue
            
            message_count += 1
            
            # message.value is the deserialized order dictionary
            order = json.loads(msg.value().decode('utf-8'))
            
            # Extract order details
            quantity = order.get('quantity', 0)
            price = order.get('price', 0)
            order_value = quantity * price
            total_revenue += order_value
            
            # Display the order
            print(format_order_display(order, message_count))
            
            # Optional: Print additional details every 5 orders
            if message_count % 5 == 0:
                print(f"  └─ Total orders processed: {message_count} | "
                      f"Total revenue: ${total_revenue:.2f}\n")
    
    except KeyboardInterrupt:
        print("\n\n" + "=" * 80)
        print("Shutting down consumer...")
        print("=" * 80)
    finally:
        # Gracefully close the consumer
        consumer.close()
        print(f"Consumer closed.")
        print(f"Final Statistics:")
        print(f"  - Total messages received: {message_count}")
        print(f"  - Total revenue: ${total_revenue:.2f}")


if __name__ == '__main__':
    main()

