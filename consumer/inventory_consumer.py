from confluent_kafka import Consumer, KafkaError
from model.order import Order

# Java: new KafkaConsumer<>(props)
consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'inventory-service',       # ← consumer group
    'auto.offset.reset': 'earliest',        # read from beginning if no committed offset
    'enable.auto.commit': False,            # manual commit — only after processing succeeds
})

consumer.subscribe(['orders'])

def process_inventory(order: Order):
    print(f"Reserving inventory for order {order.order_id}, item {order.item_id}")

print("Inventory consumer started, waiting for orders...")

try:
    while True:
        msg = consumer.poll(timeout=1.0)

        if msg is None:
            continue  # no messages yet, keep waiting

        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        # Process the message
        order = Order.from_json(msg.value().decode('utf-8'))

        print(f"[Inventory] Partition={msg.partition()} "
              f"Offset={msg.offset()} "
              f"Key={msg.key().decode()}")

        process_inventory(order)

        # Commit offset AFTER successful processing
        # Java: consumer.commitSync()
        consumer.commit(msg)

except KeyboardInterrupt:
    print("Shutting down...")
finally:
    consumer.close()

