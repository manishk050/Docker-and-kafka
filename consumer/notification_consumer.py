from confluent_kafka import Consumer
from model.order import Order

# Different group.id = receives ALL the same messages independently
consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'notification-service',   # ← different group, gets every message
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
})

consumer.subscribe(['orders'])

def send_notification(order: Order):
    print(f"[Notification] Emailing customer {order.customer_id} "
          f"— Order {order.order_id} confirmed! Amount: ${order.amount}")
    
print("Notification consumer started...")

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None or msg.error():
            continue

        order = Order.from_json(msg.value().decode('utf-8'))
        send_notification(order)
        consumer.commit(msg)

except KeyboardInterrupt:
    consumer.close()

