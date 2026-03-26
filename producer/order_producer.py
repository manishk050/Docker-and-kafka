from confluent_kafka import Producer
from model.order import Order
import uuid

producer = Producer({'bootstrap.servers': 'localhost:9092',
                     'acks': 'all',
                     'retries': 3,
                     'enable.idempotence': True
                     })

def delivery_report(err, msg):
    if err:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

def send_order(order: Order):
    producer.produce(topic = 'orders', key = order.customer_id, value = order.to_json(),on_delivery = delivery_report)
    producer.poll(0)

if __name__ == "__main__":
    for i in range(1, 11):
        order = Order(order_id = f"ORD-{i}",
                      customer_id = f"CUST-{i}",
                      item_id = f"ITEM-{i}",
                      amount= i * 10
                      )
        send_order(order)
    producer.flush()
    print("All orders sent")