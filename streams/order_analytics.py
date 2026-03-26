from confluent_kafka import Consumer, Producer
from model.order import Order
from collections import defaultdict
from datetime import datetime, timedelta

consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'analytics-service',
    'auto.offset.reset': 'earliest',
})

producer = Producer({'bootstrap.servers': 'localhost:9092'})

consumer.subscribe(['orders'])

def check_window(revenue, start, duration):
    now = datetime.now()
    if now - start >= duration and revenue > 0:
        print(f"Window closed. Revenue: ${revenue:.2f}")
        
# In-memory state — equivalent to Kafka Streams KTable
order_count_per_customer = defaultdict(int)   # counts per customer
revenue_total = 0.0
window_start = datetime.now()
WINDOW_DURATION = timedelta(minutes=1)

print("Analytics stream started...")

try:
    while True:
        msg = consumer.poll(timeout=1.0)

        if msg is None:
            # Check if window has elapsed even with no messages
            check_window(revenue_total, window_start, WINDOW_DURATION)
            continue

        if msg.error():
            continue

        order = Order.from_json(msg.value().decode('utf-8'))

        # 1. Count orders per customer (like KTable groupByKey().count())
        order_count_per_customer[order.customer_id] += 1
        print(f"Customer {order.customer_id} → "
              f"{order_count_per_customer[order.customer_id]} orders total")

        # 2. Route high-value orders to separate topic (like KStream.filter().to())
        if order.amount > 500:
            producer.produce(
                topic='high-value-orders',
                key=order.customer_id,
                value=order.to_json()
            )
            print(f"High-value order flagged: {order.order_id} (${order.amount})")
            producer.poll(0)

        # 3. Tumbling window revenue (like TimeWindows)
        revenue_total += order.amount
        now = datetime.now()
        if now - window_start >= WINDOW_DURATION:
            print(f"Revenue [{window_start.strftime('%H:%M:%S')} → "
                  f"{now.strftime('%H:%M:%S')}]: ${revenue_total:.2f}")
            revenue_total = 0.0
            window_start = now

        consumer.commit(msg)

except KeyboardInterrupt:
    consumer.close()

