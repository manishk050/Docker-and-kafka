from confluent_kafka.admin import AdminClient, NewTopic

admin = AdminClient({
    'bootstrap.servers': 'localhost:9092'})

topics = [NewTopic('orders', num_partitions=3, replication_factor=1),
          NewTopic('order_notifications', num_partitions=1, replication_factor=1),
          NewTopic('order-analytics', num_partitions=3, replication_factor=1),]

futures = admin.create_topics(topics)

for topic, future in futures.items():
    try:
        future.result()
        print(f"Topic {topic} created")
    except Exception as e:
        print(f"Failed to create topic {topic}: {e}")