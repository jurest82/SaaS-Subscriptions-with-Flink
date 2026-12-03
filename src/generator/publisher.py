from confluent_kafka.serialization import MessageField, SerializationContext

EVENTS_TOPIC = 'membership_events'
CUSTOMERS_TOPIC = 'customers_initial'
FLUSH_SECONDS = 120


class KafkaPublisher:

    def __init__(self, producer, event_serializer, customer_serializer):
        self.producer = producer
        self.event_serializer = event_serializer
        self.customer_serializer = customer_serializer
        self.event_context = SerializationContext(EVENTS_TOPIC,
                                                  MessageField.VALUE)
        self.customer_context = SerializationContext(CUSTOMERS_TOPIC,
                                                     MessageField.VALUE)

    def publish_event(self, event):
        value = self.event_serializer(event, self.event_context)
        self._produce(EVENTS_TOPIC, event['customer_id'], value)

    def publish_customer(self, customer):
        value = self.customer_serializer(customer, self.customer_context)
        self._produce(CUSTOMERS_TOPIC, customer['customer_id'], value)

    def poll(self):
        self.producer.poll(0)

    def flush(self):
        remaining = self.producer.flush(FLUSH_SECONDS)
        if remaining:
            raise RuntimeError(f'{remaining} messages were not delivered')

    def _produce(self, topic, key, value):
        while True:
            try:
                self.producer.produce(topic, key=key, value=value)
                return
            except BufferError:
                self.producer.poll(0.5)
