class FakePublisher:

    def __init__(self):
        self.events = []
        self.customers = []
        self.flushes = 0

    def publish_event(self, event):
        self.events.append(event)

    def publish_customer(self, customer):
        self.customers.append(customer)

    def poll(self):
        pass

    def flush(self):
        self.flushes += 1
