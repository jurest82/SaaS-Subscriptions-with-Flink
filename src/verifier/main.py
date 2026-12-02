import os
import signal
import threading
import time

from verifier.api import make_server
from verifier.collector import Collector, real_consumer, real_decoder
from verifier.store import Store

FOLD_EVERY_SECONDS = 60
KEEP_SECONDS = 3600


def main():
    port = int(os.environ.get('VERIFIER_PORT', '8091'))
    bootstrap_servers = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    registry = os.environ.get('SCHEMA_REGISTRY_URL',
                              'http://schema-registry:8081')
    store = Store(
        os.environ.get('DATABASE_URL',
                       'postgresql://saas:saas@postgres:5432/saas'))
    store.ensure_schema()
    collector = Collector(store, lambda: real_consumer(bootstrap_servers),
                          real_decoder(registry))
    collector.start()

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    server = make_server(store, collector, port)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f'Verifier running, API on port {port}', flush=True)

    last_fold = time.monotonic()
    while not stop.wait(1):
        if time.monotonic() - last_fold >= FOLD_EVERY_SECONDS:
            store.fold(KEEP_SECONDS)
            last_fold = time.monotonic()
    collector.stop()
    server.shutdown()


if __name__ == '__main__':
    main()
