import zlib

BUCKETS = 48


def bucket_of(customer_id):
    return zlib.crc32(customer_id.encode()) % BUCKETS
