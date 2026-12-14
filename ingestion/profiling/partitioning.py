def murmur2(data: bytes) -> int:
    length = len(data)
    seed = 0x9747B28C
    m = 0x5BD1E995
    mask = 0xFFFFFFFF

    h = (seed ^ length) & mask

    offset = 0

    while length >= 4:
        k = int.from_bytes(
            data[offset:offset + 4],
            byteorder="little"
        )

        k = (k * m) & mask
        k ^= k >> 24
        k = (k * m) & mask

        h = (h * m) & mask
        h ^= k

        offset += 4
        length -= 4

    if length == 3:
        h ^= data[offset + 2] << 16

    if length >= 2:
        h ^= data[offset + 1] << 8

    if length >= 1:
        h ^= data[offset]
        h = (h * m) & mask

    h ^= h >> 13
    h = (h * m) & mask
    h ^= h >> 15

    return h & mask


def get_partition(key: str, partitions: int) -> int:
    if partitions <= 0:
        raise ValueError("Partition count must be positive")

    hashed = murmur2(key.encode("utf-8"))

    return (hashed & 0x7FFFFFFF) % partitions


if __name__ == "__main__":
    products = [
        "BTC-USD",
        "ETH-USD",
        "SOL-USD"
    ]

    for product in products:
        print(
            f"{product}: "
            f"Partition {get_partition(product, 6)}"
        )
