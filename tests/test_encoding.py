from server.encoding import encode_ring_position, RING_SIZE

def test_range_and_determinism():
    for key in ["srv-1#0", "srv-1#1", "room-42"]:
        p = encode_ring_position(key)
        assert 0 <= p < RING_SIZE
        assert p == encode_ring_position(key)

def test_known_answers():
    assert encode_ring_position("srv-1#0") == 973786776
    assert encode_ring_position("room-42") == 1877642485

def test_uuid_range_min():
    id = "00000000-0000-0000-0000-000000000000"
    assert encode_ring_position(id) == 3053639060

def test_uuid_range_max():
    id = "ffffffff-ffff-ffff-ffff-ffffffffffff"
    assert encode_ring_position(id) == 114184134

def test_distribution():
    buckets = [0] * 16
    n = 50_000
    for i in range(n):
        buckets[encode_ring_position(f"room-{i}") * 16 // RING_SIZE] += 1
    avg = n / 16
    assert all(0.8 * avg < b < 1.2 * avg for b in buckets)
