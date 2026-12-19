import uuid

import pytest

from server import ring


def test_ring_position_is_deterministic_and_normalized():
    vnode_id = str(uuid.uuid4())

    position = ring.ring_position(vnode_id, 10.0, 20.0)

    assert 0 <= position < 1 << 256
    assert position == ring.ring_position(vnode_id.upper(), 10.0, 20.0)
    assert position != ring.ring_position(str(uuid.uuid4()), 10.0, 20.0)


def test_ring_position_rejects_invalid_coordinates():
    vnode_id = str(uuid.uuid4())

    with pytest.raises(ValueError, match="invalid coordinates"):
        ring.ring_position(vnode_id, -91.0, 0.0)
    with pytest.raises(ValueError, match="invalid coordinates"):
        ring.ring_position(vnode_id, 0.0, 181.0)


def test_uuid_normalization_is_case_insensitive():
    vnode_id = str(uuid.uuid4())

    assert ring.normalize_id(vnode_id.upper()) == vnode_id
    assert ring.normalize_id("{" + vnode_id + "}") == vnode_id


def test_ring_positions_are_spread_out():
    buckets = [0] * 16
    count = 2_000

    for _ in range(count):
        position = ring.ring_position(str(uuid.uuid4()), 0.0, 0.0)
        buckets[position * 16 // (1 << 256)] += 1

    average = count / 16
    assert all(0.75 * average < bucket < 1.25 * average for bucket in buckets)
