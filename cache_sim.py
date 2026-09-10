from collections import OrderedDict, defaultdict
from parse_trace import parse_trace

SEGMENT_SIZE = 8192  # 하나의 "learned index 세그먼트"가 커버하는 LBA 범위 (임의값, 나중에 튜닝)


def to_segments(events):
    """이벤트 시퀀스를 세그먼트 접근 시퀀스로 변환"""
    return [lba // SEGMENT_SIZE for (ts, lba, size, rw) in events]


def simulate_lru(seq, capacity):
    cache = OrderedDict()
    hits = 0
    for seg in seq:
        if seg in cache:
            hits += 1
            cache.move_to_end(seg)
        else:
            if len(cache) >= capacity:
                cache.popitem(last=False)  # 가장 오래전에 쓰인 것 제거
            cache[seg] = True
    return hits / len(seq)


def simulate_lfu(seq, capacity):
    cache = {}  # seg -> freq
    hits = 0
    for seg in seq:
        if seg in cache:
            hits += 1
            cache[seg] += 1
        else:
            if len(cache) >= capacity:
                victim = min(cache, key=cache.get)  # 빈도수 최소인 것 제거
                del cache[victim]
            cache[seg] = 1
    return hits / len(seq)


if __name__ == "__main__":
    import sys
    path = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
    events = parse_trace(path)
    seq = to_segments(events)

    unique_segments = len(set(seq))
    print(f"전체 접근 수: {len(seq)}, 유니크 세그먼트 수: {unique_segments}")

    for capacity in [unique_segments // 10, unique_segments // 4, unique_segments // 2]:
        capacity = max(capacity, 1)
        lru_ratio = simulate_lru(seq, capacity)
        lfu_ratio = simulate_lfu(seq, capacity)
        print(f"capacity={capacity:5d} | LRU hit ratio={lru_ratio:.4f} | LFU hit ratio={lfu_ratio:.4f}")
