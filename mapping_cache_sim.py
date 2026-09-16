# 비교 대상 (같은 DRAM 예산 = 같은 캐시 엔트리 개수 기준)
#   1. No learned index : 페이지 단위 매핑 캐시, LRU / LFU
#   2. Learned index    : 세그먼트 단위 매핑 캐시, LRU / LFU (길이는 무시하고 그냥 최근/빈도만 봄)
#   3. Learned index    : 세그먼트 단위 매핑 캐시, LC(Least Coverage) - 커버 범위 짧은 세그먼트부터 우선 제거
#   4. Learned index    : LRU + LC 결합 (SLRU 스타일) - 커버리지 평균 이상/미만으로 캐시를 Long/Short 두 구역으로
#                          나누고 각 구역 내부는 LRU, 제거는 Short 구역부터
#
# hit 의 의미: 해당 페이지의 주소 매핑이 이미 DRAM 캐시에 있어 추가 flash 접근 없이 처리 가능

import bisect
import glob
import heapq
import itertools
from collections import OrderedDict
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE


class SegmentIndex:
    def __init__(self, segments):
        self.segments = sorted(segments)
        self.starts = [s for (s, l) in self.segments]

    def find(self, page):
        i = bisect.bisect_right(self.starts, page) - 1
        if i < 0:
            return None
        s, l = self.segments[i]
        if s <= page <= s + l:
            return i
        return None


def sim_lru(keys, capacity):
    cache = OrderedDict()
    hits = 0
    for k in keys:
        if k is None:
            continue
        if k in cache:
            hits += 1
            cache.move_to_end(k)
        else:
            if len(cache) >= capacity:
                cache.popitem(last=False)
            cache[k] = True
    return hits


def sim_lfu(keys, capacity):
    # min(cache, key=cache.get)로 매번 전체를 훑으면 O(entries)라 대용량에서 감당 불가.
    # 대신 (frequency, key) 힙 + lazy deletion으로 O(log n) eviction.
    cache = {}  # key -> freq
    heap = []
    hits = 0
    for k in keys:
        if k is None:
            continue
        if k in cache:
            hits += 1
            cache[k] += 1
            heapq.heappush(heap, (cache[k], k))
        else:
            if len(cache) >= capacity:
                while heap:
                    freq, victim = heapq.heappop(heap)
                    if victim in cache and cache[victim] == freq:
                        del cache[victim]
                        break
            cache[k] = 1
            heapq.heappush(heap, (1, k))
    return hits


def sim_coverage_evict(keys, seg_lengths, capacity):
    """learned index 전용: 캐시가 다 차면 커버 범위(length)가 가장 짧은 세그먼트부터 제거.
    세그먼트 길이는 고정값이라 (length, key) 힙 + lazy deletion으로 O(log n) eviction."""
    cache = set()
    heap = []
    hits = 0
    for k in keys:
        if k is None:
            continue
        if k in cache:
            hits += 1
        else:
            if len(cache) >= capacity:
                while heap:
                    length, victim = heapq.heappop(heap)
                    if victim in cache:
                        cache.discard(victim)
                        break
            cache.add(k)
            heapq.heappush(heap, (seg_lengths[k], k))
    return hits


def sim_hybrid_lru_lc(keys, seg_lengths, capacity, threshold, long_frac=0.5):
    """LRU + LC(Least Coverage) 결합 (SLRU 스타일).
    세그먼트를 커버리지(length+1) 기준으로 Long/Short 두 풀로 나누고, 각 풀은 독립적인 용량을 가진
    LRU 캐시로 동작 (풀 사이에 용량을 침범하지 않음 -> 한쪽이 캐시 전체를 잠식하는 문제 방지).
    -> 짧은 세그먼트라도 최근에 쓴 건 자기 풀 안에서는 안 쫓겨나고, 긴 세그먼트가 자리를 다 차지하지 못함."""
    cap_long = max(int(capacity * long_frac), 1)
    cap_short = max(capacity - cap_long, 1)
    short = OrderedDict()
    long_ = OrderedDict()
    hits = 0
    for k in keys:
        if k is None:
            continue
        is_long = (seg_lengths[k] + 1) >= threshold
        pool, cap = (long_, cap_long) if is_long else (short, cap_short)
        if k in pool:
            hits += 1
            pool.move_to_end(k)
        else:
            if len(pool) >= cap:
                pool.popitem(last=False)
            pool[k] = True
    return hits


def sim_hybrid_lru_window(keys, seg_lengths, capacity, window=16):
    """LRU + LC 결합 (2번째 방식): 풀을 나누지 않고 LRU 순서 그대로 유지하되,
    캐시가 꽉 차면 '가장 오래된 것들' 중에서 커버리지가 제일 작은 세그먼트를 제거.
    window가 1이면 순수 LRU와 동일. window가 클수록 커버리지 영향이 커짐."""
    cache = OrderedDict()
    hits = 0
    for k in keys:
        if k is None:
            continue
        if k in cache:
            hits += 1
            cache.move_to_end(k)
        else:
            if len(cache) >= capacity:
                candidates = list(itertools.islice(cache.items(), window))
                victim = min(candidates, key=lambda kv: seg_lengths[kv[0]])[0]
                del cache[victim]
            cache[k] = True
    return hits


if __name__ == "__main__":
    import sys
    pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
    paths = sorted(glob.glob(pattern))
    if not paths:
        paths = [pattern]
    print(f"입력 파일 수: {len(paths)}")

    events = parse_trace_multi(paths)
    print(f"전체 이벤트 수: {len(events)}")

    pages = to_pages(events)  # (ts, page_id, rw)
    segments = build_segments(pages, GROUP_SIZE)
    seg_index = SegmentIndex(segments)
    seg_lengths = {i: l for i, (s, l) in enumerate(seg_index.segments)}

    all_page_ids = [p for (ts, p, rw) in pages]
    seg_keys = [seg_index.find(p) for p in all_page_ids]

    total = len(all_page_ids)
    unique_pages = len(set(all_page_ids))
    referenced = set(k for k in seg_keys if k is not None)
    unique_segments = len(referenced)
    avg_len = sum(seg_lengths[k] + 1 for k in referenced) / unique_segments

    print(f"유니크 페이지 수: {unique_pages}")
    print(f"유니크 세그먼트 수: {unique_segments}  (세그먼트당 평균 {avg_len:.2f} 페이지 커버, 압축률 {unique_pages/unique_segments:.2f}x)")
    print()
    header = (f"{'capacity':>10} | {'1.NoLI-LRU':>10} | {'2.LI-LRU':>10} | {'3.LI-LC':>10} "
              f"| {'4.LRU+LC(pool)':>15} | {'5.LRU+LC(window)':>17}")
    print(header)

    for frac in [0.001, 0.01, 0.05]:
        capacity = max(int(unique_pages * frac), 1)
        no_li_lru = sim_lru(all_page_ids, capacity) / total
        li_lru = sim_lru(seg_keys, capacity) / total
        li_cov = sim_coverage_evict(seg_keys, seg_lengths, capacity) / total
        li_pool = sim_hybrid_lru_lc(seg_keys, seg_lengths, capacity, avg_len, long_frac=0.1) / total
        li_window = sim_hybrid_lru_window(seg_keys, seg_lengths, capacity, window=16) / total
        print(f"{capacity:10d} | {no_li_lru:10.4f} | {li_lru:10.4f} | {li_cov:10.4f} "
              f"| {li_pool:15.4f} | {li_window:17.4f}")
