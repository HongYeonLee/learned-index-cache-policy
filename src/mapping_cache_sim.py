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


def sim_lru_read_recency(keys_rw, capacity):
    """LRU를 'read로 접근했을 때만' 최신으로 갱신하는 버전 (교수님 질문 반영).
    write는 여전히 주소 변환(hit/miss)에는 참여하지만, write로 hit해도
    move_to_end를 안 함 -> 자주 write되기만 하는 세그먼트는 recency가
    안 올라가서 eviction 대상이 될 수 있음."""
    cache = OrderedDict()
    hits = 0
    for k, rw in keys_rw:
        if k is None:
            continue
        if k in cache:
            hits += 1
            if rw == "R":
                cache.move_to_end(k)
        else:
            if len(cache) >= capacity:
                cache.popitem(last=False)
            cache[k] = True
    return hits


def sim_lru_split_metrics(keys_rw, capacity, update_on_write=True):
    """R/W를 구분해서 hit을 따로 집계 (교수님 질문 2: write hit도 hit ratio에
    들어가고 있었는데, 이게 맞는지 확인하기 위함).
    write는 out-of-place write라 기존 매핑을 '찾아쓰는' 게 아니라 새로 만드는
    이벤트이므로, 의미 있는 hit ratio는 read에 대해서만 재야 한다는 지적 반영.
    update_on_write: write hit이 recency(move_to_end)를 갱신하는지 여부.
    반환: (read_hits, read_total, write_hits, write_total)"""
    cache = OrderedDict()
    read_hits = read_total = write_hits = write_total = 0
    for k, rw in keys_rw:
        if k is None:
            continue
        is_read = (rw == "R")
        if is_read:
            read_total += 1
        else:
            write_total += 1
        if k in cache:
            if is_read:
                read_hits += 1
                cache.move_to_end(k)
            else:
                write_hits += 1
                if update_on_write:
                    cache.move_to_end(k)
        else:
            if len(cache) >= capacity:
                cache.popitem(last=False)
            cache[k] = True
    return read_hits, read_total, write_hits, write_total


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


def sim_coverage_evict_split_metrics(keys_rw, seg_lengths, capacity):
    """sim_coverage_evict(LC)의 read/write 분리 버전 -> read hit ratio 계산용."""
    cache = set()
    heap = []
    read_hits = read_total = write_hits = write_total = 0
    for k, rw in keys_rw:
        if k is None:
            continue
        is_read = (rw == "R")
        if is_read:
            read_total += 1
        else:
            write_total += 1
        if k in cache:
            if is_read:
                read_hits += 1
            else:
                write_hits += 1
        else:
            if len(cache) >= capacity:
                while heap:
                    length, victim = heapq.heappop(heap)
                    if victim in cache:
                        cache.discard(victim)
                        break
            cache.add(k)
            heapq.heappush(heap, (seg_lengths[k], k))
    return read_hits, read_total, write_hits, write_total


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


def sim_hybrid_lru_window_split_metrics(keys_rw, seg_lengths, capacity, window=16):
    """sim_hybrid_lru_window의 read/write 분리 버전 -> read hit ratio 계산용."""
    cache = OrderedDict()
    read_hits = read_total = write_hits = write_total = 0
    for k, rw in keys_rw:
        if k is None:
            continue
        is_read = (rw == "R")
        if is_read:
            read_total += 1
        else:
            write_total += 1
        if k in cache:
            if is_read:
                read_hits += 1
            else:
                write_hits += 1
            cache.move_to_end(k)
        else:
            if len(cache) >= capacity:
                candidates = list(itertools.islice(cache.items(), window))
                victim = min(candidates, key=lambda kv: seg_lengths[kv[0]])[0]
                del cache[victim]
            cache[k] = True
    return read_hits, read_total, write_hits, write_total


def sim_weighted_window(keys, seg_lengths, capacity, window, w_len, w_cold):
    """window 방식의 일반화: n개(oldest) 후보 안에서 '길이 점수'와 'coldness 점수'를
    가중합해서 victim을 고른다.
    - coldness 점수: 후보 중 몇 번째로 오래됐는지 (가장 오래된 것=1.0, 가장 덜 오래된 것=0.0)
    - 길이 점수: 후보 중 얼마나 짧은지 (가장 짧은 것=1.0, 가장 긴 것=0.0)
    eviction_score = w_len*길이점수 + w_cold*coldness점수 가 제일 높은 걸 제거.
    w_len=0, w_cold=1 -> 사실상 순수 LRU (제일 오래된 것 = coldness점수 1.0으로 항상 최댓값)
    w_len=1, w_cold=0 -> sim_hybrid_lru_window와 동일(길이만 봄)"""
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
                n = len(candidates)
                if n == 1:
                    victim = candidates[0][0]
                else:
                    lengths = [seg_lengths[ck] for ck, _ in candidates]
                    min_len, max_len = min(lengths), max(lengths)
                    len_range = max_len - min_len
                    best_score, victim = None, None
                    for idx, (ck, _) in enumerate(candidates):
                        coldness = (n - 1 - idx) / (n - 1)  # idx=0(가장 오래됨) -> 1.0
                        shortness = 0.0 if len_range == 0 else (max_len - lengths[idx]) / len_range
                        score = w_len * shortness + w_cold * coldness
                        if best_score is None or score > best_score:
                            best_score, victim = score, ck
                del cache[victim]
            cache[k] = True
    return hits


def sim_greedy_dual_size(keys, seg_lengths, capacity, weight_fn=None):
    """GreedyDual-Size 스타일 결합 정책.
    H(x) = L + weight(length(x)) 를 우선순위로 쓰고, 제거할 때 H가 최소인 걸 내리면서
    L을 그 값으로 끌어올림 (aging). weight_fn=None이면 weight=length (커버리지 비례 보너스).
    weight_fn이 상수(예: lambda l: 1)면 순수 LRU와 동일해짐 (검증용).
    -> 크더라도 충분히 오래 안 쓰이면(L이 그만큼 올라오면) 결국 eviction 대상이 됨."""
    if weight_fn is None:
        weight_fn = lambda length: length
    state = {}  # key -> (H값, seq) - seq는 H값이 동점일 때 진짜 접근 순서로 타이브레이킹하기 위함
    heap = []
    L = 0
    seq = 0
    hits = 0
    for k in keys:
        if k is None:
            continue
        w = weight_fn(seg_lengths[k] + 1)
        if k in state:
            hits += 1
            h = L + w
            seq += 1
            state[k] = (h, seq)
            heapq.heappush(heap, (h, seq, k))
        else:
            if len(state) >= capacity:
                while heap:
                    h, s, victim = heapq.heappop(heap)
                    if state.get(victim) == (h, s):
                        L = h
                        del state[victim]
                        break
            h = L + w
            seq += 1
            state[k] = (h, seq)
            heapq.heappush(heap, (h, seq, k))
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
