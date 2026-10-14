# 교수님 후속 질문에 대한 분석:
# "LFU는 사실상 eviction 시점 기준 최근 X회 read 중 빈도로 순위를 매기는 셈인데,
#  이게 잘 맞으려면 미래의 X회 read 빈도도 비슷하게 유지되어야 함. 최근 접근빈도가
#  '비슷한' 세그먼트들끼리 묶어놓고, 그 안에서 세그먼트 길이가 미래 빈도와
#  상관관계가 있는지 비교해보는 게 어떨까요?"
#
# 즉: length가 future_freq와 상관관계가 있어 보였던 게, 사실은 "length가 긴
# 세그먼트일수록 최근에도 자주 읽혔을 가능성이 높아서"(freq와 length의 교란)
# 생긴 가짜 상관인지, 아니면 recent_freq를 고정해도 length가 여전히 추가
# 정보를 주는 '진짜' 신호인지를 구분하는 partial-correlation 스타일 분석.
#
# 구현 메모: "최근/향후 X회의 read"를 정확히 구현하려면 read 순번(전체 트레이스
# 기준 몇 번째 read인지) 기준 윈도우가 더 정확하지만, 여기서는 단순화해서
# "이벤트 인덱스 기준 최근/향후 WINDOW개" 구간 안에서 그 세그먼트가 몇 번
# 읽혔는지로 recent_freq/future_freq를 정의함(교수님도 "X는 하기 나름"이라고
# 하셨음).

import glob
import random
import bisect
import time
from collections import OrderedDict

from parse_trace import parse_trace_multi
from online_sim import LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE
from analyze_reuse_predictors import spearman

SAMPLE_CANDIDATES = 200
N_EVICTION_SAMPLES = 500
WINDOW = 50000  # 이벤트 인덱스 기준, "최근/향후 X" 윈도우 크기


def collect_features(events, capacity, group_size=GROUP_SIZE, window=WINDOW,
                      n_eviction_samples=N_EVICTION_SAMPLES,
                      sample_candidates=SAMPLE_CANDIDATES, seed=42):
    n_events = len(events)
    rng = random.Random(seed)

    # ---------- 1차 패스: 세그먼트별 read 이벤트 인덱스 표 ----------
    live1 = LiveSegmentIndex()
    write_buffer1 = []
    read_positions_by_segid = {}

    def flush_buffer1():
        if not write_buffer1:
            return
        chunk = sorted(set(write_buffer1))
        write_buffer1.clear()
        seg_start = chunk[0]
        seg_len = 0
        for prev, cur in zip(chunk, chunk[1:]):
            if cur == prev + 1:
                seg_len += 1
            else:
                live1.insert(seg_start, seg_len)
                seg_start = cur
                seg_len = 0
        live1.insert(seg_start, seg_len)

    for idx, (ts, lba, size, rw) in enumerate(events):
        page = lba // PAGE_SECTORS
        if rw == "W":
            write_buffer1.append(page)
            if len(write_buffer1) >= group_size:
                flush_buffer1()
        else:
            seg_id = live1.find(page)
            if seg_id is not None:
                read_positions_by_segid.setdefault(seg_id, []).append(idx)
    flush_buffer1()

    def count_in_range(seg_id, lo, hi):
        lst = read_positions_by_segid.get(seg_id)
        if not lst:
            return 0
        return bisect.bisect_left(lst, hi) - bisect.bisect_left(lst, lo)

    # ---------- 2차 패스: LI-LRU 시뮬레이션 + eviction 순간 샘플링 ----------
    live2 = LiveSegmentIndex()
    cache = OrderedDict()
    id_to_length = {}
    write_buffer2 = []

    read_hits = 0
    read_total = 0

    reservoir = []
    eviction_count = 0

    def maybe_reservoir_add(item):
        nonlocal eviction_count
        eviction_count += 1
        if len(reservoir) < n_eviction_samples:
            reservoir.append(item)
        else:
            j = rng.randint(0, eviction_count - 1)
            if j < n_eviction_samples:
                reservoir[j] = item

    def evict_if_needed(idx):
        if len(cache) >= capacity:
            keys = list(cache.keys())
            maybe_reservoir_add((idx, keys))
            cache.popitem(last=False)

    def cache_touch_insert(seg_id, idx):
        if seg_id in cache:
            cache.move_to_end(seg_id)
        else:
            evict_if_needed(idx)
            cache[seg_id] = True

    def _register(start, length, idx):
        seg_id, removed_ids, trimmed = live2.insert(start, length)
        for rid in removed_ids:
            cache.pop(rid, None)
            id_to_length.pop(rid, None)
        id_to_length[seg_id] = length
        for sid, l, _is_new in trimmed:
            id_to_length[sid] = l
        cache_touch_insert(seg_id, idx)

    def flush_buffer2(idx):
        if not write_buffer2:
            return
        chunk = sorted(set(write_buffer2))
        write_buffer2.clear()
        seg_start = chunk[0]
        seg_len = 0
        for prev, cur in zip(chunk, chunk[1:]):
            if cur == prev + 1:
                seg_len += 1
            else:
                _register(seg_start, seg_len, idx)
                seg_start = cur
                seg_len = 0
        _register(seg_start, seg_len, idx)

    for idx, (ts, lba, size, rw) in enumerate(events):
        page = lba // PAGE_SECTORS
        if rw == "W":
            write_buffer2.append(page)
            if len(write_buffer2) >= group_size:
                flush_buffer2(idx)
        else:
            seg_id = live2.find(page)
            read_total += 1
            if seg_id is not None and seg_id in cache:
                read_hits += 1
                cache.move_to_end(seg_id)
            elif seg_id is not None:
                evict_if_needed(idx)
                cache[seg_id] = True

    flush_buffer2(n_events)

    # ---------- 샘플들로부터 (length, recent_freq, future_freq) 추출 ----------
    rows = []
    for idx, keys in reservoir:
        n = len(keys)
        idxs = set(range(n)) if n <= sample_candidates else set(
            rng.sample(range(n), sample_candidates)
        )
        lo = max(0, idx - window)
        hi = min(n_events, idx + window)
        for i in idxs:
            seg_id = keys[i]
            length = id_to_length.get(seg_id, 1)
            recent = count_in_range(seg_id, lo, idx)
            future = count_in_range(seg_id, idx, hi)
            rows.append((length, recent, future))

    return {
        "rows": rows,
        "eviction_count": eviction_count,
        "n_samples": len(reservoir),
        "read_hits": read_hits,
        "read_total": read_total,
    }


if __name__ == "__main__":
    import sys

    pattern = sys.argv[1] if len(sys.argv) > 1 else r"C:\Users\user\Downloads\homes\*.blkparse"
    paths = sorted(glob.glob(pattern))

    t0 = time.time()
    events = parse_trace_multi(paths)
    print(f"전체 이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)", flush=True)

    unique_pages = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
    print(f"유니크 페이지: {unique_pages}", flush=True)
    print(f"윈도우 크기(WINDOW): 이벤트 {WINDOW}개 (최근/향후 각각)", flush=True)
    print(flush=True)

    fracs = [0.001, 0.005, 0.01, 0.03]
    capacities = [max(int(unique_pages * f), 1) for f in fracs]

    for frac, c in zip(fracs, capacities):
        t0 = time.time()
        stats = collect_features(events, c)
        dt = time.time() - t0
        rows = stats["rows"]
        print(f"===== capacity {frac*100:.2f}% (c={c}) =====", flush=True)
        print(f"  evictions={stats['eviction_count']}, samples={stats['n_samples']}, "
              f"rows={len(rows)}  ({dt:.0f}s)", flush=True)

        lengths = [r[0] for r in rows]
        recents = [r[1] for r in rows]
        futures = [r[2] for r in rows]

        print(f"  [전체, 조건 없음] recent_freq~future_freq = {spearman(recents, futures):6.3f}  "
              f"(교수님 가정: '최근 빈도가 미래 빈도로 이어지는가' 검증)", flush=True)
        print(f"  [전체, 조건 없음] length~future_freq       = {spearman(lengths, futures):6.3f}  "
              f"(length의 조건부 없는 원래 신호)", flush=True)

        buckets = {}
        for l, r, f in rows:
            key = r if r < 3 else "3+"
            buckets.setdefault(key, []).append((l, f))

        print("  [recent_freq로 묶은 뒤, 그룹 내부에서 length~future_freq]", flush=True)
        for key in sorted(buckets.keys(), key=lambda k: (isinstance(k, str), k)):
            items = buckets[key]
            if len(items) < 200:
                print(f"    recent_freq={key!s:>3} (n={len(items):6d}): 표본 부족, 생략", flush=True)
                continue
            ls = [x[0] for x in items]
            fs = [x[1] for x in items]
            corr = spearman(ls, fs)
            print(f"    recent_freq={key!s:>3} (n={len(items):6d}): length~future_freq = {corr:6.3f}",
                  flush=True)
        print(flush=True)
