# 교수님 질문에 대한 분석 스크립트:
# "victim을 선택할 때마다 그 시점에 선택 가능한 segment들이 언제 다시
#  사용될지(오라클의 중간 결과) <-> LRU순위, segment 크기, 기타 힌트가
#  될만한 수치들 간의 관계를 측정"
#
# 방법:
# 1차 패스(오라클과 동일): 캐시 없이 세그먼트만 만들면서 세그먼트별 미래 read
#   위치 표(read_positions_by_segid)를 만듦.
# 2차 패스: 실제 LI-LRU 캐시 시뮬레이션을 돌리되, eviction이 발생할 때마다
#   (reservoir sampling으로 일부만) 그 시점 캐시 안의 후보들 중 일부를
#   무작위로 샘플링해서 다음을 기록:
#     - age: LRU 순서상 얼마나 오래됐는지 (0=방금 씀, n-1=이번에 쫓겨날 후보)
#     - length: 세그먼트 길이 (현재 시점 기준, trim 반영)
#     - freq: 지금까지 이 세그먼트가 read로 적중된 횟수
#     - future_dist: 실제로 다음 번 다시 읽히기까지 남은 이벤트 수
#                    (다시는 안 읽히면 len(events)로 처리 = "가장 안전하게 버릴 수 있는" 값)
#   그리고 LRU가 실제로 쫓아낸 candidate(age가 제일 큰 것, i=0)의 future_dist를
#   "다른 후보들과 비교했을 때 얼마나 최적에 가까운 선택이었는지"도 기록.
#
# 출력: capacity별로
#   - Spearman(age, future_dist)   : LRU 가정(오래될수록 재사용 멀다)이 맞는지
#   - Spearman(length, future_dist): 길이가 재사용 시점의 힌트가 되는지 (LC의 근거)
#   - Spearman(freq, future_dist)  : 얼마나 자주 쓰였는지가 힌트가 되는지
#   - Spearman(age, length)        : age와 length가 서로 얼마나 겹치는 정보인지
#                                     (겹치면 LC를 얹어도 LRU와 별 차이 없는 이유가 됨)
#   - LRU가 고른 victim보다 '더 안전한'(future_dist가 더 큰) 후보가 같은 풀 안에
#     평균 몇 %나 있었는지 (0%에 가까우면 LRU가 이미 거의 최적, 높으면 LRU가 나쁜 선택)

import glob
import random
import bisect
import time
from collections import OrderedDict

from parse_trace import parse_trace_multi
from online_sim import LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE

SAMPLE_CANDIDATES = 200   # eviction 1회당 캐시에서 무작위로 뽑아볼 후보 수
N_EVICTION_SAMPLES = 500  # 전체 트레이스에서 몇 번의 eviction 순간을 관찰할지


def spearman(xs, ys):
    n = len(xs)
    if n < 2:
        return float("nan")

    def rank(vals):
        order = sorted(range(len(vals)), key=lambda i: vals[i])
        ranks = [0.0] * len(vals)
        i = 0
        while i < len(order):
            j = i
            while j + 1 < len(order) and vals[order[j + 1]] == vals[order[i]]:
                j += 1
            avg_rank = (i + j) / 2 + 1
            for k in range(i, j + 1):
                ranks[order[k]] = avg_rank
            i = j + 1
        return ranks

    rx = rank(xs)
    ry = rank(ys)
    mx = sum(rx) / n
    my = sum(ry) / n
    cov = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    vx = sum((a - mx) ** 2 for a in rx)
    vy = sum((b - my) ** 2 for b in ry)
    if vx == 0 or vy == 0:
        return float("nan")
    return cov / (vx * vy) ** 0.5


def collect_features(events, capacity, group_size=GROUP_SIZE,
                      n_eviction_samples=N_EVICTION_SAMPLES,
                      sample_candidates=SAMPLE_CANDIDATES, seed=42):
    n_events = len(events)
    rng = random.Random(seed)

    # ---------- 1차 패스: 세그먼트별 미래 read 위치 표 ----------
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
        start_page = lba // PAGE_SECTORS
        end_page = (lba + max(size, 1) - 1) // PAGE_SECTORS
        if rw == "W":
            for page in range(start_page, end_page + 1):
                write_buffer1.append(page)
            if len(write_buffer1) >= group_size:
                flush_buffer1()
        else:
            for page in range(start_page, end_page + 1):
                seg_id = live1.find(page)
                if seg_id is not None:
                    read_positions_by_segid.setdefault(seg_id, []).append(idx)
    flush_buffer1()

    def next_read_index(seg_id, after_idx):
        lst = read_positions_by_segid.get(seg_id)
        if not lst:
            return None
        i = bisect.bisect_right(lst, after_idx)
        if i >= len(lst):
            return None
        return lst[i]

    # ---------- 2차 패스: LI-LRU 캐시 시뮬레이션 + eviction 순간 샘플링 ----------
    live2 = LiveSegmentIndex()
    cache = OrderedDict()
    id_to_length = {}
    id_to_freq = {}
    write_buffer2 = []

    read_hits = 0
    read_total = 0

    reservoir = []   # 각 원소: (idx, [seg_id...] in LRU order at eviction 직전)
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
            keys = list(cache.keys())  # index 0 = 가장 오래됨(=LRU가 쫓아낼 대상)
            maybe_reservoir_add((idx, keys))
            cache.popitem(last=False)

    def cache_touch_insert(seg_id, idx):
        if seg_id in cache:
            cache.move_to_end(seg_id)
            id_to_freq[seg_id] = id_to_freq.get(seg_id, 0) + 1
        else:
            evict_if_needed(idx)
            cache[seg_id] = True
            id_to_freq[seg_id] = id_to_freq.get(seg_id, 0)

    def _register(start, length, idx):
        seg_id, removed_ids, trimmed = live2.insert(start, length)
        for rid in removed_ids:
            cache.pop(rid, None)
            id_to_length.pop(rid, None)
            id_to_freq.pop(rid, None)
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
        start_page = lba // PAGE_SECTORS
        end_page = (lba + max(size, 1) - 1) // PAGE_SECTORS
        if rw == "W":
            for page in range(start_page, end_page + 1):
                write_buffer2.append(page)
            if len(write_buffer2) >= group_size:
                flush_buffer2(idx)
        else:
            for page in range(start_page, end_page + 1):
                seg_id = live2.find(page)
                if seg_id is None:
                    continue
                read_total += 1
                if seg_id in cache:
                    read_hits += 1
                    cache.move_to_end(seg_id)
                    id_to_freq[seg_id] = id_to_freq.get(seg_id, 0) + 1
                else:
                    evict_if_needed(idx)
                    cache[seg_id] = True
                    id_to_freq[seg_id] = 1

    flush_buffer2(n_events)

    # ---------- 샘플링된 eviction 순간들로부터 (age, length, freq, future_dist) 추출 ----------
    ages, lengths, freqs, dists = [], [], [], []
    ages_f, lengths_f, freqs_f, dists_f = [], [], [], []  # "다시 읽히는" 것만(finite dist)
    lengths_nr, freqs_nr = [], []  # "다시 안 읽히는" 것만(never reused)
    victim_better_frac = []       # 전체: LRU가 고른 것보다 더 안전한 후보 비율
    victim_better_frac_costly = []  # victim이 실제로 다시 읽혔던 경우만
    n_never_reused = 0
    n_total_rows = 0

    for idx, keys in reservoir:
        n = len(keys)
        idxs = set(range(n)) if n <= sample_candidates else set(
            rng.sample(range(n), sample_candidates)
        )
        idxs.add(0)  # LRU가 실제로 쫓아낼 후보(가장 오래됨)는 항상 포함

        sample_dists = {}
        for i in idxs:
            seg_id = keys[i]
            length = id_to_length.get(seg_id, 1)
            freq = id_to_freq.get(seg_id, 0)
            nxt = next_read_index(seg_id, idx)
            never_reused = nxt is None
            dist = (nxt - idx) if not never_reused else n_events
            age = n - 1 - i  # 0 = 방금 씀(MRU), n-1 = 가장 오래됨(LRU victim)
            ages.append(age)
            lengths.append(length)
            freqs.append(freq)
            dists.append(dist)
            n_total_rows += 1
            if never_reused:
                n_never_reused += 1
                lengths_nr.append(length)
                freqs_nr.append(freq)
            else:
                ages_f.append(age)
                lengths_f.append(length)
                freqs_f.append(freq)
                dists_f.append(dist)
            sample_dists[i] = (dist, never_reused)

        victim_dist, victim_never_reused = sample_dists[0]
        others = [d for i, (d, nr) in sample_dists.items() if i != 0]
        if others:
            better = sum(1 for d in others if d > victim_dist)
            frac = better / len(others)
            victim_better_frac.append(frac)
            if not victim_never_reused:
                victim_better_frac_costly.append(frac)

    return {
        "read_hits": read_hits,
        "read_total": read_total,
        "eviction_count": eviction_count,
        "n_samples": len(reservoir),
        "n_rows": len(ages),
        "frac_never_reused": n_never_reused / n_total_rows if n_total_rows else float("nan"),
        "spearman_age_dist": spearman(ages, dists),
        "spearman_length_dist": spearman(lengths, dists),
        "spearman_freq_dist": spearman(freqs, dists),
        "spearman_age_length": spearman(ages, lengths),
        # 교수님 피드백 5번: "세그먼트 길이가 길수록 frequency랑 연관성 있어야 함"을
        # 직접 검증 - length와 freq 사이의 상관관계
        "spearman_length_freq": spearman(lengths, freqs),
        "spearman_length_freq_finite": spearman(lengths_f, freqs_f),
        "spearman_length_freq_never_reused": spearman(lengths_nr, freqs_nr),
        "n_never_reused_rows": len(lengths_nr),
        # 다시 읽히는 세그먼트들만 놓고 본 상관관계 (sentinel 값에 안 묻히게)
        "spearman_age_dist_finite": spearman(ages_f, dists_f),
        "spearman_length_dist_finite": spearman(lengths_f, dists_f),
        "spearman_freq_dist_finite": spearman(freqs_f, dists_f),
        "avg_victim_better_frac": (sum(victim_better_frac) / len(victim_better_frac)
                                    if victim_better_frac else float("nan")),
        "avg_victim_better_frac_costly": (sum(victim_better_frac_costly) / len(victim_better_frac_costly)
                                           if victim_better_frac_costly else float("nan")),
        "n_costly_evictions": len(victim_better_frac_costly),
    }


if __name__ == "__main__":
    from parse_msr_trace import parse_msr_trace_multi

    # 교수님 피드백 1번(capacity 0.1% 고정) 반영. 3개 트레이스 전부 측정(피드백 7번 엑셀 범위와 동일)
    FRAC = 0.001
    TRACES = [
        ("homes", "fiu", sorted(glob.glob(r"C:\Users\user\Downloads\homes\*.blkparse"))),
        ("proj_3", "msr", [r"C:\Users\user\Downloads\MSR-Cambridge\proj_3.csv.gz"]),
        ("hm_0", "msr", [r"C:\Users\user\Downloads\MSR-Cambridge\hm_0.csv.gz"]),
    ]

    for name, kind, paths in TRACES:
        print(f"===== {name} =====", flush=True)
        t0 = time.time()
        events = (parse_trace_multi if kind == "fiu" else parse_msr_trace_multi)(paths)
        print(f"전체 이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)", flush=True)

        unique_pages = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
        capacity = max(int(unique_pages * FRAC), 1)
        print(f"유니크 페이지: {unique_pages}, capacity(0.1%): {capacity}", flush=True)

        t0 = time.time()
        stats = collect_features(events, capacity)
        dt = time.time() - t0
        print(f"  전체 샘플: evictions={stats['eviction_count']}, samples={stats['n_samples']}, "
              f"rows={stats['n_rows']}, 다시 안읽히는 비율={stats['frac_never_reused']*100:.1f}%  ({dt:.0f}s)",
              flush=True)
        print(f"  [전체 rows 기준 Spearman] age~dist={stats['spearman_age_dist']:.3f}  "
              f"length~dist={stats['spearman_length_dist']:.3f}  freq~dist={stats['spearman_freq_dist']:.3f}  "
              f"age~length={stats['spearman_age_length']:.3f}", flush=True)
        print(f"  [피드백5: length~freq 직접 상관관계] 전체={stats['spearman_length_freq']:.3f}  "
              f"다시 읽히는 것만={stats['spearman_length_freq_finite']:.3f}  "
              f"다시 안읽히는 것만(n={stats['n_never_reused_rows']})={stats['spearman_length_freq_never_reused']:.3f}",
              flush=True)
        print(f"  [다시 읽히는 것만] age~dist={stats['spearman_age_dist_finite']:.3f}  "
              f"length~dist={stats['spearman_length_dist_finite']:.3f}  "
              f"freq~dist={stats['spearman_freq_dist_finite']:.3f}", flush=True)
        print(f"  LRU victim보다 더 안전한 후보 비율: 전체 평균 {stats['avg_victim_better_frac']*100:.1f}%  "
              f"/ victim이 실제로 다시 읽혔던 경우만(n={stats['n_costly_evictions']}) "
              f"{stats['avg_victim_better_frac_costly']*100:.1f}%", flush=True)
        print(flush=True)

    print("DONE", flush=True)
