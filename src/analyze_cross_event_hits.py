# "같은 멀티페이지 읽기 요청 안에서의 batching hit"과 "진짜 cross-event 재사용 hit"을
# 분리해서 측정. capacity=1 분석에서 hit의 86.8%가 같은 이벤트 안에서의 batching이었음
# (정책과 무관하게 공짜로 생기는 부분) - 이를 제외한 "cross-event hit ratio"로
# LRU/LFU/SLRU/Oracle을 다시 비교.
import glob
import time
import heapq
import bisect
from collections import OrderedDict

from parse_trace import parse_trace_multi
from online_sim import LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE, insert_after


def run_lru(events, capacity, group_size=GROUP_SIZE):
    live = LiveSegmentIndex()
    cache = OrderedDict()
    write_buffer = []
    read_hits = read_total = cross_hits = 0

    def evict_if_needed():
        if len(cache) >= capacity:
            cache.popitem(last=False)

    def cache_touch_insert(seg_id):
        if seg_id in cache:
            cache.move_to_end(seg_id)
        else:
            evict_if_needed()
            cache[seg_id] = True

    def _register(start, length):
        seg_id, removed_ids, trimmed = live.insert(start, length)
        for rid in removed_ids:
            cache.pop(rid, None)
        last_reused_sid = None
        for sid, l, is_new in trimmed:
            if is_new and last_reused_sid is not None and last_reused_sid in cache:
                evict_if_needed()
                if last_reused_sid in cache:
                    insert_after(cache, last_reused_sid, sid)
                else:
                    cache[sid] = True
            elif not is_new:
                last_reused_sid = sid
        cache_touch_insert(seg_id)

    def flush_buffer():
        if not write_buffer:
            return
        chunk = sorted(set(write_buffer))
        write_buffer.clear()
        s = chunk[0]; l = 0
        for p, c in zip(chunk, chunk[1:]):
            if c == p + 1:
                l += 1
            else:
                _register(s, l); s = c; l = 0
        _register(s, l)

    for ts, lba, size, rw in events:
        sp = lba // PAGE_SECTORS
        ep = (lba + max(size, 1) - 1) // PAGE_SECTORS
        if rw == "W":
            for p in range(sp, ep + 1):
                write_buffer.append(p)
            if len(write_buffer) >= group_size:
                flush_buffer()
        else:
            touched_this_event = set()
            for p in range(sp, ep + 1):
                seg_id = live.find(p)
                if seg_id is None:
                    continue
                read_total += 1
                if seg_id in cache:
                    read_hits += 1
                    if seg_id not in touched_this_event:
                        cross_hits += 1
                    touched_this_event.add(seg_id)
                    cache.move_to_end(seg_id)
                else:
                    evict_if_needed()
                    cache[seg_id] = True
                    touched_this_event.add(seg_id)
    flush_buffer()
    return read_hits, cross_hits, read_total


def run_lfu(events, capacity, group_size=GROUP_SIZE):
    live = LiveSegmentIndex()
    cache = set()
    id_to_freq = {}
    current_priority = {}
    heap = []
    write_buffer = []
    L = 0
    seq = 0
    read_hits = read_total = cross_hits = 0

    def evict_if_needed():
        nonlocal L
        if len(cache) >= capacity:
            while heap:
                h, s, sid = heapq.heappop(heap)
                if sid in cache and current_priority.get(sid) == h:
                    L = h
                    cache.discard(sid)
                    current_priority.pop(sid, None)
                    break

    def touch(seg_id):
        nonlocal seq
        freq = id_to_freq.get(seg_id, 0)
        h = L + freq
        seq += 1
        current_priority[seg_id] = h
        heapq.heappush(heap, (h, seq, seg_id))

    def inherit_touch(seg_id, h):
        nonlocal seq
        evict_if_needed()
        cache.add(seg_id)
        seq += 1
        current_priority[seg_id] = h
        heapq.heappush(heap, (h, seq, seg_id))

    def cache_touch_insert(seg_id):
        if seg_id in cache:
            touch(seg_id)
        else:
            evict_if_needed()
            cache.add(seg_id)
            touch(seg_id)

    def _register(start, length):
        seg_id, removed_ids, trimmed = live.insert(start, length)
        for rid in removed_ids:
            cache.discard(rid)
            current_priority.pop(rid, None)
            id_to_freq.pop(rid, None)
        id_to_freq[seg_id] = 1
        last_reused_sid = None
        for sid, l, is_new in trimmed:
            if is_new and last_reused_sid is not None and last_reused_sid in cache:
                id_to_freq[sid] = id_to_freq.get(last_reused_sid, 0)
                inherit_touch(sid, current_priority.get(last_reused_sid, L))
            elif not is_new:
                last_reused_sid = sid
        cache_touch_insert(seg_id)

    def flush_buffer():
        if not write_buffer:
            return
        chunk = sorted(set(write_buffer))
        write_buffer.clear()
        s = chunk[0]; l = 0
        for p, c in zip(chunk, chunk[1:]):
            if c == p + 1:
                l += 1
            else:
                _register(s, l); s = c; l = 0
        _register(s, l)

    for ts, lba, size, rw in events:
        sp = lba // PAGE_SECTORS
        ep = (lba + max(size, 1) - 1) // PAGE_SECTORS
        if rw == "W":
            for p in range(sp, ep + 1):
                write_buffer.append(p)
            if len(write_buffer) >= group_size:
                flush_buffer()
        else:
            touched_this_event = set()
            for p in range(sp, ep + 1):
                seg_id = live.find(p)
                if seg_id is None:
                    continue
                read_total += 1
                id_to_freq[seg_id] = id_to_freq.get(seg_id, 0) + 1
                if seg_id in cache:
                    read_hits += 1
                    if seg_id not in touched_this_event:
                        cross_hits += 1
                    touched_this_event.add(seg_id)
                    touch(seg_id)
                else:
                    evict_if_needed()
                    cache.add(seg_id)
                    touched_this_event.add(seg_id)
                    touch(seg_id)
    flush_buffer()
    return read_hits, cross_hits, read_total


def run_oracle(events, capacity, group_size=GROUP_SIZE):
    n_events = len(events)
    live1 = LiveSegmentIndex()
    write_buffer1 = []
    read_positions_by_segid = {}

    def flush_buffer1():
        if not write_buffer1:
            return
        chunk = sorted(set(write_buffer1))
        write_buffer1.clear()
        s = chunk[0]; l = 0
        for p, c in zip(chunk, chunk[1:]):
            if c == p + 1:
                l += 1
            else:
                live1.insert(s, l); s = c; l = 0
        live1.insert(s, l)

    for idx, (ts, lba, size, rw) in enumerate(events):
        sp = lba // PAGE_SECTORS
        ep = (lba + max(size, 1) - 1) // PAGE_SECTORS
        if rw == "W":
            for p in range(sp, ep + 1):
                write_buffer1.append(p)
            if len(write_buffer1) >= group_size:
                flush_buffer1()
        else:
            for p in range(sp, ep + 1):
                seg_id = live1.find(p)
                if seg_id is not None:
                    read_positions_by_segid.setdefault(seg_id, []).append(idx)
    flush_buffer1()

    live2 = LiveSegmentIndex()
    write_buffer2 = []
    cache = set()
    heap = []
    current_priority = {}
    read_hits = read_total = cross_hits = 0

    def next_read_index(seg_id, after_idx):
        lst = read_positions_by_segid.get(seg_id)
        if not lst:
            return float("inf")
        i = bisect.bisect_right(lst, after_idx)
        return lst[i] if i < len(lst) else float("inf")

    def touch(seg_id, idx):
        pri = next_read_index(seg_id, idx)
        current_priority[seg_id] = pri
        heapq.heappush(heap, (-pri, seg_id))

    def evict_if_needed():
        if len(cache) >= capacity:
            while heap:
                neg_pri, sid = heapq.heappop(heap)
                if sid in cache and current_priority.get(sid) == -neg_pri:
                    cache.discard(sid)
                    current_priority.pop(sid, None)
                    break

    def cache_touch_insert(seg_id, idx):
        if seg_id in cache:
            touch(seg_id, idx)
        else:
            evict_if_needed()
            cache.add(seg_id)
            touch(seg_id, idx)

    def _register(start, length, idx):
        seg_id, removed_ids, trimmed = live2.insert(start, length)
        for rid in removed_ids:
            cache.discard(rid)
            current_priority.pop(rid, None)
        last_reused_sid = None
        for sid, l, is_new in trimmed:
            if is_new and last_reused_sid is not None and last_reused_sid in cache:
                cache_touch_insert(sid, idx)
            elif not is_new:
                last_reused_sid = sid
        cache_touch_insert(seg_id, idx)

    def flush_buffer2(idx):
        if not write_buffer2:
            return
        chunk = sorted(set(write_buffer2))
        write_buffer2.clear()
        s = chunk[0]; l = 0
        for p, c in zip(chunk, chunk[1:]):
            if c == p + 1:
                l += 1
            else:
                _register(s, l, idx); s = c; l = 0
        _register(s, l, idx)

    for idx, (ts, lba, size, rw) in enumerate(events):
        sp = lba // PAGE_SECTORS
        ep = (lba + max(size, 1) - 1) // PAGE_SECTORS
        if rw == "W":
            for p in range(sp, ep + 1):
                write_buffer2.append(p)
            if len(write_buffer2) >= group_size:
                flush_buffer2(idx)
        else:
            touched_this_event = set()
            for p in range(sp, ep + 1):
                seg_id = live2.find(p)
                if seg_id is None:
                    continue
                read_total += 1
                if seg_id in cache:
                    read_hits += 1
                    if seg_id not in touched_this_event:
                        cross_hits += 1
                    touched_this_event.add(seg_id)
                    touch(seg_id, idx)
                else:
                    evict_if_needed()
                    cache.add(seg_id)
                    touched_this_event.add(seg_id)
                    touch(seg_id, idx)
    flush_buffer2(n_events)
    return read_hits, cross_hits, read_total


if __name__ == "__main__":
    import sys
    pattern = sys.argv[1] if len(sys.argv) > 1 else r"C:\Users\user\Downloads\homes\*.blkparse"
    kind = sys.argv[2] if len(sys.argv) > 2 else "fiu"
    cap_override = int(sys.argv[3]) if len(sys.argv) > 3 else None

    t0 = time.time()
    if kind == "msr":
        from parse_msr_trace import parse_msr_trace_multi
        paths = [pattern]
        events = parse_msr_trace_multi(paths)
    else:
        paths = sorted(glob.glob(pattern))
        events = parse_trace_multi(paths)
    print(f"이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)", flush=True)
    unique = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
    capacity = cap_override if cap_override is not None else max(int(unique * 0.001), 1)
    print(f"유니크 페이지: {unique}, capacity: {capacity}", flush=True)

    for name, fn in [("LRU", run_lru), ("LFU", run_lfu), ("Oracle", run_oracle)]:
        t0 = time.time()
        h, ch, t = fn(events, capacity)
        print(f"{name:6s}: raw_hit={h:>8d} cross_event_hit={ch:>8d} total={t:>8d} | "
              f"raw_ratio={h/t:.4f} | cross_event_ratio={ch/t:.4f}  ({time.time()-t0:.0f}s)", flush=True)
    print("DONE", flush=True)
