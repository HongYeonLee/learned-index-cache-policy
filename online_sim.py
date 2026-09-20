# 시간 순서를 지키는(온라인/incremental) 매핑 캐시 시뮬레이터
#
# 기존 mapping_cache_sim.py의 문제:
#  - build_segments()가 트레이스 전체를 미리 다 훑어서 세그먼트를 만들어둠 (오프라인)
#  - 그래서 (1) 아직 일어나지 않은 write로 만들어질 세그먼트를 과거 시점의 read/write가
#    미리 알아버릴 수 있고 (시간 순서 위반), (2) 같은 LPN 범위에 겹치는 옛/새 세그먼트가
#    둘 다 존재해도 어느 게 최신인지 구분을 못 함
#
# 이 파일은 트레이스를 실제 시간 순서로 한 번만 훑으면서:
#  - write는 GROUP_SIZE(256)개씩 버퍼에 모았다가, 다 차면 그 순간 LPN 정렬 후 세그먼트 생성
#  - 새 세그먼트가 만들어지면 겹치는 기존(옛) 세그먼트를 그 자리에서 무효화(제거)
#  - read/write 판정은 "그 시점까지 살아있는" 세그먼트 구조만 보고 이루어짐
#  - hit ratio는 read 이벤트에 대해서만 집계 (write를 hit으로 세는 문제 회피)

from sortedcontainers import SortedList
from collections import OrderedDict
import bisect
import heapq

PAGE_SECTORS = 8
GROUP_SIZE = 256


class LiveSegmentIndex:
    """현재 시점에 유효한(겹치지 않는) 세그먼트들을 관리.
    내부적으로 시작 LPN 기준으로 정렬된 리스트를 유지 -> O(log n) 조회,
    겹치는 옛 세그먼트 제거도 지원."""

    def __init__(self):
        self.starts = SortedList()          # 정렬된 시작 LPN들
        self.by_start = {}                   # start -> (length, seg_id)
        self.next_id = 0

    def find(self, page):
        """page를 커버하는 살아있는 세그먼트의 id를 반환 (없으면 None)."""
        idx = self.starts.bisect_right(page) - 1
        if idx < 0:
            return None
        s = self.starts[idx]
        length, seg_id = self.by_start[s]
        if s <= page <= s + length:
            return seg_id
        return None

    def insert(self, start, length):
        """새 세그먼트를 등록. 겹치는 기존 세그먼트는 "겹치는 부분만" 잘라내고
        (LeaFTL의 seg_merge처럼) 겹치지 않는 나머지는 살려서 다시 등록함.
        완전히 겹쳐서 남는 부분이 없는 경우만 진짜로 제거된 것으로 취급하고
        그 seg_id를 removed_ids로 반환 (캐시에서 지워야 함).
        부분적으로 남은 조각은 원래 seg_id를 그대로 씀(캐시에 남아있으면 계속 유효),
        둘로 쪼개지는 경우엔 한쪽만 원래 id를 쓰고 나머지는 새 id를 받음."""
        new_end = start + length
        removed_ids = []
        reinsert = []  # (start, length, id_or_None)

        overlap_starts = []
        idx = self.starts.bisect_right(start) - 1
        if idx >= 0:
            s = self.starts[idx]
            if s < start:  # s == start인 경우는 아래 range 슬라이스에서 처리 (중복 방지)
                l, sid = self.by_start[s]
                if s + l >= start:
                    overlap_starts.append(s)
        lo = self.starts.bisect_left(start)
        hi = self.starts.bisect_right(new_end)
        overlap_starts.extend(self.starts[lo:hi])

        for s in overlap_starts:
            l, sid = self.by_start[s]
            old_end = s + l
            del self.by_start[s]
            self.starts.remove(s)

            has_left = s < start
            has_right = old_end > new_end

            if has_left and has_right:
                reinsert.append((s, (start - 1) - s, sid))
                reinsert.append((new_end + 1, old_end - (new_end + 1), None))
            elif has_left:
                reinsert.append((s, (start - 1) - s, sid))
            elif has_right:
                reinsert.append((new_end + 1, old_end - (new_end + 1), sid))
            else:
                removed_ids.append(sid)  # 완전히 겹쳐서 남는 게 없음 -> 진짜 제거

        seg_id = self.next_id
        self.next_id += 1
        self.starts.add(start)
        self.by_start[start] = (length, seg_id)

        trimmed = []  # (seg_id, new_length) - 살아남은 조각들의 최신 길이
        for s, l, sid in reinsert:
            if sid is None:
                sid = self.next_id
                self.next_id += 1
            self.starts.add(s)
            self.by_start[s] = (l, sid)
            trimmed.append((sid, l))

        return seg_id, removed_ids, trimmed


def build_and_run(events, capacity, group_size=GROUP_SIZE):
    """events: (ts, lba, size, rw) 리스트 (시간순 정렬되어 있어야 함).
    반환: (read_hits, read_total)"""
    live = LiveSegmentIndex()
    cache = OrderedDict()  # 순수 LRU (교수님 지적 반영: write는 hit ratio에 안 넣음)
    write_buffer = []

    read_hits = 0
    read_total = 0

    def evict_if_needed():
        if len(cache) >= capacity:
            cache.popitem(last=False)

    def cache_touch_insert(seg_id):
        if seg_id in cache:
            cache.move_to_end(seg_id)
        else:
            evict_if_needed()
            cache[seg_id] = True

    def flush_buffer():
        if not write_buffer:
            return
        chunk = sorted(set(write_buffer))
        write_buffer.clear()
        seg_start = chunk[0]
        seg_len = 0
        for prev, cur in zip(chunk, chunk[1:]):
            if cur == prev + 1:
                seg_len += 1
            else:
                _register(seg_start, seg_len)
                seg_start = cur
                seg_len = 0
        _register(seg_start, seg_len)

    def _register(start, length):
        seg_id, removed_ids, trimmed = live.insert(start, length)
        for rid in removed_ids:
            cache.pop(rid, None)  # 무효화된 옛 세그먼트는 캐시에서도 제거
        cache_touch_insert(seg_id)  # 새로 만들어진 세그먼트는 방금 썼으니 캐시에 올라감

    for ts, lba, size, rw in events:
        page = lba // PAGE_SECTORS
        if rw == "W":
            write_buffer.append(page)
            if len(write_buffer) >= group_size:
                flush_buffer()
        else:  # R
            seg_id = live.find(page)
            read_total += 1
            if seg_id is not None and seg_id in cache:
                read_hits += 1
                cache.move_to_end(seg_id)
            elif seg_id is not None:
                evict_if_needed()
                cache[seg_id] = True
            # seg_id가 None이면 (한 번도 안 쓰인 페이지) 집계에서 제외

    flush_buffer()  # 트레이스 끝에 남은 버퍼 처리
    return read_hits, read_total


def build_and_run_window(events, capacity, window, group_size=GROUP_SIZE):
    """LRU + LC(window) 버전. 캐시가 꽉 차면 '가장 오래된 것들' 중에서
    커버리지(길이)가 제일 작은 세그먼트를 제거. 세그먼트가 동적으로
    trim되니까 id_to_length를 계속 최신으로 유지해야 함."""
    import itertools

    live = LiveSegmentIndex()
    cache = OrderedDict()
    id_to_length = {}
    write_buffer = []

    read_hits = 0
    read_total = 0

    def evict_if_needed():
        if len(cache) >= capacity:
            candidates = list(itertools.islice(cache.items(), window))
            victim = min(candidates, key=lambda kv: id_to_length.get(kv[0], 0))[0]
            del cache[victim]

    def cache_touch_insert(seg_id):
        if seg_id in cache:
            cache.move_to_end(seg_id)
        else:
            evict_if_needed()
            cache[seg_id] = True

    def flush_buffer():
        if not write_buffer:
            return
        chunk = sorted(set(write_buffer))
        write_buffer.clear()
        seg_start = chunk[0]
        seg_len = 0
        for prev, cur in zip(chunk, chunk[1:]):
            if cur == prev + 1:
                seg_len += 1
            else:
                _register(seg_start, seg_len)
                seg_start = cur
                seg_len = 0
        _register(seg_start, seg_len)

    def _register(start, length):
        seg_id, removed_ids, trimmed = live.insert(start, length)
        for rid in removed_ids:
            cache.pop(rid, None)
            id_to_length.pop(rid, None)
        id_to_length[seg_id] = length
        for sid, l in trimmed:
            id_to_length[sid] = l
        cache_touch_insert(seg_id)

    for ts, lba, size, rw in events:
        page = lba // PAGE_SECTORS
        if rw == "W":
            write_buffer.append(page)
            if len(write_buffer) >= group_size:
                flush_buffer()
        else:  # R
            seg_id = live.find(page)
            read_total += 1
            if seg_id is not None and seg_id in cache:
                read_hits += 1
                cache.move_to_end(seg_id)
            elif seg_id is not None:
                evict_if_needed()
                cache[seg_id] = True

    flush_buffer()
    return read_hits, read_total


def build_and_run_page_level(events, capacity):
    """No Learned Index(페이지 단위) 버전. 세그먼트/버퍼링 없이, write가 오면
    그 즉시 해당 페이지 하나의 매핑이 캐시에 올라감 (압축 없음, 시간 순서는
    자동으로 지켜짐 - 페이지 하나짜리라 look-ahead 문제 자체가 없음).
    세그먼트 버전과 공정하게 비교하기 위해, 한 번도 안 쓰인 페이지에 대한
    read는 집계에서 제외 (seg_id=None과 동일한 처리)."""
    cache = OrderedDict()
    written = set()
    read_hits = 0
    read_total = 0

    for ts, lba, size, rw in events:
        page = lba // PAGE_SECTORS
        if rw == "W":
            written.add(page)
            if page in cache:
                cache.move_to_end(page)
            else:
                if len(cache) >= capacity:
                    cache.popitem(last=False)
                cache[page] = True
        else:  # R
            if page not in written:
                continue
            read_total += 1
            if page in cache:
                read_hits += 1
                cache.move_to_end(page)
            else:
                if len(cache) >= capacity:
                    cache.popitem(last=False)
                cache[page] = True

    return read_hits, read_total


def build_and_run_oracle(events, capacity, group_size=GROUP_SIZE):
    """Belady's MIN(Oracle) 정책. 트레이스 전체를 미리 알고 있다는 전제 하에,
    주어진 capacity에서 달성 가능한 read hit ratio의 이론적 최댓값을 계산.

    1차 패스: 캐시 없이 시간순으로 세그먼트만 만들면서, 각 read가 어떤 세그먼트
              id를 찾는지 이벤트 인덱스와 함께 기록 (세그먼트별 '미래에 읽히는 시점' 표)
    2차 패스: 진짜 캐시 시뮬레이션. 제거할 때 '다음 번 읽히는 시점이 제일 먼(또는
              다시는 안 읽히는) 세그먼트'를 내림 (힙 기반, lazy deletion)

    두 패스가 완전히 동일한 순서로 live.insert()를 호출하므로, 세그먼트 id
    시퀀스가 두 패스에서 정확히 일치함 (1차에서 만든 표를 2차에서 그대로 사용 가능)."""

    # ---------- 1차 패스: 세그먼트별 미래 read 위치 표 만들기 ----------
    live1 = LiveSegmentIndex()
    write_buffer1 = []
    read_positions_by_segid = {}  # seg_id -> [event_idx, ...] (오름차순)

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

    # ---------- 2차 패스: Oracle 캐시 시뮬레이션 ----------
    live2 = LiveSegmentIndex()
    write_buffer2 = []
    cache = set()
    heap = []  # (-next_read_idx, seg_id) 최대힙(음수 트릭)
    current_priority = {}  # seg_id -> 현재 유효한 next_read_idx (lazy deletion 판별용)

    read_hits = 0
    read_total = 0

    def next_read_index(seg_id, after_idx):
        lst = read_positions_by_segid.get(seg_id)
        if not lst:
            return float("inf")
        i = bisect.bisect_right(lst, after_idx)
        if i >= len(lst):
            return float("inf")
        return lst[i]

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
                touch(seg_id, idx)
            elif seg_id is not None:
                evict_if_needed()
                cache.add(seg_id)
                touch(seg_id, idx)

    flush_buffer2(len(events))
    return read_hits, read_total
