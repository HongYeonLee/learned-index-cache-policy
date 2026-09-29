# 가장 hot한 세그먼트들이 실제로 어떤 프로세스가, R/W 어느 쪽으로 접근하는지 확인
# (저널 데몬 가설이 맞는지 실측으로 검증)
import glob
import sys
from collections import Counter, defaultdict
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import SegmentIndex

PAGE_SECTORS = 8


def parse_with_process(path):
    events = []
    with open(path, "r") as f:
        for line in f:
            parts = line.split(None, 6)
            if len(parts) < 6:
                continue
            ts = int(parts[0])
            process = parts[2]
            lba = int(parts[3])
            rw = parts[5]
            events.append((ts, process, lba, rw))
    return events


def parse_with_process_multi(paths):
    events = []
    for p in paths:
        events.extend(parse_with_process(p))
    events.sort(key=lambda e: e[0])
    return events


pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

events = parse_with_process_multi(paths)  # (ts, process, lba, rw)

# 세그먼트는 write 시퀀스만으로 만들어짐 (build_segments가 요구하는 (ts,page,rw) 형태로 변환)
write_pages_seq = [(ts, lba // PAGE_SECTORS, rw) for (ts, process, lba, rw) in events]
segments = build_segments(write_pages_seq, GROUP_SIZE)
seg_index = SegmentIndex(segments)
seg_lengths = {i: l for i, (s, l) in enumerate(seg_index.segments)}

freq = Counter()
proc_rw_count = defaultdict(Counter)  # seg_key -> Counter[(process, rw)]

for ts, process, lba, rw in events:
    page = lba // PAGE_SECTORS
    k = seg_index.find(page)
    if k is None:
        continue
    freq[k] += 1
    proc_rw_count[k][(process, rw)] += 1

top_segments = freq.most_common(15)
print(f"{'seg_id':>8} {'length':>7} {'총접근':>8}  process:rw 분포 (상위)")
for seg_id, cnt in top_segments:
    length = seg_lengths[seg_id] + 1
    breakdown = proc_rw_count[seg_id].most_common(3)
    breakdown_str = ", ".join(f"{p}:{rw}={c}" for (p, rw), c in breakdown)
    print(f"{seg_id:8d} {length:7d} {cnt:8d}  {breakdown_str}")

print()
total_r = sum(1 for _, _, _, rw in events if rw == "R")
total_w = sum(1 for _, _, _, rw in events if rw == "W")
print(f"전체 이벤트 중 R={total_r}, W={total_w}")

# 상위 15개 hot 세그먼트에 대한 R/W 합계
top_ids = set(sid for sid, _ in top_segments)
top_r = sum(c for sid in top_ids for (p, rw), c in proc_rw_count[sid].items() if rw == "R")
top_w = sum(c for sid in top_ids for (p, rw), c in proc_rw_count[sid].items() if rw == "W")
print(f"상위 15개 hot 세그먼트 내에서 R={top_r}, W={top_w}")
