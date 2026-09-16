# "세그먼트 길이"와 "그 세그먼트의 실제 접근 빈도(hotness)"가 반비례하는지 검증
import glob
import sys
from collections import Counter
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import SegmentIndex

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

events = parse_trace_multi(paths)
pages = to_pages(events)
segments = build_segments(pages, GROUP_SIZE)
seg_index = SegmentIndex(segments)
seg_lengths = {i: l for i, (s, l) in enumerate(seg_index.segments)}

all_page_ids = [p for (ts, p, rw) in pages]
seg_keys = [seg_index.find(p) for p in all_page_ids]

freq = Counter(k for k in seg_keys if k is not None)
lengths = {k: seg_lengths[k] + 1 for k in freq}  # 세그먼트가 커버하는 페이지 수

n = len(freq)
mean_len = sum(lengths.values()) / n
mean_freq = sum(freq.values()) / n
cov = sum((lengths[k] - mean_len) * (freq[k] - mean_freq) for k in freq) / n
std_len = (sum((lengths[k] - mean_len) ** 2 for k in freq) / n) ** 0.5
std_freq = (sum((freq[k] - mean_freq) ** 2 for k in freq) / n) ** 0.5
corr = cov / (std_len * std_freq)

print(f"유니크 세그먼트 수: {n}")
print(f"길이-접근빈도 피어슨 상관계수: {corr:.4f}  (음수면 '짧을수록 자주 쓰임'을 의미)")
print()

buckets = [(1, 1), (2, 4), (5, 16), (17, 64), (65, 256), (257, 10**9)]
print(f"{'길이 구간':>12} | {'세그먼트 수':>10} | {'평균 접근빈도':>12} | {'전체 접근 중 비중':>14}")
total_hits = sum(freq.values())
for lo, hi in buckets:
    keys_in_bucket = [k for k in freq if lo <= lengths[k] <= hi]
    if not keys_in_bucket:
        continue
    cnt = len(keys_in_bucket)
    total_freq = sum(freq[k] for k in keys_in_bucket)
    avg_freq = total_freq / cnt
    share = total_freq / total_hits * 100
    label = f"{lo}~{hi if hi < 10**9 else '∞'}"
    print(f"{label:>12} | {cnt:10d} | {avg_freq:12.2f} | {share:13.2f}%")
