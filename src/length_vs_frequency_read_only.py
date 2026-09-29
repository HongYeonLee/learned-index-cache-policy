# length_vs_frequency.py의 read 전용 버전 - write 빼고 read만으로 길이별 hotness 재확인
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

# read 이벤트만 골라서 세그먼트별 접근빈도 카운트
read_seg_keys = [seg_index.find(p) for (ts, p, rw) in pages if rw == "R"]
freq = Counter(k for k in read_seg_keys if k is not None)
lengths = {k: seg_lengths[k] + 1 for k in freq}

n = len(freq)
mean_len = sum(lengths.values()) / n
mean_freq = sum(freq.values()) / n
cov = sum((lengths[k] - mean_len) * (freq[k] - mean_freq) for k in freq) / n
std_len = (sum((lengths[k] - mean_len) ** 2 for k in freq) / n) ** 0.5
std_freq = (sum((freq[k] - mean_freq) ** 2 for k in freq) / n) ** 0.5
corr = cov / (std_len * std_freq) if std_len > 0 and std_freq > 0 else float("nan")

print(f"read로 실제 조회된 유니크 세그먼트 수: {n}")
print(f"read 기준 길이-접근빈도 피어슨 상관계수: {corr:.4f}")
print()

buckets = [(1, 1), (2, 4), (5, 16), (17, 64), (65, 256), (257, 10**9)]
total_hits = sum(freq.values())
print(f"{'길이 구간':>12} | {'세그먼트 수':>10} | {'평균 read빈도':>13} | {'전체 read 중 비중':>15}")
for lo, hi in buckets:
    keys_in_bucket = [k for k in freq if lo <= lengths[k] <= hi]
    if not keys_in_bucket:
        continue
    cnt = len(keys_in_bucket)
    total_freq = sum(freq[k] for k in keys_in_bucket)
    avg_freq = total_freq / cnt
    share = total_freq / total_hits * 100
    label = f"{lo}~{hi if hi < 10**9 else '∞'}"
    print(f"{label:>12} | {cnt:10d} | {avg_freq:13.2f} | {share:14.2f}%")
