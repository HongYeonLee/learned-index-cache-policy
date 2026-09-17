# 길이 2~4 버킷의 hotness가 "골고루 뜨거움"인지 "소수 극단값이 끌어올림"인지 확인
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

bucket = [k for k in freq if 2 <= seg_lengths[k] + 1 <= 4]
freqs = sorted((freq[k] for k in bucket), reverse=True)
n = len(freqs)
total = sum(freqs)

print(f"길이 2~4 버킷: 세그먼트 {n}개, 총 접근 {total}회, 평균 {total/n:.2f}회")
print()
print("상위 몇 개가 전체 버킷 접근량의 몇 %를 차지하는지:")
for top_n in [5, 15, 50, 100, 500, 1000]:
    top_sum = sum(freqs[:top_n])
    print(f"  상위 {top_n:5d}개({top_n/n*100:5.2f}%의 세그먼트) -> 접근량 비중 {top_sum/total*100:.2f}%")

print()
print("빈도 분포:")
print(f"  최댓값: {freqs[0]}")
print(f"  중앙값(median): {freqs[n//2]}")
print(f"  최솟값: {freqs[-1]}")
below_median_avg = sum(freqs[n//2:]) / (n - n//2)
print(f"  중앙값 이하 세그먼트들의 평균: {below_median_avg:.2f}")

# 나머지(상위 15개 제외) 평균
rest = freqs[15:]
print(f"\n상위 15개(journal 관련 추정) 제외한 나머지 {len(rest)}개의 평균: {sum(rest)/len(rest):.2f}")
