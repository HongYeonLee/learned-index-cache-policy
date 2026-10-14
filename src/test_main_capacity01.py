# 교수님 피드백 반영 후 메인 비교 재실행
# - capacity 0.1% 고정 (피드백 1번)
# - 정책: NoLI-LRU(베이스라인) / LI-LRU / LI-LFU / SLRU / Oracle 만 사용 (피드백 4번)
# - online_sim.py의 size(멀티 페이지) 처리 수정 반영 후 재측정
import glob
import time
from parse_trace import parse_trace_multi
from parse_msr_trace import parse_msr_trace_multi
from online_sim import (
    build_and_run,
    build_and_run_page_level,
    build_and_run_lfu,
    build_and_run_slru,
    build_and_run_oracle,
    PAGE_SECTORS,
)

FRAC = 0.001  # capacity 0.1% 고정

TRACES = [
    ("homes", "fiu", sorted(glob.glob(r"C:\Users\user\Downloads\homes\*.blkparse"))),
    ("proj_3", "msr", [r"C:\Users\user\Downloads\MSR-Cambridge\proj_3.csv.gz"]),
    ("hm_0", "msr", [r"C:\Users\user\Downloads\MSR-Cambridge\hm_0.csv.gz"]),
]

for name, kind, paths in TRACES:
    print(f"===== {name} =====", flush=True)
    t0 = time.time()
    events = (parse_trace_multi if kind == "fiu" else parse_msr_trace_multi)(paths)
    print(f"이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)", flush=True)

    unique_pages = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
    capacity = max(int(unique_pages * FRAC), 1)
    print(f"유니크 페이지: {unique_pages}, capacity(0.1%): {capacity}", flush=True)

    results = {}
    for pname, fn in [
        ("NoLI-LRU", build_and_run_page_level),
        ("LI-LRU", build_and_run),
        ("LI-LFU", build_and_run_lfu),
        ("SLRU", build_and_run_slru),
        ("Oracle", build_and_run_oracle),
    ]:
        t0 = time.time()
        h, t = fn(events, capacity)
        results[pname] = h / t if t else float("nan")
        print(f"  {pname:10s}: hit={h:>8d} total={t:>8d} ratio={results[pname]:.4f}  ({time.time()-t0:.0f}s)", flush=True)

    print(f"  SLRU vs LRU: {(results['SLRU']/results['LI-LRU']-1)*100:+.1f}%  |  "
          f"SLRU vs LFU: {(results['SLRU']/results['LI-LFU']-1)*100:+.1f}%  |  "
          f"LRU/Oracle: {results['LI-LRU']/results['Oracle']*100:.1f}%", flush=True)
    print(flush=True)

print("DONE", flush=True)
