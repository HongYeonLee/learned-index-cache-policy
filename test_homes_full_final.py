# homes 트레이스 최종 비교: NoLI-LRU / Oracle / LI-LRU / LI-LRU+LC(window n=1~512)
# capacity: 0.1, 0.3, 0.5, 0.7, 1.0, 3.0, 5.0 %
import glob
import sys
import time
from parse_trace import parse_trace_multi
from online_sim import (
    build_and_run,
    build_and_run_page_level,
    build_and_run_oracle,
    build_and_run_window,
    PAGE_SECTORS,
)

pattern = sys.argv[1] if len(sys.argv) > 1 else r"C:\Users\user\Downloads\homes\*.blkparse"
paths = sorted(glob.glob(pattern))

t0 = time.time()
events = parse_trace_multi(paths)
print(f"전체 이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)", flush=True)

unique_pages = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
print(f"유니크 페이지: {unique_pages}", flush=True)
print(flush=True)

fracs = [0.001, 0.003, 0.005, 0.007, 0.01, 0.03, 0.05]
capacities = [max(int(unique_pages * f), 1) for f in fracs]
windows = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512]

print("===== 1/2: NoLI-LRU / LI-LRU / Oracle =====", flush=True)
header = f"{'capacity(%)':>12} | {'1.NoLI-LRU':>10} | {'2.LI-LRU':>10} | {'3.Oracle':>10} | LRU/Oracle"
print(header, flush=True)

baselines = {}
for frac, c in zip(fracs, capacities):
    t0 = time.time()
    rh1, rt1 = build_and_run_page_level(events, c)
    ratio1 = rh1 / rt1 if rt1 else float("nan")
    t1 = time.time()
    rh2, rt2 = build_and_run(events, c)
    ratio2 = rh2 / rt2 if rt2 else float("nan")
    baselines[c] = ratio2
    t2 = time.time()
    rh3, rt3 = build_and_run_oracle(events, c)
    ratio3 = rh3 / rt3 if rt3 else float("nan")
    t3 = time.time()
    pct = ratio2 / ratio3 * 100 if ratio3 else float("nan")
    print(f"{frac*100:11.2f}% | {ratio1:10.4f} | {ratio2:10.4f} | {ratio3:10.4f} | {pct:7.1f}%   "
          f"(NoLI {t1-t0:.0f}s, LI {t2-t1:.0f}s, Oracle {t3-t2:.0f}s)", flush=True)

print(flush=True)
print("===== 2/2: LI-LRU+LC(window n=1~512) =====", flush=True)
header2 = "n(window)" + "".join(f" | cap={f*100:>4.1f}%" for f in fracs)
print(header2, flush=True)
print("   1(LRU)" + "".join(f" |  {baselines[c]:.4f} " for c in capacities), flush=True)
for w in windows:
    if w == 1:
        continue
    row = []
    t0 = time.time()
    for c in capacities:
        rh, rt = build_and_run_window(events, c, w)
        row.append(rh / rt if rt else float("nan"))
    print(f"{w:9d}" + "".join(f" |  {v:.4f} " for v in row) + f"   ({time.time()-t0:.0f}s)", flush=True)
