import glob
import sys
import time
from parse_trace import parse_trace_multi
from online_sim import build_and_run, build_and_run_window, PAGE_SECTORS

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

t0 = time.time()
events = parse_trace_multi(paths)
print(f"전체 이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)")

unique_pages = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
print(f"유니크 페이지: {unique_pages}")

fracs = [0.001, 0.005, 0.01, 0.03]
capacities = [max(int(unique_pages * f), 1) for f in fracs]
windows = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512]

baselines = {}
for c in capacities:
    t0 = time.time()
    rh, rt = build_and_run(events, c)
    baselines[c] = rh / rt if rt else float("nan")
    print(f"baseline LI-LRU capacity={c}: {baselines[c]:.4f} ({time.time()-t0:.1f}초)")

print()
header = "n(window)" + "".join(f" | cap={f*100:>4.1f}%" for f in fracs)
print(header)
print("   1(LRU)" + "".join(f" | {baselines[c]:.4f}" for c in capacities))
for w in windows:
    if w == 1:
        continue
    row = []
    t0 = time.time()
    for c in capacities:
        rh, rt = build_and_run_window(events, c, w)
        row.append(rh / rt if rt else float("nan"))
    print(f"{w:9d}" + "".join(f" | {v:.4f}" for v in row) + f"   ({time.time()-t0:.1f}초)")
