# Audit-only helpers. Imports the project's parsers and LiveSegmentIndex unmodified.
import glob
import os
import pickle
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_SRC = os.path.dirname(HERE)                  # src/
REPO_ROOT = os.path.dirname(REPO_SRC)
sys.path.insert(0, REPO_SRC)
sys.dont_write_bytecode = True

from parse_trace import parse_trace_multi      # noqa: E402
from parse_msr_trace import parse_msr_trace_multi  # noqa: E402

# parsed events are cached as pickles (hundreds of MB, git-ignored)
CACHE_DIR = os.path.join(REPO_ROOT, "cache", "events")
LOG_DIR = os.path.join(REPO_ROOT, "results", "logs")
TRACES = {
    "homes": ("fiu", lambda: sorted(glob.glob(r"C:\Users\user\Downloads\homes\*.blkparse"))),
    "proj_3": ("msr", lambda: [r"C:\Users\user\Downloads\MSR-Cambridge\proj_3.csv.gz"]),
    "hm_0": ("msr", lambda: [r"C:\Users\user\Downloads\MSR-Cambridge\hm_0.csv.gz"]),
}
for _n in ("hm_1", "mds_0", "mds_1", "prn_0", "prn_1", "prxy_0"):
    TRACES[_n] = ("msr", lambda _n=_n: [rf"C:\Users\user\Downloads\MSR-Cambridge\{_n}.csv.gz"])
# capacity values exactly as used for results_main_capacity01_final.txt
PUBLISHED_CAP = {"homes": 1684, "proj_3": 498, "hm_0": 390}


def load(name):
    os.makedirs(CACHE_DIR, exist_ok=True)
    p = os.path.join(CACHE_DIR, name + ".pkl")
    if os.path.exists(p):
        with open(p, "rb") as f:
            return pickle.load(f)
    kind, paths = TRACES[name]
    ev = (parse_trace_multi if kind == "fiu" else parse_msr_trace_multi)(paths())
    with open(p, "wb") as f:
        pickle.dump(ev, f, protocol=pickle.HIGHEST_PROTOCOL)
    return ev
