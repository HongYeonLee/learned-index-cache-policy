# Regenerate the Nov 4 experiment logs (correlation at published vs true 0.1% capacity, LC window, SLRU length,
# length-given-frequency, extra policies, WQ-SLRU sweep, first-read analyses) into results/logs/.
# Jobs run one after another; scripts that take a worker count get a small one to bound memory (homes ~ several GB/process).
import os
import subprocess
import sys

from audit_common import LOG_DIR

HERE = os.path.dirname(os.path.abspath(__file__))
env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONDONTWRITEBYTECODE="1")
CAPS = {"proj_3": (498, 1533), "hm_0": (390, 610), "homes": (1684, 4542)}   # (published, true 0.1%)

JOBS = []
for n, (old, true) in CAPS.items():
    JOBS += [(["audit_corr2.py", n, str(old), "published_cap"], "nov4_corr_published_vs_true_cap.log"),
             (["audit_corr2.py", n, str(true), "true_0.1pct"], "nov4_corr_published_vs_true_cap.log")]
    JOBS += [(["audit_sim.py", n, "base", p, str(true)], "nov4_true_cap_main_policies.tsv")
             for p in ("LRU", "LFU", "SLRU", "Oracle")]
JOBS += [
    (["lc_window.py"], "nov4_lc_window.log"),
    (["slru_len.py", "proj_3,hm_0", "4"], "nov4_slru_length.log"),
    (["slru_len.py", "homes", "2"], "nov4_slru_length.log"),
    (["len_given_freq.py"], "nov4_length_given_freq.log"),
    (["more_policies.py", "proj_3,hm_0", "6"], "nov4_more_policies.log"),
    (["more_policies.py", "homes", "2"], "nov4_more_policies.log"),
    (["wq_sweep.py", "proj_3,hm_0", "6"], "nov4_wq_slru_sweep.log"),
    (["wq_sweep.py", "homes", "2"], "nov4_wq_slru_sweep.log"),
    (["created_read.py"], "nov4_created_read.log"),
    (["miss_breakdown.py"], "nov4_miss_breakdown.log"),
    (["first_read_predict.py"], "nov4_first_read_predict.log"),
    (["wq_occupancy.py"], "nov4_wq_occupancy.log"),
]

if __name__ == "__main__":
    for args, out in JOBS:
        r = subprocess.run([sys.executable, *args], cwd=HERE, env=env, capture_output=True, text=True, encoding="utf-8")
        with open(os.path.join(LOG_DIR, out), "a", encoding="utf-8") as f:
            f.write(r.stdout)
            if r.returncode:
                f.write(f"ERROR {args}: {r.stderr[-1500:]}\n")
        print("done" if r.returncode == 0 else "FAILED", args, flush=True)
    print("ALL DONE", flush=True)
