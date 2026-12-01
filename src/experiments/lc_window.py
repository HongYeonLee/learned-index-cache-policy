# LC hit ratio as the candidate window grows from near-LRU to the whole cache (pure LC).
from concurrent.futures import ProcessPoolExecutor
from audit_common import load, PUBLISHED_CAP
import online_sim


def job(a):
    t, w = a
    h, tot = online_sim.build_and_run_window(load(t), PUBLISHED_CAP[t], w)
    return t, w, h / tot


if __name__ == "__main__":
    jobs = [(t, w) for t in ("proj_3", "hm_0") for w in (1, 16, 64, PUBLISHED_CAP[t] // 2, PUBLISHED_CAP[t])]
    with ProcessPoolExecutor(10) as ex:
        for t, w, r in ex.map(job, jobs):
            print(f"{t} cap={PUBLISHED_CAP[t]} window={w} ({w/PUBLISHED_CAP[t]*100:.1f}% of cache) ratio={r:.4f}", flush=True)
