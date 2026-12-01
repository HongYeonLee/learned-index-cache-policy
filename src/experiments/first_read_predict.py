# How well can features known at creation time predict that a write-created segment gets read later?
# Features use past events only. The joint table is learned on segments created in the first half of
# the trace and evaluated on the second half.
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor

from audit_common import load
from online_sim import LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE


def bk(v, edges):
    i = 0
    for e in edges:
        if v >= e:
            i += 1
    return i


FEATS = {
    "length": (lambda f: f["L"], (1, 4, 16, 64), ["L=0", "1-3", "4-15", "16-63", "64+"]),
    "page_read_before": (lambda f: f["rb"], (1,), ["no", "yes"]),
    "since_last_read": (lambda f: f["rec"], (1, 2, 3, 4), ["never", ">=1M", "100k-1M", "10k-100k", "<10k"]),
    "region_reads": (lambda f: f["reg"], (1, 4, 16, 64), ["0", "1-3", "4-15", "16-63", "64+"]),
    "prior_writes": (lambda f: f["w"], (1, 2, 4, 16), ["0", "1", "2-3", "4-15", "16+"]),
    "flush_segments": (lambda f: f["fs"], (4, 16, 64), ["1-3", "4-15", "16-63", "64+"]),
}


def auc(cnt):
    """cnt: ordered list of (neg, pos). P(pos bucket > neg bucket), ties .5"""
    below = conc = 0.0
    P = N = 0
    for n, p in cnt:
        conc += p * (below + n / 2)
        below += n
        P += p
        N += n
    return conc / (P * N) if P and N else float("nan")


def job(t):
    ev = load(t)
    n_ev = len(ev)
    live, buf = LiveSegmentIndex(), []
    rc, lr, wc, reg = {}, {}, {}, defaultdict(int)
    info = {}       # created id -> (feature bucket tuple, half, created_idx)
    owner = {}
    first_read = {}

    def fl(idx):
        if not buf:
            return
        ch = sorted(set(buf))
        buf.clear()
        segs = []
        s, l = ch[0], 0
        for p, q in zip(ch, ch[1:]):
            if q == p + 1:
                l += 1
            else:
                segs.append((s, l))
                s, l = q, 0
        segs.append((s, l))
        fs = len(segs)
        half = 0 if idx < n_ev // 2 else 1
        for s, l in segs:
            rng = range(s, s + l + 1)
            rb = 0
            last = -1
            wsum = 0
            for p in rng:
                if p in rc:
                    rb = 1
                    last = max(last, lr[p])
                wsum += wc.get(p, 0)
            d = idx - last
            rec = 0 if last < 0 else (1 if d >= 1000000 else 2 if d >= 100000 else 3 if d >= 10000 else 4)
            r_ = sum(reg[x] for x in range(s // 256, (s + l) // 256 + 1) if x in reg)
            f = dict(L=l, rb=rb, rec=rec, reg=r_, w=wsum / (l + 1), fs=fs)
            key = tuple(bk(g(f), e) for g, e, _ in FEATS.values())
            k, removed, trimmed = live.insert(s, l)
            info[k] = (key, half, idx)
            sib = None
            for sid, _ln, is_new in trimmed:
                if is_new:
                    if sib is not None:
                        owner[sid] = owner.get(sib, sib)
                else:
                    sib = sid
        for p in ch:
            wc[p] = wc.get(p, 0) + 1

    for idx, (ts, lba, size, op) in enumerate(ev):
        sp, ep = lba // PAGE_SECTORS, (lba + max(size, 1) - 1) // PAGE_SECTORS
        if op == "W":
            buf.extend(range(sp, ep + 1))
            if len(buf) >= GROUP_SIZE:
                fl(idx)
        else:
            for p in range(sp, ep + 1):
                k = live.find(p)
                if k is not None:
                    o = owner.get(k, k)
                    if o not in first_read:
                        first_read[o] = idx
                rc[p] = rc.get(p, 0) + 1
                lr[p] = idx
                reg[p // 256] += 1
    fl(n_ev)

    out = [f"===== {t}: created={len(info)} read={len(first_read)} ({len(first_read)/len(info)*100:.2f}%)"]
    # delay from creation to first read
    delays = Counter()
    for o, i in first_read.items():
        if o in info:
            delays[bk(i - info[o][2], (1000, 10000, 100000, 1000000))] += 1
    tot = sum(delays.values())
    out.append("  생성→첫 read 이벤트 수: " + " ".join(f"{n}={delays[i]/tot*100:.1f}%" for i, n in enumerate(["<1k", "1k-10k", "10k-100k", "100k-1M", ">=1M"])))
    # marginals
    marg = [defaultdict(lambda: [0, 0]) for _ in FEATS]
    joint = {0: defaultdict(lambda: [0, 0]), 1: defaultdict(lambda: [0, 0])}
    for k, (key, half, _) in info.items():
        y = int(k in first_read)
        for i, b in enumerate(key):
            marg[i][b][y] += 1
        joint[half][key][y] += 1
    for i, (name, (g, e, labels)) in enumerate(FEATS.items()):
        rows = [tuple(marg[i][b]) for b in range(len(labels))]
        a = auc(rows)
        cells = " | ".join(f"{labels[b]}: n={sum(rows[b])} P={rows[b][1]/sum(rows[b])*100:.2f}%" for b in range(len(labels)) if sum(rows[b]))
        out.append(f"  {name}: AUC={a:.3f}  {cells}")
    # learned joint score: train first half, test second half
    train, test = joint[0], joint[1]
    p_all = (sum(v[1] for v in train.values()) + 1) / (sum(sum(v) for v in train.values()) + 2)
    score = {k: (train[k][1] + 2 * p_all) / (sum(train[k]) + 2) if k in train else p_all for k in test}
    order = sorted(test, key=lambda k: -score[k])
    T = sum(sum(test[k]) for k in test)
    P = sum(test[k][1] for k in test)
    a = auc([tuple(test[k]) for k in sorted(test, key=lambda k: score[k])])
    out.append(f"  결합 예측(앞 절반 학습, 뒤 절반 평가): test segments={T} read={P} ({P/max(T,1)*100:.2f}%) AUC={a:.3f}")
    for budget in (.01, .05, .1, .2, .5):
        need = T * budget
        got_n = got_p = 0.0
        for k in order:
            n = sum(test[k])
            take = min(n, need - got_n)
            if take <= 0:
                break
            got_n += take
            got_p += test[k][1] * take / n
        out.append(f"    상위 {budget*100:.0f}% 선택: 전체 read 세그먼트 중 {got_p/max(P,1)*100:.1f}% 포착, 정밀도 {got_p/max(got_n,1)*100:.2f}%")
    return "\n".join(out)


if __name__ == "__main__":
    with ProcessPoolExecutor(3) as ex:
        for r in ex.map(job, ("homes", "hm_0", "proj_3")):
            print(r, flush=True)
