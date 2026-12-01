# Trace and segment profile: what fraction of the workload the published metric actually covers.
import sys
from collections import Counter
from audit_common import load, PUBLISHED_CAP
from online_sim import LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE

name = sys.argv[1]
ev = load(name)
rw = Counter(e[3] for e in ev)
print(f"[{name}] events={len(ev)} rw_values={dict(rw)}")
order_ok = all(ev[i][0] <= ev[i + 1][0] for i in range(len(ev) - 1))
print(f"  timestamps sorted={order_ok}")

sz_r, sz_w = Counter(), Counter()
first_pages, all_pages = set(), set()
read_ev_pages = write_ev_pages = 0
for ts, lba, size, op in ev:
    sp = lba // PAGE_SECTORS
    ep = (lba + max(size, 1) - 1) // PAGE_SECTORS
    n = ep - sp + 1
    first_pages.add(sp)
    all_pages.update(range(sp, ep + 1))
    if op == "W":
        sz_w[n] += 1
        write_ev_pages += n
    else:
        sz_r[n] += 1
        read_ev_pages += n
print(f"  write share: by events={rw['W']/len(ev)*100:.1f}% by pages={write_ev_pages/(write_ev_pages+read_ev_pages)*100:.1f}%")
print(f"  pages: read={read_ev_pages} write={write_ev_pages}")
print(f"  unique pages first-page-only={len(first_pages)} all-pages={len(all_pages)} "
      f"-> capacity {int(len(first_pages)*.001)} vs {int(len(all_pages)*.001)}")
print(f"  read req size top: {sz_r.most_common(6)} max={max(sz_r) if sz_r else 0}")
print(f"  write req size top: {sz_w.most_common(6)} max={max(sz_w) if sz_w else 0}")

# replay segment formation exactly as online_sim
live = LiveSegmentIndex()
buf = []
buf_set = set()
flushes = 0
seg_lens = Counter()
segs_created = cross256 = splits = full_removed = 0
pieces_if_cut256 = 0
live_samples = []
read_page_no_seg = read_page_seg = read_page_in_buf_stale = read_page_in_buf_noseg = 0
dup_in_buffer = 0
reads_ev_total = reads_ev_with_seg = 0


def register(s, l):
    global segs_created, cross256, splits, full_removed, pieces_if_cut256
    sid, removed, trimmed = live.insert(s, l)
    segs_created += 1
    seg_lens[l + 1] += 1
    if s // 256 != (s + l) // 256:
        cross256 += 1
    pieces_if_cut256 += (s + l) // 256 - s // 256 + 1
    full_removed += len(removed)
    splits += sum(1 for t in trimmed if t[2])


def flush():
    global flushes
    if not buf:
        return
    flushes += 1
    chunk = sorted(set(buf))
    buf.clear()
    buf_set.clear()
    s, l = chunk[0], 0
    for p, c in zip(chunk, chunk[1:]):
        if c == p + 1:
            l += 1
        else:
            register(s, l)
            s, l = c, 0
    register(s, l)
    live_samples.append(len(live.by_start))


for ts, lba, size, op in ev:
    sp = lba // PAGE_SECTORS
    ep = (lba + max(size, 1) - 1) // PAGE_SECTORS
    if op == "W":
        for p in range(sp, ep + 1):
            if p in buf_set:
                dup_in_buffer += 1
            buf.append(p)
            buf_set.add(p)
        if len(buf) >= GROUP_SIZE:
            flush()
    else:
        reads_ev_total += 1
        any_seg = False
        for p in range(sp, ep + 1):
            seg = live.find(p)
            if p in buf_set:
                if seg is None:
                    read_page_in_buf_noseg += 1
                else:
                    read_page_in_buf_stale += 1
            if seg is None:
                read_page_no_seg += 1
            else:
                read_page_seg += 1
                any_seg = True
        reads_ev_with_seg += any_seg
flush()

tot = read_page_seg + read_page_no_seg
print(f"  read pages counted in denominator={read_page_seg} excluded(no segment)={read_page_no_seg} "
      f"covered={read_page_seg/tot*100:.1f}% ; read events with any segment={reads_ev_with_seg}/{reads_ev_total}")
print(f"  read pages found in write buffer: stale-seg-counted={read_page_in_buf_stale} no-seg={read_page_in_buf_noseg} "
      f"({read_page_in_buf_stale/max(read_page_seg,1)*100:.2f}% of denominator)")
print(f"  flushes={flushes} write pages duplicated within buffer={dup_in_buffer} "
      f"({dup_in_buffer/max(write_ev_pages,1)*100:.1f}%)")
print(f"  segments created={segs_created} avg_len={sum(k*v for k,v in seg_lens.items())/segs_created:.2f} "
      f"singletons={seg_lens[1]/segs_created*100:.1f}% max_len={max(seg_lens)} >256pages={sum(v for k,v in seg_lens.items() if k>256)}")
print(f"  created crossing 256-LPA group={cross256} ({cross256/segs_created*100:.1f}%), "
      f"segment count if cut at group boundary={pieces_if_cut256} (+{(pieces_if_cut256/segs_created-1)*100:.1f}%)")
print(f"  two-sided splits={splits} ({splits/segs_created*100:.1f}% of creations) full_removed={full_removed}")
s = sorted(live_samples)
cap = PUBLISHED_CAP[name]
print(f"  live segments: median={s[len(s)//2]} p90={s[int(len(s)*.9)]} max={s[-1]} final={len(live.by_start)}; "
      f"published capacity={cap} -> capacity/median_live={cap/max(s[len(s)//2],1)*100:.2f}%")
print(f"  live covered pages final={sum(v[0]+1 for v in live.by_start.values())}")
