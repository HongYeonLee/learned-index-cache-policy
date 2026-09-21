# MSR Cambridge 트레이스 파서 (FIU와 포맷이 다름: gzip CSV)
# 포맷: Timestamp,Hostname,DiskNumber,Type(Read/Write),Offset(byte),Size(byte),ResponseTime
import gzip


def parse_msr_trace(path):
    """반환: (ts, lba, size, rw) 리스트. lba/size는 FIU와 동일하게 512B 섹터 단위로 맞춤
    (parse_trace.py의 결과와 같은 형태라서 기존 online_sim.py를 그대로 재사용 가능)."""
    events = []
    with gzip.open(path, "rt") as f:
        for line in f:
            parts = line.rstrip("\n").split(",")
            if len(parts) < 6:
                continue
            ts = int(parts[0])
            rw = "R" if parts[3] == "Read" else "W"
            offset_bytes = int(parts[4])
            size_bytes = int(parts[5])
            lba = offset_bytes // 512
            size = max(size_bytes // 512, 1)
            events.append((ts, lba, size, rw))
    return events


def parse_msr_trace_multi(paths):
    events = []
    for p in paths:
        events.extend(parse_msr_trace(p))
    events.sort(key=lambda e: e[0])
    return events


if __name__ == "__main__":
    import sys
    path = sys.argv[1]
    events = parse_msr_trace(path)
    print(f"이벤트 수: {len(events)}")
    r = sum(1 for e in events if e[3] == "R")
    w = sum(1 for e in events if e[3] == "W")
    print(f"R={r} ({r/len(events)*100:.1f}%), W={w} ({w/len(events)*100:.1f}%)")
