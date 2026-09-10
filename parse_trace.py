# FIU IODedup trace parser
# format: [ts in ns] [pid] [process] [lba] [size in 512B blocks] [R/W] [major] [minor] [md5]

def parse_trace(path):
    events = []
    with open(path, "r") as f:
        for line in f:
            parts = line.split(None, 6)  # 뒤에 붙은 거대한 MD5 해시는 스캔하지 않고 버림
            if len(parts) < 6:
                continue
            ts = int(parts[0])
            lba = int(parts[3])
            size = int(parts[4])  # in 512B blocks
            rw = parts[5]  # 'R' or 'W'
            events.append((ts, lba, size, rw))
    return events


def parse_trace_multi(paths):
    events = []
    for p in paths:
        events.extend(parse_trace(p))
    events.sort(key=lambda e: e[0])  # 여러 날짜 파일을 timestamp 기준으로 합침
    return events


if __name__ == "__main__":
    import sys
    path = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
    events = parse_trace(path)
    print(f"총 {len(events)}개 이벤트 파싱됨")
    print("처음 5개:")
    for e in events[:5]:
        print(e)

    reads = sum(1 for e in events if e[3] == "R")
    writes = sum(1 for e in events if e[3] == "W")
    print(f"Read: {reads}, Write: {writes}")

    lbas = [e[1] for e in events]
    print(f"LBA 범위: {min(lbas)} ~ {max(lbas)}")
