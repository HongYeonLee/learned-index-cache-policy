# 아주 단순화된 learned index 세그먼트 빌더
# LeaFTL/LearnedFTL 논문의 핵심 아이디어만 축약:
#  - write 요청들을 일정 개수(GROUP_SIZE)씩 묶어서 버퍼로 본다 (SSD의 data buffer 흉내)
#  - 버퍼 안에서 LBA(=페이지 번호) 기준으로 정렬한다
#    -> out-of-place write 특성상 정렬 후 순서대로 flash에 쓰이면 PPA도 순차적으로 증가한다고 가정
#  - 정렬된 페이지 번호가 1씩 연속으로 증가하는 구간을 찾아 하나의 세그먼트로 묶는다
#    -> 세그먼트 = (시작 페이지, 길이) 만으로 표현 가능 (기울기가 항상 1인 accurate segment만 다룸)

from parse_trace import parse_trace

PAGE_SECTORS = 8  # 이 트레이스에서 관측된 요청 크기(8 * 512B = 4096B = 1 flash page)
GROUP_SIZE = 256   # LeaFTL 논문 기본값과 동일 (한 그룹이 커버하는 write 개수)


def to_pages(events):
    return [(ts, lba // PAGE_SECTORS, rw) for (ts, lba, size, rw) in events]


def build_segments(page_events, group_size=GROUP_SIZE):
    """write 이벤트들로부터 learned index 세그먼트 목록을 만든다.
    반환: [(start_page, length)] 리스트. length=0이면 페이지 1개짜리 segment.
    """
    writes = [p for (ts, p, rw) in page_events if rw == "W"]
    segments = []
    for i in range(0, len(writes), group_size):
        chunk = sorted(set(writes[i:i + group_size]))
        if not chunk:
            continue
        seg_start = chunk[0]
        seg_len = 0
        for prev, cur in zip(chunk, chunk[1:]):
            if cur == prev + 1:
                seg_len += 1
            else:
                segments.append((seg_start, seg_len))
                seg_start = cur
                seg_len = 0
        segments.append((seg_start, seg_len))
    return segments


if __name__ == "__main__":
    import sys
    path = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
    events = parse_trace(path)
    pages = to_pages(events)
    segments = build_segments(pages)

    total_pages_covered = sum(l + 1 for (s, l) in segments)
    unique_write_pages = len(set(p for (ts, p, rw) in pages if rw == "W"))
    avg_len = total_pages_covered / len(segments) if segments else 0

    print(f"write 페이지 수(유니크): {unique_write_pages}")
    print(f"생성된 세그먼트 수: {len(segments)}")
    print(f"세그먼트당 평균 커버 페이지 수: {avg_len:.2f}")
    print(f"압축률(페이지 수 / 세그먼트 수): {unique_write_pages / len(segments):.2f}x")
