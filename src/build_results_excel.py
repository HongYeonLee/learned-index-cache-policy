# 교수님 피드백 7번: 지금까지 결과물을 엑셀로 정리(그래프 포함)
# 데이터 출처:
#   - results/results_main_capacity01_final.txt (NoLI/LRU/LFU/SLRU/Oracle, capacity 0.1%)
#   - results/results_correlation_capacity01.txt (Oracle 기반 상관관계, capacity 0.1%)
import openpyxl
from openpyxl.chart import BarChart, Reference
from openpyxl.styles import Font, Alignment, PatternFill

wb = openpyxl.Workbook()

HEADER_FILL = PatternFill(start_color="DDEBF7", end_color="DDEBF7", fill_type="solid")
HEADER_FONT = Font(bold=True)


def style_header(ws, row, ncols):
    for c in range(1, ncols + 1):
        cell = ws.cell(row=row, column=c)
        cell.font = HEADER_FONT
        cell.fill = HEADER_FILL
        cell.alignment = Alignment(horizontal="center")


# ========== 시트 1: 메인 정책 비교 (capacity 0.1%) ==========
ws1 = wb.active
ws1.title = "메인비교"

main_data = {
    "homes":  {"NoLI-LRU": 0.0021, "LI-LRU": 0.7478, "LI-LFU": 0.7489, "SLRU": 0.7516, "Oracle": 0.8239,
               "write_ratio": 95.9},
    "proj_3": {"NoLI-LRU": 0.3313, "LI-LRU": 0.9893, "LI-LFU": 0.9890, "SLRU": 0.9895, "Oracle": 0.9940,
               "write_ratio": 5.2},
    "hm_0":   {"NoLI-LRU": 0.3442, "LI-LRU": 0.8120, "LI-LFU": 0.8138, "SLRU": 0.8173, "Oracle": 0.8616,
               "write_ratio": 64.5},
}

ws1.append(["트레이스", "write 비율(%)", "NoLI-LRU", "LI-LRU", "LI-LFU", "SLRU", "Oracle",
            "SLRU vs LRU(%)", "SLRU vs LFU(%)", "LRU/Oracle(%)"])
style_header(ws1, 1, 10)
for name, d in main_data.items():
    slru_vs_lru = (d["SLRU"] / d["LI-LRU"] - 1) * 100
    slru_vs_lfu = (d["SLRU"] / d["LI-LFU"] - 1) * 100
    lru_vs_oracle = d["LI-LRU"] / d["Oracle"] * 100
    ws1.append([name, d["write_ratio"], d["NoLI-LRU"], d["LI-LRU"], d["LI-LFU"], d["SLRU"], d["Oracle"],
                round(slru_vs_lru, 2), round(slru_vs_lfu, 2), round(lru_vs_oracle, 1)])

for col, width in zip("ABCDEFGHIJ", [10, 14, 11, 10, 10, 10, 10, 15, 15, 14]):
    ws1.column_dimensions[col].width = width

# 막대그래프: 트레이스별 정책 hit ratio 비교
chart1 = BarChart()
chart1.title = "Capacity 0.1% - 정책별 read hit ratio"
chart1.y_axis.title = "hit ratio"
chart1.x_axis.title = "트레이스"
data = Reference(ws1, min_col=3, max_col=7, min_row=1, max_row=4)
cats = Reference(ws1, min_col=1, min_row=2, max_row=4)
chart1.add_data(data, titles_from_data=True)
chart1.set_categories(cats)
chart1.width, chart1.height = 20, 11
ws1.add_chart(chart1, "A8")

# 막대그래프: LRU/Oracle 비율
chart2 = BarChart()
chart2.title = "LRU/Oracle 비율 (%) - Oracle 대비 얼마나 근접했는가"
chart2.y_axis.title = "%"
data2 = Reference(ws1, min_col=10, max_col=10, min_row=1, max_row=4)
chart2.add_data(data2, titles_from_data=True)
chart2.set_categories(cats)
chart2.width, chart2.height = 20, 11
ws1.add_chart(chart2, "A26")


# ========== 시트 2: 상관관계 (Oracle 기반, capacity 0.1%) ==========
ws2 = wb.create_sheet("상관관계")

corr_data = {
    "homes":  {"age~dist": -0.021, "length~dist": 0.046, "freq~dist": -0.298, "age~length": -0.021,
               "length~freq(전체)": -0.189, "length~freq(재사용만)": -0.422,
               "victim_better_전체%": 2.6, "victim_better_실손실만%": 92.5, "n_costly": 14},
    "proj_3": {"age~dist": -0.051, "length~dist": -0.144, "freq~dist": -0.292, "age~length": 0.017,
               "length~freq(전체)": 0.789, "length~freq(재사용만)": 0.904,
               "victim_better_전체%": 43.0, "victim_better_실손실만%": 73.6, "n_costly": 292},
    "hm_0":   {"age~dist": -0.011, "length~dist": -0.019, "freq~dist": -0.445, "age~length": -0.012,
               "length~freq(전체)": 0.098, "length~freq(재사용만)": 0.151,
               "victim_better_전체%": 24.7, "victim_better_실손실만%": 78.5, "n_costly": 157},
}

ws2.append(["트레이스", "age~dist", "length~dist", "freq~dist", "age~length",
            "length~freq(전체)", "length~freq(재사용만)",
            "LRU victim보다 안전한 후보 비율(전체,%)", "LRU victim보다 안전한 후보 비율(실손실만,%)", "n(실손실 샘플수)"])
style_header(ws2, 1, 10)
for name, d in corr_data.items():
    ws2.append([name, d["age~dist"], d["length~dist"], d["freq~dist"], d["age~length"],
                d["length~freq(전체)"], d["length~freq(재사용만)"],
                d["victim_better_전체%"], d["victim_better_실손실만%"], d["n_costly"]])

for col, width in zip("ABCDEFGHIJ", [10, 10, 12, 10, 11, 16, 18, 22, 24, 14]):
    ws2.column_dimensions[col].width = width

# 막대그래프: 각 특징(age/length/freq)이 재사용 시점을 얼마나 예측하는지 (전체 rows 기준)
chart3 = BarChart()
chart3.title = "Spearman 상관계수 - 어떤 특징이 재사용 시점(dist)을 예측하는가"
chart3.y_axis.title = "상관계수"
chart3.x_axis.title = "트레이스"
data3 = Reference(ws2, min_col=2, max_col=4, min_row=1, max_row=4)
cats3 = Reference(ws2, min_col=1, min_row=2, max_row=4)
chart3.add_data(data3, titles_from_data=True)
chart3.set_categories(cats3)
chart3.width, chart3.height = 20, 11
ws2.add_chart(chart3, "A8")

# 막대그래프: 피드백5 - length~freq 상관관계 (트레이스마다 방향이 다름)
chart4 = BarChart()
chart4.title = "피드백5: 세그먼트 길이 ~ 접근 빈도(freq) 상관관계"
chart4.y_axis.title = "상관계수"
chart4.x_axis.title = "트레이스"
data4 = Reference(ws2, min_col=6, max_col=7, min_row=1, max_row=4)
chart4.add_data(data4, titles_from_data=True)
chart4.set_categories(cats3)
chart4.width, chart4.height = 20, 11
ws2.add_chart(chart4, "A26")


# ========== 시트 3: 참고 - 지금까지 발견/수정한 버그 요약 ==========
ws3 = wb.create_sheet("코드리뷰 반영사항")
ws3.append(["항목", "내용"])
style_header(ws3, 1, 2)
rows = [
    ("1. capacity 고정", "0.1%로 고정해서 비교 (이전엔 0.1~3.0% 여러 구간 스윕)"),
    ("2. size/trimmed 미사용", "size(멀티 페이지 요청) 처리 누락 발견 및 수정. trimmed는 LRU/LFU/SLRU/Oracle에서 "
                                 "애초에 세그먼트 길이를 안 쓰는 정책이라 원래 불필요했음(LC/Freq+Length만 사용)"),
    ("3. 트레이스 전체 스캔 확인", "homes는 21개 파일(21일치) 전체 확인. MSR Cambridge(proj_3, hm_0)는 "
                                     "원래 여러 파일 중 1개 파일만 사용한 것으로 확인(전체 아님)"),
    ("4. 정책 축소", "NoLI-LRU(베이스라인) + LI-LRU/LFU/SLRU/Oracle만 비교 (LC, Freq+Length 등 제외)"),
    ("5. 길이~빈도 상관관계", "트레이스마다 방향이 다름: proj_3(+0.79)/hm_0(+0.10)는 양의 상관, "
                                "homes(-0.19)는 음의 상관 - 워크로드 특성(write 위주 vs read 위주) 차이로 추정"),
    ("6. 오라클 상관관계 재측정", "size 버그 수정 반영, capacity 0.1%로 재측정 완료 (상관관계 시트 참고)"),
    ("버그A: size 미처리", "요청이 여러 페이지에 걸쳐도 첫 페이지만 처리하던 문제. 수정 후 hit ratio가 "
                             "homes 기준 0.04 -> 0.75로 대폭 상승(측정 오류 아님, ablation으로 검증 완료 - "
                             "읽기 쪽 수정만으로 전체 효과 설명됨)"),
    ("버그B: 세그먼트 분할 비대칭", "세그먼트가 양쪽으로 쪼개질 때 왼쪽(원래 번호 재사용)은 캐시에 자동으로 "
                                      "남지만 오른쪽(새 번호)은 캐시에 전혀 반영 안 되던 문제. 수정 후 형제와 "
                                      "동일한 recency/우선순위를 물려받도록 함"),
]
for r in rows:
    ws3.append(r)
ws3.column_dimensions["A"].width = 24
ws3.column_dimensions["B"].width = 100
for row in ws3.iter_rows(min_row=2, max_row=len(rows) + 1):
    for cell in row:
        cell.alignment = Alignment(wrap_text=True, vertical="top")

out_path = r"C:\Users\user\Desktop\랩인턴\learned-index-cache-policy\results\results_summary.xlsx"
wb.save(out_path)
print("saved:", out_path)
