# Learned Index Cache Policy Research

Learned index(LeaFTL, LearnedFTL 등) 기반 FTL에서, 세그먼트 단위로 압축된
LPA-PPA 매핑을 제한된 DRAM에 캐싱할 때 어떤 eviction 정책이 LRU보다 나은지
탐구하는 연구 프로젝트입니다.

## 배경

Learned index는 여러 페이지의 매핑을 하나의 세그먼트(시작 주소, 길이,
선형식 파라미터)로 압축해 DRAM 사용량을 줄입니다. 하지만 DRAM이 작은
환경에서는 일부 세그먼트만 캐시에 유지할 수 있고, 기존 LRU는 페이지 단위
캐싱을 전제로 설계되어 세그먼트 고유의 특성(길이, 재사용 패턴, 재작성 시
전체 무효화되는 재학습 비용)을 고려하지 못합니다. 이 프로젝트는 실제 블록
I/O 트레이스로 이 문제를 정량적으로 검증하고 대안 정책을 탐색합니다.

## 폴더 구조

```
src/        모든 시뮬레이터·분석·실험 스크립트 (같은 폴더에 있어야 import가 동작함)
results/    실험 결과 요약(.txt)과 원본 실행 로그(logs/)
```

## 핵심 파일

- `src/online_sim.py` — 시간 순서를 지키는 온라인(incremental) 캐시
  시뮬레이터. write를 버퍼링 후 세그먼트를 생성하고, 겹치는 세그먼트는
  trim/merge한다. NoLI-LRU, LI-LRU, LI-LC(window), LI-LFU(+aging),
  Freq+Length, Windowed-LFU, Freq+Stability, SLRU, Oracle(Belady's MIN)
  등 검증한 모든 정책이 이 파일에 구현되어 있다.
- `src/parse_trace.py`, `src/parse_msr_trace.py` — FIU / MSR Cambridge
  블록 I/O 트레이스 파서.
- `src/analyze_reuse_predictors.py`, `src/analyze_length_given_freq.py`
  — Oracle의 중간 결과(세그먼트별 실제 미래 재사용 시점)를 이용해
  recency·length·frequency가 재사용 시점을 얼마나 잘 예측하는지
  Spearman 상관분석하는 스크립트.
- `src/test_*.py` — 각 정책을 실제 트레이스에 대해 비교 실행하는 스크립트.

`src/mapping_cache_sim.py`, `src/build_segments.py`, `src/cache_sim.py`는
연구 초기(오프라인 세그먼트 생성 방식)의 legacy 구현으로, 시간 순서
위반(look-ahead bias) 문제가 있어 `online_sim.py`로 대체되었다.

## 실행 방법

```bash
cd src
python test_slru.py <트레이스_경로_패턴>
```

트레이스 파일(FIU IODedup, MSR Cambridge 등)은 용량 문제로 이 저장소에
포함되어 있지 않다. SNIA IOTTA Repository에서 받아 로컬 경로를 스크립트
인자로 전달하면 된다.

## 주요 결과 요약

- Oracle(Belady's MIN) 기반 상관분석 결과, recency(LRU 순서)는 실제
  재사용 시점과 거의 무관했고(상관계수 -0.06~0.01), frequency가 가장
  강한 신호였다(-0.29~-0.35).
- 이를 반영한 **LFU(+aging)** 정책이 다수 워크로드에서 LRU보다 일관되게
  개선을 보였다.
- 2단계 구조(probationary/protected)로 recency와 frequency를 결합한
  **SLRU**가 검증한 정책 중 LRU 대비 가장 폭넓게 일반화되는 개선을
  보였다(3개 트레이스 18개 capacity 구간 중 15개).
- 단순히 length를 곱해서 결합한 정책(Freq+Length)이나 빈도를 최근
  윈도우로 한정한 정책(Windowed-LFU)은 모두 실패했다.

자세한 수치와 해석은 `results/` 폴더의 각 `results_*.txt` 파일을 참고.
