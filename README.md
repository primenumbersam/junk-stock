# 코닥 vs 나닥 잡주 추적기 (KOSDAQ vs NASDAQ Junk Stock Tracker)

## 목적

KOSDAQ과 NASDAQ 상장 보통주 중 가격 급변동성, 재무 부실, 지배구조·공시 불투명성이 높은 종목을 3차원 요인 모델로 정량화한다. 각 시장의 최신 기준 상위 10대 부실 종목을 선별한 뒤, 총 20개 종목을 통합 비교·시각화한다.

## 구현 사항

- 순수 3차원 부실 지수(Junk Score): 시가총액·기업규모 보정 없이 가격 급변동성(0.40), 재무 건전성(0.40), 지배구조·공시 투명성(0.20) 3개 축만으로 점수를 산출한다.
- 2단계 수집 파이프라인: 1차 전종목 경량 시세·재무 배치 스크리닝 후, 시장별 상위 200종목을 대상으로 2차 정밀 공시·주식분할 지표를 보강한다.
- 현역 거래 종목 및 본토 법인 필터: 거래정지 종목, SPAC·ETF·리츠·우선주·워런트, NASDAQ 외국법인(20-F 제출 기업)을 제외한다.
- 20종목 Pooling 비교 및 3D Scatter(예정): 시장별 Top 10씩 총 20종목을 추출해 통합 순위를 매기고 Hugo + ECharts 대시보드로 제공한다.

## 기술 스택

- 데이터 수집 및 스코어링: Python 3.14 (`.venv`), SQLite (`sqlite3`), `FinanceDataReader`, `opendartreader`, `yfinance`, `pandas`, `requests`, `pytest`
- 외부 데이터 소스: OpenDART API, SEC EDGAR REST API (`submissions`, `companyfacts`)
- 정적 웹 대시보드(예정): Hugo, ECharts / ECharts-GL

## 디렉터리 구조

```text
junk-stock/
├── .github/
│   └── workflows/
│       └── hugo.yml    # GitHub Pages 자동 빌드·배포 워크플로우
├── .venv/              # Python 가상환경
├── .env                # OPENDART_API_KEY (커밋 제외)
├── pyproject.toml      # 프로젝트 의존성
├── README.md           # 프로젝트 소개
├── pipeline/           # 데이터 수집·스코어링 모듈
│   ├── config.py       # 환경변수, 기준일(2025-01-01), 제외 필터
│   ├── db.py           # SQLite(data/junk.db) 증분 저장소
│   ├── fetch_kr.py     # KOSDAQ 2단계 병렬·증분 수집기
│   ├── fetch_us.py     # NASDAQ 2단계 증분 수집기
│   ├── scorer.py       # 윈저라이징, 백분위·통합 3D 스코어러
│   ├── export_hugo.py  # Hugo 대시보드용 경량 JSON 내보내기
│   └── run.py          # 파이프라인 CLI 진입점
├── hugo-site/          # Hugo + ECharts 정적 웹 대시보드
│   ├── hugo.toml       # Hugo 사이트 설정
│   ├── content/        # 콘텐츠 마크다운
│   ├── data/           # 대시보드용 JSON 데이터
│   ├── layouts/        # HTML 템플릿 및 차트 스크립트
│   └── static/css/     # 스타일시트 (swiss.css)
├── data/               # SQLite 증분 DB (junk.db, 커밋 제외)
├── output/             # 산출 JSON 및 비교 리포트 (커밋 제외)
└── tests/              # 단위 테스트
```
