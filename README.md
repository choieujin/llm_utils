# llm_utils

재사용 가능한 Python 유틸리티 함수들을 한 곳에 모아 관리하는 레포입니다. `src/` 아래에 모듈을 추가하고, `tests/`에 대응되는 단위 테스트를 작성해 검증합니다.

## 빠른 시작

- 필수: Python 3.9+
- 설치 없이도 표준 라이브러리 `unittest`로 테스트 실행 가능

```bash
# 테스트 실행 (src 레이아웃 경로 추가)
PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*.py' -v

# 또는 Makefile 사용
make test

# 특정 테스트만 실행하고 싶을 때 (예: OCR 테스트만)
make test TEST_TARGET="tests/test_ocr.py -v"

# OCR 의존성이 필요한 경우 같은 .venv에 extras 설치 후 실행
make test EXTRAS=[ocr] TEST_TARGET="tests/test_ocr.py -v"
```

### OCR 만 테스트 (Makefile)

```bash
# 1) 가상환경 생성 및 OCR의존성 설치 후, test_ocr 실행
make test-ocr

# 2) 이미 준비된 가상환경이 있을 때, OCR 테스트만 실행
make ocr-run
```

설명
- 위 모든 타깃은 동일한 `.venv`를 재사용합니다. 없으면 자동 생성 후 의존성을 설치합니다.
- `EXTRAS=[ocr]`를 사용하면 `.venv`에 OCR용 extras(`-e .[ocr]`)가 추가 설치됩니다.
- `TEST_TARGET`으로 unittest 대상만 바꿔 실행할 수 있습니다.

## 디렉토리 구조

```
llm_utils/
  ├─ src/
  │   └─ utils/
  │       ├─ __init__.py
  │       ├─ ocr/
  │       │   ├─ excel_reader.py
  │       │   ├─ file_handler.py
  │       │   └─ pdf_reader.py
  │       └─ langgraph_memory/
  │           ├─ __init__.py
  │           ├─ redis_saver.py
  │           └─ sqlarchemy_saver.py
  └─ tests/
      └─ test_ocr.py
```

## 유틸 추가 방법

1. `src/utils/` 하위에 새로운 모듈/패키지를 생성하고 함수들을 추가합니다.
2. 필요 시 해당 패키지의 `__init__.py`에서 공개하고 싶은 심볼을 `__all__`과 함께 export 합니다.
3. `tests/`에 `test_*.py` 파일을 추가해 단위 테스트를 작성합니다.
4. `PYTHONPATH=src python3 -m unittest`로 테스트를 실행해 통과 여부를 확인합니다.

### 소스 레이아웃과 import 경로

- 이 레포는 개발 편의를 위해 `src/` 루트 아래 `utils/` 네임스페이스로 코드를 둡니다.
- 로컬 실행 시에는 다음처럼 import 하세요.

```python
from utils.ocr.file_handler import OCR_CONFIG
```
