.PHONY: test test-ocr clean-venv

# 표준 라이브러리 unittest로 테스트를 실행합니다.
# src 레이아웃이므로 PYTHONPATH 를 설정하여 모듈을 임포트합니다.

test:
	PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*.py' -v

# ocr 전용 테스트 실행: 별도 가상환경을 생성하고 extras 설치 후 test_ocr만 실행
# - macOS 기본 python3 기준
# - 이미 venv가 있으면 재사용합니다.
VENV_DIR := .venv
PY := python3
PIP := $(VENV_DIR)/bin/pip
PYTHON := $(VENV_DIR)/bin/python

$(VENV_DIR)/bin/activate:
	$(PY) -m venv $(VENV_DIR)
	$(PIP) install --upgrade pip
	$(PIP) install -e .[ocr]

# 개별 실행 타겟
env: $(VENV_DIR)/bin/activate

# 테스트만 실행
ocr-run:
	PYTHONPATH=src $(PYTHON) -m unittest -v tests/test_ocr.py

# 환경 구성 + 테스트 실행을 한 번에
test-ocr: env ocr-run

# 생성한 ocr 가상환경 제거
clean-venv:
	rm -rf $(VENV_DIR)