.PHONY: test test-ocr env clean-venv

# 표준 라이브러리 unittest로 테스트를 실행합니다.
# src 레이아웃이므로 PYTHONPATH 를 설정하여 모듈을 임포트합니다.
# 모든 테스트 실행 전 가상환경 생성 및 의존성 설치를 보장합니다.

# 선택: EXTRAS=[ocr] 형태로 전달 시 extras 설치 (-e .[ocr])
EXTRAS ?=

# 선택: 특정 테스트만 실행하고 싶을 때 조정
TEST_TARGET ?= discover -s tests -p 'test_*.py' -v

test: env
	PYTHONPATH=src $(PYTHON) -m unittest $(TEST_TARGET)

# ocr 전용 테스트 실행: 별도 가상환경(extras 포함)을 준비 후 test_ocr만 실행
# - macOS 기본 python3 기준
# - 이미 venv가 있으면 재사용합니다.
VENV_DIR := .venv
PY := python3
PIP := $(VENV_DIR)/bin/pip
PYTHON := $(VENV_DIR)/bin/python

$(VENV_DIR)/bin/activate:
	$(PY) -m venv $(VENV_DIR)
	$(PIP) install --upgrade pip

# 의존성 설치: EXTRAS 변수에 따라 -e . 또는 -e .[extras]
env: $(VENV_DIR)/bin/activate
	$(PIP) install -e .$(EXTRAS)

# 환경 구성 + 테스트 실행을 한 번에
test-ocr:
	$(MAKE) test EXTRAS=[ocr] TEST_TARGET="tests/test_ocr.py -v"

# 생성한 ocr 가상환경 제거
clean-venv:
	rm -rf $(VENV_DIR)