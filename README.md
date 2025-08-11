# llm_utils

재사용 가능한 Python 유틸리티 함수들을 한 곳에 모아 관리하는 레포입니다. `src/` 아래에 모듈을 추가하고, `tests/`에 대응되는 단위 테스트를 작성해 검증합니다.

## 빠른 시작

- 필수: Python 3.9+
- 설치 없이도 표준 라이브러리 `unittest`로 테스트 실행 가능

```bash
# 테스트 실행 (src 레이아웃 경로 추가)
PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*.py' -v
```

## 디렉토리 구조

```
llm_utils/
  ├─ src/
  │   └─ llm_utils/
  │       ├─ __init__.py
  │       ├─ text.py
  │       ├─ files.py
  │       └─ json_utils.py
  └─ tests/
      ├─ test_text.py
      └─ test_files.py
```

## 유틸 추가 방법

1. `src/llm_utils/`에 새로운 모듈(예: `string_utils.py`)을 생성하고 함수들을 추가합니다.
2. `src/llm_utils/__init__.py`에서 공개하고 싶은 심볼을 `__all__`과 함께 export 합니다.
3. `tests/`에 `test_*.py` 파일을 추가해 단위 테스트를 작성합니다.
4. `PYTHONPATH=src python3 -m unittest`로 테스트를 실행해 통과 여부를 확인합니다.

## 선택적 확장 (원하시면 세팅해드립니다)

- 테스트 러너: `pytest`
- 포매터/린터: `black`, `ruff`, 타입체커 `mypy`
- pre-commit 훅, GitHub Actions CI

요청 주시면 위 툴링을 프로젝트에 추가해 드립니다.

## LangGraph memory 저장소 사용 안내 (테스트 불가 고지)

- 본 레포의 `src/utils/langgraph_memory/` 아래 구현들은 LangGraph의 체크포인트 저장소(checkpointer)로 사용되는 통합 용도 코드입니다.
- 외부 인프라(예: Redis, RDB, 사내 공용 모듈 `shared.core.*`)에 강하게 의존하므로, 본 저장소의 단위 테스트 환경에서는 동작 검증이 불가능합니다.
- 따라서 해당 모듈들은 "예제 중심" 사용 가이드를 제공하며, 실제 검증은 통합 환경에서 수행해 주세요.

### RedisSaver 사용 예 (동기)

```python
from langgraph.graph import StateGraph
from utils.langgraph_memory.redis_saver import RedisSaver

# 1) Saver 인스턴스 생성 (커넥션 풀 내부 관리)
saver = RedisSaver.get_instance(
    host="your-redis-host",
    port=6379,
    db=0,
    pw="password",
    ssl=False,
    max_connections=100,
)

# 2) LangGraph 그래프에 checkpointer로 연결
graph = StateGraph(dict)  # 예시: 상태 타입은 상황에 맞게 교체
# graph.add_node(...); graph.add_edge(...)
app = graph.compile(checkpointer=saver)

# 3) 실행 시 thread_id / checkpoint_ns 등은 config.configurable에 전달
result = app.invoke(
    {"input": "hello"},
    config={"configurable": {"thread_id": "user-123", "checkpoint_ns": "myflow"}},
)
```

### SimplifiedSaver (SQLAlchemy) 사용 예

```python
from sqlalchemy import create_engine
from utils.langgraph_memory.sqlarchemy_saver import SimplifiedSaver
from langgraph.graph import StateGraph

# 1) SQLAlchemy 엔진 준비 (예: MySQL)
engine = create_engine(
    "mysql+pymysql://user:pass@host:3306/dbname?charset=utf8mb4",
    pool_pre_ping=True,
)

# 2) Saver 구성 (컨텍스트 매니저 또는 직접 인스턴스 생성 둘 중 택1)
with SimplifiedSaver.from_engine(engine) as saver:
    graph = StateGraph(dict)
    app = graph.compile(checkpointer=saver)
    app.invoke(
        {"input": "hello"},
        config={"configurable": {"thread_id": "tenantA-42", "checkpoint_ns": "main"}},
    )

# 또는
saver = SimplifiedSaver(engine)
graph = StateGraph(dict)
app = graph.compile(checkpointer=saver)
app.invoke(
    {"input": "hello"},
    config={"configurable": {"thread_id": "tenantA-42", "checkpoint_ns": "main"}},
)
```

### ASimplifiedSaver (SQLAlchemy, 비동기) 사용 예

```python
import asyncio
from sqlalchemy.ext.asyncio import create_async_engine
from utils.langgraph_memory.sqlarchemy_saver import ASimplifiedSaver
from langgraph.graph import StateGraph

async def main():
    engine = create_async_engine(
        "mysql+aiomysql://user:pass@host:3306/dbname?charset=utf8mb4",
        pool_pre_ping=True,
    )

    # 컨텍스트 매니저 버전
    async with (await ASimplifiedSaver.from_engine(engine)) as saver:
        graph = StateGraph(dict)
        app = graph.compile(checkpointer=saver)
        await app.ainvoke(
            {"input": "hello"},
            config={"configurable": {"thread_id": "tenantA-42", "checkpoint_ns": "main"}},
        )

    # 직접 인스턴스 생성 버전
    saver = ASimplifiedSaver(engine)
    graph = StateGraph(dict)
    app = graph.compile(checkpointer=saver)
    await app.ainvoke(
        {"input": "hello"},
        config={"configurable": {"thread_id": "tenantA-42", "checkpoint_ns": "main"}},
    )

asyncio.run(main())
```

참고 사항
- 위 예제의 `thread_id`는 멀티 테넌시/사용자 세션 구분에 사용됩니다. 실제 서비스 정책에 맞게 값을 결정하세요.
- `sqlarchemy_saver.py`는 사내 모듈(`shared.core.*`)과 DB 스키마에 의존합니다. 통합 환경에서만 동작합니다.
- Redis와 RDB 접속 정보는 환경변수/시크릿으로 안전하게 주입하세요.
