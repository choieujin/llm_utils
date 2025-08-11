"""
LangGraph 체크포인트 저장용 SQLAlchemy 기반 Saver (SimplifiedSaver / ASimplifiedSaver)

주의 (테스트 불가 고지)
- 본 모듈은 외부 RDB와 사내 모듈(`shared.core.*`)에 의존하므로, 본 레포의 단위 테스트 환경에서는 동작 검증이 불가합니다.
- 예제 코드를 참고하여 실제 통합 환경에서 사용/검증해 주세요.

간단 사용 예 (동기)
```python
from sqlalchemy import create_engine
from langgraph.graph import StateGraph
from src.utils.langgraph_memory.sqlarchemy_saver import SimplifiedSaver

engine = create_engine("mysql+pymysql://user:pass@host:3306/dbname?charset=utf8mb4")
with SimplifiedSaver.from_engine(engine) as saver:
    graph = StateGraph(dict)
    app = graph.compile(checkpointer=saver)
    app.invoke(
        {"input": "hello"},
        config={"configurable": {"thread_id": "tenantA-42", "checkpoint_ns": "main"}},
    )
```

간단 사용 예 (비동기)
```python
import asyncio
from sqlalchemy.ext.asyncio import create_async_engine
from src.utils.langgraph_memory.sqlarchemy_saver import ASimplifiedSaver
from langgraph.graph import StateGraph

async def main():
    engine = create_async_engine(
        "mysql+aiomysql://user:pass@host:3306/dbname?charset=utf8mb4",
        pool_pre_ping=True,
    )
    async with (await ASimplifiedSaver.from_engine(engine)) as saver:
        graph = StateGraph(dict)
        app = graph.compile(checkpointer=saver)
        await app.ainvoke(
            {"input": "hello"},
            config={"configurable": {"thread_id": "tenantA-42", "checkpoint_ns": "main"}},
        )

asyncio.run(main())
```
"""

import logging
import threading
import time
from functools import wraps
from typing import Any, Optional

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    BaseCheckpointSaver,
    CheckpointMetadata,
    CheckpointTuple,
    get_checkpoint_id,
)
from langgraph.checkpoint.serde.base import SerializerProtocol
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer  # 추가됨
from shared.core.context import get_tenant
from shared.core.database import Base
from sqlalchemy import (
    Column,
    DateTime,
    LargeBinary,
    String,
    Text,
    create_engine,
    delete,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session
from sqlalchemy.sql import func, select, text

logger = logging.getLogger(__name__)


class SimplifiedCheckpoint(Base):
    __tablename__ = "simplified_checkpoints"
    thread_id = Column(String(100), primary_key=True)
    checkpoint_ns = Column(String(200), default="")
    checkpoint_id = Column(String(100))
    type = Column(String(50))
    checkpoint = Column(
        LargeBinary(length=16777215)
    )  # Using MEDIUMBLOB (16MB) to handle larger data
    checkpoint_metadata = Column(LargeBinary)
    update_dt = Column(
        DateTime,
        nullable=True,
        default=func.current_timestamp(),
        onupdate=func.current_timestamp(),
        comment="수정일시",
    )


def get_thread_id(his_id: int) -> str:
    tenant = get_tenant()
    return f"{tenant}-{his_id}"


def check_time(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        st = time.time()
        result = func(*args, **kwargs)
        et = time.time()
        logger.debug(
            f"[SimplifiedSaver] {func.__name__} elapsed time: {(et - st)* 1000:.2f} ms"
        )
        return result

    return wrapper


class SimplifiedSaver(BaseCheckpointSaver[str]):
    """간소화된 체크포인터 - 전체 그래프 종료 상태만 저장합니다."""

    def __init__(self, engine, *, serde: Optional[SerializerProtocol] = None):
        super().__init__(serde=serde)
        self.engine = engine
        self.jsonplus_serde = JsonPlusSerializer()
        # Base.metadata.create_all(self.engine)

        self.lock = threading.Lock()

    @classmethod
    def from_engine(cls, engine, *, serde: Optional[SerializerProtocol] = None):
        """Context manager to yield a SimplifiedSaver with a given SQLAlchemy engine."""

        class _SaverContext:
            def __enter__(self_):
                self_.saver = cls(engine, serde=serde)
                return self_.saver

            def __exit__(self_, exc_type, exc_val, exc_tb):
                pass  # No explicit cleanup needed

        return _SaverContext()

    # @check_time
    def get_tuple(self, config: RunnableConfig) -> Optional[CheckpointTuple]:
        """시작 시점에 저장된 상태를 불러옵니다."""
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")
        thread_id = str(config["configurable"]["thread_id"])
        with Session(self.engine) as session:
            checkpoint = (
                session.query(SimplifiedCheckpoint)
                .filter_by(thread_id=thread_id)
                .first()
            )
            if checkpoint:
                # 메타데이터 로드 추가
                metadata = {"step": 0}  # 기본값 설정
                if checkpoint.checkpoint_metadata:
                    try:
                        metadata = self.jsonplus_serde.loads(
                            checkpoint.checkpoint_metadata
                        )
                    except Exception as e:
                        logger.error(f"[SimplifiedSaver] 메타데이터 로드 오류: {e}")
                        # 오류 발생 시 기본 메타데이터 유지
                return CheckpointTuple(
                    config={
                        "configurable": {
                            "thread_id": checkpoint.thread_id,
                            "checkpoint_ns": checkpoint_ns,
                            "checkpoint_id": checkpoint.checkpoint_id,
                        }
                    },
                    checkpoint=self.serde.loads_typed(
                        (checkpoint.type, checkpoint.checkpoint)
                    ),
                    metadata=metadata,  # 로드된 메타데이터 사용
                    parent_config=None,
                )
            return None

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Any,
        checkpoint_metadata: CheckpointMetadata,
        new_versions: Any,
    ) -> RunnableConfig:
        """그래프 종료 시 최종 상태만 저장합니다."""
        thread_id = config["configurable"]["thread_id"]
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")
        type_, serialized_checkpoint = self.serde.dumps_typed(checkpoint)
        # 메타데이터 처리
        metadata = dict(checkpoint_metadata)

        # "finish" node 일 때만, checkpoint 저장.
        if metadata.get("writes") and "finish" in metadata.get("writes"):
            if "step" not in metadata:
                metadata["step"] = 0
            serialized_metadata = self.jsonplus_serde.dumps(metadata)
            with Session(self.engine) as session:
                obj = (
                    session.query(SimplifiedCheckpoint)
                    .filter(SimplifiedCheckpoint.thread_id == thread_id)
                    .first()
                )
                if obj:
                    obj.tx_id = checkpoint["id"]
                    obj.checkpoint_ns = checkpoint_ns
                    obj.checkpoint_id = checkpoint["id"]
                    obj.type = type_
                    obj.checkpoint = serialized_checkpoint
                    obj.checkpoint_metadata = serialized_metadata
                else:
                    new_checkpoint = SimplifiedCheckpoint(
                        thread_id=thread_id,
                        checkpoint_ns=checkpoint_ns,
                        checkpoint_id=checkpoint["id"],
                        type=type_,
                        checkpoint=serialized_checkpoint,
                        checkpoint_metadata=serialized_metadata,
                    )
                    session.add(new_checkpoint)
                session.commit()
        return {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint["id"],
            }
        }

    def put_writes(self, *args, **kwargs) -> None:
        """중간 상태 변경을 저장하지 않으므로 아무 작업도 하지 않습니다."""
        pass  # 중간 상태 변경은 저장하지 않음

    def delete_list(self, thread_id: str):
        """checkpoint 삭제"""
        with Session(self.engine) as session:
            session.query(SimplifiedCheckpoint).filter(
                SimplifiedCheckpoint.thread_id == thread_id
            ).delete()
            session.commit()


class ASimplifiedSaver(BaseCheckpointSaver[str]):
    """간소화된 체크포인터 - 전체 그래프 종료 상태만 저장합니다."""

    def __init__(self, engine, *, serde: Optional[SerializerProtocol] = None):
        super().__init__(serde=serde)
        self.engine = engine
        self.jsonplus_serde = JsonPlusSerializer()
        # Base.metadata.create_all(self.engine)

        self.lock = threading.Lock()

    @classmethod
    async def from_engine(cls, engine, *, serde: Optional[SerializerProtocol] = None):
        """Context manager to yield a SimplifiedSaver with a given SQLAlchemy engine."""

        class _SaverContext:
            async def __aenter__(self_):
                self_.saver = cls(engine, serde=serde)
                return self_.saver

            async def __aexit__(self_, exc_type, exc_val, exc_tb):
                pass  # No explicit cleanup needed

        return _SaverContext()

    # @check_time
    async def get_tuple(self, config: RunnableConfig) -> Optional[CheckpointTuple]:
        """시작 시점에 저장된 상태를 불러옵니다."""
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")
        thread_id = str(config["configurable"]["thread_id"])
        async with AsyncSession(self.engine) as session:
            checkpoint = await session.execute(
                select(SimplifiedCheckpoint).filter_by(thread_id=thread_id).limit(1)
            )
            checkpoint = checkpoint.scalar_one_or_none()
            if checkpoint:
                # 메타데이터 로드 추가
                metadata = {"step": 0}  # 기본값 설정
                if checkpoint.checkpoint_metadata:
                    try:
                        metadata = self.jsonplus_serde.loads(
                            checkpoint.checkpoint_metadata
                        )
                    except Exception as e:
                        logger.error(f"[SimplifiedSaver] 메타데이터 로드 오류: {e}")
                        # 오류 발생 시 기본 메타데이터 유지
                return CheckpointTuple(
                    config={
                        "configurable": {
                            "thread_id": checkpoint.thread_id,
                            "checkpoint_ns": checkpoint_ns,
                            "checkpoint_id": checkpoint.checkpoint_id,
                        }
                    },
                    checkpoint=self.serde.loads_typed(
                        (checkpoint.type, checkpoint.checkpoint)
                    ),
                    metadata=metadata,  # 로드된 메타데이터 사용
                    parent_config=None,
                )
            return None

    async def put(
        self,
        config: RunnableConfig,
        checkpoint: Any,
        checkpoint_metadata: CheckpointMetadata,
        new_versions: Any,
    ) -> RunnableConfig:
        """그래프 종료 시 최종 상태만 저장합니다."""
        thread_id = config["configurable"]["thread_id"]
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")
        type_, serialized_checkpoint = self.serde.dumps_typed(checkpoint)
        # 메타데이터 처리
        metadata = dict(checkpoint_metadata)

        # "finish" node 일 때만, checkpoint 저장.
        if metadata.get("writes") and "finish" in metadata.get("writes"):
            if "step" not in metadata:
                metadata["step"] = 0
            serialized_metadata = self.jsonplus_serde.dumps(metadata)
            async with AsyncSession(self.engine) as session:
                result = await session.execute(
                    select(SimplifiedCheckpoint).filter(
                        SimplifiedCheckpoint.thread_id == thread_id
                    )
                )
                obj = result.scalar_one_or_none()
                if obj:
                    obj.tx_id = checkpoint["id"]
                    obj.checkpoint_ns = checkpoint_ns
                    obj.checkpoint_id = checkpoint["id"]
                    obj.type = type_
                    obj.checkpoint = serialized_checkpoint
                    obj.checkpoint_metadata = serialized_metadata
                else:
                    new_checkpoint = SimplifiedCheckpoint(
                        thread_id=thread_id,
                        checkpoint_ns=checkpoint_ns,
                        checkpoint_id=checkpoint["id"],
                        type=type_,
                        checkpoint=serialized_checkpoint,
                        checkpoint_metadata=serialized_metadata,
                    )
                    session.add(new_checkpoint)
                await session.commit()
        return {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint["id"],
            }
        }

    async def put_writes(self, *args, **kwargs) -> None:
        """중간 상태 변경을 저장하지 않으므로 아무 작업도 하지 않습니다."""
        pass  # 중간 상태 변경은 저장하지 않음

    async def delete_list(self, thread_id: str):
        """checkpoint 삭제"""
        async with AsyncSession(self.engine) as session:
            await session.execute(
                delete(SimplifiedCheckpoint).where(
                    SimplifiedCheckpoint.thread_id == thread_id
                )
            )
            await session.commit()
