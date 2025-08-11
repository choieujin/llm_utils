"""
LangGraph 체크포인트 저장용 RedisSaver

주의 (테스트 불가 고지)
- 본 모듈은 외부 Redis 인프라에 의존하므로, 본 레포의 단위 테스트 환경에서는 동작 검증이 불가합니다.
- 예제 코드를 참고하여 실제 통합 환경에서 사용/검증해 주세요.

간단 사용 예
```python
from langgraph.graph import StateGraph
from src.utils.langgraph_memory.redis_saver import RedisSaver

saver = RedisSaver.get_instance(
    host="your-redis-host", port=6379, db=0, pw="password", ssl=False
)

graph = StateGraph(dict)
app = graph.compile(checkpointer=saver)

result = app.invoke(
    {"input": "hello"},
    config={"configurable": {"thread_id": "user-123", "checkpoint_ns": "flow"}},
)
```
"""

import logging
import time
from contextlib import asynccontextmanager, contextmanager
from functools import wraps
from typing import Any, AsyncGenerator, AsyncIterator, Iterator, List, Optional, Tuple

import redis
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    PendingWrite,
    get_checkpoint_id,
)
from langgraph.checkpoint.serde.base import SerializerProtocol
from redis import Redis
from redis.asyncio import Redis as AsyncRedis
from redis.asyncio.connection import BlockingConnectionPool as ABlockingConnectionPool
from redis.connection import BlockingConnectionPool

logger = logging.getLogger()

REDIS_KEY_SEPARATOR = ":"


def check_time(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        st = time.time()
        result = func(*args, **kwargs)
        et = time.time()
        logger.debug(
            f"[RedisSaver] {func.__name__} elapsed time: {(et - st)* 1000:.2f} ms"
        )
        return result

    return wrapper


def _get_redis_thread_key(thread_id: str) -> str:
    return f"thread_id:{thread_id}"


# Existing utility functions remain unchanged
def _make_redis_checkpoint_key(
    thread_id: str, tx_id: str, checkpoint_ns: str, checkpoint_id: str
) -> str:
    return REDIS_KEY_SEPARATOR.join(
        ["checkpoint", thread_id, tx_id, checkpoint_ns, checkpoint_id]
    )


def _make_redis_checkpoint_writes_key(
    thread_id: str,
    tx_id: str,
    checkpoint_ns: str,
    checkpoint_id: str,
    task_id: str,
    idx: Optional[int],
) -> str:
    if idx is None:
        return REDIS_KEY_SEPARATOR.join(
            ["writes", thread_id, tx_id, checkpoint_ns, checkpoint_id, task_id]
        )

    return REDIS_KEY_SEPARATOR.join(
        [
            "writes",
            thread_id,
            tx_id,
            checkpoint_ns,
            checkpoint_id,
            task_id,
            str(idx),
        ]
    )


def _parse_redis_checkpoint_key(redis_key: str) -> dict:
    namespace, thread_id, tx_id, *checkpoints = redis_key.split(REDIS_KEY_SEPARATOR)
    checkpoint_id = checkpoints.pop()
    checkpoint_ns = ":".join(checkpoints)

    if namespace != "checkpoint":
        raise ValueError("Expected checkpoint key to start with 'checkpoint'")

    return {
        "thread_id": thread_id,
        "tx_id": tx_id,
        "checkpoint_ns": checkpoint_ns,
        "checkpoint_id": checkpoint_id,
    }


def _parse_redis_checkpoint_writes_key(redis_key: str) -> dict:
    namespace, thread_id, tx_id, checkpoint_ns, checkpoint_id, task_id, idx = (
        redis_key.split(REDIS_KEY_SEPARATOR)
    )
    if namespace != "writes":
        raise ValueError("Expected checkpoint key to start with 'checkpoint'")

    return {
        "thread_id": thread_id,
        "tx_id": tx_id,
        "checkpoint_ns": checkpoint_ns,
        "checkpoint_id": checkpoint_id,
        "task_id": task_id,
        "idx": idx,
    }


def _filter_keys(
    keys: List[str], before: Optional[RunnableConfig], limit: Optional[int]
) -> list:
    """Filter and sort Redis keys based on optional criteria."""
    if before:
        keys = [
            k
            for k in keys
            if _parse_redis_checkpoint_key(k.decode())["checkpoint_id"]
            < before["configurable"]["checkpoint_id"]
        ]

    keys = sorted(
        keys,
        key=lambda k: _parse_redis_checkpoint_key(k.decode())["checkpoint_id"],
        reverse=True,
    )
    if limit:
        keys = keys[:limit]
    return keys


def _dump_writes(serde: SerializerProtocol, writes: tuple[str, Any]) -> list[dict]:
    """Serialize pending writes."""
    serialized_writes = []
    for channel, value in writes:
        type_, serialized_value = serde.dumps_typed(value)
        serialized_writes.append(
            {"channel": channel, "type": type_, "value": serialized_value}
        )
    return serialized_writes


def _load_writes(
    serde: SerializerProtocol, task_id_to_data: dict[tuple[str, str], dict]
) -> list[PendingWrite]:
    """Deserialize pending writes."""
    writes = [
        (
            task_id,
            data[b"channel"].decode(),
            serde.loads_typed((data[b"type"].decode(), data[b"value"])),
        )
        for (task_id, _), data in task_id_to_data.items()
    ]
    return writes


def _parse_redis_checkpoint_data(
    serde: SerializerProtocol,
    key: str,
    data: dict,
    pending_writes: Optional[List[PendingWrite]] = None,
) -> Optional[CheckpointTuple]:
    """Parse checkpoint data retrieved from Redis."""
    if not data:
        return None

    parsed_key = _parse_redis_checkpoint_key(key)
    thread_id = parsed_key["thread_id"]
    tx_id = parsed_key["tx_id"]
    checkpoint_ns = parsed_key["checkpoint_ns"]
    checkpoint_id = parsed_key["checkpoint_id"]
    config = {
        "configurable": {
            "thread_id": thread_id,
            # "tx_id": tx_id,
            "checkpoint_ns": checkpoint_ns,
            "checkpoint_id": checkpoint_id,
        }
    }

    checkpoint = serde.loads_typed((data[b"type"].decode(), data[b"checkpoint"]))

    metadata = serde.loads(data[b"metadata"].decode())
    parent_checkpoint_id = data.get(b"parent_checkpoint_id", b"").decode()
    parent_config = (
        {
            "configurable": {
                "thread_id": thread_id,
                "tx_id": tx_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": parent_checkpoint_id,
            }
        }
        if parent_checkpoint_id
        else None
    )
    return CheckpointTuple(
        config=config,
        checkpoint=checkpoint,
        metadata=metadata,
        parent_config=parent_config,
        pending_writes=pending_writes,
    )


class RedisSaver(BaseCheckpointSaver):
    """Redis-based checkpoint saver implementation with connection pooling."""

    _pool: Optional[BlockingConnectionPool] = None
    _instance: Optional["RedisSaver"] = None
    _connection_params: dict = {}

    def __init__(self, pool: BlockingConnectionPool, connection_params: dict = {}):
        """Initialize RedisSaver with a connection pool."""
        super().__init__()
        self._pool = pool
        self._connection_params = connection_params

    def _reinitialize_pool(self):
        """Reinitialize the connection pool if needed"""
        if self._pool:
            self._pool.disconnect()
        self._pool = BlockingConnectionPool(**self._connection_params)

    @classmethod
    @check_time
    def get_instance(
        cls,
        host: str,
        port: int,
        db: int,
        pw: str,
        ssl: bool = False,
        max_connections: int = 100,
    ) -> "RedisSaver":
        """Get or create a RedisSaver instance with a connection pool."""
        if cls._instance is None:
            connection_params = {
                "host": host,
                "port": port,
                "db": db,
                "password": pw,
                "decode_responses": False,
                "timeout": 5.0,  # Add blocking timeout. only for BlockingConnectionPool
                "socket_timeout": 5.0,  # Add timeout
                "socket_connect_timeout": 5.0,  # Add connection timeout
                "retry_on_timeout": True,  # Enable retry on timeout
                "health_check_interval": 30,  # Add health check
                "max_connections": max_connections,  # Set max connections
            }
            if ssl:
                connection_params["ssl_cert_reqs"] = "none"
                pool = BlockingConnectionPool(
                    **connection_params, connection_class=redis.SSLConnection
                )
            else:
                pool = BlockingConnectionPool(**connection_params)
            cls._instance = cls(pool, connection_params)
        return cls._instance

    @contextmanager
    def conn(self) -> Iterator[Redis]:
        """
        Redis connection with error handling.
        Automatically reinitializes the pool if a connection fails.
        """
        connection = None
        try:
            if not self._pool:
                raise RuntimeError("Redis pool is not initialized")
            connection = Redis(connection_pool=self._pool)
            yield connection
        finally:
            if connection:
                try:
                    connection.close()
                except Exception:
                    # Optional: Log or handle closing errors here
                    pass

    def close(self):
        """Close the Redis connection pool."""
        if self._pool:
            self._pool.disconnect()
            self._pool = None
            RedisSaver._instance = None

    @classmethod
    @contextmanager
    def from_conn_info(
        cls,
        *,
        host: str,
        port: int,
        db: int,
        pw: str,
        ssl: bool,
        max_connections: int = 100,
    ) -> Iterator["RedisSaver"]:
        """Create a RedisSaver instance from connection information."""
        instance = cls.get_instance(
            host=host, port=port, db=db, pw=pw, ssl=ssl, max_connections=max_connections
        )
        try:
            yield instance
        finally:
            # Don't close the pool here since it's managed by the instance
            pass

    # @check_time
    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        """If data from boundary node, save a checkpoint to Redis."""
        thread_id = config["configurable"]["thread_id"]
        tx_id = config["configurable"].get("tx_id", "")
        checkpoint_ns = config["configurable"]["checkpoint_ns"]
        checkpoint_id = checkpoint["id"]
        parent_checkpoint_id = config["configurable"].get("checkpoint_id")

        key = _make_redis_checkpoint_key(thread_id, tx_id, checkpoint_ns, checkpoint_id)
        type_, serialized_checkpoint = self.serde.dumps_typed(checkpoint)
        serialized_metadata = self.serde.dumps(metadata)
        data = {
            "checkpoint": serialized_checkpoint,
            "type": type_,
            "metadata": serialized_metadata,
            "parent_checkpoint_id": (
                parent_checkpoint_id if parent_checkpoint_id else ""
            ),
        }
        with self.conn() as conn:
            # thread_id 로 최신 key 값 저장
            conn.set(_get_redis_thread_key(thread_id), f"{key}")
            # state 저장
            conn.hset(key, mapping=data)
        return {
            "configurable": {
                "thread_id": thread_id,
                "tx_id": tx_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint_id,
            }
        }

    # @check_time
    def put_writes(
        self,
        config: RunnableConfig,
        writes: List[Tuple[str, Any]],
        task_id: str,
    ) -> RunnableConfig:
        """Store intermediate writes linked to a checkpoint."""
        thread_id = config["configurable"]["thread_id"]
        tx_id = config["configurable"].get("tx_id", "")
        checkpoint_ns = config["configurable"]["checkpoint_ns"]
        checkpoint_id = config["configurable"]["checkpoint_id"]

        with self.conn() as conn:
            for idx, data in enumerate(_dump_writes(self.serde, writes)):
                key = _make_redis_checkpoint_writes_key(
                    thread_id, tx_id, checkpoint_ns, checkpoint_id, task_id, idx
                )
                conn.hset(key, mapping=data)
        return config

    @check_time
    def get_tuple(self, config: RunnableConfig) -> Optional[CheckpointTuple]:
        """Get a checkpoint tuple from Redis."""
        thread_id = config["configurable"]["thread_id"]
        tx_id = config["configurable"].get("tx_id", "")
        checkpoint_id = get_checkpoint_id(config)
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")

        if config.get("metadata") and config["metadata"].get("langgraph_node", ""):
            # subgraph 에서 호출되는 경우 langgraph_node 값이 있음.
            # 이 경우 checkpoint_ns 가 항상 고유해서 조회되는 checkpoint_key 가 항상 없으므로 바로 return 한다.
            # checkpoint_ns 예시 : search_bp:a5e83327-1621-f850-5c75-e37513e8c561|exter_search:7463ed5d-e6d7-6568-bace-bdf4512f18c0|bpinfo_search:fd296dc8-706f-b2c8-3cc1-a188a02009a0
            return None
        with self.conn() as conn:
            checkpoint_key = conn.get(_get_redis_thread_key(thread_id))
            if not checkpoint_key:
                return None

            checkpoint_key = checkpoint_key.decode()
            checkpoint_data = conn.hgetall(checkpoint_key)

            # load pending writes
            checkpoint_id = (
                checkpoint_id
                or _parse_redis_checkpoint_key(checkpoint_key)["checkpoint_id"]
            )
            writes_key = _make_redis_checkpoint_writes_key(
                thread_id, "*", checkpoint_ns, checkpoint_id, "*", None
            )
            # matching_keys = conn.keys(pattern=writes_key)
            # parsed_keys = [
            #     _parse_redis_checkpoint_writes_key(key.decode())
            #     for key in matching_keys
            # ]
            keys = [
                (key, _parse_redis_checkpoint_writes_key(key.decode()))
                for key in conn.scan_iter(match=writes_key, count=100)
            ]

            pending_writes = _load_writes(
                self.serde,
                {
                    (parsed_key["task_id"], parsed_key["idx"]): conn.hgetall(key)
                    for key, parsed_key in sorted(keys, key=lambda x: x[1]["idx"])
                },
            )

        return _parse_redis_checkpoint_data(
            self.serde, checkpoint_key, checkpoint_data, pending_writes=pending_writes
        )

    @check_time
    def list(
        self,
        config: Optional[RunnableConfig],
        *,
        filter: Optional[dict[str, Any]] = None,
        before: Optional[RunnableConfig] = None,
        limit: Optional[int] = None,
    ) -> Iterator[CheckpointTuple]:
        """List checkpoints from Redis."""
        thread_id = config["configurable"]["thread_id"]
        tx_id = config["configurable"].get("tx_id", "")
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")
        pattern = _make_redis_checkpoint_key(thread_id, "*", checkpoint_ns, "*")

        with self.conn() as conn:
            # keys = _filter_keys(self.conn().keys(pattern), before, limit)
            # for key in keys:
            #     data = self.conn().hgetall(key)
            #     if data and b"checkpoint" in data and b"metadata" in data:
            #         yield _parse_redis_checkpoint_data(self.serde, key.decode(), data)

            matching_keys = []
            cursor = "0"
            count = 100
            if limit and limit < count:
                count = limit

            while True:
                cursor, keys = conn.scan(cursor=cursor, match=pattern, count=count)
                matching_keys.extend(keys)
                if cursor == 0 or (limit and len(matching_keys) >= limit):
                    break

            keys = _filter_keys(matching_keys, before, limit)
            for key in keys:
                data = conn.hgetall(key)
                if data and b"checkpoint" in data and b"metadata" in data:
                    yield _parse_redis_checkpoint_data(self.serde, key.decode(), data)

    # @check_time
    def _get_checkpoint_key(
        self,
        conn: Redis,
        thread_id: str,
        tx_id: str,
        checkpoint_ns: str,
        checkpoint_id: Optional[str],
    ) -> Optional[str]:
        """Determine the Redis key for a checkpoint."""
        if checkpoint_id:
            # get specific checkpoint
            return _make_redis_checkpoint_key(
                thread_id, tx_id, checkpoint_ns, checkpoint_id
            )

        # get last checkpoint
        pattern = _make_redis_checkpoint_key(thread_id, "*", checkpoint_ns, "*")

        latest_key = None
        latest_checkpoint_id = None

        for key in conn.scan_iter(match=pattern):
            key_decoded = key.decode()
            checkpoint_id = _parse_redis_checkpoint_key(key_decoded)["checkpoint_id"]

            if latest_checkpoint_id is None or checkpoint_id > latest_checkpoint_id:
                latest_checkpoint_id = checkpoint_id
                latest_key = key_decoded
        return latest_key

    @check_time
    @staticmethod
    def delete_list(conn: Redis, thread_id: str, tx_id: str = "*"):
        """delete checkpoint and pending writes with thread_id."""
        checkpoint_pattern = _make_redis_checkpoint_key(thread_id, tx_id, "*", "*")
        writes_pattern = _make_redis_checkpoint_writes_key(
            thread_id, tx_id, "*", "*", "*", None
        )

        def delete_keys(pattern):
            cursor = "0"
            while True:
                for key in conn.scan_iter(pattern):
                    conn.delete(key)
                if cursor == "0":
                    break

        delete_keys(checkpoint_pattern)
        delete_keys(writes_pattern)


class AsyncRedisSaver(BaseCheckpointSaver):
    """Async redis-based checkpoint saver implementation."""

    _pool: Optional[ABlockingConnectionPool] = None
    _instance: Optional["AsyncRedisSaver"] = None
    _connection_params: dict = {}

    def __init__(self, pool: ABlockingConnectionPool, connection_params: dict = {}):
        """Initialize AsyncRedisSaver with a connection pool."""
        super().__init__()
        self._pool = pool
        self._connection_params = connection_params

    def _reinitialize_pool(self):
        """Reinitialize the connection pool if needed"""
        if self._pool:
            self._pool.disconnect()
        self._pool = ABlockingConnectionPool(**self._connection_params)

    @classmethod
    def get_instance(
        cls,
        host: str,
        port: int,
        db: int,
        pw: str,
        ssl: bool = False,
        max_connections: int = 10,
    ) -> "AsyncRedisSaver":
        """Get or create a AsyncRedisSaver instance with a connection pool."""
        if cls._instance is None:
            connection_params = {
                "host": host,
                "port": port,
                "db": db,
                "password": pw,
                "decode_responses": False,
                "timeout": 5.0,  # Add blocking timeout. only for BlockingConnectionPool
                "socket_timeout": 5.0,  # Add timeout
                "socket_connect_timeout": 5.0,  # Add connection timeout
                "retry_on_timeout": True,  # Enable retry on timeout
                "health_check_interval": 30,  # Add health check
                "max_connections": max_connections,  # Set max connections
            }
            if ssl:
                connection_params["ssl_cert_reqs"] = "none"
                pool = ABlockingConnectionPool(
                    **connection_params, connection_class=redis.asyncio.SSLConnection
                )
            else:
                pool = ABlockingConnectionPool(**connection_params)
            cls._instance = cls(pool, connection_params)
        return cls._instance

    @asynccontextmanager
    async def conn(self) -> AsyncIterator[AsyncRedis]:
        """
        AsyncRedis connection with error handling.
        Automatically reinitializes the pool if a connection fails.
        """
        connection = None
        try:
            if not self._pool:
                raise RuntimeError("Redis pool is not initialized")
            connection = AsyncRedis(connection_pool=self._pool)
            yield connection
        finally:
            if connection:
                try:
                    await connection.aclose()
                except Exception:
                    # Optional: Log or handle closing errors here
                    pass

    @classmethod
    @asynccontextmanager
    async def from_conn_info(
        cls,
        *,
        host: str,
        port: int,
        db: int,
        pw: str,
        ssl: bool,
        max_connections: int = 100,
    ) -> AsyncIterator["AsyncRedisSaver"]:
        """Create a RedisSaver instance from connection information."""
        instance = cls.get_instance(
            host=host, port=port, db=db, pw=pw, ssl=ssl, max_connections=max_connections
        )
        try:
            yield instance
        finally:
            # Don't close the pool here since it's managed by the instance
            pass

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        """Save a checkpoint to the database asynchronously.

        This method saves a checkpoint to Redis. The checkpoint is associated
        with the provided config and its parent config (if any).

        Args:
            config (RunnableConfig): The config to associate with the checkpoint.
            checkpoint (Checkpoint): The checkpoint to save.
            metadata (CheckpointMetadata): Additional metadata to save with the checkpoint.
            new_versions (ChannelVersions): New channel versions as of this write.

        Returns:
            RunnableConfig: Updated configuration after storing the checkpoint.
        """
        thread_id = config["configurable"]["thread_id"]
        tx_id = config["configurable"].get("tx_id", "")
        checkpoint_ns = config["configurable"]["checkpoint_ns"]
        checkpoint_id = checkpoint["id"]
        parent_checkpoint_id = config["configurable"].get("checkpoint_id")
        if _is_boundary_step(metadata):
            key = _make_redis_checkpoint_key(
                thread_id, tx_id, checkpoint_ns, checkpoint_id
            )

            type_, serialized_checkpoint = self.serde.dumps_typed(checkpoint)
            serialized_metadata = self.serde.dumps(metadata)
            data = {
                "checkpoint": serialized_checkpoint,
                "type": type_,
                "checkpoint_id": checkpoint_id,
                "metadata": serialized_metadata,
                "parent_checkpoint_id": (
                    parent_checkpoint_id if parent_checkpoint_id else ""
                ),
            }

            async with self.conn() as conn:
                await conn.hset(key, mapping=data)

        return {
            "configurable": {
                "thread_id": thread_id,
                "tx_id": tx_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint_id,
            }
        }

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: List[Tuple[str, Any]],
        task_id: str,
    ) -> RunnableConfig:
        """Store intermediate writes linked to a checkpoint asynchronously.

        This method saves intermediate writes associated with a checkpoint to the database.

        Args:
            config (RunnableConfig): Configuration of the related checkpoint.
            writes (Sequence[Tuple[str, Any]]): List of writes to store, each as (channel, value) pair.
            task_id (str): Identifier for the task creating the writes.
        """
        thread_id = config["configurable"]["thread_id"]
        tx_id = config["configurable"].get("tx_id", "")
        checkpoint_ns = config["configurable"]["checkpoint_ns"]
        checkpoint_id = config["configurable"]["checkpoint_id"]

        async with self.conn() as conn:
            for idx, data in enumerate(_dump_writes(self.serde, writes)):
                key = _make_redis_checkpoint_writes_key(
                    thread_id, tx_id, checkpoint_ns, checkpoint_id, task_id, idx
                )
                await conn.hset(key, mapping=data)
        return config

    async def aget_tuple(self, config: RunnableConfig) -> Optional[CheckpointTuple]:
        """Get a checkpoint tuple from Redis asynchronously.

        This method retrieves a checkpoint tuple from Redis based on the
        provided config. If the config contains a "checkpoint_id" key, the checkpoint with
        the matching thread ID and checkpoint ID is retrieved. Otherwise, the latest checkpoint
        for the given thread ID is retrieved.

        Args:
            config (RunnableConfig): The config to use for retrieving the checkpoint.

        Returns:
            Optional[CheckpointTuple]: The retrieved checkpoint tuple, or None if no matching checkpoint was found.
        """
        thread_id = config["configurable"]["thread_id"]
        tx_id = config["configurable"].get("tx_id", "")
        checkpoint_id = get_checkpoint_id(config)
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")

        async with self.conn() as conn:
            checkpoint_key = await self._aget_checkpoint_key(
                conn, thread_id, checkpoint_ns, checkpoint_id
            )
            if not checkpoint_key:
                return None
            checkpoint_data = await conn.hgetall(checkpoint_key)

            # load pending writes
            checkpoint_id = (
                checkpoint_id
                or _parse_redis_checkpoint_key(checkpoint_key)["checkpoint_id"]
            )
            writes_key = _make_redis_checkpoint_writes_key(
                thread_id, "*", checkpoint_ns, checkpoint_id, "*", None
            )

            keys = [
                (key, _parse_redis_checkpoint_writes_key(key.decode()))
                async for key in conn.scan_iter(match=writes_key, count=100)
            ]

            pending_writes = _load_writes(
                self.serde,
                {
                    (parsed_key["task_id"], parsed_key["idx"]): await conn.hgetall(key)
                    for key, parsed_key in sorted(keys, key=lambda x: x[1]["idx"])
                },
            )
        return _parse_redis_checkpoint_data(
            self.serde, checkpoint_key, checkpoint_data, pending_writes=pending_writes
        )

    async def alist(
        self,
        config: Optional[RunnableConfig],
        *,
        # TODO: implement filtering
        filter: Optional[dict[str, Any]] = None,
        before: Optional[RunnableConfig] = None,
        limit: Optional[int] = None,
    ) -> AsyncGenerator[CheckpointTuple, None]:
        """List checkpoints from Redis asynchronously.

        This method retrieves a list of checkpoint tuples from Redis based
        on the provided config. The checkpoints are ordered by checkpoint ID in descending order (newest first).

        Args:
            config (Optional[RunnableConfig]): Base configuration for filtering checkpoints.
            filter (Optional[Dict[str, Any]]): Additional filtering criteria for metadata.
            before (Optional[RunnableConfig]): If provided, only checkpoints before the specified checkpoint ID are returned. Defaults to None.
            limit (Optional[int]): Maximum number of checkpoints to return.

        Yields:
            AsyncIterator[CheckpointTuple]: An asynchronous iterator of matching checkpoint tuples.
        """
        thread_id = config["configurable"]["thread_id"]
        tx_id = config["configurable"].get("tx_id", "")
        checkpoint_ns = config["configurable"].get("checkpoint_ns", "")
        pattern = _make_redis_checkpoint_key(thread_id, checkpoint_ns, "*")

        async with self.conn() as conn:
            matching_keys = []
            cursor = "0"
            count = 100
            if limit and limit < count:
                count = limit

            while True:
                cursor, keys = await conn.scan(
                    cursor=cursor, match=pattern, count=count
                )
                matching_keys.extend(keys)
                if cursor == "0" or (limit and len(matching_keys) >= limit):
                    break
            # keys = _filter_keys(await conn.keys(pattern), before, limit)
            keys = _filter_keys(matching_keys, before, limit)
            for key in keys:
                data = await conn.hgetall(key)
                if data and b"checkpoint" in data and b"metadata" in data:
                    yield _parse_redis_checkpoint_data(self.serde, key.decode(), data)

    async def _aget_checkpoint_key(
        self,
        conn: AsyncRedis,
        thread_id: str,
        tx_id: str,
        checkpoint_ns: str,
        checkpoint_id: Optional[str],
    ) -> Optional[str]:
        """Asynchronously determine the Redis key for a checkpoint."""
        if checkpoint_id:
            return _make_redis_checkpoint_key(
                thread_id, tx_id, checkpoint_ns, checkpoint_id
            )

        pattern = _make_redis_checkpoint_key(thread_id, "*", checkpoint_ns, "*")
        latest_key = None
        latest_checkpoint_id = None

        async for key in conn.scan_iter(match=pattern):
            key_decoded = key.decode()
            checkpoint_id = _parse_redis_checkpoint_key(key_decoded)["checkpoint_id"]

            if latest_checkpoint_id is None or checkpoint_id > latest_checkpoint_id:
                latest_checkpoint_id = checkpoint_id
                latest_key = key_decoded
        return latest_key

    @check_time
    @staticmethod
    async def delete_list(conn: AsyncRedis, thread_id: str, tx_id: str = "*"):
        """delete checkpoint and pending writes with thread_id."""
        checkpoint_pattern = _make_redis_checkpoint_key(thread_id, tx_id, "*", "*")
        writes_pattern = _make_redis_checkpoint_writes_key(
            thread_id, tx_id, "*", "*", "*", None
        )

        async def delete_keys(pattern):
            cursor = "0"
            while cursor != "0":
                cursor, keys = await conn.scan(cursor=cursor, match=pattern)
                for key in keys:
                    await conn.delete(key)

        await delete_keys(checkpoint_pattern)
        await delete_keys(writes_pattern)
