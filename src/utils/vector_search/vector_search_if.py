from abc import abstractmethod
from typing import Dict, List, Optional

from langchain_core.documents import Document
from sqlalchemy.orm import Session

from .db_base import Base


class VectorSearchIF:
    def __init__(
        self,
        index_name: str,
        requires_tenant_separation: bool = False,
        comp_id: Optional[str] = None,
        profile: Optional[str] = None,
        **kwargs,
    ) -> None:
        self.requires_tenant_separation = requires_tenant_separation
        if self.requires_tenant_separation:
            if comp_id and f"_{comp_id.lower()}_" in index_name:
                self.index_name = index_name
            else:
                self.index_name = f"{profile.lower()}_{comp_id.lower()}_{index_name}"
        else:
            self.index_name = index_name

    @abstractmethod
    def search(self, query: str, n: int, **kwargs) -> List[Document]:
        """검색 쿼리와 유사한 data를 검색하여 n개의 데이터를 반환합니다.

        Args:
            query: 검색 쿼리
            n: 검색할 결과 개수. 0보다 커야 합니다.
            **kwargs: 추가 검색 옵션

        Raises:
            ValueError: n이 0 이하인 경우
        """
        if n <= 0:
            raise ValueError("n must be greater than 0")
        pass

    @abstractmethod
    def search_n_get_db_data(
        self, db: Session, model: Base, query: str, n: int, **kwargs
    ):
        """검색 쿼리와 유사한 data를 검색하고 해당 data를 DB에서 조회하여 반환합니다.

        Args:
            model: 조회할 테이블의 SQLAlchemy Base Model. 벡터 검색 결과의 id 값과 매칭되는 테이블의 id를 기준으로 데이터를 조회합니다.
            db: SQLAlchemy 세션
            query: 검색 쿼리
            n: 검색할 결과 개수
            **kwargs: 추가 검색 옵션

        Returns:
            검색된 데이터의 model 객체 리스트
        """
        pass

    @abstractmethod
    def insert(self, data_list: List[Dict]):
        """
        Args:
            data_list (List[Dict]): [{"page_content":"content1","metadata": {"key1":"value1"}}]
        """
        pass

    @abstractmethod
    def delete(self, id: str):
        """
        Args:
            id (str): 삭제할 데이터의 id
        """
        pass
