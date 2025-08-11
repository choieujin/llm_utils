import logging
from typing import Dict, List

from langchain_community.vectorstores import FAISS
from langchain_core.documents import Document
from sqlalchemy.orm import Session

from .db_base import Base
from .vector_search_if import VectorSearchIF

logger = logging.getLogger()


class FaissSearch(VectorSearchIF):
    def __init__(
        self,
        index_name: str,
        embedding_model,
        faiss_path,
        content_field="page_content",
        id_field="id",
        **kwargs,
    ) -> None:
        """FAISS 벡터 검색을 초기화합니다.

        Args:
            faiss_index (str): FAISS 인덱스 이름
        embedding_model: 텍스트를 벡터로 변환하는 임베딩 모델 (예: AzureOpenAIEmbeddings)
        """
        self.index_name = index_name
        self.id_field = id_field
        self.content_field = content_field
        self.faiss_path = faiss_path
        self.faiss_db = None

        self.embedding_model = embedding_model
        super().__init__(**kwargs)

    def search(self, query: str, n: int = 3, **kwargs) -> List[Document]:
        """텍스트 검색을 수행합니다.

        Args:
            query (str): 검색 쿼리
            n (int): 검색 결과 개수
            **kwargs: 추가 키워드 인자. 필터 검색을 하려면 filter 키워드에 dictionary를 전달하면 됩니다.

        Returns:
            list[dict]: 검색 결과
        """
        if not self.faiss_db:
            self.faiss_db = FAISS.load_local(
                folder_path=self.faiss_path,
                index_name=self.index_name,
                embeddings=self.embedding_model,
                allow_dangerous_deserialization=True,
            )
        logger.info(" > Faiss")
        logger.info(f"\tSearching {query} ...")
        result = self.faiss_db.similarity_search(query, n, **kwargs)
        logger.info(f"\tSearced {len(result)} documents.")
        return result

    def search_n_get_db_data(
        self, db: Session, model: Base, query: str, n: int = 3, **kwargs
    ):
        results = self.search(query, n, **kwargs)
        ids = [result.metadata.get(self.id_field) for result in results]
        return db.query(model).filter(model.id.in_(ids)).all()

    def insert(self, data_list: List[Dict]):
        try:
            documents = [
                Document(
                    page_content=item.get(self.content_field),
                    metadata={k: v for k, v in item.items() if k != self.content_field},
                )
                for item in data_list
            ]
            index = FAISS.from_documents(documents, self.embedding_model)
            index.save_local(folder_path=self.faiss_path, index_name=self.index_name)
        except Exception as e:
            raise e

    def delete(self, id: str):
        pass
