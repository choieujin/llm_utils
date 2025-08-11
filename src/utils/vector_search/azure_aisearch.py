import logging
import time
from datetime import datetime
from typing import Dict, List

from azure.core.credentials import AzureKeyCredential
from azure.core.exceptions import ResourceNotFoundError
from azure.search.documents import SearchClient
from azure.search.documents.aio import SearchClient as AsyncSearchClient
from azure.search.documents.indexes import SearchIndexClient
from azure.search.documents.indexes.aio import (
    SearchIndexClient as AsyncSearchIndexClient,
)
from azure.search.documents.models import VectorizedQuery
from langchain_core.documents import Document
from sqlalchemy.orm import Session

from .db_base import Base
from .vector_search_if import VectorSearchIF

logger = logging.getLogger()


class AzureAISearchClient(VectorSearchIF):
    def __init__(
        self,
        embedding_model,
        key: str,
        service_endpoint: str,
        content_field="content",
        vector_field="content_vector",
        content_analyzer="standard.lucene",
        id_field="id",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        # self.index_name = index_name
        self.embedding_model = embedding_model
        self.id_field = id_field
        self.content_field = content_field
        self.content_analyzer = content_analyzer
        self.vector_field = vector_field

        self.service_endpoint = service_endpoint
        self.key = key

    def get_client(self):
        return SearchClient(
            self.service_endpoint, self.index_name, AzureKeyCredential(self.key)
        )

    async def get_async_client(self) -> AsyncSearchClient:
        return AsyncSearchClient(
            self.service_endpoint, self.index_name, AzureKeyCredential(self.key)
        )

    async def get_async_index_client(self) -> AsyncSearchIndexClient:
        return AsyncSearchIndexClient(
            self.service_endpoint, AzureKeyCredential(self.key)
        )

    def get_index_client(self):
        return SearchIndexClient(self.service_endpoint, AzureKeyCredential(self.key))

    def get_embeddings(self, text: str):
        try:
            vector = self.embedding_model.embed_query(text)
            return vector
        except Exception as e:
            logger.error(f"get_embeddings Error with text: {text}")
            raise e

    def search(
        self,
        query: str,
        n: int = 3,
        type: str = "hybrid",
        **kwargs,
    ) -> List[Document]:
        """검색 쿼리와 유사한 문서를 하이브리드 검색합니다.

        Args:
            query (str | None, optional): 검색 쿼리. 기본값은 None입니다.
            n (int, optional): k_nearest_neighbors. 기본값은 3입니다.
            type (str, optional): 검색 유형 (hybrid, vector, text). 기본값은 "hybrid"입니다.
            content_field (str, optional): 벡터의 원래 text 를 저장한 필드 이름. 기본값은 "content"입니다.
            vector_field (str, optional): 벡터 검색을 수행할 필드 이름. 기본값은 "content_vector"입니다.
            **kwargs: SearchClient search 메서드에 추가 키워드 인자. 필터 검색을 하려면 filter 키워드에 OData $filter expression을 전달하면 됩니다.

        Returns:
            list[dict]: search results. 각 결과의 metadata에는 '@search.score' 필드가 포함되어 있어 검색 결과의 관련성 점수를 확인할 수 있습니다.
        """

        if type != "text":
            vector_query = VectorizedQuery(
                vector=self.get_embeddings(query),
                k_nearest_neighbors=n,
                fields=self.vector_field,
            )
            kwargs["vector_queries"] = [vector_query]
        if type != "vector":
            kwargs["search_text"] = query

        documents = []
        with self.get_client() as client:
            results = client.search(**kwargs, top=n)

            for result in results:
                metadata = {
                    k: v
                    for k, v in result.items()
                    if k not in [self.content_field, self.vector_field]
                }
                doc = Document(
                    page_content=result.get(self.content_field) or "", metadata=metadata
                )
                documents.append(doc)
        return documents

    def search_n_get_db_data(
        self, db: Session, model: Base, query: str, n: int = 3, **kwargs
    ):
        results = self.search(query, n, **kwargs)
        ids = [result.metadata.get(self.id_field) for result in results]
        return db.query(model).filter(model.id.in_(ids)).all()

    def delete(self, id: str):
        with self.get_client() as search_client:
            search_client.delete_documents({self.id_field: id})

    def batch_delete(self, ids: List[str]):
        inputs = [{self.id_field: id} for id in ids]
        with self.get_client() as search_client:
            search_client.delete_documents(inputs)

    def insert(self, data_list: List[Dict], can_create_index: bool = True):
        """
        azure search id field must be STRING.

        Args:
            data_list (List[Dict]): [{"page_content":"content1","metadata": {"id":"id_value","key1":"value1"}}]
        """
        try:
            with self.get_client() as search_client:
                formatted_list = []
                for data in data_list:
                    formatted = {}
                    content = data["page_content"]
                    formatted[self.content_field] = content  # "content"
                    metadata = data["metadata"]
                    content_vector = self.get_embeddings(content)
                    formatted[self.vector_field] = content_vector  # "content_vector"
                    formatted.update(metadata)
                    formatted_list.append(formatted)
                    # content = data.pop("page_content", "")
                    # metadata = data.pop("metadata", {})
                    # data[self.content_field] = content
                    # content_vector = self.get_embeddings(content)
                    # data[self.vector_field] = content_vector
                    # data.update(metadata)
                search_client.upload_documents(formatted_list)
                return data_list
        except ResourceNotFoundError as e:
            if can_create_index:
                try:
                    self.create_index(formatted_list)
                    with self.get_client() as search_client:
                        search_client.upload_documents(formatted_list)
                    return data_list
                except:
                    raise
            else:
                raise e
        except Exception as e:
            raise e

    # Type mapper function
    def get_edm_type(self, value):
        if value is None:
            return None
        if isinstance(value, bool):
            return "Edm.Boolean"
        elif isinstance(value, int):
            return "Edm.Int64"
        elif isinstance(value, str):
            return "Edm.String"
        elif isinstance(value, datetime):
            return "Edm.DateTimeOffset"
        elif isinstance(value, list):
            # Check the type of the first non-None item in the list to determine collection type
            non_null_items = [item for item in value if item is not None]
            if non_null_items:
                item_type = self.get_edm_type(non_null_items[0])
                return f"Collection({item_type})"
        return None

    # Generate SimpleField specifications
    def generate_simple_fields(self, data_list: List[Dict]):
        from azure.search.documents.indexes.models import SimpleField

        # Dictionary to store the fields and their types
        field_types = {}

        # Loop through each record to determine types for each field
        for item in data_list:
            for key, value in item.items():
                if key not in [
                    self.content_field,
                    self.vector_field,
                    self.id_field,
                ] and (key not in field_types or field_types[key] is None):
                    # Assign a type if field hasn't been assigned one yet or is None, excluding self.content_field and self.vector_field
                    field_types[key] = self.get_edm_type(value)

        for key, edm_type in field_types.items():
            if edm_type is None:
                field_types[key] = "Edm.String"

        # Build SimpleField definitions
        simple_fields = [
            SimpleField(
                name=f"{name}", type=f"{edm_type}", filterable=True, facetable=True
            )
            for name, edm_type in field_types.items()
        ]
        return simple_fields

    def create_index(self, data_list: List[Dict]):
        """
        Args:
            data_list (List[Dict]): data_list should be contains self.id_field,self.content_field,self.vector_filed keys.
        """
        logger.debug(f"\tIndex {self.index_name} creating ..")
        from azure.search.documents.indexes import SearchIndexClient
        from azure.search.documents.indexes.models import (
            HnswAlgorithmConfiguration,
            ScoringProfile,
            SearchableField,
            SearchField,
            SearchFieldDataType,
            SearchIndex,
            SemanticConfiguration,
            SemanticField,
            SemanticPrioritizedFields,
            SemanticSearch,
            SimpleField,
            TextWeights,
            VectorSearch,
            VectorSearchProfile,
        )

        sample_text = "example"
        embedding_vector = self.embedding_model.embed_query(sample_text)
        dimension = len(embedding_vector)

        fields = [
            SimpleField(
                name=self.id_field, type="Edm.String", filterable=True, key=True
            ),
            SearchableField(
                name=self.content_field,
                type="Edm.String",
                analyzer_name=self.content_analyzer,
            ),
            SearchField(
                name=self.vector_field,
                type=SearchFieldDataType.Collection(SearchFieldDataType.Single),
                hidden=False,
                searchable=True,
                filterable=False,
                sortable=False,
                facetable=False,
                vector_search_dimensions=dimension,
                vector_search_profile_name="myHnswProfile",
            ),
        ]
        fields.extend(self.generate_simple_fields(data_list))

        index = SearchIndex(
            name=self.index_name,
            fields=fields,
            semantic_search=SemanticSearch(
                default_configuration_name="default",
                configurations=[
                    SemanticConfiguration(
                        name="default",
                        prioritized_fields=SemanticPrioritizedFields(
                            title_field=None,
                            content_fields=[
                                SemanticField(field_name=self.content_field)
                            ],
                        ),
                    )
                ],
            ),
            vector_search=VectorSearch(
                algorithms=[
                    HnswAlgorithmConfiguration(
                        name="myHnsw",
                    )
                ],
                profiles=[
                    VectorSearchProfile(
                        name="myHnswProfile",
                        algorithm_configuration_name="myHnsw",
                    ),
                ],
            ),
            scoring_profiles=[
                ScoringProfile(
                    name="q5v5",
                    text_weights=TextWeights(
                        weights={self.content_field: 5, self.vector_field: 5}
                    ),
                )
            ],
            default_scoring_profile="q5v5",
        )
        with SearchIndexClient(
            self.service_endpoint, AzureKeyCredential(self.key)
        ) as client:
            client.create_index(index)
            logger.debug(f"\tIndex {self.index_name} created.")
