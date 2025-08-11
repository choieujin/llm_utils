from enum import Enum

from .vector_search_if import VectorSearchIF


class VectorSearchType(Enum):
    FAISS = "faiss"
    AZURE_AISEARCH = "azure_aisearch"


class VectorSearchFactory:

    @classmethod
    def get_vector_search_client(
        cls, type: VectorSearchType, **kwargs
    ) -> VectorSearchIF:
        if type == VectorSearchType.AZURE_AISEARCH:
            from .azure_aisearch import AzureAISearchClient

            return AzureAISearchClient(**kwargs)
        elif type == VectorSearchType.FAISS:
            from .faiss import FaissSearch

            return FaissSearch(**kwargs)
