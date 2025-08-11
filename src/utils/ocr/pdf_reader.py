import logging
import os
from typing import Optional

import aiofiles

from .file_handler import OCR_CONFIG, FileHandler
from .tools.cu_client import AzureContentUnderstandingClient

logger = logging.getLogger("app")


class PDFHandler(FileHandler):
    """
    PDF 파일 처리를 위한 핸들러
    """

    @staticmethod
    def get_type() -> str:
        return "pdf"

    def __init__(self, ocr_config: OCR_CONFIG):
        """
        Azure Content Understanding Client 초기화
        """
        try:
            self.cu_client = AzureContentUnderstandingClient(
                endpoint=ocr_config.endpoint,
                subscription_key=ocr_config.subscription_key,
                api_version=ocr_config.api_version,
                ssl_verify=ocr_config.ssl_verify,
            )
            logger.info("Azure Content Understanding Client initialized Successfully")
        except Exception as e:
            logger.error(f"Failed to initialize Azure CU client: {e}")
            raise

    async def extract_text(
        self,
        *,
        filename: str,
        payload: bytes | None = None,
        filepath: str | None = None,
        use_azure_cu: bool = True,
    ) -> Optional[str]:
        """
        PDF 파일에서 텍스트를 추출하는 함수

        filepath 와 payload 중 1개의 값은 반드시 제공되어야 합니다.
        """

        use_tempfile = True if payload else False
        try:
            file_path = None
            if filepath:
                if os.path.exists(filepath):
                    file_path = filepath
                else:
                    raise FileNotFoundError(f"File not found: {filepath}")
            elif use_tempfile:
                async with aiofiles.tempfile.NamedTemporaryFile(
                    suffix=".pdf", delete=False
                ) as file:
                    await file.write(payload)
                    file_path = file.name
            else:
                raise ValueError("Either payload or filepath must be provided")

            # CU로 분석 시작
            DEFULAT_ANALYZER_ID = "prebuilt-documentAnalyzer"
            response = self.cu_client.begin_analyze(
                analyzer_id=DEFULAT_ANALYZER_ID,
                file_location=file_path,
            )

            result_json = self.cu_client.poll_result(response)

            content = (
                result_json.get("result", {}).get("contents", [])[0].get("markdown")
            )

            if content:
                logger.info(f"Successfully extracted text from {filename}")
                return content
            else:
                logger.warning(f"No content found in the PDF file: {filename}")
                return None

        except Exception as e:
            logger.error(f"Error extracting text from PDF {filename}: {str(e)}")
            return None

        finally:
            if use_tempfile:
                try:
                    if os.path.exists(file_path):
                        os.unlink(file_path)
                        logger.debug(f"Temporary file deleted: {file_path}")
                except Exception as e:
                    logger.warning(f"Failed to delete temporary file {file_path}: {e}")
