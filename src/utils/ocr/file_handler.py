import logging
import os
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Optional

import aiofiles

logger = logging.getLogger("app")


class OCR_CONFIG:
    endpoint: str
    subscription_key: str
    api_version: str
    ssl_verify: bool


class FileHandler(ABC):
    """파일 처리를 위한 추상 클래스"""

    def __init__(self, ocr_config: OCR_CONFIG):
        self.ocr_config = ocr_config
        pass

    async def save_bytes_as_file(
        self, payload: bytes, filepath: str, filename: str
    ) -> str:
        """
        bytes를 디렉토리에 저장하고 경로를 반환하는 공통 함수
        디렉토리가 존재하지 않는 경우 자동으로 생성
        """

        # 디렉토리 자동 생성 (LoggingConfig.setup_log_directory() 패턴 활용)
        try:
            Path(filepath).mkdir(parents=True, exist_ok=True)
            logger.debug(f"Directory ensured: {filepath}")
        except PermissionError as e:
            logger.error(f"Permission denied creating directory {filepath}: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Error creating directory {filepath}: {str(e)}")
            raise

        full_path = os.path.join(filepath, filename)

        try:
            # aiofiles를 사용하여 비동기적으로 파일 저장
            async with aiofiles.open(full_path, "wb") as f:
                await f.write(payload)
            logger.debug(f"File saved successfully: {full_path}")
            return full_path
        except Exception as e:
            logger.error(f"Error saving attachment {filename}: {str(e)}")
            raise

    @staticmethod
    def get_extension(filename: str) -> str:
        """
        파일명에서 확장자를 추출하는 함수
        """
        return os.path.splitext(filename)[1]

    @staticmethod
    def get_type() -> str:
        pass

    @abstractmethod
    async def extract_text(
        self,
        *,
        filename: str,
        payload: bytes | None = None,
        filepath: str | None = None,
    ) -> Optional[str]:
        """
        파일에서 텍스트를 추출하는 추상 메서드
        각 파일 타입별로 구현해야 함
        """
        pass


class FileHandlerFactory:
    """파일 타입에 따라 적절한 핸들러를 반환하는 팩토리 클래스"""

    @staticmethod
    def get_handler(filename: str) -> "FileHandler":
        """
        파일명을 기반으로 적절한 파일 핸들러를 반환
        """
        filename_lower = filename.lower()

        if filename_lower.endswith(".pdf"):
            from utils.ocr.pdf_reader import PDFHandler

            return PDFHandler
        elif filename_lower.endswith((".xlsx", ".xls")):
            from utils.ocr.excel_reader import ExcelHandler

            return ExcelHandler
        else:
            raise ValueError(f"Unsupported file type: {filename}")

    @staticmethod
    def get_supported_extensions() -> list[str]:
        """지원되는 파일 확장자 목록을 반환"""
        return [".pdf", ".xlsx", ".xls", ".csv"]

    @staticmethod
    def is_supported(filename: str) -> bool:
        """파일이 지원되는 타입인지 확인"""
        filename_lower = filename.lower()
        return any(
            filename_lower.endswith(ext)
            for ext in FileHandlerFactory.get_supported_extensions()
        )
