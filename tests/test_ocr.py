import asyncio
import sys
import types
import unittest

from llm_utils.ocr.file_handler import OCR_CONFIG


def has_openpyxl() -> bool:
    try:
        import openpyxl  # noqa: F401

        return True
    except Exception:
        return False


def run_async(coro):
    return asyncio.get_event_loop().run_until_complete(coro)


@unittest.skipUnless(has_openpyxl(), "requires openpyxl")
class TestExcelHandler(unittest.TestCase):
    def setUp(self) -> None:
        # 지연 임포트: openpyxl이 있을 때만 ExcelHandler를 로드
        from llm_utils.ocr.excel_reader import ExcelHandler  # type: ignore

        self.ExcelHandler = ExcelHandler
        self.config = OCR_CONFIG()
        self.config.endpoint = ""
        self.config.subscription_key = ""
        self.config.api_version = ""
        self.config.ssl_verify = True
        self.handler = self.ExcelHandler(self.config)

    def test_extract_text_xlsx_html(self) -> None:
        # 간단한 워크북을 메모리에서 생성 후 bytes로 저장
        from io import BytesIO

        import openpyxl

        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "Sheet1"
        ws["A1"] = "Header1"
        ws["B1"] = "Header2"
        ws["A2"] = "v1"
        ws["B2"] = "v2"

        bio = BytesIO()
        wb.save(bio)
        payload = bio.getvalue()

        result = run_async(
            self.handler.extract_text(
                filename="test.xlsx", payload=payload, parsing_html=True
            )
        )
        self.assertIsInstance(result, str)
        self.assertIn("<table>", result)
        self.assertIn("Sheet Name : Sheet1", result)


class TestFileHandlerFactorySmoke(unittest.TestCase):
    def test_supported_extensions(self) -> None:
        from llm_utils.ocr.file_handler import FileHandlerFactory

        exts = FileHandlerFactory.get_supported_extensions()
        self.assertIn(".pdf", exts)
        self.assertIn(".xlsx", exts)
        self.assertIn(".xls", exts)


class TestPDFHandlerMock(unittest.TestCase):
    def test_pdf_handler_with_mocked_client(self) -> None:
        # Azure CU 클라이언트를 모킹하기 위해 cu_client 모듈을 선행 모킹
        class DummyClient:
            def __init__(self, *args, **kwargs):
                pass

            def begin_analyze(self, analyzer_id: str, file_location: str):
                class DummyResponse:
                    headers = {"operation-location": "https://example/op?api-version=1"}

                return DummyResponse()

            def poll_result(self, response):
                return {"result": {"contents": [{"markdown": "# Title\n\nHello PDF"}]}}

        dummy_mod = types.ModuleType("llm_utils.ocr.tools.cu_client")
        dummy_mod.AzureContentUnderstandingClient = DummyClient
        sys.modules["llm_utils.ocr.tools.cu_client"] = dummy_mod

        from llm_utils.ocr.pdf_reader import PDFHandler  # 모킹 이후 임포트

        cfg = OCR_CONFIG()
        cfg.endpoint = "x"
        cfg.subscription_key = "x"
        cfg.api_version = "x"
        cfg.ssl_verify = True

        handler = PDFHandler(cfg)

        content = run_async(
            handler.extract_text(filename="sample.pdf", payload=b"%PDF-1.7")
        )
        self.assertEqual(content, "# Title\n\nHello PDF")


if __name__ == "__main__":
    unittest.main(verbosity=2)
