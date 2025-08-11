import asyncio
import io
import logging
import os
import shutil
import sys
import tempfile
from typing import List, Optional

import aiofiles
import openpyxl
import pandas as pd
import xlrd
from openpyxl.worksheet.worksheet import Worksheet

from .file_handler import OCR_CONFIG, FileHandler

logger = logging.getLogger("app")


class ExcelHandler(FileHandler):
    """Excel 파일 처리를 위한 핸들러"""

    @staticmethod
    def get_type() -> str:
        return "excel"

    def __init__(self, ocr_config: OCR_CONFIG):
        super().__init__(ocr_config)

    async def extract_text(
        self,
        *,
        filename: str,
        payload: bytes | None = None,
        filepath: str | None = None,
        parsing_html: bool = True,
    ) -> Optional[str]:
        """
        Excel 파일에서 html tag구조의 table 형식으로 변환하는 함수

        filepath 와 payload 중 1개의 값은 반드시 제공되어야 합니다.
        """
        try:
            # 파일 확장자 확인
            file_extension = os.path.splitext(filename)[1].lower()
            is_xls = file_extension == ".xls"

            if filepath and not payload:
                async with aiofiles.open(filepath, "rb") as f:
                    payload = await f.read()

            if is_xls:
                # .xls 파일을 LibreOffice로 xlsx로 변환 시도
                converted_payload = await self._convert_xls_to_xlsx_with_libreoffice(
                    payload, filename
                )

                if converted_payload:
                    # 변환 성공 시 xlsx로 처리
                    payload = converted_payload
                    is_xls = False
                    logger.info(f"LibreOffice 변환 후 xlsx로 처리: {filename}")
                else:
                    # 변환 실패 시 기존 xlrd 방식으로 처리
                    logger.info(f"LibreOffice 변환 실패, xlrd로 처리: {filename}")

            if parsing_html:
                if is_xls:
                    # .xls 파일은 xlrd로 처리 (LibreOffice 변환 실패 시)
                    return self._extract_text_from_xls_html(payload, filename)
                else:
                    # .xlsx 파일은 openpyxl로 처리
                    wb = openpyxl.load_workbook(io.BytesIO(payload))

                    table_per_sheet: List[str] = []
                    # sheet마다 적용
                    for sheet_name in wb.sheetnames:
                        sheet = wb[sheet_name]
                        # 그냥 표 정보 임베딩의 경우 병합 셀에 대한 별도 처리가 필요 없다.
                        if sheet.sheet_state == "hidden":
                            # 숨겨진 시트는 읽지 않음.
                            continue

                        table: str = self._make_html_table(sheet)
                        introduction = f"Sheet Name : {sheet_name}\n"
                        table_per_sheet.append(introduction + table)
                    return "\n".join(table_per_sheet)
            else:
                if is_xls:
                    # .xls 파일은 xlrd로 처리 (LibreOffice 변환 실패 시)
                    return self._extract_text_from_xls_plain(payload, filename)
                else:
                    # .xlsx 파일은 pandas로 처리
                    df_dicts = pd.read_excel(
                        io.BytesIO(payload), header=None, sheet_name=None
                    )
                    return "\n".join(
                        [
                            f"Sheet Name : {sheet_name}\n{df.to_string(index=False)}"
                            for sheet_name, df in df_dicts.items()
                        ]
                    )

        except Exception as e:
            logger.error(f"Error extracting text from Excel {filename}: {str(e)}")
            return None

    def _find_libreoffice_path(self) -> Optional[str]:
        """LibreOffice 실행 파일 경로 찾기"""
        try:
            # 시스템 PATH에서 찾기 (Linux, Docker 환경 우선)
            soffice_cmd = shutil.which("soffice")
            if soffice_cmd:
                return soffice_cmd

            # macOS 기본 설치 위치
            if sys.platform == "darwin":
                mac_path = "/Applications/LibreOffice.app/Contents/MacOS/soffice"
                if os.path.exists(mac_path):
                    return mac_path

        except Exception:
            pass

        return None

    async def _convert_xls_to_xlsx_with_libreoffice(
        self, payload: bytes, filename: str
    ) -> Optional[bytes]:
        """LibreOffice를 사용하여 xls 파일을 xlsx로 변환"""
        try:
            libreoffice_path = self._find_libreoffice_path()
            if not libreoffice_path:
                logger.warning(
                    "LibreOffice가 설치되지 않았습니다. xlrd로 처리합니다. 이 경우 merged_cell 정보가 손실됩니다."
                )
                return None

            # 임시 디렉토리 생성 - 내부에 생성되는 모든 파일 알아서 삭제됨
            with tempfile.TemporaryDirectory() as temp_dir:
                # 임시 xls 파일 생성
                temp_xls_path = os.path.join(temp_dir, filename)
                async with aiofiles.open(temp_xls_path, "wb") as f:
                    await f.write(payload)

                cmd = [
                    libreoffice_path,
                    "--headless",
                    "--convert-to",
                    "xlsx",
                    "--outdir",
                    temp_dir,
                    temp_xls_path,
                ]

                # subprocess를 async로 실행
                process = await asyncio.create_subprocess_exec(
                    *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
                )

                stdout, stderr = await asyncio.wait_for(
                    process.communicate(), timeout=60
                )

                if process.returncode == 0:
                    # 변환된 xlsx 파일 경로
                    input_stem = os.path.splitext(filename)[0]
                    converted_xlsx_path = os.path.join(temp_dir, f"{input_stem}.xlsx")

                    if os.path.exists(converted_xlsx_path):
                        # 변환된 xlsx 파일 읽기
                        async with aiofiles.open(converted_xlsx_path, "rb") as f:
                            xlsx_payload = await f.read()
                        logger.info(f"LibreOffice 변환 성공: {filename}")
                        return xlsx_payload
                    else:
                        logger.error(
                            f"변환된 xlsx 파일을 찾을 수 없습니다: {converted_xlsx_path}"
                        )
                        return None
                else:
                    logger.error(f"LibreOffice 변환 실패: {stderr.decode()}")
                    return None

        except asyncio.TimeoutError:
            logger.error("LibreOffice 변환 시간 초과")
            return None
        except Exception as e:
            logger.error(f"LibreOffice 변환 중 오류: {str(e)}")
            return None

    def _extract_text_from_xls_html(self, payload: bytes, filename: str) -> str:
        """xls 파일에서 HTML 테이블 형식으로 텍스트 추출"""
        try:
            workbook = xlrd.open_workbook(file_contents=payload)
            table_per_sheet: List[str] = []

            for sheet_name in workbook.sheet_names():
                sheet = workbook.sheet_by_name(sheet_name)
                table = self._make_html_table_from_xlrd(sheet)
                introduction = f"Sheet Name : {sheet_name}\n"
                table_per_sheet.append(introduction + table)

            return "\n".join(table_per_sheet)
        except Exception as e:
            logger.error(f"Error extracting HTML from xls file {filename}: {str(e)}")
            return ""

    def _extract_text_from_xls_plain(self, payload: bytes, filename: str) -> str:
        """xls 파일에서 일반 텍스트 형식으로 추출"""
        try:
            workbook = xlrd.open_workbook(file_contents=payload)
            text_per_sheet: List[str] = []

            for sheet_name in workbook.sheet_names():
                sheet = workbook.sheet_by_name(sheet_name)
                sheet_text = f"Sheet Name : {sheet_name}\n"

                for row_idx in range(sheet.nrows):
                    row_data = []
                    for col_idx in range(sheet.ncols):
                        cell_value = sheet.cell_value(row_idx, col_idx)
                        row_data.append(
                            str(cell_value) if cell_value is not None else ""
                        )
                    sheet_text += "\t".join(row_data) + "\n"

                text_per_sheet.append(sheet_text)

            return "\n".join(text_per_sheet)
        except Exception as e:
            logger.error(
                f"Error extracting plain text from xls file {filename}: {str(e)}"
            )
            return ""

    def _make_html_table_from_xlrd(self, sheet) -> str:
        """xlrd sheet로부터 HTML 테이블 생성 - 빈 줄 인덱스 추적하여 맨 뒤 연속 빈 줄 제거"""
        html_table = "<table>"
        empty_row_indices = []  # 빈 행의 인덱스를 저장
        rows_html = []  # 각 행의 HTML을 저장

        # 모든 행을 먼저 처리하여 빈 행 인덱스 수집
        for row_idx in range(sheet.nrows):
            is_empty_row = True
            row_html = "<tr>"

            for col_idx in range(sheet.ncols):
                cell_value = sheet.cell_value(row_idx, col_idx)
                value = str(cell_value) if cell_value is not None else ""
                if value.strip():  # 공백 제거 후 값이 있으면 빈 행이 아님
                    is_empty_row = False

                if row_idx == 0:
                    row_html += f"<th>{value}</th>"
                else:
                    row_html += f"<td>{value}</td>"

            row_html += "</tr>"
            rows_html.append(row_html)

            if is_empty_row:
                empty_row_indices.append(row_idx)

        rows_html = self._trim_trailing_empty_rows(rows_html, empty_row_indices)

        # 최종 HTML 테이블 생성
        html_table += "".join(rows_html)
        html_table += "</table>"
        return html_table

    def _make_html_table(self, sheet: Worksheet) -> str:
        """엑셀 시트로부터 합리적으로 Table Data를 추출해 html table 형식으로 반환한다.
        rowSpan과 colSpan을 반영한다.
        Parsemode.EMBEDDING일때 사용

        Args:
            sheet (Worksheet): 목표로 하는 Worksheet

        Returns:
            str: 변환된 html table
        """
        max_candidate = (1, 1, sheet.max_row, sheet.max_column)

        # 최대 면적을 갖는 직사각형을 자르고 html table로 반환
        if max_candidate:
            start_row, start_col, end_row, end_col = max_candidate
            html_table = "<table>"
            empty_row_indices = []  # 빈 행의 인덱스를 저장
            rows_html = []  # 각 행의 HTML을 저장

            # 모든 행을 먼저 처리하여 빈 행 인덱스 수집
            for row_idx, row in enumerate(
                sheet.iter_rows(
                    min_row=start_row,
                    max_row=end_row,
                    min_col=start_col,
                    max_col=end_col,
                ),
                start=start_row,
            ):
                is_empty_row = True
                row_html = "<tr>"

                for cell in row:
                    value = cell.value if cell.value is not None else ""
                    if str(value).strip():  # 공백 제거 후 값이 있으면 빈 행이 아님
                        is_empty_row = False

                    # 병합 셀 처리하기
                    merged_range = None
                    for range_ in sheet.merged_cells.ranges:
                        if cell.coordinate in range_:
                            merged_range = range_
                            break

                    if merged_range:
                        rowspan = merged_range.max_row - merged_range.min_row + 1
                        colspan = merged_range.max_col - merged_range.min_col + 1

                        # 병합 셀이지만, top-left가 아니면 의미 없으므로 skip
                        if (
                            cell.row != merged_range.min_row
                            or cell.column != merged_range.min_col
                        ):
                            continue

                        # rowspan과 colspan 값을 기반으로 cell 값 살려내기
                        rowspan_str = f" rowSpan={rowspan}" if rowspan > 1 else ""
                        colspan_str = f" colSpan={colspan}" if colspan > 1 else ""

                        if row_idx == start_row:
                            row_html += f"<th{rowspan_str}{colspan_str}>{value}</th>"
                        else:
                            row_html += f"<td{rowspan_str}{colspan_str}>{value}</td>"
                    else:
                        if row_idx == start_row:
                            row_html += f"<th>{value}</th>"
                        else:
                            row_html += f"<td>{value}</td>"

                row_html += "</tr>"
                rows_html.append(row_html)

                if is_empty_row:
                    empty_row_indices.append(row_idx)

            # 맨 뒤의 연속된 빈 행들을 제거
            rows_html = self._trim_trailing_empty_rows(rows_html, empty_row_indices)

            # 최종 HTML 테이블 생성
            html_table += "".join(rows_html)
            html_table += "</table>"
            return html_table
        else:
            return ""

    def _trim_trailing_empty_rows(
        self, rows_html: List[str], empty_row_indices: List[int]
    ) -> List[str]:
        """HTML 행 리스트의 마지막에 있는 연속된 빈 행들을 제거합니다."""
        if not empty_row_indices:
            return rows_html

        # 맨 마지막 빈 행부터 시작해서 연속된 빈 행들만 찾기
        last_empty_start_index = -1
        consecutive_count = 0

        # 맨 마지막 빈 행부터 역순으로 확인
        for i in range(len(empty_row_indices) - 1, -1, -1):
            current_empty_row_index = empty_row_indices[i]

            if i == len(empty_row_indices) - 1:
                last_empty_start_index = current_empty_row_index
                consecutive_count = 1
            elif empty_row_indices[i + 1] - current_empty_row_index == 1:
                last_empty_start_index = current_empty_row_index
                consecutive_count += 1
            else:
                break

        # 맨 뒤에 연속된 빈 행이 2개 이상일 때만 제거
        if last_empty_start_index != -1 and consecutive_count >= 2:
            trimmed_rows_html = rows_html[:last_empty_start_index]
            logger.debug(
                f"[ExcelReader] 맨 뒤 연속 빈 행들 제거 (행 {last_empty_start_index + 1}부터, {consecutive_count}개 행)"
            )
            return trimmed_rows_html
        elif consecutive_count == 1:
            logger.debug(
                f"[ExcelReader] 맨 뒤에 단일 빈 행이 있어 보존됨 (행 {empty_row_indices[-1] + 1})"
            )
        else:
            logger.debug(f"[ExcelReader] 맨 뒤에 연속된 빈 행이 없어 보존됨")

        return rows_html
