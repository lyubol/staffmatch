"""Unit tests for the CV parser used by the cv_files pipeline.

Run locally from the repo root:  pip install -r requirements-dev.txt  then  pytest
The parser is plain Python, so these tests need no Spark and no workspace.
"""

import io
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "pipelines" / "cv_files"))

from utilities.cv_parsing import extract_text  # noqa: E402


def make_docx(paragraphs, table_rows=None):
    """A DOCX in memory with the given paragraphs and an optional table."""
    from docx import Document

    doc = Document()
    for text in paragraphs:
        doc.add_paragraph(text)
    if table_rows:
        table = doc.add_table(rows=len(table_rows), cols=len(table_rows[0]))
        for r, row in enumerate(table_rows):
            for c, text in enumerate(row):
                table.cell(r, c).text = text
    buf = io.BytesIO()
    doc.save(buf)
    return buf.getvalue()


def make_pdf(lines):
    """A one-page text PDF in memory (reportlab is a test-only dependency)."""
    canvas = pytest.importorskip("reportlab.pdfgen.canvas")
    buf = io.BytesIO()
    pdf = canvas.Canvas(buf)
    for i, line in enumerate(lines):
        pdf.drawString(72, 800 - 20 * i, line)
    pdf.save()
    return buf.getvalue()


def test_docx_paragraphs_and_table():
    content = make_docx(["Priya Nair", "Senior Data Engineer"], [["Skills", "Apache Spark, Python"]])
    text, error = extract_text(content, "E0042_20261119.docx")
    assert error is None
    assert "Priya Nair" in text
    assert "Senior Data Engineer" in text
    assert "Apache Spark, Python" in text  # skills kept in a table are not lost


def test_docx_merged_cells_not_repeated():
    from docx import Document

    doc = Document()
    table = doc.add_table(rows=1, cols=2)
    table.cell(0, 0).merge(table.cell(0, 1)).text = "Key Skills"
    buf = io.BytesIO()
    doc.save(buf)
    text, error = extract_text(buf.getvalue(), "E0001_20261119.docx")
    assert error is None
    assert text.count("Key Skills") == 1


def test_pdf_text():
    content = make_pdf(["Alex Morgan", "Lead Data Scientist"])
    text, error = extract_text(content, "E0007_20261201.pdf")
    assert error is None
    assert "Alex Morgan" in text
    assert "Lead Data Scientist" in text


def test_pdf_without_text_returns_empty_text_not_error():
    # Image-only (scanned) PDFs parse fine but give no text; the pipeline's has_text rule
    # sends them to quarantine.
    from pypdf import PdfWriter

    writer = PdfWriter()
    writer.add_blank_page(width=595, height=842)
    buf = io.BytesIO()
    writer.write(buf)
    text, error = extract_text(buf.getvalue(), "E0003_20261205.pdf")
    assert error is None
    assert text == ""


def test_extension_is_case_insensitive():
    text, error = extract_text(make_docx(["Hello"]), "E0002_20260918.DOCX")
    assert error is None
    assert text == "Hello"


@pytest.mark.parametrize(
    "content, file_name, expected_error",
    [
        (b"plain text", "E0001_20261119.txt", "unsupported format"),
        (None, "E0001_20261119.pdf", "no content"),
    ],
)
def test_known_failures(content, file_name, expected_error):
    assert extract_text(content, file_name) == (None, expected_error)


def test_broken_file_returns_error_instead_of_raising():
    text, error = extract_text(b"this is not a pdf", "E0001_20261119.pdf")
    assert text is None
    assert error and error.split(":")[0].endswith("Error")
