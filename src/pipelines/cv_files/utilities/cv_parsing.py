"""Text extraction for CV files (PDF and DOCX).

Plain Python on purpose: no Spark, so it can be unit-tested locally in tests/ and
reused by the pipeline through a Python UDF.
"""

import io

from docx import Document
from pypdf import PdfReader


def extract_text(content, file_name):
    """Extract plain text from a CV file. Returns (text, None) on success or (None, error) on failure,
    so one unreadable file never fails the pipeline. Plain Python on purpose: unit-tested in tests/."""
    try:
        if content is None:
            return (None, "no content")

        name = (file_name or "").lower()
        if name.endswith(".pdf"):
            return (_pdf_text(bytes(content)), None)
        if name.endswith(".docx"):
            return (_docx_text(bytes(content)), None)
        return (None, "unsupported format")
    except Exception as e:  # one broken file must not stop the pipeline
        return (None, f"{type(e).__name__}: {e}")


def _pdf_text(content):
    """Text of every page, one page per block. Image-only (scanned) pages give empty text."""
    reader = PdfReader(io.BytesIO(content))
    pages = [(page.extract_text() or "").strip() for page in reader.pages]
    return "\n".join(p for p in pages if p)


def _docx_text(content):
    """Paragraphs first, then table cells: some CV templates keep skills in a table."""
    doc = Document(io.BytesIO(content))
    lines = [p.text.strip() for p in doc.paragraphs if p.text.strip()]
    for table in doc.tables:
        for row in table.rows:
            cells = []
            for cell in row.cells:
                text = cell.text.strip()
                if text and text not in cells:  # merged cells repeat their text
                    cells.append(text)
            if cells:
                lines.append(" | ".join(cells))
    return "\n".join(lines)
