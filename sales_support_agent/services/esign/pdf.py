"""Small PDF builder and merger for agreement packets.

Template agreements are rendered here. Uploaded PDFs stay byte-for-byte as the
document the signer reviews. The audit certificate is appended only after both
parties have signed, and it is excluded from the document fingerprint.
"""

from __future__ import annotations

from io import BytesIO

from sales_support_agent.services.esign.errors import EsignError


MAX_UPLOAD_BYTES = 8 * 1024 * 1024
_LINE_WIDTH = 88
_LINES_PER_PAGE = 42


def assert_readable_pdf(data: bytes) -> None:
    """Reject anything that is not a PDF we can append a certificate to."""

    if not data:
        raise EsignError("Choose a PDF to send.")
    if len(data) > MAX_UPLOAD_BYTES:
        raise EsignError("That PDF is larger than 8 MB. Export a smaller file.")
    if not data.startswith(b"%PDF"):
        raise EsignError("That file is not a PDF.")
    try:
        from pypdf import PdfReader
    except ModuleNotFoundError as exc:  # pragma: no cover - dependency guard
        raise EsignError("PDF support is not installed on this server.") from exc
    try:
        reader = PdfReader(BytesIO(data))
        if reader.is_encrypted:
            raise EsignError(
                "That PDF is password-protected. Export a copy without a password."
            )
        if len(reader.pages) < 1:
            raise EsignError("That PDF has no pages.")
    except EsignError:
        raise
    except Exception as exc:
        raise EsignError(
            "That PDF could not be read. Export it again and upload the new file."
        ) from exc


def build_text_pdf(title: str, body: str) -> bytes:
    """Render plain agreement text as a multi-page letter PDF."""

    lines: list[tuple[bool, str]] = [(True, title.strip() or "Agreement")]
    lines.append((False, ""))
    for paragraph in body.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        wrapped = _wrap(paragraph)
        if not wrapped:
            lines.append((False, ""))
            continue
        lines.extend((False, line) for line in wrapped)
    pages: list[list[tuple[bool, str]]] = []
    for start in range(0, len(lines), _LINES_PER_PAGE):
        pages.append(lines[start:start + _LINES_PER_PAGE])
    return _serialize(pages)


def append_pdf(original: bytes, extra: bytes) -> bytes:
    """Append every page of ``extra`` after ``original`` without rewriting the first file's text."""

    assert_readable_pdf(original)
    assert_readable_pdf(extra)
    from pypdf import PdfReader, PdfWriter

    writer = PdfWriter()
    for blob in (original, extra):
        reader = PdfReader(BytesIO(blob))
        for page in reader.pages:
            writer.add_page(page)
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


def _wrap(paragraph: str) -> list[str]:
    text = " ".join(paragraph.split())
    if not text:
        return []
    lines: list[str] = []
    current = ""
    for word in text.split(" "):
        while len(word) > _LINE_WIDTH:
            chunk, word = word[:_LINE_WIDTH], word[_LINE_WIDTH:]
            if current:
                lines.append(current)
                current = ""
            lines.append(chunk)
        if not current:
            current = word
        elif len(current) + 1 + len(word) <= _LINE_WIDTH:
            current = f"{current} {word}"
        else:
            lines.append(current)
            current = word
    if current:
        lines.append(current)
    return lines


def _pdf_text(value: str) -> str:
    cleaned = (
        value.replace("\u2014", "-")
        .replace("\u2013", "-")
        .replace("\u2018", "'")
        .replace("\u2019", "'")
        .replace("\u201c", '"')
        .replace("\u201d", '"')
    )
    encoded = cleaned.encode("latin-1", "replace").decode("latin-1")
    return encoded.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def _page_stream(lines: list[tuple[bool, str]]) -> bytes:
    parts = ["BT", "54 750 Td"]
    first = True
    for bold, line in lines:
        font = "/F2 13 Tf" if bold else "/F1 10 Tf"
        if first:
            parts.append(font)
            first = False
        else:
            parts.append("0 -15 Td")
            parts.append(font)
        parts.append(f"({_pdf_text(line)}) Tj")
    parts.append("ET")
    return "\n".join(parts).encode("latin-1", "replace")


def _serialize(pages: list[list[tuple[bool, str]]]) -> bytes:
    page_numbers: list[int] = []
    objects: list[bytes] = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>",
    ]
    next_number = 5
    for lines in pages:
        page_numbers.append(next_number)
        stream = _page_stream(lines)
        objects.append(
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents "
            + f"{next_number + 1} 0 R".encode()
            + b" /Resources << /Font << /F1 3 0 R /F2 4 0 R >> >> >>"
        )
        objects.append(
            b"<< /Length " + str(len(stream)).encode() + b" >>\nstream\n" + stream + b"\nendstream"
        )
        next_number += 2
    kids = " ".join(f"{number} 0 R" for number in page_numbers)
    objects[1] = (
        f"<< /Type /Pages /Kids [{kids}] /Count {len(page_numbers)} >>".encode()
    )
    return _assemble(objects)


def _assemble(objects: list[bytes]) -> bytes:
    out = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for index, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out.extend(f"{index} 0 obj\n".encode())
        out.extend(body)
        out.extend(b"\nendobj\n")
    xref = len(out)
    out.extend(f"xref\n0 {len(objects) + 1}\n".encode())
    out.extend(b"0000000000 65535 f \n")
    for offset in offsets[1:]:
        out.extend(f"{offset:010d} 00000 n \n".encode())
    out.extend(
        f"trailer << /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode()
    )
    return bytes(out)
