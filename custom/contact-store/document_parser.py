"""Local, non-generative extraction. The caller must authorize the original first.

No summaries, network requests or external commands are executed by format readers.
Fatal/resource errors return no partial content as a completed result. The isolated
entry point bounds runtime/memory; larger valid files may require a streaming adapter.
"""
from __future__ import annotations

import csv
import io
import json
import os
from pathlib import Path, PurePosixPath
import posixpath
import subprocess
import stat
import sys
import tempfile
import zipfile
from xml.etree import ElementTree as ET

VERSION = "hermes_ext-document-parser-4"
MAX_ARCHIVE_DEPTH = 3
MAX_ODS_ROWS = 1_048_576
MAX_ODS_COLUMNS = 16_384
MAX_SOURCE_BYTES = None  # No product quota for the complete source file.
MAX_EXPANDED_BYTES = 512 * 1024 * 1024
MAX_MEMBER_BYTES = 128 * 1024 * 1024
MAX_RESULT_CHARS = 64 * 1024 * 1024
MAX_PARTS = 500_000
WALL_SECONDS = 90
CPU_SECONDS = 60
MEMORY_BYTES = 1536 * 1024 * 1024
NS = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main",
      "s": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
      "p": "http://schemas.openxmlformats.org/presentationml/2006/main",
      "a": "http://schemas.openxmlformats.org/drawingml/2006/main",
      "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships"}

class ExtractionError(Exception):
    def __init__(self, code: str, status: str = "failed"):
        self.code, self.status = code, status
        super().__init__(code)

class NoDoctype(ET.TreeBuilder):
    def doctype(self, name, pubid, system):
        raise ExtractionError("xml_doctype_forbidden")

def xml(data: bytes):
    return ET.fromstring(data, parser=ET.XMLParser(target=NoDoctype()))

class Parts:
    def __init__(self):
        self.items, self.chars = [], 0
        self.incomplete_status, self.error_type = None, None
    def add(self, locator, text="", needs_ocr=False, **meta):
        part = dict(locator=locator, text=text, needs_ocr=needs_ocr, **meta)
        self.chars += len(json.dumps(part, ensure_ascii=False))
        if self.chars > MAX_RESULT_CHARS or len(self.items) >= MAX_PARTS:
            raise ExtractionError("result_requires_streaming")
        self.items.append(part)

class Package:
    def __init__(self, path, budget=None):
        self.z = zipfile.ZipFile(path)
        try:
            infos = self.z.infolist()
            if len(infos) > 50_000: raise ExtractionError("archive_member_limit")
            total, names = 0, set()
            for info in infos:
                p = PurePosixPath(info.filename)
                mode = (info.external_attr >> 16) & 0xFFFF
                file_type = stat.S_IFMT(mode)
                components = info.filename.rstrip("/").split("/")
                if (info.filename in names or p.is_absolute() or ".." in p.parts
                    or any(c in ("", ".", "..") for c in components)
                    or "\\" in info.filename or ":" in info.filename or "\0" in info.orig_filename
                    or file_type not in (0, stat.S_IFREG, stat.S_IFDIR)
                    or (file_type == stat.S_IFDIR and not info.is_dir())
                    or (info.is_dir() and info.file_size != 0)):
                    raise ExtractionError("unsafe_archive_member")
                names.add(info.filename)
                if info.flag_bits & 1: raise ExtractionError("encrypted_document", "unsupported")
                total += info.file_size
                if info.file_size > MAX_MEMBER_BYTES or total > MAX_EXPANDED_BYTES:
                    raise ExtractionError("archive_expansion_limit")
                if info.file_size > 1024 * 1024 and info.file_size / max(info.compress_size, 1) > 250:
                    raise ExtractionError("archive_compression_ratio_limit")
            if budget is not None:
                budget[0] += total
                if budget[0] > MAX_EXPANDED_BYTES:
                    raise ExtractionError("archive_expansion_limit")
            self.names = names
        except BaseException:
            self.z.close()
            raise
    def read_xml(self, name): return xml(self.z.read(name))
    def close(self): self.z.close()

def plain(path, parts, kind):
    with path.open("rb") as binary: header = binary.read(4)
    if header.startswith((b"\xff\xfe\0\0", b"\0\0\xfe\xff")):
        raise ExtractionError("encoding_not_supported", "unsupported")
    encoding = "utf-16" if header.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
    try:
        with path.open("r", encoding=encoding, errors="strict", newline="") as stream:
            if kind in (".csv", ".tsv"):
                sample = stream.read(8192); stream.seek(0)
                if kind == ".tsv": dialect = csv.excel_tab
                else:
                    try: dialect = csv.Sniffer().sniff(sample, delimiters=",;\t|")
                    except csv.Error: dialect = csv.excel
                csv.field_size_limit(MAX_RESULT_CHARS)
                for row_no, row in enumerate(csv.reader(stream, dialect, strict=True), 1):
                    if any("\0" in cell for cell in row):
                        raise ExtractionError("binary_content_in_text", "unsupported")
                    parts.add(f"{kind[1:]}:row:{row_no}", json.dumps(row, ensure_ascii=False),
                              cells=[{"column": i, "value": v} for i, v in enumerate(row, 1)],
                              delimiter=dialect.delimiter)
            else:
                start = 0
                for chunk in iter(lambda: stream.read(64_000), ""):
                    if "\0" in chunk: raise ExtractionError("binary_content_in_text", "unsupported")
                    parts.add(f"text:chars:{start}:{start+len(chunk)}", chunk, encoding=encoding)
                    start += len(chunk)
                if not start: parts.add("text:chars:0:0", "", encoding=encoding)
    except UnicodeDecodeError: raise ExtractionError("encoding_not_supported", "unsupported")
    except csv.Error: raise ExtractionError("invalid_csv")

def word_text(node):
    chunks = []
    def visit(item):
        tag = item.tag.rsplit("}", 1)[-1]
        if tag in ("del", "ins"):
            chunks.append("[Tracked deletion: " if tag == "del" else "[Tracked insertion: ")
            for child in item: visit(child)
            chunks.append("]")
            return
        if tag in ("t", "delText"): chunks.append(item.text or "")
        elif tag == "tab": chunks.append("\t")
        elif tag in ("br", "cr"): chunks.append("\n")
        for child in item: visit(child)
    visit(node)
    return "".join(chunks)

def docx(path, parts, archive_budget=None):
    package = Package(path, archive_budget)
    try:
        if "word/document.xml" not in package.names: raise ExtractionError("invalid_docx")
        sources = ["word/document.xml"] + sorted(n for n in package.names if
            n.startswith("word/") and n.endswith(".xml") and
            PurePosixPath(n).name.startswith(("header", "footer", "footnotes", "endnotes", "comments")))
        def walk(container, location):
            for ordinal, child in enumerate(container, 1):
                tag = child.tag.rsplit("}", 1)[-1]
                loc = f"{location}/{tag}:{ordinal}"
                if tag == "p": parts.add(loc, word_text(child))
                elif tag == "tbl":
                    for ri, row in enumerate(child.findall("w:tr", NS), 1):
                        for ci, cell in enumerate(row.findall("w:tc", NS), 1):
                            cell_loc = f"{loc}/row:{ri}/cell:{ci}"
                            # Child paragraphs retain exact order; nested tables keep locators.
                            walk(cell, cell_loc)
                else: walk(child, loc)
        for name in sources: walk(package.read_xml(name), "docx:"+name)
        for name in sorted(package.names):
            if name.startswith("word/media/") and not name.endswith("/"):
                parts.add("docx:"+name, needs_ocr=True, reason="embedded_image_or_media_requires_adapter")
    finally: package.close()

def relationship_targets(root, prefix):
    output = {}
    for rel in root:
        if rel.get("TargetMode") == "External": continue
        target = rel.get("Target", "")
        normalized = posixpath.normpath(posixpath.join(prefix, target.lstrip("/"))) if not target.startswith("/") else target.lstrip("/")
        if normalized.startswith("../") or ":" in normalized or "\\" in normalized:
            raise ExtractionError("unsafe_office_relationship")
        output[rel.get("Id")] = normalized
    return output

def part_relationships(package, source):
    """Resolve package parts only; external relationships are never fetched."""
    path = PurePosixPath(source)
    name = str(path.parent / "_rels" / (path.name + ".rels"))
    if name not in package.names:
        return {}, []
    root = package.read_xml(name)
    ids = [rel.get("Id") for rel in root]
    if any(not item for item in ids) or len(ids) != len(set(ids)):
        raise ExtractionError("invalid_office_relationship")
    return relationship_targets(root, str(path.parent)), list(root)

def xlsx(path, parts, archive_budget=None):
    package = Package(path, archive_budget)
    try:
        workbook = package.read_xml("xl/workbook.xml")
        rels = relationship_targets(package.read_xml("xl/_rels/workbook.xml.rels"), "xl")
        shared = []
        if "xl/sharedStrings.xml" in package.names:
            shared = ["".join(t.text or "" for t in si.iter("{"+NS['s']+"}t")) for si in package.read_xml("xl/sharedStrings.xml")]
        formats, styles = {}, []
        if "xl/styles.xml" in package.names:
            st = package.read_xml("xl/styles.xml")
            formats = {int(n.get("numFmtId")): n.get("formatCode", "") for n in st.findall("s:numFmts/s:numFmt", NS)}
            styles = [int(n.get("numFmtId", "0")) for n in st.findall("s:cellXfs/s:xf", NS)]
        for sheet in workbook.findall("s:sheets/s:sheet", NS):
            title = sheet.get("name", "")
            source = rels.get(sheet.get("{"+NS['r']+"}id"))
            if not source: raise ExtractionError("missing_sheet_relationship")
            tree = package.read_xml(source)
            parts.add("xlsx:"+title, sheet=title, sheet_state=sheet.get("state", "visible"),
                      merged_ranges=[e.get("ref") for e in tree.findall("s:mergeCells/s:mergeCell", NS)])
            for cell in tree.findall("s:sheetData/s:row/s:c", NS):
                address, typ = cell.get("r"), cell.get("t", "n")
                raw = cell.findtext("s:v", default="", namespaces=NS)
                formula = cell.findtext("s:f", default=None, namespaces=NS)
                formula_node = cell.find("s:f", NS)
                if typ == "s":
                    try:
                        index = int(raw)
                        if index < 0: raise ValueError()
                        value = shared[index]
                    except (ValueError, IndexError): raise ExtractionError("invalid_shared_string")
                elif typ == "inlineStr": value = "".join(n.text or "" for n in cell.findall("s:is//s:t", NS))
                elif typ == "b": value = "TRUE" if raw == "1" else "FALSE" if raw == "0" else raw
                else: value = raw
                style_id = int(cell.get("s", "0"))
                if style_id < 0 or (styles and style_id >= len(styles)):
                    raise ExtractionError("invalid_cell_style")
                fmt_id = styles[style_id] if style_id < len(styles) else None
                fmt = formats.get(fmt_id)
                if fmt is None and fmt_id is not None:
                    try:
                        from openpyxl.styles.numbers import BUILTIN_FORMATS
                        fmt = BUILTIN_FORMATS.get(fmt_id)
                    except ImportError: pass
                text = value if formula is None else f"={formula}\nCached value: {value}"
                display_value = None
                if typ == "n" and raw and fmt:
                    try:
                        from openpyxl.styles.numbers import is_date_format
                        from openpyxl.utils.datetime import from_excel, CALENDAR_MAC_1904, CALENDAR_WINDOWS_1900
                        props = workbook.find("s:workbookPr", NS)
                        epoch = CALENDAR_MAC_1904 if props is not None and props.get("date1904") in ("1", "true") else CALENDAR_WINDOWS_1900
                        if is_date_format(fmt):
                            d = from_excel(float(raw), epoch=epoch)
                            display_value = d.isoformat() if hasattr(d, "isoformat") else str(d)
                            text += "\nDate/time: " + display_value
                    except (ImportError, ValueError, OverflowError): pass
                parts.add(f"xlsx:{title}!{address}", text, sheet=title, cell=address,
                          cell_type=typ, raw_value=raw, formula=formula,
                          formula_attributes=dict(formula_node.attrib) if formula_node is not None else None,
                          display_value=display_value, number_format_id=fmt_id, number_format=fmt)
            drawings = tree.findall("s:drawing", NS)
            sheet_rels, _ = part_relationships(package, source) if drawings else ({}, [])
            for index, drawing in enumerate(drawings, 1):
                target = sheet_rels.get(drawing.get("{" + NS['r'] + "}id"))
                if not target or target not in package.names:
                    raise ExtractionError("missing_drawing_relationship")
                drawing_tree = package.read_xml(target)
                if drawing_tree.tag != "{http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing}wsDr":
                    raise ExtractionError("invalid_xlsx_drawing")
                # An empty drawing container has no visual content to extract.
                # Anchors, extension nodes and unexpected text stay incomplete.
                if len(drawing_tree) or drawing_tree.attrib or (drawing_tree.text or "").strip():
                    parts.add(f"xlsx:{title}:drawing:{index}", needs_ocr=True,
                              source_part=target, reason="embedded_drawing_requires_adapter")
            if tree.find("s:legacyDrawing", NS) is not None:
                parts.add(f"xlsx:{title}:legacyDrawing", needs_ocr=True,
                          reason="embedded_drawing_requires_adapter")
    finally: package.close()

def drawing_paragraph_text(node):
    chunks = []
    for child in node.iter():
        if child.tag == "{" + NS['a'] + "}t": chunks.append(child.text or "")
        elif child.tag == "{" + NS['a'] + "}br": chunks.append("\n")
        elif child.tag == "{" + NS['a'] + "}tab": chunks.append("\t")
    return "".join(chunks)

def pptx(path, parts, archive_budget=None):
    """Extract slide text, addressed tables and notes without rendering or execution."""
    package = Package(path, archive_budget)
    try:
        presentation = package.read_xml("ppt/presentation.xml")
        if presentation.tag != "{" + NS['p'] + "}presentation":
            raise ExtractionError("invalid_pptx")
        rels, _ = part_relationships(package, "ppt/presentation.xml")
        slides = presentation.findall("p:sldIdLst/p:sldId", NS)
        if len(slides) > 10_000: raise ExtractionError("slide_limit_requires_pagination")

        def text_body(body, location, **metadata):
            if body is None: return
            for index, paragraph in enumerate(body.findall("a:p", NS), 1):
                props = paragraph.find("a:pPr", NS)
                parts.add(f"{location}/paragraph:{index}", drawing_paragraph_text(paragraph),
                          paragraph=index, level=props.get("lvl") if props is not None else None,
                          **metadata)

        def shape_tree(tree, location, source, origin, slide_number):
            for index, shape in enumerate(tree, 1):
                tag = shape.tag.rsplit("}", 1)[-1]
                loc = f"{location}/{tag}:{index}"
                meta = dict(slide=slide_number, origin=origin, source_part=source)
                if tag in ("nvGrpSpPr", "grpSpPr"): continue
                if shape.tag == "{" + NS['p'] + "}grpSp":
                    shape_tree(shape, loc, source, origin, slide_number)
                elif shape.tag == "{" + NS['p'] + "}sp":
                    placeholder = shape.find("p:nvSpPr/p:nvPr/p:ph", NS)
                    # A notes-page slide thumbnail repeats the already parsed slide.
                    if origin == "notes" and placeholder is not None and placeholder.get("type") == "sldImg":
                        continue
                    body = shape.find("p:txBody", NS)
                    text_body(body, loc, **meta)
                    if body is None or not any((n.text or "").strip() for n in body.iter("{" + NS['a'] + "}t")):
                        parts.add(loc + "/visual-shape", needs_ocr=True,
                                  reason="non_text_shape_requires_visual", **meta)
                    if shape.find("p:spPr/a:blipFill", NS) is not None:
                        parts.add(loc + "/image-fill", needs_ocr=True,
                                  reason="embedded_image_requires_visual", **meta)
                elif shape.tag == "{" + NS['p'] + "}graphicFrame":
                    table = shape.find("a:graphic/a:graphicData/a:tbl", NS)
                    if table is None:
                        parts.add(loc, needs_ocr=True, reason="graphic_object_requires_adapter", **meta)
                        continue
                    for row_index, row in enumerate(table.findall("a:tr", NS), 1):
                        for column_index, cell in enumerate(row.findall("a:tc", NS), 1):
                            body = cell.find("a:txBody", NS)
                            text = "\n".join(drawing_paragraph_text(p) for p in body.findall("a:p", NS)) if body is not None else ""
                            parts.add(f"{loc}/row:{row_index}/cell:{column_index}", text,
                                      row=row_index, column=column_index,
                                      row_span=cell.get("rowSpan", "1"), column_span=cell.get("gridSpan", "1"),
                                      horizontal_merge=cell.get("hMerge", "0"), vertical_merge=cell.get("vMerge", "0"),
                                      **meta)
                            if cell.find("a:tcPr/a:blipFill", NS) is not None:
                                parts.add(f"{loc}/row:{row_index}/cell:{column_index}/image-fill", needs_ocr=True,
                                          reason="embedded_image_requires_visual", **meta)
                elif shape.tag == "{" + NS['p'] + "}pic":
                    parts.add(loc, needs_ocr=True, reason="embedded_image_or_media_requires_adapter", **meta)
                else:
                    # Connectors, SmartArt, OLE and alternate markup are not plain text.
                    parts.add(loc, needs_ocr=True, reason="slide_object_requires_adapter", **meta)

        def inherited_content(source, location, seen):
            """Do not claim full extraction when inherited artwork/text is unresolved.

            Layout/master placeholder prompts are templates, not visible slide text.
            Non-placeholder objects require actual rendering to resolve inheritance.
            """
            if source in seen: return
            seen.add(source)
            tree = package.read_xml(source)
            shapes = tree.find("p:cSld/p:spTree", NS)
            if shapes is not None:
                for shape in shapes:
                    tag = shape.tag.rsplit("}", 1)[-1]
                    if tag in ("nvGrpSpPr", "grpSpPr"): continue
                    placeholder = shape.find(".//p:ph", NS)
                    if (placeholder is not None and placeholder.get("type", "obj") in
                        ("title", "ctrTitle", "subTitle", "body", "obj") and
                        shape.find(".//a:blip", NS) is None):
                        continue
                    parts.add(location + "/inherited:" + str(len(seen)), needs_ocr=True,
                              source_part=source, reason="inherited_slide_content_requires_adapter")
                    break
            inherited_rels, definitions = part_relationships(package, source)
            for rel in definitions:
                if rel.get("Type", "").endswith("/slideMaster"):
                    target = inherited_rels.get(rel.get("Id"))
                    if not target or target not in package.names: raise ExtractionError("missing_master_relationship")
                    inherited_content(target, location, seen)

        for slide_number, entry in enumerate(slides, 1):
            source = rels.get(entry.get("{" + NS['r'] + "}id"))
            if not source or source not in package.names: raise ExtractionError("missing_slide_relationship")
            tree = package.read_xml(source)
            if tree.tag != "{" + NS['p'] + "}sld": raise ExtractionError("invalid_pptx_slide")
            location = f"pptx:slide:{slide_number}"
            parts.add(location, slide=slide_number, slide_id=entry.get("id"), source_part=source,
                      hidden=tree.get("show") in ("0", "false"))
            shapes = tree.find("p:cSld/p:spTree", NS)
            if shapes is not None: shape_tree(shapes, location, source, "slide", slide_number)
            if tree.find("p:cSld/p:bg/p:bgPr/a:blipFill", NS) is not None:
                parts.add(location + "/background", needs_ocr=True, reason="background_image_requires_visual")
            linked, definitions = part_relationships(package, source)
            for rel in definitions:
                kind = rel.get("Type", "").rsplit("/", 1)[-1]
                if kind not in ("notesSlide", "slideLayout", "comments"): continue
                target = linked.get(rel.get("Id"))
                if not target or target not in package.names: raise ExtractionError("missing_slide_part_relationship")
                if kind == "notesSlide":
                    notes = package.read_xml(target)
                    if notes.tag != "{" + NS['p'] + "}notes": raise ExtractionError("invalid_pptx_notes")
                    note_shapes = notes.find("p:cSld/p:spTree", NS)
                    if note_shapes is not None:
                        shape_tree(note_shapes, location + "/notes", target, "notes", slide_number)
                elif kind == "slideLayout": inherited_content(target, location, set())
                else:
                    comments = package.read_xml(target)
                    for index, comment in enumerate(comments.findall("p:cm", NS), 1):
                        parts.add(f"{location}/comment:{index}", comment.findtext("p:text", default="", namespaces=NS),
                                  slide=slide_number, origin="comment", source_part=target)
    finally: package.close()

def pdf(path, parts):
    try: import fitz
    except ImportError: raise ExtractionError("pdf_dependency_missing", "unsupported")
    with fitz.open(path) as document:
        if document.needs_pass: raise ExtractionError("encrypted_document", "unsupported")
        if document.page_count > 10_000: raise ExtractionError("page_limit_requires_pagination")
        for index, page in enumerate(document):
            text = page.get_text("text", sort=True)
            images = page.get_image_info()
            drawing_only = not text.strip() and bool(page.get_drawings())
            needs = bool(images) or drawing_only
            parts.add(f"pdf:page:{index+1}", text, needs_ocr=needs, page=index+1,
                      image_count=len(images), reason="page_contains_raster_or_outlined_content" if needs else None)

def image(path, parts):
    """Record image/frame provenance; visual text is explicitly still unknown."""
    try: from PIL import Image, UnidentifiedImageError
    except ImportError: raise ExtractionError("image_dependency_missing", "unsupported")
    try:
        with Image.open(path) as source:
            frames = getattr(source, "n_frames", 1)
            if frames > 10_000: raise ExtractionError("image_frames_require_pagination")
            fmt = source.format
            for index in range(frames):
                source.seek(index)
                width, height = source.size
                parts.add(f"image:frame:{index+1}", needs_ocr=True, frame=index+1,
                          image_format=fmt, width=width, height=height,
                          reason="image_text_and_description_pending")
    except (UnidentifiedImageError, OSError, EOFError):
        raise ExtractionError("corrupt_image")
    except Image.DecompressionBombError:
        raise ExtractionError("image_pixel_limit")


ODS_NS = {"office": "urn:oasis:names:tc:opendocument:xmlns:office:1.0",
          "table": "urn:oasis:names:tc:opendocument:xmlns:table:1.0",
          "text": "urn:oasis:names:tc:opendocument:xmlns:text:1.0",
          "draw": "urn:oasis:names:tc:opendocument:xmlns:drawing:1.0",
          "xlink": "http://www.w3.org/1999/xlink"}

def odf_attr(node, prefix, key, default=None):
    return node.get("{" + ODS_NS[prefix] + "}" + key, default)

def bounded_repeat(value, upper):
    try: count = int(value)
    except (TypeError, ValueError): raise ExtractionError("invalid_ods_repeat")
    if count < 1 or count > upper: raise ExtractionError("ods_repeat_limit")
    return count

def odf_text(node):
    """ODF whitespace is semantic; preserve spans, explicit spaces and line breaks."""
    chunks = [node.text or ""]
    for child in node:
        if child.tag == "{" + ODS_NS["text"] + "}s":
            count = bounded_repeat(odf_attr(child, "text", "c", "1"), MAX_RESULT_CHARS)
            chunks.append(" " * count)
        elif child.tag == "{" + ODS_NS["text"] + "}tab": chunks.append("\t")
        elif child.tag == "{" + ODS_NS["text"] + "}line-break": chunks.append("\n")
        else: chunks.append(odf_text(child))
        chunks.append(child.tail or "")
    return "".join(chunks)

def ods(path, parts, archive_budget=None):
    package = Package(path, archive_budget)
    try:
        if "content.xml" not in package.names: raise ExtractionError("invalid_ods")
        if "META-INF/manifest.xml" in package.names:
            manifest = package.read_xml("META-INF/manifest.xml")
            if any(n.tag.rsplit("}", 1)[-1] == "encryption-data" for n in manifest.iter()):
                raise ExtractionError("encrypted_document", "unsupported")
        root = package.read_xml("content.xml")
        spreadsheet = root.find("office:body/office:spreadsheet", ODS_NS)
        if spreadsheet is None: raise ExtractionError("invalid_ods")
        tables = spreadsheet.findall("table:table", ODS_NS)
        for sheet_index, table in enumerate(tables, 1):
            sheet_name = odf_attr(table, "table", "name", f"Sheet {sheet_index}")
            sheet_loc = f"ods:sheet:{sheet_index}:{sheet_name}"
            # Index prevents collisions for duplicate sheet names.
            parts.add(sheet_loc, "", sheet=sheet_name, sheet_index=sheet_index)
            row_index = 1
            def rows(parent):
                for child in parent:
                    local = child.tag.rsplit("}", 1)[-1]
                    if child.tag == "{" + ODS_NS["table"] + "}table-row": yield child
                    elif local in ("table-row-group", "table-header-rows", "table-rows"):
                        yield from rows(child)
            for row in rows(table):
                row_repeat = bounded_repeat(odf_attr(row, "table", "number-rows-repeated", "1"), MAX_ODS_ROWS)
                if row_index + row_repeat - 1 > MAX_ODS_ROWS: raise ExtractionError("ods_row_limit")
                col_index = 1
                for cell in row:
                    tag = cell.tag.rsplit("}", 1)[-1]
                    if tag not in ("table-cell", "covered-table-cell"): continue
                    col_repeat = bounded_repeat(odf_attr(cell, "table", "number-columns-repeated", "1"), MAX_ODS_COLUMNS)
                    if col_index + col_repeat - 1 > MAX_ODS_COLUMNS: raise ExtractionError("ods_column_limit")
                    paragraphs = cell.findall("text:p", ODS_NS)
                    displayed = "\n".join(odf_text(p) for p in paragraphs)
                    values = {k: odf_attr(cell, "office", k) for k in
                              ("value-type", "value", "date-value", "time-value", "boolean-value", "string-value", "currency")}
                    values = {k: v for k, v in values.items() if v is not None}
                    formula = odf_attr(cell, "table", "formula")
                    span_rows = bounded_repeat(odf_attr(cell, "table", "number-rows-spanned", "1"), MAX_ODS_ROWS)
                    span_cols = bounded_repeat(odf_attr(cell, "table", "number-columns-spanned", "1"), MAX_ODS_COLUMNS)
                    annotation = cell.find("office:annotation", ODS_NS)
                    annotation_text = "\n".join(odf_text(p) for p in annotation.findall("text:p", ODS_NS)) if annotation is not None else None
                    images = list(cell.iter("{" + ODS_NS["draw"] + "}image"))
                    objects = list(cell.iter("{" + ODS_NS["draw"] + "}object")) + list(cell.iter("{" + ODS_NS["draw"] + "}object-ole"))
                    nested_tables = list(cell.iter("{" + ODS_NS["table"] + "}table"))
                    drawing_content = [n for n in cell.iter() if n.tag.startswith("{" + ODS_NS["draw"] + "}")]
                    pending = bool(drawing_content or objects or nested_tables)
                    # Empty repeated trailing rows/columns remain ranges, avoiding expansion bombs.
                    meaningful = bool(displayed or values or formula or annotation_text or pending or span_rows > 1 or span_cols > 1)
                    if meaningful:
                        if row_repeat * col_repeat > MAX_PARTS - len(parts.items): raise ExtractionError("ods_repeat_requires_pagination")
                        value_keys = ("string-value", "value", "date-value", "time-value", "boolean-value")
                        cached_available = any(k in values for k in value_keys)
                        cached = next((values[k] for k in value_keys if k in values), "")
                        formula_result_available = bool(paragraphs) or cached_available
                        content = displayed if paragraphs else cached
                        if formula and not formula_result_available:
                            content = "[Formula result unavailable]\nFormula: " + formula
                            parts.incomplete_status = "unsupported"
                            parts.error_type = "formula_result_missing"
                        if annotation_text:
                            content += "\n[Annotation]\n" + annotation_text
                        for ri in range(row_index, row_index + row_repeat):
                            for ci in range(col_index, col_index + col_repeat):
                                parts.add(f"{sheet_loc}/row:{ri}/cell:{ci}", content, needs_ocr=pending,
                                          sheet=sheet_name, row=ri, column=ci, display_value=displayed if paragraphs else None,
                                          cached_values=values, formula=formula, annotation=annotation_text,
                                          value_origin="displayed_text" if paragraphs else ("cached_raw_value" if cached_available else "missing"),
                                          formula_result_available=formula_result_available if formula else None,
                                          row_span=span_rows, column_span=span_cols,
                                          style=odf_attr(cell,"table","style-name"),
                                          image_refs=[odf_attr(n,"xlink","href") for n in images],
                                          reason="embedded_image_or_object_requires_adapter" if pending else None)
                    col_index += col_repeat
                row_index += row_repeat
            # Drawings can be attached to the sheet instead of to a cell.
            for index, draw in enumerate(table.findall("table:shapes", ODS_NS), 1):
                if len(draw): parts.add(f"{sheet_loc}/shapes:{index}", needs_ocr=True, reason="sheet_shapes_require_adapter")
    finally: package.close()

def archive(path, parts, depth, budget):
    """Read members in private numbered paths; never execute or extract named paths."""
    if depth >= MAX_ARCHIVE_DEPTH: raise ExtractionError("archive_depth_limit", "unsupported")
    budget = [0] if budget is None else budget
    package = Package(path, budget)
    try:
        with tempfile.TemporaryDirectory(prefix="ns-doc-archive-") as temporary:
            for index, info in enumerate(package.z.infolist()):
                if info.is_dir(): continue
                # Payload filename is only data. Ignore its executable mode entirely.
                child_path = Path(temporary) / str(index)
                with package.z.open(info) as source, child_path.open("xb") as target:
                    copied = 0
                    while chunk := source.read(1024 * 1024):
                        copied += len(chunk)
                        if copied > info.file_size or copied > MAX_MEMBER_BYTES:
                            raise ExtractionError("archive_member_limit")
                        target.write(chunk)
                if copied != info.file_size: raise ExtractionError("corrupt_document")
                result = extract_file(child_path, name=info.filename,
                                      _archive_depth=depth + 1, _archive_budget=budget)
                location = f"zip:member:{index}:{info.filename}"
                parts.add(location, "", member_name=info.filename, member_size=info.file_size,
                          member_status=result['status'], member_error=result.get('error_type'))
                for part in result['parts']:
                    metadata = {k:v for k,v in part.items() if k not in ('locator','text','needs_ocr')}
                    parts.add(location + "/" + part['locator'], part.get('text',''),
                              needs_ocr=part.get('needs_ocr', False), archive_member=info.filename,
                              child_metadata=metadata)
                if result['status'] not in ('complete', 'needs_ocr'):
                    parts.incomplete_status = 'unsupported'
                    parts.error_type = 'archive_members_incomplete'
                child_path.unlink()
    finally: package.close()

MIME_SUFFIX = {"text/plain": ".txt", "text/markdown": ".md", "text/csv": ".csv",
    "text/html": ".html", "text/css": ".css", "application/json": ".json",
    "text/vtt": ".vtt", "application/x-subrip": ".srt",
    "text/tab-separated-values": ".tsv", "application/vnd.oasis.opendocument.spreadsheet": ".ods",
    "application/zip": ".zip", "application/x-zip-compressed": ".zip",
    "application/pdf": ".pdf", "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ".docx",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ".xlsx",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": ".pptx",
    "image/png": ".png", "image/jpeg": ".jpg", "image/webp": ".webp",
    "image/tiff": ".tiff", "image/gif": ".gif", "image/bmp": ".bmp"}

def extract_file(path, *, name=None, mime=None, _archive_depth=0, _archive_budget=None):
    """Synchronous reader for tests/trusted workers; use extract_isolated in services."""
    parts, kind = Parts(), Path(name or path).suffix.lower()
    if not kind: kind = MIME_SUFFIX.get((mime or "").split(";",1)[0], "")
    result = dict(version=VERSION, method="local:"+kind.lstrip("."), parts=[], complete=False)
    try:
        path = Path(path)
        if path.is_symlink() or not path.is_file(): raise ExtractionError("source_not_regular_file")
        if kind in (".txt", ".md", ".csv", ".tsv", ".srt", ".vtt", ".html", ".css", ".json"): plain(path, parts, kind)
        elif kind == ".docx": docx(path, parts, _archive_budget)
        elif kind == ".xlsx": xlsx(path, parts, _archive_budget)
        elif kind == ".pptx": pptx(path, parts, _archive_budget)
        elif kind == ".ods": ods(path, parts, _archive_budget)
        elif kind == ".zip": archive(path, parts, _archive_depth, _archive_budget)
        elif kind == ".pdf": pdf(path, parts)
        elif kind in (".png", ".jpg", ".jpeg", ".webp", ".tif", ".tiff", ".gif", ".bmp"):
            image(path, parts)
        else: raise ExtractionError("unsupported_format", "unsupported")
        pending = any(p['needs_ocr'] for p in parts.items)
        status = parts.incomplete_status or ("needs_ocr" if pending else "complete")
        return dict(result, status=status, parts=parts.items,
                    complete=status == "complete", error_type=parts.error_type)
    except ExtractionError as exc: return dict(result, status=exc.status, error_type=exc.code)
    except (zipfile.BadZipFile, ET.ParseError, KeyError, ValueError):
        return dict(result, status="failed", error_type="corrupt_document")
    except MemoryError: return dict(result, status="failed", error_type="parser_memory_limit")
    except Exception:
        # No personal content, raw provider errors or file path enters error text.
        return dict(result, status="failed", error_type="parser_error")

def extract_isolated(path, *, name=None, mime=None, timeout=WALL_SECONDS, python_executable=None):
    """Subprocess with CPU/AS/output limits; errors are explicit, never partial success."""
    request = dict(path=str(Path(path).absolute()), name=name, mime=mime)
    with tempfile.TemporaryDirectory(prefix="ns-doc-parse-") as tmp:
        output = Path(tmp)/"result.json"
        try:
            done = subprocess.run([python_executable or sys.executable, "-B", str(Path(__file__).resolve()), "--worker", str(output)],
                                  input=json.dumps(request), text=True, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL, timeout=timeout)
            if done.returncode:
                return dict(status="failed", complete=False, parts=[], method="isolated", version=VERSION,
                            error_type="parser_process_failed")
            return json.loads(output.read_text())
        except subprocess.TimeoutExpired:
            return dict(status="failed", complete=False, parts=[], method="isolated", version=VERSION,
                        error_type="parser_timeout")

if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "--worker": raise SystemExit("Internal parser worker only")
    import resource
    resource.setrlimit(resource.RLIMIT_CPU, (CPU_SECONDS, CPU_SECONDS+1))
    resource.setrlimit(resource.RLIMIT_AS, (MEMORY_BYTES, MEMORY_BYTES))
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_RESULT_CHARS*8, MAX_RESULT_CHARS*8))
    request = json.loads(sys.stdin.read(16_384))
    Path(sys.argv[2]).write_text(json.dumps(extract_file(**request), ensure_ascii=False), encoding="utf-8")
