"""Read the pinned BLS annual revision workbook without claiming release-time knowledge."""
from decimal import Decimal
from functools import lru_cache
from io import BytesIO
from types import MappingProxyType
from xml.etree import ElementTree
from zipfile import ZipFile

from azworxquant.market_data.core import checksum

URL = "https://www.bls.gov/cpi/tables/seasonal-adjustment/revised-seasonally-adjusted-indexes-2025.xlsx"
SOURCE_SHA256 = "363cfdd983caf798bdf738f7b08fd6a00411d4f696e36563fe6687e79c29d34a"
METHOD = "https://www.bls.gov/cpi/seasonal-adjustment/"
REVISION_DATE = "2026-02-13"
MAX_BYTES = 1024 * 1024
NS = {"x": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}


@lru_cache(maxsize=1)
def revised_values(raw):
    if checksum(raw) != SOURCE_SHA256:
        raise ValueError("BLS revision workbook differs from reviewed artifact")
    with ZipFile(BytesIO(raw)) as book:
        strings = ["".join(s.itertext()) for s in ElementTree.fromstring(
            book.read("xl/sharedStrings.xml")).findall("x:si", NS)]
        sheet = ElementTree.fromstring(book.read("xl/worksheets/sheet1.xml"))
    result = {}
    for row in sheet.findall(".//x:row", NS):
        index = int(row.attrib["r"])
        if index > 7:
            break
        cells = {}
        for cell in row.findall("x:c", NS):
            value = cell.findtext("x:v", namespaces=NS)
            if value is not None:
                cells[cell.attrib["r"].removesuffix(str(index))] = strings[int(value)] if cell.get("t") == "s" else value
        if index != 6 and index != 7:
            continue
        if cells.get("C") != "CUSR0000SA0" or cells.get("D") != "SEASONALLY ADJUSTED INDEX":
            raise ValueError("BLS worksheet series or adjustment mismatch")
        for month, column in enumerate("FGHIJKLMNOPQ", 1):
            if column in cells:
                # Excel encodes binary floats. BLS publishes the index at three decimal places.
                result[f"{cells['E']}-{month:02d}-01"] = str(Decimal(cells[column]).quantize(Decimal("0.001")))
    return MappingProxyType(result)
