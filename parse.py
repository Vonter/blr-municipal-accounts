#!/usr/bin/env python3
"""Normalize portal response batches to the published schemas and export formats."""

import argparse
import base64
import hashlib
import json
import logging
import re
import tempfile
import zlib
import zipfile
from datetime import datetime
from functools import lru_cache
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import quote

import polars as pl

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

BATCH_SIZE = 1000
PARSER_VERSION = {"payments": "7", "receipts": "6", "dc_bills": "7"}

_CAMEL_RE = re.compile(r"([a-z0-9])([A-Z])")
ZERO_AMOUNTS = ("0.00", "0", "0.0")


# --- Field name normalization -----------------------------------------------

# (category, [(pattern, normalized name), ...]) - first match wins. Patterns are
# "a|b" alternatives of "+"-joined terms, where "!a" negates, "a$" matches a
# suffix, and "*" matches anything.
FIELD_PATTERNS = [
    ("date|dt", [
        ("sbr", "sbr_date"), ("dbr", "dbr_date"), ("cbr", "cbr_date"),
        ("commonbr|common_br", "common_br_date"), ("rtgs", "rtgs_date"),
        ("approval", "approval_date"), ("receipt", "receipt_date"),
        ("payment", "payment_date"), ("entry", "entry_date"),
        ("transaction", "transaction_date"), ("release", "release_date"),
        ("ref", "reference_date"), ("*", "date"),
    ]),
    ("amount|amt", [
        ("total|gross", "total_amount"), ("net", "net_amount"),
        ("deduct", "deduction_amount"), ("paid", "paid_amount"),
        ("received", "received_amount"), ("release+gross", "release_gross_amount"),
        ("release+net", "release_net_amount"), ("release", "release_amount"),
        ("*", "amount"),
    ]),
    ("id$", [
        ("receipt+main", "receipt_main_id"), ("receipt", "receipt_id"),
        ("payment+main", "payment_main_id"), ("payment", "payment_id"),
        ("bill+main", "bill_main_id"), ("work+bill|wb+bill", "work_bill_id"),
        ("dc+bill", "dc_bill_id"), ("bill", "bill_id"), ("ward", "ward_id"),
        ("ddo", "ddo_id"), ("budget", "budget_head_id"), ("approval", "approval_id"),
        ("work|wb", "work_bill_id"),
    ]),
    ("name", [
        ("payer|paid", "payer_name"), ("contractor", "contractor_name"),
        ("ddo", "ddo_name"), ("ward", "ward_name"), ("approval", "approval_name"),
        ("*", "name"),
    ]),
    ("number|no+!note|num", [
        ("sbr", "sbr_number"), ("dbr", "dbr_number"), ("cbr", "cbr_number"),
        ("commonbr|common_br", "common_br_number"), ("receipt", "receipt_number"),
        ("payment", "payment_number"), ("bill", "bill_number"),
        ("voucher", "voucher_number"), ("ref", "reference_number"),
        ("job", "job_number"), ("*", "number"),
    ]),
    ("description|desc|remarks", [
        ("work|wc", "work_description"), ("approval", "approval_remarks"),
        ("*", "description"),
    ]),
    ("status|state", [("*", "status")]),
    ("type", [
        ("payment", "payment_type"), ("bill", "bill_type"), ("system", "system_type"),
        ("*", "type"),
    ]),
    ("mode", [("payment", "payment_mode"), ("*", "mode")]),
    ("bank", [
        ("name", "bank_name"), ("account|acct", "bank_account_number"),
        ("ifsc", "bank_ifsc_code"), ("*", "bank"),
    ]),
    ("address|addr", [("*", "address")]),
    ("mobile|phone", [("contractor", "contractor_mobile"), ("*", "mobile_number")]),
    ("email|mail", [("contractor", "contractor_email"), ("*", "email")]),
    ("words|inwords", [
        ("gross", "gross_amount_in_words"), ("net", "net_amount_in_words"),
        ("deduction", "deduction_amount_in_words"), ("*", "amount_in_words"),
    ]),
    ("rtgs", [("date", "rtgs_date"), ("*", "rtgs_number")]),
    ("release", [
        ("per", "release_percentage"), ("gross", "release_gross_amount"),
        ("net", "release_net_amount"), ("*", "release"),
    ]),
    ("tds|tr+!contractor", [
        ("conu|contds", "contractor_tds"), ("dedu|dedtds", "deduction_tds"), ("*", "tds"),
    ]),
    ("level", [
        ("current+name", "current_level_name"), ("current", "current_level"), ("*", "level"),
    ]),
    ("category", [("*", "category")]),
    ("tvcc", [("required|yn", "tvcc_required"), ("*", "tvcc")]),
    ("file", [
        ("count", "file_count"), ("name", "file_name"), ("path|url", "file_path"),
        ("*", "file"),
    ]),
    ("photo", [("count", "photo_count"), ("*", "photo")]),
]

STRIP_PREFIXES = ["fill_data_", "item_", "type_combo_", "details_", "deduction_"]


def _matches(pattern, field):
    def term_matches(term):
        negated = term.startswith("!")
        term = term.removeprefix("!")
        found = field.endswith(term[:-1]) if term.endswith("$") else term in field
        return found != negated

    return pattern == "*" or any(
        all(term_matches(term) for term in alternative.split("+"))
        for alternative in pattern.split("|")
    )


@lru_cache(maxsize=10000)
def normalize_field_name(field_name):
    lower = field_name.lower()
    for category, mappings in FIELD_PATTERNS:
        if _matches(category, lower):
            for pattern, normalized in mappings:
                if _matches(pattern, lower):
                    return normalized
            break

    if lower.endswith("_id") or "count" in lower:
        return field_name

    cleaned = field_name
    for prefix in STRIP_PREFIXES:
        cleaned = cleaned.removeprefix(prefix)
    cleaned = cleaned.removesuffix("_first")
    return _CAMEL_RE.sub(r"\1_\2", cleaned).lower() or field_name


def rename_fields(fields, prefix=""):
    return {
        normalize_field_name(f"{prefix}_{key}" if prefix else key): value
        for key, value in fields.items()
    }


def flatten_dict(obj, prefix=""):
    if not isinstance(obj, dict):
        return {}
    result = {}
    for key, value in obj.items():
        field = f"{prefix}_{key}" if prefix else key
        if isinstance(value, dict):
            result.update(flatten_dict(value, field))
        elif isinstance(value, list):
            result[f"{field}_count"] = len(value)
            if value:
                if isinstance(value[0], dict):
                    result.update(flatten_dict(value[0], f"{field}_first"))
                elif isinstance(value[0], (str, int, float, bool, type(None))):
                    result[f"{field}_first"] = value[0]
        else:
            result[field] = value
    return result


# --- Value helpers ----------------------------------------------------------


class _TextContent(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)

    def handle_starttag(self, tag, attrs):
        if tag in {"br", "p", "div"}:
            self.parts.append(" ")

    def handle_endtag(self, tag):
        if tag in {"br", "p", "div"}:
            self.parts.append(" ")


def clean_text(value):
    """Extract display text without retaining links or HTML markup."""
    if value is None:
        return None
    parser = _TextContent()
    parser.feed(str(value))
    parser.close()
    return re.sub(r"\s+", " ", "".join(parser.parts)).strip() or None


def json_or_none(obj):
    """Serialize a non-empty collection."""
    return json.dumps(obj, ensure_ascii=False) if obj else None


def _clean_object(source, fields):
    return {
        name: value
        for name, key in fields.items()
        if (value := clean_text(source.get(key)))
    }


def _dicts(value):
    return [entry for entry in value if isinstance(entry, dict)] if isinstance(value, list) else []


def _first_dict(value):
    return value[0] if isinstance(value, list) and value and isinstance(value[0], dict) else {}


def attachment_url(item):
    """Resolve an attachment locator, preserving exact source URL overrides."""
    if item.get("url"):
        return item["url"]
    if "name" not in item or "storage_suffix" not in item:
        return None
    return ("https://accounts.bbmp.gov.in/vssIFMS/Files"
            + quote(str(item["storage_suffix"] or ""), safe="/")
            + "/" + quote(str(item["name"]), safe=""))


def compact_files(value):
    """Avoid repeating URLs already encoded by attachment names and paths."""
    if value is None:
        return None
    items = json.loads(value)
    for item in items:
        if "url" in item and "name" in item and "storage_suffix" in item:
            derived = attachment_url({k: v for k, v in item.items() if k != "url"})
            if item["url"] == derived:
                del item["url"]
    return json.dumps(items, ensure_ascii=False, separators=(",", ":"))


def files_to_json(files):
    fields = {"name": "rFileName", "type": "rFileType", "remarks": "rRemarks",
              "storage_suffix": "raddl", "work_bill_reference": "rworksbillid"}
    result = []
    for entry in _dicts(files):
        obj = _clean_object(entry, fields)
        if entry.get("rFileName"):
            suffix = entry.get("raddl") if "raddl" in entry else entry.get("rAddl")
            suffix = suffix or ""
            obj["storage_suffix"] = str(suffix)
            if entry.get("rID") is not None:
                obj["attachment_id"] = str(entry["rID"])
            obj["url"] = "https://accounts.bbmp.gov.in/vssIFMS/Files" + quote(str(suffix), safe="/") + "/" + quote(str(entry["rFileName"]), safe="")
        if obj:
            result.append(obj)
    return compact_files(json_or_none(result))


def approvals_to_json(levels):
    fields = {"date": "date", "remarks": "remarks", "system_type": "systemtype", "id": "id"}
    out = []
    for entry in _dicts(levels):
        obj = _clean_object(entry, fields)
        name = clean_text(entry.get("firstname") or entry.get("name"))
        if name:
            obj = {"name": name, **obj}
        if obj:
            out.append(obj)
    return json_or_none(out)


def indexed_fields_to_json(source, keys, count=20):
    """Group numbered fields into JSON objects."""
    out = []
    for index in range(1, count + 1):
        obj = {
            label: value for label, prefix in keys.items()
            if (value := clean_text(source.get(f"{prefix}{index}")))
        }
        if obj:
            out.append(obj)
    return json_or_none(out)


def captioned_amounts_to_json(source, value_prefix="others", caption_suffix="caption", count=10):
    """Map non-zero captioned amounts into a JSON object."""
    out = {}
    for index in range(1, count + 1):
        caption = clean_text(source.get(f"{value_prefix}{index}{caption_suffix}"))
        amount = clean_text(source.get(f"{value_prefix}{index}"))
        if caption and amount and amount not in ZERO_AMOUNTS:
            out[caption] = amount
    return json_or_none(out)


def receipt_items_to_json(section):
    """Fold receipt account-head lines into JSON."""
    out = []
    for entry in _dicts(section):
        recovery = clean_text(entry.get("auditrecovery"))
        obj = {
            "head": clean_text(entry.get("name")),
            "amount": clean_text(entry.get("amount")),
            "audit_recovery": None if recovery in ZERO_AMOUNTS else recovery,
        }
        if obj := {key: value for key, value in obj.items() if value}:
            out.append(obj)
    return json_or_none(out)


def payment_list_rtgs(entry):
    match = re.search(
        r"Rtgs\s*-\s*([^/<]+?)\s*/\s*(\d{2}-[A-Za-z]{3}-\d{4})",
        str((entry or {}).get("brnumber", "")),
        re.IGNORECASE,
    )
    return (clean_text(match.group(1)), match.group(2)) if match else (None, None)


def dc_rtgs_fields(value):
    """Decode a DC report cell, keeping transaction numbers as strings."""
    text = clean_text(value)
    if not text:
        return {}
    match = re.fullmatch(r"(.*?)\s*(\d{2}-[A-Za-z]{3}-\d{4})\s*/\s*([\w-]+)", text)
    if match:
        return {"rtgs_sub_name": match[1].strip() or None,
                "rtgs_date": match[2], "rtgs_number": match[3]}
    if "<" in str(value) or not re.fullmatch(r"[\w-]+", text):
        raise ValueError(f"Unrecognized DC RTGS cell: {value!r}")
    return {"rtgs_number": text}


def normalize_dc_rtgs(frame):
    """Repair retained report markup without changing dates or other fields."""
    return frame.with_columns(pl.col("rtgs_number").map_elements(
        lambda value: dc_rtgs_fields(value).get("rtgs_number"),
        return_dtype=pl.String).alias("rtgs_number"))


# A PublicView list row folds its ward, work order, and disbursements into the
# markup of two cells instead of returning them as fields: jobcode carries
# "Ward : ...", brdetails carries "Order : <number> / <date>" and a "Payment :"
# tail of one or more "<number> / <date>" legs.
_WARD_RE = re.compile(r"\bWard : ([^|]*)")
_ORDER_RE = re.compile(r"\bOrder : ([^/|]*?) / (\d{2}-[A-Za-z]{3}-\d{4})")
_LEG_RE = re.compile(r"([^\s/;|]+) / (\d{2}-[A-Za-z]{3}-\d{4})")


def _flatten_markup(html):
    """Flatten a cell's markup, leaving "|" wherever a tag separated content."""
    text = re.sub(r"<[^>]+>", "|", str(html or "")).replace("&nbsp;", " ")
    return re.sub(r"[^\S\n]+", " ", text)


def _public_view_rtgs_legs(entry):
    """Every (number, date) disbursement leg the row reports, oldest first."""
    brdetails = _flatten_markup((entry or {}).get("brdetails"))
    _, marker, payment = brdetails.partition("Payment :")
    return _LEG_RE.findall(payment) if marker else []


def _public_view_markup_fields(entry):
    """Recover the fields a PublicView row publishes only inside its markup."""
    entry = entry or {}
    ward = _WARD_RE.search(_flatten_markup(entry.get("jobcode")))
    order = _ORDER_RE.search(_flatten_markup(entry.get("brdetails")))
    legs = _public_view_rtgs_legs(entry)

    fields = {
        "ward": ward.group(1).strip() or None if ward else None,
        # Shaped like the IFMS "job" and "wodetails" cells the parser reads.
        "job": f"{entry.get('wcname', '')}<br/>{entry.get('nameofwork', '')}",
        "wodetails": f"WO-{order.group(1)}/{order.group(2)}" if order else None,
    }
    if legs:
        fields["rtgs_number"], fields["rtgs_date"] = legs[0]
    return fields


def denull_columns(df):
    """Cast all-null columns to Utf8 so batch concat never mixes Null with String."""
    null_cols = [c for c, t in df.schema.items() if t == pl.Null]
    return df.with_columns([pl.col(c).cast(pl.Utf8) for c in null_cols]) if null_cols else df


# --- Detail parsers ---------------------------------------------------------


def _merge_list(record, value, prefix, count_key):
    """Merge the first section item; keep approval scalars and trail together."""
    if not isinstance(value, list):
        return []
    record[count_key] = len(value)
    if value and isinstance(value[0], dict):
        record.update(rename_fields(flatten_dict(value[0]), prefix))
    if prefix == "approval":
        record.update(approval_fields(value))
        record["approvals"] = approvals_to_json(value)
    return value


def approval_fields(levels):
    """All scalar approval fields refer to the latest dated returned entry."""
    rows = [row for row in levels or [] if isinstance(row, dict)]

    def timestamp(row):
        date = re.sub(r"<br\s*/?>\s*", " ", str(row.get("date") or ""))
        try:
            return datetime.strptime(date, "%d-%b-%Y %H:%M:%S")
        except ValueError:
            return datetime.min

    last = dict(max(rows, key=timestamp, default={}))
    last["name"] = last.get("firstname") or last.get("name")
    last["systemtype"] = last.get("systemtype") or last.get("system_type")
    return {f"approval_{out}": clean_text(last.get(src)) for src, out in (
        ("name", "name"), ("date", "date"), ("id", "id"),
        ("systemtype", "system_type"), ("remarks", "remarks"))}


def _start_detail(capture):
    """Seed normalized fields from the explicit list entry and ward."""
    fields = {f"list_{key}": value for key, value in capture["entry"].items()}
    if capture.get("ward") is not None:
        fields["ward"] = capture["ward"]
    return fields


def _finish_detail(fields, capture, id_label):
    fields.update({id_label: capture["id"], "year": capture["year"], "month": capture["month"]})
    return fields


def parse_payment_detail(capture):
    data = capture["sections"]

    record = _start_detail(capture)
    details = data.get("details") if isinstance(data.get("details"), dict) else {}
    record.update(rename_fields(flatten_dict(details)))

    # The job lookup contains multiple bills; select this bill, not its first sibling.
    combo = data.get("type_combo") or []
    type_combo = next((row for row in combo if str(row.get("wbid")) == capture["id"]), {})
    deductions = data.get("deductions") if isinstance(data.get("deductions"), dict) else {}
    record.update({f"deduction_detail_{key}": value
                   for key, value in rename_fields(flatten_dict(deductions)).items()})
    record["deductions_raw"] = json_or_none(deductions)
    record["other_deductions"] = captioned_amounts_to_json(deductions)
    record.update(rename_fields(flatten_dict(type_combo)))

    _merge_list(
        record, data.get("approval_levels", []), "approval",
        "approval_levels_count",
    )
    files = _merge_list(record, data.get("files", []), "file", "file_count")

    # Preserve curated values lost to generic field-name collisions.
    record["current_level_name"] = clean_text(details.get("currentlevelname"))
    if type_combo:
        record["work_order_details"] = clean_text(type_combo.get("wodetails"))
        record["job"] = clean_text(type_combo.get("job"))
    record["files"] = files_to_json(files)

    list_entry = capture["entry"]
    list_rtgs_number, list_rtgs_date = payment_list_rtgs(list_entry)
    if list_rtgs_date:
        record["detail_rtgs_number"] = record.get("rtgs_number")
        record["detail_rtgs_date"] = record.get("rtgs_date")
        record["rtgs_number"] = list_rtgs_number
        record["rtgs_date"] = list_rtgs_date

    return _finish_detail(record, capture, "work_bill_id")


def parse_receipt_detail(capture):
    data = capture["sections"]

    record = _start_detail(capture)
    prefixes = {"fill_data_1": "", "fill_data_2": "receipt_item", "fill_data_3": "receipt_additional"}
    for section_key, prefix in prefixes.items():
        section = data.get(section_key, [])
        if isinstance(section, dict):
            record.update(rename_fields(flatten_dict(section)))
        elif isinstance(section, list) and section:
            if prefix:
                record[f"{prefix}s_count"] = len(section)
            if isinstance(section[0], dict):
                record.update(rename_fields(flatten_dict(section[0]), prefix))

    for section,count in [("fill_data_2","receipt_items_count"),("fill_data_3","receipt_additionals_count")]:
        if section in data and isinstance(data[section],list):
            record[count]=len(data[section])
    # Preserve fields that collide across the three generic sections.
    header = _first_dict(data.get("fill_data_1"))
    items = data.get("fill_data_2") if isinstance(data.get("fill_data_2"), list) else []
    first_item = _first_dict(items)
    first_instrument = _first_dict(data.get("fill_data_3"))

    record["detail_payer_name"] = clean_text(header.get("receiptname"))
    record["account_head"] = clean_text(first_item.get("name"))
    record["audit_recovery"] = clean_text(first_item.get("auditrecovery"))
    record["receipt_items"] = receipt_items_to_json(items)
    record["receipt_instruments"] = json_or_none(data.get("fill_data_3"))
    # The report/header carries the receipt total. Account-head and instrument
    # amounts are components and must never overwrite that total.
    listed=capture["entry"]
    total=clean_text(listed.get("amount"))
    if total is None:
        total=clean_text(header.get("amount"))
    if total is not None:
        record["amount"]=total
    else:
        record.pop("amount",None)

    # Split instrument name and number/date blobs.
    instrument = clean_text(first_instrument.get("name")) or ""
    kind, _, bank = (part.strip() for part in instrument.partition(","))
    record["instrument_type"] = kind or None
    record["instrument_bank"] = bank if bank and bank.replace("-", "").strip() else None

    number = clean_text(first_instrument.get("fnumber"))
    if number:
        value, separator, date = number.partition("/")
        record["instrument_number"] = clean_text(value)
        record["instrument_date"] = clean_text(date) if separator else None
    else:
        record["instrument_number"] = None

    if record.get("list_fdate") and not record.get("date"):
        record["date"] = record["list_fdate"]

    return _finish_detail(record, capture, "receipt_id")


def parse_dc_bill_detail(capture):
    data = capture["sections"]

    record = _start_detail(capture)
    fill_data = data.get("fill_data") if isinstance(data.get("fill_data"), dict) else {}
    record["deductions_raw"] = json_or_none(data.get("deductions"))
    deductions = data.get("deductions") if isinstance(data.get("deductions"), dict) else {}
    record.update(rename_fields(flatten_dict(fill_data)))
    record.update(rename_fields(flatten_dict(deductions), "deduction"))

    _merge_list(
        record, data.get("approval_levels", []), "approval",
        "approval_levels_count",
    )
    files = _merge_list(record, data.get("files", []), "file", "file_count")
    _merge_list(record, data.get("photos", []), "photo", "photo_count")
    record["photos"] = json_or_none(data.get("photos"))

    # Preserve curated values that later RTGS fields overwrite under generic
    # field-name normalization.
    record.update({
        "date": clean_text(fill_data.get("datefdate")),
        "bill_number": clean_text(fill_data.get("txtfnumber")),
        "internal_id": clean_text(fill_data.get("id")),
        "main_remarks": clean_text(fill_data.get("txtmainremarks")),
        "budget_head_name": clean_text(fill_data.get("budgetheadname")),
        "cheque_favouring_name": clean_text(fill_data.get("chequefavouringname")),
        "cheque_favouring_bank": clean_text(fill_data.get("checkfavbankname")),
        "cheque_favouring_account": clean_text(fill_data.get("chequefavouringaccount")),
        "cheque_favouring_gstin": clean_text(deductions.get("chequefavouringgstin")),
        "rtgs_sub_name": clean_text(fill_data.get("rtgssubname")),
        "rtgs_number": clean_text(fill_data.get("rtgsfnumber")),
        "deduction_value": clean_text(deductions.get("value")),
        "paying_ddo_id": clean_text(fill_data.get("pddoid")),
        "submit_to": clean_text(fill_data.get("submitto")),
        "saved": clean_text(fill_data.get("vsavedyn")),
        "certifications": json_or_none([
            c for i in range(1, 6)
            if (c := clean_text(fill_data.get(f"certification{i}")))
        ]),
        "bill_items": indexed_fields_to_json(
            fill_data,
            {"caption": "billcaption", "nature": "billnature", "value": "dcbillvalue"},
        ),
        "other_deductions": captioned_amounts_to_json(deductions),
        "files": files_to_json(files),
    })

    listed = dc_rtgs_fields(capture["entry"].get("rtgsdetails"))
    detail = dc_rtgs_fields(fill_data.get("rtgsfnumber"))
    record.update({
        "rtgs_number": detail.get("rtgs_number") or listed.get("rtgs_number"),
        "rtgs_date": clean_text(fill_data.get("rtgsfdate")) or listed.get("rtgs_date"),
        "rtgs_sub_name": clean_text(fill_data.get("rtgssubname")) or listed.get("rtgs_sub_name"),
    })
    return _finish_detail(record, capture, "dc_bill_id")


def parse_public_view_detail(capture):
    """Parse one PublicView work bill from its detail endpoints and list row."""
    data = capture["sections"]

    record = _start_detail(capture)
    details = data.get("details") if isinstance(data.get("details"), dict) else {}
    record.update(rename_fields(flatten_dict(details)))

    _merge_list(
        record, data.get("approval_levels", []), "approval",
        "approval_levels_count",
    )
    files = _merge_list(record, data.get("files", []), "file", "file_count")

    # Preserve curated values lost to generic field-name collisions.
    record["current_level_name"] = clean_text(details.get("currentlevelname"))
    record["files"] = files_to_json(files)

    # Ward, work order, and RTGS live only in the list row's markup.
    record.update(_public_view_markup_fields(capture["entry"]))

    return _finish_detail(record, capture, "work_bill_id")


def _ifms_rtgs_legs(entry):
    """An IFMS list row reports at most the one disbursement it was listed for."""
    number, date = payment_list_rtgs(entry)
    return [(number, date)] if date else []


# --- Sources ----------------------------------------------------------------

# Each source supplies its published schema and monthly RTGS semantics.

SOURCES = {
    "ifms": {
        "rtgs_legs": _ifms_rtgs_legs,
        # IFMS lists a bill under the month of each disbursement it carries.
        "rtgs_sets_period": True,
        "parse_config": {
            "payments": {
                "parser": parse_payment_detail,
                "row_key": "work_bill_id",
            },
            "receipts": {
                "parser": parse_receipt_detail,
                "row_key": "receipt_id",
            },
            "dc_bills": {
                "parser": parse_dc_bill_detail,
                "row_key": "dc_bill_id",
            },
        },
    },
    "publicview": {
        "rtgs_legs": _public_view_rtgs_legs,
        # PublicView groups months by bill-register date, so a later RTGS leg
        # must not move a row out of the month it was registered in.
        "rtgs_sets_period": False,
        "parse_config": {
            "payments": {
                "parser": parse_public_view_detail,
                "row_key": "work_bill_id",
                "slug": "bills", "curated": "bills",
            },
        },
    },
}
DEFAULT_SOURCE = "publicview"


def use_source(name):
    """Point the module at one source's paths and data types."""
    global SOURCE, PARSE_CONFIG
    SOURCE = SOURCES[name]
    PARSE_CONFIG = SOURCE["parse_config"]


use_source(DEFAULT_SOURCE)


# --- Typing and dataset assembly --------------------------------------------

FLOAT_COLUMNS = {
    "amount", "gross", "nett", "deduction", "release_gross_amount", "release_net_amount",
    "release_percentage", "value", "deduction_amount", "tds",
    "it", "vat", "royalty", "fine", "fsd", "cbf", "md", "labourcess",
    "mobilizationadvance", "otheradvances", "differenceemd",
    "cgstper", "sgstper", "igstper",
    "others1", "others2", "others3", "others4", "others5",
    "others6", "others7", "others8", "others9", "others10",
    "list_amount", "deduction_value", "audit_recovery",
}

INT_COLUMNS = {
    "approval_id", "approval_levels_count", "current_level", "ddo_id",
    "file_count", "file_r_id", "photo_count",
    "receipt_items_count", "receipt_additionals_count",
    "list_slno", "list_id",
    "tvcc_required", "paying_ddo_id", "submit_to", "saved", "internal_id",
}

DATE_COLUMNS = {
    "rtgs_date", "common_br_date", "date", "list_fdate", "list_refdate",
    "instrument_date",
}

DATETIME_COLUMNS = {"approval_date"}

ISO_DATE_COLUMNS = {"sbr_date", "dbr_date", "cbr_date"}

# (columns, cast applied to the stripped Utf8 column) - first match wins.
COLUMN_CASTS = [
    (FLOAT_COLUMNS, lambda c: c.str.replace_all(",", "").cast(pl.Float64, strict=False)),
    (INT_COLUMNS, lambda c: c.cast(pl.Int64, strict=False)),
    (DATE_COLUMNS, lambda c: pl.coalesce(c.str.to_date("%d-%b-%Y", strict=False), c.str.to_date("%Y-%m-%d", strict=False)).replace(datetime(1900, 1, 1).date(), None)),
    (DATETIME_COLUMNS, lambda c: pl.coalesce(
        c.str.replace_all(r"<br/>\s*", " ").str.to_datetime("%d-%b-%Y %H:%M:%S", strict=False),
        c.str.to_datetime("%Y-%m-%d %H:%M:%S%.f", strict=False))),
    (ISO_DATE_COLUMNS, lambda c: c.str.to_date("%Y-%m-%d", strict=False).replace(datetime(1900, 1, 1).date(), None)),
]


def cast_columns(df):
    strings = [pl.when(pl.col(name).str.strip_chars() == "").then(None)
               .otherwise(pl.col(name)).alias(name)
               for name, dtype in df.schema.items() if dtype == pl.String]
    if strings:
        df = df.with_columns(strings)
    casts = [
        cast(pl.col(col).str.strip_chars()).alias(col)
        for col in df.columns
        if df[col].dtype == pl.Utf8
        and (cast := next((f for cols, f in COLUMN_CASTS if col in cols), None))
    ]
    return df.with_columns(casts) if casts else df


# --- Curated datasets -------------------------------------------------------

# Curated entries map internal source columns to published columns.

CURATED_SCHEMAS = {
    "payments": [
        ("rtgs_date", "date"),              # primary date: RTGS disbursement date
        ("ward_number", "ward_number"),     # numeric ward, derived from the ward string
        ("ward_name", "ward_name"),         # clean ward name, derived from the ward string
        ("ward_scheme", "ward_scheme"),     # delimitation: 198 / 243 / 225 / special
        ("work_bill_id", "work_bill_id"),   # derived from the detail file id
        ("job_number", "job_number"),       # derived from the raw "job" field
        ("work_description", "work_description"),
        ("work_order_title", "work_order_title"),   # work-order title from "job", when it differs
        ("work_order_number", "work_order_number"),  # derived from "wodetails"
        ("work_order_date", "work_order_date"),      # derived from "wodetails"
        ("bill_type", "bill_type"),
        ("category", "category"),
        ("budget", "budget_head"),
        ("type", "work_type"),              # work-order document stage (Estimates, AS, TS, DPR, ...)
        ("contractor_name", "contractor_name"),
        ("contractor_mobile", "contractor_mobile"),
        ("contractor_email", "contractor_email"),
        ("ddo_name", "ddo_name"),
        ("approval_name", "approver_name"),
        ("gross", "gross_amount"),
        ("nett", "net_amount"),
        ("deduction", "deduction_amount"),
        ("release_percentage", "release_percentage"),
        ("release_gross_amount", "release_gross_amount"),
        ("release_net_amount", "release_net_amount"),
        ("contractor_tds", "contractor_utr"),   # bank UTR for the contractor-payment leg
        ("deduction_tds", "deduction_utr"),      # bank UTR for the deduction leg
        ("sbr_number", "sbr_number"),
        ("sbr_date", "sbr_date"),
        ("dbr_number", "dbr_number"),
        ("dbr_date", "dbr_date"),
        ("cbr_number", "cbr_number"),
        ("cbr_date", "cbr_date"),
        ("common_br_number", "common_br_number"),
        ("common_br_date", "common_br_date"),
        ("rtgs_number", "rtgs_number"),
        ("rtgs_date", "rtgs_date"),
        ("rtgs_legs", "rtgs_legs"),         # every RTGS leg, when the bill has more than one
        ("current_level", "current_level"),
        ("current_level_name", "current_level_name"),
        ("tvcc_required", "tvcc_required"),
        ("approval_date", "approval_date"),
        ("approval_id", "approval_id"),
        ("approval_system_type", "approval_system_type"),
        ("approval_remarks", "approval_remarks"),
        ("files", "files"),
        ("deductions_raw", "deductions"),
        ("other_deductions", "other_deductions"),
        ("approvals", "approvals"),
        ("year", "year"),
        ("month", "month"),
    ],
    "receipts": [
        ("date", "date"),                   # primary date: receipt date (fdate)
        ("ward_number", "ward_number"),     # numeric ward, derived from the ward string
        ("ward_name", "ward_name"),         # clean ward name, derived from the ward string
        ("ward_scheme", "ward_scheme"),     # delimitation: 198 / 243 / 225 / special
        ("receipt_id", "receipt_id"),
        ("number", "receipt_number"),       # header receipt number (fnumber)
        ("type", "receipt_type"),
        ("payer_name", "payer_name"),       # list receiptname, falling back to detail
        ("account_head", "account_head"),   # primary revenue head (fill_data_2)
        ("amount", "amount"),
        ("audit_recovery", "audit_recovery"),  # was mislabeled "tds" (fill_data_2.auditrecovery)
        ("instrument_type", "payment_mode"),   # Cash / DD / Cheque (fill_data_3.name)
        ("instrument_bank", "instrument_bank"),
        ("instrument_number", "instrument_number"),  # instrument no., split from fnumber
        ("instrument_date", "instrument_date"),      # instrument date, split from fnumber
        ("receipt_instruments", "receipt_instruments"),
        ("receipt_items", "receipt_items"),          # all revenue heads as JSON
        ("year", "year"),
        ("month", "month"),
    ],
    "dc_bills": [
        ("date", "date"),                   # primary date: bill date (datefdate)
        ("dc_bill_id", "dc_bill_id"),
        ("bill_number", "bill_number"),
        ("main_remarks", "remarks"),
        ("list_budgethead", "budget_head"),
        ("list_favname", "payee_name"),
        ("address", "payee_address"),
        ("city", "payee_city"),
        ("ddo_name", "ddo_name"),
        ("paying_ddo_id", "paying_ddo_id"),
        ("approval_name", "approver_name"),
        ("gross", "gross_amount"),
        ("nett", "net_amount"),
        ("deduction_amount", "deduction_amount"),  # recomputed as gross - net (see build_curated)
        ("it", "income_tax"),
        ("vat", "vat"),
        ("royalty", "royalty"),
        ("labourcess", "labour_cess"),
        ("cbf", "corpus_fund"),
        ("fsd", "security_deposit"),
        ("fine", "fine"),
        ("md", "measurement_deduction"),
        ("mobilizationadvance", "mobilization_advance"),
        ("otheradvances", "other_advances"),
        ("differenceemd", "difference_emd"),
        ("cgstper", "cgst_percentage"),
        ("sgstper", "sgst_percentage"),
        ("igstper", "igst_percentage"),
        ("other_deductions", "other_deductions"),
        ("cheque_favouring_name", "cheque_favouring_name"),
        ("cheque_favouring_bank", "cheque_favouring_bank"),
        ("cheque_favouring_account", "cheque_favouring_account"),
        ("cheque_favouring_gstin", "cheque_favouring_gstin"),
        ("rtgs_sub_name", "rtgs_sub_name"),
        ("rtgs_number", "rtgs_number"),
        ("rtgs_date", "rtgs_date"),
        ("approval_date", "approval_date"),
        ("submit_to", "submit_to"),
        ("saved", "saved"),
        ("certifications", "certifications"),
        ("bill_items", "bill_items"),
        ("deductions_raw", "deductions"),

        ("files", "files"),
        ("approvals", "approvals"),
        ("year", "year"),
        ("month", "month"),
    ],
}

# PublicView serves no release breakdown, no bank UTRs, and no common bill
# register, so the payments columns fed by those are dropped rather than
# published empty.
PUBLIC_VIEW_ABSENT = frozenset({
    "release_percentage", "release_gross_amount", "release_net_amount",
    "contractor_utr", "deduction_utr", "common_br_number", "common_br_date",
})
# Keep the sparse deduction and approval JSON additions out of work-bill exports.
CURATED_SCHEMAS["bills"] = [
    entry for entry in CURATED_SCHEMAS["payments"]
    if entry[1] not in PUBLIC_VIEW_ABSENT | {"deductions", "other_deductions", "approvals"}
]


def curated_schema(data_type):
    """The published columns, which a source may narrow to what it can fill."""
    return CURATED_SCHEMAS[PARSE_CONFIG[data_type].get("curated") or data_type]

# Receipts use reporting month because some source dates are corrupt.
CURATED_SORT_COLS = {
    "payments": ["rtgs_date"],
    "receipts": ["year", "month"],
    "dc_bills": ["date"],
}

_PAYMENT_EMPTY_TO_NULL = (
    "work_type", "work_order_title", "work_order_number", "contractor_utr", "deduction_utr"
)


def _column(df, name, dtype=pl.Utf8):
    return pl.col(name) if name in df.columns else pl.lit(None, dtype=dtype)


def _add_payment_columns(work):
    """Derive job and work-order fields from the response text."""
    exprs = []

    if "job" in work.columns:
        job_flat = pl.col("job").str.replace_all("<br/>", " ")
        # Omit titles that merely repeat the work description.
        title = (job_flat.str.replace(r"^\s*\S+\s*", "")
                 .str.replace_all(r"\s+", " ").str.strip_chars())
        described = (_column(work, "work_description")
                     .str.replace_all(r"\s+", " ").str.strip_chars().str.to_lowercase())
        exprs += [
            job_flat.str.extract(r"^\s*(\S+)", 1).alias("job_number"),
            pl.when((title == "") | (title.str.to_lowercase() == described))
            .then(None).otherwise(title).alias("work_order_title"),
        ]
    else:
        exprs += [pl.lit(None, dtype=pl.Utf8).alias("job_number"),
                  pl.lit(None, dtype=pl.Utf8).alias("work_order_title")]

    if "wodetails" in work.columns:
        work_order = pl.col("wodetails").str.replace_all("<br/>", " ")
        exprs += [
            work_order.str.extract(r"^\s*([^/]+?)\s*/", 1).alias("work_order_number"),
            work_order.str.extract(r"^[^/]*/\s*(\d{2}-[A-Za-z]{3}-\d{4})", 1)
            .str.to_date("%d-%b-%Y", strict=False).alias("work_order_date"),
        ]
    return work.with_columns(exprs)


def _add_receipt_payer(work):
    """Resolve payer names across detail and list-only rows."""
    def nonblank(expr):
        return pl.when(expr.cast(pl.Utf8).str.strip_chars() == "").then(None).otherwise(expr)

    return work.with_columns(
        pl.coalesce([
            nonblank(_column(work, "list_receiptname")),
            _column(work, "detail_payer_name"),
        ]).alias("payer_name")
    )


def _add_ward_columns(work):
    """Split a ward string into number, name, and delimitation scheme."""
    if "ward" not in work.columns:
        return work
    ward = pl.col("ward")
    prefix = ward.str.extract(r"^(o*)\d", 1)
    number = ward.str.extract(r"^o*(\d+)", 1).cast(pl.Int32, strict=False)
    name = ward.str.replace(r"^o*\d+\s*", "").str.strip_chars()
    scheme = (
        pl.when(ward.is_null()).then(None)
        .when(prefix == "oo").then(pl.lit("198"))
        .when(prefix == "o").then(pl.lit("243"))
        .when((number == 0) | ((number >= 300) & (number <= 399))).then(pl.lit("special"))
        .when(number.is_not_null()).then(pl.lit("225"))
        .otherwise(None)
    )
    return work.with_columns([
        number.alias("ward_number"),
        pl.when(name == "").then(None).otherwise(name).alias("ward_name"),
        scheme.alias("ward_scheme"),
    ])


def curated_dtype(source, name):
    if name in {"ward_number", "year", "month"}:
        return pl.Int32
    if source in INT_COLUMNS:
        return pl.Int64
    if source in FLOAT_COLUMNS:
        return pl.Float64
    if source in DATETIME_COLUMNS:
        return pl.Datetime("us")
    if source in DATE_COLUMNS | ISO_DATE_COLUMNS | {"work_order_date"}:
        return pl.Date
    return pl.String


def build_curated(df, data_type):
    """Build the typed, ordered, published dataset."""
    work = df
    if data_type == "payments":
        work = _add_payment_columns(work)
    if data_type == "receipts":
        work = work.with_columns(pl.coalesce([_column(work,"list_amount",pl.Float64),_column(work,"amount",pl.Float64)]).alias("amount"))
        work = _add_receipt_payer(work)
    if data_type in ("payments", "receipts"):
        work = _add_ward_columns(work)
    if data_type == "dc_bills":
        work = work.with_columns(pl.coalesce(
            _column(work, "list_budgethead"), _column(work, "budget_head_name")
        ).alias("list_budgethead"))

    if "files" in work.columns:
        work = work.with_columns(pl.col("files").map_elements(
            compact_files, return_dtype=pl.String).alias("files"))

    curated = work.select([
        (pl.col(src) if src in work.columns else pl.lit(None))
        .cast(curated_dtype(src, out), strict=False).alias(out)
        for src, out in curated_schema(data_type)
    ])

    blankable = [c for c in _PAYMENT_EMPTY_TO_NULL if c in curated.columns]
    if blankable:
        curated = curated.with_columns([
            pl.when(pl.col(c).cast(pl.Utf8).str.strip_chars() == "").then(None)
            .otherwise(pl.col(c)).alias(c) for c in blankable
        ])

    # Portal deduction totals are unreliable; gross minus net is consistent.
    if data_type == "dc_bills" and {"gross_amount", "net_amount"}.issubset(curated.columns):
        curated = curated.with_columns(
            (pl.col("gross_amount") - pl.col("net_amount")).alias("deduction_amount"))

    sort_cols = [c for c in CURATED_SORT_COLS.get(data_type, []) if c in curated.columns]
    if not sort_cols and {"year", "month"}.issubset(curated.columns):
        sort_cols = ["year", "month"]
    return curated.sort(sort_cols, descending=True, nulls_last=True) if sort_cols else curated


# --- Output -----------------------------------------------------------------


def write_parquet(df, path, metadata=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(f"{path.suffix}.tmp")
    df.write_parquet(temporary, compression="zstd", metadata=metadata)
    temporary.replace(path)


def write_csv_zip(df, zip_path, arcname):
    """Write df to a single CSV compressed inside a .csv.zip archive."""
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = zip_path.with_suffix(f"{zip_path.suffix}.tmp")
    with zipfile.ZipFile(temporary, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        with archive.open(arcname, "w", force_zip64=True) as stream:
            # Polars may spool a non-seekable Python stream to an uncompressed
            # temporary file. Bounded strings avoid that multi-GB disk spike.
            for index, batch in enumerate(df.iter_slices(n_rows=1000)):
                stream.write(batch.write_csv(include_header=index == 0).encode("utf-8"))
            if df.is_empty():
                stream.write(df.write_csv().encode("utf-8"))
    temporary.replace(zip_path)


# --- Portable resume state --------------------------------------------------

RESUME_KEY = "blr.resume.v1"
BATCH_VERSION = 2
DATA_DIR = Path("data")


def encoded(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def file_hash(path):
    if not path.exists():
        return None
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def dataset_path(data_type):
    slug = PARSE_CONFIG[data_type].get("slug", data_type.replace("_", "-"))
    return DATA_DIR / f"{slug}.parquet"


def resume_state(data_type):
    """Read portable progress from the same file as the published rows."""
    path = dataset_path(data_type)
    value = pl.read_parquet_metadata(path).get(RESUME_KEY) if path.exists() else None
    if value is None:
        return {"done": {}, "pending": {}, "months": []}
    return json.loads(zlib.decompress(base64.b64decode(value)))


def period_key(year, month):
    return f"{year}/{month:02d}"


def parse_updates(records, kind):
    cfg = PARSE_CONFIG[kind]
    rows = []
    empty_fields = {}
    for record in records:
        if record["sections"] is None:
            continue
        identity, sections = record["id"], record["sections"]
        parser = parse_payment_detail if record["entry"].get("_recovery") else cfg["parser"]
        row = parser(record)
        rows.append(row)
        # Missing sections are never confused with explicitly empty arrays.
        cleared = set()
        for section, columns in {
            "files": {"files"},
            "approval_levels": {"approvals", "approver_name", "approval_date", "approval_id",
                                "approval_system_type", "approval_remarks"},
            "fill_data_2": {"receipt_items", "account_head", "audit_recovery"},
            "fill_data_3": {"receipt_instruments", "payment_mode", "instrument_bank",
                            "instrument_number", "instrument_date"},
        }.items():
            if section in sections and sections[section] == []:
                cleared.update(columns)
        empty_fields[identity] = cleared
    if not rows:
        return None, empty_fields
    raw = cast_columns(denull_columns(pl.from_dicts(rows, infer_schema_length=None, strict=False)))
    return build_curated(raw, kind), empty_fields


def merge_rows(existing, updates, key, empty_fields):
    if updates is None:
        return existing
    # Multiple reporting periods can reference one bill. Deterministic latest
    # reporting period supplies scalars; RTGS legs are folded separately below.
    updates = updates.sort(["year", "month"]).unique(subset=key, keep="last", maintain_order=True)
    if existing is None:
        return updates
    joined = updates.join(existing, on=key, how="left", suffix="__old")
    expressions = []
    for name in updates.columns:
        if name == key or name not in existing.columns:
            continue
        clears = [identity for identity, fields in empty_fields.items() if name in fields]
        value = pl.coalesce(name, name + "__old")
        if clears:
            value = pl.when(pl.col(key).is_in(clears)).then(pl.col(name)).otherwise(value)
        expressions.append(value.alias(name))
    joined = joined.with_columns(expressions).drop([c for c in joined.columns if c.endswith("__old")])
    untouched = existing.join(updates.select(key), on=key, how="anti")
    return pl.concat([untouched, joined], how="diagonal_relaxed")


def fold_rtgs(frame, records, kind, existing):
    if kind != "payments" or frame is None:
        return frame
    observations = {}
    for record in records:
        # Failed requests do not change the published row or its period.
        if record["sections"] is None:
            continue
        identity = record["id"]
        for number, date in record["entry"].get("_listed_rtgs_legs", SOURCE["rtgs_legs"](record["entry"])):
            observations.setdefault(identity, set()).add((datetime.strptime(date, "%d-%b-%Y").date(), number))
    if not observations:
        return frame
    retained = pl.concat([df.select("work_bill_id", "rtgs_date", "rtgs_number", "rtgs_legs")
                          for df in (existing, frame) if df is not None], how="vertical_relaxed")
    for row in retained.filter(pl.col("work_bill_id").is_in(list(observations))).iter_rows(named=True):
        legs = observations[row["work_bill_id"]]
        if row["rtgs_date"]:
            legs.add((row["rtgs_date"], row["rtgs_number"]))
        for leg in json.loads(row["rtgs_legs"] or "[]"):
            legs.add((datetime.strptime(leg["date"], "%Y-%m-%d").date(), leg.get("number")))
    rows = []
    for identity, legs in sorted(observations.items()):
        ordered = sorted(legs, key=lambda leg: (leg[0], leg[1] or ""))
        date, number = ordered[0]
        rows.append({"work_bill_id": identity, "_date": date, "_number": number,
                     "_legs": encoded([{"date": d.isoformat(), "number": n} for d, n in ordered])
                     if len(ordered) > 1 else None})
    lookup = pl.from_dicts(rows, schema={"work_bill_id": pl.String, "_date": pl.Date,
                                      "_number": pl.String, "_legs": pl.String})
    result = frame.join(lookup, on="work_bill_id", how="left")
    present = pl.col("_date").is_not_null()
    expressions = [pl.when(present).then(pl.col("_date")).otherwise(pl.col("rtgs_date")).alias("rtgs_date"),
                   pl.when(present).then(pl.col("_date")).otherwise(pl.col("date")).alias("date"),
                   pl.when(present).then(pl.col("_number")).otherwise(pl.col("rtgs_number")).alias("rtgs_number"),
                   pl.when(present).then(pl.col("_legs")).otherwise(pl.col("rtgs_legs")).alias("rtgs_legs")]
    if SOURCE["rtgs_sets_period"]:
        expressions += [pl.when(present).then(pl.col("_date").dt.year()).otherwise(pl.col("year")).alias("year"),
                        pl.when(present).then(pl.col("_date").dt.month()).otherwise(pl.col("month")).alias("month")]
    return result.with_columns(expressions).drop("_date", "_number", "_legs")


def enrich_wards(frame, kind):
    """Fill missing wards using unambiguous committed bill or job matches."""
    if kind != "payments" or frame is None:
        return frame
    other_path = DATA_DIR / ("payments.parquet" if PARSE_CONFIG[kind].get("slug") == "bills" else "bills.parquet")
    sources = [frame]
    if other_path.exists():
        sources.append(pl.read_parquet(other_path))
    fields = ["ward_number", "ward_name", "ward_scheme"]
    for key in ("work_bill_id", "job_number"):
        known = pl.concat([df.select(key, *fields) for df in sources], how="vertical_relaxed")
        known = known.drop_nulls([key, "ward_number"]).unique().group_by(key).agg(
            [pl.col(name) for name in fields]).filter(pl.col("ward_number").list.len() == 1)
        known = known.with_columns([pl.col(name).list.first() for name in fields])
        joined = frame.join(known, on=key, how="left", suffix="__ward")
        missing = pl.col("ward_number").is_null()
        frame = joined.with_columns([
            pl.when(missing).then(pl.col(name + "__ward")).otherwise(pl.col(name)).alias(name)
            for name in fields]).drop([name + "__ward" for name in fields])
    return frame


def apply_ward_result(frame, state, result, kind):
    """Apply only unambiguous wards, retaining independent lookup retry state."""
    if kind not in {"payments", "receipts"}:
        raise ValueError("Ward results are only supported for payments and receipts")
    matched = result["matched"]
    buckets = ("unmatched", "ambiguous", "pending")
    groups = [set(matched), *(set(result[name]) for name in buckets)]
    if sum(map(len, groups)) != len(set().union(*groups)):
        raise ValueError("Ward result classifications overlap")
    if result["failed"] and (matched or result["unmatched"] or result["ambiguous"]):
        raise ValueError("Partial ward lookups cannot establish membership")
    target = set().union(*groups)
    saved = state.setdefault("ward_lookups", {}).setdefault(str(result["year"]), {})
    for name in buckets:
        saved[name] = sorted((set(saved.get(name, [])) - target) | set(result[name]))
    if frame is None or not matched:
        return frame
    key = PARSE_CONFIG[kind]["row_key"]
    lookup = _add_ward_columns(pl.DataFrame({key: list(matched), "ward": list(matched.values())}))
    if lookup["ward_number"].null_count() or lookup["ward_scheme"].null_count():
        raise ValueError("Unrecognized ward label")
    fields = ["ward_number", "ward_name", "ward_scheme"]
    joined = frame.join(lookup.select(key, *fields), on=key, how="left", suffix="__ward",
                        maintain_order="left")
    return joined.with_columns([
        pl.when(pl.col("ward_number").is_null()).then(pl.col(name + "__ward"))
        .otherwise(pl.col(name)).alias(name) for name in fields
    ]).drop([name + "__ward" for name in fields])


def validate_replacement(previous, current, key, explicit_clears):
    if current[key].null_count() or current[key].n_unique() != current.height:
        raise RuntimeError(f"Null or duplicate {key} in output")
    if previous is None:
        return
    if previous.join(current.select(key), on=key, how="anti").height:
        raise RuntimeError(f"Refusing to remove published {key} IDs")
    money = [name for name, dtype in current.schema.items() if dtype == pl.Float64 and name in previous.columns]
    compared = previous.join(current.select(key, *money), on=key, suffix="__new")
    for name in money:
        allowed = [identity for identity, fields in explicit_clears.items() if name in fields]
        lost = compared.filter(pl.col(name).is_not_null() & pl.col(name + "__new").is_null()
                               & ~pl.col(key).is_in(allowed))
        if lost.height:
            raise RuntimeError(f"Refusing to erase {name} for {lost.height} retained rows")


def save_dataset(data_type, frame, state, data_changed):
    """Replace CSV first and Parquet last; Parquet owns both rows and progress."""
    path = dataset_path(data_type)
    csv_path = path.with_suffix(".csv.zip")
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".export-", dir=DATA_DIR) as directory:
        staged = Path(directory) / path.name
        csv_staged = Path(directory) / csv_path.name
        if data_changed or not csv_path.exists() or state.get("csv_sha256") != file_hash(csv_path):
            write_csv_zip(frame, csv_staged, csv_path.name.removesuffix(".zip"))
            with zipfile.ZipFile(csv_staged) as archive:
                if archive.testzip() is not None:
                    raise RuntimeError("Invalid staged CSV archive")
        state["csv_sha256"] = file_hash(csv_staged if csv_staged.exists() else csv_path)
        metadata = pl.read_parquet_metadata(path) if path.exists() else {}
        metadata.pop("ARROW:schema", None)
        metadata[RESUME_KEY] = base64.b64encode(zlib.compress(encoded(state).encode())).decode()
        write_parquet(frame, staged, metadata)
        if pl.scan_parquet(staged).select(pl.len()).collect().item() != frame.height:
            raise RuntimeError("Staged Parquet row count changed")
        if csv_staged.exists():
            csv_staged.replace(csv_path)
        staged.replace(path)


def apply_dataset(batch_path, data_type):
    """Normalize one dataset's explicit batch, then merge and publish once."""
    from fetch import _entry_id, detail_endpoints, valid_detail_section

    path = dataset_path(data_type)
    previous = pl.read_parquet(path) if path.exists() else None
    state = resume_state(data_type)
    before = encoded(state)
    pending_months = {tuple(period) for period in state["months"]}
    updates, observations, batch = [], [], []
    clear_fields = {}
    ward_results = []
    failures = 0

    def consume(records):
        parsed, clears = parse_updates(records, data_type)
        clear_fields.update(clears)
        if parsed is not None:
            updates.append(parsed)
        if data_type == "payments":
            observations.extend({"id": r["id"], "sections": {},
                                 "entry": {key: r["entry"][key] for key in
                                           ("brnumber", "brdetails", "_listed_rtgs_legs") if key in r["entry"]}}
                                for r in records if r["sections"] is not None)

    with batch_path.open(encoding="utf-8") as stream:
        for line in stream:
            record = json.loads(line)
            if "ward_result" in record:
                ward_results.append(record["ward_result"])
                failures += record["ward_result"]["failed"]
                continue
            if "month_status" in record:
                period = tuple(record["month_status"])
                if record["failed"]:
                    pending_months.add(period)
                    failures += 1
                else:
                    pending_months.discard(period)
                continue
            identity, entry = record["id"], record["entry"]
            if not identity or identity != _entry_id(entry):
                raise ValueError("Batch identity does not match source entry")
            complete = record["sections"] is not None
            if complete:
                endpoints = detail_endpoints(data_type, entry)
                if not endpoints or any(not valid_detail_section(key, record["sections"].get(key)) for key in endpoints):
                    raise ValueError("Batch contains invalid or incomplete endpoint sections")
            failures += not complete
            period = period_key(record["year"], record["month"])
            if complete:
                state["done"].setdefault(period, {})[identity] = record["fingerprint"]
                state["pending"].get(period, {}).pop(identity, None)
            else:
                state["pending"].setdefault(period, {})[identity] = entry
            batch.append(record)
            if len(batch) >= BATCH_SIZE:
                consume(batch)
                batch = []
    if batch:
        consume(batch)
    state["months"] = sorted(pending_months)
    state["pending"] = {period: entries for period, entries in state["pending"].items() if entries}
    frame = previous
    if updates:
        parsed = pl.concat(updates, how="vertical_relaxed")
        key = PARSE_CONFIG[data_type]["row_key"]
        frame = merge_rows(previous, parsed, key, clear_fields)
        frame = enrich_wards(fold_rtgs(frame, observations, data_type, previous), data_type)
        if data_type == "dc_bills":
            frame = frame.with_columns((pl.col("gross_amount") - pl.col("net_amount")).alias("deduction_amount"))
        frame = frame.cast({out: curated_dtype(src, out) for src, out in curated_schema(data_type)}, strict=False)
        sort = CURATED_SORT_COLS.get(data_type, ["year", "month"])
        frame = frame.sort([*sort, key], descending=[True] * len(sort) + [False], nulls_last=True)
        validate_replacement(previous, frame, key, clear_fields)
    for result in ward_results:
        frame = apply_ward_result(frame, state, result, data_type)
    if frame is not None and data_type == "dc_bills":
        frame = normalize_dc_rtgs(frame)
    changed = frame is not None and (previous is None or not frame.equals(previous))
    csv_path = path.with_suffix(".csv.zip")
    repair_csv = path.exists() and (not csv_path.exists() or
                  (state.get("csv_sha256") is not None and state["csv_sha256"] != file_hash(csv_path)))
    if changed or encoded(state) != before or repair_csv:
        if frame is None:
            frame = pl.DataFrame(schema={out: curated_dtype(src, out) for src, out in curated_schema(data_type)})
        save_dataset(data_type, frame, state, changed)
    return failures


def apply_batch(path):
    """Reject stale input before publishing; never discover files from raw caches."""
    import fetch

    with Path(path).open(encoding="utf-8") as stream:
        header = json.loads(next(stream))
        if header.get("version") != BATCH_VERSION:
            raise ValueError("Unsupported batch version; fetch a new batch")
        use_source(header["source"])
        fetch.use_source(header["source"])
        for name, digest in header["baselines"].items():
            if file_hash(DATA_DIR / name) != digest:
                raise RuntimeError("Stale batch: baseline changed; fetch a new batch")
        with tempfile.TemporaryDirectory(prefix="municipal-parse-") as directory:
            files = {kind: Path(directory) / f"{kind}.jsonl" for kind in header["types"]}
            writers = {kind: path.open("w", encoding="utf-8") for kind, path in files.items()}
            try:
                for line in stream:
                    record = json.loads(line)
                    writers[record["type"]].write(encoded(record) + "\n")
            finally:
                for writer in writers.values():
                    writer.close()
            failures = sum(apply_dataset(path, kind) for kind, path in files.items())
            return int(bool(failures))


def main(argv=None):
    parser = argparse.ArgumentParser(description="Apply a fetch batch to the published datasets")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--batch", type=Path)
    action.add_argument("--repair-dc-rtgs", action="store_true",
                        help="Repair retained DC RTGS report cells locally in both exports")
    args = parser.parse_args(argv)
    if args.repair_dc_rtgs:
        use_source("ifms")
        path = dataset_path("dc_bills")
        previous = pl.read_parquet(path)
        current = normalize_dc_rtgs(previous)
        changed = not previous.equals(current)
        if changed:
            validate_replacement(previous, current, "dc_bill_id", {})
            save_dataset("dc_bills", current, resume_state("dc_bills"), True)
        logger.info("DC RTGS repair: %s changed rows", previous.select(
            pl.col("rtgs_number").ne_missing(current["rtgs_number"]).sum()).item())
        return 0
    return apply_batch(args.batch)


if __name__ == "__main__":
    raise SystemExit(main())
