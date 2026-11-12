#!/usr/bin/env python3
"""Fetch payments, receipts, and DC bills from the IFMS Portal and the Works Bill Portal."""

import argparse
import calendar
import hashlib
import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
import logging
import re
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode

import requests
import urllib3

import polars as pl
import parse

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

IFMS_BASE_URL = "https://accounts.bbmp.gov.in/vssWB/vss00CvStatusData.php"
PUBLIC_VIEW_BASE_URL = "https://accounts.bbmp.gov.in/PublicView/vss00CvStatusData.php"
PUBLIC_VIEW_HOME_URL = "https://accounts.bbmp.gov.in/PublicView/?l=1"

# The portal answers requests made without a primed session with this error.
SESSION_ERROR = "dgLanguage"

# PublicView detail endpoints, keyed by the name each response is stored under.
PUBLIC_VIEW_DETAIL_ACTIONS = {
    "details": ("POST", "LoadWorksbillDetails"),
    "approval_levels": ("GET", "LoadGridApprovalLevels"),
    "files": ("POST", "LoadWBFiles"),
}

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:146.0) Gecko/20100101 Firefox/146.0",
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "en-US,en;q=0.5",
    "Accept-Encoding": "gzip, deflate",
    "Content-Type": "application/x-www-form-urlencoded",
    "X-Requested-With": "XMLHttpRequest",
    "Connection": "keep-alive",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-origin",
    "Priority": "u=0",
    "Pragma": "no-cache",
    "Cache-Control": "no-cache",
}


# --- URL building -----------------------------------------------------------


def _ts():
    return int(time.time() * 1000)


def _url(action, **params):
    query = urlencode({"pAction": action, **params})
    return f"{BASE_URL}?{query}"


def _paging(page_size=10, record_end=None, timestamp=None):
    return {
        "filterscount": 0,
        "groupscount": 0,
        "pagenum": 0,
        "pagesize": page_size,
        "recordstartindex": 0,
        "recordendindex": page_size if record_end is None else record_end,
        "_": _ts() if timestamp is None else timestamp,
    }


def _get(action, record_end=None, timestamp=None, **params):
    return "GET", _url(action, **params, **_paging(10, record_end, timestamp))


def _post(action, **params):
    return "POST", _url(action, **params)


def _first_id(entry, *keys):
    return str(next((entry.get(key) for key in keys if entry.get(key)), ""))


def _extract_job_number(wodetails):
    if not wodetails:
        return None
    match = re.search(r"vssFillData\([^,]+,\s*['\"]([^'\"]+)['\"]", wodetails)
    if match and re.fullmatch(r"\d{3}-\d{2}-\d{6}", match.group(1)):
        return match.group(1)
    match = re.search(r"\d{3}-\d{2}-\d{6}", wodetails)
    return match.group(0) if match else None


def _payment_endpoints(entry):
    work_bill_id = str(entry.get("id", ""))
    job_number = _extract_job_number(entry.get("wodetails", ""))
    if not work_bill_id:
        return None
    timestamp = _ts()
    endpoints = {
        "type_combo": _get(
            "LoadTypeCombo", 17.8, timestamp, pJobNumber=job_number, pSelection=1),
        "approval_levels": _get(
            "LoadGridApprovalLevels", timestamp=timestamp, pWorkBillID=work_bill_id),
        "files": _post("LoadWBFiles", pWorkBillID=work_bill_id),
        "details": _post("LoadDetails", pWorkBillID=work_bill_id),
        "deductions": _post("LoadDeductions", pWorkBillID=work_bill_id),
    }
    if not job_number:
        endpoints.pop("type_combo")
    return endpoints


def _receipt_endpoints(entry):
    receipt_id = _first_id(entry, "id", "receiptmainid", "receiptMainID")
    if not receipt_id:
        return None
    timestamp = _ts()
    return {
        f"fill_data_{where}": (
            _post("LoadReceiptsFillData", pFromWhere=where, pReceiptMainID=receipt_id)
            if where == 1 else
            _get("LoadReceiptsFillData", 32, timestamp,
                 pFromWhere=where, pReceiptMainID=receipt_id)
        )
        for where in (1, 2, 3)
    }


def _dc_bill_endpoints(entry):
    dc_bill_main_id = _first_id(entry, "id", "dcbillmainid", "dcBillMainID")
    work_bill_id = _first_id(entry, "id", "workbillid", "workBillID")
    if not (dc_bill_main_id and work_bill_id):
        return None
    return {
        "fill_data": _post("LoadDCBillFillData", pDCBillMainID=dc_bill_main_id),
        "deductions": _post("LoadDeductions", pWorkBillID=work_bill_id),
        "approval_levels": _get("LoadGridApprovalLevels", pWorkBillID=work_bill_id),
        "files": _post("LoadFilesDetails", pMainID=dc_bill_main_id, pCheck=1),
    }


def _public_view_id(entry):
    return str((entry or {}).get("wbid") or "")


def _public_view_endpoints(entry):
    work_bill_id = _public_view_id(entry)
    if not work_bill_id:
        return None
    return {
        key: (method, _url(action, pWorkBillID=work_bill_id))
        for key, (method, action) in PUBLIC_VIEW_DETAIL_ACTIONS.items()
    }


def _public_view_files_absent(details):
    """Detect orphaned bills whose PublicView file request returns HTTP 500."""
    bill = details.get("details")
    return isinstance(bill, dict) and not any(
        bill.get(field) for field in ("contractorname", "wcdescription")
    )


def _ifms_list_url(data_type, date_from, date_to, ward_id=None):
    """Build a monthly, yearly, or single-ward IFMS list request."""
    cfg = DATA_TYPES[data_type]
    suffix = cfg["suffix"]
    params = {
        f"pDateFrom{suffix}": date_from,
        f"pDateTo{suffix}": date_to,
        f"pBudgetHeadID{suffix}": "-1",
    }
    if cfg["wards"]:
        params[f"pWardIDs{suffix}"] = "" if ward_id is None else str(ward_id)
    params[f"pDDOID{suffix}"] = "-1"
    if cfg["zones"]:
        params[f"pZoneIDs{suffix}"] = ""
    params[f"pDDOIDs{suffix}"] = ""
    return _url(cfg["action"], **params)


def _public_view_list_url(data_type, date_from, date_to, ward_id=None):
    """Build an unfiltered PublicView list of the bills registered in a range.

    pOrderBy picks the date the range filters on: 1 the work order, 2 the
    Detailed Bill Register. Filtering on the register date rather than the RTGS
    date makes a monthly list the bills registered that month, disbursed or not.
    """
    return _url(
        "LoadPaymentGridData",
        pCriteria="", pDateFrom=date_from, pDateTo=date_to, pDateType="pDT",
        pDateFilterYN="true", pOrderBy=2, pFinancialYearID=-1, pBudgetHeadID=-1,
        pDDOIDs=-1, pWardIDs="", pWardID=-1,
    )


# --- Sources ----------------------------------------------------------------

# Each source supplies its endpoints, its on-disk namespace, and the data types
# it publishes. Switching sources rebinds the module globals they configure.

SOURCES = {
    "ifms": {
        "base_url": IFMS_BASE_URL,
        "referer": "https://accounts.bbmp.gov.in/vssWB/",
        "home_url": None,
        "first_year": 2014,
        "entry_id": lambda entry: str(entry.get("id") or ""),
        "list_url": _ifms_list_url,
        "data_types": {
            "payments": {
                "action": "LoadPaymentGridData", "suffix": "", "wards": True, "zones": False,
                "endpoints": _payment_endpoints,
            },
            "receipts": {
                "action": "LoadReceiptsGridData", "suffix": "Receipts", "wards": True,
                "zones": False, "endpoints": _receipt_endpoints,
            },
            "dc_bills": {
                "action": "LoadDCBillGridData", "suffix": "DCBill", "wards": False,
                "zones": True, "endpoints": _dc_bill_endpoints,
            },
        },
    },
    "publicview": {
        "base_url": PUBLIC_VIEW_BASE_URL,
        "referer": PUBLIC_VIEW_HOME_URL,
        "home_url": PUBLIC_VIEW_HOME_URL,
        "first_year": 2010,
        "entry_id": _public_view_id,
        "list_url": _public_view_list_url,
        # Wards ride along in each list row, so no per-ward crawl is needed.
        "data_types": {
            "payments": {
                "wards": False, "endpoints": _public_view_endpoints, "slug": "bills",
                "empty_endpoints": {"files": _public_view_files_absent},
            },
        },
    },
}
DEFAULT_SOURCE = "publicview"


def use_source(name):
    """Point the module at one source's endpoints, paths, and data types."""
    global SOURCE, BASE_URL, DATA_TYPES, FIRST_YEAR
    SOURCE = SOURCES[name]
    BASE_URL = SOURCE["base_url"]
    DATA_TYPES = SOURCE["data_types"]
    FIRST_YEAR = SOURCE["first_year"]
    HEADERS["Referer"] = SOURCE["referer"]


use_source(DEFAULT_SOURCE)


def _list_url(data_type, date_from, date_to, ward_id=None):
    return SOURCE["list_url"](data_type, date_from, date_to, ward_id)


# --- HTTP and storage -------------------------------------------------------


SESSION = requests.Session()


def prime_session():
    """Open the portal's landing page, which is what grants a usable session."""
    home = SOURCE["home_url"]
    if not home:
        return
    try:
        SESSION.get(home, headers=HEADERS, timeout=60, verify=False)
    except requests.RequestException as exc:
        logger.warning(f"Could not prime a session at {home}: {exc}")


def _portal_error(result):
    """The portal reports failures as HTTP 200 with an rError body."""
    return result.get("rError") if isinstance(result, dict) else None


def make_request(url, method="GET", max_retries=3, timeout=60):
    for attempt in range(1, max_retries + 1):
        try:
            headers = dict(HEADERS)
            if method == "POST":
                headers["Content-Length"] = "0"
            response = SESSION.request(
                method, url, headers=headers, timeout=timeout, verify=False
            )
            if response.status_code == 200:
                result = response.json()
                error = _portal_error(result)
                if error is None and isinstance(result, (dict, list)):
                    return result
                logger.warning(f"Portal error for {url}: {error}")
                if SESSION_ERROR in str(error):
                    prime_session()
            else:
                logger.warning(
                    f"HTTP {response.status_code} for {url} (attempt {attempt}/{max_retries})"
                )
        except requests.exceptions.SSLError as exc:
            logger.error(f"SSL error for {url}: {exc}")
            return None
        except (requests.RequestException, ValueError) as exc:
            logger.warning(
                f"Request error for {url} (attempt {attempt}/{max_retries}): {exc}"
            )
        if attempt < max_retries:
            time.sleep(2**attempt)
    return None


def extract_records(result):
    if isinstance(result, list):
        return result
    if isinstance(result, dict):
        for key in ("records", "data", "rows", "Records", "Data", "Rows"):
            if key in result:
                return result[key]
    raise ValueError("Unexpected monthly list response shape")


# --- Month selection --------------------------------------------------------


def _prev_month(date):
    return (
        datetime(date.year - 1, 12, 1) if date.month == 1
        else datetime(date.year, date.month - 1, 1)
    )


def _this_month():
    today = datetime.now()
    return datetime(today.year, today.month, 1)


def month_bounds(date):
    last_day = calendar.monthrange(date.year, date.month)[1]
    if (date.year, date.month) == (datetime.now().year, datetime.now().month):
        last_day = datetime.now().day
    return date.replace(day=1), date.replace(day=last_day)


def generate_months(periods=None):
    """Every month from the current one back to FIRST_YEAR, newest first."""
    current, months = _this_month(), []
    while current.year >= FIRST_YEAR:
        if not periods or {(current.year, current.month), (current.year, None)} & periods:
            months.append(current)
        current = _prev_month(current)
    return months


def recent_months(count):
    current, months = _this_month(), []
    for _ in range(count):
        months.append(current)
        current = _prev_month(current)
    return months


# --- Lists ------------------------------------------------------------------


def fetch_month_list(data_type, date):
    first, last = month_bounds(date)
    result = make_request(
        _list_url(data_type, first.strftime("%d-%b-%Y"), last.strftime("%d-%b-%Y"))
    )
    if result is None:
        return None
    try:
        records = extract_records(result)
        if not isinstance(records, list) or any(not isinstance(r, dict) for r in records):
            raise ValueError("List response must contain objects")
    except ValueError as exc:
        logger.error("%s: %s", data_type, exc)
        return None
    logger.info("  %s: %s items", data_type, len(records))
    return records


def _entry_id(entry):
    return SOURCE["entry_id"](entry)


def valid_detail_section(key, value):
    """Check each endpoint's expected shape and required header fields."""
    required = {
        "details": {"wcdescription"},
        "deductions": {"nett", "value"},
        "fill_data": {"txtfnumber", "datefdate"},
    }
    if key in required:
        if not isinstance(value, dict) or not required[key].issubset(value) or _portal_error(value):
            return False
        header = {"details": "wcdescription", "fill_data": "txtfnumber"}.get(key)
        return not header or bool(str(value[header] or "").strip())
    if not isinstance(value, list) or any(not isinstance(row, dict) or _portal_error(row) for row in value):
        return False
    if key == "fill_data_1":
        return bool(value) and {"rtype", "fnumber", "fdate", "amount"}.issubset(value[0]) and bool(
            str(value[0].get("fnumber") or "").strip())
    if key in {"fill_data_2", "fill_data_3"}:
        return all({"name", "amount"}.issubset(row) for row in value)
    return True


def _csv_choices(allowed, label):
    def parse(value):
        items = [item.strip() for item in value.split(",") if item.strip()]
        unknown = sorted(set(items) - set(allowed))
        if unknown or not items:
            raise argparse.ArgumentTypeError(
                f"expected a comma-separated subset of {','.join(allowed)}"
            )
        return items
    parse.__name__ = label
    return parse


def _csv_list(value):
    return [item.strip() for item in value.split(",") if item.strip()]


def _periods(value):
    """Parse "2025,2024-03" into {(2025, None), (2024, 3)}."""
    periods = set()
    for item in value.split(","):
        year, _, month = item.strip().partition("-")
        try:
            year, month = int(year), int(month) if month else None
        except ValueError:
            raise argparse.ArgumentTypeError(f"invalid period: {item}") from None
        if month is not None and not 1 <= month <= 12:
            raise argparse.ArgumentTypeError(f"invalid month: {item}")
        periods.add((year, month))
    return periods


def _positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def _parse_args(argv):
    parser = argparse.ArgumentParser(
        description="Incrementally fetch BBMP payments, receipts, and DC bills",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument(
        "--period", type=_periods, metavar="YYYY[-MM]",
        help="Comma-separated years or months (e.g. 2024,2025-01)",
    )
    scope.add_argument(
        "--recent", type=_positive, metavar="N", help="Process the latest N calendar months (default: 3)"
    )
    parser.add_argument(
        "--source", choices=sorted(SOURCES), default=DEFAULT_SOURCE,
        help="Upstream portal to fetch from",
    )
    parser.add_argument(
        "--types", type=_csv_list, default=None,
        help="Comma-separated data types (default: every type the source publishes)",
    )
    parser.add_argument(
        "--skip", type=_csv_choices(("lists", "wards", "details"), "stages"), default=[],
        help="Skip stages; skipping lists retries committed pending entries only",
    )
    scope.add_argument("--all", action="store_true", help="Scan every reporting month")
    parser.add_argument("--batch", type=Path, default=Path("raw/fetch-batch.jsonl"),
                        help="Explicit batch output when --parse is omitted")
    parser.add_argument(
        "--refresh", action="store_true", help="Re-download all details in scope"
    )
    parser.add_argument(
        "--workers", type=_positive, default=1,
        help="Parallel detail workers; 6-8 is a safe ceiling",
    )
    parser.add_argument(
        "--parse", action="store_true", help="Update Parquet and CSV outputs after fetching"
    )
    parser.add_argument("--wards-only", action="store_true",
                        help="Enrich missing published wards without fetching lists or details")
    parser.add_argument("--ward-cache", type=Path,
                        help="Explicit cache root containing ward_dropdown.json and annual ward responses")
    args = parser.parse_args(argv)
    use_source(args.source)
    args.types = args.types or list(DATA_TYPES)
    if unknown := sorted(set(args.types) - set(DATA_TYPES)):
        parser.error(
            f"source {args.source} does not publish: {','.join(unknown)} "
            f"(available: {','.join(DATA_TYPES)})"
        )
    if args.wards_only and (args.source != "ifms" or
                           any(not DATA_TYPES[kind]["wards"] for kind in args.types)):
        parser.error("--wards-only requires --source ifms --types receipts and/or payments")
    if args.wards_only and args.skip:
        parser.error("--wards-only cannot be combined with --skip")
    if args.ward_cache and not args.wards_only:
        parser.error("--ward-cache requires --wards-only")
    return args


# --- Incremental fetching ---------------------------------------------------


def fingerprint(entry, data_type):
    meaningful = {key: value for key, value in entry.items() if key != "slno"}
    value = [parse.PARSER_VERSION[data_type], meaningful]
    return hashlib.blake2b(parse.encoded(value).encode(), digest_size=16).hexdigest()


def detail_endpoints(data_type, entry):
    if SOURCE is SOURCES["publicview"] and entry.get("_recovery"):
        endpoints = _payment_endpoints(entry)
        return {key: (method, url.replace(PUBLIC_VIEW_BASE_URL, IFMS_BASE_URL, 1))
                for key, (method, url) in (endpoints or {}).items()}
    return DATA_TYPES[data_type]["endpoints"](entry)


def recovery_candidates():
    """Discover unlisted work bills from committed payment IDs and BR dates."""
    payments = parse.DATA_DIR / "payments.parquet"
    bills = parse.DATA_DIR / "bills.parquet"
    if not payments.exists():
        return []
    frame = pl.read_parquet(payments, columns=["work_bill_id", "job_number", "dbr_date"])
    if bills.exists():
        frame = frame.join(pl.read_parquet(bills, columns=["work_bill_id"]), on="work_bill_id", how="anti")
    result = []
    for row in frame.drop_nulls(["work_bill_id", "dbr_date"]).iter_rows(named=True):
        identity, date = row["work_bill_id"], row["dbr_date"]
        entry = {"id": identity, "wbid": identity, "wodetails": row["job_number"] or "", "_recovery": True}
        result.append((date.year, date.month, identity, entry))
    return result


def fetch_sections(data_type, entry):
    """Only a fresh, complete endpoint set can replace published detail fields."""
    cfg = DATA_TYPES[data_type]
    endpoints = detail_endpoints(data_type, entry)
    if not endpoints:
        return None
    sections = {}
    for key, (method, url) in endpoints.items():
        empty_if = cfg.get("empty_endpoints", {}).get(key)
        value = [] if empty_if and empty_if(sections) else make_request(url, method=method)
        if valid_detail_section(key, value):
            sections[key] = value
        time.sleep(0.5)
    return sections if len(sections) == len(endpoints) else None


class WardLookup:
    """Read each annual ward snapshot once; never trust a partial crawl."""

    def __init__(self, cache_root=None):
        self.cache_root = cache_root
        self.snapshots = {}
        self.dropdown = None

    def read(self, path, url):
        if self.cache_root is None:
            return make_request(url)
        try:
            return json.loads((self.cache_root / path).read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.warning("Ward cache unavailable: %s", exc)
            return None

    def snapshot(self, kind, year):
        key = (kind, year)
        if key in self.snapshots:
            return self.snapshots[key]
        self.snapshots[key] = None
        if self.dropdown is None:
            self.dropdown = self.read(Path("ward_dropdown.json"),
                                      _url("LoadCombo", pTableName="vssmasters.vss20toward"))
        if not isinstance(self.dropdown, list) or not self.dropdown or any(
                not isinstance(w, dict) or w.get("rid") is None or not w.get("rname")
                for w in self.dropdown):
            return None
        memberships = {}
        for ward in self.dropdown:
            result = self.read(Path(kind) / str(year) / "wards" / f"{ward['rid']}.json",
                               _list_url(kind, f"01-Jan-{year}", f"31-Dec-{year}", ward["rid"]))
            try:
                records = extract_records(result)
                if not isinstance(records, list) or any(
                        not isinstance(r, dict) or not _entry_id(r) for r in records):
                    return None
            except ValueError:
                return None
            for record in records:
                identity = _entry_id(record)
                name = ward["rname"]
                if identity not in memberships:
                    memberships[identity] = name
                elif memberships[identity] != name:
                    memberships[identity] = None  # conflicting membership
            if self.cache_root is None:
                time.sleep(0.5)
        self.snapshots[key] = memberships
        return memberships

    def resolve(self, kind, year, wanted):
        memberships = self.snapshot(kind, year)
        result = {"year": year, "matched": {}, "unmatched": [], "ambiguous": [],
                  "pending": [], "failed": memberships is None}
        for identity in sorted(wanted):
            if memberships is None:
                result["pending"].append(identity)
            elif identity not in memberships:
                result["unmatched"].append(identity)
            elif memberships[identity] is None:
                result["ambiguous"].append(identity)
            else:
                result["matched"][identity] = memberships[identity]
        return result


def checked_wards(state, year):
    saved = state.get("ward_lookups", {}).get(str(year), {})
    return set(saved.get("unmatched", [])) | set(saved.get("ambiguous", []))


def list_entries(records):
    """Keep every disbursement when a list repeats the same stable bill ID."""
    grouped = {}
    for record in records:
        identity = _entry_id(record)
        if not identity:
            raise ValueError("Monthly list contains a record without a stable ID")
        grouped.setdefault(identity, []).append(record)
    entries = {}
    for identity, siblings in grouped.items():
        entry = dict(sorted(siblings, key=parse.encoded)[-1])
        legs = {tuple(leg) for row in siblings for leg in parse.SOURCE["rtgs_legs"](row)}
        if len(siblings) > 1 and legs:
            entry["_listed_rtgs_legs"] = sorted(legs)
        entries[identity] = entry
    return entries


def write_batch(args, months, states, header, path):
    failures = 0
    ward_lookup = WardLookup(args.ward_cache)
    with path.open("w", encoding="utf-8") as stream:
        stream.write(parse.encoded(header) + "\n")
        for kind in args.types:
            state = states[kind]
            visited = set()
            published = parse.dataset_path(kind)
            known_wards = set()
            if DATA_TYPES[kind]["wards"] and published.exists():
                key = parse.PARSE_CONFIG[kind]["row_key"]
                known_wards = set(pl.read_parquet(published, columns=[key, "ward_number"])
                                  .filter(pl.col("ward_number").is_not_null())[key].to_list())

            def resolve_wards(year, wanted):
                nonlocal failures
                if not args.refresh:
                    wanted = wanted - checked_wards(state, year)
                if not wanted:
                    return {}
                result = ward_lookup.resolve(kind, year, wanted)
                failures += result["failed"]
                stream.write(parse.encoded({"type": kind, "ward_result": result}) + "\n")
                logger.info("%s %s wards: %s matched, %s unmatched, %s ambiguous, %s pending",
                            kind, year, len(result["matched"]), len(result["unmatched"]),
                            len(result["ambiguous"]), len(result["pending"]))
                return result["matched"]

            if args.wards_only:
                if published.exists():
                    frame = pl.read_parquet(published, columns=[key, "ward_number", "year", "month"])
                    scope = pl.DataFrame({"year": [date.year for date in months],
                                          "month": [date.month for date in months]},
                                         schema={"year": pl.Int32, "month": pl.Int32})
                    missing = frame.filter(pl.col("ward_number").is_null()).join(
                        scope.unique(), on=["year", "month"], how="semi")
                    for (year,), rows in missing.group_by("year", maintain_order=True):
                        resolve_wards(year, set(rows[key]))
                continue
            with ThreadPoolExecutor(max_workers=args.workers) as pool:
                def emit(candidates):
                    nonlocal failures
                    if not candidates:
                        return
                    wanted = {identity for _, _, identity, _ in candidates} - known_wards
                    wards = {}
                    if DATA_TYPES[kind]["wards"] and "wards" not in args.skip:
                        for year in sorted({year for year, _, _, _ in candidates}):
                            ids = {identity for y, _, identity, _ in candidates if y == year}
                            wards.update(resolve_wards(year, wanted & ids))

                    def one(item):
                        year, month, identity, entry = item
                        sections = None if "details" in args.skip else fetch_sections(kind, entry)
                        return {"type": kind, "year": year, "month": month, "id": identity,
                                "entry": entry, "sections": sections, "ward": wards.get(identity),
                                "fingerprint": fingerprint(entry, kind)}

                    for record in pool.map(one, candidates):
                        failures += record["sections"] is None
                        stream.write(parse.encoded(record) + "\n")
                        stream.flush()

                if "lists" not in args.skip:
                    periods = {(date.year, date.month) for date in months} | {tuple(p) for p in state["months"]}
                    for year, month in sorted(periods, reverse=True):
                        date = datetime(year, month, 1)
                        records = fetch_month_list(kind, date)
                        stream.write(parse.encoded({"type": kind, "month_status": [year, month],
                                                   "failed": records is None}) + "\n")
                        if records is None:
                            failures += 1
                            continue
                        period = parse.period_key(year, month)
                        candidates = []
                        for identity, entry in sorted(list_entries(records).items()):
                            visited.add((year, month, identity))
                            if (args.refresh or identity in state["pending"].get(period, {}) or
                                    state["done"].get(period, {}).get(identity) != fingerprint(entry, kind)):
                                candidates.append((year, month, identity, entry))
                        logger.info("%s %s: %s new, changed or incomplete records", kind, period, len(candidates))
                        emit(candidates)
                if args.source == "publicview" and "lists" not in args.skip:
                    recovered = [item for item in recovery_candidates() if item[:3] not in visited]
                    visited.update(item[:3] for item in recovered)
                    emit(recovered)
                retries = []
                for period, entries in state["pending"].items():
                    year, month = map(int, period.split("/"))
                    retries.extend((year, month, identity, entry) for identity, entry in sorted(entries.items())
                                   if (year, month, identity) not in visited)
                emit(retries)
    return int(bool(failures))


def run_fetch(args):
    use_source(args.source)
    parse.use_source(args.source)
    states = {kind: parse.resume_state(kind) for kind in args.types}
    paths = {parse.dataset_path(kind) for kind in args.types}
    if "payments" in args.types:
        paths.add(parse.DATA_DIR / ("payments.parquet" if args.source == "publicview" else "bills.parquet"))
    header = {"version": parse.BATCH_VERSION, "source": args.source, "types": args.types,
              "baselines": {path.name: parse.file_hash(path) for path in sorted(paths)}}
    months = generate_months(args.period) if args.period or args.all else recent_months(args.recent or 3)
    if args.ward_cache is None:
        prime_session()
    if args.parse:
        with tempfile.TemporaryDirectory(prefix="municipal-fetch-") as directory:
            batch = Path(directory) / "batch.jsonl"
            failures = write_batch(args, months, states, header, batch)
            return max(failures, parse.apply_batch(batch))
    args.batch.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.batch.with_suffix(".tmp")
    failures = write_batch(args, months, states, header, temporary)
    temporary.replace(args.batch)
    logger.info("Apply batch with: uv run parse.py --batch %s", args.batch)
    return failures


def main(argv=None):
    return run_fetch(_parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
