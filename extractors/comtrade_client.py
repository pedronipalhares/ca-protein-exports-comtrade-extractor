"""
Shared client for the keyless UN Comtrade preview API (monthly HS trade).

    https://comtradeapi.un.org/public/v1/preview/C/M/HS

One call returns one reporter x one month x a list of HS codes, either for the
World partner only (partner=0) or for every partner (partner=None). The preview
endpoint caps a response at 500 records; `fetch_month` splits the code list in
half and retries whenever a response comes back exactly at the cap.

Throttling (shared per IP with every Comtrade extractor in this repo):
  429 "Try again in N seconds"   -> retried after the hinted delay
  403 "Out of call volume quota. Quota will be replenished in hh:mm:ss"
                                 -> waits while the run's quota budget allows,
                                    otherwise raises QuotaExceeded so the caller
                                    can save what it has and resume next run.

`MonthlyPanel` adds the incremental logic used by the protein trade extractors:
refetch the trailing REFRESH_MONTHS (Comtrade revises) plus any missing month,
checkpoint during long backfills, and keep months that fail.

The preview payload carries partner codes but no names; names come from
Comtrade's partnerAreas reference file, with a small built-in fallback.

This module has no __main__ block, so the registry builder skips it.
"""
from __future__ import annotations

import logging
import re
import time
from datetime import date
from pathlib import Path
from typing import Callable

import pandas as pd
import requests

logger = logging.getLogger(__name__)

API_URL = "https://comtradeapi.un.org/public/v1/preview/C/M/HS"
PARTNERS_URL = "https://comtradeapi.un.org/files/v1/app/reference/partnerAreas.json"
RECORD_CAP = 500

# Fallback names for the partners that matter in the protein trade panels.
_FALLBACK_PARTNERS = {
    0: ("World", "WLD"), 842: ("USA", "USA"), 124: ("Canada", "CAN"), 484: ("Mexico", "MEX"),
    76: ("Brazil", "BRA"), 152: ("Chile", "CHL"), 724: ("Spain", "ESP"), 156: ("China", "CHN"),
    392: ("Japan", "JPN"), 410: ("Rep. of Korea", "KOR"), 490: ("Other Asia, nes", "S19"),
    344: ("China, Hong Kong SAR", "HKG"), 704: ("Viet Nam", "VNM"), 608: ("Philippines", "PHL"),
    36: ("Australia", "AUS"), 554: ("New Zealand", "NZL"), 32: ("Argentina", "ARG"),
    858: ("Uruguay", "URY"), 251: ("France", "FRA"), 276: ("Germany", "DEU"), 528: ("Netherlands", "NLD"),
    208: ("Denmark", "DNK"), 380: ("Italy", "ITA"), 826: ("United Kingdom", "GBR"), 702: ("Singapore", "SGP"),
    458: ("Malaysia", "MYS"), 764: ("Thailand", "THA"), 360: ("Indonesia", "IDN"), 699: ("India", "IND"),
}


class QuotaExceeded(Exception):
    pass


class ComtradePreviewClient:
    SLEEP = 2.0  # seconds between calls
    MAX_RETRIES = 5  # network / server errors per call
    MAX_RATE_LIMITED = 15  # 429 retries per call
    QUOTA_WAIT = 300  # seconds, when the 403 body gives no replenish time

    def __init__(self, max_quota_wait: int = 240):
        self.session = requests.Session()
        self._last_call = 0.0
        self._quota_waited = 0
        self.max_quota_wait = max_quota_wait
        self._partners: dict[int, tuple[str, str]] | None = None

    # ------------------------------------------------------------------ calls
    def _get(self, params: dict) -> list[dict] | None:
        """One API call; [] when Comtrade has nothing yet; None on failure."""
        tag = f"{params.get('reporterCode')}/{params.get('period')}"
        attempt, limited = 0, 0
        while attempt < self.MAX_RETRIES and limited < self.MAX_RATE_LIMITED:
            wait = self.SLEEP - (time.time() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            self._last_call = time.time()
            try:
                r = self.session.get(API_URL, params=params, timeout=(30, 90))
                if r.status_code == 403 and "quota" in r.text.lower():
                    m = re.search(r"(\d+):(\d{2}):(\d{2})", r.text)
                    wait_s = (int(m[1]) * 3600 + int(m[2]) * 60 + int(m[3]) + 5) if m else self.QUOTA_WAIT
                    if self._quota_waited + wait_s > self.max_quota_wait:
                        raise QuotaExceeded(f"{tag} (quota back in {wait_s}s)")
                    logger.warning(f"{tag}: Comtrade call quota spent, waiting {wait_s}s")
                    self._quota_waited += wait_s
                    time.sleep(wait_s)
                    continue
                if r.status_code == 429:
                    limited += 1
                    m = re.search(r"try again in (\d+) second", r.text, re.I)
                    wait_s = int(m[1]) + 1 if m else min(2 ** limited, 30)
                    logger.info(f"{tag}: 429 rate-limited, retrying in {wait_s}s")
                    time.sleep(wait_s)
                    continue
                r.raise_for_status()
                js = r.json()
                if js.get("error"):
                    raise requests.RequestException(js["error"])
                return js.get("data") or []
            except (requests.RequestException, ValueError) as exc:
                attempt += 1
                logger.warning(f"{tag} attempt {attempt}: {exc}")
                time.sleep(min(2 ** attempt, 30))
        logger.error(f"{tag}: giving up")
        return None

    def fetch_month(self, reporter: int, period: str, flow: str, codes: list[str],
                    partner: int | None = None) -> list[dict] | None:
        """All records for one reporter-month; splits the code list if the 500-record cap is hit."""
        params = {"reporterCode": reporter, "period": period, "flowCode": flow,
                  "cmdCode": ",".join(codes), "customsCode": "C00", "motCode": 0, "partner2Code": 0}
        if partner is not None:
            params["partnerCode"] = partner
        data = self._get(params)
        if data is None or len(data) < RECORD_CAP or len(codes) == 1:
            return data
        half = len(codes) // 2
        logger.info(f"{reporter}/{period}: hit the {RECORD_CAP}-record cap, splitting {len(codes)} codes")
        left = self.fetch_month(reporter, period, flow, codes[:half], partner)
        right = self.fetch_month(reporter, period, flow, codes[half:], partner)
        if left is None or right is None:
            return None
        return left + right

    # --------------------------------------------------------------- partners
    def partner_names(self) -> dict[int, tuple[str, str]]:
        if self._partners is None:
            names = dict(_FALLBACK_PARTNERS)
            try:
                r = self.session.get(PARTNERS_URL, timeout=60)
                r.raise_for_status()
                for p in r.json().get("results", []):
                    names[int(p["PartnerCode"])] = (str(p["PartnerDesc"]).strip(),
                                                    p.get("PartnerCodeIsoAlpha3") or "")
            except Exception as exc:  # names are cosmetic; codes stay authoritative
                logger.warning(f"Could not load Comtrade partner names ({exc}); using fallback list")
            self._partners = names
        return self._partners


MIN_USD_PER_KG = 0.10  # below this a meat record's weight is a reporting error; low-value poultry
# (backs, necks, mechanically separated meat) trades legitimately around $0.15-0.30/kg


def record_weight_kg(rec: dict) -> float | None:
    """Net weight in kg; falls back to qty/altQty (same kg for meat) and never returns 0.

    Returns None when the implied unit value is below MIN_USD_PER_KG: Mexico's 2019-04
    record for HS 0203.12, for example, carried 1.4 Mt at $0.09/kg, ten times a normal month."""
    kg = next((rec.get(k) for k in ("netWgt", "qty", "altQty") if (rec.get(k) or 0) > 0), None)
    usd = rec.get("primaryValue") or 0
    if kg and usd and usd / kg < MIN_USD_PER_KG:
        logger.warning(f"{rec.get('period')} {rec.get('cmdCode')} partner {rec.get('partnerCode')}: "
                       f"dropping implausible weight {kg:,.0f} kg for ${usd:,.0f}")
        return None
    return kg


class MonthlyPanel:
    """Incremental month-by-month Comtrade panel saved as one long CSV.

    `parse(records, period)` turns one month's raw records into a DataFrame
    with a `date` column (first day of the month)."""

    REFRESH_MONTHS = 12
    CHECKPOINT = 12

    def __init__(self, client: ComtradePreviewClient, start: str, existing_path: Path,
                 fetch: Callable[[str], list[dict] | None],
                 parse: Callable[[list[dict], str], pd.DataFrame],
                 save: Callable[[pd.DataFrame], None]):
        self.client, self.start, self.existing_path = client, start, existing_path
        self.fetch, self.parse, self.save = fetch, parse, save

    def _load_existing(self) -> pd.DataFrame | None:
        if not self.existing_path.exists():
            return None
        try:
            return pd.read_csv(self.existing_path, parse_dates=["date"], dtype={"hs6": str})
        except Exception as exc:
            logger.warning(f"Could not read existing {self.existing_path.name}: {exc}")
            return None

    def _periods(self, existing: pd.DataFrame | None) -> list[str]:
        today = date.today()
        allp = [p.strftime("%Y%m") for p in pd.period_range(self.start, f"{today.year}-{today.month:02d}", freq="M")]
        if existing is None or existing.empty:
            return allp
        have = set(pd.to_datetime(existing["date"]).dt.strftime("%Y%m"))
        last = max(have)
        cutoff = (pd.Period(f"{last[:4]}-{last[4:]}", freq="M") - self.REFRESH_MONTHS).strftime("%Y%m")
        return [p for p in allp if p not in have or p >= cutoff]

    @staticmethod
    def _merge(existing: pd.DataFrame | None, frames: list[pd.DataFrame], fetched: set[str]) -> pd.DataFrame | None:
        new = pd.concat(frames, ignore_index=True) if frames else None
        if existing is None:
            return new
        keep = existing[~pd.to_datetime(existing["date"]).dt.strftime("%Y%m").isin(fetched)]
        out = pd.concat([keep, new], ignore_index=True) if new is not None else keep
        return out

    def run(self) -> pd.DataFrame:
        existing = self._load_existing()
        periods = self._periods(existing)
        logger.info(f"Fetching {len(periods)} months from Comtrade ({periods[0]}..{periods[-1]})")
        frames, fetched, failed, not_yet = [], set(), [], []
        stopped_at = None
        try:
            for i, p in enumerate(periods, start=1):
                data = self.fetch(p)
                if data is None:
                    failed.append(p)
                elif not data:
                    not_yet.append(p)
                else:
                    fetched.add(p)
                    frames.append(self.parse(data, p))
                if i % self.CHECKPOINT == 0 and frames:
                    self.save(self._merge(existing, frames, fetched))
                    logger.info(f"  checkpoint: {i}/{len(periods)} months requested")
        except QuotaExceeded as exc:
            stopped_at = str(exc)
            logger.warning(f"Stopping at {exc}: Comtrade quota spent beyond this run's "
                           f"{self.client.max_quota_wait}s budget; re-run later to resume")
        if failed:
            logger.warning(f"Months that failed after retries (kept from the existing file): {failed}")
        if not_yet:
            logger.info(f"Months with no Comtrade data yet: {not_yet}")
        df = self._merge(existing, frames, fetched)
        if df is None or df.empty:
            raise RuntimeError(f"Comtrade returned no data (stopped at {stopped_at})" if stopped_at
                               else "Comtrade returned no data")
        logger.info(f"{df['date'].nunique()} months, {pd.to_datetime(df['date']).min().date()} to "
                    f"{pd.to_datetime(df['date']).max().date()} ({len(fetched)} fetched this run)")
        return df
