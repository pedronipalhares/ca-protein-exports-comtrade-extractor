"""
Canada's monthly protein exports by destination, product and cut (Canadian customs data via UN Comtrade).

Source: UN Comtrade public preview API (keyless), reporter Canada (M49 124),
flow X (exports), every partner, customs procedure C00, all transport modes.
Canada files these from Statistics Canada's CIMT records (domestic exports).
Values are FOB USD (Comtrade primaryValue); weights are net kg; live animals
also carry head counts (Comtrade `qty`, unit = number of animals).
All 41 HS-6 codes and every destination fit in one call per month (~280
records); the shared client splits the call if the 500-record cap is hit.

Species / products (HS-6):
    beef       0201.10/.20/.30 fresh carcass, bone-in, boneless
               0202.10/.20/.30 frozen carcass, bone-in, boneless
               0206.10/.21/.22/.29 bovine offal (fresh; frozen tongues, livers, other)
               1602.50 prepared beef
    pork       0203.11-.29 fresh/frozen carcasses, hams & shoulders bone-in, other cuts
               0206.30/.41/.49 pork offal, 0209.10 pig fat,
               0210.11/.12/.19 cured, 1602.41/.42/.49 prepared
    chicken    0207.11-.14 whole / cuts & offal, fresh or frozen
    turkey     0207.24-.27 whole / cuts & offal, fresh or frozen
    live_cattle 0102.21 purebred breeding, 0102.29 other (feeders/fed cattle to the US)
    live_hogs  0103.10 purebred breeding, 0103.91 under 50 kg (weanlings/feeder pigs),
               0103.92 50 kg and over (slaughter hogs, sows)
Weekly chicken/turkey export volumes (faster, weight only) come from AAFC in
ca_protein_aafc.py; this file adds values, prices and red-meat exports.

Output (long; destination-level rows only, the World total is the sum):
    CA_PROTEIN_EXPORTS_MONTHLY.csv
        date (first day of month), year, month,
        partner_code (M49), partner_iso3, partner,
        species, hs6, product, cut_group, state,
        volume_t (net tonnes), value_usd, price_usd_kg, head (live animals only)

Publication lag: Canada's months reach Comtrade ~2.5 months after month end
(Sep-2026 available mid-December 2026). Re-runs refetch the trailing 12
months plus any missing month (~13 calls). Cold backfill from 2016-01 is ~130
calls; run it by hand with a larger quota budget:
    python extractors/ca_protein_exports_comtrade.py --csv-only --max-quota-wait 3600

Usage:
    python extractors/ca_protein_exports_comtrade.py --csv-only   # fetch + save CSV only
    python extractors/ca_protein_exports_comtrade.py              # pipeline entry (CSV + offline_io hook)
"""
import logging
import os
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from comtrade_client import ComtradePreviewClient, MonthlyPanel, record_weight_kg  # noqa: E402
from import_utils import get_datasets_dir, save_dataset  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

FILENAME = "CA_PROTEIN_EXPORTS_MONTHLY.csv"
REPORTER = 124
START = os.getenv("COMTRADE_START", "2016-01")

# hs6 -> (species, product, cut_group, state)
PRODUCTS = {
    "020110": ("beef", "Carcasses", "Carcasses", "fresh"),
    "020120": ("beef", "Bone-in cuts", "Bone-in cuts", "fresh"),
    "020130": ("beef", "Boneless cuts", "Boneless cuts", "fresh"),
    "020210": ("beef", "Carcasses", "Carcasses", "frozen"),
    "020220": ("beef", "Bone-in cuts", "Bone-in cuts", "frozen"),
    "020230": ("beef", "Boneless cuts", "Boneless cuts", "frozen"),
    "020610": ("beef", "Offal", "Offal", "fresh"),
    "020621": ("beef", "Tongues", "Offal", "frozen"),
    "020622": ("beef", "Livers", "Offal", "frozen"),
    "020629": ("beef", "Other offal", "Offal", "frozen"),
    "160250": ("beef", "Prepared beef", "Prepared", "prepared"),
    "020311": ("pork", "Carcasses", "Carcasses", "fresh"),
    "020312": ("pork", "Hams & shoulders, bone-in", "Hams & shoulders (bone-in)", "fresh"),
    "020319": ("pork", "Other cuts", "Other cuts", "fresh"),
    "020321": ("pork", "Carcasses", "Carcasses", "frozen"),
    "020322": ("pork", "Hams & shoulders, bone-in", "Hams & shoulders (bone-in)", "frozen"),
    "020329": ("pork", "Other cuts", "Other cuts", "frozen"),
    "020630": ("pork", "Offal", "Offal", "fresh"),
    "020641": ("pork", "Livers", "Offal", "frozen"),
    "020649": ("pork", "Other offal", "Offal", "frozen"),
    "020910": ("pork", "Pig fat", "Fat", "fresh/frozen"),
    "021011": ("pork", "Hams & shoulders, cured", "Cured & prepared", "cured"),
    "021012": ("pork", "Bellies (bacon), cured", "Cured & prepared", "cured"),
    "021019": ("pork", "Other cured", "Cured & prepared", "cured"),
    "160241": ("pork", "Prepared hams", "Cured & prepared", "prepared"),
    "160242": ("pork", "Prepared shoulders", "Cured & prepared", "prepared"),
    "160249": ("pork", "Other prepared pork", "Cured & prepared", "prepared"),
    "020711": ("chicken", "Whole birds", "Whole birds", "fresh"),
    "020712": ("chicken", "Whole birds", "Whole birds", "frozen"),
    "020713": ("chicken", "Cuts & offal", "Cuts & offal", "fresh"),
    "020714": ("chicken", "Cuts & offal", "Cuts & offal", "frozen"),
    "020724": ("turkey", "Whole birds", "Whole birds", "fresh"),
    "020725": ("turkey", "Whole birds", "Whole birds", "frozen"),
    "020726": ("turkey", "Cuts & offal", "Cuts & offal", "fresh"),
    "020727": ("turkey", "Cuts & offal", "Cuts & offal", "frozen"),
    "010221": ("live_cattle", "Purebred breeding cattle", "Breeding", "live"),
    "010229": ("live_cattle", "Other live cattle", "Feeder & slaughter", "live"),
    "010310": ("live_hogs", "Purebred breeding swine", "Breeding", "live"),
    "010391": ("live_hogs", "Swine under 50 kg", "Feeder pigs (<50 kg)", "live"),
    "010392": ("live_hogs", "Swine 50 kg and over", "Slaughter hogs (>=50 kg)", "live"),
}
LIVE = {"live_cattle", "live_hogs"}
COLUMNS = ["date", "year", "month", "partner_code", "partner_iso3", "partner", "species", "hs6", "product",
           "cut_group", "state", "volume_t", "value_usd", "price_usd_kg", "head"]
KEYS = ["partner_code", "partner_iso3", "partner", "species", "hs6", "product", "cut_group", "state"]


def parse_records(records: list[dict], period: str, partners: dict[int, tuple[str, str]]) -> pd.DataFrame:
    """Raw Comtrade records for one month -> long destination x HS-6 rows (World rows dropped)."""
    rows = []
    for r in records:
        hs6 = str(r.get("cmdCode"))
        pc = int(r.get("partnerCode") or 0)
        if hs6 not in PRODUCTS or pc == 0:
            continue
        species, product, group, state = PRODUCTS[hs6]
        name, iso3 = partners.get(pc, (r.get("partnerDesc") or str(pc), r.get("partnerISO") or ""))
        if species in LIVE:
            # live animals: qty is the head count, netWgt the live weight (often missing)
            kg = r.get("netWgt") if (r.get("netWgt") or 0) > 0 else None
            head = r.get("qty") if (r.get("qty") or 0) > 0 else None
        else:
            kg, head = record_weight_kg(r), None
        rows.append({"partner_code": pc, "partner_iso3": iso3, "partner": name, "species": species, "hs6": hs6,
                     "product": product, "cut_group": group, "state": state,
                     "volume_t": kg / 1e3 if kg else None, "value_usd": r.get("primaryValue"), "head": head})
    df = pd.DataFrame(rows, columns=KEYS + ["volume_t", "value_usd", "head"])
    df = df.groupby(KEYS, as_index=False)[["volume_t", "value_usd", "head"]].sum(min_count=1)
    dt = pd.Timestamp(f"{period[:4]}-{period[4:]}-01")
    df.insert(0, "date", dt)
    df.insert(1, "year", dt.year)
    df.insert(2, "month", dt.month)
    df["price_usd_kg"] = (df["value_usd"] / (df["volume_t"] * 1e3)).where(df["volume_t"] > 0)
    return df[COLUMNS]


class CanadaProteinExportsExtractor:
    def __init__(self, max_quota_wait: int | None = None):
        self.client = ComtradePreviewClient(240 if max_quota_wait is None else max_quota_wait)

    def save_to_csv(self, df: pd.DataFrame):
        out = df.copy()
        out["date"] = pd.to_datetime(out["date"]).dt.strftime("%Y-%m-%d")
        out["hs6"] = out["hs6"].astype(str).str.zfill(6)
        out = out.sort_values(["date", "species", "partner", "hs6"]).reset_index(drop=True)
        out[["volume_t", "price_usd_kg"]] = out[["volume_t", "price_usd_kg"]].astype(float).round(4)
        out[["value_usd", "head"]] = out[["value_usd", "head"]].astype(float).round(0)
        path = save_dataset(out[COLUMNS], FILENAME, index=False)
        logger.info(f"Saved {len(out)} rows to {path}")

    def extract(self) -> pd.DataFrame:
        partners = self.client.partner_names()
        panel = MonthlyPanel(
            self.client, START, Path(get_datasets_dir()) / FILENAME,
            fetch=lambda p: self.client.fetch_month(REPORTER, p, "X", list(PRODUCTS)),
            parse=lambda recs, p: parse_records(recs, p, partners),
            save=self.save_to_csv,
        )
        df = panel.run()
        df["hs6"] = df["hs6"].astype(str).str.zfill(6)
        self.save_to_csv(df)
        return df


def run(max_quota_wait: int | None = None):
    """Fetch, save CSV and pass species totals to the offline_io hook (pipeline entry point)."""
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from offline_io import track_run, record_series  # noqa: E402

    with track_run("ca_protein_exports_comtrade") as stats:
        df = CanadaProteinExportsExtractor(max_quota_wait).extract()
        tot = df.groupby(["date", "species"], as_index=False)[["volume_t", "value_usd", "head"]].sum(min_count=1)
        for metric in ["volume_t", "value_usd", "head"]:
            db = tot.assign(date=pd.to_datetime(tot["date"]).dt.date, value=tot[metric]).dropna(subset=["value"])
            db["dims"] = [{"species": s, "metric": metric} for s in db["species"]]
            res = record_series(db[["date", "value", "dims"]], series_id="CA_PROTEIN_EXPORTS_MONTHLY",
                                run_id=stats["run_id"])
            stats["rows_written"] += res.rows_written
            stats["rows_added"] += res.rows_added
            stats["rows_revised"] += res.rows_revised
        return df


def _arg(name: str) -> int | None:
    if name in sys.argv:
        return int(sys.argv[sys.argv.index(name) + 1])
    return None


if __name__ == "__main__":
    wait_budget = _arg("--max-quota-wait")
    if "--csv-only" in sys.argv:
        CanadaProteinExportsExtractor(wait_budget).extract()
    else:
        run(wait_budget)
