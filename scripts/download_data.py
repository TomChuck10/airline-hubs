import argparse
import os
import sys
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

OTP_URL = (
    "https://transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
)
AIRPORTS_URL = "https://raw.githubusercontent.com/jpatokal/openflights/master/data/airports.dat"
HEADERS = {"User-Agent": "Mozilla/5.0 (airline-hubs university project)"}

RAW_DIR = Path(os.environ.get("DATA_ROOT", "/data")) / "raw"


def fetch(url, retries=3):
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            request = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(request, timeout=180) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            if error.code in (403, 404):
                raise
            last_error = error
        except (urllib.error.URLError, TimeoutError) as error:
            last_error = error
        time.sleep(3 * attempt)
    raise last_error


def download_airports(force):
    target = RAW_DIR / "airports" / "airports.dat"
    if target.exists() and not force:
        print(f"airports: skip, {target} exists")
        return True
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        target.write_bytes(fetch(AIRPORTS_URL))
    except Exception as error:
        print(f"airports: FAILED ({error})")
        return False
    print(f"airports: saved {target} ({target.stat().st_size // 1024} KB)")
    return True


def download_otp(year, month, force):
    target = RAW_DIR / "otp" / f"otp_{year}_{month:02d}.csv"
    label = f"otp {year}-{month:02d}"
    if target.exists() and not force:
        print(f"{label}: skip, file exists")
        return True
    target.parent.mkdir(parents=True, exist_ok=True)
    url = OTP_URL.format(year=year, month=month)
    try:
        payload = fetch(url)
    except urllib.error.HTTPError as error:
        print(f"{label}: FAILED HTTP {error.code} for {url}")
        return False
    except Exception as error:
        print(f"{label}: FAILED ({error})")
        return False
    temp = target.with_suffix(".part")
    zip_path = target.with_suffix(".zip")
    zip_path.write_bytes(payload)
    try:
        with zipfile.ZipFile(zip_path) as archive:
            members = [name for name in archive.namelist() if name.lower().endswith(".csv")]
            if not members:
                print(f"{label}: FAILED no csv inside archive")
                return False
            with archive.open(members[0]) as source, open(temp, "wb") as destination:
                while True:
                    chunk = source.read(1024 * 1024)
                    if not chunk:
                        break
                    destination.write(chunk)
    finally:
        zip_path.unlink(missing_ok=True)
    temp.replace(target)
    print(f"{label}: saved {target.name} ({target.stat().st_size // (1024 * 1024)} MB)")
    return True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--years", type=int, nargs="+", default=[2025])
    parser.add_argument("--months", type=int, nargs="+", default=list(range(1, 13)))
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    results = [download_airports(args.force)]
    for year in args.years:
        for month in args.months:
            results.append(download_otp(year, month, args.force))

    failed = results.count(False)
    print(f"done: {len(results) - failed} ok, {failed} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
