#!/usr/bin/env python3
# Today's dollar value of one unit of each currency the server names, for the start-up step that
# writes them into the trading server's exchange-rate files.
#
# The source is ExchangeRate-API's open endpoint (open.er-api.com, no key, refreshed once a day), which
# quotes units per dollar and, unlike the European Central Bank's set, includes offshore yuan (CNH).
# Each rate is inverted to dollars per unit, the form every profit figure is multiplied by. The file
# carries the source's own update time, so a start-up writes a new rate only when the source has one.
#
# Usage: exchange-rates.py <ExchangeRates.json> <currency...>

import datetime
import email.utils
import json
import os
import sys
import urllib.request

SOURCE = "https://open.er-api.com/v6/latest/USD"


def main():
    if len(sys.argv) < 3:
        print("usage: exchange-rates.py <ExchangeRates.json> <currency...>", file=sys.stderr)
        return 2
    outputPath, currencies = sys.argv[1], sys.argv[2:]

    # Step 1: The day's table; a failed or unsuccessful answer fails the run.
    request = urllib.request.Request(SOURCE, headers={"Accept": "application/json", "User-Agent": "cme-server"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = json.load(response)
    except Exception as error:
        print(f"ERROR: exchange-rates: {SOURCE}: {error}", file=sys.stderr)
        return 1
    if body.get("result") != "success" or body.get("base_code") != "USD":
        print(f"ERROR: exchange-rates: {SOURCE} answered {body.get('result')} for base {body.get('base_code')}", file=sys.stderr)
        return 1

    # Step 2: Every named currency, inverted to dollars per unit; one the source does not quote fails the run.
    rates = []
    for currency in currencies:
        unitsPerDollar = body.get("rates", {}).get(currency)
        if not unitsPerDollar or unitsPerDollar <= 0:
            print(f"ERROR: exchange-rates: {SOURCE} has no rate for {currency}", file=sys.stderr)
            return 1
        rates.append({"Currency": currency, "UsdRate": 1.0 / unitsPerDollar})

    # Step 3: Written whole beside its destination and renamed into place, with the source's update time.
    updated = email.utils.parsedate_to_datetime(body["time_last_update_utc"]).astimezone(datetime.timezone.utc)
    document = {"Source": SOURCE, "UpdatedUnixSeconds": int(updated.timestamp()), "Rates": rates}
    temporaryPath = outputPath + ".tmp"
    with open(temporaryPath, "w") as output:
        json.dump(document, output, indent=1)
        output.write("\n")
    os.replace(temporaryPath, outputPath)
    print(f"exchange-rates: {', '.join(f'{r['Currency']} {r['UsdRate']:.6g}' for r in rates)} dollars per unit, as of {updated:%Y-%m-%d %H:%M} UTC")
    return 0


if __name__ == "__main__":
    sys.exit(main())
