#!/usr/bin/env python3
# The daily record of what CME's Reference Data API knows only while a contract is listed, kept one file per CME business
# date so history builders (the Databento catalog) can read every day back and a value CME moves later shows as a change. An
# expired contract leaves the API, so a day not recorded is lost for good.
#
#   ContractDates/<date>.json : every listed future, one row each: its Globex security id and symbol (the security definitions'
#                     tags 48 and 55), product, contract period, CME's dates (first trade, first intention, first notice, first
#                     and last delivery, last trade, final settlement) and its product's settlement method. The API serves plain
#                     dates, except globexFirstTradeDate and globexLastTradeDate which carry Chicago time of day (checked here
#                     against the security definitions' tag 1145, which is UTC).
#   OptionDates/<date>.json.gz : every listed option, the same way. Hundreds of thousands of strikes share a few thousand
#                     series' expiry dates and tick table, so those are written once per series (Series, with its TickTableId)
#                     and each option names its series by index beside its own first trade dates, which differ as strikes are
#                     added (Options: security id, symbol, series, firstTradeDate, globexFirstTradeDate).
#   TickTables/<date>.json : one row per price band of each variable tick table (the security definitions' tag 6350) the
#                     listed options carry, keyed by TickTableId. A table number is not one table: CME scales it to the product's
#                     price units (table 13 steps 1.0 on BTC options, 0.01 on W1E), and a product's expiring weeklies can carry a
#                     finer low tick than its other series (E1A: 0.001 against 0.05), so a table is per product and series. A
#                     band runs from BandLow to BandHigh (null: unbounded) in TickSize steps, in display units; every boundary
#                     is checked to lie on both neighbouring tick grids, so whether CME counts a boundary price in the lower or
#                     the upper band changes no valid price. CME's own fields ride along on every band.
#   FrontMonthsHistory/FrontMonths-<date>.json : the front-month designations, the same document the server reads.
#
# Rows one per line, CME's field names kept; every file written whole and renamed into place. A refusal, or an answer too
# short to be CME's whole listing, fails the run and writes nothing for the day.
#
# Usage: reference-history.py <NewRelease|Production> <secdef.dat> <ConfigRoot> [credentials]

import collections
import datetime
import gzip
import json
import os
import sys
import urllib.error
import zoneinfo

from reference_data_client import BusinessDateOf, DefaultCredentialsPath, DescribeRefusal, FrontMonthsDocument, IteratePages, ReadCredentials, ReadFrontMonthFutures, ReadPages, RequestToken, UtcNowText, WriteJson, WriteRows

DateFields = ["firstTradeDate", "firstIntDate", "firstNoticeDate", "firstDeliveryDate", "lastTradeDate", "finalSettlementDate", "lastDeliveryDate", "globexFirstTradeDate", "globexLastTradeDate"]
FirstTradeFields = ["firstTradeDate", "globexFirstTradeDate"]   # per option: a strike added later trades first later
SeriesDateFields = [field for field in DateFields if field not in FirstTradeFields]
TickTableFields = ["variableTickTable", "vttPriceThreshold", "vttLowThreshold", "vttLowTick", "vttMidLowThreshold", "vttMidLowTick", "vttMidHighThreshold", "vttMidHighTick", "vttHighThreshold", "vttHighTick"]
OptionTypes = ["OOF", "OOC"]   # options on futures and options on combinations; the API lists no other
Chicago = zoneinfo.ZoneInfo("America/Chicago")


def ReadSecDef(secdefPath):
    """Per security id, the tags the checks need: type, legs (tag 555) and last trade time (tag 1145)."""
    definitions = {}
    for line in open(secdefPath, errors="replace"):
        tags = dict(field.split("=", 1) for field in line.rstrip("\n").split("\x01") if "=" in field)
        if "48" in tags:
            definitions[tags["48"]] = {"Type": tags.get("167"), "Legs": tags.get("555"), "LastTradeTime": tags.get("1145")}
    return definitions


def ContractPeriodText(contractMonth):
    """CME's contract month as a date text: 202701 is 2027-01, a daily 20270110 is 2027-01-10, anything else (a weekly 202701W1) as CME wrote it."""
    if contractMonth and contractMonth.isdigit() and len(contractMonth) == 6:
        return f"{contractMonth[:4]}-{contractMonth[4:]}"
    if contractMonth and contractMonth.isdigit() and len(contractMonth) == 8:
        return f"{contractMonth[:4]}-{contractMonth[4:6]}-{contractMonth[6:]}"
    return contractMonth or ""


def ChicagoAgreesWithSecDef(globexLastTradeDate, lastTradeTime):
    """Whether the API's Globex last trade time, read as Chicago time, is the security definition's UTC last trade time to the second."""
    local = datetime.datetime.strptime(globexLastTradeDate, "%Y%m%d%H%M%S").replace(tzinfo=Chicago)
    return local.astimezone(datetime.timezone.utc).strftime("%Y%m%d%H%M%S") == lastTradeTime[:14]


def OnGrid(price, tick):
    """Whether a price is a whole number of ticks from zero."""
    return abs(price / tick - round(price / tick)) < 1e-6


def Identity(instrument, productsByGuid):
    """The keys every row starts with: exchange, product code, Globex security id and symbol, contract period."""
    product = productsByGuid.get(instrument.get("productGuidInt"), {})
    return {
        "Exchange": instrument.get("exchangeGlobex") or "",
        "ProductCode": product.get("globexProductCode") or "",
        "GlobexSecurityId": int(instrument["globexSecurityId"]),
        "GlobexSymbol": instrument.get("globexSymbol") or "",
        "ContractPeriod": ContractPeriodText(instrument.get("contractMonth")),
    }


def Bands(table):
    """A variable tick table as price bands (low, high, tick) in display units, adjacent bands of the same tick merged; empty when CME gives no tick."""
    # Step 1: Two levels (one threshold) or up to four (each level's threshold is its band's top).
    if table["vttPriceThreshold"] is not None:
        levels = [(table["vttPriceThreshold"], table["vttLowTick"]), (None, table["vttHighTick"])]
    else:
        levels = [(table[f"vtt{name}Threshold"], table[f"vtt{name}Tick"]) for name in ("Low", "MidLow", "MidHigh", "High")]

    # Step 2: Each level from the previous top to its own, merged into the band below when the tick does not change.
    bands = []
    low = None
    for high, tick in levels:
        if not tick:
            continue
        if bands and bands[-1][2] == tick:
            bands[-1] = (bands[-1][0], high, tick)
        else:
            bands.append((low, high, tick))
        low = high
    return bands


def TickTableRows(tickTables):
    """One row per band of each tick table the options carry, keyed by its TickTableId, with CME's fields and the instrument count beside it."""
    tablesPerProduct = collections.Counter((exchange, productCode) for exchange, productCode, _ in tickTables)
    rows = []
    for (exchange, productCode, table), (tickTableId, instruments) in sorted(tickTables.items(), key=lambda item: item[1][0]):
        fields = dict(zip(TickTableFields, table))
        bands = Bands(fields)
        boundariesOnGrid = all(OnGrid(bands[index][1], bands[index][2]) and OnGrid(bands[index][1], bands[index + 1][2]) for index in range(len(bands) - 1))
        status = "NoTicks" if not bands else "ThresholdOffGrid" if not boundariesOnGrid else "Ok"
        tickRule = fields["variableTickTable"] or ""
        for band, (low, high, tick) in enumerate(bands or [(None, None, None)], start=1):
            rows.append({"TickTableId": tickTableId, "Exchange": exchange, "ProductCode": productCode, "TickRule": int(tickRule) if tickRule.isdigit() else tickRule,
                         "Band": band, "BandLow": low, "BandHigh": high, "TickSize": tick, "Instruments": instruments, "TablesInProduct": tablesPerProduct[(exchange, productCode)], "Status": status, **fields})
    return rows


def ReadOptions(credentials, token, productsByGuid):
    """Every listed option, streamed: the series (exchange, product, contract period, expiry dates, tick table, settlement method) each belongs to, and every tick table with its id and instrument count."""
    seriesIndex = {}
    series = []
    options = []
    tickTables = {}   # (exchange, product code, CME's table fields) -> [TickTableId, instruments]
    for optionType in OptionTypes:
        for instrument in IteratePages(credentials, token, "/instruments", {"instrumentType": optionType}, "instruments"):
            if not instrument.get("globexSecurityId"):
                continue
            # Step 1: The option's tick table, numbered in the order first met.
            identity = Identity(instrument, productsByGuid)
            tickTableId = None
            if instrument.get("variableTickTable"):
                tableKey = (identity["Exchange"], identity["ProductCode"], tuple(instrument.get(field) for field in TickTableFields))
                tickTable = tickTables.setdefault(tableKey, [len(tickTables) + 1, 0])
                tickTable[1] += 1
                tickTableId = tickTable[0]

            # Step 2: Its series, then the option itself with its own first trade dates.
            key = (optionType, identity["Exchange"], identity["ProductCode"], identity["ContractPeriod"], tickTableId) + tuple(instrument.get(field) for field in SeriesDateFields)
            if key not in seriesIndex:
                seriesIndex[key] = len(series)
                series.append({"InstrumentType": optionType, "Exchange": identity["Exchange"], "ProductCode": identity["ProductCode"], "ContractPeriod": identity["ContractPeriod"],
                               **{field: instrument.get(field) for field in SeriesDateFields}, "TickTableId": tickTableId,
                               "settleMethod": productsByGuid.get(instrument.get("productGuidInt"), {}).get("settleMethod"), "Options": 0})
            series[seriesIndex[key]]["Options"] += 1
            options.append([identity["GlobexSecurityId"], identity["GlobexSymbol"], seriesIndex[key]] + [instrument.get(field) for field in FirstTradeFields])
    return series, sorted(options), tickTables


def WriteOptionDates(path, header, series, options):
    """The option dates file, compressed: the header, the series one per line, then each option as [security id, symbol, series, firstTradeDate, globexFirstTradeDate]; written beside its destination and renamed into place."""
    temporaryPath = path + ".tmp"
    with gzip.open(temporaryPath, "wt") as output:
        output.write("{\n" + "".join(f" {json.dumps(key)}: {json.dumps(value)},\n" for key, value in header.items()))
        output.write(' "Series": [\n' + ",\n".join("  " + json.dumps(row) for row in series) + "\n ],\n")
        output.write(' "Options": [\n' + ",\n".join("  " + json.dumps(row) for row in options) + "\n ]\n}\n")
    os.replace(temporaryPath, path)


def main():
    if len(sys.argv) < 4:
        print("usage: reference-history.py <NewRelease|Production> <secdef.dat> <ConfigRoot> [credentials]", file=sys.stderr)
        return 2
    environment, secdefPath, configRoot = sys.argv[1:4]
    credentialsPath = sys.argv[4] if len(sys.argv) > 4 else DefaultCredentialsPath

    # Step 1: The environment's credentials; an environment without an API id is skipped, not failed, as the front months are.
    credentials = ReadCredentials(environment, credentialsPath)
    if not credentials.get("ApiId"):
        print(f"reference-history: no API id for {environment} in {credentialsPath}; nothing recorded")
        return 0
    definitions = ReadSecDef(secdefPath)

    # Step 2: Every futures and options product, every listed future and option, and the front months; any refusal or short answer writes nothing.
    try:
        token = RequestToken(credentials)
        productsByGuid = {product["productGuidInt"]: product for securityType in ["FUT"] + OptionTypes for product in ReadPages(credentials, token, "/products", {"securityType": securityType}, "products")}
        futures = ReadPages(credentials, token, "/instruments", {"instrumentType": "FUT"}, "instruments")
        frontMonths = ReadFrontMonthFutures(credentials, token)
        series, options, tickTables = ReadOptions(credentials, token, productsByGuid)
    except urllib.error.HTTPError as error:
        print(f"ERROR: reference-history: {DescribeRefusal(error)}", file=sys.stderr)
        return 1
    if len(productsByGuid) < 1000 or len(futures) < 10000 or len(frontMonths) < 1000 or len(options) < 100000:
        print(f"ERROR: reference-history: short answer ({len(productsByGuid)} products, {len(futures)} futures, {len(options)} options, {len(frontMonths)} front months); CME lists far more", file=sys.stderr)
        return 1

    # Step 3: The futures' rows, and the business date the API served them for, which names every file.
    businessDate = BusinessDateOf(futures)
    contractDates = sorted(({**Identity(instrument, productsByGuid), **{field: instrument.get(field) for field in DateFields}, "settleMethod": productsByGuid.get(instrument.get("productGuidInt"), {}).get("settleMethod")}
                            for instrument in futures if instrument.get("globexSecurityId")), key=lambda row: row["GlobexSecurityId"])
    tickTableRows = TickTableRows(tickTables)

    # Step 4: The checks: the Chicago reading of the Globex times against the security definitions' UTC last trade time, and how much of the secdef the API listed.
    checked = [ChicagoAgreesWithSecDef(row["globexLastTradeDate"], definitions[str(row["GlobexSecurityId"])]["LastTradeTime"])
               for row in contractDates if row["globexLastTradeDate"] and definitions.get(str(row["GlobexSecurityId"]), {}).get("LastTradeTime")]
    outrightFutures = {securityId for securityId, definition in definitions.items() if definition["Type"] == "FUT" and not definition["Legs"]}
    listedFutures = sum(1 for row in contractDates if str(row["GlobexSecurityId"]) in outrightFutures)
    statuses = collections.Counter(row["Status"] for row in tickTableRows if row["Band"] == 1)
    tickTableProducts = len({(row["Exchange"], row["ProductCode"]) for row in tickTableRows})

    # Step 5: The four files, each in its own folder under the environment's Config root.
    for folder in ("ContractDates", "OptionDates", "TickTables", "FrontMonthsHistory"):
        os.makedirs(os.path.join(configRoot, folder), exist_ok=True)
    common = {"Environment": environment, "FetchedAt": UtcNowText(), "ExchBusinessDate": businessDate}
    timeNote = {"DateFields": "plain dates as CME serves them, except globexFirstTradeDate and globexLastTradeDate: yyyymmddhhmmss, America/Chicago",
                "GlobexLastTradeChicagoMatchesSecDef": f"{sum(checked)} of {len(checked)}"}
    WriteRows(os.path.join(configRoot, "ContractDates", f"{businessDate}.json"),
              {**common, "SecDef": os.path.abspath(secdefPath), "Futures": len(contractDates), "SecDefOutrightFutures": len(outrightFutures), "SecDefOutrightFuturesListed": listedFutures, **timeNote}, contractDates)
    WriteOptionDates(os.path.join(configRoot, "OptionDates", f"{businessDate}.json.gz"), {**common, "Series": len(series), "Options": len(options), "OptionColumns": ["GlobexSecurityId", "GlobexSymbol", "Series"] + FirstTradeFields, **timeNote}, series, options)
    WriteRows(os.path.join(configRoot, "TickTables", f"{businessDate}.json"),
              {**common, "Bands": "BandLow to BandHigh (null: unbounded) in TickSize steps, display units; a boundary lies on both neighbouring grids where Status is Ok, so it is a valid price in either band",
               "TickTables": sum(statuses.values()), "Products": tickTableProducts, "Statuses": dict(statuses)}, tickTableRows)
    WriteJson(os.path.join(configRoot, "FrontMonthsHistory", f"FrontMonths-{businessDate}.json"), FrontMonthsDocument(environment, frontMonths))
    print(f"reference-history: business date {businessDate}: {len(contractDates)} futures ({listedFutures} of the secdef's {len(outrightFutures)} outrights; Chicago last trade time matches the secdef on {sum(checked)} of {len(checked)}),"
          f" {len(options)} options in {len(series)} series, {sum(statuses.values())} tick tables over {tickTableProducts} products ({', '.join(f'{count} {status}' for status, count in statuses.items())}), {len(frontMonths)} front months -> {configRoot}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
