#!/usr/bin/env python3
# The week's product summary: one row per futures product listed in the week's security definitions, joined with CME's
# Reference Data API, and each product's point value settled from CME's own sources.
#
# A row carries what identifies the product (code, product group, exchange, CME's description and sector), where it trades
# (market segment, channel, and our core group when we serve that channel), what it is worth (currency, contract size, the
# conventional tick, point value and tick value) and how CME quotes it. The point value is what a price move of 1.0 in the
# price our server publishes is worth in the contract's currency (ES 50, ZC 50 a cent, ZN 1000 a point, MZC 5): the value the
# HFT library's InstrumentHeader.PointValue holds.
#
# No CME field states it on its own. The security definition's tick amount (tag 1146) is a placeholder for every grain and
# Treasury; its contract size (tag 1147) is in the wrong unit for cent-quoted and percent-of-par products; the API's clearing
# tick times its price multiplier is finer than the Globex tick on a few equity sector and cross-currency futures. So three
# values are read per product and one is taken only when two independent sources agree:
#   1. the API's clearing tick x price multiplier agrees with the tick amount or with the contract size;
#   2. the tick amount and the contract size agree with each other (the API's clearing tick is finer);
#   3. CME's quotation reads "U.S. cents per" or "par on the basis of 100 points" and the API's value is the contract size / 100;
#   4. a trade-at-settlement product (its tick amount is a placeholder) takes the API's value when a settled product of the same
#      exchange, contract size and unit agrees: quoted in that product's units (ZCT as ZC: same tick and display factor, same point
#      value), or in its ticks (BZT in Brent cents: the API's 10 is BZ's 1000 times its 0.01 tick, and BZ's published tick names the
#      TAS range). The agreeing products are listed in AgreeingProducts.
# Anything else is written with point value 0 and rule Unresolved: refused, never guessed. The API's published tick sentence
# ("1/4 of one cent (0.0025) per bushel = $12.50", with its lines for spreads, near months and the like) is kept beside it, and a
# tick value that matches none of its amounts is named in Warning.
#
# Usage: products.py <NewRelease|Production> <secdef.dat> <MarketSegmentAllocations.json> <Products.json> [credentials]

import collections
import html
import json
import os
import re
import sys
import urllib.error

from reference_data_client import DefaultCredentialsPath, DescribeRefusal, ReadCredentials, ReadFrontMonthFutures, ReadPages, RequestToken, UtcNowText, WriteRows

PublishedAmount = re.compile(r"=\s*(?:\$|USD\s*)?\s*([0-9][0-9,]*(?:\.[0-9]+)?)")


def ReadOutrights(secdefPath):
    """Every outright future of the security definitions as its tag pairs in order, grouped by exchange and product code."""
    products = collections.defaultdict(list)
    for line in open(secdefPath, errors="replace"):
        pairs = [field.split("=", 1) for field in line.rstrip("\n").split("\x01") if "=" in field]
        tags = dict(pairs)
        if tags.get("167") == "FUT" and "1147" in tags:
            products[(tags["207"], tags["6937"])].append((tags, pairs))
    return products


def MarketDepth(pairs):
    """The outright book depth CME publishes for the instrument: the tag 264 that follows market data feed type GBX."""
    for index, (tag, value) in enumerate(pairs):
        if tag == "1022" and value == "GBX" and index + 1 < len(pairs) and pairs[index + 1][0] == "264":
            return int(pairs[index + 1][1])
    return 0


def PlainText(text):
    """CME's marked-up text as one plain line: line breaks become separators, tags and entities go."""
    text = re.sub(r"<br\s*/?>", " | ", text or "")
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", text))).strip(" |")


def Equal(left, right):
    """Two point values agree to nine significant digits; a missing one agrees with nothing."""
    return left is not None and right is not None and abs(left - right) <= 1e-9 * max(1.0, abs(right))


def SettlePointValue(apiPointValue, secdefPointValue, contractSize, quotation):
    """The point value two of CME's sources agree on, and the rule that settled it; 0 and Unresolved when none does."""
    if apiPointValue is not None and (Equal(apiPointValue, secdefPointValue) or Equal(apiPointValue, contractSize)):
        return apiPointValue, "ReferenceDataAndSecDef"
    if Equal(secdefPointValue, contractSize):
        return contractSize, "SecDefTickAmountAndContractSize"
    lowered = quotation.lower()
    if apiPointValue is not None and Equal(apiPointValue, contractSize / 100):
        if lowered.startswith("u.s. cents per"):
            return apiPointValue, "CentsQuotation"
        if "par on the basis of 100 points" in lowered:
            return apiPointValue, "PercentOfParQuotation"
    return 0.0, "Unresolved"


def SettleTradeAtSettlement(rows):
    """Settle each unresolved trade-at-settlement product whose API point value a settled product of the same exchange, contract size and unit corroborates (rule 4)."""
    settled = [row for row in rows if row["PointValueRule"] != "Unresolved"]
    for row in rows:
        apiPointValue = row["ReferenceDataPointValue"]
        if row["PointValueRule"] != "Unresolved" or not row["IsTradeAtSettlement"] or apiPointValue is None:
            continue
        sameContract = [other for other in settled if other["Exchange"] == row["Exchange"] and Equal(other["ContractSize"], row["ContractSize"]) and other["UnitOfMeasure"] == row["UnitOfMeasure"]]
        sameUnits = [other["ProductCode"] for other in sameContract if Equal(other["TickSize"], row["TickSize"]) and Equal(other["DisplayFactor"], row["DisplayFactor"]) and Equal(other["PointValue"], apiPointValue)]
        inTicks = [other["ProductCode"] for other in sameContract if Equal(other["PointValue"] * other["TickSize"], apiPointValue) and "TAS" in other["PublishedTick"]]
        agreeing, rule = (sameUnits, "TasInSettledProductUnits") if sameUnits else (inTicks, "TasInSettledProductTicks") if inTicks else ([], "")
        if agreeing:
            row["PointValue"] = round(apiPointValue, 9)
            row["TickValue"] = round(apiPointValue * row["TickSize"], 9)
            row["PointValueRule"] = rule
            row["AgreeingProducts"] = sorted(agreeing)


def main():
    if len(sys.argv) < 5:
        print("usage: products.py <NewRelease|Production> <secdef.dat> <MarketSegmentAllocations.json> <Products.json> [credentials]", file=sys.stderr)
        return 2
    environment, secdefPath, allocationsPath, outputPath = sys.argv[1:5]
    credentialsPath = sys.argv[5] if len(sys.argv) > 5 else DefaultCredentialsPath

    # Step 1: The environment's credentials; an environment without an API id is skipped, not failed, as the front months are.
    credentials = ReadCredentials(environment, credentialsPath)
    if not credentials.get("ApiId"):
        print(f"products: no API id for {environment} in {credentialsPath}; product summary not written")
        return 0

    # Step 2: The week's outright futures by product, and the core group serving each channel we trade.
    outrights = ReadOutrights(secdefPath)
    coreGroupByChannel = {channelId: segment["Name"] for segment in json.load(open(allocationsPath))["MarketSegments"] for channelId in (channel["ChannelId"] for channel in segment["Channels"])}

    # Step 3: Every futures product record and every lead-month future; a product with no lead month is read through one of its own contracts.
    try:
        token = RequestToken(credentials)
        productsByGuid = {product["productGuidInt"]: product for product in ReadPages(credentials, token, "/products", {"securityType": "FUT"}, "products")}
        instrumentsBySecurityId = {str(instrument.get("globexSecurityId")): instrument for instrument in ReadFrontMonthFutures(credentials, token)}
        for definitions in outrights.values():
            if not any(tags["48"] in instrumentsBySecurityId for tags, _ in definitions):
                earliest = min(definitions, key=lambda definition: definition[0].get("200", ""))[0]
                for instrument in ReadPages(credentials, token, "/instruments", {"globexSymbol": earliest["55"]}, "instruments")[:1]:
                    instrumentsBySecurityId[earliest["48"]] = instrument
    except urllib.error.HTTPError as error:
        print(f"ERROR: products: {DescribeRefusal(error)}", file=sys.stderr)
        return 1
    if len(productsByGuid) < 1000:
        print(f"ERROR: products: only {len(productsByGuid)} futures products returned; CME lists thousands", file=sys.stderr)
        return 1

    # Step 4: One row per product: the security definition of its front month (else its earliest contract) and the API's records of both.
    rows = []
    for (exchange, productCode), definitions in outrights.items():
        frontMonth = next(((tags, pairs) for tags, pairs in definitions if tags["48"] in instrumentsBySecurityId and instrumentsBySecurityId[tags["48"]].get("leadMonthInd") == "Y"), None)
        tags, pairs = frontMonth or min(definitions, key=lambda definition: definition[0].get("200", ""))
        instrument = instrumentsBySecurityId.get(tags["48"], {})
        product = productsByGuid.get(instrument.get("productGuidInt"), {})

        tickSize = float(tags["969"]) * float(tags.get("9787", "1"))
        contractSize = float(tags["1147"])
        apiPointValue = instrument["tradeTick"] * product["priceMultiplier"] / tickSize if instrument.get("tradeTick") and product.get("priceMultiplier") else None
        secdefPointValue = float(tags["1146"]) / tickSize if "1146" in tags else None
        quotation = PlainText(product.get("priceQuotation"))
        pointValue, rule = SettlePointValue(apiPointValue, secdefPointValue, contractSize, quotation)

        tickText = PlainText(next((product[name] for name in ("minOutrightTick", "globexMinTick", "defaultMinTick") if product.get(name)), ""))
        publishedTickValues = [float(amount.replace(",", "")) for amount in PublishedAmount.findall(tickText)]
        warning = ""
        if publishedTickValues and pointValue and not any(Equal(publishedTickValue, pointValue * tickSize) for publishedTickValue in publishedTickValues):
            warning = f"tick value {pointValue * tickSize:g} is none of the published {', '.join(f'{value:g}' for value in publishedTickValues)}"

        channelId = int(tags.get("1180", "0"))
        isTradeAtSettlement = product.get("isTasProduct") == "Y" or "TAS" in (product.get("productName") or "").upper().split()
        rows.append({
            "ProductCode": productCode,
            "ProductGroup": tags.get("1151", ""),
            "Exchange": exchange,
            "Description": PlainText(product.get("productName")),
            "Sector": product.get("sector", ""),
            "SubSector": product.get("subSector", ""),
            "MarketSegmentId": int(tags.get("1300", "0")),
            "ChannelId": channelId,
            "CoreGroup": coreGroupByChannel.get(channelId, ""),
            "Currency": tags.get("15", ""),
            "PriceQuotation": quotation,
            "UnitOfMeasure": tags.get("996", ""),
            "ContractSize": contractSize,
            "TickSize": round(tickSize, 12),
            "DisplayFactor": float(tags.get("9787", "1")),
            "PointValue": round(pointValue, 9),
            "TickValue": round(pointValue * tickSize, 9),
            "PointValueRule": rule,
            "ReferenceDataPointValue": round(apiPointValue, 9) if apiPointValue is not None else None,
            "SecDefPointValue": round(secdefPointValue, 9) if secdefPointValue is not None else None,
            "PublishedTick": tickText,
            "Warning": warning,
            "FrontMonth": tags["55"] if frontMonth else "",
            "Outrights": len(definitions),
            "MatchAlgorithm": tags.get("1142", ""),
            "MarketDepth": MarketDepth(pairs),
            "MaxOrderQty": int(tags.get("1140", "0")),
            "SettleMethod": product.get("settleMethod", ""),
            "AgreeingProducts": [],
            "IsTradeAtSettlement": isTradeAtSettlement,
        })
    rows.sort(key=lambda row: (row["ProductGroup"], row["ProductCode"]))

    # Step 4b: A trade-at-settlement product's tick amount in the security definition is a placeholder, so its API value takes its second source from a settled product instead.
    SettleTradeAtSettlement(rows)

    # Step 5: The file, one product per line so it reads and greps as a table, written whole beside its destination and renamed into place.
    rules = collections.Counter(row["PointValueRule"] for row in rows)
    header = {
        "Environment": environment,
        "FetchedAt": UtcNowText(),
        "SecDef": os.path.abspath(secdefPath),
        "Products": len(rows),
        "PointValueRules": dict(sorted(rules.items())),
        "Warnings": sum(1 for row in rows if row["Warning"]),
    }
    WriteRows(outputPath, header, rows)
    print(f"products: {len(rows)} futures products, point value settled for {len(rows) - rules['Unresolved']}, unresolved {rules['Unresolved']}, warnings {header['Warnings']} -> {outputPath}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
