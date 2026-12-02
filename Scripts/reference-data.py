#!/usr/bin/env python3
# Takes CME's front-month designations (the Reference Data API's lead month) into the file the server reads.
#
# CME's Messaging Efficiency Program scores a modify or cancel in a back month, or on a spread, at a
# tenth of a lead-month one, and names the lead month nowhere on the market-data feed: "Front or
# back/deferred month listings are identified in the CME Reference Data API. All front month
# contracts will be identified with a Boolean flag of either Y or N" (Messaging Efficiency Program
# version 11.9, section 3). The flag is per product (NKD and MNK each have their own lead month
# inside security group NK), moves at the roll, and the API's business date turns over at 16:00
# Chicago, so a pull after that carries the designations of the session about to open.
#
# One OAuth client-credentials token from CME's token endpoint (Basic-authenticated with the API id
# and password), then every lead-month future, a thousand a page, written with CME's attribute names
# kept so a change on their side changes only this script. The credentials live outside the
# repository, one pair per environment, in a mode-600 file; nothing of them is ever written here or
# into the output.
#
# Usage: reference-data.py <NewRelease|Production> <FrontMonths.json> [credentials=/mnt/S/CME/Config/ReferenceDataApi.json]

import base64
import collections
import datetime
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request


def RequestToken(credentials):
    """One access token for the environment: CME's token endpoint takes the API id and password as Basic authentication and grants client credentials."""
    basic = base64.b64encode(f"{credentials['ApiId']}:{credentials['Password']}".encode()).decode()
    request = urllib.request.Request(credentials["TokenUrl"], data=b"grant_type=client_credentials", method="POST",
                                     headers={"Content-Type": "application/x-www-form-urlencoded", "Authorization": "Basic " + basic, "Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.load(response)["access_token"]


def ReadFrontMonthFutures(credentials, token):
    """Every future CME flags as its product's lead month, page by page until the API names no next page."""
    instruments = []
    page = 0
    while True:
        query = urllib.parse.urlencode({"leadMonthInd": "Y", "instrumentType": "FUT", "size": 1000, "page": page})
        request = urllib.request.Request(credentials["BaseUrl"] + "/instruments?" + query, headers={"Authorization": "Bearer " + token, "Accept": "application/json"})
        with urllib.request.urlopen(request, timeout=180) as response:
            body = json.load(response)
        instruments += body.get("_embedded", {}).get("instruments", [])
        if not body.get("_links", {}).get("next"):
            return instruments
        page += 1


def main():
    if len(sys.argv) < 3:
        print("usage: reference-data.py <NewRelease|Production> <FrontMonths.json> [credentials]", file=sys.stderr)
        return 2
    environment, outputPath = sys.argv[1], sys.argv[2]
    credentialsPath = sys.argv[3] if len(sys.argv) > 3 else "/mnt/S/CME/Config/ReferenceDataApi.json"

    # Step 1: The environment's credentials; an environment without an API id is skipped, not failed, so the weekly staging runs on without it.
    credentials = json.load(open(credentialsPath)).get(environment, {})
    if not credentials.get("ApiId"):
        print(f"reference-data: no API id for {environment} in {credentialsPath}; front months not fetched")
        return 0

    # Step 2: The token, then the front-month futures; a refusal names the status and CME's reason without the request's authorization.
    try:
        token = RequestToken(credentials)
        instruments = ReadFrontMonthFutures(credentials, token)
    except urllib.error.HTTPError as error:
        print(f"ERROR: reference-data: {error.code} from {error.url.split('?')[0]}: {error.read()[:300].decode(errors='replace')}", file=sys.stderr)
        return 1
    if len(instruments) < 1000:
        print(f"ERROR: reference-data: only {len(instruments)} front-month futures returned; CME lists thousands", file=sys.stderr)
        return 1

    # Step 3: The file: CME's attribute names kept, the instruments ordered by their Globex security id (the id our security definitions carry as tag 48), the few without one left out, and a field CME leaves null written as empty text.
    frontMonths = sorted(
        ({"GlobexSecurityId": int(i["globexSecurityId"]), "GlobexSymbol": i.get("globexSymbol") or "", "GlobexGroupCode": i.get("globexGroupCode") or "", "ExchangeGlobex": i.get("exchangeGlobex") or "", "LastTradeDate": i.get("lastTradeDate") or ""}
         for i in instruments if i.get("globexSecurityId")),
        key=lambda row: row["GlobexSecurityId"])
    businessDates = collections.Counter(i.get("exchBusinessDate") for i in instruments if i.get("exchBusinessDate"))
    document = {
        "Environment": environment,
        "FetchedAt": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "ExchBusinessDate": businessDates.most_common(1)[0][0] if businessDates else None,
        "FrontMonths": frontMonths,
    }

    # Step 4: Written whole beside its destination and renamed into place, so a reader never sees a partial file.
    temporaryPath = outputPath + ".tmp"
    with open(temporaryPath, "w") as output:
        json.dump(document, output, indent=1)
        output.write("\n")
    os.replace(temporaryPath, outputPath)
    print(f"reference-data: {len(frontMonths)} front-month futures for business date {document['ExchBusinessDate']} -> {outputPath}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
