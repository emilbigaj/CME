# CME's Reference Data API, as the staging scripts read it: one OAuth client-credentials token per environment, then pages of
# products or instruments a thousand at a time. The credentials live outside the repository, one pair per environment, in a
# mode-600 file; nothing of them, nor the token, is ever printed or written. Shared by reference-data.py (the front months),
# products.py (the week's product summary) and reference-history.py (the daily contract dates, tick tables and front-month
# history), so the token request, the paging, the front-month document and the file writing live in one place.

import base64
import collections
import datetime
import json
import os
import urllib.error
import urllib.parse
import urllib.request

DefaultCredentialsPath = "/mnt/S/CME/Config/ReferenceDataApi.json"


def ReadCredentials(environment, credentialsPath=DefaultCredentialsPath):
    """The environment's API id, password and addresses; empty when the file names none, so a caller can skip rather than fail."""
    return json.load(open(credentialsPath)).get(environment, {})


def RequestToken(credentials):
    """One access token for the environment: CME's token endpoint takes the API id and password as Basic authentication and grants client credentials."""
    basic = base64.b64encode(f"{credentials['ApiId']}:{credentials['Password']}".encode()).decode()
    request = urllib.request.Request(credentials["TokenUrl"], data=b"grant_type=client_credentials", method="POST",
                                     headers={"Content-Type": "application/x-www-form-urlencoded", "Authorization": "Basic " + basic, "Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.load(response)["access_token"]


def ReadPages(credentials, token, path, parameters, embeddedName):
    """Every row of one listing, page by page until the API names no next page."""
    return list(IteratePages(credentials, token, path, parameters, embeddedName))


def IteratePages(credentials, token, path, parameters, embeddedName):
    """The rows of one listing as they arrive, a page at a time, so a listing of hundreds of thousands is never held whole."""
    page = 0
    refreshed = False
    while True:
        query = urllib.parse.urlencode({**parameters, "size": 1000, "page": page})
        request = urllib.request.Request(credentials["BaseUrl"] + path + "?" + query, headers={"Authorization": "Bearer " + token, "Accept": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=300) as response:
                body = json.load(response)
        except urllib.error.HTTPError as error:
            if error.code != 401 or refreshed:
                raise
            token = RequestToken(credentials)   # a long listing outlives its token: take a fresh one, once, and ask for the page again
            refreshed = True
            continue
        refreshed = False
        yield from body.get("_embedded", {}).get(embeddedName, [])
        if not body.get("_links", {}).get("next"):
            return
        page += 1


def ReadFrontMonthFutures(credentials, token):
    """Every future CME flags as its product's lead month."""
    return ReadPages(credentials, token, "/instruments", {"leadMonthInd": "Y", "instrumentType": "FUT"}, "instruments")


def FrontMonthsDocument(environment, instruments):
    """The front-month file's content: CME's attribute names kept, ordered by Globex security id (our secdefs' tag 48), the few without one left out, a null written as empty text."""
    frontMonths = sorted(
        ({"GlobexSecurityId": int(i["globexSecurityId"]), "GlobexSymbol": i.get("globexSymbol") or "", "GlobexGroupCode": i.get("globexGroupCode") or "", "ExchangeGlobex": i.get("exchangeGlobex") or "", "LastTradeDate": i.get("lastTradeDate") or ""}
         for i in instruments if i.get("globexSecurityId")),
        key=lambda row: row["GlobexSecurityId"])
    return {"Environment": environment, "FetchedAt": UtcNowText(), "ExchBusinessDate": BusinessDateOf(instruments), "FrontMonths": frontMonths}


def BusinessDateOf(instruments):
    """CME's business date the rows were served for: the one most of them carry (it turns over at 16:00 Chicago)."""
    businessDates = collections.Counter(i.get("exchBusinessDate") for i in instruments if i.get("exchBusinessDate"))
    return businessDates.most_common(1)[0][0] if businessDates else None


def UtcNowText():
    """Now, as the files stamp their fetch time."""
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def WriteJson(path, document):
    """A whole JSON document, written beside its destination and renamed into place so a reader never sees a partial file."""
    temporaryPath = path + ".tmp"
    with open(temporaryPath, "w") as output:
        json.dump(document, output, indent=1)
        output.write("\n")
    os.replace(temporaryPath, path)


def WriteRows(path, header, rows):
    """A header and one row per line, so the file reads and greps as a table; written beside its destination and renamed into place."""
    temporaryPath = path + ".tmp"
    with open(temporaryPath, "w") as output:
        output.write("{\n" + "".join(f" {json.dumps(key)}: {json.dumps(value)},\n" for key, value in header.items()) + ' "Rows": [\n')
        output.write(",\n".join("  " + json.dumps(row) for row in rows) + "\n ]\n}\n")
    os.replace(temporaryPath, path)


def DescribeRefusal(error):
    """A refused request as one line: the status, the path and CME's reason, never the request's authorization."""
    return f"{error.code} from {error.url.split('?')[0]}: {error.read()[:300].decode(errors='replace')}"
