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
# One token and every lead-month future, a thousand a page (reference_data_client.py), written with CME's attribute names
# kept so a change on their side changes only this script. The credentials live outside the
# repository, one pair per environment, in a mode-600 file; nothing of them is ever written here or
# into the output.
#
# Usage: reference-data.py <NewRelease|Production> <FrontMonths.json> [credentials=/mnt/S/CME/Config/ReferenceDataApi.json]

import sys
import urllib.error

from reference_data_client import DefaultCredentialsPath, DescribeRefusal, FrontMonthsDocument, ReadCredentials, ReadFrontMonthFutures, RequestToken, WriteJson


def main():
    if len(sys.argv) < 3:
        print("usage: reference-data.py <NewRelease|Production> <FrontMonths.json> [credentials]", file=sys.stderr)
        return 2
    environment, outputPath = sys.argv[1], sys.argv[2]
    credentialsPath = sys.argv[3] if len(sys.argv) > 3 else DefaultCredentialsPath

    # Step 1: The environment's credentials; an environment without an API id is skipped, not failed, so the weekly staging runs on without it.
    credentials = ReadCredentials(environment, credentialsPath)
    if not credentials.get("ApiId"):
        print(f"reference-data: no API id for {environment} in {credentialsPath}; front months not fetched")
        return 0

    # Step 2: The token, then the front-month futures; a refusal names the status and CME's reason without the request's authorization.
    try:
        token = RequestToken(credentials)
        instruments = ReadFrontMonthFutures(credentials, token)
    except urllib.error.HTTPError as error:
        print(f"ERROR: reference-data: {DescribeRefusal(error)}", file=sys.stderr)
        return 1
    if len(instruments) < 1000:
        print(f"ERROR: reference-data: only {len(instruments)} front-month futures returned; CME lists thousands", file=sys.stderr)
        return 1

    # Step 3: The file, CME's attribute names kept, written whole and renamed into place so a reader never sees a partial file.
    document = FrontMonthsDocument(environment, instruments)
    WriteJson(outputPath, document)
    print(f"reference-data: {len(document['FrontMonths'])} front-month futures for business date {document['ExchBusinessDate']} -> {outputPath}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
