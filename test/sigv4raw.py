#!/usr/bin/env python3
"""Minimal SigV4 client for the s3-e2e suite (issue #65): sends a key
VERBATIM as the URL path suffix — no client-side re-encoding — so the
suite can drive RAW %2F-on-the-wire requests that conservative SDKs
(awscli double-escapes the %) can never produce.

sigv4raw.py --endpoint http://127.0.0.1:7391 --bucket B --key 'enc%2Ff'
            --method PUT --file data.bin --access AK --secret SK
"""
import argparse
import hashlib
import hmac
import http.client
import json
import sys
from datetime import datetime, timezone
from urllib.parse import urlsplit

REGION = "us-east-1"
SERVICE = "s3"


def sign(method, host, raw_path, payload, access, secret, extra_headers=None):
    now = datetime.now(timezone.utc)
    amzdate = now.strftime("%Y%m%dT%H%M%SZ")
    datestamp = now.strftime("%Y%m%d")
    scope = f"{datestamp}/{REGION}/{SERVICE}/aws4_request"
    ph = hashlib.sha256(payload).hexdigest()
    signed = "host;x-amz-content-sha256;x-amz-date"
    headers = {
        "host": host,
        "x-amz-content-sha256": ph,
        "x-amz-date": amzdate,
    }
    headers.update(extra_headers or {})
    canon_headers = "".join(f"{k}:{headers[k]}\n" for k in sorted(headers))
    canonical = "\n".join([
        method, raw_path, "", canon_headers, signed, ph,
    ])
    to_sign = "\n".join([
        "AWS4-HMAC-SHA256", amzdate, scope, hashlib.sha256(canonical.encode()).hexdigest(),
    ])

    def _h(key, msg):
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    k = _h(("AWS4" + secret).encode(), datestamp)
    k = _h(k, REGION)
    k = _h(k, SERVICE)
    k = _h(k, "aws4_request")
    sig = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    headers["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access}/{scope}, "
        f"SignedHeaders={signed}, Signature={sig}"
    )
    return headers


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--endpoint", required=True)
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--key", required=True, help="VERBATIM path suffix after the bucket")
    ap.add_argument("--method", default="PUT")
    ap.add_argument("--file")
    ap.add_argument("--access", required=True)
    ap.add_argument("--secret", required=True)
    a = ap.parse_args()
    payload = b""
    if a.file:
        with open(a.file, "rb") as f:
            payload = f.read()
    u = urlsplit(a.endpoint)
    host = u.netloc
    raw_path = f"/{a.bucket}/{a.key}"
    headers = sign(a.method, host, raw_path, payload, a.access, a.secret)
    conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=20)
    conn.request(a.method, raw_path, body=payload, headers=headers)
    resp = conn.getresponse()
    body_out = resp.read()
    reply = {"status": resp.status, "body": body_out[:2000].decode("utf-8", "replace")}
    print(json.dumps(reply))
    sys.exit(0 if 200 <= resp.status < 300 else 1)


if __name__ == "__main__":
    main()
