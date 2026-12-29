#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.

"""Serves the directories under a root as S3 buckets, read-only.

Usage: s3_server.py <root>. Prints the port it listens on.
"""

import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape


class S3Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    root: Path

    def log_message(self, *args):
        pass

    def reply(self, status, body=b"", headers=None):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def list_objects(self, bucket, prefix, delimiter):
        contents, prefixes = [], set()
        for path in sorted(p for p in bucket.rglob("*") if p.is_file()):
            key = path.relative_to(bucket).as_posix()
            if not key.startswith(prefix):
                continue
            if delimiter and delimiter in key[len(prefix) :]:
                name = key[len(prefix) :].split(delimiter)[0]
                prefixes.add(prefix + name + delimiter)
                continue
            contents.append(
                f"<Contents><Key>{escape(key)}</Key><Size>{path.stat().st_size}</Size>"
                "<LastModified>2026-01-01T00:00:00.000Z</LastModified>"
                "<ETag>e</ETag></Contents>"
            )
        for name in sorted(prefixes):
            contents.append(
                f"<CommonPrefixes><Prefix>{escape(name)}</Prefix></CommonPrefixes>"
            )
        body = f"<ListBucketResult>{''.join(contents)}</ListBucketResult>"
        self.reply(200, body.encode(), {"Content-Type": "application/xml"})

    def do_GET(self):
        url = urlsplit(self.path)
        path = self.root / unquote(url.path).strip("/")
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        if "list-type" in query:
            self.list_objects(path, query.get("prefix", ""), query.get("delimiter"))
            return
        if not path.is_file():
            self.reply(404)
            return
        data = path.read_bytes()
        headers = {"ETag": '"e"', "Last-Modified": "Thu, 01 Jan 2026 00:00:00 GMT"}
        if "Range" not in self.headers:
            self.reply(200, data, headers)
            return
        first, last = self.headers["Range"].removeprefix("bytes=").split("-")
        start = int(first) if first else max(len(data) - int(last), 0)
        end = min(int(last) + 1, len(data)) if first and last else len(data)
        headers["Content-Range"] = f"bytes {start}-{end - 1}/{len(data)}"
        self.reply(206, data[start:end], headers)

    do_HEAD = do_GET


if __name__ == "__main__":
    S3Handler.root = Path(sys.argv[1])
    server = ThreadingHTTPServer(("127.0.0.1", 0), S3Handler)
    print(server.server_port, flush=True)
    server.serve_forever()
