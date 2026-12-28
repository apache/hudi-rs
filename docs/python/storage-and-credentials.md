<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Storage and credentials

The table URI's scheme picks the storage backend:

| Storage | URI |
|---|---|
| Local file system | a path (`/data/trips`, or `trips` in the current directory) or `file:///data/trips` |
| Amazon S3 and S3-compatible stores | `s3://bucket/path`, `s3a://bucket/path` |
| Google Cloud Storage | `gs://bucket/path` |
| Azure Blob Storage and ADLS Gen2 | `az://container/path`, `abfss://container@account.dfs.core.windows.net/path` |

Other schemes (`hdfs://`, `wasbs://`, `gcs://`) are not supported. I/O
goes through the Rust [`object_store`](https://docs.rs/object_store) crate, which also takes
the storage settings below.

```python
import tempfile

import pyarrow as pa
from hudi import HudiTable

base = tempfile.mkdtemp()
table = HudiTable.create(f"file://{base}/trips", record_key="uuid")
table.append(pa.table({"uuid": ["a"], "fare": [1.0]}))
print(table.base_url.startswith("file:///"), len(table.read()))
```

```text
True 1
```

## Credentials from the environment

Opening or creating a table reads every environment variable that starts with `AWS_`,
`AZURE_` or `GOOGLE_` as a storage option, lower-cased (`AWS_REGION` becomes `aws_region`).
An option passed in code wins over a variable only under the variable's lower-cased name, such
as `aws_endpoint_url` for `AWS_ENDPOINT_URL`. `object_store` also accepts other spellings of a
key (`aws_endpoint`, `AWS_ENDPOINT_URL`), and an option under another spelling leaves both
values set, so which one applies can change from one process to the next. The usual cloud
setup needs no code:

```shell
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_REGION=us-west-2
```

<!-- docs-test: skip needs cloud credentials -->
```python
from hudi import HudiTable

table = HudiTable("s3://example-bucket/trips")
```

A variable named `HOODIE_ENV_<key>` is also read, with `_DOT_` standing for `.` in the key.

## Storage options in code

Pass storage options to `HudiTable.create` as `storage_options`, or when opening a table, in
the `options` dict of `HudiTable(uri, options)` (keys starting with `hoodie.` are Hudi configs,
the rest storage options) or with `HudiTableBuilder`:

<!-- docs-test: skip needs cloud credentials -->
```python
from hudi import HudiTable, HudiTableBuilder

table = HudiTable.create(
    "s3://example-bucket/trips",
    record_key="uuid",
    storage_options={"aws_region": "us-west-2"},
)

table = HudiTable("s3://example-bucket/trips", {"aws_region": "us-west-2"})

table = (
    HudiTableBuilder.from_base_uri("s3://example-bucket/trips")
    .with_storage_options({"aws_region": "us-west-2"})
    .build()
)
```

Storage options are not stored with the table: pass them every time the table is opened.
`table.storage_options()` returns the options a handle uses, environment included.

```python
table = HudiTable.create(
    f"{base}/with_options", record_key="uuid", storage_options={"aws_region": "us-west-2"}
)
print(table.storage_options()["aws_region"])
print("aws_region" in open(f"{base}/with_options/.hoodie/hoodie.properties").read())
```

```text
us-west-2
False
```

Common keys (the full lists are `object_store`'s
[`AmazonS3ConfigKey`](https://docs.rs/object_store/latest/object_store/aws/enum.AmazonS3ConfigKey.html),
[`GoogleConfigKey`](https://docs.rs/object_store/latest/object_store/gcp/enum.GoogleConfigKey.html)
and [`AzureConfigKey`](https://docs.rs/object_store/latest/object_store/azure/enum.AzureConfigKey.html)):

| Store | Keys |
|---|---|
| S3 | `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`, `aws_region`, `aws_endpoint_url` (S3-compatible stores), `aws_allow_http` |
| GCS | `google_service_account` (path to a key file), `google_service_account_key` (the key JSON) |
| Azure | `azure_storage_account_name`, `azure_storage_account_key`, `azure_storage_sas_key` |

Unknown keys are ignored rather than refused, so check the spelling of a key that seems to
have no effect.

## Shared Hudi configs

`hudi-defaults.conf` in the directory named by `HUDI_CONF_DIR` (default `/etc/hudi/conf`)
supplies `hoodie.*` configs to every table opened on the machine, as for Hudi's Java writers.
Options passed in code win over it.
