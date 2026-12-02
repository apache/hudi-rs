//! Scratch benchmark (not for commit): string view types on vs off over
//! synthetic copy-on-write Hudi tables with strings of a chosen length.
//!
//!   view_bench gen <root> <rows> <len>...   write <root>/len<L> tables
//!   view_bench bench <iters> <table>...     time queries, view types off vs on

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use arrow::util::pretty::pretty_format_batches;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use hudi_datafusion::HudiDataSource;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

const INSTANT: &str = "20250101000000000";
const FILES: u64 = 8;
const ROW_GROUP: usize = 131_072;
const VIEW: &str = "datafusion.execution.parquet.schema_force_view_types";

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn pad(mut s: String, len: usize) -> String {
    const FILL: &[u8] = b"-abcdefghijklmnopqrstuvwxyz0123456789";
    let mut i = 0;
    while s.len() < len {
        s.push(FILL[i % FILL.len()] as char);
        i += 1;
    }
    s.truncate(len);
    s
}

/// 1000 distinct values, all of length `len`.
fn cat(i: u64, len: usize) -> String {
    pad(format!("cat{:05}", i % 1000), len)
}

/// Unique per row; the leading hex is hashed so prefixes do not cluster.
fn key(id: u64, len: usize) -> String {
    pad(format!("{:016x}", mix(id)), len.max(8))
}

/// Random lowercase text, length uniform in [len/2, 3*len/2].
fn payload(id: u64, len: usize) -> String {
    let mut h = mix(id ^ 0x5555);
    let n = len / 2 + (h % (len as u64 + 1)) as usize;
    let mut s = String::with_capacity(n);
    for _ in 0..n {
        h = mix(h);
        s.push((b'a' + (h % 26) as u8) as char);
    }
    s
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("_hoodie_commit_time", DataType::Utf8, true),
        Field::new("_hoodie_commit_seqno", DataType::Utf8, true),
        Field::new("_hoodie_record_key", DataType::Utf8, true),
        Field::new("_hoodie_partition_path", DataType::Utf8, true),
        Field::new("_hoodie_file_name", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
        Field::new("cat", DataType::Utf8, false),
        Field::new("key", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, false),
    ]))
}

fn batch(from: u64, rows: usize, len: usize, file_name: &str) -> RecordBatch {
    let ids: Vec<u64> = (from..from + rows as u64).collect();
    let keys: Vec<String> = ids.iter().map(|&i| key(i, len)).collect();
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![INSTANT; rows])),
        Arc::new(StringArray::from(
            ids.iter()
                .map(|i| format!("{INSTANT}_0_{i}"))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(keys.clone())),
        Arc::new(StringArray::from(vec![""; rows])),
        Arc::new(StringArray::from(vec![file_name; rows])),
        Arc::new(Int64Array::from(
            ids.iter().map(|&i| i as i64).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            ids.iter().map(|&i| cat(i, len)).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(keys)),
        Arc::new(StringArray::from(
            ids.iter().map(|&i| payload(i, len)).collect::<Vec<_>>(),
        )),
    ];
    RecordBatch::try_new(schema(), cols).unwrap()
}

fn generate(root: &Path, rows: u64, len: usize) {
    let dir = root.join(format!("len{len}"));
    assert!(!dir.exists(), "{} exists", dir.display());
    fs::create_dir_all(dir.join(".hoodie")).unwrap();
    let per_file = rows / FILES;
    let mut stats = Vec::new();
    for f in 0..FILES {
        let file_id = format!("f{f:08}-0000-0000-0000-{f:012}-0");
        let name = format!("{file_id}_0-1-{f}_{INSTANT}.parquet");
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_row_count(Some(ROW_GROUP))
            .build();
        let file = fs::File::create(dir.join(&name)).unwrap();
        let mut w = ArrowWriter::try_new(file, schema(), Some(props)).unwrap();
        let mut done = 0u64;
        while done < per_file {
            let n = (per_file - done).min(ROW_GROUP as u64) as usize;
            w.write(&batch(f * per_file + done, n, len, &name)).unwrap();
            done += n as u64;
        }
        w.close().unwrap();
        let size = fs::metadata(dir.join(&name)).unwrap().len();
        stats.push(format!(
            r#"{{"fileId":"{file_id}","path":"{name}","prevCommit":"null","numWrites":{per_file},
               "numDeletes":0,"numUpdateWrites":0,"totalWriteBytes":{size},
               "fileSizeInBytes":{size},"partitionPath":"","tempPath":null,
               "totalLogRecords":0,"totalLogFilesCompacted":0,"totalLogSizeCompacted":0,
               "totalLogBlocks":0,"totalCorruptLogBlock":0,"totalRollbackBlocks":0,
               "cdcStats":null,"minEventTime":null,"maxEventTime":null,"runtimeStats":null}}"#
        ));
    }
    fs::write(
        dir.join(format!(".hoodie/{INSTANT}.commit")),
        format!(
            r#"{{"partitionToWriteStats":{{"":[{}]}},"compacted":false,"extraMetadata":{{}},"operationType":"INSERT"}}"#,
            stats.join(",")
        ),
    )
    .unwrap();
    let props: HashMap<&str, &str> = HashMap::from([
        ("hoodie.table.name", "view_bench"),
        ("hoodie.table.type", "COPY_ON_WRITE"),
        ("hoodie.table.version", "6"),
        ("hoodie.timeline.layout.version", "1"),
        ("hoodie.table.recordkey.fields", "key"),
        ("hoodie.table.precombine.field", "id"),
        ("hoodie.archivelog.folder", "archived"),
        ("hoodie.datasource.write.drop.partition.columns", "false"),
        ("hoodie.table.keygenerator.type", "NON_PARTITION"),
    ]);
    let body: String = props.iter().map(|(k, v)| format!("{k}={v}\n")).collect();
    fs::write(dir.join(".hoodie/hoodie.properties"), body).unwrap();
    eprintln!(
        "[gen] {} rows len {len} -> {}",
        per_file * FILES,
        dir.display()
    );
}

fn queries(len: usize) -> Vec<(&'static str, String)> {
    let c = |i| cat(i, len);
    let prefix = &format!("{:016x}", mix(42))[..2];
    vec![
        ("eq", format!("SELECT count(*) FROM t WHERE cat = '{}'", c(7))),
        (
            "in",
            format!(
                "SELECT count(*) FROM t WHERE cat IN ('{}','{}','{}','{}','{}')",
                c(1),
                c(2),
                c(3),
                c(500),
                c(999)
            ),
        ),
        (
            "group_by",
            "SELECT cat, count(*), sum(id) FROM t GROUP BY cat ORDER BY cat".into(),
        ),
        ("count_distinct", "SELECT count(DISTINCT key) FROM t".into()),
        ("top_k", "SELECT key FROM t ORDER BY key LIMIT 10".into()),
        (
            "like_prefix",
            format!("SELECT count(*) FROM t WHERE key LIKE '{prefix}%'"),
        ),
        (
            "like_contains",
            "SELECT count(*) FROM t WHERE payload LIKE '%qzx%'".into(),
        ),
        ("length", "SELECT sum(length(payload)) FROM t".into()),
        ("min_max", "SELECT min(payload), max(payload) FROM t".into()),
        (
            "project",
            "SELECT count(*), sum(length(key)), sum(length(payload)) FROM (SELECT key, payload FROM t WHERE id % 50 = 0)".into(),
        ),
    ]
}

async fn run(ctx: &SessionContext, sql: &str) -> (f64, String) {
    let start = Instant::now();
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    (ms, pretty_format_batches(&batches).unwrap().to_string())
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

async fn bench(iters: usize, table: &str) {
    let len: usize = table
        .rsplit("len")
        .next()
        .and_then(|s| s.trim_end_matches('/').parse().ok())
        .expect("table dir ends with len<L>");
    let mut ctxs = Vec::new();
    for view in ["false", "true"] {
        let ds = HudiDataSource::new_with_options(table, [(VIEW, view)])
            .await
            .unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(ds)).unwrap();
        ctxs.push(ctx);
    }
    for (name, sql) in queries(len) {
        let (_, off_out) = run(&ctxs[0], &sql).await;
        let (_, on_out) = run(&ctxs[1], &sql).await;
        assert_eq!(off_out, on_out, "results differ for {name} at len {len}");
        let (mut off, mut on) = (Vec::new(), Vec::new());
        for _ in 0..iters {
            off.push(run(&ctxs[0], &sql).await.0);
            on.push(run(&ctxs[1], &sql).await.0);
        }
        let (off, on) = (median(off), median(on));
        println!(
            "{{\"len\":{len},\"query\":\"{name}\",\"off_ms\":{off:.2},\"on_ms\":{on:.2},\"ratio\":{:.3}}}",
            on / off
        );
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args[1].as_str() {
        "gen" => {
            let rows: u64 = args[3].parse().unwrap();
            for len in &args[4..] {
                generate(Path::new(&args[2]), rows, len.parse().unwrap());
            }
        }
        "bench" => {
            let iters: usize = args[2].parse().unwrap();
            for table in &args[3..] {
                bench(iters, table).await;
            }
        }
        other => panic!("unknown command {other}"),
    }
}
