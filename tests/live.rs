//! Run the Wasm component through the SDK HTTP client against the local proxy or a Neon database.
mod common;

use common::{LOCAL, batch, source, with_pool};
use dbdcx::arrow_array::cast::AsArray;
use dbdcx::arrow_array::types::{Decimal128Type, Int32Type, Int64Type, TimestampMicrosecondType};
use dbdcx_test_core::functions::{Description, QualifiedName, Value::Text};
use dbdcx_test_core::scheduler::Options;
use dbdcx_test_native::client::HttpClient;

#[test]
fn roundtrip() {
    let url = std::env::var("NEON_DATABASE_URL").unwrap_or_else(|_| LOCAL.into());
    with_pool(|pool| {
        let client = HttpClient::default();
        let options = Options::default();
        let sql = "SELECT n, 9007199254740993::bigint, (-42.125)::numeric(8,3), '1970-01-01 01:00:00.000123+01'::timestamptz, repeat('x', 64) FROM generate_series(1,10000) AS n ORDER BY n";
        let result = pool
            .run(&client, &source(sql, &url).request().unwrap(), &options)
            .unwrap();
        assert!(result.outputs.len() > 1);
        let mut next = 1;
        for i in 0..result.outputs.len() {
            let b = batch(&result, i);
            for n in b.column(0).as_primitive::<Int32Type>().values() {
                assert_eq!(*n, next);
                next += 1;
            }
            assert_eq!(b.column(1).as_primitive::<Int64Type>().value(0), 9007199254740993);
            assert_eq!(b.column(2).as_primitive::<Decimal128Type>().value(0), -42125);
            assert_eq!(b.column(3).as_primitive::<TimestampMicrosecondType>().value(0), 123);
        }
        assert_eq!(next, 10001);
        let mut table = source("", &url);
        table.arguments[0] = Text(None);
        table.table = Some(QualifiedName {
            schema: Some("pg_catalog".into()),
            table: "pg_views".into(),
            ..Default::default()
        });
        let raw_sql = "SELECT 'pg_catalog'::text AS ns, 'pg_views'::text AS view_name";
        let raw = source(raw_sql, &url);
        let views = pool.plan(&client, &table.request().unwrap(), &options).unwrap();
        let selection = pool.plan(&client, &raw.request().unwrap(), &options).unwrap();
        assert_eq!(views.qualified_name, table.table);
        assert!(table.target(&views).unwrap() == raw.target(&selection).unwrap());
        let sql = format!(
            "SELECT v.schemaname::text, v.viewname::text
            FROM pg_catalog.pg_views v JOIN ({raw_sql}) s
            ON v.schemaname::text = s.ns AND v.viewname::text = s.view_name"
        );
        let pushed = table.execution(&views, &sql, &["schema_name", "view_name"]).unwrap();
        let result = pool
            .run_planned(&client, Description::default(), &pushed, &options)
            .unwrap();
        let b = batch(&result, 0);
        assert_eq!(b.num_rows(), 1);
        assert_eq!(b.column(0).as_string::<i32>().value(0), "pg_catalog");
        assert_eq!(b.column(1).as_string::<i32>().value(0), "pg_views");
    });
}
