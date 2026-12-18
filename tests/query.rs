mod common;

use std::cell::RefCell;
use std::collections::VecDeque;
use std::pin::Pin;

use common::{LOCAL, batch, source, with_pool};
use dbdcx::arrow_array::Array;
use dbdcx::arrow_array::cast::AsArray;
use dbdcx::arrow_array::types::{
    Date32Type, Decimal128Type, Int64Type, Time64MicrosecondType, TimestampMicrosecondType,
};
use dbdcx_test_core::functions::{Description, QualifiedName, Value::Text};
use dbdcx_test_core::scheduler::Options;
use dbdcx_test_core::{HttpRequest, HttpResponse, Transport};
use serde_json::{Value, json};

#[derive(Default)]
struct Proxy {
    requests: RefCell<Vec<HttpRequest>>,
    replies: RefCell<VecDeque<HttpResponse>>,
}

impl Transport for Proxy {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>> {
        self.requests.borrow_mut().push(request);
        Box::pin(std::future::ready(
            self.replies.borrow_mut().pop_front().expect("unexpected request"),
        ))
    }
}

impl Proxy {
    fn send_body(&self, status: u16, body: Vec<u8>) {
        self.replies.borrow_mut().push_back(HttpResponse {
            status,
            body,
            ..Default::default()
        });
    }

    fn result(&self, fields: &Value, rows: Value) {
        // Preserve the wire order of the streaming proxy, independent of serde_json map ordering.
        let count = rows.as_array().unwrap().len();
        let body = format!(
            r#"{{"results":[{{"fields":{fields},"rows":{rows},"command":"SELECT","rowCount":{count},"rowAsArray":true}}]}}"#
        );
        self.send_body(200, body.into_bytes());
    }

    fn sql(&self, index: usize) -> String {
        let request = &self.requests.borrow()[index];
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["queries"].as_array().unwrap().len(), 1);
        assert_eq!(body["queries"][0]["params"], json!([]));
        body["queries"][0]["query"].as_str().unwrap().to_owned()
    }
}

fn fields(oids: &[u32]) -> Value {
    Value::Array(
        oids.iter()
            .enumerate()
            .map(|(i, oid)| json!({"name":format!("c{i}"),"dataTypeID":oid,"dataTypeModifier":-1}))
            .collect(),
    )
}

#[test]
fn rejects_old_query_selector_before_http() {
    with_pool(|pool| {
        let host = Proxy::default();
        let mut old = source("SELECT 1", LOCAL);
        old.function = "query";
        assert!(pool.run(&host, &old.request().unwrap(), &Options::default()).is_err());
        assert!(host.requests.borrow().is_empty());
    });
}

#[test]
fn raw_types_nulls_and_request() {
    with_pool(|pool| {
        let host = Proxy::default();
        let mut cols = fields(&[
            20, 16, 1700, 1082, 1083, 1114, 1184, 17, 25, 3802, 21, 23, 700, 701, 2950,
        ]);
        cols[2]["dataTypeModifier"] = json!(4 + (20 << 16) + 4);
        host.result(&cols, json!([]));
        host.result(
            &cols,
            json!([
                [
                    "9223372036854775807",
                    "t",
                    "-1234567890123456.7890",
                    "1969-12-31",
                    "12:00:00.000123",
                    "1970-01-01 00:00:00.000456",
                    "1969-12-31 19:00:00-05",
                    "\\x00ff",
                    "a\n\"😀",
                    "{\"v\": 1}",
                    "-42",
                    "7",
                    "1.5",
                    "Infinity",
                    "ef53020b-916c-418a-a8c0-5053c934b388"
                ],
                vec![Value::Null; 15]
            ]),
        );
        let url = "postgresql://dev:pass@ep-test-pooler.eu-central-1.aws.neon.tech/app?sslmode=require";
        let request = source("SELECT * FROM t; ", url).request().unwrap();
        let result = pool.run(&host, &request, &Options::default()).unwrap();
        assert_eq!(result.description.dialect.as_deref(), Some("postgresql_15"));
        assert!(result.description.target_properties.is_none());
        assert_eq!(host.requests.borrow().len(), 2);
        for req in host.requests.borrow().iter() {
            assert_eq!(req.url, "https://api.eu-central-1.aws.neon.tech/sql");
            assert_eq!(req.method, "POST");
            for (name, value) in [
                ("Content-Type", "text/plain;charset=UTF-8"),
                ("Neon-Connection-String", url),
                ("Neon-Array-Mode", "true"),
                ("Neon-Raw-Text-Output", "true"),
                ("Neon-Batch-Read-Only", "true"),
            ] {
                assert!(
                    req.headers
                        .iter()
                        .any(|(n, v)| n.eq_ignore_ascii_case(name) && v == value)
                );
            }
        }
        assert_eq!(host.sql(0), format!("{} LIMIT 0", host.sql(1)));
        assert!(host.sql(1).contains("\nSELECT * FROM t\n"));
        let b = batch(&result, 0);
        assert_eq!(b.num_rows(), 2);
        assert!(b.columns().iter().all(|c| c.is_null(1)));
        assert_eq!(b.column(0).as_primitive::<Int64Type>().value(0), i64::MAX);
        assert!(b.column(1).as_boolean().value(0));
        assert_eq!(
            b.column(2).as_primitive::<Decimal128Type>().value(0),
            -12345678901234567890
        );
        assert_eq!(b.column(3).as_primitive::<Date32Type>().value(0), -1);
        assert_eq!(
            b.column(4).as_primitive::<Time64MicrosecondType>().value(0),
            43200000123
        );
        assert_eq!(b.column(5).as_primitive::<TimestampMicrosecondType>().value(0), 456);
        assert_eq!(b.column(6).as_primitive::<TimestampMicrosecondType>().value(0), 0);
        assert_eq!(b.column(7).as_binary::<i32>().value(0), [0, 255]);
        assert_eq!(b.column(8).as_string::<i32>().value(0), "a\n\"😀");
        assert_eq!(b.schema().field(9).metadata()["dbdcx:type"], "JSON");
    });
}

#[test]
fn discover_table_and_push_a_join_without_source_plans() {
    with_pool(|pool| {
        let host = Proxy::default();
        let columns = fields(&[25]);
        host.result(&columns, json!([]));
        host.result(&columns, json!([]));
        host.result(&fields(&[25, 25]), json!([["one", "two"]]));
        let mut left = source("", LOCAL);
        left.arguments[0] = Text(None);
        left.table = Some(QualifiedName {
            schema: Some("sa.les".into()),
            table: "a\"b".into(),
            ..Default::default()
        });
        let right = source("SELECT name FROM customers", LOCAL);
        let options = Options::default();
        let a = pool.plan(&host, &left.request().unwrap(), &options).unwrap();
        let b = pool.plan(&host, &right.request().unwrap(), &options).unwrap();
        assert_eq!(a.qualified_name, left.table);
        assert!(host.sql(0).contains(r#"SELECT * FROM "sa.les"."a""b""#));
        assert!(left.target(&a).unwrap() == right.target(&b).unwrap());
        let other = source("SELECT 1", "postgres://other@db.localtest.me/main");
        assert!(left.target(&a).unwrap() != other.target(&b).unwrap());
        let sql = r#"SELECT a.c0, b.name FROM "sa.les"."a""b" a JOIN (SELECT name FROM customers) b ON a.c0=b.name"#;
        let pushed = left.execution(&a, sql, &["x", "y"]).unwrap();
        let result = pool
            .run_planned(&host, Description::default(), &pushed, &options)
            .unwrap();
        assert_eq!(host.requests.borrow().len(), 3);
        assert!(host.sql(2).contains(sql));
        let output = batch(&result, 0);
        assert_eq!(output.schema().field(0).name(), "x");
        assert_eq!(output.column(1).as_string::<i32>().value(0), "two");
        host.result(&fields(&[25, 23]), json!([]));
        let error = pool
            .run_planned(&host, Description::default(), &pushed, &options)
            .unwrap_err();
        assert!(error.to_string().contains("unexpected Neon type"));
    });
}

#[test]
fn empty_and_chunked_results() {
    with_pool(|pool| {
        let host = Proxy::default();
        let columns = fields(&[25]);
        let request = source("SELECT name FROM t", LOCAL).request().unwrap();
        for _ in 0..3 {
            host.result(&columns, json!([]));
        }
        let result = pool.run(&host, &request, &Options::default()).unwrap();
        assert!(result.outputs.is_empty());
        let large = "🌿\n".repeat(35000);
        let mut rows = vec![json!(["hello"]); 9000];
        rows[4095] = json!([large]);
        host.result(&columns, Value::Array(rows));
        let result = pool
            .run(
                &host,
                &request,
                &Options {
                    parallelism: 8,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(result.outputs.len(), 3);
        assert_eq!(batch(&result, 0).column(0).as_string::<i32>().value(4095), large);
        assert_eq!(batch(&result, 2).num_rows(), 808);
        assert_eq!(host.requests.borrow()[0].url, "http://127.0.0.1:4444/sql");
    });
}

#[test]
fn reject_bad_data_and_redact_errors() {
    with_pool(|pool| {
        let host = Proxy::default();
        let request = source("SELECT 1", LOCAL).request().unwrap();
        let run = || pool.run(&host, &request, &Options::default()).unwrap_err().to_string();
        host.send_body(400, br#"{"code":"42601","message":"secret"}"#.to_vec());
        let error = run();
        assert!(error.contains("42601") && !error.contains("secret"));
        host.send_body(200, b"{".to_vec());
        assert!(run().contains("invalid Neon"));
        host.result(&fields(&[1007]), json!([]));
        assert!(run().contains("unsupported PostgreSQL"));
        for (rows, expected) in [
            (json!([["2147483648"]]), "invalid Int32"),
            (json!([[]]), "row width"),
            (json!([[123]]), "invalid Neon"),
        ] {
            host.result(&fields(&[23]), json!([]));
            host.result(&fields(&[23]), rows);
            assert!(run().contains(expected));
        }
        let invalid = source("SELECT 1", "postgres://u:secret@ep.example.net/db");
        let err = pool
            .run(&host, &invalid.request().unwrap(), &Options::default())
            .unwrap_err();
        assert!(!err.to_string().contains("secret"));
    });
}

#[test]
fn response_near_the_http_limit() {
    with_pool(|pool| {
        let host = Proxy::default();
        let columns = fields(&[25]);
        host.result(&columns, json!([]));
        // Construct the response once. A large string in each row also exercises the byte budget for a batch.
        let row = format!(r#"["{}"]"#, "n".repeat(8192));
        let mut body = format!(r#"{{"results":[{{"fields":{columns},"rows":["#);
        for i in 0..7600 {
            if i != 0 {
                body.push(',');
            }
            body.push_str(&row);
        }
        body.push_str(r#"],"command":"SELECT","rowCount":7600,"rowAsArray":true}]}"#);
        assert!((62_000_000..64_000_000).contains(&body.len()));
        host.send_body(200, body.into_bytes());
        let request = source("SELECT payload FROM t", LOCAL).request().unwrap();
        let result = pool.run(&host, &request, &Options::default()).unwrap();
        let mut count = 0;
        for i in 0..result.outputs.len() {
            let b = batch(&result, i);
            assert!(b.num_rows() <= 128);
            assert_eq!(b.column(0).as_string::<i32>().value(0).len(), 8192);
            count += b.num_rows();
        }
        assert_eq!(count, 7600);
    });
}
