use dbdcx::arrow_array::RecordBatch;
use dbdcx::arrow_ipc::reader::StreamReader;
use dbdcx_test_core::federation::Source;
use dbdcx_test_core::functions::Value::Text;
use dbdcx_test_core::scheduler::Run;
use dbdcx_test_native::{Runtime, pool::InstancePool};

pub const LOCAL: &str = "postgres://postgres:postgres@db.localtest.me:5432/main";

pub fn source<'a>(sql: &'a str, connection: &'a str) -> Source<'a> {
    Source {
        extension: "neon",
        function: "neon",
        access: "user",
        parameters: &["sql", "connection_string"],
        arguments: vec![Text(Some(sql)), Text(Some(connection))],
        table: None,
    }
}

pub fn with_pool(test: impl FnOnce(&InstancePool)) {
    // The test scheduler drops completed resources but leaves failed ones in the instance.
    // Isolate each test in its own runtime, including the HTTP and execution tables.
    let path = std::env::var_os("NEON_WASM").unwrap();
    let runtime = Runtime::load(&std::fs::read(path).unwrap()).unwrap();
    let pool = InstancePool::new(&runtime, 1).unwrap();
    test(&pool);
    assert_eq!(runtime.imports().http().unwrap().live(), 0);
}

pub fn batch(run: &Run, index: usize) -> RecordBatch {
    let mut reader = StreamReader::try_new(run.outputs[index].as_slice(), None).unwrap();
    reader.next().unwrap().unwrap()
}
