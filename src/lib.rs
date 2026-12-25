//! Neon SQL over HTTP. Each worker reads one result in PostgreSQL column order.
#![forbid(unsafe_code)]

mod http;
mod types;

use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_ipc::reader::StreamReader;
use dbdcx::functions::{
    Description, FederationDescription, Function, HostContext, Metadata, QualifiedName, RunContext, TableWork, Unit,
    Worker,
};

pub struct Neon;

fn table_sql(name: &QualifiedName) -> Result<String, Error> {
    if name.database.is_some() && name.schema.is_none() {
        return Err(Error::new("a database-qualified table needs a schema"));
    }
    let parts = [name.database.as_ref(), name.schema.as_ref(), Some(&name.table)];
    let quoted = parts
        .into_iter()
        .flatten()
        .map(|s| format!("\"{}\"", s.replace('"', "\"\"")))
        .collect::<Vec<_>>();
    Ok(format!("SELECT * FROM {}", quoted.join(".")))
}

impl Function for Neon {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let name = metadata.federation().map(|f| f.table_name);
        let sql = match &name {
            Some(table) => table_sql(table)?,
            None => metadata.string_argument(0)?,
        };
        let mut result = http::ResultSet::open(http::query(metadata, cx, &sql, true).await?).await?;
        let schema = types::schema(&result.fields, None)?;
        if result.next_row().await?.is_some() {
            return Err(Error::new("unexpected rows during schema discovery"));
        }
        let mut description = Description::from_schema(&schema)?;
        description.plan_data = Some(description.schema.clone());
        description.federation = Some(FederationDescription {
            dialect: "postgresql_15".into(),
            qualified_name: name,
            // Include the complete connection string in target equality.
            target_properties: None,
        });
        description.progress = Unit::Rows;
        Ok(description)
    }

    async fn run(metadata: &Metadata, scheduler: &mut RunContext) -> Result<(), Error> {
        // Hyper replaces the source plans with the projected schema for a pushed query.
        let expected = metadata
            .plan_data()
            .or_else(|| metadata.result_schema())
            .ok_or("missing result schema")?;
        let sql = metadata.string_argument(0)?;
        let response = http::query(metadata, scheduler, &sql, false).await?;
        let mut state = response.hand_over().to_le_bytes().to_vec();
        state.extend_from_slice(expected);
        scheduler
            .yield_work(
                TableWork::new(decode)
                    .constant_state(state)
                    .produces_output()
                    .max_workers(1),
            )
            .await?;
        Ok(())
    }
}

async fn decode(state: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let (id, schema) = state.split_first_chunk::<4>().ok_or("missing Neon response ID")?;
    let response = worker.adopt_response(u32::from_le_bytes(*id)).await?;
    let expected = StreamReader::try_new(schema, None)
        .map_err(|_| Error::new("invalid result schema"))?
        .schema();
    let mut result = http::ResultSet::open(response).await?;
    types::schema(&result.fields, Some(&expected))?;
    let mut batch = types::Batch::new(expected);
    while let Some(row) = result.next_row().await? {
        batch.push(row)?;
        if batch.full() {
            batch.emit(worker).await?;
        }
    }
    batch.emit(worker).await?;
    Ok(Vec::new())
}

#[cfg(target_arch = "wasm32")]
dbdcx::export! {
    table "neon" => Neon,
}
