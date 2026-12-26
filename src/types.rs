use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use dbdcx::Error;
use dbdcx::arrow_array::builder::{
    ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder, Float64Builder,
    Int16Builder, Int32Builder, Int64Builder, StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
    make_builder,
};
use dbdcx::arrow_array::{RecordBatch, RecordBatchOptions};
use dbdcx::arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use dbdcx::functions::Worker;
use serde::Deserialize;

#[derive(Deserialize)]
pub struct Column {
    name: String,
    #[serde(rename = "dataTypeID")]
    oid: u32,
    #[serde(rename = "dataTypeModifier")]
    modifier: Option<i32>,
}

impl Column {
    fn field(&self, expected: Option<&Field>) -> Result<Field, Error> {
        let kind = match self.oid {
            16 => DataType::Boolean,
            17 => DataType::Binary,
            20 => DataType::Int64,
            21 => DataType::Int16,
            23 => DataType::Int32,
            700 => DataType::Float32,
            701 => DataType::Float64,
            19 | 25 | 1042 | 1043 | 2950 | 114 | 3802 => DataType::Utf8,
            1082 => DataType::Date32,
            1083 => DataType::Time64(TimeUnit::Microsecond),
            1114 => DataType::Timestamp(TimeUnit::Microsecond, None),
            1184 => DataType::Timestamp(TimeUnit::Microsecond, Some("Utc".into())),
            1700 => {
                // PostgreSQL packs precision and signed scale after the four-byte varlena header.
                let modifier = self.modifier.unwrap_or(-1);
                if modifier < 4 {
                    // Aggregates often have no typmod. A pushed projection can still supply an exact scale.
                    match expected.map(Field::data_type) {
                        Some(DataType::Decimal128(p, s)) if *s >= 0 && *s as u8 <= *p && *p <= 38 => {
                            DataType::Decimal128(*p, *s)
                        }
                        _ => return Err(Error::new("cast unconstrained numeric to numeric(p,s) or text")),
                    }
                } else {
                    let precision = (modifier - 4) >> 16;
                    let scale = (modifier - 4) & 0x7ff;
                    if !(1..=38).contains(&precision) || scale > precision {
                        return Err(Error::new("expected numeric with 0 <= scale <= precision <= 38"));
                    }
                    DataType::Decimal128(precision as u8, scale as i8)
                }
            }
            oid => {
                return Err(Error::new(format!(
                    "unsupported PostgreSQL type OID {oid}, cast it in the query"
                )));
            }
        };
        let mut field = Field::new(&self.name, kind, true);
        if matches!(self.oid, 114 | 3802) {
            field = field.with_metadata(HashMap::from([("dbdcx:type".into(), "JSON".into())]));
        }
        Ok(field)
    }
}

pub fn schema(columns: &[Column], expected: Option<&Schema>) -> Result<Schema, Error> {
    if expected.is_some_and(|s| s.fields().len() != columns.len()) {
        return Err(Error::new("unexpected Neon column count"));
    }
    let mut fields = Vec::new();
    for (i, column) in columns.iter().enumerate() {
        let target = expected.map(|s| s.field(i));
        let field = column.field(target)?;
        if let Some(target) = target {
            // Generated aliases may differ. The host binds a pushed result by position.
            if field.data_type() != target.data_type()
                || field.metadata().get("dbdcx:type") != target.metadata().get("dbdcx:type")
            {
                return Err(Error::new(format!(
                    "unexpected Neon type in column {}: expected {}, got {}",
                    i + 1,
                    target.data_type(),
                    field.data_type()
                )));
            }
        }
        fields.push(field);
    }
    Ok(Schema::new(fields))
}

fn decimal(s: &str, precision: u8, scale: i8) -> Option<i128> {
    let sign = if s.starts_with('-') { -1 } else { 1 };
    let s = s.strip_prefix('-').unwrap_or(s);
    let (whole, fraction) = s.split_once('.').unwrap_or((s, ""));
    let fraction = fraction.trim_end_matches('0');
    if whole.is_empty() || fraction.len() > scale as usize {
        return None;
    }
    let mut value = 0i128;
    for digit in whole.bytes().chain(fraction.bytes()) {
        if !digit.is_ascii_digit() {
            return None;
        }
        value = value.checked_mul(10)?.checked_add((digit - b'0') as i128)?;
    }
    let scaled = value.checked_mul(10i128.pow(scale as u32 - fraction.len() as u32))?;
    (scaled < 10i128.pow(precision.into())).then_some(sign * scaled)
}

fn bytea(s: &str) -> Option<Vec<u8>> {
    let hex = s.strip_prefix("\\x")?;
    if !hex.is_ascii() || !hex.len().is_multiple_of(2) {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok())
        .collect()
}

fn append(builder: &mut dyn ArrayBuilder, field: &Field, value: Option<&str>) -> Option<()> {
    macro_rules! put {
        ($builder:ty, $parse:expr) => {{
            let array = builder.as_any_mut().downcast_mut::<$builder>()?;
            match value {
                None => array.append_null(),
                Some(s) => array.append_value(($parse)(s)?),
            }
        }};
    }
    match field.data_type() {
        DataType::Utf8 => builder
            .as_any_mut()
            .downcast_mut::<StringBuilder>()?
            .append_option(value),
        DataType::Binary => put!(BinaryBuilder, bytea),
        DataType::Boolean => put!(BooleanBuilder, |s| match s {
            "t" | "true" => Some(true),
            "f" | "false" => Some(false),
            _ => None,
        }),
        DataType::Int16 => put!(Int16Builder, |s: &str| s.parse().ok()),
        DataType::Int32 => put!(Int32Builder, |s: &str| s.parse().ok()),
        DataType::Int64 => put!(Int64Builder, |s: &str| s.parse().ok()),
        DataType::Float32 => put!(Float32Builder, |s: &str| s.parse().ok()),
        DataType::Float64 => put!(Float64Builder, |s: &str| s.parse().ok()),
        DataType::Decimal128(p, s) => put!(Decimal128Builder, |v| decimal(v, *p, *s)),
        DataType::Date32 => put!(Date32Builder, |s: &str| {
            let date = s.parse::<NaiveDate>().ok()?;
            i32::try_from(date.signed_duration_since(DateTime::UNIX_EPOCH.date_naive()).num_days()).ok()
        }),
        DataType::Time64(_) => put!(Time64MicrosecondBuilder, |s: &str| {
            let time = s.parse::<NaiveTime>().ok()?;
            Some(i64::from(time.num_seconds_from_midnight()) * 1_000_000 + i64::from(time.nanosecond() / 1000))
        }),
        DataType::Timestamp(_, zone) => put!(TimestampMicrosecondBuilder, |s| {
            if zone.is_some() {
                Some(
                    DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z")
                        .ok()?
                        .timestamp_micros(),
                )
            } else {
                Some(
                    NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
                        .ok()?
                        .and_utc()
                        .timestamp_micros(),
                )
            }
        }),
        _ => return None,
    }
    Some(())
}

pub struct Batch {
    schema: SchemaRef,
    columns: Vec<Box<dyn ArrayBuilder>>,
    rows: usize,
    bytes: usize,
}

impl Batch {
    pub fn new(schema: SchemaRef) -> Self {
        let columns = schema
            .fields()
            .iter()
            .map(|f| make_builder(f.data_type(), 64))
            .collect();
        Self {
            schema,
            columns,
            rows: 0,
            bytes: 0,
        }
    }

    pub fn push(&mut self, values: Vec<Option<String>>) -> Result<(), Error> {
        if values.len() != self.columns.len() {
            return Err(Error::new("wrong Neon row width"));
        }
        for (i, (column, value)) in self.columns.iter_mut().zip(values).enumerate() {
            self.bytes += 16 + value.as_ref().map_or(0, String::len);
            let field = self.schema.field(i);
            append(column.as_mut(), field, value.as_deref())
                .ok_or_else(|| Error::new(format!("invalid {} value in column {}", field.data_type(), i + 1)))?;
        }
        self.rows += 1;
        Ok(())
    }

    pub fn full(&self) -> bool {
        self.rows >= 4096 || self.bytes >= 1024 * 1024
    }

    pub async fn emit(&mut self, worker: &mut Worker) -> Result<(), Error> {
        if self.rows == 0 {
            return Ok(());
        }
        let arrays = self.columns.iter_mut().map(|c| c.finish()).collect();
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        let batch = RecordBatch::try_new_with_options(Arc::clone(&self.schema), arrays, &options)
            .map_err(|e| Error::new(e.to_string()))?;
        worker.yield_rows(&batch).await?;
        worker.progress(self.rows as u64);
        self.rows = 0;
        self.bytes = 0;
        Ok(())
    }
}
