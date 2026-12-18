use dbdcx::Error;
use dbdcx::functions::{HostContext, Metadata};
use dbdcx::runtime::http::{Request, ResponseStream};
use serde::de::{DeserializeOwned, IgnoredAny};
use serde_json::json;
use url::Url;

use crate::types::Column;

fn endpoint(connection: &str) -> Result<String, Error> {
    let invalid = || Error::new("expected a Neon postgres:// or postgresql:// connection string");
    if !connection.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(invalid());
    }
    let url = Url::parse(connection).map_err(|_| invalid())?;
    if !matches!(url.scheme(), "postgres" | "postgresql") || url.fragment().is_some() {
        return Err(invalid());
    }
    let host = url.host_str().ok_or_else(invalid)?;
    if host == "db.localtest.me" {
        // The local proxy maps the standard Postgres port to 4444. Browser tests use an ephemeral port.
        let port = url.port().filter(|&p| p != 5432).unwrap_or(4444);
        return Ok(format!("http://127.0.0.1:{port}/sql"));
    }
    if !host.ends_with(".neon.tech")
        || !host
            .split('.')
            .all(|label| !label.is_empty() && label.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'))
    {
        return Err(invalid());
    }
    let (_, region) = host.split_once('.').ok_or_else(invalid)?;
    Ok(format!("https://api.{region}/sql"))
}

pub async fn query(metadata: &Metadata, cx: &HostContext, sql: &str, describe: bool) -> Result<ResponseStream, Error> {
    let connection = metadata.string_argument(1)?;
    let url = endpoint(&connection)?;
    let sql = sql.trim();
    let sql = sql.strip_suffix(';').unwrap_or(sql);
    // A subquery accepts SELECT and WITH and keeps a trailing line comment inside the parentheses.
    let limit = if describe { " LIMIT 0" } else { "" };
    let statement = format!("SELECT * FROM (\n{sql}\n) AS neon_source{limit}");
    // Neon applies transaction flags to batches only. Use one read-only transaction per request.
    let body = json!({"queries": [{"query": statement, "params": []}]})
        .to_string()
        .into_bytes();
    let mut response = cx
        .http_stream(Request {
            method: "POST".into(),
            url,
            headers: vec![
                // Neon parses the body as JSON but omits Content-Type from its CORS allowlist.
                // Match the safelisted type that Fetch assigns to the Neon client's string body.
                ("Content-Type".into(), "text/plain;charset=UTF-8".into()),
                ("Neon-Connection-String".into(), connection),
                ("Neon-Raw-Text-Output".into(), "true".into()),
                ("Neon-Array-Mode".into(), "true".into()),
                ("Neon-Batch-Read-Only".into(), "true".into()),
            ],
            body,
        })
        .await?;
    if response.status != 200 {
        // Proxy diagnostics may echo SQL and credentials. Only expose the SQLSTATE.
        let piece = response.next().await?.unwrap_or_default();
        let error = serde_json::from_slice::<serde_json::Value>(&piece).unwrap_or_default();
        let code = error["code"]
            .as_str()
            .filter(|s| s.len() == 5 && s.bytes().all(|b| b.is_ascii_alphanumeric()));
        let detail = code.map(|s| format!(" (SQLSTATE {s})")).unwrap_or_default();
        return Err(Error::new(format!("Neon returned HTTP {}{detail}", response.status)));
    }
    Ok(response)
}

fn invalid() -> Error {
    Error::new("invalid Neon SQL response")
}

/// The proxy writes fields first, then an array of rows, then the command tag.
/// Keep only the current JSON value across HTTP reads. The full response can exceed the guest heap.
struct Reader {
    stream: ResponseStream,
    bytes: Vec<u8>,
    pos: usize,
    received: usize,
}

impl Reader {
    async fn more(&mut self) -> Result<bool, Error> {
        let Some(chunk) = self.stream.next().await? else {
            return Ok(false);
        };
        self.received += chunk.len();
        if self.received > 64 * 1024 * 1024 {
            return Err(Error::new("Neon response exceeds 64 MiB"));
        }
        self.bytes.drain(..self.pos);
        self.pos = 0;
        self.bytes.extend(chunk);
        Ok(true)
    }

    async fn peek(&mut self) -> Result<Option<u8>, Error> {
        loop {
            while let Some(&b) = self.bytes.get(self.pos) {
                if !b.is_ascii_whitespace() {
                    return Ok(Some(b));
                }
                self.pos += 1;
            }
            if !self.more().await? {
                return Ok(None);
            }
        }
    }

    async fn expect(&mut self, tokens: &[u8]) -> Result<(), Error> {
        for &token in tokens {
            if self.peek().await? != Some(token) {
                return Err(invalid());
            }
            self.pos += 1;
        }
        Ok(())
    }

    async fn value<T: DeserializeOwned>(&mut self) -> Result<T, Error> {
        loop {
            let input = &self.bytes[self.pos..];
            let mut parser = serde_json::Deserializer::from_slice(input).into_iter::<T>();
            let value = parser.next();
            let consumed = parser.byte_offset();
            if consumed > 2 * 1024 * 1024 {
                return Err(Error::new("Neon row or metadata exceeds 2 MiB"));
            }
            match value {
                Some(Ok(value)) if consumed < input.len() => {
                    self.pos += consumed;
                    return Ok(value);
                }
                Some(Err(e)) if !e.is_eof() => return Err(invalid()),
                _ => {}
            }
            if input.len() > 2 * 1024 * 1024 {
                return Err(Error::new("Neon row or metadata exceeds 2 MiB"));
            }
            if !self.more().await? {
                return Err(invalid());
            }
        }
    }
}

pub struct ResultSet {
    reader: Reader,
    pub fields: Vec<Column>,
    count: u64,
}

impl ResultSet {
    pub async fn open(stream: ResponseStream) -> Result<Self, Error> {
        let mut reader = Reader {
            stream,
            bytes: Vec::new(),
            pos: 0,
            received: 0,
        };
        reader.expect(b"{").await?;
        if reader.value::<String>().await? != "results" {
            return Err(invalid());
        }
        reader.expect(b":[{").await?;
        let mut fields = None;
        loop {
            let key = reader.value::<String>().await?;
            reader.expect(b":").await?;
            match key.as_str() {
                "fields" => fields = Some(reader.value().await?),
                "rows" => break,
                _ => {
                    reader.value::<IgnoredAny>().await?;
                }
            }
            reader.expect(b",").await?;
        }
        reader.expect(b"[").await?;
        Ok(Self {
            reader,
            fields: fields.ok_or_else(invalid)?,
            count: 0,
        })
    }

    pub async fn next_row(&mut self) -> Result<Option<Vec<Option<String>>>, Error> {
        let reader = &mut self.reader;
        if reader.peek().await? != Some(b']') {
            if self.count > 0 {
                reader.expect(b",").await?;
            }
            self.count += 1;
            return Ok(Some(reader.value().await?));
        }
        reader.expect(b"]").await?;
        let mut select = false;
        while reader.peek().await? == Some(b',') {
            reader.expect(b",").await?;
            let key = reader.value::<String>().await?;
            reader.expect(b":").await?;
            match key.as_str() {
                "command" => select = reader.value::<String>().await? == "SELECT",
                "rowCount" => {
                    if reader.value::<u64>().await? != self.count {
                        return Err(Error::new("Neon row count mismatch"));
                    }
                }
                "rowAsArray" => {
                    if !reader.value::<bool>().await? {
                        return Err(invalid());
                    }
                }
                "fields" | "rows" => return Err(invalid()),
                _ => {
                    reader.value::<IgnoredAny>().await?;
                }
            }
        }
        reader.expect(b"}]}").await?;
        if !select || reader.peek().await?.is_some() {
            return Err(invalid());
        }
        Ok(None)
    }
}
