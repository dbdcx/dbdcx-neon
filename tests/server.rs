//! A loopback Neon SQL endpoint for dbdcx_browser_test. The SDK reads the port from stdout and closes stdin to stop it.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

use serde_json::Value;

fn serve(mut stream: TcpStream) -> io::Result<()> {
    let mut reader = BufReader::new(&stream);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let preflight = line.starts_with("OPTIONS /sql ");
    let post = line.starts_with("POST /sql ");
    let mut headers = std::collections::HashMap::new();
    for line in reader.by_ref().lines() {
        let line = line?;
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
    }

    // A JSON Content-Type would require an extra preflight grant that Neon does not send.
    let cors = "Access-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: POST\r\nAccess-Control-Allow-Headers: Neon-Connection-String, Neon-Raw-Text-Output, Neon-Array-Mode, Neon-Batch-Read-Only\r\n";
    if preflight {
        return write!(stream, "HTTP/1.1 204 No Content\r\n{cors}Connection: close\r\n\r\n");
    }
    let header = |name: &str| headers.get(name).map_or("", String::as_str);
    let length = header("content-length").parse::<usize>().unwrap_or_default();
    let mut bytes = vec![0; length.min(4096)];
    reader.read_exact(&mut bytes)?;
    let body: Value = serde_json::from_slice(&bytes).unwrap_or_default();
    let sql = body["queries"][0]["query"].as_str().unwrap_or_default();
    let valid = post
        && header("neon-array-mode") == "true"
        && header("neon-raw-text-output") == "true"
        && header("neon-batch-read-only") == "true"
        && header("neon-connection-string").starts_with("postgres://demo:demo@db.localtest.me:");
    let (status, response) = if valid && sql.contains("SELECT id, country FROM customers") {
        let rows = if sql.ends_with("LIMIT 0") || sql.contains("WHERE false") {
            "[]"
        } else {
            r#"[["1","Austria"],["2",null]]"#
        };
        (
            "200 OK",
            format!(
                r#"{{"results":[{{"fields":[{{"name":"id","dataTypeID":23}},{{"name":"country","dataTypeID":25}}],"rows":{rows},"command":"SELECT","rowAsArray":true}}]}}"#
            ),
        )
    } else {
        ("400 Bad Request", r#"{"code":"22023"}"#.to_owned())
    };
    write!(
        stream,
        "HTTP/1.1 {status}\r\n{cors}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
        response.len()
    )
}

fn main() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    println!("{}", listener.local_addr()?.port());
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            thread::spawn(move || serve(stream));
        }
    });
    io::copy(&mut io::stdin(), &mut io::sink())?;
    Ok(())
}
