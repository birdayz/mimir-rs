use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use mimirtool::client::backfill::{BlockMeta, ThanosMeta, TSDB_VERSION_1};
use mimirtool::commands::backfill::BackfillCommand;
use ulid::Ulid;

struct TestServer {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
}

impl TestServer {
    fn start(expected_requests: usize) -> Self {
        Self::start_with(expected_requests, None)
    }

    fn start_with(expected_requests: usize, start_response: Option<(&'static str, &'static str)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let thread_requests = Arc::clone(&requests);
        thread::spawn(move || {
            for stream in listener.incoming().take(expected_requests) {
                match stream {
                    Ok(mut stream) => handle_request(&mut stream, &thread_requests, start_response),
                    Err(_) => return,
                }
            }
        });
        Self { url, requests }
    }

    fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }
}

fn handle_request(
    stream: &mut TcpStream,
    requests: &Arc<Mutex<Vec<String>>>,
    start_response: Option<(&'static str, &'static str)>,
) {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end;
    loop {
        let read = stream.read(&mut chunk).unwrap_or(0);
        if read == 0 {
            return;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            header_end = position + 4;
            break;
        }
    }

    let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let mut request_line = lines.next().unwrap_or_default().split_whitespace();
    request_line.next();
    let target = request_line.next().unwrap_or_default();
    let path = target.split('?').next().unwrap_or_default().to_string();
    let content_length = lines
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while buffer.len() < header_end + content_length {
        let read = stream.read(&mut chunk).unwrap_or(0);
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }

    let (status_line, body): (&str, &[u8]) = match start_response {
        Some((status_line, body)) if path.ends_with("/start") => (status_line, body.as_bytes()),
        _ if path.ends_with("/check") => ("200 OK", br#"{"result":"complete"}"#),
        _ => ("200 OK", b""),
    };
    let response = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    requests.lock().unwrap().push(path);
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}

fn write_block(block_dir: &Path, block_id: Ulid) {
    std::fs::create_dir_all(block_dir.join("chunks")).unwrap();
    let meta = BlockMeta {
        ulid: block_id,
        version: TSDB_VERSION_1,
        thanos: ThanosMeta {
            labels: Some(Default::default()),
            ..Default::default()
        },
        ..Default::default()
    };
    std::fs::write(
        block_dir.join("meta.json"),
        serde_json::to_vec(&meta).unwrap(),
    )
    .unwrap();
    std::fs::write(block_dir.join("index"), b"index").unwrap();
}

// Upstream: pkg/mimirtool/commands/backfill_test.go::TestBackfill_BlockDirWithTrailingSlash
#[allow(non_snake_case)]
#[test]
fn TestBackfill_BlockDirWithTrailingSlash() {
    let block_id = Ulid::from_parts(1000, 0);
    let temp = tempfile::tempdir().unwrap();
    let block_dir = temp.path().join(block_id.to_string());
    write_block(&block_dir, block_id);

    let server = TestServer::start(4);
    let command = BackfillCommand {
        address: server.url.clone(),
        id: "test".to_string(),
        sleep_time: Duration::from_millis(0),
        ..Default::default()
    };
    let block_dir_with_trailing_slash = format!("{}/", block_dir.display());

    command.run(&[block_dir_with_trailing_slash]).unwrap();

    let block_path = format!("/api/v1/upload/block/{block_id}");
    assert_eq!(
        vec![
            format!("{block_path}/start"),
            format!("{block_path}/files"),
            format!("{block_path}/finish"),
            format!("{block_path}/check"),
        ],
        server.requests()
    );
}

// 409 on /start (block already uploaded) is counted as already_exists, not a failure.
#[test]
fn backfill_conflict_on_start_is_not_an_error() {
    let block_id = Ulid::from_parts(2000, 0);
    let temp = tempfile::tempdir().unwrap();
    let block_dir = temp.path().join(block_id.to_string());
    write_block(&block_dir, block_id);

    let server = TestServer::start_with(1, Some(("409 Conflict", "")));
    let command = BackfillCommand {
        address: server.url.clone(),
        id: "test".to_string(),
        sleep_time: Duration::from_millis(0),
        ..Default::default()
    };

    command
        .run(&[block_dir.display().to_string()])
        .expect("409 on block start must not fail the command");

    assert_eq!(
        vec![format!("/api/v1/upload/block/{block_id}/start")],
        server.requests()
    );
}

// A 422 whose body equals the conflict message is a rejected upload, not an already-existing block.
#[test]
fn backfill_validation_error_with_conflict_text_is_a_failure() {
    let block_id = Ulid::from_parts(3000, 0);
    let temp = tempfile::tempdir().unwrap();
    let block_dir = temp.path().join(block_id.to_string());
    write_block(&block_dir, block_id);

    let server = TestServer::start_with(
        1,
        Some((
            "422 Unprocessable Entity",
            "conflict with current state of target resource",
        )),
    );
    let command = BackfillCommand {
        address: server.url.clone(),
        id: "test".to_string(),
        sleep_time: Duration::from_millis(0),
        ..Default::default()
    };

    let err = command
        .run(&[block_dir.display().to_string()])
        .expect_err("422 on block start must fail the command");
    assert!(err.to_string().contains("blocks failed to upload 1 block(s)"), "{err}");
}

fn parse_logfmt_field(line: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}=");
    let rest = line.split_once(&prefix)?.1;
    if let Some(quoted) = rest.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = quoted.chars();
        while let Some(ch) = chars.next() {
            match ch {
                '\\' => {
                    if let Some(esc) = chars.next() {
                        out.push(esc);
                    }
                }
                '"' => return Some(out),
                _ => out.push(ch),
            }
        }
        Some(out)
    } else {
        Some(rest.split_whitespace().next().unwrap_or("").to_string())
    }
}

#[test]
fn backfill_cli_logs_original_path_argument() {
    let block_id = Ulid::from_parts(4000, 0);
    let temp = tempfile::tempdir().unwrap();
    // Include a space in the parent directory so logfmt quotes the path value, and a trailing
    // slash on the CLI argument to verify filepath.Clean parity with upstream backfill.go.
    let block_dir = temp.path().join("with space").join(block_id.to_string());
    write_block(&block_dir, block_id);
    let block_dir_clean = block_dir.display().to_string();
    let block_dir_arg = format!("{block_dir_clean}/");

    // start, files(index), finish, check
    let server = TestServer::start(4);
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_mimirtool"))
        .args([
            "backfill",
            "--address",
            &server.url,
            "--id",
            "test",
            "--sleep-time",
            "1ms",
            &block_dir_arg,
        ])
        .output()
        .expect("run mimirtool backfill");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "mimirtool backfill failed (status={:?}): {stderr}",
        output.status
    );

    for expected_msg in [
        r#"msg="making request to start block upload""#,
        r#"msg="uploading block file""#,
        r#"msg="block uploaded successfully""#,
    ] {
        let line = stderr
            .lines()
            .find(|line| line.contains(expected_msg))
            .unwrap_or_else(|| panic!("missing {expected_msg} log in stderr: {stderr}"));
        assert_eq!(
            parse_logfmt_field(line, "path").as_deref(),
            Some(block_dir_clean.as_str()),
            "expected cleaned path {block_dir_clean:?} in log: {line}"
        );
        assert_eq!(
            parse_logfmt_field(line, "block").as_deref(),
            Some(block_id.to_string().as_str()),
            "expected block {block_id} in log: {line}"
        );
    }
}
