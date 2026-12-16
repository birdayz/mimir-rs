use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct CapturedRequest {
    pub method: String,
    pub path: String,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl CapturedRequest {
    pub fn header(&self, name: &str) -> String {
        self.headers
            .get(&name.to_ascii_lowercase())
            .cloned()
            .unwrap_or_default()
    }
}

pub struct TestServer {
    pub url: String,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    status: Arc<Mutex<u16>>,
    body: Arc<Mutex<Vec<u8>>>,
    script: Script,
    body_delays: Arc<Mutex<VecDeque<Duration>>>,
    shutdown: Arc<Mutex<bool>>,
}

/// Per-request responses (status, body, delay before answering) consumed in arrival order before
/// falling back to the fixed status and body.
type Script = Arc<Mutex<VecDeque<(u16, Vec<u8>, Duration)>>>;

impl TestServer {
    pub fn start(status: u16, body: impl Into<Vec<u8>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let status = Arc::new(Mutex::new(status));
        let body = Arc::new(Mutex::new(body.into()));
        let script: Script = Arc::new(Mutex::new(VecDeque::new()));
        let body_delays = Arc::new(Mutex::new(VecDeque::new()));
        let shutdown = Arc::new(Mutex::new(false));
        let reqs = requests.clone();
        let scr = script.clone();
        let delays = body_delays.clone();
        let stat = status.clone();
        let bod = body.clone();
        let shut = shutdown.clone();
        thread::spawn(move || {
            listener.set_nonblocking(true).ok();
            loop {
                if *shut.lock().unwrap() {
                    break;
                }
                match listener.accept() {
                    Ok((stream, _)) => {
                        let reqs = reqs.clone();
                        let stat = stat.clone();
                        let bod = bod.clone();
                        let scr = scr.clone();
                        let delays = delays.clone();
                        thread::spawn(move || {
                            handle_connection(stream, reqs, stat, bod, scr, delays)
                        });
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            url: format!("http://{addr}"),
            requests,
            status,
            body,
            script,
            body_delays,
            shutdown,
        }
    }

    /// Per-request pause between the response headers and the body, consumed in arrival order.
    pub fn set_body_delays(&self, delays: Vec<Duration>) {
        *self.body_delays.lock().unwrap() = delays.into();
    }

    pub fn set_script(&self, responses: Vec<(u16, Vec<u8>, Duration)>) {
        *self.script.lock().unwrap() = responses.into();
    }

    pub fn set_status(&self, status: u16) {
        *self.status.lock().unwrap() = status;
    }

    pub fn set_body(&self, body: impl Into<Vec<u8>>) {
        *self.body.lock().unwrap() = body.into();
    }

    pub fn requests(&self) -> Vec<CapturedRequest> {
        self.requests.lock().unwrap().clone()
    }

    pub fn wait_for_requests(&self, count: usize) -> Vec<CapturedRequest> {
        let start = Instant::now();
        loop {
            let reqs = self.requests();
            if reqs.len() >= count {
                return reqs;
            }
            if start.elapsed() > Duration::from_secs(10) {
                return reqs;
            }
            thread::sleep(Duration::from_millis(2));
        }
    }

    pub fn clear(&self) {
        self.requests.lock().unwrap().clear();
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        *self.shutdown.lock().unwrap() = true;
    }
}

fn handle_connection(
    mut stream: TcpStream,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    status: Arc<Mutex<u16>>,
    body: Arc<Mutex<Vec<u8>>>,
    script: Script,
    body_delays: Arc<Mutex<VecDeque<Duration>>>,
) {
    stream.set_read_timeout(Some(Duration::from_secs(10))).ok();
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let separator = [13u8, 10, 13, 10];
    let header_end;
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => return,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = find_subsequence(&buf, &separator) {
                    header_end = pos + separator.len();
                    break;
                }
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(_) => return,
        }
    }
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();
    let mut headers = HashMap::new();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let value = v.trim().to_string();
            if key == "content-length" {
                content_length = value.parse().unwrap_or(0);
            }
            headers.insert(key, value);
        }
    }
    let mut body_bytes = buf[header_end..].to_vec();
    while body_bytes.len() < content_length {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => body_bytes.extend_from_slice(&chunk[..n]),
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(_) => break,
        }
    }
    body_bytes.truncate(content_length);
    requests.lock().unwrap().push(CapturedRequest {
        method,
        path,
        headers,
        body: body_bytes,
    });

    let scripted = script.lock().unwrap().pop_front();
    let (status, response_body) = match scripted {
        Some((status, body, delay)) => {
            thread::sleep(delay);
            (status, body)
        }
        None => (*status.lock().unwrap(), body.lock().unwrap().clone()),
    };
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        405 => "Method Not Allowed",
        501 => "Not Implemented",
        500 => "Internal Server Error",
        _ => "Status",
    };
    let mut response = Vec::new();
    response.extend_from_slice(format!("HTTP/1.1 {status} {reason}").as_bytes());
    response.extend_from_slice(&separator[..2]);
    response.extend_from_slice(format!("Content-Length: {}", response_body.len()).as_bytes());
    response.extend_from_slice(&separator[..2]);
    response.extend_from_slice(b"Content-Type: application/json");
    response.extend_from_slice(&separator[..2]);
    response.extend_from_slice(b"Connection: close");
    response.extend_from_slice(&separator);
    let _ = stream.write_all(&response);
    let _ = stream.flush();
    if let Some(delay) = body_delays.lock().unwrap().pop_front() {
        thread::sleep(delay);
    }
    let _ = stream.write_all(&response_body);
    let _ = stream.flush();
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}
