//! Alertmanager status and ring HTTP pages.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertmanager_http.go

use self::alertmanager_http_template::{ring_status_page, status_page};

pub const STATUS_NOT_RUNNING: &str = "Alertmanager is not running yet.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub body: String,
}

pub fn write_ring_status_message(message: &str) -> HttpResponse {
    HttpResponse {
        status: 200,
        body: ring_status_page(message),
    }
}

pub fn ring_handler(state: &str, running: bool) -> HttpResponse {
    if !running {
        return write_ring_status_message(STATUS_NOT_RUNNING);
    }
    write_ring_status_message(state)
}

pub fn status_handler(state: &str) -> HttpResponse {
    HttpResponse {
        status: 200,
        body: status_page(state),
    }
}

mod alertmanager_http_template {
    pub fn ring_status_page(message: &str) -> String {
        format!(
            "<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Alertmanager Ring</title>\n</head>\n<body>\n<h1>Alertmanager Ring</h1>\n<p>{message}</p>\n</body>\n</html>"
        )
    }

    pub fn status_page(state: &str) -> String {
        format!(
            "<!doctype html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Alertmanager Status</title>\n</head>\n<body>\n<h1>Alertmanager Status: {state}</h1>\n</body>\n</html>\n"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Upstream: pkg/alertmanager/alertmanager_http_test.go::TestMultitenantAlertmanager_GetStatusHandler
    #[test]
    fn test_multitenant_alertmanager_get_status_handler() {
        let resp = status_handler("Running");
        assert_eq!(resp.status, 200);
        assert!(resp.body.contains("Alertmanager Status: Running"));
    }
}
