//! Debug HTTP handlers for owned partitions and per-shard stats.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/debug_http.go

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{header, Response, StatusCode};

use crate::tracker_store::ShardStats;

pub struct PartitionsPageContents {
    pub now: SystemTime,
    pub static_root: String,
    pub instance_id: String,
    pub partitions: Vec<i32>,
}

pub struct PartitionPageContents {
    pub now: SystemTime,
    pub static_root: String,
    pub instance_id: String,
    pub partition: i32,
    pub tenant: String,
    pub shards: Vec<ShardStats>,
}

fn format_now(now: SystemTime) -> String {
    let d = now.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO);
    let secs = d.as_secs();
    let millis = d.subsec_millis();
    let days = secs / 86400;
    let rem = secs % 86400;
    let (hour, min, sec) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let (year, month, day) = civil_from_days(days as i64);
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{min:02}:{sec:02}.{millis:03}")
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn page_head(title: &str, root: &str, extra_style: &str) -> String {
    let mut s = String::from(
        r##"<!DOCTYPE html>
<html class="h-100">
<head>
    <meta charset="UTF-8">
    <meta http-equiv="X-UA-Compatible" content="IE=edge">
    <meta name="viewport" content="width=device-width, initial-scale=1">

    <title>__TITLE__</title>

    <link rel="stylesheet" href="__ROOT__bootstrap-5.1.3.min.css">
    <link rel="stylesheet" href="__ROOT__bootstrap-icons-1.8.1.css">
    <link rel="stylesheet" href="__ROOT__mimir-styles.css">
    <script src="__ROOT__bootstrap-5.1.3.bundle.min.js"><\/script>
"##,
    );
    if !extra_style.is_empty() {
        s.push_str("    <style>\n");
        s.push_str(extra_style);
        s.push_str("    </style>\n");
    }
    s.push_str(
        r##"</head>
<body class="d-flex flex-column h-100">
<main class="flex-shrink-0">
    <div class="container">
        <div class="header row border-bottom py-3 flex-column-reverse flex-sm-row">
            <div class="col-12 col-sm-9 text-center text-sm-start">
                <h1>__TITLE__</h1>
            </div>
            <div class="col-12 col-sm-3 text-center text-sm-end mb-3 mb-sm-0">
                <img alt="Mimir logo" class="mimir-brand" src="__ROOT__mimir-icon.png">
            </div>
        </div>
        <div class="row my-3">
            <div class="col-12">
"##,
    );
    s.replace("__TITLE__", title).replace("__ROOT__", root)
}

fn page_footer(now: SystemTime) -> String {
    let mut s = String::from(
        r##"            </div>
        </div>
    </div>
</main>
<footer class="footer mt-auto py-3 bg-light">
    <div class="container">
        <small class="text-muted">Status @ __NOW__</small>
    </div>
</footer>
"##,
    );
    s = s.replace("__NOW__", &format_now(now));
    s.push_str("</body>\n</html>");
    s
}

pub fn render_partitions_page(c: &PartitionsPageContents) -> String {
    let mut out = page_head("Usage-tracker: Partitions", &c.static_root, "");
    if c.partitions.is_empty() {
        out.push_str(&format!(
            "                <div class=\"alert alert-info\" role=\"alert\">Instance <span class=\"font-monospace\">{}</span> does not currently own any partition.</div>\n",
            html_escape(&c.instance_id)
        ));
    } else {
        out.push_str(&format!(
            "                <p>Instance <span class=\"font-monospace\">{}</span> owns <strong>{}</strong> partition(s).</p>\n",
            html_escape(&c.instance_id),
            c.partitions.len()
        ));
        out.push_str(
            r##"                <div class="table-responsive">
                    <table class="table table-bordered table-hover table-striped">
                        <thead>
                        <tr>
                            <th>Partition</th>
                            <th class="fit-width">Actions</th>
                        </tr>
                        </thead>
                        <tbody>
"##,
        );
        for p in &c.partitions {
            out.push_str(&format!(
                "                            <tr>\n                                <td class=\"align-middle font-monospace small\">{p}</td>\n                                <td class=\"fit-width\">\n                                    <a href=\"partitions/{p}\" class=\"text-decoration-none text-nowrap\">\n                                        <i class=\"bi bi-table\"></i> Tracker store\n                                    </a>\n                                </td>\n                            </tr>\n"
            ));
        }
        out.push_str(
            r##"                        </tbody>
                    </table>
                </div>
"##,
        );
    }
    out.push_str(&page_footer(c.now));
    out
}

pub fn render_partition_page(c: &PartitionPageContents) -> String {
    let style = r##"        th.sortable { cursor: pointer; user-select: none; white-space: nowrap; }
        th.sortable .sort-indicator { opacity: 0.3; }
        th.sortable.sorted .sort-indicator { opacity: 1; }
"##;
    let mut out = page_head(
        &format!("Usage-tracker: Partition {}", c.partition),
        &c.static_root,
        style,
    );
    out.push_str(
        &r##"                <p><a href="../partitions" class="text-decoration-none">&larr; All partitions</a></p>
                <p class="text-muted">Served by instance <span class="font-monospace">__INSTANCE__</span>.</p>

"##
        .replace("__INSTANCE__", &html_escape(&c.instance_id)),
    );
    if !c.tenant.is_empty() {
        out.push_str(&format!(
            r##"                <div class="alert alert-secondary d-flex justify-content-between align-items-center" role="alert">
                    <span>Showing only tenant <strong class="font-monospace">{}</strong>.</span>
                    <a href="{}" class="btn btn-sm btn-outline-secondary">Show all tenants</a>
                </div>

"##,
            html_escape(&c.tenant),
            c.partition
        ));
    }
    if c.shards.is_empty() {
        if c.tenant.is_empty() {
            out.push_str(
                r##"                <div class="alert alert-info" role="alert">
                    This partition's tracker store has no tenants.
                </div>
"##,
            );
        } else {
            out.push_str(&format!(
                r##"                <div class="alert alert-info" role="alert">
                    Tenant <strong class="font-monospace">{}</strong> has no tracked series in this partition.
                </div>
"##,
                html_escape(&c.tenant)
            ));
        }
    } else {
        if c.tenant.is_empty() {
            out.push_str(&format!(
                r##"                <div class="row mb-3 align-items-center">
                    <div class="col-12 col-sm-6">
                        <input type="text" id="filter" class="form-control" placeholder="Filter by tenant…" autocomplete="off">
                    </div>
                    <div class="col-12 col-sm-6 text-sm-end">
                        <small class="text-muted"><span id="visible-rows">{n}</span> / {n} rows</small>
                    </div>
                </div>

"##,
                n = c.shards.len()
            ));
        }
        out.push_str(
            r##"                <div class="table-responsive">
                    <table class="table table-bordered table-hover table-striped" id="shards-table">
                        <thead>
                        <tr>
                            <th class="sortable" data-col="0" data-type="str" role="button" title="Sort by tenant">
                                <span class="text-nowrap">Tenant <i class="bi bi-arrow-down-up sort-indicator"></i></span>
                            </th>
                            <th class="sortable fit-width" data-col="1" data-type="num" role="button" title="Sort by shard">
                                <span class="text-nowrap">Shard <i class="bi bi-arrow-down-up sort-indicator"></i></span>
                            </th>
                            <th class="sortable fit-width" data-col="2" data-type="num" role="button" title="Sort by resident">
                                <span class="text-nowrap">Resident <i class="bi bi-arrow-down-up sort-indicator"></i></span>
                            </th>
                            <th class="sortable fit-width" data-col="3" data-type="num" role="button" title="Sort by spilled">
                                <span class="text-nowrap">Spilled <i class="bi bi-arrow-down-up sort-indicator"></i></span>
                            </th>
                            <th class="sortable fit-width" data-col="4" data-type="num" role="button" title="Sort by limit">
                                <span class="text-nowrap">Limit <i class="bi bi-arrow-down-up sort-indicator"></i></span>
                            </th>
                            <th class="sortable fit-width" data-col="5" data-type="num" role="button" title="Sort by length">
                                <span class="text-nowrap">Length <i class="bi bi-arrow-down-up sort-indicator"></i></span>
                            </th>
                            <th class="sortable fit-width" data-col="6" data-type="num" role="button" title="Sort by rehashes">
                                <span class="text-nowrap">Rehashes <i class="bi bi-arrow-down-up sort-indicator"></i></span>
                            </th>
                        </tr>
                        </thead>
                        <tbody>
"##,
        );
        for s in &c.shards {
            out.push_str(&format!(
                r##"                            <tr data-tenant-row="{tenant}">
                                <td class="align-middle font-monospace small">{tenant}
                                    <a href="?tenant={tenant}" class="text-decoration-none ms-1" title="Show only this tenant">
                                        <i class="bi bi-search"></i>
                                    </a>
                                </td>
                                <td class="align-middle font-monospace small fit-width">{shard}</td>
                                <td class="align-middle font-monospace small fit-width">{resident}</td>
                                <td class="align-middle font-monospace small fit-width">{spilled}</td>
                                <td class="align-middle font-monospace small fit-width">{limit}</td>
                                <td class="align-middle font-monospace small fit-width">{length}</td>
                                <td class="align-middle font-monospace small fit-width">{rehashes}</td>
                            </tr>
"##,
                tenant = html_escape(&s.tenant),
                shard = s.shard,
                resident = s.stats.resident,
                spilled = s.stats.spilled,
                limit = s.stats.limit,
                length = s.stats.length,
                rehashes = s.stats.rehashes,
            ));
        }
        out.push_str(
            r##"                        </tbody>
                    </table>
                </div>
"##,
        );
    }
    out.push_str(&page_footer(c.now));
    out.push_str(
        r##"<script type="text/javascript">
    var tooltipTriggerList = [].slice.call(document.querySelectorAll('[data-bs-toggle="tooltip"]'));
    tooltipTriggerList.forEach(function (el) { new bootstrap.Tooltip(el); });

    var filterInput = document.getElementById('filter');
    if (filterInput) {
        var shardRows = [].slice.call(document.querySelectorAll('#shards-table tbody tr'));
        var rowCounter = document.getElementById('visible-rows');
        var applyFilter = function () {
            var q = filterInput.value.trim().toLowerCase();
            var visible = 0;
            shardRows.forEach(function (row) {
                var tenant = row.getAttribute('data-tenant-row').toLowerCase();
                var show = q === '' || tenant.indexOf(q) !== -1;
                row.style.display = show ? '' : 'none';
                if (show) { visible++; }
            });
            rowCounter.textContent = visible;
        };
        filterInput.addEventListener('input', applyFilter);
    }

    var table = document.getElementById('shards-table');
    if (table) {
        var tbody = table.querySelector('tbody');
        var headers = [].slice.call(table.querySelectorAll('th.sortable'));
        var sortCol = -1, sortDir = 1;
        var cellValue = function (row, col, type) {
            var text = row.children[col].textContent.trim();
            return type === 'num' ? parseFloat(text) : text.toLowerCase();
        };
        var sortBy = function (header) {
            var col = parseInt(header.getAttribute('data-col'), 10);
            var type = header.getAttribute('data-type');
            if (sortCol === col) { sortDir = -sortDir; } else { sortCol = col; sortDir = 1; }
            var rows = [].slice.call(tbody.querySelectorAll('tr'));
            rows.sort(function (a, b) {
                var va = cellValue(a, col, type), vb = cellValue(b, col, type);
                if (va < vb) { return -sortDir; }
                if (va > vb) { return sortDir; }
                return 0;
            });
            rows.forEach(function (r) { tbody.appendChild(r); });
            headers.forEach(function (h) {
                var indicator = h.querySelector('.sort-indicator');
                if (h === header) {
                    h.classList.add('sorted');
                    indicator.className = 'bi sort-indicator ' + (sortDir === 1 ? 'bi-sort-down-alt' : 'bi-sort-up-alt');
                } else {
                    h.classList.remove('sorted');
                    indicator.className = 'bi bi-arrow-down-up sort-indicator';
                }
            });
        };
        headers.forEach(function (h) {
            h.addEventListener('click', function () { sortBy(h); });
        });
    }
<\/script>
</body>
</html>"##,
    );
    out
}

pub fn html_response(body: String) -> Response<Body> {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .body(Body::from(body))
        .unwrap_or_else(|_| Response::new(Body::from("internal error")))
}

pub fn json_response(value: serde_json::Value) -> Response<Body> {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(value.to_string()))
        .unwrap_or_else(|_| Response::new(Body::from("{}")))
}

pub fn error_response(status: StatusCode, message: String) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(message))
        .unwrap_or_else(|_| Response::new(Body::from("internal error")))
}

fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}
