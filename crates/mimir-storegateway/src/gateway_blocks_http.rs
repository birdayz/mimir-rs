//! Ported from github.com/grafana/mimir/pkg/storegateway/gateway_blocks_http.go

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_storage::shipper::{BlockMeta, DeletionMark, NoCompactMark, NoCompactReason};
use mimir_storage::tsdb_blocks::bucketindex::{read_index, INDEX_COMPRESSED_FILENAME};
use ulid::Ulid;

use crate::gateway::BucketStores;

pub const BLOCKS_SOURCE_BUCKET_INDEX: &str = "bucket-index";
pub const BLOCKS_SOURCE_BUCKET_SCAN: &str = "bucket-scan";
pub const BLOCKS_PAGE_DEFAULT_PAGE_SIZE: usize = 100;
pub const BLOCKS_PAGE_MAX_DETAIL_BLOCKS: usize = 1000;

#[derive(Clone, Debug, Default)]
pub struct BlocksPageRequest {
    pub query: HashMap<String, Vec<String>>,
    pub accept: String,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct BlocksPageTimeFilter {
    pub input: String,
    pub time: Option<SystemTime>,
}

impl BlocksPageTimeFilter {
    pub fn is_set(&self) -> bool {
        self.time.is_some()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct BlocksPageOptions {
    pub show_deleted: bool,
    pub show_sources: bool,
    pub show_parents: bool,
    pub split_count: usize,
    pub block_id: String,
    pub min_time: BlocksPageTimeFilter,
    pub max_time: BlocksPageTimeFilter,
    pub created_after: BlocksPageTimeFilter,
    pub created_before: BlocksPageTimeFilter,
    pub min_compaction_level: i32,
    pub max_compaction_level: i32,
    pub scan_bucket: bool,
    pub show_details: bool,
    pub show_no_compact: bool,
    pub page: usize,
    pub page_size: usize,
}

impl Default for BlocksPageOptions {
    fn default() -> Self {
        Self {
            show_deleted: false,
            show_sources: false,
            show_parents: false,
            split_count: 0,
            block_id: String::new(),
            min_time: BlocksPageTimeFilter::default(),
            max_time: BlocksPageTimeFilter::default(),
            created_after: BlocksPageTimeFilter::default(),
            created_before: BlocksPageTimeFilter::default(),
            min_compaction_level: 0,
            max_compaction_level: 0,
            scan_bucket: false,
            show_details: false,
            show_no_compact: false,
            page: 1,
            page_size: BLOCKS_PAGE_DEFAULT_PAGE_SIZE,
        }
    }
}

impl BlocksPageOptions {
    pub fn needs_block_details(&self) -> bool {
        self.show_details || self.show_sources || self.show_parents
    }

    pub fn total_pages(&self, matched: usize) -> usize {
        if self.page_size == 0 {
            return 1;
        }
        1.max(matched.div_ceil(self.page_size))
    }

    pub fn page_blocks(&self, matched: &[BlockMeta], page: usize) -> Vec<BlockMeta> {
        if self.page_size == 0 {
            return matched.to_vec();
        }
        let start = ((page.saturating_sub(1)) * self.page_size).min(matched.len());
        matched[start..(start + self.page_size).min(matched.len())].to_vec()
    }
}

#[derive(Clone, Debug, Default)]
pub struct BlocksPageData {
    pub metas: Vec<BlockMeta>,
    pub delete_marks: HashMap<Ulid, DeletionMark>,
    pub no_compact_marks: HashMap<Ulid, NoCompactMark>,
    pub source: String,
    pub metas_are_complete: bool,
    pub index_updated_at: Option<SystemTime>,
    pub blocks_read: usize,
}

impl BlocksPageData {
    pub fn count_deleted_blocks(&self) -> usize {
        self.metas
            .iter()
            .filter(|m| {
                self.delete_marks
                    .get(&m.ulid)
                    .is_some_and(|d| d.deletion_time != 0)
            })
            .count()
    }
}

#[derive(Clone, Debug)]
pub struct BlocksPageLink {
    pub label: String,
    pub url: String,
    pub enabled: bool,
    pub current: bool,
}

#[derive(Clone, Debug)]
pub struct RichMeta {
    pub meta: BlockMeta,
    pub deleted_time: Option<i64>,
    pub split_id: Option<i32>,
}

#[derive(Clone, Debug, Default)]
pub struct FormattedBlockData {
    pub ulid: String,
    pub ulid_time: String,
    pub split_id: Option<i32>,
    pub min_time: String,
    pub max_time: String,
    pub duration: String,
    pub deleted_time: String,
    pub compaction_level: i32,
    pub block_size: String,
    pub labels: String,
    pub out_of_order: bool,
    pub no_compact_details: Vec<String>,
    pub sources: Vec<String>,
    pub parents: Vec<String>,
    pub num_series: u64,
    pub num_samples: u64,
    pub num_chunks: u64,
}

#[derive(Clone, Debug)]
pub struct BlocksPageContents {
    pub now: SystemTime,
    pub tenant: String,
    pub rich_metas: Vec<RichMeta>,
    pub formatted_blocks: Vec<FormattedBlockData>,
    pub options: BlocksPageOptions,
    pub source_text: String,
    pub has_details: bool,
    pub has_no_compact_marks: bool,
    pub source: String,
    pub index_updated_at: Option<SystemTime>,
    pub total_blocks: usize,
    pub hidden_deleted_blocks: usize,
    pub matched_blocks: usize,
    pub blocks_read: usize,
    pub shown_from: usize,
    pub shown_to: usize,
    pub page: usize,
    pub total_pages: usize,
    pub page_links: Vec<BlocksPageLink>,
    pub page_size_links: Vec<BlocksPageLink>,
}
fn form_get(form: &HashMap<String, Vec<String>>, name: &str) -> String {
    form.get(name)
        .and_then(|v| v.first())
        .cloned()
        .unwrap_or_default()
}

pub fn parse_blocks_page_options(
    form: &HashMap<String, Vec<String>>,
    now: SystemTime,
    default_page_size: usize,
    default_scan_bucket: bool,
) -> Result<BlocksPageOptions, String> {
    let mut opts = BlocksPageOptions {
        show_deleted: form_get(form, "show_deleted") == "on",
        show_sources: form_get(form, "show_sources") == "on",
        show_parents: form_get(form, "show_parents") == "on",
        block_id: form_get(form, "block_id").trim().to_string(),
        scan_bucket: checkbox(form, "scan_bucket", default_scan_bucket),
        show_details: form_get(form, "show_details") == "on",
        show_no_compact: form_get(form, "show_no_compact") == "on",
        ..Default::default()
    };
    opts.split_count = parse_int(form, "split_count", 0, 0)?;
    opts.min_compaction_level = parse_int(form, "min_compaction_level", 0, 0)? as i32;
    opts.max_compaction_level = parse_int(form, "max_compaction_level", 0, 0)? as i32;
    opts.page = parse_int(form, "page", 1, 1)?;
    opts.page_size = parse_int(form, "page_size", default_page_size, 0)?;
    opts.min_time = parse_blocks_page_time_filter(form, "min_time", now)?;
    opts.max_time = parse_blocks_page_time_filter(form, "max_time", now)?;
    opts.created_after = parse_blocks_page_time_filter(form, "created_after", now)?;
    opts.created_before = parse_blocks_page_time_filter(form, "created_before", now)?;
    Ok(opts)
}

fn checkbox(form: &HashMap<String, Vec<String>>, name: &str, default: bool) -> bool {
    let value = form_get(form, name);
    if value.is_empty() {
        return default;
    }
    value == "on"
}

fn parse_int(
    form: &HashMap<String, Vec<String>>,
    name: &str,
    default: usize,
    min_value: isize,
) -> Result<usize, String> {
    let raw = form_get(form, name);
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(default);
    }
    let value: i64 = raw
        .parse()
        .map_err(|_| format!("invalid {name}: {raw:?} is not a number"))?;
    Ok(value.max(min_value as i64) as usize)
}

pub fn parse_blocks_page_time_filter(
    form: &HashMap<String, Vec<String>>,
    name: &str,
    now: SystemTime,
) -> Result<BlocksPageTimeFilter, String> {
    let raw = form_get(form, name);
    let raw = raw.trim().to_string();
    if raw.is_empty() {
        return Ok(BlocksPageTimeFilter::default());
    }
    if raw == "now" {
        return Ok(BlocksPageTimeFilter {
            input: raw,
            time: Some(now),
        });
    }
    if let Some(offset) = raw.strip_prefix("now-") {
        let duration = parse_prometheus_duration(offset)
            .map_err(|_| format!("invalid {name}: not a valid duration string: {offset:?}"))?;
        return Ok(BlocksPageTimeFilter {
            input: raw,
            time: now.checked_sub(duration),
        });
    }
    let millis = parse_time_millis(&raw)
        .map_err(|_| format!("invalid {name}: cannot parse {raw:?} to a valid timestamp"))?;
    Ok(BlocksPageTimeFilter {
        input: raw,
        time: Some(if millis >= 0 {
            UNIX_EPOCH + Duration::from_millis(millis as u64)
        } else {
            UNIX_EPOCH - Duration::from_millis(millis.unsigned_abs())
        }),
    })
}

fn parse_time_millis(raw: &str) -> Result<i64, ()> {
    if let Ok(v) = raw.parse::<i64>() {
        return Ok(v);
    }
    let dt = chrono::DateTime::parse_from_rfc3339(raw).map_err(|_| ())?;
    Ok(dt.timestamp_millis())
}

pub(crate) fn parse_prometheus_duration(raw: &str) -> Result<Duration, ()> {
    let mut rest = raw;
    let mut total = Duration::ZERO;
    if rest.is_empty() {
        return Err(());
    }
    while !rest.is_empty() {
        let idx = rest
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .ok_or(())?;
        let (num, tail) = rest.split_at(idx);
        let value: f64 = num.parse().map_err(|_| ())?;
        let (unit, tail) = if let Some(t) = tail.strip_prefix("ms") {
            (Duration::from_secs_f64(value / 1000.0), t)
        } else if let Some(t) = tail.strip_prefix('s') {
            (Duration::from_secs_f64(value), t)
        } else if let Some(t) = tail.strip_prefix('m') {
            (Duration::from_secs_f64(value * 60.0), t)
        } else if let Some(t) = tail.strip_prefix('h') {
            (Duration::from_secs_f64(value * 3600.0), t)
        } else if let Some(t) = tail.strip_prefix('d') {
            (Duration::from_secs_f64(value * 86400.0), t)
        } else if let Some(t) = tail.strip_prefix('w') {
            (Duration::from_secs_f64(value * 604800.0), t)
        } else if let Some(t) = tail.strip_prefix('y') {
            (Duration::from_secs_f64(value * 31536000.0), t)
        } else {
            return Err(());
        };
        total = total.checked_add(unit).ok_or(())?;
        rest = tail;
    }
    Ok(total)
}

pub fn filter_blocks(
    opts: &BlocksPageOptions,
    metas: &[BlockMeta],
    delete_marks: &HashMap<Ulid, DeletionMark>,
) -> Vec<BlockMeta> {
    let min_time = opts.min_time.time.map(system_time_to_millis);
    let max_time = opts.max_time.time.map(system_time_to_millis);
    let created_after = opts.created_after.time.map(system_time_to_millis);
    let created_before = opts.created_before.time.map(system_time_to_millis);
    let mut matched = Vec::new();
    for m in metas {
        let deletion_time = delete_marks
            .get(&m.ulid)
            .map(|d| d.deletion_time)
            .unwrap_or(0);
        if !opts.show_deleted && deletion_time != 0 {
            continue;
        }
        if !opts.block_id.is_empty() && !m.ulid.to_string().eq_ignore_ascii_case(&opts.block_id) {
            continue;
        }
        if let Some(min) = min_time {
            if m.min_time < min {
                continue;
            }
        }
        if let Some(max) = max_time {
            if m.max_time > max {
                continue;
            }
        }
        if let Some(after) = created_after {
            if (m.ulid.timestamp_ms() as i64) < after {
                continue;
            }
        }
        if let Some(before) = created_before {
            if (m.ulid.timestamp_ms() as i64) > before {
                continue;
            }
        }
        if m.compaction.level < opts.min_compaction_level {
            continue;
        }
        if opts.max_compaction_level > 0 && m.compaction.level > opts.max_compaction_level {
            continue;
        }
        matched.push(m.clone());
    }
    matched
}

fn system_time_to_millis(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
pub fn blocks_page_source_text(data: &BlocksPageData, now: SystemTime) -> String {
    if data.source != BLOCKS_SOURCE_BUCKET_INDEX {
        return "From a live read of every block in the bucket.".to_string();
    }
    let updated = data.index_updated_at.unwrap_or(UNIX_EPOCH);
    let ago = now.duration_since(updated).unwrap_or_default();
    format!(
        "From the bucket index, written {} ago ({}).",
        go_duration_round_seconds(ago),
        format_rfc3339(updated)
    )
}

fn go_duration_round_seconds(d: Duration) -> String {
    let secs = d.as_secs();
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if h > 0 {
        format!("{h}h{m}m{s}s")
    } else if m > 0 {
        format!("{m}m{s}s")
    } else {
        format!("{s}s")
    }
}

pub fn blocks_page_links(
    query: &HashMap<String, Vec<String>>,
    page: usize,
    total_pages: usize,
) -> Vec<BlocksPageLink> {
    let link = |label: &str, target: usize, enabled: bool| {
        let mut q = query.clone();
        q.insert("page".to_string(), vec![target.to_string()]);
        BlocksPageLink {
            label: label.to_string(),
            url: format!("?{}", encode_query(&q)),
            enabled,
            current: false,
        }
    };
    vec![
        link("first", 1, page > 1),
        link("previous", page.saturating_sub(1), page > 1),
        link("next", page + 1, page < total_pages),
        link("last", total_pages, page < total_pages),
    ]
}

pub fn blocks_page_size_links(
    query: &HashMap<String, Vec<String>>,
    page_size: usize,
) -> Vec<BlocksPageLink> {
    let mut sizes = vec![25usize, 50, 100, 250, 1000];
    if page_size > 0 && !sizes.contains(&page_size) {
        sizes.push(page_size);
        sizes.sort_unstable();
    }
    let link = |label: &str, size: usize| {
        let mut q = query.clone();
        q.insert("page_size".to_string(), vec![size.to_string()]);
        q.remove("page");
        BlocksPageLink {
            label: label.to_string(),
            url: format!("?{}", encode_query(&q)),
            enabled: true,
            current: size == page_size,
        }
    };
    let mut links: Vec<_> = sizes.iter().map(|s| link(&s.to_string(), *s)).collect();
    links.push(link("all", 0));
    links
}

pub(crate) fn encode_query(values: &HashMap<String, Vec<String>>) -> String {
    let mut pairs = Vec::new();
    let mut keys: Vec<_> = values.keys().collect();
    keys.sort();
    for k in keys {
        for v in &values[k] {
            pairs.push(format!("{}={}", url_encode(k), url_encode(v)));
        }
    }
    pairs.join("&")
}

pub(crate) fn url_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            _ => {
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}

pub fn format_time_if_not_zero(t: i64) -> String {
    if t == 0 {
        return String::new();
    }
    match chrono::DateTime::<chrono::Utc>::from_timestamp(t, 0) {
        Some(dt) => dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        None => String::new(),
    }
}

fn format_rfc3339(t: SystemTime) -> String {
    let dt: chrono::DateTime<chrono::Utc> = t.into();
    dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn millis_time(ms: i64) -> SystemTime {
    if ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(ms as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(ms.unsigned_abs())
    }
}

fn labels_string(meta: &BlockMeta) -> String {
    let mut pairs: Vec<_> = meta
        .thanos
        .labels
        .iter()
        .map(|(k, v)| {
            let escaped = v.replace('\\', "\\\\").replace('"', "\\\"");
            format!("{k}=\"{escaped}\"")
        })
        .collect();
    pairs.sort();
    format!("{{{}}}", pairs.join(", "))
}

fn format_block_size(bytes: i64) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}
#[derive(Clone, Debug)]
pub struct BlocksPageResponse {
    pub status: u16,
    pub content_type: String,
    pub body: String,
    pub data: BlocksPageContents,
}

pub fn blocks_handler(
    stores: &BucketStores,
    tenant: &str,
    query: &str,
    accept: &str,
    now: SystemTime,
) -> BlocksPageResponse {
    if tenant.is_empty() {
        return text_response(200, "Tenant ID can't be empty");
    }
    let form = parse_query(query);
    let json_response = accept.contains("application/json");
    let (default_page_size, default_scan_bucket) = if json_response {
        (0, true)
    } else {
        (BLOCKS_PAGE_DEFAULT_PAGE_SIZE, false)
    };
    let opts = match parse_blocks_page_options(&form, now, default_page_size, default_scan_bucket) {
        Ok(o) => o,
        Err(err) => return text_response(400, &err),
    };
    let bucket = &stores.bucket;
    let mut data = match load_blocks_page_data(bucket, tenant, &opts) {
        Ok(d) => d,
        Err(err) => return text_response(200, &format!("Failed to read block metadata: {err}")),
    };
    let matched = filter_blocks(&opts, &data.metas, &data.delete_marks);
    let mut opts = opts;
    if !data.metas_are_complete
        && opts.needs_block_details()
        && (opts.page_size == 0 || opts.page_size > BLOCKS_PAGE_MAX_DETAIL_BLOCKS)
    {
        opts.page_size = BLOCKS_PAGE_MAX_DETAIL_BLOCKS;
    }
    let total_pages = opts.total_pages(matched.len());
    let page = opts.page.min(total_pages);
    let mut page_blocks = opts.page_blocks(&matched, page);

    if !data.metas_are_complete && opts.needs_block_details() {
        match load_meta_files_for_blocks(bucket, tenant, &page_blocks) {
            Ok(details) => {
                data.blocks_read = details.len();
                for block in &mut page_blocks {
                    if let Some(full) = details.get(&block.ulid) {
                        *block = full.clone();
                    }
                }
            }
            Err(err) => {
                return text_response(200, &format!("Failed to read block metadata: {err}"));
            }
        }
    }

    let mut formatted = Vec::new();
    let mut rich = Vec::new();
    for m in &page_blocks {
        let split_id = if opts.split_count > 0 {
            Some((mimir_storage::hash_block_id(m.ulid) as usize % opts.split_count) as i32)
        } else {
            None
        };
        if json_response {
            let deleted_at = data
                .delete_marks
                .get(&m.ulid)
                .map(|d| d.deletion_time.saturating_mul(1000));
            rich.push(RichMeta {
                meta: m.clone(),
                deleted_time: deleted_at,
                split_id,
            });
        } else {
            let no_compact_details = data
                .no_compact_marks
                .get(&m.ulid)
                .map(|mark| {
                    vec![
                        format!("Time: {}", format_time_if_not_zero(mark.no_compact_time)),
                        format!("Reason: {}", no_compact_reason(mark)),
                    ]
                })
                .unwrap_or_default();
            let parents = m
                .compaction
                .parents
                .iter()
                .map(|p| p.ulid.to_string())
                .collect();
            let sources = m.compaction.sources.iter().map(|s| s.to_string()).collect();
            formatted.push(FormattedBlockData {
                ulid: m.ulid.to_string(),
                ulid_time: format_rfc3339(millis_time(m.ulid.timestamp_ms() as i64)),
                split_id,
                min_time: format_rfc3339(millis_time(m.min_time)),
                max_time: format_rfc3339(millis_time(m.max_time)),
                duration: go_duration_round_seconds(Duration::from_millis(
                    (m.max_time - m.min_time).max(0) as u64,
                )),
                deleted_time: format_time_if_not_zero(
                    data.delete_marks
                        .get(&m.ulid)
                        .map(|d| d.deletion_time)
                        .unwrap_or(0),
                ),
                compaction_level: m.compaction.level,
                block_size: if data.metas_are_complete || opts.needs_block_details() {
                    format_block_size(m.block_bytes())
                } else {
                    String::new()
                },
                labels: labels_string(m),
                out_of_order: m.is_out_of_order(),
                no_compact_details,
                sources,
                parents,
                num_series: m.stats.num_series,
                num_samples: m.stats.num_samples,
                num_chunks: m.stats.num_chunks,
            });
        }
    }

    let hidden_deleted = if opts.show_deleted {
        0
    } else {
        data.count_deleted_blocks()
    };
    let (shown_from, shown_to) = if matched.is_empty() {
        (0, 0)
    } else if opts.page_size == 0 {
        (1, matched.len())
    } else {
        (
            (page - 1) * opts.page_size + 1,
            (page * opts.page_size).min(matched.len()),
        )
    };
    let contents = BlocksPageContents {
        now,
        tenant: tenant.to_string(),
        rich_metas: rich,
        formatted_blocks: formatted,
        options: opts.clone(),
        source_text: blocks_page_source_text(&data, now),
        has_details: data.metas_are_complete || opts.needs_block_details(),
        has_no_compact_marks: !data.no_compact_marks.is_empty(),
        source: data.source.clone(),
        index_updated_at: data.index_updated_at,
        total_blocks: data.metas.len(),
        hidden_deleted_blocks: hidden_deleted,
        matched_blocks: matched.len(),
        blocks_read: data.blocks_read,
        shown_from,
        shown_to,
        page,
        total_pages,
        page_links: blocks_page_links(&form, page, total_pages),
        page_size_links: blocks_page_size_links(&form, opts.page_size),
    };
    if json_response {
        let body = render_json(&contents);
        BlocksPageResponse {
            status: 200,
            content_type: "application/json".to_string(),
            body,
            data: contents,
        }
    } else {
        let body = render_html(&contents);
        BlocksPageResponse {
            status: 200,
            content_type: "text/html; charset=utf-8".to_string(),
            body,
            data: contents,
        }
    }
}
fn text_response(status: u16, body: &str) -> BlocksPageResponse {
    BlocksPageResponse {
        status,
        content_type: "text/plain; charset=utf-8".to_string(),
        body: body.to_string(),
        data: BlocksPageContents {
            now: SystemTime::now(),
            tenant: String::new(),
            rich_metas: Vec::new(),
            formatted_blocks: Vec::new(),
            options: BlocksPageOptions::default(),
            source_text: String::new(),
            has_details: false,
            has_no_compact_marks: false,
            source: String::new(),
            index_updated_at: None,
            total_blocks: 0,
            hidden_deleted_blocks: 0,
            matched_blocks: 0,
            blocks_read: 0,
            shown_from: 0,
            shown_to: 0,
            page: 1,
            total_pages: 1,
            page_links: Vec::new(),
            page_size_links: Vec::new(),
        },
    }
}

pub fn parse_query(query: &str) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let k = form_decode(k);
        let v = form_decode(v);
        out.entry(k).or_default().push(v);
    }
    out
}

pub(crate) fn form_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                    out.push(v);
                    i += 2;
                } else {
                    out.push(b'%');
                }
            }
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn no_compact_reason(mark: &NoCompactMark) -> String {
    match mark.reason {
        NoCompactReason::Manual => "manual",
        NoCompactReason::OutOfOrderChunks => "block-index-out-of-order-chunk",
        NoCompactReason::Critical => "critical",
        NoCompactReason::PostingsOffsetTableTooLarge => "postings-offset-table-too-large",
        NoCompactReason::IndexExceeds64GiB => "index-exceeds-64gib",
        NoCompactReason::SymbolTableTooLarge => "symbol-table-too-large",
        NoCompactReason::Preemptive => "preemptive",
    }
    .to_string()
}

fn load_blocks_page_data(
    bucket: &mimir_storage::BucketClient,
    tenant: &str,
    opts: &BlocksPageOptions,
) -> Result<BlocksPageData, String> {
    if opts.scan_bucket {
        return scan_blocks_from_bucket(bucket, tenant, opts);
    }
    match load_blocks_from_bucket_index(bucket, tenant, opts) {
        Ok(data) => Ok(data),
        Err(err) => {
            if !err.contains("bucket index not found") && !err.contains("bucket index corrupted") {
                return Err(err);
            }
            scan_blocks_from_bucket(bucket, tenant, opts)
        }
    }
}

fn load_blocks_from_bucket_index(
    bucket: &mimir_storage::BucketClient,
    tenant: &str,
    opts: &BlocksPageOptions,
) -> Result<BlocksPageData, String> {
    let idx = block_on(read_index(bucket, tenant)).map_err(|e| e.to_string())?;
    let mut metas = Vec::new();
    for b in &idx.blocks.0 {
        metas.push(b.thanos_meta());
    }
    let mut delete_marks = HashMap::new();
    for mark in &idx.block_deletion_marks.0 {
        delete_marks.insert(mark.id, mark.thanos_deletion_mark());
    }
    let mut data = BlocksPageData {
        metas: sort_blocks(metas),
        delete_marks,
        source: BLOCKS_SOURCE_BUCKET_INDEX.to_string(),
        index_updated_at: Some(millis_time(idx.get_updated_at().saturating_mul(1000))),
        ..Default::default()
    };
    if opts.show_no_compact {
        data.no_compact_marks = load_no_compact_marks(bucket, tenant)?;
    }
    Ok(data)
}

fn scan_blocks_from_bucket(
    bucket: &mimir_storage::BucketClient,
    tenant: &str,
    opts: &BlocksPageOptions,
) -> Result<BlocksPageData, String> {
    let all = block_on(bucket.list_all(tenant)).map_err(|e| e.to_string())?;
    let mut metas = Vec::new();
    let mut delete_marks = HashMap::new();
    let mut no_compact_marks = HashMap::new();
    for name in all {
        let Some(rest) = name.strip_prefix(&format!("{tenant}/")) else {
            continue;
        };
        let mut parts = rest.split('/');
        let Some(first) = parts.next() else {
            continue;
        };
        let Ok(id) = Ulid::from_string(first) else {
            continue;
        };
        let tail = parts.collect::<Vec<_>>().join("/");
        match tail.as_str() {
            "meta.json" => {
                let bytes = block_on(bucket.download(&name)).map_err(|e| e.to_string())?;
                if let Ok(meta) = serde_json::from_slice::<BlockMeta>(&bytes) {
                    metas.push(meta);
                }
            }
            "deletion-mark.json" => {
                let bytes = block_on(bucket.download(&name)).map_err(|e| e.to_string())?;
                if let Ok(mark) = serde_json::from_slice::<DeletionMark>(&bytes) {
                    delete_marks.insert(id, mark);
                }
            }
            "no-compact-mark.json" => {
                let bytes = block_on(bucket.download(&name)).map_err(|e| e.to_string())?;
                if let Ok(mark) = serde_json::from_slice::<NoCompactMark>(&bytes) {
                    no_compact_marks.insert(id, mark);
                }
            }
            _ => {}
        }
    }
    let delete_marks = load_deletion_marks(bucket, tenant)?;
    let no_compact_marks = load_no_compact_marks(bucket, tenant)?;
    if let Some(after) = opts.created_after.time.map(system_time_to_millis) {
        metas.retain(|meta| (meta.ulid.timestamp_ms() as i64) >= after);
    }
    if let Some(before) = opts.created_before.time.map(system_time_to_millis) {
        metas.retain(|meta| (meta.ulid.timestamp_ms() as i64) <= before);
    }
    if !opts.show_deleted {
        metas.retain(|meta| {
            delete_marks
                .get(&meta.ulid)
                .is_none_or(|mark| mark.deletion_time == 0)
        });
    }
    let blocks_read = metas.len();
    Ok(BlocksPageData {
        metas: sort_blocks(metas),
        delete_marks,
        no_compact_marks,
        source: BLOCKS_SOURCE_BUCKET_SCAN.to_string(),
        metas_are_complete: true,
        blocks_read,
        ..Default::default()
    })
}

fn load_meta_files_for_blocks(
    bucket: &mimir_storage::BucketClient,
    tenant: &str,
    metas: &[BlockMeta],
) -> Result<HashMap<Ulid, BlockMeta>, String> {
    let mut out = HashMap::new();
    for meta in metas {
        let key = format!("{tenant}/{}/{}", meta.ulid, mimir_storage::META_FILENAME);
        let bytes = block_on(bucket.download(&key)).map_err(|e| e.to_string())?;
        let full: BlockMeta = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        out.insert(meta.ulid, full);
    }
    Ok(out)
}

fn load_deletion_marks(
    bucket: &mimir_storage::BucketClient,
    tenant: &str,
) -> Result<HashMap<Ulid, DeletionMark>, String> {
    let prefix = format!("{tenant}/markers/");
    let mut out = HashMap::new();
    let all = block_on(bucket.list_all(&prefix)).map_err(|e| e.to_string())?;
    for name in all {
        if !name.ends_with("-deletion-mark.json") {
            continue;
        }
        let base = name.trim_start_matches(&prefix);
        let id_part = base.trim_end_matches("-deletion-mark.json");
        let Ok(id) = Ulid::from_string(id_part) else {
            continue;
        };
        let bytes = block_on(bucket.download(&name)).map_err(|e| e.to_string())?;
        if let Ok(mark) = serde_json::from_slice::<DeletionMark>(&bytes) {
            out.insert(id, mark);
        }
    }
    Ok(out)
}

fn load_no_compact_marks(
    bucket: &mimir_storage::BucketClient,
    tenant: &str,
) -> Result<HashMap<Ulid, NoCompactMark>, String> {
    let prefix = format!("{tenant}/markers/");
    let mut out = HashMap::new();
    let all = block_on(bucket.list_all(&prefix)).map_err(|e| e.to_string())?;
    for name in all {
        if !name.ends_with("-no-compact-mark.json") {
            continue;
        }
        let base = name.trim_start_matches(&prefix);
        let id_part = base.trim_end_matches("-no-compact-mark.json");
        let Ok(id) = Ulid::from_string(id_part) else {
            continue;
        };
        let bytes = block_on(bucket.download(&name)).map_err(|e| e.to_string())?;
        if let Ok(mark) = serde_json::from_slice::<NoCompactMark>(&bytes) {
            out.insert(id, mark);
        }
    }
    Ok(out)
}

fn sort_blocks(mut metas: Vec<BlockMeta>) -> Vec<BlockMeta> {
    metas.sort_by(|a, b| {
        a.min_time
            .cmp(&b.min_time)
            .then_with(|| (a.max_time - a.min_time).cmp(&(b.max_time - b.min_time)))
            .then_with(|| {
                let sa = a.thanos.labels.get("__compactor_shard_id__");
                let sb = b.thanos.labels.get("__compactor_shard_id__");
                match (sa, sb) {
                    (Some(x), Some(y)) if !x.is_empty() && !y.is_empty() && x != y => {
                        shard_cmp(x, y)
                    }
                    _ => a.ulid.timestamp_ms().cmp(&b.ulid.timestamp_ms()),
                }
            })
    });
    metas
}

fn shard_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    let parse = |s: &str| -> Option<(u64, u64)> {
        let parts: Vec<_> = s.split('_').collect();
        if parts.len() != 3 || parts[1] != "of" {
            return None;
        }
        Some((parts[0].parse().ok()?, parts[2].parse().ok()?))
    };
    match (parse(a), parse(b)) {
        (Some((ai, ac)), Some((bi, bc))) => ac.cmp(&bc).then_with(|| ai.cmp(&bi)),
        _ => a.cmp(b),
    }
}

fn block_on<F>(future: F) -> F::Output
where
    F: std::future::Future + Send,
    F::Output: Send,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(future))
        }
        Ok(_) => std::thread::scope(|scope| {
            scope
                .spawn(move || match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt.block_on(future),
                    Err(_) => panic!("failed to build runtime"),
                })
                .join()
                .unwrap_or_else(|e| std::panic::resume_unwind(e))
        }),
        Err(_) => {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt.block_on(future),
                Err(_) => panic!("failed to build runtime"),
            }
        }
    }
}
fn render_json(c: &BlocksPageContents) -> String {
    #[derive(serde::Serialize)]
    struct Out<'a> {
        now: String,
        #[serde(skip_serializing_if = "String::is_empty")]
        tenant: String,
        metas: Vec<Rich<'a>>,
        source: &'a str,
        index_updated_at: String,
        total_blocks: usize,
        matched_blocks: usize,
        blocks_read: usize,
        page: usize,
        page_size: usize,
        total_pages: usize,
    }
    #[derive(serde::Serialize)]
    struct Rich<'a> {
        #[serde(flatten)]
        meta: &'a BlockMeta,
        #[serde(rename = "deletedTime", skip_serializing_if = "Option::is_none")]
        deleted_time: Option<i64>,
        #[serde(rename = "splitId", skip_serializing_if = "Option::is_none")]
        split_id: Option<i32>,
    }
    let metas = c
        .rich_metas
        .iter()
        .map(|r| Rich {
            meta: &r.meta,
            deleted_time: r.deleted_time,
            split_id: r.split_id,
        })
        .collect();
    serde_json::to_string(&Out {
        now: format_rfc3339(c.now),
        tenant: c.tenant.clone(),
        metas,
        source: &c.source,
        index_updated_at: c.index_updated_at.map(format_rfc3339).unwrap_or_default(),
        total_blocks: c.total_blocks,
        matched_blocks: c.matched_blocks,
        blocks_read: c.blocks_read,
        page: c.page,
        page_size: c.options.page_size,
        total_pages: c.total_pages,
    })
    .unwrap_or_else(|_| "{}".to_string())
}

fn render_html(c: &BlocksPageContents) -> String {
    let mut out = String::new();
    out.push_str(
        r#"<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>Store-gateway: bucket tenant blocks</title>
</head>
<body>
"#,
    );
    let _ = writeln!(out, "<h1>Store-gateway: bucket tenant blocks</h1>\n");
    let _ = writeln!(out, "<p>Current time: {}</p>\n", format_rfc3339(c.now));
    let _ = write!(
        out,
        "<p>Showing blocks for tenant: <strong>{}</strong></p>",
        html_escape(&c.tenant)
    );
    let _ = write!(
        out,
        "<form autocomplete=\"off\">\n    <input type=\"hidden\" name=\"page_size\" value=\"{}\">\n",
        c.options.page_size
    );
    let check = |v: bool| if v { "checked" } else { "" };
    let _ = write!(
        out,
        "<input id=\"scan-bucket\" name=\"scan_bucket\" type=\"checkbox\" {}>",
        check(c.options.scan_bucket)
    );
    let _ = write!(
        out,
        "<input id=\"block-id\" name=\"block_id\" type=\"text\" size=\"28\" value=\"{}\">",
        html_escape(&c.options.block_id)
    );
    let _ = write!(
        out,
        "<input id=\"created-after\" name=\"created_after\" type=\"text\" size=\"38\" value=\"{}\">",
        html_escape(&c.options.created_after.input)
    );
    let _ = write!(
        out,
        "<input id=\"created-before\" name=\"created_before\" type=\"text\" size=\"38\" value=\"{}\">",
        html_escape(&c.options.created_before.input)
    );
    let _ = write!(
        out,
        "<input id=\"min-time\" name=\"min_time\" type=\"text\" size=\"38\" value=\"{}\">",
        html_escape(&c.options.min_time.input)
    );
    let _ = write!(
        out,
        "<input id=\"max-time\" name=\"max_time\" type=\"text\" size=\"38\" value=\"{}\">",
        html_escape(&c.options.max_time.input)
    );
    let _ = write!(
        out,
        "<input id=\"show-details\" name=\"show_details\" type=\"checkbox\" {}>",
        check(c.options.show_details)
    );
    let _ = write!(
        out,
        "<input id=\"show-sources\" name=\"show_sources\" type=\"checkbox\" {}>",
        check(c.options.show_sources)
    );
    let _ = write!(
        out,
        "<input id=\"show-parents\" name=\"show_parents\" type=\"checkbox\" {}>",
        check(c.options.show_parents)
    );
    let _ = write!(
        out,
        "<input id=\"show-no-compact\" name=\"show_no_compact\" type=\"checkbox\" {}>",
        check(c.options.show_no_compact)
    );
    let _ = write!(
        out,
        "<input id=\"show-deleted\" name=\"show_deleted\" type=\"checkbox\" {}>",
        check(c.options.show_deleted)
    );
    out.push_str("</form>\n");
    let _ = writeln!(out, "<p>\n    {}\n", html_escape(&c.source_text));
    if c.blocks_read > 0 {
        let _ = writeln!(out, "    Read {} block meta files.\n", c.blocks_read);
    }
    out.push_str("</p>\n<p>\n");
    if c.matched_blocks > 0 {
        let _ = writeln!(out, "    Blocks {}-{}.\n", c.shown_from, c.shown_to);
    } else {
        out.push_str("    No block matches the filters.\n");
    }
    if c.matched_blocks != c.total_blocks {
        let _ = write!(out, "    {} blocks before the filters", c.total_blocks);
        if c.hidden_deleted_blocks > 0 {
            let _ = write!(
                out,
                ", including {} marked for deletion",
                c.hidden_deleted_blocks
            );
        }
        out.push_str(".\n");
    }
    if c.total_pages > 1 {
        let _ = writeln!(out, "    Page {} of {}:\n", c.page, c.total_pages);
        for (i, link) in c.page_links.iter().enumerate() {
            if i > 0 {
                out.push('|');
            }
            if link.enabled {
                let _ = write!(
                    out,
                    "<a href=\"{}\">{}</a>",
                    html_escape(&link.url),
                    html_escape(&link.label)
                );
            } else {
                out.push_str(&html_escape(&link.label));
            }
        }
        out.push('\n');
    }
    out.push_str("</p>\n<p>\n    Blocks per page:\n    ");
    for (i, link) in c.page_size_links.iter().enumerate() {
        if i > 0 {
            out.push('|');
        }
        if link.current {
            let _ = write!(out, "<strong>{}</strong>", html_escape(&link.label));
        } else {
            let _ = write!(
                out,
                "<a href=\"{}\">{}</a>",
                html_escape(&link.url),
                html_escape(&link.label)
            );
        }
    }
    out.push_str("\n</p>\n");

    if !c.formatted_blocks.is_empty() {
        out.push_str("<table class=\"blocks\" border=\"1\" cellpadding=\"5\" style=\"border-collapse: collapse\">\n<thead><tr>\n");
        out.push_str("<th>Block ID</th>\n");
        if c.options.split_count > 0 {
            out.push_str("<th>Split ID</th>");
        }
        out.push_str("<th>ULID Time</th><th>Min Time</th><th>Max Time</th><th>Duration</th>\n");
        if c.options.show_deleted {
            out.push_str("<th>Deletion Time</th>\n");
        }
        out.push_str("<th>Lvl</th>\n");
        if c.has_details {
            out.push_str("<th>Size</th>\n");
        }
        out.push_str("<th>Series</th>\n");
        if c.has_details {
            out.push_str("<th>Samples</th><th>Chunks</th>\n");
        }
        out.push_str("<th>Labels</th><th>OOO</th>\n");
        if c.has_no_compact_marks {
            out.push_str("<th>No Compact</th>\n");
        }
        if c.options.show_sources {
            out.push_str("<th>Sources</th>\n");
        }
        if c.options.show_parents {
            out.push_str("<th>Parents</th>\n");
        }
        out.push_str("</tr></thead>\n<tbody>\n");
        for b in &c.formatted_blocks {
            out.push_str("<tr>\n");
            let _ = writeln!(out, "<td>{}</td>\n", html_escape(&b.ulid));
            if c.options.split_count > 0 {
                let _ = writeln!(out, "<td>{}</td>\n", b.split_id.unwrap_or_default());
            }
            let _ = writeln!(
                out,
                "<td>{}</td><td>{}</td><td>{}</td><td>{}</td>",
                b.ulid_time, b.min_time, b.max_time, b.duration
            );
            if c.options.show_deleted {
                let _ = writeln!(out, "<td>{}</td>\n", b.deleted_time);
            }
            let _ = writeln!(out, "<td>{}</td>\n", b.compaction_level);
            if c.has_details {
                let _ = writeln!(out, "<td>{}</td>\n", b.block_size);
            }
            let _ = writeln!(out, "<td>{}</td>\n", b.num_series);
            if c.has_details {
                let _ = writeln!(out, "<td>{}</td><td>{}</td>\n", b.num_samples, b.num_chunks);
            }
            let _ = writeln!(out, "<td>{}</td>\n", html_escape(&b.labels));
            let _ = writeln!(out, "<td>{}</td>", if b.out_of_order { "Yes" } else { "" });
            if c.has_no_compact_marks {
                let escaped_details: Vec<String> =
                    b.no_compact_details.iter().map(|s| html_escape(s)).collect();
                let _ = writeln!(out, "<td>{}</td>\n", escaped_details.join("<br>"));
            }
            if c.options.show_sources {
                let escaped_sources: Vec<String> =
                    b.sources.iter().map(|s| html_escape(s)).collect();
                let _ = writeln!(out, "<td>{}</td>\n", escaped_sources.join("<br>"));
            }
            if c.options.show_parents {
                let escaped_parents: Vec<String> =
                    b.parents.iter().map(|s| html_escape(s)).collect();
                let _ = writeln!(out, "<td>{}</td>\n", escaped_parents.join("<br>"));
            }
            out.push_str("</tr>\n");
        }
        out.push_str("</tbody></table>\n");
    }
    out.push_str("</body>\n</html>");
    out
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&#34;")
        .replace('\'', "&#39;")
}

#[allow(dead_code)]
fn _index_filename() -> &'static str {
    INDEX_COMPRESSED_FILENAME
}

#[allow(dead_code)]
fn _btree_map_marker() -> BTreeMap<String, String> {
    BTreeMap::new()
}

#[cfg(test)]
mod html_attribute_tests {
    use super::*;

    fn sample_contents(options: BlocksPageOptions) -> BlocksPageContents {
        BlocksPageContents {
            now: SystemTime::UNIX_EPOCH,
            tenant: "tenant-a".to_string(),
            rich_metas: Vec::new(),
            formatted_blocks: Vec::new(),
            options,
            source_text: "Loaded from bucket index.".to_string(),
            has_details: false,
            has_no_compact_marks: false,
            source: "bucket-index".to_string(),
            index_updated_at: None,
            total_blocks: 0,
            hidden_deleted_blocks: 0,
            matched_blocks: 0,
            blocks_read: 0,
            shown_from: 0,
            shown_to: 0,
            page: 1,
            total_pages: 1,
            page_links: Vec::new(),
            page_size_links: Vec::new(),
        }
    }

    #[test]
    fn tenant_blocks_html_inputs_have_well_formed_attributes() {
        let mut opts = BlocksPageOptions {
            block_id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string(),
            ..Default::default()
        };
        opts.created_after.input = "now-3h".to_string();
        opts.created_before.input = "now-1h".to_string();
        opts.min_time.input = "2026-01-01T00:00:00Z".to_string();
        opts.max_time.input = "2026-01-02T00:00:00Z".to_string();
        let html = render_html(&sample_contents(opts));
        assert!(
            html.contains(r#"<input type="hidden" name="page_size" value="100">"#),
            "page_size hidden input missing closing '>': {html}"
        );
        for expected_tag in [
            r#"<input id="block-id" name="block_id" type="text" size="28" value="01ARZ3NDEKTSV4RRFFQ69G5FAV">"#,
            r#"<input id="created-after" name="created_after" type="text" size="38" value="now-3h">"#,
            r#"<input id="created-before" name="created_before" type="text" size="38" value="now-1h">"#,
            r#"<input id="min-time" name="min_time" type="text" size="38" value="2026-01-01T00:00:00Z">"#,
            r#"<input id="max-time" name="max_time" type="text" size="38" value="2026-01-02T00:00:00Z">"#,
        ] {
            assert!(
                html.contains(expected_tag),
                "expected exact input tag {expected_tag} in: {html}"
            );
        }
    }

    #[test]
    fn tenant_blocks_html_escapes_user_inputs_and_dynamic_cells() {
        let mut opts = BlocksPageOptions {
            block_id: r#"01ABC" onclick="alert(1)" <x>&'"#.to_string(),
            ..Default::default()
        };
        opts.created_after.input = r#""onfocus="x"#.to_string();
        let mut contents = sample_contents(opts);
        contents.tenant = r#"tenant<script>&"'"#.to_string();
        contents.has_no_compact_marks = true;
        contents.formatted_blocks.push(FormattedBlockData {
            ulid: "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string(),
            ulid_time: "2026-01-01T00:00:00Z".to_string(),
            split_id: None,
            min_time: "2026-01-01T00:00:00Z".to_string(),
            max_time: "2026-01-01T02:00:00Z".to_string(),
            duration: "2h".to_string(),
            deleted_time: String::new(),
            compaction_level: 1,
            block_size: "1 KiB".to_string(),
            num_series: 1,
            num_samples: 10,
            num_chunks: 1,
            labels: r#"{env="prod<tag>&'q"}"#.to_string(),
            out_of_order: false,
            no_compact_details: vec![
                "Time: 2026-01-01T00:00:00Z".to_string(),
                r#"Reason: <b>bad</b> & "quoted""#.to_string(),
            ],
            sources: Vec::new(),
            parents: Vec::new(),
        });
        let html = render_html(&contents);
        assert!(
            html.contains(
                r#"<input id="block-id" name="block_id" type="text" size="28" value="01ABC&#34; onclick=&#34;alert(1)&#34; &lt;x&gt;&amp;&#39;">"#
            ),
            "block_id attribute not escaped: {html}"
        );
        assert!(
            html.contains(
                r#"<input id="created-after" name="created_after" type="text" size="38" value="&#34;onfocus=&#34;x">"#
            ),
            "created_after attribute not escaped: {html}"
        );
        assert!(!html.contains(r#"onclick="alert(1)""#));
        assert!(html.contains("<strong>tenant&lt;script&gt;&amp;&#34;&#39;</strong>"));
        assert!(html.contains(r#"<td>{env=&#34;prod&lt;tag&gt;&amp;&#39;q&#34;}</td>"#));
        assert!(html.contains(
            "<td>Time: 2026-01-01T00:00:00Z<br>Reason: &lt;b&gt;bad&lt;/b&gt; &amp; &#34;quoted&#34;</td>"
        ));
    }
}
