//! The HTML file around the views.

use crate::{ChartError, view::Entry};

const LIBRARY: &str =
    include_str!("../assets/lightweight-charts/lightweight-charts.standalone.production.js");
const NOTICE: &str = include_str!("../assets/lightweight-charts/NOTICE");
/// The library's licence asks that whoever receives a copy of it receives the licence too.
const LICENCE: &str = include_str!("../assets/lightweight-charts/LICENSE");
const SCRIPT: &str = include_str!("../assets/page.js");
const STYLE: &str = include_str!("../assets/page.css");

/// Lets the page run what is inside it and load nothing.
const POLICY: &str = "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; \
                      img-src data:; base-uri 'none'; form-action 'none'";

pub(crate) fn html(title: &str, views: Vec<Entry>) -> Result<String, ChartError> {
    let title = escape(title);
    let notice = escape(NOTICE.trim());
    // The names in it are the caller's. In a script element only `<` could end it.
    let index = serde_json::to_string(&views)
        .map_err(|error| ChartError::Json(error.to_string()))?
        .replace('<', "\\u003c");

    let mut page = format!(
        "<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <meta http-equiv=\"Content-Security-Policy\" content=\"{POLICY}\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <title>{title}</title>\n<style>\n{STYLE}</style>\n</head>\n<body>\n\
         <header><h1>{title}</h1><label>Show <select id=\"view\"></select></label>\
         <dl id=\"figures\"></dl><ul id=\"key\"></ul></header>\n\
         <main id=\"chart\"></main><div id=\"tip\" hidden></div>\n\
         <footer>Times are UTC. Charts by {notice}</footer>\n\
         <script id=\"index\" type=\"application/json\">{index}</script>\n"
    );
    let packed: usize = views.iter().map(|view| view.packed.len() + 64).sum();
    page.reserve(packed + LICENCE.len() + LIBRARY.len() + SCRIPT.len() + 256);
    for (number, view) in views.into_iter().enumerate() {
        page += &format!("<script id=\"data-{number}\" type=\"text/plain\">");
        page += &view.packed;
        page += "</script>\n";
    }
    page += "<script id=\"lightweight-charts-licence\" type=\"text/plain\">\n";
    page += LICENCE;
    page += "</script>\n";
    for script in [LIBRARY, SCRIPT] {
        page += "<script>";
        page += script;
        page += "</script>\n";
    }
    page += "</body>\n</html>\n";
    Ok(page)
}

/// `text` as HTML text.
fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_embedded_scripts_cannot_end_their_element() {
        for script in [LICENCE, LIBRARY, SCRIPT] {
            assert!(!script.contains("</script"));
            assert!(!script.contains("<!--"));
        }
        assert!(!STYLE.contains("</"));
    }

    #[test]
    fn text_is_escaped() {
        assert_eq!(escape("a < b & c > d"), "a &lt; b &amp; c &gt; d");
    }
}
