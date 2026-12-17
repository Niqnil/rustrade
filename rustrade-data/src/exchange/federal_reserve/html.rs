//! A small scanner for the Federal Reserve's pages.
//!
//! The pages come from fixed templates, so the reader finds each template's markers (a class
//! name, a heading) and reads the text between tags rather than parsing the page in full. Every
//! reader built on it fails, naming what it missed, when a marker is not where the template puts
//! it.

/// The text of `fragment`: tags dropped (each one read as a space), character references decoded,
/// and white space collapsed to single spaces, with none at either end.
pub(super) fn text(fragment: &str) -> String {
    let mut out = String::with_capacity(fragment.len());
    let mut rest = fragment;
    while let Some(at) = rest.find(['<', '&']) {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        if rest.starts_with('<') {
            out.push(' ');
            rest = rest.find('>').map_or("", |end| &rest[end + 1..]);
        } else {
            let (decoded, length) = reference(rest);
            match decoded {
                Some(decoded) => out.push(decoded),
                None => out.push('&'),
            }
            rest = &rest[length..];
        }
    }
    out.push_str(rest);
    collapse(&out)
}

/// `text` with every run of white space made one space, and none at either end.
pub(super) fn collapse(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The most bytes a reference this reads takes, `&` and `;` included. A reference is short; a `;`
/// further on belongs to something else.
const MAX_REFERENCE_BYTES: usize = 11;

/// The character a reference at the start of `text` (which starts with `&`) stands for, and the
/// bytes it takes. `None`, taking the `&` alone, for one that is not a reference this reads.
fn reference(text: &str) -> (Option<char>, usize) {
    let Some(end) = text
        .bytes()
        .take(MAX_REFERENCE_BYTES)
        .position(|byte| byte == b';')
    else {
        return (None, 1);
    };
    // `;` is ASCII, so `end` is on a character boundary.
    let name = &text[1..end];
    let decoded = match name {
        "amp" => Some('&'),
        "lt" => Some('<'),
        "gt" => Some('>'),
        "quot" => Some('"'),
        "apos" => Some('\''),
        "nbsp" => Some('\u{a0}'),
        _ => name.strip_prefix('#').and_then(|number| {
            let (digits, radix) = match number.strip_prefix(['x', 'X']) {
                Some(hex) => (hex, 16),
                None => (number, 10),
            };
            // Digits alone: the number parse would also take a sign.
            if !digits.chars().all(|digit| digit.is_digit(radix)) {
                return None;
            }
            u32::from_str_radix(digits, radix)
                .ok()
                .and_then(char::from_u32)
        }),
    };
    match decoded {
        Some(decoded) => (Some(decoded), end + 1),
        None => (None, 1),
    }
}

/// A link in a fragment: its `href` as written, references decoded, and its text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Link {
    pub(super) href: String,
    pub(super) text: String,
}

/// The links in `fragment` that carry an `href`, in order.
pub(super) fn links(fragment: &str) -> Vec<Link> {
    let mut links = Vec::new();
    let mut rest = fragment;
    while let Some(at) = find_tag(rest, "a") {
        rest = &rest[at..];
        let Some(open_end) = rest.find('>') else {
            break;
        };
        let tag = &rest[..open_end];
        let body = &rest[open_end + 1..];
        let close = find_ignore_ascii_case(body, "</a>").unwrap_or(body.len());
        if let Some(href) = attribute(tag, "href") {
            links.push(Link {
                href: text(href),
                text: text(&body[..close]),
            });
        }
        rest = &body[close..];
    }
    links
}

/// Where the next start tag named `name` begins in `fragment`: `<name` followed by white space,
/// `>` or `/`.
pub(super) fn find_tag(fragment: &str, name: &str) -> Option<usize> {
    let mut from = 0;
    while let Some(at) = fragment[from..].find('<').map(|at| at + from) {
        let after = &fragment[at + 1..];
        if after.len() >= name.len()
            && after.is_char_boundary(name.len())
            && after[..name.len()].eq_ignore_ascii_case(name)
            && after[name.len()..]
                .chars()
                .next()
                .is_some_and(|next| next.is_ascii_whitespace() || next == '>' || next == '/')
        {
            return Some(at);
        }
        from = at + 1;
    }
    None
}

/// The value of attribute `name` (in any case) in a start tag, quoted with `"` or `'`.
fn attribute<'a>(tag: &'a str, name: &str) -> Option<&'a str> {
    let mut from = 0;
    while let Some(at) = find_ignore_ascii_case(&tag[from..], name).map(|at| at + from) {
        let before_ok = tag[..at]
            .chars()
            .next_back()
            .is_some_and(|before| before.is_ascii_whitespace());
        let after = tag[at + name.len()..].trim_start();
        if before_ok && let Some(value) = after.strip_prefix('=') {
            let value = value.trim_start();
            let quote = value.chars().next()?;
            if quote == '"' || quote == '\'' {
                let value = &value[1..];
                return value.find(quote).map(|end| &value[..end]);
            }
        }
        from = at + name.len();
    }
    None
}

/// Where `needle`, which is ASCII and not empty, first occurs in `haystack`, in any case. The
/// match is ASCII, so it starts on a character boundary.
fn find_ignore_ascii_case(haystack: &str, needle: &str) -> Option<usize> {
    haystack
        .as_bytes()
        .windows(needle.len())
        .position(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

/// The text of the element whose start tag holds `marker` (such as a class name), up to the
/// first `close` after that tag: for an element holding no element of its own kind.
pub(super) fn element_text(fragment: &str, marker: &str, close: &str) -> Option<String> {
    let at = fragment.find(marker)?;
    let start = at + fragment[at..].find('>')? + 1;
    let end = fragment[start..].find(close).map(|end| start + end)?;
    Some(text(&fragment[start..end]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_drops_tags_decodes_references_and_collapses_white_space() {
        assert_eq!(
            text("  <strong>January</strong>\n  27-28* "),
            "January 27-28*"
        );
        assert_eq!(text("A&amp;B&nbsp;&#8211;&#x41;"), "A&B \u{2013}A");
        assert_eq!(text("&lt;b&gt; &quot;Q&apos;s&quot;"), "<b> \"Q's\"");
        // A reference is read up to eleven bytes, `&` and `;` included; a longer one is text.
        assert_eq!(text("&#00000065;"), "A");
        assert_eq!(text("&#000000065;"), "&#000000065;");
        // A number is digits alone, with no sign.
        assert_eq!(text("&#+65; &#x+41; &#; &#x;"), "&#+65; &#x+41; &#; &#x;");
        // Not references: left as written.
        assert_eq!(text("R&D; 5 & 6 &bogus;"), "R&D; 5 & 6 &bogus;");
        assert_eq!(text("a &amp"), "a &amp");
        assert_eq!(text("cut <b"), "cut");
        assert_eq!(text(""), "");
    }

    #[test]
    fn links_read_href_and_text_in_order() {
        let fragment = r#"<p><a class="x" href="/a.htm">HTML</a> | <a href='/b.pdf'>PDF</a>
            <abbr>no</abbr><a name="anchor">none</a><A HREF="/c.htm"><b>Statement</b></A></p>"#;
        let links = links(fragment);
        let read: Vec<(&str, &str)> = links
            .iter()
            .map(|link| (link.href.as_str(), link.text.as_str()))
            .collect();
        // Tag, attribute and close tag are read in any case.
        assert_eq!(
            read,
            [
                ("/a.htm", "HTML"),
                ("/b.pdf", "PDF"),
                ("/c.htm", "Statement")
            ]
        );
    }

    #[test]
    fn a_tag_is_found_only_by_its_whole_name() {
        assert_eq!(find_tag("<abbr><a href=x>", "a"), Some(6));
        assert_eq!(find_tag("<h5>x</h5>", "h5"), Some(0));
        assert_eq!(find_tag("<h50>", "h5"), None);
        assert_eq!(find_tag("<a/>", "a"), Some(0));
        assert_eq!(find_tag("<", "a"), None);
    }

    #[test]
    fn an_attribute_is_found_only_as_a_whole_name() {
        assert_eq!(
            attribute(r#"<a data-href="/no" href="/yes">"#, "href"),
            Some("/yes")
        );
        assert_eq!(attribute("<a href = '/q'>", "href"), Some("/q"));
        assert_eq!(attribute(r#"<A HREF="/upper">"#, "href"), Some("/upper"));
        assert_eq!(attribute("<a href=/bare>", "href"), None);
        assert_eq!(attribute("<a>", "href"), None);
    }

    #[test]
    fn element_text_reads_to_the_first_close_after_the_marker() {
        let fragment = r#"<p class="article__time">January 27, 2010</p><p>x</p>"#;
        assert_eq!(
            element_text(fragment, "article__time", "</p>").as_deref(),
            Some("January 27, 2010")
        );
        assert_eq!(element_text(fragment, "missing", "</p>"), None);
        assert_eq!(element_text(r#"<p class="a">open"#, "class", "</p>"), None);
    }
}
