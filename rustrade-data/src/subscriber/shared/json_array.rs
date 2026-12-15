//! Splitting a JSON array into the text of its elements, by its structure alone.
//!
//! Routing a frame needs each element's text, and each element is then parsed on its own by
//! whoever reads it, which validates it. So the split checks only what it needs to find the
//! elements: the brackets, the commas between elements, and where strings begin and end. It does
//! not validate an element's contents. An element whose brackets balance but whose contents are
//! not valid JSON (`{"b":}`, `01`) comes out as text that fails its own parse, without costing the
//! frame's other elements. A bracket that closes nothing or is never closed breaks the array's
//! structure: the frame is refused, or the elements it spans come out as one, which fails its
//! parse.

use std::fmt;

/// Why a frame could not be split into elements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SplitError {
    /// The byte offset in the frame where the split stopped.
    pub(crate) at: usize,
    /// What was wrong there.
    pub(crate) kind: SplitErrorKind,
}

/// What [`SplitError`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SplitErrorKind {
    /// The frame does not start with `[`.
    NotAnArray,
    /// The frame ends inside the array, or inside a string.
    Unterminated,
    /// An element is missing: `[,`, `[1,,2]` or `[1,]`.
    EmptyElement,
    /// A closing bracket that closes nothing the element opened, such as the `}` in `[1}]`.
    UnexpectedClose,
    /// Something other than whitespace follows the array's closing `]`.
    TrailingCharacters,
}

impl fmt::Display for SplitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let what = match self.kind {
            SplitErrorKind::NotAnArray => "not a JSON array",
            SplitErrorKind::Unterminated => "the array or a string is not closed",
            SplitErrorKind::EmptyElement => "an element is missing",
            SplitErrorKind::UnexpectedClose => "a bracket closes nothing",
            SplitErrorKind::TrailingCharacters => "characters after the array",
        };
        write!(f, "{what} at byte {}", self.at)
    }
}

impl std::error::Error for SplitError {}

/// The elements of the JSON array `text`, each as the slice of `text` it spans, without the
/// whitespace around it, in order.
///
/// The elements are those `serde_json` reads from a valid array, to the byte. An element is not
/// itself validated: one whose brackets balance but which is not valid JSON is returned as it
/// stands, for its reader to refuse. An unclosed bracket runs on into the elements after it, which
/// come out as one element or, with no bracket to close it, as [`SplitErrorKind::Unterminated`].
///
/// # Errors
/// [`SplitError`] when the array's own structure is broken: no `[`, no closing `]`, an
/// unterminated string, a missing element, an unmatched closing bracket, or text after the `]`.
pub(crate) fn split(text: &str) -> Result<Vec<&str>, SplitError> {
    let bytes = text.as_bytes();
    let error = |at, kind| Err(SplitError { at, kind });

    let mut at = skip_whitespace(bytes, 0);
    if bytes.get(at) != Some(&b'[') {
        return error(at, SplitErrorKind::NotAnArray);
    }
    at = skip_whitespace(bytes, at + 1);

    let mut elements = Vec::new();
    if bytes.get(at) == Some(&b']') {
        return finish(bytes, at + 1).map(|()| elements);
    }

    loop {
        let start = at;
        // Open brackets inside the element. Matching each close to its open is the reader's
        // check: a count is enough to find where the element ends.
        let mut depth = 0_usize;
        let end = loop {
            match bytes.get(at) {
                None => return error(at, SplitErrorKind::Unterminated),
                Some(b'"') => at = end_of_string(bytes, at + 1)?,
                Some(b'{' | b'[') => {
                    depth += 1;
                    at += 1;
                }
                Some(b'}' | b']') if depth > 0 => {
                    depth -= 1;
                    at += 1;
                }
                Some(b',') if depth == 0 => break at,
                Some(b']') => break at,
                Some(b'}') => return error(at, SplitErrorKind::UnexpectedClose),
                Some(_) => at += 1,
            }
        };

        let element = trim_whitespace_end(&text[start..end]);
        if element.is_empty() {
            return error(start, SplitErrorKind::EmptyElement);
        }
        elements.push(element);

        if bytes[end] == b']' {
            return finish(bytes, end + 1).map(|()| elements);
        }
        at = skip_whitespace(bytes, end + 1);
    }
}

/// The offset just past the `"` closing the string whose contents start at `at`.
fn end_of_string(bytes: &[u8], mut at: usize) -> Result<usize, SplitError> {
    loop {
        match bytes
            .get(at..)
            .and_then(|rest| rest.iter().position(|&byte| byte == b'"' || byte == b'\\'))
        {
            None => {
                return Err(SplitError {
                    at: bytes.len(),
                    kind: SplitErrorKind::Unterminated,
                });
            }
            Some(offset) => {
                at += offset;
                if bytes[at] == b'"' {
                    return Ok(at + 1);
                }
                // A backslash escapes the byte after it, which may be a `"` or another `\`. What
                // follows that byte in a longer escape (the `00e9` of `\u00e9`) holds neither, so
                // it needs no reading here.
                at += 2;
            }
        }
    }
}

/// `Ok` when nothing but whitespace follows the array's closing `]`, which ends at `at`.
fn finish(bytes: &[u8], at: usize) -> Result<(), SplitError> {
    let at = skip_whitespace(bytes, at);
    if at == bytes.len() {
        Ok(())
    } else {
        Err(SplitError {
            at,
            kind: SplitErrorKind::TrailingCharacters,
        })
    }
}

/// JSON's whitespace: space, tab, line feed and carriage return. Nothing else, Unicode spaces
/// included, separates values.
fn is_whitespace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
}

fn skip_whitespace(bytes: &[u8], at: usize) -> usize {
    at + bytes.get(at..).map_or(0, |rest| {
        rest.iter().take_while(|&&b| is_whitespace(b)).count()
    })
}

fn trim_whitespace_end(text: &str) -> &str {
    // Whitespace is ASCII, so the cut is always on a character boundary.
    text.trim_end_matches(|c: char| c.is_ascii() && is_whitespace(c as u8))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use serde_json::value::RawValue;

    /// The elements serde_json reads from `text`, if it reads it as an array.
    fn serde_split(text: &str) -> Option<Vec<&str>> {
        serde_json::from_str::<Vec<&RawValue>>(text)
            .ok()
            .map(|elements| elements.into_iter().map(RawValue::get).collect())
    }

    fn kind(text: &str) -> SplitErrorKind {
        split(text).unwrap_err().kind
    }

    #[test]
    fn a_valid_array_splits_as_serde_json_reads_it() {
        for text in [
            "[]",
            " [ ] ",
            "[1]",
            r#"[{"T":"t","S":"AAPL","p":1.5},{"T":"q","S":"MSFT"}]"#,
            " [ 1 , \"a\" ,\n\t{ } , [ ] , null , true , -1.5e3 ] \r\n",
            r#"["a,b]}", "\"", "\\", "\\\"", "é ☃ \u00e9 \ud83d\ude00"]"#,
            r#"[[[1,[2]],{"a":[{"b":"]"}]}],0]"#,
        ] {
            assert_eq!(split(text).ok(), serde_split(text), "{text}");
        }
    }

    #[test]
    fn a_malformed_element_is_returned_for_its_reader_to_refuse() {
        // serde_json refuses the whole frame; the split keeps the good elements apart.
        assert_eq!(serde_split(r#"[{"a":1},{"b":},2]"#), None);
        assert_eq!(
            split(r#"[{"a":1},{"b":},2]"#).unwrap(),
            [r#"{"a":1}"#, r#"{"b":}"#, "2"]
        );
        assert_eq!(split("[01, tru, {]]").unwrap(), ["01", "tru", "{]"]);
    }

    #[test]
    fn an_unbalanced_bracket_costs_the_elements_it_spans_or_the_frame() {
        // An unclosed bracket runs on: the elements up to whatever closes it come out as one.
        assert_eq!(
            split(r#"[{"a":1},{"b":[1},{"c":2}],3]"#).unwrap(),
            [r#"{"a":1}"#, r#"{"b":[1},{"c":2}]"#, "3"]
        );
        // With nothing to close it, or with a bracket that closes nothing, the frame is refused.
        assert_eq!(
            kind(r#"[{"a":1},{"b":[1},{"c":2}]"#),
            SplitErrorKind::Unterminated
        );
        assert_eq!(
            kind(r#"[{"a":1}},{"c":2}]"#),
            SplitErrorKind::UnexpectedClose
        );
    }

    #[test]
    fn a_broken_array_is_refused_with_where_and_why() {
        assert_eq!(
            split(" {}").unwrap_err(),
            SplitError {
                at: 1,
                kind: SplitErrorKind::NotAnArray
            }
        );
        assert_eq!(kind(""), SplitErrorKind::NotAnArray);
        assert_eq!(kind("1"), SplitErrorKind::NotAnArray);
        assert_eq!(kind("["), SplitErrorKind::Unterminated);
        assert_eq!(kind("[1"), SplitErrorKind::Unterminated);
        assert_eq!(kind("[1,"), SplitErrorKind::Unterminated);
        assert_eq!(kind(r#"["a]"#), SplitErrorKind::Unterminated);
        assert_eq!(kind(r#"["a\"]"#), SplitErrorKind::Unterminated);
        assert_eq!(kind(r#"["a\"#), SplitErrorKind::Unterminated);
        assert_eq!(kind("[{]"), SplitErrorKind::Unterminated);
        assert_eq!(kind("[,1]"), SplitErrorKind::EmptyElement);
        assert_eq!(kind("[1,,2]"), SplitErrorKind::EmptyElement);
        assert_eq!(
            split("[1, ]").unwrap_err(),
            SplitError {
                at: 4,
                kind: SplitErrorKind::EmptyElement
            }
        );
        assert_eq!(kind("[1}"), SplitErrorKind::UnexpectedClose);
        assert_eq!(kind("[1]]"), SplitErrorKind::TrailingCharacters);
        assert_eq!(
            split("[1] x").unwrap_err(),
            SplitError {
                at: 4,
                kind: SplitErrorKind::TrailingCharacters
            }
        );
        // Only JSON's four whitespace characters separate values.
        assert_eq!(kind("\u{a0}[1]"), SplitErrorKind::NotAnArray);
        assert_eq!(kind("[1]\u{a0}"), SplitErrorKind::TrailingCharacters);
    }

    #[test]
    fn the_error_names_the_offset_and_the_fault() {
        assert_eq!(
            split("[1] x").unwrap_err().to_string(),
            "characters after the array at byte 4"
        );
    }

    /// A random JSON value, `depth` levels at most, with the whitespace and strings most likely to
    /// trip a structural scan: brackets, commas and escaped quotes inside strings.
    fn value(rng: &mut StdRng, depth: u32, out: &mut String) {
        let choice = if depth == 0 {
            rng.random_range(0..5)
        } else {
            rng.random_range(0..7)
        };
        match choice {
            0 => out.push_str(["null", "true", "false"][rng.random_range(0..3)]),
            1 => out.push_str(&rng.random_range(-1_000_000_i64..1_000_000).to_string()),
            2 => out.push_str(["0.5", "-1.25e-3", "1E10", "123.456"][rng.random_range(0..4)]),
            3 | 4 => string(rng, out),
            5 => {
                out.push('[');
                for i in 0..rng.random_range(0..4) {
                    if i > 0 {
                        separator(rng, out);
                    }
                    whitespace(rng, out);
                    value(rng, depth - 1, out);
                    whitespace(rng, out);
                }
                out.push(']');
            }
            _ => {
                out.push('{');
                for i in 0..rng.random_range(0..4) {
                    if i > 0 {
                        separator(rng, out);
                    }
                    whitespace(rng, out);
                    string(rng, out);
                    whitespace(rng, out);
                    out.push(':');
                    whitespace(rng, out);
                    value(rng, depth - 1, out);
                    whitespace(rng, out);
                }
                out.push('}');
            }
        }
    }

    fn string(rng: &mut StdRng, out: &mut String) {
        const PIECES: [&str; 17] = [
            "a", "AAPL", ",", "[", "]", "{", "}", ":", r#"\""#, r"\\", r"\/", r"\u00e9", r"\u0022",
            r"\n", r"\t", "é☃", " ",
        ];
        out.push('"');
        for _ in 0..rng.random_range(0..6) {
            out.push_str(PIECES[rng.random_range(0..PIECES.len())]);
        }
        out.push('"');
    }

    fn whitespace(rng: &mut StdRng, out: &mut String) {
        for _ in 0..rng.random_range(0..3) {
            out.push([' ', '\t', '\n', '\r'][rng.random_range(0..4)]);
        }
    }

    fn separator(rng: &mut StdRng, out: &mut String) {
        whitespace(rng, out);
        out.push(',');
    }

    fn array(rng: &mut StdRng) -> String {
        let mut out = String::new();
        whitespace(rng, &mut out);
        out.push('[');
        for i in 0..rng.random_range(0..6) {
            if i > 0 {
                separator(rng, &mut out);
            }
            whitespace(rng, &mut out);
            value(rng, 3, &mut out);
            whitespace(rng, &mut out);
        }
        whitespace(rng, &mut out);
        out.push(']');
        whitespace(rng, &mut out);
        out
    }

    #[test]
    fn random_valid_arrays_split_as_serde_json_reads_them() {
        let mut rng = StdRng::seed_from_u64(0x5eed);
        for _ in 0..20_000 {
            let text = array(&mut rng);
            let expected = serde_split(&text);
            assert!(
                expected.is_some(),
                "the generator wrote invalid JSON: {text}"
            );
            assert_eq!(split(&text).ok(), expected, "{text}");
        }
    }

    #[test]
    fn whatever_serde_json_reads_as_an_array_splits_the_same_after_any_edit() {
        // Edits break most arrays. Of those serde_json still reads, the split must agree to the
        // byte; of the rest, it must never panic or return text outside the frame.
        const EDITS: [&str; 10] = ["[", "]", "{", "}", ",", "\"", "\\", " ", "1", "é"];
        let mut rng = StdRng::seed_from_u64(0xed17);
        let mut still_arrays = 0;
        for _ in 0..20_000 {
            let mut text = array(&mut rng);
            for _ in 0..rng.random_range(1..3) {
                let mut at = rng.random_range(0..=text.len());
                while !text.is_char_boundary(at) {
                    at -= 1;
                }
                if rng.random_bool(0.5) && at < text.len() {
                    let len = text[at..].chars().next().unwrap().len_utf8();
                    text.replace_range(at..at + len, "");
                } else {
                    text.insert_str(at, EDITS[rng.random_range(0..EDITS.len())]);
                }
            }
            let split = split(&text);
            if let Some(expected) = serde_split(&text) {
                still_arrays += 1;
                assert_eq!(split.as_deref().ok(), Some(expected.as_slice()), "{text}");
            }
            if let Ok(elements) = split {
                let frame = text.as_bytes().as_ptr_range();
                for element in elements {
                    let element = element.as_bytes().as_ptr_range();
                    assert!(
                        frame.start <= element.start && element.end <= frame.end,
                        "{text}"
                    );
                }
            }
        }
        // Enough edited frames stay arrays for the comparison above to mean something.
        assert!(
            still_arrays > 1_000,
            "only {still_arrays} edited frames were arrays"
        );
    }
}
