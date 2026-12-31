//! Draws an SVG image of ours as a PNG.

use crate::ChartError;
use resvg::{
    tiny_skia::{Pixmap, Transform},
    usvg::{
        self, FontResolver, FontdbResolver, ImageHrefResolver, Node, Options, Resolvers, Tree,
        fontdb::{Database, FaceInfo, Family, Query, Style, Weight},
    },
};
use std::sync::LazyLock;

/// Of the fonts that may be the only ones installed, the ones to draw in first.
const PREFERRED: [&str; 5] = [
    "DejaVu Sans",
    "Liberation Sans",
    "Noto Sans",
    "Open Sans",
    "Nimbus Sans",
];

/// What the names of fonts that draw signs in place of letters have in them, in lower case. Such a
/// font says that it has the letters, so what it holds does not tell. `D050000L` is the dingbats
/// that come with Ghostscript.
const SIGNS_FOR_LETTERS: [&str; 5] = [
    "d050000l",
    "standard symbols",
    "dingbat",
    "wingding",
    "webding",
];

/// The same of fonts for signs alone: not to draw text in, but the ones to take such a sign from.
const SIGNS: [&str; 5] = ["symbol", "emoji", "icon", "awesome", "music"];

/// The fonts installed on this machine. Looking for them reads every font file, which can be
/// hundreds of megabytes, so it is done once, when text first needs a font.
pub(crate) fn system_fonts() -> &'static FontdbResolver {
    static FONTS: LazyLock<FontdbResolver> = LazyLock::new(|| {
        FontdbResolver::new(|| {
            let mut fonts = Database::new();
            fonts.load_system_fonts();
            with_sans_serif(without_signs_for_letters(fonts))
        })
    });
    &FONTS
}

/// Whether the family of `face` has one of `words` in its name.
fn named(face: &FaceInfo, words: &[&str]) -> bool {
    face.families.iter().any(|(family, _)| {
        let family = family.to_lowercase();
        words.iter().any(|word| family.contains(word))
    })
}

/// `fonts` less those that draw signs in place of letters. A letter that the font of the text does
/// not have is drawn in any that says it has it, so to pass them over for the text is not enough.
fn without_signs_for_letters(mut fonts: Database) -> Database {
    let signs = fonts.faces().filter(|face| named(face, &SIGNS_FOR_LETTERS));
    let signs: Vec<_> = signs.map(|face| face.id).collect();
    for face in signs {
        fonts.remove_face(face);
    }
    fonts
}

/// `fonts`, with an installed one as its `sans-serif`.
///
/// What that means comes from the machine's font settings, which may be missing, as in a small
/// container, or name a font that is not installed. Text in it would then be drawn in the `serif`
/// one, or not at all where that is missing too, whatever else is installed.
fn with_sans_serif(mut fonts: Database) -> Database {
    let query = Query {
        families: &[Family::SansSerif],
        ..Query::default()
    };
    if fonts.query(&query).is_none()
        && let Some(family) = readable_family(&fonts)
    {
        fonts.set_sans_serif_family(family);
    }
    fonts
}

/// The installed family that suits text best, or `None` where there are only fonts for signs.
fn readable_family(fonts: &Database) -> Option<String> {
    let installed = |family: Family<'_>| {
        let query = Query {
            families: &[family],
            ..Query::default()
        };
        fonts.query(&query).is_some()
    };
    if let Some(family) = PREFERRED
        .into_iter()
        .find(|name| installed(Family::Name(name)))
    {
        return Some(family.to_owned());
    }
    // One the machine's settings chose for text comes before a guess.
    if installed(Family::Serif) {
        return Some(fonts.family_name(&Family::Serif).to_owned());
    }
    let best = fonts
        .faces()
        .filter(|face| !named(face, &SIGNS))
        .min_by_key(|face| {
            (
                face.style != Style::Normal,
                face.weight != Weight::NORMAL,
                face.monospaced,
            )
        });
    Some(best?.families.first()?.0.clone())
}

/// `svg` as a PNG of `size` pixels, its text in `fonts`.
pub(crate) fn png(
    svg: &str,
    size: (u32, u32),
    fonts: &dyn FontResolver,
) -> Result<Vec<u8>, ChartError> {
    let failed = |error: &dyn std::fmt::Display| ChartError::Png(error.to_string());
    let tree = parse(svg, fonts).map_err(|error| failed(&error))?;
    // Text with no font to draw it is left out of the tree, without an error. All of ours is in the
    // same font, and some of it, such as a name of the caller's, may be blank and left out too.
    if svg.contains("<text ") && !has_text(tree.root()) {
        return Err(ChartError::NoFont);
    }
    let (width, height) = size;
    let mut pixels = Pixmap::new(width, height).ok_or(ChartError::ImageSize { width, height })?;
    let whole = tree.size();
    let across = f64::from(width) / f64::from(whole.width());
    let down = f64::from(height) / f64::from(whole.height());
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a scale of a few digits, such as 2.0"
    )]
    let transform = Transform::from_scale(across as f32, down as f32);
    resvg::render(&tree, transform, &mut pixels.as_mut());
    pixels.encode_png().map_err(|error| failed(&error))
}

/// Whether [`png`] can draw a line in `colour`, which must hold no quote or markup. In a colour it
/// does not know it draws none, without an error.
pub(crate) fn knows(colour: &str) -> bool {
    let line = format!(
        "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"9\" height=\"9\">\
         <path d=\"M1 1h7\" fill=\"none\" stroke=\"{colour}\"/></svg>"
    );
    let drawn = |tree: Tree| {
        let mut nodes = tree.root().children().iter();
        nodes.any(|node| matches!(node, Node::Path(path) if path.stroke().is_some()))
    };
    parse(&line, Resolvers::default().font).is_ok_and(drawn)
}

fn parse(svg: &str, fonts: &dyn FontResolver) -> Result<Tree, usvg::Error> {
    let resolvers = Resolvers {
        // Our images refer to no other. The default would read a file for one that did.
        image_href: ImageHrefResolver {
            resolve_data: Box::new(|_, _, _, _| None),
            resolve_string: Box::new(|_, _, _| None),
        },
        font: fonts,
    };
    Tree::from_str(svg, &Options::default(), &resolvers)
}

/// Whether `group` draws any text.
fn has_text(group: &usvg::Group) -> bool {
    group.children().iter().any(|node| match node {
        Node::Text(_) => true,
        Node::Group(group) => has_text(group),
        _ => false,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;
    use resvg::usvg::fontdb::{ID, Language, Source, Stretch};
    use std::sync::Arc;

    /// Fonts of which only the names are known.
    fn fonts(faces: &[(&str, Style, Weight, bool)]) -> Database {
        let mut fonts = Database::new();
        for (family, style, weight, monospaced) in faces {
            fonts.push_face_info(FaceInfo {
                id: ID::dummy(),
                source: Source::Binary(Arc::new(Vec::new())),
                index: 0,
                families: vec![((*family).to_owned(), Language::English_UnitedStates)],
                post_script_name: String::new(),
                style: *style,
                weight: *weight,
                stretch: Stretch::Normal,
                monospaced: *monospaced,
            });
        }
        fonts
    }

    #[test]
    fn text_is_in_an_installed_font_whatever_the_settings_name() {
        let plain = |family| (family, Style::Normal, Weight::NORMAL, false);
        let sans_serif = |faces: &[_]| {
            let mut fonts = fonts(faces);
            fonts.set_sans_serif_family("Not installed");
            let fonts = with_sans_serif(fonts);
            fonts.family_name(&Family::SansSerif).to_owned()
        };
        for (faces, expected) in [
            // One of those known to suit it, the first of them.
            (
                vec![plain("Aaa"), plain("Noto Sans"), plain("DejaVu Sans")],
                "DejaVu Sans",
            ),
            // Else an upright one of usual weight, and not a typewriter's if there is another.
            (
                vec![
                    ("Slanted", Style::Italic, Weight::NORMAL, false),
                    ("Heavy", Style::Normal, Weight::BLACK, false),
                    ("Typed", Style::Normal, Weight::NORMAL, true),
                    plain("Plain"),
                ],
                "Plain",
            ),
            (
                vec![("Typed", Style::Normal, Weight::NORMAL, true)],
                "Typed",
            ),
            // Not one for signs, even if any other is a worse fit.
            (
                vec![
                    plain("Noto Sans Symbols"),
                    plain("Noto Color Emoji"),
                    ("Typed", Style::Italic, Weight::BLACK, true),
                ],
                "Typed",
            ),
            (vec![plain("Noto Color Emoji")], "Not installed"),
            // There is none to name.
            (vec![], "Not installed"),
        ] {
            assert_eq!(sans_serif(&faces), expected);
        }
        // One the settings name for text with serifs comes before a guess, not before one known.
        for (known, expected) in [("Plain", "Chosen"), ("Nimbus Sans", "Nimbus Sans")] {
            let mut fonts = fonts(&[plain(known), plain("Chosen")]);
            fonts.set_sans_serif_family("Not installed");
            fonts.set_serif_family("Chosen");
            let fonts = with_sans_serif(fonts);
            assert_eq!(fonts.family_name(&Family::SansSerif), expected);
        }
        // Settings that name an installed one are left as they are.
        let mut fonts = fonts(&[plain("DejaVu Sans"), plain("Chosen")]);
        fonts.set_sans_serif_family("Chosen");
        let fonts = with_sans_serif(fonts);
        assert_eq!(fonts.family_name(&Family::SansSerif), "Chosen");
    }

    #[test]
    fn no_letter_is_drawn_in_a_font_that_has_signs_for_them() {
        let names = [
            "D050000L",
            "Standard Symbols PS",
            "Plain",
            "ITC Zapf Dingbats",
            "Noto Color Emoji",
            "Wingdings 2",
            "Noto Sans Symbols",
            "Webdings",
        ];
        let fonts = fonts(&names.map(|name| (name, Style::Normal, Weight::NORMAL, false)));
        let fonts = without_signs_for_letters(fonts);
        let left: Vec<_> = fonts
            .faces()
            .map(|face| face.families[0].0.as_str())
            .collect();
        assert_eq!(left, ["Plain", "Noto Color Emoji", "Noto Sans Symbols"]);
    }

    fn svg(content: &str) -> String {
        format!(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"20\" height=\"10\">{content}</svg>"
        )
    }

    /// What `svg` looks like at twice its size, with no font at hand.
    fn pixels(svg: &str) -> Pixmap {
        let png = png(svg, (40, 20), Resolvers::default().font).unwrap();
        Pixmap::decode_png(&png).unwrap()
    }

    fn red(pixels: &Pixmap, x: u32, y: u32) -> bool {
        let pixel = pixels.pixel(x, y).unwrap();
        (pixel.red(), pixel.green(), pixel.alpha()) == (255, 0, 255)
    }

    #[test]
    fn an_image_fills_the_size_asked_for() {
        let pixels = pixels(&svg("<path d=\"M10 5h10v5h-10z\" fill=\"#ff0000\"/>"));
        assert_eq!((pixels.width(), pixels.height()), (40, 20));
        assert!(red(&pixels, 20, 10) && red(&pixels, 39, 19));
        assert!(!red(&pixels, 19, 10) && !red(&pixels, 20, 9));
    }

    #[test]
    fn text_that_no_font_can_draw_is_an_error() {
        let svg = svg("<g fill=\"red\"><text x=\"1\" y=\"9\">a</text></g>");
        let drawn = png(&svg, (40, 20), Resolvers::default().font);
        assert!(matches!(drawn, Err(ChartError::NoFont)));
    }

    /// Needs a font on the machine, as a caller does.
    #[test]
    fn text_is_found_however_deep_it_is() {
        for content in [
            "<text>a</text>",
            "<g opacity=\"0.5\"><text>a</text></g>",
            "<g opacity=\"0.5\"><path d=\"M1 1h7v7z\"/><g opacity=\"0.5\"><text>a</text></g></g>",
        ] {
            // In the family our images name last. Unnamed, it is one that may not be installed.
            let content = content.replace("<text>", "<text y=\"9\" font-family=\"sans-serif\">");
            let tree = parse(&svg(&content), system_fonts()).unwrap();
            assert!(has_text(tree.root()), "{content}");
        }
        let tree = parse(
            &svg("<g opacity=\"0.5\"><path d=\"M1 1h7v7z\"/></g>"),
            system_fonts(),
        );
        assert!(!has_text(tree.unwrap().root()));
    }

    #[test]
    fn an_image_refers_to_no_file() {
        let file = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/test_chart/images/total.svg"
        );
        let data = "data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='9' \
                    height='9'%3E%3Cpath d='M0 0h9v9z'/%3E%3C/svg%3E";
        for place in [file, data] {
            let svg = svg(&format!(
                "<image href=\"{place}\" width=\"9\" height=\"9\"/>"
            ));
            let drawn = |tree: Tree| !tree.root().children().is_empty();
            // The default reads it, or this would show nothing about ours.
            let usual = Tree::from_str(&svg, &Options::default(), &Resolvers::default());
            assert!(drawn(usual.unwrap()), "{place}");
            assert!(
                !drawn(parse(&svg, Resolvers::default().font).unwrap()),
                "{place}"
            );
        }
    }

    #[test]
    fn a_colour_is_known_when_a_line_in_it_is_drawn() {
        for known in ["#123456", "teal", "rgb(1, 2, 3)", "hsl(120, 50%, 50%)"] {
            assert!(knows(known), "{known}");
        }
        for unknown in ["none", "tealish", "#12", "url(#a)", ""] {
            assert!(!knows(unknown), "{unknown}");
        }
    }
}
