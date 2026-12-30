//! Draws an SVG image of ours as a PNG.

use crate::ChartError;
use resvg::{
    tiny_skia::{Pixmap, Transform},
    usvg::{
        self, FontResolver, FontdbResolver, ImageHrefResolver, Node, Options, Resolvers, Tree,
        fontdb::{Database, Family, Query, Style, Weight},
    },
};
use std::sync::LazyLock;

/// Of the fonts that may be the only ones installed, the ones to draw in first.
const PREFERRED: [&str; 4] = ["DejaVu Sans", "Liberation Sans", "Noto Sans", "Open Sans"];

/// The fonts installed on this machine. Looking for them reads every font file, which can be
/// hundreds of megabytes, so it is done once, when text first needs a font.
pub(crate) fn system_fonts() -> &'static FontdbResolver {
    static FONTS: LazyLock<FontdbResolver> = LazyLock::new(|| {
        FontdbResolver::new(|| {
            let mut fonts = Database::new();
            fonts.load_system_fonts();
            with_sans_serif(fonts)
        })
    });
    &FONTS
}

/// `fonts`, with an installed one as its `sans-serif`.
///
/// What that means comes from the machine's font settings, which may be missing, as in a small
/// container, or name a font that is not installed. Text in it would then not be drawn, whatever
/// else is installed.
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

/// The installed family that suits text best.
fn readable_family(fonts: &Database) -> Option<String> {
    let named = fonts
        .faces()
        .filter_map(|face| Some((face, face.families.first()?.0.as_str())));
    let best = named.min_by_key(|(face, family)| {
        let preferred = PREFERRED.iter().position(|name| name == family);
        (
            preferred.unwrap_or(PREFERRED.len()),
            face.style != Style::Normal,
            face.weight != Weight::NORMAL,
            face.monospaced,
        )
    });
    best.map(|(_, family)| family.to_owned())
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
    use resvg::usvg::fontdb::{FaceInfo, ID, Language, Source, Stretch};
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
            // There is none to name.
            (vec![], "Not installed"),
        ] {
            assert_eq!(sans_serif(&faces), expected);
        }
        // Settings that name an installed one are left as they are.
        let mut fonts = fonts(&[plain("DejaVu Sans"), plain("Chosen")]);
        fonts.set_sans_serif_family("Chosen");
        let fonts = with_sans_serif(fonts);
        assert_eq!(fonts.family_name(&Family::SansSerif), "Chosen");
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
