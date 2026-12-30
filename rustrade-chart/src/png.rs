//! Draws an SVG image of ours as a PNG.

use crate::ChartError;
use resvg::{
    tiny_skia::{Pixmap, Transform},
    usvg::{self, FontResolver, FontdbResolver, ImageHrefResolver, Node, Options, Resolvers, Tree},
};

/// The fonts installed on this machine, read when text first needs one.
pub(crate) fn system_fonts() -> FontdbResolver {
    FontdbResolver::system()
}

/// `svg` as a PNG of `size` pixels, its text in `fonts`.
pub(crate) fn png(
    svg: &str,
    size: (u32, u32),
    fonts: &dyn FontResolver,
) -> Result<Vec<u8>, ChartError> {
    let failed = |error: &dyn std::fmt::Display| ChartError::Png(error.to_string());
    let tree = parse(svg, fonts).map_err(|error| failed(&error))?;
    // Text with no font to draw it is left out of the tree, without an error.
    if texts(tree.root()) < svg.matches("<text ").count() {
        return Err(ChartError::NoFont);
    }
    let (width, height) = size;
    let mut pixels = Pixmap::new(width, height).ok_or(ChartError::ImageSize { width, height })?;
    let whole = tree.size();
    let across = f64::from(width) / f64::from(whole.width());
    let down = f64::from(height) / f64::from(whole.height());
    #[allow(clippy::cast_possible_truncation)] // A scale of at most a few digits, such as 2.0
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

/// How many texts `group` draws.
fn texts(group: &usvg::Group) -> usize {
    let count = |node: &Node| match node {
        Node::Text(_) => 1,
        Node::Group(group) => texts(group),
        _ => 0,
    };
    group.children().iter().map(count).sum()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // Test code: panics on bad input are acceptable
mod tests {
    use super::*;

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

    /// The default would read the file. A tree with no image is the proof that ours does not.
    #[test]
    fn an_image_refers_to_no_file() {
        let file = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/assets/lightweight-charts/LICENSE"
        );
        for place in [file, "data:image/svg+xml,%3Csvg/%3E"] {
            let svg = svg(&format!(
                "<image href=\"{place}\" width=\"9\" height=\"9\"/>"
            ));
            let tree = parse(&svg, Resolvers::default().font).unwrap();
            assert!(tree.root().children().is_empty(), "{place}");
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
