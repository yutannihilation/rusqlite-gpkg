//! The XY bounding box of WKB that contains curves, which the `wkb` crate cannot parse.

use crate::bounds::{Bounds, BoundsAccumulator};
use crate::error::{GpkgError, Result};
use wkb::error::WkbError;

const EWKB_FLAG_Z: u32 = 0x8000_0000;
const EWKB_FLAG_M: u32 = 0x4000_0000;
pub(crate) const EWKB_FLAG_SRID: u32 = 0x2000_0000;
/// The flags in the geometry type of EWKB.
pub(crate) const EWKB_FLAGS: u32 = EWKB_FLAG_Z | EWKB_FLAG_M | EWKB_FLAG_SRID;

/// The same limit as that of the `wkb` crate.
pub(crate) const MAX_WKB_NESTING_DEPTH: usize = 128;

type Xy = (f64, f64);

/// Compute the bounds of WKB of any type, including curves. An arc can extend beyond
/// the points that define it, and this takes that into account.
///
/// Returns `None` if the geometry is empty. This reads the WKB to its end, so it also
/// checks that the WKB is valid.
pub(crate) fn curve_bounds(wkb: &[u8]) -> Result<Option<Bounds>> {
    let mut walker = Walker {
        rest: wkb,
        acc: BoundsAccumulator::new(),
    };
    walker.geometry(0)?;
    Ok(walker.acc.finish())
}

struct Walker<'a> {
    /// The bytes that are not read yet.
    rest: &'a [u8],
    acc: BoundsAccumulator,
}

/// What the header of a geometry tells about the bytes after it.
#[derive(Clone, Copy)]
struct Layout {
    is_little_endian: bool,
    /// The number of values per point.
    dimension: usize,
}

impl Walker<'_> {
    fn geometry(&mut self, depth: usize) -> Result<()> {
        if depth > MAX_WKB_NESTING_DEPTH {
            return Err(WkbError::NestingDepthExceeded(MAX_WKB_NESTING_DEPTH).into());
        }

        let is_little_endian = match self.bytes::<1>()? {
            [0] => false,
            [1] => true,
            [other] => {
                return Err(WkbError::General(format!("invalid byte order: {other}")).into());
            }
        };
        let code = self.u32(is_little_endian)?;
        if code & EWKB_FLAG_SRID != 0 {
            self.bytes::<4>()?;
        }

        let iso_code = code & !EWKB_FLAGS;
        let unsupported =
            || GpkgError::UnsupportedGeometryType(format!("WKB geometry type {iso_code}"));
        // ISO WKB has the dimension in the thousands, and EWKB in the flags.
        let (has_z, has_m) = match iso_code / 1000 {
            0 => (code & EWKB_FLAG_Z != 0, code & EWKB_FLAG_M != 0),
            1 => (true, false),
            2 => (false, true),
            3 => (true, true),
            _ => return Err(unsupported()),
        };
        let layout = Layout {
            is_little_endian,
            dimension: 2 + usize::from(has_z) + usize::from(has_m),
        };

        match iso_code % 1000 {
            // Point
            1 => {
                if let Some(xy) = self.point(layout)? {
                    self.acc.add_coords([xy]);
                }
            }
            // LineString
            2 => self.line(layout)?,
            // Polygon and Triangle, whose rings have no header
            3 | 17 => {
                for _ in 0..self.u32(is_little_endian)? {
                    self.line(layout)?;
                }
            }
            // CircularString
            8 => self.arcs(layout)?,
            // MultiPoint, MultiLineString, MultiPolygon, GeometryCollection, CompoundCurve,
            // CurvePolygon, MultiCurve, MultiSurface, PolyhedralSurface, and TIN
            4..=7 | 9..=12 | 15 | 16 => {
                for _ in 0..self.u32(is_little_endian)? {
                    self.geometry(depth + 1)?;
                }
            }
            _ => return Err(unsupported()),
        }
        Ok(())
    }

    /// Read points that are connected by straight lines.
    fn line(&mut self, layout: Layout) -> Result<()> {
        for _ in 0..self.u32(layout.is_little_endian)? {
            let xy = self.point(layout)?;
            self.acc.add_coords(xy);
        }
        Ok(())
    }

    /// Read the points of a CircularString: the start, and then a point on the arc and
    /// the end for each arc.
    fn arcs(&mut self, layout: Layout) -> Result<()> {
        let mut start = None;
        let mut middle = None;
        for i in 0..self.u32(layout.is_little_endian)? {
            let xy = self.point(layout)?;
            self.acc.add_coords(xy);
            if i % 2 == 1 {
                middle = xy;
                continue;
            }
            if let (Some(start), Some(middle), Some(end)) = (start, middle, xy) {
                self.acc.add_coords(arc_extremes(start, middle, end));
            }
            start = xy;
        }
        Ok(())
    }

    /// Read a point. Returns `None` if it is empty, i.e. all of its values are NaN.
    fn point(&mut self, layout: Layout) -> Result<Option<Xy>> {
        let mut values = [f64::NAN; 4];
        for value in &mut values[..layout.dimension] {
            let bytes = self.bytes()?;
            *value = if layout.is_little_endian {
                f64::from_le_bytes(bytes)
            } else {
                f64::from_be_bytes(bytes)
            };
        }
        let is_empty = values.iter().all(|value| value.is_nan());
        Ok((!is_empty).then_some((values[0], values[1])))
    }

    fn u32(&mut self, is_little_endian: bool) -> Result<u32> {
        let bytes = self.bytes()?;
        Ok(if is_little_endian {
            u32::from_le_bytes(bytes)
        } else {
            u32::from_be_bytes(bytes)
        })
    }

    fn bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (bytes, rest) = self
            .rest
            .split_first_chunk()
            .ok_or_else(|| WkbError::General("the WKB is truncated".into()))?;
        self.rest = rest;
        Ok(*bytes)
    }
}

/// Return the leftmost, rightmost, lowest, and highest points of the circle through the
/// three points, if they are on the arc from `start` through `middle` to `end`.
fn arc_extremes(start: Xy, middle: Xy, end: Xy) -> impl Iterator<Item = Xy> {
    // Everything is relative to the start, so that large coordinates don't lose precision.
    let (mx, my) = (middle.0 - start.0, middle.1 - start.1);
    let (ex, ey) = (end.0 - start.0, end.1 - start.1);
    // The sign tells on which side of the line from the start to the end the point is.
    let side = move |x: f64, y: f64| ex * y - ey * x;

    let is_circle = start == end;
    let (cx, cy) = if is_circle {
        // The middle is on the opposite side of the circle.
        (mx / 2.0, my / 2.0)
    } else {
        // This is not finite if the points are on a straight line.
        let d = 2.0 * side(mx, my);
        let (m2, e2) = (mx * mx + my * my, ex * ex + ey * ey);
        ((my * e2 - ey * m2) / d, (ex * m2 - mx * e2) / d)
    };
    let r = cx.hypot(cy);

    // `c - r` and `c + r`. The circle goes through the origin, so their product is
    // `-other * other`. The one that is close to 0 is computed from it, because the
    // subtraction has a large error if the arc is almost straight, i.e. `r` is large.
    let ends = move |c: f64, other: f64| {
        let far = c + r.copysign(c);
        [far, -other * other / far]
    };
    let horizontal = ends(cx, cy).map(|x| (x, cy));
    let vertical = ends(cy, cx).map(|y| (cx, y));

    horizontal
        .into_iter()
        .chain(vertical)
        .filter(move |&(x, y)| {
            x.is_finite()
                && y.is_finite()
                && (is_circle || side(x, y) * side(mx, my).signum() > 0.0)
        })
        .map(move |(x, y)| (start.0 + x, start.1 + y))
}

#[cfg(test)]
mod tests {
    use super::{arc_extremes, curve_bounds};
    use crate::Result;
    use crate::bounds::Bounds;
    use crate::error::GpkgError;
    use crate::gpkg::{coords, raw_wkb};
    use geo_types::{Geometry, GeometryCollection, LineString, Point, polygon};
    use std::f64::consts::{SQRT_2, TAU};

    const ONE: &[u8] = &1u32.to_le_bytes();
    const TWO: &[u8] = &2u32.to_le_bytes();

    /// The body of a LineString or a CircularString.
    fn points(xy: &[f64]) -> Vec<u8> {
        [(xy.len() as u32 / 2).to_le_bytes().to_vec(), coords(xy)].concat()
    }

    fn circular_string(xy: &[f64]) -> Vec<u8> {
        raw_wkb(8, &[&points(xy)])
    }

    /// `[minx, miny, maxx, maxy]`
    fn bounds(wkb: &[u8]) -> [f64; 4] {
        let b = curve_bounds(wkb).expect("valid WKB").expect("not empty");
        [b.minx, b.miny, b.maxx, b.maxy]
    }

    fn assert_close(actual: [f64; 4], expected: [f64; 4]) {
        for (a, e) in actual.iter().zip(expected) {
            assert!((a - e).abs() < 1e-9, "{actual:?} != {expected:?}");
        }
    }

    #[test]
    fn arcs_extend_beyond_their_points() {
        let half = SQRT_2 / 2.0;
        for (xy, expected) in [
            // The upper right quarter of the unit circle doesn't.
            (&[1.0, 0.0, half, half, 0.0, 1.0][..], [0.0, 0.0, 1.0, 1.0]),
            // The upper quarter, in both directions
            (
                &[half, half, 0.0, 1.0, -half, half],
                [-half, half, half, 1.0],
            ),
            (
                &[-half, half, 0.6, 0.8, half, half],
                [-half, half, half, 1.0],
            ),
            // All but the upper quarter
            (
                &[half, half, 0.6, -0.8, -half, half],
                [-1.0, -1.0, 1.0, half],
            ),
            // A full circle ends at the start.
            (
                &[half, half, -half, -half, half, half],
                [-1.0, -1.0, 1.0, 1.0],
            ),
            // The second of two arcs
            (
                &[1.0, 0.0, half, half, 0.0, 1.0, -0.6, -0.8, 1.0, 0.0],
                [-1.0, -1.0, 1.0, 1.0],
            ),
            // A straight line, and a point
            (&[0.0, 0.0, 1.0, 1.0, 3.0, 3.0], [0.0, 0.0, 3.0, 3.0]),
            (&[2.0, 3.0, 2.0, 3.0, 2.0, 3.0], [2.0, 3.0, 2.0, 3.0]),
        ] {
            assert_close(bounds(&circular_string(xy)), expected);
        }
    }

    #[test]
    fn arc_bounds_agree_with_points_along_the_arc() {
        // Angles that are spread over the circle, but not regular
        for i in 0..500 {
            let start = f64::from(i) * 0.7;
            let sweep = (f64::from(i) * 0.37) % (0.98 * TAU) + 0.05;
            let sweep = if i % 2 == 0 { sweep } else { -sweep };
            let at = |t: f64| {
                let (sin, cos) = (start + sweep * t).sin_cos();
                (100.0 + 5.0 * cos, -30.0 + 5.0 * sin)
            };
            let [a, m, b] = [at(0.0), at(0.4), at(1.0)];
            let actual = bounds(&circular_string(&[a.0, a.1, m.0, m.1, b.0, b.1]));

            let line = LineString::from_iter((0..=10_000).map(|t| at(f64::from(t) / 10_000.0)));
            let e = Bounds::from_geometry(&Geometry::from(line)).expect("not empty");
            for (a, e) in actual.iter().zip([e.minx, e.miny, e.maxx, e.maxy]) {
                assert!((a - e).abs() < 1e-5, "{i}: {actual:?} != {e:?}");
            }
        }
    }

    #[test]
    fn almost_straight_arc_does_not_extend_far() {
        for height in [1e-6, 1e-12, 1e-15, 1e-100, 1e-300] {
            for (x, y) in arc_extremes((0.0, 0.0), (50.0, height), (100.0, 0.0)) {
                assert!((x - 50.0).abs() < 1e-6, "{x}");
                assert!((y - height).abs() <= height * 1e-6, "{y}");
            }
            for (x, y) in arc_extremes((0.0, 0.0), (50.0, 50.0 + height), (100.0, 100.0)) {
                assert!((0.0..=100.0).contains(&x) && (0.0..=100.0).contains(&y));
            }
        }
    }

    #[test]
    fn reads_all_types() {
        let arc = circular_string(&[0.0, 1.0, 1.0, 2.0, 2.0, 1.0]);
        let line = raw_wkb(2, &[&points(&[2.0, 1.0, 0.0, 1.0])]);
        let compound = raw_wkb(9, &[TWO, &arc, &line]);
        let curve_polygon = raw_wkb(10, &[ONE, &compound]);
        let triangle = raw_wkb(
            17,
            &[ONE, &points(&[0.0, 1.0, 2.0, 1.0, 1.0, 2.0, 0.0, 1.0])],
        );
        for wkb in [
            raw_wkb(11, &[TWO, &line, &compound]),
            raw_wkb(12, &[ONE, &curve_polygon]),
            raw_wkb(15, &[ONE, &raw_wkb(3, &[&triangle[5..]])]),
            raw_wkb(16, &[ONE, &triangle]),
            raw_wkb(7, &[TWO, &curve_polygon, &line]),
            triangle,
            curve_polygon,
            compound,
        ] {
            assert_close(bounds(&wkb), [0.0, 1.0, 2.0, 2.0]);
        }

        // Z and M are skipped, in ISO WKB and EWKB.
        let xyz = points(&[0.0, 1.0, 9.0, 1.0, 2.0, 9.0, 2.0, 1.0, 9.0]);
        let xyz = [&3u32.to_le_bytes(), &xyz[4..]].concat();
        let srid: &[u8] = &4326u32.to_le_bytes();
        for wkb in [
            raw_wkb(1008, &[&xyz]),
            raw_wkb(2008, &[&xyz]),
            raw_wkb(0x8000_0008, &[&xyz]),
            raw_wkb(0x6000_0008, &[srid, &xyz]),
        ] {
            assert_close(bounds(&wkb), [0.0, 1.0, 2.0, 2.0]);
        }

        let mut big_endian = vec![0];
        big_endian.extend(8u32.to_be_bytes());
        big_endian.extend(3u32.to_be_bytes());
        big_endian.extend(
            [0.0f64, 1.0, 1.0, 2.0, 2.0, 1.0]
                .iter()
                .flat_map(|v| v.to_be_bytes()),
        );
        assert_close(bounds(&big_endian), [0.0, 1.0, 2.0, 2.0]);
    }

    #[test]
    fn agrees_with_bounds_of_geometries_without_curves() -> Result<()> {
        let point = Point::new(3.0, -1.0);
        let empty = Point::new(f64::NAN, f64::NAN);
        let polygon = polygon![(x: 0.0, y: 1.0), (x: 5.0, y: 1.0), (x: 2.0, y: 7.0)];
        let collection =
            |geometries| Geometry::GeometryCollection(GeometryCollection::new_from(geometries));
        for geometry in [
            point.into(),
            empty.into(),
            polygon.clone().into(),
            LineString::new(vec![]).into(),
            collection(vec![empty.into(), point.into(), polygon.into()]),
            collection(vec![]),
        ] {
            let mut wkb = Vec::new();
            wkb::writer::write_geometry(&mut wkb, &geometry, &Default::default())?;
            assert_eq!(curve_bounds(&wkb)?, Bounds::from_geometry(&geometry));
        }
        Ok(())
    }

    #[test]
    fn invalid_wkb_is_an_error() {
        let arc = circular_string(&[0.0, 1.0, 1.0, 2.0, 2.0, 1.0]);
        let mut nested = arc.clone();
        for _ in 0..200 {
            nested = raw_wkb(7, &[ONE, &nested]);
        }
        let truncated = (0..arc.len()).map(|len| arc[..len].to_vec());
        for wkb in truncated.chain([
            nested,
            vec![2, 8, 0, 0, 0, 0, 0, 0, 0],
            raw_wkb(12, &[&u32::MAX.to_le_bytes(), &arc]),
        ]) {
            let result = curve_bounds(&wkb);
            assert!(matches!(result, Err(GpkgError::Wkb(_))), "{result:?}");
        }

        // Curve and Surface are abstract, and the others don't exist.
        for code in [0, 13, 14, 18, 4001] {
            let result = curve_bounds(&raw_wkb(code, &[&[0; 4]]));
            assert!(
                matches!(result, Err(GpkgError::UnsupportedGeometryType(_))),
                "{result:?}"
            );
        }
    }
}
