use geo_traits::{
    CoordTrait, GeometryCollectionTrait, GeometryTrait, LineStringTrait, LineTrait,
    MultiLineStringTrait, MultiPointTrait, MultiPolygonTrait, PointTrait, PolygonTrait, RectTrait,
    TriangleTrait,
};

/// The XY bounding box of a geometry.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Bounds {
    pub(crate) minx: f64,
    pub(crate) maxx: f64,
    pub(crate) miny: f64,
    pub(crate) maxy: f64,
}

impl Bounds {
    /// Compute the bounds of a geometry by visiting all of its coordinates.
    ///
    /// Returns `None` if the geometry is empty. NaN coordinates are ignored; if all
    /// the values on an axis are NaN, the minimum and maximum of the axis are NaN.
    pub(crate) fn from_geometry<G: GeometryTrait<T = f64>>(geometry: &G) -> Option<Self> {
        let mut acc = BoundsAccumulator::new();
        acc.add_geometry(geometry);
        acc.finish()
    }

    /// Whether the values can be used as an envelope, i.e. there is no NaN and the
    /// minimums are not greater than the maximums.
    pub(crate) fn is_valid(&self) -> bool {
        self.minx <= self.maxx && self.miny <= self.maxy
    }

    /// The bounds of both. NaN is ignored if the other has a value.
    pub(crate) fn union(self, other: Self) -> Self {
        Self {
            minx: self.minx.min(other.minx),
            maxx: self.maxx.max(other.maxx),
            miny: self.miny.min(other.miny),
            maxy: self.maxy.max(other.maxy),
        }
    }

    /// Replace the infinite sides with NaN, which `union()` ignores.
    pub(crate) fn finite_sides(self) -> Self {
        let finite = |v: f64| if v.is_finite() { v } else { f64::NAN };
        Self {
            minx: finite(self.minx),
            maxx: finite(self.maxx),
            miny: finite(self.miny),
            maxy: finite(self.maxy),
        }
    }

    /// Grow the bounds to include the finite sides of another. `None` is the
    /// bounds of nothing.
    pub(crate) fn extend_finite(bounds: &mut Option<Self>, other: Self) {
        let other = other.finite_sides();
        *bounds = Some(bounds.map_or(other, |b| b.union(other)));
    }

    /// `[min_x, min_y, max_x, max_y]`, the order that the public API uses.
    pub(crate) fn to_extent(self) -> [f64; 4] {
        [self.minx, self.miny, self.maxx, self.maxy]
    }
}

struct BoundsAccumulator {
    bounds: Bounds,
    is_empty: bool,
}

impl BoundsAccumulator {
    fn new() -> Self {
        Self {
            bounds: Bounds {
                minx: f64::INFINITY,
                maxx: f64::NEG_INFINITY,
                miny: f64::INFINITY,
                maxy: f64::NEG_INFINITY,
            },
            is_empty: true,
        }
    }

    fn finish(self) -> Option<Bounds> {
        if self.is_empty {
            return None;
        }

        // The initial values remain only when all the values on the axis are NaN.
        let mut bounds = self.bounds;
        if bounds.minx > bounds.maxx {
            (bounds.minx, bounds.maxx) = (f64::NAN, f64::NAN);
        }
        if bounds.miny > bounds.maxy {
            (bounds.miny, bounds.maxy) = (f64::NAN, f64::NAN);
        }
        Some(bounds)
    }

    fn add_geometry<G: GeometryTrait<T = f64>>(&mut self, geometry: &G) {
        use geo_traits::GeometryType as GeoType;

        match geometry.as_type() {
            GeoType::Point(point) => self.add_point(point),
            GeoType::LineString(line) => self.add_coords(line.coords()),
            GeoType::Polygon(polygon) => self.add_polygon(polygon),
            GeoType::MultiPoint(multi) => {
                for point in multi.points() {
                    self.add_point(&point);
                }
            }
            GeoType::MultiLineString(multi) => {
                for line in multi.line_strings() {
                    self.add_coords(line.coords());
                }
            }
            GeoType::MultiPolygon(multi) => {
                for polygon in multi.polygons() {
                    self.add_polygon(&polygon);
                }
            }
            GeoType::GeometryCollection(collection) => {
                for geometry in collection.geometries() {
                    self.add_geometry(&geometry);
                }
            }
            // These don't exist in WKB, but can be passed by the user.
            GeoType::Rect(rect) => self.add_coords([rect.min(), rect.max()]),
            GeoType::Triangle(triangle) => self.add_coords(triangle.coords()),
            GeoType::Line(line) => self.add_coords(line.coords()),
        }
    }

    fn add_point<P: PointTrait<T = f64>>(&mut self, point: &P) {
        // WKB has no other way to encode an empty point than all the values being NaN,
        // so a point that has a coordinate can be stored as an empty point as well.
        let coord = point
            .coord()
            .filter(|c| !(0..c.dim().size()).all(|i| c.nth_or_panic(i).is_nan()));
        self.add_coords(coord);
    }

    fn add_polygon<P: PolygonTrait<T = f64>>(&mut self, polygon: &P) {
        // Visit the interiors as well because an invalid polygon can have an interior
        // that sticks out of the exterior.
        if let Some(ring) = polygon.exterior() {
            self.add_coords(ring.coords());
        }
        for ring in polygon.interiors() {
            self.add_coords(ring.coords());
        }
    }

    fn add_coords<C: CoordTrait<T = f64>>(&mut self, coords: impl IntoIterator<Item = C>) {
        // Use a local copy and plain comparisons instead of `f64::min()` and
        // `f64::max()` so that this is compiled into a tight loop. A comparison with
        // NaN is always false, so NaN is ignored.
        let mut b = self.bounds;
        let mut is_empty = self.is_empty;
        for coord in coords {
            let (x, y) = coord.x_y();
            b.minx = if x < b.minx { x } else { b.minx };
            b.maxx = if x > b.maxx { x } else { b.maxx };
            b.miny = if y < b.miny { y } else { b.miny };
            b.maxy = if y > b.maxy { y } else { b.maxy };
            is_empty = false;
        }
        self.bounds = b;
        self.is_empty = is_empty;
    }
}

#[cfg(test)]
mod tests {
    use super::Bounds;
    use geo_types::{Geometry, Line, LineString, MultiPoint, Point, Rect, Triangle, polygon};

    fn bounds(geometry: impl Into<Geometry>) -> Option<(f64, f64, f64, f64)> {
        Bounds::from_geometry(&geometry.into()).map(|b| (b.minx, b.maxx, b.miny, b.maxy))
    }

    #[test]
    fn computes_bounds_of_all_coordinates() {
        assert_eq!(bounds(Point::new(1.0, 2.0)), Some((1.0, 1.0, 2.0, 2.0)));
        let polygon = polygon!(
            exterior: [(x: 0.0, y: 0.0), (x: 4.0, y: 0.0), (x: 4.0, y: 5.0)],
            interiors: [[(x: 1.0, y: 1.0), (x: 2.0, y: 1.0), (x: 2.0, y: -3.0)]],
        );
        assert_eq!(bounds(polygon), Some((0.0, 4.0, -3.0, 5.0)));
    }

    #[test]
    fn supports_types_without_wkb_equivalent() {
        let expected = Some((-1.0, 3.0, 2.0, 7.0));
        assert_eq!(bounds(Rect::new((-1.0, 2.0), (3.0, 7.0))), expected);
        assert_eq!(bounds(Line::new((3.0, 2.0), (-1.0, 7.0))), expected);
        let triangle = Triangle::from([(-1.0, 2.0), (3.0, 3.0), (0.0, 7.0)]);
        assert_eq!(bounds(triangle), expected);
    }

    #[test]
    fn empty_geometries_have_no_bounds() {
        assert_eq!(bounds(LineString::new(vec![])), None);
        assert_eq!(bounds(MultiPoint::<f64>::new(vec![])), None);
        // This is how WKB encodes an empty point.
        let empty_point = Point::new(f64::NAN, f64::NAN);
        assert_eq!(bounds(empty_point), None);
        assert_eq!(bounds(MultiPoint::new(vec![empty_point])), None);
        assert!(bounds(Point::new(f64::NAN, 1.0)).is_some());
    }

    #[test]
    fn ignores_nan() {
        let nan = f64::NAN;
        let line = LineString::from(vec![(nan, 1.0), (2.0, nan), (5.0, 3.0)]);
        assert_eq!(bounds(line), Some((2.0, 5.0, 1.0, 3.0)));

        let line = LineString::from(vec![(nan, 1.0), (nan, 3.0)]);
        let b = Bounds::from_geometry(&line).unwrap();
        assert!(b.minx.is_nan() && b.maxx.is_nan());
        assert_eq!((b.miny, b.maxy), (1.0, 3.0));
        assert!(!b.is_valid());
    }
}
