use geo_traits::GeometryTrait;

/// A geometry, or an `Option` of one.
///
/// [`GpkgLayer::insert()`][crate::GpkgLayer::insert] and
/// [`GpkgLayer::update()`][crate::GpkgLayer::update] accept this, so that a
/// geometry can be passed as it is, and `None` is written as a NULL geometry. It
/// is implemented for everything that implements `geo_traits::GeometryTrait<T = f64>`,
/// and for an `Option` of it; there is no need to implement it for other types.
///
/// `Kind` only tells the two implementations apart. Without it, they would
/// conflict, because `geo_traits` could implement `GeometryTrait` for `Option`. The
/// compiler infers it, so a function that passes a geometry on doesn't need to
/// name this trait unless it accepts both as well:
///
/// ```
/// use rusqlite_gpkg::{GpkgLayer, MaybeGeometry, Result, params};
///
/// fn insert_with_name<G, Kind>(layer: &GpkgLayer, geometry: G, name: &str) -> Result<i64>
/// where
///     G: MaybeGeometry<Kind>,
/// {
///     layer.insert(geometry, params![name])
/// }
/// ```
pub trait MaybeGeometry<Kind> {
    /// The type of the geometry.
    type Geometry: GeometryTrait<T = f64>;

    /// Convert to an `Option`, whose `None` is a NULL geometry.
    fn into_option(self) -> Option<Self::Geometry>;
}

/// The `Kind` of [`MaybeGeometry`] for a geometry.
pub enum PlainGeometry {}

/// The `Kind` of [`MaybeGeometry`] for an `Option` of a geometry.
pub enum OptionalGeometry {}

impl<G> MaybeGeometry<PlainGeometry> for G
where
    G: GeometryTrait<T = f64>,
{
    type Geometry = G;

    fn into_option(self) -> Option<G> {
        Some(self)
    }
}

impl<G> MaybeGeometry<OptionalGeometry> for Option<G>
where
    G: GeometryTrait<T = f64>,
{
    type Geometry = G;

    fn into_option(self) -> Option<G> {
        self
    }
}
