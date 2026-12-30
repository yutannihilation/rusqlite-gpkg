use crate::Value;
use crate::bounds::Bounds;
use crate::error::{GpkgError, Result};
use geo_traits::{GeometryTrait, GeometryType};
use std::collections::HashMap;
use std::rc::Rc;
use wkb::error::WkbError;
use wkb::reader::Wkb;

/// A single feature with geometry bytes and owned properties.
pub struct GpkgFeature {
    pub(super) id: i64,
    pub(super) geometry: Option<Vec<u8>>,
    pub(super) properties: Vec<Value>,
    pub(super) property_index_by_name: Rc<HashMap<String, usize>>,
}

impl GpkgFeature {
    /// Return the primary key value.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// let features = layer.features()?;
    /// let feature = features.first().expect("feature");
    /// let _id = feature.id();
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn id(&self) -> i64 {
        self.id
    }

    /// Decode the geometry column into WKB.
    ///
    /// This returns [`GpkgError::UnsupportedGeometryType`] for a curve.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// let features = layer.features()?;
    /// let feature = features.first().expect("feature");
    /// let _geom = feature.geometry()?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn geometry(&self) -> Result<Wkb<'_>> {
        let bytes = self.geometry.as_ref().ok_or(GpkgError::NullGeometryValue)?;
        gpkg_geometry_to_wkb(bytes)
    }

    /// Read a property by name as an owned `Value`.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// let features = layer.features()?;
    /// let feature = features.first().expect("feature");
    /// let value: String = feature
    ///     .property("name")
    ///     .ok_or_else(|| rusqlite_gpkg::GpkgError::MissingProperty {
    ///         property: "name".to_string(),
    ///     })?
    ///     .try_into()?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn property(&self, name: &str) -> Option<Value> {
        match self.property_index_by_name.get(name) {
            Some(idx) => self.properties.get(*idx).cloned(),
            None => None,
        }
    }

    /// Read a property by name without cloning the value.
    ///
    /// [`property()`](Self::property) clones the value, which is an allocation
    /// and a copy for a text or blob property. This returns a reference
    /// instead, so a text value can be read as `&str` without a copy.
    ///
    /// The name is hashed on every call. To avoid that in a loop over many
    /// features, get the position of the property once with
    /// [`GpkgLayer::property_index()`](crate::GpkgLayer::property_index), and
    /// use it as an index into [`properties()`](Self::properties). If the
    /// feature was read with
    /// [`GpkgLayer::select_columns()`](crate::GpkgLayer::select_columns), use
    /// [`GpkgLayerReader::property_index()`](crate::GpkgLayerReader::property_index)
    /// instead.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// for feature in layer.features()? {
    ///     let name: &str = feature
    ///         .property_ref("name")
    ///         .ok_or_else(|| rusqlite_gpkg::GpkgError::MissingProperty {
    ///             property: "name".to_string(),
    ///         })?
    ///         .try_into()?;
    ///     println!("{name}");
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn property_ref(&self, name: &str) -> Option<&Value> {
        let idx = *self.property_index_by_name.get(name)?;
        self.properties.get(idx)
    }

    /// Return the ordered property values as stored in the feature.
    pub fn properties(&self) -> &[Value] {
        &self.properties
    }

    #[cfg(test)]
    fn new<G, I>(id: i64, geometry: G, properties: I, property_names: &[&str]) -> Result<Self>
    where
        G: GeometryTrait<T = f64>,
        I: IntoIterator<Item = Value>,
    {
        let mut buf = Vec::new();
        wkb::writer::write_geometry(&mut buf, &geometry, &Default::default())?;
        let mut property_index_by_name = HashMap::with_capacity(property_names.len());
        for (idx, name) in property_names.iter().enumerate() {
            property_index_by_name.insert((*name).to_string(), idx);
        }
        Ok(Self {
            id,
            geometry: Some(buf),
            properties: properties.into_iter().collect(),
            property_index_by_name: Rc::new(property_index_by_name),
        })
    }
}

const GPKG_HEADER_SIZE: usize = 8;
const GPKG_XY_ENVELOPE_SIZE: usize = 32;

const GPKG_FLAG_LITTLE_ENDIAN: u8 = 0b0000_0001;
const GPKG_FLAG_ENVELOPE_MASK: u8 = 0b0000_1110;
const GPKG_FLAG_ENVELOPE_XY: u8 = 0b0000_0010;
const GPKG_FLAG_EMPTY: u8 = 0b0001_0000;

/// Split a GeoPackage geometry into the flags, the envelope bytes, and the WKB bytes.
// cf. https://www.geopackage.org/spec140/index.html#gpb_format
fn split_gpkg_geometry(b: &[u8]) -> Result<(u8, &[u8], &[u8])> {
    if b.len() < GPKG_HEADER_SIZE {
        return Err(GpkgError::InvalidGpkgGeometryLength {
            len: b.len(),
            minimum: GPKG_HEADER_SIZE,
        });
    }

    let flags = b[3];
    let envelope_size: usize = match flags & GPKG_FLAG_ENVELOPE_MASK {
        0b00000000 => 0,                                // no envelope
        GPKG_FLAG_ENVELOPE_XY => GPKG_XY_ENVELOPE_SIZE, // envelope is [minx, maxx, miny, maxy], 32 bytes
        0b00000100 => 48, // envelope is [minx, maxx, miny, maxy, minz, maxz], 48 bytes
        0b00000110 => 48, // envelope is [minx, maxx, miny, maxy, minm, maxm], 48 bytes
        0b00001000 => 64, // envelope is [minx, maxx, miny, maxy, minz, maxz, minm, maxm], 64 bytes
        _ => {
            return Err(GpkgError::InvalidGpkgGeometryFlags(flags));
        }
    };
    let offset = GPKG_HEADER_SIZE + envelope_size;
    if b.len() < offset {
        return Err(GpkgError::InvalidGpkgGeometryEnvelope {
            len: b.len(),
            required: offset,
        });
    }

    Ok((flags, &b[GPKG_HEADER_SIZE..offset], &b[offset..]))
}

/// Strip GeoPackage header and envelope bytes to access raw WKB.
pub(crate) fn gpkg_geometry_to_wkb_bytes(b: &[u8]) -> Result<&[u8]> {
    let (_, _, wkb) = split_gpkg_geometry(b)?;
    Ok(wkb)
}

pub(crate) fn gpkg_geometry_to_wkb<'a>(b: &'a [u8]) -> Result<Wkb<'a>> {
    parse_wkb(gpkg_geometry_to_wkb_bytes(b)?)
}

/// Parse WKB, or return `UnsupportedGeometryType` if it is, or contains, a geometry
/// that `Wkb` does not support, such as a curve.
///
/// This must be used instead of `Wkb::try_new()` for WKB from outside, because that
/// looks only at the lowest 3 bits of the geometry type, and so misreads most curves
/// as another type (e.g. a CurvePolygon, 10, as a LineString, 2).
pub(crate) fn parse_wkb(b: &[u8]) -> Result<Wkb<'_>> {
    // Check the types first, because `Wkb::try_new()` can also fail on a curve.
    if check_wkb_type(b)? == Some(WKB_GEOMETRY_COLLECTION) {
        check_member_types(b, 0)?;
    }
    Ok(Wkb::try_new(b)?)
}

/// The type of a GeometryCollection, without the dimension.
const WKB_GEOMETRY_COLLECTION: u32 = 7;

/// The same limit as that of the `wkb` crate.
const MAX_WKB_NESTING_DEPTH: usize = 128;

/// Check that the type of a geometry is supported, not looking at its members, and
/// return it without the dimension. This is `None` if the header is invalid.
fn check_wkb_type(b: &[u8]) -> Result<Option<u32>> {
    let Some(code) = wkb_type_code(b) else {
        return Ok(None);
    };
    let iso_code = code & !EWKB_FLAGS;
    // The thousands are the dimension: XY, XYZ, XYM, and XYZM.
    match (iso_code / 1000, iso_code % 1000) {
        (0..=3, geometry_type @ 1..=7) => Ok(Some(geometry_type)),
        _ => Err(GpkgError::UnsupportedGeometryType(format!(
            "WKB geometry type {iso_code}"
        ))),
    }
}

/// Check the types of the members of a collection, and return the bytes after it.
/// Those of Multi* geometries are fixed, so they are not checked.
fn check_member_types(collection: &[u8], depth: usize) -> Result<&[u8]> {
    if depth >= MAX_WKB_NESTING_DEPTH {
        return Err(WkbError::NestingDepthExceeded(MAX_WKB_NESTING_DEPTH).into());
    }

    let has_srid = wkb_type_code(collection).is_some_and(|code| code & EWKB_FLAG_SRID != 0);
    let count_offset = if has_srid { 9 } else { 5 };
    let count = read_wkb_u32(collection, count_offset)
        .ok_or_else(|| WkbError::General("the geometry collection is truncated".into()))?;
    let mut rest = &collection[count_offset + 4..];
    for _ in 0..count {
        rest = if check_wkb_type(rest)? == Some(WKB_GEOMETRY_COLLECTION) {
            check_member_types(rest, depth + 1)?
        } else {
            &rest[Wkb::try_new(rest)?.buf().len()..]
        };
    }
    Ok(rest)
}

const EWKB_FLAG_SRID: u32 = 0x2000_0000;
/// The flags in the geometry type of EWKB: Z, M, and SRID.
pub(crate) const EWKB_FLAGS: u32 = 0xC000_0000 | EWKB_FLAG_SRID;

/// Read the geometry type of WKB, including the dimension and the EWKB flags.
/// Returns `None` if the header is invalid.
pub(crate) fn wkb_type_code(b: &[u8]) -> Option<u32> {
    read_wkb_u32(b, 1)
}

/// Read an integer in the byte order of the WKB. Returns `None` if the byte order is
/// invalid or the WKB is too short.
fn read_wkb_u32(b: &[u8], offset: usize) -> Option<u32> {
    let bytes = *b.get(offset..)?.first_chunk()?;
    match b[0] {
        0 => Some(u32::from_be_bytes(bytes)),
        1 => Some(u32::from_le_bytes(bytes)),
        _ => None,
    }
}

/// Get the XY bounds from the envelope in the header if available. Otherwise, compute
/// them from the coordinates.
///
/// Returns `None` if the geometry is empty, or if it is a curve without an envelope,
/// whose bounds are unknown. Both `ST_MinX()` etc., which the triggers that maintain
/// the R-tree call, and the bulk build of the R-tree are based on this, so they agree
/// with each other.
pub(crate) fn gpkg_geometry_bounds(b: &[u8]) -> Result<Option<Bounds>> {
    if let Some(envelope) = gpkg_geometry_envelope(b)? {
        return Ok(Some(envelope));
    }
    match gpkg_geometry_to_wkb(b) {
        Ok(wkb) => Ok(Bounds::from_wkb(&wkb)),
        // One curve must not make the operations on the whole layer fail.
        Err(GpkgError::UnsupportedGeometryType(_)) => Ok(None),
        Err(err) => Err(err),
    }
}

/// Read the XY bounds from the envelope in the header.
///
/// Returns `None` if the bounds need to be computed from the coordinates, i.e. there
/// is no envelope, the geometry is empty, or the envelope is not valid (e.g. NaN).
fn gpkg_geometry_envelope(b: &[u8]) -> Result<Option<Bounds>> {
    let (flags, envelope, _) = split_gpkg_geometry(b)?;
    if envelope.is_empty() || flags & GPKG_FLAG_EMPTY != 0 {
        return Ok(None);
    }

    // All types of envelope start with [minx, maxx, miny, maxy].
    let value = |i: usize| {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&envelope[i * 8..(i + 1) * 8]);
        if flags & GPKG_FLAG_LITTLE_ENDIAN != 0 {
            f64::from_le_bytes(bytes)
        } else {
            f64::from_be_bytes(bytes)
        }
    };
    let bounds = Bounds {
        minx: value(0),
        maxx: value(1),
        miny: value(2),
        maxy: value(3),
    };
    Ok(bounds.is_valid().then_some(bounds))
}

/// An encoded GeoPackage geometry.
#[derive(Debug)]
pub(crate) struct EncodedGeometry {
    pub(crate) blob: Vec<u8>,
    /// The same as [`gpkg_geometry_bounds()`] of the blob, without reading it.
    pub(crate) bounds: Option<Bounds>,
}

/// Encode a geometry as a GeoPackage geometry.
pub(crate) fn geometry_to_gpkg_geometry<G>(geometry: &G, srs_id: i32) -> Result<EncodedGeometry>
where
    G: GeometryTrait<T = f64>,
{
    let wkb_size = wkb::writer::geometry_wkb_size(geometry);
    let bounds = Bounds::from_geometry(geometry);
    let mut geom = gpkg_geometry_header(geometry, bounds, srs_id, wkb_size);
    let wkb_offset = geom.len();
    wkb::writer::write_geometry(&mut geom, geometry, &Default::default())?;

    // `wkb::writer` can generate invalid WKB without an error, e.g. for a `Rect` or a
    // polygon that has interiors but no exterior (wkb 0.9.3). Parsing is cheap because
    // it doesn't visit the coordinates.
    let written = &geom[wkb_offset..];
    if Wkb::try_new(written)?.buf().len() != written.len() {
        return Err(WkbError::General("the geometry was encoded as invalid WKB".into()).into());
    }

    Ok(EncodedGeometry { blob: geom, bounds })
}

/// Wrap WKB as a GeoPackage geometry without encoding it again.
#[cfg(any(feature = "arrow", test))]
pub(crate) fn wkb_to_gpkg_geometry<'a>(wkb: Wkb<'a>, srs_id: i32) -> Result<EncodedGeometry> {
    let bounds = Bounds::from_wkb(&wkb);
    let mut geom = gpkg_geometry_header(&wkb, bounds, srs_id, wkb.buf().len());
    geom.extend_from_slice(wkb.buf());
    Ok(EncodedGeometry { blob: geom, bounds })
}

/// Create a buffer that contains the header and has the capacity to append the WKB.
/// `bounds` is the bounds of the geometry.
///
/// The header has an envelope so that the bounds are available without visiting all
/// the coordinates. The exceptions are points, whose bounds are cheap to compute, and
/// geometries without valid bounds. If the geometry is empty, the flag for it is set.
// cf. https://www.geopackage.org/spec140/index.html#gpb_format
fn gpkg_geometry_header<G>(
    geometry: &G,
    bounds: Option<Bounds>,
    srs_id: i32,
    wkb_size: usize,
) -> Vec<u8>
where
    G: GeometryTrait<T = f64>,
{
    let envelope = match geometry.as_type() {
        GeometryType::Point(_) => None,
        _ => bounds.filter(Bounds::is_valid),
    };

    let mut flags = GPKG_FLAG_LITTLE_ENDIAN; // for SRS ID and envelope
    if envelope.is_some() {
        flags |= GPKG_FLAG_ENVELOPE_XY;
    }
    if bounds.is_none() {
        flags |= GPKG_FLAG_EMPTY;
    }

    let mut geom = Vec::with_capacity(GPKG_HEADER_SIZE + GPKG_XY_ENVELOPE_SIZE + wkb_size);
    geom.extend_from_slice(&[
        0x47u8, // magic
        0x50u8, // magic
        0x00u8, // version
        flags,
    ]);
    geom.extend_from_slice(&srs_id.to_le_bytes());
    if let Some(b) = envelope {
        for value in [b.minx, b.maxx, b.miny, b.maxy] {
            geom.extend_from_slice(&value.to_le_bytes());
        }
    }
    geom
}

#[cfg(test)]
pub(crate) mod tests {
    use super::{
        geometry_to_gpkg_geometry, gpkg_geometry_bounds, gpkg_geometry_envelope,
        gpkg_geometry_to_wkb, parse_wkb, wkb_to_gpkg_geometry,
    };
    use crate::GpkgError;
    use crate::Result;
    use crate::Value;
    use crate::bounds::Bounds;
    use geo_types::{
        Geometry, GeometryCollection, Line, LineString, MultiLineString, MultiPoint, MultiPolygon,
        Point, Polygon, Rect, Triangle, polygon,
    };
    use wkb::reader::Wkb;

    #[test]
    fn gpkg_geometry_roundtrip() -> Result<()> {
        let point = Point::new(3.0, -1.0);
        let mut buf = Vec::new();
        wkb::writer::write_geometry(&mut buf, &point, &Default::default())?;
        let wkb = Wkb::try_new(&buf)?;
        let expected = wkb.buf().to_vec();
        let gpkg_blob = wkb_to_gpkg_geometry(wkb, 4326)?.blob;

        let recovered = gpkg_geometry_to_wkb(&gpkg_blob)?;
        assert_eq!(recovered.buf(), expected.as_slice());
        Ok(())
    }

    #[test]
    fn both_encoders_write_the_same_blob_with_envelope() -> Result<()> {
        let geometries: Vec<Geometry> = vec![
            LineString::from(vec![(3.0, -1.0), (1.0, 5.0)]).into(),
            polygon![(x: 1.0, y: -1.0), (x: 3.0, y: -1.0), (x: 3.0, y: 5.0)].into(),
            Triangle::from([(1.0, -1.0), (3.0, -1.0), (3.0, 5.0)]).into(),
            Line::new((3.0, -1.0), (1.0, 5.0)).into(),
            Geometry::GeometryCollection(GeometryCollection::from(vec![
                Point::new(3.0, -1.0),
                Point::new(1.0, 5.0),
            ])),
        ];
        for geometry in geometries {
            let mut wkb = Vec::new();
            wkb::writer::write_geometry(&mut wkb, &geometry, &Default::default())?;

            let mut expected = vec![0x47, 0x50, 0x00, 0b0000_0011];
            expected.extend_from_slice(&4326i32.to_le_bytes());
            for value in [1.0f64, 3.0, -1.0, 5.0] {
                expected.extend_from_slice(&value.to_le_bytes());
            }
            expected.extend_from_slice(&wkb);

            assert_eq!(geometry_to_gpkg_geometry(&geometry, 4326)?.blob, expected);
            assert_eq!(
                wkb_to_gpkg_geometry(Wkb::try_new(&wkb)?, 4326)?.blob,
                expected
            );
        }
        Ok(())
    }

    #[test]
    fn omits_envelope_for_points_and_nan() -> Result<()> {
        let geometries: Vec<Geometry> = vec![
            Point::new(1.0, 2.0).into(),
            LineString::from(vec![(f64::NAN, 1.0), (f64::NAN, 2.0)]).into(),
        ];
        for geometry in geometries {
            let blob = geometry_to_gpkg_geometry(&geometry, 4326)?.blob;
            assert_eq!(blob[3], 0b0000_0001);
            assert_eq!(gpkg_geometry_envelope(&blob)?, None);
            gpkg_geometry_to_wkb(&blob)?;
        }
        Ok(())
    }

    #[test]
    fn both_encoders_set_the_flag_of_empty_geometries() -> Result<()> {
        // WKB encodes an empty point as NaN.
        let empty_point = Point::new(f64::NAN, f64::NAN);
        let empty_line = LineString::new(vec![]);
        let geometries: Vec<Geometry> = vec![
            empty_point.into(),
            empty_line.clone().into(),
            Polygon::new(empty_line.clone(), vec![]).into(),
            MultiPoint::new(vec![]).into(),
            MultiPoint::new(vec![empty_point]).into(),
            MultiLineString::new(vec![empty_line.clone()]).into(),
            MultiPolygon::new(vec![]).into(),
            Geometry::GeometryCollection(GeometryCollection::new_from(vec![])),
            Geometry::GeometryCollection(GeometryCollection::new_from(vec![empty_line.into()])),
        ];
        for geometry in geometries {
            let mut wkb = Vec::new();
            wkb::writer::write_geometry(&mut wkb, &geometry, &Default::default())?;

            let mut expected = vec![0x47, 0x50, 0x00, 0b0001_0001];
            expected.extend_from_slice(&4326u32.to_le_bytes());
            expected.extend_from_slice(&wkb);

            assert_eq!(
                geometry_to_gpkg_geometry(&geometry, 4326)?.blob,
                expected,
                "{geometry:?}"
            );
            assert_eq!(
                wkb_to_gpkg_geometry(Wkb::try_new(&wkb)?, 4326)?.blob,
                expected,
                "{geometry:?}"
            );
            assert_eq!(gpkg_geometry_bounds(&expected)?, None);
        }
        Ok(())
    }

    #[test]
    fn encoders_return_the_bounds_of_the_blob() -> Result<()> {
        // `assert_eq!` on the bits, because NaN is not equal to itself, and
        // because 0.0 and -0.0 are.
        fn bits(bounds: Option<Bounds>) -> Option<[u64; 4]> {
            bounds.map(|b| b.to_extent().map(f64::to_bits))
        }

        let values = [1.5, -0.0, 0.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
        let coords: Vec<(f64, f64)> = values
            .iter()
            .flat_map(|&x| values.iter().map(move |&y| (x, y)))
            .collect();

        let empty_line = LineString::<f64>::new(vec![]);
        let mut geometries: Vec<Geometry> = vec![
            empty_line.clone().into(),
            Polygon::new(empty_line.clone(), vec![]).into(),
            MultiPoint::<f64>::new(vec![]).into(),
            MultiLineString::new(vec![empty_line.clone()]).into(),
            Geometry::GeometryCollection(GeometryCollection::new_from(vec![empty_line.into()])),
        ];
        for &a in &coords {
            geometries.push(Point::from(a).into());
            for &b in &coords {
                let line = LineString::from(vec![a, b]);
                geometries.push(Line::new(a, b).into());
                geometries.push(MultiPoint::from(vec![a, b]).into());
                geometries.push(Polygon::new(line.clone(), vec![line.clone()]).into());
                geometries.push(Geometry::GeometryCollection(GeometryCollection::new_from(
                    vec![Point::from(a).into(), line.clone().into()],
                )));
                geometries.push(line.into());
            }
        }
        for geometry in geometries {
            let encoded = geometry_to_gpkg_geometry(&geometry, 4326)?;
            let expected = bits(gpkg_geometry_bounds(&encoded.blob)?);
            assert_eq!(bits(encoded.bounds), expected, "{geometry:?}");

            let encoded = wkb_to_gpkg_geometry(gpkg_geometry_to_wkb(&encoded.blob)?, 4326)?;
            assert_eq!(bits(encoded.bounds), expected, "{geometry:?}");
        }

        // Z and M don't count, but a point is not empty if it has one.
        for wkt in [
            "POINT Z (1 2 3)",
            "POINT ZM EMPTY",
            "LINESTRING M (1 2 3, -1 5 9)",
            "MULTIPOINT Z (1 2 3, 4 5 6)",
        ] {
            let geometry: wkt::Wkt<f64> = wkt.parse().expect("valid WKT");
            let encoded = geometry_to_gpkg_geometry(&geometry, 4326)?;
            let expected = bits(gpkg_geometry_bounds(&encoded.blob)?);
            assert_eq!(bits(encoded.bounds), expected, "{wkt}");
        }
        let nan = f64::NAN.to_le_bytes();
        let wkb = raw_wkb(1001, &[&nan, &nan, &1.0f64.to_le_bytes()]);
        let encoded = geometry_to_gpkg_geometry(&Wkb::try_new(&wkb)?, 4326)?;
        assert!(encoded.bounds.is_some());
        assert_eq!(
            bits(encoded.bounds),
            bits(gpkg_geometry_bounds(&encoded.blob)?)
        );
        Ok(())
    }

    /// The header of a GeoPackage geometry, without the WKB after it.
    fn header(flags: u8, envelope: &[[u8; 8]]) -> Vec<u8> {
        let mut header = vec![0x47, 0x50, 0x00, flags, 0, 0, 0, 0];
        header.extend(envelope.iter().flatten());
        header
    }

    #[test]
    fn reads_envelope() -> Result<()> {
        let expected = Some(Bounds {
            minx: 1.0,
            maxx: 2.0,
            miny: 3.0,
            maxy: 4.0,
        });
        let values = [1.0f64, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let le = values.map(f64::to_le_bytes);
        let be = values.map(f64::to_be_bytes);

        // XY, XYZ, XYM, and XYZM
        for (code, len) in [(1, 4), (2, 6), (3, 6), (4, 8)] {
            let le_header = header(code << 1 | 1, &le[..len]);
            assert_eq!(gpkg_geometry_envelope(&le_header)?, expected);
            let be_header = header(code << 1, &be[..len]);
            assert_eq!(gpkg_geometry_envelope(&be_header)?, expected);
        }

        // No envelope, the empty geometry flag, and invalid values
        assert_eq!(gpkg_geometry_envelope(&header(0b0_0001, &[]))?, None);
        assert_eq!(gpkg_geometry_envelope(&header(0b1_0011, &le[..4]))?, None);
        let nan = [f64::NAN.to_le_bytes(); 4];
        assert_eq!(gpkg_geometry_envelope(&header(0b0_0011, &nan))?, None);
        let reversed = [le[1], le[0], le[2], le[3]];
        assert_eq!(gpkg_geometry_envelope(&header(0b0_0011, &reversed))?, None);
        Ok(())
    }

    #[test]
    fn never_stores_geometry_encoded_as_invalid_wkb() -> Result<()> {
        // wkb 0.9.3 encodes these as invalid WKB, so they must be rejected. Later versions
        // encode them correctly, so they must be stored without losing anything.
        let rect = Geometry::Rect(Rect::new((1.0, -1.0), (3.0, 5.0)));
        let ring = LineString::from(vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)]);
        let valid = Polygon::new(ring.clone(), vec![]);
        let no_exterior = Polygon::new(LineString::new(vec![]), vec![ring]);

        let geometries: Vec<Geometry> = vec![
            rect.clone(),
            Geometry::GeometryCollection(GeometryCollection::from(vec![rect])),
            no_exterior.clone().into(),
            MultiPolygon::new(vec![no_exterior.clone(), valid.clone()]).into(),
            MultiPolygon::new(vec![valid, no_exterior]).into(),
        ];
        for geometry in geometries {
            let blob = match geometry_to_gpkg_geometry(&geometry, 4326) {
                Ok(encoded) => encoded.blob,
                Err(crate::error::GpkgError::Wkb(_)) => continue,
                Err(err) => return Err(err),
            };
            let stored = gpkg_geometry_to_wkb(&blob)?;
            assert!(blob.ends_with(stored.buf()), "{geometry:?}");
            assert_eq!(
                Bounds::from_geometry(&stored),
                Bounds::from_geometry(&geometry),
                "{geometry:?}"
            );
        }
        Ok(())
    }

    /// Little endian WKB with the type code, and the body.
    pub(crate) fn raw_wkb(code: u32, body: &[&[u8]]) -> Vec<u8> {
        let mut buf = vec![1];
        buf.extend_from_slice(&code.to_le_bytes());
        buf.extend(body.concat());
        buf
    }

    #[test]
    fn parse_wkb_rejects_curves() {
        let [one, two] = [1u32, 2].map(u32::to_le_bytes);
        let point = raw_wkb(1, &[&[0; 16]]);
        // `Wkb` fails on a CircularString, and misreads a CurvePolygon.
        let collections = [8, 10].map(|code| {
            let curve = raw_wkb(code, &[&[0; 4]]);
            raw_wkb(7, &[&two, &point, &curve])
        });
        let nested = collections.clone().map(|c| raw_wkb(7, &[&two, &point, &c]));
        let with_srid = collections
            .clone()
            .map(|c| raw_wkb(0x2000_0007, &[&4326u32.to_le_bytes(), &one, &c]));
        // From CircularString to Triangle, large enough to be parsed as any type
        let curves = (8..=17)
            .flat_map(|code| [code, code + 1000, code + 3000, code | 0x8000_0000])
            .map(|code| raw_wkb(code, &[&[0; 32]]));
        for wkb in curves.chain(collections).chain(nested).chain(with_srid) {
            let result = parse_wkb(&wkb);
            assert!(
                matches!(result, Err(GpkgError::UnsupportedGeometryType(_))),
                "{result:?}"
            );
        }

        // Invalid WKB: too short, an invalid byte order, and a collection that has no
        // count, has too few members, or is nested too deep
        let mut too_deep = point.clone();
        for _ in 0..200 {
            too_deep = raw_wkb(7, &[&one, &too_deep]);
        }
        for wkb in [
            &[][..],
            &[1, 1, 0],
            &[2, 1, 0, 0, 0],
            &raw_wkb(7, &[]),
            &raw_wkb(7, &[&two, &point]),
            &too_deep,
        ] {
            let result = parse_wkb(wkb);
            assert!(matches!(result, Err(GpkgError::Wkb(_))), "{result:?}");
        }
    }

    #[test]
    fn bounds_of_a_curve_come_from_the_header() -> Result<()> {
        let multi_surface = raw_wkb(12, &[&0u32.to_le_bytes()]);
        let blob =
            |flags, envelope: &[_]| [header(flags, envelope), multi_surface.clone()].concat();

        let envelope = [1.0f64, 2.0, 3.0, 4.0].map(f64::to_le_bytes);
        let bounds = gpkg_geometry_bounds(&blob(0b0_0011, &envelope))?;
        assert_eq!(bounds.map(Bounds::to_extent), Some([1.0, 3.0, 2.0, 4.0]));
        // Without an envelope, they are unknown.
        for flags in [0b0_0001, 0b1_0001] {
            assert_eq!(gpkg_geometry_bounds(&blob(flags, &[]))?, None);
        }
        Ok(())
    }

    #[test]
    fn gpkg_geometry_rejects_invalid_flags() {
        let mut blob = vec![0x47, 0x50, 0x00, 0x0A, 0, 0, 0, 0];
        blob.extend_from_slice(&[0; 16]);
        let result = gpkg_geometry_to_wkb(&blob);
        assert!(matches!(
            result,
            Err(crate::error::GpkgError::InvalidGpkgGeometryFlags(_))
        ));
    }

    #[test]
    fn gpkg_geometry_rejects_too_short_header() {
        let blob = vec![0x47, 0x50, 0x00, 0x01, 0, 0, 0];
        let result = gpkg_geometry_to_wkb(&blob);
        assert!(matches!(
            result,
            Err(crate::error::GpkgError::InvalidGpkgGeometryLength { len: 7, minimum: 8 })
        ));
    }

    #[test]
    fn gpkg_geometry_rejects_too_short_envelope_payload() {
        // Flags 0x08 => envelope type code 4 (64-byte envelope), so total required is 72 bytes.
        let mut blob = vec![0x47, 0x50, 0x00, 0x08, 0, 0, 0, 0];
        blob.extend_from_slice(&[0; 32]);
        let result = gpkg_geometry_to_wkb(&blob);
        assert!(matches!(
            result,
            Err(crate::error::GpkgError::InvalidGpkgGeometryEnvelope {
                len: 40,
                required: 72
            })
        ));
    }

    #[test]
    fn property_ref_borrows_the_value() -> Result<()> {
        let feature = super::GpkgFeature::new(
            1,
            Point::new(0.0, 0.0),
            vec![Value::Text("alpha".to_string()), Value::Integer(7)],
            &["name", "value"],
        )?;

        let name = feature.property_ref("name").expect("name");
        // The reference points into the feature; nothing is copied.
        assert!(std::ptr::eq(name, &feature.properties()[0]));
        let name: &str = name.try_into()?;
        assert_eq!(name, "alpha");

        assert_eq!(feature.property_ref("value"), Some(&Value::Integer(7)));
        assert_eq!(feature.property_ref("missing"), None);
        Ok(())
    }

    #[test]
    fn property_index_gives_the_position_in_properties() -> Result<()> {
        let gpkg = crate::Gpkg::open_in_memory()?;
        let columns = [
            crate::ColumnSpec {
                name: "name".to_string(),
                column_type: crate::ColumnType::Varchar,
            },
            crate::ColumnSpec {
                name: "value".to_string(),
                column_type: crate::ColumnType::Integer,
            },
        ];
        let layer = gpkg.create_layer(
            "points",
            "geom",
            crate::GeometryType::Point,
            crate::DimensionSpec::xy(),
            4326,
            &columns,
        )?;
        layer.insert(Point::new(1.0, 2.0), crate::params!["alpha", 7_i64])?;
        layer.insert(Point::new(3.0, 4.0), crate::params!["beta", 8_i64])?;

        let name_idx = layer.property_index("name").expect("name");
        let value_idx = layer.property_index("value").expect("value");
        assert_eq!((name_idx, value_idx), (0, 1));
        // The geometry and primary key columns are not properties.
        assert_eq!(layer.property_index("geom"), None);
        assert_eq!(layer.property_index("fid"), None);
        assert_eq!(layer.property_index("missing"), None);

        let features = layer.features()?;
        let values: Vec<&Value> = features
            .iter()
            .map(|feature| &feature.properties()[value_idx])
            .collect();
        assert_eq!(values, [&Value::Integer(7), &Value::Integer(8)]);
        for feature in &features {
            assert_eq!(
                feature.property_ref("name"),
                Some(&feature.properties()[name_idx])
            );
        }
        Ok(())
    }

    #[test]
    fn property_invalid_index_reports_error() -> Result<()> {
        let feature =
            super::GpkgFeature::new(1, Point::new(0.0, 0.0), vec![Value::Integer(1)], &["value"])?;
        let value = feature.property("missing");
        assert!(value.is_none());
        Ok(())
    }
}
