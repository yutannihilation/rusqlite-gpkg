use crate::Value;
use crate::bounds::Bounds;
use crate::curve::{EWKB_FLAG_SRID, EWKB_FLAGS, MAX_WKB_NESTING_DEPTH, curve_bounds};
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

/// Parse a BLOB that is either a GeoPackage geometry or bare WKB.
pub(crate) fn blob_to_wkb(b: &[u8]) -> Result<Wkb<'_>> {
    // A GeoPackage geometry starts with the magic "GP".
    if b.len() >= 4 && b.starts_with(b"GP") {
        gpkg_geometry_to_wkb(b)
    } else {
        parse_wkb(b)
    }
}

/// Parse WKB. This must be used instead of `Wkb::try_new()` for WKB from outside,
/// because that misreads some types (see [`ensure_supported_wkb()`]).
pub(crate) fn parse_wkb(b: &[u8]) -> Result<Wkb<'_>> {
    ensure_supported_wkb(b)?;
    Ok(Wkb::try_new(b)?)
}

/// The type of a GeometryCollection, without the dimension.
const WKB_GEOMETRY_COLLECTION: u32 = 7;

/// Check that a geometry, and the members if it is a collection, are of the types
/// that `Wkb` supports. The members of Multi* geometries are not checked, because
/// their types are fixed.
///
/// `Wkb::try_new()` looks only at the lowest 3 bits of the geometry type, so it
/// accepts the types it doesn't support, and misreads them (e.g. a CurvePolygon,
/// 10, as a LineString, 2). So, the types must be checked before it.
///
/// This is only about the types. Whether the WKB is valid is left to `Wkb::try_new()`.
pub(crate) fn ensure_supported_wkb(b: &[u8]) -> Result<()> {
    // Don't parse the geometry unless its members need to be found.
    if supported_wkb_type(b)? == Some(WKB_GEOMETRY_COLLECTION) {
        skip_supported_geometry(b, 0)?;
    }
    Ok(())
}

/// Check the types as [`ensure_supported_wkb()`] does, and return the bytes that
/// follow the geometry.
fn skip_supported_geometry(b: &[u8], depth: usize) -> Result<&[u8]> {
    if supported_wkb_type(b)? != Some(WKB_GEOMETRY_COLLECTION) {
        return Ok(&b[Wkb::try_new(b)?.buf().len()..]);
    }
    if depth >= MAX_WKB_NESTING_DEPTH {
        return Err(WkbError::NestingDepthExceeded(MAX_WKB_NESTING_DEPTH).into());
    }

    let has_srid = wkb_type_code(b).is_some_and(|code| code & EWKB_FLAG_SRID != 0);
    let count_offset = if has_srid { 9 } else { 5 };
    let count = read_wkb_u32(b, count_offset)
        .ok_or_else(|| WkbError::General("the geometry collection is truncated".into()))?;
    let mut rest = &b[count_offset + 4..];
    for _ in 0..count {
        rest = skip_supported_geometry(rest, depth + 1)?;
    }
    Ok(rest)
}

/// Return the type of a geometry, without the dimension, or an error if it is not
/// supported. This is `None` if the header is invalid.
fn supported_wkb_type(b: &[u8]) -> Result<Option<u32>> {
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

/// Read the geometry type of WKB, including the dimension and the EWKB flags.
fn wkb_type_code(b: &[u8]) -> Option<u32> {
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

/// Check whether a geometry is EWKB.
///
/// Writers of EWKB set the flags on the outermost geometry whenever they set
/// them on any member, so the members of Multi* geometries are not checked.
/// Those of a collection are, because each of them can have been encoded separately.
#[cfg(feature = "arrow")]
pub(crate) fn contains_ewkb(wkb: &Wkb<'_>) -> bool {
    use geo_traits::GeometryCollectionTrait;

    if wkb_type_code(wkb.buf()).is_some_and(|code| code & EWKB_FLAGS != 0) {
        return true;
    }
    match wkb.as_type() {
        GeometryType::GeometryCollection(collection) => collection.geometries().any(contains_ewkb),
        _ => false,
    }
}

/// Get the XY bounds from the envelope in the header if available. Otherwise, compute
/// them from the coordinates.
///
/// Returns `None` if the geometry is empty. Both `ST_MinX()` etc., which the triggers
/// that maintain the R-tree call, and the bulk build of the R-tree are based on this,
/// so they agree with each other.
pub(crate) fn gpkg_geometry_bounds(b: &[u8]) -> Result<Option<Bounds>> {
    if let Some(envelope) = gpkg_geometry_envelope(b)? {
        return Ok(Some(envelope));
    }
    let wkb = gpkg_geometry_to_wkb_bytes(b)?;
    match parse_wkb(wkb) {
        Ok(wkb) => Ok(Bounds::from_geometry(&wkb)),
        Err(GpkgError::UnsupportedGeometryType(_)) => curve_bounds(wkb),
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

/// Encode a geometry as a GeoPackage geometry.
pub(crate) fn geometry_to_gpkg_geometry<G>(geometry: &G, srs_id: i32) -> Result<Vec<u8>>
where
    G: GeometryTrait<T = f64>,
{
    let wkb_size = wkb::writer::geometry_wkb_size(geometry);
    let mut geom = gpkg_geometry_header(geometry, srs_id, wkb_size);
    let wkb_offset = geom.len();
    wkb::writer::write_geometry(&mut geom, geometry, &Default::default())?;

    // `wkb::writer` can generate invalid WKB without an error, e.g. for a `Rect` or a
    // polygon that has interiors but no exterior (wkb 0.9.3). Parsing is cheap because
    // it doesn't visit the coordinates.
    let written = &geom[wkb_offset..];
    if Wkb::try_new(written)?.buf().len() != written.len() {
        return Err(WkbError::General("the geometry was encoded as invalid WKB".into()).into());
    }

    Ok(geom)
}

/// Wrap WKB as a GeoPackage geometry without encoding it again.
#[cfg(any(feature = "arrow", test))]
pub(crate) fn wkb_to_gpkg_geometry<'a>(wkb: Wkb<'a>, srs_id: i32) -> Result<Vec<u8>> {
    let mut geom = gpkg_geometry_header(&wkb, srs_id, wkb.buf().len());
    geom.extend_from_slice(wkb.buf());
    Ok(geom)
}

/// Create a buffer that contains the header and has the capacity to append the WKB.
///
/// The header has an envelope so that the bounds are available without visiting all
/// the coordinates. The exceptions are points, whose bounds are cheap to compute, and
/// geometries without valid bounds. If the geometry is empty, the flag for it is set.
// cf. https://www.geopackage.org/spec140/index.html#gpb_format
fn gpkg_geometry_header<G>(geometry: &G, srs_id: i32, wkb_size: usize) -> Vec<u8>
where
    G: GeometryTrait<T = f64>,
{
    let bounds = Bounds::from_geometry(geometry);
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

    /// Little endian WKB with the type code, and the body.
    pub(crate) fn raw_wkb(code: u32, body: &[&[u8]]) -> Vec<u8> {
        let mut buf = vec![1];
        buf.extend_from_slice(&code.to_le_bytes());
        buf.extend(body.concat());
        buf
    }

    pub(crate) fn coords(values: &[f64]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_le_bytes()).collect()
    }

    /// The header of a GeoPackage geometry, without WKB after it.
    fn header(flags: u8, envelope: &[[u8; 8]]) -> Vec<u8> {
        let mut header = vec![0x47, 0x50, 0x00, flags, 0, 0, 0, 0];
        header.extend(envelope.iter().flatten());
        header
    }

    #[test]
    fn gpkg_geometry_roundtrip() -> Result<()> {
        let point = Point::new(3.0, -1.0);
        let mut buf = Vec::new();
        wkb::writer::write_geometry(&mut buf, &point, &Default::default())?;
        let wkb = Wkb::try_new(&buf)?;
        let expected = wkb.buf().to_vec();
        let gpkg_blob = wkb_to_gpkg_geometry(wkb, 4326)?;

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

            assert_eq!(geometry_to_gpkg_geometry(&geometry, 4326)?, expected);
            assert_eq!(wkb_to_gpkg_geometry(Wkb::try_new(&wkb)?, 4326)?, expected);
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
            let blob = geometry_to_gpkg_geometry(&geometry, 4326)?;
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
                geometry_to_gpkg_geometry(&geometry, 4326)?,
                expected,
                "{geometry:?}"
            );
            assert_eq!(
                wkb_to_gpkg_geometry(Wkb::try_new(&wkb)?, 4326)?,
                expected,
                "{geometry:?}"
            );
            assert_eq!(gpkg_geometry_bounds(&expected)?, None);
        }
        Ok(())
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
                Ok(blob) => blob,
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

    #[test]
    fn parse_wkb_rejects_types_that_wkb_misreads() -> Result<()> {
        // Large enough to be parsed as any type, with no member or ring.
        let zeros: &[u8] = &[0; 32];
        // CircularString, CompoundCurve, CurvePolygon, MultiCurve, MultiSurface,
        // Curve, Surface, PolyhedralSurface, TIN, and Triangle
        for code in 8..=17 {
            for code in [code, code + 1000, code + 3000, code | 0x8000_0000] {
                let wkb = raw_wkb(code, &[zeros]);
                let result = parse_wkb(&wkb);
                assert!(
                    matches!(result, Err(GpkgError::UnsupportedGeometryType(_))),
                    "{code}: {result:?}"
                );
            }
        }

        let [one, two] = [1u32, 2].map(u32::to_le_bytes);
        let line = raw_wkb(2, &[&two, &coords(&[0.0, 1.0, 2.0, 3.0])]);
        let point = raw_wkb(1, &[&coords(&[0.0, 1.0])]);
        // `Wkb` reads a wrong size from some of them, or fails.
        for curve in [
            raw_wkb(8, &[&line[5..]]),   // CircularString
            raw_wkb(9, &[&one, &line]),  // CompoundCurve
            raw_wkb(10, &[&one, &line]), // CurvePolygon
            raw_wkb(11, &[&[0; 4]]),     // MultiCurve
        ] {
            let collection = raw_wkb(7, &[&two, &curve, &point]);
            for wkb in [
                raw_wkb(7, &[&two, &point, &curve]),
                raw_wkb(7, &[&two, &point, &collection]),
                raw_wkb(0x2000_0007, &[&4326u32.to_le_bytes(), &one, &collection]),
                collection,
            ] {
                let result = parse_wkb(&wkb);
                assert!(
                    matches!(result, Err(GpkgError::UnsupportedGeometryType(_))),
                    "{result:?}"
                );
            }
        }

        // Invalid WKB: too short, an invalid byte order, and a collection that has no
        // count, has too few members, or is nested too deep
        let mut nested = point.clone();
        for _ in 0..200 {
            nested = raw_wkb(7, &[&one, &nested]);
        }
        for wkb in [
            &[][..],
            &[1, 1, 0],
            &[2, 1, 0, 0, 0],
            &raw_wkb(7, &[]),
            &raw_wkb(7, &[&u32::MAX.to_le_bytes(), &point]),
            &nested,
        ] {
            let result = parse_wkb(wkb);
            assert!(matches!(result, Err(GpkgError::Wkb(_))), "{result:?}");
        }
        Ok(())
    }

    #[test]
    fn bounds_of_a_curve() -> Result<()> {
        let blob = |flags: u8, envelope: &[f64], body: &[u8]| {
            let envelope: Vec<_> = envelope.iter().map(|v| v.to_le_bytes()).collect();
            [header(flags, &envelope), raw_wkb(8, &[body])].concat()
        };
        // A half circle, whose top is not one of the points
        let xy = coords(&[1.0, 0.0, 0.6, 0.8, -1.0, 0.0]);
        let arc = [&3u32.to_le_bytes()[..], &xy].concat();
        let empty = &0u32.to_le_bytes();

        let expected = Some(Bounds {
            minx: 1.0,
            maxx: 2.0,
            miny: 3.0,
            maxy: 4.0,
        });
        // The envelope is used if there is one.
        let with_envelope = blob(0b0_0011, &[1.0, 2.0, 3.0, 4.0], &arc);
        assert_eq!(gpkg_geometry_bounds(&with_envelope)?, expected);

        let bounds = gpkg_geometry_bounds(&blob(0b0_0001, &[], &arc))?.expect("not empty");
        let actual = [bounds.minx, bounds.maxx, bounds.miny, bounds.maxy];
        for (actual, expected) in actual.iter().zip([-1.0, 1.0, 0.0, 1.0]) {
            assert!((actual - expected).abs() < 1e-9, "{bounds:?}");
        }

        for flags in [0b0_0001, 0b1_0001] {
            assert_eq!(gpkg_geometry_bounds(&blob(flags, &[], empty))?, None);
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
