use crate::Value;
use crate::error::{GpkgError, Result};
use geo_traits::{
    GeometryCollectionTrait, GeometryTrait, GeometryType, MultiLineStringTrait, MultiPointTrait,
    MultiPolygonTrait,
};
use std::collections::HashMap;
use std::rc::Rc;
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

/// Strip GeoPackage header and envelope bytes to access raw WKB.
// cf. https://www.geopackage.org/spec140/index.html#gpb_format
pub(crate) fn gpkg_geometry_to_wkb_bytes(b: &[u8]) -> Result<&[u8]> {
    if b.len() < 8 {
        return Err(GpkgError::InvalidGpkgGeometryLength {
            len: b.len(),
            minimum: 8,
        });
    }

    let flags = b[3];
    let envelope_size: usize = match flags & 0b00001110 {
        0b00000000 => 0,  // no envelope
        0b00000010 => 32, // envelope is [minx, maxx, miny, maxy], 32 bytes
        0b00000100 => 48, // envelope is [minx, maxx, miny, maxy, minz, maxz], 48 bytes
        0b00000110 => 48, // envelope is [minx, maxx, miny, maxy, minm, maxm], 48 bytes
        0b00001000 => 64, // envelope is [minx, maxx, miny, maxy, minz, maxz, minm, maxm], 64 bytes
        _ => {
            return Err(GpkgError::InvalidGpkgGeometryFlags(flags));
        }
    };
    let offset = 8 + envelope_size;
    if b.len() < offset {
        return Err(GpkgError::InvalidGpkgGeometryEnvelope {
            len: b.len(),
            required: offset,
        });
    }

    Ok(&b[offset..])
}

pub(crate) fn gpkg_geometry_to_wkb<'a>(b: &'a [u8]) -> Result<Wkb<'a>> {
    Ok(Wkb::try_new(gpkg_geometry_to_wkb_bytes(b)?)?)
}

/// The size of the GeoPackage header this crate writes (no envelope).
const GPKG_HEADER_SIZE: usize = 8;

// cf. https://www.geopackage.org/spec140/index.html#gpb_format
fn gpkg_header(srs_id: u32) -> [u8; GPKG_HEADER_SIZE] {
    let [s0, s1, s2, s3] = srs_id.to_le_bytes();
    [
        0x47, 0x50, // magic
        0x00, // version
        0x01, // flags (little endian SRS ID, no envelope)
        s0, s1, s2, s3,
    ]
}

/// Encode a geometry as a GeoPackage geometry.
pub(crate) fn geometry_to_gpkg_geometry<G>(geometry: &G, srs_id: u32) -> Result<Vec<u8>>
where
    G: GeometryTrait<T = f64>,
{
    let mut geom = Vec::with_capacity(GPKG_HEADER_SIZE + wkb::writer::geometry_wkb_size(geometry));
    geom.extend_from_slice(&gpkg_header(srs_id));
    wkb::writer::write_geometry(&mut geom, geometry, &Default::default())?;
    // The writer can produce WKB that can't be read back (e.g. for a rect with
    // Z, or for too deeply nested collections), so check it before storing it.
    // Otherwise, it would make the rebuild of the spatial index fail later.
    Wkb::try_new(&geom[GPKG_HEADER_SIZE..])?;
    Ok(geom)
}

/// Convert WKB to a GeoPackage geometry. The bytes are copied as they are,
/// except for EWKB, which is encoded again because GeoPackage allows only ISO
/// WKB.
pub(crate) fn wkb_to_gpkg_geometry(wkb: &Wkb<'_>, srs_id: u32) -> Result<Vec<u8>> {
    if contains_ewkb(wkb)? {
        return geometry_to_gpkg_geometry(wkb, srs_id);
    }

    let buf = wkb.buf();
    let mut geom = Vec::with_capacity(GPKG_HEADER_SIZE + buf.len());
    geom.extend_from_slice(&gpkg_header(srs_id));
    geom.extend_from_slice(buf);
    Ok(geom)
}

/// The flags in the geometry type of EWKB: Z, M, and SRID.
const EWKB_FLAGS: u32 = 0xE000_0000;
const EWKB_FLAG_SRID: u32 = 0x2000_0000;

/// Return the EWKB flags of the WKB geometry that `buf` starts with. They are 0
/// if it is ISO WKB.
///
/// `Wkb::try_new()` looks only at the lowest 3 bits of the geometry type, so it
/// accepts the types it doesn't support, and misreads them (e.g. a CurvePolygon,
/// 10, as a LineString, 2). This rejects them.
fn ewkb_flags(buf: &[u8]) -> Result<u32> {
    let code = match *buf {
        [0, a, b, c, d, ..] => u32::from_be_bytes([a, b, c, d]),
        [1, a, b, c, d, ..] => u32::from_le_bytes([a, b, c, d]),
        // The reader has already checked the header of the outermost geometry.
        _ => {
            return Err(GpkgError::UnsupportedGeometryType(
                "WKB geometry with an invalid header".to_string(),
            ));
        }
    };
    let iso_code = code & !EWKB_FLAGS;
    // The thousands are the dimension: XY, XYZ, XYM, and XYZM.
    if !matches!(iso_code % 1000, 1..=7) || iso_code / 1000 > 3 {
        return Err(GpkgError::UnsupportedGeometryType(format!(
            "WKB geometry type {iso_code}"
        )));
    }
    Ok(code & EWKB_FLAGS)
}

/// Check whether a geometry, or any geometry in it, is EWKB. This fails if there
/// is one that can't be stored.
fn contains_ewkb(wkb: &Wkb<'_>) -> Result<bool> {
    let mut is_ewkb = ewkb_flags(wkb.buf())? != 0;
    match wkb.as_type() {
        GeometryType::MultiPoint(points) => {
            for i in 0..points.num_points() {
                let offset = points.point_offset(i as u64) as usize;
                let flags = ewkb_flags(&points.buf()[offset..])?;
                // The reader assumes that the points don't have an SRID, so it
                // would misread them.
                if flags & EWKB_FLAG_SRID != 0 {
                    return Err(GpkgError::UnsupportedGeometryType(
                        "EWKB MultiPoint whose points have an SRID".to_string(),
                    ));
                }
                is_ewkb |= flags != 0;
            }
        }
        GeometryType::MultiLineString(lines) => {
            for line in lines.line_strings() {
                is_ewkb |= ewkb_flags(line.buf())? != 0;
            }
        }
        GeometryType::MultiPolygon(polygons) => {
            for polygon in polygons.polygons() {
                is_ewkb |= ewkb_flags(polygon.buf())? != 0;
            }
        }
        GeometryType::GeometryCollection(collection) => {
            for geometry in collection.geometries() {
                is_ewkb |= contains_ewkb(geometry)?;
            }
        }
        _ => {}
    }
    Ok(is_ewkb)
}

#[cfg(test)]
mod tests {
    use super::{
        GPKG_HEADER_SIZE, geometry_to_gpkg_geometry, gpkg_geometry_to_wkb, wkb_to_gpkg_geometry,
    };
    use crate::error::GpkgError;
    use crate::{Result, Value};
    use geo_types::{Geometry, GeometryCollection, LineString, MultiPoint, Point, Polygon};
    use wkb::reader::Wkb;

    #[test]
    fn gpkg_geometry_roundtrip() -> Result<()> {
        let point = Point::new(3.0, -1.0);
        let mut buf = Vec::new();
        wkb::writer::write_geometry(&mut buf, &point, &Default::default())?;
        let wkb = Wkb::try_new(&buf)?;
        let expected = wkb.buf().to_vec();
        let gpkg_blob = wkb_to_gpkg_geometry(&wkb, 4326)?;

        let recovered = gpkg_geometry_to_wkb(&gpkg_blob)?;
        assert_eq!(recovered.buf(), expected.as_slice());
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
    fn property_invalid_index_reports_error() -> Result<()> {
        let feature =
            super::GpkgFeature::new(1, Point::new(0.0, 0.0), vec![Value::Integer(1)], &["value"])?;
        let value = feature.property("missing");
        assert!(value.is_none());
        Ok(())
    }

    fn iso_wkb(geometry: impl Into<Geometry>) -> Vec<u8> {
        let mut buf = Vec::new();
        wkb::writer::write_geometry(&mut buf, &geometry.into(), &Default::default()).unwrap();
        buf
    }

    /// Little endian WKB with the type code, and the body.
    fn raw_wkb(code: u32, body: &[&[u8]]) -> Vec<u8> {
        let mut buf = vec![1];
        buf.extend_from_slice(&code.to_le_bytes());
        buf.extend(body.concat());
        buf
    }

    /// Add an SRID to little endian ISO WKB.
    fn with_srid(wkb: &[u8]) -> Vec<u8> {
        let code = u32::from_le_bytes(wkb[1..5].try_into().unwrap()) | 0x2000_0000;
        raw_wkb(code, &[&4326u32.to_le_bytes(), &wkb[5..]])
    }

    fn convert(wkb: &[u8]) -> Result<Vec<u8>> {
        let mut geom = wkb_to_gpkg_geometry(&Wkb::try_new(wkb)?, 4326)?;
        Ok(geom.split_off(GPKG_HEADER_SIZE))
    }

    #[test]
    fn converts_ewkb_nested_in_iso_wkb() -> Result<()> {
        let one = &1u32.to_le_bytes();
        let line = LineString::from(vec![(0.0, 0.0), (1.0, 2.0)]);
        let polygon = Polygon::new(
            LineString::from(vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)]),
            vec![],
        );
        for (code, member) in [
            (5, Geometry::from(line.clone())),
            (6, polygon.into()),
            (7, Point::new(1.0, 2.0).into()),
            (7, line.into()),
            (7, MultiPoint::from(vec![(1.0, 2.0), (3.0, 4.0)]).into()),
        ] {
            let member = iso_wkb(member);
            let expected = raw_wkb(code, &[one, &member]);
            assert_eq!(convert(&expected)?, expected);

            let ewkb = raw_wkb(code, &[one, &with_srid(&member)]);
            assert_eq!(convert(&ewkb)?, expected);

            // Nested more deeply
            let ewkb = raw_wkb(7, &[one, &ewkb]);
            assert_eq!(convert(&ewkb)?, raw_wkb(7, &[one, &expected]));
        }
        Ok(())
    }

    #[test]
    fn converts_ewkb_multi_point() -> Result<()> {
        // PostGIS sets the Z flag also on the points, but the SRID only on the whole.
        let coords: Vec<u8> = [1.0f64, 2.0, 3.0]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        let one = &1u32.to_le_bytes();
        let ewkb = with_srid(&raw_wkb(
            0x8000_0004,
            &[one, &raw_wkb(0x8000_0001, &[&coords])],
        ));
        let expected = raw_wkb(1004, &[one, &raw_wkb(1001, &[&coords])]);
        assert_eq!(convert(&ewkb)?, expected);

        // The reader can't read this.
        let point = with_srid(&iso_wkb(Point::new(1.0, 2.0)));
        let result = convert(&raw_wkb(4, &[one, &point]));
        assert!(matches!(result, Err(GpkgError::UnsupportedGeometryType(_))));
        Ok(())
    }

    #[test]
    fn rejects_unsupported_wkb_types() -> Result<()> {
        let one = &1u32.to_le_bytes();
        let ring = iso_wkb(LineString::from(vec![
            (0.0, 0.0),
            (1.0, 0.0),
            (1.0, 1.0),
            (0.0, 0.0),
        ]));
        let empty = &0u32.to_le_bytes();
        for curve in [
            raw_wkb(9, &[one, &ring]),           // CompoundCurve
            raw_wkb(10, &[one, &ring]),          // CurvePolygon
            raw_wkb(1010, &[one, &ring]),        // CurvePolygon Z
            raw_wkb(0x8000_000A, &[one, &ring]), // CurvePolygon Z in EWKB
            raw_wkb(11, &[empty]),               // MultiCurve
        ] {
            for wkb in [raw_wkb(7, &[one, &curve]), curve] {
                // `Wkb` accepts it.
                let wkb = Wkb::try_new(&wkb)?;
                let result = wkb_to_gpkg_geometry(&wkb, 4326);
                assert!(
                    matches!(result, Err(GpkgError::UnsupportedGeometryType(_))),
                    "{result:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn rejects_geometry_that_cannot_be_read_back() -> Result<()> {
        let mut geometry = Geometry::from(Point::new(1.0, 2.0));
        for _ in 0..200 {
            geometry = Geometry::GeometryCollection(GeometryCollection::from(vec![geometry]));
        }
        let result = geometry_to_gpkg_geometry(&geometry, 4326);
        assert!(matches!(result, Err(GpkgError::Wkb(_))), "{result:?}");
        Ok(())
    }
}
