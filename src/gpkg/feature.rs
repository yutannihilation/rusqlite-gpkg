use crate::Value;
use crate::error::{GpkgError, Result};
use geo_traits::GeometryTrait;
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
    Ok(geom)
}

/// Convert WKB to a GeoPackage geometry. The bytes are copied as they are,
/// except for EWKB, which is encoded again because GeoPackage allows only ISO
/// WKB.
pub(crate) fn wkb_to_gpkg_geometry(wkb: &Wkb<'_>, srs_id: u32) -> Result<Vec<u8>> {
    let buf = wkb.buf();
    if is_ewkb(buf) {
        return geometry_to_gpkg_geometry(wkb, srs_id);
    }

    let mut geom = Vec::with_capacity(GPKG_HEADER_SIZE + buf.len());
    geom.extend_from_slice(&gpkg_header(srs_id));
    geom.extend_from_slice(buf);
    Ok(geom)
}

/// Check whether WKB uses the EWKB flags (Z, M, or SRID), which are the highest
/// 3 bits of the geometry type.
fn is_ewkb(wkb: &[u8]) -> bool {
    // The geometry type follows the byte order: 0 is big endian, 1 is little endian.
    let highest_byte = match wkb {
        [0, b, ..] | [1, _, _, _, b, ..] => *b,
        _ => return false,
    };
    highest_byte & 0b1110_0000 != 0
}

#[cfg(test)]
mod tests {
    use super::{gpkg_geometry_to_wkb, wkb_to_gpkg_geometry};
    use crate::Result;
    use crate::Value;
    use geo_types::Point;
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
}
