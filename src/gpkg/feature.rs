use crate::Value;
use crate::error::{GpkgError, Result};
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
        G: geo_traits::GeometryTrait<T = f64>,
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

/// What the header of a GeoPackage geometry blob says about the extent of the
/// geometry. It serves a reader that can't read the geometry itself, e.g. a
/// curve of the `gpkg_geom_CIRCULARSTRING` extension.
#[derive(Debug, PartialEq)]
pub(crate) enum GpkgHeaderExtent {
    /// The geometry is flagged as empty.
    Empty,
    /// The envelope of the geometry.
    Envelope {
        minx: f64,
        maxx: f64,
        miny: f64,
        maxy: f64,
    },
    /// The header has no usable envelope, or is not valid.
    Unknown,
}

// cf. https://www.geopackage.org/spec140/index.html#gpb_format
pub(crate) fn gpkg_geometry_header_extent(b: &[u8]) -> GpkgHeaderExtent {
    if !b.starts_with(b"GP") || gpkg_geometry_to_wkb_bytes(b).is_err() {
        return GpkgHeaderExtent::Unknown;
    }

    let flags = b[3];
    if flags & 0b00010000 != 0 {
        return GpkgHeaderExtent::Empty;
    }
    if flags & 0b00001110 == 0 {
        return GpkgHeaderExtent::Unknown;
    }

    // Every kind of envelope starts with minx, maxx, miny, maxy.
    let is_little_endian = flags & 0b00000001 != 0;
    let value = |index: usize| {
        let offset = 8 + 8 * index;
        let bytes: [u8; 8] = b[offset..offset + 8].try_into().expect("8 bytes");
        if is_little_endian {
            f64::from_le_bytes(bytes)
        } else {
            f64::from_be_bytes(bytes)
        }
    };
    let (minx, maxx, miny, maxy) = (value(0), value(1), value(2), value(3));
    // This is false for NaN, too, which is in the envelope of an empty
    // geometry.
    if minx <= maxx && miny <= maxy {
        GpkgHeaderExtent::Envelope {
            minx,
            maxx,
            miny,
            maxy,
        }
    } else {
        GpkgHeaderExtent::Unknown
    }
}

pub(crate) fn gpkg_geometry_to_wkb<'a>(b: &'a [u8]) -> Result<Wkb<'a>> {
    Ok(Wkb::try_new(gpkg_geometry_to_wkb_bytes(b)?)?)
}

// cf. https://www.geopackage.org/spec140/index.html#gpb_format
pub(crate) fn wkb_to_gpkg_geometry<'a>(wkb: Wkb<'a>, srs_id: u32) -> Result<Vec<u8>> {
    let mut geom = Vec::with_capacity(wkb.buf().len() + 8);
    geom.extend_from_slice(&[
        0x47u8, // magic
        0x50u8, // magic
        0x00u8, // version
        0x01u8, // flags (little endian SRS ID, no envelope)
    ]);
    geom.extend_from_slice(&srs_id.to_le_bytes());
    geom.extend_from_slice(wkb.buf());

    Ok(geom)
}

#[cfg(test)]
mod tests {
    use super::{
        GpkgHeaderExtent, gpkg_geometry_header_extent, gpkg_geometry_to_wkb, wkb_to_gpkg_geometry,
    };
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
        let gpkg_blob = wkb_to_gpkg_geometry(wkb, 4326)?;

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

    /// A geometry blob with the given flags and envelope, and no geometry.
    fn header(flags: u8, envelope: &[f64]) -> Vec<u8> {
        let mut blob = vec![b'G', b'P', 0, flags, 0, 0, 0, 0];
        for value in envelope {
            if flags & 1 != 0 {
                blob.extend_from_slice(&value.to_le_bytes());
            } else {
                blob.extend_from_slice(&value.to_be_bytes());
            }
        }
        blob
    }

    #[test]
    fn gpkg_geometry_header_extent_reads_the_envelope() {
        let envelope = GpkgHeaderExtent::Envelope {
            minx: 1.5,
            maxx: 2.5,
            miny: -4.0,
            maxy: -3.0,
        };
        // Little endian and big endian, and the longer kinds of envelopes.
        let xy = [1.5, 2.5, -4.0, -3.0];
        let xyz = [1.5, 2.5, -4.0, -3.0, 7.0, 8.0];
        let xyzm = [1.5, 2.5, -4.0, -3.0, 7.0, 8.0, 9.0, 10.0];
        assert_eq!(gpkg_geometry_header_extent(&header(0b0011, &xy)), envelope);
        assert_eq!(gpkg_geometry_header_extent(&header(0b0010, &xy)), envelope);
        assert_eq!(gpkg_geometry_header_extent(&header(0b0101, &xyz)), envelope);
        assert_eq!(gpkg_geometry_header_extent(&header(0b0110, &xyz)), envelope);
        assert_eq!(
            gpkg_geometry_header_extent(&header(0b1001, &xyzm)),
            envelope
        );
    }

    #[test]
    fn gpkg_geometry_header_extent_of_headers_without_usable_envelope() {
        let nan = f64::NAN;
        // Flagged as empty, with and without an envelope.
        assert_eq!(
            gpkg_geometry_header_extent(&header(0b10001, &[])),
            GpkgHeaderExtent::Empty
        );
        assert_eq!(
            gpkg_geometry_header_extent(&header(0b10011, &[nan, nan, nan, nan])),
            GpkgHeaderExtent::Empty
        );

        for blob in [
            // No envelope.
            header(0b0001, &[]),
            // Not an extent.
            header(0b0011, &[nan, nan, nan, nan]),
            header(0b0011, &[2.0, 1.0, 0.0, 0.0]),
            header(0b0011, &[0.0, 0.0, 2.0, 1.0]),
            // Shorter than the envelope that the flags declare.
            header(0b0011, &[1.0, 2.0, 3.0]),
            // Invalid flags, no header at all, and not a GeoPackage geometry.
            header(0b1111, &[1.0, 2.0, 3.0, 4.0]),
            vec![b'G', b'P'],
            vec![0; 40],
        ] {
            assert_eq!(
                gpkg_geometry_header_extent(&blob),
                GpkgHeaderExtent::Unknown,
                "{blob:?}"
            );
        }
    }
}
