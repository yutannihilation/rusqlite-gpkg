use crate::error::GpkgError;
use wkb::reader::{Dimension, GeometryType, Wkb};

/// Logical column types used by GeoPackage layers and DDL helpers.
#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub enum ColumnType {
    /// Boolean value stored as an integer 0/1.
    Boolean,
    /// UTF-8 text column.
    Varchar,
    /// Floating point column (SQLite REAL).
    Double,
    /// Integer column (SQLite INTEGER).
    Integer,
    /// Geometry column stored as a GeoPackage BLOB.
    Geometry,
    /// Raw binary data column (SQLite BLOB).
    Blob,
    /// ISO 8601 date stored as TEXT (`YYYY-MM-DD`).
    Date,
    /// ISO 8601 date-time stored as TEXT (`YYYY-MM-DDTHH:MM:SS.SSSZ`).
    Datetime,
}

/// Column definition used when creating or describing layer properties.
#[derive(Clone, Debug)]
pub struct ColumnSpec {
    pub name: String,
    pub column_type: ColumnType,
}

/// Layer-wide metadata and property column definitions.
#[derive(Clone, Debug)]
pub struct GpkgLayerMetadata {
    pub primary_key_column: String,
    pub geometry_column: String,
    pub geometry_type: GeometryType,
    pub geometry_dimension: Dimension,
    pub srs_id: u32,
    pub other_columns: Vec<ColumnSpec>,
}

/// The tiling structure of a tile pyramid: its spatial reference system, the
/// bounding box that all zoom levels share, and one [`TileMatrix`] per zoom
/// level (`gpkg_tile_matrix_set` and `gpkg_tile_matrix` in the GeoPackage spec).
///
/// `(min_x, max_y)` is the upper-left corner of tile (0, 0) at every zoom
/// level. The bounding box must be exact: at each zoom level, its width must
/// equal `matrix_width * tile_width * pixel_x_size`, and its height must equal
/// `matrix_height * tile_height * pixel_y_size`. It may be larger than the area
/// that actually has tiles.
///
/// `Gpkg::create_tile_pyramid()` accepts a relative difference of up to 1e-3
/// in these sizes, the same as GDAL's GeoPackage validator, and needs at least
/// one zoom level.
#[derive(Clone, Debug, PartialEq)]
pub struct TileMatrixSet {
    /// The `srs_id` in `gpkg_spatial_ref_sys`. It can be negative: `-1` is the
    /// undefined Cartesian SRS, which GDAL uses for a raster without a
    /// coordinate reference system.
    pub srs_id: i32,
    pub min_x: f64,
    pub min_y: f64,
    pub max_x: f64,
    pub max_y: f64,
    /// The zoom levels. `Gpkg::create_tile_pyramid()` accepts any order;
    /// `GpkgTilePyramid::tile_matrix_set()` returns them sorted by `zoom_level`.
    pub matrices: Vec<TileMatrix>,
}

impl TileMatrixSet {
    /// Returns the tile matrix of the given zoom level, if the set has one.
    pub fn matrix(&self, zoom_level: u32) -> Option<&TileMatrix> {
        self.matrices.iter().find(|m| m.zoom_level == zoom_level)
    }
}

/// The grid of tiles at one zoom level of a tile pyramid (a row of
/// `gpkg_tile_matrix` in the GeoPackage spec).
#[derive(Clone, Debug, PartialEq)]
pub struct TileMatrix {
    pub zoom_level: u32,
    /// Number of tile columns.
    pub matrix_width: u32,
    /// Number of tile rows.
    pub matrix_height: u32,
    /// Tile width in pixels.
    pub tile_width: u32,
    /// Tile height in pixels.
    pub tile_height: u32,
    /// Pixel width in the units of the spatial reference system.
    pub pixel_x_size: f64,
    /// Pixel height in the units of the spatial reference system.
    pub pixel_y_size: f64,
}

/// Image format of an encoded tile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TileFormat {
    Png,
    Jpeg,
    /// Requires the `gpkg_webp` extension, which `GpkgTilePyramid::put_tile()`
    /// declares automatically.
    Webp,
    /// Not allowed in a tile pyramid of `data_type = 'tiles'`. The Tiled
    /// Gridded Coverage Data extension uses it.
    Tiff,
}

impl TileFormat {
    /// Detects the format from the first bytes of an encoded image. This does
    /// not check that the rest of the data is a valid image.
    pub fn detect(data: &[u8]) -> Option<Self> {
        const PNG: &[u8] = &[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
        const JPEG: &[u8] = &[0xFF, 0xD8, 0xFF];
        const TIFF_LITTLE_ENDIAN: &[u8] = &[b'I', b'I', 0x2A, 0x00];
        const TIFF_BIG_ENDIAN: &[u8] = &[b'M', b'M', 0x00, 0x2A];

        if data.starts_with(PNG) {
            Some(Self::Png)
        } else if data.starts_with(JPEG) {
            Some(Self::Jpeg)
        } else if data.len() >= 12 && &data[..4] == b"RIFF" && &data[8..12] == b"WEBP" {
            Some(Self::Webp)
        } else if data.starts_with(TIFF_LITTLE_ENDIAN) || data.starts_with(TIFF_BIG_ENDIAN) {
            Some(Self::Tiff)
        } else {
            None
        }
    }

    /// Reads the size of an encoded image in pixels, as `(width, height)`, from
    /// its header. `data` must be in this format; the image is not decoded.
    ///
    /// Returns `None` if the header is cut short or malformed, and for TIFF.
    pub(crate) fn image_size(self, data: &[u8]) -> Option<(u32, u32)> {
        match self {
            Self::Png => png_size(data),
            Self::Jpeg => jpeg_size(data),
            Self::Webp => webp_size(data),
            Self::Tiff => None,
        }
    }

    /// The MIME type that the GeoPackage spec uses for this format.
    pub fn mime_type(self) -> &'static str {
        match self {
            Self::Png => "image/png",
            Self::Jpeg => "image/jpeg",
            Self::Webp => "image/x-webp",
            Self::Tiff => "image/tiff",
        }
    }
}

// The `N` bytes that start at `at`, or `None` if `data` is too short.
fn bytes_at<const N: usize>(data: &[u8], at: usize) -> Option<[u8; N]> {
    data.get(at..)?.first_chunk().copied()
}

// The IHDR chunk always comes first: the signature (8 bytes), the chunk
// length (4), "IHDR" (4), and then the width and the height.
//
// cf. https://www.w3.org/TR/png-3/#11IHDR
fn png_size(data: &[u8]) -> Option<(u32, u32)> {
    if bytes_at(data, 12)? != *b"IHDR" {
        return None;
    }
    let width = u32::from_be_bytes(bytes_at(data, 16)?);
    let height = u32::from_be_bytes(bytes_at(data, 20)?);
    Some((width, height))
}

// The size is in the frame header (SOFn), which follows a variable number of
// other segments, for example Exif data or quantization tables. Each segment
// is a marker (0xFF and a marker byte) and, for most markers, a length that
// counts itself and the payload.
//
// cf. https://www.w3.org/Graphics/JPEG/itu-t81.pdf (B.1.1 and B.2.2)
fn jpeg_size(data: &[u8]) -> Option<(u32, u32)> {
    let u16_at = |at: usize| Some(u16::from_be_bytes(bytes_at(data, at)?));

    let mut at = 2; // after the start-of-image marker
    loop {
        // Bytes that belong to no segment are skipped, as libjpeg (and so
        // GDAL) does with a warning.
        if *data.get(at)? != 0xFF {
            at += 1;
            continue;
        }
        match *data.get(at + 1)? {
            // A marker may be preceded by any number of fill bytes.
            0xFF => at += 1,
            // Not a marker (0x00), which libjpeg skips too, and the markers
            // without a length: TEM and RSTn.
            0x00 | 0x01 | 0xD0..=0xD7 => at += 2,
            // A second start of image (SOI), which libjpeg refuses, or the
            // end (EOI) or the image data (SOS) before a frame header.
            0xD8..=0xDA => return None,
            // SOFn. The others in this range are DHT (0xC4), JPG (0xC8), and
            // DAC (0xCC). The payload is the sample precision (1 byte), the
            // height, and then the width.
            0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF => {
                let height = u16_at(at + 5)?;
                let width = u16_at(at + 7)?;
                return Some((width.into(), height.into()));
            }
            _ => {
                let length = usize::from(u16_at(at + 2)?);
                if length < 2 {
                    return None;
                }
                at += 2 + length;
            }
        }
    }
}

// After "RIFF", the file size, and "WEBP" (12 bytes), the first chunk is one
// of three kinds. Each starts with its name and its size (8 bytes), so its
// payload is at byte 20.
//
// cf. https://developers.google.com/speed/webp/docs/riff_container
fn webp_size(data: &[u8]) -> Option<(u32, u32)> {
    match &bytes_at(data, 12)? {
        // Lossy: a frame tag (3 bytes), a start code (3 bytes), and then the
        // width and the height in 14 bits each; the upper 2 bits are a scale.
        // cf. https://datatracker.ietf.org/doc/html/rfc6386#section-9.1
        b"VP8 " => {
            if bytes_at(data, 23)? != [0x9D, 0x01, 0x2A] {
                return None;
            }
            let width = u16::from_le_bytes(bytes_at(data, 26)?) & 0x3FFF;
            let height = u16::from_le_bytes(bytes_at(data, 28)?) & 0x3FFF;
            Some((width.into(), height.into()))
        }
        // Lossless: a signature byte, and then the width minus 1 and the
        // height minus 1 in 14 bits each.
        // cf. https://developers.google.com/speed/webp/docs/webp_lossless_bitstream_specification
        b"VP8L" => {
            if *data.get(20)? != 0x2F {
                return None;
            }
            let bits = u32::from_le_bytes(bytes_at(data, 21)?);
            Some(((bits & 0x3FFF) + 1, ((bits >> 14) & 0x3FFF) + 1))
        }
        // Extended, which a lossy image with transparency uses: flags
        // (4 bytes), and then the width minus 1 and the height minus 1 in
        // 3 bytes each.
        b"VP8X" => {
            let u24_at = |at: usize| {
                let [b0, b1, b2] = bytes_at(data, at)?;
                Some(u32::from_le_bytes([b0, b1, b2, 0]))
            };
            Some((u24_at(24)? + 1, u24_at(27)? + 1))
        }
        _ => None,
    }
}

/// Owned dynamic value used for feature properties.
///
/// `Value` mirrors SQLite's dynamic types and is the primary property container
/// in this crate. Access is explicit: `GpkgFeature::property` returns
/// `Option<Value>`, and callers convert using `try_into()` or pattern matching.
///
/// Common conversions:
/// - Integers: `i64`, `i32`, `u64`, etc.
/// - Floats: `f64`, `f32`
/// - Text: `String`, `&str`
/// - Geometry: `wkb::reader::Wkb<'_>` from `Value::Geometry` or `Value::Blob`
///
/// ```no_run
/// use rusqlite_gpkg::Value;
///
/// let value = Value::Text("alpha".to_string());
/// let name: &str = (&value).try_into()?;
/// # Ok::<(), rusqlite_gpkg::GpkgError>(())
/// ```
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
    Geometry(Vec<u8>), // we want to use Wkb struct here, but it requires a lifetime
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Value::Text(value.to_string())
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Value::Text(value)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Value::Integer(if value { 1 } else { 0 })
    }
}

macro_rules! impl_from_int {
    ($($t:ty),+ $(,)?) => {
        $(
            impl From<$t> for Value {
                #[inline]
                fn from(value: $t) -> Self {
                    Value::Integer(value as i64)
                }
            }
        )+
    };
}

macro_rules! impl_from_uint {
    ($($t:ty),+ $(,)?) => {
        $(
            impl From<$t> for Value {
                #[inline]
                fn from(value: $t) -> Self {
                    Value::Integer(value as i64)
                }
            }
        )+
    };
}

impl_from_int!(i8, i16, i32, i64, isize);
impl_from_uint!(u8, u16, u32, u64, usize);

impl From<f32> for Value {
    #[inline]
    fn from(value: f32) -> Self {
        Value::Real(value as f64)
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Value::Real(value)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(value: Option<T>) -> Self {
        match value {
            Some(v) => v.into(),
            None => Value::Null,
        }
    }
}

#[macro_export]
macro_rules! params {
    () => {
        &[]
    };
    ($($value:expr),+ $(,)?) => {
        &[$($crate::Value::from($value)),+]
    };
}

#[inline]
fn value_to_sql_output(value: &Value) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
    use rusqlite::types::{ToSqlOutput, ValueRef};

    let output = match value {
        Value::Null => ToSqlOutput::Borrowed(ValueRef::Null),
        Value::Integer(v) => ToSqlOutput::Borrowed(ValueRef::Integer(*v)),
        Value::Real(v) => ToSqlOutput::Borrowed(ValueRef::Real(*v)),
        Value::Text(s) => ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes())),
        Value::Blob(items) | Value::Geometry(items) => {
            ToSqlOutput::Borrowed(ValueRef::Blob(items.as_slice()))
        }
    };

    Ok(output)
}

impl rusqlite::ToSql for Value {
    #[inline]
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        value_to_sql_output(self)
    }
}

impl From<rusqlite::types::Value> for Value {
    #[inline]
    fn from(value: rusqlite::types::Value) -> Self {
        match value {
            rusqlite::types::Value::Null => Value::Null,
            rusqlite::types::Value::Integer(value) => Value::Integer(value),
            rusqlite::types::Value::Real(value) => Value::Real(value),
            rusqlite::types::Value::Text(value) => Value::Text(value),
            rusqlite::types::Value::Blob(value) => Value::Blob(value),
        }
    }
}

impl<'a> From<rusqlite::types::ValueRef<'a>> for Value {
    #[inline]
    fn from(value: rusqlite::types::ValueRef<'a>) -> Self {
        match value {
            rusqlite::types::ValueRef::Null => Value::Null,
            rusqlite::types::ValueRef::Integer(value) => Value::Integer(value),
            rusqlite::types::ValueRef::Real(value) => Value::Real(value),
            rusqlite::types::ValueRef::Text(value) => {
                let s = std::str::from_utf8(value).expect("invalid UTF-8");
                Value::Text(s.to_string())
            }
            rusqlite::types::ValueRef::Blob(value) => Value::Blob(value.to_vec()),
        }
    }
}

impl From<Value> for rusqlite::types::Value {
    #[inline]
    fn from(value: Value) -> Self {
        match value {
            Value::Null => rusqlite::types::Value::Null,
            Value::Integer(value) => rusqlite::types::Value::Integer(value),
            Value::Real(value) => rusqlite::types::Value::Real(value),
            Value::Text(value) => rusqlite::types::Value::Text(value),
            Value::Blob(value) | Value::Geometry(value) => rusqlite::types::Value::Blob(value),
        }
    }
}

#[inline]
fn value_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "NULL",
        Value::Integer(_) => "INTEGER",
        Value::Real(_) => "REAL",
        Value::Text(_) => "TEXT",
        Value::Blob(_) => "BLOB",
        Value::Geometry(_) => "GEOMETRY",
    }
}

#[inline]
fn invalid_type(expected: &'static str, value: &Value) -> GpkgError {
    GpkgError::ValueTypeMismatch {
        expected,
        actual: value_type_name(value),
    }
}

#[inline]
fn out_of_range(expected: &'static str) -> GpkgError {
    GpkgError::ValueOutOfRange { target: expected }
}

macro_rules! impl_try_from_int_ref {
    ($t:ty) => {
        impl TryFrom<&Value> for $t {
            type Error = GpkgError;

            #[inline]
            fn try_from(value: &Value) -> Result<Self, Self::Error> {
                match value {
                    Value::Integer(v) => {
                        <$t>::try_from(*v).map_err(|_| out_of_range(stringify!($t)))
                    }
                    _ => Err(invalid_type(stringify!($t), value)),
                }
            }
        }

        impl TryFrom<Value> for $t {
            type Error = GpkgError;

            #[inline]
            fn try_from(value: Value) -> Result<Self, Self::Error> {
                (&value).try_into()
            }
        }
    };
}

impl TryFrom<&Value> for i64 {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Integer(v) => Ok(*v),
            _ => Err(invalid_type("i64", value)),
        }
    }
}

impl TryFrom<Value> for i64 {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        (&value).try_into()
    }
}

impl_try_from_int_ref!(i32);
impl_try_from_int_ref!(i16);
impl_try_from_int_ref!(i8);
impl_try_from_int_ref!(isize);
impl_try_from_int_ref!(u64);
impl_try_from_int_ref!(u32);
impl_try_from_int_ref!(u16);
impl_try_from_int_ref!(u8);
impl_try_from_int_ref!(usize);

impl TryFrom<&Value> for f64 {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Real(v) => Ok(*v),
            Value::Integer(v) => Ok(*v as f64),
            _ => Err(invalid_type("f64", value)),
        }
    }
}

impl TryFrom<Value> for f64 {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        (&value).try_into()
    }
}

impl TryFrom<&Value> for f32 {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Real(v) => Ok(*v as f32),
            Value::Integer(v) => Ok(*v as f32),
            _ => Err(invalid_type("f32", value)),
        }
    }
}

impl TryFrom<Value> for f32 {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        (&value).try_into()
    }
}

impl TryFrom<&Value> for bool {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Integer(0) => Ok(false),
            Value::Integer(1) => Ok(true),
            _ => Err(invalid_type("bool", value)),
        }
    }
}

impl TryFrom<Value> for bool {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        (&value).try_into()
    }
}

impl<T> TryFrom<&Value> for Option<T>
where
    T: for<'a> TryFrom<&'a Value, Error = GpkgError>,
{
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Null => Ok(None),
            _ => Ok(Some(T::try_from(value)?)),
        }
    }
}

impl<T> TryFrom<Value> for Option<T>
where
    T: for<'a> TryFrom<&'a Value, Error = GpkgError>,
{
    type Error = GpkgError;

    #[inline]
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        (&value).try_into()
    }
}

impl TryFrom<Value> for String {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Text(s) => Ok(s),
            other => Err(invalid_type("String", &other)),
        }
    }
}

impl<'a> TryFrom<&'a Value> for &'a str {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &'a Value) -> Result<Self, Self::Error> {
        match value {
            Value::Text(s) => Ok(s.as_str()),
            _ => Err(invalid_type("&str", value)),
        }
    }
}

impl<'a> TryFrom<&'a Value> for Wkb<'a> {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &'a Value) -> Result<Self, Self::Error> {
        match value {
            Value::Geometry(bytes) => crate::gpkg::gpkg_geometry_to_wkb(bytes.as_slice()),
            Value::Blob(bytes) => {
                let bytes = bytes.as_slice();
                if bytes.len() >= 4 && bytes[0] == 0x47 && bytes[1] == 0x50 {
                    return crate::gpkg::gpkg_geometry_to_wkb(bytes);
                }
                Ok(Wkb::try_new(bytes)?)
            }
            _ => Err(invalid_type("Wkb", value)),
        }
    }
}

// When inserting, geom is a owned value, while the rest are borrowed value.
// This is a utility to handle these transparently.
enum SqlParam<'a> {
    Owned(Value),
    Borrowed(&'a Value),
}

impl<'a> rusqlite::ToSql for SqlParam<'a> {
    #[inline]
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        match self {
            SqlParam::Owned(value) => value.to_sql(),
            SqlParam::Borrowed(value) => value.to_sql(),
        }
    }
}

pub(crate) fn params_from_geom_and_properties<'p, P>(
    geom: Vec<u8>,
    properties: P,
    id: Option<i64>,
) -> impl rusqlite::Params
where
    P: IntoIterator<Item = &'p Value>,
{
    let params = std::iter::once(SqlParam::Owned(Value::Geometry(geom)))
        .chain(properties.into_iter().map(SqlParam::Borrowed))
        .chain(id.into_iter().map(|i| SqlParam::Owned(Value::Integer(i))));
    rusqlite::params_from_iter(params)
}

#[cfg(test)]
mod tests {
    use super::{GpkgError, Value};

    #[test]
    fn option_try_from_value_null_is_none() -> Result<(), GpkgError> {
        let value = Value::Null;
        let parsed: Option<i64> = value.try_into()?;
        assert_eq!(parsed, None);
        Ok(())
    }

    #[test]
    fn option_try_from_value_some_is_some() -> Result<(), GpkgError> {
        let value = Value::Integer(7);
        let parsed: Option<i64> = value.try_into()?;
        assert_eq!(parsed, Some(7));
        Ok(())
    }

    #[test]
    fn option_try_from_ref_handles_integer() -> Result<(), GpkgError> {
        let value = Value::Integer(42);
        let parsed: Option<i64> = (&value).try_into()?;
        assert_eq!(parsed, Some(42));
        Ok(())
    }
}
