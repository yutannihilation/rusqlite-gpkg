use std::error::Error;
use std::fmt;

use wkb::reader::{Dimension, GeometryType};

use crate::conversions::geometry_type_name;
use crate::types::DimensionSpec;

/// Crate error type for GeoPackage operations.
///
/// New variants can be added in any release, so a `match` on this needs a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum GpkgError {
    /// Wraps errors returned by `rusqlite`.
    Sql(rusqlite::Error),
    /// The database has tables but is not a GeoPackage, i.e., it has no `gpkg_contents`.
    NotAGeoPackage,
    /// Wraps errors returned by the `wkb` crate.
    Wkb(wkb::error::WkbError),
    /// Wraps errors returned by Arrow APIs.
    #[cfg(feature = "arrow")]
    Arrow(arrow_schema::ArrowError),
    /// Wraps errors returned by GeoArrow APIs.
    #[cfg(feature = "arrow")]
    GeoArrow(geoarrow_schema::error::GeoArrowError),
    /// Wraps errors returned by the `image` crate when decoding or encoding tiles.
    #[cfg(feature = "image")]
    #[cfg_attr(docsrs, doc(cfg(feature = "image")))]
    Image(image::ImageError),
    /// The type of a geometry is not supported (e.g., a curve), or a layer cannot be created
    /// with the geometry type
    /// ([`GeometryTypeSpec::Other`](crate::GeometryTypeSpec::Other)).
    UnsupportedGeometryType(String),
    /// A table cannot be created with a column of this type, because GeoPackage has no such
    /// type ([`ColumnType::Other`](crate::ColumnType::Other)).
    UnsupportedColumnType {
        column: String,
        declared_type: String,
    },
    /// Invalid `z` / `m` dimension flag in GeoPackage metadata.
    InvalidAxisRequirement { value: i8 },
    /// A `DimensionSpec` with optional Z or M cannot be converted to a single `Dimension`.
    InvalidDimension { z: i8, m: i8 },
    /// The geometry is not of the type that the layer declares.
    GeometryTypeMismatch {
        expected: GeometryType,
        actual: GeometryType,
    },
    /// The geometry has a Z or M value that the layer prohibits, or lacks one that is mandatory.
    GeometryDimensionMismatch {
        expected: DimensionSpec,
        actual: Dimension,
    },
    /// Property count did not match the layer schema.
    InvalidPropertyCount { expected: usize, got: usize },
    /// The batch size of a batched reader (e.g., `features_batch()`) is zero.
    InvalidBatchSize,
    /// Invalid GeoPackage geometry flags byte.
    InvalidGpkgGeometryFlags(u8),
    /// GeoPackage geometry blob is too short for the fixed header.
    InvalidGpkgGeometryLength { len: usize, minimum: usize },
    /// GeoPackage geometry blob is too short for the declared envelope payload.
    InvalidGpkgGeometryEnvelope { len: usize, required: usize },
    /// Dynamic `Value` type did not match the expected conversion target.
    ValueTypeMismatch {
        expected: &'static str,
        actual: &'static str,
    },
    /// Numeric conversion failed because the value is out of range.
    ValueOutOfRange { target: &'static str },
    /// Requested feature property does not exist in the feature.
    MissingProperty { property: String },
    /// A layer with the same name already exists.
    LayerAlreadyExists { layer_name: String },
    /// Attribute table must not contain geometry-typed columns.
    GeometryColumnInAttributeTable { column: String },
    /// Referenced `srs_id` does not exist in `gpkg_spatial_ref_sys`.
    MissingSpatialRefSysId { srs_id: i32 },
    /// The GeoPackage has no layer, attribute table, or tile pyramid of this name, i.e., the name
    /// is not in `gpkg_contents`.
    TableNotFound { table_name: String },
    /// The table is registered in the GeoPackage metadata (e.g., `gpkg_contents`) but does not
    /// exist in the database. See [`GpkgError::TableNotFound`] for a table that is not registered.
    MissingTable { table_name: String },
    /// Layer schema has multiple primary key columns, which is unsupported.
    CompositePrimaryKeyUnsupported { layer_name: String },
    /// Layer schema has no primary key column.
    MissingPrimaryKeyColumn { layer_name: String },
    /// A row has no usable ID, because its primary key is not an integer (e.g., text or NULL).
    /// Of the readers of this crate, only the Arrow ones support such keys, which they
    /// return as they are.
    NonIntegerPrimaryKey {
        column: String,
        actual: rusqlite::types::Type,
    },
    /// Rows cannot be inserted into the table, because SQLite would not assign a value to its
    /// primary key. It does so only for a column declared as `INTEGER PRIMARY KEY`; one of
    /// another type (e.g., `BIGINT`) would be NULL.
    PrimaryKeyNotAssigned { table_name: String, column: String },
    /// Layer schema has no geometry column, or the layer has no row in `gpkg_geometry_columns`.
    /// For an Arrow schema, a geometry column is a column with a GeoArrow extension type.
    MissingGeometryColumn { layer_name: String },
    /// The layer has no R-tree spatial index (e.g., `rebuild_spatial_index()` on a layer that
    /// was created without one).
    MissingSpatialIndex { layer_name: String },
    /// Attempted to use `get_layer()` on an attribute table (use `get_attribute_table()` instead).
    NotAFeatureLayer { layer_name: String },
    /// Attempted to use `get_attribute_table()` on a feature layer (use `get_layer()` instead).
    NotAnAttributeTable { layer_name: String },
    /// Attempted to use a tile pyramid method (e.g., `get_tile_pyramid()`) on a table that is
    /// not a tile pyramid (use `get_layer()` or `get_attribute_table()` instead).
    NotATilePyramid { table_name: String },
    /// The content is an SQL view, but the called method supports tables only (e.g., `get_layer()`
    /// on a layer defined as a view, or `delete_tile_pyramid()` on such a tile pyramid).
    NotATable { table_name: String },
    /// Table has a `data_type` in `gpkg_contents` that the called method does not support
    /// (e.g., `get_layer()` on a table of `"tiles"`), or that this crate does not support at all.
    UnsupportedDataType {
        layer_name: String,
        data_type: String,
    },
    /// A tile matrix set does not satisfy the constraints of the GeoPackage spec, or a tile
    /// pyramid has no tile matrix set.
    InvalidTileMatrixSet { reason: String },
    /// Tile data is in a format that the tile pyramid does not support. `format` is `None` when
    /// the data is not in any image format this crate recognizes.
    UnsupportedTileFormat {
        format: Option<crate::types::TileFormat>,
    },
    /// The tile address is outside the tile matrix of the zoom level, or the tile pyramid has
    /// no such zoom level.
    TileOutOfRange {
        zoom_level: u32,
        tile_column: u32,
        tile_row: u32,
    },
    /// A tile image is not of the size that the tile matrix of the zoom level declares. Sizes
    /// are `(width, height)` in pixels. `actual` is `None` when the size could not be read
    /// from the header of the image.
    TileSizeMismatch {
        zoom_level: u32,
        expected: (u32, u32),
        actual: Option<(u32, u32)>,
    },
    /// An extent whose values are not finite, or whose minimum is not less than its maximum.
    InvalidExtent { extent: [f64; 4] },
    /// A feature row has a `NULL` geometry value.
    NullGeometryValue,
    /// Hybrid/custom VFS registration or usage failed.
    Vfs(String),
    /// An Arrow reader got a value that cannot be converted to the Arrow type of its column without
    /// loss (e.g., `1.5` in an `INTEGER` column), or a NULL primary key.
    ///
    /// To read the other columns, leave out this one with
    /// [`ArrowGpkgReader::new_with_columns()`](crate::ArrowGpkgReader::new_with_columns).
    #[cfg(feature = "arrow")]
    InvalidArrowValue {
        column: String,
        expected: &'static str,
        /// The SQLite type and the value, e.g. `REAL 1.5`. A long text is cut, and a BLOB has only
        /// its length.
        actual: String,
    },
    /// A batch passed to an Arrow writer does not have the same columns as the first batch.
    #[cfg(feature = "arrow")]
    ArrowSchemaMismatch { reason: String },
    /// A column passed to an Arrow writer cannot be stored, because it conflicts with the primary
    /// key of the new table, or because it is the primary key and contains nulls.
    #[cfg(feature = "arrow")]
    InvalidPrimaryKeyColumn { column: String, reason: String },
    /// A column passed to an Arrow writer is of a data type that has no corresponding GeoPackage
    /// column type (e.g., `Time32` or `Struct`).
    #[cfg(feature = "arrow")]
    UnsupportedArrowType {
        column: String,
        data_type: arrow_schema::DataType,
    },
    /// A column passed to an Arrow writer has a value that its GeoPackage column type cannot
    /// represent without loss: a date or a timestamp whose year is not between 0 and 9999, or a
    /// timestamp more precise than a microsecond.
    #[cfg(feature = "arrow")]
    UnsupportedArrowValue {
        column: String,
        reason: &'static str,
    },
    /// The geometry column passed to [`ArrowGpkgWriter`](crate::ArrowGpkgWriter) is in an encoding
    /// that it doesn't support (e.g., `geoarrow.wkt` or `geoarrow.box`).
    #[cfg(feature = "arrow")]
    UnsupportedGeometryEncoding { column: String, encoding: String },
    /// The `srs_id` cannot be determined from the CRS of a GeoArrow geometry column, because the
    /// CRS is malformed, or is identified by neither an EPSG code nor `OGC:CRS84`. Or, the EPSG
    /// code is unknown and not registered in `gpkg_spatial_ref_sys`.
    #[cfg(feature = "arrow")]
    UnsupportedCrs { reason: String },
    /// The called method writes to the GeoPackage, but the connection is read-only (e.g., it was
    /// opened with [`Gpkg::open_read_only()`](crate::Gpkg::open_read_only)).
    ReadOnly,
    /// SQLite rolled back the whole transaction by itself because of an earlier error (e.g. a
    /// full disk), and the closure of [`GpkgLayer::bulk_write`][crate::GpkgLayer::bulk_write]
    /// ignored that error.
    TransactionRolledBack,
}

impl fmt::Display for GpkgError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(err) => write!(f, "{err}"),
            Self::NotAGeoPackage => write!(
                f,
                "the database is not a GeoPackage: it has tables, but no gpkg_contents"
            ),
            Self::Wkb(err) => write!(f, "{err}"),
            #[cfg(feature = "arrow")]
            Self::Arrow(err) => write!(f, "{err}"),
            #[cfg(feature = "arrow")]
            Self::GeoArrow(err) => write!(f, "{err}"),
            #[cfg(feature = "image")]
            Self::Image(err) => write!(f, "{err}"),
            Self::UnsupportedGeometryType(ty) => write!(f, "unsupported geometry type: {ty}"),
            Self::UnsupportedColumnType {
                column,
                declared_type,
            } => write!(
                f,
                "unsupported column type for column '{column}': {declared_type}"
            ),
            Self::InvalidAxisRequirement { value } => {
                write!(f, "invalid axis requirement (value={value})")
            }
            Self::InvalidDimension { z, m } => {
                write!(
                    f,
                    "geometry dimension cannot be represented as a single `Dimension` (z={z}, m={m})"
                )
            }
            Self::GeometryTypeMismatch { expected, actual } => write!(
                f,
                "cannot write a geometry of type {} to a layer of type {}",
                geometry_type_name(*actual),
                geometry_type_name(*expected)
            ),
            Self::GeometryDimensionMismatch { expected, actual } => write!(
                f,
                "cannot write a geometry of dimension {} to a layer where {}",
                match actual {
                    Dimension::Xy => "XY",
                    Dimension::Xyz => "XYZ",
                    Dimension::Xym => "XYM",
                    Dimension::Xyzm => "XYZM",
                },
                expected.describe()
            ),
            Self::InvalidPropertyCount { expected, got } => {
                write!(f, "invalid property count: expected {expected}, got {got}")
            }
            Self::InvalidBatchSize => write!(f, "batch_size must be greater than zero"),
            Self::InvalidGpkgGeometryFlags(flags) => {
                write!(f, "invalid gpkg geometry flags: {flags:#04x}")
            }
            Self::InvalidGpkgGeometryLength { len, minimum } => {
                write!(
                    f,
                    "invalid gpkg geometry length: got {len} bytes, expected at least {minimum}"
                )
            }
            Self::InvalidGpkgGeometryEnvelope { len, required } => {
                write!(
                    f,
                    "invalid gpkg geometry envelope length: got {len} bytes, required {required}"
                )
            }
            Self::ValueTypeMismatch { expected, actual } => {
                write!(f, "expected {expected}, got {actual}")
            }
            Self::ValueOutOfRange { target } => {
                write!(f, "value out of range for {target}")
            }
            Self::MissingProperty { property } => write!(f, "missing property: {property}"),
            Self::LayerAlreadyExists { layer_name } => {
                write!(f, "layer already exists: {layer_name}")
            }
            Self::GeometryColumnInAttributeTable { column } => {
                write!(
                    f,
                    "attribute tables must not contain geometry columns, but found column '{column}'"
                )
            }
            Self::MissingSpatialRefSysId { srs_id } => {
                write!(f, "srs_id {srs_id} not found in gpkg_spatial_ref_sys")
            }
            Self::TableNotFound { table_name } => {
                write!(f, "table '{table_name}' not found in gpkg_contents")
            }
            Self::MissingTable { table_name } => write!(
                f,
                "table '{table_name}' is registered in the GeoPackage metadata but does not exist"
            ),
            Self::CompositePrimaryKeyUnsupported { layer_name } => write!(
                f,
                "composite primary keys are not supported yet for layer: {layer_name}"
            ),
            Self::MissingPrimaryKeyColumn { layer_name } => {
                write!(f, "no primary key column found for layer: {layer_name}")
            }
            Self::NonIntegerPrimaryKey { column, actual } => write!(
                f,
                "primary key '{column}' must be an integer to be used as the ID of a row, but it is {actual}"
            ),
            Self::PrimaryKeyNotAssigned { table_name, column } => write!(
                f,
                "cannot insert into table '{table_name}', because its primary key '{column}' is not declared as INTEGER PRIMARY KEY, so SQLite does not assign a value to it"
            ),
            Self::MissingGeometryColumn { layer_name } => {
                write!(f, "no geometry column found for layer: {layer_name}")
            }
            Self::MissingSpatialIndex { layer_name } => {
                write!(f, "no R-tree spatial index found for layer: {layer_name}")
            }
            Self::NotAFeatureLayer { layer_name } => {
                write!(
                    f,
                    "'{layer_name}' is not a feature layer; use get_attribute_table() instead"
                )
            }
            Self::NotAnAttributeTable { layer_name } => {
                write!(
                    f,
                    "'{layer_name}' is not an attribute table; use get_layer() instead"
                )
            }
            Self::UnsupportedDataType {
                layer_name,
                data_type,
            } => {
                write!(
                    f,
                    "data_type '{data_type}' is not supported by this method (table '{layer_name}')"
                )
            }
            Self::NotATilePyramid { table_name } => {
                write!(
                    f,
                    "'{table_name}' is not a tile pyramid; use get_layer() or get_attribute_table() instead"
                )
            }
            Self::NotATable { table_name } => {
                write!(
                    f,
                    "'{table_name}' is a view, not a table; this method does not support views"
                )
            }
            Self::InvalidTileMatrixSet { reason } => {
                write!(f, "invalid tile matrix set: {reason}")
            }
            Self::UnsupportedTileFormat { format } => match format {
                Some(format) => write!(
                    f,
                    "tile data of {} is not supported in this tile pyramid",
                    format.mime_type()
                ),
                None => write!(
                    f,
                    "tile data is not in a supported image format (PNG, JPEG, or WebP)"
                ),
            },
            Self::TileOutOfRange {
                zoom_level,
                tile_column,
                tile_row,
            } => {
                write!(
                    f,
                    "tile (zoom_level {zoom_level}, tile_column {tile_column}, tile_row {tile_row}) is outside the tile matrix set"
                )
            }
            Self::TileSizeMismatch {
                zoom_level,
                expected: (expected_width, expected_height),
                actual,
            } => match actual {
                Some((width, height)) => write!(
                    f,
                    "tile image is {width} x {height} pixels, but the tiles of zoom level {zoom_level} are {expected_width} x {expected_height} pixels"
                ),
                None => write!(
                    f,
                    "the size of the tile image cannot be read from its header (the tiles of zoom level {zoom_level} are {expected_width} x {expected_height} pixels)"
                ),
            },
            Self::InvalidExtent { extent } => {
                write!(f, "invalid extent [min_x, min_y, max_x, max_y]: {extent:?}")
            }
            Self::NullGeometryValue => write!(f, "feature has null geometry value"),
            Self::Vfs(err) => write!(f, "vfs error: {err}"),
            #[cfg(feature = "arrow")]
            Self::InvalidArrowValue {
                column,
                expected,
                actual,
            } => {
                write!(
                    f,
                    "invalid value for Arrow conversion in column '{column}': expected {expected}, got {actual}"
                )
            }
            #[cfg(feature = "arrow")]
            Self::ArrowSchemaMismatch { reason } => {
                write!(
                    f,
                    "batch does not match the schema of the first batch: {reason}"
                )
            }
            #[cfg(feature = "arrow")]
            Self::InvalidPrimaryKeyColumn { column, reason } => {
                write!(f, "cannot write column '{column}': {reason}")
            }
            #[cfg(feature = "arrow")]
            Self::UnsupportedArrowType { column, data_type } => {
                write!(
                    f,
                    "unsupported Arrow data type for column '{column}': {data_type}"
                )
            }
            #[cfg(feature = "arrow")]
            Self::UnsupportedArrowValue { column, reason } => {
                write!(f, "cannot store a value of column '{column}': {reason}")
            }
            #[cfg(feature = "arrow")]
            Self::UnsupportedGeometryEncoding { column, encoding } => write!(
                f,
                "unsupported encoding of geometry column '{column}': {encoding}"
            ),
            #[cfg(feature = "arrow")]
            Self::UnsupportedCrs { reason } => write!(f, "unsupported CRS: {reason}"),
            Self::ReadOnly => write!(f, "operation not allowed on read-only connection"),
            Self::TransactionRolledBack => write!(
                f,
                "the transaction was already rolled back because of an earlier error"
            ),
        }
    }
}

impl Error for GpkgError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Sql(err) => Some(err),
            Self::Wkb(err) => Some(err),
            #[cfg(feature = "arrow")]
            Self::Arrow(err) => Some(err),
            #[cfg(feature = "arrow")]
            Self::GeoArrow(err) => Some(err),
            #[cfg(feature = "image")]
            Self::Image(err) => Some(err),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for GpkgError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Sql(err)
    }
}

impl From<wkb::error::WkbError> for GpkgError {
    fn from(err: wkb::error::WkbError) -> Self {
        Self::Wkb(err)
    }
}

pub type Result<T> = std::result::Result<T, GpkgError>;

#[cfg(feature = "arrow")]
impl From<GpkgError> for arrow_schema::ArrowError {
    fn from(value: GpkgError) -> Self {
        arrow_schema::ArrowError::ExternalError(value.into())
    }
}

#[cfg(feature = "arrow")]
impl From<arrow_schema::ArrowError> for GpkgError {
    fn from(value: arrow_schema::ArrowError) -> Self {
        GpkgError::Arrow(value)
    }
}

#[cfg(feature = "arrow")]
impl From<geoarrow_schema::error::GeoArrowError> for GpkgError {
    fn from(value: geoarrow_schema::error::GeoArrowError) -> Self {
        GpkgError::GeoArrow(value)
    }
}

#[cfg(feature = "image")]
#[cfg_attr(docsrs, doc(cfg(feature = "image")))]
impl From<image::ImageError> for GpkgError {
    fn from(err: image::ImageError) -> Self {
        Self::Image(err)
    }
}

#[cfg(test)]
mod tests {
    use super::GpkgError;
    use crate::types::DimensionSpec;
    use wkb::reader::{Dimension, GeometryType};

    #[test]
    fn describes_geometry_mismatches() {
        let err = GpkgError::GeometryTypeMismatch {
            expected: GeometryType::Point,
            actual: GeometryType::MultiPoint,
        };
        assert_eq!(
            err.to_string(),
            "cannot write a geometry of type MULTIPOINT to a layer of type POINT"
        );

        let err = GpkgError::GeometryDimensionMismatch {
            expected: DimensionSpec::xym(),
            actual: Dimension::Xy,
        };
        assert_eq!(
            err.to_string(),
            "cannot write a geometry of dimension XY to a layer where Z is prohibited and M is mandatory"
        );
    }
}
