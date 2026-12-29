use crate::error::GpkgError;
use std::collections::HashMap;
use std::convert::TryFrom;
use std::ops::RangeInclusive;
use std::rc::Rc;
use wkb::reader::{Dimension, GeometryType, Wkb};

/// Logical column types used by GeoPackage layers and DDL helpers.
#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub enum ColumnType {
    /// Boolean value stored as an integer 0/1.
    ///
    /// Files written by other tools can have other integers. As in SQLite, all
    /// of them but 0 convert to `true`.
    Boolean,
    /// UTF-8 text column.
    Varchar,
    /// Floating point column (SQLite REAL).
    ///
    /// A column declared as `NUMERIC` or `DECIMAL`, which files written by other
    /// tools have, is of this type as well. SQLite stores the whole numbers of
    /// such a column as integers, so they are returned as
    /// [`Value::Integer`](crate::Value::Integer), which also converts to `f64`.
    Double,
    /// Integer column (SQLite INTEGER).
    Integer,
    /// Geometry column stored as a GeoPackage BLOB.
    Geometry,
    /// Raw binary data column (SQLite BLOB).
    Blob,
    /// ISO 8601 date stored as TEXT (`YYYY-MM-DD`).
    ///
    /// The Arrow readers and writers convert it from and to `Date32`.
    Date,
    /// ISO 8601 date-time in UTC stored as TEXT (`YYYY-MM-DDTHH:MM:SS.SSSZ`).
    ///
    /// The Arrow readers and writers convert it from and to `Timestamp`.
    Datetime,
    /// Column whose declared type does not tell what the values are, such as
    /// `TIMESTAMP`, `JSON`, or no type at all.
    ///
    /// These are not GeoPackage types, but files written by other tools have
    /// them. Each value is returned as it is stored, so the rows of one column
    /// can have different variants of [`Value`](crate::Value). The Arrow
    /// readers return the values as strings, and BLOBs in hexadecimal.
    ///
    /// This is only for reading: a table cannot be created with such a column.
    Other,
}

/// Column definition used when creating or describing layer properties.
#[derive(Clone, Debug)]
pub struct ColumnSpec {
    pub name: String,
    pub column_type: ColumnType,
}

/// Pick the columns with the given names, in the order of `names`.
pub(crate) fn select_columns(
    columns: &[ColumnSpec],
    names: &[&str],
) -> crate::Result<Vec<ColumnSpec>> {
    names
        .iter()
        .map(|name| {
            columns
                .iter()
                .find(|column| column.name == *name)
                .cloned()
                .ok_or_else(|| GpkgError::MissingProperty {
                    property: name.to_string(),
                })
        })
        .collect()
}

/// Map the names of the columns to their positions in `columns`.
pub(crate) fn property_index_by_name(columns: &[ColumnSpec]) -> Rc<HashMap<String, usize>> {
    let index = columns
        .iter()
        .enumerate()
        .map(|(i, column)| (column.name.clone(), i))
        .collect();
    Rc::new(index)
}

/// Whether the geometries of a layer have values on an axis (`z` or `m` in
/// `gpkg_geometry_columns`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AxisRequirement {
    /// No geometry has the value (`0`).
    Prohibited,
    /// Every geometry has the value (`1`).
    Mandatory,
    /// Each geometry may or may not have the value (`2`).
    Optional,
}

/// The dimensions that a layer allows for its geometries.
///
/// While [`Dimension`] is the dimension of a single geometry, this describes the
/// whole layer, so Z and M can also be optional. In that case, geometries of
/// different dimensions can be mixed in the layer; use `Wkb::dimension()` to get
/// the dimension of each geometry.
///
/// [`GpkgLayer::insert()`](crate::GpkgLayer::insert) and `update()` check this.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DimensionSpec {
    z: AxisRequirement,
    m: AxisRequirement,
}

impl DimensionSpec {
    pub fn xy() -> Self {
        Self {
            z: AxisRequirement::Prohibited,
            m: AxisRequirement::Prohibited,
        }
    }

    pub fn xyz() -> Self {
        Self {
            z: AxisRequirement::Mandatory,
            m: AxisRequirement::Prohibited,
        }
    }

    pub fn xym() -> Self {
        Self {
            z: AxisRequirement::Prohibited,
            m: AxisRequirement::Mandatory,
        }
    }

    pub fn xyzm() -> Self {
        Self {
            z: AxisRequirement::Mandatory,
            m: AxisRequirement::Mandatory,
        }
    }

    /// Create from the `z` and `m` values of `gpkg_geometry_columns`: `0` is
    /// prohibited, `1` is mandatory, and `2` is optional.
    pub fn from_zm(z: i8, m: i8) -> Result<Self, GpkgError> {
        Ok(Self {
            z: z.try_into()?,
            m: m.try_into()?,
        })
    }

    /// Return the `z` and `m` values of `gpkg_geometry_columns`.
    pub fn to_zm(&self) -> (i8, i8) {
        (self.z.into(), self.m.into())
    }

    /// Whether a layer of this dimension can have a geometry of the given one.
    pub(crate) fn allows(&self, dimension: Dimension) -> bool {
        let (has_z, has_m) = match dimension {
            Dimension::Xy => (false, false),
            Dimension::Xyz => (true, false),
            Dimension::Xym => (false, true),
            Dimension::Xyzm => (true, true),
        };
        self.z.allows(has_z) && self.m.allows(has_m)
    }

    /// The requirements in words, for error messages.
    pub(crate) fn describe(&self) -> String {
        format!("Z is {} and M is {}", self.z.as_str(), self.m.as_str())
    }
}

impl AxisRequirement {
    fn allows(self, has_value: bool) -> bool {
        match self {
            AxisRequirement::Prohibited => !has_value,
            AxisRequirement::Mandatory => has_value,
            AxisRequirement::Optional => true,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            AxisRequirement::Prohibited => "prohibited",
            AxisRequirement::Mandatory => "mandatory",
            AxisRequirement::Optional => "optional",
        }
    }
}

impl From<AxisRequirement> for i8 {
    fn from(value: AxisRequirement) -> i8 {
        match value {
            AxisRequirement::Prohibited => 0,
            AxisRequirement::Mandatory => 1,
            AxisRequirement::Optional => 2,
        }
    }
}

impl TryFrom<i8> for AxisRequirement {
    type Error = GpkgError;

    fn try_from(value: i8) -> Result<AxisRequirement, Self::Error> {
        match value {
            0 => Ok(AxisRequirement::Prohibited),
            1 => Ok(AxisRequirement::Mandatory),
            2 => Ok(AxisRequirement::Optional),
            _ => Err(GpkgError::InvalidAxisRequirement { value }),
        }
    }
}

impl TryFrom<DimensionSpec> for Dimension {
    type Error = GpkgError;

    fn try_from(value: DimensionSpec) -> Result<Dimension, Self::Error> {
        match (value.z, value.m) {
            (AxisRequirement::Prohibited, AxisRequirement::Prohibited) => Ok(Dimension::Xy),
            (AxisRequirement::Mandatory, AxisRequirement::Prohibited) => Ok(Dimension::Xyz),
            (AxisRequirement::Prohibited, AxisRequirement::Mandatory) => Ok(Dimension::Xym),
            (AxisRequirement::Mandatory, AxisRequirement::Mandatory) => Ok(Dimension::Xyzm),
            _ => Err(GpkgError::InvalidDimension {
                z: value.z.into(),
                m: value.m.into(),
            }),
        }
    }
}

/// The geometry type that a layer declares (`geometry_type_name` in
/// `gpkg_geometry_columns`).
///
/// While [`GeometryType`] is the type of a single geometry, this describes the
/// whole layer, so it can also be any type. In that case, geometries of
/// different types can be mixed in the layer; use `Wkb::geometry_type()` to get
/// the type of each geometry.
///
/// [`GpkgLayer::insert()`](crate::GpkgLayer::insert) and `update()` check this. When
/// reading, the types are not checked, so a file written by another tool can have
/// others.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GeometryTypeSpec {
    /// Geometries of any type (`GEOMETRY`).
    Any,
    /// Geometries of exactly this type. Note that `GeometryType::GeometryCollection`
    /// means geometry collections (`GEOMETRYCOLLECTION`), not any type. It doesn't
    /// include `MULTIPOINT`, `MULTILINESTRING`, and `MULTIPOLYGON`, either: GeoPackage
    /// 1.2 allowed these subtypes in such a layer, but Requirement 32 no longer does
    /// since 1.3. To mix them, use [`Any`](Self::Any).
    Only(GeometryType),
    /// A type that this crate does not support, such as the curve types of
    /// GeoPackage (`CIRCULARSTRING`, `COMPOUNDCURVE`, `CURVEPOLYGON`,
    /// `MULTICURVE`, `MULTISURFACE`, `CURVE`, and `SURFACE`).
    ///
    /// The properties of such a layer can be read as usual. Reading a geometry
    /// returns [`GpkgError::UnsupportedGeometryType`] if it is actually a
    /// curve. It does not have to be: a `MULTISURFACE` layer can also contain
    /// multipolygons, for example.
    ///
    /// The bounding box of a curve is known only if it has an envelope in the
    /// GeoPackage geometry header. A curve without it is left out of the spatial
    /// index, the extent, and the results of
    /// [`GpkgLayer::features_in_bbox()`](crate::GpkgLayer::features_in_bbox).
    ///
    /// This is only for reading: a layer cannot be created with this type.
    Other,
}

impl From<GeometryType> for GeometryTypeSpec {
    fn from(value: GeometryType) -> Self {
        Self::Only(value)
    }
}

/// Layer-wide metadata and property column definitions.
#[derive(Clone, Debug)]
pub struct GpkgLayerMetadata {
    pub primary_key_column: String,
    pub geometry_column: String,
    pub geometry_type: GeometryTypeSpec,
    pub geometry_dimension: DimensionSpec,
    /// The `srs_id` in `gpkg_spatial_ref_sys`. It can be negative: `-1` is the
    /// undefined Cartesian SRS.
    pub srs_id: i32,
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
///
/// [`TileMatrixSet::for_raster`] and [`TileMatrixSet::web_mercator`] build the
/// common layouts. For any other layout, fill in the fields yourself.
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

    /// The tile matrix set for one north-up raster, laid out the way GDAL
    /// lays out a raster in a GeoPackage.
    ///
    /// `extent` is `[min_x, min_y, max_x, max_y]` of the raster, `raster_size`
    /// is its `(width, height)` in pixels, and tiles are `tile_size` pixels
    /// square.
    ///
    /// The highest zoom level has the raster's own resolution, so that is the
    /// zoom level to put the tiles at (`tile_matrix_set.matrices.last()`).
    /// Each lower zoom level halves the resolution, down to zoom level 0, a
    /// single tile. The lower levels are overviews: they can stay empty and be
    /// filled later, for example by `gdaladdo`, which fails when no lower
    /// level is declared.
    ///
    /// Zoom level `z` has `2^z` by `2^z` tiles. The bounding box starts at the
    /// upper-left corner of the raster and is as large as these tiles, so it
    /// usually extends beyond the raster to the right and downwards.
    ///
    /// After [`Gpkg::create_tile_pyramid`], call
    /// [`GpkgTilePyramid::set_extent`] with the same `extent`. Otherwise the
    /// recorded extent stays the bounding box, and GDAL, which clips the tiles
    /// to that extent, shows the padding as part of the raster.
    ///
    /// Returns [`GpkgError::InvalidTileMatrixSet`] if a size is 0, if the
    /// extent is not finite or is empty, or if the raster needs more than
    /// 2^31 tiles on a side.
    ///
    /// Example: a 600 x 400 pixel image in 256 x 256 tiles.
    /// ```no_run
    /// use rusqlite_gpkg::{Gpkg, TileMatrixSet};
    ///
    /// let gpkg = Gpkg::open_in_memory()?;
    /// let extent = [139.0, 35.0, 140.5, 36.0];
    /// let tile_matrix_set = TileMatrixSet::for_raster(4326, extent, (600, 400), 256)?;
    /// // Zoom level 2 has 4 x 4 tiles (1024 pixels), which covers the image.
    /// assert_eq!(tile_matrix_set.matrices.len(), 3);
    ///
    /// let pyramid = gpkg.create_tile_pyramid("imagery", &tile_matrix_set)?;
    /// // Record the image's own extent: the bounding box is larger.
    /// pyramid.set_extent(extent)?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    ///
    /// [`Gpkg::create_tile_pyramid`]: crate::Gpkg::create_tile_pyramid
    /// [`GpkgTilePyramid::set_extent`]: crate::GpkgTilePyramid::set_extent
    pub fn for_raster(
        srs_id: i32,
        extent: [f64; 4],
        raster_size: (u32, u32),
        tile_size: u32,
    ) -> crate::error::Result<Self> {
        let invalid = |reason: String| GpkgError::InvalidTileMatrixSet { reason };

        let [min_x, min_y, max_x, max_y] = extent;
        if !extent.iter().all(|v| v.is_finite()) || min_x >= max_x || min_y >= max_y {
            return Err(invalid(format!(
                "the extent is empty or not finite: {extent:?}"
            )));
        }
        let (width, height) = raster_size;
        if width == 0 || height == 0 || tile_size == 0 {
            return Err(invalid(format!(
                "the raster size ({width} x {height}) and the tile size ({tile_size}) must be greater than 0"
            )));
        }

        // The number of tiles on a side at the highest zoom level: the
        // smallest power of two that covers the longer side of the raster.
        //
        // GDAL counts zoom levels with a division that rounds down, so its
        // tiles do not cover, for example, the last column of a raster that is
        // 513 pixels wide with 256-pixel tiles. This rounds up instead.
        let tiles = width
            .max(height)
            .div_ceil(tile_size)
            .checked_next_power_of_two()
            .ok_or_else(|| {
                invalid(format!(
                    "a raster of {width} x {height} pixels needs too many tiles of {tile_size} pixels"
                ))
            })?;
        let max_zoom = tiles.ilog2();

        // The size of the area that the tiles cover, which is the raster
        // padded to a whole number of tiles.
        let padded_pixels = tiles as f64 * tile_size as f64;
        let padded_width = (max_x - min_x) / width as f64 * padded_pixels;
        let padded_height = (max_y - min_y) / height as f64 * padded_pixels;

        Ok(Self::doubling(
            srs_id,
            (min_x, max_y),
            (padded_width, padded_height),
            0..=max_zoom,
            tile_size,
        ))
    }

    /// The tile matrix set of web map tiles (XYZ tiles, MBTiles): the whole
    /// world in Web Mercator (EPSG:3857), with `2^z` by `2^z` tiles at zoom
    /// level `z`. GDAL calls this tiling scheme `GoogleMapsCompatible`.
    ///
    /// `zoom_levels` are the zoom levels to declare, for example `0..=14`, and
    /// tiles are `tile_size` pixels square: usually 256, or 512 for "retina"
    /// tiles.
    ///
    /// The `srs_id` is 3857, which must be registered with
    /// [`Gpkg::register_srs`] before the tile pyramid is created.
    ///
    /// The bounding box is the whole world. If the tiles cover only a part of
    /// it, record that area with [`GpkgTilePyramid::set_extent`] (for MBTiles,
    /// the `bounds` metadata converted to EPSG:3857). Otherwise GDAL treats
    /// the raster as covering the world.
    ///
    /// Tile rows are counted from the top, as in XYZ tiles. MBTiles counts
    /// them from the bottom, so the tile at `tile_row` of zoom level `z` in an
    /// MBTiles file goes to the row `2^z - 1 - tile_row` here.
    ///
    /// Returns [`GpkgError::InvalidTileMatrixSet`] if `tile_size` is 0, if
    /// `zoom_levels` is empty, or if a zoom level is greater than 31.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::{Gpkg, TileMatrixSet};
    ///
    /// let gpkg = Gpkg::open("tiles.gpkg")?;
    /// // EPSG:3857 must be registered with `gpkg.register_srs()` first.
    /// let tile_matrix_set = TileMatrixSet::web_mercator(0..=6, 256)?;
    /// let pyramid = gpkg.create_tile_pyramid("basemap", &tile_matrix_set)?;
    ///
    /// let png: Vec<u8> = std::fs::read("6/56/25.png").expect("a 256 x 256 PNG image");
    /// pyramid.put_tile(6, 56, 25, &png)?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    ///
    /// [`Gpkg::register_srs`]: crate::Gpkg::register_srs
    /// [`GpkgTilePyramid::set_extent`]: crate::GpkgTilePyramid::set_extent
    pub fn web_mercator(
        zoom_levels: RangeInclusive<u32>,
        tile_size: u32,
    ) -> crate::error::Result<Self> {
        // Half of the equator's length on the sphere that EPSG:3857 uses:
        // the world spans this far from the origin in all four directions.
        const HALF_WORLD: f64 = std::f64::consts::PI * 6_378_137.0;

        let invalid = |reason: String| GpkgError::InvalidTileMatrixSet { reason };
        if tile_size == 0 {
            return Err(invalid("the tile size must be greater than 0".into()));
        }
        // 2^32 tiles do not fit in a `u32`.
        if zoom_levels.is_empty() || *zoom_levels.end() > 31 {
            return Err(invalid(format!(
                "zoom levels must be a non-empty range within 0..=31, but got {zoom_levels:?}"
            )));
        }

        Ok(Self::doubling(
            3857,
            (-HALF_WORLD, HALF_WORLD),
            (2.0 * HALF_WORLD, 2.0 * HALF_WORLD),
            zoom_levels,
            tile_size,
        ))
    }

    // A tile matrix set whose zoom level `z` has `2^z` by `2^z` square tiles,
    // covering `width` by `height` (in the units of the spatial reference
    // system) from the upper-left corner `(min_x, max_y)`.
    //
    // The callers make sure that `tile_size` is not 0 and that no zoom level
    // is greater than 31.
    fn doubling(
        srs_id: i32,
        (min_x, max_y): (f64, f64),
        (width, height): (f64, f64),
        zoom_levels: RangeInclusive<u32>,
        tile_size: u32,
    ) -> Self {
        let matrices = zoom_levels
            .map(|zoom_level| {
                let tiles = 1u32 << zoom_level;
                let pixels = tiles as f64 * tile_size as f64;
                TileMatrix {
                    zoom_level,
                    matrix_width: tiles,
                    matrix_height: tiles,
                    tile_width: tile_size,
                    tile_height: tile_size,
                    pixel_x_size: width / pixels,
                    pixel_y_size: height / pixels,
                }
            })
            .collect();
        Self {
            srs_id,
            min_x,
            min_y: max_y - height,
            max_x: min_x + width,
            max_y,
            matrices,
        }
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
/// - Integers: `i64`, `i32`, `u64`, etc. (`u64` and `usize` convert into `Value` with
///   `Value::try_from()`, because they can be above `i64::MAX`, the largest integer in SQLite)
/// - Floats: `f64`, `f32`
/// - Booleans: `bool` from an integer, where 0 is `false` and any other integer is `true`
/// - Text: `String`, `&str`
/// - Blob: `Vec<u8>`, `&[u8]`
/// - Geometry: `wkb::reader::Wkb<'_>` from `Value::Geometry` or `Value::Blob`
/// - Nullable values: an `Option` of any of the above, where `Value::Null` is `None`
///
/// `&str`, `&[u8]`, and `Wkb` borrow from the value, so they are converted from
/// `&Value`. The others are converted from both `Value` and `&Value`.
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

impl From<&[u8]> for Value {
    fn from(value: &[u8]) -> Self {
        Value::Blob(value.to_vec())
    }
}

impl From<Vec<u8>> for Value {
    fn from(value: Vec<u8>) -> Self {
        Value::Blob(value)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Value::Integer(if value { 1 } else { 0 })
    }
}

// `i64::from()` accepts only the types that always fit in `i64`.
macro_rules! impl_from_int {
    ($($t:ty),+ $(,)?) => {
        $(
            impl From<$t> for Value {
                #[inline]
                fn from(value: $t) -> Self {
                    Value::Integer(i64::from(value))
                }
            }
        )+
    };
}

impl_from_int!(i8, i16, i32, i64, u8, u16, u32);

// `isize` always fits too, but the standard library has no `From<isize> for i64`.
impl From<isize> for Value {
    #[inline]
    fn from(value: isize) -> Self {
        Value::Integer(value as i64)
    }
}

macro_rules! impl_try_from_uint {
    ($($t:ty),+ $(,)?) => {
        $(
            /// This fails with [`GpkgError::ValueOutOfRange`] on a value above `i64::MAX`,
            /// because SQLite cannot store it as an integer.
            impl TryFrom<$t> for Value {
                type Error = GpkgError;

                #[inline]
                fn try_from(value: $t) -> Result<Self, Self::Error> {
                    i64::try_from(value)
                        .map(Value::Integer)
                        .map_err(|_| out_of_range("i64"))
                }
            }
        )+
    };
}

impl_try_from_uint!(u64, usize);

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

impl rusqlite::ToSql for Value {
    #[inline]
    fn to_sql(&self, a: rusqlite::types::Assign) -> rusqlite::Result<()> {
        match self {
            Value::Null => a.assign_null(),
            Value::Integer(v) => a.assign_int(*v),
            Value::Real(v) => a.assign_real(*v),
            Value::Text(s) => a.assign_transient_text(s),
            Value::Blob(items) | Value::Geometry(items) => a.assign_transient_blob(items),
        }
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

/// This fails with `FromSqlError::Utf8Error` on text that is not valid UTF-8, because SQLite
/// does not guarantee that a TEXT value is.
impl rusqlite::types::FromSql for Value {
    #[inline]
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        rusqlite::types::Value::column_result(value).map(Self::from)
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
            Value::Integer(v) => Ok(*v != 0),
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

impl<'a, T> TryFrom<&'a Value> for Option<T>
where
    T: TryFrom<&'a Value, Error = GpkgError>,
{
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &'a Value) -> Result<Self, Self::Error> {
        match value {
            Value::Null => Ok(None),
            _ => Ok(Some(T::try_from(value)?)),
        }
    }
}

impl<T> TryFrom<Value> for Option<T>
where
    T: TryFrom<Value, Error = GpkgError>,
{
    type Error = GpkgError;

    #[inline]
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Null => Ok(None),
            _ => Ok(Some(T::try_from(value)?)),
        }
    }
}

impl TryFrom<&Value> for String {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Text(s) => Ok(s.clone()),
            _ => Err(invalid_type("String", value)),
        }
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

impl TryFrom<&Value> for Vec<u8> {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Blob(bytes) => Ok(bytes.clone()),
            _ => Err(invalid_type("Vec<u8>", value)),
        }
    }
}

impl TryFrom<Value> for Vec<u8> {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Blob(bytes) => Ok(bytes),
            other => Err(invalid_type("Vec<u8>", &other)),
        }
    }
}

impl<'a> TryFrom<&'a Value> for &'a [u8] {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &'a Value) -> Result<Self, Self::Error> {
        match value {
            Value::Blob(bytes) => Ok(bytes.as_slice()),
            _ => Err(invalid_type("&[u8]", value)),
        }
    }
}

impl<'a> TryFrom<&'a Value> for Wkb<'a> {
    type Error = GpkgError;

    #[inline]
    fn try_from(value: &'a Value) -> Result<Self, Self::Error> {
        match value {
            Value::Geometry(bytes) => crate::gpkg::gpkg_geometry_to_wkb(bytes.as_slice()),
            Value::Blob(bytes) => crate::gpkg::ValueRef::Blob(bytes).try_into(),
            _ => Err(invalid_type("Wkb", value)),
        }
    }
}

// When inserting or updating, geom and id are owned values, while the rest are borrowed values.
// This is a utility to handle these transparently.
enum SqlParam<'a> {
    Owned(Value),
    Borrowed(&'a Value),
}

impl<'a> rusqlite::ToSql for SqlParam<'a> {
    #[inline]
    fn to_sql(&self, a: rusqlite::types::Assign) -> rusqlite::Result<()> {
        match self {
            SqlParam::Owned(value) => value.to_sql(a),
            SqlParam::Borrowed(value) => value.to_sql(a),
        }
    }
}

/// The parameters of the insert and update statements. `geom` is `None` for a table without a
/// geometry column, and `Some(Value::Null)` for a NULL geometry.
pub(crate) fn params_from_row<'p, P>(
    geom: Option<Value>,
    properties: P,
    id: Option<i64>,
) -> impl rusqlite::Params
where
    P: IntoIterator<Item = &'p Value>,
{
    let params = geom
        .into_iter()
        .map(SqlParam::Owned)
        .chain(properties.into_iter().map(SqlParam::Borrowed))
        .chain(id.into_iter().map(|i| SqlParam::Owned(Value::Integer(i))));
    rusqlite::params_from_iter(params)
}

#[cfg(test)]
mod tests {
    use super::{GpkgError, TileMatrix, TileMatrixSet, Value};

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
    fn non_zero_integers_convert_to_true() -> Result<(), GpkgError> {
        for (value, expected) in [(0, false), (1, true), (2, true), (-1, true)] {
            assert_eq!(bool::try_from(&Value::Integer(value))?, expected);
            assert_eq!(bool::try_from(Value::Integer(value))?, expected);
        }
        assert!(matches!(
            bool::try_from(Value::Real(1.0)),
            Err(GpkgError::ValueTypeMismatch {
                expected: "bool",
                actual: "REAL"
            })
        ));
        Ok(())
    }

    #[test]
    fn option_try_from_ref_handles_integer() -> Result<(), GpkgError> {
        let value = Value::Integer(42);
        let parsed: Option<i64> = (&value).try_into()?;
        assert_eq!(parsed, Some(42));
        Ok(())
    }

    #[test]
    fn nullable_text_converts_to_option() -> Result<(), GpkgError> {
        let text = Value::Text("alpha".to_string());

        let borrowed: Option<&str> = (&text).try_into()?;
        assert_eq!(borrowed, Some("alpha"));
        let copied: Option<String> = (&text).try_into()?;
        assert_eq!(copied.as_deref(), Some("alpha"));
        let owned: Option<String> = text.try_into()?;
        assert_eq!(owned.as_deref(), Some("alpha"));

        let borrowed: Option<&str> = (&Value::Null).try_into()?;
        assert_eq!(borrowed, None);
        let copied: Option<String> = (&Value::Null).try_into()?;
        assert_eq!(copied, None);
        let owned: Option<String> = Value::Null.try_into()?;
        assert_eq!(owned, None);
        Ok(())
    }

    #[test]
    fn option_try_from_value_of_another_type_is_an_error() {
        assert!(matches!(
            Option::<String>::try_from(Value::Integer(1)),
            Err(GpkgError::ValueTypeMismatch {
                expected: "String",
                actual: "INTEGER"
            })
        ));
        assert!(matches!(
            Option::<&str>::try_from(&Value::Integer(1)),
            Err(GpkgError::ValueTypeMismatch {
                expected: "&str",
                actual: "INTEGER"
            })
        ));
    }

    #[test]
    fn string_try_from_ref_copies_the_text() -> Result<(), GpkgError> {
        let value = Value::Text("alpha".to_string());
        let parsed: String = (&value).try_into()?;
        assert_eq!(parsed, "alpha");
        assert!(matches!(
            String::try_from(&Value::Null),
            Err(GpkgError::ValueTypeMismatch {
                expected: "String",
                actual: "NULL"
            })
        ));
        Ok(())
    }

    #[test]
    fn blob_converts_to_bytes() -> Result<(), GpkgError> {
        let bytes = [1_u8, 2, 3];
        let value = Value::Blob(bytes.to_vec());

        let borrowed: &[u8] = (&value).try_into()?;
        assert_eq!(borrowed, bytes);
        let borrowed: Option<&[u8]> = (&value).try_into()?;
        assert_eq!(borrowed, Some(bytes.as_slice()));
        let copied: Vec<u8> = (&value).try_into()?;
        assert_eq!(copied, bytes);
        let owned: Vec<u8> = value.clone().try_into()?;
        assert_eq!(owned, bytes);
        let owned: Option<Vec<u8>> = value.try_into()?;
        assert_eq!(owned.as_deref(), Some(bytes.as_slice()));
        let owned: Option<Vec<u8>> = Value::Null.try_into()?;
        assert_eq!(owned, None);

        let text = Value::Text("alpha".to_string());
        assert!(matches!(
            <&[u8]>::try_from(&text),
            Err(GpkgError::ValueTypeMismatch {
                expected: "&[u8]",
                actual: "TEXT"
            })
        ));
        assert!(matches!(
            Vec::<u8>::try_from(&text),
            Err(GpkgError::ValueTypeMismatch {
                expected: "Vec<u8>",
                actual: "TEXT"
            })
        ));
        assert!(matches!(
            Vec::<u8>::try_from(text),
            Err(GpkgError::ValueTypeMismatch {
                expected: "Vec<u8>",
                actual: "TEXT"
            })
        ));
        Ok(())
    }

    #[test]
    fn params_accepts_blobs() {
        let bytes = [1_u8, 2, 3];
        let params: &[Value] = params![bytes.to_vec(), bytes.as_slice(), None::<Vec<u8>>];
        assert_eq!(
            params,
            [
                Value::Blob(bytes.to_vec()),
                Value::Blob(bytes.to_vec()),
                Value::Null
            ]
        );
    }

    #[test]
    fn u64_and_usize_above_i64_max_are_out_of_range() -> Result<(), GpkgError> {
        let max = i64::MAX as u64;
        assert_eq!(Value::try_from(max)?, Value::Integer(i64::MAX));
        assert_eq!(Value::try_from(7_usize)?, Value::Integer(7));

        let is_out_of_range = |result: Result<Value, GpkgError>| {
            matches!(result, Err(GpkgError::ValueOutOfRange { target: "i64" }))
        };
        assert!(is_out_of_range(Value::try_from(max + 1)));
        assert!(is_out_of_range(Value::try_from(u64::MAX)));
        #[cfg(target_pointer_width = "64")]
        assert!(is_out_of_range(Value::try_from(usize::MAX)));

        let optional: Option<u64> = Some(8);
        let params: &[Value] = crate::params![
            Value::try_from(7_u64)?,
            optional.map(Value::try_from).transpose()?,
        ];
        assert_eq!(params, [Value::Integer(7), Value::Integer(8)]);
        Ok(())
    }

    // A zoom level of `tiles` x `tiles` square tiles.
    fn square_matrix(zoom_level: u32, tiles: u32, tile_size: u32, pixel_size: f64) -> TileMatrix {
        TileMatrix {
            zoom_level,
            matrix_width: tiles,
            matrix_height: tiles,
            tile_width: tile_size,
            tile_height: tile_size,
            pixel_x_size: pixel_size,
            pixel_y_size: pixel_size,
        }
    }

    fn is_invalid_tile_matrix_set(result: Result<TileMatrixSet, GpkgError>) -> bool {
        matches!(result, Err(GpkgError::InvalidTileMatrixSet { .. }))
    }

    #[test]
    fn for_raster_declares_every_zoom_level_down_to_one_tile() -> Result<(), GpkgError> {
        let tile_matrix_set =
            TileMatrixSet::for_raster(4326, [139.0, 35.0, 140.0, 36.0], (512, 512), 256)?;
        assert_eq!(
            tile_matrix_set,
            TileMatrixSet {
                srs_id: 4326,
                min_x: 139.0,
                min_y: 35.0,
                max_x: 140.0,
                max_y: 36.0,
                matrices: vec![
                    square_matrix(0, 1, 256, 1.0 / 256.0),
                    square_matrix(1, 2, 256, 1.0 / 512.0),
                ],
            }
        );
        Ok(())
    }

    // The expected values are the rows that `gdal_translate -of GPKG` of
    // GDAL 3.13.3 writes for this raster.
    #[test]
    fn for_raster_pads_the_bounding_box_as_gdal_does() -> Result<(), GpkgError> {
        let tile_matrix_set =
            TileMatrixSet::for_raster(4326, [139.0, 35.21875, 140.171875, 36.0], (600, 400), 256)?;
        assert_eq!(
            tile_matrix_set,
            TileMatrixSet {
                srs_id: 4326,
                min_x: 139.0,
                min_y: 34.0,
                max_x: 141.0,
                max_y: 36.0,
                matrices: vec![
                    square_matrix(0, 1, 256, 0.0078125),
                    square_matrix(1, 2, 256, 0.00390625),
                    square_matrix(2, 4, 256, 0.001953125),
                ],
            }
        );
        Ok(())
    }

    #[test]
    fn for_raster_uses_one_zoom_level_for_a_raster_within_one_tile() -> Result<(), GpkgError> {
        let exactly_one_tile =
            TileMatrixSet::for_raster(4326, [139.0, 35.5, 139.5, 36.0], (256, 256), 256)?;
        assert_eq!(
            exactly_one_tile.matrices,
            vec![square_matrix(0, 1, 256, 1.0 / 512.0)]
        );

        let smaller_than_one_tile = TileMatrixSet::for_raster(
            4326,
            [139.0, 35.501953125, 139.498046875, 36.0],
            (255, 255),
            256,
        )?;
        assert_eq!(
            smaller_than_one_tile.matrices,
            vec![square_matrix(0, 1, 256, 1.0 / 512.0)]
        );
        Ok(())
    }

    // GDAL declares only zoom levels 0 and 1 for this raster, whose 512
    // pixels do not cover its 513 columns.
    #[test]
    fn for_raster_covers_a_raster_just_wider_than_a_power_of_two() -> Result<(), GpkgError> {
        let tile_matrix_set = TileMatrixSet::for_raster(
            4326,
            [139.0, 35.8046875, 140.001953125, 36.0],
            (513, 100),
            256,
        )?;
        let zoom_levels: Vec<u32> = tile_matrix_set
            .matrices
            .iter()
            .map(|m| m.zoom_level)
            .collect();
        assert_eq!(zoom_levels, vec![0, 1, 2]);

        let highest = &tile_matrix_set.matrices[2];
        assert_eq!((highest.matrix_width, highest.matrix_height), (4, 4));
        assert!(highest.matrix_width * highest.tile_width >= 513);
        Ok(())
    }

    #[test]
    fn for_raster_rejects_empty_sizes_and_extents() {
        let extent = [139.0, 35.0, 140.0, 36.0];
        let rejects = |extent, raster_size, tile_size| {
            is_invalid_tile_matrix_set(TileMatrixSet::for_raster(
                4326,
                extent,
                raster_size,
                tile_size,
            ))
        };

        assert!(rejects(extent, (0, 10), 256));
        assert!(rejects(extent, (10, 0), 256));
        assert!(rejects(extent, (10, 10), 0));
        assert!(rejects([139.0, 35.0, f64::NAN, 36.0], (10, 10), 256));
        assert!(rejects([139.0, 35.0, 139.0, 36.0], (10, 10), 256));
    }

    #[test]
    fn for_raster_rejects_a_raster_that_needs_too_many_tiles() {
        let result = TileMatrixSet::for_raster(4326, [139.0, 35.0, 140.0, 36.0], (u32::MAX, 1), 1);
        assert!(is_invalid_tile_matrix_set(result));
    }
}
