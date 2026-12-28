use super::tile::GpkgTile;
#[cfg(feature = "image")]
use super::tile::decode_tile_bytes;
use super::transaction::Transaction;
use crate::error::{GpkgError, Result};
use crate::ogc_sql::{
    EXTENSION_WEBP, SQL_SELECT_GPKG_CONTENTS_EXTENT, SQL_UPDATE_GPKG_CONTENTS_EXTENT,
    register_extension, sql_delete_tile, sql_insert_tile, sql_select_tile, sql_select_tile_indices,
    sql_update_tile,
};
use crate::types::{TileFormat, TileMatrix, TileMatrixSet};
use rusqlite::OptionalExtension;
use std::rc::Rc;

// Allowed relative differences for values that the GeoPackage spec requires to
// be equal. These are the tolerances of GDAL's validator (validate_gpkg.py),
// so that a tile matrix set that GDAL considers valid, for example one read
// from a file whose pixel sizes were stored rounded, is accepted here too.
//
// Note that this is loose: an error of one tile in a matrix of more than
// 1,000 tiles is within the tolerance. The zoom factor is compared relative to the
// coarser pixel size after scaling, which is twice as strict as the validator
// for a factor of 2; declaring `gpkg_zoom_other` when it is not needed is
// harmless.
//
// cf. https://github.com/OSGeo/gdal/blob/v3.13.0/swig/python/gdal-utils/osgeo_utils/samples/validate_gpkg.py
const MATRIX_SIZE_TOLERANCE: f64 = 1e-3; // Requirement 45
const ZOOM_FACTOR_TOLERANCE: f64 = 1e-5; // Requirement 35

// Whether `value` is within `tolerance` of `expected`, relative to `expected`.
// This is false if either value is NaN or overflowed to infinity.
fn is_within(value: f64, expected: f64, tolerance: f64) -> bool {
    ((value - expected) / expected).abs() < tolerance
}

/// Checks the constraints that the GeoPackage spec puts on a tile matrix set,
/// and returns the tile matrices sorted by zoom level.
pub(super) fn validate_tile_matrix_set(tile_matrix_set: &TileMatrixSet) -> Result<Vec<TileMatrix>> {
    let invalid = |reason: String| GpkgError::InvalidTileMatrixSet { reason };

    let TileMatrixSet {
        min_x,
        min_y,
        max_x,
        max_y,
        ..
    } = *tile_matrix_set;
    if ![min_x, min_y, max_x, max_y].iter().all(|v| v.is_finite()) {
        return Err(invalid("the bounding box has a non-finite value".into()));
    }
    if min_x >= max_x || min_y >= max_y {
        return Err(invalid(format!(
            "the bounding box is empty: min ({min_x}, {min_y}), max ({max_x}, {max_y})"
        )));
    }
    let width = max_x - min_x;
    let height = max_y - min_y;

    // The spec allows a tile pyramid without zoom levels, but this crate has
    // no way to add one later, so such a pyramid could never hold a tile.
    if tile_matrix_set.matrices.is_empty() {
        return Err(invalid("at least one zoom level is needed".into()));
    }

    let mut matrices = tile_matrix_set.matrices.clone();
    matrices.sort_by_key(|m| m.zoom_level);

    for m in &matrices {
        let zoom = m.zoom_level;
        // Requirements 47-50
        if m.matrix_width == 0 || m.matrix_height == 0 || m.tile_width == 0 || m.tile_height == 0 {
            return Err(invalid(format!(
                "zoom level {zoom}: matrix_width, matrix_height, tile_width, and tile_height must be greater than 0"
            )));
        }
        // Requirements 51 and 52
        let is_valid_size = |v: f64| v.is_finite() && v > 0.0;
        if !is_valid_size(m.pixel_x_size) || !is_valid_size(m.pixel_y_size) {
            return Err(invalid(format!(
                "zoom level {zoom}: pixel_x_size and pixel_y_size must be greater than 0"
            )));
        }
        // Requirement 45
        let covered_width = m.matrix_width as f64 * m.tile_width as f64 * m.pixel_x_size;
        if !is_within(covered_width, width, MATRIX_SIZE_TOLERANCE) {
            return Err(invalid(format!(
                "zoom level {zoom}: matrix_width * tile_width * pixel_x_size is {covered_width}, but the bounding box is {width} wide"
            )));
        }
        let covered_height = m.matrix_height as f64 * m.tile_height as f64 * m.pixel_y_size;
        if !is_within(covered_height, height, MATRIX_SIZE_TOLERANCE) {
            return Err(invalid(format!(
                "zoom level {zoom}: matrix_height * tile_height * pixel_y_size is {covered_height}, but the bounding box is {height} high"
            )));
        }
    }

    for pair in matrices.windows(2) {
        let (coarser, finer) = (&pair[0], &pair[1]);
        if coarser.zoom_level == finer.zoom_level {
            return Err(invalid(format!(
                "zoom level {} appears more than once",
                coarser.zoom_level
            )));
        }
        // Requirement 53
        if finer.pixel_x_size >= coarser.pixel_x_size || finer.pixel_y_size >= coarser.pixel_y_size
        {
            return Err(invalid(format!(
                "pixel sizes must decrease as the zoom level increases, but zoom level {} is not finer than zoom level {}",
                finer.zoom_level, coarser.zoom_level
            )));
        }
    }

    Ok(matrices)
}

/// Whether pixel sizes vary by a factor other than 2 between adjacent zoom
/// levels, which needs the `gpkg_zoom_other` extension (Requirement 35).
///
/// `matrices` must be sorted by zoom level. A zoom level may be missing
/// between two of them; the expected factor is then 2 per skipped level.
pub(super) fn has_other_zoom_intervals(matrices: &[TileMatrix]) -> bool {
    matrices.windows(2).any(|pair| {
        let (coarser, finer) = (&pair[0], &pair[1]);
        let factor = 2f64.powi((finer.zoom_level - coarser.zoom_level) as i32);
        !is_within(
            finer.pixel_x_size * factor,
            coarser.pixel_x_size,
            ZOOM_FACTOR_TOLERANCE,
        ) || !is_within(
            finer.pixel_y_size * factor,
            coarser.pixel_y_size,
            ZOOM_FACTOR_TOLERANCE,
        )
    })
}

/// A GeoPackage tile pyramid: a table of image tiles (`data_type = 'tiles'` in
/// `gpkg_contents`, GeoPackage spec Section 2.2).
///
/// Tiles are stored and returned as encoded images (PNG, JPEG, or WebP). With
/// the `image` feature enabled, `GpkgTilePyramid::decode_tile()`,
/// `GpkgTilePyramid::put_image()`, and `GpkgTile::decode()` decode and encode
/// `image::DynamicImage` values directly.
///
/// A tile is addressed by `(zoom_level, tile_column, tile_row)`. Columns and
/// rows are counted from the upper-left corner of the tile matrix set's
/// bounding box, starting at 0. A tile pyramid may be sparse: any tile may be
/// absent.
#[derive(Debug)]
pub struct GpkgTilePyramid {
    pub(super) conn: Rc<rusqlite::Connection>,
    pub(super) is_read_only: bool,
    // Not public: the tile matrix set below was read for this table, so
    // pointing the handle at another table would check tiles against the
    // wrong zoom levels.
    pub(super) table_name: String,
    pub(super) tile_matrix_set: TileMatrixSet,
}

impl GpkgTilePyramid {
    /// The name of the table that holds the tiles.
    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    /// The tiling structure of this tile pyramid.
    pub fn tile_matrix_set(&self) -> &TileMatrixSet {
        &self.tile_matrix_set
    }

    /// The extent of the content as `[min_x, min_y, max_x, max_y]`, read from
    /// `gpkg_contents`.
    ///
    /// Unlike the bounding box of the tile matrix set, this is informative and
    /// can be narrower. For example, GDAL stores the true extent of a raster
    /// here, because the bounding box has to be a whole number of tiles.
    /// Returns `None` if the GeoPackage does not record it.
    pub fn extent(&self) -> Result<Option<[f64; 4]>> {
        let extent: [Option<f64>; 4] = self
            .conn
            .query_row(SQL_SELECT_GPKG_CONTENTS_EXTENT, [&self.table_name], |row| {
                Ok([row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?])
            })
            .optional()?
            .ok_or_else(|| self.not_found())?;
        Ok(match extent {
            [Some(min_x), Some(min_y), Some(max_x), Some(max_y)] => {
                Some([min_x, min_y, max_x, max_y])
            }
            _ => None,
        })
    }

    /// Set the extent of the content in `gpkg_contents`, as
    /// `[min_x, min_y, max_x, max_y]`. See [`GpkgTilePyramid::extent`].
    ///
    /// The extent must have a width and a height greater than 0; GDAL ignores
    /// one that does not.
    pub fn set_extent(&self, extent: [f64; 4]) -> Result<()> {
        self.ensure_writable()?;
        let [min_x, min_y, max_x, max_y] = extent;
        if !extent.iter().all(|v| v.is_finite()) || min_x >= max_x || min_y >= max_y {
            return Err(GpkgError::InvalidExtent { extent });
        }
        let updated = self.conn.execute(
            SQL_UPDATE_GPKG_CONTENTS_EXTENT,
            rusqlite::params![self.table_name, min_x, min_y, max_x, max_y],
        )?;
        if updated == 0 {
            return Err(self.not_found());
        }
        Ok(())
    }

    /// The error for a tile pyramid that was deleted after this handle was
    /// created.
    fn not_found(&self) -> GpkgError {
        GpkgError::TableNotFound {
            table_name: self.table_name.clone(),
        }
    }

    /// Return a tile with its encoded image bytes, or `None` if the tile is
    /// absent.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let pyramid = gpkg.get_tile_pyramid("imagery")?;
    /// if let Some(tile) = pyramid.tile(0, 0, 0)? {
    ///     let _format = tile.format();
    ///     let _bytes: &[u8] = tile.data();
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn tile(
        &self,
        zoom_level: u32,
        tile_column: u32,
        tile_row: u32,
    ) -> Result<Option<GpkgTile>> {
        let mut stmt = self
            .conn
            .prepare_cached(&sql_select_tile(&self.table_name))?;
        let data = stmt
            .query_row(
                rusqlite::params![zoom_level, tile_column, tile_row],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?;
        Ok(data.map(|data| GpkgTile { data }))
    }

    /// Read and decode a tile into an [`image::DynamicImage`], or `None` if the
    /// tile is absent.
    ///
    /// Unlike calling [`GpkgTilePyramid::tile`] followed by [`GpkgTile::decode`],
    /// this decodes directly from SQLite's row buffer without copying the
    /// encoded bytes into an intermediate `Vec<u8>`.
    ///
    /// Example:
    /// ```no_run
    /// # #[cfg(feature = "image")]
    /// # fn main() -> rusqlite_gpkg::Result<()> {
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let pyramid = gpkg.get_tile_pyramid("imagery")?;
    /// if let Some(img) = pyramid.decode_tile(0, 0, 0)? {
    ///     let _dims = (img.width(), img.height());
    /// }
    /// # Ok(())
    /// # }
    /// # #[cfg(not(feature = "image"))]
    /// # fn main() {}
    /// ```
    #[cfg(feature = "image")]
    #[cfg_attr(docsrs, doc(cfg(feature = "image")))]
    pub fn decode_tile(
        &self,
        zoom_level: u32,
        tile_column: u32,
        tile_row: u32,
    ) -> Result<Option<image::DynamicImage>> {
        let mut stmt = self
            .conn
            .prepare_cached(&sql_select_tile(&self.table_name))?;
        let mut rows = stmt.query(rusqlite::params![zoom_level, tile_column, tile_row])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let value = row.get_ref(0)?;
        let data = value.as_blob().map_err(|_| {
            rusqlite::Error::InvalidColumnType(0, "tile_data".into(), value.data_type())
        })?;
        decode_tile_bytes(data).map(Some)
    }

    /// Store the encoded image of a tile, replacing the tile if it exists.
    ///
    /// The data must be a PNG, JPEG, or WebP image; otherwise this returns
    /// [`GpkgError::UnsupportedTileFormat`]. Its size in pixels must be the
    /// tile size that the tile matrix of the zoom level declares. If it is
    /// not, or if the size cannot be read from the header of the image, this
    /// returns [`GpkgError::TileSizeMismatch`]. The image is not decoded.
    /// Storing a WebP image declares the `gpkg_webp` extension on this table.
    pub fn put_tile(
        &self,
        zoom_level: u32,
        tile_column: u32,
        tile_row: u32,
        data: &[u8],
    ) -> Result<()> {
        self.ensure_writable()?;

        let format = match TileFormat::detect(data) {
            Some(format @ (TileFormat::Png | TileFormat::Jpeg | TileFormat::Webp)) => format,
            format @ (Some(TileFormat::Tiff) | None) => {
                return Err(GpkgError::UnsupportedTileFormat { format });
            }
        };

        // The triggers on the table check this as well, but a table created by
        // another tool might not have them.
        let Some(matrix) = self.matrix_containing(zoom_level, tile_column, tile_row) else {
            return Err(GpkgError::TileOutOfRange {
                zoom_level,
                tile_column,
                tile_row,
            });
        };

        // GDAL fails to read a tile pyramid that has a tile of another size.
        let expected = (matrix.tile_width, matrix.tile_height);
        let actual = format.image_size(data);
        if actual != Some(expected) {
            return Err(GpkgError::TileSizeMismatch {
                zoom_level,
                expected,
                actual,
            });
        }

        self.write_tile(zoom_level, tile_column, tile_row, format, data)
    }

    /// Encode an [`image::DynamicImage`] in `format` and store it as a tile,
    /// replacing the tile if it exists.
    ///
    /// `format` must be [`TileFormat::Png`], [`TileFormat::Jpeg`], or
    /// [`TileFormat::Webp`]; [`TileFormat::Tiff`] returns
    /// [`GpkgError::UnsupportedTileFormat`]. The image dimensions must match
    /// the tile size declared by the zoom level's [`TileMatrix`]; otherwise
    /// this returns [`GpkgError::TileSizeMismatch`]. Storing a WebP tile
    /// declares the `gpkg_webp` extension on this table.
    ///
    /// Encoding delegates to [`image::DynamicImage::write_to`], which converts
    /// the image to a color type supported by the target encoder (for example,
    /// dropping alpha for JPEG). WebP encoding in the `image` crate is
    /// lossless.
    ///
    /// Example:
    /// ```no_run
    /// # #[cfg(feature = "image")]
    /// # fn main() -> rusqlite_gpkg::Result<()> {
    /// use image::{DynamicImage, RgbImage};
    /// use rusqlite_gpkg::{Gpkg, TileFormat, TileMatrixSet};
    ///
    /// let gpkg = Gpkg::open_in_memory()?;
    /// let tms = TileMatrixSet::for_raster(4326, [0.0, 0.0, 1.0, 1.0], (256, 256), 256)?;
    /// let pyramid = gpkg.create_tile_pyramid("imagery", &tms)?;
    /// let img = DynamicImage::ImageRgb8(RgbImage::new(256, 256));
    /// pyramid.put_image(0, 0, 0, &img, TileFormat::Png)?;
    /// # Ok(())
    /// # }
    /// # #[cfg(not(feature = "image"))]
    /// # fn main() {}
    /// ```
    #[cfg(feature = "image")]
    #[cfg_attr(docsrs, doc(cfg(feature = "image")))]
    pub fn put_image(
        &self,
        zoom_level: u32,
        tile_column: u32,
        tile_row: u32,
        image: &image::DynamicImage,
        format: TileFormat,
    ) -> Result<()> {
        self.ensure_writable()?;

        let image_format = match format {
            TileFormat::Png => image::ImageFormat::Png,
            TileFormat::Jpeg => image::ImageFormat::Jpeg,
            TileFormat::Webp => image::ImageFormat::WebP,
            TileFormat::Tiff => {
                return Err(GpkgError::UnsupportedTileFormat {
                    format: Some(format),
                });
            }
        };

        let Some(matrix) = self.matrix_containing(zoom_level, tile_column, tile_row) else {
            return Err(GpkgError::TileOutOfRange {
                zoom_level,
                tile_column,
                tile_row,
            });
        };

        let expected = (matrix.tile_width, matrix.tile_height);
        let actual = (image.width(), image.height());
        if actual != expected {
            return Err(GpkgError::TileSizeMismatch {
                zoom_level,
                expected,
                actual: Some(actual),
            });
        }

        let mut data = Vec::new();
        image.write_to(&mut std::io::Cursor::new(&mut data), image_format)?;
        self.write_tile(zoom_level, tile_column, tile_row, format, &data)
    }

    fn write_tile(
        &self,
        zoom_level: u32,
        tile_column: u32,
        tile_row: u32,
        format: TileFormat,
        data: &[u8],
    ) -> Result<()> {
        // Update first instead of deleting and inserting, so that the id of an
        // existing tile, which other tables may refer to, is kept. This also
        // works on a table that lacks the UNIQUE constraint.
        let write = |conn: &rusqlite::Connection| -> Result<()> {
            let params = rusqlite::params![zoom_level, tile_column, tile_row, data];
            let updated = conn
                .prepare_cached(&sql_update_tile(&self.table_name))?
                .execute(params)?;
            if updated == 0 {
                conn.prepare_cached(&sql_insert_tile(&self.table_name))?
                    .execute(params)?;
            }
            Ok(())
        };

        if format == TileFormat::Webp {
            // The extension row and the tile must be written together.
            let tx = Transaction::begin(&self.conn)?;
            let (extension_name, definition) = EXTENSION_WEBP;
            register_extension(
                &tx,
                &self.table_name,
                "tile_data",
                extension_name,
                definition,
            )?;
            write(&tx)?;
            tx.commit()?;
        } else {
            // No transaction is needed: at most one of the two statements
            // changes a row.
            write(&self.conn)?;
        }
        Ok(())
    }

    /// Delete a tile. Returns whether the tile existed.
    pub fn delete_tile(&self, zoom_level: u32, tile_column: u32, tile_row: u32) -> Result<bool> {
        self.ensure_writable()?;
        let deleted = self
            .conn
            .prepare_cached(&sql_delete_tile(&self.table_name))?
            .execute(rusqlite::params![zoom_level, tile_column, tile_row])?;
        Ok(deleted > 0)
    }

    /// List the `(tile_column, tile_row)` of the tiles that exist at a zoom
    /// level, row by row from the top, each row from the left.
    pub fn tile_indices(&self, zoom_level: u32) -> Result<Vec<(u32, u32)>> {
        let mut stmt = self
            .conn
            .prepare_cached(&sql_select_tile_indices(&self.table_name))?;
        let indices = stmt
            .query_map([zoom_level], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(u32, u32)>>>()?;
        Ok(indices)
    }

    /// The area that a tile covers, as `[min_x, min_y, max_x, max_y]` in the
    /// units of the spatial reference system.
    ///
    /// Returns `None` if the address is outside the tile matrix of the zoom
    /// level, or if the tile pyramid has no such zoom level. The tile itself
    /// does not need to exist.
    pub fn tile_bounds(
        &self,
        zoom_level: u32,
        tile_column: u32,
        tile_row: u32,
    ) -> Option<[f64; 4]> {
        let matrix = self.matrix_containing(zoom_level, tile_column, tile_row)?;
        let tile_width = matrix.tile_width as f64 * matrix.pixel_x_size;
        let tile_height = matrix.tile_height as f64 * matrix.pixel_y_size;

        let min_x = self.tile_matrix_set.min_x + tile_column as f64 * tile_width;
        let max_y = self.tile_matrix_set.max_y - tile_row as f64 * tile_height;
        Some([min_x, max_y - tile_height, min_x + tile_width, max_y])
    }

    fn matrix_containing(
        &self,
        zoom_level: u32,
        tile_column: u32,
        tile_row: u32,
    ) -> Option<&TileMatrix> {
        self.tile_matrix_set
            .matrix(zoom_level)
            .filter(|m| tile_column < m.matrix_width && tile_row < m.matrix_height)
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.is_read_only {
            return Err(GpkgError::ReadOnly);
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::GpkgTile;
    use crate::Gpkg;
    use crate::error::GpkgError;
    use crate::types::{TileFormat, TileMatrix, TileMatrixSet};

    const TABLE: &str = "tiles";

    // A 4 x 4 square in EPSG:4326: one 4 x 4 pixel tile at zoom level 0, and
    // 2 x 2 tiles of the same pixel size at zoom level 1.
    fn tile_matrix_set() -> TileMatrixSet {
        TileMatrixSet {
            srs_id: 4326,
            min_x: 0.0,
            min_y: 0.0,
            max_x: 4.0,
            max_y: 4.0,
            matrices: vec![
                // In reverse order, to check that they are sorted.
                matrix(1, 2, 0.5),
                matrix(0, 1, 1.0),
            ],
        }
    }

    fn matrix(zoom_level: u32, matrix_size: u32, pixel_size: f64) -> TileMatrix {
        TileMatrix {
            zoom_level,
            matrix_width: matrix_size,
            matrix_height: matrix_size,
            tile_width: 4,
            tile_height: 4,
            pixel_x_size: pixel_size,
            pixel_y_size: pixel_size,
        }
    }

    // Only the headers that `put_tile()` reads. `fill` makes the data differ
    // between tiles of the same size.
    fn png(width: u32, height: u32, fill: u8) -> Vec<u8> {
        let mut data = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
        data.extend_from_slice(&13u32.to_be_bytes());
        data.extend_from_slice(b"IHDR");
        data.extend_from_slice(&width.to_be_bytes());
        data.extend_from_slice(&height.to_be_bytes());
        data.extend_from_slice(&[8, 6, 0, 0, 0, fill]);
        data
    }

    fn jpeg(width: u16, height: u16) -> Vec<u8> {
        // Start of image, then a baseline frame header (SOF0).
        let mut data = vec![0xFF, 0xD8, 0xFF, 0xC0, 0x00, 0x11, 0x08];
        data.extend_from_slice(&height.to_be_bytes());
        data.extend_from_slice(&width.to_be_bytes());
        data.push(0x03);
        data
    }

    // A lossless WebP header.
    pub(in crate::gpkg) fn webp(width: u32, height: u32, fill: u8) -> Vec<u8> {
        let mut data = b"RIFF\0\0\0\0WEBPVP8L\0\0\0\0".to_vec();
        data.push(0x2F);
        data.extend_from_slice(&((width - 1) | ((height - 1) << 14)).to_le_bytes());
        data.push(fill);
        data
    }

    fn count(gpkg: &Gpkg, sql: &str) -> i64 {
        gpkg.conn
            .query_row(sql, [], |row| row.get(0))
            .expect("count query")
    }

    fn extension_count(gpkg: &Gpkg, extension_name: &str) -> i64 {
        count(
            gpkg,
            &format!(
                "SELECT COUNT(*) FROM gpkg_extensions \
                 WHERE table_name = '{TABLE}' AND column_name = 'tile_data' AND extension_name = '{extension_name}'"
            ),
        )
    }

    fn schema_and_contents(gpkg: &Gpkg) -> (Vec<(String, String)>, i64) {
        let mut stmt = gpkg
            .conn
            .prepare("SELECT type, name FROM sqlite_master ORDER BY type, name")
            .expect("prepare");
        let schema = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .expect("query")
            .collect::<rusqlite::Result<Vec<(String, String)>>>()
            .expect("collect");
        (schema, count(gpkg, "SELECT COUNT(*) FROM gpkg_contents"))
    }

    #[test]
    fn creates_lists_gets_and_deletes_tile_pyramid() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        assert!(gpkg.list_tile_pyramids()?.is_empty());

        let created = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;
        assert_eq!(created.table_name(), TABLE);
        let zoom_levels: Vec<u32> = created
            .tile_matrix_set()
            .matrices
            .iter()
            .map(|m| m.zoom_level)
            .collect();
        assert_eq!(zoom_levels, vec![0, 1]);

        assert_eq!(gpkg.list_tile_pyramids()?, vec![TABLE.to_string()]);

        let loaded = gpkg.get_tile_pyramid(TABLE)?;
        assert_eq!(loaded.table_name(), TABLE);
        assert_eq!(loaded.tile_matrix_set(), created.tile_matrix_set());

        loaded.put_tile(0, 0, 0, &webp(4, 4, 0))?;
        gpkg.delete_tile_pyramid(TABLE)?;

        assert!(gpkg.list_tile_pyramids()?.is_empty());
        assert!(matches!(
            gpkg.get_tile_pyramid(TABLE),
            Err(GpkgError::TableNotFound { table_name }) if table_name == TABLE
        ));
        // The handles created before the deletion.
        assert!(matches!(
            loaded.extent(),
            Err(GpkgError::TableNotFound { table_name }) if table_name == TABLE
        ));
        assert!(matches!(
            loaded.set_extent([0.0, 0.0, 1.0, 1.0]),
            Err(GpkgError::TableNotFound { table_name }) if table_name == TABLE
        ));
        assert_eq!(
            count(
                &gpkg,
                &format!("SELECT COUNT(*) FROM sqlite_master WHERE tbl_name = '{TABLE}'")
            ),
            0
        );
        for metadata_table in [
            "gpkg_contents",
            "gpkg_tile_matrix_set",
            "gpkg_tile_matrix",
            "gpkg_extensions",
        ] {
            assert_eq!(
                count(
                    &gpkg,
                    &format!("SELECT COUNT(*) FROM {metadata_table} WHERE table_name = '{TABLE}'")
                ),
                0,
                "{metadata_table}"
            );
        }
        Ok(())
    }

    #[test]
    fn refuses_to_delete_tile_pyramid_defined_as_view() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        // A tile pyramid defined as a view (GeoPackage R153) over a table
        // that is not registered in gpkg_contents.
        gpkg.conn.execute_batch(&format!(
            "CREATE TABLE tiles_data (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               zoom_level INTEGER NOT NULL,
               tile_column INTEGER NOT NULL,
               tile_row INTEGER NOT NULL,
               tile_data BLOB NOT NULL
             );
             INSERT INTO tiles_data (zoom_level, tile_column, tile_row, tile_data)
               VALUES (0, 0, 0, x'00');
             CREATE VIEW {TABLE} AS SELECT * FROM tiles_data;
             INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
               VALUES ('{TABLE}', 'tiles', '{TABLE}', 4326);
             INSERT INTO gpkg_tile_matrix_set (table_name, srs_id, min_x, min_y, max_x, max_y)
               VALUES ('{TABLE}', 4326, 0, 0, 4, 4);
             INSERT INTO gpkg_tile_matrix
               (table_name, zoom_level, matrix_width, matrix_height, tile_width, tile_height, pixel_x_size, pixel_y_size)
               VALUES ('{TABLE}', 0, 1, 1, 4, 4, 1.0, 1.0);"
        ))?;
        let before = schema_and_contents(&gpkg);

        let err = gpkg
            .delete_tile_pyramid(TABLE)
            .expect_err("a view must not be deleted");
        assert!(
            matches!(&err, GpkgError::NotATable { table_name } if table_name == TABLE),
            "{err:?}"
        );

        assert_eq!(schema_and_contents(&gpkg), before);
        for metadata_table in ["gpkg_tile_matrix_set", "gpkg_tile_matrix"] {
            assert_eq!(
                count(
                    &gpkg,
                    &format!("SELECT COUNT(*) FROM {metadata_table} WHERE table_name = '{TABLE}'")
                ),
                1,
                "{metadata_table}"
            );
        }
        assert_eq!(count(&gpkg, "SELECT COUNT(*) FROM tiles_data"), 1);
        Ok(())
    }

    #[test]
    fn writes_reads_replaces_and_deletes_tiles() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;

        let first = png(4, 4, 1);
        let jpeg_tile = jpeg(4, 4);
        pyramid.put_tile(1, 1, 0, &first)?;
        pyramid.put_tile(1, 0, 1, &jpeg_tile)?;
        assert_eq!(
            pyramid.tile(1, 1, 0)?.map(GpkgTile::into_bytes),
            Some(first)
        );
        assert_eq!(
            pyramid.tile(1, 0, 1)?.map(GpkgTile::into_bytes),
            Some(jpeg_tile)
        );
        assert_eq!(pyramid.tile(1, 0, 0)?, None);
        assert_eq!(pyramid.tile_indices(1)?, vec![(1, 0), (0, 1)]);
        assert!(pyramid.tile_indices(0)?.is_empty());

        let replacement = png(4, 4, 2);
        pyramid.put_tile(1, 1, 0, &replacement)?;
        assert_eq!(
            pyramid.tile(1, 1, 0)?.map(GpkgTile::into_bytes),
            Some(replacement)
        );
        assert_eq!(pyramid.tile_indices(1)?, vec![(1, 0), (0, 1)]);

        assert!(pyramid.delete_tile(1, 1, 0)?);
        assert!(!pyramid.delete_tile(1, 1, 0)?);
        assert_eq!(pyramid.tile(1, 1, 0)?, None);
        assert_eq!(pyramid.tile_indices(1)?, vec![(0, 1)]);
        Ok(())
    }

    #[test]
    fn replacing_tile_keeps_its_id() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;
        let id_sql = format!(
            "SELECT id FROM {TABLE} WHERE zoom_level = 1 AND tile_column = 1 AND tile_row = 1"
        );

        pyramid.put_tile(1, 0, 0, &png(4, 4, 0))?;
        pyramid.put_tile(1, 1, 1, &png(4, 4, 1))?;
        let id = count(&gpkg, &id_sql);

        pyramid.put_tile(1, 1, 1, &png(4, 4, 2))?;
        assert_eq!(count(&gpkg, &id_sql), id);
        assert_eq!(count(&gpkg, &format!("SELECT COUNT(*) FROM {TABLE}")), 2);
        Ok(())
    }

    #[test]
    fn rejects_out_of_range_tiles_and_undeclared_zoom_levels() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;
        let data = png(4, 4, 0);

        for (zoom_level, tile_column, tile_row) in
            [(0, 1, 0), (0, 0, 1), (1, 2, 0), (1, 0, 2), (2, 0, 0)]
        {
            let err = pyramid
                .put_tile(zoom_level, tile_column, tile_row, &data)
                .expect_err("out of range");
            assert!(
                matches!(
                    err,
                    GpkgError::TileOutOfRange { zoom_level: z, tile_column: c, tile_row: r }
                        if (z, c, r) == (zoom_level, tile_column, tile_row)
                ),
                "{err:?}"
            );
        }
        assert_eq!(count(&gpkg, &format!("SELECT COUNT(*) FROM {TABLE}")), 0);
        Ok(())
    }

    #[test]
    fn rejects_unsupported_formats_and_mismatched_sizes() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;

        let tiff = b"II*\0\x08\0\0\0".to_vec();
        assert!(matches!(
            pyramid.put_tile(1, 0, 0, &tiff),
            Err(GpkgError::UnsupportedTileFormat {
                format: Some(TileFormat::Tiff)
            })
        ));
        assert!(matches!(
            pyramid.put_tile(1, 0, 0, b"GIF89a\x04\0\x04\0"),
            Err(GpkgError::UnsupportedTileFormat { format: None })
        ));

        for (data, actual) in [
            (png(8, 4, 0), Some((8, 4))),
            (jpeg(4, 3), Some((4, 3))),
            (webp(2, 2, 0), Some((2, 2))),
            // The header is cut short, so the size cannot be read.
            (png(4, 4, 0)[..16].to_vec(), None),
        ] {
            let err = pyramid.put_tile(1, 0, 0, &data).expect_err("size mismatch");
            assert!(
                matches!(
                    err,
                    GpkgError::TileSizeMismatch { zoom_level: 1, expected: (4, 4), actual: a }
                        if a == actual
                ),
                "{err:?}"
            );
        }

        assert_eq!(count(&gpkg, &format!("SELECT COUNT(*) FROM {TABLE}")), 0);
        assert_eq!(extension_count(&gpkg, "gpkg_webp"), 0);
        Ok(())
    }

    #[test]
    fn registers_webp_extension_once() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;

        pyramid.put_tile(0, 0, 0, &png(4, 4, 0))?;
        assert_eq!(extension_count(&gpkg, "gpkg_webp"), 0);

        pyramid.put_tile(1, 0, 0, &webp(4, 4, 0))?;
        pyramid.put_tile(1, 1, 0, &webp(4, 4, 1))?;
        pyramid.put_tile(1, 0, 0, &webp(4, 4, 2))?;
        assert_eq!(extension_count(&gpkg, "gpkg_webp"), 1);
        assert_eq!(
            pyramid.tile(1, 0, 0)?.map(GpkgTile::into_bytes),
            Some(webp(4, 4, 2))
        );
        Ok(())
    }

    #[test]
    fn registers_zoom_other_extension_only_for_other_intervals() -> Result<(), GpkgError> {
        // A factor of 2, including 4 across a missing zoom level.
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;
        assert_eq!(extension_count(&gpkg, "gpkg_zoom_other"), 0);

        let gpkg = Gpkg::open_in_memory()?;
        let mut skipping = tile_matrix_set();
        skipping.matrices = vec![matrix(0, 1, 1.0), matrix(2, 4, 0.25)];
        gpkg.create_tile_pyramid(TABLE, &skipping)?;
        assert_eq!(extension_count(&gpkg, "gpkg_zoom_other"), 0);

        // A factor of 3.
        let gpkg = Gpkg::open_in_memory()?;
        let mut other = tile_matrix_set();
        other.matrices = vec![matrix(0, 1, 1.0), matrix(1, 3, 1.0 / 3.0)];
        gpkg.create_tile_pyramid(TABLE, &other)?;
        assert_eq!(extension_count(&gpkg, "gpkg_zoom_other"), 1);
        Ok(())
    }

    #[test]
    fn calculates_tile_bounds() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;

        assert_eq!(pyramid.tile_bounds(0, 0, 0), Some([0.0, 0.0, 4.0, 4.0]));
        assert_eq!(pyramid.tile_bounds(1, 0, 0), Some([0.0, 2.0, 2.0, 4.0]));
        assert_eq!(pyramid.tile_bounds(1, 1, 0), Some([2.0, 2.0, 4.0, 4.0]));
        assert_eq!(pyramid.tile_bounds(1, 0, 1), Some([0.0, 0.0, 2.0, 2.0]));
        assert_eq!(pyramid.tile_bounds(1, 2, 0), None);
        assert_eq!(pyramid.tile_bounds(1, 0, 2), None);
        assert_eq!(pyramid.tile_bounds(2, 0, 0), None);
        Ok(())
    }

    #[test]
    fn gets_and_sets_extent() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;
        assert_eq!(pyramid.extent()?, Some([0.0, 0.0, 4.0, 4.0]));

        pyramid.set_extent([0.5, 1.0, 3.5, 4.0])?;
        assert_eq!(pyramid.extent()?, Some([0.5, 1.0, 3.5, 4.0]));
        assert_eq!(
            gpkg.get_tile_pyramid(TABLE)?.extent()?,
            Some([0.5, 1.0, 3.5, 4.0])
        );

        for extent in [
            [1.0, 0.0, 1.0, 4.0],
            [0.0, 4.0, 4.0, 0.0],
            [f64::NAN, 0.0, 4.0, 4.0],
            [0.0, 0.0, f64::INFINITY, 4.0],
        ] {
            assert!(matches!(
                pyramid.set_extent(extent),
                Err(GpkgError::InvalidExtent { .. })
            ));
        }
        assert_eq!(pyramid.extent()?, Some([0.5, 1.0, 3.5, 4.0]));
        Ok(())
    }

    #[test]
    fn rejects_invalid_tile_matrix_sets_without_changes() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let before = schema_and_contents(&gpkg);

        let valid = tile_matrix_set();
        let cases: Vec<(&str, TileMatrixSet)> = vec![
            (
                "the bounding box is empty",
                TileMatrixSet {
                    max_x: 0.0,
                    ..valid.clone()
                },
            ),
            (
                "the bounding box has a non-finite value",
                TileMatrixSet {
                    min_y: f64::NAN,
                    ..valid.clone()
                },
            ),
            (
                "at least one zoom level is needed",
                TileMatrixSet {
                    matrices: Vec::new(),
                    ..valid.clone()
                },
            ),
            (
                "zoom level 0 appears more than once",
                TileMatrixSet {
                    matrices: vec![matrix(0, 1, 1.0), matrix(0, 1, 1.0)],
                    ..valid.clone()
                },
            ),
            (
                "zoom level 1: matrix_width * tile_width * pixel_x_size is 6",
                TileMatrixSet {
                    matrices: vec![matrix(0, 1, 1.0), matrix(1, 3, 0.5)],
                    ..valid.clone()
                },
            ),
            (
                "zoom level 0: matrix_width, matrix_height, tile_width, and tile_height must be greater than 0",
                TileMatrixSet {
                    matrices: vec![TileMatrix {
                        tile_width: 0,
                        ..matrix(0, 1, 1.0)
                    }],
                    ..valid.clone()
                },
            ),
            (
                "zoom level 0: pixel_x_size and pixel_y_size must be greater than 0",
                TileMatrixSet {
                    min_x: -4.0,
                    max_x: 0.0,
                    matrices: vec![matrix(0, 1, -1.0)],
                    ..valid.clone()
                },
            ),
            (
                "zoom level 1 is not finer than zoom level 0",
                TileMatrixSet {
                    matrices: vec![
                        matrix(0, 2, 0.5),
                        TileMatrix {
                            tile_width: 8,
                            tile_height: 8,
                            ..matrix(1, 1, 0.5)
                        },
                    ],
                    ..valid.clone()
                },
            ),
        ];

        for (expected_reason, tile_matrix_set) in cases {
            let err = gpkg
                .create_tile_pyramid(TABLE, &tile_matrix_set)
                .expect_err(expected_reason);
            assert!(
                matches!(&err, GpkgError::InvalidTileMatrixSet { reason } if reason.contains(expected_reason)),
                "{expected_reason}: {err:?}"
            );
            assert_eq!(schema_and_contents(&gpkg), before, "{expected_reason}");
        }
        assert!(gpkg.list_tile_pyramids()?.is_empty());

        // The name is still free.
        gpkg.create_tile_pyramid(TABLE, &valid)?;
        Ok(())
    }

    #[test]
    fn rejects_zoom_level_update_that_moves_tile_out_of_range() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;
        let data = png(4, 4, 0);
        pyramid.put_tile(1, 1, 1, &data)?;

        // (1, 1) is inside the 2 x 2 matrix of zoom level 1, but outside the
        // 1 x 1 matrix of zoom level 0.
        let err = gpkg
            .conn
            .execute(
                &format!(
                    "UPDATE {TABLE} SET zoom_level = 0 \
                     WHERE zoom_level = 1 AND tile_column = 1 AND tile_row = 1"
                ),
                [],
            )
            .expect_err("the update must be rejected");
        // Rejected by the tile_column or tile_row trigger, not by the one
        // that checks that the zoom level exists.
        assert!(
            err.to_string()
                .contains("specified for table and zoom level in gpkg_tile_matrix"),
            "{err}"
        );

        assert_eq!(pyramid.tile(1, 1, 1)?.map(GpkgTile::into_bytes), Some(data));
        assert!(pyramid.tile_indices(0)?.is_empty());
        assert_eq!(pyramid.tile_indices(1)?, vec![(1, 1)]);
        Ok(())
    }

    #[test]
    fn allows_zoom_level_update_within_range() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;
        let data = png(4, 4, 0);
        pyramid.put_tile(1, 0, 0, &data)?;

        let updated = gpkg.conn.execute(
            &format!(
                "UPDATE {TABLE} SET zoom_level = 0 \
                 WHERE zoom_level = 1 AND tile_column = 0 AND tile_row = 0"
            ),
            [],
        )?;
        assert_eq!(updated, 1);

        assert_eq!(pyramid.tile(0, 0, 0)?.map(GpkgTile::into_bytes), Some(data));
        assert_eq!(pyramid.tile(1, 0, 0)?, None);
        Ok(())
    }

    // Minimal valid PNG header with width x height in the IHDR chunk.
    fn fake_png(width: u32, height: u32) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
        bytes.extend_from_slice(&13u32.to_be_bytes());
        bytes.extend_from_slice(b"IHDR");
        bytes.extend_from_slice(&width.to_be_bytes());
        bytes.extend_from_slice(&height.to_be_bytes());
        bytes.extend_from_slice(&[8, 2, 0, 0, 0]);
        bytes
    }

    // Minimal valid JPEG header with SOF0 frame dimensions.
    fn fake_jpeg(width: u16, height: u16) -> Vec<u8> {
        let mut bytes = vec![0xFF, 0xD8, 0xFF, 0xC0, 0x00, 0x0B, 0x08];
        bytes.extend_from_slice(&height.to_be_bytes());
        bytes.extend_from_slice(&width.to_be_bytes());
        bytes.extend_from_slice(&[0x01, 0x01, 0x11, 0x00, 0xFF, 0xD9]);
        bytes
    }

    // Minimal valid extended WebP (VP8X) header with width x height.
    fn fake_webp(width: u32, height: u32) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"RIFF");
        bytes.extend_from_slice(&22u32.to_le_bytes());
        bytes.extend_from_slice(b"WEBP");
        bytes.extend_from_slice(b"VP8X");
        bytes.extend_from_slice(&10u32.to_le_bytes());
        bytes.extend_from_slice(&[0, 0, 0, 0]); // flags
        let w = (width - 1).to_le_bytes();
        let h = (height - 1).to_le_bytes();
        bytes.extend_from_slice(&w[..3]);
        bytes.extend_from_slice(&h[..3]);
        bytes
    }

    fn sample_matrix_set() -> TileMatrixSet {
        TileMatrixSet {
            srs_id: 4326,
            min_x: 139.0,
            min_y: 35.0,
            max_x: 140.0,
            max_y: 36.0,
            matrices: vec![TileMatrix {
                zoom_level: 0,
                matrix_width: 2,
                matrix_height: 2,
                tile_width: 256,
                tile_height: 256,
                pixel_x_size: 1.0 / 512.0,
                pixel_y_size: 1.0 / 512.0,
            }],
        }
    }

    #[test]
    fn tile_returns_metadata_and_bytes() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid("imagery", &sample_matrix_set())?;

        let png = fake_png(256, 256);
        pyramid.put_tile(0, 1, 0, &png)?;

        let tile = pyramid.tile(0, 1, 0)?.expect("tile should exist");
        assert_eq!(tile.format(), Some(TileFormat::Png));
        assert_eq!(tile.mime_type(), Some("image/png"));
        assert_eq!(tile.dimensions(), Some((256, 256)));
        assert_eq!(tile.data(), png.as_slice());
        assert_eq!(tile.as_ref(), png.as_slice());

        let debug = format!("{tile:?}");
        assert!(debug.contains("data_len"));

        let cloned = tile.clone();
        assert_eq!(tile, cloned);
        assert_eq!(tile.into_bytes(), png);
        assert_eq!(Vec::from(cloned), png);

        assert_eq!(pyramid.tile(0, 0, 1)?, None);
        Ok(())
    }

    #[test]
    fn put_tile_updates_existing_tile() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let pyramid = gpkg.create_tile_pyramid("imagery", &sample_matrix_set())?;

        let jpeg = fake_jpeg(256, 256);
        pyramid.put_tile(0, 0, 0, &jpeg)?;
        let first = pyramid.tile(0, 0, 0)?.expect("first tile");
        assert_eq!(first.format(), Some(TileFormat::Jpeg));
        assert_eq!(first.mime_type(), Some("image/jpeg"));
        assert_eq!(first.dimensions(), Some((256, 256)));

        let webp = fake_webp(256, 256);
        pyramid.put_tile(0, 0, 0, &webp)?;
        let updated = pyramid.tile(0, 0, 0)?.expect("updated tile");
        assert_eq!(updated.format(), Some(TileFormat::Webp));
        assert_eq!(updated.mime_type(), Some("image/x-webp"));
        assert_eq!(updated.dimensions(), Some((256, 256)));
        assert_eq!(updated.data(), webp.as_slice());
        Ok(())
    }

    #[cfg(feature = "image")]
    mod image_tests {
        use super::{TABLE, count, extension_count, tile_matrix_set};
        use crate::Gpkg;
        use crate::error::GpkgError;
        use crate::types::TileFormat;
        use image::{DynamicImage, Rgb, RgbImage, Rgba, RgbaImage};

        fn sample_rgba(width: u32, height: u32) -> DynamicImage {
            let img = RgbaImage::from_fn(width, height, |x, y| {
                Rgba([
                    (x * 60) as u8,
                    (y * 60) as u8,
                    ((x + y) * 30) as u8,
                    if (x + y) % 2 == 0 { 255 } else { 128 },
                ])
            });
            DynamicImage::ImageRgba8(img)
        }

        fn sample_rgb(width: u32, height: u32) -> DynamicImage {
            let img = RgbImage::from_fn(width, height, |_, _| Rgb([200, 100, 50]));
            DynamicImage::ImageRgb8(img)
        }

        #[test]
        fn put_image_and_decode_roundtrip_png_jpeg_webp() -> Result<(), GpkgError> {
            let gpkg = Gpkg::open_in_memory()?;
            let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;

            // PNG (lossless RGBA)
            let rgba = sample_rgba(4, 4);
            pyramid.put_image(1, 0, 0, &rgba, TileFormat::Png)?;
            assert_eq!(extension_count(&gpkg, "gpkg_webp"), 0);

            let png_tile = pyramid.tile(1, 0, 0)?.expect("png tile");
            assert_eq!(png_tile.format(), Some(TileFormat::Png));
            assert_eq!(png_tile.dimensions(), Some((4, 4)));
            assert_eq!(png_tile.decode()?.to_rgba8(), rgba.to_rgba8());
            assert_eq!(
                DynamicImage::try_from(&png_tile)?.to_rgba8(),
                rgba.to_rgba8()
            );
            assert_eq!(
                DynamicImage::try_from(png_tile)?.to_rgba8(),
                rgba.to_rgba8()
            );
            assert_eq!(
                pyramid
                    .decode_tile(1, 0, 0)?
                    .expect("decoded png")
                    .to_rgba8(),
                rgba.to_rgba8()
            );

            // JPEG (lossy RGB)
            let rgb = sample_rgb(4, 4);
            pyramid.put_image(1, 1, 0, &rgb, TileFormat::Jpeg)?;
            let jpeg_tile = pyramid.tile(1, 1, 0)?.expect("jpeg tile");
            assert_eq!(jpeg_tile.format(), Some(TileFormat::Jpeg));
            assert_eq!(jpeg_tile.dimensions(), Some((4, 4)));
            let decoded_jpeg = pyramid
                .decode_tile(1, 1, 0)?
                .expect("decoded jpeg")
                .to_rgb8();
            assert_eq!(decoded_jpeg.dimensions(), (4, 4));
            assert_eq!(jpeg_tile.decode()?.to_rgb8(), decoded_jpeg);
            let px = decoded_jpeg.get_pixel(0, 0);
            assert!((px[0] as i16 - 200).abs() <= 5);
            assert!((px[1] as i16 - 100).abs() <= 5);
            assert!((px[2] as i16 - 50).abs() <= 5);

            // WebP (lossless RGBA + registers gpkg_webp)
            pyramid.put_image(1, 0, 1, &rgba, TileFormat::Webp)?;
            assert_eq!(extension_count(&gpkg, "gpkg_webp"), 1);
            let webp_tile = pyramid.tile(1, 0, 1)?.expect("webp tile");
            assert_eq!(webp_tile.format(), Some(TileFormat::Webp));
            assert_eq!(webp_tile.dimensions(), Some((4, 4)));
            assert_eq!(webp_tile.decode()?.to_rgba8(), rgba.to_rgba8());
            assert_eq!(
                pyramid
                    .decode_tile(1, 0, 1)?
                    .expect("decoded webp")
                    .to_rgba8(),
                rgba.to_rgba8()
            );

            // Replace an existing tile with put_image and verify id is preserved
            let id_sql = format!(
                "SELECT id FROM {TABLE} WHERE zoom_level = 1 AND tile_column = 0 AND tile_row = 0"
            );
            let original_id = count(&gpkg, &id_sql);
            pyramid.put_image(1, 0, 0, &rgb, TileFormat::Webp)?;
            assert_eq!(count(&gpkg, &id_sql), original_id);
            assert_eq!(
                pyramid
                    .decode_tile(1, 0, 0)?
                    .expect("replaced tile")
                    .to_rgb8(),
                rgb.to_rgb8()
            );

            // Absent tile
            assert!(pyramid.decode_tile(1, 1, 1)?.is_none());
            Ok(())
        }

        #[test]
        fn put_image_validates_format_range_size_and_read_only() -> Result<(), GpkgError> {
            let gpkg = Gpkg::open_in_memory()?;
            let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;

            let valid = sample_rgb(4, 4);

            // Unsupported TIFF format
            assert!(matches!(
                pyramid.put_image(1, 0, 0, &valid, TileFormat::Tiff),
                Err(GpkgError::UnsupportedTileFormat {
                    format: Some(TileFormat::Tiff)
                })
            ));

            // Out of range
            assert!(matches!(
                pyramid.put_image(1, 2, 0, &valid, TileFormat::Png),
                Err(GpkgError::TileOutOfRange {
                    zoom_level: 1,
                    tile_column: 2,
                    tile_row: 0,
                })
            ));

            // Wrong dimensions
            let wrong_size = sample_rgb(8, 4);
            assert!(matches!(
                pyramid.put_image(1, 0, 0, &wrong_size, TileFormat::Png),
                Err(GpkgError::TileSizeMismatch {
                    zoom_level: 1,
                    expected: (4, 4),
                    actual: Some((8, 4)),
                })
            ));

            assert_eq!(count(&gpkg, &format!("SELECT COUNT(*) FROM {TABLE}")), 0);

            // Read-only rejection
            let bytes = gpkg.to_bytes()?;
            let ro = Gpkg::from_bytes(&bytes)?;
            let mut ro_pyramid = ro.get_tile_pyramid(TABLE)?;
            ro_pyramid.is_read_only = true;
            assert!(matches!(
                ro_pyramid.put_image(1, 0, 0, &valid, TileFormat::Png),
                Err(GpkgError::ReadOnly)
            ));
            Ok(())
        }

        #[test]
        fn decode_reports_corrupt_and_unsupported_tile_data() -> Result<(), GpkgError> {
            let gpkg = Gpkg::open_in_memory()?;
            let pyramid = gpkg.create_tile_pyramid(TABLE, &tile_matrix_set())?;

            // Corrupt PNG bytes stored directly in the table
            gpkg.conn.execute(
                &format!(
                    "INSERT INTO {TABLE} (zoom_level, tile_column, tile_row, tile_data) VALUES (1, 0, 0, ?1)"
                ),
                [b"\x89PNG\r\n\x1a\ncorrupt".as_slice()],
            )?;
            let corrupt = pyramid.tile(1, 0, 0)?.expect("corrupt tile");
            assert!(matches!(corrupt.decode(), Err(GpkgError::Image(_))));
            assert!(matches!(
                pyramid.decode_tile(1, 0, 0),
                Err(GpkgError::Image(_))
            ));

            // Unrecognized bytes stored directly in the table
            gpkg.conn.execute(
                &format!(
                    "INSERT INTO {TABLE} (zoom_level, tile_column, tile_row, tile_data) VALUES (1, 1, 0, ?1)"
                ),
                [b"not an image".as_slice()],
            )?;
            let unknown = pyramid.tile(1, 1, 0)?.expect("unknown tile");
            assert!(matches!(
                unknown.decode(),
                Err(GpkgError::UnsupportedTileFormat { format: None })
            ));
            assert!(matches!(
                pyramid.decode_tile(1, 1, 0),
                Err(GpkgError::UnsupportedTileFormat { format: None })
            ));

            // TIFF bytes stored directly in the table
            gpkg.conn.execute(
                &format!(
                    "INSERT INTO {TABLE} (zoom_level, tile_column, tile_row, tile_data) VALUES (1, 0, 1, ?1)"
                ),
                [b"II*\0\x08\0\0\0".as_slice()],
            )?;
            let tiff = pyramid.tile(1, 0, 1)?.expect("tiff tile");
            assert!(matches!(
                tiff.decode(),
                Err(GpkgError::UnsupportedTileFormat {
                    format: Some(TileFormat::Tiff)
                })
            ));
            assert!(matches!(
                pyramid.decode_tile(1, 0, 1),
                Err(GpkgError::UnsupportedTileFormat {
                    format: Some(TileFormat::Tiff)
                })
            ));

            // Non-BLOB value in tile_data reports actual SQLite type
            gpkg.conn.execute(
                &format!(
                    "INSERT INTO {TABLE} (zoom_level, tile_column, tile_row, tile_data) VALUES (1, 1, 1, 'text')"
                ),
                [],
            )?;
            assert!(matches!(
                pyramid.decode_tile(1, 1, 1),
                Err(GpkgError::Sql(rusqlite::Error::InvalidColumnType(
                    0,
                    _,
                    rusqlite::types::Type::Text
                )))
            ));
            Ok(())
        }
    }
}
