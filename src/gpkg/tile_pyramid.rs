use super::tile::GpkgTile;
use crate::error::{GpkgError, Result};
use crate::ogc_sql::{
    EXTENSION_WEBP, SQL_SELECT_GPKG_CONTENTS_EXTENT, SQL_UPDATE_GPKG_CONTENTS_EXTENT,
    register_tile_extension, sql_delete_tile, sql_insert_tile, sql_select_tile,
    sql_select_tile_indices, sql_update_tile,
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
/// Tiles are stored and returned as encoded images (PNG, JPEG, or WebP). This
/// type does not decode them.
///
/// A tile is addressed by `(zoom_level, tile_column, tile_row)`. Columns and
/// rows are counted from the upper-left corner of the tile matrix set's
/// bounding box, starting at 0. A tile pyramid may be sparse: any tile may be
/// absent.
#[derive(Debug)]
pub struct GpkgTilePyramid {
    pub(super) conn: Rc<rusqlite::Connection>,
    pub(super) is_read_only: bool,
    pub table_name: String,
    pub(super) tile_matrix_set: TileMatrixSet,
}

impl GpkgTilePyramid {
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
        let extent: [Option<f64>; 4] =
            self.conn
                .query_row(SQL_SELECT_GPKG_CONTENTS_EXTENT, [&self.table_name], |row| {
                    Ok([row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?])
                })?;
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
        // The tile pyramid was deleted after this handle was created. This is
        // the same error that `extent()` returns in that case.
        if updated == 0 {
            return Err(rusqlite::Error::QueryReturnedNoRows.into());
        }
        Ok(())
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
            let tx = self.conn.unchecked_transaction()?;
            let (extension_name, definition) = EXTENSION_WEBP;
            register_tile_extension(&tx, &self.table_name, extension_name, definition)?;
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
mod tests {
    use crate::{Gpkg, Result, TileFormat, TileMatrix, TileMatrixSet};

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
    fn tile_returns_metadata_and_bytes() -> Result<()> {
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
    fn put_tile_updates_existing_tile() -> Result<()> {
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
}
