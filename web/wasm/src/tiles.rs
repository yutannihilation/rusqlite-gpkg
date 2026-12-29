//! Raster demo: the Mandelbrot set as a tile pyramid.
//!
//! A fractal suits a tile pyramid well: every zoom level shows detail that the
//! level above it cannot, and no source image is needed.

use image::{DynamicImage, Rgb, RgbImage};
use rusqlite_gpkg::{Gpkg, GpkgTilePyramid, HybridVfsBuilder, TileFormat, TileMatrixSet};
use wasm_bindgen::prelude::*;

use crate::io::OpfsFile;

const TABLE_NAME: &str = "mandelbrot";
const TILE_SIZE: u32 = 256;
const MAX_ITERATIONS: u32 = 400;

// The square of the complex plane that is stretched over the whole Web
// Mercator world.
const CENTER: (f64, f64) = (-0.75, 0.0);
const HALF_WIDTH: f64 = 1.5;

const WEB_MERCATOR_WKT: &str = r#"PROJCS["WGS 84 / Pseudo-Mercator",GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563,AUTHORITY["EPSG","7030"]],AUTHORITY["EPSG","6326"]],PRIMEM["Greenwich",0,AUTHORITY["EPSG","8901"]],UNIT["degree",0.0174532925199433,AUTHORITY["EPSG","9122"]],AUTHORITY["EPSG","4326"]],PROJECTION["Mercator_1SP"],PARAMETER["central_meridian",0],PARAMETER["scale_factor",1],PARAMETER["false_easting",0],PARAMETER["false_northing",0],UNIT["metre",1,AUTHORITY["EPSG","9001"]],AXIS["Easting",EAST],AXIS["Northing",NORTH],EXTENSION["PROJ4","+proj=merc +a=6378137 +b=6378137 +lat_ts=0 +lon_0=0 +x_0=0 +y_0=0 +k=1 +units=m +nadgrids=@null +wktext +no_defs"],AUTHORITY["EPSG","3857"]]"#;

/// Draw the Mandelbrot set at zoom levels `0..=max_zoom` and write it as a tile
/// pyramid to an OPFS sync access handle. Returns the number of tiles.
#[wasm_bindgen]
pub fn generate_tiles_to_opfs(
    output_file: web_sys::FileSystemSyncAccessHandle,
    max_zoom: u32,
) -> Result<u32, JsValue> {
    let writer = OpfsFile::new(output_file).map_err(to_js_error)?;
    write_tiles(writer, max_zoom).map_err(to_js_error)
}

fn write_tiles(writer: OpfsFile, max_zoom: u32) -> rusqlite_gpkg::Result<u32> {
    // This is only a name inside HybridVfs; the bytes go to the writer. Any name works
    // unless it ends with `-wal`, `-shm`, or `-journal`, which stay in memory.
    let gpkg = HybridVfsBuilder::new_with_set_len(writer).open_gpkg("demo.sqlite")?;

    // A new GeoPackage only knows EPSG:4326, so register Web Mercator first.
    gpkg.register_srs(
        "WGS 84 / Pseudo-Mercator",
        3857,
        "EPSG",
        3857,
        WEB_MERCATOR_WKT,
        "Web Mercator / Pseudo-Mercator (EPSG:3857)",
    )?;

    let tile_matrix_set = TileMatrixSet::web_mercator(0..=max_zoom, TILE_SIZE)?;
    let pyramid = gpkg.create_tile_pyramid(TABLE_NAME, &tile_matrix_set)?;

    let mut count = 0;
    for matrix in &tile_matrix_set.matrices {
        for row in 0..matrix.matrix_height {
            for column in 0..matrix.matrix_width {
                let bounds = pyramid
                    .tile_bounds(matrix.zoom_level, column, row)
                    .expect("the address is within the tile matrix");
                let image = draw_tile(bounds, tile_matrix_set.max_x);
                pyramid.put_image(matrix.zoom_level, column, row, &image, TileFormat::Png)?;
                count += 1;
            }
        }
    }

    Ok(count)
}

/// Draw the part of the fractal that falls in `[min_x, min_y, max_x, max_y]`,
/// where the world spans `half_world` from the origin in all four directions.
fn draw_tile([min_x, min_y, max_x, max_y]: [f64; 4], half_world: f64) -> DynamicImage {
    let pixel_x_size = (max_x - min_x) / TILE_SIZE as f64;
    let pixel_y_size = (max_y - min_y) / TILE_SIZE as f64;
    let scale = HALF_WIDTH / half_world;

    RgbImage::from_fn(TILE_SIZE, TILE_SIZE, |px, py| {
        // Sample at the center of the pixel. Pixel rows go down, y goes up.
        let x = min_x + (px as f64 + 0.5) * pixel_x_size;
        let y = max_y - (py as f64 + 0.5) * pixel_y_size;
        color(escape_time(CENTER.0 + x * scale, CENTER.1 + y * scale))
    })
    .into()
}

/// How fast `z = z^2 + c` diverges, or `None` if it does not (i.e. `c` is in
/// the Mandelbrot set).
fn escape_time(re: f64, im: f64) -> Option<f64> {
    // Skip the two largest areas inside the set, which would otherwise take
    // the full number of iterations for every pixel.
    let q = (re - 0.25).powi(2) + im * im;
    let in_cardioid = q * (q + (re - 0.25)) <= 0.25 * im * im;
    let in_period2_bulb = (re + 1.0).powi(2) + im * im <= 0.0625;
    if in_cardioid || in_period2_bulb {
        return None;
    }

    let (mut x, mut y) = (0.0_f64, 0.0_f64);
    for i in 0..MAX_ITERATIONS {
        (x, y) = (x * x - y * y + re, 2.0 * x * y + im);
        let norm = x * x + y * y;
        if norm > 256.0 {
            // The fractional part makes the colors change smoothly.
            return Some(i as f64 + 1.0 - (norm.ln() / 2.0).log2());
        }
    }
    None
}

fn color(escape_time: Option<f64>) -> Rgb<u8> {
    let Some(t) = escape_time else {
        return Rgb([8, 10, 24]);
    };
    // The square root spreads the colors evenly between the slow changes far
    // from the set and the fast ones close to it.
    let t = t.max(0.0).sqrt() * 0.16;
    let channel = |phase: f64| {
        let wave = (std::f64::consts::TAU * (t + phase)).cos();
        (127.5 - 127.5 * wave) as u8
    };
    Rgb([channel(-0.10), channel(0.0), channel(0.12)])
}

/// Reads tiles back out of the bytes of a generated GeoPackage.
#[wasm_bindgen]
pub struct TileReader {
    pyramid: GpkgTilePyramid,
}

#[wasm_bindgen]
impl TileReader {
    #[wasm_bindgen(constructor)]
    pub fn new(gpkg_bytes: &[u8]) -> Result<TileReader, JsValue> {
        let pyramid = Gpkg::from_bytes(gpkg_bytes)
            .and_then(|gpkg| gpkg.get_tile_pyramid(TABLE_NAME))
            .map_err(to_js_error)?;
        Ok(Self { pyramid })
    }

    /// The encoded image of a tile, or `undefined` if there is no such tile.
    pub fn tile(&self, zoom: u32, column: u32, row: u32) -> Result<Option<Vec<u8>>, JsValue> {
        let tile = self.pyramid.tile(zoom, column, row).map_err(to_js_error)?;
        Ok(tile.map(|tile| tile.into_bytes()))
    }
}

fn to_js_error(error: impl std::fmt::Display) -> JsValue {
    JsValue::from_str(&error.to_string())
}
