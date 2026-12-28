use arrow_array::RecordBatch;
use arrow_schema::extension::ExtensionType;
use arrow_schema::{Field, SchemaRef};
use geo_traits::{Dimensions, GeometryCollectionTrait, GeometryTrait, GeometryType};
use geoarrow_array::array::from_arrow_array;
use geoarrow_array::{GeoArrowArray, GeoArrowArrayAccessor, downcast_geoarrow_array};
use geoarrow_schema::{
    CrsType, GeoArrowType, GeometryCollectionType, LineStringType, MultiLineStringType,
    MultiPointType, MultiPolygonType, PointType, PolygonType, WkbType,
};
use wkb::reader::Wkb;

use super::{arrow_type_to_column_type, check_same_columns, extract_value};
use crate::Gpkg;
use crate::error::{GpkgError, Result};
use crate::gpkg::GpkgLayer;
use crate::gpkg::{geometry_to_gpkg_geometry, wkb_to_gpkg_geometry};
use crate::ogc_sql::{SQL_SET_M_OPTIONAL, SQL_SET_Z_OPTIONAL};
use crate::types::{ColumnSpec, DimensionSpec, GeometryTypeSpec};

/// Writes Arrow `RecordBatch`es into a GeoPackage layer.
///
/// `ArrowGpkgWriter` creates a new GeoPackage layer from the Arrow schema of
/// the first batch and then inserts rows from each batch written via [`write`][Self::write].
///
/// The geometry column is the first one with the extension type `geoarrow.wkb`, or, if
/// there is none, the first one with a native GeoArrow type, such as `geoarrow.point` or
/// `geoarrow.geometry`. `geoarrow.wkt` and `geoarrow.box` are not supported. Columns with
/// other extension types, such as `arrow.json`, are property columns.
///
/// The EPSG code (srs_id) is derived from the CRS embedded in the extension metadata:
///
/// - **PROJJSON** — the EPSG code is read from the `id.authority` / `id.code` fields.
/// - **WKT2** — parsed via [`epsg_utils::parse_wkt2`] and [`Crs::to_epsg`][epsg_utils::Crs::to_epsg].
/// - **authority:code** strings of the form `EPSG:<code>` are parsed directly.
/// - **SRID** strings are parsed as plain integers.
///
/// `OGC:CRS84`, the default CRS of GeoParquet, is written as EPSG:4326 in any of the
/// first three forms. They differ only in the axis order, which doesn't matter here:
/// both GeoArrow and GeoPackage always store longitude first.
///
/// If there is a CRS but its EPSG code cannot be resolved, layer creation will fail.
/// A geometry column without a CRS gets the srs_id 0 (undefined geographic SRS).
///
/// **Caveat:** When the writer auto-registers a new SRS entry in
/// `gpkg_spatial_ref_sys`, the `definition` column is set to `"undefined"`.
/// The GeoPackage spec requires WKT1 in this column, but this crate does not
/// currently have a WKT1 source for arbitrary EPSG codes. The default
/// EPSG:4326 entry (registered at GeoPackage creation) does include a proper
/// WKT1 definition.
///
/// The layer is created with Z and M prohibited. When the first geometry with Z
/// (or M) is written, Z (or M) of the layer becomes optional.
///
/// A null in the geometry column is written as a NULL geometry.
///
/// All batches must have the same columns as the first one: the same names and
/// GeoPackage column types in the same order, and the same CRS. Otherwise,
/// [`write`][Self::write] returns [`GpkgError::ArrowSchemaMismatch`]. Arrow types
/// that are stored in the same way, such as `Utf8` and `LargeUtf8`, can be mixed, and
/// so can the encodings of the geometry column.
///
/// ## Example
///
/// ```no_run
/// use rusqlite_gpkg::{ArrowGpkgWriter, Gpkg};
/// # fn example(batch: arrow_array::RecordBatch) -> Result<(), Box<dyn std::error::Error>> {
/// let gpkg = Gpkg::open_in_memory()?;
/// let mut writer = ArrowGpkgWriter::new(&gpkg, "my_layer")?;
/// writer.write(&batch)?;
/// # Ok(())
/// # }
/// ```
pub struct ArrowGpkgWriter<'a> {
    gpkg: &'a Gpkg,
    layer_name: String,
    /// Cached after the first `write()` call.
    state: Option<WriterState>,
}

/// Schema-derived state cached after initialization.
struct WriterState {
    /// The schema of the first batch, which the following ones must match.
    schema: SchemaRef,
    geom_index: usize,
    srs_id: i32,
    insert_sql: String,
    /// Column indices in the Arrow schema that map to property columns (excludes geometry).
    property_col_indices: Vec<usize>,
}

impl<'a> ArrowGpkgWriter<'a> {
    /// Create a new writer targeting the given layer name.
    ///
    /// The layer is not created until the first [`write`][Self::write] call,
    /// because the schema is derived from the first `RecordBatch`.
    pub fn new(gpkg: &'a Gpkg, layer_name: &str) -> Result<Self> {
        Ok(Self {
            gpkg,
            layer_name: layer_name.to_string(),
            state: None,
        })
    }

    /// Write a `RecordBatch` into the GeoPackage layer.
    ///
    /// On the first call, the layer is created from the batch's schema. The
    /// geometry column is identified by its GeoArrow extension type; all other
    /// columns become property columns.
    ///
    /// Each batch is written in a single transaction. If it fails, nothing of
    /// the batch is written, and if it is the first one, the layer is not
    /// created either.
    ///
    /// Once the first batch has created the layer, the following ones can be
    /// written in [`GpkgLayer::bulk_write`], which is faster for many rows.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        match &self.state {
            Some(state) => {
                check_batch_schema(state, &batch.schema())?;
                self.gpkg.transaction(|| self.write_batch(state, batch))
            }
            None => {
                let state = self.gpkg.transaction(|| {
                    let state = self.initialize(batch.schema())?;
                    self.write_batch(&state, batch)?;
                    Ok(state)
                })?;
                // Keep the state only after the layer creation is committed.
                self.state = Some(state);
                Ok(())
            }
        }
    }

    fn initialize(&self, schema: SchemaRef) -> Result<WriterState> {
        let (geom_index, geom_field_name, srs_id) = resolve_geometry_column(&schema)?;
        let property_columns = build_property_columns(&schema, geom_index)?;

        // Register the SRS if it's not already present (e.g. non-4326 EPSG codes).
        self.ensure_srs_registered(srs_id)?;

        self.gpkg.create_layer(
            &self.layer_name,
            &geom_field_name,
            // GeoPackage stores WKB, which carries its own geometry type per row.
            GeometryTypeSpec::Any,
            DimensionSpec::xy(),
            srs_id,
            &property_columns,
        )?;

        let insert_sql =
            GpkgLayer::build_insert_sql(&self.layer_name, &geom_field_name, &property_columns);

        let property_col_indices: Vec<usize> = (0..schema.fields().len())
            .filter(|&i| i != geom_index)
            .collect();

        Ok(WriterState {
            schema,
            geom_index,
            srs_id,
            insert_sql,
            property_col_indices,
        })
    }

    fn ensure_srs_registered(&self, srs_id: i32) -> Result<()> {
        let exists: i64 = self.gpkg.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM gpkg_spatial_ref_sys WHERE srs_id = ?1)",
            rusqlite::params![srs_id],
            |row| row.get(0),
        )?;
        if exists == 1 {
            return Ok(());
        }

        // A negative SRID, such as -1 (undefined Cartesian SRS), is not an EPSG code.
        if srs_id < 0 {
            return Err(GpkgError::MissingSpatialRefSysId { srs_id });
        }

        // GeoPackage requires a definition but we don't have a WKT1 source;
        // "undefined" is permitted by the spec for non-built-in SRS entries.
        let definition = "undefined";
        let name = format!("EPSG:{srs_id}");
        self.gpkg
            .register_srs(&name, srs_id, "EPSG", srs_id, definition, &name)?;
        Ok(())
    }

    /// Insert the rows. This must be called in a transaction, so that a failure
    /// never leaves a Z or M row in a layer that prohibits it.
    fn write_batch(&self, state: &WriterState, batch: &RecordBatch) -> Result<()> {
        let mut stmt = self.gpkg.conn.prepare_cached(&state.insert_sql)?;
        let num_params = 1 + state.property_col_indices.len();
        let mut params: Vec<rusqlite::types::Value> = Vec::with_capacity(num_params);
        let mut has_z = false;
        let mut has_m = false;

        let geom_array = batch.column(state.geom_index);
        // Use the field of this batch, because its encoding can differ from the first one.
        let schema = batch.schema_ref();
        let geom_field = schema.field(state.geom_index);
        let native_array = if is_wkb_field(geom_field) {
            None
        } else {
            Some(from_arrow_array(geom_array, geom_field).map_err(geoarrow_error)?)
        };

        for row_idx in 0..batch.num_rows() {
            params.clear();

            // Geometry column first (matching the layer's insert SQL column order)
            let geometry = match &native_array {
                Some(array) => encode_native_geometry(array.as_ref(), row_idx, state.srs_id)?,
                None => encode_wkb_geometry(geom_array, row_idx, state.srs_id)?,
            };
            params.push(match geometry {
                Some((geom_blob, dimensions)) => {
                    has_z |= matches!(dimensions, Dimensions::Xyz | Dimensions::Xyzm);
                    has_m |= matches!(dimensions, Dimensions::Xym | Dimensions::Xyzm);
                    rusqlite::types::Value::Blob(geom_blob)
                }
                None => rusqlite::types::Value::Null,
            });

            // Property columns in schema order (skipping the geometry column)
            for &col_idx in &state.property_col_indices {
                let array = batch.column(col_idx);
                params.push(extract_value(array, row_idx)?);
            }

            stmt.execute(rusqlite::params_from_iter(&params))?;
        }

        for (has_value, sql) in [(has_z, SQL_SET_Z_OPTIONAL), (has_m, SQL_SET_M_OPTIONAL)] {
            if has_value {
                self.gpkg.conn.execute(sql, [&self.layer_name])?;
            }
        }
        Ok(())
    }
}

/// Check that a batch can be written with the state derived from the first one.
fn check_batch_schema(state: &WriterState, schema: &SchemaRef) -> Result<()> {
    if state.schema == *schema {
        return Ok(());
    }
    check_same_columns(&state.schema, schema, Some(state.geom_index))?;

    // The extension type and the CRS are not part of the data type. The geometries
    // are stored with the srs_id of the first batch, so another CRS would silently
    // be lost. Look only at the geometry column, because others can have extension
    // types, too.
    let field = schema.field(state.geom_index);
    let reason = match geometry_srs_id(field) {
        Ok(srs_id) if srs_id == state.srs_id => return Ok(()),
        Ok(srs_id) => format!("got srs_id {srs_id}"),
        Err(err) => err.to_string(),
    };
    Err(GpkgError::ArrowSchemaMismatch {
        reason: format!(
            "expected geometry column '{}' with srs_id {}: {reason}",
            field.name(),
            state.srs_id
        ),
    })
}

const UNDEFINED_GEOGRAPHIC_SRS_ID: i32 = 0;
const WGS84_SRS_ID: i32 = 4326;

/// Check whether the extension type of a field is WKB, whatever the storage type is.
fn is_wkb_field(field: &Field) -> bool {
    field.extension_type_name() == Some(WkbType::NAME)
}

/// Check whether the extension type of a field is a native GeoArrow type that the writer supports.
///
/// `geoarrow.box` is not one of them, because the `wkb` crate cannot encode it correctly.
fn is_native_field(field: &Field) -> bool {
    matches!(
        field.extension_type_name(),
        Some(
            PointType::NAME
                | LineStringType::NAME
                | PolygonType::NAME
                | MultiPointType::NAME
                | MultiLineStringType::NAME
                | MultiPolygonType::NAME
                | GeometryCollectionType::NAME
                | geoarrow_schema::GeometryType::NAME
        )
    )
}

fn geoarrow_error(err: geoarrow_schema::error::GeoArrowError) -> GpkgError {
    GpkgError::GeoArrow(err.to_string())
}

/// Identify the geometry column from the extension types, and extract its EPSG srs_id.
fn resolve_geometry_column(schema: &SchemaRef) -> Result<(usize, String, i32)> {
    let position = |predicate: fn(&Field) -> bool| {
        schema
            .fields()
            .iter()
            .position(|field| predicate(field.as_ref()))
    };
    // WKB comes first, because a WKB column could be stored as a property column, too.
    let geom_index = position(is_wkb_field)
        .or_else(|| position(is_native_field))
        // Look for other GeoArrow types only for the error message. A `geoarrow.wkt` column,
        // for example, can be stored as text if there is another geometry column.
        .or_else(|| {
            position(|field| {
                field
                    .extension_type_name()
                    .is_some_and(|name| name.starts_with("geoarrow."))
            })
        })
        .ok_or_else(|| {
            GpkgError::GeoArrow(
                "No geometry column found in Arrow schema (no column has a GeoArrow extension type)"
                    .to_string(),
            )
        })?;
    let field = schema.field(geom_index);
    Ok((geom_index, field.name().clone(), geometry_srs_id(field)?))
}

/// Get the srs_id from the extension metadata of a geometry field. This fails if the field is
/// in an encoding that the writer doesn't support.
fn geometry_srs_id(field: &Field) -> Result<i32> {
    if !is_wkb_field(field) && !is_native_field(field) {
        return Err(GpkgError::GeoArrow(format!(
            "Unsupported encoding of geometry column '{}': expected WKB or a native GeoArrow \
             type other than geoarrow.box, got {} stored as {}",
            field.name(),
            field.extension_type_name().unwrap_or("no extension type"),
            field.data_type()
        )));
    }
    // This also checks the storage type.
    let geo_type = GeoArrowType::from_arrow_field(field).map_err(geoarrow_error)?;
    srs_id_from_crs(geo_type.metadata().crs())
}

/// Whether the identifier is `OGC:CRS84`, i.e. EPSG:4326 with longitude first.
fn is_ogc_crs84(authority: &str, code: &str) -> bool {
    authority.eq_ignore_ascii_case("OGC") && code.eq_ignore_ascii_case("CRS84")
}

/// The same as [`is_ogc_crs84`], for the identifiers of a parsed WKT2.
fn is_wkt2_ogc_crs84(crs: &epsg_utils::Crs) -> bool {
    let epsg_utils::Crs::GeogCrs(crs) = crs else {
        return false;
    };
    crs.identifiers.iter().any(|id| {
        matches!(&id.authority_unique_id, epsg_utils::crs::AuthorityId::Text(code)
            if is_ogc_crs84(&id.authority_name, code))
    })
}

/// Convert GeoArrow CRS metadata to an srs_id: the EPSG code (4326 for `OGC:CRS84`), or 0
/// if there is no CRS.
fn srs_id_from_crs(crs: &geoarrow_schema::Crs) -> Result<i32> {
    let Some(crs_value) = crs.crs_value() else {
        return Ok(UNDEFINED_GEOGRAPHIC_SRS_ID);
    };

    match crs.crs_type() {
        Some(CrsType::Projjson) => {
            // Extract EPSG code directly from the PROJJSON "id" field:
            // {"id": {"authority": "EPSG", "code": 4326}}
            let id = crs_value
                .get("id")
                .ok_or_else(|| GpkgError::GeoArrow("PROJJSON has no 'id' field".to_string()))?;
            let authority = id.get("authority").and_then(|v| v.as_str()).unwrap_or("");
            if let Some(code) = id.get("code").and_then(|v| v.as_str())
                && is_ogc_crs84(authority, code)
            {
                return Ok(WGS84_SRS_ID);
            }
            if !authority.eq_ignore_ascii_case("EPSG") {
                return Err(GpkgError::GeoArrow(format!(
                    "Unsupported PROJJSON authority '{authority}', only EPSG and OGC:CRS84 are supported"
                )));
            }
            id.get("code")
                .and_then(|v| v.as_u64())
                .and_then(|c| i32::try_from(c).ok())
                .ok_or_else(|| {
                    GpkgError::GeoArrow("PROJJSON 'id' has no valid numeric 'code'".to_string())
                })
        }
        Some(CrsType::Wkt2_2019) => {
            let wkt_str = crs_value
                .as_str()
                .ok_or_else(|| GpkgError::GeoArrow("WKT2 CRS value is not a string".to_string()))?;
            let parsed = epsg_utils::parse_wkt2(wkt_str)
                .map_err(|e| GpkgError::GeoArrow(format!("Failed to parse WKT2: {e}")))?;
            if is_wkt2_ogc_crs84(&parsed) {
                return Ok(WGS84_SRS_ID);
            }
            parsed.to_epsg().ok_or_else(|| {
                GpkgError::GeoArrow("WKT2 CRS does not contain an EPSG identifier".to_string())
            })
        }
        Some(CrsType::AuthorityCode) => {
            let code_str = crs_value.as_str().ok_or_else(|| {
                GpkgError::GeoArrow("authority:code CRS value is not a string".to_string())
            })?;
            let (authority, code) = code_str.split_once(':').ok_or_else(|| {
                GpkgError::GeoArrow(format!("Invalid authority:code format: '{code_str}'"))
            })?;
            if is_ogc_crs84(authority, code) {
                return Ok(WGS84_SRS_ID);
            }
            if !authority.eq_ignore_ascii_case("EPSG") {
                return Err(GpkgError::GeoArrow(format!(
                    "Unsupported CRS '{code_str}', only EPSG and OGC:CRS84 are supported"
                )));
            }
            code.parse::<i32>()
                .ok()
                .filter(|code| *code >= 0)
                .ok_or_else(|| GpkgError::GeoArrow(format!("Invalid EPSG code in '{code_str}'")))
        }
        Some(CrsType::Srid) | None => {
            let srid_str = crs_value
                .as_str()
                .ok_or_else(|| GpkgError::GeoArrow("SRID CRS value is not a string".to_string()))?;
            srid_str
                .parse::<i32>()
                .map_err(|_| GpkgError::GeoArrow(format!("Cannot parse SRID '{srid_str}' as i32")))
        }
    }
}

/// Build property column specs from the Arrow schema, skipping the geometry column.
fn build_property_columns(schema: &SchemaRef, geom_index: usize) -> Result<Vec<ColumnSpec>> {
    let mut columns = Vec::new();
    for (i, field) in schema.fields().iter().enumerate() {
        if i == geom_index {
            continue;
        }
        let column_type = arrow_type_to_column_type(field.data_type())?;
        columns.push(ColumnSpec {
            name: field.name().clone(),
            column_type,
        });
    }
    Ok(columns)
}

/// A GeoPackage geometry and its dimensions.
type EncodedGeometry = (Vec<u8>, Dimensions);

/// Encode a value of a WKB column, or return `None` if it is null.
fn encode_wkb_geometry(
    array: &dyn arrow_array::Array,
    row_idx: usize,
    srs_id: i32,
) -> Result<Option<EncodedGeometry>> {
    if array.is_null(row_idx) {
        return Ok(None);
    }
    let wkb = Wkb::try_new(extract_wkb_bytes(array, row_idx)?)?;
    let dimensions = wkb.dim();
    let geom_blob = if contains_ewkb(&wkb)? {
        // GeoPackage allows only ISO WKB, so encode the geometry again.
        geometry_to_gpkg_geometry(&wkb, srs_id)?
    } else {
        wkb_to_gpkg_geometry(wkb, srs_id)?
    };
    Ok(Some((geom_blob, dimensions)))
}

/// Encode a value of a column of a native GeoArrow type, or return `None` if it is null.
fn encode_native_geometry(
    array: &dyn GeoArrowArray,
    row_idx: usize,
    srs_id: i32,
) -> Result<Option<EncodedGeometry>> {
    fn encode<'a>(
        array: &'a impl GeoArrowArrayAccessor<'a>,
        row_idx: usize,
        srs_id: i32,
    ) -> Result<Option<EncodedGeometry>> {
        let geometry = array.value(row_idx).map_err(geoarrow_error)?;
        let geom_blob = geometry_to_gpkg_geometry(&geometry, srs_id)?;
        Ok(Some((geom_blob, geometry.dim())))
    }

    // `is_null()` of the Arrow array doesn't work here: `geoarrow.geometry` is a union, whose
    // nulls are in its children.
    if array.is_null(row_idx) {
        return Ok(None);
    }
    downcast_geoarrow_array!(array, encode, row_idx, srs_id)
}

/// Extract raw WKB bytes from a geometry array at the given row index.
fn extract_wkb_bytes(array: &dyn arrow_array::Array, row_idx: usize) -> Result<&[u8]> {
    if let Some(binary) = array.as_any().downcast_ref::<arrow_array::BinaryArray>() {
        return Ok(binary.value(row_idx));
    }
    if let Some(binary) = array
        .as_any()
        .downcast_ref::<arrow_array::LargeBinaryArray>()
    {
        return Ok(binary.value(row_idx));
    }
    if let Some(binary) = array
        .as_any()
        .downcast_ref::<arrow_array::BinaryViewArray>()
    {
        return Ok(binary.value(row_idx));
    }
    Err(GpkgError::GeoArrow(
        "Geometry column must be Binary, LargeBinary, or BinaryView (WKB)".to_string(),
    ))
}

/// The flags in the geometry type of EWKB: Z, M, and SRID.
const EWKB_FLAGS: u32 = 0xE000_0000;

/// Return the EWKB flags of a geometry, not looking at its members. They are 0 if
/// it is ISO WKB.
///
/// `Wkb::try_new()` looks only at the lowest 3 bits of the geometry type, so it
/// accepts the types it doesn't support, and misreads them (e.g. a CurvePolygon,
/// 10, as a LineString, 2). This rejects them.
fn ewkb_flags(wkb: &Wkb<'_>) -> Result<u32> {
    // `Wkb` has already checked the byte order and the length of the header.
    let buf = wkb.buf();
    let code = [buf[1], buf[2], buf[3], buf[4]];
    let code = match buf[0] {
        0 => u32::from_be_bytes(code),
        _ => u32::from_le_bytes(code),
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

/// Check whether a geometry is EWKB. This fails if it is, or contains, one of an
/// unsupported type.
///
/// Writers of EWKB set the flags on the outermost geometry whenever they set
/// them on any member, so the members of Multi* geometries, whose types are
/// fixed, are not checked. Those of a collection are, because they can be curves.
fn contains_ewkb(wkb: &Wkb<'_>) -> Result<bool> {
    let mut is_ewkb = ewkb_flags(wkb)? != 0;
    if let GeometryType::GeometryCollection(collection) = wkb.as_type() {
        for geometry in collection.geometries() {
            is_ewkb |= contains_ewkb(geometry)?;
        }
    }
    Ok(is_ewkb)
}

#[cfg(all(test, feature = "arrow"))]
mod tests {
    use super::{ArrowGpkgWriter, srs_id_from_crs};
    use crate::GpkgError;
    use crate::Result;
    use crate::arrow::reader::ArrowGpkgReader;
    use crate::gpkg::Gpkg;
    use geoarrow_schema::{
        BoxType, CoordType, Crs, GeoArrowType, GeometryCollectionType, GeometryType,
        LineStringType, MultiLineStringType, MultiPointType, MultiPolygonType, PointType,
        PolygonType,
    };

    use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::extension::EXTENSION_TYPE_NAME_KEY;
    use arrow_schema::{Field, Schema};
    use geoarrow_array::GeoArrowArray;
    use geoarrow_array::array::WkbArray;
    use geoarrow_array::cast::from_wkb;
    use std::str::FromStr;
    use std::sync::Arc;
    use wkb::reader::{Dimension, Wkb};
    use wkt::Wkt;

    fn wkb_field_4326() -> Field {
        super::super::wkb_geometry_field("geom", 4326)
    }

    fn make_wkb_array(coords: &[(f64, f64)]) -> arrow_array::ArrayRef {
        let mut builder = super::super::wkb_geometry_builder(4326, coords.len());
        for &(x, y) in coords {
            let point = geo_types::Point::new(x, y);
            let mut wkb_bytes = Vec::new();
            wkb::writer::write_geometry(&mut wkb_bytes, &point, &Default::default()).unwrap();
            builder.push_wkb(Some(&wkb_bytes)).unwrap();
        }
        builder.finish().into_array_ref()
    }

    #[test]
    fn epsg_code_must_be_a_non_negative_i32() -> Result<()> {
        let authority_code =
            |code: i64| srs_id_from_crs(&Crs::from_authority_code(format!("EPSG:{code}")));
        let projjson = |code: i64| {
            srs_id_from_crs(&Crs::from_projjson(serde_json::json!({
                "id": { "authority": "EPSG", "code": code }
            })))
        };

        assert_eq!(authority_code(3857)?, 3857);
        assert_eq!(projjson(3857)?, 3857);
        // 2^32 + 4326 must not be truncated to 4326.
        for code in [-1, 1 << 31, (1 << 32) + 4326] {
            assert!(authority_code(code).is_err(), "{code}");
            assert!(projjson(code).is_err(), "{code}");
        }
        Ok(())
    }

    #[test]
    fn ogc_crs84_is_mapped_to_4326() -> Result<()> {
        let wkt2 = |code: &str| {
            Crs::from_wkt2_2019(format!(
                r#"GEOGCRS["WGS 84 (CRS84)",
                    DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],
                    CS[ellipsoidal,2],
                    AXIS["geodetic longitude (Lon)",east],
                    AXIS["geodetic latitude (Lat)",north],
                    ANGLEUNIT["degree",0.0174532925199433],
                    ID["OGC","{code}"]]"#
            ))
        };
        let projjson = |code: &str| {
            Crs::from_projjson(serde_json::json!({
                "type": "GeographicCRS",
                "name": "WGS 84 (CRS84)",
                "id": { "authority": "OGC", "code": code }
            }))
        };
        let authority_code = |code: &str| Crs::from_authority_code(format!("OGC:{code}"));

        for crs in [projjson("CRS84"), wkt2("CRS84"), authority_code("CRS84")] {
            assert_eq!(srs_id_from_crs(&crs)?, 4326, "{crs:?}");
        }

        // Other CRSs of OGC, such as NAD27, are still not supported.
        for crs in [projjson("CRS27"), wkt2("CRS27"), authority_code("CRS27")] {
            assert!(
                matches!(srs_id_from_crs(&crs), Err(GpkgError::GeoArrow(_))),
                "{crs:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn write_and_read_back() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;

        let geom_array = make_wkb_array(&[(1.0, 2.0), (3.0, 4.0)]);
        let name_array = Arc::new(StringArray::from(vec!["alpha", "beta"]));
        let value_array = Arc::new(Int64Array::from(vec![10, 20]));

        let schema = Arc::new(Schema::new(vec![
            Arc::new(wkb_field_4326()),
            Arc::new(Field::new("name", arrow_schema::DataType::Utf8, true)),
            Arc::new(Field::new("value", arrow_schema::DataType::Int64, true)),
        ]));

        let batch = RecordBatch::try_new(schema, vec![geom_array, name_array, value_array])
            .expect("valid batch");

        let mut writer = ArrowGpkgWriter::new(&gpkg, "test_points")?;
        writer.write(&batch)?;

        // Read back via the existing ArrowGpkgReader
        let mut reader = ArrowGpkgReader::new(&gpkg, "test_points", 100)?;
        let read_batch = reader.next().unwrap()?;

        assert_eq!(read_batch.num_rows(), 2);
        assert_eq!(read_batch.num_columns(), 3); // name, value, geom

        let names = read_batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alpha");
        assert_eq!(names.value(1), "beta");

        let values = read_batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), 10);
        assert_eq!(values.value(1), 20);

        Ok(())
    }

    #[test]
    fn write_points_declares_geometry_type_as_geometry() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;

        let schema = Arc::new(Schema::new(vec![Arc::new(wkb_field_4326())]));
        let batch = RecordBatch::try_new(schema, vec![make_wkb_array(&[(1.0, 2.0), (3.0, 4.0)])])
            .expect("valid batch");

        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        writer.write(&batch)?;

        // The spec requires these two to be the same.
        let geometry_type_name: String = gpkg.conn.query_row(
            "SELECT geometry_type_name FROM gpkg_geometry_columns WHERE table_name = 'points'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(geometry_type_name, "GEOMETRY");
        let column_type: String = gpkg.conn.query_row(
            "SELECT type FROM pragma_table_info('points') WHERE name = 'geom'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(column_type, "GEOMETRY");

        assert_eq!(gpkg.get_layer("points")?.features()?.len(), 2);

        let mut reader = ArrowGpkgReader::new(&gpkg, "points", 100)?;
        assert_eq!(reader.next().unwrap()?.num_rows(), 2);

        Ok(())
    }

    #[test]
    fn write_multiple_batches() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;

        let schema = Arc::new(Schema::new(vec![
            Arc::new(wkb_field_4326()),
            Arc::new(Field::new("rank", arrow_schema::DataType::Int64, true)),
        ]));

        let mut writer = ArrowGpkgWriter::new(&gpkg, "multi_batch")?;

        for i in 0..3 {
            let x = i as f64;
            let geom_array = make_wkb_array(&[(x, x + 1.0)]);
            let rank_array = Arc::new(Int64Array::from(vec![i as i64]));
            let batch = RecordBatch::try_new(schema.clone(), vec![geom_array, rank_array])
                .expect("valid batch");
            writer.write(&batch)?;
        }

        let layer = gpkg.get_layer("multi_batch")?;
        let features = layer.features()?;
        assert_eq!(features.len(), 3);

        Ok(())
    }

    #[test]
    fn write_rejects_batch_with_different_columns() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let text = |name: &str| Field::new(name, arrow_schema::DataType::Utf8, true);
        let int = |name: &str| Field::new(name, arrow_schema::DataType::Int64, true);
        // The value of a text column is its name.
        let make_batch = |fields: Vec<Field>| {
            let columns = fields
                .iter()
                .map(|field| match field.data_type() {
                    arrow_schema::DataType::Utf8 => {
                        Arc::new(StringArray::from(vec![field.name().as_str()])) as _
                    }
                    arrow_schema::DataType::Int64 => Arc::new(Int64Array::from(vec![1])) as _,
                    _ => make_wkb_array(&[(1.0, 2.0)]),
                })
                .collect();
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("valid batch")
        };

        let mut writer = ArrowGpkgWriter::new(&gpkg, "layer")?;
        writer.write(&make_batch(vec![wkb_field_4326(), text("a"), text("b")]))?;

        for (case, fields) in [
            ("fewer columns", vec![wkb_field_4326(), text("a")]),
            (
                "more columns",
                vec![wkb_field_4326(), text("a"), text("b"), text("c")],
            ),
            ("order", vec![wkb_field_4326(), text("b"), text("a")]),
            ("name", vec![wkb_field_4326(), text("a"), text("c")]),
            ("type", vec![wkb_field_4326(), text("a"), int("b")]),
            (
                "CRS",
                vec![
                    super::super::wkb_geometry_field("geom", 3857),
                    text("a"),
                    text("b"),
                ],
            ),
        ] {
            let err = writer.write(&make_batch(fields)).expect_err(case);
            assert!(
                matches!(err, GpkgError::ArrowSchemaMismatch { .. }),
                "{case}: {err:?}"
            );
        }
        assert_eq!(gpkg.get_layer("layer")?.features()?.len(), 1);

        // The writer can still be used, and nullability and metadata don't matter.
        let a = text("a").with_nullable(false);
        let b = text("b").with_metadata(std::collections::HashMap::from([(
            "key".to_string(),
            "value".to_string(),
        )]));
        writer.write(&make_batch(vec![wkb_field_4326(), a, b]))?;

        let features = gpkg.get_layer("layer")?.features()?;
        assert_eq!(features.len(), 2);
        for feature in features {
            assert_eq!(feature.property("a"), Some("a".into()));
            assert_eq!(feature.property("b"), Some("b".into()));
        }
        Ok(())
    }

    /// A batch of a text column `props` and a geometry column `geom`, one row each.
    fn make_props_geom_batch(props: Field, geom: Field) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![props, geom])),
            vec![
                Arc::new(StringArray::from(vec!["{}"])),
                make_wkb_array(&[(1.0, 2.0)]),
            ],
        )
        .expect("valid batch")
    }

    fn with_extension(field: Field, name: &str) -> Field {
        let mut metadata = field.metadata().clone();
        metadata.insert(EXTENSION_TYPE_NAME_KEY.to_string(), name.to_string());
        field.with_metadata(metadata)
    }

    fn wkb_field_with_crs(crs: Crs) -> Field {
        let metadata = Arc::new(geoarrow_schema::Metadata::new(crs, None));
        super::super::wkb_field("geom", &geoarrow_schema::WkbType::new(metadata))
    }

    #[test]
    fn write_rejects_batch_with_different_geometry_field() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let props = || Field::new("props", arrow_schema::DataType::Utf8, true);
        let mut writer = ArrowGpkgWriter::new(&gpkg, "layer")?;
        writer.write(&make_props_geom_batch(props(), wkb_field_4326()))?;

        for (case, geom) in [
            (
                "not EPSG",
                wkb_field_with_crs(Crs::from_authority_code("ESRI:54009".to_string())),
            ),
            ("no CRS", wkb_field_with_crs(Crs::default())),
            (
                "no extension metadata",
                Field::new("geom", arrow_schema::DataType::Binary, true),
            ),
            (
                "other extension type",
                with_extension(wkb_field_4326(), "arrow.opaque"),
            ),
        ] {
            // The schema is enough to reject it.
            let batch = RecordBatch::new_empty(Arc::new(Schema::new(vec![props(), geom])));
            let err = writer.write(&batch).expect_err(case);
            assert!(
                matches!(err, GpkgError::ArrowSchemaMismatch { .. }),
                "{case}: {err:?}"
            );
        }

        // The same CRS in another representation is fine.
        for crs in [
            Crs::from_srid("4326".to_string()),
            Crs::from_authority_code("OGC:CRS84".to_string()),
        ] {
            writer.write(&make_props_geom_batch(props(), wkb_field_with_crs(crs)))?;
        }
        assert_eq!(gpkg.get_layer("layer")?.features()?.len(), 3);
        Ok(())
    }

    #[test]
    fn write_accepts_extension_type_added_to_property_column() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let props = Field::new("props", arrow_schema::DataType::Utf8, true);
        let json = with_extension(props.clone(), "arrow.json");

        let mut writer = ArrowGpkgWriter::new(&gpkg, "layer")?;
        writer.write(&make_props_geom_batch(props, wkb_field_4326()))?;
        writer.write(&make_props_geom_batch(json, wkb_field_4326()))?;

        let features = gpkg.get_layer("layer")?.features()?;
        assert_eq!(features.len(), 2);
        assert_eq!(features[1].property("props"), Some("{}".into()));
        assert!(features[1].geometry().is_ok());
        Ok(())
    }

    #[test]
    fn write_ignores_other_extension_types_before_geometry_column() -> Result<()> {
        let text = || Field::new("props", arrow_schema::DataType::Utf8, true);
        for extension in ["arrow.json", "geoarrow.wkt"] {
            let gpkg = Gpkg::open_in_memory()?;
            let batch = make_props_geom_batch(with_extension(text(), extension), wkb_field_4326());
            ArrowGpkgWriter::new(&gpkg, "layer")?.write(&batch)?;

            let layer = gpkg.get_layer("layer")?;
            assert_eq!(layer.geometry_column, "geom");
            assert_eq!(layer.srs_id, 4326);
            let features = layer.features()?;
            assert_eq!(features.len(), 1);
            assert_eq!(features[0].property("props"), Some("{}".into()));
            assert!(features[0].geometry().is_ok());
        }
        Ok(())
    }

    /// Convert a batch of a WKB column, made by `make_batch()`, to another GeoArrow type.
    fn to_native_batch(batch: &RecordBatch, geo_type: &GeoArrowType) -> RecordBatch {
        let wkb = WkbArray::try_from((batch.column(0).as_ref(), batch.schema_ref().field(0)))
            .expect("WKB column");
        let array = from_wkb(&wkb, geo_type.clone()).expect("convertible to the native type");
        let schema = Schema::new(vec![geo_type.to_field("geom", true)]);
        RecordBatch::try_new(Arc::new(schema), vec![array.to_array_ref()]).expect("valid batch")
    }

    fn metadata_4326() -> Arc<geoarrow_schema::Metadata> {
        let crs = Crs::from_authority_code("EPSG:4326".to_string());
        Arc::new(geoarrow_schema::Metadata::new(crs, None))
    }

    /// Write the batch into a new layer, and return the stored geometries, and the `z` and `m`
    /// flags and the `srs_id` of the layer.
    #[allow(clippy::type_complexity)]
    fn write_and_get_blobs(batch: &RecordBatch) -> Result<(Vec<Option<Vec<u8>>>, (i8, i8), i32)> {
        let gpkg = Gpkg::open_in_memory()?;
        ArrowGpkgWriter::new(&gpkg, "layer")?.write(batch)?;
        let layer = gpkg.get_layer("layer")?;
        let blobs = gpkg
            .conn
            .prepare("SELECT geom FROM layer ORDER BY fid")?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok((blobs, layer.geometry_dimension.to_zm(), layer.srs_id))
    }

    #[test]
    fn write_stores_native_types_like_wkb() -> Result<()> {
        use geoarrow_schema::Dimension::{XY, XYM, XYZ, XYZM};

        // `#` is the dimension, and `a` to `d` are coordinates.
        const POINT: &str = "POINT # (a)";
        const LINE_STRING: &str = "LINESTRING # (a, b, c)";
        const POLYGON: &str = "POLYGON # ((a, b, c, a), (b, c, d, b))";
        const MULTI_POINT: &str = "MULTIPOINT # ((a), (b))";
        const MULTI_LINE_STRING: &str = "MULTILINESTRING # ((a, b), (c, d, a))";
        const MULTI_POLYGON: &str = "MULTIPOLYGON # (((a, b, c, a)), ((b, c, d, b)))";
        const COLLECTION: &str = "GEOMETRYCOLLECTION # (POINT # (a), LINESTRING # (b, c))";

        for (dimension, tag, zm) in [
            (XY, "", (0, 0)),
            (XYZ, "Z", (2, 0)),
            (XYM, "M", (0, 2)),
            (XYZM, "ZM", (2, 2)),
        ] {
            let m = metadata_4326;
            for (geo_type, wkts) in [
                (
                    GeoArrowType::Point(PointType::new(dimension, m())),
                    vec![POINT, "POINT # EMPTY"],
                ),
                (
                    GeoArrowType::LineString(LineStringType::new(dimension, m())),
                    vec![LINE_STRING, "LINESTRING # EMPTY"],
                ),
                (
                    GeoArrowType::Polygon(PolygonType::new(dimension, m())),
                    vec![POLYGON, "POLYGON # EMPTY"],
                ),
                (
                    GeoArrowType::MultiPoint(MultiPointType::new(dimension, m())),
                    vec![MULTI_POINT, "MULTIPOINT # EMPTY"],
                ),
                (
                    GeoArrowType::MultiLineString(MultiLineStringType::new(dimension, m())),
                    vec![MULTI_LINE_STRING, "MULTILINESTRING # EMPTY"],
                ),
                (
                    GeoArrowType::MultiPolygon(MultiPolygonType::new(dimension, m())),
                    vec![MULTI_POLYGON, "MULTIPOLYGON # EMPTY"],
                ),
                (
                    GeoArrowType::GeometryCollection(GeometryCollectionType::new(dimension, m())),
                    vec![COLLECTION, "GEOMETRYCOLLECTION # EMPTY"],
                ),
                (
                    GeoArrowType::Geometry(GeometryType::new(m())),
                    vec![
                        POINT,
                        LINE_STRING,
                        POLYGON,
                        MULTI_POINT,
                        MULTI_LINE_STRING,
                        MULTI_POLYGON,
                        COLLECTION,
                    ],
                ),
            ] {
                let wkts: Vec<String> = wkts
                    .iter()
                    .map(|wkt| {
                        let mut wkt = wkt.to_string();
                        for (name, coord) in [
                            ("a", [1, 2, 3, 4]),
                            ("b", [5, 2, 7, 8]),
                            ("c", [5, 6, 11, 12]),
                            ("d", [1, 6, 15, 16]),
                        ] {
                            let coord = coord[..dimension.size()].iter().map(i32::to_string);
                            wkt = wkt.replace(name, &coord.collect::<Vec<_>>().join(" "));
                        }
                        wkt.replace('#', tag)
                    })
                    .collect();
                let wkts: Vec<&str> = wkts.iter().map(String::as_str).collect();
                let wkb_batch = make_batch(&wkts, &[None]);
                let expected = write_and_get_blobs(&wkb_batch)?;
                assert_eq!(expected.0.last(), Some(&None));
                assert_eq!((expected.1, expected.2), (zm, 4326));

                for coord_type in [CoordType::Separated, CoordType::Interleaved] {
                    let geo_type = geo_type.clone().with_coord_type(coord_type);
                    let batch = to_native_batch(&wkb_batch, &geo_type);
                    assert_eq!(write_and_get_blobs(&batch)?, expected, "{geo_type:?}");

                    let sliced = write_and_get_blobs(&batch.slice(1, batch.num_rows() - 1))?;
                    assert_eq!(sliced.0, expected.0[1..], "{geo_type:?}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn write_prefers_wkb_and_then_native_types() -> Result<()> {
        let wkb_batch = make_wkt_batch(&["POINT (1 2)"]);
        let point_type = PointType::new(geoarrow_schema::Dimension::XY, metadata_4326());
        let native_batch = to_native_batch(&wkb_batch, &GeoArrowType::Point(point_type));
        let native = || {
            let schema = native_batch.schema();
            (
                schema.field(0).clone().with_name("native"),
                native_batch.column(0).clone(),
            )
        };
        let wkt: (Field, arrow_array::ArrayRef) = (
            with_extension(
                Field::new("wkt", arrow_schema::DataType::Utf8, true),
                "geoarrow.wkt",
            ),
            Arc::new(StringArray::from(vec!["POINT (3 4)"])),
        );
        let make_batch = |columns: Vec<(Field, arrow_array::ArrayRef)>| {
            let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
            RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("valid batch")
        };

        // `geoarrow.wkt` is stored as text.
        let gpkg = Gpkg::open_in_memory()?;
        ArrowGpkgWriter::new(&gpkg, "layer")?.write(&make_batch(vec![wkt, native()]))?;
        let layer = gpkg.get_layer("layer")?;
        assert_eq!(layer.geometry_column, "native");
        assert_eq!(
            layer.features()?[0].property("wkt"),
            Some("POINT (3 4)".into())
        );

        // A native column cannot be stored as a property.
        let wkb = (wkb_field_4326(), wkb_batch.column(0).clone());
        let err = ArrowGpkgWriter::new(&gpkg, "two")?
            .write(&make_batch(vec![native(), wkb]))
            .expect_err("two geometry columns");
        assert!(matches!(err, GpkgError::GeoArrow(_)), "{err:?}");
        Ok(())
    }

    #[test]
    fn write_accepts_other_geometry_encodings_in_following_batches() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let wkb_batch = make_wkt_batch(&["POINT (1 2)"]);
        let xy = geoarrow_schema::Dimension::XY;
        let point = GeoArrowType::Point(PointType::new(xy, metadata_4326()));
        let geometry = GeoArrowType::Geometry(GeometryType::new(metadata_4326()));

        for (i, first) in [&wkb_batch, &to_native_batch(&wkb_batch, &point)]
            .into_iter()
            .enumerate()
        {
            let layer_name = format!("layer{i}");
            let mut writer = ArrowGpkgWriter::new(&gpkg, &layer_name)?;
            writer.write(first)?;
            writer.write(&wkb_batch)?;
            writer.write(&to_native_batch(&wkb_batch, &point))?;
            writer.write(&to_native_batch(&wkb_batch, &geometry))?;

            // The CRS is still checked.
            let no_crs = GeoArrowType::Point(PointType::new(xy, Default::default()));
            let err = writer
                .write(&to_native_batch(&wkb_batch, &no_crs))
                .expect_err("different CRS");
            assert!(
                matches!(err, GpkgError::ArrowSchemaMismatch { .. }),
                "{err:?}"
            );

            let features = gpkg.get_layer(&layer_name)?.features()?;
            assert_eq!(features.len(), 4);
            for feature in &features {
                assert_eq!(feature.geometry()?.buf(), features[0].geometry()?.buf());
            }
        }
        Ok(())
    }

    #[test]
    fn write_rejects_unsupported_geometry_encodings() -> Result<()> {
        use arrow_schema::DataType;

        let rect = BoxType::new(geoarrow_schema::Dimension::XY, Default::default());
        let binary = Field::new("geom", DataType::Binary, true);
        for (field, expected) in [
            (
                GeoArrowType::Rect(rect).to_field("geom", true),
                "got geoarrow.box stored as Struct",
            ),
            (
                with_extension(Field::new("geom", DataType::Utf8, true), "geoarrow.wkt"),
                "got geoarrow.wkt stored as Utf8",
            ),
            (
                wkb_field_4326().with_data_type(DataType::Utf8),
                "Expected binary type",
            ),
            (with_extension(binary.clone(), "geoarrow.point"), "Binary"),
            (
                with_extension(binary.clone(), "arrow.opaque"),
                "No geometry column found",
            ),
            (binary, "No geometry column found"),
        ] {
            // Without rows, only the schema can tell that the encoding is not supported.
            let batch = RecordBatch::new_empty(Arc::new(Schema::new(vec![field])));
            let gpkg = Gpkg::open_in_memory()?;
            let err = ArrowGpkgWriter::new(&gpkg, "layer")?
                .write(&batch)
                .expect_err(expected);
            assert!(
                matches!(&err, GpkgError::GeoArrow(message) if message.contains(expected)),
                "{expected}: {err:?}"
            );
            assert!(gpkg.list_layers()?.is_empty(), "{expected}");
        }
        Ok(())
    }

    #[test]
    fn write_accepts_other_arrow_types_of_the_same_column_type() -> Result<()> {
        use arrow_array::{
            ArrayRef, BinaryViewArray, Int32Array, LargeBinaryArray, LargeStringArray,
            StringViewArray,
        };

        let gpkg = Gpkg::open_in_memory()?;
        let make_batch = |geom: ArrayRef, name: ArrayRef, value: ArrayRef| {
            let schema = Schema::new(vec![
                wkb_field_4326().with_data_type(geom.data_type().clone()),
                Field::new("name", name.data_type().clone(), true),
                Field::new("value", value.data_type().clone(), true),
            ]);
            RecordBatch::try_new(Arc::new(schema), vec![geom, name, value]).expect("valid batch")
        };
        let mut wkb = Vec::new();
        let point = geo_types::Point::new(1.0, 2.0);
        wkb::writer::write_geometry(&mut wkb, &point, &Default::default()).unwrap();

        let mut writer = ArrowGpkgWriter::new(&gpkg, "layer")?;
        writer.write(&make_batch(
            make_wkb_array(&[(1.0, 2.0)]),
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(Int64Array::from(vec![10])),
        ))?;
        writer.write(&make_batch(
            Arc::new(LargeBinaryArray::from(vec![wkb.as_slice()])),
            Arc::new(LargeStringArray::from(vec!["a"])),
            Arc::new(Int32Array::from(vec![10])),
        ))?;
        writer.write(&make_batch(
            Arc::new(BinaryViewArray::from(vec![wkb.as_slice()])),
            Arc::new(StringViewArray::from(vec!["a"])),
            Arc::new(Int32Array::from(vec![10])),
        ))?;

        let features = gpkg.get_layer("layer")?.features()?;
        assert_eq!(features.len(), 3);
        for feature in features {
            assert_eq!(feature.geometry()?.buf(), wkb);
            assert_eq!(feature.property("name"), Some("a".into()));
            assert_eq!(feature.property("value"), Some(10_i64.into()));
        }
        Ok(())
    }

    #[test]
    fn write_with_float_column() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;

        let geom_array = make_wkb_array(&[(1.0, 2.0)]);
        let score_array = Arc::new(Float64Array::from(vec![1.25]));

        let schema = Arc::new(Schema::new(vec![
            Arc::new(wkb_field_4326()),
            Arc::new(Field::new("score", arrow_schema::DataType::Float64, true)),
        ]));

        let batch =
            RecordBatch::try_new(schema, vec![geom_array, score_array]).expect("valid batch");

        let mut writer = ArrowGpkgWriter::new(&gpkg, "float_layer")?;
        writer.write(&batch)?;

        let layer = gpkg.get_layer("float_layer")?;
        let features = layer.features()?;
        assert_eq!(features.len(), 1);
        let score: f64 = features[0].property("score").unwrap().try_into()?;
        assert!((score - 1.25).abs() < f64::EPSILON);

        Ok(())
    }

    fn make_wkt_batch(wkts: &[&str]) -> RecordBatch {
        make_batch(wkts, &[])
    }

    /// A batch whose last geometry is a curve, which the writer rejects.
    fn make_failing_batch(wkts: &[&str]) -> RecordBatch {
        let multi_curve = raw_wkb(11, &[&0u32.to_le_bytes()]);
        make_batch(wkts, &[Some(&multi_curve)])
    }

    /// `others` are appended to the geometries, as WKB or null.
    fn make_batch(wkts: &[&str], others: &[Option<&[u8]>]) -> RecordBatch {
        let mut builder = super::super::wkb_geometry_builder(4326, wkts.len() + others.len());
        for wkt in wkts {
            let geometry = Wkt::<f64>::from_str(wkt).expect("valid WKT");
            let mut wkb_bytes = Vec::new();
            wkb::writer::write_geometry(&mut wkb_bytes, &geometry, &Default::default()).unwrap();
            builder.push_wkb(Some(&wkb_bytes)).unwrap();
        }
        for wkb in others {
            builder.push_wkb(*wkb).unwrap();
        }
        let schema = Arc::new(Schema::new(vec![Arc::new(wkb_field_4326())]));
        RecordBatch::try_new(schema, vec![builder.finish().into_array_ref()]).expect("valid batch")
    }

    /// Check the `z` and `m` flags of the layer, and that each row keeps its own
    /// dimension when read via `Gpkg::get_layer()` and `ArrowGpkgReader`.
    fn assert_layer_dimensions(
        gpkg: &Gpkg,
        layer_name: &str,
        expected_zm: (i8, i8),
        expected_dimensions: &[Dimension],
    ) -> Result<()> {
        let layer = gpkg.get_layer(layer_name)?;
        assert_eq!(layer.geometry_dimension.to_zm(), expected_zm);

        let dimensions = layer
            .features()?
            .iter()
            .map(|feature| Ok(feature.geometry()?.dimension()))
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(dimensions, expected_dimensions);

        let mut arrow_dimensions = Vec::new();
        for batch in ArrowGpkgReader::new(gpkg, layer_name, 100)? {
            let batch = batch?;
            let geom_array = batch.column(batch.num_columns() - 1);
            for row_idx in 0..batch.num_rows() {
                let wkb_bytes = super::extract_wkb_bytes(geom_array, row_idx)?;
                arrow_dimensions.push(Wkb::try_new(wkb_bytes)?.dimension());
            }
        }
        assert_eq!(arrow_dimensions, expected_dimensions);

        Ok(())
    }

    #[test]
    fn write_xy_keeps_z_and_m_prohibited() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "xy")?;
        writer.write(&make_wkt_batch(&["POINT (1 2)", "POINT (3 4)"]))?;

        assert_layer_dimensions(&gpkg, "xy", (0, 0), &[Dimension::Xy, Dimension::Xy])
    }

    #[test]
    fn write_xyz_makes_z_optional() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "xyz")?;
        writer.write(&make_wkt_batch(&["POINT Z (1 2 3)", "POINT Z (4 5 6)"]))?;

        assert_layer_dimensions(&gpkg, "xyz", (2, 0), &[Dimension::Xyz, Dimension::Xyz])
    }

    #[test]
    fn write_xym_makes_m_optional() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "xym")?;
        writer.write(&make_wkt_batch(&["POINT M (1 2 3)", "POINT M (4 5 6)"]))?;

        assert_layer_dimensions(&gpkg, "xym", (0, 2), &[Dimension::Xym, Dimension::Xym])
    }

    #[test]
    fn write_mixed_xy_and_xyz_in_one_batch_makes_z_optional() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "mixed")?;
        writer.write(&make_wkt_batch(&["POINT (1 2)", "POINT Z (3 4 5)"]))?;

        assert_layer_dimensions(&gpkg, "mixed", (2, 0), &[Dimension::Xy, Dimension::Xyz])
    }

    #[test]
    fn write_xyz_in_second_batch_makes_z_optional() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "batches")?;

        writer.write(&make_wkt_batch(&["POINT (1 2)"]))?;
        assert_layer_dimensions(&gpkg, "batches", (0, 0), &[Dimension::Xy])?;

        writer.write(&make_wkt_batch(&["POINT Z (3 4 5)"]))?;
        assert_layer_dimensions(&gpkg, "batches", (2, 0), &[Dimension::Xy, Dimension::Xyz])
    }

    #[test]
    fn null_and_empty_geometries_roundtrip() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let batch = make_batch(&["POINT (1 2)", "LINESTRING EMPTY", "POINT EMPTY"], &[None]);
        ArrowGpkgWriter::new(&gpkg, "original")?.write(&batch)?;

        let mut writer = ArrowGpkgWriter::new(&gpkg, "copy")?;
        for batch in crate::ArrowGpkgReader::new(&gpkg, "original", 10)? {
            writer.write(&batch?)?;
        }

        for layer_name in ["original", "copy"] {
            // The flags are in the 4th byte: little endian, and the empty geometry.
            let flags: Vec<Option<Vec<u8>>> = gpkg
                .conn
                .prepare(&format!(
                    "SELECT substr(geom, 4, 1) FROM {layer_name} ORDER BY fid"
                ))?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(
                flags,
                [Some(vec![0x01]), Some(vec![0x11]), Some(vec![0x11]), None]
            );

            let indexed: Vec<i64> = gpkg
                .conn
                .prepare(&format!("SELECT id FROM rtree_{layer_name}_geom"))?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(indexed, [1]);
        }
        Ok(())
    }

    #[test]
    fn failed_first_batch_does_not_create_layer() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;

        let result = writer.write(&make_failing_batch(&["POINT (1 2)"]));
        assert!(matches!(result, Err(GpkgError::UnsupportedGeometryType(_))));
        assert!(gpkg.list_layers()?.is_empty());

        // The writer can still be used.
        writer.write(&make_wkt_batch(&["POINT (1 2)"]))?;
        assert_eq!(gpkg.get_layer("points")?.features()?.len(), 1);
        Ok(())
    }

    #[test]
    fn failed_batch_is_rolled_back() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        writer.write(&make_wkt_batch(&["POINT (1 2)"]))?;

        let result = writer.write(&make_failing_batch(&["POINT Z (1 2 3)"]));
        assert!(result.is_err());
        let layer = gpkg.get_layer("points")?;
        assert_eq!(layer.features()?.len(), 1);
        assert_eq!(layer.geometry_dimension, crate::DimensionSpec::xy());

        // Z must become optional although the failed batch already did it once.
        writer.write(&make_wkt_batch(&["POINT Z (1 2 3)"]))?;
        let layer = gpkg.get_layer("points")?;
        assert_eq!(layer.features()?.len(), 2);
        assert_eq!(layer.geometry_dimension.to_zm(), (2, 0));
        Ok(())
    }

    #[test]
    fn write_batches_in_bulk_write() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        writer.write(&make_wkt_batch(&["POINT (1 2)"]))?;

        let layer = gpkg.get_layer("points")?;
        layer.bulk_write(|| {
            writer.write(&make_wkt_batch(&["POINT (3 4)"]))?;
            // Only this batch is rolled back.
            let result = writer.write(&make_failing_batch(&["POINT Z (5 6 7)"]));
            assert!(matches!(result, Err(GpkgError::UnsupportedGeometryType(_))));
            writer.write(&make_wkt_batch(&["POINT (8 9)"]))
        })?;

        assert!(gpkg.conn.is_autocommit());
        assert_layer_dimensions(&gpkg, "points", (0, 0), &[Dimension::Xy; 3])?;
        let indexed: Vec<f64> = gpkg
            .conn
            .prepare("SELECT minx FROM rtree_points_geom ORDER BY id")?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        assert_eq!(indexed, [1.0, 3.0, 8.0]);
        Ok(())
    }

    #[test]
    fn writer_can_be_used_after_bulk_write_is_rolled_back() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        writer.write(&make_wkt_batch(&["POINT (1 2)"]))?;

        let result: Result<()> = gpkg.get_layer("points")?.bulk_write(|| {
            writer.write(&make_wkt_batch(&["POINT Z (3 4 5)"]))?;
            Err(GpkgError::ReadOnly)
        });
        assert!(result.is_err());
        assert_layer_dimensions(&gpkg, "points", (0, 0), &[Dimension::Xy])?;

        // Z must become optional although it already did once.
        writer.write(&make_wkt_batch(&["POINT Z (3 4 5)"]))?;
        assert_layer_dimensions(&gpkg, "points", (2, 0), &[Dimension::Xy, Dimension::Xyz])
    }

    /// Little endian WKB with the type code, and the body.
    fn raw_wkb(code: u32, body: &[&[u8]]) -> Vec<u8> {
        let mut buf = vec![1];
        buf.extend_from_slice(&code.to_le_bytes());
        buf.extend(body.concat());
        buf
    }

    fn coords(values: &[f64]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_le_bytes()).collect()
    }

    /// Write the WKB with `ArrowGpkgWriter`, and return the WKB that is stored.
    fn write_raw_wkb(wkb: &[u8]) -> Result<Vec<u8>> {
        let geoms = arrow_array::BinaryArray::from_vec(vec![wkb]);
        let schema = Arc::new(Schema::new(vec![Arc::new(wkb_field_4326())]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(geoms)]).expect("valid batch");

        let gpkg = Gpkg::open_in_memory()?;
        ArrowGpkgWriter::new(&gpkg, "layer")?.write(&batch)?;
        let features = gpkg.get_layer("layer")?.features()?;
        Ok(features[0].geometry()?.buf().to_vec())
    }

    #[test]
    fn write_converts_ewkb_to_iso_wkb() -> Result<()> {
        let one = &1u32.to_le_bytes();
        let srid = &4326u32.to_le_bytes();
        let xy = &coords(&[1.0, 2.0]);
        let xyz = &coords(&[1.0, 2.0, 3.0]);
        let point = &raw_wkb(1, &[xy]);
        let point_z = &raw_wkb(1001, &[xyz]);
        let ewkb_point = &raw_wkb(0x2000_0001, &[srid, xy]);
        let ewkb_point_z = &raw_wkb(0x8000_0001, &[xyz]);

        for (ewkb, expected) in [
            (ewkb_point.clone(), point.clone()),
            (raw_wkb(0xA000_0001, &[srid, xyz]), point_z.clone()),
            // MultiPoint: the SRID is only on the outermost geometry.
            (
                raw_wkb(0xA000_0004, &[srid, one, ewkb_point_z]),
                raw_wkb(1004, &[one, point_z]),
            ),
            // GeometryCollection, with the flags outside or inside
            (
                raw_wkb(0x2000_0007, &[srid, one, point]),
                raw_wkb(7, &[one, point]),
            ),
            (raw_wkb(7, &[one, ewkb_point]), raw_wkb(7, &[one, point])),
        ] {
            assert_eq!(write_raw_wkb(&ewkb)?, expected);
            // ISO WKB is stored as it is.
            assert_eq!(write_raw_wkb(&expected)?, expected);
        }
        Ok(())
    }

    #[test]
    fn write_keeps_big_endian_iso_wkb() -> Result<()> {
        let mut wkb = vec![0];
        wkb.extend_from_slice(&1u32.to_be_bytes());
        wkb.extend([1.0f64, 2.0].iter().flat_map(|v| v.to_be_bytes()));
        assert_eq!(write_raw_wkb(&wkb)?, wkb);
        Ok(())
    }

    #[test]
    fn write_rejects_unsupported_wkb_types() -> Result<()> {
        let one = &1u32.to_le_bytes();
        let ring_coords = coords(&[0.0, 0.0, 1.0, 0.0, 1.0, 1.0, 0.0, 0.0]);
        let ring = &raw_wkb(2, &[&4u32.to_le_bytes(), &ring_coords]);
        for curve in [
            raw_wkb(9, &[one, ring]),            // CompoundCurve
            raw_wkb(10, &[one, ring]),           // CurvePolygon
            raw_wkb(1010, &[one, ring]),         // CurvePolygon Z
            raw_wkb(0x8000_000A, &[one, ring]),  // CurvePolygon Z in EWKB
            raw_wkb(11, &[&0u32.to_le_bytes()]), // MultiCurve
        ] {
            for wkb in [raw_wkb(7, &[one, &curve]), curve] {
                // `Wkb` accepts it.
                Wkb::try_new(&wkb)?;
                let result = write_raw_wkb(&wkb);
                assert!(
                    matches!(result, Err(GpkgError::UnsupportedGeometryType(_))),
                    "{result:?}"
                );
            }
        }
        Ok(())
    }
}
