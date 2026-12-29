use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::extension::ExtensionType;
use arrow_schema::{Field, SchemaRef};
use geo_traits::{Dimensions, GeometryCollectionTrait, GeometryTrait, GeometryType};
use geoarrow_array::array::from_arrow_array;
use geoarrow_array::{GeoArrowArray, GeoArrowArrayAccessor, downcast_geoarrow_array};
use geoarrow_schema::{
    CrsType, GeoArrowType, GeometryCollectionType, LineStringType, Metadata, MultiLineStringType,
    MultiPointType, MultiPolygonType, PointType, PolygonType, WkbType,
};
use std::sync::Arc;
use wkb::reader::Wkb;

use super::{ColumnArray, check_same_columns, field_to_column_spec};
use crate::Gpkg;
use crate::bounds::Bounds;
use crate::error::{GpkgError, Result};
use crate::gpkg::GpkgLayer;
use crate::gpkg::{
    EWKB_FLAGS, EncodedGeometry, InsertedRows, geometry_to_gpkg_geometry, parse_wkb,
    wkb_to_gpkg_geometry, wkb_type_code,
};
use crate::ogc_sql::{SQL_SET_M_OPTIONAL, SQL_SET_Z_OPTIONAL};
use crate::types::{DimensionSpec, GeometryTypeSpec};

/// Writes Arrow `RecordBatch`es into a GeoPackage layer.
///
/// `ArrowGpkgWriter` creates a new GeoPackage layer from the Arrow schema of
/// the first batch and then inserts rows from each batch written via [`write`][Self::write].
/// To write many rows, use [`write_all`][Self::write_all], which is several times faster.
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
/// If the srs_id is not in `gpkg_spatial_ref_sys`, the writer registers it as an EPSG
/// code. Its WKT2 is stored in the `definition_12_063` column, which the writer adds
/// if needed (the `gpkg_crs_wkt` extension of GeoPackage). The `definition` column is
/// for WKT1, which this crate cannot generate, so it is set to `"undefined"`.
///
/// If [`epsg_utils`] does not know the code, [`write`][Self::write] returns
/// [`GpkgError::UnsupportedCrs`]. To use such an SRS, register it with
/// [`Gpkg::register_srs`] first.
///
/// The layer is created with Z and M prohibited. When the first geometry with Z
/// (or M) is written, Z (or M) of the layer becomes optional.
///
/// A null in the geometry column is written as a NULL geometry.
///
/// A column that the readers of this crate marked as the primary key is stored as the `fid` of the
/// new layer, if it is an integer, so a copy keeps the ids. An id that is already in the layer is an
/// error, and so is a null. Without such a column, SQLite assigns the ids. Any other column named
/// `fid` is an error, too ([`GpkgError::InvalidPrimaryKeyColumn`]), because it conflicts with the
/// primary key. To use one of your own as the primary key, set `rusqlite_gpkg:primary_key` to
/// `true` in the metadata of the field.
///
/// All batches must have the same columns as the first one: the same names and
/// GeoPackage column types in the same order, the same primary key, and the same CRS. Otherwise,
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
    layer: GpkgLayer,
    insert_sql: String,
    /// Column indices in the Arrow schema of the columns to insert after the geometry: the property
    /// columns, and the primary key, if any.
    col_indices: Vec<usize>,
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
    /// geometry column is identified by its GeoArrow extension type, and the
    /// primary key by its mark; all other columns become property columns.
    ///
    /// Each batch is written in a single transaction. If it fails, nothing of
    /// the batch is written, and if it is the first one, the layer is not
    /// created either.
    ///
    /// To write many batches, use [`write_all`][Self::write_all], which is
    /// faster. If they don't come from a single reader, write them in
    /// [`GpkgLayer::bulk_write`] once the first one has created the layer.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.with_state(batch.schema(), |writer, state| {
            writer.write_batch(state, batch)
        })
    }

    /// Write all the batches of a reader into the GeoPackage layer.
    ///
    /// This is several times faster than calling [`write`][Self::write] for
    /// each batch, because all the batches are written in a single transaction,
    /// and the spatial index is built once at the end. See
    /// [`GpkgLayer::bulk_write`] for the details, such as the memory use.
    ///
    /// If nothing has been written yet, the layer is created from the schema of
    /// the reader, even if the reader has no batches. Otherwise, the rows are
    /// added to the layer, and the index is rebuilt from all of its rows.
    ///
    /// If reading or writing a batch fails, nothing of any batch is written,
    /// and the layer is not created either.
    ///
    /// To copy a layer within a file, create the reader from the same [`Gpkg`]
    /// as the writer. A reader with a connection of its own can fail with
    /// "database is locked", because SQLite locks the file when the transaction
    /// outgrows its cache.
    ///
    /// The reader can be, for example, an [`ArrowGpkgReader`][crate::ArrowGpkgReader]
    /// or the reader of a Parquet file. For batches in memory, use
    /// [`RecordBatchIterator`][arrow_array::RecordBatchIterator]:
    ///
    /// ```no_run
    /// use arrow_array::{RecordBatch, RecordBatchIterator};
    /// use rusqlite_gpkg::{ArrowGpkgWriter, Gpkg};
    /// # fn example(batches: Vec<RecordBatch>) -> Result<(), Box<dyn std::error::Error>> {
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let schema = batches[0].schema();
    /// let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    /// ArrowGpkgWriter::new(&gpkg, "my_layer")?.write_all(reader)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn write_all(&mut self, reader: impl RecordBatchReader) -> Result<()> {
        self.with_state(reader.schema(), |writer, state| {
            state.layer.bulk_write(|| {
                for batch in reader {
                    let batch = batch?;
                    check_batch_schema(state, batch.schema_ref())?;
                    writer.write_batch(state, &batch)?;
                }
                Ok(())
            })
        })
    }

    /// Run `f` in a transaction. If this is the first write, the layer is
    /// created from `schema` in the same transaction. Otherwise, `schema` must
    /// match the first one.
    fn with_state(
        &mut self,
        schema: SchemaRef,
        f: impl FnOnce(&Self, &WriterState) -> Result<()>,
    ) -> Result<()> {
        if let Some(state) = &self.state {
            check_batch_schema(state, &schema)?;
            return self.gpkg.transaction(|| f(self, state));
        }
        let state = self.gpkg.transaction(|| {
            let state = self.initialize(schema)?;
            f(self, &state)?;
            Ok(state)
        })?;
        // Keep the state only after the layer creation is committed.
        self.state = Some(state);
        Ok(())
    }

    fn initialize(&self, schema: SchemaRef) -> Result<WriterState> {
        let (geom_index, geom_field_name, srs_id) =
            resolve_geometry_column(&schema, &self.layer_name)?;
        let primary_key_index = super::primary_key_index(&schema);
        let mut col_indices: Vec<usize> = (0..schema.fields().len())
            .filter(|&i| i != geom_index && Some(i) != primary_key_index)
            .collect();
        let mut columns = col_indices
            .iter()
            .map(|&i| field_to_column_spec(schema.field(i)))
            .collect::<Result<Vec<_>>>()?;

        // Register the SRS if it's not already present (e.g. non-4326 EPSG codes).
        self.ensure_srs_registered(srs_id)?;

        let layer = self.gpkg.create_layer(
            &self.layer_name,
            &geom_field_name,
            // GeoPackage stores WKB, which carries its own geometry type per row.
            GeometryTypeSpec::Any,
            DimensionSpec::xy(),
            srs_id,
            &columns,
        )?;

        // The new table already has a primary key, so only the insert statement needs it.
        if let Some(index) = primary_key_index {
            col_indices.push(index);
            columns.push(layer.primary_key().clone());
        }
        let insert_sql = GpkgLayer::build_insert_sql(&self.layer_name, &geom_field_name, &columns);

        Ok(WriterState {
            schema,
            geom_index,
            layer,
            insert_sql,
            col_indices,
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

        // 0 and -1 are the undefined SRSs, and a negative SRID is not an EPSG code.
        if srs_id <= 0 {
            return Err(GpkgError::MissingSpatialRefSysId { srs_id });
        }

        let wkt2 = epsg_utils::epsg_to_wkt2(srs_id).map_err(|_| {
            unsupported_crs(format!(
                "unknown EPSG code {srs_id}; register it with Gpkg::register_srs() to use it"
            ))
        })?;
        self.gpkg.register_epsg_srs(srs_id, wkt2)
    }

    /// Insert the rows. This must be called in a transaction, so that a failure
    /// never leaves a Z or M row in a layer that prohibits it.
    fn write_batch(&self, state: &WriterState, batch: &RecordBatch) -> Result<()> {
        super::check_primary_key_values(batch)?;

        let srs_id = state.layer.srs_id();
        let mut stmt = self.gpkg.conn.prepare_cached(&state.insert_sql)?;
        let columns: Vec<ColumnArray> = state
            .col_indices
            .iter()
            .map(|&i| ColumnArray::new(batch, i))
            .collect::<Result<_>>()?;
        let mut has_z = false;
        let mut has_m = false;
        let mut batch_bounds = None;
        let mut inserted_rows = state
            .layer
            .collects_inserted_rows()
            .then(InsertedRows::default);

        let geom_array = batch.column(state.geom_index);
        // Use the field of this batch, because its encoding can differ from the first one.
        let schema = batch.schema_ref();
        let geom_field = schema.field(state.geom_index);
        let geometry_column = if is_wkb_field(geom_field) {
            GeometryColumn::Wkb(ColumnArray::new(batch, state.geom_index)?)
        } else {
            GeometryColumn::Native(from_arrow_array(geom_array, geom_field)?)
        };

        for row_idx in 0..batch.num_rows() {
            // Geometry column first (matching the layer's insert SQL column order)
            let geometry = match &geometry_column {
                GeometryColumn::Wkb(column) => encode_wkb_geometry(column, row_idx, srs_id)?,
                GeometryColumn::Native(array) => {
                    encode_native_geometry(array.as_ref(), row_idx, srs_id)?
                }
            };
            let bounds = geometry.as_ref().and_then(|(geometry, _)| geometry.bounds);
            if let Some(bounds) = bounds {
                Bounds::extend_finite(&mut batch_bounds, bounds);
            }
            if let Some((_, dimensions)) = &geometry {
                has_z |= matches!(dimensions, Dimensions::Xyz | Dimensions::Xyzm);
                has_m |= matches!(dimensions, Dimensions::Xym | Dimensions::Xyzm);
            }
            stmt.raw_bind_parameter(1, geometry.map(|(geometry, _)| geometry.blob))?;

            for (i, column) in columns.iter().enumerate() {
                stmt.raw_bind_parameter(i + 2, column.value(row_idx)?)?;
            }

            let inserted = stmt.raw_execute()?;
            if inserted == 1
                && let Some(rows) = &mut inserted_rows
            {
                rows.add(self.gpkg.conn.last_insert_rowid(), bounds);
            }
        }

        for (has_value, sql) in [(has_z, SQL_SET_Z_OPTIONAL), (has_m, SQL_SET_M_OPTIONAL)] {
            if has_value {
                let changed = self.gpkg.conn.execute(sql, [&self.layer_name])?;
                if let Some(rows) = &mut inserted_rows {
                    rows.add_other_changes(changed);
                }
            }
        }

        if batch.num_rows() > 0 {
            state
                .layer
                .record_inserted_rows(inserted_rows, batch_bounds)?;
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
        Ok(srs_id) if srs_id == state.layer.srs_id() => return Ok(()),
        Ok(srs_id) => format!("got srs_id {srs_id}"),
        Err(err) => err.to_string(),
    };
    Err(GpkgError::ArrowSchemaMismatch {
        reason: format!(
            "expected geometry column '{}' with srs_id {}: {reason}",
            field.name(),
            state.layer.srs_id()
        ),
    })
}

const UNDEFINED_GEOGRAPHIC_SRS_ID: i32 = 0;
const WGS84_SRS_ID: i32 = 4326;

/// Check whether the extension type of a field is WKB, whatever the storage type is.
fn is_wkb_field(field: &Field) -> bool {
    field.extension_type_name() == Some(WkbType::NAME)
}

/// Check whether the writer supports the extension type of a field as the geometry: WKB, and the
/// native GeoArrow types except `geoarrow.box`, which the `wkb` crate cannot encode correctly.
fn is_supported_geometry_field(field: &Field) -> bool {
    matches!(
        field.extension_type_name(),
        Some(
            WkbType::NAME
                | PointType::NAME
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

/// Identify the geometry column from the extension types, and extract its EPSG srs_id.
fn resolve_geometry_column(schema: &SchemaRef, layer_name: &str) -> Result<(usize, String, i32)> {
    let position = |predicate: fn(&Field) -> bool| {
        schema
            .fields()
            .iter()
            .position(|field| predicate(field.as_ref()))
    };
    // WKB comes first, because a WKB column could be stored as a property column, too.
    let geom_index = position(is_wkb_field)
        .or_else(|| position(is_supported_geometry_field))
        // Look for other GeoArrow types only for the error message. A `geoarrow.wkt` column,
        // for example, can be stored as text if there is another geometry column.
        .or_else(|| {
            position(|field| {
                field
                    .extension_type_name()
                    .is_some_and(|name| name.starts_with("geoarrow."))
            })
        })
        .ok_or_else(|| GpkgError::MissingGeometryColumn {
            layer_name: layer_name.to_string(),
        })?;
    let field = schema.field(geom_index);
    Ok((geom_index, field.name().clone(), geometry_srs_id(field)?))
}

/// Get the srs_id from the extension metadata of a geometry field. This fails if the field is
/// in an encoding that the writer doesn't support.
fn geometry_srs_id(field: &Field) -> Result<i32> {
    let unsupported = || GpkgError::UnsupportedGeometryEncoding {
        column: field.name().clone(),
        encoding: format!(
            "{} stored as {}",
            field.extension_type_name().unwrap_or("no extension type"),
            field.data_type()
        ),
    };
    if !is_supported_geometry_field(field) {
        return Err(unsupported());
    }
    let metadata = Metadata::try_from(field)?;
    // The metadata is valid, so this fails only if the storage type is wrong.
    GeoArrowType::from_arrow_field(field).map_err(|_| unsupported())?;
    srs_id_from_crs(metadata.crs())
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

fn unsupported_crs(reason: impl Into<String>) -> GpkgError {
    GpkgError::UnsupportedCrs {
        reason: reason.into(),
    }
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
                .ok_or_else(|| unsupported_crs("PROJJSON has no 'id' field"))?;
            let authority = id.get("authority").and_then(|v| v.as_str()).unwrap_or("");
            if let Some(code) = id.get("code").and_then(|v| v.as_str())
                && is_ogc_crs84(authority, code)
            {
                return Ok(WGS84_SRS_ID);
            }
            if !authority.eq_ignore_ascii_case("EPSG") {
                return Err(unsupported_crs(format!(
                    "PROJJSON authority '{authority}' is neither EPSG nor OGC:CRS84"
                )));
            }
            id.get("code")
                .and_then(|v| v.as_u64())
                .and_then(|c| i32::try_from(c).ok())
                .ok_or_else(|| unsupported_crs("PROJJSON 'id' has no valid numeric 'code'"))
        }
        Some(CrsType::Wkt2_2019) => {
            let wkt_str = crs_value
                .as_str()
                .ok_or_else(|| unsupported_crs("WKT2 CRS value is not a string"))?;
            let parsed = epsg_utils::parse_wkt2(wkt_str)
                .map_err(|e| unsupported_crs(format!("failed to parse WKT2: {e}")))?;
            if is_wkt2_ogc_crs84(&parsed) {
                return Ok(WGS84_SRS_ID);
            }
            parsed
                .to_epsg()
                .ok_or_else(|| unsupported_crs("WKT2 CRS does not contain an EPSG identifier"))
        }
        Some(CrsType::AuthorityCode) => {
            let code_str = crs_value
                .as_str()
                .ok_or_else(|| unsupported_crs("authority:code CRS value is not a string"))?;
            let (authority, code) = code_str.split_once(':').ok_or_else(|| {
                unsupported_crs(format!("invalid authority:code format: '{code_str}'"))
            })?;
            if is_ogc_crs84(authority, code) {
                return Ok(WGS84_SRS_ID);
            }
            if !authority.eq_ignore_ascii_case("EPSG") {
                return Err(unsupported_crs(format!(
                    "'{code_str}' is neither EPSG nor OGC:CRS84"
                )));
            }
            code.parse::<i32>()
                .ok()
                .filter(|code| *code >= 0)
                .ok_or_else(|| unsupported_crs(format!("invalid EPSG code in '{code_str}'")))
        }
        Some(CrsType::Srid) | None => {
            let srid_str = crs_value
                .as_str()
                .ok_or_else(|| unsupported_crs("SRID CRS value is not a string"))?;
            srid_str
                .parse::<i32>()
                .map_err(|_| unsupported_crs(format!("cannot parse SRID '{srid_str}' as i32")))
        }
    }
}

/// The geometry column of a batch.
enum GeometryColumn<'a> {
    Wkb(ColumnArray<'a>),
    Native(Arc<dyn GeoArrowArray>),
}

/// Encode a value of a WKB column, or return `None` if it is null.
///
/// The column must be `Binary`, `LargeBinary`, or `BinaryView`, which [`geometry_srs_id`] checks.
fn encode_wkb_geometry(
    column: &ColumnArray<'_>,
    row_idx: usize,
    srs_id: i32,
) -> Result<Option<(EncodedGeometry, Dimensions)>> {
    let value = column.value(row_idx)?.as_blob_or_null();
    let Some(bytes) = value.expect("a WKB column must be binary") else {
        return Ok(None);
    };
    let wkb = parse_wkb(bytes)?;
    let dimensions = wkb.dim();
    let geometry = if contains_ewkb(&wkb) {
        // GeoPackage allows only ISO WKB, so encode the geometry again.
        geometry_to_gpkg_geometry(&wkb, srs_id)?
    } else {
        wkb_to_gpkg_geometry(wkb, srs_id)?
    };
    Ok(Some((geometry, dimensions)))
}

/// Encode a value of a column of a native GeoArrow type, or return `None` if it is null.
fn encode_native_geometry(
    array: &dyn GeoArrowArray,
    row_idx: usize,
    srs_id: i32,
) -> Result<Option<(EncodedGeometry, Dimensions)>> {
    fn encode<'a>(
        array: &'a impl GeoArrowArrayAccessor<'a>,
        row_idx: usize,
        srs_id: i32,
    ) -> Result<(EncodedGeometry, Dimensions)> {
        let geometry = array.value(row_idx)?;
        let encoded = geometry_to_gpkg_geometry(&geometry, srs_id)?;
        Ok((encoded, geometry.dim()))
    }

    // `is_null()` of the Arrow array doesn't work here: `geoarrow.geometry` is a union, whose
    // nulls are in its children.
    if array.is_null(row_idx) {
        return Ok(None);
    }
    downcast_geoarrow_array!(array, encode, row_idx, srs_id).map(Some)
}

/// Check whether a geometry is EWKB.
///
/// Writers of EWKB set the flags on the outermost geometry whenever they set
/// them on any member, so the members of Multi* geometries are not checked.
/// Those of a collection are, because each can have been encoded separately.
fn contains_ewkb(wkb: &Wkb<'_>) -> bool {
    if wkb_type_code(wkb.buf()).is_some_and(|code| code & EWKB_FLAGS != 0) {
        return true;
    }
    match wkb.as_type() {
        GeometryType::GeometryCollection(collection) => collection.geometries().any(contains_ewkb),
        _ => false,
    }
}

#[cfg(all(test, feature = "arrow"))]
mod tests {
    use super::{ArrowGpkgWriter, srs_id_from_crs};
    use crate::GpkgError;
    use crate::Result;
    use crate::arrow::reader::ArrowGpkgReader;
    use crate::gpkg::{Gpkg, raw_wkb};
    use crate::params;
    use geoarrow_schema::{
        BoxType, CoordType, Crs, GeoArrowType, GeometryCollectionType, GeometryType,
        LineStringType, MultiLineStringType, MultiPointType, MultiPolygonType, PointType,
        PolygonType,
    };

    use arrow_array::cast::AsArray;
    use arrow_array::{
        Float64Array, Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
        Time32SecondArray,
    };
    use arrow_schema::extension::EXTENSION_TYPE_NAME_KEY;
    use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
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
            for result in [authority_code(code), projjson(code)] {
                assert!(
                    matches!(result, Err(GpkgError::UnsupportedCrs { .. })),
                    "{code}: {result:?}"
                );
            }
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
                matches!(srs_id_from_crs(&crs), Err(GpkgError::UnsupportedCrs { .. })),
                "{crs:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn write_rejects_unsupported_property_type() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let time = Field::new("time", DataType::Time32(TimeUnit::Second), true);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![wkb_field_4326(), time])),
            vec![
                make_wkb_array(&[(1.0, 2.0)]),
                Arc::new(Time32SecondArray::from(vec![1])),
            ],
        )
        .expect("valid batch");

        let err = ArrowGpkgWriter::new(&gpkg, "layer")?
            .write(&batch)
            .expect_err("unsupported type");
        assert!(
            matches!(
                &err,
                GpkgError::UnsupportedArrowType { column, data_type: DataType::Time32(_) }
                    if column == "time"
            ),
            "{err:?}"
        );
        assert!(gpkg.list_layers()?.is_empty());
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
        assert_eq!(read_batch.num_columns(), 4); // fid, name, value, geom

        let names = read_batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alpha");
        assert_eq!(names.value(1), "beta");

        let values = read_batch
            .column(2)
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
            assert_eq!(layer.geometry_column(), "geom");
            assert_eq!(layer.srs_id(), 4326);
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
        super::super::epsg_wkb_type(4326).metadata().clone()
    }

    /// Write the batch into a new layer, check the `z` and `m` flags of the layer, and return the
    /// stored geometries.
    fn write_and_get_blobs(
        batch: &RecordBatch,
        expected_zm: (i8, i8),
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let gpkg = Gpkg::open_in_memory()?;
        ArrowGpkgWriter::new(&gpkg, "layer")?.write(batch)?;
        let layer = gpkg.get_layer("layer")?;
        assert_eq!(layer.geometry_dimension().to_zm(), expected_zm);
        assert_eq!(layer.srs_id(), 4326);
        Ok(gpkg
            .conn
            .prepare("SELECT geom FROM layer ORDER BY fid")?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    #[test]
    fn write_stores_native_types_like_wkb() -> Result<()> {
        use geoarrow_schema::Dimension::{XY, XYM, XYZ, XYZM};

        // `#` is the dimension, and `a` to `d` are coordinates.
        const WKTS: [&str; 7] = [
            "POINT # (a)",
            "LINESTRING # (a, b, c)",
            "POLYGON # ((a, b, c, a), (b, c, d, b))",
            "MULTIPOINT # ((a), (b))",
            "MULTILINESTRING # ((a, b), (c, d, a))",
            "MULTIPOLYGON # (((a, b, c, a)), ((b, c, d, b)))",
            "GEOMETRYCOLLECTION # (POINT # (a), LINESTRING # (b, c))",
        ];
        const COORDS: [(&str, [&str; 4]); 4] = [
            ("a", ["1", "2", "3", "4"]),
            ("b", ["5", "2", "7", "8"]),
            ("c", ["5", "6", "11", "12"]),
            ("d", ["1", "6", "15", "16"]),
        ];

        for (dimension, tag, zm) in [
            (XY, "", (0, 0)),
            (XYZ, "Z", (2, 0)),
            (XYM, "M", (0, 2)),
            (XYZM, "ZM", (2, 2)),
        ] {
            let fill = |template: &str| {
                let mut wkt = template.replace('#', tag);
                for (name, coord) in COORDS {
                    wkt = wkt.replace(name, &coord[..dimension.size()].join(" "));
                }
                wkt
            };
            let m = metadata_4326();
            // In the same order as `WKTS`
            let types = [
                GeoArrowType::Point(PointType::new(dimension, m.clone())),
                GeoArrowType::LineString(LineStringType::new(dimension, m.clone())),
                GeoArrowType::Polygon(PolygonType::new(dimension, m.clone())),
                GeoArrowType::MultiPoint(MultiPointType::new(dimension, m.clone())),
                GeoArrowType::MultiLineString(MultiLineStringType::new(dimension, m.clone())),
                GeoArrowType::MultiPolygon(MultiPolygonType::new(dimension, m.clone())),
                GeoArrowType::GeometryCollection(GeometryCollectionType::new(dimension, m.clone())),
            ];
            let mut cases: Vec<(GeoArrowType, Vec<String>)> = types
                .into_iter()
                .zip(WKTS)
                .map(|(geo_type, wkt)| {
                    let (name, _) = wkt.split_once(' ').expect("a type name");
                    (geo_type, vec![fill(wkt), format!("{name} {tag} EMPTY")])
                })
                .collect();
            cases.push((
                GeoArrowType::Geometry(GeometryType::new(m)),
                WKTS.map(fill).to_vec(),
            ));

            for (geo_type, wkts) in cases {
                let wkb_batch = make_batch(&wkts, &[None]);
                let expected = write_and_get_blobs(&wkb_batch, zm)?;
                assert_eq!(expected.last(), Some(&None));

                for coord_type in [CoordType::Separated, CoordType::Interleaved] {
                    let geo_type = geo_type.clone().with_coord_type(coord_type);
                    let batch = to_native_batch(&wkb_batch, &geo_type);
                    assert_eq!(write_and_get_blobs(&batch, zm)?, expected, "{geo_type:?}");

                    let sliced = batch.slice(1, batch.num_rows() - 1);
                    assert_eq!(
                        write_and_get_blobs(&sliced, zm)?,
                        expected[1..],
                        "{geo_type:?}"
                    );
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

        let wkb = (wkb_field_4326(), wkb_batch.column(0).clone());
        let native_field = native_batch.schema_ref().field(0).clone();
        let native = (
            native_field.with_name("native"),
            native_batch.column(0).clone(),
        );
        let text = Field::new("wkt", arrow_schema::DataType::Utf8, true);
        let wkt: (Field, arrow_array::ArrayRef) = (
            with_extension(text, "geoarrow.wkt"),
            Arc::new(StringArray::from(vec!["POINT (3 4)"])),
        );
        let batch_from_columns = |columns: [(Field, arrow_array::ArrayRef); 2]| {
            let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
            RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("valid batch")
        };

        // `geoarrow.wkt` is stored as text.
        let gpkg = Gpkg::open_in_memory()?;
        let batch = batch_from_columns([wkt, native.clone()]);
        ArrowGpkgWriter::new(&gpkg, "layer")?.write(&batch)?;
        let layer = gpkg.get_layer("layer")?;
        assert_eq!(layer.geometry_column(), "native");
        let features = layer.features()?;
        assert_eq!(features[0].property("wkt"), Some("POINT (3 4)".into()));

        // A native column cannot be stored as a property.
        let err = ArrowGpkgWriter::new(&gpkg, "two")?
            .write(&batch_from_columns([native, wkb]))
            .expect_err("two geometry columns");
        assert!(
            matches!(&err, GpkgError::UnsupportedArrowType { column, .. } if column == "native"),
            "{err:?}"
        );
        Ok(())
    }

    #[test]
    fn write_accepts_other_geometry_encodings_in_following_batches() -> Result<()> {
        let wkb = make_wkt_batch(&["POINT (1 2)"]);
        let point_with = |metadata| {
            let point_type = PointType::new(geoarrow_schema::Dimension::XY, metadata);
            to_native_batch(&wkb, &GeoArrowType::Point(point_type))
        };
        let point = point_with(metadata_4326());
        let point_without_crs = point_with(Default::default());
        let geometry_type = GeoArrowType::Geometry(GeometryType::new(metadata_4326()));
        let geometry = to_native_batch(&wkb, &geometry_type);

        for first in [&wkb, &point] {
            let gpkg = Gpkg::open_in_memory()?;
            let mut writer = ArrowGpkgWriter::new(&gpkg, "layer")?;
            for batch in [first, &wkb, &point, &geometry] {
                writer.write(batch)?;
            }

            // The CRS is still checked.
            let err = writer.write(&point_without_crs).expect_err("different CRS");
            assert!(
                matches!(err, GpkgError::ArrowSchemaMismatch { .. }),
                "{err:?}"
            );

            let features = gpkg.get_layer("layer")?.features()?;
            assert_eq!(features.len(), 4);
            for feature in &features {
                assert_eq!(feature.geometry()?.buf(), features[0].geometry()?.buf());
            }
        }
        Ok(())
    }

    #[test]
    fn write_rejects_unsupported_geometry_encodings() -> Result<()> {
        let rect = BoxType::new(geoarrow_schema::Dimension::XY, Default::default());
        let binary = Field::new("geom", DataType::Binary, true);
        for (field, expected) in [
            (
                GeoArrowType::Rect(rect).to_field("geom", true),
                Some("geoarrow.box stored as Struct"),
            ),
            (
                with_extension(Field::new("geom", DataType::Utf8, true), "geoarrow.wkt"),
                Some("geoarrow.wkt stored as Utf8"),
            ),
            (
                wkb_field_4326().with_data_type(DataType::Utf8),
                Some("geoarrow.wkb stored as Utf8"),
            ),
            (
                with_extension(binary.clone(), "geoarrow.point"),
                Some("geoarrow.point stored as Binary"),
            ),
            (with_extension(binary.clone(), "arrow.opaque"), None),
            (binary, None),
        ] {
            // Without rows, only the schema can tell that the encoding is not supported.
            let batch = RecordBatch::new_empty(Arc::new(Schema::new(vec![field])));
            let gpkg = Gpkg::open_in_memory()?;
            let err = ArrowGpkgWriter::new(&gpkg, "layer")?
                .write(&batch)
                .expect_err("unsupported geometry column");
            let matches = match (&err, expected) {
                (GpkgError::UnsupportedGeometryEncoding { column, encoding }, Some(expected)) => {
                    column == "geom" && encoding.starts_with(expected)
                }
                (GpkgError::MissingGeometryColumn { layer_name }, None) => layer_name == "layer",
                _ => false,
            };
            assert!(matches, "{expected:?}: {err:?}");
            assert!(gpkg.list_layers()?.is_empty(), "{expected:?}");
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
    fn make_batch(wkts: &[impl AsRef<str>], others: &[Option<&[u8]>]) -> RecordBatch {
        let mut builder = super::super::wkb_geometry_builder(4326, wkts.len() + others.len());
        for wkt in wkts {
            let geometry = Wkt::<f64>::from_str(wkt.as_ref()).expect("valid WKT");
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
        assert_eq!(layer.geometry_dimension().to_zm(), expected_zm);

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
                let wkb_bytes = geom_array.as_binary::<i32>().value(row_idx);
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

    fn make_epsg_batch(code: u32) -> RecordBatch {
        let field = super::super::wkb_geometry_field("geom", code);
        let schema = Arc::new(Schema::new(vec![field]));
        RecordBatch::try_new(schema, vec![make_wkb_array(&[(1.0, 2.0)])]).unwrap()
    }

    fn definitions(gpkg: &Gpkg, srs_id: i32) -> Result<(String, String)> {
        Ok(gpkg.conn.query_row(
            "SELECT definition, definition_12_063 FROM gpkg_spatial_ref_sys WHERE srs_id = ?1",
            [srs_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?)
    }

    fn count_crs_wkt_extension(gpkg: &Gpkg) -> Result<i64> {
        Ok(gpkg.conn.query_row(
            "SELECT count(*) FROM gpkg_extensions \
             WHERE table_name = 'gpkg_spatial_ref_sys' AND column_name = 'definition_12_063' \
             AND extension_name = 'gpkg_crs_wkt' AND scope = 'read-write'",
            [],
            |row| row.get(0),
        )?)
    }

    #[test]
    fn write_registers_epsg_code_with_wkt2() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        // An SRS that is already registered doesn't need the extension.
        ArrowGpkgWriter::new(&gpkg, "a")?.write(&make_epsg_batch(4326))?;
        assert_eq!(count_crs_wkt_extension(&gpkg)?, 0);

        ArrowGpkgWriter::new(&gpkg, "b")?.write(&make_epsg_batch(6678))?;
        ArrowGpkgWriter::new(&gpkg, "c")?.write(&make_epsg_batch(3857))?;
        assert_eq!(count_crs_wkt_extension(&gpkg)?, 1);

        // 4326 existed before the column was added, and keeps its WKT1.
        for (code, has_wkt1) in [(6678, false), (3857, false), (4326, true)] {
            let (definition, wkt2) = definitions(&gpkg, code)?;
            assert_eq!(definition != "undefined", has_wkt1);
            let crs = epsg_utils::parse_wkt2(&wkt2).expect("valid WKT2");
            assert_eq!(crs.to_epsg(), Some(code));
        }
        for srs_id in [0, -1] {
            assert_eq!(definitions(&gpkg, srs_id)?.1, "undefined");
        }

        // register_srs() still works with the additional column.
        gpkg.register_srs("custom", 100_000, "NONE", 100_000, "LOCAL_CS[]", "custom")?;
        Ok(())
    }

    #[test]
    fn write_registers_epsg_code_in_existing_definition_column() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        // The table of a file by another tool, whose column has no default value.
        gpkg.conn.execute_batch(
            "DROP TABLE gpkg_spatial_ref_sys;
             CREATE TABLE gpkg_spatial_ref_sys (
               srs_name TEXT NOT NULL,
               srs_id INTEGER NOT NULL PRIMARY KEY,
               organization TEXT NOT NULL,
               organization_coordsys_id INTEGER NOT NULL,
               definition TEXT NOT NULL,
               description TEXT,
               definition_12_063 TEXT NOT NULL
             );",
        )?;
        ArrowGpkgWriter::new(&gpkg, "a")?.write(&make_epsg_batch(6678))?;
        assert!(definitions(&gpkg, 6678)?.1.starts_with("PROJCRS["));
        Ok(())
    }

    #[test]
    fn write_rejects_unknown_epsg_code_unless_registered() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let batch = make_epsg_batch(999_999);
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        let result = writer.write(&batch);
        assert!(matches!(result, Err(GpkgError::UnsupportedCrs { .. })));
        assert!(gpkg.list_layers()?.is_empty());

        gpkg.register_srs("custom", 999_999, "EPSG", 999_999, "undefined", "custom")?;
        writer.write(&batch)?;
        assert_eq!(gpkg.get_layer("points")?.srs_id(), 999_999);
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
        assert_eq!(layer.geometry_dimension(), crate::DimensionSpec::xy());

        // Z must become optional although the failed batch already did it once.
        writer.write(&make_wkt_batch(&["POINT Z (1 2 3)"]))?;
        let layer = gpkg.get_layer("points")?;
        assert_eq!(layer.features()?.len(), 2);
        assert_eq!(layer.geometry_dimension().to_zm(), (2, 0));
        Ok(())
    }

    #[test]
    fn write_updates_extent_and_last_change() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        // The extent, and whether `last_change` is not the one set below.
        let contents = || -> Result<([Option<f64>; 4], bool)> {
            Ok(gpkg.conn.query_row(
                "SELECT min_x, min_y, max_x, max_y, last_change != 'old' FROM gpkg_contents",
                [],
                |r| Ok(([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?], r.get(4)?)),
            )?)
        };
        let reset = || {
            gpkg.conn
                .execute_batch("UPDATE gpkg_contents SET last_change = 'old'")
        };

        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        writer.write(&make_batch(&[] as &[&str], &[None]))?;
        assert_eq!(contents()?, ([None; 4], true));

        writer.write(&make_wkt_batch(&["POINT (1 2)", "LINESTRING (0 5, 3 4)"]))?;
        assert_eq!(contents()?.0, [0.0, 2.0, 3.0, 5.0].map(Some));

        reset()?;
        writer.write(&make_wkt_batch(&["POINT (8 -9)", "POINT (1 1)"]))?;
        assert_eq!(contents()?, ([0.0, -9.0, 8.0, 5.0].map(Some), true));

        // Neither an empty nor a failed batch changes anything.
        reset()?;
        writer.write(&make_wkt_batch(&[]))?;
        let result = writer.write(&make_failing_batch(&["POINT (99 99)"]));
        assert!(result.is_err());
        assert_eq!(contents()?, ([0.0, -9.0, 8.0, 5.0].map(Some), false));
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
        assert_eq!(indexed(&gpkg)?, [(1, 1.0), (2, 3.0), (3, 8.0)]);
        Ok(())
    }

    fn wkt_reader(batches: Vec<RecordBatch>) -> impl RecordBatchReader {
        RecordBatchIterator::new(batches.into_iter().map(Ok), make_wkt_batch(&[]).schema())
    }

    /// The ids and `minx` in the spatial index of the layer `points`, after checking the index.
    fn indexed(gpkg: &Gpkg) -> Result<Vec<(i64, f64)>> {
        let check: String =
            gpkg.conn
                .query_row("SELECT rtreecheck('rtree_points_geom')", [], |r| r.get(0))?;
        assert_eq!(check, "ok");
        Ok(gpkg
            .conn
            .prepare("SELECT id, minx FROM rtree_points_geom ORDER BY id")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?)
    }

    #[test]
    fn write_all_reads_the_table_for_the_index_only_if_needed() -> Result<()> {
        let table_reads = || crate::rtree::tests::TABLE_READS.get();

        // The change of the dimension of the layer is known not to matter.
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        let before = table_reads();
        writer.write_all(wkt_reader(vec![
            make_wkt_batch(&["POINT (1 2)", "POINT EMPTY"]),
            make_wkt_batch(&["POINT Z (5 6 7)"]),
            make_wkt_batch(&["POINT ZM (8 9 1 2)"]),
        ]))?;
        assert_eq!(table_reads() - before, 0);
        assert_eq!(indexed(&gpkg)?, [(1, 1.0), (3, 5.0), (4, 8.0)]);
        let layer = gpkg.get_layer("points")?;
        layer.rebuild_spatial_index()?;
        assert_eq!(indexed(&gpkg)?, [(1, 1.0), (3, 5.0), (4, 8.0)]);

        // The layer has rows now.
        let before = table_reads();
        writer.write_all(wkt_reader(vec![make_wkt_batch(&["POINT (3 4)"])]))?;
        assert_eq!(table_reads() - before, 1);
        assert_eq!(indexed(&gpkg)?, [(1, 1.0), (3, 5.0), (4, 8.0), (5, 3.0)]);

        // Mixed with `insert()`, and with a batch that is rolled back.
        for (fails, reads) in [(false, 0), (true, 1)] {
            layer.truncate()?;
            let before = table_reads();
            layer.bulk_write(|| {
                layer.insert(geo_types::Point::new(1.0, 1.0), params![])?;
                writer.write(&make_wkt_batch(&["POINT (2 2)"]))?;
                if fails {
                    let batch = make_failing_batch(&["POINT (9 9)"]);
                    assert!(writer.write(&batch).is_err());
                }
                layer.insert(geo_types::Point::new(3.0, 3.0), params![])?;
                Ok(())
            })?;
            assert_eq!(table_reads() - before, reads);
            // The IDs go on after those of the deleted rows.
            let (ids, minx): (Vec<i64>, Vec<f64>) = indexed(&gpkg)?.into_iter().unzip();
            assert_eq!(minx, [1.0, 2.0, 3.0]);
            let features = layer.features()?;
            assert_eq!(ids, features.iter().map(|f| f.id()).collect::<Vec<_>>());
            assert_eq!(layer.extent()?, Some([1.0, 1.0, 3.0, 3.0]));
        }
        Ok(())
    }

    #[test]
    fn write_all_creates_layer_and_appends() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        writer.write_all(wkt_reader(vec![
            make_wkt_batch(&["POINT (1 2)", "POINT (3 4)"]),
            make_wkt_batch(&["POINT Z (5 6 7)"]),
        ]))?;
        assert!(gpkg.conn.is_autocommit());
        assert_eq!(indexed(&gpkg)?, [(1, 1.0), (2, 3.0), (3, 5.0)]);

        // The index is maintained afterwards, and write_all() can add to the layer.
        writer.write(&make_wkt_batch(&["POINT (7 8)"]))?;
        assert_eq!(indexed(&gpkg)?.last(), Some(&(4, 7.0)));
        writer.write_all(wkt_reader(vec![make_wkt_batch(&["POINT (-9 0)"])]))?;
        assert_eq!(
            indexed(&gpkg)?,
            [(1, 1.0), (2, 3.0), (3, 5.0), (4, 7.0), (5, -9.0)]
        );
        assert_eq!(
            gpkg.get_layer("points")?.extent()?,
            Some([-9.0, 0.0, 7.0, 8.0])
        );
        let xy = Dimension::Xy;
        assert_layer_dimensions(&gpkg, "points", (2, 0), &[xy, xy, Dimension::Xyz, xy, xy])
    }

    #[test]
    fn write_all_creates_empty_layer_without_batches() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        writer.write_all(wkt_reader(vec![]))?;
        assert_layer_dimensions(&gpkg, "points", (0, 0), &[])?;

        writer.write(&make_wkt_batch(&["POINT (1 2)"]))?;
        assert_eq!(indexed(&gpkg)?, [(1, 1.0)]);
        Ok(())
    }

    #[test]
    fn write_all_rolls_back_all_batches_on_error() -> Result<()> {
        let good = make_wkt_batch(&["POINT Z (3 4 5)"]);
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;

        // The layer is not created.
        let read_error = ArrowError::ParseError("broken".to_string());
        let result = writer.write_all(RecordBatchIterator::new(
            vec![Ok(good.clone()), Err(read_error)],
            good.schema(),
        ));
        assert!(matches!(
            result,
            Err(GpkgError::Arrow(ArrowError::ParseError(_)))
        ));
        assert!(gpkg.conn.is_autocommit());
        assert!(gpkg.list_layers()?.is_empty());

        // The writer can be used again, and an existing layer stays as it was.
        writer.write_all(wkt_reader(vec![make_wkt_batch(&["POINT (1 2)"])]))?;
        let result = writer.write_all(wkt_reader(vec![
            good.clone(),
            make_failing_batch(&["POINT (6 7)"]),
        ]));
        assert!(matches!(result, Err(GpkgError::UnsupportedGeometryType(_))));
        assert!(gpkg.conn.is_autocommit());
        assert_layer_dimensions(&gpkg, "points", (0, 0), &[Dimension::Xy])?;
        assert_eq!(indexed(&gpkg)?, [(1, 1.0)]);

        writer.write(&good)?;
        assert_eq!(indexed(&gpkg)?, [(1, 1.0), (2, 3.0)]);
        Ok(())
    }

    #[test]
    fn write_all_rejects_different_schema() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        writer.write(&make_wkt_batch(&["POINT (1 2)"]))?;

        // Even if there are no batches.
        let schema = make_epsg_batch(3857).schema();
        let result = writer.write_all(RecordBatchIterator::new(vec![], schema));
        assert!(matches!(result, Err(GpkgError::ArrowSchemaMismatch { .. })));
        Ok(())
    }

    #[test]
    fn write_all_copies_layer_of_the_same_gpkg() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        ArrowGpkgWriter::new(&gpkg, "source")?.write(&make_wkt_batch(&[
            "POINT (1 2)",
            "POINT (3 4)",
            "POINT (5 6)",
            "POINT (7 8)",
        ]))?;
        gpkg.get_layer("source")?.delete(2)?;

        let reader = ArrowGpkgReader::new(&gpkg, "source", 2)?;
        ArrowGpkgWriter::new(&gpkg, "points")?.write_all(reader)?;
        assert_eq!(indexed(&gpkg)?, [(1, 1.0), (3, 5.0), (4, 7.0)]);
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

    #[test]
    fn open_layer_follows_z_made_optional_by_writer() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "points")?;
        writer.write(&make_wkt_batch(&["POINT (1 2)"]))?;

        let layer = gpkg.get_layer("points")?;
        let point_z = Wkt::<f64>::from_str("POINT Z (3 4 5)").unwrap();
        let point_m = Wkt::<f64>::from_str("POINT M (3 4 5)").unwrap();
        let is_rejected = |result: Result<i64>, zm| {
            matches!(
                result,
                Err(GpkgError::GeometryDimensionMismatch { expected, .. })
                    if expected.to_zm() == zm
            )
        };
        assert!(is_rejected(layer.insert(&point_z, params![]), (0, 0)));

        // Z is prohibited again if the change is rolled back.
        let result: Result<()> = layer.bulk_write(|| {
            writer.write(&make_wkt_batch(&["POINT Z (3 4 5)"]))?;
            layer.insert(&point_z, params![])?;
            Err(GpkgError::ReadOnly)
        });
        assert!(matches!(result, Err(GpkgError::ReadOnly)));
        assert!(is_rejected(layer.insert(&point_z, params![]), (0, 0)));

        writer.write(&make_wkt_batch(&["POINT Z (3 4 5)"]))?;
        layer.insert(&point_z, params![])?;
        layer.update(&point_z, params![], 1)?;
        assert!(is_rejected(layer.insert(&point_m, params![]), (2, 0)));
        assert_layer_dimensions(&gpkg, "points", (2, 0), &[Dimension::Xyz; 3])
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
