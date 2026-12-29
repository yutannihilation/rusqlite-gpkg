use crate::error::{GpkgError, Result};

// cf. https://www.geopackage.org/spec140/index.html#table_definition_sql

// gpkg_contents: lists all geospatial contents in the package with identifying
// and descriptive metadata for user display and access.
pub(crate) const SQL_GPKG_CONTENTS: &str = "
CREATE TABLE gpkg_contents (
  table_name TEXT NOT NULL PRIMARY KEY,
  data_type TEXT NOT NULL,
  identifier TEXT UNIQUE,
  description TEXT DEFAULT '',
  last_change DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  min_x DOUBLE,
  min_y DOUBLE,
  max_x DOUBLE,
  max_y DOUBLE,
  srs_id INTEGER,
  CONSTRAINT fk_gc_r_srs_id FOREIGN KEY (srs_id) REFERENCES gpkg_spatial_ref_sys(srs_id)
);
";

// gpkg_extensions: declares which extensions apply to the GeoPackage, a table,
// or a column so clients can detect requirements without scanning user tables.
pub(crate) const SQL_GPKG_EXTENSIONS: &str = "
CREATE TABLE gpkg_extensions (
  table_name TEXT,
  column_name TEXT,
  extension_name TEXT NOT NULL,
  definition TEXT NOT NULL,
  scope TEXT NOT NULL,
  CONSTRAINT ge_tce UNIQUE (table_name, column_name, extension_name)
);
";

// SQLite resolves table names ignoring (ASCII) case, so the rows about a table
// can spell its name differently from the caller, or from each other. Compare
// table names with `COLLATE NOCASE`, which folds the same characters.
//
// The metadata tables themselves are case-sensitive, so a file can have rows
// whose names differ only in case (e.g. a stale one). Where rows of a single
// name are expected, `ORDER BY table_name = ?1 DESC LIMIT 1` prefers the exact
// spelling.
//
// `GpkgLayer`, `GpkgTilePyramid`, and the Arrow writer hold the name as
// registered, so the queries only they use compare it as is.

pub(crate) const SQL_LIST_LAYERS: &str =
    "SELECT table_name FROM gpkg_contents WHERE data_type = 'features'";

pub(crate) const SQL_LIST_ATTRIBUTE_TABLES: &str =
    "SELECT table_name FROM gpkg_contents WHERE data_type = 'attributes'";

pub(crate) const SQL_LIST_TILE_PYRAMIDS: &str =
    "SELECT table_name FROM gpkg_contents WHERE data_type = 'tiles'";

pub(crate) const SQL_SELECT_REGISTERED_TABLE: &str = "
SELECT table_name, data_type FROM gpkg_contents
WHERE table_name = ?1 COLLATE NOCASE
ORDER BY table_name = ?1 DESC LIMIT 1
";

pub(crate) const SQL_INSERT_GPKG_CONTENTS: &str = "
INSERT INTO gpkg_contents
  (table_name, data_type, identifier, description, srs_id)
VALUES
  (?1, 'features', ?2, '', ?3)
";

pub(crate) const SQL_INSERT_GPKG_CONTENTS_ATTRIBUTES: &str = "
INSERT INTO gpkg_contents
  (table_name, data_type, identifier, description)
VALUES
  (?1, 'attributes', ?2, '')
";

// The extent is informative (it may be narrower than the tile matrix set's
// bounding box), so it starts as the bounding box and can be updated later.
pub(crate) const SQL_INSERT_GPKG_CONTENTS_TILES: &str = "
INSERT INTO gpkg_contents
  (table_name, data_type, identifier, description, min_x, min_y, max_x, max_y, srs_id)
VALUES
  (?1, 'tiles', ?2, '', ?3, ?4, ?5, ?6, ?7)
";

pub(crate) const SQL_INSERT_GPKG_GEOMETRY_COLUMNS: &str = "
INSERT INTO gpkg_geometry_columns
  (table_name, column_name, geometry_type_name, srs_id, z, m)
VALUES
  (?1, ?2, ?3, ?4, ?5, ?6)
";

#[cfg(feature = "arrow")]
pub(crate) const SQL_SET_Z_OPTIONAL: &str =
    "UPDATE gpkg_geometry_columns SET z = 2 WHERE table_name = ?1";

#[cfg(feature = "arrow")]
pub(crate) const SQL_SET_M_OPTIONAL: &str =
    "UPDATE gpkg_geometry_columns SET m = 2 WHERE table_name = ?1";

// This has no LIMIT on the rows of the chosen name, so that a (non-conforming)
// table with several geometry columns is an error.
pub(crate) const SQL_SELECT_GEOMETRY_COLUMN_META: &str = "
SELECT column_name, geometry_type_name, z, m, srs_id
FROM gpkg_geometry_columns
WHERE table_name = (
  SELECT table_name FROM gpkg_geometry_columns
  WHERE table_name = ?1 COLLATE NOCASE
  ORDER BY table_name = ?1 DESC LIMIT 1
)
";

// SQL used by `Gpkg::delete_layer()`, `delete_attribute_table()`, and
// `delete_tile_pyramid()` to remove everything that refers to a table. It
// follows what GDAL's GeoPackage driver does on layer deletion.

// Some GeoPackage tables are optional, so check before touching them.
const SQL_TABLE_EXISTS: &str = "
SELECT EXISTS(
  SELECT 1 FROM sqlite_master
  WHERE type IN ('table', 'view') AND name = ?1 COLLATE NOCASE
)
";

const SQL_IS_VIEW: &str = "
SELECT EXISTS(
  SELECT 1 FROM sqlite_master
  WHERE type = 'view' AND name = ?1 COLLATE NOCASE
)
";

// Whether table ?1 has a trigger of the R-tree named ?2, i.e. whether the
// R-tree is the table's own. The name alone can't tell: layer `a` with
// geometry column `b_c` and layer `a_b` with `c` both map to `rtree_a_b_c`.
// The suffixes cover the triggers of GeoPackage 1.4 (which this crate creates)
// and the older `_update1` and `_update3`. Names are compared ignoring case,
// as SQLite resolves them: `tbl_name` keeps the spelling of `ON <table>`.
pub(crate) const SQL_RTREE_TRIGGER_EXISTS: &str = "
SELECT EXISTS(
  SELECT 1 FROM sqlite_master
  WHERE type = 'trigger' AND tbl_name = ?1 COLLATE NOCASE
    AND name COLLATE NOCASE IN (
      ?2 || '_insert', ?2 || '_update1', ?2 || '_update2', ?2 || '_update3', ?2 || '_update4',
      ?2 || '_update5', ?2 || '_update6', ?2 || '_update7', ?2 || '_delete'
    )
)
";

// The names and the CREATE statements of the triggers of the R-tree named ?2
// on table ?1. See SQL_RTREE_TRIGGER_EXISTS for which triggers these are.
pub(crate) const SQL_SELECT_RTREE_TRIGGERS: &str = "
SELECT name, sql FROM sqlite_master
WHERE type = 'trigger' AND tbl_name = ?1 COLLATE NOCASE
  AND name COLLATE NOCASE IN (
    ?2 || '_insert', ?2 || '_update1', ?2 || '_update2', ?2 || '_update3', ?2 || '_update4',
    ?2 || '_update5', ?2 || '_update6', ?2 || '_update7', ?2 || '_delete'
  )
ORDER BY name
";

/// Delete the rows for table ?1 from a metadata table with a `table_name` column.
pub(crate) fn sql_delete_rows_of_table(metadata_table: &str) -> String {
    format!(
        "DELETE FROM {} WHERE table_name = ?1 COLLATE NOCASE",
        quote_identifier(metadata_table)
    )
}

// gpkg_metadata records that only the given table uses. A record is kept if
// a reference of another table, or of the GeoPackage as a whole (`table_name`
// is NULL), points to it either as the record itself or as a parent.
pub(crate) const SQL_SELECT_GPKG_METADATA_ONLY_OF_TABLE: &str = "
SELECT DISTINCT md_file_id
FROM gpkg_metadata_reference
WHERE table_name = ?1 COLLATE NOCASE AND md_parent_id IS NULL
  AND md_file_id NOT IN (
    SELECT md_file_id FROM gpkg_metadata_reference WHERE table_name IS NOT ?1 COLLATE NOCASE
  )
  AND md_file_id NOT IN (
    SELECT md_parent_id FROM gpkg_metadata_reference
    WHERE table_name IS NOT ?1 COLLATE NOCASE AND md_parent_id IS NOT NULL
  )
";

pub(crate) const SQL_DELETE_GPKG_METADATA: &str = "DELETE FROM gpkg_metadata WHERE id = ?1";

// gpkgext_relations: the Related Tables extension. Each relation registers
// its mapping table in gpkg_extensions.
pub(crate) const SQL_DELETE_GPKG_EXTENSIONS_OF_RELATIONS: &str = "
DELETE FROM gpkg_extensions
WHERE extension_name IN ('related_tables', 'gpkg_related_tables')
  AND table_name COLLATE NOCASE IN (
    SELECT mapping_table_name FROM gpkgext_relations
    WHERE ?1 COLLATE NOCASE IN (base_table_name, related_table_name, mapping_table_name)
  )
";

pub(crate) const SQL_DELETE_GPKGEXT_RELATIONS: &str = "
DELETE FROM gpkgext_relations
WHERE ?1 COLLATE NOCASE IN (base_table_name, related_table_name, mapping_table_name)
";

// The Related Tables extension must not stay registered once no mapping table
// is left.
pub(crate) const SQL_DELETE_GPKG_EXTENSIONS_OF_UNUSED_RELATED_TABLES: &str = "
DELETE FROM gpkg_extensions
WHERE extension_name IN ('related_tables', 'gpkg_related_tables')
  AND NOT EXISTS (
    SELECT 1 FROM gpkg_extensions
    WHERE extension_name IN ('related_tables', 'gpkg_related_tables')
      AND lower(table_name) != 'gpkgext_relations'
  )
";

/// Quote a name as an SQL identifier. A double quote in the name is doubled so
/// that it cannot end the identifier.
///
/// Every table or column name that is embedded in SQL text must go through
/// this function, because the names can come from a GeoPackage file.
pub(crate) fn quote_identifier(name: &str) -> String {
    format!(r#""{}""#, name.replace('"', r#""""#))
}

/// Build `CREATE TABLE` with an `fid` primary key followed by the given
/// `(name, declared type)` columns.
pub(crate) fn sql_create_table<'a, I>(table_name: &str, columns: I) -> String
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let mut column_defs = vec!["fid INTEGER PRIMARY KEY AUTOINCREMENT".to_string()];
    column_defs.extend(
        columns
            .into_iter()
            .map(|(name, column_type)| format!("{} {column_type}", quote_identifier(name))),
    );
    format!(
        "CREATE TABLE {} ({})",
        quote_identifier(table_name),
        column_defs.join(", ")
    )
}

/// Drop a table. Its triggers are dropped as well.
pub(crate) fn sql_drop_table(layer_name: &str) -> String {
    format!("DROP TABLE {}", quote_identifier(layer_name))
}

pub(crate) const SQL_TABLE_COLUMNS: &str = "SELECT name, type, pk FROM pragma_table_info(?1)";

// Whether the primary key gets a value when an INSERT doesn't give one. SQLite
// makes an index for every primary key but an alias of the rowid, which is the
// one that it assigns a value to. Any other key needs a default value.
pub(crate) const SQL_PRIMARY_KEY_IS_ASSIGNED: &str = "
SELECT
  NOT EXISTS (SELECT 1 FROM pragma_index_list(?1) WHERE origin = 'pk')
  OR EXISTS (SELECT 1 FROM pragma_table_info(?1) WHERE pk != 0 AND dflt_value IS NOT NULL)
";

/// The rows that a `SELECT` statement returns, in the order of the primary key.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RowRange {
    All,
    /// The first `n` rows.
    First(u32),
    /// The first `n` rows after the primary key that is bound to `?1`.
    After(u32),
}

impl RowRange {
    /// Build the clauses that follow `FROM`. `primary_key_column` must be
    /// quoted already.
    fn to_sql(self, primary_key_column: &str) -> String {
        match self {
            Self::All => format!("ORDER BY {primary_key_column}"),
            Self::First(n) => format!("ORDER BY {primary_key_column} LIMIT {n}"),
            Self::After(n) => {
                format!("WHERE {primary_key_column} > ?1 ORDER BY {primary_key_column} LIMIT {n}")
            }
        }
    }

    /// Build what follows the columns of the `SELECT`, starting with a comma
    /// if not empty. `primary_key_column` must be quoted already.
    ///
    /// The statements for a page return one more column at the end: whether the
    /// primary key is greater than `?1`. This is always true unless the b-tree
    /// is corrupt, because SQLite uses the condition in `WHERE` only to seek in
    /// the b-tree, and does not compare the keys of the rows that follow.
    /// SQLite has to do the comparison, because it depends on the collation of
    /// the column.
    fn to_order_check_sql(self, primary_key_column: &str) -> String {
        match self {
            Self::All => String::new(),
            Self::First(_) => ", 1".to_string(),
            Self::After(_) => format!(", {primary_key_column} > ?1"),
        }
    }
}

/// The columns that a `SELECT` of features returns: the geometry, the primary
/// key, and the others, quoted. The readers of the rows rely on this order.
fn feature_columns<'a, I>(
    geometry_column: &'a str,
    primary_key_column: &'a str,
    others: I,
) -> String
where
    I: IntoIterator<Item = &'a str>,
{
    [geometry_column, primary_key_column]
        .into_iter()
        .chain(others)
        .map(quote_identifier)
        .collect::<Vec<String>>()
        .join(", ")
}

pub(crate) fn sql_select_features<'a, I>(
    layer_name: &'a str,
    geometry_column: &'a str,
    primary_key_column: &'a str,
    other_columns: I,
    range: RowRange,
) -> String
where
    I: IntoIterator<Item = &'a str>,
{
    let columns = feature_columns(geometry_column, primary_key_column, other_columns);

    let layer_name = quote_identifier(layer_name);
    let primary_key_column = quote_identifier(primary_key_column);
    let order_check = range.to_order_check_sql(&primary_key_column);
    let range_clause = range.to_sql(&primary_key_column);

    format!("SELECT {columns}{order_check} FROM {layer_name} {range_clause}")
}

/// Select the features whose bounding box intersects the box that is bound to
/// `?1` (min x), `?2` (min y), `?3` (max x), and `?4` (max y), in the order of
/// the primary key. A box that is inverted or contains NaN (which is bound as
/// NULL) selects nothing.
///
/// With `use_rtree`, the candidates are looked up in the R-tree of the geometry
/// column. Otherwise, the bounds of every geometry of the layer are read.
pub(crate) fn sql_select_features_in_bbox<'a, I>(
    layer_name: &'a str,
    geometry_column: &'a str,
    primary_key_column: &'a str,
    other_columns: I,
    use_rtree: bool,
) -> String
where
    I: IntoIterator<Item = &'a str>,
{
    let columns = feature_columns(geometry_column, primary_key_column, other_columns);

    // An R-tree holds the bounds as `f32`, rounded outwards, so it can return a
    // feature that is slightly outside of the box. Checking the bounds of the
    // geometry itself as well makes the result the same with and without it.
    let candidates = if use_rtree {
        format!(
            "{i} IN (SELECT id FROM {rtree} WHERE maxx >= ?1 AND maxy >= ?2 AND minx <= ?3 AND miny <= ?4) AND ",
            rtree = rtree_identifier(layer_name, geometry_column, ""),
            i = quote_identifier(primary_key_column),
        )
    } else {
        String::new()
    };

    format!(
        "SELECT {columns} FROM {t} WHERE ?1 <= ?3 AND ?2 <= ?4 AND {candidates}\
         ST_MaxX({c}) >= ?1 AND ST_MaxY({c}) >= ?2 AND ST_MinX({c}) <= ?3 AND ST_MinY({c}) <= ?4 \
         ORDER BY {i}",
        t = quote_identifier(layer_name),
        c = quote_identifier(geometry_column),
        i = quote_identifier(primary_key_column),
    )
}

/// Count the rows of a table.
pub(crate) fn sql_count_rows(table_name: &str) -> String {
    format!("SELECT COUNT(*) FROM {}", quote_identifier(table_name))
}

pub(crate) fn sql_select_attribute_rows<'a, I>(
    table_name: &'a str,
    primary_key_column: &'a str,
    other_columns: I,
    range: RowRange,
) -> String
where
    I: IntoIterator<Item = &'a str>,
{
    let columns = std::iter::once(primary_key_column)
        .chain(other_columns)
        .map(quote_identifier)
        .collect::<Vec<String>>()
        .join(", ");

    let table_name = quote_identifier(table_name);
    let primary_key_column = quote_identifier(primary_key_column);
    let order_check = range.to_order_check_sql(&primary_key_column);
    let range_clause = range.to_sql(&primary_key_column);

    format!("SELECT {columns}{order_check} FROM {table_name} {range_clause}")
}

pub(crate) fn sql_delete_all(layer_name: &str) -> String {
    format!("DELETE FROM {}", quote_identifier(layer_name))
}

/// Build `DELETE` that matches the primary key against `?1`.
pub(crate) fn sql_delete_row(table_name: &str, primary_key_column: &str) -> String {
    format!(
        "DELETE FROM {} WHERE {}=?1",
        quote_identifier(table_name),
        quote_identifier(primary_key_column)
    )
}

/// Build `INSERT` that binds the columns to `?1`, `?2`, ... in order. Without
/// any column, it inserts a row of default values.
pub(crate) fn sql_insert_row<'a, I>(table_name: &str, columns: I) -> String
where
    I: IntoIterator<Item = &'a str>,
{
    let table_name = quote_identifier(table_name);
    let columns: Vec<String> = columns.into_iter().map(quote_identifier).collect();
    if columns.is_empty() {
        return format!("INSERT INTO {table_name} DEFAULT VALUES");
    }

    let placeholders = (1..=columns.len())
        .map(|i| format!("?{i}"))
        .collect::<Vec<String>>()
        .join(",");
    format!(
        "INSERT INTO {table_name} ({}) VALUES ({placeholders})",
        columns.join(",")
    )
}

/// Build `UPDATE` that sets the columns to `?1`, `?2`, ... in order and
/// matches the primary key against the next parameter. Without any column,
/// it sets the primary key to itself (a no-op) and takes the key as `?1`.
pub(crate) fn sql_update_row<'a, I>(
    table_name: &str,
    columns: I,
    primary_key_column: &str,
) -> String
where
    I: IntoIterator<Item = &'a str>,
{
    let table_name = quote_identifier(table_name);
    let primary_key_column = quote_identifier(primary_key_column);
    let assignments: Vec<String> = columns
        .into_iter()
        .enumerate()
        .map(|(idx, name)| format!("{}=?{}", quote_identifier(name), idx + 1))
        .collect();
    if assignments.is_empty() {
        return format!(
            "UPDATE {table_name} SET {primary_key_column}=?1 WHERE {primary_key_column}=?1"
        );
    }

    let id_idx = assignments.len() + 1;
    format!(
        "UPDATE {table_name} SET {} WHERE {primary_key_column}=?{id_idx}",
        assignments.join(",")
    )
}

// Whether the database has anything in it, and whether that includes
// `gpkg_contents`, which every GeoPackage has (Requirement 13). This is a single
// statement so that both are of the same moment. `application_id` is not of use
// here: it differs among the versions of GeoPackage, and some writers don't set it.
const SQL_SCHEMA_STATE: &str = "
SELECT
  EXISTS(SELECT 1 FROM sqlite_master),
  EXISTS(
    SELECT 1 FROM sqlite_master
    WHERE type IN ('table', 'view') AND name = 'gpkg_contents' COLLATE NOCASE
  )
";

/// Return true if the database is empty, false if it is a GeoPackage, and an
/// error if it is anything else.
///
/// This looks at the database, not at the file: an existing file can be empty,
/// and on `wasm32-unknown-unknown` `Path::exists()` is always false.
fn needs_initialization(conn: &rusqlite::Connection) -> Result<bool> {
    let (has_schema, has_contents): (bool, bool) =
        conn.query_row(SQL_SCHEMA_STATE, [], |row| Ok((row.get(0)?, row.get(1)?)))?;
    match (has_schema, has_contents) {
        (false, _) => Ok(true),
        (true, true) => Ok(false),
        (true, false) => Err(GpkgError::NotAGeoPackage),
    }
}

/// Create the GeoPackage tables if the database is empty, and check that it is
/// a GeoPackage otherwise. This takes the write lock only if it is empty.
pub(crate) fn initialize_gpkg_if_empty(conn: &rusqlite::Connection) -> Result<()> {
    if needs_initialization(conn)? {
        initialize_gpkg(conn)?;
    }
    Ok(())
}

pub(crate) fn initialize_gpkg(conn: &rusqlite::Connection) -> Result<()> {
    // Rolled back on drop unless committed, so a failure in any step doesn't
    // leave a half-initialized GeoPackage. This runs only on a connection that
    // was just opened, so no transaction is active yet.
    let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;

    // Another connection may have written to the same file before this one got
    // the write lock: a GeoPackage, or something else.
    if !needs_initialization(&tx)? {
        return Ok(());
    }

    // 0x47504B47 = ASCII "GPKG" (GeoPackage 1.2+)
    tx.execute_batch("PRAGMA application_id = 0x47504B47;")?;
    // 10400 = spec version 1.4.0 in MMNNPP format
    tx.execute_batch("PRAGMA user_version = 10400;")?;
    tx.execute_batch(SQL_GPKG_SPATIAL_REF_SYS)?;
    register_default_srs_ids(&tx)?;
    tx.execute_batch(SQL_GPKG_CONTENTS)?;
    tx.execute_batch(SQL_GPKG_GEOMETRY_COLUMNS)?;
    tx.execute_batch(SQL_GPKG_TILE_MATRIX_SET)?;
    tx.execute_batch(SQL_GPKG_TILE_MATRIX)?;
    tx.execute_batch(SQL_GPKG_EXTENSIONS)?;
    Ok(tx.commit()?)
}

// gpkg_geometry_columns: identifies geometry columns and geometry types for
// vector feature user data tables.
pub(crate) const SQL_GPKG_GEOMETRY_COLUMNS: &str = "
CREATE TABLE gpkg_geometry_columns (
  table_name TEXT NOT NULL,
  column_name TEXT NOT NULL,
  geometry_type_name TEXT NOT NULL,
  srs_id INTEGER NOT NULL,
  z TINYINT NOT NULL,
  m TINYINT NOT NULL,
  CONSTRAINT pk_geom_cols PRIMARY KEY (table_name, column_name),
  CONSTRAINT uk_gc_table_name UNIQUE (table_name),
  CONSTRAINT fk_gc_tn FOREIGN KEY (table_name) REFERENCES gpkg_contents(table_name),
  CONSTRAINT fk_gc_srs FOREIGN KEY (srs_id) REFERENCES gpkg_spatial_ref_sys (srs_id)
);
";

// gpkg_spatial_ref_sys: the SRS catalog referenced by gpkg_contents and
// gpkg_geometry_columns to describe spatial reference systems.
pub(crate) const SQL_GPKG_SPATIAL_REF_SYS: &str = "
CREATE TABLE gpkg_spatial_ref_sys (
  srs_name TEXT NOT NULL,
  srs_id INTEGER PRIMARY KEY,
  organization TEXT NOT NULL,
  organization_coordsys_id INTEGER NOT NULL,
  definition  TEXT NOT NULL,
  description TEXT
);
";

#[cfg(feature = "arrow")]
pub(crate) const SQL_SELECT_GPKG_SPATIAL_REF_SYS: &str = "
SELECT organization, organization_coordsys_id, definition
FROM gpkg_spatial_ref_sys
WHERE srs_id = ?1
";

// Used by `Gpkg::register_epsg_srs()`, which adds the definition_12_063 column if needed.
#[cfg(feature = "arrow")]
pub(crate) const SQL_INSERT_EPSG_SRS_WITH_WKT2: &str = "
INSERT INTO gpkg_spatial_ref_sys
  (srs_name, srs_id, organization, organization_coordsys_id, definition, description, definition_12_063)
VALUES
  (?1, ?2, 'EPSG', ?2, 'undefined', ?1, ?3)
";

/// Add the `definition_12_063` column, which holds WKT2, to `gpkg_spatial_ref_sys`, unless the
/// table already has it.
///
/// cf. <https://www.geopackage.org/spec140/index.html#extension_crs_wkt>
#[cfg(feature = "arrow")]
pub(crate) fn ensure_crs_wkt_extension(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    if conn.column_exists(None, "gpkg_spatial_ref_sys", "definition_12_063")? {
        return Ok(());
    }

    // SQLite requires a default value to add a NOT NULL column.
    conn.execute_batch(
        "ALTER TABLE gpkg_spatial_ref_sys \
         ADD COLUMN definition_12_063 TEXT NOT NULL DEFAULT 'undefined'",
    )?;
    // The extension requires a definition of EPSG:4326, which every GeoPackage has.
    let wkt2 = epsg_utils::epsg_to_wkt2(4326).expect("epsg-utils must know EPSG:4326");
    conn.execute(
        "UPDATE gpkg_spatial_ref_sys SET definition_12_063 = ?1 \
         WHERE organization = 'EPSG' COLLATE NOCASE AND organization_coordsys_id = 4326",
        [wkt2],
    )?;

    let (extension_name, definition) = EXTENSION_CRS_WKT;
    register_extension(
        conn,
        "gpkg_spatial_ref_sys",
        "definition_12_063",
        extension_name,
        definition,
    )
}

// The definition column requires WKT1, but we don't have a good source for this except for 4326.
// Other SRSs are registered by the user with `Gpkg::register_srs()`, or by `ArrowGpkgWriter`,
// which has only WKT2 (see `ensure_crs_wkt_extension()`).
fn register_default_srs_ids(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    const EPSG4326_WKT: &str = r#"GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563,AUTHORITY["EPSG","7030"]],AUTHORITY["EPSG","6326"]],PRIMEM["Greenwich",0,AUTHORITY["EPSG","8901"]],UNIT["degree",0.0174532925199433,AUTHORITY["EPSG","9122"]],AXIS["Latitude",NORTH],AXIS["Longitude",EAST],AUTHORITY["EPSG","4326"]]"#;

    let sql = "INSERT INTO gpkg_spatial_ref_sys \
            (srs_name, srs_id, organization, organization_coordsys_id, definition, description) \
            VALUES (?1, ?2, ?3, ?4, ?5, ?6)";
    conn.execute(
        sql,
        rusqlite::params!["WGS 84", 4326, "EPSG", 4326, EPSG4326_WKT, "WGS 84"],
    )?;
    conn.execute(
        sql,
        rusqlite::params![
            "Undefined Cartesian SRS",
            -1,
            "NONE",
            -1,
            "undefined",
            "undefined Cartesian coordinate reference system"
        ],
    )?;
    conn.execute(
        sql,
        rusqlite::params![
            "Undefined geographic SRS",
            0,
            "NONE",
            0,
            "undefined",
            "undefined geographic coordinate reference system"
        ],
    )?;
    Ok(())
}

// gpkg_tile_matrix: documents tile pyramid structure per zoom level (tile size,
// matrix size, and pixel sizes) to support non-square tiles and varied intervals.
pub(crate) const SQL_GPKG_TILE_MATRIX: &str = "
CREATE TABLE gpkg_tile_matrix(
  table_name TEXT NOT NULL,
  zoom_level INTEGER NOT NULL,
  matrix_width INTEGER NOT NULL,
  matrix_height INTEGER NOT NULL,
  tile_width INTEGER NOT NULL,
  tile_height INTEGER NOT NULL,
  pixel_x_size DOUBLE NOT NULL,
  pixel_y_size DOUBLE NOT NULL,
  CONSTRAINT pk_ttm PRIMARY KEY(table_name, zoom_level),
  CONSTRAINT fk_tmm_table_name FOREIGN KEY(table_name) REFERENCES gpkg_contents(table_name)
);
CREATE TRIGGER 'gpkg_tile_matrix_zoom_level_insert' BEFORE INSERT ON 'gpkg_tile_matrix' FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'insert on table ''gpkg_tile_matrix'' violates constraint: zoom_level cannot be less than 0') WHERE (NEW.zoom_level < 0); END;
CREATE TRIGGER 'gpkg_tile_matrix_zoom_level_update' BEFORE UPDATE of zoom_level ON 'gpkg_tile_matrix' FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'update on table ''gpkg_tile_matrix'' violates constraint: zoom_level cannot be less than 0') WHERE (NEW.zoom_level < 0); END;
CREATE TRIGGER 'gpkg_tile_matrix_matrix_width_insert' BEFORE INSERT ON 'gpkg_tile_matrix' FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'insert on table ''gpkg_tile_matrix'' violates constraint: matrix_width cannot be less than 1') WHERE (NEW.matrix_width < 1); END;
CREATE TRIGGER 'gpkg_tile_matrix_matrix_width_update' BEFORE UPDATE OF matrix_width ON 'gpkg_tile_matrix' FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'update on table ''gpkg_tile_matrix'' violates constraint: matrix_width cannot be less than 1') WHERE (NEW.matrix_width < 1); END;
CREATE TRIGGER 'gpkg_tile_matrix_matrix_height_insert' BEFORE INSERT ON 'gpkg_tile_matrix' FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'insert on table ''gpkg_tile_matrix'' violates constraint: matrix_height cannot be less than 1') WHERE (NEW.matrix_height < 1); END;
CREATE TRIGGER 'gpkg_tile_matrix_matrix_height_update' BEFORE UPDATE OF matrix_height ON 'gpkg_tile_matrix' FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'update on table ''gpkg_tile_matrix'' violates constraint: matrix_height cannot be less than 1') WHERE (NEW.matrix_height < 1); END;
CREATE TRIGGER 'gpkg_tile_matrix_pixel_x_size_insert' BEFORE INSERT ON 'gpkg_tile_matrix' FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'insert on table ''gpkg_tile_matrix'' violates constraint: pixel_x_size must be greater than 0') WHERE NOT (NEW.pixel_x_size > 0); END;
CREATE TRIGGER 'gpkg_tile_matrix_pixel_x_size_update' BEFORE UPDATE OF pixel_x_size ON 'gpkg_tile_matrix' FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'update on table ''gpkg_tile_matrix'' violates constraint: pixel_x_size must be greater than 0') WHERE NOT (NEW.pixel_x_size > 0); END;
CREATE TRIGGER 'gpkg_tile_matrix_pixel_y_size_insert' BEFORE INSERT ON 'gpkg_tile_matrix' FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'insert on table ''gpkg_tile_matrix'' violates constraint: pixel_y_size must be greater than 0') WHERE NOT (NEW.pixel_y_size > 0); END;
CREATE TRIGGER 'gpkg_tile_matrix_pixel_y_size_update' BEFORE UPDATE OF pixel_y_size ON 'gpkg_tile_matrix' FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'update on table ''gpkg_tile_matrix'' violates constraint: pixel_y_size must be greater than 0') WHERE NOT (NEW.pixel_y_size > 0); END;
";

// gpkg_tile_matrix_set: defines SRS and overall bounds for all tiles in a tile
// pyramid user data table.
pub(crate) const SQL_GPKG_TILE_MATRIX_SET: &str = "
CREATE TABLE gpkg_tile_matrix_set (
  table_name TEXT NOT NULL PRIMARY KEY,
  srs_id INTEGER NOT NULL,
  min_x DOUBLE NOT NULL,
  min_y DOUBLE NOT NULL,
  max_x DOUBLE NOT NULL,
  max_y DOUBLE NOT NULL,
  CONSTRAINT fk_gtms_table_name FOREIGN KEY (table_name) REFERENCES gpkg_contents(table_name),
  CONSTRAINT fk_gtms_srs FOREIGN KEY (srs_id) REFERENCES gpkg_spatial_ref_sys (srs_id)
);
";

// cf. https://www.geopackage.org/spec140/index.html#extension_rtree
/// The name of the R-tree table of a geometry column (not quoted).
pub(crate) fn rtree_name(table: &str, geom_column: &str) -> String {
    format!("rtree_{table}_{geom_column}")
}

/// The quoted name of the R-tree table of a geometry column, or of one of its
/// triggers when `suffix` is given (e.g. `_insert`).
fn rtree_identifier(table: &str, geom_column: &str, suffix: &str) -> String {
    quote_identifier(&format!("{}{suffix}", rtree_name(table, geom_column)))
}

pub(crate) fn gpkg_rtree_create_sql(table: &str, geom_column: &str) -> String {
    format!(
        "CREATE VIRTUAL TABLE {rtree} USING rtree(id, minx, maxx, miny, maxy);",
        rtree = rtree_identifier(table, geom_column, ""),
    )
}

pub(crate) fn gpkg_rtree_drop_sql(table: &str, geom_column: &str) -> String {
    // Run this only for the layer's own R-tree (see SQL_RTREE_TRIGGER_EXISTS).
    // IF EXISTS covers triggers left without their R-tree table.
    // The name must be quoted; otherwise, a layer name like `schema.roads`
    // would be parsed as another (non-existent) table and silently skipped.
    format!(
        "DROP TABLE IF EXISTS {};",
        rtree_identifier(table, geom_column, "")
    )
}

pub(crate) fn gpkg_rtree_load_sql(table: &str, geom_column: &str, id_column: &str) -> String {
    format!(
        "INSERT OR REPLACE INTO {rtree}
  SELECT {i}, ST_MinX({c}), ST_MaxX({c}), ST_MinY({c}), ST_MaxY({c})
  FROM {t} WHERE {c} NOT NULL AND NOT ST_IsEmpty({c});",
        rtree = rtree_identifier(table, geom_column, ""),
        t = quote_identifier(table),
        c = quote_identifier(geom_column),
        i = quote_identifier(id_column),
    )
}

pub(crate) fn gpkg_rtree_triggers_sql(table: &str, geom_column: &str, id_column: &str) -> String {
    format!(
        "CREATE TRIGGER {insert} AFTER INSERT ON {t}
  WHEN (new.{c} NOT NULL AND NOT ST_IsEmpty(NEW.{c}))
BEGIN
  INSERT OR REPLACE INTO {rtree} VALUES (
    NEW.{i},
    ST_MinX(NEW.{c}), ST_MaxX(NEW.{c}),
    ST_MinY(NEW.{c}), ST_MaxY(NEW.{c})
  );
END;

CREATE TRIGGER {update2} AFTER UPDATE OF {c} ON {t}
  WHEN OLD.{i} = NEW.{i} AND
       (NEW.{c} ISNULL OR ST_IsEmpty(NEW.{c}))
BEGIN
  DELETE FROM {rtree} WHERE id = OLD.{i};
END;

CREATE TRIGGER {update4} AFTER UPDATE ON {t}
  WHEN OLD.{i} != NEW.{i} AND
       (NEW.{c} ISNULL OR ST_IsEmpty(NEW.{c}))
BEGIN
  DELETE FROM {rtree} WHERE id IN (OLD.{i}, NEW.{i});
END;

CREATE TRIGGER {update5} AFTER UPDATE ON {t}
  WHEN OLD.{i} != NEW.{i} AND
       (NEW.{c} NOTNULL AND NOT ST_IsEmpty(NEW.{c}))
BEGIN
  DELETE FROM {rtree} WHERE id = OLD.{i};
  INSERT OR REPLACE INTO {rtree} VALUES (
    NEW.{i},
    ST_MinX(NEW.{c}), ST_MaxX(NEW.{c}),
    ST_MinY(NEW.{c}), ST_MaxY(NEW.{c})
  );
END;

CREATE TRIGGER {update6} AFTER UPDATE OF {c} ON {t}
  WHEN OLD.{i} = NEW.{i} AND
       (NEW.{c} NOTNULL AND NOT ST_IsEmpty(NEW.{c})) AND
       (OLD.{c} NOTNULL AND NOT ST_IsEmpty(OLD.{c}))
BEGIN
  UPDATE {rtree} SET
    minx = ST_MinX(NEW.{c}),
    maxx = ST_MaxX(NEW.{c}),
    miny = ST_MinY(NEW.{c}),
    maxy = ST_MaxY(NEW.{c})
  WHERE id = NEW.{i};
END;

CREATE TRIGGER {update7} AFTER UPDATE OF {c} ON {t}
  WHEN OLD.{i} = NEW.{i} AND
       (NEW.{c} NOTNULL AND NOT ST_IsEmpty(NEW.{c})) AND
       (OLD.{c} ISNULL OR ST_IsEmpty(OLD.{c}))
BEGIN
  INSERT INTO {rtree} VALUES (
    NEW.{i},
    ST_MinX(NEW.{c}), ST_MaxX(NEW.{c}),
    ST_MinY(NEW.{c}), ST_MaxY(NEW.{c})
  );
END;

CREATE TRIGGER {delete} AFTER DELETE ON {t}
  WHEN old.{c} NOT NULL
BEGIN
  DELETE FROM {rtree} WHERE id = OLD.{i};
END;",
        rtree = rtree_identifier(table, geom_column, ""),
        insert = rtree_identifier(table, geom_column, "_insert"),
        update2 = rtree_identifier(table, geom_column, "_update2"),
        update4 = rtree_identifier(table, geom_column, "_update4"),
        update5 = rtree_identifier(table, geom_column, "_update5"),
        update6 = rtree_identifier(table, geom_column, "_update6"),
        update7 = rtree_identifier(table, geom_column, "_update7"),
        delete = rtree_identifier(table, geom_column, "_delete"),
        t = quote_identifier(table),
        c = quote_identifier(geom_column),
        i = quote_identifier(id_column),
    )
}

pub(crate) fn sql_drop_trigger(trigger_name: &str) -> String {
    format!("DROP TRIGGER {}", quote_identifier(trigger_name))
}

/// Select the primary key and the geometry of the rows that have a geometry.
pub(crate) fn sql_select_id_and_geometry(
    table: &str,
    geom_column: &str,
    id_column: &str,
) -> String {
    format!(
        "SELECT {i}, {c} FROM {t} WHERE {c} NOT NULL",
        t = quote_identifier(table),
        c = quote_identifier(geom_column),
        i = quote_identifier(id_column),
    )
}

// The shadow tables in which SQLite stores an R-tree. `rtree` is the name of
// the R-tree table (not quoted).
// cf. https://sqlite.org/rtree.html#shadow_tables

fn rtree_shadow_table(rtree: &str, suffix: &str) -> String {
    quote_identifier(&format!("{rtree}{suffix}"))
}

/// The size of a node in bytes. SQLite decides it when the R-tree is created
/// and reads it back in this way; the root node (1) always exists.
pub(crate) fn sql_rtree_node_size(rtree: &str) -> String {
    format!(
        "SELECT length(data) FROM {} WHERE nodeno = 1",
        rtree_shadow_table(rtree, "_node")
    )
}

pub(crate) fn sql_rtree_clear_shadow_tables(rtree: &str) -> String {
    format!(
        "DELETE FROM {}; DELETE FROM {}; DELETE FROM {};",
        rtree_shadow_table(rtree, "_node"),
        rtree_shadow_table(rtree, "_parent"),
        rtree_shadow_table(rtree, "_rowid"),
    )
}

pub(crate) fn sql_rtree_insert_node(rtree: &str) -> String {
    format!(
        "INSERT INTO {} (nodeno, data) VALUES (?1, ?2)",
        rtree_shadow_table(rtree, "_node")
    )
}

pub(crate) fn sql_rtree_insert_parent(rtree: &str) -> String {
    format!(
        "INSERT INTO {} (nodeno, parentnode) VALUES (?1, ?2)",
        rtree_shadow_table(rtree, "_parent")
    )
}

pub(crate) fn sql_rtree_insert_rowid(rtree: &str) -> String {
    format!(
        "INSERT INTO {} (rowid, nodeno) VALUES (?1, ?2)",
        rtree_shadow_table(rtree, "_rowid")
    )
}

pub(crate) fn execute_rtree_sqls(
    conn: &rusqlite::Connection,
    table: &str,
    geom_column: &str,
    id_column: &str,
) -> rusqlite::Result<()> {
    conn.execute_batch(&gpkg_rtree_create_sql(table, geom_column))?;
    conn.execute_batch(&gpkg_rtree_load_sql(table, geom_column, id_column))?;
    conn.execute_batch(&gpkg_rtree_triggers_sql(table, geom_column, id_column))?;
    conn.execute(
        "INSERT INTO gpkg_extensions (table_name, column_name, extension_name, definition, scope) \
         VALUES (?1, ?2, 'gpkg_rtree_index', 'http://www.geopackage.org/spec/#extension_rtree', 'write-only')",
        rusqlite::params![table, geom_column],
    )?;
    Ok(())
}

pub(crate) const SQL_INSERT_GPKG_TILE_MATRIX_SET: &str = "
INSERT INTO gpkg_tile_matrix_set
  (table_name, srs_id, min_x, min_y, max_x, max_y)
VALUES
  (?1, ?2, ?3, ?4, ?5, ?6)
";

pub(crate) const SQL_INSERT_GPKG_TILE_MATRIX: &str = "
INSERT INTO gpkg_tile_matrix
  (table_name, zoom_level, matrix_width, matrix_height, tile_width, tile_height, pixel_x_size, pixel_y_size)
VALUES
  (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
";

pub(crate) const SQL_SELECT_GPKG_TILE_MATRIX_SET: &str = "
SELECT srs_id, min_x, min_y, max_x, max_y
FROM gpkg_tile_matrix_set
WHERE table_name = ?1 COLLATE NOCASE
ORDER BY table_name = ?1 DESC LIMIT 1
";

pub(crate) const SQL_SELECT_GPKG_TILE_MATRIX: &str = "
SELECT zoom_level, matrix_width, matrix_height, tile_width, tile_height, pixel_x_size, pixel_y_size
FROM gpkg_tile_matrix
WHERE table_name = (
  SELECT table_name FROM gpkg_tile_matrix
  WHERE table_name = ?1 COLLATE NOCASE
  ORDER BY table_name = ?1 DESC LIMIT 1
)
ORDER BY zoom_level
";

pub(crate) const SQL_SELECT_GPKG_CONTENTS_EXTENT: &str =
    "SELECT min_x, min_y, max_x, max_y FROM gpkg_contents WHERE table_name = ?1";

pub(crate) const SQL_UPDATE_GPKG_CONTENTS_EXTENT: &str = "
UPDATE gpkg_contents
SET min_x = ?2, min_y = ?3, max_x = ?4, max_y = ?5
WHERE table_name = ?1
";

// Set `last_change`, and grow the extent. A side whose parameter is NULL is left
// as it is, and so is an extent that is not recorded, because `min(NULL, x)` is
// NULL. This returns whether an extent is recorded. The format of the time is
// that of the default value of `last_change`.
pub(crate) const SQL_RECORD_CHANGE: &str = "
UPDATE gpkg_contents
SET last_change = strftime('%Y-%m-%dT%H:%M:%fZ','now'),
  min_x = min(min_x, ifnull(?2, min_x)),
  min_y = min(min_y, ifnull(?3, min_y)),
  max_x = max(max_x, ifnull(?4, max_x)),
  max_y = max(max_y, ifnull(?5, max_y))
WHERE table_name = ?1
RETURNING min_x IS NOT NULL AND min_y IS NOT NULL AND max_x IS NOT NULL AND max_y IS NOT NULL
";

// A tile pyramid table name also appears inside the string literals of the
// trigger bodies below, so both forms are escaped.

// cf. https://www.geopackage.org/spec140/index.html#_sample_tile_pyramid_informative
pub(crate) fn sql_create_tile_pyramid_table(table: &str) -> String {
    format!(
        "CREATE TABLE {t} (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  zoom_level INTEGER NOT NULL,
  tile_column INTEGER NOT NULL,
  tile_row INTEGER NOT NULL,
  tile_data BLOB NOT NULL,
  UNIQUE (zoom_level, tile_column, tile_row)
);",
        t = quote_identifier(table),
    )
}

// The triggers that keep tile addresses within what gpkg_tile_matrix declares.
// These are informative in the spec (Annex D.3), but GDAL creates them too.
//
// cf. https://www.geopackage.org/spec140/index.html#_sample_tile_pyramid_2
pub(crate) fn sql_create_tile_pyramid_triggers(table: &str) -> String {
    let t = quote_identifier(table);
    // The table name escaped for use inside a string literal: in the error
    // messages, and as the value to look up in gpkg_tile_matrix.
    let m = table.replace('\'', "''");
    let l = format!("'{m}'");
    let trigger = |suffix: &str| quote_identifier(&format!("{table}_{suffix}"));

    let mut sql = String::new();
    for (event, verb) in [("INSERT", "insert"), ("UPDATE OF zoom_level", "update")] {
        sql.push_str(&format!(
            "CREATE TRIGGER {name} BEFORE {event} ON {t} FOR EACH ROW BEGIN \
SELECT RAISE(ABORT, '{verb} on table ''{m}'' violates constraint: zoom_level not specified for table in gpkg_tile_matrix') \
WHERE NOT (NEW.zoom_level IN (SELECT zoom_level FROM gpkg_tile_matrix WHERE table_name = {l})); \
END;\n",
            name = trigger(&format!("zoom_{verb}")),
        ));
    }
    for (column, matrix_size) in [
        ("tile_column", "matrix_width"),
        ("tile_row", "matrix_height"),
    ] {
        // Unlike the triggers in the spec, these fire on a change of
        // zoom_level too, which can move a tile outside the smaller matrix
        // of another zoom level without changing its column or row.
        let update_event = format!("UPDATE OF {column}, zoom_level");
        for (event, verb) in [("INSERT", "insert"), (update_event.as_str(), "update")] {
            sql.push_str(&format!(
                "CREATE TRIGGER {name} BEFORE {event} ON {t} FOR EACH ROW BEGIN \
SELECT RAISE(ABORT, '{verb} on table ''{m}'' violates constraint: {column} cannot be < 0') \
WHERE (NEW.{column} < 0); \
SELECT RAISE(ABORT, '{verb} on table ''{m}'' violates constraint: {column} must by < {matrix_size} specified for table and zoom level in gpkg_tile_matrix') \
WHERE NOT (NEW.{column} < (SELECT {matrix_size} FROM gpkg_tile_matrix WHERE table_name = {l} AND zoom_level = NEW.zoom_level)); \
END;\n",
                name = trigger(&format!("{column}_{verb}")),
            ));
        }
    }
    sql
}

pub(crate) fn sql_select_tile(table: &str) -> String {
    format!(
        "SELECT tile_data FROM {} WHERE zoom_level = ?1 AND tile_column = ?2 AND tile_row = ?3",
        quote_identifier(table)
    )
}

pub(crate) fn sql_update_tile(table: &str) -> String {
    format!(
        "UPDATE {} SET tile_data = ?4 WHERE zoom_level = ?1 AND tile_column = ?2 AND tile_row = ?3",
        quote_identifier(table)
    )
}

pub(crate) fn sql_insert_tile(table: &str) -> String {
    format!(
        "INSERT INTO {} (zoom_level, tile_column, tile_row, tile_data) VALUES (?1, ?2, ?3, ?4)",
        quote_identifier(table)
    )
}

pub(crate) fn sql_delete_tile(table: &str) -> String {
    format!(
        "DELETE FROM {} WHERE zoom_level = ?1 AND tile_column = ?2 AND tile_row = ?3",
        quote_identifier(table)
    )
}

pub(crate) fn sql_select_tile_indices(table: &str) -> String {
    format!(
        "SELECT tile_column, tile_row FROM {} WHERE zoom_level = ?1 ORDER BY tile_row, tile_column",
        quote_identifier(table)
    )
}

/// Check whether a table (or view) exists in the database.
pub(crate) fn table_exists(conn: &rusqlite::Connection, table: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(SQL_TABLE_EXISTS)?
        .query_row([table], |row| row.get(0))
}

// GeoPackage allows a layer, an attribute table, and a tile pyramid to be an SQL view (Requirements
// 150, 151, and 153).
pub(crate) fn is_view(conn: &rusqlite::Connection, name: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(SQL_IS_VIEW)?
        .query_row([name], |row| row.get(0))
}

// A GeoPackage needs the tile metadata tables only when it holds a tile
// pyramid, so a file written by another tool may lack them.
pub(crate) fn ensure_tile_metadata_tables(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    if !table_exists(conn, "gpkg_tile_matrix_set")? {
        conn.execute_batch(SQL_GPKG_TILE_MATRIX_SET)?;
    }
    if !table_exists(conn, "gpkg_tile_matrix")? {
        conn.execute_batch(SQL_GPKG_TILE_MATRIX)?;
    }
    Ok(())
}

// Declare a read-write extension on a column of a table, unless it is already
// declared. gpkg_extensions is required only when a GeoPackage
// uses an extension, so a file written by another tool may lack it.
pub(crate) fn register_extension(
    conn: &rusqlite::Connection,
    table: &str,
    column: &str,
    extension_name: &str,
    definition: &str,
) -> rusqlite::Result<()> {
    if !table_exists(conn, "gpkg_extensions")? {
        conn.execute_batch(SQL_GPKG_EXTENSIONS)?;
    }
    conn.execute(
        "INSERT INTO gpkg_extensions (table_name, column_name, extension_name, definition, scope) \
         SELECT ?1, ?2, ?3, ?4, 'read-write' \
         WHERE NOT EXISTS (\
           SELECT 1 FROM gpkg_extensions \
           WHERE table_name = ?1 COLLATE NOCASE AND column_name = ?2 AND extension_name = ?3)",
        rusqlite::params![table, column, extension_name, definition],
    )?;
    Ok(())
}

// cf. https://www.geopackage.org/spec140/index.html#extension_crs_wkt
#[cfg(feature = "arrow")]
pub(crate) const EXTENSION_CRS_WKT: (&str, &str) = (
    "gpkg_crs_wkt",
    "http://www.geopackage.org/spec/#extension_crs_wkt",
);

// cf. https://www.geopackage.org/spec140/index.html#extension_zoom_other_intervals
pub(crate) const EXTENSION_ZOOM_OTHER: (&str, &str) = (
    "gpkg_zoom_other",
    "http://www.geopackage.org/spec/#extension_zoom_other_intervals",
);

// cf. https://www.geopackage.org/spec140/index.html#extension_tiles_webp
pub(crate) const EXTENSION_WEBP: (&str, &str) = (
    "gpkg_webp",
    "http://www.geopackage.org/spec/#extension_tiles_webp",
);
