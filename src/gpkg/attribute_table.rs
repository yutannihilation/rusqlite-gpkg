use crate::Value;
use crate::error::{GpkgError, Result};
use crate::ogc_sql::{
    RowRange, sql_delete_all, sql_delete_row, sql_insert_row, sql_select_attribute_rows,
    sql_update_row,
};
use crate::types::{ColumnSpec, params_from_row};
use std::collections::HashMap;
use std::rc::Rc;

use super::attribute_row::GpkgAttributeRow;
use super::layer_reader::read_id;
use super::primary_key::InsertStatement;

#[derive(Debug)]
/// A GeoPackage attribute table (non-spatial, no geometry column).
pub struct GpkgAttributeTable {
    pub(super) conn: Rc<rusqlite::Connection>,
    pub(super) is_read_only: bool,
    // Read-only outside the crate: the cached SQL and index below depend on these.
    pub(super) table_name: String,
    pub(super) primary_key: ColumnSpec,
    pub(super) property_columns: Vec<ColumnSpec>,
    pub(super) property_index_by_name: Rc<HashMap<String, usize>>,
    pub(super) insert_statement: InsertStatement,
    pub(super) update_sql: String,
}

impl GpkgAttributeTable {
    /// The name of the table.
    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    /// The name of the primary key column.
    pub fn primary_key_column(&self) -> &str {
        &self.primary_key().name
    }

    /// The primary key column with its declared type, which can be any type.
    pub(crate) fn primary_key(&self) -> &ColumnSpec {
        &self.primary_key
    }

    /// The property columns, in the order of
    /// [`GpkgAttributeRow::properties()`].
    ///
    /// The primary key column is not included.
    pub fn property_columns(&self) -> &[ColumnSpec] {
        &self.property_columns
    }

    /// Return all rows in the table.
    pub fn rows(&self) -> Result<Vec<GpkgAttributeRow>> {
        let columns = self.property_columns.iter().map(|spec| spec.name.as_str());
        let sql = sql_select_attribute_rows(
            &self.table_name,
            &self.primary_key.name,
            columns,
            RowRange::All,
        );

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_and_then([], |row| {
                row_to_attribute_row(row, &self.property_columns, &self.property_index_by_name)
            })?
            .collect::<Result<Vec<GpkgAttributeRow>>>()?;

        Ok(rows)
    }

    /// Remove all rows from the table.
    pub fn truncate(&self) -> Result<usize> {
        self.ensure_writable()?;
        let sql = sql_delete_all(&self.table_name);
        Ok(self.conn.execute(&sql, [])?)
    }

    /// Insert a row with ordered property values (no geometry). Returns the ID
    /// of the new row, e.g. for [`update()`](Self::update).
    ///
    /// SQLite assigns the ID of the row if the primary key is declared as
    /// `INTEGER PRIMARY KEY`. For any other key, the ID is its default value. If
    /// that is not an integer, this returns [`GpkgError::NonIntegerPrimaryKey`]
    /// and inserts nothing. If there is none, this returns
    /// [`GpkgError::PrimaryKeyNotAssigned`].
    ///
    /// If SQLite skips the row, because of a constraint with `ON CONFLICT IGNORE`
    /// or a trigger with `RAISE(IGNORE)`, there is no ID to return, so this
    /// returns an error ([`GpkgError::Sql`]).
    pub fn insert<'p, P>(&self, properties: P) -> Result<i64>
    where
        P: IntoIterator<Item = &'p Value>,
    {
        let properties: Vec<&Value> = properties.into_iter().collect();
        let expected = self.property_columns.len();
        let got = properties.len();
        if expected != got {
            return Err(GpkgError::InvalidPropertyCount { expected, got });
        }

        self.ensure_writable()?;
        if !self.insert_statement.assigns_primary_key() {
            return Err(GpkgError::PrimaryKeyNotAssigned {
                table_name: self.table_name.clone(),
                column: self.primary_key.name.clone(),
            });
        }

        let params = params_from_row(None, properties, None);
        self.insert_statement.run(&self.conn, params)
    }

    /// Update the row with the given primary key. Returns whether the row
    /// existed.
    ///
    /// The primary key is usually an integer. For a table whose primary key is
    /// of another type (e.g. text), pass a value of that type.
    pub fn update<'p, P>(&self, properties: P, id: impl Into<Value>) -> Result<bool>
    where
        P: IntoIterator<Item = &'p Value>,
    {
        let properties: Vec<&Value> = properties.into_iter().collect();
        let expected = self.property_columns.len();
        let got = properties.len();
        if expected != got {
            return Err(GpkgError::InvalidPropertyCount { expected, got });
        }

        self.ensure_writable()?;

        let params = params_from_row(None, properties, Some(id.into()));
        let mut stmt = self.conn.prepare_cached(&self.update_sql)?;
        Ok(stmt.execute(params)? > 0)
    }

    /// Delete the row with the given primary key. Returns whether the row
    /// existed.
    ///
    /// As in [`update()`](Self::update), the primary key can be of any type.
    pub fn delete(&self, id: impl Into<Value>) -> Result<bool> {
        self.ensure_writable()?;
        let sql = sql_delete_row(&self.table_name, &self.primary_key.name);
        let deleted = self.conn.prepare_cached(&sql)?.execute([id.into()])?;
        Ok(deleted > 0)
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.is_read_only {
            return Err(GpkgError::ReadOnly);
        }
        Ok(())
    }

    pub(crate) fn build_insert_sql(table_name: &str, property_columns: &[ColumnSpec]) -> String {
        sql_insert_row(
            table_name,
            property_columns.iter().map(|spec| spec.name.as_str()),
        )
    }

    pub(crate) fn build_update_sql(
        table_name: &str,
        primary_key_column: &str,
        property_columns: &[ColumnSpec],
    ) -> String {
        sql_update_row(
            table_name,
            property_columns.iter().map(|spec| spec.name.as_str()),
            primary_key_column,
        )
    }
}

const PRIMARY_INDEX: usize = 0;

fn row_to_attribute_row(
    row: &rusqlite::Row<'_>,
    property_columns: &[ColumnSpec],
    property_index_by_name: &Rc<HashMap<String, usize>>,
) -> Result<GpkgAttributeRow> {
    let id = read_id(row, PRIMARY_INDEX)?;
    let mut properties = Vec::with_capacity(property_columns.len());
    for i in 0..property_columns.len() {
        properties.push(row.get(i + 1)?);
    }

    Ok(GpkgAttributeRow {
        id,
        properties,
        property_index_by_name: property_index_by_name.clone(),
    })
}

#[cfg(test)]
mod tests {
    use crate::GpkgError;
    use crate::Result;
    use crate::Value;
    use crate::gpkg::Gpkg;
    use crate::params;
    use crate::types::{ColumnSpec, ColumnType, DimensionSpec};

    #[test]
    fn create_and_read_attribute_table() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "name".to_string(),
                column_type: ColumnType::Varchar,
            },
            ColumnSpec {
                name: "value".to_string(),
                column_type: ColumnType::Integer,
            },
        ];

        let table = gpkg.create_attribute_table("observations", &columns)?;
        table.insert(params!["alpha", 7_i64])?;
        table.insert(params!["beta", 9_i64])?;

        let rows = table.rows()?;
        assert_eq!(rows.len(), 2);

        assert_eq!(rows[0].id(), 1);
        let name: String = rows[0].property("name").unwrap().try_into()?;
        assert_eq!(name, "alpha");
        let value: i64 = rows[0].property("value").unwrap().try_into()?;
        assert_eq!(value, 7);

        assert_eq!(rows[1].id(), 2);
        let name: String = rows[1].property("name").unwrap().try_into()?;
        assert_eq!(name, "beta");
        let value: i64 = rows[1].property("value").unwrap().try_into()?;
        assert_eq!(value, 9);

        Ok(())
    }

    #[test]
    fn attribute_table_metadata_in_gpkg_contents() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];

        gpkg.create_attribute_table("observations", &columns)?;

        // Verify gpkg_contents has data_type = 'attributes' and NULL srs_id
        let (data_type, srs_id): (String, Option<i32>) = gpkg.conn.query_row(
            "SELECT data_type, srs_id FROM gpkg_contents WHERE table_name = 'observations'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(data_type, "attributes");
        assert_eq!(srs_id, None);

        // Verify NO entry in gpkg_geometry_columns
        let count: i64 = gpkg.conn.query_row(
            "SELECT COUNT(*) FROM gpkg_geometry_columns WHERE table_name = 'observations'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(count, 0);

        Ok(())
    }

    #[test]
    fn list_attribute_tables_returns_only_attributes() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;

        // Create a feature layer
        gpkg.create_layer(
            "points",
            "geom",
            wkb::reader::GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;

        // Create an attribute table
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];
        gpkg.create_attribute_table("observations", &columns)?;

        // list_layers returns only feature layers
        let layers = gpkg.list_layers()?;
        assert_eq!(layers, vec!["points"]);

        // list_attribute_tables returns only attribute tables
        let attr_tables = gpkg.list_attribute_tables()?;
        assert_eq!(attr_tables, vec!["observations"]);

        Ok(())
    }

    #[test]
    fn get_layer_rejects_attribute_table() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];
        gpkg.create_attribute_table("observations", &columns)?;

        let err = gpkg
            .get_layer("observations")
            .expect_err("should fail for attribute table");
        assert!(matches!(err, GpkgError::NotAFeatureLayer { .. }));

        Ok(())
    }

    #[test]
    fn get_attribute_table_rejects_feature_layer() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.create_layer(
            "points",
            "geom",
            wkb::reader::GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;

        let err = gpkg
            .get_attribute_table("points")
            .expect_err("should fail for feature layer");
        assert!(matches!(err, GpkgError::NotAnAttributeTable { .. }));

        Ok(())
    }

    #[test]
    fn insert_and_update_attribute_row() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "name".to_string(),
                column_type: ColumnType::Varchar,
            },
            ColumnSpec {
                name: "value".to_string(),
                column_type: ColumnType::Integer,
            },
        ];

        let table = gpkg.create_attribute_table("observations", &columns)?;
        let id = table.insert(params!["alpha", 7_i64])?;

        assert!(table.update(params!["beta", 9_i64], id)?);
        assert!(!table.update(params!["gamma", 10_i64], id + 1)?);

        let (name, value): (String, i64) = table.conn.query_row(
            "SELECT name, value FROM observations WHERE fid = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(name, "beta");
        assert_eq!(value, 9);

        Ok(())
    }

    #[test]
    fn truncate_attribute_table() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];

        let table = gpkg.create_attribute_table("observations", &columns)?;
        let a = "a".to_string();
        let b = "b".to_string();
        table.insert(params![a])?;
        table.insert(params![b])?;

        let deleted = table.truncate()?;
        assert_eq!(deleted, 2);

        let count: i64 = table
            .conn
            .query_row("SELECT COUNT(*) FROM observations", [], |row| row.get(0))?;
        assert_eq!(count, 0);

        Ok(())
    }

    #[test]
    fn deletes_one_row() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];
        let table = gpkg.create_attribute_table("observations", &columns)?;
        for name in ["a", "b", "c"] {
            table.insert(params![name])?;
        }

        assert!(table.delete(2)?);
        assert!(!table.delete(2)?);
        let ids: Vec<i64> = table.rows()?.iter().map(|row| row.id()).collect();
        assert_eq!(ids, [1, 3]);
        Ok(())
    }

    #[test]
    fn updates_and_deletes_by_non_integer_primary_key() -> Result<()> {
        for (key_type, a, b) in [
            ("TEXT", Value::from("a"), Value::from("b")),
            ("BLOB", Value::from(vec![0x61]), Value::from(vec![0x62])),
            ("REAL", Value::from(0.5), Value::from(1.5)),
        ] {
            let gpkg = Gpkg::open_in_memory()?;
            gpkg.conn.execute_batch(&format!(
                "CREATE TABLE attrs (code {key_type} PRIMARY KEY, value INTEGER);
                 INSERT INTO gpkg_contents (table_name, data_type, identifier)
                 VALUES ('attrs', 'attributes', 'attrs');"
            ))?;
            gpkg.conn
                .execute("INSERT INTO attrs VALUES (?1, 1), (?2, 2)", [&a, &b])?;
            let table = gpkg.get_attribute_table("attrs")?;

            assert!(table.update(params![10], a.clone())?, "{key_type}");
            assert!(table.delete(b.clone())?, "{key_type}");
            assert!(!table.update(params![20], b.clone())?, "{key_type}");
            assert!(!table.delete(b)?, "{key_type}");

            let row: (Value, i64) =
                gpkg.conn
                    .query_one("SELECT code, value FROM attrs", [], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })?;
            assert_eq!(row, (a, 10));
        }
        Ok(())
    }

    #[test]
    fn delete_uses_the_primary_key_of_the_table() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            r#"CREATE TABLE "my table" ("my ""id""" INTEGER PRIMARY KEY, fid INTEGER);
               INSERT INTO "my table" VALUES (1, 2), (2, 1);
               INSERT INTO gpkg_contents (table_name, data_type, identifier)
               VALUES ('my table', 'attributes', 'my table');"#,
        )?;
        let table = gpkg.get_attribute_table("my table")?;

        assert!(table.delete(1)?);
        let ids: Vec<i64> = table.rows()?.iter().map(|row| row.id()).collect();
        assert_eq!(ids, [2]);
        Ok(())
    }

    #[test]
    fn delete_is_rejected_on_read_only() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut table = gpkg.create_attribute_table("observations", &[])?;
        table.insert(params![])?;
        table.is_read_only = true;

        assert!(matches!(table.delete(1), Err(GpkgError::ReadOnly)));
        assert_eq!(table.rows()?.len(), 1);
        Ok(())
    }

    #[test]
    fn delete_attribute_table() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];
        gpkg.create_attribute_table("observations", &columns)?;

        gpkg.delete_attribute_table("observations")?;

        let tables = gpkg.list_attribute_tables()?;
        assert!(tables.is_empty());

        Ok(())
    }

    #[test]
    fn returns_error_for_invalid_utf8() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];
        let table = gpkg.create_attribute_table("observations", &columns)?;
        table.insert(params!["alpha"])?;
        gpkg.conn
            .execute("UPDATE observations SET name = CAST(x'fffe' AS TEXT)", [])?;

        assert!(matches!(
            table.rows(),
            Err(GpkgError::Sql(rusqlite::Error::Utf8Error(1, _)))
        ));
        Ok(())
    }

    #[test]
    fn rejects_invalid_property_count() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "a".to_string(),
                column_type: ColumnType::Varchar,
            },
            ColumnSpec {
                name: "b".to_string(),
                column_type: ColumnType::Integer,
            },
        ];

        let table = gpkg.create_attribute_table("test", &columns)?;
        let only = "only".to_string();
        let result = table.insert(params![only]);
        match result {
            Err(GpkgError::InvalidPropertyCount {
                expected: 2,
                got: 1,
            }) => {}
            e => panic!("expected InvalidPropertyCount error: {e:?}"),
        }

        Ok(())
    }

    #[test]
    fn nullable_properties() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "a".to_string(),
                column_type: ColumnType::Double,
            },
            ColumnSpec {
                name: "b".to_string(),
                column_type: ColumnType::Integer,
            },
        ];

        let table = gpkg.create_attribute_table("nullable_test", &columns)?;
        table.insert(params![Some(1.0_f64), Option::<i64>::None])?;

        let rows = table.rows()?;
        assert_eq!(rows.len(), 1);

        let a: Option<f64> = rows[0].property("a").unwrap().try_into()?;
        assert_eq!(a, Some(1.0));

        let b: Option<i64> = rows[0].property("b").unwrap().try_into()?;
        assert_eq!(b, None);

        Ok(())
    }

    #[test]
    fn get_attribute_table_roundtrip() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "name".to_string(),
                column_type: ColumnType::Varchar,
            },
            ColumnSpec {
                name: "value".to_string(),
                column_type: ColumnType::Integer,
            },
        ];

        let table = gpkg.create_attribute_table("observations", &columns)?;
        table.insert(params!["alpha", 7_i64])?;
        drop(table);

        // Re-open the table via get_attribute_table
        let table = gpkg.get_attribute_table("observations")?;
        assert_eq!(table.table_name(), "observations");
        assert_eq!(table.primary_key_column(), "fid");
        assert_eq!(table.property_columns().len(), 2);
        assert_eq!(table.property_columns()[0].name, "name");
        assert_eq!(table.property_columns()[1].name, "value");

        let rows = table.rows()?;
        assert_eq!(rows.len(), 1);
        let name: String = rows[0].property("name").unwrap().try_into()?;
        assert_eq!(name, "alpha");

        Ok(())
    }

    #[test]
    fn duplicate_name_across_features_and_attributes() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;

        gpkg.create_layer(
            "shared_name",
            "geom",
            wkb::reader::GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;

        let err = gpkg
            .create_attribute_table("shared_name", &[])
            .expect_err("duplicate name should fail");
        assert!(matches!(err, GpkgError::LayerAlreadyExists { .. }));

        Ok(())
    }

    #[test]
    fn empty_columns_insert_and_update() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let table = gpkg.create_attribute_table("empty_cols", &[])?;

        // Insert with no properties should succeed.
        let id = table.insert(std::iter::empty::<&crate::Value>())?;

        // Update with no properties should succeed (no-op).
        table.update(std::iter::empty::<&crate::Value>(), id)?;

        let rows = table.rows()?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id(), id);

        Ok(())
    }

    #[test]
    fn rejects_geometry_column_in_attribute_table() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "geom".to_string(),
            column_type: ColumnType::Geometry,
        }];

        let err = gpkg
            .create_attribute_table("bad_table", &columns)
            .expect_err("geometry column should be rejected");
        assert!(matches!(
            err,
            GpkgError::GeometryColumnInAttributeTable { .. }
        ));

        Ok(())
    }
}
