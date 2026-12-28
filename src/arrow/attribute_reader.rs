use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatchReader};
use arrow_schema::{FieldRef, SchemaRef};

use crate::{
    ColumnSpec, Gpkg, GpkgAttributeTable, GpkgError,
    gpkg::{PagedQuery, read_id},
    ogc_sql::sql_select_attribute_rows,
};

/// Iterator that yields Arrow `RecordBatch`es from a GeoPackage attribute table.
///
/// This is the attribute-table counterpart of [`ArrowGpkgReader`][crate::ArrowGpkgReader].
/// The schema contains only property columns (no geometry). Call
/// [`with_primary_key`][Self::with_primary_key] to get the primary key as well.
pub struct ArrowGpkgAttributeReader<'a> {
    query: PagedQuery<'a>,
    primary_key_column: String,
    /// Whether the record batches contain the primary key.
    reads_primary_key: bool,
    property_columns: Vec<ColumnSpec>,
    batch_size: usize,
    end_or_invalid_state: bool,
    schema_ref: SchemaRef,
}

impl<'a> ArrowGpkgAttributeReader<'a> {
    /// Create a new Arrow reader for an attribute table.
    ///
    /// `batch_size` must be greater than zero.
    pub fn new(gpkg: &'a Gpkg, table_name: &str, batch_size: u32) -> crate::error::Result<Self> {
        if batch_size == 0 {
            return Err(GpkgError::InvalidBatchSize);
        }
        let table = gpkg.get_attribute_table(table_name)?;
        let query = PagedQuery::new(&gpkg.conn, batch_size, |range| {
            sql_select_attribute_rows(
                table.table_name(),
                table.primary_key_column(),
                table
                    .property_columns()
                    .iter()
                    .map(|spec| spec.name.as_str()),
                range,
            )
        })?;
        Ok(Self::new_inner(query, &table, batch_size))
    }

    /// Add the primary key to the record batches, as the first column.
    ///
    /// The column has the name of the primary key column of the table (usually `fid`), and is a
    /// non-nullable `Int64`. The other columns stay as they are, in the same order. Call this
    /// before reading the first batch, because it changes the schema.
    ///
    /// If a primary key is not an integer (e.g., text), reading the batch returns
    /// [`GpkgError::NonIntegerPrimaryKey`]. Without this method, such a table can be read.
    ///
    /// The Arrow writers don't take the column for the primary key: they create a `fid` column of
    /// their own, so writing a batch that already has a `fid` column fails. Drop or rename the
    /// column first.
    ///
    /// ```no_run
    /// use rusqlite_gpkg::{ArrowGpkgAttributeReader, Gpkg};
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let reader = ArrowGpkgAttributeReader::new(&gpkg, "observations", 1024)?.with_primary_key();
    /// for batch in reader {
    ///     let batch = batch?;
    ///     let _ids = batch.column(0);
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn with_primary_key(mut self) -> Self {
        if !self.reads_primary_key {
            self.reads_primary_key = true;
            self.schema_ref =
                super::prepend_primary_key(&self.schema_ref, &self.primary_key_column);
        }
        self
    }

    fn new_inner(query: PagedQuery<'a>, table: &GpkgAttributeTable, batch_size: u32) -> Self {
        let schema_ref = Self::construct_arrow_schema(table.property_columns());

        Self {
            query,
            batch_size: batch_size as usize,
            primary_key_column: table.primary_key_column().to_string(),
            reads_primary_key: false,
            property_columns: table.property_columns().to_vec(),
            end_or_invalid_state: false,
            schema_ref,
        }
    }

    fn construct_arrow_schema(property_columns: &[ColumnSpec]) -> SchemaRef {
        let fields: Vec<FieldRef> = property_columns
            .iter()
            .map(|col| {
                let field = match col.column_type {
                    crate::ColumnType::Boolean => {
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Boolean, true)
                    }
                    crate::ColumnType::Double => {
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Float64, true)
                    }
                    crate::ColumnType::Integer => {
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Int64, true)
                    }
                    crate::ColumnType::Varchar
                    | crate::ColumnType::Date
                    | crate::ColumnType::Datetime
                    | crate::ColumnType::Other => {
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Utf8, true)
                    }
                    crate::ColumnType::Blob => {
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Binary, true)
                    }
                    crate::ColumnType::Geometry => {
                        // Should not appear in attribute tables, but handle gracefully.
                        arrow_schema::Field::new(&col.name, arrow_schema::DataType::Binary, true)
                    }
                };
                Arc::new(field)
            })
            .collect();

        Arc::new(arrow_schema::Schema::new(fields))
    }

    fn create_record_batch_builder(&self) -> AttributeRecordBatchBuilder {
        let string_builder = || {
            arrow_array::builder::StringBuilder::with_capacity(self.batch_size, 8 * self.batch_size)
        };
        let builders: Vec<AttributeArrayBuilder> = self
            .property_columns
            .iter()
            .map(|col| match col.column_type {
                crate::ColumnType::Boolean => AttributeArrayBuilder::Boolean(
                    arrow_array::builder::BooleanBuilder::with_capacity(self.batch_size),
                ),
                crate::ColumnType::Varchar
                | crate::ColumnType::Date
                | crate::ColumnType::Datetime => AttributeArrayBuilder::Varchar(string_builder()),
                crate::ColumnType::Other => AttributeArrayBuilder::Other(string_builder()),
                crate::ColumnType::Double => AttributeArrayBuilder::Double(
                    arrow_array::builder::Float64Builder::with_capacity(self.batch_size),
                ),
                crate::ColumnType::Integer => AttributeArrayBuilder::Integer(
                    arrow_array::builder::Int64Builder::with_capacity(self.batch_size),
                ),
                crate::ColumnType::Blob | crate::ColumnType::Geometry => {
                    AttributeArrayBuilder::Blob(arrow_array::builder::BinaryBuilder::with_capacity(
                        self.batch_size,
                        8 * self.batch_size,
                    ))
                }
            })
            .collect();

        AttributeRecordBatchBuilder {
            schema_ref: self.schema_ref.clone(),
            primary_key_builder: self
                .reads_primary_key
                .then(|| arrow_array::builder::Int64Builder::with_capacity(self.batch_size)),
            builders,
        }
    }

    /// Read the current batch, and move to the next one if the batch is full.
    fn get_record_batch(&mut self) -> crate::error::Result<arrow_array::RecordBatch> {
        let mut builders = self.create_record_batch_builder();
        let mut n_rows = 0;
        let mut last_key = None;
        let mut rows = self.query.query()?;
        while let Some(row) = rows.next()? {
            builders.push(row)?;
            n_rows += 1;
            // Only a full batch is followed by another one.
            if n_rows == self.batch_size {
                last_key = Some(super::non_null_primary_key(row, 0)?);
            }
        }
        drop(rows);

        if let Some(key) = last_key {
            self.query.advance(key);
        }
        builders.finish()
    }
}

impl<'a> Iterator for ArrowGpkgAttributeReader<'a> {
    type Item = Result<arrow_array::RecordBatch, arrow_schema::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.end_or_invalid_state {
            return None;
        }

        let result = self.get_record_batch();

        let batch = match result {
            Ok(batch) => batch,
            Err(e) => {
                self.end_or_invalid_state = true;
                return Some(Err(e.into()));
            }
        };

        let result_size = batch.num_rows();
        if result_size < self.batch_size {
            self.end_or_invalid_state = true;
            if result_size == 0 {
                return None;
            }
        }

        Some(Ok(batch))
    }
}

impl<'a> RecordBatchReader for ArrowGpkgAttributeReader<'a> {
    fn schema(&self) -> SchemaRef {
        self.schema_ref.clone()
    }
}

enum AttributeArrayBuilder {
    Boolean(arrow_array::builder::BooleanBuilder),
    Varchar(arrow_array::builder::StringBuilder),
    Double(arrow_array::builder::Float64Builder),
    Integer(arrow_array::builder::Int64Builder),
    Blob(arrow_array::builder::BinaryBuilder),
    /// A `ColumnType::Other` column, whose values are converted to strings.
    Other(arrow_array::builder::StringBuilder),
}

fn rusqlite_value_type_name(value: &rusqlite::types::Value) -> &'static str {
    match value {
        rusqlite::types::Value::Null => "NULL",
        rusqlite::types::Value::Integer(_) => "INTEGER",
        rusqlite::types::Value::Real(_) => "REAL",
        rusqlite::types::Value::Text(_) => "TEXT",
        rusqlite::types::Value::Blob(_) => "BLOB",
    }
}

impl AttributeArrayBuilder {
    fn push(&mut self, value: rusqlite::types::Value) -> crate::error::Result<()> {
        match self {
            AttributeArrayBuilder::Boolean(builder) => match value {
                rusqlite::types::Value::Null => builder.append_null(),
                rusqlite::types::Value::Integer(i) => builder.append_value(i == 1),
                other => {
                    return Err(GpkgError::InvalidArrowValue {
                        expected: "INTEGER or NULL",
                        actual: rusqlite_value_type_name(&other),
                    });
                }
            },
            AttributeArrayBuilder::Varchar(builder) => match value {
                rusqlite::types::Value::Null => builder.append_null(),
                rusqlite::types::Value::Text(t) => builder.append_value(t),
                other => {
                    return Err(GpkgError::InvalidArrowValue {
                        expected: "TEXT or NULL",
                        actual: rusqlite_value_type_name(&other),
                    });
                }
            },
            AttributeArrayBuilder::Double(builder) => match value {
                rusqlite::types::Value::Null => builder.append_null(),
                rusqlite::types::Value::Real(f) => builder.append_value(f),
                // NUMERIC and DECIMAL columns store whole numbers as integers.
                rusqlite::types::Value::Integer(i) => builder.append_value(i as f64),
                other => {
                    return Err(GpkgError::InvalidArrowValue {
                        expected: "REAL, INTEGER, or NULL",
                        actual: rusqlite_value_type_name(&other),
                    });
                }
            },
            AttributeArrayBuilder::Integer(builder) => match value {
                rusqlite::types::Value::Null => builder.append_null(),
                rusqlite::types::Value::Integer(i) => builder.append_value(i),
                other => {
                    return Err(GpkgError::InvalidArrowValue {
                        expected: "INTEGER or NULL",
                        actual: rusqlite_value_type_name(&other),
                    });
                }
            },
            AttributeArrayBuilder::Other(builder) => {
                builder.append_option(super::value_to_string(value))
            }
            AttributeArrayBuilder::Blob(builder) => match value {
                rusqlite::types::Value::Null => builder.append_null(),
                rusqlite::types::Value::Blob(b) => builder.append_value(b),
                other => {
                    return Err(GpkgError::InvalidArrowValue {
                        expected: "BLOB or NULL",
                        actual: rusqlite_value_type_name(&other),
                    });
                }
            },
        }
        Ok(())
    }
}

struct AttributeRecordBatchBuilder {
    schema_ref: SchemaRef,
    /// `None` if the primary key is not read.
    primary_key_builder: Option<arrow_array::builder::Int64Builder>,
    builders: Vec<AttributeArrayBuilder>,
}

impl AttributeRecordBatchBuilder {
    fn push(&mut self, row: &rusqlite::Row<'_>) -> crate::error::Result<()> {
        // Column 0 is the primary key, properties start at column 1.
        if let Some(builder) = &mut self.primary_key_builder {
            builder.append_value(read_id(row, 0)?);
        }
        for (i, builder) in self.builders.iter_mut().enumerate() {
            let column_index = i + 1;
            match row.get::<usize, rusqlite::types::Value>(column_index) {
                Ok(v) => builder.push(v)?,
                Err(e) => return Err(GpkgError::Sql(e)),
            }
        }
        Ok(())
    }

    fn finish(self) -> crate::error::Result<arrow_array::RecordBatch> {
        let primary_key = self
            .primary_key_builder
            .map(|mut builder| arrow_array::builder::ArrayBuilder::finish(&mut builder));
        let properties = self.builders.into_iter().map(|b| match b {
            AttributeArrayBuilder::Boolean(mut builder) => {
                arrow_array::builder::ArrayBuilder::finish(&mut builder)
            }
            AttributeArrayBuilder::Varchar(mut builder)
            | AttributeArrayBuilder::Other(mut builder) => {
                arrow_array::builder::ArrayBuilder::finish(&mut builder)
            }
            AttributeArrayBuilder::Double(mut builder) => {
                arrow_array::builder::ArrayBuilder::finish(&mut builder)
            }
            AttributeArrayBuilder::Integer(mut builder) => {
                arrow_array::builder::ArrayBuilder::finish(&mut builder)
            }
            AttributeArrayBuilder::Blob(mut builder) => {
                arrow_array::builder::ArrayBuilder::finish(&mut builder)
            }
        });
        let columns: Vec<ArrayRef> = primary_key.into_iter().chain(properties).collect();

        Ok(arrow_array::RecordBatch::try_new(self.schema_ref, columns)?)
    }
}

#[cfg(all(test, feature = "arrow"))]
mod tests {
    use super::ArrowGpkgAttributeReader;
    use crate::Result;
    use crate::error::GpkgError;
    use crate::gpkg::Gpkg;
    use crate::params;
    use crate::types::{ColumnSpec, ColumnType};
    use arrow_array::{Float64Array, Int64Array, RecordBatchReader, StringArray};
    use arrow_schema::{DataType, Field};

    #[test]
    fn rejects_zero_batch_size() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.create_attribute_table("observations", &[])?;
        assert!(matches!(
            ArrowGpkgAttributeReader::new(&gpkg, "observations", 0),
            Err(GpkgError::InvalidBatchSize)
        ));
        Ok(())
    }

    #[test]
    fn reads_attribute_table_as_record_batch() -> Result<()> {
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
        table.insert(params!["alpha", 10_i64])?;
        table.insert(params!["beta", 20_i64])?;

        let mut reader = ArrowGpkgAttributeReader::new(&gpkg, "observations", 100)?;
        let batch = reader.next().unwrap()?;

        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 2);

        let schema = batch.schema();
        assert_eq!(schema.field(0).name(), "name");
        assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(1).name(), "value");
        assert_eq!(schema.field(1).data_type(), &DataType::Int64);

        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alpha");
        assert_eq!(names.value(1), "beta");

        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), 10);
        assert_eq!(values.value(1), 20);

        Ok(())
    }

    #[test]
    fn reads_attribute_table_in_batches() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "value".to_string(),
            column_type: ColumnType::Integer,
        }];
        let table = gpkg.create_attribute_table("observations", &columns)?;
        for i in 0..5_i64 {
            table.insert(params![i])?;
        }

        for batch_size in 1..=6 {
            let mut batch_sizes = Vec::new();
            let mut values: Vec<i64> = Vec::new();
            for batch in ArrowGpkgAttributeReader::new(&gpkg, "observations", batch_size)? {
                let batch = batch?;
                batch_sizes.push(batch.num_rows());
                let array = batch.column(0).as_any().downcast_ref::<Int64Array>();
                values.extend(array.unwrap().values());
            }
            assert_eq!(values, [0, 1, 2, 3, 4]);
            assert_eq!(batch_sizes.len(), 5usize.div_ceil(batch_size as usize));
        }

        // Rows deleted between two batches don't shift the later ones.
        let mut reader = ArrowGpkgAttributeReader::new(&gpkg, "observations", 2)?;
        assert_eq!(reader.next().unwrap()?.num_rows(), 2);
        gpkg.conn
            .execute("DELETE FROM observations WHERE value < 2", [])?;
        assert_eq!(reader.next().unwrap()?.num_rows(), 2);
        assert_eq!(reader.next().unwrap()?.num_rows(), 1);
        assert!(reader.next().is_none());
        Ok(())
    }

    #[test]
    fn reads_columns_of_other_type_as_strings() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier)
             VALUES ('attrs', 'attributes', 'attrs');
             CREATE TABLE attrs (fid INTEGER PRIMARY KEY, extra JSON, size NUMERIC);
             INSERT INTO attrs (extra, size) VALUES (1, 1), (2.5, 2.5), ('text', NULL), (x'0A', 4);",
        )?;

        let mut reader = ArrowGpkgAttributeReader::new(&gpkg, "attrs", 10)?;
        let batch = reader.next().unwrap()?;
        let extra = batch.column(0).as_any().downcast_ref::<StringArray>();
        assert_eq!(
            extra.unwrap().iter().collect::<Vec<_>>(),
            [Some("1"), Some("2.5"), Some("text"), Some("0A")]
        );
        let size = batch.column(1).as_any().downcast_ref::<Float64Array>();
        assert_eq!(
            size.unwrap().iter().collect::<Vec<_>>(),
            [Some(1.0), Some(2.5), None, Some(4.0)]
        );
        Ok(())
    }

    #[test]
    fn with_primary_key_adds_it_as_the_first_column() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier)
             VALUES ('attrs', 'attributes', 'attrs');
             -- The key is not the first column of the table.
             CREATE TABLE attrs (name TEXT, code INTEGER PRIMARY KEY);
             INSERT INTO attrs VALUES ('a', -5), ('b', 10), ('c', 20);",
        )?;

        for batch_size in 1..=4 {
            let reader =
                ArrowGpkgAttributeReader::new(&gpkg, "attrs", batch_size)?.with_primary_key();
            let schema = reader.schema();
            assert_eq!(schema.field(0), &Field::new("code", DataType::Int64, false));
            assert_eq!(schema.field(1), &Field::new("name", DataType::Utf8, true));

            let mut ids: Vec<i64> = Vec::new();
            let mut names = Vec::new();
            for batch in reader {
                let batch = batch?;
                assert_eq!(batch.schema(), schema);
                let id = batch.column(0).as_any().downcast_ref::<Int64Array>();
                ids.extend(id.unwrap().values());
                let name = batch.column(1).as_any().downcast_ref::<StringArray>();
                names.extend(name.unwrap().iter().flatten().map(str::to_string));
            }
            assert_eq!(ids, [-5, 10, 20]);
            assert_eq!(names, ["a", "b", "c"]);
        }
        Ok(())
    }

    #[test]
    fn with_primary_key_rejects_non_integer_keys() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier)
             VALUES ('attrs', 'attributes', 'attrs');
             CREATE TABLE attrs (code TEXT PRIMARY KEY, name TEXT);
             INSERT INTO attrs VALUES ('x', 'a');",
        )?;

        let mut reader = ArrowGpkgAttributeReader::new(&gpkg, "attrs", 10)?;
        assert_eq!(reader.next().unwrap()?.num_columns(), 1);

        let mut reader = ArrowGpkgAttributeReader::new(&gpkg, "attrs", 10)?.with_primary_key();
        let err = reader.next().unwrap().expect_err("not an integer");
        let arrow_schema::ArrowError::ExternalError(err) = err else {
            panic!("{err:?}");
        };
        assert!(
            matches!(
                err.downcast_ref(),
                Some(GpkgError::NonIntegerPrimaryKey { column, .. }) if column == "code"
            ),
            "{err:?}"
        );
        Ok(())
    }
}
