use arrow_array::RecordBatchReader;
use arrow_schema::SchemaRef;

use super::batch_reader::BatchReader;
use crate::{
    Gpkg,
    gpkg::{PageKey, PagedQuery},
    ogc_sql::sql_select_attribute_rows,
    types::select_columns,
};

/// Iterator that yields Arrow `RecordBatch`es from a GeoPackage attribute table.
///
/// This is the attribute-table counterpart of [`ArrowGpkgReader`][crate::ArrowGpkgReader].
/// The schema contains only the primary key and the property columns (no geometry).
pub struct ArrowGpkgAttributeReader<'a> {
    inner: BatchReader<'a>,
}

impl<'a> ArrowGpkgAttributeReader<'a> {
    /// Create a new Arrow reader for an attribute table.
    ///
    /// `batch_size` must be greater than zero.
    pub fn new(gpkg: &'a Gpkg, table_name: &str, batch_size: u32) -> crate::error::Result<Self> {
        Self::open(gpkg, table_name, None, batch_size)
    }

    /// Create a new Arrow reader for an attribute table that reads only the given
    /// property columns.
    ///
    /// The schema has the primary key, followed by these columns in the given
    /// order. The other columns are not read from the database. This returns
    /// [`GpkgError::MissingProperty`](crate::GpkgError::MissingProperty) if there is no property column of a given
    /// name.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::{ArrowGpkgAttributeReader, Gpkg};
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let columns = ["name", "value"];
    /// for batch in ArrowGpkgAttributeReader::new_with_columns(&gpkg, "observations", &columns, 1024)? {
    ///     println!("rows = {}", batch?.num_rows());
    /// }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn new_with_columns(
        gpkg: &'a Gpkg,
        table_name: &str,
        columns: &[&str],
        batch_size: u32,
    ) -> crate::error::Result<Self> {
        Self::open(gpkg, table_name, Some(columns), batch_size)
    }

    /// `columns` is `None` to read all the property columns.
    fn open(
        gpkg: &'a Gpkg,
        table_name: &str,
        columns: Option<&[&str]>,
        batch_size: u32,
    ) -> crate::error::Result<Self> {
        let table = gpkg.get_attribute_table(table_name)?;
        let property_columns = match columns {
            Some(columns) => select_columns(table.property_columns(), columns)?,
            None => table.property_columns().to_vec(),
        };
        let key = PageKey {
            table_name: table.table_name(),
            column_name: table.primary_key_column(),
            row_index: 0,
        };
        let query = PagedQuery::new(&gpkg.conn, batch_size, key, |range| {
            sql_select_attribute_rows(
                table.table_name(),
                table.primary_key_column(),
                property_columns.iter().map(|spec| spec.name.as_str()),
                range,
            )
        })?;

        Ok(Self {
            inner: BatchReader::new(query, table.primary_key(), &property_columns, None),
        })
    }
}

impl<'a> Iterator for ArrowGpkgAttributeReader<'a> {
    type Item = Result<arrow_array::RecordBatch, arrow_schema::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

impl<'a> RecordBatchReader for ArrowGpkgAttributeReader<'a> {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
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
    use arrow_array::{Float64Array, Int64Array, StringArray};
    use arrow_schema::DataType;

    #[test]
    fn returns_error_for_invalid_utf8() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = [ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];
        gpkg.create_attribute_table("t", &columns)?;
        gpkg.conn
            .execute("INSERT INTO t (name) VALUES (CAST(X'FF' AS TEXT))", [])?;

        let mut reader = ArrowGpkgAttributeReader::new(&gpkg, "t", 10)?;
        let error = reader.next().expect("an item").unwrap_err();
        assert!(error.to_string().contains("utf-8"), "{error}");
        // The error ends the iterator.
        assert!(reader.next().is_none());
        Ok(())
    }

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
        assert_eq!(batch.num_columns(), 3);

        let schema = batch.schema();
        assert_eq!(schema.field(1).name(), "name");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(2).name(), "value");
        assert_eq!(schema.field(2).data_type(), &DataType::Int64);

        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alpha");
        assert_eq!(names.value(1), "beta");

        let values = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), 10);
        assert_eq!(values.value(1), 20);

        Ok(())
    }

    #[test]
    fn reads_only_the_selected_columns() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = ["a", "b", "c"].map(|name| ColumnSpec {
            name: name.to_string(),
            column_type: ColumnType::Integer,
        });
        let table = gpkg.create_attribute_table("observations", &columns)?;
        for i in 0..3_i64 {
            table.insert(params![i, i + 10, i + 20])?;
        }

        let mut rows = Vec::new();
        for batch in
            ArrowGpkgAttributeReader::new_with_columns(&gpkg, "observations", &["c", "a"], 2)?
        {
            let batch = batch?;
            let schema = batch.schema();
            assert_eq!(schema.field(0).name(), "fid");
            assert_eq!(schema.field(1).name(), "c");
            assert_eq!(schema.field(2).name(), "a");
            assert_eq!(batch.num_columns(), 3);
            let column = |i: usize| {
                let array = batch.column(i).as_any().downcast_ref::<Int64Array>();
                array.unwrap().values().to_vec()
            };
            rows.extend(column(1).into_iter().zip(column(2)));
        }
        assert_eq!(rows, [(20, 0), (21, 1), (22, 2)]);

        // Only the primary key
        let mut reader =
            ArrowGpkgAttributeReader::new_with_columns(&gpkg, "observations", &[], 10)?;
        let batch = reader.next().unwrap()?;
        assert_eq!(batch.num_columns(), 1);
        let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
        assert_eq!(ids.unwrap().values(), &[1, 2, 3]);

        assert!(matches!(
            ArrowGpkgAttributeReader::new_with_columns(&gpkg, "observations", &["d"], 2),
            Err(GpkgError::MissingProperty { property }) if property == "d"
        ));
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
                let array = batch.column(1).as_any().downcast_ref::<Int64Array>();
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
        let extra = batch.column(1).as_any().downcast_ref::<StringArray>();
        assert_eq!(
            extra.unwrap().iter().collect::<Vec<_>>(),
            [Some("1"), Some("2.5"), Some("text"), Some("0A")]
        );
        let size = batch.column(2).as_any().downcast_ref::<Float64Array>();
        assert_eq!(
            size.unwrap().iter().collect::<Vec<_>>(),
            [Some(1.0), Some(2.5), None, Some(4.0)]
        );
        Ok(())
    }
}
