use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, Field, Schema, SchemaRef};
use geoarrow_schema::WkbType;

use super::array_builder::{ArrayBuilder, column_spec_to_field};
use crate::error::Result;
use crate::gpkg::{PagedQuery, read_value};
use crate::{ColumnSpec, ColumnType};

/// Reads the rows of a table as `RecordBatch`es. This is the common part of
/// [`ArrowGpkgReader`][crate::ArrowGpkgReader] and
/// [`ArrowGpkgAttributeReader`][crate::ArrowGpkgAttributeReader].
pub(super) struct BatchReader<'a> {
    query: PagedQuery<'a>,
    /// The columns of the record batches. The first one is the primary key.
    columns: Vec<BatchColumn>,
    /// The type of the geometry columns. `None` for a table without geometries.
    wkb_type: Option<WkbType>,
    end_or_invalid_state: bool,
    schema_ref: SchemaRef,
}

struct BatchColumn {
    spec: ColumnSpec,
    /// The position of the column in the result of the query.
    row_index: usize,
}

impl<'a> BatchReader<'a> {
    /// `geometry` is the name and the type of the geometry column, if the table has one.
    ///
    /// `query` must return the geometry column (if any), the primary key, and the property
    /// columns, in this order. In the record batches, the geometry column is the last one.
    pub(super) fn new(
        query: PagedQuery<'a>,
        primary_key: &ColumnSpec,
        property_columns: &[ColumnSpec],
        geometry: Option<(&str, WkbType)>,
    ) -> Self {
        let primary_key_index = usize::from(geometry.is_some());
        let mut columns: Vec<BatchColumn> =
            std::iter::once(super::primary_key_to_read(primary_key))
                .chain(property_columns.iter().cloned())
                .enumerate()
                .map(|(i, spec)| BatchColumn {
                    spec,
                    row_index: primary_key_index + i,
                })
                .collect();
        let (geometry_column, wkb_type) = geometry.unzip();
        if let Some(name) = geometry_column {
            columns.push(BatchColumn {
                spec: ColumnSpec {
                    name: name.to_string(),
                    column_type: ColumnType::Geometry,
                },
                row_index: 0,
            });
        }

        let mut fields: Vec<Field> = columns
            .iter()
            .map(|column| column_spec_to_field(&column.spec, wkb_type.as_ref()))
            .collect();
        super::mark_primary_key(&mut fields[0]);

        Self {
            query,
            columns,
            wkb_type,
            end_or_invalid_state: false,
            schema_ref: Arc::new(Schema::new(fields)),
        }
    }

    pub(super) fn schema(&self) -> SchemaRef {
        self.schema_ref.clone()
    }

    /// Read the current batch, and move to the next one if the batch is full.
    fn read_batch(&mut self) -> Result<RecordBatch> {
        let batch_size = self.query.page_size();
        let mut builders: Vec<ArrayBuilder> = self
            .columns
            .iter()
            .map(|column| {
                ArrayBuilder::new(column.spec.column_type, self.wkb_type.as_ref(), batch_size)
            })
            .collect();
        let mut n_rows = 0;
        let mut last_key = None;
        self.query.for_each_row(|row| {
            for (column, builder) in self.columns.iter().zip(&mut builders) {
                builder.push(&column.spec.name, read_value(row, column.row_index)?)?;
            }
            n_rows += 1;
            // Only a full batch is followed by another one.
            if n_rows == batch_size {
                last_key = Some(super::non_null_primary_key(row, self.columns[0].row_index)?);
            }
            Ok(())
        })?;

        if let Some(key) = last_key {
            self.query.advance(key);
        }

        let arrays = builders.into_iter().map(ArrayBuilder::finish).collect();
        Ok(RecordBatch::try_new(self.schema_ref.clone(), arrays)?)
    }
}

impl Iterator for BatchReader<'_> {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.end_or_invalid_state {
            return None;
        }

        let batch = match self.read_batch() {
            Ok(batch) => batch,
            Err(e) => {
                // I don't know in what case some error happens, but I bet it's unrecoverable.
                self.end_or_invalid_state = true;
                return Some(Err(e.into()));
            }
        };

        // If the result is less than the batch size, it means it reached the end.
        let result_size = batch.num_rows();
        if result_size < self.query.page_size() {
            self.end_or_invalid_state = true;
            if result_size == 0 {
                return None;
            }
        }

        Some(Ok(batch))
    }
}

#[cfg(test)]
mod tests {
    use crate::gpkg::{assert_corrupt, corrupt_to_loop, create_points};
    use crate::{
        ArrowGpkgAttributeReader, ArrowGpkgReader, ColumnSpec, ColumnType, Gpkg, GpkgError, Result,
        Value,
    };
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::ArrowError;

    const BATCH_SIZE: u32 = 2;

    /// The reader must return a full batch, an error, and then nothing.
    fn assert_ends_with_corrupt_error(
        mut reader: impl Iterator<Item = std::result::Result<RecordBatch, ArrowError>>,
    ) -> Result<()> {
        assert_eq!(reader.next().unwrap()?.num_rows(), BATCH_SIZE as usize);
        // Without the check, the iteration would never end.
        let ArrowError::ExternalError(error) = reader.next().unwrap().unwrap_err() else {
            panic!("unexpected error");
        };
        assert_corrupt(error.downcast_ref::<GpkgError>().unwrap());
        assert!(reader.next().is_none());
        Ok(())
    }

    #[test]
    fn layer_reader_ends_with_error_if_keys_are_out_of_order() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        create_points(&gpkg, &[1, 2, 3, 4, 5, 6])?;
        let gpkg = corrupt_to_loop(&gpkg, "points")?;

        assert_ends_with_corrupt_error(ArrowGpkgReader::new(&gpkg, "points", BATCH_SIZE)?)
    }

    /// Create an attribute table `attrs` with a text primary key.
    fn create_text_key_table(key_type: &str, keys: &[&str]) -> Result<Gpkg> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(&format!(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier)
             VALUES ('attrs', 'attributes', 'attrs');
             CREATE TABLE attrs (code {key_type} PRIMARY KEY);"
        ))?;
        for key in keys {
            gpkg.conn
                .execute("INSERT INTO attrs (code) VALUES (?1)", [key])?;
        }
        Ok(gpkg)
    }

    #[test]
    fn attribute_reader_ends_with_error_if_text_keys_are_out_of_order() -> Result<()> {
        let gpkg = create_text_key_table("TEXT", &["a", "b", "c", "d", "e", "f"])?;
        // The rows are read in the order of the index of the primary key.
        let gpkg = corrupt_to_loop(&gpkg, "sqlite_autoindex_attrs_1")?;

        assert_ends_with_corrupt_error(ArrowGpkgAttributeReader::new(&gpkg, "attrs", BATCH_SIZE)?)
    }

    #[test]
    fn reads_as_many_columns_as_sqlite_allows() -> Result<()> {
        // SQLite allows 2000 columns, both in a table and in a result set.
        let columns: Vec<ColumnSpec> = (0..2000 - 1)
            .map(|i| ColumnSpec {
                name: format!("c{i}"),
                column_type: ColumnType::Integer,
            })
            .collect();
        let gpkg = Gpkg::open_in_memory()?;
        let table = gpkg.create_attribute_table("attrs", &columns)?;
        for i in 0..3 {
            table.insert(&vec![Value::Integer(i); columns.len()])?;
        }

        let mut n_rows = 0;
        for batch in ArrowGpkgAttributeReader::new(&gpkg, "attrs", BATCH_SIZE)? {
            let batch = batch?;
            assert_eq!(batch.num_columns(), 2000);
            n_rows += batch.num_rows();
        }
        assert_eq!(n_rows, 3);
        Ok(())
    }

    #[test]
    fn order_of_keys_follows_the_collation() -> Result<()> {
        // In the order of the bytes, "B" comes before "a".
        let gpkg = create_text_key_table("TEXT COLLATE NOCASE", &["a", "B", "c", "D"])?;

        let mut keys = Vec::new();
        for batch in ArrowGpkgAttributeReader::new(&gpkg, "attrs", 1)? {
            let batch = batch?;
            let column = batch.column(0).as_any().downcast_ref::<StringArray>();
            keys.extend(column.unwrap().iter().flatten().map(str::to_string));
        }
        assert_eq!(keys, ["a", "B", "c", "D"]);
        Ok(())
    }
}
