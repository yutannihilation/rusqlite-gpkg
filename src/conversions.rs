use crate::error::GpkgError;
use crate::types::{ColumnType, GeometryTypeSpec};

#[inline]
pub(crate) fn geometry_type_to_str(geometry_type: GeometryTypeSpec) -> &'static str {
    let geometry_type = match geometry_type {
        GeometryTypeSpec::Any => return "GEOMETRY",
        GeometryTypeSpec::Only(geometry_type) => geometry_type,
    };
    match geometry_type {
        wkb::reader::GeometryType::GeometryCollection => "GEOMETRYCOLLECTION",
        wkb::reader::GeometryType::Point => "POINT",
        wkb::reader::GeometryType::LineString => "LINESTRING",
        wkb::reader::GeometryType::Polygon => "POLYGON",
        wkb::reader::GeometryType::MultiPoint => "MULTIPOINT",
        wkb::reader::GeometryType::MultiLineString => "MULTILINESTRING",
        wkb::reader::GeometryType::MultiPolygon => "MULTIPOLYGON",
        _ => unreachable!(),
    }
}

#[inline]
pub(crate) fn geometry_type_from_str(
    geometry_type_str: &str,
) -> Result<GeometryTypeSpec, GpkgError> {
    let s = geometry_type_str;
    let geometry_type = if s.eq_ignore_ascii_case("GEOMETRY") {
        return Ok(GeometryTypeSpec::Any);
    } else if s.eq_ignore_ascii_case("GEOMETRYCOLLECTION") {
        wkb::reader::GeometryType::GeometryCollection
    } else if s.eq_ignore_ascii_case("POINT") {
        wkb::reader::GeometryType::Point
    } else if s.eq_ignore_ascii_case("LINESTRING") {
        wkb::reader::GeometryType::LineString
    } else if s.eq_ignore_ascii_case("POLYGON") {
        wkb::reader::GeometryType::Polygon
    } else if s.eq_ignore_ascii_case("MULTIPOINT") {
        wkb::reader::GeometryType::MultiPoint
    } else if s.eq_ignore_ascii_case("MULTILINESTRING") {
        wkb::reader::GeometryType::MultiLineString
    } else if s.eq_ignore_ascii_case("MULTIPOLYGON") {
        wkb::reader::GeometryType::MultiPolygon
    } else {
        return Err(GpkgError::UnsupportedGeometryType(
            geometry_type_str.to_string(),
        ));
    };
    Ok(GeometryTypeSpec::Only(geometry_type))
}

/// The declared type for a new column. `None` for `ColumnType::Other`, which has
/// no corresponding GeoPackage type.
#[inline]
pub(crate) fn column_type_to_str(column_type: ColumnType) -> Option<&'static str> {
    let s = match column_type {
        ColumnType::Integer => "INTEGER",
        ColumnType::Double => "DOUBLE",
        ColumnType::Varchar => "TEXT",
        ColumnType::Boolean => "BOOLEAN",
        ColumnType::Geometry => "GEOMETRY",
        ColumnType::Blob => "BLOB",
        ColumnType::Date => "DATE",
        ColumnType::Datetime => "DATETIME",
        ColumnType::Other => return None,
    };
    Some(s)
}

/// Map a declared type to a column type. Any string is a valid type in SQLite,
/// so a type that GeoPackage does not define is not an error.
///
/// Apart from the types to which GeoPackage gives a meaning of their own, this
/// follows the rules with which SQLite determines the type affinity. Only the
/// affinities that tell what the values are get a type of their own: a column
/// of NUMERIC affinity (e.g. `JSON` or `TIMESTAMP`), or one without a declared
/// type, commonly holds text as well as numbers.
///
/// cf. <https://www.geopackage.org/spec140/index.html#_sqlite_container> and
/// <https://www.sqlite.org/datatype3.html#determination_of_column_affinity>
pub(crate) fn column_type_from_str(column_type_str: &str) -> ColumnType {
    // Split off type arguments, if any
    let s = match column_type_str.split_once('(') {
        Some((prefix, _)) => prefix,
        None => column_type_str,
    }
    .trim()
    .to_ascii_uppercase();
    let contains_any = |names: &[&str]| names.iter().any(|name| s.contains(name));

    // The order matters: `POINT` contains `INT`, and SQLite applies its rules
    // in this order.
    match s.as_str() {
        "BOOLEAN" => ColumnType::Boolean,
        "DATE" => ColumnType::Date,
        "DATETIME" => ColumnType::Datetime,
        "GEOMETRY" | "POINT" | "LINESTRING" | "POLYGON" | "MULTIPOINT" | "MULTILINESTRING"
        | "MULTIPOLYGON" | "GEOMETRYCOLLECTION" => ColumnType::Geometry,
        _ if s.contains("INT") => ColumnType::Integer,
        _ if contains_any(&["CHAR", "CLOB", "TEXT"]) => ColumnType::Varchar,
        _ if s.contains("BLOB") => ColumnType::Blob,
        _ if contains_any(&["REAL", "FLOA", "DOUB"]) => ColumnType::Double,
        _ => ColumnType::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::column_type_from_str;
    use crate::types::ColumnType;

    #[test]
    fn column_type_from_str_ignores_type_arguments() {
        let column_type_str = "TEXT(120)";
        let result = column_type_from_str(column_type_str);
        assert_eq!(result, ColumnType::Varchar);
    }

    #[test]
    fn column_type_from_str_maps_geopackage_types() {
        for (column_type_str, expected) in [
            ("BOOLEAN", ColumnType::Boolean),
            ("TINYINT", ColumnType::Integer),
            ("SMALLINT", ColumnType::Integer),
            ("MEDIUMINT", ColumnType::Integer),
            ("INT", ColumnType::Integer),
            ("INTEGER", ColumnType::Integer),
            ("FLOAT", ColumnType::Double),
            ("DOUBLE", ColumnType::Double),
            ("REAL", ColumnType::Double),
            ("TEXT", ColumnType::Varchar),
            ("BLOB", ColumnType::Blob),
            ("DATE", ColumnType::Date),
            ("datetime", ColumnType::Datetime),
            ("POINT", ColumnType::Geometry),
            ("MultiPoint", ColumnType::Geometry),
        ] {
            assert_eq!(
                column_type_from_str(column_type_str),
                expected,
                "{column_type_str:?}"
            );
        }
    }

    #[test]
    fn column_type_from_str_maps_types_unknown_to_geopackage() {
        for (column_type_str, expected) in [
            ("BIGINT", ColumnType::Integer),
            ("int8", ColumnType::Integer),
            ("UNSIGNED BIG INT", ColumnType::Integer),
            ("VARCHAR(10)", ColumnType::Varchar),
            ("TEXT (10)", ColumnType::Varchar),
            ("character varying", ColumnType::Varchar),
            ("DOUBLE PRECISION", ColumnType::Double),
            ("LONGBLOB", ColumnType::Blob),
            ("NUMERIC", ColumnType::Other),
            ("DECIMAL(10, 2)", ColumnType::Other),
            ("TIMESTAMP", ColumnType::Other),
            ("JSON", ColumnType::Other),
            ("", ColumnType::Other),
        ] {
            assert_eq!(
                column_type_from_str(column_type_str),
                expected,
                "{column_type_str:?}"
            );
        }
    }
}
