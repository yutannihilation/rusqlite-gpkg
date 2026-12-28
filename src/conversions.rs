use crate::types::{ColumnType, GeometryTypeSpec};
use wkb::reader::GeometryType;

/// The geometry type name for a new layer. `None` for `GeometryTypeSpec::Other`,
/// which does not tell the name.
#[inline]
pub(crate) fn geometry_type_to_str(geometry_type: GeometryTypeSpec) -> Option<&'static str> {
    let geometry_type = match geometry_type {
        GeometryTypeSpec::Any => return Some("GEOMETRY"),
        GeometryTypeSpec::Only(geometry_type) => geometry_type,
        GeometryTypeSpec::Other => return None,
    };
    let s = match geometry_type {
        GeometryType::GeometryCollection => "GEOMETRYCOLLECTION",
        GeometryType::Point => "POINT",
        GeometryType::LineString => "LINESTRING",
        GeometryType::Polygon => "POLYGON",
        GeometryType::MultiPoint => "MULTIPOINT",
        GeometryType::MultiLineString => "MULTILINESTRING",
        GeometryType::MultiPolygon => "MULTIPOLYGON",
        _ => unreachable!(),
    };
    Some(s)
}

/// Map a geometry type name to a geometry type. An unknown one is not an error,
/// because the properties of the layer can be read regardless.
#[inline]
pub(crate) fn geometry_type_from_str(geometry_type_str: &str) -> GeometryTypeSpec {
    let geometry_type = match geometry_type_str.to_ascii_uppercase().as_str() {
        "GEOMETRY" => return GeometryTypeSpec::Any,
        "GEOMETRYCOLLECTION" => GeometryType::GeometryCollection,
        "POINT" => GeometryType::Point,
        "LINESTRING" => GeometryType::LineString,
        "POLYGON" => GeometryType::Polygon,
        "MULTIPOINT" => GeometryType::MultiPoint,
        "MULTILINESTRING" => GeometryType::MultiLineString,
        "MULTIPOLYGON" => GeometryType::MultiPolygon,
        _ => return GeometryTypeSpec::Other,
    };
    GeometryTypeSpec::Only(geometry_type)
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
/// Apart from the types that are matched by name, this follows the rules with
/// which SQLite determines the type affinity. An affinity does not always tell
/// what the values are: a column of NUMERIC affinity (e.g. `JSON` or
/// `TIMESTAMP`), or one without a declared type, commonly holds text as well as
/// numbers. Such a column is `ColumnType::Other`.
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

    // The order matters: SQLite applies its rules in this order.
    match s.as_str() {
        "BOOLEAN" | "BOOL" => ColumnType::Boolean,
        "DATE" => ColumnType::Date,
        "DATETIME" => ColumnType::Datetime,
        "GEOMETRY" | "POINT" | "LINESTRING" | "POLYGON" | "MULTIPOINT" | "MULTILINESTRING"
        | "MULTIPOLYGON" | "GEOMETRYCOLLECTION" => ColumnType::Geometry,
        "TINYINT" | "SMALLINT" | "MEDIUMINT" | "INT" | "INTEGER" | "BIGINT" | "INT2" | "INT4"
        | "INT8" | "INT16" | "INT32" | "INT64" | "BIG INT" | "UNSIGNED BIG INT" => {
            ColumnType::Integer
        }
        // The values can be integers too, which convert to `f64`.
        "NUMERIC" | "DECIMAL" => ColumnType::Double,
        // INTEGER affinity, but the name can also be e.g. `INTERVAL`, `POINTZ`,
        // or `FLOATING POINT`, whose values are not integers.
        _ if s.contains("INT") => ColumnType::Other,
        _ if contains_any(&["CHAR", "CLOB", "TEXT"]) => ColumnType::Varchar,
        _ if s.contains("BLOB") => ColumnType::Blob,
        _ if contains_any(&["REAL", "FLOA", "DOUB"]) => ColumnType::Double,
        _ => ColumnType::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::{column_type_from_str, geometry_type_from_str, geometry_type_to_str};
    use crate::types::{ColumnType, GeometryTypeSpec};

    #[test]
    fn geometry_type_names_roundtrip() {
        for name in [
            "GEOMETRY",
            "GEOMETRYCOLLECTION",
            "POINT",
            "LINESTRING",
            "POLYGON",
            "MULTIPOINT",
            "MULTILINESTRING",
            "MULTIPOLYGON",
        ] {
            let geometry_type = geometry_type_from_str(&name.to_ascii_lowercase());
            assert_eq!(geometry_type_to_str(geometry_type), Some(name));
        }
        for name in ["MULTISURFACE", "CURVE", "TIN", ""] {
            let geometry_type = geometry_type_from_str(name);
            assert_eq!(geometry_type, GeometryTypeSpec::Other, "{name:?}");
            assert_eq!(geometry_type_to_str(geometry_type), None);
        }
    }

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
            ("bool", ColumnType::Boolean),
            ("NUMERIC", ColumnType::Double),
            ("DECIMAL(10, 2)", ColumnType::Double),
            ("INTERVAL", ColumnType::Other),
            ("POINTZ", ColumnType::Other),
            ("FLOATING POINT", ColumnType::Other),
            ("CHARINT", ColumnType::Other),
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
