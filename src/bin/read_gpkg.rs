use rusqlite_gpkg::{Gpkg, Value};
use wkt::to_wkt::write_geometry;

fn main() {
    if let Err(err) = run() {
        eprintln!("read_gpkg failed: {err}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("Usage: read_gpkg <path-to-gpkg>")?;
    let gpkg = Gpkg::open_read_only(path)?;
    let layers = gpkg.list_layers()?;

    let mut rv = Ok(());

    for layer_name in layers {
        if let Err(err) = dump_layer(&gpkg, &layer_name) {
            eprintln!("error dumping layer: {layer_name}: {err}");
            rv = Err("error dumping one or more layers".into());
        }
    }

    rv
}

fn dump_layer(gpkg: &Gpkg, layer_name: &str) -> Result<(), Box<dyn std::error::Error>> {
    println!("layer: {layer_name}");

    let layer = gpkg.get_layer(layer_name)?;

    for (row_idx, feature) in layer.features()?.into_iter().enumerate() {
        let mut values = Vec::with_capacity(layer.property_columns.len() + 1);
        let wkb = feature.geometry()?;
        let mut wkt = String::new();
        write_geometry(&mut wkt, &wkb)?;
        values.push(format!("{}={wkt}", layer.geometry_column));

        for column in &layer.property_columns {
            let value = feature.property(&column.name).unwrap_or(Value::Null);
            values.push(format!("{}={}", column.name, format_value(&value)));
        }

        println!("  row {}: {}", row_idx, values.join(", "));
    }

    Ok(())
}

fn format_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Integer(value) => value.to_string(),
        Value::Real(value) => value.to_string(),
        Value::Text(value) => value.clone(),
        Value::Blob(value) | Value::Geometry(value) => format!("{value:?}"),
    }
}
