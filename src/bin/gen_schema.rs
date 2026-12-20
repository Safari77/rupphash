use std::{fs, path::Path};

use rupphash::configs::generate_config_schema_json;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let json = generate_config_schema_json()?;
    let schema_dir = Path::new("schema");
    fs::create_dir_all(schema_dir)?;
    let output_path = schema_dir.join("config.schema.json");
    fs::write(&output_path, json)?;
    println!("Wrote {}", output_path.display());
    Ok(())
}
