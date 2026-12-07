//! Print experimental ClickHouse view DDL outside the product contract.

use boring_cdc::article4_views::{generate_current_views, read_capture_schema};
use boring_cdc::m1_config::Table;
use serde::Deserialize;
use std::{env, fs, path::Path};

#[derive(Deserialize)]
struct ViewConfig {
    tables: Vec<Table>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let [config, state] = args.as_slice() else {
        return Err("usage: article4_views <boring-cdc.toml> <state.sqlite>".into());
    };
    let config: ViewConfig = toml::from_str(&fs::read_to_string(config)?)
        .map_err(|_| "cannot read [[tables]] from the TOML configuration")?;
    let capture = read_capture_schema(Path::new(state))?;
    let sql = generate_current_views(&config.tables, &capture)?;
    print!("{sql}");
    Ok(())
}
