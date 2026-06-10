#![allow(non_snake_case)]
mod error;
mod schema;

use mimalloc::MiMalloc;
use pyo3::prelude::*;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// A Python module implemented in Rust.
#[pymodule]
mod jm_schema {
    use super::*;

    #[pymodule_export]
    use schema::load_csv_from_zips;

    #[pymodule_export]
    use schema::parse_dp;
}
