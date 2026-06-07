#![allow(non_snake_case)]
mod schema;
mod error;

use pyo3::prelude::*;

/// A Python module implemented in Rust.
#[pymodule]
mod jm_schema {
    use super::*;

    #[pymodule_export]
    use schema::load_csv_from_zips;

    #[pymodule_export]
    use schema::parse_dp;
}
