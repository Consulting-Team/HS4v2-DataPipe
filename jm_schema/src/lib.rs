use pyo3::prelude::*;

/// A Python module implemented in Rust.
#[pymodule]
mod jm_schema {
    use chrono::NaiveDate;
    use glob::glob;
    use pyo3::exceptions::PyValueError;
    use pyo3::prelude::*;
    use pyo3::types::{PyDate, PyDict};
    use pyo3_polars::PyDataFrame;
    use rayon::prelude::*;
    use serde;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use zip::ZipArchive;

    #[derive(serde::Deserialize)]
    struct Config {
        hnum: String,
        start: NaiveDate,
        end: NaiveDate,
        dp_path: String,
        data_src: String,
    }

    /// Formats the sum of two numbers as string.
    #[pyfunction]
    fn sum_as_string(a: usize, b: usize) -> PyResult<String> {
        Ok((a + b).to_string())
    }

    #[pyfunction]
    fn load_csv_from_zips(config: &Bound<'_, PyAny>) -> PyResult<()> {
        // config 필드
        let hnum: String = config.getattr("hnum")?.extract()?;
        let start: NaiveDate = config.getattr("start")?.extract()?;
        let end: NaiveDate = config.getattr("end")?.extract()?;
        let dp_path: PathBuf = config.getattr("dp_path")?.extract()?;
        let mut data_src: PathBuf = config.getattr("data_src")?.extract()?;

        // 필드 출력
        // println!("hnum: {hnum}");
        // println!("start: {start}");
        // println!("end: {end}");
        // println!("dp_path: {}", dp_path.display());
        // println!("data_src: {}", data_src.display());

        // 시작 날짜 - 종료 날짜 루프 준비
        let dt = chrono::TimeDelta::try_days(1).ok_or(PyValueError::new_err(
            "Failed to create the TimeDelta of days 1.",
        ))?;
        let mut current = start;

        // 메인루프
        while current <= end {
            let yyyy = current.format("%Y");
            let mm = current.format("%m");
            let dd = current.format("%d");
            data_src = data_src.join(&hnum);

            // 데이터파일 목록 찾기
            let pattern = format!("{}/{yyyy}/{mm}/{dd}/*.zip", data_src.to_string_lossy(),);
            let paths = glob(&pattern).map_err(|e| PyValueError::new_err(e.to_string()))?;

            println!("Date: {current}");
            println!("data source {}", data_src.display());
            println!("pattern: {}", pattern);

            paths.into_iter().for_each(|path| {
                // println!("{}", path?);
                match path {
                    Ok(path) => println!("{:?}", path.display()),
                    Err(e) => println!("{:?}", e),
                }
            });

            current += dt;
        }

        Ok(())
    }
}
