```rust
use polars::prelude::*;
use rayon::prelude::*;
use zip::ZipArchive;
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use std::collections::HashMap;
use chrono::NaiveDate;

// ==========================================
// 🛠️ 고속 처리를 위해 리팩토링된 헬퍼 함수들
// ==========================================

fn rename_df_fast(df: DataFrame, rename_map: &[(String, String)]) -> Result<DataFrame, PolarsError> {
    let mut df = df;
    let schema: std::collections::HashSet<String> = df
        .get_column_names()
        .iter()
        .map(|name| name.to_string())
        .collect();

    // 1. Rename 매핑 빌드
    let renames: Vec<(&str, PlSmallStr)> = rename_map
        .iter()
        .filter(|(old_name, _)| schema.contains(old_name))
        .map(|(old_name, new_name)| (old_name.as_str(), PlSmallStr::from(new_name)))
        .collect();

    df.rename_many(renames.into_iter())?;

    // 2. [파이썬 방식 최적화] 누락된 열을 '단 하나의 표현식 리스트'로 모아서 단 한 번만 실행!
    let null_exprs: Vec<Expr> = rename_map
        .iter()
        .filter(|(old_name, _)| !schema.contains(old_name))
        .map(|(_, new_name)| lit("").cast(DataType::Null).alias(new_name))
        .collect();

    // 3. 열 순서 정렬 표현식도 한 번에 결합
    let target_column_order: Vec<Expr> = rename_map
        .iter()
        .map(|(_, new_name)| col(new_name))
        .collect();

    // 💡 단 한 번의 lazy 블록 안에서 모든 구조 변환을 끝내고 딱 한 번만 collect() 합니다.
    let mut lf = df.lazy();
    if !null_exprs.is_empty() {
        lf = lf.with_columns(null_exprs);
    }
    
    let reordered_df = lf.select(target_column_order).collect()?;
    
    // ❌ 개별 파일 수준에서의 rechunk_mut()는 과도한 병목이므로 과감히 제거합니다.
    Ok(reordered_df)
}

fn set_dtype_fast(
    df: DataFrame,
    dtype_map: &HashMap<String, DataType>,
) -> Result<DataFrame, PolarsError> {
    let schema: std::collections::HashSet<&str> = df
        .get_column_names()
        .iter()
        .map(|name| name.as_str())
        .collect();

    // [파이썬 방식 최적화] 모든 캐스팅 표현식을 단 하나의 Vec으로 결합하여 멀티스레드 병렬 가속 유도!
    let cast_exprs: Vec<Expr> = dtype_map
        .iter()
        .filter(|(tag, _)| schema.contains(&tag.as_str()))
        .map(|(tag, dtype)| col(tag.as_str()).cast(dtype.clone()))
        .collect();

    let mut lf = df.lazy();
    if !cast_exprs.is_empty() {
        lf = lf.with_columns(cast_exprs);
    }

    // 필터링까지 한 번에 묶어서 최종 collect 딱 한 번 수행!
    let casted_df = lf.filter(col("ds_timestamp").is_not_null()).collect()?;
    Ok(casted_df)
}

// ==========================================
// 🚀 메인 병렬 데이터 파이프라인 함수
// ==========================================

#[pyfunction]
pub fn load_csv_from_zips(
    config: &Bound<'_, PyAny>,
    dp_map: PyDataFrame,
) -> Result<PyDataFrame, JmError> {
    let start_time = Instant::now();
    let hnum: String = config.getattr("hnum")?.extract()?;
    let start: NaiveDate = config.getattr("start")?.extract()?;
    let end: NaiveDate = config.getattr("end")?.extract()?;
    let data_src: PathBuf = config.getattr("data_src")?.extract()?;

    let dp_df = dp_map.0;

    // 1. 모든 날짜의 Zip 파일 경로 고속 수집
    let mut all_zip_files = Vec::new();
    let mut current = start;
    let dt = chrono::TimeDelta::try_days(1).ok_or("Failed to create TimeDelta")?;

    while current <= end {
        let yyyy = current.format("%Y");
        let mm = current.format("%m");
        let dd = current.format("%d");
        let current_data_src = data_src.join(&hnum);

        let pattern = format!("{}/{yyyy}/{mm}/{dd}/*.zip", current_data_src.to_string_lossy());
        if let Ok(paths) = glob(&pattern) {
            all_zip_files.extend(paths.flatten());
        }
        current += dt;
    }

    if all_zip_files.is_empty() {
        return Ok(PyDataFrame(DataFrame::empty()));
    }

    // 2. 매핑 정보 생성 및 Arc 공유
    let rename_map = Arc::new(get_rename_map(&dp_df)?);
    let dtype_map = Arc::new(get_dtype_map(&dp_df)?);

    let null_strings = vec![
        PlSmallStr::from_static("null"),
        PlSmallStr::from_static("NULL"),
        PlSmallStr::from_static(""),
    ];
    let null_value_setting = NullValues::AllColumns(null_strings);

    // 3. Rayon 멀티스레드 병렬 처리 (Cursor 용량 최적화 적용)
    let dfs: Vec<DataFrame> = all_zip_files
        .into_par_iter()
        .filter_map(|path| {
            let file = File::open(&path).ok()?;
            let mut archive = ZipArchive::new(file).ok()?;
            let mut local_dfs = Vec::new();

            for i in 0..archive.len() {
                let mut inner_file = archive.by_index(i).ok()?;
                if !inner_file.name().to_lowercase().ends_with(".csv") {
                    continue;
                }

                // 크기를 미리 예약 지정하여 메모리 재할당 오버헤드를 원천 차단
                let mut buffer = Vec::with_capacity(inner_file.size() as usize);
                std::io::copy(&mut inner_file, &mut buffer).ok()?;
                let cursor = std::io::Cursor::new(buffer);

                let df_csv = CsvReadOptions::default()
                    .with_has_header(true)
                    .with_n_threads(Some(1))
                    .with_parse_options(CsvParseOptions::default().with_null_values(Some(null_value_setting.clone())))
                    .into_reader_with_file_handle(cursor)
                    .finish()
                    .ok()?;

                // 리팩토링된 초고속 버전 함수 호출
                let renamed_df = rename_df_fast(df_csv, &rename_map).ok()?;
                let processed_df = set_dtype_fast(renamed_df, &dtype_map).ok()?;

                local_dfs.push(processed_df);
            }

            if local_dfs.is_empty() {
                None
            } else {
                polars::functions::concat_df_diagonal(&local_dfs).ok()
            }
        })
        .collect();

    if dfs.is_empty() {
        return Ok(PyDataFrame(DataFrame::empty()));
    }

    // 4. 모든 파일 최종 대각 병합 및 딱 한 번만 rechunk 실행
    let mut final_df = polars::functions::concat_df_diagonal(&dfs)?;
    final_df.rechunk_mut();

    println!("Total Execution Time (Optimized Rust): {:.2} sec", start_time.elapsed().as_secs_f32());
    Ok(PyDataFrame(final_df))
}
```