"""
병렬 파일 읽기 테스트
"""

import polars as pl
from zipfile import ZipFile
from glob import glob
from concurrent.futures import ThreadPoolExecutor
from jm_schema import sum_as_string


def read_csv(path: str) -> pl.DataFrame | None:
    zip_file = ZipFile(path)

    df = None
    for csv in zip_file.filelist:
        fname = csv.filename
        df = pl.read_csv(zip_file.open(fname))

    return df


def main():
    path = "/home/h1007185/sftp/export/H2564/2026/05/26"
    pattern = f"{path}/*.zip"

    files = glob(pattern)

    with ThreadPoolExecutor(max_workers=16) as executor:
        results = list(executor.map(read_csv, files))

    # final_df = pl.concat(results, how="diagonal")

    # print(final_df)
    print(f"Number of df: {len(results)}")

    return


if __name__ == "__main__":
    print("program started")

    main()

    # pyo3 테스트
    result = sum_as_string(5, 3)
    print(result)

    print("program ended")
