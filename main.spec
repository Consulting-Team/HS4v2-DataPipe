# -*- mode: python ; coding: utf-8 -*-
import os
import sys
import shutil

VERSION = "1.0.0"
APP_NAME = f"HS4v2_datapipe_v{VERSION}"

a = Analysis(
    ['main.py'],
    pathex=[],
    binaries=[],
    datas=[],
    hiddenimports=[],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[],
    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name=APP_NAME,
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    upx_exclude=[],
    runtime_tmpdir=None,
    console=True,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
)

def copy_resources(target_path: str, source_path: str):
    if os.path.exists(source_path):
        # 디렉토리 복사
        if os.path.isdir(source_path):
            # 기존 타겟 폴더가 존재할 경우 삭제
            if os.path.exists(target_path):
                shutil.rmtree(target_path)
            shutil.copytree(source_path, target_path)
            print(f"Directory '{source_path}' was copied to '{target_path}'.")
        # 파일 복사
        else:
            shutil.copy2(source_path, target_path)
            print(f"'{source_path}' was copied to '{target_path}'.")

    else:
        print(f"'{source_path}' does not exists. End the program with exit code 0")
        sys.exit(0)

print("\n")
print("Copy resources")

# 리소스폴더 복사
target_path = "dist/resources"
source_path = "resources"
copy_resources(target_path, source_path)

# 리소스파일 복사
target_path = "dist/resources/.env"
source_path = ".env"
copy_resources(target_path, source_path)
