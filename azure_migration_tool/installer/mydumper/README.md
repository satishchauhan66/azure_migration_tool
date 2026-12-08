# MyDumper / MyLoader (Windows)

Official [MyDumper](https://github.com/mydumper/mydumper) releases are Linux packages only. For Windows setup bundling, place portable binaries here before building the installer:

- `mydumper.exe`
- `myloader.exe`

Required MariaDB client DLLs are copied automatically by `download_mydumper.ps1` from `installer/mariadb_client`.

## Obtain exes

1. **Internal ZIP** — set one line in `installer/mydumper_windows.url` or env `AMT_MYDUMPER_WINDOWS_ZIP_URL`, then run `download_mydumper.ps1`.
2. **MSYS2** — install mydumper in MSYS2 MinGW; re-run `download_mydumper.ps1`.
3. **Copy manually** into this folder after building on a dev machine.

## Build setup

```powershell
.\installer\download_mariadb_client.ps1
.\installer\download_mydumper.ps1 -AllowPartial
.\installer\build_installer.ps1 -BuildExe
```

When both exes exist here, NSIS installs them to `$INSTDIR\tools\mydumper\`.