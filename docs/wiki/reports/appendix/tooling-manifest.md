# Tooling & Dependencies Manifest (Appendix Module)

Records the tools and the software a report was made with, so that a reader can trace which programs touched the evidence and which build produced the report.

## Purpose
- Name the SurfSifter version and the date of the report.
- List the external programs the extractions started on this evidence, with version and path.
- Identify the software bill of materials (SBOM) and the license list of the build by their SHA-256.

## Inputs
- The `process_log` of the evidence: the rows of external program calls. Since #126 every call of `fls`, `bulk_extractor` and `swiftbeaver` has one, and in a case made by an earlier version also every call of `foremost`, `scalpel`, `ewfmount` and `fusermount` (the programs of the removed extractors Foremost Carver, Scalpel and Browser Carver), which the appendix lists as before; Firefox Cache has one row per run for its `icat` calls (#120).
- The files shipped with the application: `pyproject.toml`, `dist/sbom.json`, `dist/THIRD_PARTY_LICENSES.md` and `vendor/`. In a release build these are inside the executable; from source, `dist/` exists after `bash scripts/gen-sbom.sh`.

Nothing is fetched from the network and no program is started while the report is made.

## Filters and controls
- **Detail level**:
  - *Summary* (default): version, report date, external programs, SBOM and license list.
  - *Top-level dependencies*: adds the direct dependencies of the program.
  - *Full (SBOM components)*: also adds the components of the SBOM.
- **Include environment** (off by default): the operating system, machine and Python version of the workstation that made the report, not of the one that ran the extractions.
- **Include vendored files** (on by default): the folders under `vendor/` that hold files (for example the bundled SleuthKit programs), with the number of files and their names. Only the presence is shown; no file is read.

## Output
- **Application**: SurfSifter, the version that made the report, and the report date (the date shown in the page footer).
- **External programs**: one row per tool, version and path, with:
  - the number of calls (the `icat` row of Firefox Cache counts every call of its run);
  - how the last call ended: its status and exit code, or *not finished* for a call that never ended;
  - the time of the last call, in UTC;
  - under the path, the extractors that started the program, with their versions (*Started by*). For most extractors that is the SurfSifter version of the run, which can differ from the version that made the report; the removed extractors Foremost Carver and Scalpel, in a case made by an earlier version, have a version of their own.

  A row that was never finished and has no tool record (such as the `icat` row of a run that did not end) may stand for more calls than it can tell; its count is shown as *≥ N*.

  A tool that was updated between two runs shows on two rows. The rows of extractor runs and ingestions are not listed.
- **Dependency manifests**: `dist/sbom.json` and `dist/THIRD_PARTY_LICENSES.md` with size and SHA-256, or *not available*.
- **Direct dependencies** (top-level and full): the main dependencies from `pyproject.toml` (`[tool.poetry.dependencies]`, without the development group), with the version required and, where the environment can tell, the version installed.
- **SBOM components** (full): name, version and license of each component, sorted by name, at most 200 rows. Below the table, the number shown and the total; the complete list is in the SBOM file, identified by its SHA-256. The SBOM describes the Python environment of the build, so it also lists the build and test tools (pytest, PyInstaller and others) that the *Direct dependencies* leave out.

## Notes
- The release workflow bundles the SBOM and the license list in both executables and publishes them beside the downloads (`sbom.json` for Linux, `sbom-windows.json` for Windows). The SHA-256 in the report matches the published file of the same build.
- A case processed by a version before #126 has few rows of program calls: Firefox Cache `icat`, and the SwiftBeaver call that an ingestion records for older output (without version and path, shown as *unknown*). The table can be empty or short for such a case.
- The path of a program is shown as recorded. A program installed in a home folder (`/home/<name>/…`, `C:\Users\<name>\…`) shows the user name of the workstation in the report.
- A part that cannot be read (for example a damaged `pyproject.toml` or SBOM) gets a note; the other parts are still shown.
- The PDF renderer of the appendix is recorded in `process_log` when Chromium is used (see [[reports/README|Reports]]); this module does not list it.
