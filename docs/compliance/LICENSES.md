# Third-Party Tools & Licenses

| Tool | Purpose | License | Bundled |
| ---- | ------- | ------- | ------- |
| bulk_extractor | URL discovery, feature extraction | GPLv3 | No – discovered at runtime |
| foremost | Data carving | GPLv2 | No – discovered at runtime |
| scalpel | Data carving (alternative) | GPLv2 | No – discovered at runtime |
| swiftbeaver | Image carving and URL extraction (SwiftBeaver extractor) | Apache-2.0 | No – discovered at runtime |
| ewfmount / libewf | EWF mounting | LGPL-2.1 | No – discovered at runtime |
| fusermount / fusermount3 (libfuse) | Unmounting the E01 that ewfmount mounted (Foremost and Scalpel image carvers) | GPLv2 (version 2 only) | No – discovered at runtime |
| firejail | Sandbox for the external browser (Open with Firejail) | GPLv2 or later | No – discovered at runtime |
| sleuthkit (fls, icat) | File system listing & inode extraction | CPL-1.0 | Yes – bundled for supported platforms |
| pytsk3 | NTFS parsing | CPL / IPL | Dependency |
| libfwnt-python (pyfwnt) | Decompression of files that Windows stores compressed through WOF (Filesystem Images) | LGPL-3.0-or-later | Dependency |

The core project is licensed under Apache-2.0. The GUI never vendors GPL binaries; it reads configuration to locate those tools on the examiner workstation. SleuthKit is bundled under CPL-1.0 where applicable.
