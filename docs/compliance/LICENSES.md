# Third-Party Tools & Licenses

| Tool | Purpose | License | Bundled |
| ---- | ------- | ------- | ------- |
| bulk_extractor | URL discovery, feature extraction | GPLv3 | No – discovered at runtime |
| swiftbeaver | Image carving and URL extraction (SwiftBeaver extractor) | Apache-2.0 | No – discovered at runtime |
| libewf-python (pyewf) | Reading E01/EWF images | LGPL-3.0-or-later | Dependency |
| firejail | Sandbox for the external browser (Open with Firejail) | GPLv2 or later | No – discovered at runtime |
| sleuthkit (fls, icat) | File system listing & inode extraction | CPL-1.0 | Yes – bundled for supported platforms |
| pytsk3 | NTFS parsing | CPL / IPL | Dependency |
| libfwnt-python (pyfwnt) | Decompression of files that Windows stores compressed through WOF (Filesystem Images) | LGPL-3.0-or-later | Dependency |
| libfwsi-python (pyfwsi), libfwps-python (pyfwps) | Shell items of the Shellbags (Registry Reader) | LGPL-3.0-or-later | Dependency |

The core project is licensed under Apache-2.0. The GUI never vendors GPL binaries; it reads configuration to locate those tools on the examiner workstation. SleuthKit is bundled under CPL-1.0 where applicable.
