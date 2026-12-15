# External Tools

Some features rely on optional external tools that are discovered on your system `PATH`. If a tool is missing, the related feature is disabled and the **Tools** tab will show it as unavailable.

## Tools and purposes

| Tool | Purpose | Where to get it |
| --- | --- | --- |
| **foremost** | File carving for common formats (images, docs) | Install via OS package manager or the project's website |
| **scalpel** | Advanced file carving (configurable signatures) | Install via OS package manager or the project's website |
| **bulk_extractor** | Bulk extraction of URLs, emails, domains, phone numbers, crypto addresses | Install via OS package manager or the project's website |
| **swiftbeaver** | Image carving (jpeg/png/gif/webp/bmp/tiff/heic/ico) and URL extraction from E01/EWF evidence | Installed automatically via `install.sh --with-recommended-tools` or download from [gaestu/SwiftBeaver](https://github.com/gaestu/SwiftBeaver) releases |
| **firejail** | Sandboxed browser preview for safer URL inspection | Install via OS package manager or the project's website |
| **ewfmount** | E01 mount fallback for carving workflows | `ewf-tools` (Ubuntu/Debian) or `ewftools` (Fedora) |
| **fusermount** | Unmounts the E01 image that ewfmount mounted for a Foremost or Scalpel run; `fusermount3` is tried first, then `fusermount` | `fuse3` or `fuse` (OS package manager) |
| **certutil**, **modutil** | Make Firefox as external browser trust the CA store of the system (Linux): the profile of each start gets the module `p11-kit-trust` | `libnss3-tools` (Ubuntu/Debian) or `nss-tools` (Fedora); the module file `p11-kit-trust.so` comes with `p11-kit-modules` (Ubuntu/Debian) or `p11-kit-trust` (Fedora) |

## Notes
- The tools in the table are **optional**. The app runs without them. SleuthKit is not optional, see below.
- After installation, restart the app so it can detect the tools on `PATH`.
- A tool is looked up in the folders of `PATH` that are absolute paths; an empty, `.` or relative entry of `PATH` is not searched. SleuthKit is looked up first in the bundled binaries (`vendor/sleuthkit` inside a release build, or of the source checkout). On Windows only `.exe` and `.com` files are found, not a `.bat` or `.cmd` wrapper. Every tool is started with the full path it was found at. A tool that is not found this way is shown as missing: install it in a folder on `PATH`, or, for a tool in the table above, set its path in **Preferences → Tools**. A path set there is used if it is an absolute path that exists; otherwise the tool is looked up on `PATH` as above. The path shown there is found by this rule, as is the path the tool is started with.
- Each tool's version is checked once per session and then reused; opening a case or another evidence does not check it again. It is checked again when the tool's path or executable changes, or after **Refresh All**, **Set Custom Path** or **Reset to Auto** in **Preferences → Tools**. Runs of the Foremost and Scalpel image carvers (Media extractors) always check the version again just before they start, so the version recorded in the run manifest is the one that ran.
- `fusermount` in the table stands for two program names: `fusermount3` is tried first, then `fusermount`, because a system with FUSE 3 may have only `fusermount3`. A path set for it in **Preferences → Tools** is used in place of both. If neither is found, the mounted image is not unmounted and the application log says `fusermount3 or fusermount not found; <folder> stays mounted`. If the program that was found cannot be started (for example a path set in **Preferences → Tools** that is a folder or a file that cannot be executed), the log says `<program> could not be started (<error>); <folder> stays mounted`.
- `certutil` and `modutil` are used on Linux only, when the external browser of the sandbox is Firefox: without them, without the file `p11-kit-trust.so`, or with a Firefox that is installed as a snap, Firefox starts as before and trusts only the CAs it brings along; `processing.log` then has one line that says so. The file is looked for in `/usr/lib/x86_64-linux-gnu/pkcs11/`, `/usr/lib/aarch64-linux-gnu/pkcs11/`, `/usr/lib64/pkcs11/` and `/usr/lib/pkcs11/`; it is not listed in the Tools tab. Neither program has an option that prints a version, so the Tools tab shows `-` as their version, and **Test Tool** runs them without arguments. See [[general/troubleshooting|Troubleshooting]] → Certificate errors.
- If `ewfmount` cannot be started (for example a path set in **Preferences → Tools** that is a folder or a file that cannot be executed), the application log says `ewfmount could not be started (<path>): <error>`, and the Foremost or Scalpel run reads the E01 image directly, as after a failed mount.
- `bulk_extractor` is not available in default Ubuntu 24.04 and Fedora 42 repositories. Install manually from upstream/source if needed.
- SleuthKit (`fls`) is **required** for the file list: the file list is generated with `fls`, and there is no other source for it. The path and version of the `fls` that ran are recorded in the run log and in the `manifest.json` of File List. `icat` is used by some extractors to read files from other partitions. SleuthKit is resolved via bundled binaries (release builds) or `PATH` (source checkout, see Install) and is not currently listed in the Tools tab. When `fls` is missing, adding an E01 image shows a warning, and the **File List** extractor fails with "SleuthKit (fls) is required"; its row in the Extraction tab shows whether `fls` was found.

## Installing bulk_extractor

`bulk_extractor` is the most commonly needed external tool and the one most likely to require manual installation.

### Why it matters
bulk_extractor scans raw disk images at the byte level to discover:
- **URLs** — browsing history fragments in unallocated space
- **Email addresses** — contact information across the disk
- **Domain names** — network activity indicators
- **Phone numbers** — communication metadata
- **Cryptocurrency addresses** — Bitcoin, Ethereum, and other wallets
- **Credit card numbers** — financial data indicators

Without it, the **Bulk Extractor** extractor in SurfSifter is disabled.

### Installation
`bulk_extractor` is not in the default repositories for Ubuntu 24.04+ or Fedora 42+. Build from source:

```bash
# Ubuntu/Debian
sudo apt-get install -y build-essential autoconf automake libtool \
  flex libssl-dev zlib1g-dev libexpat1-dev pkg-config
git clone --recursive https://github.com/simsong/bulk_extractor.git
cd bulk_extractor
./bootstrap.sh && ./configure && make -j$(nproc) && sudo make install

# Fedora/RHEL
sudo dnf install -y gcc-c++ autoconf automake libtool flex openssl-devel \
  zlib-devel expat-devel
git clone --recursive https://github.com/simsong/bulk_extractor.git
cd bulk_extractor
./bootstrap.sh && ./configure && make -j$(nproc) && sudo make install
```

### Custom tool paths
If a tool is installed to a non-standard location, open **Preferences → Tools** and set a custom path. The path is saved in `~/.config/surfsifter/tool_paths.json` and persists across sessions. A path in that file that is not an absolute path is not used. An entry for a tool that is no longer in the list (`exiftool`, which earlier versions listed although no code started it) stays in the file and is not used. See the **Settings and Preferences** page for details.
