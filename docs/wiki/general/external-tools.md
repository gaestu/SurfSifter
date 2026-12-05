# External Tools

Some features rely on optional external tools that are discovered on your system `PATH`. If a tool is missing, the related feature is disabled and the **Tools** tab will show it as unavailable.

## Tools and purposes

| Tool | Purpose | Where to get it |
| --- | --- | --- |
| **foremost** | File carving for common formats (images, docs) | Install via OS package manager or the project's website |
| **scalpel** | Advanced file carving (configurable signatures) | Install via OS package manager or the project's website |
| **bulk_extractor** | Bulk extraction of URLs, emails, domains, phone numbers, crypto addresses | Install via OS package manager or the project's website |
| **swiftbeaver** | Image carving (jpeg/png/gif/webp/bmp/tiff/heic/ico) and URL extraction from E01/EWF evidence | Installed automatically via `install.sh --with-recommended-tools` or download from [gaestu/SwiftBeaver](https://github.com/gaestu/SwiftBeaver) releases |
| **exiftool** | EXIF/metadata extraction for media files | Install via OS package manager or the project's website |
| **firejail** | Sandboxed browser preview for safer URL inspection | Install via OS package manager or the project's website |
| **ewfmount** | E01 mount fallback for carving workflows | `ewf-tools` (Ubuntu/Debian) or `ewftools` (Fedora) |

## Notes
- The tools in the table are **optional**. The app runs without them. SleuthKit is not optional, see below.
- After installation, restart the app so it can detect the tools on `PATH`.
- A tool is looked up in the folders of `PATH` that are absolute paths; an empty, `.` or relative entry of `PATH` is not searched. SleuthKit is looked up first in the bundled binaries (`vendor/sleuthkit` inside a release build, or of the source checkout). On Windows only `.exe` and `.com` files are found, not a `.bat` or `.cmd` wrapper. Every tool is started with the full path it was found at. A tool that is not found this way is shown as missing: install it in a folder on `PATH`. For bulk_extractor, SwiftBeaver, foremost and scalpel a path can be set in **Preferences → Tools** instead.
- Each tool's version is checked once per session and then reused; opening a case or another evidence does not check it again. It is checked again when the tool's path or executable changes, or after **Refresh All**, **Set Custom Path** or **Reset to Auto** in **Preferences → Tools**. Runs of the Foremost and Scalpel image carvers (Media extractors) always check the version again just before they start, so the version recorded in the run manifest is the one that ran.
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
If a tool is installed to a non-standard location, open **Preferences → Tools** and set a custom path. The path is saved in `~/.config/surfsifter/tool_paths.json` and persists across sessions. A path in that file that is not an absolute path is not used. See the **Settings and Preferences** page for details.
