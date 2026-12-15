# Settings and Preferences

SurfSifter stores user preferences in a JSON file that persists across sessions. Open the Preferences dialog from the menu bar (**Edit → Preferences** or via the gear icon).

## Settings file location

| Context | Path |
| --- | --- |
| Installed / frozen binary | `~/.config/surfsifter/settings.json` |
| Development (from source) | `config/settings.json` (seeded from `config/settings.defaults.json`) |

Settings are auto-saved when you click **Save** in the Preferences dialog. Unknown or legacy fields are ignored on load and omitted the next time settings are saved.

## Preferences tabs

### General
- **Thumbnail size** — pixel size of the thumbnails in the Images Grid (default: 180 px). The Table, the Clusters view and the Download tab use fixed sizes. After a change the Grid shows thumbnails made for the new size (they are generated the first time a size is used).
- **Open config directory** — opens the configuration folder in your file manager.

### Tools
Shows the optional external tools under **FORENSIC TOOLS** and the Python libraries `pytsk3` and `pyewf` under **PYTHON LIBRARIES**, each with status, version and path. For the selected tool:
- **Test Tool** — for a program, runs its version command and says whether it answered; for a Python library, says that the module can be imported, as found when the tools were discovered. Only for a tool that was found.
- **Set Custom Path...** — select the executable manually.
- **Reset to Auto** — clear the custom path and revert to PATH-based discovery.

Supported tools:
| Tool | Minimum version | Purpose |
| --- | --- | --- |
| bulk_extractor | 1.6.0 | URL/email/crypto/domain bulk extraction |
| swiftbeaver | 0.4.0 | Image carving and URL extraction |
| foremost | 1.5.0 | File carving (images, documents) |
| scalpel | 1.0.0 | File carving (alternative to foremost) |
| firejail | 0.9.60 | Sandboxed browser preview |
| ewfmount | 20140608 | E01 image mounting (carving fallback) |
| fusermount | — | Unmounts the E01 image mounted by ewfmount (`fusermount3`, then `fusermount`) |
| certutil | — | Firefox as external browser trusts the CA store of the system (Linux) |
| modutil | — | Firefox as external browser trusts the CA store of the system (Linux) |

A tool whose version is below the minimum is shown with the status Error. A custom path is used if it is an absolute path that exists; otherwise the tool is looked up on `PATH`. The path shown is found by the same rule as the path the tool is started with.

Custom paths are saved in `~/.config/surfsifter/tool_paths.json` and persist across sessions. See the **External Tools** page for installation guides.

### Network
Controls for the built-in download manager (used by the Downloads tab):
- **Concurrency** — maximum parallel download workers (1–4, default: 2).
- **Timeout** — per-request timeout in seconds (5–60, default: 10).
- **Retries** — retry count on failure (0–5, default: 1).
- **Max download size** — per-file size limit in bytes (default: 200 MB).
- **Allowed content types** — MIME type patterns permitted for download (default includes `image/*`, `video/*`, `audio/*`, `application/pdf`, Office document types, archive formats, `text/plain`, `text/html`).

### Reports
Default values for PDF report generation. These serve as pre-filled defaults when creating new reports:
- **Author name** and **Function** (e.g., "Forensic Analyst")
- **Organization** and **Department**
- **Footer text** (default: "SurfSifter Report")
- **Logo** — browse for a logo image; it is copied to `config/branding/` for portability.
- **Locale** — report language (`en` for English, `de` for German).
- **Date format** — `eu` (DD.MM.YYYY) or `us` (MM/DD/YYYY).

### Text Blocks
Reusable plain-text snippets for report sections:
- **Create / Edit / Delete** text blocks with title, tags, and content.
- **Search** and **filter by tag** to find saved blocks.
- **Import / Export** as JSON for sharing across installations (with duplicate handling: skip, rename, or overwrite).
- Storage: `~/.config/surfsifter/text_blocks.json` (global, not per-case).

### Reference Lists
Manage matching lists used by the URL, File List, and Hash matching features:

- **File Lists** — known file path patterns (e.g., browser artifacts, temp locations, system cleaners).
- **Hash Lists** — known file hashes for identification.
- **URL Lists** — URL patterns for matching against extracted URLs.

Each list type supports:
- **Add** — import from file.
- **View** — inspect list contents.
- **Delete** — remove a list.
- **Install Predefined Lists** — load built-in reference lists from the `reference_lists/` directory.

Hash Lists and URL Lists also support **Import Folder**:
- The selected folder is scanned for `.txt` files directly inside that folder only; nested folders are not imported.
- Each `.txt` file is imported as a separate list using the file stem as the list name.
- Existing-name conflicts can be handled with **Skip** (default), **Overwrite**, or **Rename (_1, _2)**.
- Hash Lists are matched directly from the stored text lists by the Images tab **Check Known Hashes** action.
- URL List folder import asks once for shared category, description, and wildcard/regex pattern mode. These values are written as metadata for plain text URL lists.
- URL List files that already contain SurfSifter URL-list metadata keep their existing metadata where practical.

## Sandbox settings
Controls for the secure URL preview feature (right-click → "Open in Sandbox Browser"):
- **Prefer external browser** — use an external browser instead of the built-in WebEngine: inside Firejail when the system is Linux, Firejail is found and no **External browser** is set, otherwise with only a temporary profile (see **External browser starts** below).
- **JavaScript enabled** — enable JavaScript in the built-in preview (disabled by default for security).
- **External browser** — path to the browser executable for sandboxed preview (auto-detected if empty).
- **Log opens** — write an audit log entry each time a URL is opened in the sandbox (default: enabled).

The sandbox opens only `http` and `https` addresses. For any other text of the evidence (a file path, another scheme) a message says so and nothing is opened.

The built-in viewer trusts the CA certificates of the system and asks before it opens a page whose certificate is not trusted; the answer **Open anyway** is recorded. No setting accepts certificates in general. See [[general/troubleshooting|Troubleshooting]] → Certificate errors.

### External browser starts
An external browser is started with one of two methods: inside Firejail with a temporary profile, or with only a temporary profile and without Firejail. In both methods the browser gets a new temporary profile folder.

- **Open with Firejail** (context menu of an address) starts the browser inside Firejail or not at all. Firejail is looked up once for the start, as the Tools tab shows it (the custom path, else the program on `PATH`), and that program is started. When the system is not Linux, Firejail is not found, no browser that works with Firejail is found (a browser whose program is a small wrapper script that starts a snap is skipped), or the start fails, a message says so and nothing is started. The log entry of the start (`Sandbox URL open:` in `processing.log`) names the method `firejail` and ends with `firejail=` and the path of the Firejail program that was started.
- **Open External** (button of the Sandbox Viewer) starts the browser inside Firejail when the system is Linux and Firejail is found, otherwise with only a temporary profile. When the button is enabled, its tooltip names the method a start uses, as found when the viewer opens and again after each start. After a start, the status line names the method that was used.

## Restoring defaults
Click **Restore Defaults** in the Preferences dialog to reset all settings to their default values. The defaults are defined in `config/settings.defaults.json`.
