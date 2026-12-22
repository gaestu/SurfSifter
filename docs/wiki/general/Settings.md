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
| firejail | 0.9.60 | Sandboxed browser preview |
| certutil | — | Firefox as external browser trusts the CA store of the system (Linux) |
| modutil | — | Firefox as external browser trusts the CA store of the system (Linux) |

`foremost`, `scalpel`, `ewfmount` and `fusermount` are no longer listed: the extractors that started them were removed after version 0.5.1-beta (see [[general/external-tools|External Tools]]). A settings file or `tool_paths.json` that still has a path for one of them loads as before; the entry is not used.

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

A list file is UTF-8 text. A byte order mark at its start (Notepad "UTF-8 with BOM", Excel "CSV UTF-8") is ignored. Up to 0.5.1-beta it was read as part of the first line: a file list or URL list imported from such a file has to be imported again; a hash list does not.

Hash Lists and URL Lists also support **Import Folder**:
- The selected folder is scanned for `.txt` files directly inside that folder only; nested folders are not imported.
- Each `.txt` file is imported as a separate list using the file stem as the list name.
- Existing-name conflicts can be handled with **Skip** (default), **Overwrite**, or **Rename (_1, _2)**.
- Hash Lists are matched directly from the stored text lists by the Images tab **Check Known Hashes** action.
- URL List folder import asks once for shared category, description, and wildcard/regex pattern mode. These values are written as metadata for plain text URL lists.
- URL List files that already contain SurfSifter URL-list metadata keep their existing metadata where practical.

## Sandbox
The Sandbox Viewer (context menu of an address → **Open in Sandbox Viewer**) and the external browser (**Open with Firejail** in the context menu, **Open External** in the viewer) have no settings. The viewer opens with JavaScript off; its **JavaScript** check box turns it on for that viewer. The external browser cannot be chosen: it is the first of a fixed list that is found on `PATH`. Without Firejail the list is `firefox`, `firefox-esr`, `chromium`, `chromium-browser`, `google-chrome`, `google-chrome-stable`, `brave-browser`, `microsoft-edge`; inside Firejail it is `chromium`, `chromium-browser`, `google-chrome`, `google-chrome-stable`, `brave-browser`, `firefox-esr`, `firefox`, `microsoft-edge`, and a browser that runs as a snap is skipped (see **External browser starts** below). Versions up to 0.5.1-beta had four sandbox entries in the settings file (`prefer_external`, `javascript_enabled`, `external_browser`, `log_opens`) and listed them here, but nothing used them; an old settings file with them still loads, and the next save leaves them out.

The sandbox opens only `http` and `https` addresses. For any other text of the evidence (a file path, another scheme) a message says so and nothing is opened.

The built-in viewer trusts the CA certificates of the system and asks before it opens a page whose certificate is not trusted; the answer **Open anyway** is recorded. No setting accepts certificates in general. See [[general/troubleshooting|Troubleshooting]] → Certificate errors.

### External browser starts
An external browser is started with one of two methods: inside Firejail with a temporary profile, or with only a temporary profile and without Firejail. In both methods the browser gets a new temporary profile folder `forensic-sandbox-...` in the temporary folder of the system. It holds what the browser writes for that window (cache, history) and is removed when the browser ends; a folder made for a start that fails is removed at once. If it cannot be removed, `processing.log` names it: `The profile folder of the external browser could not be removed: <folder>`. A browser that still runs when SurfSifter ends keeps its folder, and `processing.log` names it: `The external browser still runs; its profile folder is not removed: <folder>`. Such a folder can be deleted once that browser is closed. A Firefox that runs as a snap (started without Firejail) has a `/tmp` of its own: it writes its profile to a folder of the same name in that temporary folder of the snap, which SurfSifter cannot see and does not remove (not checked on a real system: the folder made by SurfSifter stays empty and is removed). Versions up to 0.5.1-beta removed none of these folders.

- **Open with Firejail** (context menu of an address) starts the browser inside Firejail or not at all. Firejail is looked up once for the start, as the Tools tab shows it (the custom path, else the program on `PATH`), and that program is started. When the system is not Linux, Firejail is not found, no browser that works with Firejail is found (a browser that runs as a snap is skipped: the small wrapper script of Ubuntu, and a program that leads, link by link, to the program `snap`, such as `/snap/bin/firefox`), or the start fails, a message says so and nothing is started. The entry of the start (see **What is recorded** below) names the method `firejail` and has `firejail=` with the path of the Firejail program that was started.
- **Open External** (button of the Sandbox Viewer) starts the browser inside Firejail when the system is Linux and Firejail is found, otherwise with only a temporary profile. When the button is enabled, its tooltip names the method a start uses, as found when the viewer opens and again after each start. After a start, the status line names the method that was used.

### What is recorded
Each address opened from a case is recorded, and the record cannot be switched off. **Open in Sandbox Viewer**, **Open with Firejail** and **Open External** each write one line to the audit log of the case (`case_audit.log`, and a row in the table `case_audit_log` with the category `sandbox`, the action `url_opened` and the evidence as target) and the same line to `processing.log`:

`Sandbox URL open: method=<method>, browser=<browser>, evidence_id=<id>, url=<address>`

- `method` is `embedded-webengine` (the Sandbox Viewer, `browser=QtWebEngine`), `firejail` or `disposable-profile` (the external browser with only a temporary profile); `browser` names the external browser as it was found.
- `, firejail=<path>` comes before `url` when the browser was started inside Firejail: the path of the Firejail program that was started.
- `, firefox_system_trust=...` comes before `url` when the external browser is Firefox: `done; run: <certutil command line>; <modutil command line>` when its profile got the CA store of the system, else `not done: <reason>` (for example `not done: certutil not found`). See [[general/troubleshooting|Troubleshooting]] → Certificate errors → External browser.
- `url` is the address as it is, and comes last, so that a very long address (a line is cut after 10,000 characters) cuts nothing but itself: for the two context menu entries the text of the evidence, for **Open External** the address the viewer shows at that moment, which can be another one than the address the viewer was opened with. In the two log files a character that is not printable (for example a line break) is written as an escape (`\n`); the table keeps the text unchanged. The browser itself gets the address in its encoded form.
- `evidence_id` is the evidence of the tab the address was opened from (`None` where it is not known).
- **Open in Sandbox Viewer** writes the line once the viewer is open; **Open with Firejail** and **Open External** once the browser was started. A start that fails writes no line.
- Only the address a viewer is opened with is recorded. A page the viewer loads after it (a link followed, an address typed, a redirect, back and forward) is not; **Open External** records the address it hands to the external browser. What is done in the external browser after its start is not recorded either.
- If no case is open, only `processing.log` gets the line, followed by `No case is open: the opened address is not in an audit log of a case`.
- Versions up to 0.5.1-beta wrote the line to `processing.log` only, with the first 100 characters of the address, and wrote none for **Open External**.

## Restoring defaults
Click **Restore Defaults** in the Preferences dialog to reset all settings to their default values. The defaults are defined in `config/settings.defaults.json`.
