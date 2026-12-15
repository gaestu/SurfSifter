# Screenshots (Tab)

Screenshots Tab Widget - v1.13.0

## Purpose
- Manage evidence screenshots for documentation and reporting.
- Add and review screenshot metadata with thumbnails.

## When to use
- When you need to capture, upload, or curate screenshots for reports.
- When you want to edit screenshot titles/captions or organize sequences.

## Data sources
- Evidence database screenshots table.
- Evidence folder on disk (stored screenshot files and thumbnails).

## Key controls
- Filters: sequence and source (sandbox vs upload).
- Actions: Upload, Delete Selected, Select All/Deselect All.
- Table view with thumbnails; double-click a row to edit metadata.
- **Certificate** column: `Certificate not verified`, in red, for a screenshot of a page that was opened in the Sandbox Viewer although its certificate is not trusted (see Certificate not verified below). Empty for every other screenshot.

## Outputs
- Screenshot files saved under the evidence folder.
- Screenshot metadata (title, caption, sequence, hashes) stored in the evidence database.

## Certificate not verified
The Sandbox Viewer asks before it opens a page whose TLS certificate is not trusted (self-signed, expired, made for another host name, of an issuer the system does not know). With **Open anyway** the page is shown, but it cannot be shown to come from the host in its URL. A screenshot of such a page says so:

- The dialog that saves the screenshot shows `⚠ Certificate not verified` under the URL.
- The screenshot is stored with the state of the certificate (`screenshots.tls_verified` in the evidence database): 0 for an `https` page of a host whose certificate was accepted with **Open anyway**, 1 for an `https` page whose certificate was verified. There is no value where no certificate was verified or accepted: a page of an `http` address, a page that was not loaded (the viewer shows an error page), an uploaded screenshot, and a screenshot saved before this was recorded. A page of an accepted host keeps the 0 when a later load of that host failed or was stopped: the viewer may then still show the page of that host, so the mark stays. In a viewer in which a certificate was accepted, a page whose address names no web host (for example `blob:null/...`) also gets 0, because it can be content of that host.
- The Screenshots tab shows `Certificate not verified` in the **Certificate** column, the dialog that edits the screenshot shows it under the URL, and the report module Screenshots prints `Certificate not verified` (German `Zertifikat nicht geprüft`) with one sentence under the screenshot. A screenshot with the value 1 or without a value has no mark in any of them.
- The mark is the state of the page when the screenshot was taken and is not changed later.

The picture itself holds only the page, not the warning of the viewer, so the mark is what tells a reader of the report. What the viewer asks, shows and records is described in [[general/troubleshooting|Troubleshooting]] → Certificate errors. A page opened in an external browser is not known to SurfSifter: a screenshot of it that is uploaded has no value.

## Subtabs
- None

## Notes
- Top-level tab for managing investigator-captured screenshots for forensic documentation.
