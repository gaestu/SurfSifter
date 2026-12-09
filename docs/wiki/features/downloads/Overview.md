# Downloads (Tab)

## Purpose

- Central place where files from found URLs can be downloaded
- Lets you select URLs to fetch and review the files/images that were retrieved.

## When to use
- When you need to pull down files referenced in extracted URLs.
- When you want to review or export downloaded artifacts.

## Data sources
- Case database tables for URLs, tags, and download metadata.
- Case downloads folder (stored files and thumbnails).

## Key controls
- Settings toggle (max concurrent downloads, size limit, timeout, thumbnail generation).
- Subtabs with counts: Available, Images, Other Files.
- Per-subtab filters and actions (see subtab pages).

## Outputs
- Downloaded files saved under the case downloads folder. A file is stored as `<host>/<file name of the URL>`; characters other than letters and digits (of any script), `-`, `_` and `.` become `_`. A name that is still not usable as a file name (a name of dots, a device name of Windows, a very long name) is changed and gets `~` and eight hex characters at its end. A name that a file in the folder has already, that another URL of the same download has, or that a row of an earlier download records (also when its file is gone) is not used again: the file gets the next free number (`name.ext`, `name_2.ext`, `name_3.ext`). No download replaces or removes the file of another; a download that fails removes only the file it created itself, and if it cannot remove it, the download ends without a retry and its error names that file. The folder `thumbnails` holds the thumbnails; the downloads of a host of that name go to `_thumbnails`.
- Download metadata (hashes, timestamps, status) written to the case database. Every download has a row of its own, also a second download of the same URL (from a new selection, or with **Start** again in the download dialog); the row of an earlier download keeps its path and its file.
- Download audit events (one final row per requested URL) written to evidence `download_audit`.

## Certificates
- **The trust store of the system.** A download from an `https://` address verifies the TLS certificate of the server against the trust store of the operating system, through the `truststore` library: on Linux the CA files of the system (the OpenSSL default locations, honouring `SSL_CERT_FILE` and `SSL_CERT_DIR`, or else the usual bundle files such as `/etc/ssl/certs/ca-certificates.crt`); on Windows the library uses the certificate store of Windows, on macOS the Keychain. A CA that is installed in the system (for example the CA of a proxy with SSL inspection, added with `update-ca-certificates`) is therefore trusted by downloads too; a certificate that the system does not trust still fails. If the environment variable `REQUESTS_CA_BUNDLE` or `CURL_CA_BUNDLE` is set, the CA file it names is trusted in addition to the trust store of the system. The CA bundle of `certifi` that comes with `requests` is not used, except when no context for the trust store can be made, or when on Linux no CA file of the system is found (neither at the OpenSSL default locations nor at the bundle files the library looks for): then downloads are verified against that bundle, and `processing.log` has one warning for the run (`The trust store of the system cannot be used (...); TLS certificates are verified against the CA bundle of certifi`). A download is never left unverified because of this.
- **A certificate that is not trusted.** A download whose certificate cannot be verified (for example one of an issuer the system does not trust, an expired one, or one made for another host name) fails at once, without a retry. Its error starts with `TLS certificate not verified:` and names what failed; the download audit records it with the outcome `error`, and with `verified` in the TLS column (the run verified). After the run, the dialog says how many downloads failed so, with a hint: "3 downloads failed because the TLS certificate could not be verified. If the system trusts the issuer, check that its CA is installed. To download anyway, tick 'Do not verify TLS certificates' and start again." Another TLS error (a failed handshake, a protocol or cipher that does not match, an error in the middle of the transfer) is not reported as a certificate error and is retried like a network error.
- **Do not verify TLS certificates.** A checkbox in the download dialog, just above **Start**. With it ticked, the run checks no certificate, also not those of the redirects of a request: use it for a site with an invalid, expired or self-signed certificate. The identity of the server is then not checked, so the file may not come from the host in the URL. Everything else stays as it is: the content types allowed, the size limit, the hashes, the removal of a partly written file, **Cancel**. The box is off each time the dialog opens; it is not a setting in Preferences and is not remembered, because a switch left on would turn verification off for every later download without anyone noticing. It is read at each press of **Start**, so **Start** again in the same dialog repeats a run with the box ticked or not. It cannot be changed while a run is going. A run without verification that starts downloads writes one warning to `processing.log` with their number: `N downloads started without TLS certificate verification`, and no warning per file.
- **Where the state is recorded.** Each row of the download audit (`download_audit.tls_verified`) and the row of each finished download (`downloads.tls_verified`) record what the run was set to: 1 verified, 0 not verified, also for a download that failed before a connection was made. Rows written before this column existed have no value. The value is the setting of the run, not a statement about the single connection: a download from an `http://` address, which has no certificate, or one that is redirected to an `http://` address, is therefore also recorded as verified in a run that verifies and as not verified in a run that does not. The state is shown in the **TLS** column of the Audit tab (**Download Audit**) and of [[./downloaded-files|Downloaded Files]] (`verified`, `not verified`, `–` where it is not known), in **View Properties** of Downloaded Files and in **Copy details** of the download dialog (`TLS: ...`; the dialog shows it for a row only after the row has finished in a run of that dialog, and from each **Start** only after it has finished in the new run), in the [[reports/appendix/download-audit|Download Audit Log]] appendix of the report, and in the lines of the download run in the process log (`tls=verified` or `tls=unverified`). The **Images** subtab of the Downloads tab, the report module **Downloaded Images** and the appendix **Download List** show downloaded files with their URLs but do not show the state.

## Subtabs
- [[./available-downloads|Available Downloads]] - Available Downloads subtab - browse and select URLs for download.
- [[./downloaded-files|Downloaded Files]] - Downloaded Files subtab - view downloaded non-image files.
- [[./downloaded-images|Downloaded Images]] - Downloaded Images subtab - view downloaded image files with thumbnails.

## Notes
- Download attempts are auditable from the Audit tab under **Download Audit**.
