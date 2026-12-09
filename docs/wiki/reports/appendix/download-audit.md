# Download Audit Log (Appendix Module)

Forensic audit trail of every download attempt with outcome and HTTP status.

## Purpose
- Document all download attempts and their outcomes for forensic accountability.
- Include HTTP status codes, durations, and failure reasons.

## Inputs
- Download audit records from the evidence database (written by the network downloader).

## Filters and controls
- Outcome: Filter by All, Success, Failed, Blocked, Cancelled, or Error.
- Include Reason: Show the reason/error message for each entry.
- Include Caller Info: Show which component initiated the download.
- Sort By: Order by date, outcome, or URL.

## Output
- Table with color-coded outcomes and columns for URL, outcome, date, HTTP status, duration, and reason.
- **TLS** column: whether the run verified TLS certificates: `verified`, `not verified`, or `–` for a row written before this was recorded (German: `geprüft`, `nicht geprüft`, `–`). The value is the setting of the run, not a statement about the single connection: a download from an `http://` address, which has no certificate, or one redirected to an `http://` address, is also `verified` in a run that verifies and `not verified` in a run that does not.
- If a row of the table is `not verified`, one sentence follows the table: "Downloads marked 'not verified' were made without checking the TLS certificate of the server." (German: "Downloads mit dem Vermerk "nicht geprüft" wurden ohne Prüfung des TLS-Zertifikats des Servers gemacht."). It depends on the rows in the report: a filter that leaves out every unverified row leaves out the sentence too.
- If a row of the table is `verified`, one sentence follows the table: "'verified' means that the download run checked the TLS certificate of every https:// connection. It does not mean that a certificate was accepted or that the file came over TLS: a download whose certificate failed the check has the outcome 'Error' and a reason that starts with 'TLS certificate not verified', and a download from an http:// address, also after a redirect, used a connection without a certificate." (German: ""geprüft" bedeutet, dass der Download-Lauf das TLS-Zertifikat jeder https://-Verbindung geprüft hat. Es bedeutet nicht, dass ein Zertifikat angenommen wurde oder dass die Datei über TLS kam: Ein Download, dessen Zertifikat die Prüfung nicht bestanden hat, hat das Ergebnis "Error" und einen Grund, der mit "TLS certificate not verified" beginnt, und ein Download von einer http://-Adresse, auch nach einer Weiterleitung, lief über eine Verbindung ohne Zertifikat."). Both sentences appear when the report has rows of both kinds.

## Notes
- This is a forensic audit trail — every download attempt is logged regardless of outcome.
- Use this appendix to demonstrate investigative thoroughness and download provenance.
