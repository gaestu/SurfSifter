# DPAPI Decrypt (Tab)

Windows DPAPI credential decryption results viewer.

## Purpose
- Displays the results of offline DPAPI (Data Protection API) decryption performed by the SystemDpapiDecryptExtractor.
- Allows investigators to review Windows user accounts, DPAPI master keys, Chromium application-bound encryption keys, and decryption outcomes.
- Provides a summary of decryption success/failure across credential types.

## When to use
- After running the DPAPI Decrypt extractor on Windows evidence containing Chromium-based browsers.
- To review which browser credentials (passwords, cookies, credit cards) were successfully decrypted.
- To verify decryption coverage and identify gaps (locked master keys, missing hives).

## Prerequisites
- The **SystemDpapiDecryptExtractor** must be run first (via the Extraction tab).
- Windows registry hives (SYSTEM, SAM, SECURITY) must be present in the evidence.
- Chromium browser profiles with v10-encrypted credentials must exist.

## Subtabs

### Users & Keys
- **Top panel:** Windows user accounts table — shows username, SID, NTLM hash status, and master key count.
- **Bottom panel:** DPAPI master keys table — filtered by the selected user. Shows key GUID, status (locked/unlocked), unlock method, and file hash.
- Select a user in the top table to filter master keys in the bottom table. Only the master keys with the same SID on the same partition as the selected user are listed.
- Both tables have a **Partition** column. For a Windows user it is the partition the user's profile was found on; for a master key it is the partition its key file was read from.

### Chromium Keys
- Displays application-bound Chromium AES encryption keys extracted from Local State JSON files.
- Shows browser, profile, key status (pending/decrypted/failed), the path of the Local State file in the evidence, and the partition it was read from.

### Decrypt Summary
- **Stat cards:** Total decryption attempts, successful decryptions, failures, and items with no available key.
- **Per-table breakdown:** Separate counts for credentials (passwords), cookies, and credit cards.
- Provides at-a-glance decryption coverage assessment.

## Data sources
- Evidence database tables: `windows_users`, `dpapi_master_keys`, `chromium_app_keys`, `decrypt_audit`.
- Updated tables: `credentials`, `cookies`, `credit_cards` (with `decrypted_value`, `decrypt_method`, `decrypt_status` fields).

## Key controls
- Lazy loading — data loads on first tab visit or after extraction completes.
- Refresh on mark stale — automatically reloads when new extraction data is available.

## Notes
- All decryption attempts are logged in the `decrypt_audit` table for forensic accountability.
- Decryption supports multiple unlock methods: examiner-provided password, NTLM hash, empty password fallback, and DPAPI_SYSTEM machine/user keys.
- Every partition is handled as one unit: the hives of a partition unlock only the master keys of that partition, and a Chromium key decrypts only passwords, cookies and credit cards read from the same partition. A value on a partition without a usable key is counted under "No Key".
- Multi-user evidence is handled with fallback key matching across the AES keys of the same partition. `decrypt_audit.chromium_app_key_id` names the key that decrypted each value.
- A row without a recorded partition (ingested by an earlier version) is tried with the keys of all partitions; see System extractors → SystemDpapiDecryptExtractor.
- The decrypted values are stored in the rows of the Chromium Cookies and Chromium Autofill ingestions. When one of these extractors is ingested again, its new rows have no decrypted values: run DPAPI Decrypt again.
