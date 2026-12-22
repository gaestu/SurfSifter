# Browser Config (Subtab)

Browser Config subtab - parsed browser configuration key/value records.

## Purpose
- Review configuration records stored in the evidence database `browser_config` table.
- Inspect browser settings, Tor configuration directives, and other parsed configuration values with provenance.

## Inputs
- Existing `browser_config` rows written by browser configuration extractors.
- Current sources include Tor Browser configuration/state ingestion, Chromium profile `Preferences`, Chromium user-data-root `Local State`, and Firefox-family `prefs.js`, `user.js` and `search.json.mozlz4` rows.
- Firefox config rows use `config_type=prefs_js` and `config_type=user_js`.
- The search engines of a Firefox profile use `config_type=search_json` (Type **Search Json**): `search_default_engine`, `search_default_engine_private` and one `search_engine_added` row for each engine that does not come with the browser. The notes say who added an engine and where a search goes; what the rows prove is in [[../../extractors/firefox|Firefox Family]] under FirefoxConfigExtractor.
- If the same Firefox preference key appears in both files for the same browser/profile, both records are preserved and notes indicate that `user.js` may override `prefs.js` on startup.

## Filters and controls
- Filters: browser and config type.
- Search fields: config key and profile.
- Apply button to run the current filters.
- Double-click or context menu to open the complete record details.
- Context menu actions copy the config key, config value, and source path when present.

## Outputs
- Read-only table view of stored configuration records.
- Detail dialog with record id, evidence id, browser, profile, config type/key, value count, run id, partition index, filesystem type, created time, config value, source path, logical path, forensic path, and notes when present.

## Notes
- This subtab displays existing parsed records only; it does not add extraction coverage or modify evidence.
- Use source and provenance fields to tie configuration values back to the originating artifact.