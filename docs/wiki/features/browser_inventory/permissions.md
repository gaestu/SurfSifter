# Permissions (Subtab)

Permissions subtab - site permission settings.

## Purpose
- Review per-site permission decisions (camera, location, notifications, etc.).
- Tag permission records tied to relevant domains.

## Inputs
- Site permissions tables from the evidence database.

## Filters and controls
- Filters: browser and permission type.
- Apply button to run the current filters.
- Context menu for details and tagging.

## Outputs
- Tags stored on selected permission records.
- Detail dialog for a permission entry.

## Notes
- Permission types vary by browser and version.
- **Expires**: `Unknown` (Firefox) means that an end is stored whose time cannot be used, such as a text or a negative number; the row has `end time not usable` in its notes. For a Firefox permission, `Never` means that no end is stored.
- Firefox: the times of permissions and site settings ingested with v0.5.1-beta or earlier are wrong (January 1970). Run **Ingest Results** of Firefox Permissions again (#256).
- Chromium: a permission without an end, ingested with v0.5.1-beta or earlier, can be marked as `expiring`. Run **Ingest Results** of Chromium Site Permissions again (#256).
