# OS Artifacts (Tab)

Review operating system artifacts extracted from the evidence.

## Purpose
- Surface OS-level indicators relevant to the investigation.
- Provide quick access to registry findings, jump lists, installed apps, shellbags and the AppCompatCache.

## When to use
- When you need context beyond browser data (system usage and provenance).
- When validating installed software or recent file/URL activity.

## Data sources
- Evidence database tables for registry indicators, jump lists, and installed software.

## Key controls
- Subtab-specific filters (indicator type, browser, pin status, search).
- Export CSV buttons on each subtab.
- Double-click rows to view detailed records.

## Outputs
- CSV exports for registry findings, jump lists, installed applications, shellbags and the AppCompatCache.
- Detail dialogs for jump list entries and software records.

## Subtabs
- [[./registry-findings|Registry Findings]] - extracted registry indicators.
- [[./jump-lists|Jump Lists]] - recent and pinned jump list entries.
- [[./installed-applications|Installed Applications]] - detected installed software.
- [[./shellbags|Shellbags]] - the folders Explorer showed in a window, per user profile.
- [[./appcompatcache|AppCompatCache]] - the program files Windows recorded in its Application Compatibility Cache (ShimCache): present, not necessarily run.

## Notes
- Data availability depends on extracted OS artifacts for the evidence.
- Registry Findings, Installed Applications, Application Execution, User Activity, Shellbags and AppCompatCache have a **Partition** column: the partition the hive or plist of a finding was read from. Use it to tell two installations on one image apart (see Workflow and Behavior → Partitions).
