"""
Report localization module.

Provides translation dictionaries for report templates and modules.
Supports English (en) and German (de) locales.

Usage:
    from reports.locales import get_translations, SUPPORTED_LOCALES

    t = get_translations("de")
    print(t["toc_title"])  # "Inhaltsverzeichnis"
"""

from __future__ import annotations

from typing import Dict

# Type alias for translation dictionary
TranslationDict = Dict[str, str]

TRANSLATIONS: Dict[str, TranslationDict] = {
    "en": {
        # ===================
        # Base template
        # ===================
        "toc_title": "Table of Contents",
        "page_of": "Page {page} of {pages}",
        "page": "Page",
        "of": "of",
        "generated": "Generated",
        "appendix": "Appendix",
        "appendix_page": "Appendix",
        "no_content": "No Content",
        "no_sections_message": "No sections have been added to this report. Use the Reports tab to add custom sections and modules.",

        # Title page labels
        "case_number": "Case Number",
        "evidence": "Evidence",
        "investigator": "Investigator",
        "department": "Department",
        "notes": "Notes",

        # Author section
        "report_created_by": "Report Created By",
        "function": "Function",
        "name": "Name",
        "date": "Date",

        # ===================
        # System summary module
        # ===================
        "system_info": "System Information",
        "user_accounts": "User Accounts",
        "installed_software": "Installed Software",
        "autostart_entries": "Autostart Entries",
        "network_config": "Network Configuration",
        "property": "Property",
        "value": "Value",
        "no_system_info": "No system information found in registry data.",
        "no_users_found": "No user accounts found in registry data.",
        "no_software_found": "No installed software found in registry data.",
        "no_autostart_found": "No autostart entries found in registry data.",
        "no_network_found": "No network configuration found in registry data.",
        "connected_profiles": "Connected Network Profiles",
        "mapped_drives": "Mapped Network Drives",
        "local_accounts_found": "{count} local account(s) found in SAM hive",

        # System info field labels
        "os_version": "OS Version",
        "os_build": "OS Build",
        "os_display_version": "OS Display Version",
        "registered_owner": "Registered Owner",
        "install_date": "Install Date (local date)",
        "os_install_date": "Install Date (UTC)",
        "computer_name": "Computer Name",
        "timezone": "Timezone",
        "timezone_key": "Timezone Key",
        "last_shutdown": "Last Shutdown (UTC)",
        "rdp_status": "RDP Status",
        "default_browser": "Default Browser",
        "downloads_path": "Downloads Path",
        "rdp_enabled": "Enabled",
        "rdp_disabled": "Disabled",

        # User table headers
        "username": "Username",
        "profile_path": "Profile Path",
        "account_type": "Account Type",
        "registry_path": "Registry Path",
        "local_account": "Local Account",
        "profile_only": "Profile Only",

        # Software table
        "software_name": "Software Name",
        "version": "Version",
        "publisher": "Publisher",
        "install_location": "Install Location",

        # Autostart table
        "entry_name": "Name",
        "command_path": "Command / Path",
        "source": "Source",
        "run_keys": "Run Keys (Startup Programs)",
        "run_once": "RunOnce",
        "browser_helper_objects": "Browser Helper Objects (BHO)",
        "clsid": "CLSID",
        "services": "Services",
        "service_name": "Service Name",
        "type": "Type",

        # Network labels
        "dhcp_ip": "DHCP IP Address",
        "dns_server": "DNS Server",
        "default_gateway": "Default Gateway",
        "dhcp_server": "DHCP Server",
        "domain": "Domain",
        "connected_network": "Connected Network",
        "last_connected": "Last Connected",
        "mapped_drive": "Mapped Drive",
        "interface_config": "Interface Configuration",
        "network_profiles": "Network Profiles",
        "profile_created": "Created",
        "profile_time_utc": "UTC",
        "profile_time_local": "local time",
        "profile_time_no_utc": "no UTC",
        "profile_time_no_utc_zone_unknown": "time zone unknown",
        "profile_time_no_utc_rule": "time zone rule not readable",
        "profile_time_no_utc_repeated": "hour repeated at the end of daylight saving time",
        "profile_time_no_utc_skipped": "hour skipped at the start of daylight saving time",
        "profile_time_no_utc_earlier": "earlier Registry Reader run",
        "profile_time_unreadable": "time not readable (data as hex)",
        "network_profile_times_note": "Windows writes Created and Last Connected in the local time of the system. The first line is UTC, worked out with the time zone rules stored in the evidence, as set when it was acquired ({zone}); the second line is the time as written. A time written while the system had another time zone or daylight saving time setting is off by the difference.",
        "network_profile_times_note_no_zone": "Windows writes Created and Last Connected in the local time of the system. A time is shown as written, with the reason why no UTC could be worked out.",
        "network_profile_times_note_earlier": "Times of an earlier Registry Reader run are shown as written, without UTC; run Registry Reader again to get their UTC.",
        "profile_name": "Profile Name",
        "network_type": "Type",
        "category": "Category",
        "created": "Created (UTC)",
        "wifi": "WiFi",
        "wired": "Wired",
        "mobile": "Mobile",
        "private": "Private",
        "public": "Public",
        "drive_path": "Network Path",
        "proxy_settings": "Proxy Settings",
        "internet_policy": "Internet Policy",

        # Shell folder paths
        "pictures_path": "Pictures Path",
        "videos_path": "Videos Path",
        "documents_path": "Documents Path",
        "desktop_path": "Desktop Path",

        # Browser detection section
        "browser_detection": "Browser Detection",
        "registered_browsers": "Registered Browsers",
        "browser_name": "Browser",
        "browser_app_paths": "Browser Application Paths",
        "ie_edge_settings": "IE / Edge Settings",
        "no_browser_detection": "No browser detection data found in registry data.",

        # User activity section
        "user_activity_title": "User Activity",
        "recent_images": "Recently Accessed Images",
        "typed_urls": "Typed URLs (IE/Edge)",
        "typed_paths_title": "Typed Paths (Explorer)",
        "recent_documents": "Recent Documents",
        "open_save_mru": "Open/Save Dialog History",
        "open_save_last_visited": "Last Visited Folders (Open/Save)",
        "explorer_searches": "Explorer Search Terms",
        "search_term": "Search Term",
        "no_user_activity": "No user activity data found in registry data.",

        # Execution history section
        "execution_history": "Execution History",
        "program_path": "Program Path",
        "run_count": "Run Count",
        "focus_count": "Focus Count",
        "focus_time": "Focus Time",
        "last_run": "Last Run (UTC)",
        "no_execution_history": "No execution history found in registry data.",

        # ===================
        # Activity summary module
        # ===================
        "activity_summary_title": "Activity Summary",
        "activity_summary_desc": "Overview of system and browser activity patterns, showing when the device was actively used, significant periods of inactivity, and the distribution of events across different categories.",
        "activity_overview": "Activity Overview",
        "activity_period": "Activity Period (UTC)",
        "duration": "Duration",
        "days": "days",
        "hours": "hours",
        "weeks": "weeks",
        "total_events": "Total Events",
        "avg_events_per_day": "Average Events/Day",
        "no_timeline_events": "No timeline events found for the selected filters.",
        "events_by_type": "Events by Type",
        "events_by_type_desc": "This table shows the distribution of recorded events across different activity categories. Higher counts indicate more frequent activity in that category during the analysis period.",
        "event_type": "Event Type",
        "count": "Count",
        "percentage": "Percentage",
        "daily_activity": "Daily Activity (UTC days)",
        "daily_activity_desc": "Visual overview of system activity intensity per day. Longer bars indicate higher activity.",
        "date": "Date",
        "activity": "Activity",
        "events": "Events",
        "showing_first_days": "Showing first",
        "inactivity_gaps": "Significant Inactivity Gaps",
        "from": "From (UTC)",
        "to": "To (UTC)",
        "no_gaps_found": "No significant inactivity gaps found",
        "event_group_all": "All Events",
        "event_group_browser": "Browser Activity",
        "event_group_downloads": "Downloads",
        "event_group_authentication": "Authentication",
        "event_group_media": "Media Playback",

        # ===================
        # URL summary module
        # ===================
        "url": "URL",
        "urls": "URLs",
        "domain": "Domain",
        "occurrences": "Occurrences",
        "tags": "Tags",
        "first_seen": "First Seen (UTC)",
        "last_seen": "Last Seen (UTC)",
        "no_urls_found": "No URLs found matching the filter criteria.",
        "domains": "domains",
        "distinct_urls": "distinct URLs",
        "filter": "Filter",
        "and_more": "and",
        "more_urls": "more URLs",

        # ===================
        # URL activity timeline module
        # ===================
        "url_activity_title": "URL Activity Timeline",
        "url_activity_description": "Per-domain URL activity with first/last seen timestamps and event counts.",
        "url_activity_summary": "URL Activity Summary",
        "total_url_events": "Total URL Events",
        "unique_urls": "Unique URLs",
        "domain_activity": "Domain Activity",
        "Domains": "Domains",
        "showing": "Showing",
        "of": "of",
        "no_url_events_found": "No URL events found matching the filter criteria.",
        "url_activity_distribution": "Distribution",
        "url_activity_distribution_note": "Distribution: one bar per {interval}, from {first} to {last}, the same time axis for every row. Every {interval} with events has a bar; its height grows with the number of events, relative to the busiest {interval} of the row. Small counts are drawn larger than to scale, so that a single event stays visible.",
        "url_activity_distribution_too_long": "No distribution is drawn: the events span {first} to {last}, too long for the small charts. Use the module URL Visit Timeline, or limit the period with From Date and To Date.",
        "url_activity_distribution_limited": "The small charts are drawn for the first {count} domains.",
        "url_activity_interval_day": "day",
        "url_activity_interval_week": "week",
        "url_activity_interval_month": "month",
        "url_activity_interval_year": "year",

        # ===================
        # URL visit timeline module
        # ===================
        "url_visit_timeline_title": "URL Visit Timeline",
        "url_visit_timeline_description": "Visits and other traces of the chosen URLs or domains over time: one bar per interval, its height the number of records in that interval.",
        "url_visit_timeline_no_selection": "No URLs chosen. Choose at least one tag, reference list or \"URL contains\" text in the settings of this module. Without a choice no chart is drawn, so that the report does not show every URL of the case.",
        "url_visit_timeline_invalid_date": "The date \"{value}\" is not a date in the form YYYY-MM-DD. No chart was drawn.",
        "url_visit_timeline_date_order": "The from date is after the to date. No chart was drawn.",
        "url_visit_timeline_no_records": "No records found for the chosen URLs.",
        "url_visit_timeline_visits": "Visits",
        "url_visit_timeline_other_traces": "Other traces",
        "url_visit_timeline_traces_not_counted": "not counted",
        "url_visit_timeline_none": "none",
        "url_visit_timeline_interval": "Interval: {interval}",
        "url_visit_timeline_interval_day": "day",
        "url_visit_timeline_interval_week": "week (Monday to Sunday)",
        "url_visit_timeline_interval_month": "month",
        "url_visit_timeline_interval_year": "year",
        "url_visit_timeline_presence": "Interval with at least one record",
        "url_visit_timeline_periods": "Periods of activity",
        "url_visit_timeline_period_from": "From (UTC)",
        "url_visit_timeline_period_to": "To (UTC)",
        "url_visit_timeline_period_records": "Records",
        "url_visit_timeline_period_days": "Days with records",
        "url_visit_timeline_period_gap": "Days without records before",
        "url_visit_timeline_periods_note": "A stretch of more than {days} days without records starts a new period. The days are calendar days (UTC).",
        "url_visit_timeline_calendar_hidden": "{count} more months with records are not shown.",
        "url_visit_timeline_periods_hidden": "{count} more periods are not listed.",
        "url_visit_timeline_calendar": "Records per day",
        "url_visit_timeline_calendar_month": "Month",
        "url_visit_timeline_calendar_total": "Total",
        "url_visit_timeline_calendar_gap": "{count} months without records",
        "url_visit_timeline_calendar_note": "Each cell is one day (UTC) with its number of records; the darker the cell, the closer to the busiest day. Runs of months without records are one line.",
        "url_visit_timeline_coarser": "One bar per {wanted} would give more than {max} bars; the chart uses one bar per {interval}.",
        "url_visit_timeline_wide_span": "The records span {first} to {last}. For a finer chart, limit the period with From Date and To Date.",
        "url_visit_timeline_span_too_long": "The records span {first} to {last}: even one bar per year would give more than {max} bars, so no chart is drawn. Limit the period with From Date and To Date.",
        "url_visit_timeline_axis": "Highest count per interval: {count}",
        "url_visit_timeline_untimed": "Records without a time (not in the chart): {count}",
        "url_visit_timeline_note": "Times are UTC. The chart counts the records the evidence still holds. Browsers delete old history (Chromium after about 90 days), so a stretch without records is not proof that the URL was not visited.",
        "url_visit_timeline_time": "Time (UTC)",
        "url_visit_timeline_kind": "Kind",
        "url_visit_timeline_url_or_host": "URL / host",
        "url_visit_timeline_source": "Source file",
        "url_visit_timeline_no_time": "no time",
        "url_visit_timeline_hidden": "{count} more URLs or domains were chosen and are not shown (limit {limit}).",
        "url_visit_timeline_without_records": "{count} chosen URLs or domains have no records to count and are not shown.",
        "url_visit_timeline_kind_visit": "Visit",
        "url_visit_timeline_kind_download": "Download",
        "url_visit_timeline_kind_bookmark": "Bookmark",
        "url_visit_timeline_kind_session_tab": "Session tab entry",
        "url_visit_timeline_kind_cookie_created": "Cookie created",
        "url_visit_timeline_kind_cookie_accessed": "Cookie last access",
        "url_visit_timeline_filter_per_url": "per exact URL",
        "url_visit_timeline_filter_per_domain": "per domain",
        "url_visit_timeline_filter_any_tag": "any tag",
        "url_visit_timeline_filter_tag": "tag: {tag}",
        "url_visit_timeline_filter_any_match": "any reference list",
        "url_visit_timeline_filter_match": "list: {list}",
        "url_visit_timeline_filter_contains": "contains: {text}",
        "url_visit_timeline_filter_or": "or",
        "url_visit_timeline_filter_visits_only": "visits only",

        # ===================
        # Images module
        # ===================
        "no_preview": "No Preview",
        "md5": "MD5",
        "source_date": "Source Date (UTC)",
        # The kind of the time of a picture (#193)
        "image_time_cache_entry": "Cache entry time (UTC)",
        "image_time_file_modified": "File modified time (UTC)",
        "found_by": "Found by",
        "source_offset": "offset {offset} (0x{hex})",
        "copy_path": "Copy",
        "more_sources": "and {count} more, listed after the images",
        "source_after": "1 source, listed after the images",
        "sources_after": "{count} sources, listed after the images",
        "all_sources": "Sources of images with long source lists",
        "more_card_url": "and 1 more URL, listed after the images",
        "more_card_urls": "and {count} more URLs, listed after the images",
        "card_url_after": "1 URL, listed after the images",
        "card_urls_after": "{count} URLs, listed after the images",
        "more_card_cache_key": "and 1 more cache key, listed after the images",
        "more_card_cache_keys": "and {count} more cache keys, listed after the images",
        "card_cache_key_after": "1 cache key, listed after the images",
        "card_cache_keys_after": "{count} cache keys, listed after the images",
        "value_after": "listed in full after the images",
        "all_card_values": "Sources, paths, URLs and cache keys not shown in full on the cards",
        "sources_label": "Sources",
        "cache_keys_label": "Cache keys",
        "all_download_urls": "URLs not shown in full on the cards",
        "all_download_values": "URLs and domains not shown in full on the cards",
        "cards_not_printed_title": "Pictures not printed in full",
        "cards_not_printed_text": "The cards of these pictures did not fit on a page: this PDF leaves them out or prints only a part of them.",
        "no_images_found": "No images found matching the filter criteria.",
        "images": "images",
        "exif_taken": "Taken",
        "exif_camera": "Camera",
        "exif_model": "Model",
        "exif_gps_lat": "GPS Lat",
        "exif_gps_lon": "GPS Lon",
        "showing_x_of_y_images": "Showing {shown} of {total} images",
        "images_auto_description": "Images found on the evidence.",

        # ===================
        # Screenshots module
        # ===================
        "screenshot_captured": "Captured (UTC)",
        "screenshot_uploaded": "Uploaded",
        "screenshot_certificate_not_verified": "Certificate not verified",
        "screenshot_certificate_not_verified_note": "The page was opened although its TLS certificate is not trusted. It may not come from the host in the URL.",
        "screenshot_additional": "Additional Screenshots",
        "screenshots": "screenshot(s)",
        "no_screenshots_found": "No screenshots found.",
        "untitled": "Untitled",
        "total": "Total",

        # ===================
        # Downloaded images module
        # ===================
        "downloaded": "Downloaded (UTC)",
        "size": "Size",
        "no_downloaded_images": "No downloaded images found matching the filter criteria.",
        "downloaded_images_default_title": "Downloaded Images",
        "showing_x_of_y_downloaded": "Showing {shown} of {total} downloaded images",

        # ===================
        # Downloaded images appendix
        # ===================
        "appendix_download_list_title": "Downloaded Images",
        "appendix_download_list_empty": "No downloaded images found.",

        # ===================
        # Download audit appendix
        # ===================
        "appendix_download_audit_title": "Download Audit Trail",
        "appendix_download_audit_empty": "No download audit entries found.",
        "audit_timestamp": "Timestamp (UTC)",
        "audit_outcome": "Outcome",
        "audit_method": "Method",
        "audit_status_code": "Status",
        "audit_duration": "Duration",
        "audit_content_type": "Content Type",
        "audit_reason": "Reason",
        "audit_caller": "Caller",
        "audit_attempts": "Attempts",
        "audit_blocked": "Blocked",
        "audit_entries": "entries",
        "audit_total": "Total",
        "audit_tls": "TLS",
        "audit_tls_verified": "verified",
        "audit_tls_not_verified": "not verified",
        "audit_tls_unknown": "–",
        "audit_tls_note": "Downloads marked 'not verified' were made without checking the TLS certificate of the server.",
        "audit_tls_verified_note": "'verified' means that the download run checked the TLS certificate of every https:// connection. It does not mean that a certificate was accepted or that the file came over TLS: a download whose certificate failed the check has the outcome 'Error' and a reason that starts with 'TLS certificate not verified', and a download from an http:// address, also after a redirect, used a connection without a certificate.",

        # ===================
        # Browser Downloads module
        # ===================
        "filename": "Filename",
        "state": "State",
        "start_time": "Start Time (UTC)",
        "end_time": "End Time (UTC)",
        "no_downloads_found": "No browser downloads found matching the filter criteria.",

        # ===================
        # Tagged file list module
        # ===================
        "tagged_file_list_title": "File List",
        "path": "Path",
        "file_name": "File Name",
        "extension": "Ext",
        "modified": "Modified (UTC)",
        "accessed": "Accessed (UTC)",
        "deleted": "deleted",
        "no_files_found": "No files found matching the filter criteria.",
        "files": "files",
        "unlimited": "Unlimited",

        # ===================
        # Credentials module
        # ===================
        "credentials_title": "Stored Credentials",
        "credentials_description": "Overview of saved login credentials found in browser profiles, including usernames, password storage status, and associated websites.",
        "origin_url": "Origin URL",
        "stored_site": "Stored site",
        "username_field": "Username Field",
        "username": "Username",
        "no_username": "(no username)",
        "browser": "Browser",
        "profile": "Profile",
        "password": "Password",
        "last_used": "Last Used (UTC)",
        "stored": "Stored",
        "none": "None",
        "credentials": "credentials",
        "no_credentials_found": "No credentials found matching the filter criteria.",

        # ===================
        # Autofill module
        # ===================
        "autofill_description": "Autofill entries are form field values saved by browsers to assist with repeated data entry. They can reveal personal information such as names, addresses, and email addresses entered into web forms.",
        "field_name": "Field Name",
        "value": "Value",
        "use_count": "Use Count",
        "first_used": "First Used (UTC)",
        "entries": "entries",
        "no_autofill_found": "No autofill entries found matching the filter criteria.",

        # ===================
        # Autofill Form Data module
        # ===================
        "autofill_form_data_title": "Autofill Form Data",
        "autofill_form_data_description": "Autofill data contains values that the browser automatically saved from web forms. This includes usernames, addresses, phone numbers, and other information the user entered on websites. The data shows which fields were filled, when they were first and last used.",
        "autofill_no_domain": "Unknown Domain",

        # ===================
        # Web Storage Details module
        # ===================
        "web_storage_title": "Web Storage Details",
        "web_storage_description": "Web storage allows websites to store data locally in the browser. This section shows key-value pairs that websites have stored, which may contain user preferences, session data, or tracking information.",
        "web_storage_stored_site": "Stored Site",
        "web_storage_key": "Key",
        "web_storage_value": "Value",
        "web_storage_type": "Type",
        "web_storage_local": "Local",
        "web_storage_session": "Session",
        "web_storage_sites": "sites",
        "web_storage_entries": "entries",
        "no_web_storage_entries": "No storage entries found.",
        "no_web_storage_sites": "No web storage sites found matching the filter criteria.",
        "web_storage_tagged_keys_only": "Tagged keys only",
        "web_storage_key_tags": "Key tags",
        "web_storage_show_key_tags": "Show key tags column",
        "no_web_storage_appendix": "No web storage entries found for the selected filters.",

        # ===================
        # Jump Lists module
        # ===================
        "jl_description": "Jump Lists are a Windows feature that tracks recently and frequently used items per application. They are stored as .lnk shortcut files and can contain file paths, URLs, and access timestamps. This data provides insight into which applications were used and what documents or websites were accessed.",
        "jl_application": "Application",
        "jl_appid": "App ID",
        "jl_title": "Title",
        "jl_url": "URL",
        "jl_target_path": "Target Path",
        "jl_access_time": "Access Time (UTC)",
        "jl_creation_time": "Creation Time (UTC)",
        "jl_access_count": "Access Count",
        "jl_pin_status": "Pin Status",
        "jl_jumplist_path": "Jump List Path",
        "jl_entries": "entries",
        "no_jump_lists_found": "No jump list entries found matching the filter criteria.",

        # ===================
        # Cookies appendix module
        # ===================
        "cookie_name": "Name",
        "cookie_domain": "Domain",
        "cookie_browser": "Browser",
        "cookie_path": "Path",
        "cookie_value": "Value",
        "cookie_expires": "Expires (UTC)",
        "cookie_last_access": "Last Access (UTC)",
        "cookie_creation": "Created (UTC)",
        "cookie_flags": "Flags",
        "no_cookies_found": "No cookies found matching the filter criteria.",

        # ===================
        # Installed Applications module
        # ===================
        "installed_applications_title": "Installed Applications",
        "no_installed_applications_found": "No installed applications found matching the filter criteria.",
        "applications": "applications",

        # ===================
        # Application Execution module
        # ===================
        "application_execution_title": "Application Execution",
        "application_execution_description": "Application execution artifacts are derived from Windows UserAssist entries and indicate which programs were launched by a user. They can include execution counts, focus data, and the last observed run time for each application path.",
        "application_path": "Application Path",
        "no_application_execution_found": "No application execution entries found matching the filter criteria.",

        # ===================
        # Bookmarks module
        # ===================
        "bookmarks_title": "Bookmarks",
        "bookmark_title": "Title",
        "bookmark_url": "URL",
        "bookmark_folder": "Folder",
        "bookmark_date_added": "Date Added (UTC)",
        "bookmark_browser": "Browser",
        "no_bookmarks_found": "No bookmarks found matching the filter criteria.",
        "bookmarks": "bookmarks",

        # ===================
        # Browser History module
        # ===================
        "browser_history_title": "Browser History",
        "browser_history_description": "Browser history records websites visited by the user, including page titles, visit times, and how the pages were accessed. This data provides insight into browsing patterns and user activity.",
        "browser_history_visit_time": "Visit Time (UTC)",
        "browser_history_visit_count": "Visits",
        "browser_history_transition_type": "Access Type",
        "browser_history_entries": "entries",
        "no_browser_history_found": "No browser history entries found matching the filter criteria.",

        # ===================
        # Site Engagement module
        # ===================
        "site_engagement_title": "Site Engagement",
        "site_engagement_description": "Site engagement data shows how often and how intensively a user has interacted with websites. This includes visit frequency, session duration, and media playback activity.",
        "site_engagement_origin": "Origin",
        "site_engagement_type": "Type",
        "site_engagement_type_site": "Site",
        "site_engagement_type_media": "Media",
        "site_engagement_score": "Score",
        "site_engagement_visits": "Visits",
        "site_engagement_last_engagement": "Last Engagement (UTC)",
        "site_engagement_entries": "entries",
        "site_engagement_min_score": "score ≥ {score}",
        "no_site_engagement_found": "No site engagement data found matching the filter criteria.",
        "site_engagement_table_site": "Site Engagement",
        "site_engagement_table_media": "Media Engagement",
        "site_engagement_points_today": "Points Today",
        "site_engagement_last_shortcut": "Last Shortcut Launch (UTC)",
        "site_engagement_playbacks": "Playbacks",
        "site_engagement_last_playback": "Last Playback (UTC)",
        "site_engagement_source_path": "Source Path",
        "no_media_engagement_found": "No media engagement data found matching the filter criteria.",
        "sort_score_highest": "highest score first",
        "sort_score_lowest": "lowest score first",
        "sort_visits_most": "most visits first",
        "sort_visits_least": "least visits first",

        # ===================
        # Appendix URL list
        # ===================
        "no_urls_for_filters": "No URLs found for the selected filters.",

        # ===================
        # Site Permissions module / appendix
        # ===================
        "site_permissions_title": "Site Permissions",
        "site_permissions_description": "Site permissions control what capabilities websites are granted, such as notifications, geolocation, camera, and microphone access.",
        "site_permissions_origin": "Origin",
        "site_permissions_type": "Permission Type",
        "site_permissions_value": "Value",
        "site_permissions_granted_at": "Granted At (UTC)",
        "site_permissions_expires_at": "Expires At (UTC)",
        "no_site_permissions_found": "No site permissions found matching the filter criteria.",

        # ===================
        # Common / shared
        # ===================
        "showing_x_of_y": "showing {shown} of {total}",
        "and_x_more": "... and {count} more items not shown",
        "and_x_more_urls": "... and {count} more URLs",
        "no_data": "No data found.",
        "error_loading": "Error loading data",
        "unknown": "Unknown",
        # Partition of an os_indicators row (shown with more than one partition)
        "partition": "Partition",
        "partition_number": "Partition {number}",
        "partition_not_recorded": "Partition not recorded",
        "partition_value_not_recorded": "Not recorded",
        "filter_any_tag": "with any tag",
        "filter_tagged": "tagged \"{tag}\"",
        "filter_any_match": "with any match",
        "filter_matching": "matching \"{match}\"",
        "filter_any_source": "from any source",
        "filter_from_source": "from \"{source}\"",
        "filter_grouped_by_domain": "grouped by domain",
        "filter_sorted_by": "sorted by {sort}",
        "filter_all_files": "all files",
        "filter_all_urls": "all URLs",
        "filter_all_domains": "All domains",
        "filter_any_tagged": "Any tagged",
        "filter_tag_label": "Tag: {tag}",
        "filter_all_tags": "All tags",
        "filter_all_matches": "All matches",
        "filter_any_hash_match": "Any hash match",
        "filter_match_label": "Match: {match}",
        "filter_domain_label": "Domain: {domain}",
        "filter_tagged_urls": "tagged URLs",
        "filter_matched_urls": "matched URLs",
        "filter_tag_value": "tag: {tag}",
        "filter_match_value": "match: {match}",
        "filter_domain_contains": "domain contains: {domain}",
        "filter_min_occurrences": "≥{count} occurrences",
        "filter_including_deleted": "including deleted",
        "sort_newest_first": "newest first",
        "sort_oldest_first": "oldest first",
        "sort_name_az": "name A-Z",
        "sort_name_za": "name Z-A",
        "sort_path_az": "path A-Z",
        "sort_path_za": "path Z-A",
        "sort_most_frequent_first": "most frequent first",
        "sort_least_frequent_first": "least frequent first",
        "sort_first_seen_newest": "first seen newest",
        "sort_first_seen_oldest": "first seen oldest",
        "sort_last_seen_newest": "last seen newest",
        "sort_last_seen_oldest": "last seen oldest",
        "sort_url_az": "URL A-Z",
        "sort_url_za": "URL Z-A",
        "sort_largest_first": "largest first",
        "sort_smallest_first": "smallest first",
        "sort_domain_shortest_first": "domain shortest first",
        "sort_domain_longest_first": "domain longest first",

        # ===================
        # Search term frequency module
        # ===================
        "search_term_frequency_title": "Search Term Frequency",
        "search_term_frequency_desc": "Aggregated view of search terms grouped by term, showing how often each term was searched along with the first and last time it was seen.",
        "search_browser": "Browser",
        "search_browsers": "Browsers",
        "search_engine": "Search Engine",
        "search_engines": "Search Engines",
        "search_first_seen": "First Seen (UTC)",
        "search_last_seen": "Last Seen (UTC)",
        "search_profile": "Profile",
        "search_profiles": "Profiles",
        "search_time": "Search Time (UTC)",
        "search_terms_label": "search terms",
        "no_search_terms": "No search terms found for the selected filters.",
        "no_search_term_frequencies": "No search terms found matching the filter criteria.",
        "unique_search_terms_label": "unique search terms",

        # ===================
        # Tooling & Dependencies Manifest appendix
        # ===================
        "tooling_application": "Application",
        "tooling_version": "Version",
        "tooling_report_version": "Version that made this report",
        "tooling_report_date": "Report date",
        "tooling_external_programs": "External programs",
        "tooling_no_external_tools": "No external tools recorded.",
        "tooling_tools_unreadable": "The calls of external programs could not be read:",
        "tooling_tool": "Tool",
        "tooling_path": "Path",
        "tooling_calls": "Calls",
        "tooling_last_status": "Last status",
        "tooling_last_exit_code": "Last exit code",
        "tooling_last_run": "Last run (UTC)",
        "tooling_started_by": "Started by (extractor, version)",
        "tooling_tools_note": "The programs were started by the extraction runs on this evidence; under each tool the extractors that started it, with their versions. For most extractors that is the SurfSifter version of the run, which can differ from the version that made this report.",
        "tooling_not_finished": "not finished",
        "tooling_unknown": "unknown",
        "tooling_manifests": "Dependency manifests",
        "tooling_file": "File",
        "tooling_size": "Size (bytes)",
        "tooling_sha256": "SHA-256",
        "tooling_not_available": "not available",
        "tooling_manifests_missing_note": "A file that is not available is not part of this installation.",
        "tooling_vendored": "Vendored files",
        "tooling_no_vendored": "No vendored files present.",
        "tooling_folder": "Folder",
        "tooling_files": "Files",
        "tooling_file_names": "Names",
        "tooling_environment": "Environment of the report workstation",
        "tooling_os": "Operating system",
        "tooling_machine": "Machine",
        "tooling_python": "Python",
        "tooling_dependencies": "Direct dependencies",
        "tooling_dependencies_unreadable": "The dependencies could not be read:",
        "tooling_package": "Package",
        "tooling_constraint": "Required",
        "tooling_installed": "Installed",
        "tooling_sbom_components": "SBOM components",
        "tooling_license": "License",
        "tooling_sbom_unavailable": "No SBOM file is available; no components can be listed.",
        "tooling_sbom_unreadable": "The SBOM file could not be read:",
        "tooling_sbom_shown": "Components shown",
        "tooling_sbom_complete_list": "The complete list is in the SBOM file named above, identified by its SHA-256.",
        "tooling_sbom_scope": "The SBOM describes the Python environment of the build, including its build and test tools.",
    },

    "de": {
        # ===================
        # Base template
        # ===================
        "toc_title": "Inhaltsverzeichnis",
        "page_of": "Seite {page} von {pages}",
        "page": "Seite",
        "of": "von",
        "generated": "Erstellt",
        "appendix": "Anhang",
        "appendix_page": "Anhang",
        "no_content": "Kein Inhalt",
        "no_sections_message": "Diesem Bericht wurden keine Abschnitte hinzugefügt. Verwenden Sie die Registerkarte Berichte, um benutzerdefinierte Abschnitte und Module hinzuzufügen.",

        # Title page labels
        "case_number": "Fallnummer",
        "evidence": "Asservat",
        "investigator": "Ermittler",
        "department": "Abteilung",
        "notes": "Notizen",

        # Author section
        "report_created_by": "Bericht erstellt von",
        "function": "Funktion",
        "name": "Name",
        "date": "Datum",

        # ===================
        # System summary module
        # ===================
        "system_info": "Systeminformationen",
        "user_accounts": "Benutzerkonten",
        "installed_software": "Installierte Software",
        "autostart_entries": "Autostart-Einträge",
        "network_config": "Netzwerkkonfiguration",
        "property": "Eigenschaft",
        "value": "Wert",
        "no_system_info": "Keine Systeminformationen in den Registry-Daten gefunden.",
        "no_users_found": "Keine Benutzerkonten in den Registry-Daten gefunden.",
        "no_software_found": "Keine installierte Software in den Registry-Daten gefunden.",
        "no_autostart_found": "Keine Autostart-Einträge in den Registry-Daten gefunden.",
        "no_network_found": "Keine Netzwerkkonfiguration in den Registry-Daten gefunden.",
        "connected_profiles": "Verbundene Netzwerkprofile",
        "mapped_drives": "Zugeordnete Netzlaufwerke",
        "local_accounts_found": "{count} lokale(s) Konto/Konten in SAM-Hive gefunden",

        # System info field labels
        "os_version": "Betriebssystemversion",
        "os_build": "Build-Nummer",
        "os_display_version": "Anzeigeversion",
        "registered_owner": "Registrierter Besitzer",
        "install_date": "Installationsdatum (Ortsdatum)",
        "os_install_date": "Installationsdatum (UTC)",
        "computer_name": "Computername",
        "timezone": "Zeitzone",
        "timezone_key": "Zeitzonenschlüssel",
        "last_shutdown": "Letzte Abschaltung (UTC)",
        "rdp_status": "RDP-Status",
        "default_browser": "Standardbrowser",
        "downloads_path": "Downloads-Pfad",
        "rdp_enabled": "Aktiviert",
        "rdp_disabled": "Deaktiviert",

        # User table headers
        "username": "Benutzername",
        "profile_path": "Profilpfad",
        "account_type": "Kontotyp",
        "registry_path": "Registry-Pfad",
        "local_account": "Lokales Konto",
        "profile_only": "Nur Profil",

        # Software table
        "software_name": "Softwarename",
        "version": "Version",
        "publisher": "Herausgeber",
        "install_location": "Installationspfad",

        # Autostart table
        "entry_name": "Name",
        "command_path": "Befehl / Pfad",
        "source": "Quelle",
        "run_keys": "Run-Schlüssel (Autostart-Programme)",
        "run_once": "RunOnce",
        "browser_helper_objects": "Browser-Hilfsobjekte (BHO)",
        "clsid": "CLSID",
        "services": "Dienste",
        "service_name": "Dienstname",
        "type": "Typ",

        # Network labels
        "dhcp_ip": "DHCP-IP-Adresse",
        "dns_server": "DNS-Server",
        "default_gateway": "Standardgateway",
        "dhcp_server": "DHCP-Server",
        "domain": "Domäne",
        "connected_network": "Verbundenes Netzwerk",
        "last_connected": "Zuletzt verbunden",
        "mapped_drive": "Zugeordnetes Laufwerk",
        "interface_config": "Schnittstellenkonfiguration",
        "network_profiles": "Netzwerkprofile",
        "profile_created": "Erstellt",
        "profile_time_utc": "UTC",
        "profile_time_local": "Ortszeit",
        "profile_time_no_utc": "keine UTC",
        "profile_time_no_utc_zone_unknown": "Zeitzone unbekannt",
        "profile_time_no_utc_rule": "Zeitzonenregel nicht lesbar",
        "profile_time_no_utc_repeated": "Stunde doppelt am Ende der Sommerzeit",
        "profile_time_no_utc_skipped": "Stunde übersprungen am Beginn der Sommerzeit",
        "profile_time_no_utc_earlier": "früherer Lauf von Registry Reader",
        "profile_time_unreadable": "Zeit nicht lesbar (Daten hexadezimal)",
        "network_profile_times_note": "Windows schreibt Erstellt und Zuletzt verbunden in der Ortszeit des Systems. Die erste Zeile ist UTC, berechnet mit den Zeitzonenregeln aus dem Beweismittel, wie sie bei der Sicherung eingestellt waren ({zone}); die zweite Zeile ist die Zeit, wie sie geschrieben wurde. Eine Zeit, die geschrieben wurde, als das System eine andere Zeitzone oder Sommerzeit-Einstellung hatte, weicht um den Unterschied ab.",
        "network_profile_times_note_no_zone": "Windows schreibt Erstellt und Zuletzt verbunden in der Ortszeit des Systems. Eine Zeit steht, wie sie geschrieben wurde, mit dem Grund, weshalb keine UTC berechnet werden konnte.",
        "network_profile_times_note_earlier": "Zeiten aus einem früheren Lauf von Registry Reader stehen, wie sie geschrieben wurden, ohne UTC; Registry Reader erneut ausführen, um ihre UTC zu erhalten.",
        "profile_name": "Profilname",
        "network_type": "Typ",
        "category": "Kategorie",
        "created": "Erstellt (UTC)",
        "wifi": "WLAN",
        "wired": "Kabel",
        "mobile": "Mobil",
        "private": "Privat",
        "public": "Öffentlich",
        "drive_path": "Netzwerkpfad",
        "proxy_settings": "Proxy-Einstellungen",
        "internet_policy": "Internetrichtlinie",

        # Shell folder paths
        "pictures_path": "Bilderpfad",
        "videos_path": "Videopfad",
        "documents_path": "Dokumentenpfad",
        "desktop_path": "Desktoppfad",

        # Browser detection section
        "browser_detection": "Browsererkennung",
        "registered_browsers": "Registrierte Browser",
        "browser_name": "Browser",
        "browser_app_paths": "Browser-Anwendungspfade",
        "ie_edge_settings": "IE / Edge Einstellungen",
        "no_browser_detection": "Keine Browsererkennungsdaten in den Registry-Daten gefunden.",

        # User activity section
        "user_activity_title": "Benutzeraktivität",
        "recent_images": "Kürzlich aufgerufene Bilder",
        "typed_urls": "Eingegebene URLs (IE/Edge)",
        "typed_paths_title": "Eingegebene Pfade (Explorer)",
        "recent_documents": "Zuletzt verwendete Dokumente",
        "open_save_mru": "Öffnen/Speichern-Dialogverlauf",
        "open_save_last_visited": "Zuletzt besuchte Ordner (Öffnen/Speichern)",
        "explorer_searches": "Explorer-Suchbegriffe",
        "search_term": "Suchbegriff",
        "no_user_activity": "Keine Benutzeraktivitätsdaten in den Registry-Daten gefunden.",

        # Execution history section
        "execution_history": "Ausführungsverlauf",
        "program_path": "Programmpfad",
        "run_count": "Ausführungen",
        "focus_count": "Fokus-Anzahl",
        "focus_time": "Fokus-Zeit",
        "last_run": "Letzte Ausführung (UTC)",
        "no_execution_history": "Kein Ausführungsverlauf in den Registry-Daten gefunden.",

        # ===================
        # Activity summary module
        # ===================
        "activity_summary_title": "Aktivitätsübersicht",
        "activity_summary_desc": "Überblick über System- und Browser-Aktivitätsmuster, der zeigt, wann das Gerät aktiv genutzt wurde, signifikante Inaktivitätsphasen sowie die Verteilung der Ereignisse über verschiedene Kategorien.",
        "activity_overview": "Aktivitätsübersicht",
        "activity_period": "Aktivitätszeitraum (UTC)",
        "duration": "Dauer",
        "days": "Tage",
        "hours": "Stunden",
        "weeks": "Wochen",
        "total_events": "Ereignisse gesamt",
        "avg_events_per_day": "Durchschnittliche Ereignisse/Tag",
        "no_timeline_events": "Keine Zeitleisten-Ereignisse für die ausgewählten Filter gefunden.",
        "events_by_type": "Ereignisse nach Typ",
        "events_by_type_desc": "Diese Tabelle zeigt die Verteilung der aufgezeichneten Ereignisse auf verschiedene Aktivitätskategorien. Höhere Werte deuten auf häufigere Aktivität in dieser Kategorie während des Analysezeitraums hin.",
        "event_type": "Ereignistyp",
        "count": "Anzahl",
        "percentage": "Prozent",
        "daily_activity": "Tägliche Aktivität (Tage in UTC)",
        "daily_activity_desc": "Visuelle Übersicht der Systemaktivitätsintensität pro Tag. Längere Balken zeigen höhere Aktivität an.",
        "date": "Datum",
        "activity": "Aktivität",
        "events": "Ereignisse",
        "showing_first_days": "Zeige erste",
        "inactivity_gaps": "Signifikante Inaktivitätslücken",
        "from": "Von (UTC)",
        "to": "Bis (UTC)",
        "no_gaps_found": "Keine signifikanten Inaktivitätslücken gefunden",
        "event_group_all": "Alle Ereignisse",
        "event_group_browser": "Browser-Aktivität",
        "event_group_downloads": "Downloads",
        "event_group_authentication": "Authentifizierung",
        "event_group_media": "Medienwiedergabe",

        # ===================
        # URL summary module
        # ===================
        "url": "URL",
        "urls": "URLs",
        "domain": "Domäne",
        "occurrences": "Vorkommen",
        "tags": "Tags",
        "first_seen": "Zuerst gesehen (UTC)",
        "last_seen": "Zuletzt gesehen (UTC)",
        "no_urls_found": "Keine URLs gefunden, die den Filterkriterien entsprechen.",
        "domains": "Domänen",
        "distinct_urls": "verschiedene URLs",
        "filter": "Filter",
        "and_more": "und",
        "more_urls": "weitere URLs",

        # ===================
        # URL activity timeline module
        # ===================
        "url_activity_title": "URL-Aktivitätszeitachse",
        "url_activity_description": "URL-Aktivität pro Domäne mit Zeitstempeln des ersten/letzten Auftretens und Ereigniszählung.",
        "url_activity_summary": "URL-Aktivitätsübersicht",
        "total_url_events": "URL-Ereignisse gesamt",
        "unique_urls": "Eindeutige URLs",
        "domain_activity": "Domänenaktivität",
        "Domains": "Domänen",
        "showing": "Zeige",
        "of": "von",
        "no_url_events_found": "Keine URL-Ereignisse gefunden, die den Filterkriterien entsprechen.",
        "url_activity_distribution": "Verteilung",
        "url_activity_distribution_note": "Verteilung: ein Balken pro {interval}, von {first} bis {last}, dieselbe Zeitachse für jede Zeile. Jede(r) {interval} mit Ereignissen hat einen Balken; seine Höhe wächst mit der Zahl der Ereignisse, relativ zum stärksten Intervall der Zeile. Kleine Zahlen sind größer als maßstäblich gezeichnet, damit ein einzelnes Ereignis sichtbar bleibt.",
        "url_activity_distribution_too_long": "Keine Verteilung gezeichnet: Die Ereignisse reichen von {first} bis {last}, zu lang für die kleinen Diagramme. Verwenden Sie das Modul URL-Besuchsverlauf oder begrenzen Sie den Zeitraum mit Von-Datum und Bis-Datum.",
        "url_activity_distribution_limited": "Die kleinen Diagramme sind für die ersten {count} Domänen gezeichnet.",
        "url_activity_interval_day": "Tag",
        "url_activity_interval_week": "Woche",
        "url_activity_interval_month": "Monat",
        "url_activity_interval_year": "Jahr",

        # ===================
        # URL visit timeline module
        # ===================
        "url_visit_timeline_title": "URL-Besuchsverlauf",
        "url_visit_timeline_description": "Besuche und andere Spuren der gewählten URLs oder Domänen über die Zeit: ein Balken pro Intervall, seine Höhe die Zahl der Einträge in diesem Intervall.",
        "url_visit_timeline_no_selection": "Keine URLs gewählt. Wählen Sie in den Einstellungen dieses Moduls mindestens ein Tag, eine Referenzliste oder einen Text bei \"URL enthält\". Ohne Auswahl wird kein Diagramm gezeichnet, damit der Bericht nicht jede URL des Falls zeigt.",
        "url_visit_timeline_invalid_date": "Das Datum \"{value}\" ist kein Datum der Form JJJJ-MM-TT. Es wurde kein Diagramm gezeichnet.",
        "url_visit_timeline_date_order": "Das Von-Datum liegt nach dem Bis-Datum. Es wurde kein Diagramm gezeichnet.",
        "url_visit_timeline_no_records": "Keine Einträge zu den gewählten URLs gefunden.",
        "url_visit_timeline_visits": "Besuche",
        "url_visit_timeline_other_traces": "Andere Spuren",
        "url_visit_timeline_traces_not_counted": "nicht gezählt",
        "url_visit_timeline_none": "keine",
        "url_visit_timeline_interval": "Intervall: {interval}",
        "url_visit_timeline_interval_day": "Tag",
        "url_visit_timeline_interval_week": "Woche (Montag bis Sonntag)",
        "url_visit_timeline_interval_month": "Monat",
        "url_visit_timeline_interval_year": "Jahr",
        "url_visit_timeline_presence": "Intervall mit mindestens einem Eintrag",
        "url_visit_timeline_periods": "Aktivitätsperioden",
        "url_visit_timeline_period_from": "Von (UTC)",
        "url_visit_timeline_period_to": "Bis (UTC)",
        "url_visit_timeline_period_records": "Einträge",
        "url_visit_timeline_period_days": "Tage mit Einträgen",
        "url_visit_timeline_period_gap": "Tage ohne Einträge davor",
        "url_visit_timeline_periods_note": "Eine Strecke von mehr als {days} Tagen ohne Einträge beginnt eine neue Periode. Gezählt werden Kalendertage (UTC).",
        "url_visit_timeline_calendar_hidden": "{count} weitere Monate mit Einträgen werden nicht gezeigt.",
        "url_visit_timeline_periods_hidden": "{count} weitere Perioden sind nicht aufgeführt.",
        "url_visit_timeline_calendar": "Einträge pro Tag",
        "url_visit_timeline_calendar_month": "Monat",
        "url_visit_timeline_calendar_total": "Total",
        "url_visit_timeline_calendar_gap": "{count} Monate ohne Einträge",
        "url_visit_timeline_calendar_note": "Jede Zelle ist ein Tag (UTC) mit der Zahl seiner Einträge; je dunkler die Zelle, desto näher am Tag mit den meisten Einträgen. Folgen von Monaten ohne Einträge stehen auf einer Zeile.",
        "url_visit_timeline_coarser": "Ein Balken pro {wanted} ergäbe mehr als {max} Balken; das Diagramm zeigt einen Balken pro {interval}.",
        "url_visit_timeline_wide_span": "Die Einträge reichen von {first} bis {last}. Für ein feineres Diagramm den Zeitraum mit Von-Datum und Bis-Datum begrenzen.",
        "url_visit_timeline_span_too_long": "Die Einträge reichen von {first} bis {last}: Selbst ein Balken pro Jahr ergäbe mehr als {max} Balken, darum wird kein Diagramm gezeichnet. Den Zeitraum mit Von-Datum und Bis-Datum begrenzen.",
        "url_visit_timeline_axis": "Höchste Zahl pro Intervall: {count}",
        "url_visit_timeline_untimed": "Einträge ohne Zeit (nicht im Diagramm): {count}",
        "url_visit_timeline_note": "Zeiten in UTC. Das Diagramm zählt die Einträge, die das Beweismittel noch enthält. Browser löschen alten Verlauf (Chromium nach etwa 90 Tagen); eine Strecke ohne Einträge beweist daher nicht, dass die URL nicht besucht wurde.",
        "url_visit_timeline_time": "Zeit (UTC)",
        "url_visit_timeline_kind": "Art",
        "url_visit_timeline_url_or_host": "URL / Host",
        "url_visit_timeline_source": "Quelldatei",
        "url_visit_timeline_no_time": "keine Zeit",
        "url_visit_timeline_hidden": "{count} weitere URLs oder Domänen wurden gewählt und werden nicht gezeigt (Limit {limit}).",
        "url_visit_timeline_without_records": "{count} gewählte URLs oder Domänen haben keine zu zählenden Einträge und werden nicht gezeigt.",
        "url_visit_timeline_kind_visit": "Besuch",
        "url_visit_timeline_kind_download": "Download",
        "url_visit_timeline_kind_bookmark": "Lesezeichen",
        "url_visit_timeline_kind_session_tab": "Sitzungs-Tab-Eintrag",
        "url_visit_timeline_kind_cookie_created": "Cookie erstellt",
        "url_visit_timeline_kind_cookie_accessed": "Cookie letzter Zugriff",
        "url_visit_timeline_filter_per_url": "pro exakter URL",
        "url_visit_timeline_filter_per_domain": "pro Domäne",
        "url_visit_timeline_filter_any_tag": "beliebiges Tag",
        "url_visit_timeline_filter_tag": "Tag: {tag}",
        "url_visit_timeline_filter_any_match": "beliebige Referenzliste",
        "url_visit_timeline_filter_match": "Liste: {list}",
        "url_visit_timeline_filter_contains": "enthält: {text}",
        "url_visit_timeline_filter_or": "oder",
        "url_visit_timeline_filter_visits_only": "nur Besuche",

        # ===================
        # Images module
        # ===================
        "no_preview": "Keine Vorschau",
        "md5": "MD5",
        "source_date": "Quelldatum (UTC)",
        # Die Art der Zeit eines Bildes (#193)
        "image_time_cache_entry": "Zeit des Cache-Eintrags (UTC)",
        "image_time_file_modified": "Änderungszeit der Datei (UTC)",
        "found_by": "Gefunden von",
        "source_offset": "Offset {offset} (0x{hex})",
        "copy_path": "Kopie",
        "more_sources": "und {count} weitere, nach den Bildern aufgeführt",
        "source_after": "1 Quelle, nach den Bildern aufgeführt",
        "sources_after": "{count} Quellen, nach den Bildern aufgeführt",
        "all_sources": "Quellen der Bilder mit langen Quellenlisten",
        "more_card_url": "und 1 weitere URL, nach den Bildern aufgeführt",
        "more_card_urls": "und {count} weitere URLs, nach den Bildern aufgeführt",
        "card_url_after": "1 URL, nach den Bildern aufgeführt",
        "card_urls_after": "{count} URLs, nach den Bildern aufgeführt",
        "more_card_cache_key": "und 1 weiterer Cache-Schlüssel, nach den Bildern aufgeführt",
        "more_card_cache_keys": "und {count} weitere Cache-Schlüssel, nach den Bildern aufgeführt",
        "card_cache_key_after": "1 Cache-Schlüssel, nach den Bildern aufgeführt",
        "card_cache_keys_after": "{count} Cache-Schlüssel, nach den Bildern aufgeführt",
        "value_after": "vollständig nach den Bildern aufgeführt",
        "all_card_values": "Quellen, Pfade, URLs und Cache-Schlüssel, die auf den Karten nicht vollständig stehen",
        "sources_label": "Quellen",
        "cache_keys_label": "Cache-Schlüssel",
        "all_download_urls": "URLs, die auf den Karten nicht vollständig stehen",
        "all_download_values": "URLs und Domains, die auf den Karten nicht vollständig stehen",
        "cards_not_printed_title": "Nicht vollständig gedruckte Bilder",
        "cards_not_printed_text": "Die Karten dieser Bilder passten nicht auf eine Seite: dieses PDF lässt sie aus oder druckt nur einen Teil davon.",
        "no_images_found": "Keine Bilder gefunden, die den Filterkriterien entsprechen.",
        "images": "Bilder",
        "exif_taken": "Aufgenommen",
        "exif_camera": "Kamera",
        "exif_model": "Modell",
        "exif_gps_lat": "GPS-Breitengrad",
        "exif_gps_lon": "GPS-Längengrad",
        "showing_x_of_y_images": "{shown} von {total} Bildern",
        "images_auto_description": "Bilder welche auf dem Beweismittel gefunden wurden.",

        # ===================
        # Screenshots module
        # ===================
        "screenshot_captured": "Aufgenommen (UTC)",
        "screenshot_uploaded": "Hochgeladen",
        "screenshot_certificate_not_verified": "Zertifikat nicht geprüft",
        "screenshot_certificate_not_verified_note": "Die Seite wurde geöffnet, obwohl ihrem TLS-Zertifikat nicht vertraut wird. Sie stammt möglicherweise nicht vom Host in der URL.",
        "screenshot_additional": "Weitere Screenshots",
        "screenshots": "Screenshot(s)",
        "no_screenshots_found": "Keine Screenshots gefunden.",
        "untitled": "Ohne Titel",
        "total": "Gesamt",

        # ===================
        # Downloaded images module
        # ===================
        "downloaded": "Heruntergeladen (UTC)",
        "size": "Grösse",
        "no_downloaded_images": "Keine heruntergeladenen Bilder gefunden, die den Filterkriterien entsprechen.",
        "downloaded_images_default_title": "Heruntergeladene Bilder",
        "showing_x_of_y_downloaded": "Zeige {shown} von {total} heruntergeladenen Bildern",

        # ===================
        # Downloaded images appendix
        # ===================
        "appendix_download_list_title": "Heruntergeladene Bilder",
        "appendix_download_list_empty": "Keine heruntergeladenen Bilder gefunden.",

        # ===================
        # Download-Audit-Anhang
        # ===================
        "appendix_download_audit_title": "Download-Audit-Protokoll",
        "appendix_download_audit_empty": "Keine Download-Audit-Einträge gefunden.",
        "audit_timestamp": "Zeitstempel (UTC)",
        "audit_outcome": "Ergebnis",
        "audit_method": "Methode",
        "audit_status_code": "Status",
        "audit_duration": "Dauer",
        "audit_content_type": "Inhaltstyp",
        "audit_reason": "Grund",
        "audit_caller": "Aufrufer",
        "audit_attempts": "Versuche",
        "audit_blocked": "Blockiert",
        "audit_entries": "Einträge",
        "audit_total": "Gesamt",
        "audit_tls": "TLS",
        "audit_tls_verified": "geprüft",
        "audit_tls_not_verified": "nicht geprüft",
        "audit_tls_unknown": "–",
        "audit_tls_note": "Downloads mit dem Vermerk \"nicht geprüft\" wurden ohne Prüfung des TLS-Zertifikats des Servers gemacht.",
        "audit_tls_verified_note": "\"geprüft\" bedeutet, dass der Download-Lauf das TLS-Zertifikat jeder https://-Verbindung geprüft hat. Es bedeutet nicht, dass ein Zertifikat angenommen wurde oder dass die Datei über TLS kam: Ein Download, dessen Zertifikat die Prüfung nicht bestanden hat, hat das Ergebnis \"Error\" und einen Grund, der mit \"TLS certificate not verified\" beginnt, und ein Download von einer http://-Adresse, auch nach einer Weiterleitung, lief über eine Verbindung ohne Zertifikat.",

        # ===================
        # Browser Downloads module
        # ===================
        "filename": "Dateiname",
        "state": "Status",
        "start_time": "Startzeit (UTC)",
        "end_time": "Endzeit (UTC)",
        "no_downloads_found": "Keine Browser-Downloads gefunden, die den Filterkriterien entsprechen.",

        # ===================
        # Tagged file list module
        # ===================
        "tagged_file_list_title": "Dateiliste",
        "path": "Pfad",
        "file_name": "Dateiname",
        "extension": "Erw",
        "modified": "Geändert (UTC)",
        "accessed": "Zugegriffen (UTC)",
        "deleted": "gelöscht",
        "no_files_found": "Keine Dateien gefunden, die den Filterkriterien entsprechen.",
        "files": "Dateien",
        "unlimited": "Unbegrenzt",

        # ===================
        # Credentials module
        # ===================
        "credentials_title": "Gespeicherte Anmeldedaten",
        "credentials_description": "Übersicht der in Browserprofilen gespeicherten Anmeldedaten, einschließlich Benutzernamen, Passwortstatus und zugehöriger Websites.",
        "origin_url": "Ursprungs-URL",
        "stored_site": "Gespeicherte Seite",
        "username_field": "Benutzerfeld",
        "username": "Benutzername",
        "no_username": "(kein Benutzername)",
        "browser": "Browser",
        "profile": "Profil",
        "password": "Passwort",
        "last_used": "Zuletzt benutzt (UTC)",
        "stored": "Gespeichert",
        "none": "Keines",
        "credentials": "Anmeldedaten",
        "no_credentials_found": "Keine Anmeldedaten gefunden, die den Filterkriterien entsprechen.",

        # ===================
        # Autofill module
        # ===================
        "autofill_description": "Autofill-Einträge sind Formularfeldwerte, die vom Browser zur Unterstützung bei wiederholter Dateneingabe gespeichert werden. Sie können persönliche Informationen wie Namen, Adressen und E-Mail-Adressen enthalten, die in Webformulare eingegeben wurden.",
        "field_name": "Feldname",
        "value": "Wert",
        "use_count": "Anzahl",
        "first_used": "Erstmals benutzt (UTC)",
        "entries": "Einträge",
        "no_autofill_found": "Keine Autofill-Einträge gefunden, die den Filterkriterien entsprechen.",

        # ===================
        # Autofill Form Data module
        # ===================
        "autofill_form_data_title": "Autofill-Formulardaten",
        "autofill_form_data_description": "Autofill-Daten enthalten Werte, die der Browser automatisch aus Webformularen gespeichert hat. Dazu gehören Benutzernamen, Adressen, Telefonnummern und andere Informationen, die der Benutzer auf Websites eingegeben hat. Die Daten zeigen, welche Felder ausgefüllt wurden und wann sie erstmals und zuletzt verwendet wurden.",
        "autofill_no_domain": "Unbekannte Domain",

        # ===================
        # Web Storage Details module
        # ===================
        "web_storage_title": "Web-Speicher Details",
        "web_storage_description": "Web-Speicher ermöglicht Websites, Daten lokal im Browser zu speichern. Dieser Abschnitt zeigt Schlüssel-Wert-Paare, die von Websites gespeichert wurden und Benutzereinstellungen, Sitzungsdaten oder Tracking-Informationen enthalten können.",
        "web_storage_stored_site": "Gespeicherte Seite",
        "web_storage_key": "Schlüssel",
        "web_storage_value": "Wert",
        "web_storage_type": "Typ",
        "web_storage_local": "Lokal",
        "web_storage_session": "Sitzung",
        "web_storage_sites": "Seiten",
        "web_storage_entries": "Einträge",
        "no_web_storage_entries": "Keine Speichereinträge gefunden.",
        "no_web_storage_sites": "Keine Web-Storage-Seiten gefunden, die den Filterkriterien entsprechen.",
        "web_storage_tagged_keys_only": "Nur markierte Schlüssel",
        "web_storage_key_tags": "Schlüssel-Tags",
        "web_storage_show_key_tags": "Schlüssel-Tags Spalte anzeigen",
        "no_web_storage_appendix": "Keine Web-Speicher-Einträge für die ausgewählten Filter gefunden.",

        # ===================
        # Jump Lists module
        # ===================
        "jl_description": "Sprunglisten (Jump Lists) sind eine Windows-Funktion, die kürzlich und häufig verwendete Elemente pro Anwendung erfasst. Sie werden als .lnk-Verknüpfungsdateien gespeichert und können Dateipfade, URLs und Zugriffszeitstempel enthalten. Diese Daten geben Aufschluss darüber, welche Anwendungen verwendet und welche Dokumente oder Websites aufgerufen wurden.",
        "jl_application": "Anwendung",
        "jl_appid": "App-ID",
        "jl_title": "Titel",
        "jl_url": "URL",
        "jl_target_path": "Zielpfad",
        "jl_access_time": "Zugriffszeit (UTC)",
        "jl_creation_time": "Erstellungszeit (UTC)",
        "jl_access_count": "Zugriffe",
        "jl_pin_status": "Anheftstatus",
        "jl_jumplist_path": "Sprunglisten-Pfad",
        "jl_entries": "Einträge",
        "no_jump_lists_found": "Keine Sprunglisten-Einträge gefunden, die den Filterkriterien entsprechen.",

        # ===================
        # Cookies appendix module
        # ===================
        "cookie_name": "Name",
        "cookie_domain": "Domain",
        "cookie_browser": "Browser",
        "cookie_path": "Pfad",
        "cookie_value": "Wert",
        "cookie_expires": "Läuft ab (UTC)",
        "cookie_last_access": "Letzter Zugriff (UTC)",
        "cookie_creation": "Erstellt (UTC)",
        "cookie_flags": "Flags",
        "no_cookies_found": "Keine Cookies gefunden, die den Filterkriterien entsprechen.",

        # ===================
        # Installed Applications module
        # ===================
        "installed_applications_title": "Installierte Anwendungen",
        "no_installed_applications_found": "Keine installierten Anwendungen gefunden, die den Filterkriterien entsprechen.",
        "applications": "Anwendungen",

        # ===================
        # Application Execution module
        # ===================
        "application_execution_title": "Anwendungsausführung",
        "application_execution_description": "Artefakte zur Anwendungsausführung stammen aus Windows-UserAssist-Einträgen und zeigen, welche Programme von einem Benutzer gestartet wurden. Sie können Ausführungsanzahl, Fokusdaten und die zuletzt beobachtete Ausführungszeit pro Anwendungspfad enthalten.",
        "application_path": "Anwendungspfad",
        "no_application_execution_found": "Keine Anwendungsausführungs-Einträge gefunden, die den Filterkriterien entsprechen.",

        # ===================
        # Bookmarks module
        # ===================
        "bookmarks_title": "Lesezeichen",
        "bookmark_title": "Titel",
        "bookmark_url": "URL",
        "bookmark_folder": "Ordner",
        "bookmark_date_added": "Hinzugefügt (UTC)",
        "bookmark_browser": "Browser",
        "no_bookmarks_found": "Keine Lesezeichen gefunden, die den Filterkriterien entsprechen.",
        "bookmarks": "Lesezeichen",

        # ===================
        # Browser History module
        # ===================
        "browser_history_title": "Browserverlauf",
        "browser_history_description": "Der Browserverlauf dokumentiert die vom Benutzer besuchten Websites, einschliesslich Seitentitel, Besuchszeiten und wie die Seiten aufgerufen wurden. Diese Daten geben Einblick in Surfmuster und Benutzeraktivitäten.",
        "browser_history_visit_time": "Besuchszeit (UTC)",
        "browser_history_visit_count": "Besuche",
        "browser_history_transition_type": "Zugriffsart",
        "browser_history_entries": "Einträge",
        "no_browser_history_found": "Keine Browserverlaufseinträge gefunden, die den Filterkriterien entsprechen.",

        # ===================
        # Site Engagement module
        # ===================
        "site_engagement_title": "Seitenaktivität",
        "site_engagement_description": "Seitenaktivitätsdaten zeigen, wie oft und wie intensiv ein Benutzer mit Websites interagiert hat. Dies umfasst Besuchshäufigkeit, Sitzungsdauer und Medienwiedergabe-Aktivität.",
        "site_engagement_origin": "Ursprung",
        "site_engagement_type": "Typ",
        "site_engagement_type_site": "Seite",
        "site_engagement_type_media": "Medien",
        "site_engagement_score": "Punktzahl",
        "site_engagement_visits": "Besuche",
        "site_engagement_last_engagement": "Letzte Aktivität (UTC)",
        "site_engagement_entries": "Einträge",
        "site_engagement_min_score": "Punktzahl ≥ {score}",
        "no_site_engagement_found": "Keine Seitenaktivitätsdaten gefunden, die den Filterkriterien entsprechen.",
        "site_engagement_table_site": "Seitenaktivität",
        "site_engagement_table_media": "Medienaktivität",
        "site_engagement_points_today": "Punkte heute",
        "site_engagement_last_shortcut": "Letzter Start über Verknüpfung (UTC)",
        "site_engagement_playbacks": "Wiedergaben",
        "site_engagement_last_playback": "Letzte Wiedergabe (UTC)",
        "site_engagement_source_path": "Quellpfad",
        "no_media_engagement_found": "Keine Medienaktivitätsdaten gefunden, die den Filterkriterien entsprechen.",
        "sort_score_highest": "höchste Punktzahl zuerst",
        "sort_score_lowest": "niedrigste Punktzahl zuerst",
        "sort_visits_most": "meiste Besuche zuerst",
        "sort_visits_least": "wenigste Besuche zuerst",

        # ===================
        # Appendix URL list
        # ===================
        "no_urls_for_filters": "Keine URLs für die ausgewählten Filter gefunden.",

        # ===================
        # Site Permissions module / appendix
        # ===================
        "site_permissions_title": "Website-Berechtigungen",
        "site_permissions_description": "Website-Berechtigungen steuern, welche Funktionen Websites gewährt werden, z. B. Benachrichtigungen, Standort, Kamera- und Mikrofonzugriff.",
        "site_permissions_origin": "Ursprung",
        "site_permissions_type": "Berechtigungstyp",
        "site_permissions_value": "Wert",
        "site_permissions_granted_at": "Erteilt am (UTC)",
        "site_permissions_expires_at": "Läuft ab am (UTC)",
        "no_site_permissions_found": "Keine Website-Berechtigungen gefunden, die den Filterkriterien entsprechen.",

        # ===================
        # Common / shared
        # ===================
        "showing_x_of_y": "zeige {shown} von {total}",
        "and_x_more": "... und {count} weitere Einträge nicht angezeigt",
        "and_x_more_urls": "... und {count} weitere URLs",
        "no_data": "Keine Daten gefunden.",
        "error_loading": "Fehler beim Laden der Daten",
        "unknown": "Unbekannt",
        # Partition einer os_indicators-Zeile (nur bei mehr als einer Partition)
        "partition": "Partition",
        "partition_number": "Partition {number}",
        "partition_not_recorded": "Partition nicht erfasst",
        "partition_value_not_recorded": "Nicht erfasst",
        "filter_any_tag": "mit beliebigem Tag",
        "filter_tagged": "markiert mit \"{tag}\"",
        "filter_any_match": "mit beliebigem Treffer",
        "filter_matching": "entspricht \"{match}\"",
        "filter_any_source": "aus beliebiger Quelle",
        "filter_from_source": "aus \"{source}\"",
        "filter_grouped_by_domain": "nach Domain gruppiert",
        "filter_sorted_by": "sortiert nach {sort}",
        "filter_all_files": "alle Dateien",
        "filter_all_urls": "alle URLs",
        "filter_all_domains": "Alle Domains",
        "filter_any_tagged": "Beliebig markiert",
        "filter_tag_label": "Tag: {tag}",
        "filter_all_tags": "Alle Tags",
        "filter_all_matches": "Alle Treffer",
        "filter_any_hash_match": "Beliebiger Hash-Treffer",
        "filter_match_label": "Treffer: {match}",
        "filter_domain_label": "Domain: {domain}",
        "filter_tagged_urls": "markierte URLs",
        "filter_matched_urls": "übereinstimmende URLs",
        "filter_tag_value": "Tag: {tag}",
        "filter_match_value": "Treffer: {match}",
        "filter_domain_contains": "Domain enthält: {domain}",
        "filter_min_occurrences": "≥{count} Vorkommen",
        "filter_including_deleted": "einschliesslich gelöschter Dateien",
        "sort_newest_first": "neueste zuerst",
        "sort_oldest_first": "älteste zuerst",
        "sort_name_az": "Name A-Z",
        "sort_name_za": "Name Z-A",
        "sort_path_az": "Pfad A-Z",
        "sort_path_za": "Pfad Z-A",
        "sort_most_frequent_first": "häufigste zuerst",
        "sort_least_frequent_first": "seltenste zuerst",
        "sort_first_seen_newest": "zuerst gesehen (neueste)",
        "sort_first_seen_oldest": "zuerst gesehen (älteste)",
        "sort_last_seen_newest": "zuletzt gesehen (neueste)",
        "sort_last_seen_oldest": "zuletzt gesehen (älteste)",
        "sort_url_az": "URL A-Z",
        "sort_url_za": "URL Z-A",
        "sort_largest_first": "grösste zuerst",
        "sort_smallest_first": "kleinste zuerst",
        "sort_domain_shortest_first": "kürzeste Domain zuerst",
        "sort_domain_longest_first": "längste Domain zuerst",

        # ===================
        # Search term frequency module
        # ===================
        "search_term_frequency_title": "Suchbegriff-Häufigkeit",
        "search_term_frequency_desc": "Aggregierte Ansicht der Suchbegriffe, gruppiert nach Begriff, mit Anzahl der Suchen sowie erstem und letztem Auftreten.",
        "search_browser": "Browser",
        "search_browsers": "Browser",
        "search_engine": "Suchmaschine",
        "search_engines": "Suchmaschinen",
        "search_first_seen": "Zuerst gesehen (UTC)",
        "search_last_seen": "Zuletzt gesehen (UTC)",
        "search_profile": "Profil",
        "search_profiles": "Profile",
        "search_time": "Suchzeitpunkt (UTC)",
        "search_terms_label": "Suchbegriffe",
        "no_search_terms": "Keine Suchbegriffe für die gewählten Filter gefunden.",
        "no_search_term_frequencies": "Keine Suchbegriffe entsprechen den Filterkriterien.",
        "unique_search_terms_label": "eindeutige Suchbegriffe",

        # ===================
        # Tooling & Dependencies Manifest appendix
        # ===================
        "tooling_application": "Anwendung",
        "tooling_version": "Version",
        "tooling_report_version": "Version, die diesen Bericht erstellt hat",
        "tooling_report_date": "Berichtsdatum",
        "tooling_external_programs": "Externe Programme",
        "tooling_no_external_tools": "Keine externen Programme protokolliert.",
        "tooling_tools_unreadable": "Die Aufrufe externer Programme konnten nicht gelesen werden:",
        "tooling_tool": "Programm",
        "tooling_path": "Pfad",
        "tooling_calls": "Aufrufe",
        "tooling_last_status": "Letzter Status",
        "tooling_last_exit_code": "Letzter Exit-Code",
        "tooling_last_run": "Letzter Lauf (UTC)",
        "tooling_started_by": "Gestartet von (Extraktor, Version)",
        "tooling_tools_note": "Die Programme wurden von den Extraktionsläufen auf diesem Beweismittel gestartet; unter jedem Programm stehen die Extraktoren, die es gestartet haben, mit ihren Versionen. Bei den meisten Extraktoren ist das die SurfSifter-Version des Laufs, die von der Version abweichen kann, die diesen Bericht erstellt hat.",
        "tooling_not_finished": "nicht beendet",
        "tooling_unknown": "unbekannt",
        "tooling_manifests": "Abhängigkeitsverzeichnisse",
        "tooling_file": "Datei",
        "tooling_size": "Größe (Bytes)",
        "tooling_sha256": "SHA-256",
        "tooling_not_available": "nicht vorhanden",
        "tooling_manifests_missing_note": "Eine nicht vorhandene Datei ist nicht Teil dieser Installation.",
        "tooling_vendored": "Mitgelieferte Dateien",
        "tooling_no_vendored": "Keine mitgelieferten Dateien vorhanden.",
        "tooling_folder": "Ordner",
        "tooling_files": "Dateien",
        "tooling_file_names": "Namen",
        "tooling_environment": "Umgebung des Arbeitsplatzes, der den Bericht erstellt hat",
        "tooling_os": "Betriebssystem",
        "tooling_machine": "Architektur",
        "tooling_python": "Python",
        "tooling_dependencies": "Direkte Abhängigkeiten",
        "tooling_dependencies_unreadable": "Die Abhängigkeiten konnten nicht gelesen werden:",
        "tooling_package": "Paket",
        "tooling_constraint": "Vorgabe",
        "tooling_installed": "Installiert",
        "tooling_sbom_components": "SBOM-Komponenten",
        "tooling_license": "Lizenz",
        "tooling_sbom_unavailable": "Keine SBOM-Datei vorhanden; es können keine Komponenten aufgeführt werden.",
        "tooling_sbom_unreadable": "Die SBOM-Datei konnte nicht gelesen werden:",
        "tooling_sbom_shown": "Angezeigte Komponenten",
        "tooling_sbom_complete_list": "Die vollständige Liste steht in der oben genannten SBOM-Datei, erkennbar an ihrem SHA-256.",
        "tooling_sbom_scope": "Die SBOM beschreibt die Python-Umgebung des Builds, einschließlich seiner Build- und Testwerkzeuge.",
    },
}

SUPPORTED_LOCALES = list(TRANSLATIONS.keys())
DEFAULT_LOCALE = "en"

# Locale display names for UI
LOCALE_NAMES = {
    "en": "English",
    "de": "Deutsch",
}


def get_translations(locale: str = "en") -> TranslationDict:
    """Return translation dict for locale, fallback to English.

    Args:
        locale: Locale code (e.g., "en", "de")

    Returns:
        Dictionary mapping translation keys to localized strings
    """
    return TRANSLATIONS.get(locale, TRANSLATIONS[DEFAULT_LOCALE])


def get_locale_name(locale: str) -> str:
    """Return display name for a locale.

    Args:
        locale: Locale code (e.g., "en", "de")

    Returns:
        Human-readable locale name
    """
    return LOCALE_NAMES.get(locale, locale)


def format_translation(t: TranslationDict, key: str, **kwargs) -> str:
    """Get a translation and format it with provided values.

    Args:
        t: Translation dictionary
        key: Translation key
        **kwargs: Format arguments

    Returns:
        Formatted translation string, or key if not found
    """
    template = t.get(key, key)
    try:
        return template.format(**kwargs)
    except (KeyError, ValueError):
        return template


# Field label mappings for modules (indicator type -> translation key)
SYSTEM_INFO_LABEL_KEYS = {
    "system:os_version": "os_version",
    "system:os_build": "os_build",
    "system:os_display_version": "os_display_version",
    "system:registered_owner": "registered_owner",
    "system:install_date": "os_install_date",
    "system:computer_name": "computer_name",
    "system:timezone_standard": "timezone",
    "system:timezone_key": "timezone_key",
    "system:last_shutdown": "last_shutdown",
    "system:rdp_status": "rdp_status",
    "system:default_browser": "default_browser",
    "system:downloads_path": "downloads_path",
    "system:pictures_path": "pictures_path",
    "system:videos_path": "videos_path",
    "system:documents_path": "documents_path",
    "system:desktop_path": "desktop_path",
}

NETWORK_LABEL_KEYS = {
    "network:dhcp_ip": "dhcp_ip",
    "network:dns_server": "dns_server",
    "network:default_gateway": "default_gateway",
    "network:dhcp_server": "dhcp_server",
    "network:domain": "domain",
    "network:connected_profile": "connected_network",
    "network:profile_last_connected": "last_connected",
    "network:mapped_drive": "mapped_drive",
    "network:proxy_settings": "proxy_settings",
    "network:internet_policy": "internet_policy",
}


def get_field_label(indicator_type: str, locale: str = "en") -> str:
    """Get localized label for a system indicator type.

    Args:
        indicator_type: Indicator type (e.g., "system:os_version")
        locale: Locale code

    Returns:
        Localized label string
    """
    t = get_translations(locale)

    # Check system info labels
    if indicator_type in SYSTEM_INFO_LABEL_KEYS:
        key = SYSTEM_INFO_LABEL_KEYS[indicator_type]
        return t.get(key, key)

    # Check network labels
    if indicator_type in NETWORK_LABEL_KEYS:
        key = NETWORK_LABEL_KEYS[indicator_type]
        return t.get(key, key)

    # Fallback: extract readable name from indicator type
    # e.g., "system:os_version" -> "Os Version"
    if ":" in indicator_type:
        name = indicator_type.split(":")[-1]
    else:
        name = indicator_type
    return name.replace("_", " ").title()
