# Extractors

This section documents all extractors under `src/extractors/`.

## Browser Families
- Chromium (`chromium.md`) — 17 extractors for Chrome, Chromium, Edge, Brave, Opera, Vivaldi, Yandex Browser, Naver Whale, Comodo Dragon, Comet, and embedded CEF/CefSharp
- Firefox (`firefox.md`) — 16 extractors for Firefox, Firefox ESR, Tor Browser, and the Firefox forks Waterfox, LibreWolf, Floorp, Mullvad Browser, Pale Moon, GNU IceCat and Zen Browser
- Safari (`safari.md`) — 9 extractors for macOS Safari (experimental)
- IE Legacy (`ie-legacy.md`) — 12 extractors for Internet Explorer and Legacy Edge

## Other Extractor Groups
- Carvers (`carvers.md`) — bulk_extractor and SwiftBeaver
- Media (`media.md`) — filesystem image extraction
- System (`system.md`) — registry, Jump Lists, file list enumeration, DPAPI decryption, and macOS plist parsing

## Conventions
- Each family page starts with a high-level overview.
- Each extractor uses an ELT-style split: **Extraction (source)** and **Ingestion (transform + store)**.
- Each extractor has its own subsection with extraction, ingestion, outputs, and notes.
- Patterns are documented either per-extractor or in a shared section for the family.
