# Quick Start

Use this checklist to get a case running end-to-end.

1. **Create a case**
   - File menu -> **Open/Create Case** -> choose an empty directory
2. **Add evidence**
   - **Add Evidence** -> choose the E01 image (segments auto-detected), or **Add Folder** for a mounted image or a logical copy
3. **Run extractors**
   - Extraction tab -> select desired extractors -> **Start**
4. **Review results**
   - Browse tabs such as **URLs**, **Images**, **Browser Inventory**, **Timeline**
5. **Tag and report**
   - Tag findings -> generate a **PDF report**

## Batch Extraction

The **Case** tab provides an **⚡ Extract & Ingest All Selected** button that runs a chosen set of extractors across multiple evidences in one operation. This opens the **Case-Wide Extract & Ingest** dialog where you can:

- See the selected evidences (read-only list).
- Pick extractors from the full registry with Select All / Select None shortcuts.
- Set the options of an extractor that has settings (**Configure Selected…**; Filesystem Images, bulk_extractor, SwiftBeaver, DPAPI Decrypt). The browser extractors have none and always extract everything.
- Choose an ingestion mode: **Overwrite** or **Skip if exists**. An ingestion replaces the rows the extractor wrote before (see Extraction → What an ingestion does with the earlier rows). **Skip if exists** leaves out the ingestion of an extractor that has rows of its own for the evidence (see the same page).

Evidences are processed sequentially; progress is tracked in the main window.

For a single evidence, the **Extraction** tab's **Run All** button performs the same operation scoped to that evidence only.

---

## Tips
- Extraction is offline and read-only by design.
- Use the **Tools** tab to verify optional external tools are detected.
- If you only need a subset of artifacts, run a smaller extractor set to speed up triage.
