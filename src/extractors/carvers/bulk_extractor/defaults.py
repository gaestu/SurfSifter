"""The settings of bulk_extractor when none are set: read by the extractor and by its settings widget."""
from __future__ import annotations

# email produces url.txt, accts produces telephone.txt etc.
SCANNERS = ("email", "accts")
# The jpeg_carve scanner
CARVE_IMAGES = True
# What an ingestion imports of the output
ARTIFACT_TYPES = ("url",)
