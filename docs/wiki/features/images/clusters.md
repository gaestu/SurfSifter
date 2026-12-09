# Clusters (Subtab)

Clusters subtab - perceptual hash clusters of similar images.

## Purpose
- Group visually similar images for quick triage.
- Review cluster members and export cluster lists.

## Inputs
- Image records with perceptual hashes from the evidence database.

## Filters and controls
- Does not apply the main Images tab filters; clusters are built from all images of the evidence.
- Cluster list with member detail view.
- Actions: Export Clusters CSV, Export Selected, Find Similar, Tag Checked, Check Known Hashes.

## Outputs
- Cluster CSV export saved to disk.
- Tags and hash match results stored in the case database.

## Notes
- Clustering quality depends on available perceptual hashes.
- Once the clusters are loaded, the line beside the page controls says how many images were compared (the images of the evidence that have a perceptual hash, with the number of them whose hash is not valid when there are some) and how many images of the evidence have no perceptual hash; these are in no cluster. Example: `1,234 images compared, 12 without a perceptual hash (not in a cluster)`.
- **Find Similar** and **Export Selected** take the image selected in the member view (the lower part, filled by a click on a cluster); a selected cluster in the upper part does not count. Without a selected member they are off. See the Find Similar and Export Selected section of [[./Overview|Overview]].
