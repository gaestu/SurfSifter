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
- Cluster CSV export saved to disk. It has one row for each image of a cluster: the representative first, with the role `representative` and distance 0, then the other images of the cluster with the role `member`. `cluster_size` is the number of rows of the cluster. A file exported by an earlier version named the representative twice, once as `representative` and once as `member`, and its `cluster_size` was one less than the rows of the cluster. A file exported by an earlier version also had rows for images whose perceptual hash is not 16 hex digits. Such an image could be the representative of a cluster and gather other images. The `hamming_distance` of a row compared with such a hash is not a distance between two hashes of 16 hex digits: it is the distance between the values the library read from the two texts, for example 0 between ` 000000000000000` (with a leading space) and `0000000000000000`, and 64 where the library could not read or compare them.
- Tags and hash match results stored in the case database.

## Notes
- Clustering quality depends on available perceptual hashes.
- Only a perceptual hash of 16 hex digits is compared. Each image with such a hash is in exactly one cluster; an image whose hash is not 16 hex digits is in no cluster: it is neither compared with the others nor a representative. Such images stay in the Grid and the Table as before; no view marks which images have a hash that is not valid (the preview of an image shows its perceptual hash).
- The images are compared in the order of their perceptual hash, and images with the same hash in the order of their SHA-256; the first image of a cluster in this order is its representative. So the clusters, their representatives and the order of the rows in the CSV do not depend on the order in which the images were ingested. (`rel_path` names the copy of the extractor that stored the picture first, so it can differ.) Up to 0.5.1-beta, two databases of the same evidence could name different representatives among images with the same hash.
- A click on a cluster lists its images in the member view, the representative first and once; the label above them counts each image once (`Cluster 1 — 3 similar images:`).
- Once the clusters are loaded, the line beside the page controls says how many images were compared (the images in the clusters), how many images have a perceptual hash that is not valid (named only when there are some) and how many images of the evidence have no perceptual hash; the images with a hash that is not valid and the images without a hash are in no cluster. Example: `1,230 images compared, 4 with a perceptual hash that is not valid (not in a cluster), 12 without a perceptual hash (not in a cluster)`.
- **Find Similar** and **Export Selected** take the image selected in the member view (the lower part, filled by a click on a cluster); a selected cluster in the upper part does not count. Without a selected member they are off. See the Find Similar and Export Selected section of [[./Overview|Overview]].
