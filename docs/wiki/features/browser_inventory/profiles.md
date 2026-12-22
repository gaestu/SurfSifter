# Profiles (Subtab)

Profiles subtab - what Firefox, Tor Browser and the Firefox forks keep about their profiles, in three lists.

## Purpose
- See which Firefox profiles a system had, where their folders are and which version used them last.
- Find a profile outside the default folders, or one that is still named but no longer there.
- See the containers of a profile, to read the Container column of Cookies, Restored Tabs and Web Storage.

## Inputs
- The rows of the extractor **Firefox Profiles** (`profiles.ini`, `installs.ini`, `compatibility.ini`, `containers.json`), see [[../../extractors/firefox|Firefox Family]].

## Filters and controls
- Filter: browser. Apply button to run it.
- Double-click or context menu to open the details. The context menu copies the folder, the path as written, the name or the source path.

## Outputs
- **Profiles**: one row per profile that a `profiles.ini` names, and one per profile folder with a `compatibility.ini` that none names.
  - **Folder State**: `Default folder`; `Custom folder` (outside the folders the browser uses by itself); `Deleted` (the file list has only deleted files of it); `Not found` (the file list has no profile there); `Not resolved` (the path cannot be looked up: a network share, the alias of an old macOS version, no path). A profile whose path is found in two places has two rows; **Notes** says if the path was shortened to find it.
  - **Default**: `Of an installation` (an installation starts with this profile), and `Default=1` (the entry of `profiles.ini` for the default profile of all installations). From version 67 on, Firefox starts the profile of its installation, and `Default=1` is mostly a leftover. It is the profile that is started in Firefox 66 and older, in Firefox as a Snap (the standard on Ubuntu), and where a policy or environment variable turns the profiles per installation off.
  - **Last Version**: the version that started the profile last. The file has no earlier version and no time.
  - **In profiles.ini**: `No` for a folder that no `profiles.ini` names, for example a profile removed from the list without its files; `Not known` when a `profiles.ini` could not be read.
- **Installations**: one row per installation and file. The file has a hash of the installation folder, not the folder. **Reserved** (`Locked=1`) means that the profile is the default of this installation and no other installation takes it.
- **Containers**: one row per container of a profile. **Internal** marks those that Firefox made for itself (thumbnails, extension storage) and does not show. **Sites** are the sites that always open in the container (newer versions).

## Notes
- The rows cannot be tagged and are in no report module.
- A container that Firefox makes itself has no name in the file. Its name is shown in English, from its text ID, or from its number in a file of version 8 or later (1 Personal, 2 Work, 3 Banking, 4 Shopping).
- A number is unique within one profile. Firefox does not give it again, until it resets the containers (when the feature is switched off, or when it cannot read `containers.json`); then it starts over. The details show the highest number given since the last reset: a number below it without a container is a container that was deleted.
- An older tab, cookie or session backup can come from before a reset or a change of name. The name shown for it is the one `containers.json` has now.
