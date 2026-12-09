# Handover: BIOSCAN portal dump (`sts_manifests_YYYYMMDD.tsv`)

Last updated 9 December 2026 (Lyndall).

## What it is

A full copy of every BIOSCAN specimen record on the ToL portal: specimen ID, rack (plate), partner, QC result and description on the portal, and the BOLD record (`bold_nuc` = the sequence on BOLD, `bold_processid`, BIN, upload date), plus the manifest fields. About 526,000 rows and 1 GB.

Used by:
- **bioscan_plate_checker** (this repo): `PORTAL_DUMP_TSV` in `config.py`
- **bioscan-qc-flatfile**: the newest file matching `sts_manifest_glob` in its `config/config.json` (now `…/projects/bioscan/100k_paper/output/sts_manifests_*.tsv`)
- the QC v3 sequence check (`BIOSCAN_QC/tranche1/v3run/compare_sequences.py`)

## How to make a new dump (farm)

```bash
cd /nfs/users/nfs_l/lp20/bioscan_plate_checker
git pull
bsub < submit_portal_fetch.sh
```

- Runs `python3 read_portal_dump.py --fetch` as a batch job (conda env `bioscan-ops`, which has the `tol` command at `/software/treeoflife/conda/users/envs/team222/lp20/bioscan-ops/bin/tol`).
- Output: `/lustre/scratch126/tol/teams/lawniczak/users/lp20/bioscan_plate_checker_results/sts_manifests_<today>.tsv` (and `portal_plates_from_dump.csv`).
- Takes about **4 hours** (about 2,200 rows a minute).
- Progress and result:
  ```bash
  R=/lustre/scratch126/tol/teams/lawniczak/users/lp20/bioscan_plate_checker_results
  cat $R/portal_fetch_status.txt                                          # RUNNING / SUCCESS / FAILED
  ls $R/sts_manifests_$(date +%Y%m%d).tsv.portal_names.tsv.chunks/*.done | wc -l   # partners done, of 85
  tail -f $R/portal_fetch_<jobid>.out                                     # one line per partner
  ```
- **If it fails, submit again the same day:** it keeps the partners already fetched and only fetches the rest.
- After a successful fetch, copy the dump to where the flatfile looks for it (or change `sts_manifest_glob`):
  ```bash
  cp $R/sts_manifests_<date>.tsv /lustre/scratch126/tol/teams/lawniczak/projects/bioscan/100k_paper/output/
  ```

Quick test on one plate (seconds, writes to /tmp, does not touch the real outputs), on an interactive node with `conda activate bioscan-ops`:
```bash
PORTAL_TEST_PLATE=HIRW_001 python3 read_portal_dump.py --fetch --input /tmp/portal_test.tsv --output /tmp/portal_test_plates.csv
```

## How it works (changed December 2026)

1. **New portal field names.** In autumn 2026 the portal dropped most source prefixes (the "Provenance" change): `sts_specimen.id` → `specimen.id`, `sts_rackid` → `rackid`, `bioscan_qc_sanger_qc_result` → `sanger_qc_result`, `bioscan_image_url` → `image_url`, the filter field `sts_project` → `project`. The old names return an empty file, with no error.
   - `provenance_mapper.py` (from the portal team) holds the renaming rules.
   - `portal_fields.py` asks the portal for the new names, then **writes the dump with the earlier column names and order**, so every script reading `sts_manifests_*.tsv` works unchanged. Where two earlier fields now map to one (e.g. `bioscan_extra_vernacular` and `vernacular`), both columns are filled.
2. **One partner at a time.** A single fetch of everything failed after 2 hours on 9 Dec 2026 with `502 Bad Gateway` from the portal (`tol` fetches 20 records per request and has no retry or page-size option). The fetch now runs once per partner (84 partners, taken from the newest complete earlier dump), plus a last chunk for any partner not in that list. Each chunk is retried up to 4 times and saved in `<output>.portal_names.tsv.chunks/`; at the end the chunks are joined and converted. `PORTAL_SINGLE_FETCH=1` forces the old single fetch.
3. **Batch job, not inline bsub.** `submit_portal_fetch.sh` is submitted as a file (`bsub < …`) because bsub mangles the JSON filter if the `tol` command is given on the bsub command line. The `#BSUB -G team222` line was removed (Dec 2026).

## Known issues

- `sts_species.sts_scientific_name` is `None` for every row (a portal issue), so "Removed 0 blank wells" in the plate summary is expected.
- A 0-byte `sts_manifests_<date>.tsv` means a failed fetch; delete it (and any `.portal_names.tsv`) before relying on the folder.
- The partner list comes from the newest complete earlier dump; partners registered since then are caught by the last chunk.

## Status on 9 December 2026

Job 598481 running (started 16:22), expected to finish about 20:30. The previous attempt (job 577677) failed with the 502 error after 255,500 rows; its partial file was deleted.

## Code

GitHub: `LyndallP/bioscan_plate_checker` (`read_portal_dump.py`, `portal_fields.py`, `provenance_mapper.py`, `submit_portal_fetch.sh`). Farm copy: `/nfs/users/nfs_l/lp20/bioscan_plate_checker`; Mac copy: `~/Desktop/bioscan_plate_checker`.
