"""
portal_fields.py

The ToL portal renamed its fields (the "Provenance" migration, autumn 2026): most source prefixes were dropped,
e.g. sts_specimen.id -> specimen.id, sts_rackid -> rackid, bioscan_qc_sanger_qc_result -> sanger_qc_result,
bioscan_image_url -> image_url. The renaming rules are those of provenance_mapper.py (from the portal team).

read_portal_dump.py keeps its list of field names in the earlier form, asks the portal for the new names, and then
writes the dump with the earlier column names and column order, so that every script reading
sts_manifests_YYYYMMDD.tsv works as before.

Quick test on one plate (seconds instead of ~2 hours):
    PORTAL_TEST_PLATE=HIRW_001 python3 read_portal_dump.py --fetch --input /tmp/portal_test.tsv
"""
import json
import os

from provenance_mapper import upgrade_field


def new_fields(old_fields_csv):
    """Comma-separated earlier field names -> comma-separated new names (each once, in order)."""
    seen, out = set(), []
    for f in old_fields_csv.split(','):
        n = upgrade_field(f.strip())
        if n not in seen:
            seen.add(n)
            out.append(n)
    return ','.join(out)


def portal_filter():
    """BIOSCAN project filter with the new field name; PORTAL_TEST_PLATE=<plate> limits it to one plate."""
    f = {"and_": {"project": {"in_list": {"value": ["BIOSCAN"], "negate": False}}}}
    plate = os.environ.get("PORTAL_TEST_PLATE", "").strip()
    if plate:
        f["and_"]["rackid"] = {"in_list": {"value": [plate], "negate": False}}
    return json.dumps(f, separators=(",", ":"))


def to_old_layout(raw_path, out_path, old_fields_csv):
    """
    Rewrite a dump fetched with the new field names (raw_path) into the earlier layout (out_path): same column
    names and order as the earlier dumps. Where two earlier fields now map to one new field (e.g.
    bioscan_extra_vernacular and vernacular), both columns get its values. Returns the number of data rows.
    Stops if a requested field is missing from the portal's header.
    """
    old = [f.strip() for f in old_fields_csv.split(',')]
    with open(raw_path, encoding='utf-8') as fin:
        header = fin.readline().rstrip('\n').split('\t')
        pos = {name: i for i, name in enumerate(header)}
        missing = [o for o in old if upgrade_field(o) not in pos]
        if missing:
            raise RuntimeError(f"Fields not in the portal output: {missing[:10]} (header: {header[:10]} ...)")
        idx = [pos[upgrade_field(o)] for o in old]
        n = 0
        with open(out_path, 'w', encoding='utf-8') as fout:
            fout.write('\t'.join(old) + '\n')
            for line in fin:
                v = line.rstrip('\n').split('\t')
                if len(v) < len(header):
                    v += [''] * (len(header) - len(v))
                fout.write('\t'.join(v[i] for i in idx) + '\n')
                n += 1
    return n
