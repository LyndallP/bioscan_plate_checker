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


# ---------------------------------------------------------------------------------------------------------------
# Fetch in chunks, one partner at a time (Dec 2026). A single fetch of everything takes ~2 hours and fails as a whole
# if the portal returns one error (502 Bad Gateway on 9 Dec 2026, after 255,500 rows). Each partner is fetched on its
# own, retried a few times, and saved in <raw_path>.chunks/; chunks already saved are kept, so running the fetch again
# only fetches what is missing. A last chunk takes every partner not in the list (new partners).
import glob as _glob
import subprocess as _subprocess
import time as _time


class _Result:
    def __init__(self, returncode, stderr):
        self.returncode, self.stderr = returncode, stderr


def known_partners(dump_paths):
    """Partner codes (gal abbreviation) in the newest readable earlier dump."""
    import pandas as pd
    for p in sorted((p for p in dump_paths if p and os.path.exists(p) and os.path.getsize(p) > 1000),
                    key=os.path.getmtime, reverse=True):
        with open(p) as fh:
            header = fh.readline().rstrip('\n').split('\t')
        col = next((c for c in ('sts_gal_abbreviation', 'gal_abbreviation') if c in header), None)
        if col:
            codes = pd.read_csv(p, sep='\t', dtype=str, usecols=[col])[col].dropna()
            codes = sorted(set(codes) - {'None', ''})
            if codes:
                return codes, p
    raise RuntimeError("No earlier dump with partner codes found; use the single fetch (PORTAL_SINGLE_FETCH=1)")


def _chunk_filter(codes, negate):
    f = {"and_": {"project": {"in_list": {"value": ["BIOSCAN"], "negate": False}},
                  "gal_abbreviation": {"in_list": {"value": codes, "negate": negate}}}}
    return json.dumps(f, separators=(",", ":"))


def fetch_by_partner(cmd, raw_path, partners, tries=4, wait=120, verbose=True):
    """cmd: the tol command (its --filter is replaced per chunk). Writes all chunks joined into raw_path."""
    cdir = raw_path + '.chunks'
    os.makedirs(cdir, exist_ok=True)
    chunks = [(p, [p], False) for p in partners] + [('_other_partners', partners, True)]
    for i, (name, codes, negate) in enumerate(chunks, 1):
        out = os.path.join(cdir, f'{name}.tsv')
        if os.path.exists(out) and os.path.exists(out + '.done'):
            continue
        c = [a if not a.startswith('--filter=') else f'--filter={_chunk_filter(codes, negate)}' for a in cmd]
        for t in range(1, tries + 1):
            with open(out, 'w') as fh:
                r = _subprocess.run(c, stdout=fh, stderr=_subprocess.PIPE, text=True)
            if r.returncode == 0:
                open(out + '.done', 'w').close()
                break
            if verbose:
                print(f"  {name}: attempt {t} failed ({r.stderr.strip().splitlines()[-1][:200] if r.stderr.strip() else 'no message'})", flush=True)
            if t < tries:
                _time.sleep(wait * t)
        else:
            return _Result(1, f"chunk {name} failed {tries} times: {r.stderr[-1000:]}")
        if verbose:
            n = sum(1 for _ in open(out)) - 1
            print(f"  [{i}/{len(chunks)}] {name}: {max(n, 0)} rows", flush=True)
    # join: one header, then every chunk's rows
    header, n = None, 0
    with open(raw_path, 'w') as fout:
        for name, _, _ in chunks:
            with open(os.path.join(cdir, f'{name}.tsv')) as fin:
                h = fin.readline()
                if not h:
                    continue
                if header is None:
                    header = h
                    fout.write(h)
                elif h != header:
                    return _Result(1, f"chunk {name} has a different header")
                for line in fin:
                    fout.write(line)
                    n += 1
    if verbose:
        print(f"  joined {n} rows from {len(chunks)} chunks", flush=True)
    return _Result(0, "")
