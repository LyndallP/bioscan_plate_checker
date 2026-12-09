import sys


FIELD_EXCEPTIONS = {
    'tolid_prefix': 'tolid_prefix',
    'benchling_biospecimen_id': 'biospecimen_accession',
    'calc_sample_abandoned_in_sts_sample_count': 'sample_abandoned_count',
    'calc_topup_required_tolid_count': 'tolid_topup_required_count',
    'calc_individual_exhausted_tolid_count': 'tolid_individual_exhausted_count',
    'benchling_pacbio_completed_sequencing_request_count': 'sequencing_request_pacbio_completed_count',
    'benchling_pacbio_sequencing_request_count': 'sequencing_request_pacbio_count',
    'grit_tolid_grit_curation_grit_scaffolds_total_after_recent_max': 'tolid_curation_scaffolds_total_after_recent_max',
    'grit_tolid_grit_curation_grit_scaffolds_total_after_recent_min': 'tolid_curation_scaffolds_total_after_recent_min',
    'grit_curation_grit_scaffolds_total_after_recent': 'curation_scaffolds_total_after_recent',
    'bioscan_image_url': 'image_url',
    'gn_date_published': 'published_date',
    'sts_preservative_solution': 'preservation_solution',
    'calc_no_null_tolid_tolid_count': 'calc_no_null_tolid_count',
    'sts_sample_benchling_date_assigned_to_lab_min': 'sample_tollab_assign_date_min',
    'labwhere_parentage': 'location_parentage',
    'labwhere_name': 'location_name'
}


def is_summarised_attribute(attribute: str) -> bool:
    return attribute.endswith((
        'min',
        'max',
        'sum',
        'union',
        'recent',
    ))


def remove_attribute_source_prefix(attribute: str, starting_at_index: int = 0) -> str:
    before_substr = attribute[:starting_at_index]
    after_substr = attribute[starting_at_index:]

    # Remove the source prefix.
    # NOTE: This also accounts for 'tolid' being both an object type and a source,
    # as if it's an object type it won't be followed by an underscore
    for source_prefix in (
        'benchling_', 'benchling_pacbio_', 'benchling_pacbio_completed_', 'gn_', 'goat_',
        'grit_', 'informatics_', 'mlwh_', 'sts_', 'tolid_', 'tolqc_', 'portaldb_',
        'bioscan_qc_', 'bioscan_extra_'
    ):
        if after_substr.startswith(source_prefix):
            return before_substr + after_substr.removeprefix(source_prefix)

    return before_substr + after_substr


def upgrade_field_part(part: str) -> str:
    """
    Upgrade a single field part to the Provenance format
    """
    if part in FIELD_EXCEPTIONS:
        return FIELD_EXCEPTIONS[part]
    elif is_summarised_attribute(part):
        # Remove the first source prefix at the start
        attr_first_source_removed = remove_attribute_source_prefix(part)

        # The second source prefix comes after the object type,
        # so we need to work out where that ends
        index_the_object_type_ends_at = 0
        for object_type in (
            'assembly', 'assembly_analysis', 'curation', 'extraction', 'extraction_container',
            'family', 'genome_note', 'issue', 'manifest', 'run_data', 'sample', 'sampleset',
            'sequencing_request', 'species', 'specimen', 'study', 'tissue_prep', 'tolid'
        ):
            if attr_first_source_removed.startswith(object_type):
                # The second source prefix starts after the object type plus an underscore
                index_the_object_type_ends_at = len(object_type) + 1

        # Remove the source prefix after the first object type
        return remove_attribute_source_prefix(
            attr_first_source_removed,
            starting_at_index=index_the_object_type_ends_at
        )
    else:
        # Just remove the first source prefix
        return remove_attribute_source_prefix(part)


def upgrade_field(attribute: str) -> str:
    """
    Upgrades a single field to the Provenance format.
    This is the core conversion made in this migration.
    """
    # Call upgrade part for each part (split by '.')
    return '.'.join(map(upgrade_field_part, attribute.split('.')))


def main() -> None:
    if len(sys.argv) not in (2, 3):
        print('Invalid usage. To see the correct usage, use `python provenance_mapper.py help`')

    mode = sys.argv[1]
    if mode == 'help':
        print('This script converts old field names to the new post-Provenance format')
        print('You can use this script in two ways:')
        print('1) `python provenance_mapper.py field <NAME>` - See the new name for field <NAME>')
        print(
            '2) `python provenance_mapper.py file <PATH>` - '
            'Generates the new name for every field in the file at <PATH>. '
            'Each field should be on its own line.'
        )
    elif mode == 'field':
        print(upgrade_field(sys.argv[2]))
    elif mode == 'file':
        with open(sys.argv[2], 'r') as file:
            fields = file.read().split('\n')
            for field in fields:
                print(upgrade_field(field))
    else:
        print('Invalid usage. To see the correct usage, use `python provenance_mapper.py help`')


if __name__ == '__main__':
    main()
