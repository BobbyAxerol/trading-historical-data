"""Full immutable footer inventory versus a deliberately lean member view.

The public reader keeps only the selected instrument's groups to bound RAM.
Its lean count MUST NOT be compared to the whole file's physical group count.
Caller independently authenticates the full day document and original file.
"""
def verify(footer,full_groups,lean_groups,member_groups):
    def require(ok,reason):
        if not ok:raise ValueError(reason)
    require(type(full_groups) is list and 1<=len(full_groups)<=65536
        and type(lean_groups) is dict and type(member_groups) is list
        and 1<=len(member_groups)<=len(full_groups),'F3_FULL_AND_LEAN_INVENTORY_SHAPES')
    require(all(type(i) is int and 0<=i<len(full_groups) for i in member_groups)
        and len(set(member_groups))==len(member_groups) and set(member_groups)==set(lean_groups),
        'F3_EXACT_SELECTED_GROUP_KEYS')
    require(footer.num_row_groups==len(full_groups),'F3_PHYSICAL_FOOTER_EQUALS_FULL_PINNED_DAY_NOT_LEAN_MEMBER')
    rows=0
    for index,group in enumerate(full_groups):
        require(type(group) is dict and type(group.get('rows')) is int and group['rows']>0
            and footer.row_group(index).num_rows==group['rows'],
            'F3_ALL_PHYSICAL_GROUP_ROW_COUNTS_MATCH_FULL_ACCEPTED_INDEX')
        rows+=group['rows']
    require(rows==footer.num_rows,'F3_WHOLE_FOOTER_ROW_CONSERVATION')
    require(all(lean_groups[i]==full_groups[i] for i in member_groups),
        'F3_LEAN_MEMBER_METADATA_MATCHES_ORIGINAL_PINNED_GROUPS')
    return dict(status='FULL_FOOTER_AND_LEAN_MEMBER_INVENTORY_MATCH_NOT_PAYLOAD_HASH_PROOF',
        physical_groups=len(full_groups),selected_groups=len(member_groups),rows=rows,
        original_payload_hashed=False,consumer_released=False)
