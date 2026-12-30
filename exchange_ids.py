"""
Reuse published exchange internalIds so openLCA's diff viewer pairs each
exchange with its published counterpart.
"""

from collections import defaultdict

import pandas as pd


def load_exchange_ids(path):
    """
    Read published exchange IDs into
    {process_uuid: {(flow_uuid, is_input, description): [internal_id, ...]}}.
    """
    ids = pd.read_csv(path, keep_default_na=False, dtype={'description': str})
    lookup = defaultdict(lambda: defaultdict(list))
    for r in ids.sort_values(['process_uuid', 'internal_id']).itertuples():
        key = (r.flow_uuid, bool(r.is_input), r.description)
        lookup[r.process_uuid][key].append(int(r.internal_id))
    return lookup


def assign_exchange_ids(process, lookup):
    """
    Give each exchange its published internalId, matched on flow UUID,
    direction, and description. New exchanges are numbered after the highest
    published ID. Exchanges are then ordered by internalId.
    """
    published = {k: list(v) for k, v in lookup.get(process.id, {}).items()}
    last_id = max((i for v in published.values() for i in v), default=0)

    for e in process.exchanges:
        key = (e.flow.id, bool(e.is_input), e.description or '')
        if published.get(key):
            e.internal_id = published[key].pop(0)
        else:
            last_id += 1
            e.internal_id = last_id

    process.exchanges.sort(key=lambda e: e.internal_id)
    process.last_internal_id = last_id
    return process
