"""Validate full/delta window item directories before proving zero utility."""
CATALOG_PROTOCOL = 'window_items_delta_v1'
BUNDLE_PROTOCOL = 'scoped_bundle_v1'


def item_set(values):
    if (not isinstance(values, list) or any(type(i) is not int for i in values)
            or values != sorted(set(values))):
        raise ValueError('catalog items must be sorted unique integer IDs')
    return frozenset(values)


def decode_catalog(hello, previous):
    catalog = hello.get('catalog')
    if catalog is not None and not isinstance(catalog, dict):
        raise ValueError('invalid catalog object')
    if catalog is None:
        items = item_set(hello['items'])
    elif catalog.get('mode') == 'full':
        items = item_set(hello['items'])
        if catalog.get('to') != hello['version'] or catalog.get('size') != len(items):
            raise ValueError('wrong full catalog version/size')
    elif catalog.get('mode') == 'delta':
        if (hello.get('catalog_protocol') != CATALOG_PROTOCOL or previous is None
                or 'items' in hello or hello.get('instance') != previous['instance']
                or hello['width'] != previous['width'] or hello['order'] != previous['order']
                or hello['version'] != previous['version']+1
                or hello['start'] != previous['start']+1 or hello['end'] != previous['end']+1
                or catalog.get('from') != previous['version'] or catalog.get('to') != hello['version']):
            raise ValueError('delta catalog has no matching adjacent base')
        added, removed = item_set(catalog['added']), item_set(catalog['removed'])
        base = previous['items']
        if added & removed or added & base or not removed <= base:
            raise ValueError('invalid catalog membership delta')
        items = (base-removed)|added
        if catalog.get('size') != len(items):
            raise ValueError('wrong delta catalog size')
    else:
        raise ValueError('unknown catalog mode')
    state = {k:hello.get(k) for k in ('instance', 'version', 'start', 'end', 'width', 'order', 'catalog_protocol')}
    state['items'] = items
    return items, state
