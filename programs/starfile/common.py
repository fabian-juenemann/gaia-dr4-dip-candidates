"""Small helpers used by every part of the star file builder."""
import json


def need(ok,why='a check failed, the input or the result is not as expected'):
    """Stop at once when something is wrong. Nothing is repaired in silence."""
    if not ok:
        raise ValueError(why)


def pack(o):
    """One JSON object per line, always written in the same way."""
    return (json.dumps(o,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode('ascii')


def unique(keys):
    keys=list(keys)
    need(len(keys)==len(set(keys)),'a name appears twice')
    return set(keys)
