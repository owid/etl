import json
from pathlib import Path
from typing import TypeVar

from owid.catalog.core.meta import MetaBase

T = TypeVar("T")


class MDIMBase(MetaBase):
    def save_file(self, filename: str | Path, force_create: bool = False) -> None:
        path = Path(filename)
        if force_create:
            path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w") as ostream:
            json.dump(self.to_dict(), ostream, indent=2, default=str)


# .pruned_json
def prune_dict(d: dict) -> dict:
    """Remove all keys starting with underscore and all empty values from a dictionary.

    NOTE: This method was copied from owid.catalog.utils. It is slightly different in the sense that it does not remove fields with empty lists! This is because there are some fields which are mandatory and can be empty! (TODO: should probably fix the schema / engineering side)

    A view's `dimensions` mapping is kept as is: there, `None` means that the dimension doesn't apply to the view.
    """
    out = {}
    for k, v in d.items():
        if not k.startswith("_") and v not in [None, {}]:
            if k == "dimensions" and isinstance(v, dict):
                out[k] = dict(v)
            elif isinstance(v, dict):
                out[k] = prune_dict(v)
            elif isinstance(v, list):
                # Empty items are dropped, except a `None` that sits before a value: lists such as a map's
                # custom colors are matched to bins by position, so dropping it would shift what follows.
                items = [x for x in v if x != {}]
                while items and items[-1] is None:
                    items.pop()
                out[k] = [prune_dict(x) if isinstance(x, dict) else x for x in items]
            else:
                out[k] = v
    return out


# explorer.core, model.core, model.dimensions, model.view
def pruned_json(cls: T) -> T:
    orig = cls.to_dict  # ty: ignore

    # only keep non-null public variables
    # calling original to_dict returns dictionaries, not objects
    cls.to_dict = lambda self, **kwargs: prune_dict(orig(self, **kwargs))  # ty: ignore

    return cls
