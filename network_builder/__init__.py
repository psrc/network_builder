__version__ = "0.0.2"
__doc__ = "Network Builder: A Python package for building and managing Soundcast Transportation Networks."


def _enable_copy_on_write():
    """Turn on pandas copy-on-write (pandas >= 2.0; the default from 3.0).

    With it, a slice or a derived frame never writes back into the table it
    came from, so a step cannot change its inputs by accident. Set on
    import, so the multiprocessing workers (which import this package)
    get it too.
    """
    import pandas as pd

    if hasattr(pd.options.mode, "copy_on_write"):
        pd.options.mode.copy_on_write = True


_enable_copy_on_write()
