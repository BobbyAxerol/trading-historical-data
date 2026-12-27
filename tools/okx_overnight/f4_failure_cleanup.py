"""Bounded sanitized cleanup diagnostics; never replace the primary failure."""
from pathlib import Path


def shape(error):
    frames=[];tb=error.__traceback__
    while tb is not None:
        frames.append(dict(file=Path(tb.tb_frame.f_code.co_filename).name,
            function=tb.tb_frame.f_code.co_name,line=tb.tb_lineno));tb=tb.tb_next
    return dict(type=type(error).__name__,locations=frames[-12:])


def finish(primary,*callbacks):
    first=None;secondary=[]
    for callback in callbacks:
        try:callback()
        except BaseException as error:
            if first is None:first=error
            secondary.append(shape(error))
    if primary is not None:
        if secondary:
            prior=getattr(primary,'_hmd_cleanup_failures',())
            primary._hmd_cleanup_failures=tuple(prior+tuple(secondary))[:4]
        return
    if first is not None:
        first._hmd_cleanup_failures=tuple(secondary[1:])[:4]
        raise first
