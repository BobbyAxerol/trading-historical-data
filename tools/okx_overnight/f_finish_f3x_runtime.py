"""Publication-only paths. Intentionally no Docker create/start/build entry."""
from tools.okx_overnight import f_finish_activation as a
ROOT=a.RUN.parent/'20261117-F3X-v1'
RUN=ROOT/'closeout-1'
