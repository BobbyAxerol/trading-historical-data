"""Pure corrected bootstrap arithmetic; NOT wired into any frozen worker.

Phase/worker hard ends stay anchored at first preparation. Only the90s
kernel/profile handshake uses a separately sealed admission instant. A future
controller must authenticate that instant and the actual CID before use.
"""
import math

def bootstrap_deadline(*,phase_started,worker_admitted,worker_deadline,phase_deadline):
    values=(phase_started,worker_admitted,worker_deadline,phase_deadline)
    if not all(type(n) in (int,float) and math.isfinite(n) for n in values):
        raise ValueError('F3_BOOTSTRAP_FINITE_CLOCKS')
    if not 0<=phase_started<=worker_admitted<worker_deadline-60<phase_deadline:
        raise ValueError('F3_BOOTSTRAP_ORIGINAL_PHASE_AND_WORKER_ENDS')
    return min(worker_admitted+90,worker_deadline-60,phase_deadline-60)

def require_bootstrap_window(*,now,**clocks):
    end=bootstrap_deadline(**clocks)
    if type(now) not in (int,float) or not math.isfinite(now) or not clocks['worker_admitted']<=now<end:
        raise ValueError('F3_BOOTSTRAP_ONLY_ACTUAL_ADMISSION_WINDOW_NO_RENEWAL')
    return end

def registration_window(reg,*,now):
    """Use the sealed admission; neither ACK refresh nor probe resets it."""
    return require_bootstrap_window(now=now,phase_started=reg['phase_started_epoch'],
        worker_admitted=reg['worker_admitted_epoch'],worker_deadline=reg['worker_deadline_epoch'],
        phase_deadline=reg['deadline_epoch'])
