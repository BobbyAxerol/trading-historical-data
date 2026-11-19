"""Exact first-ZIP pre-market bootstrap defect; never relabel native PASS."""
import ast
import hashlib
import io
import zipfile

FIRST_ZIP='71317369e6b8ae987e9e1fb8158b8a4b8f7f4db344478074e0668d6ea25ed562'


def defect(raw):
    if type(raw) is not bytes or hashlib.sha256(raw).hexdigest()!=FIRST_ZIP:
        raise ValueError('F4COMPLETE_ONLY_EXACT_FIRST_NATIVE_ZIP_DEFECT')
    with zipfile.ZipFile(io.BytesIO(raw)) as source:
        text=source.read('tools/okx_overnight/f4_production18_install.py')
    tree=ast.parse(text)
    for name in ('root_bootstrap','bobby_command'):
        function=next(v for v in tree.body if isinstance(v,ast.FunctionDef) and v.name==name)
        if any(isinstance(v,ast.Call) and isinstance(v.func,ast.Attribute)
                and isinstance(v.func.value,ast.Name) and v.func.value.id=='f4r_context'
                and v.func.attr=='prefix' for v in ast.walk(function)):
            raise ValueError('F4COMPLETE_DEFECT_MUST_EXIST_IN_ACTUAL_FROZEN_BYTES')
    return dict(status='STOP_PREMARKET_TECHNICAL_BOOTSTRAP_CONTEXT_DEFECT',
        source_zip_sha256=FIRST_ZIP,member_sha256=hashlib.sha256(text).hexdigest(),
        affected_functions=['root_bootstrap','bobby_command'],native_pass_not_relabelled=True,
        provider_requests=0,market_generation_created=False,uses_one_approved_corrective_pair=True)
