"""Authenticate a frozen pre-native context refusal, never relabel a PASS."""
import ast
import hashlib
import io
import json
import zipfile


def defect(source,config):
    assert hashlib.sha256(source).hexdigest()==config['source_zip_sha256']
    assert (config['attempt'],config['memory_gib'])==(28,2)
    assert config['params']['execution_context']=='F4COMPLETE_20261119_STAGE3_BRIDGE'
    with zipfile.ZipFile(io.BytesIO(source)) as zipped:
        raw=zipped.read('tools/okx_overnight/f4_production18_protocol.py')
    tree=ast.parse(raw)
    function=next(v for v in tree.body if isinstance(v,ast.FunctionDef)
        and v.name=='system_metadata_bootstrap')
    first=function.body[1]
    assert isinstance(first,ast.Expr) and isinstance(first.value,ast.Call)
    call=first.value
    assert isinstance(call.func,ast.Name) and call.func.id=='require'
    assert isinstance(call.args[0],ast.Compare) and call.args[0].left.id=='context_name'
    assert isinstance(call.args[0].ops[0],ast.In)
    accepted=ast.literal_eval(call.args[0].comparators[0])
    assert config['params']['execution_context'] not in accepted
    assert ast.literal_eval(call.args[1])=='F4_PROTOCOL_EXACT_METADATA_CONTEXT'
    return dict(status='AUTHENTICATED_FROZEN_PRE_NATIVE_CONTEXT_STOP_NOT_CONTAINER_FAIL',
        config_sha256=hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',',':')).encode()).hexdigest(),
        source_zip_sha256=config['source_zip_sha256'],protocol_member_sha256=hashlib.sha256(raw).hexdigest(),
        fault='F4_PROTOCOL_EXACT_METADATA_CONTEXT',native_starts=0,provider_requests=0)
