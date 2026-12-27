"""Small immutable local-Python dependency closure for offline A1/tests.

Source-only: never imports the selected modules, launches tests, reads runtime
payloads, fetches dependencies or gives execution authority. All dynamic entry
points/assets must be supplied explicitly as roots by the reviewed controller.
"""
import ast
import hashlib
import io
from pathlib import Path
import re
import zipfile

from collectors.okx.nonbook_t1 import require

LOCAL={'collectors','loaders','tools','tests','storage_manifest','data_loader'}
CAP=4*1024**2


def closure(root,roots,*,expanded_cap=CAP):
    require(expanded_cap in (CAP,6*1024**2),'N02_BUNDLE_EXPLICIT_EXPANDED_SOURCE_CAP')
    root=Path(root);require(root.is_absolute() and root.resolve()==root,'N02_BUNDLE_PHYSICAL_ROOT')
    queue=list(roots);found={};expanded=0
    def add_module(name):
        parts=name.split('.')
        if parts[0] not in LOCAL:return
        require(all(re.fullmatch('[A-Za-z_][A-Za-z_0-9]*',p) for p in parts),'N02_BUNDLE_MODULE_GRAMMAR')
        for length in range(1,len(parts)+1):
            package=Path(*parts[:length])/'__init__.py'
            if (root/package).is_file():queue.append(package.as_posix())
        module=Path(*parts).with_suffix('.py')
        if (root/module).is_file():queue.append(module.as_posix())
    while queue:
        relative=queue.pop()
        if relative in found:continue
        path=Path(relative)
        require(isinstance(relative,str) and relative==path.as_posix() and not path.is_absolute()
            and '..' not in path.parts and '\\' not in relative and path.suffix=='.py','N02_BUNDLE_SOURCE_PATH')
        source=root/path
        require(source.resolve()==source and source.is_file() and source.stat().st_size<=1024**2,
            'N02_BUNDLE_SAFE_LOCAL_FILE')
        raw=source.read_bytes();expanded+=len(raw)
        require(expanded<=expanded_cap and len(found)<1024,'N02_BUNDLE_EXPANSION_CAP')
        found[relative]=raw
        package=list(path.parent.parts)
        for item in ast.walk(ast.parse(raw,filename=relative)):
            if isinstance(item,ast.Import):
                for alias in item.names:add_module(alias.name)
            elif isinstance(item,ast.ImportFrom):
                if item.level:
                    require(item.level<=len(package),'N02_BUNDLE_RELATIVE_IMPORT_ESCAPE')
                    components=package[:len(package)-item.level+1]
                    if item.module:components+=item.module.split('.')
                    module='.'.join(components)
                else:module=item.module or ''
                if module:
                    add_module(module)
                    for alias in item.names:
                        if alias.name!='*':add_module(module+'.'+alias.name)
    return dict(sorted(found.items()))


def pack(files,*,expanded_cap=CAP):
    require(expanded_cap in (CAP,6*1024**2),'N02_BUNDLE_EXPLICIT_EXPANDED_SOURCE_CAP')
    require(files and sum(map(len,files.values()))<=expanded_cap,'N02_BUNDLE_EXPANSION_CAP')
    output=io.BytesIO()
    with zipfile.ZipFile(output,'w',zipfile.ZIP_DEFLATED) as archive:
        for name,raw in sorted(files.items()):
            path=Path(name)
            require(name==path.as_posix() and not path.is_absolute() and '..' not in path.parts
                and '\\' not in name and path.suffix=='.py' and isinstance(raw,bytes),'N02_BUNDLE_MEMBER')
            # Stable ZIP metadata: identical tested inputs produce identical
            # code bytes. No rebuilt/re-encoded market payload is involved.
            info=zipfile.ZipInfo(name,date_time=(2026,11,13,0,0,0));info.compress_type=zipfile.ZIP_DEFLATED
            archive.writestr(info,raw)
    body=output.getvalue();require(len(body)<=CAP,'N02_BUNDLE_COMPRESSED_CAP')
    return body,{name:hashlib.sha256(raw).hexdigest() for name,raw in files.items()}
