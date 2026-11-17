"""Authenticate frozen predecessor code without undoing the approved reader fix.

Only the exact old->new selection hash is permitted in the CURRENT checkout.
Old archives/configs/member maps remain exact, including their OLD reader.
No execution of predecessor source, fallback import, data read or publication.
"""
import hashlib
import io
import json
from pathlib import Path
import subprocess
import zipfile
from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_activation as a
from tools.okx_overnight import f_finish_f2_runtime as original
from tools.okx_overnight import f_finish_f2r_runtime as first
from tools.okx_overnight import f_finish_f2m_runtime as second
from tools.okx_overnight import f_finish_f2q3_context as final

SELECTION='loaders/okx_selection.py'
OLD='f97506b76a4ef904db75d4f9f38507c51119e954a29d79c0207478da4c88d18b'
NEW='72ae97df99eb3f0166f5e2b34d81cf80923a27ed9b81a21c5305a241e14ed2cc'
CONFIGS=(
    ('okx_finish_f2_direction_a_20261116.json','84a92503561499e681fd7a85c9cea08122f919e68e2c420246aa15d6e3b0a29a',original.RUN),
    ('okx_finish_f3_direction_a_20261116.json','b878f9ca623a4b7b88e4d6b019e3779201ed915d250fe178947d7faa2b0af221',None),
    ('okx_finish_f2r_20261116.json','4c5581a818571fdfef1b12cfc1cef04e550f6fe9832ab7a181ed0862c8cee9b4',first.RUN),
    ('okx_finish_f2m_20261116.json','33961058619368c7ab2b48cee578a68dc72d54b2204b87e710f5e9e0b08242e9',second.RUN),
    ('okx_finish_f2q3_20261116.json','fdb712ecf580b6d19efaf80ff42dcc8e57aef6423da528b1e264ac6eef1a75a8',final.ROOT))


def checkout_map(pins,read):
    for name,pin in pins.items():
        path=Path(name)
        require(not path.is_absolute() and '..' not in path.parts,'F3U_SAFE_FROZEN_MEMBER')
        actual=hashlib.sha256(read(name)).hexdigest()
        require(actual==pin or (name==SELECTION and pin==OLD and actual==NEW),
            'F3U_ONLY_EXACT_OWNER_APPROVED_SELECTION_FIX_MAY_DIFFER_FROM_PREDECESSOR')


def archive(raw,pin,members):
    require(hashlib.sha256(raw).hexdigest()==pin,'F3U_PREDECESSOR_ORIGINAL_ZIP_HASH')
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        names=z.namelist()
        require(len(names)==len(set(names)) and set(names)==set(members)
            and sum(n.file_size for n in z.infolist())<=4*1024**2,
            'F3U_ORIGINAL_ARCHIVE_COMPLETE_BOUNDED_MEMBERS')
        require(all(hashlib.sha256(z.read(name)).hexdigest()==expected
            for name,expected in members.items()),'F3U_EVERY_OLD_ARCHIVE_MEMBER_REMAINS_OLD')


def frozen_a1():
    reg=a.document(a.A1/'registration.json')
    activation=a.document(a.RUN/'activation.json')
    require(hashlib.sha256(a.read(a.A1/'registration.json')).hexdigest()==
        activation['config']['a1_registration_sha256'],'F3U_ORIGINAL_A1_REGISTRATION')
    archive(a.read(a.A1/'source.zip'),reg['source_zip_sha256'],reg['source_sha256'])
    require(all(hashlib.sha256(a.read(a.A1/'source'/name)).hexdigest()==pin
        for name,pin in reg['source_sha256'].items()),'F3U_ORIGINAL_A1_EXTRACTED_CODE_UNCHANGED')
    checkout_map(reg['source_sha256'],lambda name:a.read(a.REPO/name))
    return dict(source_zip_sha256=reg['source_zip_sha256'],failed_a1_retained=True)


def frozen_configs():
    union={};proof={}
    for name,pin,root in CONFIGS:
        relative='configs/'+name;raw=a.read(a.REPO/relative)
        require(hashlib.sha256(raw).hexdigest()==pin and raw==subprocess.check_output(
            ['git','show','HEAD:'+relative],cwd=a.REPO,timeout=20),
            'F3U_ORIGINAL_CONFIG_EXACT_PIN_AND_COMMITTED_BYTES')
        value=json.loads(raw);members=value['source_sha256']
        for member,sha in members.items():
            require(union.setdefault(member,sha)==sha,'F3U_CONFLICTING_FROZEN_PREDECESSOR_MAPS')
        if root is not None:
            archive(a.read(root/'source.zip'),value['source_zip_sha256'],members)
        else:
            # Original F3 was not a successful predecessor worker. Its config
            # still binds the original committed member bytes, not today's fix.
            for member,sha in members.items():
                old=subprocess.check_output(['git','show','7c6688fa8575d45e479a07b45031fe49c8546f0e:'+member],
                    cwd=a.REPO,timeout=20)
                require(hashlib.sha256(old).hexdigest()==sha,'F3U_ORIGINAL_UNSTARTED_F3_GIT_MEMBERS')
        proof[name]=dict(sha256=pin,source_zip_sha256=value['source_zip_sha256'])
    checkout_map(union,lambda name:a.read(a.REPO/name));frozen_a1()
    return proof
