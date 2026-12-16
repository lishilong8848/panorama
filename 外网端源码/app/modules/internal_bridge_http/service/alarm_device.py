"""Device identities for the standalone alarm programs. No private material in a release."""
import hashlib
import hmac
import os
from pathlib import Path
import re
import tempfile

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey, X25519PublicKey
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

LEGACY_ENV = 'LIGHTHOUSE_ALARM_BRIDGE_KEY'


def manual_key():
    value = os.environ.get(LEGACY_ENV)
    if value is None:
        return None
    if not re.fullmatch('[a-fA-F0-9]{64}',value):
        raise ValueError('已配置的告警联动凭据无效')
    return bytes.fromhex(value)


def fingerprint(public):
    return hashlib.sha256(bytes.fromhex(public)).hexdigest()[:16].upper()


def _protect(data, *, reading=False):
    # Portable Windows builds do not all ship pywin32. DPAPI is scoped to the logged-on user.
    if os.name != 'nt':
        return data
    import ctypes as c
    from ctypes import wintypes as w

    class Blob(c.Structure):
        _fields_ = [('size',w.DWORD),('data',c.c_void_p)]

    buf = c.create_string_buffer(data)
    raw, out = Blob(len(data),c.addressof(buf)), Blob()
    fn = c.windll.crypt32.CryptUnprotectData if reading else c.windll.crypt32.CryptProtectData
    if not fn(c.byref(raw),None,None,None,None,1,c.byref(out)):
        raise ValueError('无法使用当前系统用户恢复联动身份')
    try:
        return c.string_at(out.data,out.size)
    finally:
        c.windll.kernel32.LocalFree(c.c_void_p(out.data))


def first_value(path, value):
    """Create once. Concurrent starts must converge and never overwrite an existing identity."""
    if not path.exists():
        fd,tmp = tempfile.mkstemp(dir=path.parent)
        try:
            with os.fdopen(fd,'wb') as f:
                f.write(_protect(value))
                f.flush()
                os.fsync(f.fileno())
            try:
                if os.name=='nt':
                    os.rename(tmp,path)  # Windows refuses to replace an existing destination.
                else:
                    os.link(tmp,path)
            except FileExistsError:
                pass
        finally:
            Path(tmp).unlink(missing_ok=True)
    if path.is_symlink() or (os.name!='nt' and path.stat().st_mode & 0o077):
        raise ValueError('联动身份存储不可用')
    return _protect(path.read_bytes(),reading=True)


class Device:
    def __init__(self, role, root=None):
        if role not in ('internal','relay','lighthouse'):
            raise ValueError('联动角色无效')
        if root is None:
            root = Path(os.environ['LOCALAPPDATA']) if os.name=='nt' else Path.home()/'.local'/'state'
        if not Path(root).is_absolute():
            raise ValueError('联动身份存储不可用')
        self.directory = Path(root)/'NantongOperations'/'alarm-devices'/role
        self.directory.mkdir(mode=0o700,parents=True,exist_ok=True)
        raw=first_value(self.directory/'identity.bin',os.urandom(32))
        self._key=X25519PrivateKey.from_private_bytes(raw)
        self.public=self._key.public_key().public_bytes(serialization.Encoding.Raw,serialization.PublicFormat.Raw).hex()

    def derive(self, public, link, *, client=False):
        if link not in ('pull','push') or not isinstance(public,str) or not re.fullmatch('[0-9a-f]{64}',public):
            raise ValueError('联动设备无效')
        partner=X25519PublicKey.from_public_bytes(bytes.fromhex(public))
        pair=(self.public+public) if client else (public+self.public)
        return HKDF(algorithm=hashes.SHA256(),length=32,salt=bytes.fromhex(pair),
                    info=b'nantong/alarms/1/'+link.encode()).derive(self._key.exchange(partner))

    def pin(self, public, link):
        if link not in ('internal','relay','lighthouse'):
            raise ValueError('联动角色无效')
        saved=first_value(self.directory/(link+'.pin'),bytes.fromhex(public))
        if not hmac.compare_digest(saved,bytes.fromhex(public)):
            raise PermissionError('告警联动设备已变化，请管理员核对')


def pairing_mac(secret, nonce, stamp, step):
    return hmac.digest(secret,('alarm-pair-v1\n'+step+'\n'+stamp+'\n'+nonce).encode('ascii'),'sha256').hex()
