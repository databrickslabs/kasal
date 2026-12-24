"""Process-local cache of decrypted credential plaintexts.

A leaf module on purpose: ``sensitive_data_utils`` reads and fills it, and
``encryption_utils`` clears it when the parsed RSA keys are reset. Neither of
those may import the other, so the cache lives here, importing nothing from
``utils``.
"""

import threading
from collections import OrderedDict

#: Plaintext of recently decrypted values, keyed by ciphertext. Every load of a
#: tool-config column decrypts every secret in it (~1.6 ms each, an RSA
#: private-key operation), and the same rows are read over and over. A
#: ciphertext only ever decrypts to one value, so a hit is always right; only
#: successful decrypts are kept, and the parsed-key reset clears it.
DECRYPTED_MAX = 2048
_decrypted: "OrderedDict[str, str]" = OrderedDict()
_decrypted_lock = threading.Lock()


def forget_decrypted_values() -> None:
    """Drop every cached plaintext."""
    with _decrypted_lock:
        _decrypted.clear()


def cached_plaintext(ciphertext: str) -> str | None:
    """The remembered plaintext for ``ciphertext``, or ``None`` on a miss."""
    with _decrypted_lock:
        cached = _decrypted.get(ciphertext)
        if cached is not None:
            _decrypted.move_to_end(ciphertext)
        return cached


def remember_plaintext(ciphertext: str, plain: str) -> None:
    """Keep ``plain`` under ``ciphertext``, evicting the least recently used."""
    with _decrypted_lock:
        _decrypted[ciphertext] = plain
        if len(_decrypted) > DECRYPTED_MAX:
            _decrypted.popitem(last=False)
