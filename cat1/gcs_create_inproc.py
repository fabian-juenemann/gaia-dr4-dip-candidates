"""Create-only GCS upload in process with the google-cloud-storage client (job a8fw).

Same contract as `CloudStore.put` in cat1/fetch_esa_full.py, without two gcloud process starts per object:
- create only (`if_generation_match=0`), GCS checks the whole-file MD5 we send (`blob.md5_hash`);
- the response must report the expected size and MD5, else IntegrityError (fail closed);
- the generation comes from the upload response (no describe call);
- on 412 one metadata read: an existing object with identical size and MD5 is accepted (a previous attempt or a
  racing writer), anything else is an IntegrityError;
- only transient transport or server errors are retried, bounded and logged; integrity errors never are.
"""

import base64
import re
import sys
import time

from cat1.fetch_esa_full import IntegrityError

# technical: 3 attempts in total, as fetch_esa_full.RETRIES; a write that still fails stops the shard (fail closed),
# so the count changes only how often a transient error is survived, never a stored byte or a result.
ATTEMPTS = 3
# technical: 120 s per request, as CloudStore.command's gcloud timeout; a timeout is a transient error that is
# retried and then stops the shard, it cannot change a stored byte.
TIMEOUT = 120
GENERATION = re.compile(r"[1-9][0-9]*")


def _client():
    """The one VM-service-account client helper of cat1.gcs_client (integ23), never local credential files."""
    from cat1.gcs_client import vm_client

    return vm_client()


def _transient():
    """Transient transport and server errors (retried, bounded). r670 LOW 1 added the auth transport error and the
    requests ChunkedEncodingError and SSLError as cat1.egress re-exports them; HTTP 408 is _request_timeout."""
    from cat1 import egress
    from cat1.gcs_client import api_exceptions, auth_transport_error

    api = api_exceptions()
    return (api.TooManyRequests, api.InternalServerError, api.BadGateway, api.ServiceUnavailable,
            api.GatewayTimeout, auth_transport_error(), egress.ConnectionError, egress.Timeout,
            egress.ChunkedEncodingError, egress.SSLError, ConnectionError, TimeoutError)


def _request_timeout(exc):
    """HTTP 408 (r670 LOW 1). google-api-core 2.x has no RequestTimeout class: from_http_status(408) gives a plain
    GoogleAPICallError whose code is 408, so the status is matched, not the type."""
    from cat1.gcs_client import api_exceptions

    return isinstance(exc, api_exceptions().GoogleAPICallError) and getattr(exc, "code", None) == 408


class InprocStore:
    def __init__(self, client=None, *, attempts=ATTEMPTS, sleep=time.sleep, log=sys.stderr):
        from cat1.gcs_client import api_exceptions

        PreconditionFailed = api_exceptions().PreconditionFailed
        self._client, self.attempts, self.sleep, self.log = client, attempts, sleep, log
        self.conflict, self.transient = PreconditionFailed, _transient()

    @property
    def client(self):
        if self._client is None:
            self._client = _client()
        return self._client

    def blob(self, url):
        bucket, key = url.removeprefix("gs://").split("/", 1)
        return self.client.bucket(bucket).blob(key)

    @staticmethod
    def _check(url, size, md5, expected, what):
        encoded = base64.b64encode(bytes.fromhex(expected["md5"])).decode("ascii")
        if str(size) != str(expected["bytes"]) or md5 != encoded:
            raise IntegrityError(f"{what} size or MD5 does not match: {url}")

    @staticmethod
    def _generation(url, value):
        generation = str(value)
        if not GENERATION.fullmatch(generation):
            raise IntegrityError(f"Invalid object generation: {url}")
        return generation

    def put(self, url, path, expected):
        """Return the generation of a create-only object whose size and MD5 equal `expected`."""
        for attempt in range(1, self.attempts + 1):
            blob = self.blob(url)
            blob.md5_hash = base64.b64encode(bytes.fromhex(expected["md5"])).decode("ascii")
            try:
                blob.upload_from_filename(str(path), if_generation_match=0, timeout=TIMEOUT, retry=None)
            except self.conflict:
                existing = self.blob(url)
                try:
                    existing.reload(timeout=TIMEOUT, retry=None)
                except Exception as exc:
                    raise IntegrityError(f"Could not read the existing object after 412: {url}: {exc}") from exc
                self._check(url, existing.size, existing.md5_hash, expected, "Existing object")
                return self._generation(url, existing.generation)
            except Exception as exc:
                if not isinstance(exc, self.transient) and not _request_timeout(exc):
                    # A rejected MD5 (400) or a client-side checksum failure is an integrity error, never retried.
                    raise IntegrityError(f"Could not create {url}: {type(exc).__name__}: {exc}") from exc
                print(f"gcs_create_inproc: transient error on {url}, attempt {attempt} of {self.attempts}: "
                      f"{type(exc).__name__}: {exc}", file=self.log, flush=True)
                if attempt == self.attempts:
                    raise IntegrityError(f"Could not create {url} after {attempt} attempts: {exc}") from exc
                self.sleep(2 ** attempt)
                continue
            self._check(url, blob.size, blob.md5_hash, expected, "Uploaded object")
            return self._generation(url, blob.generation)
        raise IntegrityError(f"No upload attempt for {url}")
