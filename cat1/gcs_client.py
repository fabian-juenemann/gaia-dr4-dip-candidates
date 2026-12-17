"""In-process GCS client for our own bucket: pinned reads (a8fast1) and the one client helper for writes (a8fw).

This is the only module that imports the google-cloud-storage client and its exceptions for the calibration input
job (one egress allowlist entry, integ23). ClientStore reads only; its creates stay on CloudStore (gcloud,
create-only precondition). Shard piece creates use cat1.gcs_create_inproc.InprocStore, which takes its client and
error types from here. Every read is pinned to an
object generation: metadata reads, whole-object streams and ranged reads all name the generation, so a
replaced object is never read under an old pin.
"""

from contextlib import contextmanager
import queue
import re
import threading

from cat1.fetch_esa_full import CHUNK, CloudStore, IntegrityError
from tools.backup_upload import PROJECT

# technical: ranged GET size of one whole-object stream and queue depth between the download thread and the
# hashing reader. 32 MiB chunks gave 158 MB/s at 4 streams against 87 MB/s for one unchunked GET, whose 8 KiB
# pieces contend for the GIL (research/a8fast1_report.md). Memory per stream stays below about 4 x 32 MiB. Neither
# value can change a byte: every chunk is pinned to the generation and all bytes are hashed in order.
STREAM_CHUNK_BYTES = 32 * 1024**2
STREAM_QUEUE_BLOCKS = 2
# technical: whole-object streams of at least this size use the inherited gcloud subprocess stream. With md5 and
# projection in 4 threads, 220 MB EpochPhotometry files took 3.4 to 5.2 s each in process against 1.8 to 2.4 s via
# gcloud subprocesses (GIL contention, research/a8fast1_report.md); below it the 1.7 s process start dominates. The
# route changes only speed; both are pinned to the generation and every byte is hashed by the same reader.
SUBPROCESS_STREAM_BYTES = 128 * 1024**2
URL = re.compile(r"gs://([a-z0-9][a-z0-9._-]*)/([^#]+?)(?:#([1-9][0-9]*))?")
_DONE = object()


def split_url(url):
    match = URL.fullmatch(url)
    if match is None:
        raise IntegrityError(f"Invalid GCS URL: {url}")
    bucket, name, generation = match.groups()
    return bucket, name, None if generation is None else int(generation)


def vm_client():
    """The storage client for our bucket: only the cloud VM service account, never discovered local credential
    files (as fetch_bucket.GCS). Shared by the reader (ClientStore) and the create-only writer (InprocStore)."""
    from google.auth.compute_engine import Credentials
    from google.cloud.storage import Client

    return Client(project=PROJECT, credentials=Credentials())


def api_exceptions():
    """google.api_core.exceptions for the writer's 412 and transient-error classes."""
    from google.api_core import exceptions

    return exceptions


def auth_transport_error():
    """google.auth.exceptions.TransportError: a failed token refresh on the metadata server, transient."""
    from google.auth.exceptions import TransportError

    return TransportError


class _Stop(Exception):
    pass


class _QueueSink:
    """Collect the client's 8 KiB pieces into CHUNK blocks, so threads hand over few large blocks."""

    def __init__(self, blocks, stop):
        self.blocks, self.stop, self.buffer = blocks, stop, bytearray()

    def write(self, data):
        self.buffer += data
        if len(self.buffer) >= CHUNK:
            self.flush()
        return len(data)

    def flush(self):
        if not self.buffer:
            return
        data, self.buffer = bytes(self.buffer), bytearray()
        while True:
            if self.stop.is_set():
                raise _Stop
            try:
                self.blocks.put(data, timeout=0.1)
                return
            except queue.Full:
                continue


class ClientStore(CloudStore):
    """CloudStore whose metadata, stream and ranged reads use the google-cloud-storage client in process."""

    def __init__(self, limit=None, *, client_factory=None):
        super().__init__(limit)
        self._factory = client_factory
        self._local = threading.local()
        self._sizes = {}

    def client(self):
        # One client per thread: the requests session behind a client is not shared across threads.
        client = getattr(self._local, "client", None)
        if client is None:
            client = vm_client() if self._factory is None else self._factory()
            self._local.client = client
        return client

    def blob(self, url):
        bucket, name, generation = split_url(url)
        return self.client().bucket(bucket).blob(name, generation=generation)

    def object_metadata(self, url):
        from google.api_core.exceptions import GoogleAPIError
        bucket, name, generation = split_url(url)
        try:
            blob = self.client().bucket(bucket).get_blob(name, generation=generation)
        except GoogleAPIError as exc:
            raise IntegrityError(f"Could not describe pinned object: {url}: {exc}") from exc
        if blob is None:
            raise FileNotFoundError(f"Missing bucket object: {url}")
        metadata = dict(bucket=blob.bucket.name, name=blob.name, generation=str(blob.generation), size=str(blob.size))
        self._sizes[f"gs://{metadata['bucket']}/{metadata['name']}#{metadata['generation']}"] = blob.size
        for field, value in (("md5Hash", blob.md5_hash), ("crc32c", blob.crc32c),
                             ("contentEncoding", blob.content_encoding)):
            if value is not None:
                metadata[field] = value
        return metadata

    def stream(self, url):
        """Yield raw blocks of one generation-pinned object; any transfer error raises IntegrityError."""
        if self._sizes.get(url, 0) >= SUBPROCESS_STREAM_BYTES:
            return super().stream(url)
        return self._client_stream(url)

    @contextmanager
    def _client_stream(self, url):
        if self.limit is not None and self.limit.is_set():
            raise IntegrityError("Follow job interrupted or at its wall-clock limit")
        _, _, generation = split_url(url)
        if generation is None:
            raise IntegrityError(f"A generation-pinned URL is required: {url}")
        blob = self.blob(url)
        blob.chunk_size = STREAM_CHUNK_BYTES
        blocks, stop, failure = queue.Queue(STREAM_QUEUE_BLOCKS), threading.Event(), []

        def download():
            sink = _QueueSink(blocks, stop)
            try:
                blob.download_to_file(sink, raw_download=True, checksum=None, if_generation_match=generation)
                sink.flush()
            except _Stop:
                return
            except Exception as exc:  # noqa: BLE001 - every transfer failure is reported to the reader
                failure.append(exc)
            while not stop.is_set():
                try:
                    blocks.put(_DONE, timeout=0.1)
                    return
                except queue.Full:
                    continue

        thread = threading.Thread(target=download, daemon=True)
        thread.start()

        def read():
            while True:
                block = blocks.get()
                if block is _DONE:
                    if failure:
                        raise IntegrityError(f"Could not stream {url}: {failure[0]}") from failure[0]
                    return
                for start in range(0, len(block), CHUNK):
                    yield block[start:start + CHUNK]

        try:
            yield read()
        finally:
            stop.set()
            thread.join()

    def copy_range(self, url, start, end, sink):
        """Write bytes [start, end) of one generation-pinned object to sink; a short or failed read raises."""
        _, _, generation = split_url(url)
        if generation is None or not 0 <= start < end:
            raise IntegrityError(f"A generation-pinned URL and a nonempty range are required: {url}")
        counted, blob = _Counted(sink), self.blob(url)
        blob.chunk_size = STREAM_CHUNK_BYTES
        try:
            blob.download_to_file(counted, start=start, end=end - 1, raw_download=True, checksum=None,
                                            if_generation_match=generation)
        except Exception as exc:  # noqa: BLE001 - every transfer failure reaches one error class (r671 LOW 3)
            raise IntegrityError(f"Could not read range of {url}: {exc}") from exc
        if counted.count != end - start:
            raise IntegrityError(f"Short ranged read of {url}")
        return counted.count


class _Counted:
    def __init__(self, sink):
        self.sink, self.count = sink, 0

    def write(self, data):
        self.count += len(data)
        return self.sink.write(data)
