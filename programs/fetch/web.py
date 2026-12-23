"""The only door to the internet for the programs in this folder.

One request at a time, a pause after each one, and a few new tries when a server is busy. Every request names only the
place in the sky or the public catalogue number that is needed. No account, no key.
"""
import io, time, urllib.error, urllib.parse, urllib.request

NAME = "starfile-fetch/1.0 (one star at a time)"      # how we introduce ourselves to a server
PAUSE = 1.0      # seconds after each request
PART_PAUSE = 0.1      # seconds between two parts of the same large public file
TRIES = 4


class NotThere(Exception):
    """The server answered, and it has nothing for this star."""


class NoAnswer(Exception):
    """The server did not answer, or not in a usable way."""


def ask(url, form=None, span=None, wait=90):
    """The bytes behind an address. form is sent as a form, span = (first byte, last byte) asks for a part of a file."""
    head = {"User-Agent": NAME} | ({"Range": f"bytes={span[0]}-{span[1]}"} if span else {})
    data = urllib.parse.urlencode(form).encode() if form else None
    why = ""
    for turn in range(TRIES):
        pause = 5 * 2 ** turn
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=head), timeout=wait) as r:
                body = r.read()
            if span and len(body) != span[1] - span[0] + 1:
                raise OSError("the answer is too short")
            time.sleep(PART_PAUSE if span else PAUSE)
            return body
        except urllib.error.HTTPError as e:
            if e.code == 404:
                time.sleep(PAUSE)
                raise NotThere(f"{host(url)}: not found") from None
            why = f"code {e.code}"
            if e.code not in (429, 500, 502, 503, 504):
                break
            later = e.headers.get("Retry-After", "")      # some servers say how long to wait
            pause = min(300, max(pause, int(later) if later.isdigit() else 0))
        except OSError as e:
            why = str(getattr(e, "reason", e)) or type(e).__name__
        if turn < TRIES - 1:
            time.sleep(pause)
    raise NoAnswer(f"{host(url)}: {why}")


def host(url):
    return urllib.parse.urlsplit(url).netloc


class Remote(io.RawIOBase):
    """A large file on the web, read in parts, so that only the needed parts are loaded."""
    def __init__(self, url, size):
        self.url, self.size, self.at, self.loaded = url, size, 0, 0
        self.tail_from = max(0, size - 262144)      # the end of the file holds its table of contents
        self.tail = ask(url, span=(self.tail_from, size - 1))

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.at

    def seek(self, to, whence=0):
        self.at = to + (0 if whence == 0 else self.at if whence == 1 else self.size)
        return self.at

    def read(self, n=-1):
        end = self.size if n is None or n < 0 else min(self.size, self.at + n)
        if end <= self.at:
            return b""
        data = self.tail[self.at - self.tail_from:end - self.tail_from] if self.at >= self.tail_from else ask(self.url, span=(self.at, end - 1))
        self.loaded += len(data)
        self.at = end
        return data
