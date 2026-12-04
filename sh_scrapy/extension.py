import logging
from contextlib import suppress
from warnings import warn
from weakref import WeakKeyDictionary

import scrapy
from formerly import deprecated_class
from scrapy import signals
from scrapy import version_info as SCRAPY_VERSION_INFO
from scrapy.exporters import PythonItemExporter
from scrapy.http import Request

from sh_scrapy import hsref
from sh_scrapy.exceptions import SHScrapyDeprecationWarning
from sh_scrapy.middlewares import HS_PARENT_ID_KEY, request_id_sequence
from sh_scrapy.writer import pipe_writer


try:
    from itemadapter import ItemAdapter
except ImportError:
    _base_item_cls = [dict, scrapy.item.Item]
    with suppress(AttributeError):
        _base_item_cls.append(scrapy.item.BaseItem)
    _base_item_cls = tuple(_base_item_cls)

    def is_item(item):
        return isinstance(item, _base_item_cls)
else:
    def is_item(item):
        return ItemAdapter.is_item(item)


class HubstorageExtension(object):
    """Extension to write scraped items to HubStorage"""

    def __init__(self, crawler):
        self.hsref = hsref.hsref
        self.pipe_writer = pipe_writer
        self.crawler = crawler
        self.logger = logging.getLogger(__name__)
        self._write_item = self.pipe_writer.write_item
        kwargs = {}
        if SCRAPY_VERSION_INFO < (2, 11):
            kwargs["binary"] = False
        self.exporter = PythonItemExporter(**kwargs)

    @classmethod
    def from_crawler(cls, crawler):
        o = cls(crawler)
        crawler.signals.connect(o.item_scraped, signals.item_scraped)
        crawler.signals.connect(o.spider_closed, signals.spider_closed)
        return o

    def item_scraped(self, item, spider):
        if not is_item(item):
            self.logger.error("Wrong item type: %s" % item)
            return
        type_ = type(item).__name__
        item = self.exporter.export_item(item)
        item.setdefault("_type", type_)
        self._write_item(item)

    def spider_closed(self, spider, reason):
        self.pipe_writer.set_outcome(reason)


_HUBSTORAGE_MIDDLEWARE_WARNING = """\
{cls} inherits from deprecated class {old}

sh_scrapy.extension.HubstorageMiddleware functionality is now split between two new middlewares:

- sh_scrapy.middlewares.HubstorageDownloaderMiddleware
- sh_scrapy.middlewares.HubstorageSpiderMiddleware

Please migrate to new middlewares.
"""


class HubstorageMiddleware:

    @classmethod
    def from_crawler(cls, crawler):
        try:
            result = cls(crawler)
        except TypeError:
            warn(
                (
                    "Subclasses of HubstorageMiddleware must now accept a "
                    "crawler parameter in their __init__ method. This will "
                    "become an error in the future."
                ),
                DeprecationWarning,
            )
            result = cls()
            result._crawler = crawler
            result._load_fingerprinter()
        return result

    def _load_fingerprinter(self):
        if hasattr(self._crawler, "request_fingerprinter"):
            self._fingerprint = lambda request: self._crawler.request_fingerprinter.fingerprint(request).hex()
        else:
            from scrapy.utils.request import request_fingerprint
            self._fingerprint = request_fingerprint

    def __init__(self, crawler=None):
        self._seen = WeakKeyDictionary()
        self.hsref = hsref.hsref
        self.pipe_writer = pipe_writer
        self.request_id_sequence = request_id_sequence
        self._crawler = crawler
        if crawler:
            self._load_fingerprinter()

    def process_spider_input(self, response, spider):
        self.pipe_writer.write_request(
            url=response.url,
            status=response.status,
            method=response.request.method,
            rs=len(response.body),
            duration=response.meta.get('download_latency', 0) * 1000,
            parent=response.meta.get(HS_PARENT_ID_KEY),
            fp=self._fingerprint(response.request),
        )
        self._seen[response] = next(self.request_id_sequence)

    def process_spider_output(self, response, result, spider):
        if response is None:
            # Errback output after a failed download (Scrapy 2.20+): the failed
            # request never got an id, so pass the output through untouched.
            yield from result
            return
        parent = self._seen.pop(response)
        for x in result:
            if isinstance(x, Request):
                x.meta[HS_PARENT_ID_KEY] = parent
            yield x


HubstorageMiddleware = deprecated_class(
    "HubstorageMiddleware",
    HubstorageMiddleware,
    category=SHScrapyDeprecationWarning,
    subclass_message=_HUBSTORAGE_MIDDLEWARE_WARNING
)
