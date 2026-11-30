import io
import logging

import pandas
import requests
from intake.source.base import DataSource, Schema
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

# Seconds to wait for a connection and then for a response. Some providers take
# minutes to generate a CSV export (ANS pages take one to two minutes).
TIMEOUT = (30, 300)

# Retry a page that fails with a dropped connection, a timeout or a server error,
# waiting longer each time, so one flaky response doesn't fail the whole harvest
RETRY = Retry(
    total=5,
    backoff_factor=10,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"],
)


class SequentialCsvSource(DataSource):
    """Loads multiple CSV or TSV files sequentially with pandas rather than in parallel
    with dask. This can be helpful in situations where dask is aggravating the
    web server that is publishing the CSV data with HEAD requests and things
    that it is not able to respond to in parallel.
    """

    container = "dataframe"
    name = "sequential-csv"
    version = "0.0.1"
    partition_access = True

    def __init__(self, urlpath, metadata=None, csv_kwargs=None):
        if csv_kwargs is None:
            csv_kwargs = {}
        if metadata is None:
            metadata = {}
        super().__init__(metadata=metadata)
        self.urls = urlpath if type(urlpath) is list else [urlpath]
        self.csv_kwargs = csv_kwargs
        self.record_limit = self.metadata.get("record_limit", None)
        self.record_count = 0

    def _get_schema(self):
        return Schema(
            datashape=None,
            dtype=self.csv_kwargs.get("dtype"),
            shape=None,
            npartitions=len(self.urls),
            extra_metadata={},
        )

    def _get_partition(self, i):
        if self.record_limit and self.record_count > self.record_limit:
            logger.info(f"skipping partition because record limit {self.record_limit}")
            return pandas.DataFrame()
        logger.info(f"reading {self.urls[i]}")
        sep = "\t" if self.urls[i].endswith(".tsv") else ","
        df = pandas.read_csv(open_url(self.urls[i]), sep=sep)
        self.record_count += len(df)
        return df

    def read(self):
        self._load_metadata()
        df = pandas.concat([self.read_partition(i) for i in range(self.npartitions)])
        if self.record_limit:
            return df.head(self.record_limit)
        else:
            return df


def open_url(url):
    """Returns something pandas can read: the downloaded page for a web URL, or the path itself."""
    if not url.startswith(("http://", "https://")):
        return url

    session = requests.Session()
    session.mount("http://", HTTPAdapter(max_retries=RETRY))
    session.mount("https://", HTTPAdapter(max_retries=RETRY))
    resp = session.get(url, timeout=TIMEOUT)
    resp.raise_for_status()
    return io.BytesIO(resp.content)
