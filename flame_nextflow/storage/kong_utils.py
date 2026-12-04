import csv
import io

import httpx
from urllib.parse import quote

from flame_nextflow import config


class KongUtils:
    """Access to datastore objects through Kong.

    The hub adapter provisions one route per project/datastore link at /{service_name}/{datastore_type} with
    strip_path on. The bucket is not part of the key: the S3 gateway plugin inserts it upstream.
    """
    PATH_EXTENSIONS = (".fastq.gz", ".fq.gz", ".fastq", ".fq", ".fasta", ".fa", ".fna", ".bam", ".cram", ".sam",
                       ".vcf", ".vcf.gz", ".bed", ".gtf", ".gff", ".gff3")
    URL_SCHEMES = ("http://", "https://", "s3://", "gs://", "az://")

    @staticmethod
    def object_url(datastore: str, key: str) -> str:
        return f"{config.get_kong_base_url()}/{datastore.strip('/')}/s3/{quote(key.lstrip('/'), safe='/')}"

    @staticmethod
    def worker_url(datastore: str, key: str, apikey: str) -> str:
        """URL a worker pod can GET directly (needs key_in_query on the route).

        The trailing `file` parameter keeps the URL ending in the file's extension, which nf-core samplesheet
        schemas check (e.g. `^\\S+\\.f(ast)?q\\.gz$`); Nextflow names the staged file after the path only.
        """
        filename = key.rstrip("/").rsplit("/", 1)[-1]
        return f"{KongUtils.object_url(datastore, key)}?apikey={quote(apikey, safe='')}&file={quote(filename, safe='')}"

    @staticmethod
    def fetch(datastore: str, key: str, apikey: str) -> bytes:
        """Read a (small) object from the launcher itself; the apikey goes in a header."""
        response = httpx.get(
            KongUtils.object_url(datastore, key),
            headers={"apikey": apikey},
            follow_redirects=True,
            timeout=60.0
        )
        response.raise_for_status()
        return response.content

    @staticmethod
    def rewrite_samplesheet(csv_bytes: bytes, datastore: str, apikey: str) -> bytes:
        """Replace every cell holding a relative datastore path with its worker URL."""
        def convert(cell: str) -> str:
            v = cell.strip().lower()
            if v.endswith(KongUtils.PATH_EXTENSIONS) and not v.startswith(KongUtils.URL_SCHEMES):
                return KongUtils.worker_url(datastore, cell.strip(), apikey)
            return cell

        out = io.StringIO()
        writer = csv.writer(out, lineterminator="\n")
        for row in csv.reader(io.StringIO(csv_bytes.decode("utf-8"))):
            writer.writerow([convert(cell) for cell in row])
        return out.getvalue().encode("utf-8")