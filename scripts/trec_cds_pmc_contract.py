"""Pinned identity of the official TREC CDS 2015 PMC snapshot.

Shared by ``prepare_trec_cds_pmc.py``, ``ingest_trec_cds_pmc.py`` and
``evaluate_trec_cds_pmc.py`` so the three tools cannot drift apart.

The values below are *organizer-published facts*, not measurements made by
SPARK. They were read from the live sources on 2026-12-29:

* ``https://trec-cds.org/pmcid.list.txt`` (Last-Modified 2019-05-16): 733,328
  non-empty lines, each a bare numeric PMCID, 733,328 distinct values.
* ``https://trec-cds.org/2015.html``: the article count and the description
  of the PMCID list quoted below.
* The four text bundles are served from
  ``https://data.lhncbc.nlm.nih.gov/public/trec-cds-org/``; the older
  ``https://ceb.nlm.nih.gov/~simpsonmatt/`` location answers ``301`` to it.

Two different counts exist and earlier revisions of these tools conflated
them, which made ``--download`` refuse the live organizers' source:

* ``EXPECTED_ARTICLES = 733,138`` — the organizers' published article count
  ("we have prepared 4 bundles containing all 733,138 articles in the January
  21, 2014 snapshot"). This is the number of NXML members the four bundles
  must hold in total.
* ``EXPECTED_VALID_PMCIDS = 733,328`` — the size of ``pmcid.list.txt``, which
  the organizers describe as "a list of the valid PMCIDs". It is a whitelist
  every archive document must belong to, not an inventory of the archives.

The two counts differ by 190; the tools report that difference in the
manifest instead of hiding it. The article count is confirmed for
``pmc-text-00`` only (200,000 members, every filename PMCID in the valid
list); the four-bundle total of 733,138 is the organizers' published figure
and is enforced, but was not re-measured on a machine large enough to hold all
four bundles (see the runbook's verification limits).

Document identity: an archive member is named ``<PMCID>.nxml`` and that
filename PMCID is the document key used by the collection and the qrels.
The embedded ``<article-id pub-id-type="pmc">`` must exist and be unique but
need not equal the filename: 105 of 200,000 members in ``pmc-text-00`` carry
another valid PMCID. Such members are counted and listed in the manifest.

The organizers publish no cryptographic checksum or signature for the
inventory or the archives. SHA-256 values recorded by these tools are computed
locally at acquisition time and prove later consistency, not origin
authenticity.
"""
from __future__ import annotations

COLLECTION_URL = "https://trec-cds.org/pmcid.list.txt"
BUNDLE_BASE = "https://data.lhncbc.nlm.nih.gov/public/trec-cds-org/"
TRUSTED_HOSTS = frozenset({"trec-cds.org", "data.lhncbc.nlm.nih.gov"})
BUNDLES = tuple(f"pmc-text-{index:02d}.tar.gz" for index in range(4))
SNAPSHOT_DATE = "2014-01-21"
COLLECTION_NAME = "TREC CDS 2015 PMC Open Access Subset"
MANIFEST_SCHEMA = "spark.trec-cds-pmc-snapshot/v1"

# Organizers' published article count for the four text bundles.
EXPECTED_ARTICLES = 733_138
# Organizers' valid-PMCID list as served on 2026-12-29 (5,854,909 bytes).
EXPECTED_VALID_PMCIDS = 733_328
KNOWN_OFFICIAL_LIST_SHA256 = "bf11d7584cd4fe50c524216423642456623c8598ab5b7c1fd02ad52ee9ab38c0"


def peak_rss_bytes() -> int | None:
    """Return process peak RSS in bytes where the platform exposes it.

    Linux reports ru_maxrss in KiB, macOS reports bytes. Windows does not
    provide the resource module; return None rather than failing the entire
    corpus import/evaluation or recording a fabricated zero.
    """
    try:
        import resource
    except ImportError:
        return None
    import sys

    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value if sys.platform == "darwin" else value * 1024)


def is_numeric_pmcid(value: str) -> bool:
    """Accept only ASCII digits.

    ``str.isdigit`` is deliberately not used: it accepts Arabic-Indic digits
    and superscripts, which would pass every text-only gate and then fail the
    SQLite ``CHECK`` constraint only after a multi-hour import.
    """
    return bool(value) and value.isascii() and value.isdigit()
