"""mkdocs hook: fail `--strict` builds on missing or unparsed front matter,
and on a published page the llmstxt plugin's `sections:` doesn't list.

A `description:` value with an unquoted `: ` is invalid YAML; mkdocs swallows
the parse error, renders the block into the page body as a heading, and drops
the real meta tag. Every manual page must carry `description:` (AGENTS.md), so
an empty page.meta here means the front matter is missing or didn't parse.

The llmstxt `sections:` list doesn't track nav: a page missing from it builds
and ships, but is absent from /llms.txt and /llms-full.txt.
"""

import logging
from fnmatch import fnmatch

log = logging.getLogger("mkdocs.hooks.check_meta")


def on_files(files, config):
    listed = [
        entry if isinstance(entry, str) else next(iter(entry))
        for entries in config.plugins["llmstxt"].config.sections.values()
        for entry in entries
    ]
    for file in files.documentation_pages():
        if not any(fnmatch(file.src_uri, pattern) for pattern in listed):
            log.warning("%s: not in the llmstxt plugin's `sections:` (mkdocs.yml)", file.src_uri)
    return files


def on_page_markdown(markdown, page, config, files):
    description = page.meta.get("description")
    if not description:
        log.warning("%s: missing or unparsed front-matter `description:`", page.file.src_uri)
    elif len(description) > 160:
        log.warning(
            "%s: description is %d chars (limit 160)",
            page.file.src_uri,
            len(description),
        )
    return markdown
